use super::store::POST_DETAILS_PREFIX;
use super::{PostKind, PostStore};
use crate::db::kv::json;
use crate::db::{queries, OperationOutcome};
use crate::models::error::ModelResult;
use crate::models::ResourceKey;
use serde::{Deserialize, Deserializer, Serialize};
use utoipa::ToSchema;

/// Represents post data with content, bio, image, links, and status.
#[derive(Serialize, Deserialize, ToSchema, Default, Debug, PartialEq)]
#[cfg_attr(test, derive(Clone))]
// NOTE: Might not be necessary the default values for serde because before PUT a PostDetails node
// we do sanity check
pub struct PostDetails {
    pub content: String,
    pub id: String,
    pub indexed_at: i64,
    pub author: String,
    pub kind: PostKind,
    pub uri: String,
    /// The attachments the author named, in order; an old cached `null` reads as none.
    #[serde(deserialize_with = "deserialize_attachments", default)]
    #[schema(required = true)]
    pub attachments: Vec<String>,
    /// `pubky://` URL of the lock server; `None` when the post is unlocked.
    /// `default` keeps pre-lock cached JSON (no `lock` key) deserializing.
    #[serde(default)]
    pub lock: Option<String>,
    /// Set on the cleared node left behind when a post with relationships is
    /// deleted. `default` keeps cached JSON written before the flag (no
    /// `deleted` key) deserializing as a live post.
    #[serde(default)]
    pub deleted: bool,
}

/// Reads `null` and a missing value as an empty list. `default` alone misses both: an explicit
/// `null`, and neo4rs' missing property, which only deserializes as an `Option`.
fn deserialize_attachments<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<Vec<String>>::deserialize(deserializer)?.unwrap_or_default())
}

impl PostStore {
    /// Whether the post replies to anything in the graph: a post, or an external target it
    /// has a Resource reply edge to, which a tombstone keeps.
    pub async fn is_reply(&self, author_id: &str, post_id: &str) -> ModelResult<bool> {
        Ok(self
            .graph
            .fetch_key(queries::get::post_is_reply(author_id, post_id), "is_reply")
            .await?
            .unwrap_or(false))
    }

    /// Retrieves post details from Redis, or from the graph on a miss.
    ///
    /// A miss is not written back to Redis: the watcher owns the index. A read
    /// during a post delete would otherwise cache the post again after its
    /// cleanup (#1213), and a cached copy hides an unfinished PUT from its retry.
    pub async fn details(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<Option<PostDetails>> {
        if let Some(details) = self.cached_details(author_id, post_id).await? {
            return Ok(Some(details));
        }
        let details = self
            .stored_details(author_id, post_id)
            .await?
            .map(|(details, _)| details);
        if details.is_some() {
            tracing::warn!(
                "Post {author_id}:{post_id} is missing from Redis, served from the graph"
            );
        }
        Ok(details)
    }

    pub async fn cached_details(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<Option<PostDetails>> {
        self.cached(POST_DETAILS_PREFIX, &[author_id, post_id])
            .await
    }

    /// Retrieves the post fields from Neo4j.
    pub async fn stored_details(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<Option<(PostDetails, Option<(String, String)>)>> {
        let query = queries::get::get_post_by_id(author_id, post_id);
        let maybe_row = self.graph.fetch_row(query).await?;

        let Some(row) = maybe_row else {
            return Ok(None);
        };

        let post: PostDetails = row.get("details")?;
        let reply_value: Vec<(String, String)> = row.get("reply").unwrap_or(Vec::new());
        let reply_key = match reply_value.is_empty() {
            true => None,
            false => Some(reply_value[0].clone()),
        };
        Ok(Some((post, reply_key)))
    }

    /// The details of `author_id`'s posts `post_ids`, in that order, without the ones the graph
    /// doesn't hold. No reply key: [`Self::stored_details`] reads one post's.
    pub async fn stored_details_by_ids(
        &self,
        author_id: &str,
        post_ids: &[String],
    ) -> ModelResult<Vec<PostDetails>> {
        let query = queries::get::get_posts_details_by_ids(author_id, post_ids);
        let rows = self.graph.fetch_all_rows(query).await?;
        rows.iter()
            .map(|row| row.get::<PostDetails>("details").map_err(Into::into))
            .collect()
    }

    /// Caches the details of `author_id`'s `posts`, JSON only: no sorted set is touched. For a
    /// rewrite of posts the sets already hold, such as the internal migration's.
    pub async fn cache_details_of_many(
        &self,
        author_id: &str,
        posts: Vec<PostDetails>,
    ) -> ModelResult<()> {
        let entries: Vec<(String, PostDetails)> = posts
            .into_iter()
            .map(|post| ([author_id, post.id.as_str()].join(":"), post))
            .collect();
        Ok(json::put_multiple(&*self.cache, POST_DETAILS_PREFIX, &entries).await?)
    }

    /// Drops the cached details of many posts in one round trip, JSON only: no list is touched.
    pub async fn drop_cached_details_of_many(&self, index_keys: &[&[&str]]) -> ModelResult<()> {
        self.drop_cached_many(POST_DETAILS_PREFIX, index_keys).await
    }

    /// Caches the details and, unless `is_edit`, puts the post in the lists it belongs in: a
    /// root post in the timelines, a reply in its parent's replies and the author's. A reply to
    /// an external target has no `parent_key_wrapper`: `is_reply` says whether the post is a
    /// reply, when the caller knows (the handler of a new post, before its Resource reply edge
    /// is written); `None` reads it from the graph.
    pub async fn index_details(
        &self,
        details: &PostDetails,
        author_id: &str,
        parent_key_wrapper: Option<(String, String)>,
        is_edit: bool,
        is_reply: Option<bool>,
    ) -> ModelResult<()> {
        self.cache_json(
            POST_DETAILS_PREFIX,
            &[author_id, details.id.as_str()],
            details,
            None,
        )
        .await?;
        // When we delete a post that has ancestor, ignore other index updates
        if is_edit {
            return Ok(());
        }
        // External replies have no native post key. Graph recovery must still
        // keep them out of root timelines and restore the author's replies set.
        let external_reply = match (&parent_key_wrapper, is_reply) {
            (Some(_), _) => false,
            (None, Some(known)) => known,
            (None, None) => self.is_reply(author_id, &details.id).await?,
        };
        if external_reply {
            self.remove_from_timeline(author_id, &details.id).await?;
            self.remove_from_author_posts(author_id, &details.id)
                .await?;
            self.remove_from_engagement(author_id, &details.id).await?;
            self.add_to_author_replies(details).await?;
            return Ok(());
        }
        // Replies are not indexed in the global feeds — they live in the
        // per-parent reply set instead.
        match parent_key_wrapper {
            None => {
                self.add_to_timeline(details).await?;
                self.add_to_author_posts(details).await?;
                // Last: until it is gone, a write that stopped in between leaves a root post in
                // its author's replies, which a retry reads as lists to put back.
                #[cfg(any(test, feature = "test-utils"))]
                crate::utils::test_utils::reference_fault(
                    crate::utils::test_utils::ReferenceFault::BeforeRepliesRemoval,
                    author_id,
                )?;
                self.remove_from_author_replies(author_id, &details.id)
                    .await?;
            }
            Some((parent_author_id, parent_post_id)) => {
                self.add_to_post_replies(
                    &[&parent_author_id, &parent_post_id],
                    author_id,
                    &details.id,
                    details.indexed_at,
                )
                .await?;
                self.add_to_author_replies(details).await?;
            }
        }
        Ok(())
    }

    pub async fn reindex_details(&self, author_id: &str, post_id: &str) -> ModelResult<()> {
        match self.stored_details(author_id, post_id).await? {
            Some((details, reply)) => {
                self.index_details(&details, author_id, reply, false, None)
                    .await?
            }
            None => {
                tracing::error!("{author_id}:{post_id} Could not find post counts in the graph")
            }
        }
        Ok(())
    }

    /// Saves the post node with its `REPLIED` and `REPOSTED` edges to the posts these keys name.
    pub async fn put_to_graph(
        &self,
        details: &PostDetails,
        replied: Option<&ResourceKey>,
        reposted: Option<&ResourceKey>,
    ) -> ModelResult<OperationOutcome> {
        let query = queries::put::create_post(details, replied, reposted)?;
        Ok(self.graph.run_operation(query).await?)
    }

    /// Removes the post details JSON entry and its sorted-set memberships from Redis.
    /// Idempotent: every operation is a JSON.DEL or ZREM, safe to retry.
    /// Does NOT touch the graph — callers must run `delete_post` separately to
    /// preserve the graph-last invariant.
    pub async fn del_details_from_index(
        &self,
        author_id: &str,
        post_id: &str,
        parent_post_key_wrapper: Option<(String, String)>,
    ) -> ModelResult<()> {
        #[cfg(any(test, feature = "test-utils"))]
        crate::utils::test_utils::reference_fault(
            crate::utils::test_utils::ReferenceFault::BeforeDetailsDelete,
            author_id,
        )
        .map_err(|e| crate::db::kv::RedisError::IoError(Box::new(e)))?;
        // Delete post details on Redis
        self.drop_cached(POST_DETAILS_PREFIX, &[author_id, post_id])
            .await?;
        // The replies are not indexed in the global feeds
        match parent_post_key_wrapper {
            None => {
                self.remove_from_timeline(author_id, post_id).await?;
                self.remove_from_author_posts(author_id, post_id).await?;
            }
            Some((parent_author_id, parent_post_id)) => {
                self.remove_from_post_replies(
                    &[&parent_author_id, &parent_post_id],
                    author_id,
                    post_id,
                )
                .await?;
            }
        }
        // Always: a reply to an external target has no parent key but is in its author's
        // replies, and so can be a root post whose PUT stopped half-way.
        self.remove_from_author_replies(author_id, post_id).await?;
        Ok(())
    }
}

impl PostDetails {
    /// True when the post's visible content (content or attachments) changed.
    /// Deliberately excludes `lock` so a lock toggle is not treated as a content edit.
    pub fn content_differs_from(&self, other: &PostDetails) -> bool {
        self.content != other.content || self.attachments != other.attachments
    }

    /// True when any cached field changed and the index needs refreshing. Unlike
    /// [`Self::content_differs_from`] this includes `lock` and `deleted`, so a
    /// lock-only toggle refreshes the cache without counting as a content edit.
    pub fn is_different_than(&self, other: &PostDetails) -> bool {
        self.content_differs_from(other) || self.lock != other.lock || self.deleted != other.deleted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio_shared_rt::test(shared)]
    async fn test_is_different_than() {
        // Create a base PostDetails
        let base_post = PostDetails {
            content: "Original content".into(),
            id: "post1".into(),
            indexed_at: 123456789,
            author: "author1".into(),
            kind: PostKind::Short,
            uri: "uri1".into(),
            attachments: vec!["image1.jpg".into(), "image2.jpg".into()],
            lock: None,
            deleted: false,
        };

        // Test with same content and attachments
        let same_post = base_post.clone();
        assert!(!base_post.is_different_than(&same_post));

        // Test with same attachments but different order
        let different_order_attachments_post = PostDetails {
            attachments: vec!["image2.jpg".into(), "image1.jpg".into()],
            ..base_post.clone()
        };
        assert!(base_post.is_different_than(&different_order_attachments_post));

        // Test with different content
        let different_content_post = PostDetails {
            content: "Updated content".to_string(),
            ..base_post.clone()
        };
        assert!(base_post.is_different_than(&different_content_post));

        // Test with different attachments
        let different_attachments_post = PostDetails {
            attachments: vec!["image3.jpg".to_string()],
            ..base_post.clone()
        };
        assert!(base_post.is_different_than(&different_attachments_post));

        // Test with no attachments
        let no_attachments_post = PostDetails {
            attachments: vec![],
            ..base_post.clone()
        };
        assert!(base_post.is_different_than(&no_attachments_post));

        // Test with a different lock (lock toggle must count as an edit)
        let locked_post = PostDetails {
            lock: Some("pubky://lockserver.example/pub/pubky.app/lock".into()),
            ..base_post.clone()
        };
        assert!(base_post.is_different_than(&locked_post));
    }

    #[test]
    fn test_deserialize_legacy_json_without_lock() {
        // A pre-lock cached PostDetails JSON has no `lock` key. It must still
        // deserialize, with `lock` defaulting to None, so old Redis entries
        // stay readable after deploy.
        let legacy = r#"{
            "content": "hi",
            "id": "post1",
            "indexed_at": 123456789,
            "author": "author1",
            "kind": "short",
            "uri": "pubky://author1/pub/pubky.app/posts/post1",
            "attachments": null
        }"#;
        let details: PostDetails = serde_json::from_str(legacy).unwrap();
        assert_eq!(details.lock, None);
    }

    #[test]
    fn test_deserialize_deleted_flag() {
        // Cached JSON written before the flag has no `deleted` key and must
        // read as a live post; a present `deleted: true` is kept.
        let legacy = r#"{
            "content": "hi",
            "id": "post1",
            "indexed_at": 123456789,
            "author": "author1",
            "kind": "short",
            "uri": "pubky://author1/pub/pubky.app/posts/post1",
            "attachments": null,
            "lock": null
        }"#;
        let details: PostDetails = serde_json::from_str(legacy).unwrap();
        assert!(!details.deleted);

        let mut tombstone: serde_json::Value = serde_json::from_str(legacy).unwrap();
        tombstone["content"] = "".into();
        tombstone["deleted"] = true.into();
        let details: PostDetails = serde_json::from_value(tombstone).unwrap();
        assert!(details.deleted);
    }

    #[test]
    fn test_content_differs_from_ignores_lock() {
        let base = PostDetails {
            content: "c".into(),
            id: "p".into(),
            indexed_at: 1,
            author: "a".into(),
            kind: PostKind::Short,
            uri: "u".into(),
            attachments: vec![],
            lock: None,
            deleted: false,
        };
        let locked = PostDetails {
            lock: Some("pubky://host/pub/lock".into()),
            ..base.clone()
        };
        // A lock-only toggle is a cache difference but not a content edit.
        assert!(base.is_different_than(&locked));
        assert!(!base.content_differs_from(&locked));
        // A content change is both.
        let edited = PostDetails {
            content: "c2".into(),
            ..base.clone()
        };
        assert!(base.content_differs_from(&edited));
    }

    #[test]
    fn test_deleted_flag_is_not_content() {
        // Deleting a repost with no content or attachments changes no content,
        // but the cache still has to pick up the flag.
        let live = PostDetails::default();
        let tombstone = PostDetails {
            deleted: true,
            ..PostDetails::default()
        };
        assert!(!live.content_differs_from(&tombstone));
        assert!(live.is_different_than(&tombstone));
    }

    /// A post cached with `null` attachments equals an incoming copy with none, so a replayed
    /// unchanged PUT is no edit.
    #[test]
    fn test_cached_null_attachments_equal_none() {
        let cached: PostDetails = serde_json::from_str(
            r#"{
                "content": "hi",
                "id": "post1",
                "indexed_at": 1,
                "author": "author1",
                "kind": "short",
                "uri": "pubky://author1/pub/pubky.app/posts/post1",
                "attachments": null
            }"#,
        )
        .unwrap();
        assert!(cached.attachments.is_empty());
        // Built on its own, as the translator builds it: an empty list, not a copy of `cached`.
        let incoming = PostDetails {
            content: "hi".to_string(),
            id: "post1".to_string(),
            indexed_at: 2,
            author: "author1".to_string(),
            kind: PostKind::Short,
            uri: "pubky://author1/pub/pubky.app/posts/post1".to_string(),
            attachments: vec![],
            lock: None,
            deleted: false,
        };
        assert!(!incoming.content_differs_from(&cached));
        assert!(!incoming.is_different_than(&cached));
        assert_eq!(
            serde_json::to_value(&incoming).unwrap()["attachments"],
            serde_json::json!([])
        );
    }
}
