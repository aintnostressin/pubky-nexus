use super::PostStore;
use crate::db::{queries, RedisOps};
use crate::models::error::ModelResult;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

const POST_COUNTS_PREFIX: &str = "Post:Counts";

/// Backstop TTL for the read-through cache, in case an invalidation is ever missed.
const POST_COUNTS_TTL_SECS: i64 = 600;

/// Represents total counts of relationships of a user.
#[derive(Serialize, Deserialize, ToSchema, Default, Debug)]
pub struct PostCounts {
    // how many times was pointed the post with a tag
    pub tags: u32,
    // Distinct tags where the post was referenced
    pub unique_tags: u32,
    pub replies: u32,
    pub reposts: u32,
    // Defaulted so counts cached before this field existed still deserialize.
    #[serde(default)]
    pub collections: u32,
}

// A shipped migration writes the cached counts through this.
impl RedisOps for PostCounts {}

impl PostStore {
    /// The post's counts, from Redis or, on a miss, from Neo4j.
    pub async fn counts(&self, author_id: &str, post_id: &str) -> ModelResult<Option<PostCounts>> {
        match self.cached_counts(author_id, post_id).await? {
            Some(counts) => Ok(Some(counts)),
            None => {
                let graph_response = self.stored_counts(author_id, post_id).await?;
                if let Some((post_counts, _is_reply)) = graph_response {
                    // Cache miss: the JSON only, not the engagement set.
                    self.cache_counts(&post_counts, author_id, post_id).await?;
                    return Ok(Some(post_counts));
                }
                Ok(None)
            }
        }
    }

    pub async fn cached_counts(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<Option<PostCounts>> {
        self.cached(POST_COUNTS_PREFIX, &[author_id, post_id]).await
    }

    /// Retrieves the counts from Neo4j.
    pub async fn stored_counts(
        &self,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<Option<(PostCounts, bool)>> {
        let query = queries::get::post_counts(author_id, post_id);
        let maybe_row = self.graph.fetch_row(query).await?;

        if let Some(row) = maybe_row {
            let post_exists: bool = row.get("exists").unwrap_or(false);
            if post_exists {
                let counts: PostCounts = row.get("counts")?;
                let is_reply: bool = row.get("is_reply").unwrap_or(false);

                return Ok(Some((counts, is_reply)));
            }
        }
        Ok(None)
    }

    pub async fn index_counts(
        &self,
        counts: &PostCounts,
        author_id: &str,
        post_id: &str,
        is_reply: bool,
    ) -> ModelResult<()> {
        self.cache_counts(counts, author_id, post_id).await?;

        // Skip the global engagement sorted set for replies. They're tracked
        // via POST_REPLIES sets instead.
        if !is_reply {
            self.add_to_engagement(counts, author_id, post_id).await?;
        }
        Ok(())
    }

    /// JSON-only cache write (with TTL). Unlike [`Self::index_counts`] it never seeds the
    /// engagement sorted set, so it is safe to call on every cache-miss read.
    async fn cache_counts(
        &self,
        counts: &PostCounts,
        author_id: &str,
        post_id: &str,
    ) -> ModelResult<()> {
        let ttl = Some(POST_COUNTS_TTL_SECS);
        self.cache_json(POST_COUNTS_PREFIX, &[author_id, post_id], counts, ttl)
            .await
    }

    /// Invalidates the cached counts JSON so the next read recomputes from the
    /// graph (read-your-writes). Does NOT touch the engagement sorted set.
    pub async fn invalidate_counts(&self, index_key: &[&str]) -> ModelResult<()> {
        self.drop_cached(POST_COUNTS_PREFIX, index_key).await
    }

    /// Same as [`Self::invalidate_counts`] for many posts in one round trip.
    pub async fn invalidate_counts_of_many(&self, index_keys: &[&[&str]]) -> ModelResult<()> {
        self.drop_cached_many(POST_COUNTS_PREFIX, index_keys).await
    }

    pub async fn reindex_counts(&self, author_id: &str, post_id: &str) -> ModelResult<()> {
        match self.stored_counts(author_id, post_id).await? {
            Some((counts, is_reply)) => {
                self.index_counts(&counts, author_id, post_id, is_reply)
                    .await?
            }
            None => tracing::error!(
                "{}:{} Could not found post counts in the graph",
                author_id,
                post_id
            ),
        }
        Ok(())
    }

    pub async fn del_counts_from_index(
        &self,
        author_id: &str,
        post_id: &str,
        remove_from_feeds: bool,
    ) -> ModelResult<()> {
        // Delete user_details on Redis
        self.drop_cached(POST_COUNTS_PREFIX, &[author_id, post_id])
            .await?;
        // Delete the posts that does not have any relationship as might be replies and reposts. Just root posts
        if remove_from_feeds {
            self.remove_from_engagement(author_id, post_id).await?;
        }
        Ok(())
    }
}
