use crate::db::graph::Query;
use crate::db::kv::{search, AuthorFilter, ScoreAction, SortOrder};
use crate::db::queries::get::{global_tags_by_post, global_tags_by_post_engagement};
use crate::models::error::ModelResult;
use crate::models::post::trust_filter::{self, AuthorPost};
use crate::models::post::{
    PostStore, PostStreamInput, PostStreamStore, StreamSource, POST_DETAILS_PREFIX,
};
use crate::models::tag::Tagged;
use crate::types::{Pagination, StreamReach, StreamSorting};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

pub const TAG_GLOBAL_POST_TIMELINE: [&str; 4] = ["Tags", "Global", "Post", "Timeline"];
pub const TAG_GLOBAL_POST_ENGAGEMENT: [&str; 4] = ["Tags", "Global", "Post", "TotalEngagement"];

/// Largest reach a content search injects into `FT.SEARCH` as an author set.
/// Larger reaches are trimmed to the authors with the most posts.
///
/// Keep this at or below 2,500–5,000. Query parsing grows with every id and
/// runs on the Redis main thread even with `search-workers` enabled, so it
/// blocks every other Redis command, and the `TIMEOUT` argument doesn't bound
/// it. Search time grows with the list too, towards the configured search
/// timeout. Search larger reaches by over-fetching and filtering instead of
/// growing this list; `benches/search_reach.rs` measures the trade-off.
pub const MAX_REACH_AUTHORS_FT: usize = 1_000;

/// Represents a single search result of a "posts by tag" search, returning the post keys (`author_id:post_id`) and score
#[derive(Serialize, Deserialize, ToSchema, Default)]
pub struct PostsByTagSearch {
    pub post_key: String,
    pub score: usize,
}

impl From<(String, f64)> for PostsByTagSearch {
    fn from(tuple: (String, f64)) -> Self {
        PostsByTagSearch {
            post_key: tuple.0,
            score: tuple.1 as usize,
        }
    }
}

impl PostsByTagSearch {
    /// The label sets `post` belongs in, as joined key parts and score, as
    /// [`PostStore::reindex_posts_by_label`] places it.
    pub(crate) fn shared_set_entries(post: &AuthorPost) -> Vec<(String, f64)> {
        let engagement = (post.engagement + post.mentions) as f64;
        let key = |family: [&str; 4], label: &str| format!("{}:{label}", family.join(":"));
        post.labels
            .iter()
            .flat_map(|label| {
                [
                    (key(TAG_GLOBAL_POST_TIMELINE, label), post.indexed_at as f64),
                    (key(TAG_GLOBAL_POST_ENGAGEMENT, label), engagement),
                ]
            })
            .collect()
    }
}

/// The posts of each label, for the search and the stream by tag.
impl PostStore {
    /// Indexes post tags into global sorted sets for timeline and engagement metrics.
    pub async fn reindex_posts_by_label(&self) -> ModelResult<()> {
        self.reindex_label_sets(global_tags_by_post(), TAG_GLOBAL_POST_TIMELINE)
            .await?;
        self.reindex_label_sets(global_tags_by_post_engagement(), TAG_GLOBAL_POST_ENGAGEMENT)
            .await
    }

    /// Retrieves post tags from a Neo4j graph and updates global sorted sets
    /// for both timeline and engagement-based metrics.
    async fn reindex_label_sets(&self, query: Query, index_key: [&str; 4]) -> ModelResult<()> {
        let rows = self.graph.fetch_all_rows(query).await?;

        for row in rows {
            let label: &str = row.get("label").unwrap_or("");
            let sorted_set: Vec<(f64, &str)> = row.get("sorted_set").unwrap_or(Vec::new());
            if !label.is_empty() && !sorted_set.is_empty() {
                let key_parts = [&index_key[..], &[label]].concat();
                trust_filter::add(&*self.cache, &key_parts, &sorted_set).await?;
            }
        }
        Ok(())
    }

    pub async fn update_label_engagement_score(
        &self,
        author_id: &str,
        post_id: &str,
        label: &str,
        score_action: ScoreAction,
    ) -> ModelResult<()> {
        let tag_global_engagement_key_parts = [&TAG_GLOBAL_POST_ENGAGEMENT[..], &[label]].concat();
        let post_key_slice: &[&str] = &[author_id, post_id];
        Ok(trust_filter::incr(
            &*self.cache,
            &tag_global_engagement_key_parts,
            post_key_slice,
            score_action,
        )
        .await?)
    }

    pub async fn add_to_label(
        &self,
        author_id: &str,
        post_id: &str,
        tag_label: &str,
    ) -> ModelResult<()> {
        let post_key_slice: &[&str] = &[author_id, post_id];
        let key_parts = [&TAG_GLOBAL_POST_TIMELINE[..], &[tag_label]].concat();
        if !self
            .is_in_list(&key_parts, &post_key_slice.join(":"))
            .await?
        {
            let option = self.cached_details(author_id, post_id).await?;
            if let Some(post_details) = option {
                let member_key = post_key_slice.join(":");
                trust_filter::add(
                    &*self.cache,
                    &key_parts,
                    &[(post_details.indexed_at as f64, &member_key)],
                )
                .await?;
            }
        }
        Ok(())
    }

    pub async fn remove_from_label(
        &self,
        author_id: &str,
        post_id: &str,
        tag_label: &str,
    ) -> ModelResult<()> {
        let post = Tagged::post(author_id, post_id);
        // Make sure that post does not have more taggers with that tag. Post:Taggers:user_id:post_id:label
        if !self.tag_store.has_taggers(post, tag_label).await? {
            let key_parts = [&TAG_GLOBAL_POST_TIMELINE[..], &[tag_label]].concat();
            let post_key = format!("{author_id}:{post_id}");
            self.remove_from_list(&key_parts, &post_key).await?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, ToSchema, Default)]
pub struct PostsByContentSearch {
    pub post_key: String,
    pub score: f64,
}

impl PostStreamStore {
    /// The posts tagged with `label`, best score first; `None` when no post is.
    pub async fn search_by_label(
        &self,
        label: &str,
        sort_by: Option<StreamSorting>,
        pagination: Pagination,
    ) -> ModelResult<Option<Vec<PostsByTagSearch>>> {
        let family = match sort_by.unwrap_or_default() {
            StreamSorting::TotalEngagement => TAG_GLOBAL_POST_ENGAGEMENT,
            StreamSorting::Timeline => TAG_GLOBAL_POST_TIMELINE,
        };
        let key_parts = [&family[..], &[label]].concat();
        let posts = self
            .find_list(&key_parts, SortOrder::Descending, pagination)
            .await?;
        Ok(posts.map(|posts| posts.into_iter().map(Into::into).collect()))
    }

    /// Posts tagged with `label` whose author is in `observer_id`'s `reach`,
    /// served from the graph because the per-label sorted sets cannot be joined
    /// against a reach. The observer's own posts are excluded, and an unknown
    /// observer yields an empty list.
    ///
    /// Scores differ from [`Self::search_by_label`] in two ways: only parent posts
    /// are returned (the index also carries tagged replies), and the engagement
    /// score counts taggers, replies and reposts but not mentions. `start`/`end`
    /// cursors are therefore not interchangeable between the two.
    ///
    /// The query walks the reach first and then every post its users authored,
    /// so its cost grows with the reach's post count, not with the tag's
    /// popularity, and grows fastest for `wot_2` and `wot_3`. Starting from the
    /// tag instead was slower for every WoT depth.
    ///
    /// # Errors
    /// Returns [`crate::models::error::ModelError::GraphOperationFailed`] on
    /// graph failures, including `GraphError::QueryTimeout`.
    pub async fn search_by_label_with_reach(
        &self,
        label: &str,
        sort_by: Option<StreamSorting>,
        observer_id: &str,
        reach: StreamReach,
        pagination: Pagination,
    ) -> ModelResult<Vec<PostsByTagSearch>> {
        let entries = self
            .scored_keys(PostStreamInput {
                source: StreamSource::from_reach(observer_id.to_string(), reach),
                pagination,
                order: SortOrder::Descending,
                sorting: sort_by.unwrap_or_default(),
                tags: Some(vec![label.to_string()]),
                ..Default::default()
            })
            .await?;
        Ok(entries.into_iter().map(Into::into).collect())
    }

    /// The posts whose content matches `query`, best match first.
    pub async fn search_by_content(
        &self,
        query: &str,
        author: Option<AuthorFilter<'_>>,
        kind: Option<&str>,
        skip: usize,
        limit: usize,
    ) -> ModelResult<Vec<PostsByContentSearch>> {
        let prefix = format!("{POST_DETAILS_PREFIX}:");
        let pairs =
            search::ft_search_scored(&*self.cache, query, author, kind, skip, limit).await?;
        Ok(pairs
            .into_iter()
            .filter_map(|(key, score)| {
                // Drop keys that don't match the expected prefix rather than leaking internal Redis key structure.
                let post_key = key.strip_prefix(&prefix)?;
                Some(PostsByContentSearch {
                    post_key: post_key.to_string(),
                    score,
                })
            })
            .collect())
    }
}
