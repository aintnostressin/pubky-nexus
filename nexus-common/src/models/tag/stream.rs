use crate::db::kv::{sorted_sets, RedisResult, SortOrder};
use crate::db::queries;
use crate::models::error::ModelResult;
use crate::types::routes::HotTagsInputDTO;
use crate::types::{StreamReach, Timeframe};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ops::Deref;
use tracing::{debug, warn};
use utoipa::ToSchema;

use super::global::{CachedTaggers, HotTagsTaggers, Taggers};
use super::store::TagStore;
use super::TaggedType;

pub const HOT_TAGS_CACHE_PREFIX: &str = "Cache";
pub const POST_HOT_TAGS: [&str; 3] = ["Tags", "Post", "Hot"];
/// Snapshot size per timeframe. A skip past this cannot be filled from cache.
pub const GLOBAL_HOT_TAGS_CACHE_SIZE: usize = 100;
const GLOBAL_HOT_TAGS_TAGGERS_LIMIT: usize = 20;

#[derive(Deserialize, Serialize, ToSchema, Debug, Clone)]
pub struct HotTag {
    pub label: String,
    pub taggers_id: Taggers,
    pub tagged_count: u64,
    pub taggers_count: usize,
}

// Define a newtype wrapper
#[derive(Serialize, Deserialize, Debug, ToSchema, Default, Clone)]
pub struct HotTags(pub Vec<HotTag>);

// Implement Deref so TagList can be used like Vec<String>
impl Deref for HotTags {
    type Target = Vec<HotTag>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// Create a HotTags instance directly from an iterator of HotTag items
// Need it in collect()
impl FromIterator<HotTag> for HotTags {
    fn from_iter<I: IntoIterator<Item = HotTag>>(iter: I) -> Self {
        HotTags(iter.into_iter().collect())
    }
}

impl TagStore {
    /// It dynamically determines whether to fetch **global hot tags** or **user-specific hot tags**
    /// based on the provided `user_id` and `reach` parameters
    ///
    /// # Arguments
    /// * `user_id` - An optional user ID
    /// * `reach` - An optional `TagStreamReach` value specifying the scope of tag retrieval
    /// * `hot_tags_input` - The input parameters received from the API endpoint
    pub async fn hot_tags(
        &self,
        user_id: Option<&str>,
        reach: Option<StreamReach>,
        hot_tags_input: &HotTagsInputDTO,
    ) -> ModelResult<Option<HotTags>> {
        match user_id {
            Some(user_id) => {
                let reach = reach.unwrap_or(StreamReach::Following);
                self.hot_tags_by_reach(user_id, reach, hot_tags_input).await
            }
            None => self.global_hot_tags(hot_tags_input).await,
        }
    }

    /// Retrieves hot tags based on the user's reach criteria
    /// Queries the graph database to fetch hot tags relevant to a given user,
    /// filtered by their reach and additional criteria defined in `hot_tags_input`
    ///
    /// # Arguments
    /// * `user_id` - The ID of the user whose reach is used for filtering hot tags
    /// * `reach` - The `TagStreamReach` parameter that defines the scope of tag retrieval
    /// * `hot_tags_input` - The input parameters received from the API endpoint
    async fn hot_tags_by_reach(
        &self,
        user_id: &str,
        reach: StreamReach,
        hot_tags_input: &HotTagsInputDTO,
    ) -> ModelResult<Option<HotTags>> {
        let query = queries::get::get_hot_tags_by_reach(user_id, reach, hot_tags_input);
        Ok(self.graph.fetch_key(query, "hot_tags").await?)
    }

    /// Cache hit, including an empty page. On a missing key, refresh then re-read
    /// so `skip`/`limit`/`taggers_limit` apply to the snapshot, not the graph result.
    async fn global_hot_tags(
        &self,
        hot_tags_input: &HotTagsInputDTO,
    ) -> ModelResult<Option<HotTags>> {
        let cached = self
            .cached_hot_tags(hot_tags_input, HOT_TAGS_CACHE_PREFIX)
            .await?;
        if cached.is_some() {
            return Ok(cached);
        }

        // A skip past the snapshot is an empty page no matter what the graph holds,
        // so refreshing for it would only let a caller walk `skip` to force scans.
        if hot_tags_input.skip >= GLOBAL_HOT_TAGS_CACHE_SIZE {
            return Ok(Some(HotTags::default()));
        }

        self.refresh_hot_tags(&hot_tags_input.timeframe).await?;
        Ok(self
            .cached_hot_tags(hot_tags_input, HOT_TAGS_CACHE_PREFIX)
            .await?)
    }

    /// Scan the top [`GLOBAL_HOT_TAGS_CACHE_SIZE`] post tags and replace the cache.
    /// A result with no tags leaves the previous ranking in place.
    pub async fn refresh_hot_tags(&self, timeframe: &Timeframe) -> ModelResult<()> {
        let query_input = HotTagsInputDTO::new(
            timeframe.clone(),
            GLOBAL_HOT_TAGS_CACHE_SIZE,
            0,
            GLOBAL_HOT_TAGS_TAGGERS_LIMIT,
            Some(TaggedType::Post),
        );
        let query = queries::get::get_global_hot_tags(&query_input);
        let result = self.graph.fetch_key(query, "hot_tags").await?;
        self.write_or_preserve_hot_tags(result, timeframe, HOT_TAGS_CACHE_PREFIX)
            .await
    }

    /// A result with tags replaces both keys; anything else is a no-op.
    /// Tests pass their own `prefix` so they never touch production keys.
    async fn write_or_preserve_hot_tags(
        &self,
        result: Option<HotTags>,
        timeframe: &Timeframe,
        prefix: &str,
    ) -> ModelResult<()> {
        match result {
            Some(hot_tags) if !hot_tags.is_empty() => {
                debug!(%timeframe, count = hot_tags.len(), "Writing hot tags cache");
                self.cache_hot_tags(&hot_tags, timeframe, prefix).await?;
            }
            _ => warn!(%timeframe, "Graph returned no hot tags — previous cache left untouched"),
        }
        Ok(())
    }

    /// `None` if either key is missing. `Some([])` if both exist but this window is empty.
    async fn cached_hot_tags(
        &self,
        hot_tags_input: &HotTagsInputDTO,
        prefix: &str,
    ) -> RedisResult<Option<HotTags>> {
        let timeframe = &hot_tags_input.timeframe;
        let taggers_by_label = self.cached_hot_taggers(timeframe, prefix).await?;
        let scores = sorted_sets::get_range(
            &*self.cache,
            prefix,
            &hot_tags_key(timeframe),
            None,
            None,
            Some(hot_tags_input.skip),
            Some(hot_tags_input.limit),
            SortOrder::Descending,
        )
        .await?;

        let (Some(scores), Some(taggers_by_label)) = (scores, taggers_by_label) else {
            return Ok(None);
        };

        let hot_tags = scores
            .into_iter()
            .filter_map(|(label, score)| {
                let cached = taggers_by_label.get(&label)?;
                Some(HotTag {
                    label,
                    taggers_id: Taggers(cached.taggers.page(0, hot_tags_input.taggers_limit)),
                    tagged_count: score as u64,
                    taggers_count: cached.total,
                })
            })
            .collect();
        Ok(Some(hot_tags))
    }

    /// Overwrite taggers JSON and atomically replace the score set.
    async fn cache_hot_tags(
        &self,
        hot_tags_list: &HotTags,
        timeframe: &Timeframe,
        prefix: &str,
    ) -> RedisResult<()> {
        let scores: Vec<(f64, &str)> = hot_tags_list
            .iter()
            .map(|tag| (tag.tagged_count as f64, tag.label.as_str()))
            .collect();
        let taggers: HashMap<String, CachedTaggers> = hot_tags_list
            .iter()
            .map(|tag| {
                (
                    tag.label.clone(),
                    CachedTaggers {
                        taggers: tag.taggers_id.clone(),
                        total: tag.taggers_count,
                    },
                )
            })
            .collect();

        self.cache_hot_taggers(&HotTagsTaggers(taggers), timeframe, prefix)
            .await?;
        sorted_sets::replace(
            &*self.cache,
            prefix,
            &hot_tags_key(timeframe),
            &scores,
            Some(timeframe.to_cache_period()),
        )
        .await
    }

    /// Warm AllTime and ThisMonth from the graph.
    pub async fn reindex_hot_tags(&self) -> ModelResult<()> {
        self.refresh_hot_tags(&Timeframe::AllTime).await?;
        self.refresh_hot_tags(&Timeframe::ThisMonth).await
    }
}

fn hot_tags_key(timeframe: &Timeframe) -> String {
    format!("{}:{timeframe}", POST_HOT_TAGS.join(":"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{types::DynError, StackConfig, StackManager};

    /// Off the production `HOT_TAGS_CACHE_PREFIX` keys the API tests share.
    const TEST_PREFIX: &str = "HotTagsCacheTest";

    #[tokio_shared_rt::test(shared)]
    async fn write_or_preserve_cache_keeps_existing_ranking_on_empty_graph_result(
    ) -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let tags = TagStore::process_wide()?;
        let timeframe = Timeframe::Today;
        tags.cache_hot_tags(
            &HotTags(vec![
                hot_tag("bitcoin", 10, &["alice"]),
                hot_tag("nostr", 5, &["bob"]),
            ]),
            &timeframe,
            TEST_PREFIX,
        )
        .await?;

        tags.write_or_preserve_hot_tags(Some(HotTags::default()), &timeframe, TEST_PREFIX)
            .await?;
        assert_cached_labels(&tags, &timeframe, &["bitcoin", "nostr"]).await?;

        clear_test_cache(&tags, &timeframe).await?;
        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn write_or_preserve_cache_keeps_existing_ranking_on_none_graph_result(
    ) -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let tags = TagStore::process_wide()?;
        let timeframe = Timeframe::ThisWeek;
        tags.cache_hot_tags(
            &HotTags(vec![hot_tag("pubky", 20, &["carol"])]),
            &timeframe,
            TEST_PREFIX,
        )
        .await?;

        tags.write_or_preserve_hot_tags(None, &timeframe, TEST_PREFIX)
            .await?;
        assert_cached_labels(&tags, &timeframe, &["pubky"]).await?;

        clear_test_cache(&tags, &timeframe).await?;
        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn write_or_preserve_cache_replaces_existing_ranking_on_non_empty_graph_result(
    ) -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let tags = TagStore::process_wide()?;
        let timeframe = Timeframe::ThisMonth;
        tags.cache_hot_tags(
            &HotTags(vec![
                hot_tag("stale", 1, &["dave"]),
                hot_tag("dropped", 2, &["erin"]),
            ]),
            &timeframe,
            TEST_PREFIX,
        )
        .await?;

        tags.write_or_preserve_hot_tags(
            Some(HotTags(vec![hot_tag("fresh", 99, &["frank"])])),
            &timeframe,
            TEST_PREFIX,
        )
        .await?;
        assert_cached_labels(&tags, &timeframe, &["fresh"]).await?;

        clear_test_cache(&tags, &timeframe).await?;
        Ok(())
    }

    /// The graph caps `taggers_id` at `GLOBAL_HOT_TAGS_TAGGERS_LIMIT` but counts every
    /// distinct tagger, so `taggers_count` has to round-trip the cache on its own. Read
    /// back through `cached_hot_tags`, since deriving it from the stored sample is
    /// the regression this guards.
    #[tokio_shared_rt::test(shared)]
    async fn tagger_total_round_trips_the_cache_apart_from_the_sample() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let tags = TagStore::process_wide()?;
        let timeframe = Timeframe::AllTime;
        let mut tag = hot_tag("bitcoin", 42, &["alice", "bob"]);
        tag.taggers_count = 137;
        tags.cache_hot_tags(&HotTags(vec![tag]), &timeframe, TEST_PREFIX)
            .await?;

        let cached = read_raw_taggers(&tags, &timeframe)
            .await?
            .expect("cache taggers must exist");
        let bitcoin = cached.get("bitcoin").expect("label must be cached");
        assert_eq!(bitcoin.total, 137, "the write must persist the count");
        assert_eq!(bitcoin.taggers.len(), 2, "the sample stays as written");

        let input = HotTagsInputDTO::new(
            timeframe.clone(),
            GLOBAL_HOT_TAGS_CACHE_SIZE,
            0,
            GLOBAL_HOT_TAGS_TAGGERS_LIMIT,
            Some(TaggedType::Post),
        );
        let hot_tags = tags
            .cached_hot_tags(&input, TEST_PREFIX)
            .await?
            .expect("the snapshot must be a cache hit");
        let [read_back] = &hot_tags.0[..] else {
            panic!("expected exactly one hot tag, got: {:?}", hot_tags.0);
        };
        assert_eq!(
            read_back.taggers_count, 137,
            "the read must report the graph's count, not the sample length"
        );
        assert_eq!(read_back.taggers_id.len(), 2, "the sample is unchanged");
        assert_eq!(
            read_back.tagged_count, 42,
            "the score survives the sorted set"
        );

        clear_test_cache(&tags, &timeframe).await?;
        Ok(())
    }

    fn hot_tag(label: &str, tagged_count: u64, taggers: &[&str]) -> HotTag {
        HotTag {
            label: label.to_string(),
            taggers_id: Taggers(taggers.iter().map(|id| id.to_string()).collect()),
            tagged_count,
            taggers_count: taggers.len(),
        }
    }

    async fn assert_cached_labels(
        tags: &TagStore,
        timeframe: &Timeframe,
        expected: &[&str],
    ) -> Result<(), DynError> {
        let scores = read_raw_scores(tags, timeframe)
            .await?
            .expect("cache scores must exist");
        let taggers = read_raw_taggers(tags, timeframe)
            .await?
            .expect("cache taggers must exist");
        assert_eq!(scores.len(), expected.len());
        assert_eq!(taggers.len(), expected.len());
        for label in expected {
            assert!(
                scores.iter().any(|(cached, _)| cached == label),
                "missing {label} in scores"
            );
            assert!(taggers.get(*label).is_some(), "missing {label} in taggers");
        }
        Ok(())
    }

    async fn read_raw_scores(
        tags: &TagStore,
        timeframe: &Timeframe,
    ) -> RedisResult<Option<Vec<(String, f64)>>> {
        sorted_sets::get_range(
            &*tags.cache,
            TEST_PREFIX,
            &hot_tags_key(timeframe),
            None,
            None,
            Some(0),
            Some(GLOBAL_HOT_TAGS_CACHE_SIZE),
            SortOrder::Descending,
        )
        .await
    }

    async fn read_raw_taggers(
        tags: &TagStore,
        timeframe: &Timeframe,
    ) -> RedisResult<Option<HotTagsTaggers>> {
        tags.cached_hot_taggers(timeframe, TEST_PREFIX).await
    }

    async fn clear_test_cache(tags: &TagStore, timeframe: &Timeframe) -> RedisResult<()> {
        sorted_sets::replace(
            &*tags.cache,
            TEST_PREFIX,
            &hot_tags_key(timeframe),
            &[],
            None,
        )
        .await?;
        tags.cache_hot_taggers(&HotTagsTaggers(HashMap::new()), timeframe, TEST_PREFIX)
            .await
    }
}
