use super::{
    store::TagStore,
    stream::{HOT_TAGS_CACHE_PREFIX, POST_HOT_TAGS},
    Taggers as TaggersType,
};
use crate::db::kv::{json, RedisResult};
use crate::db::{queries, GraphResult};
use crate::models::error::ModelResult;
use crate::types::{StreamReach, Timeframe};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, ops::Deref};
use utoipa::ToSchema;

/// Versioned: `Taggers` holds the pre-[`CachedTaggers`] shape, a bare id array per
/// label, which this type cannot deserialize. A new segment lets those keys age out
/// on their own TTL instead of erroring every read until they do.
const TAGGERS_INDEX: &str = "TaggersV2";

#[derive(Serialize, Deserialize, Debug, ToSchema, Clone)]
pub struct Taggers(pub TaggersType);

impl Deref for Taggers {
    type Target = TaggersType;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<[String]> for Taggers {
    fn as_ref(&self) -> &[String] {
        &self.0
    }
}

/// One label's cached taggers. `total` is the graph's distinct tagger count, which
/// can exceed `taggers.len()`: the list is a sample capped at write time, so it
/// cannot stand in for the count.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CachedTaggers {
    pub taggers: Taggers,
    pub total: usize,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct HotTagsTaggers(pub HashMap<String, CachedTaggers>);

impl Deref for HotTagsTaggers {
    type Target = HashMap<String, CachedTaggers>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Taggers {
    /// Slice a cached tagger list. Used by both the taggers route and hot-tag reconstruction.
    pub fn page(&self, skip: usize, limit: usize) -> TaggersType {
        self.iter().skip(skip).take(limit).cloned().collect()
    }
}

impl TagStore {
    /// Cached taggers map for one timeframe
    pub(super) async fn cached_hot_taggers(
        &self,
        timeframe: &Timeframe,
        prefix: &str,
    ) -> RedisResult<Option<HotTagsTaggers>> {
        json::get(&*self.cache, prefix, &taggers_key(timeframe), None).await
    }

    /// Overwrites the timeframe's taggers JSON and arms its TTL.
    pub(super) async fn cache_hot_taggers(
        &self,
        taggers: &HotTagsTaggers,
        timeframe: &Timeframe,
        prefix: &str,
    ) -> RedisResult<()> {
        json::put(
            &*self.cache,
            prefix,
            &taggers_key(timeframe),
            taggers,
            None,
            Some(timeframe.to_cache_period()),
        )
        .await
    }

    /// Who used the label on any post. Global taggers come from the hot-tags cache; reach-scoped
    /// taggers hit the graph.
    /// This does not warm the cache: a miss returns `None` until hot tags write it.
    pub async fn global_taggers(
        &self,
        label: &str,
        user_id: Option<&str>,
        reach: Option<StreamReach>,
        skip: usize,
        limit: usize,
        timeframe: Timeframe,
    ) -> ModelResult<Option<TaggersType>> {
        Ok(match user_id {
            None => {
                self.global_taggers_from_cache(label, skip, limit, &timeframe)
                    .await?
            }
            Some(user_id) => {
                let reach = reach.unwrap_or(StreamReach::Following);
                self.global_taggers_by_reach(label, user_id, reach, skip, limit)
                    .await?
            }
        })
    }

    /// Page of taggers for `label` from the cached map, if that timeframe key exists.
    async fn global_taggers_from_cache(
        &self,
        label: &str,
        skip: usize,
        limit: usize,
        timeframe: &Timeframe,
    ) -> RedisResult<Option<TaggersType>> {
        let by_label = self
            .cached_hot_taggers(timeframe, HOT_TAGS_CACHE_PREFIX)
            .await?;
        Ok(by_label.and_then(|by_label| {
            by_label
                .get(label)
                .map(|cached| cached.taggers.page(skip, limit))
        }))
    }

    async fn global_taggers_by_reach(
        &self,
        label: &str,
        user_id: &str,
        reach: StreamReach,
        skip: usize,
        limit: usize,
    ) -> GraphResult<Option<TaggersType>> {
        let query = queries::get::get_tag_taggers_by_reach(label, user_id, reach, skip, limit);
        self.graph.fetch_key(query, "tagger_ids").await
    }
}

fn taggers_key(timeframe: &Timeframe) -> String {
    format!("{}:{TAGGERS_INDEX}:{timeframe}", POST_HOT_TAGS.join(":"))
}
