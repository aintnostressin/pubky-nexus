use crate::db::kv::json;
use crate::db::kv::sorted_sets::{self, SORTED_PREFIX};
use crate::db::{get_neo4j_graph, get_redis_cache, Cache, Graph};
use crate::models::error::ModelResult;
use crate::models::tag::TagStore;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::Arc;

/// Under which the details of each post are cached, as the post content search indexes them.
pub const POST_DETAILS_PREFIX: &str = "Post:Details";

/// Reads and writes the posts: the `:Post` nodes with their edges and the users' bookmarks in the
/// [`Graph`] and, in the [`Cache`], a copy of each and the lists the post is in (the timelines,
/// its author's posts or replies, its parent's replies, the bookmarks, the labels).
///
/// The write of a post and of its place in a list go together, so both are here; the streams
/// that page through the lists only read them. The tags of a [`super::PostView`] come from a
/// [`TagStore`] over the same connections.
#[derive(Clone)]
pub struct PostStore {
    pub(super) graph: Arc<dyn Graph>,
    pub(super) cache: Arc<dyn Cache>,
    pub(super) tag_store: TagStore,
}

impl PostStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self {
            tag_store: TagStore::new(graph.clone(), cache.clone()),
            graph,
            cache,
        }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    pub(super) async fn cached<T: DeserializeOwned + Send + Sync>(
        &self,
        prefix: &str,
        key_parts: &[&str],
    ) -> ModelResult<Option<T>> {
        Ok(json::get(&*self.cache, prefix, &key_parts.join(":"), None).await?)
    }

    /// Caches `value` for `ttl` seconds, or until it is dropped.
    pub(super) async fn cache_json<T: Serialize + Send + Sync>(
        &self,
        prefix: &str,
        key_parts: &[&str],
        value: &T,
        ttl: Option<i64>,
    ) -> ModelResult<()> {
        let key = key_parts.join(":");
        Ok(json::put(&*self.cache, prefix, &key, value, None, ttl).await?)
    }

    pub(super) async fn drop_cached(&self, prefix: &str, key_parts: &[&str]) -> ModelResult<()> {
        self.drop_cached_many(prefix, &[key_parts]).await
    }

    pub(super) async fn drop_cached_many(&self, prefix: &str, keys: &[&[&str]]) -> ModelResult<()> {
        // Redis rejects DEL with no keys.
        if keys.is_empty() {
            return Ok(());
        }
        let keys: Vec<String> = keys.iter().map(|parts| parts.join(":")).collect();
        Ok(json::del_multiple(&*self.cache, prefix, &keys).await?)
    }

    /// Puts `member` in the sorted set at `key_parts`, or moves it to `score`.
    pub(super) async fn add_to_list(
        &self,
        key_parts: &[&str],
        score: f64,
        member: &str,
    ) -> ModelResult<()> {
        let key = key_parts.join(":");
        Ok(sorted_sets::put(&*self.cache, SORTED_PREFIX, &key, &[(score, member)], None).await?)
    }

    pub(super) async fn remove_from_list(
        &self,
        key_parts: &[&str],
        member: &str,
    ) -> ModelResult<()> {
        let key = key_parts.join(":");
        Ok(sorted_sets::del(&*self.cache, SORTED_PREFIX, &key, &[member]).await?)
    }

    pub(super) async fn is_in_list(&self, key_parts: &[&str], member: &str) -> ModelResult<bool> {
        let key = key_parts.join(":");
        let score = sorted_sets::check_member(&*self.cache, SORTED_PREFIX, &key, member).await?;
        Ok(score.is_some())
    }
}
