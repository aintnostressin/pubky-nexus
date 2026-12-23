use std::sync::Arc;

use tracing::error;

use super::EventLine;
use crate::db::kv::lists;
use crate::db::{get_neo4j_graph, get_redis_cache, Cache, Graph};
use crate::models::error::ModelResult;

/// Appends to the two feeds the API serves and reads them: the event lines as the homeservers
/// sent them, and the [resource changes](super::resource_changes) derived from them.
///
/// Redis holds both. The graph is read only to rebuild the resource changes.
#[derive(Clone)]
pub struct EventStore {
    pub(super) graph: Arc<dyn Graph>,
    pub(super) cache: Arc<dyn Cache>,
}

impl EventStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self { graph, cache }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    #[tracing::instrument(name = "event.index.write", skip_all)]
    pub async fn append(&self, line: &EventLine) -> ModelResult<()> {
        Ok(lists::put(
            &*self.cache,
            EventLine::PREFIX,
            EventLine::LIST,
            &[line.as_str()],
        )
        .await?)
    }

    /// At most `limit` lines from the offset `cursor` on, and the offset after the last of them.
    pub async fn lines(
        &self,
        cursor: Option<u64>,
        limit: usize,
    ) -> ModelResult<(Vec<String>, u64)> {
        let start = cursor.unwrap_or(0);
        let start_u = usize::try_from(start).unwrap_or(usize::MAX);
        let events = lists::get_range(
            &*self.cache,
            EventLine::PREFIX,
            EventLine::LIST,
            Some(start_u),
            Some(limit),
        )
        .await
        .inspect_err(|error| {
            error!("IndexReadFailed: Failed to read from list due to Redis error: {error}")
        })?
        .unwrap_or_default();

        let next_cursor = start + events.len() as u64;
        Ok((events, next_cursor))
    }
}
