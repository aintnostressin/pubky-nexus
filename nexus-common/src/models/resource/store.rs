use std::sync::Arc;

use crate::db::{get_neo4j_graph, Graph};
use crate::models::error::ModelResult;
use crate::models::event::EventStore;

/// Reads and writes external resources: their tags, and the social posts that reference them.
///
/// The graph is the only place that holds them. What a post's references gain or lose is also
/// appended to the resource changes feed, through an [`EventStore`].
#[derive(Clone)]
pub struct ResourceStore {
    pub(super) graph: Arc<dyn Graph>,
    pub(super) event_store: EventStore,
}

impl ResourceStore {
    pub fn new(graph: Arc<dyn Graph>, event_store: EventStore) -> Self {
        Self { graph, event_store }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, EventStore::process_wide()?))
    }
}
