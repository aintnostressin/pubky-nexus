use super::connectors::{get_neo4j_graph, Neo4jConnector};
use super::graph::{GraphOps, GraphResult, Query};
use super::DatabaseConfig;
use crate::types::DynError;
use futures::TryStreamExt;
use neo4rs::Row;
use std::sync::Arc;

/// A handle to the databases with a connection pool of its own. Clones share that pool.
///
/// It connects and runs queries, and knows nothing of what is stored: the stores, such as
/// [`FileStore`](crate::models::file::FileStore), are built on it. A service that must not
/// compete with another for connections calls [`Db::connect`] once and builds its stores on
/// the result.
///
/// It holds the graph alone: no store built on it reads Redis yet.
#[derive(Clone)]
pub struct Db {
    graph: Arc<dyn GraphOps>,
}

impl Db {
    /// Opens a pool of its own and checks that the server answers.
    ///
    /// Applies no constraints or indexes: [`StackManager::setup`](crate::StackManager::setup)
    /// does, once per process.
    pub async fn connect(config: &DatabaseConfig) -> Result<Self, DynError> {
        let graph = Neo4jConnector::connect(&config.neo4j).await?.graph();
        Ok(Self { graph })
    }

    /// The process-wide pool that [`StackManager::setup`](crate::StackManager::setup) opened,
    /// for the code that has no [`Db`] handed to it.
    pub fn shared() -> GraphResult<Self> {
        Ok(Self {
            graph: get_neo4j_graph()?,
        })
    }

    /// Runs a query whose rows nobody needs.
    pub(crate) async fn run(&self, query: Query) -> GraphResult<()> {
        self.graph.run(query).await.map_err(Into::into)
    }

    /// Runs a query and collects its rows.
    pub(crate) async fn fetch_all_rows(&self, query: Query) -> GraphResult<Vec<Row>> {
        let rows = self.graph.execute(query).await?;
        rows.try_collect().await.map_err(Into::into)
    }
}
