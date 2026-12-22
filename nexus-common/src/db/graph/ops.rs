use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use neo4rs::Row;

use super::error::GraphResult;
use super::query::Query;

/// The graph database, over one connection pool.
///
/// Callers depend on this trait, not the concrete implementations. The stores, such as
/// [`FileStore`](crate::models::file::FileStore), are built on it. A service that must not
/// compete with another for connections opens its own with
/// [`Neo4jConnector::connect`](crate::db::Neo4jConnector::connect).
#[async_trait]
pub trait Graph: Send + Sync {
    /// Execute query, return boxed row stream.
    async fn execute(
        &self,
        query: Query,
    ) -> neo4rs::Result<BoxStream<'static, Result<Row, neo4rs::Error>>>;

    /// Fire-and-forget query execution.
    async fn run(&self, query: Query) -> neo4rs::Result<()>;

    /// Executes a query and collects its rows.
    async fn fetch_all_rows(&self, query: Query) -> GraphResult<Vec<Row>> {
        let rows = self.execute(query).await?;
        rows.try_collect().await.map_err(Into::into)
    }
}

/// Thin wrapper around `neo4rs::Graph` implementing `Graph` without any observability overhead.
#[derive(Clone)]
pub struct Neo4jGraph {
    inner: neo4rs::Graph,
}

impl Neo4jGraph {
    pub fn new(graph: neo4rs::Graph) -> Self {
        Self { inner: graph }
    }
}

#[async_trait]
impl Graph for Neo4jGraph {
    async fn execute(
        &self,
        query: Query,
    ) -> neo4rs::Result<BoxStream<'static, Result<Row, neo4rs::Error>>> {
        let stream = self
            .inner
            .execute(query.into())
            .await?
            .into_stream()
            .map_err(Into::into)
            .boxed();
        Ok(stream)
    }

    async fn run(&self, query: Query) -> neo4rs::Result<()> {
        self.inner.run(query.into()).await
    }
}
