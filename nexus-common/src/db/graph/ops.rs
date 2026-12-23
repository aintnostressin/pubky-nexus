use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use neo4rs::Row;
use serde::de::DeserializeOwned;

use super::error::GraphResult;
use super::exec::OperationOutcome;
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

    /// Executes a query and returns its first row.
    async fn fetch_row(&self, query: Query) -> GraphResult<Option<Row>> {
        let mut rows = self.execute(query).await?;
        rows.try_next().await.map_err(Into::into)
    }
}

impl dyn Graph + '_ {
    /// The value of type T under `key` in the first row of a query's result.
    pub async fn fetch_key<T>(&self, query: Query, key: &str) -> GraphResult<Option<T>>
    where
        // Key point: DeserializeOwned ensures we can deserialize into any type that implements it
        T: DeserializeOwned + Send + Sync,
    {
        let Some(row) = self.fetch_row(query).await? else {
            return Ok(None);
        };

        row.get(key)
            .map(Some)
            .map_err(Into::into)
            .inspect_err(|e| tracing::error!("Failed to get {key} from query result: {e}"))
    }

    /// Executes a graph query expected to return exactly one row containing a boolean column named
    /// "flag". Interprets the boolean as follows:
    ///
    /// - `true` => Returns [`OperationOutcome::Updated`]
    /// - `false` => Returns [`OperationOutcome::CreatedOrDeleted`]
    ///
    /// If no rows are returned, this function returns [`OperationOutcome::MissingDependency`], typically
    /// indicating a missing dependency or an unmatched query condition.
    pub async fn run_operation(&self, query: Query) -> GraphResult<OperationOutcome> {
        // The "flag" field indicates a specific condition in the query
        match self.fetch_key(query, "flag").await? {
            Some(true) => Ok(OperationOutcome::Updated),
            Some(false) => Ok(OperationOutcome::CreatedOrDeleted),
            None => Ok(OperationOutcome::MissingDependency),
        }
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
