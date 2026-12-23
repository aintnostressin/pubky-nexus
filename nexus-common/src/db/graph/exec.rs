use super::query::Query;
use crate::db::{get_neo4j_graph, graph::error::GraphResult};
use neo4rs::Row;
use serde::de::DeserializeOwned;

/// Represents the outcome of a mutation-like query in the graph database.
#[derive(Debug)]
pub enum OperationOutcome {
    /// The query found and updated an existing node/relationship.
    Updated,
    /// This variant represents a structural mutation where the node/relationship
    /// did not exist before the operation (creation) or no longer exists after the operation (deletion)
    CreatedOrDeleted,
    /// A required node/relationship was not found, indicating a missing dependency
    /// (often due to the node/relationship not yet being indexed or otherwise unavailable).
    MissingDependency,
}

/// Runs a query whose one row says what it did, on the process-wide graph: see `run_operation`
/// of [`Graph`](crate::db::Graph).
pub async fn execute_graph_operation(query: Query) -> GraphResult<OperationOutcome> {
    get_neo4j_graph()?.run_operation(query).await
}

/// Exec a fire-and-forget graph query (no rows needed).
pub async fn exec_single_row(query: Query) -> GraphResult<()> {
    get_neo4j_graph()?.run(query).await.map_err(Into::into)
}

pub async fn fetch_row_from_graph(query: Query) -> GraphResult<Option<Row>> {
    get_neo4j_graph()?.fetch_row(query).await
}

pub async fn fetch_all_rows_from_graph(query: Query) -> GraphResult<Vec<Row>> {
    get_neo4j_graph()?.fetch_all_rows(query).await
}

/// Fetch the value of type T mapped to a specific key from the first row of a graph query's result
pub async fn fetch_key_from_graph<T>(query: Query, key: &str) -> GraphResult<Option<T>>
where
    T: DeserializeOwned + Send + Sync,
{
    get_neo4j_graph()?.fetch_key(query, key).await
}
