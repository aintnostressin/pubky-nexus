use crate::db::graph::Query;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tracing::{debug, info};

use crate::db::graph::error::{GraphError, GraphResult};
use crate::db::graph::{Graph, InstrumentedGraph, Neo4jGraph};
use crate::db::setup::setup_graph;
use crate::db::{redact_url, Neo4JConfig};
use crate::types::DynError;

pub struct Neo4jConnector {
    graph: Arc<dyn Graph>,
}

impl Neo4jConnector {
    /// Initialize and register the global Neo4j connector and verify connectivity
    pub async fn init(neo4j_config: &Neo4JConfig) -> Result<(), DynError> {
        let neo4j_connector = Neo4jConnector::connect(neo4j_config).await?;

        match NEO4J_CONNECTOR.set(neo4j_connector) {
            Err(_) => debug!("Neo4jConnector was already set"),
            Ok(()) => info!(
                "Neo4jConnector successfully set up on {}",
                redact_url(&neo4j_config.uri)
            ),
        }

        // Set Neo4J graph data constraints
        setup_graph().await?;
        Ok(())
    }

    /// Opens a connection pool and verifies connectivity, without registering it globally.
    ///
    /// Applies no constraints or indexes: [`Neo4jConnector::init`] does, once per process.
    pub async fn connect(neo4j_config: &Neo4JConfig) -> Result<Self, DynError> {
        let neo4j_connector = Neo4jConnector::new_connection(neo4j_config).await?;

        // Only the redacted URI may reach logs and errors
        neo4j_connector.ping(&redact_url(&neo4j_config.uri)).await?;
        Ok(neo4j_connector)
    }

    pub fn graph(&self) -> Arc<dyn Graph> {
        self.graph.clone()
    }

    /// Create and return a new connector after defining a database connection
    async fn new_connection(config: &Neo4JConfig) -> GraphResult<Self> {
        let neo4j_graph = neo4rs::Graph::new(&config.uri, &config.user, &config.password).await?;
        let graph = Neo4jGraph::new(neo4j_graph);

        // Always wrap with InstrumentedGraph to collect OpenTelemetry metrics.
        // slow_query_threshold is None when slow-query logging is disabled.
        let graph: Arc<dyn Graph> = Arc::new(
            InstrumentedGraph::new(graph)
                .with_slow_query_threshold(
                    config
                        .slow_query_logging_threshold_ms
                        .map(Duration::from_millis),
                )
                .with_log_cypher(config.slow_query_logging_include_cypher),
        );

        info!(
            slow_query_logging_threshold_ms = ?config.slow_query_logging_threshold_ms,
            slow_query_logging_include_cypher = config.slow_query_logging_include_cypher,
            "Created Neo4j connector"
        );
        Ok(Neo4jConnector { graph })
    }

    /// Perform a health-check PING over the Bolt protocol to the Neo4j server
    async fn ping(&self, neo4j_uri: &str) -> Result<(), DynError> {
        if let Err(neo4j_err) = self.graph.run(Query::new("ping", "RETURN 1")).await {
            return Err(format!("Failed to PING to Neo4j at {neo4j_uri}, {neo4j_err}").into());
        }

        info!("Bolt protocol health-check PING to Neo4j succeeded; server is responsive at {neo4j_uri}");
        Ok(())
    }
}

/// Helper to retrieve a Neo4j graph connection.
pub fn get_neo4j_graph() -> GraphResult<Arc<dyn Graph>> {
    NEO4J_CONNECTOR
        .get()
        .ok_or(GraphError::ConnectionNotInitialized)
        .map(Neo4jConnector::graph)
}

pub static NEO4J_CONNECTOR: OnceLock<Neo4jConnector> = OnceLock::new();
