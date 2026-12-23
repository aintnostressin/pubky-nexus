use crate::db::kv::setup::setup_cache_on;
use crate::db::kv::{Cache, RedisError, RedisResult};
use crate::db::redact_url;
use crate::types::DynError;
use async_trait::async_trait;
use deadpool_redis::{Config, Connection, Pool, Runtime};
use std::fmt;
use std::sync::{Arc, OnceLock};
use tracing::{debug, info};

#[derive(Clone)]
pub struct RedisConnector {
    pool: Pool,
}

impl RedisConnector {
    /// Initialize and register the global Redis connector
    pub async fn init(redis_uri: &str) -> Result<(), DynError> {
        let redis_connector = RedisConnector::connect(redis_uri).await?;

        // Apply the search schema on this pool before registering the connector,
        // so a failed FT.CREATE leaves the global slot empty and a later init can
        // still succeed with a different URI.
        {
            let mut conn = redis_connector.connection().await?;
            setup_cache_on(&mut conn).await?;
        }

        match REDIS_CONNECTOR.set(redis_connector) {
            Err(e) => debug!("RedisConnector was already set: {:?}", e),
            Ok(()) => info!(
                "RedisConnector successfully set up on {}",
                redact_url(redis_uri)
            ),
        }
        Ok(())
    }

    /// Opens a connection pool and verifies connectivity, without registering it globally.
    ///
    /// Applies no search schema: [`RedisConnector::init`] does, once per process.
    pub async fn connect(redis_uri: &str) -> Result<Self, DynError> {
        let redis_connector = RedisConnector::new_connection(redis_uri)
            .await
            .expect("Failed to connect to Redis");

        // Only the redacted URI may reach logs and errors
        redis_connector.ping(&redact_url(redis_uri)).await?;
        Ok(redis_connector)
    }

    /// Creates a new RedisConnector instance by building a connection pool using the provided URI.
    async fn new_connection(uri: &str) -> Result<Self, DynError> {
        // Create the deadpool-redis configuration from the URI.
        let cfg = Config::from_url(uri.to_string());

        // Create the connection pool. We use the Tokio runtime.
        let pool = cfg.create_pool(Some(Runtime::Tokio1))?;
        Ok(Self { pool })
    }

    /// Perform a health-check PING against the Redis server
    async fn ping(&self, redis_uri: &str) -> Result<(), DynError> {
        let redis_conn = self.pool.get().await;
        match redis_conn {
            Ok(_) => info!(
                "Redis health check PING succeeded; server at {} is reachable",
                redis_uri
            ),
            Err(_) => return Err(format!("Failed to PING to Redis at {redis_uri}").into()),
        }
        Ok(())
    }
}

#[async_trait]
impl Cache for RedisConnector {
    async fn connection(&self) -> RedisResult<Connection> {
        self.pool
            .get()
            .await
            .map_err(|e| RedisError::ConnectionPoolError(Box::new(e)))
    }
}

impl fmt::Debug for RedisConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisConnector")
            .field("pool", &"deadpool_redis::Pool")
            .finish()
    }
}

/// Global RedisConnector instance.
/// Make sure to initialize this once when your application starts.
pub static REDIS_CONNECTOR: OnceLock<RedisConnector> = OnceLock::new();

/// The process-wide [`Cache`], for what is not on a store with one of its own.
pub fn get_redis_cache() -> RedisResult<Arc<dyn Cache>> {
    let connector = REDIS_CONNECTOR
        .get()
        .ok_or(RedisError::ConnectionNotInitialized)?;
    Ok(Arc::new(connector.clone()))
}

/// Retrieves a connection from the process-wide [`Cache`].
pub async fn get_redis_conn() -> RedisResult<Connection> {
    get_redis_cache()?.connection().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn init_error_does_not_leak_the_credentials() {
        // Nothing listens on port 1, so the health-check PING fails
        let err = RedisConnector::init("redis://default:s3cret@127.0.0.1:1")
            .await
            .unwrap_err()
            .to_string();

        assert!(!err.contains("s3cret"), "credentials leaked: {err}");
        assert!(err.contains("redis://***@127.0.0.1:1"), "got: {err}");
    }
}
