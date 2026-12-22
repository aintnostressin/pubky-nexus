use super::error::RedisResult;
use async_trait::async_trait;
use deadpool_redis::Connection;

/// The Redis cache, over one connection pool: what [`Graph`](crate::db::Graph) is for Neo4j.
///
/// A store that reads Redis is built on it, so that it uses the connections it is given and
/// not the process-wide ones of [`get_redis_conn`](crate::db::get_redis_conn).
#[async_trait]
pub trait Cache: Send + Sync {
    /// Takes a connection from the pool, waiting for one while all are in use.
    async fn connection(&self) -> RedisResult<Connection>;
}
