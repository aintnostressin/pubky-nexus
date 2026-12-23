use std::sync::Arc;

use crate::db::kv::{ensure_cursor_not_backwards, json, RedisResult};
use crate::db::{get_neo4j_graph, get_redis_cache, queries, Cache, Graph, GraphResult};
use crate::models::error::ModelError;
use crate::models::error::ModelResult;
use pubky_social_specs::PubkyId;
use serde::{Deserialize, Deserializer, Serialize};
use tracing::{info, warn};

/// A set of homeserver public keys forbidden from indexing and ingestion.
#[derive(Debug, Default, Clone)]
pub struct HsBlacklist(Vec<PubkyId>);

impl HsBlacklist {
    pub fn new(hs_pks: impl IntoIterator<Item = PubkyId>) -> Self {
        Self(hs_pks.into_iter().collect())
    }

    pub fn from_config(config: &crate::StackConfig) -> Self {
        Self::new(config.net.external_hs_pk_blacklist.iter().cloned())
    }

    pub fn is_blacklisted(&self, hs_id: &str) -> bool {
        self.0.iter().any(|pk| pk.as_ref() == hs_id)
    }
}

/// Represents a homeserver with its public key, URL, and cursor.
#[derive(Serialize, Deserialize, Debug)]
pub struct Homeserver {
    pub id: PubkyId,

    // Cursor lives in Redis only (not the graph). Redis snapshots can
    // lag, so a crash may lose recent advancement — the watcher then
    // resumes from whatever cursor survived in the snapshot and catches
    // up from the homeserver. We do NOT re-index from scratch on partial
    // loss; `persist_if_unknown` only re-seeds cursor=0 when the
    // Homeserver key is missing from Redis entirely (e.g. wiped volume),
    // never on a routine crash.
    #[serde(deserialize_with = "deserialize_cursor")]
    pub cursor: u64,
}

fn deserialize_cursor<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Cursor {
        Number(u64),
        String(String),
    }

    match Cursor::deserialize(deserializer)? {
        Cursor::Number(cursor) => Ok(cursor),
        Cursor::String(cursor) => cursor.parse().map_err(serde::de::Error::custom),
    }
}

impl Homeserver {
    /// Instantiates a new homeserver with default cursor
    pub fn new(id: PubkyId) -> Self {
        Homeserver { id, cursor: 0 }
    }
}

const HOMESERVER_PREFIX: &str = "Homeserver";

/// Reads and writes the homeservers Nexus indexes, and how far it read each of them.
///
/// The graph knows which homeservers there are and who they host. The cursors are in Redis
/// only: one per homeserver for its whole feed, and one per user and homeserver for the
/// homeservers read user by user.
#[derive(Clone)]
pub struct HomeserverStore {
    graph: Arc<dyn Graph>,
    pub(super) cache: Arc<dyn Cache>,
}

impl HomeserverStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self { graph, cache }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    /// `id` at `cursor`, as its feed gave it, if the stored cursor may move there.
    ///
    /// Includes a validation call to [Self::validate_cursor_change],
    /// so that callers can detect invalid cursors early.
    pub async fn at_cursor<T: Into<String>>(
        &self,
        id: PubkyId,
        cursor: T,
    ) -> ModelResult<Homeserver> {
        let cursor = cursor.into();
        let cursor = cursor.parse().map_err(|_| {
            ModelError::from_generic(format!(
                "Cannot create a homeserver from a non-numeric cursor: {cursor}"
            ))
        })?;

        self.validate_cursor_change(&id, cursor).await?;

        Ok(Homeserver { id, cursor })
    }

    /// Stores the homeserver in the graph.
    pub async fn put_to_graph(&self, homeserver: &Homeserver) -> GraphResult<()> {
        let query = queries::put::create_homeserver(&homeserver.id);
        Ok(self.graph.run(query).await?)
    }

    /// Retrieves a homeserver from Neo4j.
    ///
    /// Note that the cursor in the returned homeserver will have the default value, as it is not persisted in the graph.
    pub async fn from_graph(&self, id: &str) -> GraphResult<Option<Homeserver>> {
        let query = queries::get::get_homeserver_by_id(id);

        let maybe_id = self.graph.fetch_key(query, "id").await?;
        let maybe_hs = maybe_id.map(Homeserver::new);

        Ok(maybe_hs)
    }

    /// Retrieves the homeserver from Redis.
    pub async fn from_index(&self, id: &str) -> RedisResult<Option<Homeserver>> {
        json::get(&*self.cache, HOMESERVER_PREFIX, id, None).await
    }

    /// Stores the homeserver in Redis.
    pub async fn put_to_index(&self, homeserver: &Homeserver) -> RedisResult<()> {
        self.validate_cursor_change(&homeserver.id, homeserver.cursor)
            .await?;
        json::put(
            &*self.cache,
            HOMESERVER_PREFIX,
            &homeserver.id,
            homeserver,
            None,
            None,
        )
        .await
    }

    async fn validate_cursor_change(&self, id: &PubkyId, new_cursor: u64) -> RedisResult<()> {
        // Read-then-write is non-atomic but race-free: a given HS is only ever written by one
        // processor run at a time, as the watcher waits for each run to end before the next.
        if let Some(existing) = self.from_index(id).await? {
            ensure_cursor_not_backwards(new_cursor, existing.cursor)?;
        }

        Ok(())
    }

    pub async fn by_id(&self, homeserver_id: PubkyId) -> ModelResult<Option<Homeserver>> {
        // No graph fallback. A cache miss (or a Redis read error silently
        // surfaced as `Ok(None)` by `json::get`) is treated as a failure
        // and propagated to the caller, which puts the homeserver into
        // backoff. The previous behaviour rebuilt from the graph (which
        // does not store the cursor) and wrote cursor=0 back to Redis,
        // silently overwriting the real value on a transient Redis hiccup.
        Ok(self.from_index(&homeserver_id).await?)
    }

    /// Ensures the homeserver is recorded in both the graph and the index.
    ///
    /// - First-time install (missing from both): writes a fresh
    ///   [`Homeserver::new`] to graph and index.
    /// - Asymmetric state (present in graph, missing from index): re-seeds the
    ///   index with the default cursor and logs a warning. This is the
    ///   self-heal path for a wiped Redis volume sitting alongside a persisted
    ///   Neo4j volume — common in dev/testnet workflows where operators tear
    ///   down one store but not the other. The watcher will then re-index
    ///   from `cursor=0`, which is the same recovery the system performs
    ///   after a Redis crash by design.
    /// - Both already present: no-op.
    ///
    /// Safe to call repeatedly. Relies on `from_index` returning a
    /// reliable `Ok(None)` for genuine cache misses; if the read errors, the
    /// error propagates and the re-seed never fires.
    pub async fn persist_if_unknown(&self, homeserver_id: PubkyId) -> ModelResult<()> {
        let in_graph = self.from_graph(&homeserver_id).await?.is_some();
        let in_index = self.from_index(&homeserver_id).await?.is_some();

        if in_graph && in_index {
            return Ok(());
        }

        let homeserver = Homeserver::new(homeserver_id.clone());

        if !in_graph {
            info!("Persisting new homeserver to graph: {homeserver_id}");
            self.put_to_graph(&homeserver).await?;
        }

        if !in_index {
            if in_graph {
                warn!(
                    "Homeserver {homeserver_id} present in graph but missing from index; \
                     re-seeding index with default cursor — watcher will re-index from 0"
                );
            } else {
                info!("Persisting new homeserver to index: {homeserver_id}");
            }
            self.put_to_index(&homeserver).await?;
        }

        Ok(())
    }

    /// Returns all HS IDs with at least one active user, ordered by aggregate
    /// hosted trust descending, then by user count. Ties are in no particular
    /// order.
    ///
    /// Callers truncate this list, so the order decides which homeservers are
    /// polled at all. With no seed set configured nothing carries trust and the
    /// order falls through to user count, which is what it has always been.
    ///
    /// # Returns
    /// A list of active homeserver IDs.
    pub async fn active(&self) -> GraphResult<Vec<String>> {
        let query = queries::get::get_all_homeservers_with_active_users();
        let maybe_hs_ids = self.graph.fetch_key(query, "homeservers_list").await?;
        Ok(maybe_hs_ids.unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use pubky::Keypair;
    use pubky_social_specs::PubkyId;

    use crate::db::kv::RedisError;
    use crate::{types::DynError, StackConfig, StackManager};

    use super::*;

    #[test]
    fn test_deserialize_cursor_from_string() {
        let id = PubkyId::from(Keypair::random().public_key());
        for (cursor, expected) in [("\"0000000000000\"", 0), ("\"42\"", 42)] {
            let json = format!(r#"{{"id":"{id}","cursor":{cursor}}}"#);
            let homeserver: Homeserver = serde_json::from_str(&json).unwrap();

            assert_eq!(homeserver.cursor, expected);
        }
    }

    #[test]
    fn test_deserialize_cursor_from_number() {
        let id = PubkyId::from(Keypair::random().public_key());
        for (cursor, expected) in [("0", 0), ("1234567890123", 1_234_567_890_123)] {
            let json = format!(r#"{{"id":"{id}","cursor":{cursor}}}"#);
            let homeserver: Homeserver = serde_json::from_str(&json).unwrap();

            assert_eq!(homeserver.cursor, expected);
        }
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_put_to_get_from_graph() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let keys = Keypair::random();
        let id = PubkyId::from(keys.public_key());

        let hs = Homeserver::new(id.clone());
        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store
            .put_to_graph(&hs)
            .await
            .expect("Failed to put homeserver to graph");

        let hs_from_graph = homeserver_store
            .from_graph(&id)
            .await
            .ok()
            .flatten()
            .expect("Failed to get homeserver from graph");

        assert_eq!(id, hs_from_graph.id);

        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_put_to_get_from_index() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let keys = Keypair::random();
        let id = PubkyId::from(keys.public_key());

        let hs = Homeserver::new(id.clone());
        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store
            .put_to_index(&hs)
            .await
            .expect("Failed to put homeserver to index");

        let hs_from_index = homeserver_store
            .from_index(&id)
            .await
            .ok()
            .flatten()
            .expect("Failed to get homeserver from index");

        assert_eq!(id, hs_from_index.id);

        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_cursor_forwards_accepted() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let id = PubkyId::from(Keypair::random().public_key());
        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store
            .put_to_index(&homeserver_store.at_cursor(id.clone(), "100").await?)
            .await?;
        homeserver_store
            .put_to_index(&homeserver_store.at_cursor(id.clone(), "200").await?)
            .await?;

        let homeserver = homeserver_store
            .from_index(&id)
            .await?
            .expect("homeserver should be in the index");
        assert_eq!(homeserver.cursor, 200);

        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_cursor_backwards_rejected_by_put_to_index() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let id = PubkyId::from(Keypair::random().public_key());
        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store
            .put_to_index(&homeserver_store.at_cursor(id.clone(), "500").await?)
            .await?;

        let err = homeserver_store
            .put_to_index(&Homeserver {
                id: id.clone(),
                cursor: 100,
            })
            .await
            .expect_err("backward cursor must be rejected");
        assert!(matches!(err, RedisError::InvalidInput(_)));

        let homeserver = homeserver_store
            .from_index(&id)
            .await?
            .expect("homeserver should remain in the index");
        assert_eq!(homeserver.cursor, 500);

        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_cursor_backwards_rejected_by_at_cursor() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let id = PubkyId::from(Keypair::random().public_key());
        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store
            .put_to_index(&homeserver_store.at_cursor(id.clone(), "300").await?)
            .await?;

        let err = homeserver_store
            .at_cursor(id.clone(), "50")
            .await
            .expect_err("backward cursor must be rejected");
        assert!(matches!(
            err,
            ModelError::KvOperationFailed(RedisError::InvalidInput(_))
        ));

        let homeserver = homeserver_store.at_cursor(id, "400").await?;
        assert_eq!(homeserver.cursor, 400);

        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_cursor_equal_value_accepted() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let id = PubkyId::from(Keypair::random().public_key());
        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store
            .put_to_index(&homeserver_store.at_cursor(id.clone(), "200").await?)
            .await?;
        homeserver_store
            .put_to_index(&homeserver_store.at_cursor(id.clone(), "200").await?)
            .await?;

        let homeserver = homeserver_store
            .from_index(&id)
            .await?
            .expect("homeserver should be in the index");
        assert_eq!(homeserver.cursor, 200);

        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_persist_if_unknown_first_time_install_writes_both() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let keys = Keypair::random();
        let id = PubkyId::try_from(&keys.public_key().to_z32())?;

        let homeserver_store = HomeserverStore::process_wide()?;
        homeserver_store.persist_if_unknown(id.clone()).await?;

        assert!(homeserver_store.from_graph(&id).await?.is_some());
        assert!(homeserver_store.from_index(&id).await?.is_some());
        Ok(())
    }

    // Regression test for the docker-testnet asymmetric-storage scenario:
    // graph volume persisted, Redis volume wiped. Before this fix, watcher
    // looped on "Homeserver not found" forever because get_by_id only reads
    // the index and persist_if_unknown only wrote when the graph was empty.
    #[tokio_shared_rt::test(shared)]
    async fn test_persist_if_unknown_reseeds_index_when_only_graph_has_it() -> Result<(), DynError>
    {
        StackManager::setup(&StackConfig::default()).await?;

        let keys = Keypair::random();
        let id = PubkyId::try_from(&keys.public_key().to_z32())?;

        let homeserver_store = HomeserverStore::process_wide()?;
        // Simulate "graph persisted, Redis wiped": write to graph only.
        homeserver_store
            .put_to_graph(&Homeserver::new(id.clone()))
            .await?;
        assert!(
            homeserver_store.from_index(&id).await?.is_none(),
            "precondition: index should be empty for a fresh keypair"
        );

        homeserver_store.persist_if_unknown(id.clone()).await?;

        let from_index = homeserver_store
            .from_index(&id)
            .await?
            .expect("index should be re-seeded after persist_if_unknown");
        assert_eq!(from_index.id, id);
        assert_eq!(from_index.cursor, 0);
        Ok(())
    }

    #[tokio_shared_rt::test(shared)]
    async fn test_persist_if_unknown_is_noop_when_both_present() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let keys = Keypair::random();
        let id = PubkyId::try_from(&keys.public_key().to_z32())?;

        let homeserver_store = HomeserverStore::process_wide()?;
        // Seed both stores with a non-default cursor to prove the no-op
        // branch doesn't overwrite an existing index entry.
        homeserver_store
            .put_to_graph(&Homeserver::new(id.clone()))
            .await?;
        homeserver_store
            .put_to_index(
                &homeserver_store
                    .at_cursor(id.clone(), "1234567890123")
                    .await?,
            )
            .await?;

        homeserver_store.persist_if_unknown(id.clone()).await?;

        let from_index = homeserver_store
            .from_index(&id)
            .await?
            .expect("index entry should still be present");
        assert_eq!(
            from_index.cursor, 1_234_567_890_123,
            "existing cursor must not be overwritten"
        );
        Ok(())
    }
}
