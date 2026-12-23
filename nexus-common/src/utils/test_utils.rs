//! # Test Utilities
//!
//! Shared helpers for unit and integration tests.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};

use tokio::sync::oneshot;

use pubky::pkarr::dns::{rdata::SVCB, Name};
use pubky::pkarr::{SignedPacket, Timestamp};
use pubky::{Keypair, PublicKey};
use pubky_social_specs::PubkyId;

use crate::db::kv::sorted_sets::{self, SORTED_PREFIX};
use crate::db::kv::{RedisError, RedisResult};
use crate::db::{
    get_redis_cache, Cache, DatabaseConfig, Graph, Neo4JConfig, Neo4jConnector, RedisConnector,
};
use crate::models::error::{ModelError, ModelResult};
use crate::models::homeserver::HomeserverStore;
use crate::models::user::{PubkyConnectorResolver, UserIngestor, UserStore};

/// Authors whose resource changes feed del lines fail right after they are appended: see
/// [`fail_feed_dels_after_append`].
static FEED_DEL_FAULTS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

/// Makes every del line of `author` appended to the resource changes feed report a Redis
/// error once it is in the list, as a handler that stops between its append and its graph
/// delete does, until it is called again with `fail` false.
pub fn fail_feed_dels_after_append(author: &str, fail: bool) {
    let mut faults = FEED_DEL_FAULTS.lock().unwrap();
    if fail {
        faults.insert(author.to_string());
    } else {
        faults.remove(author);
    }
}

/// The error [`fail_feed_dels_after_append`] injects for `author`, if any.
pub(crate) fn feed_del_fault(author: &str) -> RedisResult<()> {
    if FEED_DEL_FAULTS.lock().unwrap().contains(author) {
        return Err(RedisError::IoError(
            "injected failure after a del append".into(),
        ));
    }
    Ok(())
}

/// The score of `member` in the sorted set at `key_parts`, read through the process-wide
/// connection: `None` when the set does not hold it.
pub async fn sorted_set_score(key_parts: &[&str], member: &str) -> RedisResult<Option<isize>> {
    let key = key_parts.join(":");
    sorted_sets::check_member(&*get_redis_cache()?, SORTED_PREFIX, &key, member).await
}

/// Adds `items` to the sorted set at `key_parts`, through the process-wide connection.
pub async fn put_in_sorted_set(key_parts: &[&str], items: &[(f64, &str)]) -> RedisResult<()> {
    let key = key_parts.join(":");
    sorted_sets::put(&*get_redis_cache()?, SORTED_PREFIX, &key, items, None).await
}

/// Makes the sorted set at `key_parts` hold `items` and nothing else, through the process-wide
/// connection. No items delete it.
pub async fn replace_sorted_set(key_parts: &[&str], items: &[(f64, &str)]) -> RedisResult<()> {
    let key = key_parts.join(":");
    sorted_sets::replace(&*get_redis_cache()?, SORTED_PREFIX, &key, items, None).await
}

/// Takes `member` out of the sorted set at `key_parts`, through the process-wide connection.
pub async fn remove_from_sorted_set(key_parts: &[&str], member: &str) -> RedisResult<()> {
    let key = key_parts.join(":");
    sorted_sets::del(&*get_redis_cache()?, SORTED_PREFIX, &key, &[member]).await
}

/// A point in the external reference work of a post where a test can hold its handler: see
/// [`pause_references`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReferencePause {
    /// The start of `ResourceStore::stage_references`, right after the post write it reconciles.
    Stage,
    /// In `ResourceStore::flush_references`, after it read the outbox and before it appends it.
    Flush,
}

type PauseSignals = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// Pauses armed by [`pause_references`], per point and author.
static REFERENCE_PAUSES: LazyLock<Mutex<HashMap<(ReferencePause, String), PauseSignals>>> =
    LazyLock::new(Default::default);

/// Holds the next handler of `author`'s posts that reaches `point`, once. Returns a receiver
/// that resolves when one reached it, and the sender that lets it go on.
pub fn pause_references(
    point: ReferencePause,
    author: &str,
) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (reached_tx, reached_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    REFERENCE_PAUSES
        .lock()
        .unwrap()
        .insert((point, author.to_string()), (reached_tx, release_rx));
    (reached_rx, release_tx)
}

/// A point in a post's reference work and the list writes after it where a test can make it
/// fail: see [`fail_references`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReferenceFault {
    /// Before the stage: nothing of the post's references is written.
    BeforeStage,
    /// After the stage and its feed append: the edges, the revision and the feed are written,
    /// and the handler stops before it reads them back into Redis.
    AfterSync,
    /// In a root post's list writes, after its timelines and before it leaves its author's
    /// replies.
    BeforeRepliesRemoval,
    /// In a post's hard delete, after its steps that run once (the parent's score, the
    /// notifications) and before its cached details and lists go.
    BeforeDetailsDelete,
}

/// Faults armed by [`fail_references`], per point and author.
static REFERENCE_FAULTS: LazyLock<Mutex<HashSet<(ReferenceFault, String)>>> =
    LazyLock::new(Default::default);

/// Makes every handler of `author`'s posts that reaches `point` fail there, as a crash or a
/// lost connection would, until it is called again with `fail` false.
pub fn fail_references(point: ReferenceFault, author: &str, fail: bool) {
    let mut faults = REFERENCE_FAULTS.lock().unwrap();
    if fail {
        faults.insert((point, author.to_string()));
    } else {
        faults.remove(&(point, author.to_string()));
    }
}

/// The error [`fail_references`] injects for `author` at `point`, if any.
pub(crate) fn reference_fault(point: ReferenceFault, author: &str) -> ModelResult<()> {
    if REFERENCE_FAULTS
        .lock()
        .unwrap()
        .contains(&(point, author.to_string()))
    {
        return Err(ModelError::Generic(format!(
            "injected reference failure at {point:?}"
        )));
    }
    Ok(())
}

/// Waits at `point` if [`pause_references`] armed it for `author`.
pub(crate) async fn reference_pause(point: ReferencePause, author: &str) {
    let armed = REFERENCE_PAUSES
        .lock()
        .unwrap()
        .remove(&(point, author.to_string()));
    if let Some((reached, release)) = armed {
        let _ = reached.send(());
        let _ = release.await;
    }
}

/// Generates a random public key.
pub fn random_pk() -> PublicKey {
    Keypair::random().public_key()
}

/// Generates a random z32-encoded public key, usable as a user or HS ID.
pub fn random_pubky_id() -> PubkyId {
    PubkyId::from(random_pk())
}

/// A PKDNS packet signed by `keypair` at `timestamp` (microseconds), naming
/// `homeserver` in its `_pubky` record, or naming none.
pub fn signed_packet_naming(
    keypair: &Keypair,
    homeserver: Option<&PubkyId>,
    timestamp: u64,
) -> SignedPacket {
    let builder = SignedPacket::builder().timestamp(Timestamp::from(timestamp));
    let builder = match homeserver {
        Some(homeserver) => builder.https(
            Name::try_from("_pubky").expect("valid name"),
            SVCB::new(0, homeserver.as_ref().try_into().expect("valid target")),
            3600,
        ),
        None => builder,
    };
    builder.sign(keypair).expect("a signed packet")
}

/// A [`Graph`] for tests, with a pool of its own on the default stack's Neo4j.
pub async fn default_graph_tests() -> Arc<dyn Graph> {
    Neo4jConnector::connect(&Neo4JConfig::default())
        .await
        .expect("the test Neo4j answers")
        .graph()
}

/// A [`Cache`] for tests, with a pool of its own on the default stack's Redis.
pub async fn default_cache_tests() -> Arc<dyn Cache> {
    let connector = RedisConnector::connect(&DatabaseConfig::default().redis)
        .await
        .expect("the test Redis answers");
    Arc::new(connector)
}

/// Default user ingestor for tests: empty HS blacklist (ingest everything), over the
/// process-wide connections, so set the stack up first.
pub fn default_ingestor_tests() -> Arc<UserIngestor> {
    let ingestor = UserIngestor::process_wide([], Arc::new(PubkyConnectorResolver));
    Arc::new(ingestor.expect("the stack is set up"))
}

/// [`default_ingestor_tests`] over the given connections instead of the process-wide ones.
pub fn ingestor_tests(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Arc<UserIngestor> {
    Arc::new(UserIngestor::new(
        [],
        Arc::new(PubkyConnectorResolver),
        UserStore::new(graph.clone(), cache.clone()),
        HomeserverStore::new(graph, cache),
    ))
}
