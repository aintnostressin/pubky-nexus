use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use nexus_common::db::graph::exec::exec_single_row;
use nexus_common::db::graph::Query;
use nexus_common::db::PubkyClientResult;
use nexus_common::models::homeserver::Homeserver;
use nexus_common::models::user::{
    set_user_homeserver, set_user_homeserver_stale, Epoch, PkdnsHomeserverResolver, PkdnsRecord,
    UserDetails,
};
use nexus_common::types::DynError;
use nexus_common::WatcherConfig;
use nexus_watcher::events::retry::{InitialBackoff, RetryScheduler};
use nexus_watcher::events::EventType;
use nexus_watcher::homeserver::{HomeserverClient, HsError, HsStreamEvent};
use nexus_watcher::service::user_tasks::UserTaskKey;
use nexus_watcher::service::UserTaskSupervisor;
use pubky::{Keypair, PubkyResource, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::watch;

use crate::service::utils::{
    create_mock_handler, new_in_memory_store, setup, MockHomeserverClient,
};
use crate::utils::MockEventHandler;

// The graph is shared with every other test, so a supervisor here also starts tasks for
// their users. Those tasks ask the mock, which has nothing for them, and write nothing. The
// tests below only look at the users they created.

/// Every user with a live mapping gets a task, which reads them until the supervisor shuts
/// its tasks down.
#[tokio_shared_rt::test(shared)]
async fn starts_a_task_for_each_user_and_reads_them() -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    let user_a = create_user_on(&homeserver).await?;
    let user_b = create_user_on(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (user_a.clone(), vec![profile_event(1, &user_a)?]),
        (user_b.clone(), vec![profile_event(1, &user_b)?]),
    ]));
    let handler = create_mock_handler(Ok(()), None);
    let test = Supervised::new(reading_config(), source.clone(), handler.clone());

    test.supervisor.sync().await?;

    assert!(test.runs(&user_a, &homeserver).await);
    assert!(test.runs(&user_b, &homeserver).await);
    wait_until("both users are read", || async {
        let handled = handler.get_handled_uris();
        [&user_a, &user_b]
            .iter()
            .all(|user| handled.iter().any(|uri| uri.contains(user.as_str())))
    })
    .await;
    // Each user is asked of their own homeserver.
    let asked = source.call_details().await;
    assert!(
        asked
            .iter()
            .filter(|(_, user, ..)| *user == user_a || *user == user_b)
            .all(|(hs, ..)| *hs == homeserver.to_string()),
        "{asked:?}"
    );

    test.supervisor.shutdown().await;

    assert!(test.supervisor.running().await.is_empty());

    Ok(())
}

/// A second sync with nothing changed starts no second task for a user: they keep the one
/// they have.
#[tokio_shared_rt::test(shared)]
async fn a_user_keeps_one_task_across_syncs() -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    let user = create_user_on(&homeserver).await?;
    let test = Supervised::idle();

    test.supervisor.sync().await?;
    test.supervisor.sync().await?;

    let tasks = test.supervisor.running().await;
    let key = key(&user, &homeserver);
    assert_eq!(tasks.iter().filter(|task| **task == key).count(), 1);

    Ok(())
}

/// The primary homeserver is read as a whole and a blacklisted one is not read at all, so
/// their users get no task.
#[tokio_shared_rt::test(shared)]
async fn users_of_the_primary_or_a_blacklisted_homeserver_get_no_task() -> Result<(), DynError> {
    setup().await?;
    let primary = create_homeserver().await?;
    let blacklisted = create_homeserver().await?;
    let external = create_homeserver().await?;
    let on_primary = create_user_on(&primary).await?;
    let on_blacklisted = create_user_on(&blacklisted).await?;
    let on_external = create_user_on(&external).await?;
    let mut config = idle_config();
    config.homeserver = primary.clone();
    config.stack.net.external_hs_pk_blacklist = vec![blacklisted.clone()];
    let test = Supervised::new(
        config,
        Arc::new(MockHomeserverClient::default()),
        create_mock_handler(Ok(()), None),
    );

    test.supervisor.sync().await?;

    assert!(!test.runs(&on_primary, &primary).await);
    assert!(!test.runs(&on_blacklisted, &blacklisted).await);
    assert!(test.runs(&on_external, &external).await);

    Ok(())
}

/// A user whose id is not a public key cannot be asked for, and is skipped without
/// stopping the others. A tombstoned user keeps their task: the profile write that clears a
/// tombstone can only be seen by reading them.
#[tokio_shared_rt::test(shared)]
async fn skips_invalid_user_ids_and_keeps_tombstoned_users() -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    let invalid_user = format!("not-a-key-{}", Keypair::random().public_key().z32());
    exec_single_row(
        Query::new(
            "create_invalid_supervised_user",
            "MERGE (u:User {id: $id}) SET u.name = $name",
        )
        .param("id", invalid_user.clone())
        .param("name", "invalid-user-task-supervisor-test-user".to_string()),
    )
    .await?;
    set_user_homeserver(&invalid_user, &homeserver).await?;
    let tombstoned = create_user_on(&homeserver).await?;
    UserDetails::tombstone(&PubkyId::try_from(tombstoned.as_str())?)
        .put_to_graph()
        .await?;
    let test = Supervised::idle();

    test.supervisor.sync().await?;

    assert!(!test.runs(&invalid_user, &homeserver).await);
    assert!(test.runs(&tombstoned, &homeserver).await);

    Ok(())
}

/// A homeserver whose id is not a public key has no stream to read, so its users get no
/// task, and the other homeservers' users still do.
#[tokio_shared_rt::test(shared)]
async fn users_of_a_homeserver_that_is_not_a_public_key_get_no_task() -> Result<(), DynError> {
    setup().await?;
    // A canonical z-base32 id whose bytes are no Ed25519 curve point
    let not_a_key = PubkyId::try_from("yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyo")?;
    assert!(not_a_key.to_public_key().is_err());
    Homeserver::new(not_a_key.clone()).put_to_graph().await?;
    let stranded = create_user_on(&not_a_key).await?;
    let homeserver = create_homeserver().await?;
    let user = create_user_on(&homeserver).await?;
    let test = Supervised::idle();

    test.supervisor.sync().await?;

    assert!(!test.runs(&stranded, &not_a_key).await);
    assert!(test.runs(&user, &homeserver).await);

    Ok(())
}

/// A user whose mapping goes stale is read nowhere, so the next sync stops their task; once
/// the mapping is live again, a sync starts a new one.
#[tokio_shared_rt::test(shared)]
async fn stops_the_task_of_a_user_gone_stale_and_starts_one_when_they_are_back(
) -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    let user = create_user_on(&homeserver).await?;
    let test = Supervised::idle();
    test.supervisor.sync().await?;
    assert!(test.runs(&user, &homeserver).await);

    set_user_homeserver_stale(&user, true, None).await?;
    test.supervisor.sync().await?;

    wait_until("the stale user's task ends", || async {
        !test.runs(&user, &homeserver).await
    })
    .await;

    set_user_homeserver_stale(&user, false, None).await?;
    test.supervisor.sync().await?;

    assert!(test.runs(&user, &homeserver).await);

    Ok(())
}

/// A user who moves is read from their new homeserver: the task on the old one is stopped
/// and one is started on the new one.
#[tokio_shared_rt::test(shared)]
async fn a_user_who_moves_gets_a_task_on_their_new_homeserver() -> Result<(), DynError> {
    setup().await?;
    let old_homeserver = create_homeserver().await?;
    let new_homeserver = create_homeserver().await?;
    let user = create_user_on(&old_homeserver).await?;
    let test = Supervised::idle();
    test.supervisor.sync().await?;

    set_user_homeserver(&user, &new_homeserver).await?;
    test.supervisor.sync().await?;

    assert!(test.runs(&user, &new_homeserver).await);
    wait_until("the task on the old homeserver ends", || async {
        !test.runs(&user, &old_homeserver).await
    })
    .await;

    Ok(())
}

/// A task that panics takes no one else down: the sync after it gives the user a new task.
#[tokio_shared_rt::test(shared)]
async fn a_user_whose_task_panicked_gets_a_new_one() -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    let user = create_user_on(&homeserver).await?;
    let other_user = create_user_on(&homeserver).await?;
    let source = Arc::new(PanicsOnceFor {
        user: user.clone(),
        panicked: AtomicBool::new(false),
        inner: MockHomeserverClient::default(),
    });
    let test = Supervised::new(reading_config(), source, create_mock_handler(Ok(()), None));
    test.supervisor.sync().await?;

    wait_until("the user's task panics", || async {
        !test.runs(&user, &homeserver).await
    })
    .await;
    assert!(test.runs(&other_user, &homeserver).await);

    test.supervisor.sync().await?;

    assert!(test.runs(&user, &homeserver).await);

    test.supervisor.shutdown().await;
    Ok(())
}

/// Once the watcher is shutting down, a sync starts nothing.
#[tokio_shared_rt::test(shared)]
async fn a_sync_after_the_shutdown_signal_starts_no_task() -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    create_user_on(&homeserver).await?;
    let test = Supervised::idle();
    test.shutdown_tx.send(true)?;

    test.supervisor.sync().await?;

    assert!(test.supervisor.running().await.is_empty());

    Ok(())
}

/// The shutdown signal ends every task without the supervisor telling them, and its own
/// shutdown then has only to wait for them.
#[tokio_shared_rt::test(shared)]
async fn the_shutdown_signal_ends_the_tasks() -> Result<(), DynError> {
    setup().await?;
    let homeserver = create_homeserver().await?;
    let user = create_user_on(&homeserver).await?;
    let test = Supervised::idle();
    test.supervisor.sync().await?;
    assert!(test.runs(&user, &homeserver).await);

    test.shutdown_tx.send(true)?;

    wait_until("every task ends", || async {
        test.supervisor.running().await.is_empty()
    })
    .await;
    test.supervisor.shutdown().await;

    Ok(())
}

/// A supervisor and the shutdown signal its tasks listen to.
struct Supervised {
    supervisor: UserTaskSupervisor,
    shutdown_tx: watch::Sender<bool>,
}

impl Supervised {
    fn new(
        config: WatcherConfig,
        source: Arc<dyn HomeserverClient>,
        handler: Arc<MockEventHandler>,
    ) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let retry_scheduler = Arc::new(RetryScheduler::new(
            new_in_memory_store(),
            InitialBackoff {
                missing_dep_ms: 60_000,
                transient_ms: 10_000,
            },
        ));
        Self {
            supervisor: UserTaskSupervisor::new(
                &config,
                source,
                handler,
                retry_scheduler,
                shutdown_rx,
            ),
            shutdown_tx,
        }
    }

    /// A supervisor whose tasks wait too long to read anyone during a test.
    fn idle() -> Self {
        Self::new(
            idle_config(),
            Arc::new(MockHomeserverClient::default()),
            create_mock_handler(Ok(()), None),
        )
    }

    /// Whether a task is running for `user_id` on `homeserver`.
    async fn runs(&self, user_id: &str, homeserver: &PubkyId) -> bool {
        let tasks = self.supervisor.running().await;
        tasks.contains(&key(user_id, homeserver))
    }
}

fn key(user_id: &str, homeserver: &PubkyId) -> UserTaskKey {
    UserTaskKey {
        user_id: user_id.to_string(),
        hs_id: homeserver.to_string(),
    }
}

/// Tasks read their user within milliseconds of starting.
fn reading_config() -> WatcherConfig {
    WatcherConfig {
        user_poll_interval_ms: 20,
        user_idle_poll_interval_ms: 60_000,
        ..WatcherConfig::default()
    }
}

/// Tasks whose first read is, with near certainty, hours away.
fn idle_config() -> WatcherConfig {
    WatcherConfig {
        user_poll_interval_ms: 1_000 * 3_600 * 24 * 365,
        user_idle_poll_interval_ms: 1_000 * 3_600 * 24 * 365,
        ..WatcherConfig::default()
    }
}

/// Waits, for at most ten seconds, until `condition` holds.
async fn wait_until<F, Fut>(what: &str, condition: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..1_000 {
        if condition().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

async fn create_homeserver() -> Result<PubkyId, DynError> {
    let homeserver_id = PubkyId::from(Keypair::random().public_key());
    Homeserver::new(homeserver_id.clone())
        .put_to_graph()
        .await?;
    Ok(homeserver_id)
}

async fn create_user_on(homeserver: &PubkyId) -> Result<String, DynError> {
    let user_id = PubkyId::from(Keypair::random().public_key());
    UserDetails {
        id: user_id.clone(),
        name: "user-task-supervisor-test-user".into(),
        bio: None,
        status: None,
        links: Vec::new(),
        image: None,
        indexed_at: Utc::now().timestamp_millis(),
        deleted: false,
        epoch: Epoch::V0,
    }
    .put_to_graph()
    .await?;
    set_user_homeserver(&user_id, homeserver).await?;

    Ok(user_id.to_string())
}

fn profile_event(cursor: u64, user_id: &str) -> Result<HsStreamEvent, DynError> {
    let user_pk: PublicKey = user_id.parse()?;
    let resource = PubkyResource::new(user_pk, "/pub/pubky.app/profile.json")?;
    Ok(HsStreamEvent::new(EventType::Del, &resource, cursor))
}

/// A homeserver client whose first fetch of one user's events panics.
struct PanicsOnceFor {
    user: String,
    panicked: AtomicBool,
    inner: MockHomeserverClient,
}

#[async_trait::async_trait]
impl PkdnsHomeserverResolver for PanicsOnceFor {
    async fn resolve_record(&self, user_pk: &PublicKey) -> PubkyClientResult<PkdnsRecord> {
        self.inner.resolve_record(user_pk).await
    }
}

#[async_trait::async_trait]
impl HomeserverClient for PanicsOnceFor {
    async fn poll_events(
        &self,
        hs: &PubkyId,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<String>, HsError> {
        self.inner.poll_events(hs, cursor, limit).await
    }

    async fn user_events(
        &self,
        hs: &PubkyId,
        user: &PublicKey,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        if user.z32() == self.user && !self.panicked.swap(true, Ordering::SeqCst) {
            panic!("the first fetch of this user's events panics");
        }
        self.inner.user_events(hs, user, cursor, limit).await
    }

    async fn get_resource(
        &self,
        hs: &PubkyId,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_resource(hs, resource).await
    }

    async fn get_blob(
        &self,
        hs: Option<&PubkyId>,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_blob(hs, resource).await
    }
}
