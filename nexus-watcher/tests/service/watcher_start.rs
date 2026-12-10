use crate::event_processor::users::utils::find_user_details;
use crate::event_processor::utils::watcher::WatcherTest;
use anyhow::{anyhow, Result};
use nexus_common::WatcherConfig;
use nexus_watcher::service::NexusWatcher;
use pubky::Keypair;
use pubky_social_specs::PubkyId;
use tokio::sync::watch;

/// The watcher's start writes a user row for the moderator when there is none. Only a user
/// with a row is bound to a homeserver by the resolver, and only a bound user is read, so
/// without the row the moderator's tags would never be read and no takedown applied.
#[tokio_shared_rt::test(shared)]
async fn start_writes_a_user_row_for_a_moderator_who_has_none() -> Result<()> {
    // The watcher expects the Pubky connector to be initialised
    let _test = WatcherTest::setup(None).await?;
    let moderation_id = PubkyId::from(Keypair::random().public_key());
    assert!(find_user_details(&moderation_id).await.is_err());
    let config = WatcherConfig {
        moderation_id: moderation_id.clone(),
        ..WatcherConfig::default()
    };
    // Already signalled, so the start returns once its tasks have seen it
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    shutdown_tx.send(true)?;

    NexusWatcher::start(shutdown_rx, config)
        .await
        .map_err(|e| anyhow!(e))?;

    let moderator = find_user_details(&moderation_id).await?;
    assert_eq!(moderator.id, moderation_id);

    Ok(())
}
