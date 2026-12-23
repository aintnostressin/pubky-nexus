use crate::events::EventProcessorError;

use nexus_common::db::OperationOutcome;
use nexus_common::models::follow::FollowStore;
use nexus_common::models::notification::NotificationStore;
use nexus_common::models::user::UserIngestor;
use pubky_social_specs::PubkyId;
use tracing::{debug, Instrument};

use super::utils::fail_on_permanent_ingest_error;

#[tracing::instrument(name = "follow.put", skip_all, fields(follower_id = %follower_id, followee_id = %followee_id))]
pub async fn sync_put(
    follower_id: PubkyId,
    followee_id: PubkyId,
    ingestor: &UserIngestor,
) -> Result<(), EventProcessorError> {
    if follower_id == followee_id {
        debug!("Ignoring self-follow");
        return Ok(());
    }

    debug!("Indexing follow");
    // SAVE TO GRAPH
    // (follower_id)-[:FOLLOWS]->(followee_id)
    let follows = FollowStore::process_wide()?;
    let notification_store = NotificationStore::process_wide()?;
    match follows.put_to_graph(&follower_id, &followee_id).await? {
        OperationOutcome::Updated => {
            // Retry / duplicate: graph edge already exists.
            // Re-run idempotent index writes (SADD is a no-op for existing members)
            // to recover from partial failures where graph wrote but indexes didn't.
            // Skip the notification (prefer 0 over N).
            follows
                .put_to_index(&follower_id, &followee_id)
                .instrument(tracing::info_span!("index.write"))
                .await?;
            return Ok(());
        }
        OperationOutcome::MissingDependency => {
            // Drop the follow (non-retryable) if the followee's HS is blacklisted.
            fail_on_permanent_ingest_error(ingestor.maybe_ingest_user(&followee_id).await)?;

            let dependency = vec![followee_id.to_string()];
            return Err(EventProcessorError::MissingDependency { dependency });
        }
        // The relationship did not exist, create all related indexes
        OperationOutcome::CreatedOrDeleted => {
            // Checks whether the followee was following the follower (Is this a new friendship?)
            let will_be_friends =
                is_followee_following_follower(&follows, &follower_id, &followee_id).await?;

            // SAVE TO INDEX
            let indexing_results = nexus_common::traced_join!(
                tracing::info_span!("index.write");
                // Add the follow to the followee's followers and the follower's following
                follows.put_to_index(&follower_id, &followee_id),
                // Notify the followee
                notification_store.new_follow(&follower_id, &followee_id, will_be_friends)
            );

            indexing_results.0?;
            indexing_results.1?;
        }
    };

    Ok(())
}

#[tracing::instrument(name = "follow.del", skip_all, fields(follower_id = %follower_id, followee_id = %followee_id))]
pub async fn del(follower_id: PubkyId, followee_id: PubkyId) -> Result<(), EventProcessorError> {
    debug!("Deleting follow");
    // Maybe we could do it here but lets follow the naming convention
    sync_del(follower_id, followee_id).await
}

pub async fn sync_del(
    follower_id: PubkyId,
    followee_id: PubkyId,
) -> Result<(), EventProcessorError> {
    let follows = FollowStore::process_wide()?;
    // Check friendship while Redis follow sets are still populated
    let were_friends = follows.are_friends(&follower_id, &followee_id).await?;

    // Guard the notification: only send it if still in Redis index (first attempt).
    // On retry (Redis already cleaned, graph edge still present), skip it.
    let still_indexed = follows.has_follower(&followee_id, &follower_id).await?;

    // Redis cleanup first — SREM is idempotent
    follows
        .del_from_index(&follower_id, &followee_id)
        .instrument(tracing::info_span!("index.delete"))
        .await?;

    let notification_store = NotificationStore::process_wide()?;
    // Only after indexes are confirmed clean: the non-idempotent notification
    if still_indexed {
        notification_store
            .lost_follow(&follower_id, &followee_id, were_friends)
            .await?;
    }

    // Graph deletion LAST — on retry, we re-enter here with indexes already clean.
    // MissingDependency means the resource is already gone — deletion is complete.
    follows.del_from_graph(&follower_id, &followee_id).await?;
    Ok(())
}

pub async fn is_followee_following_follower(
    follows: &FollowStore,
    user_a_id: &str,
    user_b_id: &str,
) -> Result<bool, EventProcessorError> {
    let (a_follows_b, b_follows_a) = tokio::try_join!(
        follows.is_following(user_a_id, user_b_id),
        follows.is_following(user_b_id, user_a_id),
    )?;
    // Cannot exist any previous relationship between A and B. If not, it would be duplicate event
    // (A)-[:FOLLOWS]->(B)
    Ok(!a_follows_b && b_follows_a)
}
