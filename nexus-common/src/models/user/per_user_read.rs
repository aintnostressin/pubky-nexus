use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::db::kv::{RedisResult, SortOrder};
use crate::db::RedisOps;

const PER_USER_READ: [&str; 2] = ["Homeservers", "PerUserRead"];

/// How many users [`PerUserRead::users`] reads per reply. The set only grows, and a reply
/// with every member of a very large one would outlast the time a Redis client waits for it.
const USERS_PAGE: usize = 10_000;

/// Redis key parts of the sorted set of `hs_id`: `["Homeservers", "PerUserRead", <hs_id>]`.
fn key(hs_id: &str) -> [&str; 3] {
    [PER_USER_READ[0], PER_USER_READ[1], hs_id]
}

/// The users a homeserver's bulk read has left to its per-user read.
///
/// A bulk read has one cursor for every user, so an event it passes over, because its user's
/// mapping is stale or points elsewhere, is never delivered again. When it passes over an
/// event of a user it leaves the user here. The per-user read, which has a cursor per user,
/// reads them once they are mapped to the homeserver, from that cursor: from the user's first
/// event on the homeserver when it has not read them before. It applies again what the bulk
/// read applied before it left them, as the per-user read of any homeserver does for a user
/// who brings a copy of their data: the handlers have to tolerate an event applied twice.
///
/// A user is never taken back. While they have a mapping the bulk read applies none of their
/// events, so the two reads do not interleave. The per-user read finds its users by their
/// mapping, so it cannot reach a user left before they were ever mapped (a mapping is never
/// removed, so no other left user is without one). The bulk read applies that user's events
/// until they are mapped.
///
/// A marker type that owns the Redis operations; the users live in one sorted set per
/// homeserver, every one with the score 0: it is a sorted set for its listing by position,
/// which a reply at a time needs. `Serialize`/`Deserialize` are only present to satisfy the
/// [`RedisOps`] trait bounds.
#[derive(Serialize, Deserialize)]
pub struct PerUserRead;

#[async_trait::async_trait]
impl RedisOps for PerUserRead {}

impl PerUserRead {
    /// Leaves `user_id` to the per-user read of `hs_id`. Leaving a user already left changes
    /// nothing.
    pub async fn leave(hs_id: &str, user_id: &str) -> RedisResult<()> {
        Self::add_index_sorted_set_if_absent(&key(hs_id), 0.0, user_id, None).await
    }

    /// Whether `user_id` is left to the per-user read of `hs_id`.
    pub async fn is_left(hs_id: &str, user_id: &str) -> RedisResult<bool> {
        let score = Self::check_sorted_set_member(None, &key(hs_id), &[user_id]).await?;
        Ok(score.is_some())
    }

    /// Whether any user is left to the per-user read of `hs_id`.
    pub async fn any(hs_id: &str) -> RedisResult<bool> {
        let (left, _) = Self::index_sorted_set_card_and_members(&key(hs_id), &[], None).await?;
        Ok(left > 0)
    }

    /// The users left to the per-user read of `hs_id`.
    pub async fn users(hs_id: &str) -> RedisResult<BTreeSet<String>> {
        Self::users_by_page(hs_id, USERS_PAGE).await
    }

    /// [`Self::users`], read `page` users per reply. A user left between two replies moves
    /// the ones after them in the set one place on, so a reply can repeat a user of the one
    /// before, but none that was there at the first reply is missed.
    async fn users_by_page(hs_id: &str, page: usize) -> RedisResult<BTreeSet<String>> {
        let mut users = BTreeSet::new();
        let mut read = 0;
        loop {
            let reply = Self::try_from_index_sorted_set(
                &key(hs_id),
                None,
                None,
                Some(read),
                Some(page),
                SortOrder::Ascending,
                None,
            )
            .await?
            .unwrap_or_default();
            let last_page = reply.len() < page;
            read += reply.len();
            users.extend(reply.into_iter().map(|(user_id, _)| user_id));
            if last_page {
                return Ok(users);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{types::DynError, utils::test_utils::random_pubky_id, StackConfig, StackManager};

    /// A homeserver lists the users left to its per-user read, a user left twice is listed
    /// once, and another homeserver lists none of them.
    #[tokio_shared_rt::test(shared)]
    async fn test_a_homeserver_lists_the_users_left_to_its_per_user_read() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let hs_id = random_pubky_id().to_string();
        let other_hs_id = random_pubky_id().to_string();
        let first = random_pubky_id().to_string();
        let second = random_pubky_id().to_string();

        assert!(PerUserRead::users(&hs_id).await?.is_empty());
        assert!(!PerUserRead::any(&hs_id).await?);

        PerUserRead::leave(&hs_id, &first).await?;
        PerUserRead::leave(&hs_id, &second).await?;
        PerUserRead::leave(&hs_id, &first).await?;

        assert!(PerUserRead::is_left(&hs_id, &first).await?);
        assert!(PerUserRead::is_left(&hs_id, &second).await?);
        assert!(!PerUserRead::is_left(&other_hs_id, &first).await?);
        let expected = BTreeSet::from([first, second]);
        assert_eq!(PerUserRead::users(&hs_id).await?, expected);
        assert!(PerUserRead::users(&other_hs_id).await?.is_empty());
        assert!(PerUserRead::any(&hs_id).await?);
        assert!(!PerUserRead::any(&other_hs_id).await?);
        Ok(())
    }

    /// Every user is listed once, whether the last reply is short, full or empty.
    #[tokio_shared_rt::test(shared)]
    async fn test_the_users_are_listed_whole_over_several_replies() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let hs_id = random_pubky_id().to_string();
        let mut expected = BTreeSet::new();
        for _ in 0..5 {
            let user_id = random_pubky_id().to_string();
            PerUserRead::leave(&hs_id, &user_id).await?;
            expected.insert(user_id);
        }

        for page in [1, 2, 5, 6] {
            let users = PerUserRead::users_by_page(&hs_id, page).await?;
            assert_eq!(users, expected, "{page} per reply");
        }
        Ok(())
    }
}
