use crate::db::kv::sorted_sets::{self, SORTED_PREFIX};
use crate::db::kv::{ensure_cursor_not_backwards, RedisError, RedisResult};
use crate::models::homeserver::HomeserverStore;

const USER_HS_CURSOR: [&str; 2] = ["Users", "Homeservers"];

/// Redis key parts for per-user homeserver cursor storage: `["Users", "Homeservers", <user_id>]`.
pub type UserHsCursorKey<'a> = [&'a str; 3];

/// Builds the Redis key path for per-user homeserver cursor storage.
pub fn user_hs_cursor_key(user_id: &str) -> UserHsCursorKey<'_> {
    [USER_HS_CURSOR[0], USER_HS_CURSOR[1], user_id]
}

/// Per-user event cursors for a homeserver's event stream. The values live in Redis sorted
/// sets.
impl HomeserverStore {
    /// Batch-reads each user's stored event cursor for `hs_id`, returning `0`
    /// for users with no cursor entry yet (newly ingested).
    ///
    /// Each user's cursor lives in its own `USER_HS_CURSOR` sorted set (keyed by
    /// user ID) with the homeserver ID as the member; all lookups are batched
    /// into a single [`sorted_sets::check_members`] pipeline call. Redis errors are
    /// propagated instead of silently rewinding to 0.
    ///
    /// The cursor is stored as the score (f64), exact for integer values up to
    /// 2^53 — practically unreachable for monotonic event IDs.
    pub async fn user_cursors(&self, user_ids: &[&str], hs_id: &str) -> RedisResult<Vec<u64>> {
        let keys: Vec<String> = user_ids
            .iter()
            .map(|user_id| user_hs_cursor_key(user_id).join(":"))
            .collect();
        let pairs: Vec<(&str, &str)> = keys.iter().map(|key| (key.as_str(), hs_id)).collect();
        let scores = sorted_sets::check_members(&*self.cache, SORTED_PREFIX, &pairs).await?;
        scores
            .into_iter()
            .map(|s| {
                // Score is retrieved from Redis as isize, which can have negative values.
                // A negative score (due to manual intervention, or Redis corruption) would result in
                // a very high cursor value when converted to u64, meaning that user gets no more events
                let score = s.unwrap_or(0);
                if score < 0 {
                    let msg = format!("negative cursor score {score} for HS {hs_id}");
                    return Err(RedisError::InvalidInput(msg));
                }
                Ok(score as u64)
            })
            .collect()
    }

    /// Advances a user's event cursor for `hs_id`, rejecting a value that would
    /// move it backward. Mirrors [`Self::put_to_index`] so both cursor types
    /// share one monotonicity rule.
    ///
    /// Read-then-write is not atomic but is race-free in practice: the external-HS
    /// event processor is its only caller, and it writes a given `(user_id, hs_id)`
    /// pair from one run at a time (users are processed sequentially within a run,
    /// and the watcher waits for each run to end before starting the next).
    /// Per-process only: the invariant would not survive running the watcher as
    /// several replicas.
    pub async fn advance_user_cursor(
        &self,
        user_id: &str,
        hs_id: &str,
        cursor: u64,
    ) -> RedisResult<()> {
        let stored_cursor = self
            .user_cursors(&[user_id], hs_id)
            .await?
            .into_iter()
            .next()
            .unwrap_or_default();
        ensure_cursor_not_backwards(cursor, stored_cursor)?;
        let key = user_hs_cursor_key(user_id).join(":");
        sorted_sets::put(
            &*self.cache,
            SORTED_PREFIX,
            &key,
            &[(cursor as f64, hs_id)],
            None,
        )
        .await
    }

    /// Seeds the user's cursor to `0` the first time we track them on `hs_id`,
    /// and no-ops if one already exists (e.g. re-ingestion after it advanced),
    /// establishing the floor without ever rewinding it.
    ///
    /// Seeded atomically (`ZADD NX`) rather than under [`Self::advance_user_cursor`]'s
    /// single-writer invariant, which does not reach here: the caller is the user
    /// ingestor, running on the primary-HS and retry-processor tasks, and it
    /// publishes the user's `HOSTED_BY` edge before seeding — so the concurrent
    /// external-HS task can fetch, index and write a real cursor in between. A
    /// read-then-write would clobber that with 0 and re-index the user's history.
    pub async fn seed_user_cursor(&self, user_id: &str, hs_id: &str) -> RedisResult<()> {
        let key = user_hs_cursor_key(user_id).join(":");
        sorted_sets::add_member_if_absent(&*self.cache, SORTED_PREFIX, &key, 0.0, hs_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        types::DynError,
        utils::test_utils::{put_in_sorted_set, random_pubky_id},
        StackConfig, StackManager,
    };

    /// `advance_user_cursor` persists a per-user cursor that `user_cursors` reads back,
    /// missing entries default to 0, and a lower re-write is rejected rather than rewinding.
    #[tokio_shared_rt::test(shared)]
    async fn test_hs_cursor_read_write_roundtrip() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        // Random IDs keep the test isolated from mock data and other tests.
        let user_with_cursor = random_pubky_id().to_string();
        let user_without_cursor = random_pubky_id().to_string();
        let hs_id = random_pubky_id().to_string();
        let homeserver_store = HomeserverStore::process_wide()?;

        // A user with no stored cursor reads back as 0.
        let cursors = homeserver_store
            .user_cursors(&[user_with_cursor.as_str()], &hs_id)
            .await?;
        assert_eq!(cursors, vec![0]);

        // A written cursor round-trips; a user without an entry stays at 0.
        homeserver_store
            .advance_user_cursor(&user_with_cursor, &hs_id, 42)
            .await?;
        let cursors = homeserver_store
            .user_cursors(
                &[user_with_cursor.as_str(), user_without_cursor.as_str()],
                &hs_id,
            )
            .await?;
        assert_eq!(cursors, vec![42, 0]);

        // Writing a higher cursor advances the value.
        homeserver_store
            .advance_user_cursor(&user_with_cursor, &hs_id, 100)
            .await?;
        let cursors = homeserver_store
            .user_cursors(&[user_with_cursor.as_str()], &hs_id)
            .await?;
        assert_eq!(cursors, vec![100]);

        // Writing a lower cursor is rejected and leaves the existing value intact.
        let err = homeserver_store
            .advance_user_cursor(&user_with_cursor, &hs_id, 50)
            .await
            .expect_err("backward cursor must be rejected");
        assert!(matches!(err, RedisError::InvalidInput(_)));
        let cursors = homeserver_store
            .user_cursors(&[user_with_cursor.as_str()], &hs_id)
            .await?;
        assert_eq!(cursors, vec![100]);

        Ok(())
    }

    /// `seed_user_cursor` seeds a fresh user's cursor to 0 and never rewinds an existing one.
    #[tokio_shared_rt::test(shared)]
    async fn test_hs_cursor_init_seeds_without_rewinding() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let user_id = random_pubky_id().to_string();
        let hs_id = random_pubky_id().to_string();
        let homeserver_store = HomeserverStore::process_wide()?;

        // The first call seeds the starting cursor at 0.
        homeserver_store.seed_user_cursor(&user_id, &hs_id).await?;
        let cursors = homeserver_store
            .user_cursors(&[user_id.as_str()], &hs_id)
            .await?;
        assert_eq!(cursors, vec![0]);

        // Advance the cursor, then seed again (e.g. re-ingestion): it must not rewind.
        homeserver_store
            .advance_user_cursor(&user_id, &hs_id, 100)
            .await?;
        homeserver_store.seed_user_cursor(&user_id, &hs_id).await?;
        let cursors = homeserver_store
            .user_cursors(&[user_id.as_str()], &hs_id)
            .await?;
        assert_eq!(cursors, vec![100]);

        Ok(())
    }

    /// `user_cursors` rejects a stored negative cursor score instead of wrapping it into a huge
    /// `u64`.
    #[tokio_shared_rt::test(shared)]
    async fn test_hs_cursor_read_rejects_negative_score() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;

        let user_id = random_pubky_id().to_string();
        let hs_id = random_pubky_id().to_string();

        // `advance_user_cursor` only accepts u64, so store a negative score directly.
        let key = user_hs_cursor_key(&user_id);
        put_in_sorted_set(&key, &[(-1.0, hs_id.as_str())]).await?;

        let homeserver_store = HomeserverStore::process_wide()?;
        let err = homeserver_store
            .user_cursors(&[user_id.as_str()], &hs_id)
            .await
            .expect_err("negative cursor score should error");
        assert!(matches!(err, RedisError::InvalidInput(_)));

        Ok(())
    }
}
