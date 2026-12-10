use crate::migrations::manager::Migration;
use async_trait::async_trait;
use nexus_common::db::graph::Query;
use nexus_common::db::{fetch_key_from_graph, get_redis_conn};
use nexus_common::models::user::UserHsCursor;
use nexus_common::types::DynError;
use tracing::{info, warn};

/// The keys the retired `/events/` batch feed kept its position in, one per homeserver it
/// read: `Homeserver:<pk>`, a RedisJSON document `{"id": <pk>, "cursor": <cursor>}`.
const FEED_CURSOR_PATTERN: &str = "Homeserver:*";
const SCAN_COUNT: usize = 1000;
/// Users whose cursors are read in one Redis round trip.
const USERS_PER_BATCH: usize = 500;

/// Start every user from where the batch feed of their homeserver stopped, so that reading
/// each user on their own does not read their history again.
///
/// # What this does
/// The watcher used to read one homeserver as a whole, through its `/events/` feed, and kept
/// one position for it in `Homeserver:<pk>`. It now reads every user through their own
/// `/events-stream`, from a cursor of their own, and a user with none is read from their first
/// event. A homeserver numbers its events in one sequence for both, so the feed's position is
/// a valid cursor for each of its users.
///
/// For every homeserver whose stored feed position is above zero, the position becomes the
/// cursor on that homeserver of
///
/// - every user bound to it, whether or not the mapping is stale, and
/// - every user bound to no homeserver: the feed read their events too, and one the resolver
///   binds to that homeserver later would otherwise be read from their first event.
///
/// A cursor already at or past the position is left as it is, so a cursor never moves back.
/// The `Homeserver:<pk>` keys are left in place.
///
/// # Running it
/// Stop the watcher first, run this, then start the watcher that reads per user. While a
/// watcher that still reads the feed runs, the feed's position moves on, and events it handles
/// after this ran are handled a second time by the per-user reads: their lines are appended
/// to the events feed again and their notifications sent again.
///
/// A moderator with no `User` node gets no cursor here, though the feed applied its tags:
/// read from its first event, it would apply every takedown it ever made again. Call
/// `PUT /v0/ingest/{moderation_id}` before running this, so the node exists.
///
/// Safe to re-run. Single-stage: nothing to switch or clean up afterwards.
///
/// # After a rollback
/// A build that reads the feed moves `Homeserver:<pk>` on, while this migration stays `done`
/// and `nexusd db migration run` skips it. Before the per-user watcher starts again, list
/// this migration's id in `backfill_ready` (`migrations/config.toml`), run
/// `nexusd db migration run` with the watcher stopped, and remove the id again. Otherwise
/// every user is read from the cursor they had before the rollback, and the events the feed
/// handled meanwhile are handled a second time.
pub struct UserCursorsFromFeedCursor1796913199;

#[async_trait]
impl Migration for UserCursorsFromFeedCursor1796913199 {
    fn id(&self) -> &'static str {
        "UserCursorsFromFeedCursor1796913199"
    }

    fn is_multi_staged(&self) -> bool {
        false
    }

    async fn dual_write(_data: Box<dyn std::any::Any + Send + 'static>) -> Result<(), DynError> {
        Ok(())
    }

    async fn backfill(&self) -> Result<(), DynError> {
        let feeds = feed_cursors().await?;
        if feeds.is_empty() {
            info!("UserCursorsFromFeedCursor migration: no homeserver was read through the batch feed; nothing to do");
        }
        for (hs_id, cursor) in feeds {
            let moved = start_users_from(&hs_id, cursor).await?;
            info!(
                homeserver = %hs_id, cursor, users = moved,
                "UserCursorsFromFeedCursor migration: users start from the batch feed's cursor"
            );
        }
        Ok(())
    }

    async fn cutover(&self) -> Result<(), DynError> {
        Ok(())
    }

    async fn cleanup(&self) -> Result<(), DynError> {
        Ok(())
    }
}

/// The homeservers the batch feed read past their first event, each with the position the
/// feed stopped at.
async fn feed_cursors() -> Result<Vec<(String, u64)>, DynError> {
    let mut conn = get_redis_conn().await?;
    let mut feeds = Vec::new();
    let mut scan_cursor: u64 = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(scan_cursor)
            .arg("MATCH")
            .arg(FEED_CURSOR_PATTERN)
            .arg("COUNT")
            .arg(SCAN_COUNT)
            .query_async(&mut conn)
            .await?;
        for key in keys {
            if let Some(feed) = feed_cursor(&key).await? {
                feeds.push(feed);
            }
        }
        scan_cursor = next;
        if scan_cursor == 0 {
            break;
        }
    }
    // SCAN may return a key more than once
    feeds.sort();
    feeds.dedup();
    Ok(feeds)
}

/// The homeserver and feed position stored at `key`, unless the key holds no such document
/// or the position is zero: a feed that never moved read nothing.
async fn feed_cursor(key: &str) -> Result<Option<(String, u64)>, DynError> {
    let mut conn = get_redis_conn().await?;
    let key_type: String = redis::cmd("TYPE").arg(key).query_async(&mut conn).await?;
    if key_type != "ReJSON-RL" {
        return Ok(None);
    }
    let mut field = async |path: &str| -> Result<Option<String>, DynError> {
        let found: Option<String> = redis::cmd("JSON.GET")
            .arg(key)
            .arg(path)
            .query_async(&mut conn)
            .await?;
        Ok(found.and_then(|json| json_scalar(&json)))
    };
    let (Some(hs_id), Some(cursor)) = (field("$.id").await?, field("$.cursor").await?) else {
        warn!(
            "UserCursorsFromFeedCursor migration: {key} holds no homeserver id and cursor; skipped"
        );
        return Ok(None);
    };
    match cursor.parse::<u64>() {
        Ok(0) => Ok(None),
        Ok(cursor) => Ok(Some((hs_id, cursor))),
        Err(e) => {
            warn!("UserCursorsFromFeedCursor migration: {key} holds the cursor {cursor:?}, which is no event id ({e}); skipped");
            Ok(None)
        }
    }
}

/// The one scalar a `JSON.GET key $.field` answer holds, a number or a string, as text:
/// `[42]` and `["42"]` are both `42`. `None` for an answer with no value, as `[]` is.
fn json_scalar(json: &str) -> Option<String> {
    let value = json.trim().strip_prefix('[')?.strip_suffix(']')?.trim();
    let value = value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value);
    (!value.is_empty()).then(|| value.to_string())
}

/// Moves the cursor on `hs_id` of every user the batch feed read there up to `cursor`, and
/// returns how many cursors it moved.
async fn start_users_from(hs_id: &str, cursor: u64) -> Result<usize, DynError> {
    let user_ids = users_read_through_the_feed(hs_id).await?;
    let mut moved = 0;
    for batch in user_ids.chunks(USERS_PER_BATCH) {
        let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
        let stored = UserHsCursor::read(&batch, hs_id).await?;
        for (user_id, stored) in batch.into_iter().zip(stored) {
            if stored < cursor {
                UserHsCursor::write(user_id, hs_id, cursor).await?;
                moved += 1;
            }
        }
    }
    Ok(moved)
}

/// The users whose events the batch feed of `hs_id` handled: those bound to it, stale or not,
/// and those bound to no homeserver.
async fn users_read_through_the_feed(hs_id: &str) -> Result<Vec<String>, DynError> {
    let query = Query::new(
        "user_cursors_from_feed_cursor_users",
        "MATCH (u:User)
         OPTIONAL MATCH (u)-[:HOSTED_BY]->(hs:Homeserver)
         WITH u, hs
         WHERE hs IS NULL OR hs.id = $hs_id
         RETURN collect(u.id) AS user_ids",
    )
    .param("hs_id", hs_id.to_string());
    Ok(fetch_key_from_graph(query, "user_ids")
        .await?
        .unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_common::db::{exec_single_row, RedisOps};
    use nexus_common::models::user::{
        set_user_homeserver, set_user_homeserver_stale, user_hs_cursor_key, UserDetails,
    };
    use nexus_common::{StackConfig, StackManager};
    use pubky_social_specs::PubkyId;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    /// An id no other test or run uses: the time, the process and a counter, spelled in
    /// z-base-32 characters so it is a valid key format.
    fn random_pubky_id() -> PubkyId {
        const ALPHABET: &[u8] = b"ybndrfg8ejkmcpqxot1uwisza345h769";
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is past 1970")
            .as_nanos() as u64;
        let mut seed = nanos
            ^ (u64::from(std::process::id()) << 40)
            ^ COUNTER.fetch_add(1, Ordering::SeqCst).rotate_left(56);
        let mut id = String::from("feedcursor");
        for _ in 0..13 {
            id.push(ALPHABET[(seed % 32) as usize] as char);
            seed /= 32;
        }
        PubkyId::try_from(format!("{id:y<52}").as_str()).expect("a valid fixture id")
    }

    /// A homeserver the batch feed read up to `cursor`, stored as the feed stored it.
    async fn homeserver_read_up_to(cursor: &str) -> Result<PubkyId, DynError> {
        let hs_id = random_pubky_id();
        let mut conn = get_redis_conn().await?;
        redis::cmd("JSON.SET")
            .arg(format!("Homeserver:{hs_id}"))
            .arg("$")
            .arg(format!(r#"{{"id":"{hs_id}","cursor":{cursor}}}"#))
            .query_async::<()>(&mut conn)
            .await?;
        Ok(hs_id)
    }

    async fn user() -> Result<PubkyId, DynError> {
        let user_id = random_pubky_id();
        UserDetails::from_pubky(user_id.clone())
            .put_to_graph()
            .await?;
        Ok(user_id)
    }

    async fn user_on(hs_id: &PubkyId) -> Result<PubkyId, DynError> {
        let user_id = user().await?;
        set_user_homeserver(&user_id, hs_id).await?;
        Ok(user_id)
    }

    /// `user_id`'s stored cursor on `hs_id`, if any.
    async fn cursor(user_id: &PubkyId, hs_id: &PubkyId) -> Result<Option<isize>, DynError> {
        let key = user_hs_cursor_key(user_id);
        Ok(UserHsCursor::check_sorted_set_member(None, &key, &[hs_id]).await?)
    }

    /// Removes what a test stored: the homeserver's feed position, its node, the test's users
    /// and every cursor on that homeserver, the ones written for users of other tests too.
    async fn clean_up(hs_id: &PubkyId, users: &[&PubkyId]) -> Result<(), DynError> {
        let mut conn = get_redis_conn().await?;
        for user_id in users_read_through_the_feed(hs_id).await? {
            redis::cmd("ZREM")
                .arg(format!("Sorted:{}", user_hs_cursor_key(&user_id).join(":")))
                .arg(hs_id.as_ref())
                .query_async::<()>(&mut conn)
                .await?;
        }
        redis::cmd("DEL")
            .arg(format!("Homeserver:{hs_id}"))
            .query_async::<()>(&mut conn)
            .await?;
        let mut ids: Vec<String> = users.iter().map(|user| user.to_string()).collect();
        ids.push(hs_id.to_string());
        exec_single_row(
            Query::new(
                "user_cursors_from_feed_cursor_test_cleanup",
                "MATCH (n) WHERE (n:User OR n:Homeserver) AND n.id IN $ids DETACH DELETE n",
            )
            .param("ids", ids),
        )
        .await?;
        Ok(())
    }

    #[test]
    fn the_migration_keeps_its_id_and_its_single_stage() {
        let migration = UserCursorsFromFeedCursor1796913199;
        assert_eq!(migration.id(), "UserCursorsFromFeedCursor1796913199");
        assert!(!migration.is_multi_staged());
    }

    #[test]
    fn a_json_answer_gives_its_one_scalar() {
        assert_eq!(json_scalar("[42]").as_deref(), Some("42"));
        assert_eq!(json_scalar(r#"["42"]"#).as_deref(), Some("42"));
        assert_eq!(json_scalar(r#" [ "abc" ] "#).as_deref(), Some("abc"));
        assert_eq!(json_scalar("[]"), None);
        assert_eq!(json_scalar(r#"[""]"#), None);
        assert_eq!(json_scalar("42"), None);
    }

    /// The feed's position is found whether it was stored as a number or as a digit string,
    /// and a feed that never moved, or a key that holds something else, is no feed to start
    /// users from.
    #[tokio_shared_rt::test(shared)]
    async fn feed_positions_are_read_from_their_keys() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let as_number = homeserver_read_up_to("1200").await?;
        let as_string = homeserver_read_up_to(r#""1300""#).await?;
        let never_moved = homeserver_read_up_to("0").await?;
        let not_a_cursor = homeserver_read_up_to(r#""soon""#).await?;
        let other = random_pubky_id();
        let mut conn = get_redis_conn().await?;
        redis::cmd("SET")
            .arg(format!("Homeserver:{other}"))
            .arg("not a document")
            .query_async::<()>(&mut conn)
            .await?;

        let feeds = feed_cursors().await;
        let by_key = [
            feed_cursor(&format!("Homeserver:{as_number}")).await,
            feed_cursor(&format!("Homeserver:{never_moved}")).await,
            feed_cursor(&format!("Homeserver:{not_a_cursor}")).await,
            feed_cursor(&format!("Homeserver:{other}")).await,
        ];

        for hs_id in [&as_number, &as_string, &never_moved, &not_a_cursor, &other] {
            clean_up(hs_id, &[]).await?;
        }
        let feeds = feeds?;
        let found = |hs_id: &PubkyId| {
            feeds
                .iter()
                .find(|(found, _)| found == hs_id.as_ref())
                .map(|(_, cursor)| *cursor)
        };
        assert_eq!(found(&as_number), Some(1200));
        assert_eq!(found(&as_string), Some(1300));
        for hs_id in [&never_moved, &not_a_cursor, &other] {
            assert_eq!(found(hs_id), None, "{hs_id}");
        }
        let [as_number_by_key, never_moved_by_key, not_a_cursor_by_key, other_by_key] = by_key;
        assert_eq!(as_number_by_key?, Some((as_number.to_string(), 1200)));
        assert_eq!(never_moved_by_key?, None);
        assert_eq!(not_a_cursor_by_key?, None);
        assert_eq!(other_by_key?, None);

        Ok(())
    }

    /// Every user the feed read on a homeserver starts from the feed's position there: the
    /// users bound to it, stale ones included, and the users bound nowhere. A cursor past the
    /// position stays, a user bound elsewhere gets none, and a second run changes nothing.
    #[tokio_shared_rt::test(shared)]
    async fn users_start_from_the_feeds_position() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let hs_id = homeserver_read_up_to("1200").await?;
        let other_hs = random_pubky_id();
        let bound = user_on(&hs_id).await?;
        // Ingested since: the ingestor seeds a cursor of 0
        let seeded = user_on(&hs_id).await?;
        UserHsCursor::init(&seeded, &hs_id).await?;
        let ahead = user_on(&hs_id).await?;
        UserHsCursor::write(&ahead, &hs_id, 5_000).await?;
        let stale = user_on(&hs_id).await?;
        set_user_homeserver_stale(&stale, true, None).await?;
        let unbound = user().await?;
        let elsewhere = user_on(&other_hs).await?;
        let users = [&bound, &seeded, &ahead, &stale, &unbound, &elsewhere];

        let first = start_users_from(&hs_id, 1200).await;
        let after_first = [
            cursor(&bound, &hs_id).await,
            cursor(&seeded, &hs_id).await,
            cursor(&ahead, &hs_id).await,
            cursor(&stale, &hs_id).await,
            cursor(&unbound, &hs_id).await,
            cursor(&elsewhere, &hs_id).await,
        ];
        let second = start_users_from(&hs_id, 1200).await;
        let mut after_second = Vec::new();
        for user in users {
            after_second.push(cursor(user, &hs_id).await);
        }

        clean_up(&hs_id, &users).await?;
        clean_up(&other_hs, &[]).await?;
        let [bound_cursor, seeded_cursor, ahead_cursor, stale_cursor, unbound_cursor, elsewhere_cursor] =
            after_first;
        assert_eq!(bound_cursor?, Some(1200));
        assert_eq!(seeded_cursor?, Some(1200));
        assert_eq!(ahead_cursor?, Some(5_000));
        assert_eq!(stale_cursor?, Some(1200));
        assert_eq!(unbound_cursor?, Some(1200));
        assert_eq!(elsewhere_cursor?, None);
        // Four of this test's users, and the other users bound nowhere in the shared graph
        assert!(first? >= 4);
        // A second run may move an unbound user another test has added since; of this
        // test's own users it moves none.
        second?;
        let after_second: Vec<Option<isize>> =
            after_second.into_iter().collect::<Result<_, _>>()?;
        assert_eq!(
            after_second,
            [
                Some(1200),
                Some(1200),
                Some(5_000),
                Some(1200),
                Some(1200),
                None
            ],
            "a second run moved a cursor"
        );

        Ok(())
    }
}
