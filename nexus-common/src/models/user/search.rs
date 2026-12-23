use super::{UserDetails, UserStore};
use crate::db::graph::Query;
use crate::db::kv::sorted_sets::{self, SORTED_PREFIX};
use crate::db::kv::{sorted_key, SortOrder};
use crate::db::{queries, GraphError, GraphResult, RedisError};
use crate::models::error::ModelResult;
use crate::models::tag::store::{USER_TAGGERS_PREFIX, USER_TAGS_KEY_PARTS};
use crate::types::{Pagination, StreamReach};
use futures::TryStreamExt;
use redis::Script;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;
use tokio::time::{timeout, Duration};
use tracing::warn;
use utoipa::ToSchema;

pub const USER_NAME_KEY_PARTS: [&str; 2] = ["Users", "Name"];
pub const USER_ID_KEY_PARTS: [&str; 2] = ["Users", "ID"];
pub const TAG_GLOBAL_USER_TAGGERS: [&str; 4] = ["Tags", "Global", "User", "Taggers"];
/// A hash of user id to the lowercase name the user is indexed under in
/// `Sorted:Users:Name`. It is the only record of which `name:id` member
/// belongs to a user, so a rename, a delete and a retry can remove it without
/// reading the profile.
const SEARCH_NAMES_KEY: &str = "User:Search:Names";
/// The set of tombstoned user ids: the Redis mirror of the graph's `deleted`
/// flag, read atomically by the users-by-tag sync.
const SEARCH_DELETED_KEY: &str = "User:Search:Deleted";
const EVICT_PAGE_SIZE: usize = 500;
const REINDEX_PAGE_SIZE: usize = 1_000;

/// Applies a batch of [`SearchWrite`]s, `(operation, id, name)` per entry in
/// `ARGV`, in one atomic step. Every entry is checked before anything is
/// written, as Redis keeps the writes of a script that fails partway: `index`
/// needs a name, and any other operation than `index`, `tombstone` or `drop`
/// is refused. Each write first removes the member the names hash records for
/// the user, unless `index` keeps it.
static SEARCH_WRITES: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        local names, by_name, by_id, deleted = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
        for i = 1, #ARGV, 3 do
            local op, id, name = ARGV[i], ARGV[i + 1], ARGV[i + 2]
            if op == 'index' then
                if name == '' then
                    return redis.error_reply('index needs a name: ' .. id)
                end
            elseif op ~= 'tombstone' and op ~= 'drop' then
                return redis.error_reply('unknown search write: ' .. op)
            end
        end
        for i = 1, #ARGV, 3 do
            local op, id, name = ARGV[i], ARGV[i + 1], ARGV[i + 2]
            local previous = redis.call('HGET', names, id)
            if previous and (op ~= 'index' or previous ~= name) then
                redis.call('ZREM', by_name, previous .. ':' .. id)
            end
            if op == 'index' then
                redis.call('HSET', names, id, name)
                redis.call('ZADD', by_name, 0, name .. ':' .. id)
                redis.call('ZADD', by_id, 0, id)
                redis.call('SREM', deleted, id)
            else
                redis.call('HDEL', names, id)
                redis.call('ZREM', by_id, id)
                if op == 'tombstone' then
                    redis.call('SADD', deleted, id)
                else
                    redis.call('SREM', deleted, id)
                end
            end
        end
        return #ARGV / 3
        ",
    )
});

/// One write to a user's search state.
#[derive(Debug, PartialEq)]
enum SearchWrite<'a> {
    /// Indexes the user under their lowercase `name` and by id, and takes them
    /// out of the deleted set.
    Index { id: &'a str, name: String },
    /// Takes the user out of both indexes and into the deleted set.
    Tombstone { id: &'a str },
    /// Takes the user out of both indexes and out of the deleted set.
    Drop { id: &'a str },
}

impl<'a> SearchWrite<'a> {
    /// The write that converges a user's search state with their node: a
    /// tombstone joins the deleted set, a discovery stub leaves the search,
    /// and anyone else is indexed. A live user with no name has nothing to
    /// search for, so they leave the search with a warning rather than fail
    /// a whole rebuild.
    fn for_user(details: &'a UserDetails, is_stub: bool) -> Self {
        let id = details.id.as_ref();
        if details.deleted {
            return Self::Tombstone { id };
        }
        if is_stub {
            return Self::Drop { id };
        }
        if details.name.is_empty() {
            warn!(user_id = %id, "Dropping a live user without a name from the search");
            return Self::Drop { id };
        }
        Self::Index {
            id,
            name: details.name.to_lowercase(),
        }
    }

    /// The script's `(operation, id, name)` arguments.
    fn args(&self) -> [&str; 3] {
        match self {
            Self::Index { id, name } => ["index", id, name],
            Self::Tombstone { id } => ["tombstone", id, ""],
            Self::Drop { id } => ["drop", id, ""],
        }
    }
}

/// Represents a single result of a "users by tags" search: a user whose profile
/// carries at least one of the searched tag labels, and how many distinct
/// taggers applied them (summed across the searched labels).
#[derive(Serialize, Deserialize, ToSchema, Default)]
pub struct UsersByTagSearch {
    pub user_id: String,
    pub score: usize,
}

impl From<(String, f64)> for UsersByTagSearch {
    fn from(tuple: (String, f64)) -> Self {
        UsersByTagSearch {
            user_id: tuple.0,
            score: tuple.1 as usize,
        }
    }
}

impl UserStore {
    /// Indexes user profile tags into per-label global sorted sets from a
    /// graph snapshot, streaming one label row at a time. Only for full
    /// rebuilds over quiescent or empty Redis (`db mock`, full reindex); live
    /// backfills go through the `UsersByTagsIndexBackfill` migration instead,
    /// which derives every score from live state and cannot overwrite
    /// concurrent watcher writes.
    ///
    /// # Errors
    /// Returns an error when the graph read or a Redis write fails.
    pub async fn reindex_users_by_tag(&self) -> ModelResult<()> {
        let mut rows = self
            .graph
            .execute(queries::get::global_tags_by_user())
            .await
            .map_err(GraphError::from)?;

        while let Some(row) = rows.try_next().await.map_err(GraphError::from)? {
            let label: &str = row.get("label").unwrap_or("");
            let sorted_set: Vec<(f64, &str)> = row.get("sorted_set").unwrap_or(Vec::new());
            if !label.is_empty() && !sorted_set.is_empty() {
                let key = users_by_tag_key(label);
                sorted_sets::put(&*self.cache, SORTED_PREFIX, &key, &sorted_set, None).await?;
            }
        }
        Ok(())
    }

    /// Searches users by profile tag labels with union semantics: any user
    /// whose profile carries at least one of the labels is returned, scored
    /// by the summed distinct-tagger counts, descending. Equal scores break
    /// ties by user id descending on both serving paths.
    ///
    /// A single label is served from the per-label Redis sorted set; two or
    /// more labels aggregate in the graph under a 10-second budget.
    ///
    /// # Errors
    /// Returns [`crate::models::error::ModelError::KvOperationFailed`] on
    /// Redis failures and
    /// [`crate::models::error::ModelError::GraphOperationFailed`] on graph
    /// failures, including `GraphError::QueryTimeout` when the graph path
    /// exceeds its budget.
    pub async fn search_by_tags(
        &self,
        labels: &[String],
        pagination: Pagination,
    ) -> ModelResult<Vec<UsersByTagSearch>> {
        match labels {
            // Single label: served straight from the per-label sorted set
            [label] => {
                let users = sorted_sets::get_range(
                    &*self.cache,
                    SORTED_PREFIX,
                    &users_by_tag_key(label),
                    None,
                    None,
                    pagination.skip,
                    pagination.limit,
                    SortOrder::Descending,
                )
                .await?;
                Ok(users
                    .map(|list| list.into_iter().map(Into::into).collect())
                    .unwrap_or_default())
            }
            // Union across labels needs an aggregation over multiple sorted sets,
            // so it goes to the graph instead
            _ => {
                let query =
                    queries::get::search_users_by_tags(labels, pagination.skip, pagination.limit);
                Ok(self.search_by_tags_in_graph(query).await?)
            }
        }
    }

    /// [`Self::search_by_tags`] restricted to the users in `user_id`'s
    /// `reach`, excluding `user_id`. Scores are the same as unfiltered, and an
    /// unknown user yields an empty list. Always served from the graph, which
    /// pages the result itself, under the same 10-second budget.
    ///
    /// # Errors
    /// Returns [`crate::models::error::ModelError::GraphOperationFailed`] on
    /// graph failures, including `GraphError::QueryTimeout`.
    pub async fn search_by_tags_with_reach(
        &self,
        labels: &[String],
        user_id: &str,
        reach: StreamReach,
        pagination: Pagination,
    ) -> ModelResult<Vec<UsersByTagSearch>> {
        let query = queries::get::search_users_by_tags_with_reach(
            labels,
            user_id,
            &reach,
            pagination.skip,
            pagination.limit,
        );
        Ok(self.search_by_tags_in_graph(query).await?)
    }

    async fn search_by_tags_in_graph(&self, query: Query) -> GraphResult<Vec<UsersByTagSearch>> {
        // The 10-second budget covers execution AND row streaming: execute()
        // only submits the query and the heavy work (ORDER BY materializes at
        // the first pull) happens while streaming, so a timeout on execute
        // alone lets a slow query run until the HTTP layer's 408.
        timeout(Duration::from_secs(10), async {
            let mut result = self.graph.execute(query).await?;

            let mut users = Vec::new();
            while let Some(row) = result.try_next().await? {
                let user_id: String = row.get("user_id")?;
                let score: i64 = row.get("score")?;
                users.push(UsersByTagSearch {
                    user_id,
                    score: score as usize,
                });
            }
            Ok(users)
        })
        .await
        .map_err(|_| GraphError::QueryTimeout)?
    }

    /// Syncs the per-label score for a user from the taggers set the tag
    /// handlers already maintain idempotently: the score becomes the set
    /// cardinality, and the member is removed when the set empties or when
    /// the user is in the deleted set the search writes maintain. Everything
    /// runs as one Lua script, so concurrent events for the same (user, label)
    /// cannot commit a stale score and a concurrent tombstone cannot be
    /// raced; the callers need no gating and retries converge on their own.
    /// Must run after the taggers SADD/SREM settled.
    ///
    /// # Errors
    /// Returns an error if the Redis script execution fails.
    pub async fn sync_tag_score(&self, user_id: &str, label: &str) -> ModelResult<()> {
        Ok(sorted_sets::sync_score_from_set_cardinality(
            &*self.cache,
            USER_TAGGERS_PREFIX,
            &format!("{user_id}:{label}"),
            SORTED_PREFIX,
            &users_by_tag_key(label),
            user_id,
            Some((SEARCH_DELETED_KEY, user_id)),
        )
        .await?)
    }

    /// Re-derives the user's entry in every per-label sorted set their
    /// profile tags placed them in: evicts them while they are in the deleted
    /// set, restores them once a recreated profile removed them from it. Each
    /// per-label sync checks the set atomically, so concurrent tag events
    /// cannot race the outcome. Must run after the search write that
    /// changed the set settled.
    ///
    /// # Errors
    /// Returns an error when reading the user's tag labels or syncing a
    /// label fails.
    pub async fn sync_tag_scores(&self, user_id: &str) -> ModelResult<()> {
        let key = [&USER_TAGS_KEY_PARTS[..], &[user_id]].concat().join(":");
        let mut skip = 0;
        loop {
            let page = sorted_sets::get_range(
                &*self.cache,
                SORTED_PREFIX,
                &key,
                None,
                None,
                Some(skip),
                Some(EVICT_PAGE_SIZE),
                SortOrder::Descending,
            )
            .await?;
            let Some(page) = page else { break };
            if page.is_empty() {
                break;
            }
            let page_len = page.len();
            for (label, _) in page {
                self.sync_tag_score(user_id, &label).await?;
            }
            if page_len < EVICT_PAGE_SIZE {
                break;
            }
            skip += page_len;
        }
        Ok(())
    }
}

/// List of user IDs
#[derive(Serialize, Deserialize, ToSchema, Default)]
pub struct UserSearch(pub Vec<String>);

impl UserStore {
    /// The users whose lowercase name starts with `name_prefix`, `None` if there are none.
    pub async fn search_by_name(
        &self,
        name_prefix: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<UserSearch>> {
        // Perform the lexicographical range search
        let elements = self
            .search_lex(&USER_NAME_KEY_PARTS, name_prefix, skip, limit)
            .await?;

        // If elements exist, process them to extract user_ids
        if let Some(elements) = elements {
            let user_ids: Vec<String> = elements
                .into_iter()
                .filter_map(|element| {
                    // Split by `:` and take the last part (user_id)
                    element.split(':').next_back().map(|p| p.to_string())
                })
                .collect();

            return Ok(Some(UserSearch(user_ids)));
        }

        Ok(None)
    }

    /// The users whose id starts with `id_prefix`, `None` if there are none.
    pub async fn search_by_id(
        &self,
        id_prefix: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<UserSearch>> {
        // Perform the lexicographical range search
        let elements = self
            .search_lex(&USER_ID_KEY_PARTS, id_prefix, skip, limit)
            .await?;

        Ok(elements.map(UserSearch))
    }

    /// The members of the index at `key_parts` that start with `prefix`, in any case.
    async fn search_lex(
        &self,
        key_parts: &[&str],
        prefix: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<Vec<String>>> {
        // The indexes hold lowercase names and ids
        let prefix = prefix.to_lowercase();

        let min = format!("[{prefix}"); // Inclusive range starting with "prefix"
        let max = format!("({prefix}~"); // Exclusive range ending just after "prefix"

        let key = key_parts.join(":");
        Ok(
            sorted_sets::get_lex_range(&*self.cache, SORTED_PREFIX, &key, &min, &max, skip, limit)
                .await?,
        )
    }

    /// Indexes a profile under its lowercase name and by id, and takes the user
    /// out of the deleted set. The member a rename has to drop comes from the
    /// names hash, so the call is safe to retry after any partial failure.
    pub async fn index_profile(&self, details: &UserDetails) -> ModelResult<()> {
        self.apply_search_writes(&[SearchWrite::Index {
            id: details.id.as_ref(),
            name: details.name.to_lowercase(),
        }])
        .await
    }

    /// Takes a tombstoned user out of both indexes and into the deleted set,
    /// where the users-by-tag sync reads it.
    pub async fn mark_tombstoned(&self, user_id: &str) -> ModelResult<()> {
        self.apply_search_writes(&[SearchWrite::Tombstone { id: user_id }])
            .await
    }

    /// Drops a hard-deleted user from both indexes and from the deleted set.
    pub async fn del_from_search(&self, user_id: &str) -> ModelResult<()> {
        self.apply_search_writes(&[SearchWrite::Drop { id: user_id }])
            .await
    }

    /// Indexes each user, or tombstones them when deleted, without telling a
    /// stub apart. Public only because the shipped `UsersByPkReindex1751635096`
    /// migration calls it, with every `:User`: the stubs it indexes are dropped
    /// by `UserSearchStateBackfill1792157548` later in the same migration run.
    /// Nothing else may call it; use [`Self::index_profile`],
    /// [`Self::mark_tombstoned`] or [`Self::del_from_search`].
    pub async fn put_to_search(&self, details_list: &[&UserDetails]) -> ModelResult<()> {
        let writes: Vec<SearchWrite> = details_list
            .iter()
            .map(|details| SearchWrite::for_user(details, false))
            .collect();
        self.apply_search_writes(&writes).await
    }

    /// Rebuilds the search state of every user from the graph, one keyset page
    /// at a time, and evicts each tombstone from the users-by-tag index. A
    /// discovery stub leaves the search: a node with no `uri`, which only a
    /// profile write stores, named after its key. The rebuild drops whatever an
    /// earlier pass indexed it under. A profile indexed before uris were stored
    /// keeps its entry, and so does a profile named after its key, which has a
    /// `uri`.
    ///
    /// Run with the watcher stopped: a profile event between a page's read and
    /// its write is overwritten with the page's older state. Existing state is
    /// fine: the names hash drops the member of a user renamed since the last
    /// sync.
    ///
    /// # Errors
    /// Returns an error when a graph page or a Redis write fails.
    pub async fn reindex_search(&self) -> ModelResult<()> {
        let mut after_id = String::new();
        while let Some(last_id) = self
            .reindex_search_page(&after_id, REINDEX_PAGE_SIZE)
            .await?
        {
            after_id = last_id;
        }
        Ok(())
    }

    /// Rebuilds the search state of the users on the keyset page after
    /// `after_id`, and returns the page's last id: `None` past the last page.
    async fn reindex_search_page(
        &self,
        after_id: &str,
        limit: usize,
    ) -> ModelResult<Option<String>> {
        let query = queries::get::get_users_page(after_id, limit);
        let rows = self.graph.fetch_all_rows(query).await?;
        let Some(last) = rows.last() else {
            return Ok(None);
        };
        let last_id: String = last.get("id").map_err(GraphError::from)?;

        let mut page = Vec::with_capacity(rows.len());
        for row in &rows {
            let is_stub: bool = row.get("is_stub").map_err(GraphError::from)?;
            if let (_, Some(details)) = UserDetails::from_row(row)? {
                page.push((details, is_stub));
            }
        }
        let writes: Vec<SearchWrite> = page
            .iter()
            .map(|(details, is_stub)| SearchWrite::for_user(details, *is_stub))
            .collect();
        self.apply_search_writes(&writes).await?;
        for (tombstone, _) in page.iter().filter(|(details, _)| details.deleted) {
            self.sync_tag_scores(&tombstone.id).await?;
        }
        Ok(Some(last_id))
    }

    /// The lowercase name each user is indexed under, `None` when unindexed.
    pub async fn indexed_names(&self, user_ids: &[&str]) -> ModelResult<Vec<Option<String>>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.cache.connection().await?;
        let names = redis::cmd("HMGET")
            .arg(SEARCH_NAMES_KEY)
            .arg(user_ids)
            .query_async(&mut conn)
            .await
            .map_err(RedisError::from)?;
        Ok(names)
    }

    async fn apply_search_writes(&self, writes: &[SearchWrite<'_>]) -> ModelResult<()> {
        if writes.is_empty() {
            return Ok(());
        }
        let mut invocation = SEARCH_WRITES.prepare_invoke();
        search_keys(&mut invocation);
        for write in writes {
            for arg in write.args() {
                invocation.arg(arg);
            }
        }
        let mut conn = self.cache.connection().await?;
        let _: i64 = invocation
            .invoke_async(&mut conn)
            .await
            .map_err(RedisError::from)?;
        Ok(())
    }
}

/// The four keys [`SEARCH_WRITES`] works on, in the order it reads them.
fn search_keys(invocation: &mut redis::ScriptInvocation<'_>) {
    invocation
        .key(SEARCH_NAMES_KEY)
        .key(sorted_key(&USER_NAME_KEY_PARTS))
        .key(sorted_key(&USER_ID_KEY_PARTS))
        .key(SEARCH_DELETED_KEY);
}

/// The sorted set of the users tagged `label`, scored by how many taggers gave it.
fn users_by_tag_key(label: &str) -> String {
    [&TAG_GLOBAL_USER_TAGGERS[..], &[label]].concat().join(":")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::get_redis_conn;
    use crate::db::kv::{sets, RedisResult, ScoreAction};
    use crate::models::tag::Tagged;
    use crate::utils::test_utils::random_pubky_id;
    use crate::{types::DynError, StackConfig, StackManager};

    /// The write each kind of user gets: a tombstone joins the deleted set, a
    /// stub and a live user without a name leave the search, and anyone else
    /// is indexed under their lowercase name.
    #[test]
    fn for_user_picks_the_write_from_the_node() {
        let profile = UserDetails {
            name: "Mixed Case".to_string(),
            ..UserDetails::from_pubky(random_pubky_id())
        };
        let id = profile.id.as_ref();
        let index = SearchWrite::Index {
            id,
            name: "mixed case".to_string(),
        };
        assert_eq!(SearchWrite::for_user(&profile, false), index);
        assert_eq!(
            SearchWrite::for_user(&profile, true),
            SearchWrite::Drop { id }
        );
        let tombstone = UserDetails::tombstone(&profile.id);
        assert_eq!(
            SearchWrite::for_user(&tombstone, false),
            SearchWrite::Tombstone { id }
        );
        let nameless = UserDetails {
            name: String::new(),
            ..profile.clone()
        };
        assert_eq!(
            SearchWrite::for_user(&nameless, false),
            SearchWrite::Drop { id }
        );
    }

    /// A batch with one bad entry writes nothing, as the script checks every
    /// entry before its first write: `index` without a name and an unknown
    /// operation are both refused.
    #[tokio_shared_rt::test(shared)]
    async fn test_a_bad_entry_fails_the_whole_batch() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let users = UserStore::process_wide()?;
        let good = random_pubky_id().to_string();
        let bad = random_pubky_id().to_string();

        let nameless = users
            .apply_search_writes(&[
                SearchWrite::Index {
                    id: &good,
                    name: "good".to_string(),
                },
                SearchWrite::Index {
                    id: &bad,
                    name: String::new(),
                },
            ])
            .await;
        let mut unknown = SEARCH_WRITES.prepare_invoke();
        search_keys(&mut unknown);
        for arg in ["index", good.as_str(), "good", "rename", bad.as_str(), ""] {
            unknown.arg(arg);
        }
        let mut conn = get_redis_conn().await?;
        let unknown: redis::RedisResult<i64> = unknown.invoke_async(&mut conn).await;
        let written = users.indexed_names(&[&good]).await;
        delete_user(&users, &good).await?;

        assert!(nameless.is_err(), "index without a name is refused");
        assert!(unknown.is_err(), "an unknown operation is refused");
        assert_eq!(written?, vec![None], "neither batch wrote its valid entry");
        Ok(())
    }

    /// Rebuilds only the page that starts at `user_id`: no other id falls
    /// between it and its prefix one character shorter.
    async fn reindex_one(users: &UserStore, user_id: &str) -> ModelResult<()> {
        users
            .reindex_search_page(&user_id[..user_id.len() - 1], 1)
            .await?;
        Ok(())
    }

    async fn score(users: &UserStore, key: &str, member: &str) -> RedisResult<Option<isize>> {
        sorted_sets::check_member(&*users.cache, SORTED_PREFIX, key, member).await
    }

    /// The name the hash records for `user_id`, and whether the name index
    /// holds them under `name` and the id index holds them at all.
    async fn search_state(
        users: &UserStore,
        user_id: &str,
        name: &str,
    ) -> Result<(Option<String>, bool, bool), DynError> {
        let recorded = users.indexed_names(&[user_id]).await?.pop().flatten();
        let name_member = format!("{name}:{user_id}");
        let by_name = score(users, &USER_NAME_KEY_PARTS.join(":"), &name_member).await?;
        let by_id = score(users, &USER_ID_KEY_PARTS.join(":"), user_id).await?;
        Ok((recorded, by_name.is_some(), by_id.is_some()))
    }

    /// Hard-deletes the user as the watcher does: node and search state.
    async fn delete_user(users: &UserStore, user_id: &str) -> Result<(), DynError> {
        users.del_from_graph(user_id).await?;
        users.del_from_search(user_id).await?;
        Ok(())
    }

    /// The rebuild drops only a discovery stub, with no `uri` and named after
    /// its key, from what an earlier pass indexed (`UsersByPkReindex` indexes
    /// every node). A profile indexed before uris were stored stays indexed
    /// under its name, and so does a profile named after its key, which has a
    /// `uri`.
    #[tokio_shared_rt::test(shared)]
    async fn test_reindex_drops_only_discovery_stubs() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let users = UserStore::process_wide()?;
        let stub = UserDetails::from_pubky(random_pubky_id());
        let mut legacy = UserDetails::from_pubky(random_pubky_id());
        legacy.name = "Legacy Profile".to_string();
        let mut profile = UserDetails::from_pubky(random_pubky_id());
        let ids = [&stub, &legacy, &profile].map(|details| details.id.to_string());
        let [stub_id, legacy_id, profile_id] = &ids;

        for details in [&stub, &legacy] {
            users.put_details(details).await?;
        }
        for details in [&stub, &legacy] {
            users.index_profile(details).await?;
        }
        let uri = format!("pubky://{profile_id}/pub/pubky.app/profile.json");
        users.put_profile(&mut profile, &uri).await?;

        let outcome = async {
            for user_id in &ids {
                reindex_one(&users, user_id).await?;
            }
            assert_eq!(
                search_state(&users, stub_id, stub_id).await?,
                (None, false, false),
                "the stub leaves the search"
            );
            assert_eq!(
                search_state(&users, legacy_id, "legacy profile").await?,
                (Some("legacy profile".to_string()), true, true),
                "a profile without a uri stays indexed under its name"
            );
            assert_eq!(
                search_state(&users, profile_id, profile_id).await?,
                (Some(profile_id.clone()), true, true),
                "a profile named after its key stays indexed"
            );
            Ok::<(), DynError>(())
        }
        .await;

        for user_id in &ids {
            delete_user(&users, user_id).await?;
        }
        outcome
    }

    /// The rebuild records a tombstone in the deleted set and evicts it from
    /// the users-by-tag label a tag event added it to before the set held it.
    #[tokio_shared_rt::test(shared)]
    async fn test_reindex_evicts_a_tagged_tombstone() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let users = UserStore::process_wide()?;
        let tombstone_id = random_pubky_id();
        let tombstone = tombstone_id.to_string();
        let tagger = random_pubky_id().to_string();
        let label = "reindextombstone";
        let label_key = users_by_tag_key(label);

        users
            .put_details(&UserDetails::tombstone(&tombstone_id))
            .await?;
        let tags = &users.tag_store;
        let tagged = Tagged::User(&tombstone);
        tags.add_tagger(tagged, label, &tagger).await?;
        tags.update_label_score(tagged, label, ScoreAction::Increment(1.0))
            .await?;
        users.sync_tag_score(&tombstone, label).await?;

        let outcome = async {
            reindex_one(&users, &tombstone).await?;
            let (_, deleted) =
                sets::check_member(&*users.cache, "User:Search", "Deleted", &tombstone).await?;
            assert!(deleted, "the tombstone joins the deleted set");
            let score = score(&users, &label_key, &tombstone).await?;
            assert!(score.is_none(), "the tombstone leaves users-by-tag");
            Ok::<(), DynError>(())
        }
        .await;

        delete_user(&users, &tombstone).await?;
        tags.remove_tagger(tagged, label, &tagger).await?;
        let tags_key = [&USER_TAGS_KEY_PARTS[..], &[tombstone.as_str()]].concat();
        sorted_sets::del(&*users.cache, SORTED_PREFIX, &tags_key.join(":"), &[label]).await?;
        sorted_sets::del(&*users.cache, SORTED_PREFIX, &label_key, &[&tombstone]).await?;
        outcome
    }
}
