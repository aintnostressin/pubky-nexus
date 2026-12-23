use super::{Followers, Following, Friends};
use crate::db::graph::Query;
use crate::db::kv::sets;
use crate::db::{get_neo4j_graph, get_redis_cache, queries, Cache, Graph, OperationOutcome};
use crate::models::error::ModelResult;
use chrono::Utc;
use std::collections::HashSet;
use std::sync::Arc;

/// Reads and writes who follows whom: the `FOLLOWS` edges in the [`Graph`] and, in the
/// [`Cache`], each user's followers and following as sets of ids.
///
/// The watcher owns the sets. A read that misses them is answered from the graph and written
/// back nowhere: a read during a follow delete (Redis cleared, edge not yet deleted) would
/// cache the unfollowed edge for good (#1244).
#[derive(Clone)]
pub struct FollowStore {
    pub(super) graph: Arc<dyn Graph>,
    cache: Arc<dyn Cache>,
}

/// One of the two sets kept for a user.
#[derive(Clone, Copy)]
enum FollowSet {
    /// Those who follow the user
    Followers,
    /// Those the user follows
    Following,
}

impl FollowSet {
    fn prefix(self) -> &'static str {
        match self {
            Self::Followers => "Followers",
            Self::Following => "Following",
        }
    }

    /// Reads the set from the graph: one row, with the ids under [`Self::ids_field`].
    fn query(self, user_id: &str) -> Query {
        match self {
            Self::Followers => queries::get::get_user_followers(user_id),
            Self::Following => queries::get::get_user_following(user_id),
        }
    }

    fn ids_field(self) -> &'static str {
        match self {
            Self::Followers => "follower_ids",
            Self::Following => "following_ids",
        }
    }
}

impl FollowStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self { graph, cache }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    /// Who follows `user_id`, `None` if there is no such user.
    pub async fn followers(
        &self,
        user_id: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<Followers>> {
        let ids = self.get(FollowSet::Followers, user_id, skip, limit).await?;
        Ok(ids.map(Followers))
    }

    /// Whom `user_id` follows, `None` if there is no such user.
    pub async fn following(
        &self,
        user_id: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<Following>> {
        let ids = self.get(FollowSet::Following, user_id, skip, limit).await?;
        Ok(ids.map(Following))
    }

    /// Those `user_id` follows who follow back, `None` if there is no such user.
    pub async fn friends(
        &self,
        user_id: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<Friends>> {
        // Fetch following and followers, limit to 10K
        let following_opt = self.following(user_id, None, Some(10000)).await?;
        let followers_opt = self.followers(user_id, None, Some(10000)).await?;

        // A `Some` (even if empty) from either side means the user exists; `None`
        // from both means the user was not found. This lets an existing user with
        // no mutual friends return `Some(empty)` (200 []) instead of a 404.
        let user_exists = following_opt.is_some() || followers_opt.is_some();

        let following = following_opt.unwrap_or_default().0;
        let followers: HashSet<String> = followers_opt.unwrap_or_default().0.into_iter().collect();

        // Intersection of following and followers (mutual friends), O(n + m).
        let friends: Vec<String> = following
            .into_iter()
            .filter(|user_id| followers.contains(user_id))
            .collect();

        if friends.is_empty() && !user_exists {
            return Ok(None);
        }
        Ok(Some(Friends(page(friends, skip, limit))))
    }

    /// Whether `follower_id` is in the followers set of `user_id`. Asks the cache only.
    pub async fn has_follower(&self, user_id: &str, follower_id: &str) -> ModelResult<bool> {
        self.is_in(FollowSet::Followers, user_id, follower_id).await
    }

    /// Whether `followee_id` is in the following set of `user_id`. Asks the cache only.
    pub async fn is_following(&self, user_id: &str, followee_id: &str) -> ModelResult<bool> {
        self.is_in(FollowSet::Following, user_id, followee_id).await
    }

    /// Whether the two follow each other, by their following sets.
    pub async fn are_friends(&self, user_a_id: &str, user_b_id: &str) -> ModelResult<bool> {
        let (a_follows_b, b_follows_a) = tokio::try_join!(
            self.is_following(user_a_id, user_b_id),
            self.is_following(user_b_id, user_a_id),
        )?;
        Ok(a_follows_b && b_follows_a)
    }

    /// Writes the edge to the graph. An edge written again keeps the time it was first indexed.
    pub async fn put_to_graph(
        &self,
        follower_id: &str,
        followee_id: &str,
    ) -> ModelResult<OperationOutcome> {
        let indexed_at = Utc::now().timestamp_millis();
        let query = queries::put::create_follow(follower_id, followee_id, indexed_at);
        Ok(self.graph.run_operation(query).await?)
    }

    pub async fn del_from_graph(
        &self,
        follower_id: &str,
        followee_id: &str,
    ) -> ModelResult<OperationOutcome> {
        let query = queries::del::delete_follow(follower_id, followee_id);
        Ok(self.graph.run_operation(query).await?)
    }

    /// Adds the follow to the sets of both users. Both writes run to the end, even if one fails.
    pub async fn put_to_index(&self, follower_id: &str, followee_id: &str) -> ModelResult<()> {
        let (follower, followee) = ([follower_id], [followee_id]);
        let (followers, following) = tokio::join!(
            self.add(FollowSet::Followers, followee_id, &follower),
            self.add(FollowSet::Following, follower_id, &followee),
        );
        followers.and(following)
    }

    /// Takes the follow out of the sets of both users. Both writes run to the end, even if one
    /// fails.
    pub async fn del_from_index(&self, follower_id: &str, followee_id: &str) -> ModelResult<()> {
        let (followers, following) = tokio::join!(
            self.remove(FollowSet::Followers, followee_id, follower_id),
            self.remove(FollowSet::Following, follower_id, followee_id),
        );
        followers.and(following)
    }

    /// Writes both sets of `user_id` from the graph.
    pub async fn reindex(&self, user_id: &str) -> ModelResult<()> {
        tokio::try_join!(
            self.reindex_set(FollowSet::Followers, user_id),
            self.reindex_set(FollowSet::Following, user_id),
        )?;
        Ok(())
    }

    async fn reindex_set(&self, set: FollowSet, user_id: &str) -> ModelResult<()> {
        let Some(ids) = self.get_from_graph(set, user_id).await? else {
            tracing::error!(
                "{}: Could not found user follow relationship in the graph",
                user_id
            );
            return Ok(());
        };
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        self.add(set, user_id, &ids).await
    }

    async fn get(
        &self,
        set: FollowSet,
        user_id: &str,
        skip: Option<usize>,
        limit: Option<usize>,
    ) -> ModelResult<Option<Vec<String>>> {
        let indexed = sets::get_range(&*self.cache, set.prefix(), user_id, skip, limit).await?;
        if indexed.is_some() {
            return Ok(indexed);
        }
        let ids = self.get_from_graph(set, user_id).await?;
        Ok(ids.map(|ids| page(ids, skip, limit)))
    }

    /// `None` is reserved for a user the graph does not have.
    async fn get_from_graph(
        &self,
        set: FollowSet,
        user_id: &str,
    ) -> ModelResult<Option<Vec<String>>> {
        let Some(row) = self.graph.fetch_row(set.query(user_id)).await? else {
            return Ok(None);
        };
        if !row.get("user_exists").unwrap_or(false) {
            return Ok(None);
        }
        Ok(match row.get::<Option<Vec<String>>>(set.ids_field()) {
            Ok(ids) => Some(ids.unwrap_or_default()),
            Err(_) => None,
        })
    }

    async fn is_in(&self, set: FollowSet, user_id: &str, member: &str) -> ModelResult<bool> {
        let (_, is_member) =
            sets::check_member(&*self.cache, set.prefix(), user_id, member).await?;
        Ok(is_member)
    }

    async fn add(&self, set: FollowSet, user_id: &str, members: &[&str]) -> ModelResult<()> {
        Ok(sets::put(&*self.cache, set.prefix(), user_id, members, None).await?)
    }

    async fn remove(&self, set: FollowSet, user_id: &str, member: &str) -> ModelResult<()> {
        Ok(sets::del(&*self.cache, set.prefix(), user_id, &[member]).await?)
    }
}

/// The page of `ids` that `skip` and `limit` name.
fn page(ids: Vec<String>, skip: Option<usize>, limit: Option<usize>) -> Vec<String> {
    ids.into_iter()
        .skip(skip.unwrap_or(0))
        .take(limit.unwrap_or(usize::MAX))
        .collect()
}
