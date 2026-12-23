use super::details::match_to_ids;
use super::{Epoch, Relationship, StoredRecord, UserCounts, UserDetails};
use crate::db::graph::Query;
use crate::db::{
    get_neo4j_graph, get_redis_cache, queries, Cache, Graph, GraphError, GraphResult,
    OperationOutcome,
};
use crate::models::error::ModelResult;
use crate::models::follow::FollowStore;
use crate::models::tag::TagStore;
use pubky_social_specs::PubkyId;
use std::collections::HashMap;
use std::sync::Arc;

/// Reads and writes the users: the `:User` nodes with their homeserver binding and their epoch
/// in the [`Graph`] and, in the [`Cache`], what the user search reads.
///
/// A user's details and counts are read from the graph on every call and cached nowhere. A
/// [`super::UserView`] also holds the user's tags and their relationship with the viewer, which
/// come from a [`TagStore`] and a [`FollowStore`] over the same connections.
#[derive(Clone)]
pub struct UserStore {
    pub(super) graph: Arc<dyn Graph>,
    pub(super) cache: Arc<dyn Cache>,
    pub(super) follow_store: FollowStore,
    pub(super) tag_store: TagStore,
}

impl UserStore {
    pub fn new(graph: Arc<dyn Graph>, cache: Arc<dyn Cache>) -> Self {
        Self {
            follow_store: FollowStore::new(graph.clone(), cache.clone()),
            tag_store: TagStore::new(graph.clone(), cache.clone()),
            graph,
            cache,
        }
    }

    /// Over the process-wide connections, for the callers that are given no store.
    pub fn process_wide() -> ModelResult<Self> {
        Ok(Self::new(get_neo4j_graph()?, get_redis_cache()?))
    }

    /// True only when every id has a `User` node.
    pub async fn exist(&self, user_ids: &[&str]) -> ModelResult<bool> {
        let query = queries::get::users_exist(user_ids);
        let exist = self.graph.fetch_key(query, "all_exist").await?;
        Ok(exist.unwrap_or(false))
    }

    /// Reads the user's details from the graph: `None` when there is no such
    /// node, or when the node does not deserialize (see [`UserDetails::from_row`]).
    pub async fn details(&self, user_id: &str) -> ModelResult<Option<UserDetails>> {
        Ok(self.details_by_ids(&[user_id]).await?.pop().flatten())
    }

    /// Reads each user's details from the graph: one slot per id, in order,
    /// `None` where there is no such node or it does not deserialize (see
    /// [`UserDetails::from_row`]); callers that filter rankings evict on `None`.
    pub async fn details_by_ids(
        &self,
        user_ids: &[impl AsRef<str>],
    ) -> ModelResult<Vec<Option<UserDetails>>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = user_ids.iter().map(AsRef::as_ref).collect();
        let query = queries::get::get_users_details_by_ids(&ids);
        let rows = self.graph.fetch_all_rows(query).await?;
        let found = rows
            .iter()
            .map(UserDetails::from_row)
            .collect::<GraphResult<Vec<_>>>()?;
        Ok(match_to_ids(&ids, found))
    }

    /// Counts are a graph COUNT per field; nothing caches them.
    pub async fn counts(&self, user_id: &str) -> ModelResult<Option<UserCounts>> {
        Ok(self.counts_by_ids(&[user_id]).await?.pop().flatten())
    }

    /// One graph round-trip for a page of users; one slot per id, `None` for
    /// ids with no `User` node.
    pub async fn counts_by_ids(
        &self,
        user_ids: &[impl AsRef<str>],
    ) -> ModelResult<Vec<Option<UserCounts>>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = user_ids.iter().map(AsRef::as_ref).collect();
        let query = queries::get::user_counts_by_ids(&ids);
        let rows = self.graph.fetch_all_rows(query).await?;

        let mut by_id: HashMap<String, UserCounts> = HashMap::with_capacity(rows.len());
        for row in rows {
            if row.get::<bool>("exists")? {
                by_id.insert(row.get("id")?, row.get("counts")?);
            }
        }
        Ok(ids.iter().map(|id| by_id.get(*id).cloned()).collect())
    }

    /// `None` without a viewer or when either user has no graph node.
    pub async fn relationship(
        &self,
        user_id: &str,
        viewer_id: Option<&str>,
    ) -> ModelResult<Option<Relationship>> {
        let Some(viewer_id) = viewer_id else {
            return Ok(None);
        };
        if !self.exist(&[user_id, viewer_id]).await? {
            return Ok(None);
        }
        Ok(Some(
            self.relationship_from_follow_sets(user_id, viewer_id)
                .await?,
        ))
    }

    /// Follow membership from the Followers sets. Callers settle that both
    /// users exist first; a page does that once, not per row.
    pub(super) async fn relationship_from_follow_sets(
        &self,
        user_id: &str,
        viewer_id: &str,
    ) -> ModelResult<Relationship> {
        let (following, followed_by) = tokio::try_join!(
            self.follow_store.has_follower(user_id, viewer_id),
            self.follow_store.has_follower(viewer_id, user_id),
        )?;
        Ok(Relationship {
            followed_by,
            following,
        })
    }

    /// Writes the node without a `uri`, keeping the stored one, and overwrites every other
    /// profile field. Key discovery must not use it: see [`Self::create_stub`].
    pub async fn put_details(&self, details: &UserDetails) -> ModelResult<()> {
        self.run(queries::put::create_user(details, None)?).await
    }

    /// Creates `user_id`'s node as the stub [`UserDetails::from_pubky`] gives, unless the user
    /// has a node: a profile indexed since the caller last looked is kept as it is.
    pub async fn create_stub(&self, user_id: &PubkyId) -> ModelResult<()> {
        let stub = UserDetails::from_pubky(user_id.clone());
        self.run(queries::put::create_user_stub(&stub)).await
    }

    /// Writes a profile read from the homeserver, storing `uri` (its event path) on the node.
    ///
    /// The write keeps the epoch stored on the node, and sets it on `profile`.
    pub async fn put_profile(&self, profile: &mut UserDetails, uri: &str) -> ModelResult<()> {
        let query = queries::put::create_user(profile, Some(uri))?;
        profile.epoch = self.fetch_epoch(query).await?;
        Ok(())
    }

    /// Writes a [`UserDetails::tombstone`], keeping the stored `uri`. The write keeps the epoch
    /// stored on the node, and sets it on `tombstone`.
    pub async fn put_tombstone(&self, tombstone: &mut UserDetails) -> ModelResult<()> {
        let query = queries::put::create_user(tombstone, None)?;
        tombstone.epoch = self.fetch_epoch(query).await?;
        Ok(())
    }

    /// Whether anything in the graph still points at the user, or they at it:
    /// [`OperationOutcome::Updated`] when something does, [`OperationOutcome::CreatedOrDeleted`]
    /// when the node can be deleted, [`OperationOutcome::MissingDependency`] when there is none.
    pub async fn is_safe_to_delete(&self, user_id: &str) -> ModelResult<OperationOutcome> {
        let query = queries::get::user_is_safe_to_delete(user_id);
        Ok(self.graph.run_operation(query).await?)
    }

    pub async fn del_from_graph(&self, user_id: &str) -> ModelResult<()> {
        self.run(queries::del::delete_user(user_id)).await
    }

    /// Binds a user to a homeserver without a PKDNS record, as tests do, recording
    /// the `HOSTED_BY` relationship and `resolved_at`; the resolver and the ingestor
    /// bind from the record they resolved, see [`Self::set_homeserver_from_record`].
    pub async fn set_homeserver(&self, user_id: &str, homeserver_id: &str) -> ModelResult<()> {
        let query = queries::put::set_user_homeserver(user_id, homeserver_id, None);
        self.run(query).await
    }

    /// Binds a user to the homeserver their PKDNS record names, keeping the record
    /// on the `HOSTED_BY` relationship.
    pub async fn set_homeserver_from_record(
        &self,
        user_id: &str,
        homeserver_id: &str,
        record: &StoredRecord,
    ) -> ModelResult<()> {
        let query = queries::put::set_user_homeserver(user_id, homeserver_id, Some(record));
        self.run(query).await
    }

    /// Toggles the stale flag on a user's existing homeserver mapping, keeping the
    /// PKDNS record the flag was applied from on the relationship when there is one.
    pub async fn set_homeserver_stale(
        &self,
        user_id: &str,
        stale: bool,
        record: Option<&StoredRecord>,
    ) -> ModelResult<()> {
        let query = queries::put::set_user_homeserver_stale(user_id, stale, record);
        self.run(query).await
    }

    /// The epoch stored on `user_id`'s `User` node; `V0` when the node has none, or when
    /// there is no node yet.
    pub async fn epoch(&self, user_id: &str) -> ModelResult<Epoch> {
        self.fetch_epoch(queries::get::get_user_epoch(user_id))
            .await
    }

    /// Moves `user_id`'s `User` node to `V1`; a missing node is created as the stub
    /// [`UserDetails::from_pubky`] gives, for the user whose first event is their `social/v1`
    /// profile. Nothing writes `V0` over a stored epoch, so the epoch only moves up.
    pub async fn set_epoch_v1(&self, user_id: &PubkyId) -> ModelResult<()> {
        let stub = UserDetails::from_pubky(user_id.clone());
        self.run(queries::put::set_user_epoch_v1(&stub)).await
    }

    /// Runs `query`, which returns a user's stored epoch as `epoch`; `V0` when it returns none.
    async fn fetch_epoch(&self, query: Query) -> ModelResult<Epoch> {
        let epoch = self.graph.fetch_key(query, "epoch").await?;
        Ok(epoch.unwrap_or_default())
    }

    async fn run(&self, query: Query) -> ModelResult<()> {
        Ok(self.graph.run(query).await.map_err(GraphError::from)?)
    }
}
