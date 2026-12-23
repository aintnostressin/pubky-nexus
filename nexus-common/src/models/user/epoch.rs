use serde::de::{value, IntoDeserializer};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use utoipa::ToSchema;

/// A user's indexing epoch: Nexus indexing state, not app data. Users are born `V0`, except
/// the node the flip creates for a user whose first event is their `social/v1` profile.
///
/// Stored as `epoch` on the `:User` node (a node without one reads as `V0`) and
/// carried by [`super::UserDetails`] for the API. The watcher reads it with
/// [`super::UserStore::epoch`]. It has no index of its own.
#[derive(Serialize, Deserialize, ToSchema, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Epoch {
    #[default]
    V0,
    V1,
}

impl Epoch {
    /// The plain string form (`"v0"`/`"v1"`), the same one serde writes to the
    /// graph property and the JSON field.
    pub fn as_str(self) -> &'static str {
        match self {
            Epoch::V0 => "v0",
            Epoch::V1 => "v1",
        }
    }
}

impl FromStr for Epoch {
    type Err = value::Error;

    /// Parses the plain string form through serde, so `"V1"` is rejected exactly
    /// as it is in the graph and the JSON.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::deserialize(s.into_deserializer())
    }
}

#[cfg(test)]
mod tests {
    use super::Epoch;
    use crate::db::fetch_key_from_graph;
    use crate::db::graph::Query;
    use crate::models::user::{UserDetails, UserStore};
    use crate::{types::DynError, utils::test_utils::random_pubky_id, StackConfig, StackManager};

    #[test]
    fn plain_string_form_matches_serde() {
        for (epoch, s) in [(Epoch::V0, "v0"), (Epoch::V1, "v1")] {
            assert_eq!(epoch.as_str(), s);
            assert_eq!(serde_json::to_value(epoch).unwrap(), s);
            assert_eq!(serde_json::from_value::<Epoch>(s.into()).unwrap(), epoch);
            assert_eq!(s.parse::<Epoch>().unwrap(), epoch);
        }
        assert_eq!(Epoch::default(), Epoch::V0);
    }

    #[test]
    fn rejects_unknown_forms() {
        for raw in ["V1", "v2", ""] {
            assert!(raw.parse::<Epoch>().is_err(), "{raw:?} should not parse");
        }
    }

    /// The graph read gives `V0` for a missing node and a node without an epoch, and the
    /// stored value otherwise.
    #[tokio_shared_rt::test(shared)]
    async fn epoch_reads_the_node() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let users = UserStore::process_wide()?;

        let user_id = random_pubky_id();
        let id = user_id.to_string();
        assert_eq!(users.epoch(&id).await?, Epoch::V0, "no node");

        users
            .put_details(&UserDetails::from_pubky(user_id.clone()))
            .await?;
        assert_eq!(users.epoch(&id).await?, Epoch::V0, "no epoch");

        users.set_epoch_v1(&user_id).await?;
        assert_eq!(users.epoch(&id).await?, Epoch::V1, "stored v1");

        users.del_from_graph(&id).await?;
        Ok(())
    }

    /// The `v1` write creates a missing node as a stub at `v1`, named by its key like an
    /// ingested user's, and a profile write then fills it in and keeps the epoch.
    #[tokio_shared_rt::test(shared)]
    async fn set_epoch_v1_creates_a_missing_node_as_a_stub_at_v1() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let users = UserStore::process_wide()?;

        let user_id = random_pubky_id();
        let id = user_id.to_string();
        users.set_epoch_v1(&user_id).await?;

        let stub = users
            .details(&id)
            .await?
            .expect("the write creates the node");
        assert_eq!(stub.name, id);
        assert_eq!(stub.epoch, Epoch::V1);
        assert!(!stub.deleted);
        assert_eq!(users.epoch(&id).await?, Epoch::V1);
        // A read through `UserDetails` turns a missing property into `[]` too, so read the node
        let stored_links = Query::new(
            "stub_links",
            "MATCH (u:User {id: $id}) RETURN u.links AS links",
        )
        .param("id", id.as_str());
        let stored_links: Option<String> = fetch_key_from_graph(stored_links, "links").await?;
        assert_eq!(
            stored_links.as_deref(),
            Some("[]"),
            "the stub stores an empty list"
        );

        let uri = format!("pubky://{id}/pub/social/v1/profile.json");
        let mut profile = UserDetails::from_pubky(user_id);
        profile.name = "Stub:Filled".to_string();
        users.put_profile(&mut profile, &uri).await?;
        assert_eq!(profile.epoch, Epoch::V1);
        let filled = users.details(&id).await?.expect("the node stays");
        assert_eq!(filled.name, "Stub:Filled");
        assert_eq!(filled.epoch, Epoch::V1);

        users.del_from_graph(&id).await?;
        Ok(())
    }

    /// A profile or tombstone write sets the stored epoch on the struct and keeps it, the
    /// in-memory `V0` notwithstanding.
    #[tokio_shared_rt::test(shared)]
    async fn user_writes_set_and_keep_the_stored_epoch() -> Result<(), DynError> {
        StackManager::setup(&StackConfig::default()).await?;
        let users = UserStore::process_wide()?;

        let user_id = random_pubky_id();
        let id = user_id.to_string();
        let uri = format!("pubky://{id}/pub/social/v1/profile.json");
        let mut profile = UserDetails::from_pubky(user_id.clone());
        users.put_profile(&mut profile, &uri).await?;
        assert_eq!(profile.epoch, Epoch::V0, "new node");

        users.set_epoch_v1(&user_id).await?;
        let mut profile = UserDetails::from_pubky(user_id.clone());
        users.put_profile(&mut profile, &uri).await?;
        assert_eq!(profile.epoch, Epoch::V1, "profile");
        let mut tombstone = UserDetails::tombstone(&user_id);
        users.put_tombstone(&mut tombstone).await?;
        assert_eq!(tombstone.epoch, Epoch::V1, "tombstone");
        assert_eq!(users.epoch(&id).await?, Epoch::V1, "kept");

        users.del_from_graph(&id).await?;
        Ok(())
    }
}
