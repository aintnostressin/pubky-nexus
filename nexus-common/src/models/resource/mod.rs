pub mod references;
pub mod stream;
pub mod tag;
pub mod view;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::db::{exec_single_row, fetch_all_rows_from_graph, queries};
use crate::models::error::ModelResult;

/// A `Resource` the moderator took down is a tombstone: `deleted` with an empty `uri`. Its tags
/// stay on it, as a deleted post's do.
#[derive(Debug, Clone, Serialize, Deserialize, Default, ToSchema)]
pub struct ResourceDetails {
    pub id: String,
    pub uri: String,
    pub scheme: String,
    pub indexed_at: i64,
    #[serde(default)]
    pub deleted: bool,
}

impl ResourceDetails {
    /// The id and address of every Resource of `scheme` whose address starts with `prefix`.
    pub async fn ids_by_uri_prefix(
        scheme: &str,
        prefix: &str,
    ) -> ModelResult<Vec<(String, String)>> {
        let rows = fetch_all_rows_from_graph(queries::get::resources_by_uri_prefix(scheme, prefix))
            .await?;
        rows.iter()
            .map(|row| Ok((row.get("resource_id")?, row.get("uri")?)))
            .collect()
    }

    /// Makes tombstones of the Resources `resource_ids` names: clears their address and flags
    /// them `deleted`, keeping the tags on them. A missing one is skipped.
    pub async fn tombstone(resource_ids: &[String]) -> ModelResult<()> {
        if resource_ids.is_empty() {
            return Ok(());
        }
        exec_single_row(queries::put::tombstone_resources(resource_ids)).await?;
        Ok(())
    }
}
