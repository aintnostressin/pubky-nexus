use anyhow::Result;
use nexus_common::db::fetch_key_from_graph;
use nexus_common::db::graph::Query;
use nexus_common::db::kv::SortOrder;
use nexus_common::models::resource::stream::{ResourceSorting, ResourceStream};
use nexus_common::models::resource::view::ResourceView;
use nexus_common::models::resource::ResourceDetails;
use nexus_common::types::Pagination;
use serde::{Deserialize, Serialize};

/// Graph query result for a Resource tag
#[derive(Serialize, Deserialize, Debug)]
pub struct ResourceTagResult {
    pub label: String,
    pub app: Option<String>,
    pub tagger: String,
    pub uri: String,
    pub scheme: String,
}

/// Find a Resource tag in the graph database
pub async fn find_resource_tag(
    resource_id: &str,
    label: &str,
) -> Result<Option<ResourceTagResult>> {
    let query = resource_tag_query(resource_id, label);
    let result = fetch_key_from_graph(query, "details").await.unwrap();
    Ok(result)
}

/// Check if a Resource node exists in the graph
pub async fn resource_exists_in_graph(resource_id: &str) -> Result<bool> {
    let query = Query::new(
        "resource_exists",
        "
        OPTIONAL MATCH (r:Resource {id: $resource_id})
        RETURN r IS NOT NULL AS exists
        ",
    )
    .param("resource_id", resource_id);
    let result: Option<bool> = fetch_key_from_graph(query, "exists").await.unwrap();
    Ok(result.unwrap_or(false))
}

/// A Resource's details as the API reads them, `None` when it does not exist.
pub async fn find_resource_details(resource_id: &str) -> Result<Option<ResourceDetails>> {
    let view = ResourceView::get_by_id(resource_id, None, None, None, None).await?;
    Ok(view.map(|view| view.details))
}

/// Whether the Resource is a tombstone: it exists, flagged `deleted`, with no address.
pub async fn resource_is_tombstone(resource_id: &str) -> Result<bool> {
    Ok(find_resource_details(resource_id)
        .await?
        .is_some_and(|details| details.deleted && details.uri.is_empty()))
}

/// The ids the resource stream lists for `label`, newest first.
pub async fn resource_stream_ids(label: &str) -> Result<Vec<String>> {
    let pagination = Pagination {
        limit: Some(100),
        ..Default::default()
    };
    let labels = [label.to_string()];
    let keys = ResourceStream::get_resource_keys(
        pagination,
        SortOrder::Descending,
        &ResourceSorting::Timeline,
        Some(&labels),
    )
    .await?;
    Ok(keys.resource_ids)
}

/// Deletes the Resources `resource_ids` name with the tags on them: those a test wrote straight
/// to the graph, which no homeserver delete removes.
pub async fn delete_resources(resource_ids: &[&String]) -> Result<()> {
    let query = Query::new(
        "test_delete_resources",
        "UNWIND $resource_ids AS resource_id
         MATCH (r:Resource {id: resource_id})
         DETACH DELETE r",
    )
    .param(
        "resource_ids",
        resource_ids
            .iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>(),
    );
    nexus_common::db::exec_single_row(query).await?;
    Ok(())
}

/// Forgets the takedown recorded under `key`: nothing in Nexus lifts one yet.
pub async fn forget_takedown(key: &str) -> Result<()> {
    let query = Query::new(
        "test_forget_takedown",
        "MATCH (t:Takedown {uri: $uri}) DELETE t",
    )
    .param("uri", key);
    nexus_common::db::exec_single_row(query).await?;
    Ok(())
}

/// Count TAGGED relationships pointing to a Resource
pub async fn count_resource_tags(resource_id: &str) -> Result<i64> {
    let query = Query::new(
        "count_resource_tags",
        "
        MATCH (:User)-[t:TAGGED]->(:Resource {id: $resource_id})
        RETURN count(t) AS tag_count
        ",
    )
    .param("resource_id", resource_id);
    let result: Option<i64> = fetch_key_from_graph(query, "tag_count").await.unwrap();
    Ok(result.unwrap_or(0))
}

/// The newest `indexed_at` among the TAGGED edges on a Resource: its timeline position.
pub async fn latest_tag_indexed_at(resource_id: &str) -> Result<Option<i64>> {
    let query = Query::new(
        "latest_tag_indexed_at",
        "
        MATCH (:User)-[t:TAGGED]->(:Resource {id: $resource_id})
        RETURN MAX(t.indexed_at) AS latest
        ",
    )
    .param("resource_id", resource_id);
    let result: Option<i64> = fetch_key_from_graph(query, "latest").await.unwrap();
    Ok(result)
}

/// Compute the resource_id for a given URI (for test assertions)
pub fn compute_resource_id(uri: &str) -> String {
    let (normalized, _) = nexus_common::universal_tag::normalize::normalize_uri(uri).unwrap();
    nexus_common::universal_tag::normalize::resource_id(&normalized)
}

fn resource_tag_query(resource_id: &str, label: &str) -> Query {
    Query::new(
        "resource_tag_query",
        "
        MATCH (tagger:User)-[t:TAGGED {label: $label}]->(r:Resource {id: $resource_id})
        RETURN {
            label: t.label,
            app: t.app,
            tagger: tagger.id,
            uri: r.uri,
            scheme: r.scheme
        } AS details
        ",
    )
    .param("resource_id", resource_id)
    .param("label", label)
}
