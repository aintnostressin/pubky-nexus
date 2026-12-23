use std::panic::{resume_unwind, AssertUnwindSafe};

use anyhow::Result;
use axum::http::StatusCode;
use chrono::Utc;
use futures_util::FutureExt;
use nexus_common::db::get_neo4j_graph;
use nexus_common::db::graph::Query;
use nexus_common::models::file::FileStore;
use nexus_common::utils::test_utils::default_graph_tests;
use nexus_webapi::models::ErrorResponsePayload;
use pubky_social_specs::legacy_v0::file_uri_builder;
use tokio::time::{timeout, Duration};

use crate::utils::server::TestServiceServer;
use crate::utils::{get_request, invalid_get_request};

// From docker/test-graph/mocks/files.cypher; no other test reads this file.
const GRAPH_UPDATE_FILE_OWNER: &str = "y4euc58gnmxun9wo87gwmanu6kztt9pgw1zz1yp1azp7trrsjamy";
const GRAPH_UPDATE_FILE_ID: &str = "2ZK4GRPHUPD00";
const GRAPH_UPDATE_FILE_NAME: &str = "graph_update_file";

fn file_details_path(uri: &str) -> String {
    format!(
        "/v0/files/file/{}",
        url::form_urlencoded::byte_serialize(uri.as_bytes()).collect::<String>()
    )
}

#[tokio_shared_rt::test(shared)]
async fn test_file_details() -> Result<()> {
    let test_file_id = "2ZK2H8P2T5NG0";
    let test_file_user = "y4euc58gnmxun9wo87gwmanu6kztt9pgw1zz1yp1azp7trrsjamy";

    let test_file_uri = file_uri_builder(test_file_user.into(), test_file_id.into());

    let json_body = get_request(&file_details_path(&test_file_uri)).await?;

    assert_eq!(json_body["id"], test_file_id);
    assert_eq!(json_body["owner_id"], test_file_user);

    Ok(())
}

/// A change to a file's graph metadata shows on the next read, whatever Redis holds.
#[tokio_shared_rt::test(shared)]
async fn test_file_details_follow_graph_updates() -> Result<()> {
    let uri = file_uri_builder(GRAPH_UPDATE_FILE_OWNER.into(), GRAPH_UPDATE_FILE_ID.into());
    let path = file_details_path(&uri);

    let body = get_request(&path).await?;
    assert_eq!(body["name"], GRAPH_UPDATE_FILE_NAME);

    let file_store = FileStore::new(default_graph_tests().await);
    let mut file = file_store
        .get(GRAPH_UPDATE_FILE_OWNER, GRAPH_UPDATE_FILE_ID)
        .await?
        .expect("fixture file in the graph");
    let renamed = format!("renamed-{}", Utc::now().timestamp_millis());
    file.name = renamed.clone();
    file_store.put(&file).await?;

    // Catch a failed request, error or status panic, so it cannot skip the restore below.
    let read = AssertUnwindSafe(get_request(&path)).catch_unwind().await;

    // Put the fixture back before checking the read, so a failure does not leave it renamed.
    file.name = GRAPH_UPDATE_FILE_NAME.to_string();
    file_store.put(&file).await?;

    let body = read.unwrap_or_else(|panic| resume_unwind(panic))?;
    assert_eq!(body["name"], renamed);

    Ok(())
}

/// A busy watcher does not hold up the API's file reads: with every connection of the
/// process-wide pool taken, the running API still answers from its own.
#[tokio_shared_rt::test(shared)]
async fn test_file_details_with_the_process_wide_pool_exhausted() -> Result<()> {
    TestServiceServer::get_test_server().await;
    let file_id = "2ZK2H8P2T5NG0";
    let uri = file_uri_builder(GRAPH_UPDATE_FILE_OWNER.into(), file_id.into());

    // A result nobody reads keeps its connection. Take them until none is left to give.
    let graph = get_neo4j_graph()?;
    let mut held = Vec::new();
    while let Ok(result) = timeout(
        Duration::from_millis(500),
        graph.execute(Query::new("hold_connection", "RETURN 1")),
    )
    .await
    {
        held.push(result?);
        assert!(held.len() < 64, "the pool never ran out: it holds 16");
    }

    let body = timeout(
        Duration::from_secs(5),
        get_request(&file_details_path(&uri)),
    )
    .await
    .expect("the API waited for a process-wide connection")?;

    assert_eq!(body["id"], file_id);
    Ok(())
}

/// The frozen v0 contract: a `social/v1` file address is no v0 file, so the route answers the
/// 400 it answers for any address that is not one, with the same message.
#[tokio_shared_rt::test(shared)]
async fn test_file_details_rejects_a_v1_address() -> Result<()> {
    let uri = pubky_social_specs::file_uri_builder(
        GRAPH_UPDATE_FILE_OWNER.into(),
        "PZBQ010FF079VVZPQG1RNFN6DR.png".into(),
    );

    let res = invalid_get_request(&file_details_path(&uri), StatusCode::BAD_REQUEST).await?;

    let payload: ErrorResponsePayload = serde_json::from_value(res)?;
    assert!(
        payload.error.contains("Malformed file URI"),
        "{}",
        payload.error
    );
    Ok(())
}
