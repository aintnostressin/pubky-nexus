//! The routes on a store read through the API's own connections, not the process-wide ones the
//! watcher and the jobs use. No test here starts the shared server or sets the stack up, so a
//! read that reached for the process-wide connection would find none and answer 500. That
//! needs a process per test, which nextest gives.

use anyhow::Result;
use axum::body::{to_bytes, Body};
use axum::http::{header::CONTENT_TYPE, Request, StatusCode};
use axum::Router;
use nexus_common::utils::test_utils::{
    default_cache_tests, default_graph_tests, default_ingestor_tests,
};
use nexus_common::RateLimitConfig;
use nexus_webapi::media::test_utils::default_subprocess_tests;
use nexus_webapi::media::MediaPermits;
use nexus_webapi::routes::{app_routes, build_app, AppState};
use pubky_social_specs::legacy_v0::file_uri_builder;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::watch;
use tower::ServiceExt;

// From docker/test-graph/mocks/files.cypher
const OWNER: &str = "y4euc58gnmxun9wo87gwmanu6kztt9pgw1zz1yp1azp7trrsjamy";
const FILE_ID: &str = "2ZK2H8P2T5NG0";

async fn app(files_dir: &TempDir) -> Result<Router> {
    let state = AppState::new(
        default_graph_tests().await,
        default_cache_tests().await,
        files_dir.path().to_path_buf(),
        default_ingestor_tests(),
        MediaPermits::new(1),
        default_subprocess_tests(),
    );
    let (_tx, rx) = watch::channel(false);
    let routes = app_routes(state.clone(), &RateLimitConfig::default(), rx);
    Ok(build_app(routes, state, 30, 10 * 1024 * 1024))
}

async fn json_response(app: Router, request: Request<Body>) -> Result<(StatusCode, Value)> {
    let response = app.oneshot(request).await?;
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    Ok((status, serde_json::from_slice(&body)?))
}

#[tokio::test]
async fn file_details_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let uri = file_uri_builder(OWNER.into(), FILE_ID.into());
    let encoded: String = url::form_urlencoded::byte_serialize(uri.as_bytes()).collect();
    let request = Request::get(format!("/v0/files/file/{encoded}")).body(Body::empty())?;

    let (status, body) = json_response(app(&files_dir).await?, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], FILE_ID);
    Ok(())
}

#[tokio::test]
async fn files_by_uris_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let uri = file_uri_builder(OWNER.into(), FILE_ID.into());
    let request = Request::post("/v0/files/by_ids")
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "uris": [uri] }).to_string()))?;

    let (status, body) = json_response(app(&files_dir).await?, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body[0]["id"], FILE_ID);
    Ok(())
}

// From docker/test-graph/mocks/search-reach.cypher
const OBSERVER: &str = "wnhrmj3b1tt3n6fr7fhedgak4q11e9i1uxm4dmiactgeobyu9wpy";
const FRIEND: &str = "x4rt7xeww7k48jwoomu8gwhsa3t775okm9onhc9dzmwpm8mzupay";

#[tokio::test]
async fn follow_lists_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    for list in ["followers", "following", "friends"] {
        let request = Request::get(format!("/v0/user/{OBSERVER}/{list}")).body(Body::empty())?;

        let (status, body) = json_response(app(&files_dir).await?, request).await?;

        assert_eq!(status, StatusCode::OK, "{list}: {body}");
        let ids = body.as_array().expect("a list of ids");
        assert!(ids.contains(&json!(FRIEND)), "{list}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn reach_set_needs_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let request = Request::get(format!("/v1/user/{OBSERVER}/reach-set")).body(Body::empty())?;

    let (status, body) = json_response(app(&files_dir).await?, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    let authors = body["authors"].as_array().expect("a list of ids");
    assert!(authors.contains(&json!(FRIEND)), "{body}");
    Ok(())
}
