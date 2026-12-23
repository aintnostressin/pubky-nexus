//! The routes on a store read through the API's own connections, not the process-wide ones the
//! watcher and the jobs use. No test here starts the shared server or sets the stack up, so a
//! read that reached for the process-wide connection would find none and answer 500. That
//! needs a process per test, which nextest gives.

use std::sync::Arc;

use crate::user::bootstrap::HostedOn;
use anyhow::Result;
use axum::body::{to_bytes, Body};
use axum::http::{header::CONTENT_TYPE, Request, StatusCode};
use axum::Router;
use nexus_common::db::{Cache, Graph};
use nexus_common::models::homeserver::{Homeserver, HomeserverStore};
use nexus_common::models::user::{UserIngestor, UserStore};
use nexus_common::utils::test_utils::{
    default_cache_tests, default_graph_tests, ingestor_tests, random_pubky_id,
};
use nexus_common::RateLimitConfig;
use nexus_webapi::media::test_utils::default_subprocess_tests;
use nexus_webapi::media::MediaPermits;
use nexus_webapi::routes::{app_routes, build_app, AppState};
use pubky::Keypair;
use pubky_social_specs::legacy_v0::file_uri_builder;
use pubky_social_specs::PubkyId;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::watch;
use tower::ServiceExt;

// From docker/test-graph/mocks/files.cypher
const OWNER: &str = "y4euc58gnmxun9wo87gwmanu6kztt9pgw1zz1yp1azp7trrsjamy";
const FILE_ID: &str = "2ZK2H8P2T5NG0";

async fn app(files_dir: &TempDir) -> Result<Router> {
    let (graph, cache) = (default_graph_tests().await, default_cache_tests().await);
    let ingestor = ingestor_tests(graph.clone(), cache.clone());
    Ok(app_with(graph, cache, files_dir, ingestor))
}

fn app_with(
    graph: Arc<dyn Graph>,
    cache: Arc<dyn Cache>,
    files_dir: &TempDir,
    ingestor: Arc<UserIngestor>,
) -> Router {
    let state = AppState::new(
        graph,
        cache,
        files_dir.path().to_path_buf(),
        ingestor,
        MediaPermits::new(1),
        default_subprocess_tests(),
    );
    let (_tx, rx) = watch::channel(false);
    let routes = app_routes(state.clone(), &RateLimitConfig::default(), rx);
    build_app(routes, state, 30, 10 * 1024 * 1024)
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

// From docker/test-graph/mocks/tags.cypher
const TAGGED_USER: &str = "c4yotzcb76d31y44jsymtdcowqg7oyqej46jty3yy7ybtzt9x41o";
const TRUSTING_VIEWER: &str = "bbkdkhm97pytrb785rdpornkjpcxi331hpq446ckn6rhb4abiguy";
const TAGGED_POST: &str = "4snwyct86m383rsduhw5xgcxpw7c63j3pq8x4ycqikxgik8y64ro/2Z1NJPW2QHGG0";
const TAG: &str = "78guxwtzgtgpskij51om7t66awmqxznr6p7ogonfohoags6ahc5y/2Z1N8QBQK9EG0";

#[tokio::test]
async fn tags_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    let trusted = format!("viewer_id={TRUSTING_VIEWER}&depth=2");
    for path in [
        format!("/user/{TAGGED_USER}/tags"),
        format!("/user/{TAGGED_USER}/tags?{trusted}"),
        format!("/user/{TAGGED_USER}/taggers/athens?viewer_id={TRUSTING_VIEWER}"),
        format!("/user/{TAGGED_USER}/taggers/athens?{trusted}"),
        format!("/post/{TAGGED_POST}/tags"),
        format!("/post/{TAGGED_POST}/tags?{trusted}"),
        format!("/post/{TAGGED_POST}/taggers/free"),
        "/tags/hot".to_string(),
        format!("/tags/hot?user_id={OBSERVER}&reach=following"),
        "/tags/taggers/pubky".to_string(),
        format!("/tags/taggers/pubky?user_id={OBSERVER}&reach=following"),
        format!("/tags/{TAG}"),
        "/search/tags/by_prefix/he".to_string(),
    ] {
        let request = Request::get(format!("/v0{path}")).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn users_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    for path in [
        format!("/v0/user/{TAGGED_USER}"),
        format!("/v0/user/{TAGGED_USER}?viewer_id={TRUSTING_VIEWER}&depth=2"),
        format!("/v0/user/{TAGGED_USER}/details"),
        format!("/v0/user/{TAGGED_USER}/counts"),
        format!("/v0/user/{TAGGED_USER}/relationship/{TRUSTING_VIEWER}"),
        format!("/v1/user/{OBSERVER}/following/details"),
        "/v0/search/users/by_name/a".to_string(),
        format!("/v0/search/users/by_id/{}", &TAGGED_USER[..5]),
        "/v0/search/users/by_tags?tags=athens".to_string(),
        "/v0/search/users/by_tags?tags=athens,pubky".to_string(),
        format!("/v0/search/users/by_tags?tags=athens&user_id={OBSERVER}&reach=following"),
    ] {
        let request = Request::get(&path).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn users_by_ids_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let request = Request::post("/v1/stream/users/details/by_ids")
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "user_ids": [TAGGED_USER] }).to_string()))?;

    let (status, body) = json_response(app(&files_dir).await?, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body[0]["id"], TAGGED_USER);
    Ok(())
}

#[tokio::test]
async fn user_streams_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    for query in [
        format!("users?source=followers&user_id={OBSERVER}&viewer_id={OBSERVER}"),
        format!("users?source=following&user_id={OBSERVER}"),
        format!("users?source=friends&user_id={OBSERVER}"),
        "users?source=most_followed".to_string(),
        "users?source=influencers".to_string(),
        "users?source=influencers&timeframe=this_month".to_string(),
        format!("users?source=influencers&timeframe=this_month&user_id={OBSERVER}"),
        format!("users?source=recommended&user_id={OBSERVER}"),
        "users?source=starter_pack&tags=pubky".to_string(),
        "users/ids?source=most_followed".to_string(),
        "users/username?username=a".to_string(),
    ] {
        let request = Request::get(format!("/v0/stream/{query}")).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{query}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn user_streams_by_ids_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let request = Request::post("/v0/stream/users/by_ids")
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "user_ids": [TAGGED_USER] }).to_string()))?;

    let (status, body) = json_response(app(&files_dir).await?, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body[0]["details"]["id"], TAGGED_USER);
    Ok(())
}

// From docker/test-graph/mocks/posts.cypher
const BOOKMARKER: &str = "8attbeo9ftu5nztqkcfw3gydksehr7jbspgfi64u4h8eo5e7dbiy";
const BOOKMARKED_POST: &str = "ep441mndnsjeesenwz78r9paepm6e4kqm4ggiyy9uzpoe43eu9ny/0000003A0BJWT";

#[tokio::test]
async fn posts_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    for path in [
        format!("/post/{TAGGED_POST}"),
        format!("/post/{TAGGED_POST}?viewer_id={TRUSTING_VIEWER}"),
        format!("/post/{TAGGED_POST}/details"),
        format!("/post/{TAGGED_POST}/counts"),
        format!("/post/{BOOKMARKED_POST}/bookmark?viewer_id={BOOKMARKER}"),
    ] {
        let request = Request::get(format!("/v0{path}")).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn post_streams_and_searches_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    let (author, post) = TAGGED_POST.split_once('/').expect("an author and a post");
    for path in [
        "/stream/posts?source=all".to_string(),
        format!("/stream/posts?source=all&viewer_id={OBSERVER}"),
        "/stream/posts?source=all&tags=free,pubky".to_string(),
        "/stream/posts?source=all&sorting=total_engagement".to_string(),
        format!("/stream/posts?source=following&observer_id={OBSERVER}"),
        format!("/stream/posts?source=wot&observer_id={OBSERVER}"),
        format!("/stream/posts?source=bookmarks&viewer_id={BOOKMARKER}&observer_id={BOOKMARKER}"),
        format!("/stream/posts?source=author&author_id={author}"),
        format!("/stream/posts?source=author_replies&author_id={author}"),
        format!("/stream/posts?source=post_replies&author_id={author}&post_id={post}"),
        "/stream/posts/keys?source=all".to_string(),
        "/search/posts/by_tag/free".to_string(),
        format!("/search/posts/by_tag/free?user_id={OBSERVER}&reach=following"),
        "/search/posts/by_content?q=api".to_string(),
        format!("/search/posts/by_content?q=api&user_id={OBSERVER}&reach=following"),
    ] {
        let request = Request::get(format!("/v0{path}")).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn posts_by_ids_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let post_key = TAGGED_POST.replace('/', ":");
    let request = Request::post("/v0/stream/posts/by_ids")
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "post_ids": [post_key] }).to_string()))?;

    let (status, body) = json_response(app(&files_dir).await?, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.as_array().map(Vec::len), Some(1), "{body}");
    Ok(())
}

#[tokio::test]
async fn notifications_and_bootstrap_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    for path in [
        format!("/user/{OBSERVER}/notifications"),
        format!("/user/{OBSERVER}/notifications?types=follow"),
        format!("/bootstrap/{OBSERVER}"),
    ] {
        let request = Request::get(format!("/v0{path}")).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    Ok(())
}

#[tokio::test]
async fn event_feeds_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    for path in ["/v0/events?limit=1", "/v1/resources/changes?limit=1"] {
        let request = Request::get(path).body(Body::empty())?;

        let response = app.clone().oneshot(request).await?;

        assert_eq!(response.status(), StatusCode::OK, "{path}");
    }
    Ok(())
}

// From docker/test-graph/mocks/resources.cypher
const RESOURCE: &str = "450a72e3da164bfc3ac5f4056f9e5c7c";

#[tokio::test]
async fn resources_need_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let app = app(&files_dir).await?;
    for path in [
        format!("/v1/resource/{RESOURCE}/tags"),
        format!("/v1/resource/{RESOURCE}/tags/bitcoin/taggers"),
        format!("/v1/resource/{RESOURCE}/replies"),
        format!("/v1/resource/{RESOURCE}/embeds"),
        "/v1/stream/resources".to_string(),
        "/v1/stream/resources/ids?tags=bitcoin".to_string(),
    ] {
        let request = Request::get(&path).body(Body::empty())?;

        let (status, body) = json_response(app.clone(), request).await?;

        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    let request = Request::post("/v1/stream/resources/by_ids")
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({ "resource_ids": [RESOURCE] }).to_string(),
        ))?;

    let (status, body) = json_response(app, request).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body[0]["details"]["id"], RESOURCE);
    Ok(())
}

#[tokio::test]
async fn ingesting_a_user_needs_no_process_wide_connection() -> Result<()> {
    let files_dir = TempDir::new()?;
    let user = Keypair::random();
    let user_id = PubkyId::from(user.public_key());
    let homeserver = random_pubky_id();
    let (graph, cache) = (default_graph_tests().await, default_cache_tests().await);
    let homeserver_store = HomeserverStore::new(graph.clone(), cache.clone());
    homeserver_store
        .put_to_graph(&Homeserver::new(homeserver.clone()))
        .await?;
    let users = UserStore::new(graph.clone(), cache.clone());
    let ingestor = UserIngestor::new(
        [],
        Arc::new(HostedOn { user, homeserver }),
        users.clone(),
        homeserver_store,
    );
    let request = Request::put(format!("/v0/ingest/{user_id}")).body(Body::empty())?;

    let response = app_with(graph, cache, &files_dir, Arc::new(ingestor))
        .oneshot(request)
        .await?;

    assert_eq!(response.status(), StatusCode::OK);
    assert!(users.exist(&[&user_id]).await?);
    Ok(())
}
