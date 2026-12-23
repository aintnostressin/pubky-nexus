//! The API runs on any [`WebApiContext`], and a route asks it only for what it uses.

use nexus_common::models::event::EventStore;
use nexus_common::models::notification::NotificationStore;
use nexus_common::models::resource::ResourceStore;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use nexus_common::models::file::FileStore;
use nexus_common::models::follow::FollowStore;
use nexus_common::models::post::{PostStore, PostStreamStore};
use nexus_common::models::tag::TagStore;
use nexus_common::models::user::{UserIngestor, UserStore, UserStreamStore};
use nexus_common::services::BootstrapService;
use nexus_common::utils::test_utils::default_graph_tests;
use nexus_common::RateLimitConfig;
use nexus_webapi::media::VariantController;
use nexus_webapi::routes::{app_routes, build_app, AppState, WebApiContext};
use pubky_social_specs::legacy_v0::file_uri_builder;
use serde_json::Value;
use tokio::sync::watch;
use tower::ServiceExt;

// From docker/test-graph/mocks/files.cypher
const OWNER: &str = "y4euc58gnmxun9wo87gwmanu6kztt9pgw1zz1yp1azp7trrsjamy";
const FILE_ID: &str = "2ZK2H8P2T5NG0";

/// Has the file store and nothing else: a route that asks for more panics.
struct OnlyFiles(FileStore);

impl WebApiContext for OnlyFiles {
    fn file_store(&self) -> &FileStore {
        &self.0
    }
    fn follow_store(&self) -> &FollowStore {
        unimplemented!()
    }
    fn notification_store(&self) -> &NotificationStore {
        unimplemented!()
    }
    fn event_store(&self) -> &EventStore {
        unimplemented!()
    }
    fn post_store(&self) -> &PostStore {
        unimplemented!()
    }
    fn post_stream_store(&self) -> &PostStreamStore {
        unimplemented!()
    }
    fn resource_store(&self) -> &ResourceStore {
        unimplemented!()
    }
    fn tag_store(&self) -> &TagStore {
        unimplemented!()
    }
    fn user_store(&self) -> &UserStore {
        unimplemented!()
    }
    fn user_stream_store(&self) -> &UserStreamStore {
        unimplemented!()
    }
    fn bootstrap_service(&self) -> &BootstrapService {
        unimplemented!()
    }
    fn files_path(&self) -> &PathBuf {
        unimplemented!()
    }
    fn ingestor(&self) -> &UserIngestor {
        unimplemented!()
    }
    fn queued_variant_controller(&self) -> &VariantController {
        unimplemented!()
    }
    fn fail_fast_variant_controller(&self) -> &VariantController {
        unimplemented!()
    }
}

#[tokio::test]
async fn file_details_need_only_the_file_store() -> Result<()> {
    let file_store = FileStore::new(default_graph_tests().await);
    let state = AppState::from_context(Arc::new(OnlyFiles(file_store)));
    let (_tx, rx) = watch::channel(false);
    let routes = app_routes(state.clone(), &RateLimitConfig::default(), rx);
    let app = build_app(routes, state, 30, 10 * 1024 * 1024);
    let uri = file_uri_builder(OWNER.into(), FILE_ID.into());
    let encoded: String = url::form_urlencoded::byte_serialize(uri.as_bytes()).collect();

    let response = app
        .oneshot(Request::get(format!("/v0/files/file/{encoded}")).body(Body::empty())?)
        .await?;

    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
    assert_eq!(body["id"], FILE_ID);
    Ok(())
}
