use nexus_common::models::homeserver::HomeserverStore;
use std::collections::HashSet;
use std::sync::Arc;

use crate::utils::get_request;
use anyhow::Result;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use nexus_common::db::{exec_single_row, graph::Query, queries, PubkyClientResult, PubkyConnector};
use nexus_common::models::bootstrap::Bootstrap;
use nexus_common::models::notification::NotificationBody;
use nexus_common::models::notification::NotificationStore;
use nexus_common::models::user::{PkdnsHomeserverResolver, PkdnsRecord, UserIngestor, UserStore};
use nexus_common::services::BOOTSTRAP_HOT_TAGS_LIMIT;
use nexus_common::utils::test_utils::{
    default_cache_tests, default_graph_tests, random_pubky_id, replace_sorted_set,
    signed_packet_naming,
};
use nexus_common::RateLimitConfig;
use nexus_webapi::media::test_utils::default_subprocess_tests;
use nexus_webapi::media::MediaPermits;
use nexus_webapi::routes::{app_routes, build_app, AppState};
use pubky::{Keypair, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::watch;
use tower::ServiceExt;

#[tokio_shared_rt::test(shared)]
async fn test_bootstrap_user() -> Result<()> {
    let user_id = "zdbg13k5gh4tfz9qz11quohrxetgqxs7awandu8h57147xddcuhy";
    let follower_id = "pxnu33x7jtpx9ar1ytsi4yxbp6a5o36gwhffs8zoxmbuptici1jy";

    // Init TestService, incl. DBs, before using redis connection
    crate::utils::server::TestServiceServer::get_test_server().await;

    let notification_store = NotificationStore::process_wide()?;
    // Create test notifications for the user
    notification_store
        .new_follow(follower_id, user_id, false)
        .await
        .expect("Failed to create follow notification");

    let body = get_request(&format!("/v0/bootstrap/{user_id}")).await?;
    let user_bootstrap_respose: Bootstrap = serde_json::from_value(body).unwrap();

    // Assert the user is indexed
    assert!(user_bootstrap_respose.indexed, "User should be indexed");

    // Assert the lists
    assert_eq!(user_bootstrap_respose.ids.stream.len(), 20);
    assert_eq!(user_bootstrap_respose.ids.influencers.len(), 3);
    assert_eq!(user_bootstrap_respose.ids.recommended.len(), 5);
    assert!(user_bootstrap_respose.ids.hot_tags.len() <= BOOTSTRAP_HOT_TAGS_LIMIT);

    let user_ids: HashSet<String> = user_bootstrap_respose
        .users
        .0
        .iter()
        .map(|user_view| user_view.details.id.to_string())
        .collect();

    // Assert post authors are included in the users list
    for post in &user_bootstrap_respose.posts.0 {
        let author_id = &post.details.author;
        assert!(
            user_ids.contains(author_id),
            "user_ids is missing author `{author_id}`"
        );
    }

    // The replies of the streamed posts come along, outside the stream itself
    let streamed: HashSet<&String> = user_bootstrap_respose.ids.stream.iter().collect();
    let has_reply = user_bootstrap_respose.posts.0.iter().any(|post| {
        let key = format!("{}:{}", post.details.author, post.details.id);
        post.relationships.replied.is_some() && !streamed.contains(&key)
    });
    assert!(has_reply, "Bootstrap should contain replies to its posts");

    // MLOW1TGL5BKH4 has 2 attachments pointing to Cairo's files
    assert!(
        !user_bootstrap_respose.files.is_empty(),
        "Bootstrap should contain file metadata for post attachments"
    );
    assert_eq!(
        user_bootstrap_respose.files.len(),
        2,
        "Expected 2 file details from MLOW1TGL5BKH4 attachments"
    );
    let file_ids: HashSet<String> = user_bootstrap_respose
        .files
        .iter()
        .map(|f| f.id.clone())
        .collect();
    assert!(file_ids.contains("2ZK3A1B2C3D40"));
    assert!(file_ids.contains("2ZK3E5F6G7H80"));

    // Assert at least one notification exists (>= 1 because shared Redis may accumulate
    // notifications across test runs)
    assert!(
        !user_bootstrap_respose.notifications.is_empty(),
        "Indexed user should have at least one notification"
    );

    // Verify our follow notification is present
    let has_follow_notification = user_bootstrap_respose.notifications.iter().any(|n| {
        matches!(
            &n.body,
            NotificationBody::Follow { followed_by } if followed_by == follower_id
        )
    });
    assert!(
        has_follow_notification,
        "Expected a Follow notification from {follower_id}"
    );

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_bootstrap_user_not_indexed() -> Result<()> {
    // Use a random pubky ID that doesn't exist in the system
    let user_id = "brnqswg4imgcw67b79m1ydimhai5kty4wqyx5rcop4wm16od8f1y";

    let body = get_request(&format!("/v0/bootstrap/{user_id}")).await?;
    let user_bootstrap_response: Bootstrap = serde_json::from_value(body).unwrap();

    // Assert the user is not indexed
    assert!(
        !user_bootstrap_response.indexed,
        "User should not be indexed"
    );

    // Even though user is not indexed, we should still get some data
    // (influencers, hot_tags, etc.) but no recommended users
    assert_eq!(
        user_bootstrap_response.ids.recommended.len(),
        0,
        "Non-indexed users should not have recommended users"
    );
    // Influencers and hot_tags should still be populated (global data)
    assert!(user_bootstrap_response.ids.influencers.len() <= 3);
    assert!(user_bootstrap_response.ids.hot_tags.len() <= BOOTSTRAP_HOT_TAGS_LIMIT);

    // Notifications should be empty for non-indexed users
    assert_eq!(
        user_bootstrap_response.notifications.len(),
        0,
        "Non-indexed users should not have notifications"
    );

    // Files count should match the unique attachment URIs found in the post stream
    let expected_uris: HashSet<String> = user_bootstrap_response
        .posts
        .0
        .iter()
        .flat_map(|p| p.details.attachments.iter().cloned())
        .collect();
    assert_eq!(
        user_bootstrap_response.files.len(),
        expected_uris.len(),
        "Files count should match the number of unique attachment URIs in posts"
    );

    Ok(())
}

/// Starting the API sets up the shared Pubky client, which the ingest-user route looks
/// users' homeservers up with.
#[tokio_shared_rt::test(shared)]
async fn test_api_start_initialises_the_pubky_client() -> Result<()> {
    crate::utils::server::TestServiceServer::get_test_server().await;

    assert!(
        PubkyConnector::get().is_ok(),
        "the ingest-user route needs the Pubky client"
    );
    Ok(())
}

/// Answers every lookup with `user`'s own record naming `homeserver`.
pub struct HostedOn {
    pub user: Keypair,
    pub homeserver: PubkyId,
}

#[async_trait::async_trait]
impl PkdnsHomeserverResolver for HostedOn {
    async fn resolve_record(&self, _: &PublicKey) -> PubkyClientResult<PkdnsRecord> {
        Ok(PkdnsRecord::Published(signed_packet_naming(
            &self.user,
            Some(&self.homeserver),
            7,
        )))
    }
}

/// The ingest-user route refuses an unknown user whose homeserver is blacklisted.
#[tokio_shared_rt::test(shared)]
async fn test_ingest_refuses_a_user_of_a_blacklisted_homeserver() -> Result<()> {
    crate::utils::server::TestServiceServer::get_test_server().await;
    let user = Keypair::random();
    let user_id = PubkyId::from(user.public_key());
    let homeserver = random_pubky_id();
    let resolver = HostedOn {
        user,
        homeserver: homeserver.clone(),
    };
    let (graph, cache) = (default_graph_tests().await, default_cache_tests().await);
    let state = AppState::new(
        graph.clone(),
        cache.clone(),
        std::env::temp_dir(),
        Arc::new(UserIngestor::new(
            [homeserver],
            Arc::new(resolver),
            UserStore::new(graph.clone(), cache.clone()),
            HomeserverStore::new(graph, cache),
        )),
        MediaPermits::new(1),
        default_subprocess_tests(),
    );
    let (_tx, rx) = watch::channel(false);
    let routes = app_routes(state.clone(), &RateLimitConfig::default(), rx);
    let app = build_app(routes, state, 30, 1024);

    let request = Request::put(format!("/v0/ingest/{user_id}")).body(Body::empty())?;
    let response = app.oneshot(request).await?;

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    Ok(())
}

/// A viewer whose node does not deserialize is still a known user: the
/// bootstrap counts them as indexed, as it asks whether the node exists.
#[tokio_shared_rt::test(shared)]
async fn test_bootstrap_user_with_unreadable_node_is_indexed() -> Result<()> {
    crate::utils::server::TestServiceServer::get_test_server().await;
    let user_id = random_pubky_id().to_string();
    put_unreadable_user(&user_id).await?;

    let body = get_request(&format!("/v0/bootstrap/{user_id}")).await;
    exec_single_row(queries::del::delete_user(&user_id)).await?;

    let bootstrap: Bootstrap = serde_json::from_value(body?)?;
    assert!(bootstrap.indexed, "a viewer with a node is indexed");
    Ok(())
}

/// The payload holds the latest 30 notifications, however many the viewer has.
#[tokio_shared_rt::test(shared)]
async fn test_bootstrap_caps_the_notifications() -> Result<()> {
    crate::utils::server::TestServiceServer::get_test_server().await;
    // A viewer of its own, so no other test's notifications are pushed off the list
    let user_id = random_pubky_id().to_string();
    put_unreadable_user(&user_id).await?;
    let notification_store = NotificationStore::process_wide()?;
    for _ in 0..31 {
        notification_store
            .new_follow(&random_pubky_id(), &user_id, false)
            .await?;
    }

    let body = get_request(&format!("/v0/bootstrap/{user_id}")).await;
    exec_single_row(queries::del::delete_user(&user_id)).await?;
    replace_sorted_set(&["Notification", &user_id], &[]).await?;

    let bootstrap: Bootstrap = serde_json::from_value(body?)?;
    assert_eq!(bootstrap.notifications.len(), 30);
    Ok(())
}

/// Writes a user node that exists but does not deserialize: a tombstone without the
/// `indexed_at` every user node needs.
async fn put_unreadable_user(user_id: &str) -> Result<()> {
    exec_single_row(
        Query::new(
            "unreadable_viewer_fixture",
            "MERGE (u:User {id: $id}) SET u.name = '', u.deleted = true",
        )
        .param("id", user_id.to_string()),
    )
    .await?;
    Ok(())
}
