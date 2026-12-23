use nexus_common::models::event::EventStore;
use nexus_common::models::notification::NotificationStore;
use nexus_common::models::resource::ResourceStore;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::FromRef;
use nexus_common::db::{Cache, Graph};
use nexus_common::models::file::FileStore;
use nexus_common::models::follow::FollowStore;
use nexus_common::models::post::{PostStore, PostStreamStore};
use nexus_common::models::tag::TagStore;
use nexus_common::models::user::{UserIngestor, UserStore, UserStreamStore};
use nexus_common::services::BootstrapService;

use crate::media::{FailFastGate, MediaPermits, MediaSubprocess, QueuedGate, VariantController};

/// Everything the API's handlers depend on. A handler that needs something new gets it by
/// adding it here, so whoever runs the API has to supply it.
///
/// The models not yet on a store are the exception: they still read through the process-wide
/// connections.
pub trait WebApiContext: Send + Sync {
    fn file_store(&self) -> &FileStore;

    fn follow_store(&self) -> &FollowStore;

    fn notification_store(&self) -> &NotificationStore;

    fn event_store(&self) -> &EventStore;

    fn post_store(&self) -> &PostStore;

    fn post_stream_store(&self) -> &PostStreamStore;

    fn resource_store(&self) -> &ResourceStore;

    fn tag_store(&self) -> &TagStore;

    fn user_store(&self) -> &UserStore;

    fn user_stream_store(&self) -> &UserStreamStore;

    fn bootstrap_service(&self) -> &BootstrapService;

    /// Where the files' blobs and their variants are on disk.
    fn files_path(&self) -> &PathBuf;

    /// Shared ingestor enforcing the HS blacklist on API-triggered ingestion.
    fn ingestor(&self) -> &UserIngestor;

    /// Queues for a media permit before shedding. The default for routes whose only
    /// other answer is an error.
    fn queued_variant_controller(&self) -> &VariantController;

    /// Same permits as [`Self::queued_variant_controller`], but sheds instead of queueing. For
    /// routes with a cheaper fallback than waiting: see `user_avatar_handler`.
    fn fail_fast_variant_controller(&self) -> &VariantController;
}

/// The context the API runs on outside of tests.
struct ApiDependencies {
    // The stores are over the API's own connections, not the process-wide ones the watcher uses.
    file_store: FileStore,
    follow_store: FollowStore,
    notification_store: NotificationStore,
    event_store: EventStore,
    post_store: PostStore,
    post_stream_store: PostStreamStore,
    resource_store: ResourceStore,
    tag_store: TagStore,
    user_store: UserStore,
    user_stream_store: UserStreamStore,
    bootstrap_service: BootstrapService,
    files_path: PathBuf,
    ingestor: Arc<UserIngestor>,
    queued_variant_controller: VariantController,
    fail_fast_variant_controller: VariantController,
}

impl WebApiContext for ApiDependencies {
    fn file_store(&self) -> &FileStore {
        &self.file_store
    }

    fn follow_store(&self) -> &FollowStore {
        &self.follow_store
    }

    fn notification_store(&self) -> &NotificationStore {
        &self.notification_store
    }

    fn event_store(&self) -> &EventStore {
        &self.event_store
    }

    fn post_store(&self) -> &PostStore {
        &self.post_store
    }

    fn post_stream_store(&self) -> &PostStreamStore {
        &self.post_stream_store
    }

    fn resource_store(&self) -> &ResourceStore {
        &self.resource_store
    }

    fn tag_store(&self) -> &TagStore {
        &self.tag_store
    }

    fn user_store(&self) -> &UserStore {
        &self.user_store
    }

    fn user_stream_store(&self) -> &UserStreamStore {
        &self.user_stream_store
    }

    fn bootstrap_service(&self) -> &BootstrapService {
        &self.bootstrap_service
    }

    fn files_path(&self) -> &PathBuf {
        &self.files_path
    }

    fn ingestor(&self) -> &UserIngestor {
        &self.ingestor
    }

    fn queued_variant_controller(&self) -> &VariantController {
        &self.queued_variant_controller
    }

    fn fail_fast_variant_controller(&self) -> &VariantController {
        &self.fail_fast_variant_controller
    }
}

/// The routers' state: a handle to the [`WebApiContext`] the API runs on, cheap to clone.
#[derive(Clone)]
pub struct AppState(Arc<dyn WebApiContext>);

impl AppState {
    /// Both controllers over one pool of permits, so they bound the same subprocesses.
    /// Build state through here rather than from a context of your own: a second pool would
    /// let each gate run `max_concurrency` subprocesses of its own.
    pub fn new(
        graph: Arc<dyn Graph>,
        cache: Arc<dyn Cache>,
        files_path: PathBuf,
        ingestor: Arc<UserIngestor>,
        permits: MediaPermits,
        subprocess: MediaSubprocess,
    ) -> Self {
        let file_store = FileStore::new(graph.clone());
        let notification_store = NotificationStore::new(graph.clone(), cache.clone());
        let event_store = EventStore::new(graph.clone(), cache.clone());
        let resource_store = ResourceStore::new(graph.clone(), event_store.clone());
        let post_stream_store = PostStreamStore::new(graph.clone(), cache.clone());
        let tag_store = TagStore::new(graph.clone(), cache.clone());
        let user_store = UserStore::new(graph.clone(), cache.clone());
        let user_stream_store = UserStreamStore::new(graph.clone(), cache.clone());
        Self::from_context(Arc::new(ApiDependencies {
            bootstrap_service: BootstrapService::new(
                file_store.clone(),
                notification_store.clone(),
                post_stream_store.clone(),
                tag_store.clone(),
                user_store.clone(),
                user_stream_store.clone(),
            ),
            file_store,
            follow_store: FollowStore::new(graph.clone(), cache.clone()),
            notification_store,
            event_store,
            resource_store,
            post_store: PostStore::new(graph, cache),
            post_stream_store,
            tag_store,
            user_store,
            user_stream_store,
            files_path,
            ingestor,
            queued_variant_controller: VariantController::new(
                QueuedGate::new(permits.clone()),
                subprocess,
            ),
            fail_fast_variant_controller: VariantController::new(
                FailFastGate::new(permits),
                subprocess,
            ),
        }))
    }

    /// For a test that supplies only what its route needs.
    pub fn from_context(context: Arc<dyn WebApiContext>) -> Self {
        Self(context)
    }
}

impl Deref for AppState {
    type Target = dyn WebApiContext;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

/// Lets a handler take the one store or service it uses instead of the whole state.
impl FromRef<AppState> for FileStore {
    fn from_ref(state: &AppState) -> Self {
        state.file_store().clone()
    }
}

impl FromRef<AppState> for FollowStore {
    fn from_ref(state: &AppState) -> Self {
        state.follow_store().clone()
    }
}

impl FromRef<AppState> for NotificationStore {
    fn from_ref(state: &AppState) -> Self {
        state.notification_store().clone()
    }
}

impl FromRef<AppState> for EventStore {
    fn from_ref(state: &AppState) -> Self {
        state.event_store().clone()
    }
}

impl FromRef<AppState> for PostStore {
    fn from_ref(state: &AppState) -> Self {
        state.post_store().clone()
    }
}

impl FromRef<AppState> for PostStreamStore {
    fn from_ref(state: &AppState) -> Self {
        state.post_stream_store().clone()
    }
}

impl FromRef<AppState> for ResourceStore {
    fn from_ref(state: &AppState) -> Self {
        state.resource_store().clone()
    }
}

impl FromRef<AppState> for TagStore {
    fn from_ref(state: &AppState) -> Self {
        state.tag_store().clone()
    }
}

impl FromRef<AppState> for UserStore {
    fn from_ref(state: &AppState) -> Self {
        state.user_store().clone()
    }
}

impl FromRef<AppState> for UserStreamStore {
    fn from_ref(state: &AppState) -> Self {
        state.user_stream_store().clone()
    }
}

impl FromRef<AppState> for BootstrapService {
    fn from_ref(state: &AppState) -> Self {
        state.bootstrap_service().clone()
    }
}
