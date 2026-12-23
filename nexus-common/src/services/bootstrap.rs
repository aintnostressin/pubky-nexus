use std::collections::HashSet;

use crate::db::kv::SortOrder;
use crate::models::bootstrap::{AttachmentFiles, Bootstrap, ViewType};
use crate::models::error::ModelResult;
use crate::models::file::{FileDetails, FileStore};
use crate::models::notification::NotificationStore;
use crate::models::post::{PostStream, PostStreamInput, PostStreamStore, StreamSource};
use crate::models::tag::{TagStore, TaggedType};
use crate::models::user::{UserStore, UserStreamStore};
use crate::types::routes::HotTagsInputDTO;
use crate::types::{Pagination, StreamSorting, Timeframe};
use futures::stream::{self, StreamExt};

const BOOTSTRAP_NOTIFICATIONS_LIMIT: usize = 30;
pub const BOOTSTRAP_HOT_TAGS_LIMIT: usize = 5;

/// Builds the [`Bootstrap`] payload out of what the stores hold.
///
/// It takes every store it reads through [`BootstrapService::new`]. The models that have no
/// store yet are read over the process-wide connections.
#[derive(Clone)]
pub struct BootstrapService {
    file_store: FileStore,
    notification_store: NotificationStore,
    post_stream_store: PostStreamStore,
    tag_store: TagStore,
    user_store: UserStore,
    user_stream_store: UserStreamStore,
}

impl BootstrapService {
    pub fn new(
        file_store: FileStore,
        notification_store: NotificationStore,
        post_stream_store: PostStreamStore,
        tag_store: TagStore,
        user_store: UserStore,
        user_stream_store: UserStreamStore,
    ) -> Self {
        Self {
            file_store,
            notification_store,
            post_stream_store,
            tag_store,
            user_store,
            user_stream_store,
        }
    }

    /// Builds a pubky.app bootstrap summary for the specified `user_id`, fetching posts, replies,
    /// active influencers, and personalized suggestions.
    ///
    /// Returns a populated response even if the user is not found or not indexed.
    ///
    /// # Parameters
    /// - `user_id: &str`
    ///   The ID of the user whose “ImAlive” stream is being built
    /// - `view_type: ViewType`
    ///   Controls whether to fetch replies and include full stream entries (`Full`)
    ///   or only base posts (`Partial`)
    /// - `files: AttachmentFiles`
    ///   Whether the payload's `files` list is filled
    pub async fn get_by_id(
        &self,
        user_id: &str,
        view_type: ViewType,
        files: AttachmentFiles,
    ) -> ModelResult<Bootstrap> {
        let mut bootstrap = Bootstrap::default();
        let mut user_ids = HashSet::new();
        let mut attachment_uris = HashSet::new();

        let maybe_viewer_id = self.user_store.exist(&[user_id]).await?.then(|| {
            user_ids.insert(user_id.to_string());
            bootstrap.indexed = true;
            user_id
        });

        let is_full_view_type = view_type == ViewType::Full;

        let post_stream_by_timeline = self
            .get_post_stream_timeline(maybe_viewer_id, StreamSource::All, 20)
            .await?;

        let post_replies = bootstrap.handle_post_stream(
            post_stream_by_timeline,
            &mut user_ids,
            &mut attachment_uris,
            view_type,
        );

        // Populate the user list
        self.add_influencers(&mut bootstrap, &mut user_ids).await?;

        // User is not indexed, so cannot recommend users until it is indexed
        if maybe_viewer_id.is_some() {
            self.add_recommended_users(&mut bootstrap, &mut user_ids, user_id)
                .await?;
        }

        self.add_global_hot_tags(&mut bootstrap, &mut user_ids)
            .await?;

        // Start fetching the replies of the posts
        if is_full_view_type {
            self.get_and_handle_replies(
                &mut bootstrap,
                post_replies,
                &mut user_ids,
                &mut attachment_uris,
                maybe_viewer_id,
            )
            .await?;
        }

        // Fetch file metadata for all collected attachments, if the caller serves it
        if files == AttachmentFiles::Fetch {
            bootstrap.files = self.fetch_file_details(&attachment_uris).await?;
        }

        // Merge all the users related with posts, post replies, influencers, recommended, hot tags
        self.get_and_merge_users(&mut bootstrap, &user_ids, maybe_viewer_id)
            .await?;

        // Add user's notifications
        self.add_notifications(&mut bootstrap, maybe_viewer_id)
            .await?;

        Ok(bootstrap)
    }

    /// Fetches and appends user views for the given set of `user_ids`
    ///
    /// # Parameters
    /// - `user_ids: HashSet<String>`
    ///   A set of unique user IDs to fetch views for
    /// - `viewer_id: Option<&str>`
    ///   Optional context user ID for personalized view generation
    async fn get_and_merge_users(
        &self,
        bootstrap: &mut Bootstrap,
        user_ids: &HashSet<String>,
        maybe_viewer_id: Option<&str>,
    ) -> ModelResult<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let user_ids_vec: Vec<String> = user_ids.iter().cloned().collect();
        // TODO: If the user list is too big, we could do in batches
        // for batch in user_ids.chunks(BATCH_SIZE) { ...
        if let Some(user_stream) = self
            .user_stream_store
            .by_ids(&user_ids_vec, maybe_viewer_id, None)
            .await?
        {
            bootstrap.users.extend(user_stream);
        }
        Ok(())
    }

    /// Fetches up to three replies for each post in `post_replies` in parallel
    /// (bounded concurrency via `buffer_unordered`) and integrates their authors
    /// into the internal user list.
    ///
    /// # Parameters
    /// - `post_replies: Vec<(String, String)>`
    ///   A list of `(author_id, post_id)` tuples indicating which post replies to fetch
    /// - `user_ids: &mut HashSet<String>`
    ///   A mutable reference to a set where each reply's author ID will be appended
    /// - `attachment_uris: &mut HashSet<String>`
    ///   A mutable set of file URIs; reply attachments will be inserted
    /// - `maybe_viewer_id: Option<&str>`
    ///   The ID of the current viewer
    async fn get_and_handle_replies(
        &self,
        bootstrap: &mut Bootstrap,
        post_replies: Vec<(String, String)>,
        user_ids: &mut HashSet<String>,
        attachment_uris: &mut HashSet<String>,
        maybe_viewer_id: Option<&str>,
    ) -> ModelResult<()> {
        let viewer_id = maybe_viewer_id.map(|s| s.to_string());

        let mut stream = stream::iter(post_replies.into_iter().map(|(author_id, post_id)| {
            let viewer_id_clone = viewer_id.clone();
            async move {
                self.get_post_stream_timeline(
                    viewer_id_clone.as_deref(),
                    StreamSource::PostReplies { author_id, post_id },
                    3,
                )
                .await
            }
        }))
        .buffer_unordered(8);

        while let Some(reply_stream) = stream.next().await.transpose()? {
            bootstrap.handle_post_stream(
                reply_stream,
                user_ids,
                attachment_uris,
                ViewType::Partial,
            );
        }

        Ok(())
    }

    /// Fetches a post stream timeline for the given `source` and `limit`
    ///
    /// # Parameters
    /// - `maybe_viewer_id: Option<&str>`
    ///   Optional context user ID for personalized view generation
    /// - `source: StreamSource`
    ///   The source of the post stream
    /// - `limit: usize`
    ///   The limit of the post stream
    async fn get_post_stream_timeline(
        &self,
        maybe_viewer_id: Option<&str>,
        source: StreamSource,
        limit: usize,
    ) -> ModelResult<PostStream> {
        let pagination = Pagination {
            skip: Some(0),
            limit: Some(limit),
            start: None,
            end: None,
        };
        Ok(self
            .post_stream_store
            .stream(PostStreamInput {
                source,
                pagination,
                order: SortOrder::default(),
                sorting: StreamSorting::Timeline,
                viewer_id: maybe_viewer_id,
                ..Default::default()
            })
            .await?
            .unwrap_or_default())
    }

    /// Fetches today’s active influencers and appends their IDs to both the internal `influencers` list
    /// and the provided `user_ids` set
    ///
    /// # Parameters
    /// - `user_ids: &mut HashSet<String>` A mutable reference to a set of user IDs
    async fn add_influencers(
        &self,
        bootstrap: &mut Bootstrap,
        user_ids: &mut HashSet<String>,
    ) -> ModelResult<()> {
        if let Some(influencers) = self
            .user_stream_store
            .influencers(None, None, 0, 0, Timeframe::Today, true)
            .await?
        {
            influencers.0.into_iter().for_each(|(id, _)| {
                bootstrap.ids.influencers.push(id.clone());
                user_ids.insert(id);
            });
        }
        Ok(())
    }

    async fn add_notifications(
        &self,
        bootstrap: &mut Bootstrap,
        maybe_viewer_id: Option<&str>,
    ) -> ModelResult<()> {
        if let Some(viewer_id) = maybe_viewer_id {
            bootstrap.notifications = self
                .notification_store
                .list(
                    viewer_id,
                    Pagination {
                        limit: Some(BOOTSTRAP_NOTIFICATIONS_LIMIT),
                        ..Default::default()
                    },
                )
                .await?;
        }
        Ok(())
    }

    /// Fetches recommended user IDs for the given `user_id` and appends them to both
    /// the internal `active_users` list and the provided `user_ids` set
    ///
    /// # Parameters
    /// - `user_ids: &mut HashSet<String>` A mutable reference to a set of user IDs
    /// - `user_id: &str` The ID of the user for whom recommended are being generated
    async fn add_recommended_users(
        &self,
        bootstrap: &mut Bootstrap,
        user_ids: &mut HashSet<String>,
        user_id: &str,
    ) -> ModelResult<()> {
        if let Some(recommended_users) = self
            .user_stream_store
            .recommended_ids(user_id, None)
            .await?
        {
            recommended_users.into_iter().for_each(|id| {
                bootstrap.ids.recommended.push(id.clone());
                user_ids.insert(id);
            });
        }
        Ok(())
    }

    /// Fetches today’s global hot tags and appends their IDs to both
    /// the internal `hot_tags` list and the provided `user_ids` set
    ///
    /// # Parameters
    /// - `user_ids: &mut HashSet<String>` A mutable reference to a set of user IDs
    async fn add_global_hot_tags(
        &self,
        bootstrap: &mut Bootstrap,
        user_ids: &mut HashSet<String>,
    ) -> ModelResult<()> {
        let hot_tag_filter = HotTagsInputDTO::new(
            Timeframe::Today,
            BOOTSTRAP_HOT_TAGS_LIMIT,
            0,
            5,
            Some(TaggedType::Post),
        );
        if let Some(today_hot_tags) = self.tag_store.hot_tags(None, None, &hot_tag_filter).await? {
            today_hot_tags.iter().for_each(|tag| {
                bootstrap.ids.hot_tags.push(tag.clone());
                tag.taggers_id.iter().for_each(|tagger| {
                    user_ids.insert(tagger.to_string());
                });
            });
        }
        Ok(())
    }

    /// The `FileDetails` of the attachments, those that have one
    ///
    /// # Parameters
    /// - `attachment_uris: &HashSet<String>` A set of file URIs collected from posts and replies
    async fn fetch_file_details(
        &self,
        attachment_uris: &HashSet<String>,
    ) -> ModelResult<Vec<FileDetails>> {
        let file_keys: Vec<(String, String)> = attachment_uris
            .iter()
            .filter_map(|uri| FileDetails::file_key_from_uri(uri))
            .collect();

        let results = self.file_store.get_many(&file_keys).await?;
        Ok(results.into_iter().flatten().collect())
    }
}
