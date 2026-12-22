use std::collections::HashSet;

use crate::models::{
    file::FileDetails, notification::Notification, post::PostStream, tag::stream::HotTag,
    user::UserStream,
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(PartialEq, Deserialize)]
pub enum ViewType {
    Full,
    Partial,
}

/// Whether the payload's `files` list is filled: the `FileDetails` of every attachment the
/// posts and replies name, one batched read. A caller that drops the list skips the read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentFiles {
    /// Fetch the details of every attachment into `files`.
    Fetch,
    /// Leave `files` empty, and read nothing for it.
    Skip,
}

/// The payload the client app loads at sign-in, built by
/// [`BootstrapService`](crate::services::BootstrapService).
#[derive(Serialize, ToSchema, Deserialize, Default, Debug)]
pub struct Bootstrap {
    /// The user objects shown to the given user ID
    pub users: UserStream,
    /// The posts objects shown to the given user ID
    pub posts: PostStream,
    /// File metadata for all attachments referenced in posts and replies
    pub files: Vec<FileDetails>,
    /// IDs of objects shown to this user on the home page of the FE
    pub ids: BootstrapIds,
    /// Whether or not this user is already indexed
    pub indexed: bool,
    /// Latest notifications
    pub notifications: Vec<Notification>,
}

/// IDs of objects relevant to the bootstrap payload, for example
/// the lists shown on the right panel of the FE.
///
/// Given as IDs because the full referenced objects might already
/// be trasferred in the streams of this Bootstrap payload.
#[derive(Serialize, ToSchema, Deserialize, Default, Debug)]
pub struct BootstrapIds {
    /// Post stream
    pub stream: Vec<String>,
    pub influencers: Vec<String>,
    /// Recommended users for the given user ID
    pub recommended: Vec<String>,
    pub hot_tags: Vec<HotTag>,
}

impl Bootstrap {
    /// Processes a stream of posts, collecting reply references and populating the post stream
    /// in the response object
    ///
    /// # Parameters
    /// - `post_stream`: The `PostStream` whose contained posts will be processed
    /// - `user_ids`: A mutable set of user IDs; authors encountered will be inserted
    /// - `attachment_uris`: A mutable set of file URIs; post attachments will be inserted
    /// - `view_type`: Indicates whether to operate in `Full` mode (recording stream entries and replies)
    pub(crate) fn handle_post_stream(
        &mut self,
        post_stream: PostStream,
        user_ids: &mut HashSet<String>,
        attachment_uris: &mut HashSet<String>,
        view_type: ViewType,
    ) -> Vec<(String, String)> {
        let is_full_view_type = view_type == ViewType::Full;
        let mut post_replies = Vec::with_capacity(post_stream.0.len());

        for post_view in post_stream.0.iter() {
            let author_id = post_view.details.author.clone();
            let post_id = post_view.details.id.clone();

            if is_full_view_type && post_view.counts.replies > 0 {
                post_replies.push((author_id.clone(), post_id.clone()))
            }
            // Add the author of the post
            user_ids.insert(author_id.clone());
            attachment_uris.extend(post_view.details.attachments.iter().cloned());
            // Include the post in the stream list
            if is_full_view_type {
                self.ids.stream.push(format!("{author_id}:{post_id}"));
            }
        }
        // After processing the posts and authors, push the stream
        self.posts.extend(post_stream);
        post_replies
    }
}
