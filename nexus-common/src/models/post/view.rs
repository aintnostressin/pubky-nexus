use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{Bookmark, PostCounts, PostDetails, PostRelationships, PostStore};
use crate::models::error::ModelResult;
use crate::models::tag::{TagDetails, TagPage, Tagged};

/// Represents a Pubky user with relational data including tags, counts, and relationship with a viewer.
#[derive(Serialize, Deserialize, ToSchema, Default, Debug)]
pub struct PostView {
    pub details: PostDetails,
    pub counts: PostCounts,
    pub tags: Vec<TagDetails>,
    pub relationships: PostRelationships,
    pub bookmark: Option<Bookmark>,
}

impl PostStore {
    /// The post with its tags, its counts and what `viewer_id` did with it; `None` when there is
    /// no such post.
    pub async fn view(
        &self,
        author_id: &str,
        post_id: &str,
        viewer_id: Option<&str>,
        limit_tags: Option<usize>,
        limit_taggers: Option<usize>,
    ) -> ModelResult<Option<PostView>> {
        // Perform all operations concurrently
        let (details, counts, bookmark, relationships) = tokio::try_join!(
            self.details(author_id, post_id),
            self.counts(author_id, post_id),
            self.bookmark(author_id, post_id, viewer_id),
            self.relationships(author_id, post_id),
        )?;

        let details = match details {
            None => return Ok(None),
            Some(details) => details,
        };

        let counts = counts.unwrap_or_default();
        // A deleted post names nothing, whether its author deleted it or a moderator took it
        // down: no parent, repost, embed or mention. Its tombstone keeps those edges and its
        // cached relationships for its hard delete and the reply ranking, never for a reader.
        let relationships = match details.deleted {
            true => PostRelationships::default(),
            false => relationships.unwrap_or_default(),
        };

        // Before fetching post tags, check if the post has any tags
        // Without this check, the index search will return a NONE because the tag index
        // doesn't exist, leading us to query the graph unnecessarily, assuming the data wasn't indexed
        let tags = match counts.tags {
            0 => Vec::new(),
            _ => {
                let page = TagPage {
                    skip_tags: None,
                    limit_tags,
                    limit_taggers,
                };
                // Everyone's tags: avoid by default WoT tags in a Post
                self.tag_store
                    .tags(Tagged::post(author_id, post_id), viewer_id, page)
                    .await?
                    .unwrap_or_default()
            }
        };

        Ok(Some(PostView {
            details,
            counts,
            bookmark,
            relationships,
            tags,
        }))
    }
}
