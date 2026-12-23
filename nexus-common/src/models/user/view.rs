use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{Relationship, SocialGraphStatus, UserCounts, UserDetails, UserStore};
use crate::models::error::{ModelError, ModelResult};
use crate::models::tag::{TagDetails, TagPage};
use crate::types::WotDepth;
use futures::stream::{self, StreamExt};
use futures::TryStreamExt;

/// Represents a Pubky user with relational data including tags, counts, bookmark and relationship with other posts.
#[derive(Serialize, Deserialize, ToSchema, Debug)]
pub struct UserView {
    pub details: UserDetails,
    pub counts: UserCounts,
    pub tags: Vec<TagDetails>,
    pub relationship: Relationship,
    /// How established the account is in the follow graph. `None` when no
    /// ranking is available, which is not the same as ranking as new.
    pub social_graph_status: Option<SocialGraphStatus>,
}

impl UserStore {
    /// The user's view as `viewer_id` sees it, `None` if there is no such user. `depth` keeps
    /// the tags to those the viewer's network gave.
    pub async fn view(
        &self,
        user_id: &str,
        viewer_id: Option<&str>,
        depth: Option<u8>,
    ) -> ModelResult<Option<UserView>> {
        // Perform all operations concurrently
        let (details, counts, relationship, social_graph_status) = tokio::try_join!(
            self.details(user_id),
            self.counts(user_id),
            self.relationship(user_id, viewer_id),
            self.social_graph_status(user_id),
        )?;

        let Some(details) = details else {
            return Ok(None);
        };
        let counts = counts.unwrap_or_default();
        let relationship = relationship.unwrap_or_default();

        // Before fetching post tags, check if the post has any tags
        // Without this check, the index search will return a NONE because the tag index
        // doesn't exist, leading us to query the graph unnecessarily, assuming the data wasn't indexed
        let tags = match counts.tags {
            0 => Vec::new(),
            _ => {
                let depth = depth.and_then(|d| WotDepth::new(d).ok());
                self.tag_store
                    .user_tags(user_id, viewer_id, depth, TagPage::default())
                    .await?
                    .unwrap_or_default()
            }
        };

        Ok(Some(UserView {
            details,
            counts,
            relationship,
            tags,
            social_graph_status,
        }))
    }

    /// Retrieves multiple users by their IDs with one batched read per source.
    pub async fn views(
        &self,
        user_ids: &[String],
        viewer_id: Option<&str>,
        depth: Option<u8>,
    ) -> ModelResult<Vec<Option<UserView>>> {
        // Details and counts come from one graph query each, the social graph
        // from Redis in bulk, and the viewer is resolved once for the page. The
        // social graph lookup belongs here, batched, not in the per-user fan-out below.
        let (details_list, counts_list, social_graph_list, viewer_exists) = tokio::try_join!(
            self.details_by_ids(user_ids),
            self.counts_by_ids(user_ids),
            self.social_graph_statuses(user_ids),
            async {
                match viewer_id {
                    Some(viewer) => self.exist(&[viewer]).await,
                    None => Ok(false),
                }
            },
        )?;
        // Each returns one slot per id; the positional zip below relies on it.
        debug_assert_eq!(details_list.len(), user_ids.len());
        debug_assert_eq!(counts_list.len(), user_ids.len());
        debug_assert_eq!(social_graph_list.len(), user_ids.len());

        // Bounded to protect the pool; `buffered` preserves order so results stay
        // aligned with `user_ids`; inputs owned so the future stays `Send`.
        let viewer_id = viewer_id.map(str::to_string);
        let depth = depth.and_then(|d| WotDepth::new(d).ok());
        let user_views: Vec<Option<UserView>> = stream::iter(
            user_ids
                .iter()
                .cloned()
                .zip(details_list)
                .zip(counts_list)
                .zip(social_graph_list)
                .map(|(((user_id, details), counts), social_graph_status)| {
                    let viewer_id = viewer_id.clone();
                    async move {
                        let Some(details) = details else {
                            return Ok::<_, ModelError>(None);
                        };

                        // A `Some` counts slot is this row's own existence check.
                        let relationship = match (&counts, viewer_id.as_deref()) {
                            (Some(_), Some(viewer)) if viewer_exists => {
                                self.relationship_from_follow_sets(&user_id, viewer).await?
                            }
                            _ => Relationship::default(),
                        };
                        let counts = counts.unwrap_or_default();

                        // Before fetching post tags, check if the post has any tags
                        let tags = match counts.tags {
                            0 => Vec::new(),
                            _ => self
                                .tag_store
                                .user_tags(
                                    &user_id,
                                    viewer_id.as_deref(),
                                    depth,
                                    TagPage::default(),
                                )
                                .await?
                                .unwrap_or_default(),
                        };

                        Ok(Some(UserView {
                            details,
                            counts,
                            relationship,
                            tags,
                            social_graph_status,
                        }))
                    }
                }),
        )
        .buffered(8)
        .try_collect()
        .await?;

        Ok(user_views)
    }
}
