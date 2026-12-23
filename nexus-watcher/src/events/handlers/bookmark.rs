use chrono::Utc;
use nexus_common::models::post::PostStore;
use pubky_social_specs::PubkyId;
use tracing::debug;

use super::utils::bounded;
use crate::events::inputs::{BookmarkInput, ReferenceTarget, ResourceKey};
use crate::events::EventProcessorError;

#[tracing::instrument(name = "bookmark.put", skip_all, fields(user_id = %key.owner_id, bookmark_id = %key.resource_id))]
pub async fn sync_put(
    bookmark: BookmarkInput,
    key: ResourceKey,
) -> Result<(), EventProcessorError> {
    debug!("Indexing bookmark");
    let ResourceKey {
        owner_id: user_id,
        resource_id: bookmark_id,
    } = key;
    let ReferenceTarget::Post(ResourceKey {
        owner_id: author_id,
        resource_id: post_id,
    }) = bookmark.bookmarked.target
    else {
        return Err(EventProcessorError::UnsupportedTarget(format!(
            "The bookmarked resource {} is not a Post, instead is: {}",
            bounded(&bookmark.bookmarked.uri),
            bounded(&format!("{:?}", bookmark.bookmarked.target))
        )));
    };

    // Save the bookmark relationship to the graph, only if the bookmarked post exists. The
    // graph answers with the bookmark it holds: a PUT applied again (a retry, a re-index) keeps
    // the time of the first one.
    let indexed_at = Utc::now().timestamp_millis();
    let post_store = PostStore::process_wide()?;
    let Some(bookmark_details) = post_store
        .put_bookmark_to_graph(&author_id, &post_id, &user_id, &bookmark_id, indexed_at)
        .await?
    else {
        let dependency = vec![format!("{author_id}:posts:{post_id}")];
        return Err(EventProcessorError::MissingDependency { dependency });
    };

    // SAVE TO INDEX
    // Rewritten on a PUT applied again too, to recover an index a failed attempt left
    // unwritten: with the time the graph holds, so the user's bookmarks keep their order.
    post_store
        .index_bookmark(&bookmark_details, &author_id, &post_id, &user_id)
        .await?;
    Ok(())
}

#[tracing::instrument(name = "bookmark.del", skip_all, fields(user_id = %key.owner_id, bookmark_id = %key.resource_id))]
pub async fn del(key: ResourceKey) -> Result<(), EventProcessorError> {
    debug!("Deleting bookmark");
    sync_del(key.owner_id, key.resource_id).await
}

pub async fn sync_del(user_id: PubkyId, bookmark_id: String) -> Result<(), EventProcessorError> {
    let post_store = PostStore::process_wide()?;
    // 1. Read target from graph WITHOUT deleting the edge
    let Some((post_id, author_id)) = post_store.bookmark_target(&user_id, &bookmark_id).await?
    else {
        return Ok(());
    };

    // 2. Redis cleanup (idempotent)
    post_store
        .del_bookmark_from_index(&user_id, &post_id, &author_id)
        .await?;

    // 3. Graph deletion LAST — ensures data survives for retry if Redis ops fail
    post_store
        .del_bookmark_from_graph(&user_id, &bookmark_id)
        .await?;

    Ok(())
}
