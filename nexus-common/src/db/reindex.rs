use crate::db::graph::exec::fetch_all_rows_from_graph;
use crate::db::graph::{keyset_scan, keyset_scan_composite, Query};
use crate::models::follow::FollowStore;
use crate::models::post::PostStore;
use crate::models::tag::{TagStore, Tagged};
use crate::models::user::{SocialGraphStatus, UserStore, UserStreamStore};
use crate::types::DynError;
use tokio::task::JoinSet;
use tracing::{info, Instrument};

pub const REINDEX_BATCH_SIZE: usize = 500;

#[tracing::instrument(name = "reindex.sync", skip_all)]
pub async fn sync() {
    let users = UserStore::process_wide().expect("The connections are set up");
    let streams = UserStreamStore::process_wide().expect("The connections are set up");
    let tags = TagStore::process_wide().expect("The connections are set up");
    let posts = PostStore::process_wide().expect("The connections are set up");
    users
        .reindex_search()
        .await
        .expect("Failed indexing User Search");
    reindex_users_by_batch()
        .await
        .expect("Failed to reindex users by batch");
    reindex_posts_by_batch()
        .await
        .expect("Failed to reindex posts by batch");

    tags.reindex_hot_tags()
        .await
        .expect("Failed to store the global hot tags");

    streams
        .reindex_influencers()
        .await
        .expect("Failed to reindex influencers");

    streams
        .refresh_most_followed()
        .await
        .expect("Failed to store the most followed users");

    SocialGraphStatus::publish()
        .await
        .expect("Failed to reindex the social graph ranking");

    posts
        .reindex_posts_by_label()
        .await
        .expect("Failed to store the global post tags");

    users
        .reindex_users_by_tag()
        .await
        .expect("Failed to store the global user tags");

    tags.reindex_labels()
        .await
        .expect("Failed to store the global tags");

    info!("Reindexing completed successfully.");
}

pub async fn reindex_user(user_id: &str) -> Result<(), DynError> {
    let posts = PostStore::process_wide()?;
    let follows = FollowStore::process_wide()?;
    let tags = TagStore::process_wide()?;
    tokio::try_join!(
        posts.reindex_bookmarks(user_id),
        follows.reindex(user_id),
        tags.reindex(Tagged::User(user_id))
    )?;
    Ok(())
}

pub async fn reindex_post(author_id: &str, post_id: &str) -> Result<(), DynError> {
    let posts = PostStore::process_wide()?;
    let tags = TagStore::process_wide()?;
    tokio::try_join!(
        posts.reindex_details(author_id, post_id),
        posts.reindex_counts(author_id, post_id),
        posts.reindex_relationships(author_id, post_id),
        tags.reindex(Tagged::post(author_id, post_id))
    )?;
    Ok(())
}

async fn reindex_users_by_batch() -> Result<(), DynError> {
    let query = Query::new(
        "get_all_user_ids",
        "MATCH (u:User) WHERE u.id > $cursor RETURN u.id AS id ORDER BY u.id LIMIT $limit",
    );
    keyset_scan(REINDEX_BATCH_SIZE, "reindex_users", |cursor| {
        let query = query.clone();
        async move {
            let batch = fetch_all_rows_from_graph(
                query
                    .param("cursor", cursor.as_str())
                    .param("limit", REINDEX_BATCH_SIZE as i64),
            )
            .await?;
            let count = batch.len();
            let mut user_ids: Vec<String> = Vec::with_capacity(count);
            let mut last_id = String::new();
            for row in batch {
                match row.get::<String>("id") {
                    Ok(id) => {
                        last_id = id.clone();
                        user_ids.push(id);
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "Failed to extract user id from graph row");
                    }
                }
            }
            if !user_ids.is_empty() {
                let mut tasks = JoinSet::new();
                for user_id in user_ids {
                    let span = tracing::info_span!("reindex.user", user_id = %user_id);
                    tasks.spawn(
                        async move {
                            if let Err(e) = reindex_user(&user_id).await {
                                tracing::error!("Failed to reindex user {}: {:?}", user_id, e);
                            }
                        }
                        .instrument(span),
                    );
                }
                while let Some(res) = tasks.join_next().await {
                    if let Err(e) = res {
                        tracing::error!("User reindexing task failed: {:?}", e);
                    }
                }
            }
            Ok((
                count,
                if last_id.is_empty() {
                    None
                } else {
                    Some(last_id)
                },
            ))
        }
    })
    .await
}

async fn reindex_posts_by_batch() -> Result<(), DynError> {
    // Post ids are unique per author only, so the cursor pairs the id with the author.
    let query = Query::new(
        "get_all_post_ids",
        "MATCH (u:User)-[:AUTHORED]->(p:Post)
         WHERE [p.id, u.id] > $cursor AND p.id IS NOT NULL AND u.id IS NOT NULL
         RETURN u.id AS author_id, p.id AS post_id, [p.id, u.id] AS cursor
         ORDER BY p.id, u.id LIMIT $limit",
    );
    keyset_scan_composite(REINDEX_BATCH_SIZE, "reindex_posts", |cursor| {
        let query = query.clone();
        async move {
            let batch = fetch_all_rows_from_graph(
                query
                    .param("cursor", cursor)
                    .param("limit", REINDEX_BATCH_SIZE as i64),
            )
            .await?;
            let count = batch.len();
            let mut post_ids: Vec<(String, String)> = Vec::with_capacity(count);
            let mut last_cursor = None;
            for row in batch {
                match row.get::<Vec<String>>("cursor") {
                    Ok(v) => last_cursor = Some(v),
                    Err(e) => {
                        tracing::warn!(error = %e, "Failed to extract cursor from graph row");
                        continue;
                    }
                }
                let post = match row.get::<String>("post_id") {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error = %e, "Failed to extract post_id from graph row");
                        continue;
                    }
                };
                let author = match row.get::<String>("author_id") {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error = %e, "Failed to extract author_id from graph row");
                        continue;
                    }
                };
                post_ids.push((author, post));
            }
            if !post_ids.is_empty() {
                let mut tasks = JoinSet::new();
                for (author_id, post_id) in post_ids {
                    let span = tracing::info_span!(
                        "reindex.post",
                        author_id = %author_id,
                        post_id = %post_id
                    );
                    tasks.spawn(
                        async move {
                            if let Err(e) = reindex_post(&author_id, &post_id).await {
                                tracing::error!("Failed to reindex post {}: {:?}", post_id, e);
                            }
                        }
                        .instrument(span),
                    );
                }
                while let Some(res) = tasks.join_next().await {
                    if let Err(e) = res {
                        tracing::error!("Post reindexing task failed: {:?}", e);
                    }
                }
            }
            Ok((count, last_cursor))
        }
    })
    .await
}
