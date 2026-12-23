use super::PostStore;
use crate::db::graph::keyset_scan_composite;
use crate::db::queries;
use crate::models::error::{ModelError, ModelResult};
use neo4rs::Relation;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

const BOOKMARK_PREFIX: &str = "Bookmark";
const BOOKMARK_PAGE_SIZE: usize = 500;

#[derive(Serialize, Deserialize, ToSchema, Default, Debug)]
pub struct Bookmark {
    pub id: String,
    pub indexed_at: i64,
}

impl PostStore {
    /// Writes the bookmark to the graph and returns it as the graph holds it: with
    /// `indexed_at` when this write created it, and with the time of the first write when it
    /// was there already. `None` when the user or the post is missing.
    pub async fn put_bookmark_to_graph(
        &self,
        author_id: &str,
        post_id: &str,
        user_id: &str,
        bookmark_id: &str,
        indexed_at: i64,
    ) -> ModelResult<Option<Bookmark>> {
        let query = queries::put::create_post_bookmark(
            user_id,
            author_id,
            post_id,
            bookmark_id,
            indexed_at,
        );

        Ok(self.graph.fetch_key(query, "b").await?)
    }

    /// The viewer's bookmark of the post, from Redis or, on a miss, from Neo4j. `None` without a
    /// viewer.
    pub async fn bookmark(
        &self,
        author_id: &str,
        post_id: &str,
        viewer_id: Option<&str>,
    ) -> ModelResult<Option<Bookmark>> {
        // Return None early if no viewer_id supplied
        let viewer_id = match viewer_id {
            Some(viewer_id) => viewer_id,
            None => return Ok(None),
        };
        match self.cached_bookmark(author_id, post_id, viewer_id).await? {
            Some(counts) => Ok(Some(counts)),
            None => {
                let graph_response = self.stored_bookmark(author_id, post_id, viewer_id).await?;
                if let Some(bookmark) = graph_response {
                    self.index_bookmark(&bookmark, author_id, post_id, viewer_id)
                        .await?;
                    return Ok(Some(bookmark));
                }
                Ok(None)
            }
        }
    }

    pub async fn cached_bookmark(
        &self,
        author_id: &str,
        post_id: &str,
        viewer_id: &str,
    ) -> ModelResult<Option<Bookmark>> {
        self.cached(BOOKMARK_PREFIX, &[author_id, post_id, viewer_id])
            .await
    }

    /// Retrieves a bookmark from Neo4j.
    pub async fn stored_bookmark(
        &self,
        author_id: &str,
        post_id: &str,
        viewer_id: &str,
    ) -> ModelResult<Option<Bookmark>> {
        let query = queries::get::post_bookmark(author_id, post_id, viewer_id);
        Ok(self.graph.fetch_key(query, "b").await?)
    }

    pub async fn index_bookmark(
        &self,
        bookmark: &Bookmark,
        author_id: &str,
        post_id: &str,
        viewer_id: &str,
    ) -> ModelResult<()> {
        self.cache_json(
            BOOKMARK_PREFIX,
            &[author_id, post_id, viewer_id],
            bookmark,
            None,
        )
        .await?;
        self.add_to_bookmarks(bookmark, viewer_id, post_id, author_id)
            .await
    }

    /// Retrieves all post_keys a user bookmarked from Neo4j
    /// Paginates in batches to limit memory usage for users with many bookmarks.
    pub async fn reindex_bookmarks(&self, user_id: &str) -> ModelResult<()> {
        let user_id = user_id.to_string();
        keyset_scan_composite(BOOKMARK_PAGE_SIZE, "bookmark_reindex", |cursor| {
            let user_id = user_id.clone();
            async move {
                let rows = self
                    .graph
                    .fetch_all_rows(queries::get::user_bookmarks(
                        &user_id,
                        &cursor,
                        BOOKMARK_PAGE_SIZE as i64,
                    ))
                    .await?;
                let count = rows.len();
                let mut last_cursor = None;
                for row in rows {
                    last_cursor = Some(row.get::<Vec<String>>("cursor")?);
                    let post_id: String = row.get("post_id")?;
                    if let Some(relation) = row.get::<Option<Relation>>("b")? {
                        let bookmark = Bookmark {
                            id: relation.get("id").unwrap_or_default(),
                            indexed_at: relation.get("indexed_at").unwrap_or_default(),
                        };
                        let author_id: String = row.get("author_id")?;
                        self.index_bookmark(&bookmark, &author_id, &post_id, &user_id)
                            .await?;
                    }
                }
                Ok::<(usize, Option<Vec<String>>), ModelError>((count, last_cursor))
            }
        })
        .await
    }

    /// Reads (post_id, author_id) for a bookmark from the graph without deleting the edge.
    pub async fn bookmark_target(
        &self,
        user_id: &str,
        bookmark_id: &str,
    ) -> ModelResult<Option<(String, String)>> {
        let query = queries::get::get_bookmark_target(user_id, bookmark_id);
        let rows = self.graph.fetch_all_rows(query).await?;

        for row in rows {
            let post_id: Option<String> = row.get("post_id").unwrap_or(None);
            let author_id: Option<String> = row.get("author_id").unwrap_or(None);
            if let (Some(post_id), Some(author_id)) = (post_id, author_id) {
                return Ok(Some((post_id, author_id)));
            }
        }
        Ok(None)
    }

    pub async fn del_bookmark_from_graph(
        &self,
        user_id: &str,
        bookmark_id: &str,
    ) -> ModelResult<Option<(String, String)>> {
        let query = queries::del::delete_bookmark(user_id, bookmark_id);
        let rows = self.graph.fetch_all_rows(query).await?;

        for row in rows {
            let post_id: Option<String> = row.get("post_id").unwrap_or(None);
            let author_id: Option<String> = row.get("author_id").unwrap_or(None);
            if let (Some(post_id), Some(author_id)) = (post_id, author_id) {
                return Ok(Some((post_id, author_id)));
            }
        }
        Ok(None)
    }

    pub async fn del_bookmark_from_index(
        &self,
        bookmarker_id: &str,
        post_id: &str,
        author_id: &str,
    ) -> ModelResult<()> {
        self.drop_cached(BOOKMARK_PREFIX, &[author_id, post_id, bookmarker_id])
            .await?;
        self.remove_from_bookmarks(bookmarker_id, post_id, author_id)
            .await
    }
}
