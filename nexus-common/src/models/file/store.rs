use super::FileDetails;
use crate::db::{queries, Db};
use crate::models::error::ModelResult;

/// Reads and writes the `File` nodes, over the [`Db`] it is built on.
///
/// File details live in the graph only. Reads go there on every call, so an update is visible
/// at once and nothing is refilled on a miss.
#[derive(Clone)]
pub struct FileStore {
    db: Db,
}

impl FileStore {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub async fn get(&self, owner_id: &str, file_id: &str) -> ModelResult<Option<FileDetails>> {
        let files = self.fetch(&[&[owner_id, file_id]]).await?;
        Ok(files.into_iter().flatten().next())
    }

    /// The files `keys` names, `(owner_id, file_id)`: one slot per key, in the order given,
    /// `None` where there is no such file.
    pub async fn get_many(
        &self,
        keys: &[(String, String)],
    ) -> ModelResult<Vec<Option<FileDetails>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let pairs: Vec<[&str; 2]> = keys
            .iter()
            .map(|(owner_id, file_id)| [owner_id.as_str(), file_id.as_str()])
            .collect();
        let pairs: Vec<&[&str]> = pairs.iter().map(|pair| pair.as_slice()).collect();
        self.fetch(&pairs).await
    }

    /// Writes the file's node, or overwrites it: a file written again keeps the `indexed_at` of
    /// the first write.
    pub async fn put(&self, file: &FileDetails) -> ModelResult<()> {
        Ok(self.db.run(queries::put::create_file(file)?).await?)
    }

    /// Deletes the file's node; a file that has none is a no-op.
    pub async fn delete(&self, owner_id: &str, file_id: &str) -> ModelResult<()> {
        self.db
            .run(queries::del::delete_file(owner_id, file_id))
            .await
            .inspect_err(|e| tracing::error!("Graph file deletion, {file_id}: {e:?}"))?;
        Ok(())
    }

    async fn fetch(&self, pairs: &[&[&str]]) -> ModelResult<Vec<Option<FileDetails>>> {
        let rows = self
            .db
            .fetch_all_rows(queries::get::get_files_by_ids(pairs))
            .await?;
        Ok(rows.iter().map(|row| row.get("record").ok()).collect())
    }
}
