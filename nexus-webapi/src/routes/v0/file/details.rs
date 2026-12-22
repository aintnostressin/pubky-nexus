use crate::routes::v0::endpoints::FILE_ROUTE;
use crate::routes::Path;
use crate::{Error, Result};
use axum::extract::State;
use axum::Json;
use nexus_common::models::file::{FileDetails, FileStore};
use tracing::debug;

#[utoipa::path(
    get,
    path = FILE_ROUTE,
    description = "File details",
    tag = "File",
    params(
        ("file_id" = String, Path, description = "File Pubky Uri")
    ),
    responses(
        (status = 200, description = "File Details", body = FileDetails),
        (status = 400, description = "Malformed file URI"),
        (status = 404, description = "File not found"),
        (status = 429, description = "Rate limit exceeded", headers(("Retry-After" = u64, description = "Seconds until retry"))),
        (status = 500, description = "Internal server error")
    )
)]
pub async fn file_details_handler(
    State(file_store): State<FileStore>,
    Path(file_uri): Path<String>,
) -> Result<Json<FileDetails>> {
    debug!("GET {FILE_ROUTE} file_uri:{}", file_uri);

    let (owner_id, file_id) = FileDetails::file_key_from_uri(&file_uri)
        .ok_or(Error::invalid_input("Malformed file URI"))?;
    match file_store.get(&owner_id, &file_id).await? {
        None => Err(Error::FileNotFound {}),
        Some(file) => Ok(Json(file)),
    }
}
