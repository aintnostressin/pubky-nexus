use crate::models::FileUris;
use crate::routes::v0::endpoints::FILE_LIST_ROUTE;
use crate::routes::Json as RequestJson;
use crate::Result;
use axum::extract::State;
use axum::Json;
use nexus_common::models::file::{FileDetails, FileStore};
use serde::Deserialize;
use tracing::{debug, warn};
use utoipa::ToSchema;

#[derive(Deserialize, ToSchema)]
pub struct FilesByIdsBody {
    uris: FileUris,
}

#[utoipa::path(
    post,
    path = FILE_LIST_ROUTE,
    description = "List files by URIs. This is a POST request because we're passing a potentially large list of file URIs in the request body.",
    tag = "File",
    request_body = FilesByIdsBody,
    responses(
        (status = 200, description = "List of File Details", body = Vec<FileDetails>),
        (status = 400, description = "Invalid request body"),
        (status = 429, description = "Rate limit exceeded", headers(("Retry-After" = u64, description = "Seconds until retry"))),
        (status = 500, description = "Internal server error")
    )
)]
pub async fn file_details_by_uris_handler(
    State(file_store): State<FileStore>,
    RequestJson(body): RequestJson<FilesByIdsBody>,
) -> Result<Json<Vec<FileDetails>>> {
    debug!("GET {FILE_LIST_ROUTE} uris:{:?}", body.uris);

    let keys: Vec<(String, String)> = body
        .uris
        .iter()
        .filter_map(|uri| {
            let key = FileDetails::file_key_from_uri(uri.as_str());
            if key.is_none() {
                warn!("Skipping invalid file URI: {}", uri);
            }
            key
        })
        .collect();

    let files = file_store.get_many(&keys).await?;
    let data: Vec<FileDetails> = files.into_iter().flatten().collect();
    Ok(Json(data))
}
