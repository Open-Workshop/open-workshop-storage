#![allow(dead_code)]

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Extension, OriginalUri};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, get};
use axum::Json;
use axum::Router;
use serde::{Deserialize, Serialize};
use utoipa::openapi::server::Server;
use utoipa::{Modify, OpenApi, ToSchema};
use utoipa_swagger_ui::{serve, Config as SwaggerConfig};

type OpenApiSpec = utoipa::openapi::OpenApi;

const REDOC_HTML: &str = r#"<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Open Workshop Storage ReDoc</title>
    <style>
      body { margin: 0; background: #f6f7fb; }
      redoc { display: block; }
    </style>
  </head>
  <body>
    <redoc spec-url="../openapi.json"></redoc>
    <script src="https://cdn.redoc.ly/redoc/latest/bundles/redoc.standalone.js"></script>
  </body>
</html>"#;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct HealthResponseDoc {
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BlurhashBatchRequestDoc {
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BlurhashItemDoc {
    pub path: String,
    pub blurhash: Option<String>,
    pub animated: Option<bool>,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BlurhashBatchResponseDoc {
    pub items: Vec<BlurhashItemDoc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TransferMoveFormDoc {
    pub job_id: String,
    #[serde(rename = "type")]
    pub storage_type: String,
    #[serde(rename = "path")]
    pub target_path: String,
    pub token: String,
}

#[allow(dead_code)]
#[utoipa::path(
    get,
    path = "/healthz",
    responses(
        (status = 200, description = "Service is healthy", body = HealthResponseDoc)
    )
)]
async fn healthz_doc() {}

#[allow(dead_code)]
#[utoipa::path(
    post,
    path = "/blurhashes",
    request_body(content = BlurhashBatchRequestDoc, content_type = "application/json"),
    responses(
        (status = 200, description = "BlurHash batch generated", body = BlurhashBatchResponseDoc),
        (status = 400, description = "Invalid request body")
    )
)]
async fn blurhashes_doc() {}

#[allow(dead_code)]
#[utoipa::path(
    get,
    path = "/download/{storage_type}/{path}",
    params(
        ("storage_type" = String, Path, description = "Storage root to read from"),
        ("path" = String, Path, description = "Relative path inside the selected storage root")
    ),
    responses(
        (status = 200, description = "File streamed successfully", body = Vec<u8>),
        (status = 400, description = "Invalid storage type"),
        (status = 403, description = "Access denied"),
        (status = 404, description = "File not found"),
        (status = 423, description = "Path traversal blocked"),
        (status = 503, description = "Access service unavailable")
    )
)]
async fn download_doc() {}

#[allow(dead_code)]
#[utoipa::path(
    head,
    path = "/download/{storage_type}/{path}",
    params(
        ("storage_type" = String, Path, description = "Storage root to read from"),
        ("path" = String, Path, description = "Relative path inside the selected storage root")
    ),
    responses(
        (status = 200, description = "File metadata returned for HEAD requests"),
        (status = 400, description = "Invalid storage type"),
        (status = 403, description = "Access denied"),
        (status = 404, description = "File not found"),
        (status = 423, description = "Path traversal blocked"),
        (status = 503, description = "Access service unavailable")
    )
)]
async fn download_head_doc() {}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TransferPrepareDoc {
    pub size: u64,
}

#[utoipa::path(
    post, path = "/transfer/prepare",
    params(("Authorization" = String, Header, description = "Bearer transfer JWT")),
    request_body(content = TransferPrepareDoc, content_type = "application/json"),
    responses(
        (status = 200, description = "Queue position or readiness"),
        (status = 403, description = "Invalid transfer token"),
        (status = 413, description = "File exceeds the configured limit")
    )
)]
async fn transfer_prepare_doc() {}

#[utoipa::path(
    post, path = "/transfer/upload",
    params(
        ("Authorization" = String, Header, description = "Bearer transfer JWT"),
        ("Content-Length" = u64, Header, description = "Actual size in bytes")
    ),
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    responses(
        (status = 202, description = "File received and queued for processing"),
        (status = 403, description = "Invalid transfer token"),
        (status = 409, description = "Queue reservation unavailable or conflicting"),
        (status = 413, description = "File exceeds the configured limit")
    )
)]
async fn transfer_upload_doc() {}

#[utoipa::path(
    get, path = "/transfer/ws/{job_id}",
    params(
        ("job_id" = String, Path, description = "Transfer job identifier"),
        ("token" = String, Query, description = "Transfer JWT")
    ),
    responses((status = 101, description = "Queue and processing status over WebSocket"))
)]
async fn transfer_ws_doc() {}

#[utoipa::path(
    post, path = "/transfer/move",
    request_body(content = TransferMoveFormDoc, content_type = "application/x-www-form-urlencoded"),
    responses((status = 202, description = "Move queued"), (status = 200, description = "Move completed"))
)]
async fn transfer_move_doc() {}

#[utoipa::path(
    post, path = "/transfer/delete",
    responses((status = 202, description = "Deletion queued"), (status = 200, description = "Deletion completed"))
)]
async fn transfer_delete_doc() {}

#[utoipa::path(
    post, path = "/transfer/cancel",
    responses((status = 204, description = "Temporary upload discarded"),
        (status = 403, description = "Invalid Manager grant"), (status = 409, description = "Active or already accepted"),
        (status = 503, description = "Cleanup could not be confirmed"))
)]
async fn transfer_cancel_doc() {}

#[utoipa::path(
    post, path = "/transfer/sizes",
    params(("Authorization" = String, Header, description = "Manager grant bound to the SHA-256 of the JSON body")),
    request_body(content = Vec<String>, content_type = "application/json"),
    responses((status = 200, description = "Unique compressed bytes for committed object keys", body = TransferSizesDoc),
        (status = 400, description = "Invalid object keys"), (status = 403, description = "Invalid Manager grant"),
        (status = 413, description = "Selection exceeds 32 MiB"), (status = 503, description = "Incomplete selection or busy"))
)]
async fn transfer_sizes_doc() {}

#[derive(ToSchema)]
struct TransferSizesDoc {
    torrent_bytes: u64,
}

#[utoipa::path(
    post, path = "/transfer/progress",
    responses((status = 200, description = "Confirmed upload bytes plus per-attempt work phase, elapsed seconds, processed bytes, completed files and verified storage bytes when known"),
        (status = 403, description = "Invalid Manager grant"), (status = 503, description = "Queue unavailable"))
)]
async fn transfer_progress_doc() {}

#[utoipa::path(
    post, path = "/transfer/abandon",
    responses((status = 204, description = "Expired upload retired"), (status = 409, description = "Upload still active"))
)]
async fn transfer_abandon_doc() {}

#[derive(utoipa::OpenApi)]
#[openapi(
    paths(
        healthz_doc,
        blurhashes_doc,
        download_doc,
        download_head_doc
    ),
    modifiers(&DistributorModifier)
)]
struct DistributorApiDoc;

#[derive(utoipa::OpenApi)]
#[openapi(
    paths(
        healthz_doc,
        transfer_prepare_doc,
        transfer_upload_doc,
        transfer_ws_doc,
        transfer_move_doc,
        transfer_delete_doc,
        transfer_abandon_doc,
        transfer_cancel_doc,
        transfer_sizes_doc,
        transfer_progress_doc
    ),
    modifiers(&LoaderModifier)
)]
struct LoaderApiDoc;

struct DistributorModifier;

impl Modify for DistributorModifier {
    fn modify(&self, openapi: &mut OpenApiSpec) {
        openapi.info.title = "Open Workshop Storage Distributor".to_string();
        openapi.info.description =
            Some("Public distributor API for downloads and BlurHash generation".to_string());
        openapi.servers = Some(vec![Server::new("./")]);
    }
}

struct LoaderModifier;

impl Modify for LoaderModifier {
    fn modify(&self, openapi: &mut OpenApiSpec) {
        openapi.info.title = "Open Workshop Storage Loader".to_string();
        openapi.info.description = Some("Loader API for uploads and transfer jobs".to_string());
        openapi.servers = Some(vec![Server::new("./")]);
    }
}

fn swagger_config() -> Arc<SwaggerConfig<'static>> {
    Arc::new(SwaggerConfig::from("openapi.json"))
}

fn swagger_file_response(file_path: &str, config: Arc<SwaggerConfig<'static>>) -> Response {
    match serve(file_path, config) {
        Ok(Some(file)) => Response::builder()
            .status(StatusCode::OK)
            .header(
                CONTENT_TYPE,
                HeaderValue::from_str(&file.content_type)
                    .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
            )
            .body(Body::from(file.bytes.into_owned()))
            .unwrap_or_else(|err| {
                (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
            }),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn swagger_ui_root(Extension(config): Extension<Arc<SwaggerConfig<'static>>>) -> Response {
    swagger_file_response("", config)
}

async fn redoc_redirect() -> impl IntoResponse {
    axum::response::Redirect::to("redoc/")
}

async fn redoc_root() -> Html<&'static str> {
    Html(REDOC_HTML)
}

async fn swagger_ui_asset(
    OriginalUri(original_uri): OriginalUri,
    Extension(config): Extension<Arc<SwaggerConfig<'static>>>,
) -> Response {
    let path = original_uri.path().trim_start_matches('/');
    swagger_file_response(path, config)
}

async fn openapi_json(Extension(openapi): Extension<Arc<OpenApiSpec>>) -> Json<Arc<OpenApiSpec>> {
    Json(openapi)
}

fn docs_router(openapi: Arc<OpenApiSpec>) -> Router {
    let config = swagger_config();
    Router::new()
        .route("/", get(swagger_ui_root))
        .route("/redoc", get(redoc_redirect))
        .route("/redoc/", get(redoc_root))
        .route("/openapi.json", get(openapi_json))
        .route("/swagger-ui/openapi.json", get(openapi_json))
        .fallback(any(swagger_ui_asset))
        .layer(Extension(config))
        .layer(Extension(openapi))
}

pub fn distributor_docs_router() -> Router {
    docs_router(Arc::new(DistributorApiDoc::openapi()))
}

pub fn loader_docs_router() -> Router {
    docs_router(Arc::new(LoaderApiDoc::openapi()))
}
