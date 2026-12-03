use std::sync::Arc;

use axum::extract::{Extension, Multipart};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use tokio::fs;

use crate::shared::auth;
use crate::shared::fs_utils::{
    is_allowed_type, is_allowed_upload_type, normalize_file_kind, safe_path,
};
use crate::shared::images::image_bytes_to_webp;
use crate::shared::runtime::AppState;

#[derive(Debug, Deserialize)]
pub struct DeleteRequest {
    #[serde(rename = "type")]
    storage_type: String,
    path: String,
    token: Option<String>,
}

fn error_response(status: StatusCode, content: impl Into<String>) -> Response {
    (status, content.into()).into_response()
}

#[derive(Default)]
struct UploadParts {
    token: Option<String>,
    storage_type: Option<String>,
    storage_path: Option<String>,
    file_kind: Option<String>,
    file_bytes: Option<Vec<u8>>,
    file_name: Option<String>,
}

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
async fn read_multipart_parts(mut multipart: Multipart) -> Result<UploadParts, Response> {
    let mut parts = UploadParts::default();
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "Invalid multipart"))?
    {
        let name = field.name().unwrap_or("").to_string();
        match name.as_str() {
            "file" => {
                parts.file_name = field.file_name().map(|value| value.to_string());
                let bytes = field
                    .bytes()
                    .await
                    .map_err(|_| error_response(StatusCode::BAD_REQUEST, "Invalid file"))?;
                parts.file_bytes = Some(bytes.to_vec());
            }
            "type" => {
                parts.storage_type = Some(
                    field
                        .text()
                        .await
                        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "Invalid type"))?,
                );
            }
            "path" => {
                parts.storage_path = Some(
                    field
                        .text()
                        .await
                        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "Invalid path"))?,
                );
            }
            "file_kind" => {
                parts.file_kind =
                    Some(field.text().await.map_err(|_| {
                        error_response(StatusCode::BAD_REQUEST, "Invalid file kind")
                    })?);
            }
            "token" => {
                parts.token = Some(
                    field
                        .text()
                        .await
                        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "Invalid token"))?,
                );
            }
            _ => {
                let _ = field.bytes().await;
            }
        }
    }
    Ok(parts)
}

pub async fn upload(
    Extension(state): Extension<Arc<AppState>>,
    multipart: Multipart,
) -> impl IntoResponse {
    let parts = match read_multipart_parts(multipart).await {
        Ok(parts) => parts,
        Err(response) => return response,
    };

    let Some(token) = parts.token.as_deref() else {
        return error_response(StatusCode::UNAUTHORIZED, "Token not found");
    };
    if !auth::check_token(&state.config, "upload_file", token) {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    }

    let storage_type = parts.storage_type.unwrap_or_default();
    if !is_allowed_upload_type(&storage_type) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid type");
    }
    let normalized_file_kind = normalize_file_kind(parts.file_kind.unwrap_or_default(), "");
    if normalized_file_kind.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "Invalid file kind");
    }
    if storage_type == "avatar" && normalized_file_kind != "img" {
        return error_response(StatusCode::BAD_REQUEST, "Avatar requires image file kind");
    }

    let Some(storage_path) = parts.storage_path else {
        return error_response(StatusCode::BAD_REQUEST, "Invalid path");
    };
    let base_dir = state.main_dir.join(&storage_type);
    let Ok(real_path) = safe_path(&base_dir, &storage_path) else {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    };
    if let Some(parent) = real_path.parent() {
        let _ = fs::create_dir_all(parent).await;
    }

    let Some(file_bytes) = parts.file_bytes else {
        return error_response(StatusCode::BAD_REQUEST, "Missing file");
    };

    let write_bytes = if normalized_file_kind == "img" {
        if !storage_path.to_lowercase().ends_with(".webp") {
            return error_response(
                StatusCode::BAD_REQUEST,
                "Image storage path must end with .webp",
            );
        }
        match image_bytes_to_webp(&file_bytes, 80) {
            Ok(bytes) => bytes,
            Err(_) => return error_response(StatusCode::BAD_REQUEST, "Image expected"),
        }
    } else {
        file_bytes
    };

    if let Err(err) = fs::write(&real_path, write_bytes).await {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }

    (StatusCode::CREATED, storage_path).into_response()
}

pub async fn delete(
    Extension(state): Extension<Arc<AppState>>,
    axum::extract::Form(request): axum::extract::Form<DeleteRequest>,
) -> impl IntoResponse {
    let Some(token) = request.token.as_deref() else {
        return error_response(StatusCode::UNAUTHORIZED, "Token not found");
    };
    if !auth::check_token(&state.config, "delete_file", token) {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    }
    if !is_allowed_type(&request.storage_type) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid type");
    }

    let base_dir = state.main_dir.join(&request.storage_type);
    let Ok(real_path) = safe_path(&base_dir, &request.path) else {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    };
    if !real_path.is_file() {
        return error_response(StatusCode::NOT_FOUND, "File not found");
    }
    if let Err(err) = fs::remove_file(&real_path).await {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }

    let mut folder_path = real_path.parent().map(|value| value.to_path_buf());
    let root_dir = base_dir.canonicalize().unwrap_or(base_dir);
    while let Some(current) = folder_path {
        if current == root_dir {
            break;
        }
        if let Ok(mut entries) = fs::read_dir(&current).await {
            if entries.next_entry().await.ok().flatten().is_none() {
                let _ = fs::remove_dir(&current).await;
                folder_path = current.parent().map(|value| value.to_path_buf());
                continue;
            }
        }
        break;
    }

    (StatusCode::OK, "File deleted").into_response()
}
