use axum::http::Uri;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize)]
pub struct BlurhashBatchRequest {
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlurhashItemRead {
    pub path: String,
    pub blurhash: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlurhashBatchResponse {
    pub items: Vec<BlurhashItemRead>,
}

#[derive(Debug, Deserialize)]
pub struct DownloadPath {
    pub(crate) storage_type: String,
    pub(crate) path: String,
}

#[derive(Debug, Deserialize)]
pub struct DownloadQuery {
    pub(crate) filename: Option<String>,
}

pub(crate) fn normalize_blurhash_target(raw_path: &str) -> Option<(String, String)> {
    let mut value = raw_path.trim().to_string();
    if value.is_empty() {
        return None;
    }
    if let Ok(uri) = value.parse::<Uri>() {
        if uri.scheme_str().is_some() && uri.authority().is_some() {
            value = uri.path().to_string();
        }
    }
    let value = value.trim_start_matches('/').to_string();
    if !value.starts_with("download/") {
        return None;
    }
    let mut parts = value.splitn(3, '/');
    let _ = parts.next();
    let storage_type = parts.next()?.to_string();
    let storage_path = parts.next()?.to_string();
    if storage_type.is_empty() || storage_path.is_empty() {
        return None;
    }
    Some((storage_type, storage_path))
}
