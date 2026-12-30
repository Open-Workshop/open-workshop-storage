//! HTTP delivery of archives from the deduplicated storage backend.

use std::sync::Arc;

use axum::{
    extract::{Extension, Path, Query},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};

use crate::distributor::{
    dedup::reader::Reader,
    requests::{DownloadPath, DownloadQuery},
};
use crate::shared::{access_client, runtime::AppState};

pub(super) fn error(status: StatusCode, message: &'static str) -> Response {
    (status, message).into_response()
}

pub(super) fn unavailable(reason: &'static str, message: &'static str) -> Response {
    super::observability::unavailable(reason);
    error(StatusCode::SERVICE_UNAVAILABLE, message)
}

pub(super) fn access_error(err: access_client::AccessServiceError) -> Response {
    let status = StatusCode::from_u16(err.status_code.unwrap_or(503))
        .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    if status == StatusCode::SERVICE_UNAVAILABLE {
        super::observability::unavailable("access");
    }
    (status, err.message).into_response()
}

/// Preserve a user-facing Unicode name without allowing response-header or
/// path injection. ASCII fallback keeps older download clients usable.
pub(super) fn archive_disposition(requested: Option<&str>) -> String {
    let name = requested
        .filter(|v| {
            !v.is_empty()
                && v.len() <= 150
                && !v.chars().any(|c| c.is_control() || c == '/' || c == '\\')
        })
        .unwrap_or("download")
        .trim_matches(|c| c == ' ' || c == '.');
    let name = if name.is_empty() { "download" } else { name };
    let lower = name.to_ascii_lowercase();
    let stem = if lower.ends_with(".tar.zst") {
        &name[..name.len() - 8]
    } else if lower.ends_with(".zip") {
        &name[..name.len() - 4]
    } else {
        name
    };
    let stem = if stem.is_empty() { "download" } else { stem };
    let display = format!("{stem}.tar.zst");
    if display
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return format!("attachment; filename=\"{display}\"");
    }
    let fallback: String = stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::new();
    use std::fmt::Write as _;
    for b in display.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(b));
        } else {
            let _ = write!(encoded, "%{b:02X}");
        }
    }
    format!("attachment; filename=\"{fallback}.tar.zst\"; filename*=UTF-8''{encoded}")
}

/// Resolve a single RFC 9110 bytes range to [start, end). Multiple ranges are
/// not supported; return 416 instead of accidentally serving an incorrect body.
pub(super) fn byte_range(value: &str, total: u64) -> Option<(u64, u64)> {
    let range = value.strip_prefix("bytes=")?;
    if range.contains(',') || total == 0 {
        return None;
    }
    let (left, right) = range.split_once('-')?;
    if left.is_empty() {
        let count = right.parse::<u64>().ok()?;
        if count == 0 {
            return None;
        }
        return Some((total.saturating_sub(count), total));
    }
    let start = left.parse::<u64>().ok()?;
    if start >= total {
        return None;
    }
    let end = if right.is_empty() {
        total
    } else {
        right.parse::<u64>().ok()?.saturating_add(1).min(total)
    };
    (start < end).then_some((start, end))
}

pub async fn download(
    Extension(state): Extension<Arc<AppState>>,
    Extension(reader): Extension<Arc<Reader>>,
    method: Method,
    headers: HeaderMap,
    Path(path): Path<DownloadPath>,
    Query(query): Query<DownloadQuery>,
) -> Response {
    if path.storage_type != "archive" {
        return super::whole::download(state, reader, method, headers, path, query).await;
    }
    if path.path.is_empty()
        || path.path.len() > 500
        || path.path.contains('\\')
        || path.path.contains('\0')
        || path
            .path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return error(StatusCode::FORBIDDEN, "Invalid archive key");
    }
    if path.path.starts_with("mods/") {
        let Some(mod_id) = path
            .path
            .split('/')
            .nth(1)
            .and_then(|v| v.parse::<u64>().ok())
        else {
            return error(StatusCode::NOT_FOUND, "File not found");
        };
        match access_client::resolve_mod_download_access(
            &headers,
            mod_id,
            &state.config.access_service_url,
            state.config.access_service_timeout_seconds,
        )
        .await
        {
            Ok(result) if result.allowed => {}
            Ok(result) => return (StatusCode::FORBIDDEN, result.reason).into_response(),
            Err(err) => return access_error(err),
        }
    }
    let Ok(permit) = reader.requests.clone().try_acquire_owned() else {
        return unavailable("reader_limit", "Archive reader busy");
    };
    let object_key = format!("archive/{}", path.path);
    super::sparse_http::download(reader, object_key, query.filename, method, headers, permit).await
}
