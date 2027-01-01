//! HTTP delivery of archives from the deduplicated storage backend.

use std::sync::Arc;

use axum::{
    extract::{Extension, Path},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};

use crate::distributor::{dedup::reader::Reader, requests::DownloadPath};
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
fn disposition(requested: &str, jar: bool) -> String {
    let name = if requested.chars().count() > 255
        || requested.chars().any(|c| {
            c.is_control()
                || matches!(c, '/' | '\\' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        }) {
        "download"
    } else {
        requested.trim_matches(|c| c == ' ' || c == '.')
    };
    // Only the transport changes extension. The original build name stays in Manager.
    let lower = name.to_ascii_lowercase();
    let stem = if jar {
        lower
            .strip_suffix(".jar")
            .map_or(name, |s| &name[..s.len()])
    } else {
        [
            ".tar.zst", ".tar.gz", ".tar.xz", ".tzst", ".tgz", ".txz", ".zip", ".7z", ".rar",
            ".tar",
        ]
        .iter()
        .find_map(|suffix| lower.strip_suffix(suffix).map(|s| &name[..s.len()]))
        .unwrap_or(name)
    };
    let stem = if stem.is_empty() { "download" } else { stem };
    let ext = if jar { ".jar" } else { ".tar.zst" };
    let display = format!("{stem}{ext}");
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
    format!("attachment; filename=\"{fallback}{ext}\"; filename*=UTF-8''{encoded}")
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
) -> Response {
    if path.storage_type != "archive" {
        return super::whole::download(state, reader, method, headers, path).await;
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
    let Some(mod_id) = path
        .path
        .strip_prefix("mods/")
        .and_then(|v| v.split('/').next())
        .and_then(|v| v.parse::<u64>().ok())
    else {
        return error(StatusCode::NOT_FOUND, "File not found");
    };
    let body = serde_json::json!({"file_ref":path.path}).to_string();
    let file = match access_client::post_access_json(
        &headers,
        &state.config.manager_url,
        state.config.access_service_timeout_seconds,
        &format!("/mods/{mod_id}/resolve-file"),
        body.into(),
    )
    .await
    {
        Ok(data) => data,
        Err(err) if matches!(err.status_code, Some(401 | 403 | 404)) => {
            return error(StatusCode::NOT_FOUND, "File not found")
        }
        Err(_) => return unavailable("access", "File unavailable"),
    };
    let Ok(permit) = reader.requests.clone().try_acquire_owned() else {
        return unavailable("reader_limit", "Archive reader busy");
    };
    let (Some(format), Some(filename)) = (file["pack_format"].as_str(), file["filename"].as_str())
    else {
        return unavailable("access", "File unavailable");
    };
    let name = disposition(filename, format == "jar");
    if format == "jar" {
        return jar(
            reader,
            format!("jar/{}", path.path),
            name,
            method,
            headers,
            permit,
        )
        .await;
    }
    let object_key = format!("archive/{}", path.path);
    super::sparse_http::download(reader, object_key, name, method, headers, permit).await
}

/// Preserve the original signed ZIP stream, including its central directory.
/// Only Manager-resolved, currently published builds can enter this branch.
async fn jar(
    reader: Arc<Reader>,
    key: String,
    name: String,
    method: Method,
    headers: HeaderMap,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Response {
    use axum::{body::Body, http::header};
    use futures_util::StreamExt;
    use object_store::{path::Path as StorePath, GetOptions, GetRange};
    let object = match reader.catalog.whole(&key).await {
        Ok(Some(file)) => file,
        Ok(None) => return error(StatusCode::NOT_FOUND, "File not found"),
        Err(_) => return unavailable("resource_catalog", "File unavailable"),
    };
    let total = object.size;
    let mut res = Response::builder()
        .header(header::CONTENT_TYPE, "application/java-archive")
        .header(header::CONTENT_DISPOSITION, name)
        .header(header::CACHE_CONTROL, "private, no-store")
        .header(header::ACCEPT_RANGES, "bytes")
        .header("X-Content-Type-Options", "nosniff");
    let (start, end) = if let Some(value) = headers.get(header::RANGE) {
        let Some((a, b)) = value.to_str().ok().and_then(|v| byte_range(v, total)) else {
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{total}"))],
            )
                .into_response();
        };
        res = res.status(StatusCode::PARTIAL_CONTENT).header(
            header::CONTENT_RANGE,
            format!("bytes {a}-{}/{total}", b - 1),
        );
        (a, b)
    } else {
        (0, total)
    };
    let opts = GetOptions {
        head: method == Method::HEAD,
        range: (method != Method::HEAD).then_some(GetRange::Bounded(start..end)),
        ..Default::default()
    };
    let Ok(data) = reader
        .store
        .get_opts(&StorePath::from(object.key), opts)
        .await
    else {
        return unavailable("s3", "File unavailable");
    };
    if data.meta.size != total {
        return unavailable("s3", "File unavailable");
    }
    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        Body::from_stream(data.into_stream().map(move |part| {
            let _guard = &permit;
            part
        }))
    };
    res.header(header::CONTENT_LENGTH, (end - start).to_string())
        .body(body)
        .unwrap_or_else(|_| unavailable("headers", "File unavailable"))
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/download_name.rs"]
mod tests;
