//! HTTP delivery of archives from the deduplicated storage backend.

use std::{collections::HashSet, sync::Arc};

use axum::{
    body::Body,
    extract::{Extension, Path, Query},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};

use crate::distributor::{
    dedup::{
        plan::{self, ArchivePlan, Segment},
        reader::Reader,
    },
    requests::{DownloadPath, DownloadQuery},
};
use crate::shared::{access_client, runtime::AppState};

fn error(status: StatusCode, message: &'static str) -> Response {
    (status, message).into_response()
}

fn observe_indexed(plan: &ArchivePlan, cache: &super::hot_cache::HotCache) {
    let mut seen = HashSet::new();
    for segment in &plan.segments {
        if let Segment::VerifiedRange {
            key, start, frames, ..
        } = segment
        {
            for frame in frames {
                if seen.insert(frame.id) {
                    if let Some(offset) = start.checked_add(frame.offset) {
                        cache.observe(super::hot_pack::SourceRange {
                            object_key: key.clone(),
                            offset,
                            length: u64::from(frame.length),
                        });
                    }
                }
            }
        }
    }
}

/// Preserve a user-facing Unicode name without allowing response-header or
/// path injection. ASCII fallback keeps older download clients usable.
fn archive_disposition(requested: Option<&str>) -> String {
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

/// Strong validator derived from immutable pack locations and exact generated
/// metadata frames. A moved or recompressed pack produces a different ETag.
fn etag(plan: &ArchivePlan) -> String {
    let mut hash = Sha256::new();
    for segment in &plan.segments {
        match segment {
            Segment::Inline(bytes) => {
                hash.update([0]);
                hash.update((bytes.len() as u64).to_le_bytes());
                hash.update(bytes);
            }
            Segment::Range { key, start, length }
            | Segment::VerifiedRange {
                key, start, length, ..
            } => {
                hash.update([1]);
                hash.update((key.len() as u64).to_le_bytes());
                hash.update(key.as_bytes());
                hash.update(start.to_le_bytes());
                hash.update(length.to_le_bytes());
            }
        }
    }
    let digest = hash.finalize();
    let value: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    format!("\"{value}\"")
}

/// Resolve a single RFC 9110 bytes range to [start, end). Multiple ranges are
/// not supported; return 416 instead of accidentally serving an incorrect body.
fn byte_range(value: &str, total: u64) -> Option<(u64, u64)> {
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
            Err(err) => {
                return (
                    StatusCode::from_u16(err.status_code.unwrap_or(503))
                        .unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                    err.message,
                )
                    .into_response()
            }
        }
    }
    let Ok(permit) = reader.requests.clone().try_acquire_owned() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "Archive reader busy");
    };
    let object_key = format!("archive/{}", path.path);
    let hot_cache = if method == Method::GET {
        match &reader.hot {
            Some(handle) => handle.current().await,
            None => None,
        }
    } else {
        None
    };
    // A partial HTTP request must not make every chunk in the archive look
    // popular. Full downloads are counted once per distinct catalog chunk.
    let observe_hot = method == Method::GET && !headers.contains_key(header::RANGE);
    let planning_hot = hot_cache.clone();
    let pin_packs = method == Method::GET;
    // Keep the slot even if the client disconnects while a non-cancellable
    // blocking metadata task is still running. This prevents abandoned tasks
    // from bypassing the reader's concurrency limit.
    let planning_reader = reader.clone();
    let index_tasks = state.archive_tasks.clone();
    let prepare = async move {
        match crate::shared::telemetry::operation(
            "Storage: load response index",
            vec![],
            planning_reader.catalog.indexed_plan(
                &object_key,
                planning_reader.plan_budget_bytes,
                planning_reader.max_range_bytes,
            ),
        )
        .await
        {
            Ok(Some(indexed)) => {
                super::observability::response_index_event("hit");
                let mut plan = indexed.plan;
                if observe_hot {
                    if let Some(cache) = planning_hot.clone() {
                        plan = tokio::task::spawn_blocking(move || {
                            observe_indexed(&plan, &cache);
                            plan
                        })
                        .await?;
                    }
                }
                return Ok::<_, anyhow::Error>(Some((plan, permit, Some(indexed.guard))));
            }
            Ok(None) => super::observability::response_index_event("miss"),
            Err(error) => {
                super::observability::response_index_event("unavailable");
                tracing::warn!(%error, "response index unavailable; rebuilding");
            }
        }
        let resolved = match crate::shared::telemetry::operation(
            "Storage: resolve archive catalog",
            vec![],
            planning_reader
                .catalog
                .archive_for_response(&object_key, pin_packs),
        )
        .await?
        {
            Some(archive) => archive,
            None => return Ok::<_, anyhow::Error>(None),
        };
        let super::catalog::ResolvedArchive {
            manifest,
            manifest_sha256,
            chunks,
            pack_guard,
        } = resolved;
        let max_range_bytes = planning_reader.max_range_bytes;
        let plan_budget_bytes = planning_reader.plan_budget_bytes;
        let (result, permit) = tokio::task::spawn_blocking(move || {
            let result = plan::build(&manifest, &chunks, max_range_bytes, plan_budget_bytes);
            if result.is_ok() && observe_hot {
                if let Some(cache) = planning_hot {
                    for chunk in chunks.values() {
                        cache.observe(super::hot_pack::SourceRange {
                            object_key: chunk.location.pack_key.clone(),
                            offset: chunk.location.offset,
                            length: u64::from(chunk.location.stored_size),
                        });
                    }
                }
            }
            (result, permit)
        })
        .await?;
        let plan = result?;
        if let Ok(index_guard) = planning_reader.index_builds.clone().try_acquire_owned() {
            let index_plan = plan.clone();
            let index_reader = planning_reader.clone();
            let index_key = object_key.clone();
            drop(crate::shared::telemetry::spawn_with_context(
                &index_tasks,
                async move {
                    let result = tokio::task::spawn_blocking(move || {
                        super::plan_index::encode(&index_plan, plan_budget_bytes, max_range_bytes)
                    })
                    .await;
                    match result {
                        Ok(Ok(encoded)) => {
                            let bytes = encoded.len() as u64;
                            match index_reader
                                .catalog
                                .store_index(
                                    &index_key,
                                    manifest_sha256,
                                    max_range_bytes,
                                    encoded,
                                    index_reader.index_max_total_bytes,
                                )
                                .await
                            {
                                Ok(super::plan_index::StoreOutcome::Stored) => {
                                    super::observability::response_index_built(bytes)
                                }
                                Ok(super::plan_index::StoreOutcome::Superseded) => {
                                    super::observability::response_index_event("superseded")
                                }
                                Ok(super::plan_index::StoreOutcome::BudgetFull) => {
                                    super::observability::response_index_event("budget_full")
                                }
                                Err(error) => {
                                    super::observability::response_index_event("build_failed");
                                    tracing::warn!(%error, "could not save response index");
                                }
                            }
                        }
                        Ok(Err(error)) => {
                            super::observability::response_index_event("build_failed");
                            tracing::warn!(%error, "could not encode response index");
                        }
                        Err(error) => {
                            super::observability::response_index_event("build_failed");
                            tracing::warn!(%error, "response index encoder failed");
                        }
                    }
                    drop(index_guard);
                },
            ));
        } else {
            super::observability::response_index_event("build_busy");
        }
        Ok(Some((plan, permit, pack_guard)))
    };
    let (plan, permit, pack_guard) =
        match crate::shared::telemetry::spawn_with_context(&state.archive_tasks, prepare).await {
            Ok(Ok(Some(value))) => value,
            Ok(Ok(None)) => return error(StatusCode::NOT_FOUND, "File not found"),
            Ok(Err(err)) => {
                tracing::error!(error = %err, "archive preparation failed");
                return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
            }
            Err(err) => {
                tracing::error!(error = %err, "archive preparation task failed");
                return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
            }
        };
    let tag = etag(&plan);
    let total = plan.compressed_bytes;
    let mut selected = None;
    if method == Method::GET
        && headers
            .get(header::IF_RANGE)
            .is_none_or(|value| value.as_bytes() == tag.as_bytes())
    {
        if let Some(value) = headers.get(header::RANGE) {
            selected = value
                .to_str()
                .ok()
                .and_then(|value| byte_range(value, total));
            if selected.is_none() {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                    .body(Body::empty())
                    .unwrap_or_else(|_| {
                        error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid response")
                    });
            }
        }
    }
    let disposition = archive_disposition(query.filename.as_deref());
    let mut response = Response::builder()
        .status(if selected.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::CONTENT_TYPE, "application/zstd")
        .header(header::CONTENT_DISPOSITION, disposition)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "private, no-store")
        .header(header::ETAG, tag)
        .header("X-Unpacked-Bytes", plan.unpacked_bytes.to_string());
    let plan = if let Some((start, end)) = selected {
        response = response.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{}/{total}", end - 1),
        );
        match plan.slice(start, end) {
            Ok(plan) => plan,
            Err(_) => return error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid range"),
        }
    } else {
        plan
    };
    response = response.header(header::CONTENT_LENGTH, plan.compressed_bytes.to_string());
    let body = if method == Method::HEAD {
        drop(pack_guard);
        Body::empty()
    } else {
        let hot = match hot_cache {
            Some(cache) => Some(cache.read_context().await),
            None => None,
        };
        let body = super::lookahead::body(
            plan,
            reader.store.clone(),
            hot,
            Some(permit),
            reader.integrity.clone(),
            reader.lookahead.clone(),
        );
        Body::from_stream(body.into_data_stream().map(move |result| {
            let _keep_guard = &pack_guard;
            result
        }))
    };
    response
        .body(body)
        .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid response"))
}
