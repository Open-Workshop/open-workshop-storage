//! HTTP metadata and manifest lifetime for sparse archive streaming.

use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, HeaderMap, Method, StatusCode},
    response::Response,
};
use sha2::{Digest, Sha256};
use tokio::sync::OwnedSemaphorePermit;

use super::{
    catalog::{MAX_CHUNK_OCCURRENCES, MAX_MANIFEST_BYTES},
    http::{archive_disposition, byte_range, error},
    manifest_lease::ManifestLease,
    reader::Reader,
};
use crate::shared::{
    dedup_format::decode_archive_manifest,
    dedup_layout_store,
    manifest_readers::{self, Acquisition},
};

pub async fn download(
    reader: Arc<Reader>,
    object_key: String,
    filename: Option<String>,
    method: Method,
    headers: HeaderMap,
    permit: OwnedSemaphorePermit,
) -> Response {
    let pool = reader.catalog.pool().clone();
    let acquired = match crate::shared::telemetry::operation(
        "Storage: acquire manifest reader",
        vec![],
        manifest_readers::acquire(&pool, &object_key, reader.lease_ttl, MAX_MANIFEST_BYTES),
    )
    .await
    {
        Ok(Acquisition::Active(read)) => read,
        Ok(Acquisition::Missing | Acquisition::Retiring) => {
            return error(StatusCode::NOT_FOUND, "File not found")
        }
        Err(cause) => {
            tracing::error!(%cause, "manifest reader acquisition failed");
            return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
        }
    };
    let guard = match ManifestLease::start(
        pool.clone(),
        acquired.lease,
        reader.lease_ttl,
        reader.lease_heartbeat,
        reader.lease_idle,
    ) {
        Ok(guard) => guard,
        Err(cause) => {
            tracing::error!(%cause, "manifest lease failed");
            return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
        }
    };
    let loaded = guard
        .while_valid(crate::shared::telemetry::operation(
            "Storage: load sparse archive layout",
            vec![],
            dedup_layout_store::load(
                &pool,
                &object_key,
                reader.layout_max_bytes,
                reader.layout_max_checkpoints,
                reader.planning_slots.clone(),
            ),
        ))
        .await;
    let stored = match loaded {
        Ok(Ok(Some(layout))) => layout,
        Ok(Ok(None)) => {
            tracing::warn!("archive sparse metadata not ready");
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Archive metadata not ready",
            );
        }
        Ok(Err(cause)) | Err(cause) => {
            tracing::error!(%cause, "archive sparse metadata unavailable");
            return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
        }
    };
    if u64::from(stored.layout.max_chunk_bytes) > reader.max_range_bytes {
        tracing::error!("archive chunk exceeds the configured read range");
        return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
    }
    let slot = match guard
        .while_valid(reader.planning_slots.clone().acquire_owned())
        .await
    {
        Ok(Ok(slot)) => slot,
        _ => return error(StatusCode::SERVICE_UNAVAILABLE, "Archive reader busy"),
    };
    let blob = acquired.manifest;
    let expected_hash = stored.manifest_sha256;
    let expected_logical = acquired.logical_bytes;
    let expected_unpacked = stored.layout.unpacked;
    let needs_body = method != Method::HEAD;
    let decode = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let hash: [u8; 32] = Sha256::digest(&blob).into();
        anyhow::ensure!(
            hash == expected_hash,
            "archive manifest does not match sparse metadata"
        );
        if !needs_body {
            return Ok::<_, anyhow::Error>(None);
        }
        let manifest = decode_archive_manifest(&blob, MAX_MANIFEST_BYTES)?;
        let (unpacked, occurrences) =
            manifest
                .files
                .iter()
                .try_fold((0u64, 0usize), |(sum, count), file| {
                    let sum = sum
                        .checked_add(file.content.plain_size)
                        .ok_or_else(|| anyhow::anyhow!("logical length overflow"))?;
                    let count = count
                        .checked_add(file.content.chunks.len())
                        .ok_or_else(|| anyhow::anyhow!("chunk count overflow"))?;
                    Ok::<_, anyhow::Error>((sum, count))
                })?;
        anyhow::ensure!(
            occurrences <= MAX_CHUNK_OCCURRENCES && unpacked == expected_unpacked,
            "archive metadata disagrees with layout"
        );
        let logical = manifest.symlinks.iter().try_fold(unpacked, |sum, link| {
            sum.checked_add(link.target.len() as u64)
                .ok_or_else(|| anyhow::anyhow!("logical length overflow"))
        })?;
        anyhow::ensure!(
            logical == expected_logical,
            "archive size disagrees with catalog"
        );
        let directories = Arc::new(crate::shared::dedup_response_layout::DirectoryIndex::new(
            &manifest,
        ));
        Ok(Some((manifest, directories)))
    });
    let manifest = match guard.while_valid(decode).await {
        Ok(Ok(Ok(manifest))) => manifest,
        Ok(Ok(Err(cause))) => {
            tracing::error!(%cause, "archive manifest invalid");
            return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
        }
        Ok(Err(cause)) => {
            tracing::error!(%cause, "archive decoder failed");
            return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
        }
        Err(cause) => {
            tracing::error!(%cause, "archive reader lease lost");
            return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
        }
    };
    let total = stored.layout.total;
    let tag = format!(
        "\"ow-{}-{}-{}\"",
        stored.representation_id,
        crate::shared::dedup_response_layout::FORMAT_REVISION,
        crate::shared::dedup_response_layout::zstd_version()
    );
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
    let (start, end) = selected.unwrap_or((0, total));
    let mut response = Response::builder()
        .status(if selected.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::CONTENT_TYPE, "application/zstd")
        .header(
            header::CONTENT_DISPOSITION,
            archive_disposition(filename.as_deref()),
        )
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "private, no-store")
        .header(header::ETAG, tag)
        .header("X-Unpacked-Bytes", stored.layout.unpacked.to_string())
        .header(header::CONTENT_LENGTH, (end - start).to_string());
    if selected.is_some() {
        response = response.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{}/{total}", end - 1),
        );
    }
    let body = if method == Method::HEAD {
        drop(guard);
        Body::empty()
    } else {
        let Some((manifest, directories)) = manifest else {
            return error(StatusCode::INTERNAL_SERVER_ERROR, "Archive unavailable");
        };
        let checkpoint = match stored.layout.checkpoint_for(start) {
            Ok(value) => value,
            Err(cause) => {
                tracing::error!(%cause, "invalid archive checkpoint");
                return error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable");
            }
        };
        let hot_cache = match &reader.hot {
            Some(handle) => handle.current().await,
            None => None,
        };
        let hot = match &hot_cache {
            Some(cache) => Some(cache.read_context().await),
            None => None,
        };
        let observe = if headers.contains_key(header::RANGE) {
            None
        } else {
            hot_cache
        };
        super::sparse_stream::body(super::sparse_stream::StreamRequest {
            reader,
            manifest,
            directories,
            lease: guard,
            hot,
            observe,
            permit,
            checkpoint,
            total,
            start,
            end,
        })
    };
    response
        .body(body)
        .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid response"))
}
