//! Authorized direct delivery of immutable whole-file objects.

use std::io;
use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures_util::{stream, StreamExt};
use object_store::{path::Path, ObjectStoreExt};

use crate::distributor::dedup::{
    hot_events::Event,
    hot_pack::{self, ReadResult, SourceRange},
};
use crate::distributor::{
    dedup::reader::Reader,
    requests::{DownloadPath, DownloadQuery},
};
use crate::shared::{
    access_client::{self, ResourceOwner},
    runtime::AppState,
};

fn error(status: StatusCode, message: &'static str) -> Response {
    (status, message).into_response()
}

/// Validate a logical key and identify the visibility check required for it.
/// Games and account avatars follow Manager's existing public model.
pub(super) fn classify(
    storage_type: &str,
    path: &str,
) -> Option<(String, Option<(ResourceOwner, u64)>)> {
    if path.is_empty()
        || path.len() > 500
        || path.contains('\\')
        || path.contains('\0')
        || path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return None;
    }
    let owner = match storage_type {
        "resource" => {
            let mut parts = path.split('/');
            let kind = parts.next()?;
            let id = parts.next()?.parse::<u64>().ok()?;
            parts.next()?;
            match kind {
                "mods" => Some((ResourceOwner::Mod, id)),
                "modpacks" => Some((ResourceOwner::Modpack, id)),
                "games" => None,
                _ => return None,
            }
        }
        "avatar" => {
            let (id, ext) = path.split_once('.')?;
            if id.parse::<u64>().is_err() || ext.is_empty() || ext.contains('/') {
                return None;
            }
            None
        }
        _ => return None,
    };
    Some((format!("{storage_type}/{path}"), owner))
}

pub(super) async fn download(
    state: Arc<AppState>,
    reader: Arc<Reader>,
    method: Method,
    headers: HeaderMap,
    path: DownloadPath,
    _query: DownloadQuery,
) -> Response {
    let Some((key, owner)) = classify(&path.storage_type, &path.path) else {
        return error(StatusCode::NOT_FOUND, "File not found");
    };
    if let Some((owner, owner_id)) = owner {
        match access_client::resolve_resource_visibility(
            &headers,
            owner_id,
            owner,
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
    let object = match crate::shared::telemetry::operation(
        "Storage: resolve resource catalog",
        vec![],
        reader.catalog.whole(&key),
    )
    .await
    {
        Ok(Some(object)) => object,
        Ok(None) => return error(StatusCode::NOT_FOUND, "File not found"),
        Err(err) => {
            tracing::error!(error = %err, "whole-file catalog read failed");
            return error(StatusCode::SERVICE_UNAVAILABLE, "File unavailable");
        }
    };
    if method == Method::HEAD {
        let metadata = match crate::shared::telemetry::operation(
            "Storage: check resource in S3",
            vec![],
            reader.store.head(&Path::from(object.key)),
        )
        .await
        {
            Ok(metadata) if metadata.size == object.size => metadata,
            Ok(_) | Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "File unavailable"),
        };
        let mut response = Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                object
                    .content_type
                    .as_deref()
                    .unwrap_or("application/octet-stream"),
            )
            .header(header::CONTENT_LENGTH, object.size.to_string())
            .header(header::CACHE_CONTROL, "private, no-store")
            .header(header::ACCEPT_RANGES, "bytes");
        if let Some(etag) = metadata.e_tag {
            response = response.header(header::ETAG, etag);
        }
        return response
            .body(Body::empty())
            .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid response"));
    }
    // Hot resources are local to the Distributor, so return the bytes rather
    // than redirecting a client to a private S3 endpoint. Conditional and
    // range requests keep using the authoritative S3's HTTP implementation.
    if method == Method::GET
        && !headers.contains_key(header::RANGE)
        && !headers.contains_key(header::IF_NONE_MATCH)
        && !headers.contains_key(header::IF_MODIFIED_SINCE)
        && !headers.contains_key(header::IF_MATCH)
        && !headers.contains_key(header::IF_UNMODIFIED_SINCE)
    {
        if let Some(handle) = &reader.hot {
            if let Some(cache) = handle.current().await {
                let source = SourceRange {
                    object_key: object.key.clone(),
                    offset: 0,
                    length: object.size,
                };
                cache.observe_direct(source.clone());
                let context = cache.read_context().await;
                if let Some(hit) = context.index.get(&source) {
                    if hit.entry.sha256 != object.sha256 {
                        if let Some(events) = &context.events {
                            if events.try_send(Event::Invalid(hit.pack_id)).is_err() {
                                super::observability::dropped("invalid");
                            }
                        }
                    } else if let Ok(permit) = reader.requests.clone().try_acquire_owned() {
                        let started = std::time::Instant::now();
                        match tokio::time::timeout(
                            context.timeout,
                            hot_pack::read_checked(
                                context.store.as_ref(),
                                &hit.pack_key,
                                &hit.entry,
                            ),
                        )
                        .await
                        {
                            Ok(ReadResult::Hit(bytes)) => {
                                super::observability::read(
                                    "resource",
                                    "hot",
                                    "success",
                                    bytes.len() as u64,
                                    started.elapsed(),
                                );
                                if let Some(events) = &context.events {
                                    if events.try_send(Event::Hit(hit.pack_id)).is_err() {
                                        super::observability::dropped("hit");
                                    }
                                }
                                super::observability::delivery("hot");
                                let body = stream::once(
                                    async move { Ok::<Bytes, io::Error>(bytes) },
                                )
                                .map(move |value| {
                                    let _keep = &permit;
                                    value
                                });
                                return Response::builder()
                                    .status(StatusCode::OK)
                                    .header(
                                        header::CONTENT_TYPE,
                                        object
                                            .content_type
                                            .as_deref()
                                            .unwrap_or("application/octet-stream"),
                                    )
                                    .header(header::CONTENT_LENGTH, object.size.to_string())
                                    .header(header::CACHE_CONTROL, "private, no-store")
                                    .header(header::ACCEPT_RANGES, "bytes")
                                    .body(Body::from_stream(body))
                                    .unwrap_or_else(|_| {
                                        error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid response")
                                    });
                            }
                            Ok(ReadResult::Invalid) => {
                                super::observability::read(
                                    "resource",
                                    "hot",
                                    "invalid",
                                    0,
                                    started.elapsed(),
                                );
                                if let Some(events) = &context.events {
                                    if events.try_send(Event::Invalid(hit.pack_id)).is_err() {
                                        super::observability::dropped("invalid");
                                    }
                                }
                            }
                            Ok(ReadResult::Unavailable) | Err(_) => {
                                super::observability::read(
                                    "resource",
                                    "hot",
                                    "error",
                                    0,
                                    started.elapsed(),
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    let Some(signer) = &reader.signed else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "File unavailable");
    };
    let url = match signer.get(&object.key).await {
        Ok(url) => url,
        Err(_) => {
            tracing::error!("whole-file URL signing failed");
            return error(StatusCode::SERVICE_UNAVAILABLE, "File unavailable");
        }
    };
    super::observability::delivery("redirect_s3");
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(header::LOCATION, url)
        .header(header::CACHE_CONTROL, "private, no-store")
        .header(header::REFERRER_POLICY, "no-referrer")
        .body(Body::empty())
        .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Invalid response"))
}
