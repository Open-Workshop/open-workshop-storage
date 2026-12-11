//! Bounded, ordered streaming of compressed archive segments from S3.

use std::io;
use std::sync::Arc;

use axum::body::Body;
use bytes::{Bytes, BytesMut};
use futures_util::{stream, StreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt};
use opentelemetry::KeyValue;

use crate::distributor::dedup::hot_events::Event;
use crate::distributor::dedup::hot_pack::{self, Index, ReadResult};
use crate::distributor::dedup::plan::{ArchivePlan, Segment};

// A reader can buffer at most two ranges, each capped by the plan's range
// limit, plus the chunk currently handed to the HTTP server.
const PREFETCH_SEGMENTS: usize = 2;

#[derive(Clone)]
pub struct HotRead {
    pub store: Arc<dyn ObjectStore>,
    pub index: Arc<Index>,
    pub events: Option<tokio::sync::mpsc::Sender<Event>>,
    pub timeout: std::time::Duration,
}

type HotRange<'a> = (
    &'a dyn ObjectStore,
    &'a Index,
    Option<&'a tokio::sync::mpsc::Sender<Event>>,
    std::time::Duration,
);

async fn cold_range(
    store: &dyn ObjectStore,
    key: &str,
    start: u64,
    end: u64,
) -> Result<Bytes, io::Error> {
    let started = std::time::Instant::now();
    let result = store.get_range(&Path::from(key), start..end).await;
    let bytes = match result {
        Ok(bytes) => bytes,
        Err(error) => {
            super::observability::read("archive", "primary", "error", 0, started.elapsed());
            return Err(io::Error::other(format!(
                "S3 archive range read failed: {error}"
            )));
        }
    };
    if bytes.len() as u64 != end - start {
        super::observability::read("archive", "primary", "invalid", 0, started.elapsed());
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "S3 returned an incomplete archive range",
        ));
    }
    super::observability::read(
        "archive",
        "primary",
        "success",
        bytes.len() as u64,
        started.elapsed(),
    );
    Ok(bytes)
}

async fn read_range(
    store: &dyn ObjectStore,
    hot: Option<HotRange<'_>>,
    key: &str,
    start: u64,
    length: u64,
) -> Result<Bytes, io::Error> {
    let end = start
        .checked_add(length)
        .ok_or_else(|| io::Error::other("S3 range overflow"))?;
    if let Some((hot_store, index, events, timeout)) = hot {
        if let Some(entries) = index.by_object.get(key) {
            let mut result = BytesMut::new();
            let mut cursor = start;
            for (&offset, hit) in entries.range(start..end).take(index.max_hits_per_range) {
                let Some(hit_end) = offset.checked_add(hit.entry.length) else {
                    continue;
                };
                if offset < cursor || hit_end > end {
                    continue;
                }
                let started = std::time::Instant::now();
                let bytes = match tokio::time::timeout(
                    timeout,
                    hot_pack::read_checked(hot_store, &hit.pack_key, &hit.entry),
                )
                .await
                {
                    Ok(ReadResult::Hit(bytes)) => {
                        super::observability::read(
                            "archive",
                            "hot",
                            "success",
                            bytes.len() as u64,
                            started.elapsed(),
                        );
                        if let Some(events) = events {
                            if events.try_send(Event::Hit(hit.pack_id)).is_err() {
                                super::observability::dropped("hit");
                            }
                        }
                        bytes
                    }
                    Ok(ReadResult::Invalid) => {
                        super::observability::read(
                            "archive",
                            "hot",
                            "invalid",
                            0,
                            started.elapsed(),
                        );
                        if let Some(events) = events {
                            if events.try_send(Event::Invalid(hit.pack_id)).is_err() {
                                super::observability::dropped("invalid");
                            }
                        }
                        continue;
                    }
                    // A store-wide failure should cost at most one timeout per
                    // cold range, not one timeout for each cached chunk.
                    Ok(ReadResult::Unavailable) | Err(_) => {
                        super::observability::read("archive", "hot", "error", 0, started.elapsed());
                        break;
                    }
                };
                if cursor < offset {
                    result.extend_from_slice(&cold_range(store, key, cursor, offset).await?);
                }
                result.extend_from_slice(&bytes);
                cursor = hit_end;
            }
            if cursor != start {
                if cursor < end {
                    result.extend_from_slice(&cold_range(store, key, cursor, end).await?);
                }
                return Ok(result.freeze());
            }
        }
    }
    cold_range(store, key, start, end).await
}

pub fn body(plan: ArchivePlan, store: Arc<dyn ObjectStore>) -> Body {
    body_with_permit(plan, store, None)
}

/// The optional permit and all outstanding reads are dropped with the body.
/// Buffered futures complete in parallel but yield bytes in manifest order.
pub fn body_with_permit(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Body {
    body_with_hot_cache(plan, store, None, permit)
}

/// Resolve optional cache hits after response ETag and byte range selection.
/// A bad or unavailable cached range falls back to the authoritative store.
pub fn body_with_hot_cache(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    hot: Option<(Arc<dyn ObjectStore>, Arc<Index>, std::time::Duration)>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Body {
    let hot = hot.map(|(store, index, timeout)| HotRead {
        store,
        index,
        events: None,
        timeout,
    });
    body_with_hot_context(plan, store, hot, permit)
}

pub fn body_with_hot_context(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    hot: Option<HotRead>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Body {
    let source = stream::iter(plan.segments)
        .map(move |segment| {
            let store = store.clone();
            let hot = hot.clone();
            async move {
                let bytes = match segment {
                    Segment::Inline(bytes) => bytes,
                    Segment::Range { key, start, length } => {
                        crate::shared::telemetry::operation(
                            "Storage: read archive range",
                            vec![KeyValue::new(
                                "ow.storage.read.range_bytes",
                                i64::try_from(length).unwrap_or(i64::MAX),
                            )],
                            read_range(
                                store.as_ref(),
                                hot.as_ref().map(|h| {
                                    (
                                        h.store.as_ref(),
                                        h.index.as_ref(),
                                        h.events.as_ref(),
                                        h.timeout,
                                    )
                                }),
                                &key,
                                start,
                                length,
                            ),
                        )
                        .await?
                    }
                };
                Ok::<_, io::Error>(bytes)
            }
        })
        .buffered(PREFETCH_SEGMENTS)
        .map(move |result| {
            let _keep_permit = &permit;
            result
        });
    Body::from_stream(source)
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_stream_hot.rs"]
mod tests;
