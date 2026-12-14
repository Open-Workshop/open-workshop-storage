//! Bounded, ordered streaming of compressed archive segments from S3.

use std::io;
use std::sync::Arc;

use axum::body::Body;
use bytes::{Bytes, BytesMut};
use futures_util::{stream, StreamExt};
use object_store::{path::Path, GetOptions, GetRange, ObjectStore, ObjectStoreExt};
use opentelemetry::KeyValue;

use crate::distributor::dedup::hot_events::Event;
use crate::distributor::dedup::hot_pack::Index;
use crate::distributor::dedup::plan::{ArchivePlan, Segment};

// Two range futures may run at once. Each can hold its assembled result, one
// hot read no larger than that range, and validity flags bounded by the
// configured number of index hits, in addition to the chunk sent to HTTP.
const PREFETCH_SEGMENTS: usize = 2;

#[derive(Clone)]
pub struct HotRead {
    pub store: Arc<dyn ObjectStore>,
    pub index: Arc<Index>,
    pub events: Option<tokio::sync::mpsc::Sender<Event>>,
    pub timeout: std::time::Duration,
    pub prefetch: Option<Arc<super::prefetch_cache::PrefetchCache>>,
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
    progress: Option<&super::shared_ranges::Progress>,
) -> Result<Option<Bytes>, io::Error> {
    let started = std::time::Instant::now();
    let result = async {
        let response = store
            .get_opts(
                &Path::from(key),
                GetOptions {
                    range: Some(GetRange::Bounded(start..end)),
                    ..Default::default()
                },
            )
            .await?;
        let mut body = response.into_stream();
        // A shared read already owns the range's streaming buffer. Building a
        // second whole-range buffer here doubles its memory and copy traffic.
        let mut output = progress.is_none().then(BytesMut::new);
        let mut received = 0u64;
        while let Some(part) = body.next().await {
            let part = part?;
            received = received.checked_add(part.len() as u64).ok_or_else(|| {
                object_store::Error::Generic {
                    store: "stream",
                    source: Box::new(io::Error::other("S3 range length overflow")),
                }
            })?;
            if received > end - start {
                return Err(object_store::Error::Generic {
                    store: "stream",
                    source: Box::new(io::Error::other("S3 range exceeded expected length")),
                });
            }
            if let Some(progress) = progress {
                progress
                    .append(&part)
                    .map_err(|e| object_store::Error::Generic {
                        store: "stream",
                        source: Box::new(e),
                    })?;
            }
            if let Some(output) = &mut output {
                output.extend_from_slice(&part);
            }
        }
        Ok::<(Option<Bytes>, u64), object_store::Error>((output.map(BytesMut::freeze), received))
    }
    .await;
    let (bytes, received) = match result {
        Ok(bytes) => bytes,
        Err(error) => {
            super::observability::read("archive", "primary", "error", 0, started.elapsed());
            return Err(io::Error::other(format!(
                "S3 archive range read failed: {error}"
            )));
        }
    };
    if received != end - start {
        super::observability::read("archive", "primary", "invalid", 0, started.elapsed());
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "S3 returned an incomplete archive range",
        ));
    }
    super::observability::read("archive", "primary", "success", received, started.elapsed());
    Ok(bytes)
}

pub(super) async fn read_range(
    store: &dyn ObjectStore,
    hot: Option<HotRange<'_>>,
    key: &str,
    start: u64,
    length: u64,
) -> Result<Bytes, io::Error> {
    read_range_progress(store, hot, key, start, length, None).await
}

pub(super) async fn read_range_progress(
    store: &dyn ObjectStore,
    hot: Option<HotRange<'_>>,
    key: &str,
    start: u64,
    length: u64,
    progress: Option<&super::shared_ranges::Progress>,
) -> Result<Bytes, io::Error> {
    let end = start
        .checked_add(length)
        .ok_or_else(|| io::Error::other("S3 range overflow"))?;
    if let Some((hot_store, index, events, timeout)) = hot {
        if let Some(entries) = index.by_object.get(key) {
            let mut result = progress.is_none().then(BytesMut::new);
            let mut cursor = start;
            let mut candidates = entries
                .range(start..end)
                .take(index.max_hits_per_range)
                .peekable();
            while let Some((&offset, hit)) = candidates.next() {
                let Some(hit_end) = offset.checked_add(hit.entry.length) else {
                    continue;
                };
                if offset < cursor || hit_end > end {
                    continue;
                }
                let Some(mut pack_end) = hit.entry.offset.checked_add(hit.entry.length) else {
                    continue;
                };
                let mut group_end = hit_end;
                let mut group_count = 1;
                // Merge only exact neighbours in both the source and hot pack.
                // This reads no extra bytes and never exceeds the source range.
                while let Some((&next_offset, next)) = candidates.peek().copied() {
                    if next_offset != group_end
                        || next.pack_id != hit.pack_id
                        || next.pack_key != hit.pack_key
                        || next.entry.offset != pack_end
                    {
                        break;
                    }
                    let Some(next_end) = next_offset.checked_add(next.entry.length) else {
                        break;
                    };
                    let Some(next_pack_end) = next.entry.offset.checked_add(next.entry.length)
                    else {
                        break;
                    };
                    if next_end > end {
                        break;
                    }
                    group_end = next_end;
                    pack_end = next_pack_end;
                    group_count += 1;
                    candidates.next();
                }
                let started = std::time::Instant::now();
                let bytes = match tokio::time::timeout(
                    timeout,
                    hot_store.get_range(&hit.pack_key, hit.entry.offset..pack_end),
                )
                .await
                {
                    Ok(Ok(bytes)) if bytes.len() as u64 == pack_end - hit.entry.offset => bytes,
                    Ok(Ok(bytes)) => {
                        super::observability::read(
                            "archive",
                            "hot",
                            "invalid",
                            bytes.len() as u64,
                            started.elapsed(),
                        );
                        for (_, invalid) in entries.range(offset..).take(group_count) {
                            if let Some(events) = events {
                                if events.try_send(Event::Invalid(invalid.pack_id)).is_err() {
                                    super::observability::dropped("invalid");
                                }
                            }
                        }
                        continue;
                    }
                    Ok(Err(object_store::Error::NotFound { .. })) => {
                        super::observability::read(
                            "archive",
                            "hot",
                            "invalid",
                            0,
                            started.elapsed(),
                        );
                        for (_, invalid) in entries.range(offset..).take(group_count) {
                            if let Some(events) = events {
                                if events.try_send(Event::Invalid(invalid.pack_id)).is_err() {
                                    super::observability::dropped("invalid");
                                }
                            }
                        }
                        continue;
                    }
                    // A store-wide failure should cost at most one timeout per
                    // cold range, not one timeout for each cached chunk.
                    Ok(Err(_)) | Err(_) => {
                        super::observability::read("archive", "hot", "error", 0, started.elapsed());
                        break;
                    }
                };
                let validity: Vec<bool> = entries
                    .range(offset..)
                    .take(group_count)
                    .map(|(_, item)| {
                        let begin = (item.entry.offset - hit.entry.offset) as usize;
                        let finish = begin + item.entry.length as usize;
                        item.entry.matches(&bytes[begin..finish])
                    })
                    .collect();
                super::observability::read(
                    "archive",
                    "hot",
                    if validity.iter().all(|valid| *valid) {
                        "success"
                    } else {
                        "invalid"
                    },
                    bytes.len() as u64,
                    started.elapsed(),
                );
                for ((&source_offset, item), valid) in
                    entries.range(offset..).take(group_count).zip(validity)
                {
                    if !valid {
                        if let Some(events) = events {
                            if events.try_send(Event::Invalid(item.pack_id)).is_err() {
                                super::observability::dropped("invalid");
                            }
                        }
                        continue;
                    }
                    if let Some(events) = events {
                        if events.try_send(Event::Hit(item.pack_id)).is_err() {
                            super::observability::dropped("hit");
                        }
                    }
                    if cursor < source_offset {
                        let cold = cold_range(store, key, cursor, source_offset, progress).await?;
                        if let Some(result) = &mut result {
                            result
                                .extend_from_slice(&cold.ok_or_else(|| {
                                    io::Error::other("missing cold range buffer")
                                })?);
                        }
                    }
                    let begin = (item.entry.offset - hit.entry.offset) as usize;
                    let finish = begin + item.entry.length as usize;
                    if let Some(progress) = progress {
                        progress.append(&bytes[begin..finish])?;
                    }
                    if let Some(result) = &mut result {
                        result.extend_from_slice(&bytes[begin..finish]);
                    }
                    cursor = source_offset + item.entry.length;
                }
            }
            if cursor != start {
                if cursor < end {
                    let cold = cold_range(store, key, cursor, end, progress).await?;
                    if let Some(result) = &mut result {
                        result.extend_from_slice(
                            &cold.ok_or_else(|| io::Error::other("missing cold range buffer"))?,
                        );
                    }
                }
                return match progress {
                    Some(progress) => progress.seal(),
                    None => result
                        .map(BytesMut::freeze)
                        .ok_or_else(|| io::Error::other("missing archive buffer")),
                };
            }
        }
    }
    let bytes = cold_range(store, key, start, end, progress).await?;
    match progress {
        Some(progress) => progress.seal(),
        None => bytes.ok_or_else(|| io::Error::other("missing cold range buffer")),
    }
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
        prefetch: None,
    });
    body_with_hot_context(plan, store, hot, permit)
}

pub fn body_with_hot_context(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    hot: Option<HotRead>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Body {
    body_with_policy(plan, store, hot, permit, None)
}

/// A policy is mandatory for catalog-backed archive frames.
pub fn body_with_integrity(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    hot: Option<HotRead>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    integrity: Arc<super::integrity::IntegrityPolicy>,
) -> Body {
    body_with_policy(plan, store, hot, permit, Some(integrity))
}

fn body_with_policy(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    hot: Option<HotRead>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    integrity: Option<Arc<super::integrity::IntegrityPolicy>>,
) -> Body {
    let source = stream::iter(plan.segments)
        .map(move |segment| {
            let store = store.clone();
            let hot = hot.clone();
            let integrity = integrity.clone();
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
                    Segment::VerifiedRange { key, start, length, frames, output_start, output_end } => {
                        crate::shared::telemetry::operation(
                            "Storage: verify archive chunks",
                            vec![KeyValue::new("ow.storage.read.range_bytes", i64::try_from(length).unwrap_or(i64::MAX))],
                            async {
                                let bytes = read_range(
                                    store.as_ref(),
                                    hot.as_ref().map(|h| (h.store.as_ref(), h.index.as_ref(), h.events.as_ref(), h.timeout)),
                                    &key, start, length,
                                ).await?;
                                let policy = integrity.ok_or_else(|| io::Error::other("chunk verification policy is required"))?;
                                let result = super::integrity::verify(bytes, frames, policy).await.and_then(|bytes| {
                                    let first = usize::try_from(output_start).map_err(io::Error::other)?;
                                    let last = usize::try_from(output_end).map_err(io::Error::other)?;
                                    if first >= last || last > bytes.len() { return Err(io::Error::other("invalid verified range slice")); }
                                    Ok(bytes.slice(first..last))
                                });
                                if let Err(error) = &result {
                                    super::observability::chunk_integrity_failure();
                                    tracing::error!(pack_key=%key, range_start=start, range_bytes=length, %error, "archive chunk integrity verification failed");
                                }
                                result
                            },
                        ).await?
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
