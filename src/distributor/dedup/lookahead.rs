//! Bounded lookahead across archive segments without reading gaps in S3.
use std::{
    io,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use axum::body::Body;
use bytes::Bytes;
use futures_util::{
    future::{BoxFuture, FutureExt, Shared},
    stream, StreamExt,
};
use object_store::ObjectStore;
use opentelemetry::{trace::FutureExt as _, Context, KeyValue};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::Instrument;

use super::{
    integrity::{self, IntegrityPolicy},
    plan::{ArchivePlan, Segment},
    stream::{self as archive_stream, HotRead},
};

#[derive(Clone, Debug)]
pub struct Settings {
    chunks: usize,
    window_bytes: usize,
    concurrency: usize,
    max_range_bytes: u64,
    budget: Arc<Semaphore>,
    shared: Arc<super::shared_ranges::SharedRanges>,
}

impl Settings {
    pub fn shared_ranges(&self) -> Arc<super::shared_ranges::SharedRanges> {
        self.shared.clone()
    }

    /// Use the same bounded range cache for serving and background promotion.
    pub fn with_shared_ranges(mut self, shared: Arc<super::shared_ranges::SharedRanges>) -> Self {
        self.shared = shared;
        self
    }

    pub fn new(
        chunks: usize,
        window_bytes: usize,
        concurrency: usize,
        max_range_bytes: u64,
        total_bytes: usize,
        shared_bytes: u64,
        shared_idle: std::time::Duration,
    ) -> anyhow::Result<Self> {
        if !(1..=4096).contains(&chunks)
            || !(1..=16).contains(&concurrency)
            || max_range_bytes == 0
            || max_range_bytes > 16 * 1024 * 1024
            || shared_bytes < max_range_bytes
            || window_bytes > 64 * 1024 * 1024
            || (window_bytes as u64) < max_range_bytes
            || total_bytes < window_bytes
            || total_bytes > 1024 * 1024 * 1024
        {
            anyhow::bail!("invalid read-ahead limits");
        }
        let shared = super::shared_ranges::SharedRanges::new(shared_bytes, shared_idle)?;
        Ok(Self {
            chunks,
            window_bytes,
            concurrency,
            max_range_bytes,
            budget: Arc::new(Semaphore::new(total_bytes)),
            shared,
        })
    }
}

type SharedError = Arc<io::Error>;
type Lease = Shared<BoxFuture<'static, Result<Arc<OwnedSemaphorePermit>, SharedError>>>;
type GroupFuture = Shared<BoxFuture<'static, Result<Arc<BufferedRange>, SharedError>>>;
// Cancelling the response must also cancel speculative reads.
struct AbortRead(tokio::task::JoinHandle<Result<Arc<BufferedRange>, SharedError>>);

impl Drop for AbortRead {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type Output =
    BoxFuture<'static, Result<(Bytes, Option<(Arc<BufferedRange>, usize, usize)>), io::Error>>;

struct BufferedRange {
    flight: Arc<super::shared_ranges::Progress>,
    key: super::shared_ranges::Key,
    shared: Arc<super::shared_ranges::SharedRanges>,
    emitted: Mutex<Vec<(usize, usize)>>,
    failed: AtomicBool,
    promotion: Arc<Promotion>,
    _fetch: AbortReadTask,
    _lease: Arc<OwnedSemaphorePermit>,
}

struct AbortReadTask(Option<tokio::task::JoinHandle<()>>);
impl Drop for AbortReadTask {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

struct Promotion {
    key: super::shared_ranges::Key,
    events: Option<tokio::sync::mpsc::Sender<super::hot_events::Event>>,
    received: AtomicBool,
    consumed: AtomicBool,
    unused: AtomicU64,
    published: AtomicBool,
}
// Both the response and fetch task own this object. Only a successful fetch
// charges resident bytes, even if it completes after the response was dropped.
impl Drop for Promotion {
    fn drop(&mut self) {
        if *self.received.get_mut() {
            super::observability::lookahead_released(self.key.length, *self.unused.get_mut());
        }
    }
}
impl Promotion {
    fn publish_if_ready(&self) {
        if self.received.load(Ordering::Acquire)
            && self.consumed.load(Ordering::Acquire)
            && !self.published.swap(true, Ordering::AcqRel)
        {
            if let Some(events) = &self.events {
                let source = super::hot_pack::SourceRange {
                    object_key: self.key.object.clone(),
                    offset: self.key.start,
                    length: self.key.length,
                };
                if events
                    .try_send(super::hot_events::Event::Available(source))
                    .is_err()
                {
                    super::observability::dropped("available");
                }
            }
        }
    }
}

impl BufferedRange {
    fn record(&self, begin: usize, end: usize) {
        let mut ranges = self.emitted.lock().unwrap_or_else(|e| e.into_inner());
        super::observability::lookahead_served((end - begin) as u64, !ranges.is_empty());
        ranges.push((begin, end));
    }
}

impl Drop for BufferedRange {
    fn drop(&mut self) {
        let ranges = self.emitted.get_mut().unwrap_or_else(|e| e.into_inner());
        ranges.sort_unstable();
        let mut covered = 0usize;
        let mut end = 0usize;
        for &(start, stop) in ranges.iter() {
            if stop > end {
                covered += stop - start.max(end);
                end = stop;
            }
        }
        if covered as u64 == self.key.length && !self.failed.load(Ordering::Relaxed) {
            self.promotion.consumed.store(true, Ordering::Release);
            self.promotion.publish_if_ready();
            // All bytes were consumed: finish the bounded read and cache it.
            self._fetch.0.take();
        }
        self.promotion.unused.store(
            self.key.length.saturating_sub(covered as u64),
            Ordering::Relaxed,
        );
    }
}

fn weight(segment: &Segment) -> (usize, usize) {
    match segment {
        Segment::Inline(_) => (1, 0),
        Segment::Range { length, .. } => (1, usize::try_from(*length).unwrap_or(usize::MAX)),
        Segment::VerifiedRange { length, frames, .. } => (
            frames.len().max(1),
            usize::try_from(*length).unwrap_or(usize::MAX),
        ),
    }
}

struct Windows {
    segments: std::iter::Peekable<std::vec::IntoIter<Segment>>,
    chunks: usize,
    bytes: usize,
}

impl Iterator for Windows {
    type Item = Vec<Segment>;
    fn next(&mut self) -> Option<Self::Item> {
        let mut result = Vec::new();
        let (mut chunks, mut bytes) = (0usize, 0usize);
        while let Some(segment) = self.segments.peek() {
            let (n, size) = weight(segment);
            if !result.is_empty()
                && (chunks.saturating_add(n) > self.chunks
                    || bytes.saturating_add(size) > self.bytes)
            {
                break;
            }
            let Some(segment) = self.segments.next() else {
                break;
            };
            result.push(segment);
            chunks = chunks.saturating_add(n);
            bytes = bytes.saturating_add(size);
        }
        (!result.is_empty()).then_some(result)
    }
}

#[derive(Debug)]
struct Group {
    key: String,
    start: u64,
    end: u64,
}

fn range(segment: &Segment) -> Option<(&str, u64, u64)> {
    match segment {
        Segment::Inline(_) => None,
        Segment::Range { key, start, length }
        | Segment::VerifiedRange {
            key, start, length, ..
        } => Some((key, *start, *length)),
    }
}

struct Grouping {
    groups: Vec<Group>,
    assignments: Vec<Option<(usize, u64)>>,
    budget: usize,
}

fn group_segments(segments: &[Segment], max_range_bytes: u64) -> Result<Grouping, io::Error> {
    let mut order: Vec<_> = segments
        .iter()
        .enumerate()
        .filter_map(|(i, s)| range(s).map(|(key, start, len)| (i, key.to_owned(), start, len)))
        .collect();
    order.sort_unstable_by(|a, b| (&a.1, a.2, a.3).cmp(&(&b.1, b.2, b.3)));
    let mut groups: Vec<Group> = Vec::new();
    let mut assignments = vec![None; segments.len()];
    let mut budget = 0usize;
    for (index, key, start, len) in order {
        let end = start
            .checked_add(len)
            .ok_or_else(|| io::Error::other("archive read range overflow"))?;
        if len == 0 || len > max_range_bytes {
            return Err(io::Error::other("invalid archive read range"));
        }
        budget = budget
            .checked_add(usize::try_from(len).map_err(io::Error::other)?)
            .ok_or_else(|| io::Error::other("lookahead budget overflow"))?;
        let merge = groups.last().is_some_and(|g| {
            g.key == key && start <= g.end && end.max(g.end) - g.start <= max_range_bytes
        });
        if !merge {
            groups.push(Group { key, start, end });
        }
        let group_index = groups.len() - 1;
        let Some(group) = groups.last_mut() else {
            return Err(io::Error::other("missing read group"));
        };
        group.end = group.end.max(end);
        assignments[index] = Some((group_index, start - group.start));
    }
    Ok(Grouping {
        groups,
        assignments,
        budget,
    })
}

/// Select the same exact S3 ranges used by the foreground reader, in the
/// order in which the archive will need them. No intervening bytes are read.
pub(super) fn prefetch_ranges(
    plan: &ArchivePlan,
    settings: &Settings,
    max_bytes: u64,
) -> Result<Vec<super::shared_ranges::Key>, io::Error> {
    let windows = Windows {
        segments: plan.segments.clone().into_iter().peekable(),
        chunks: settings.chunks,
        bytes: settings.window_bytes,
    };
    let mut result = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut total = 0u64;
    for window in windows {
        let Grouping {
            groups,
            assignments,
            ..
        } = group_segments(&window, settings.max_range_bytes)?;
        for (index, _) in assignments.into_iter().flatten() {
            let group = &groups[index];
            let key = super::shared_ranges::Key {
                object: group.key.clone(),
                start: group.start,
                length: group.end - group.start,
            };
            if !seen.insert(key.clone()) {
                continue;
            }
            let Some(next) = total.checked_add(key.length) else {
                return Err(io::Error::other("prefetch size overflow"));
            };
            if next > max_bytes {
                return Ok(result);
            }
            total = next;
            result.push(key);
        }
    }
    Ok(result)
}

fn make_window(
    segments: Vec<Segment>,
    settings: &Settings,
    store: Arc<dyn ObjectStore>,
    hot: Option<HotRead>,
    policy: Arc<IntegrityPolicy>,
    reads: Arc<Semaphore>,
) -> Result<Vec<Output>, io::Error> {
    let Grouping {
        groups,
        assignments,
        budget,
    } = group_segments(&segments, settings.max_range_bytes)?;
    let amount = u32::try_from(budget).map_err(io::Error::other)?;
    let semaphore = settings.budget.clone();
    let lease: Lease = async move {
        semaphore
            .acquire_many_owned(amount)
            .await
            .map(Arc::new)
            .map_err(|e| Arc::new(io::Error::other(e)))
    }
    .boxed()
    .shared();
    // Schedule in archive order rather than physical pack order. The semaphore
    // limits S3 reads, not logical chunks waiting for the same read.
    let mut pending: Vec<_> = groups.into_iter().map(Some).collect();
    let mut groups: Vec<Option<GroupFuture>> = vec![None; pending.len()];
    for (index, _) in assignments.iter().flatten() {
        let Some(group) = pending[*index].take() else {
            continue;
        };
        let (store, hot, lease, reads, shared) = (
            store.clone(),
            hot.clone(),
            lease.clone(),
            reads.clone(),
            settings.shared.clone(),
        );
        let task = async move {
            // Never reserve a read slot while waiting for the memory budget:
            // the preceding window may still need that slot to release it.
            let budget_started = std::time::Instant::now();
            let guard = lease.await?;
            let budget_wait_ms = budget_started.elapsed().as_secs_f64() * 1000.0;
            let slot_started = std::time::Instant::now();
            let _slot = reads
                .acquire_owned()
                .await
                .map_err(|e| Arc::new(io::Error::other(e)))?;
            let slot_wait_ms = slot_started.elapsed().as_secs_f64() * 1000.0;
            let length = group.end - group.start;
            let key = super::shared_ranges::Key {
                object: group.key.clone(),
                start: group.start,
                length,
            };
            let flight = shared.flight(&key).map_err(Arc::new)?;
            let fetch_flight = flight.clone();
            let fetch_key = key.clone();
            let get_key = key.clone();
            let fetch_shared = shared.clone();
            let fetch_hot = hot.clone();
            let fetch_guard = guard.clone();
            let promotion = Arc::new(Promotion {
                key: key.clone(),
                events: hot.as_ref().and_then(|context| context.events.clone()),
                received: AtomicBool::new(false),
                consumed: AtomicBool::new(false),
                unused: AtomicU64::new(0),
                published: AtomicBool::new(false),
            });
            let fetch_promotion = promotion.clone();
            let fetch = AbortReadTask(Some(tokio::spawn(
                async move {
                    let _guard = fetch_guard;
                    let _slot = _slot;
                    let read = |progress: Arc<super::shared_ranges::Progress>| async move {
                        if let Some(prefetch) = fetch_hot
                            .as_ref()
                            .and_then(|context| context.prefetch.as_ref())
                        {
                            if let Some(bytes) = prefetch.read(&fetch_key).await {
                                return Ok(bytes);
                            }
                        }
                        archive_stream::read_range_progress(
                            store.as_ref(),
                            fetch_hot.as_ref().map(|h| {
                                (
                                    h.store.as_ref(),
                                    h.index.as_ref(),
                                    h.events.as_ref(),
                                    h.timeout,
                                )
                            }),
                            &group.key,
                            group.start,
                            length,
                            Some(&progress),
                        )
                        .await
                    };
                    let result = crate::shared::telemetry::operation(
                        "Storage: read ahead archive range",
                        vec![
                            KeyValue::new(
                                "ow.storage.read.range_bytes",
                                i64::try_from(length).unwrap_or(i64::MAX),
                            ),
                            KeyValue::new("ow.storage.read.budget_wait_ms", budget_wait_ms),
                            KeyValue::new("ow.storage.read.slot_wait_ms", slot_wait_ms),
                        ],
                        fetch_shared.get_or_read(get_key, fetch_flight, read),
                    )
                    .await;
                    if let Ok((result, loaded)) = result {
                        super::observability::lookahead_fetched(result.len() as u64, loaded);
                        fetch_promotion.received.store(true, Ordering::Release);
                        fetch_promotion.publish_if_ready();
                    }
                }
                .with_context(Context::current())
                .instrument(tracing::Span::current()),
            )));
            Ok(Arc::new(BufferedRange {
                flight,
                key,
                shared,
                emitted: Mutex::new(Vec::new()),
                failed: AtomicBool::new(false),
                promotion,
                _fetch: fetch,
                _lease: guard,
            }))
        };
        let task = AbortRead(tokio::spawn(
            task.with_context(Context::current())
                .instrument(tracing::Span::current()),
        ));
        groups[*index] = Some(
            async move {
                let mut task = task;
                (&mut task.0)
                    .await
                    .map_err(|e| Arc::new(io::Error::other(e)))?
            }
            .boxed()
            .shared(),
        );
    }
    // Keep the original grouping for S3, but expose each independently
    // verifiable frame as soon as its bytes have arrived.
    let mut pieces = Vec::with_capacity(segments.len());
    for (segment, assignment) in segments.into_iter().zip(assignments) {
        match segment {
            Segment::VerifiedRange {
                key,
                start,
                frames,
                output_start,
                output_end,
                ..
            } => {
                for mut frame in frames {
                    let frame_start = frame.offset;
                    let frame_end = frame_start
                        .checked_add(u64::from(frame.length))
                        .ok_or_else(|| io::Error::other("frame range overflow"))?;
                    let first = output_start.max(frame_start);
                    let last = output_end.min(frame_end);
                    if first >= last {
                        continue;
                    }
                    let at = start
                        .checked_add(frame_start)
                        .ok_or_else(|| io::Error::other("frame range overflow"))?;
                    let mapped = match assignment {
                        Some((index, offset)) => Some((
                            index,
                            offset
                                .checked_add(frame_start)
                                .ok_or_else(|| io::Error::other("frame assignment overflow"))?,
                        )),
                        None => None,
                    };
                    frame.offset = 0;
                    pieces.push((
                        Segment::VerifiedRange {
                            key: key.clone(),
                            start: at,
                            length: u64::from(frame.length),
                            frames: vec![frame],
                            output_start: first - frame_start,
                            output_end: last - frame_start,
                        },
                        mapped,
                    ));
                }
            }
            other => pieces.push((other, assignment)),
        }
    }
    let mut outputs = Vec::with_capacity(pieces.len());
    for (segment, assignment) in pieces {
        let (lease, policy) = (lease.clone(), policy.clone());
        let group = assignment.and_then(|(i, offset)| groups[i].clone().map(|g| (g, offset)));
        let output: Output = async move {
            // Retain the shared lease until this window's final output is dropped.
            let _lease = lease;
            match segment {
                Segment::Inline(bytes) => Ok((bytes, None)),
                Segment::Range { length, .. } => {
                    let (group, offset) =
                        group.ok_or_else(|| io::Error::other("missing read assignment"))?;
                    let group = group
                        .await
                        .map_err(|e| io::Error::new(e.kind(), e.to_string()))?;
                    let start = usize::try_from(offset).map_err(io::Error::other)?;
                    let end = start
                        .checked_add(usize::try_from(length).map_err(io::Error::other)?)
                        .ok_or_else(|| io::Error::other("range overflow"))?;
                    let bytes = group.flight.slice(start, end).await?;
                    Ok((bytes, Some((group, start, end))))
                }
                Segment::VerifiedRange {
                    length,
                    frames,
                    output_start,
                    output_end,
                    ..
                } => {
                    let (group, offset) =
                        group.ok_or_else(|| io::Error::other("missing read assignment"))?;
                    let group = group
                        .await
                        .map_err(|e| io::Error::new(e.kind(), e.to_string()))?;
                    let start = usize::try_from(offset).map_err(io::Error::other)?;
                    let end = start
                        .checked_add(usize::try_from(length).map_err(io::Error::other)?)
                        .ok_or_else(|| io::Error::other("range overflow"))?;
                    let bytes = group.flight.slice(start, end).await?;
                    let verified = crate::shared::telemetry::operation(
                        "Storage: verify archive chunks",
                        vec![KeyValue::new(
                            "ow.storage.read.range_bytes",
                            i64::try_from(length).unwrap_or(i64::MAX),
                        )],
                        integrity::verify_with_reservation(
                            bytes,
                            frames,
                            policy,
                            Some(group.clone()),
                        ),
                    )
                    .await;
                    let bytes = match verified {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            group.failed.store(true, Ordering::Relaxed);
                            group.shared.invalidate(&group.key).await;
                            super::observability::chunk_integrity_failure();
                            tracing::error!(%error, "archive chunk integrity verification failed");
                            return Err(error);
                        }
                    };
                    let first = usize::try_from(output_start).map_err(io::Error::other)?;
                    let last = usize::try_from(output_end).map_err(io::Error::other)?;
                    if first >= last || last > bytes.len() {
                        return Err(io::Error::other("invalid verified range slice"));
                    }
                    Ok((
                        bytes.slice(first..last),
                        Some((group, start + first, start + last)),
                    ))
                }
            }
        }
        .boxed();
        outputs.push(output);
    }
    Ok(outputs)
}

pub fn body(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    hot: Option<HotRead>,
    permit: Option<OwnedSemaphorePermit>,
    policy: Arc<IntegrityPolicy>,
    settings: Settings,
) -> Body {
    let expected = plan.compressed_bytes;
    let windows = Windows {
        segments: plan.segments.into_iter().peekable(),
        chunks: settings.chunks,
        bytes: settings.window_bytes,
    };
    let concurrency = settings.concurrency;
    let reads = Arc::new(Semaphore::new(concurrency));
    let futures = windows.flat_map(move |window| {
        match make_window(
            window,
            &settings,
            store.clone(),
            hot.clone(),
            policy.clone(),
            reads.clone(),
        ) {
            Ok(outputs) => outputs,
            Err(error) => vec![async move { Err(error) }.boxed()],
        }
    });
    let source = stream::iter(futures)
        .buffered(concurrency)
        .map(move |result| {
            let _keep_permit = &permit;
            result.map(|(bytes, range)| {
                if let Some((group, start, end)) = range {
                    group.record(start, end);
                }
                bytes
            })
        });
    Body::from_stream(super::delivery_observation::Delivery::new(source, expected))
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_lookahead.rs"]
mod tests;
