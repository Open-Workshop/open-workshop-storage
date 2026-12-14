//! Produce tar.zst from bounded windows while prefetching the next window.

use std::{
    collections::HashSet,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Instant,
};

use anyhow::{anyhow, ensure, Result};
use axum::body::Body;
use bytes::Bytes;
use futures_util::{stream, Stream, StreamExt};
use opentelemetry::{trace::FutureExt as _, Context, KeyValue};
use tokio::{sync::OwnedSemaphorePermit, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{
    chunk_window,
    manifest_lease::ManifestLease,
    plan::ArchivePlan,
    reader::Reader,
    response_layout::{Checkpoint, Cursor, DirectoryIndex},
    stream::HotRead,
};
use crate::shared::dedup_format::{ArchiveManifest, ChunkId};

type BodyStream = Pin<Box<dyn Stream<Item = Result<Bytes, io::Error>> + Send>>;
type Planned = (ArchivePlan, u64, Cursor);

struct AbortOnDrop(JoinHandle<Result<Planned>>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct State {
    reader: Arc<Reader>,
    manifest: Arc<ArchiveManifest>,
    directories: Arc<DirectoryIndex>,
    lease: Arc<ManifestLease>,
    hot: Option<HotRead>,
    observe: Option<Arc<super::hot_cache::HotCache>>,
    seen: Arc<Mutex<HashSet<ChunkId>>>,
    _permit: OwnedSemaphorePermit,
    total: u64,
    start: u64,
    end: u64,
    cursor: Cursor,
    at: u64,
    current: Option<BodyStream>,
    pending: Option<AbortOnDrop>,
    failed: bool,
    started: Instant,
    emitted: u64,
    cancelled: CancellationToken,
}

impl Drop for State {
    fn drop(&mut self) {
        self.cancelled.cancel();
    }
}

impl State {
    fn schedule(&mut self) {
        if self.pending.is_some() || self.cursor == Cursor::Done || self.at >= self.end {
            return;
        }
        let reader = self.reader.clone();
        let manifest = self.manifest.clone();
        let directories = self.directories.clone();
        let lease = self.lease.clone();
        let observe = self.observe.clone();
        let seen = self.seen.clone();
        let prefetch = self
            .hot
            .as_ref()
            .and_then(|hot| hot.prefetch.clone())
            .filter(|cache| self.total >= cache.settings().min_archive_bytes);
        let ahead = prefetch.as_ref().map(|cache| {
            cache
                .settings()
                .ahead_bytes(self.emitted, self.started.elapsed())
        });
        let cancelled = self.cancelled.clone();
        let (cursor, at, start, end, total) =
            (self.cursor, self.at, self.start, self.end, self.total);
        self.pending = Some(AbortOnDrop(tokio::spawn(
            async move {
                let slot = lease
                    .while_valid(reader.planning_slots.clone().acquire_owned())
                    .await??;
                let count = reader.window_elements;
                let budget = reader.plan_budget_bytes;
                let task = tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    chunk_window::collect_with_index(&manifest, cursor, count, budget, directories)
                });
                let logical = lease.while_valid(task).await???;
                let refs = logical.chunk_refs();
                let chunks = lease
                    .while_valid(crate::shared::telemetry::operation(
                        "Storage: resolve chunk window",
                        vec![KeyValue::new("ow.storage.window.chunks", refs.len() as i64)],
                        reader.catalog.chunks_for_window(&refs),
                    ))
                    .await??;
                if let Some(cache) = observe {
                    let mut seen = seen.lock().unwrap_or_else(|error| error.into_inner());
                    let limit = reader.plan_budget_bytes / (std::mem::size_of::<ChunkId>() * 2);
                    for chunk in &refs {
                        if seen.contains(&chunk.id) || seen.len() >= limit {
                            continue;
                        }
                        if let Some(stored) = chunks.get(&chunk.id) {
                            seen.insert(chunk.id);
                            cache.observe(super::hot_pack::SourceRange {
                                object_key: stored.location.pack_key.clone(),
                                offset: stored.location.offset,
                                length: u64::from(stored.location.stored_size),
                            });
                        }
                    }
                }
                let planned = logical.resolve(&chunks, at, start, end, reader.max_range_bytes)?;
                ensure!(planned.1 <= total, "archive output exceeds stored length");
                if planned.2 == Cursor::Done {
                    ensure!(planned.1 == total, "archive output length changed");
                }
                if let (Some(cache), Some(ahead)) = (prefetch, ahead) {
                    for key in
                        super::lookahead::prefetch_ranges(&planned.0, &reader.lookahead, ahead)?
                    {
                        cache.enqueue(key, cancelled.clone()).await;
                    }
                }
                Ok(planned)
            }
            .with_context(Context::current())
            .instrument(tracing::Span::current()),
        )));
    }
}

/// A pending metadata lookup is started before the current S3 window is
/// drained. Dropping the body aborts that lookup and releases the lease.
pub struct StreamRequest {
    pub reader: Arc<Reader>,
    pub manifest: ArchiveManifest,
    pub directories: Arc<DirectoryIndex>,
    pub lease: ManifestLease,
    pub hot: Option<HotRead>,
    pub observe: Option<Arc<super::hot_cache::HotCache>>,
    pub permit: OwnedSemaphorePermit,
    pub checkpoint: Checkpoint,
    pub total: u64,
    pub start: u64,
    pub end: u64,
}

pub fn body(request: StreamRequest) -> Body {
    let StreamRequest {
        reader,
        manifest,
        directories,
        lease,
        hot,
        observe,
        permit,
        checkpoint,
        total,
        start,
        end,
    } = request;
    let mut state = State {
        reader,
        manifest: Arc::new(manifest),
        directories,
        lease: Arc::new(lease),
        hot,
        observe,
        seen: Arc::new(Mutex::new(HashSet::new())),
        _permit: permit,
        total,
        start,
        end,
        cursor: checkpoint.cursor,
        at: checkpoint.offset,
        current: None,
        pending: None,
        failed: false,
        started: Instant::now(),
        emitted: 0,
        cancelled: CancellationToken::new(),
    };
    state.schedule();
    let source = stream::unfold(state, |mut state| async move {
        loop {
            if state.failed {
                return None;
            }
            if let Some(current) = &mut state.current {
                match state.lease.while_valid(current.next()).await {
                    Ok(Some(Ok(bytes))) => {
                        state.lease.progress();
                        state.emitted = state.emitted.saturating_add(bytes.len() as u64);
                        return Some((Ok(bytes), state));
                    }
                    Ok(Some(Err(error))) => {
                        state.failed = true;
                        return Some((Err(error), state));
                    }
                    Ok(None) => state.current = None,
                    Err(error) => {
                        state.failed = true;
                        return Some((Err(io::Error::other(error)), state));
                    }
                }
            }
            if state.at >= state.end {
                return None;
            }
            let Some(mut pending) = state.pending.take() else {
                state.failed = true;
                return Some((
                    Err(io::Error::other("archive ended before requested range")),
                    state,
                ));
            };
            let planned = state.lease.while_valid(&mut pending.0).await;
            let result = match planned {
                Ok(Ok(result)) => result,
                Ok(Err(error)) => Err(error.into()),
                Err(error) => Err(error),
            };
            let (plan, next_at, next) = match result {
                Ok(value) => value,
                Err(error) => {
                    tracing::error!(%error, "archive window planning failed");
                    state.failed = true;
                    return Some((Err(io::Error::other(error)), state));
                }
            };
            if next_at <= state.at && next != Cursor::Done {
                state.failed = true;
                return Some((
                    Err(io::Error::other(anyhow!("archive window made no progress"))),
                    state,
                ));
            }
            state.at = next_at;
            state.cursor = next;
            if !plan.segments.is_empty() {
                let data = super::lookahead::body(
                    plan,
                    state.reader.store.clone(),
                    state.hot.clone(),
                    None,
                    state.reader.integrity.clone(),
                    state.reader.lookahead.clone(),
                )
                .into_data_stream()
                .map(|item| item.map_err(io::Error::other));
                state.current = Some(Box::pin(data));
            }
            state.schedule();
        }
    });
    Body::from_stream(source)
}
