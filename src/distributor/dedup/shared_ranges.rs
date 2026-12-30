//! Bounded process-wide reuse and coalescing for identical immutable ranges.
use std::{
    collections::HashMap,
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, RwLock, Weak,
    },
    time::Duration,
};

use super::range_cache::RangeCache;
use bytes::{Bytes, BytesMut};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct Key {
    pub object: String,
    pub start: u64,
    pub length: u64,
}

#[derive(Debug)]
pub struct SharedRanges {
    cache: Mutex<RangeCache>,
    prefetch: RwLock<Weak<super::prefetch_cache::PrefetchCache>>,
    flights: Mutex<HashMap<Key, Weak<Progress>>>,
}

#[derive(Debug, Default)]
struct ProgressState {
    bytes: BytesMut,
    completed: Option<Bytes>,
    done: bool,
    error: Option<String>,
}

/// A bounded range being read. Subscribers can consume completed chunks while
/// one shared upstream request is still receiving the rest of the range.
#[derive(Debug)]
pub(super) struct Progress {
    result: tokio::sync::OnceCell<Result<Bytes, Arc<io::Error>>>,
    state: Mutex<ProgressState>,
    changed: tokio::sync::watch::Sender<u64>,
    expected: usize,
    invalidated: AtomicBool,
}

impl Progress {
    fn new(expected: usize) -> Self {
        let (changed, _) = tokio::sync::watch::channel(0);
        Self {
            result: tokio::sync::OnceCell::new(),
            state: Mutex::new(ProgressState::default()),
            changed,
            expected,
            invalidated: AtomicBool::new(false),
        }
    }
    fn notify(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }
    fn reset(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.bytes.clear();
        state.completed = None;
        state.done = false;
        state.error = None;
        drop(state);
        self.notify();
    }
    pub(super) fn append(&self, bytes: &[u8]) -> io::Result<()> {
        if self.invalidated.load(Ordering::Acquire) {
            return Err(io::Error::other("invalidated S3 range"));
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.completed.is_some() {
            return Err(io::Error::other("S3 range is already complete"));
        }
        if state.bytes.len().saturating_add(bytes.len()) > self.expected {
            return Err(io::Error::other("S3 range exceeded expected length"));
        }
        // The entire range is already covered by the caller's reservation.
        // Reserve once on the first byte to avoid repeated reallocations and
        // excessive spare capacity in the subsequently frozen cache entry.
        if !bytes.is_empty() && state.bytes.is_empty() && state.bytes.capacity() < self.expected {
            state.bytes.reserve(self.expected);
        }
        state.bytes.extend_from_slice(bytes);
        drop(state);
        self.notify();
        Ok(())
    }

    /// Freeze the one buffer built while streaming. The returned bytes and
    /// subsequent slices share its allocation with the completed range cache.
    pub(super) fn seal(&self) -> io::Result<Bytes> {
        if self.invalidated.load(Ordering::Acquire) {
            return Err(io::Error::other("invalidated S3 range"));
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.bytes.len() != self.expected || state.completed.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incomplete S3 range",
            ));
        }
        let bytes = std::mem::take(&mut state.bytes).freeze();
        state.completed = Some(bytes.clone());
        drop(state);
        self.notify();
        Ok(bytes)
    }
    fn finish(&self, result: &Result<Bytes, Arc<io::Error>>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match result {
            Ok(bytes) if bytes.len() == self.expected => {
                state.bytes = BytesMut::new();
                state.completed = Some(bytes.clone());
                state.error = None;
            }
            Ok(_) => state.error = Some("incomplete S3 range".into()),
            Err(error) => state.error = Some(error.to_string()),
        }
        state.done = true;
        drop(state);
        self.notify();
    }
    pub(super) async fn slice(&self, start: usize, end: usize) -> io::Result<Bytes> {
        let mut changed = self.changed.subscribe();
        loop {
            {
                if self.invalidated.load(Ordering::Acquire) {
                    return Err(io::Error::other("invalidated S3 range"));
                }
                let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if end > self.expected || start > end {
                    return Err(io::Error::other("invalid range slice"));
                }
                if let Some(error) = &state.error {
                    return Err(io::Error::other(error.clone()));
                }
                if let Some(bytes) = &state.completed {
                    return Ok(bytes.slice(start..end));
                }
                if end <= state.bytes.len() {
                    return Ok(Bytes::copy_from_slice(&state.bytes[start..end]));
                }
                if state.done {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "incomplete S3 range",
                    ));
                }
            }
            changed.changed().await.map_err(io::Error::other)?;
        }
    }
}

impl SharedRanges {
    /// Bounds must be supplied by configuration; payloads are charged by bytes.
    pub fn new(max_bytes: u64, idle: Duration) -> anyhow::Result<Arc<Self>> {
        if max_bytes == 0 || max_bytes > 1024 * 1024 * 1024 || idle.is_zero() {
            anyhow::bail!("invalid shared range cache limits");
        }
        Ok(Arc::new(Self {
            cache: Mutex::new(RangeCache::new(max_bytes as usize, idle)),
            prefetch: RwLock::new(Weak::new()),
            flights: Mutex::new(HashMap::new()),
        }))
    }

    pub(super) fn usage(&self) -> (usize, usize) {
        self.cache.lock().unwrap_or_else(|e| e.into_inner()).usage()
    }

    pub async fn clear(&self) {
        self.cache.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    pub(super) fn attach_prefetch(&self, prefetch: Weak<super::prefetch_cache::PrefetchCache>) {
        *self
            .prefetch
            .write()
            .unwrap_or_else(|error| error.into_inner()) = prefetch;
    }

    pub(super) async fn invalidate(&self, key: &Key) {
        {
            // Detach first. A retry may start while the rejected reader is
            // still alive, but cannot take its cached value or join its flight.
            let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(flight) = flights.remove(key).and_then(|f| f.upgrade()) {
                flight.invalidated.store(true, Ordering::Release);
                flight.notify();
            }
            self.cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .invalidate(key);
        }
        let prefetch = self
            .prefetch
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .upgrade();
        if let Some(prefetch) = prefetch {
            prefetch.invalidate(key).await;
        }
    }

    pub(super) async fn get_cached(&self, key: &Key) -> Option<Bytes> {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key, false)
    }

    pub(super) fn flight(&self, key: &Key) -> io::Result<Arc<Progress>> {
        let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = flights.get(key).and_then(Weak::upgrade) {
            if existing.result.get().is_none() {
                return Ok(existing);
            }
        }
        flights.retain(|_, flight| flight.strong_count() != 0);
        let flight = Arc::new(Progress::new(
            usize::try_from(key.length).map_err(io::Error::other)?,
        ));
        flights.insert(key.clone(), Arc::downgrade(&flight));
        Ok(flight)
    }

    pub(super) async fn get_or_read<F, Fut>(
        &self,
        key: Key,
        flight: Arc<Progress>,
        read: F,
    ) -> Result<(Bytes, bool), Arc<io::Error>>
    where
        F: FnOnce(Arc<Progress>) -> Fut,
        Fut: std::future::Future<Output = Result<Bytes, io::Error>>,
    {
        let mut loaded = false;
        // A cancelled initializer releases the cell so another subscriber can
        // finish the read. No global cache lock is held across an await.
        let result = flight
            .result
            .get_or_init(|| async {
                let cached = {
                    let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                    cache.get(&key, true)
                };
                let result = if flight.invalidated.load(Ordering::Acquire) {
                    Err(Arc::new(io::Error::other("invalidated S3 range")))
                } else if let Some(bytes) = cached {
                    Ok(bytes)
                } else {
                    loaded = true;
                    flight.reset();
                    read(flight.clone())
                        .await
                        .and_then(|bytes| {
                            if bytes.len() != flight.expected {
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "incomplete S3 range",
                                ));
                            }
                            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                            if flight.invalidated.load(Ordering::Acquire) {
                                return Err(io::Error::other("invalidated S3 range"));
                            }
                            cache.insert(key, bytes.clone());
                            Ok(bytes)
                        })
                        .map_err(Arc::new)
                };
                flight.finish(&result);
                result
            })
            .await;
        if flight.invalidated.load(Ordering::Acquire) {
            return Err(Arc::new(io::Error::other("invalidated S3 range")));
        }
        result.clone().map(|bytes| (bytes, loaded))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/shared_ranges.rs"]
mod tests;
