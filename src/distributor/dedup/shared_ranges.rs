//! Bounded process-wide reuse and coalescing for identical immutable ranges.
use std::{
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock, Weak,
    },
    time::Duration,
};

use bytes::Bytes;
use moka::future::Cache;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct Key {
    pub object: String,
    pub start: u64,
    pub length: u64,
}

#[derive(Debug)]
pub struct SharedRanges {
    cache: Cache<Key, Bytes>,
    prefetch: RwLock<Weak<super::prefetch_cache::PrefetchCache>>,
}

impl SharedRanges {
    /// Bounds must be supplied by configuration; payloads are charged by bytes.
    pub fn new(max_bytes: u64, idle: Duration) -> anyhow::Result<Arc<Self>> {
        if max_bytes == 0 || max_bytes > 1024 * 1024 * 1024 || idle.is_zero() {
            anyhow::bail!("invalid shared range cache limits");
        }
        Ok(Arc::new(Self {
            cache: Cache::builder()
                .max_capacity(max_bytes)
                .weigher(|_: &Key, value: &Bytes| u32::try_from(value.len()).unwrap_or(u32::MAX))
                .time_to_idle(idle)
                .build(),
            prefetch: RwLock::new(Weak::new()),
        }))
    }

    pub async fn clear(&self) {
        self.cache.invalidate_all();
        self.cache.run_pending_tasks().await;
    }

    pub(super) fn attach_prefetch(&self, prefetch: Weak<super::prefetch_cache::PrefetchCache>) {
        *self
            .prefetch
            .write()
            .unwrap_or_else(|error| error.into_inner()) = prefetch;
    }

    pub(super) async fn invalidate(&self, key: &Key) {
        self.cache.invalidate(key).await;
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
        self.cache.get(key).await
    }

    pub(super) async fn get_or_read<F>(
        &self,
        key: Key,
        read: F,
    ) -> Result<(Bytes, bool), Arc<io::Error>>
    where
        F: std::future::Future<Output = Result<Bytes, io::Error>>,
    {
        let loaded = AtomicBool::new(false);
        let bytes = self
            .cache
            .try_get_with(key, async {
                loaded.store(true, Ordering::Relaxed);
                read.await
            })
            .await?;
        Ok((bytes, loaded.load(Ordering::Relaxed)))
    }
}
