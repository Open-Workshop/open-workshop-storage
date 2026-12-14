//! Short-lived local-S3 storage for ranges predicted by active downloads.
//! This budget and eviction policy are independent of popular-cache packs.
use std::{
    collections::{HashMap, HashSet},
    io,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use opentelemetry::{trace::FutureExt as _, Context};
use sha2::{Digest, Sha256};
use sqlx::{MySqlPool, Row};
use tokio::{
    sync::{mpsc, Mutex, RwLock, Semaphore},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{
    prefetch_settings::PrefetchSettings,
    shared_ranges::{Key, SharedRanges},
};

#[derive(Clone)]
struct Entry {
    hot_key: Path,
    digest: [u8; 32],
    expires: Instant,
}

struct Job {
    key: Key,
    cancelled: CancellationToken,
    context: Context,
    span: tracing::Span,
}

pub struct PrefetchCache {
    settings: PrefetchSettings,
    id: uuid::Uuid,
    pool: MySqlPool,
    cold: Arc<dyn ObjectStore>,
    hot: Arc<dyn ObjectStore>,
    prefix: Path,
    hot_timeout: Duration,
    shared: Arc<SharedRanges>,
    index: RwLock<HashMap<Key, Entry>>,
    pending: Mutex<HashSet<Key>>,
    invalidated: Mutex<HashSet<Key>>,
    publish_lock: Mutex<()>,
    save_lock: Mutex<()>,
    memory: Arc<Semaphore>,
    sender: mpsc::Sender<Job>,
}

pub(super) struct PrefetchInputs {
    pub id: uuid::Uuid,
    pub pool: MySqlPool,
    pub cold: Arc<dyn ObjectStore>,
    pub hot: Arc<dyn ObjectStore>,
    pub prefix: Path,
    pub hot_timeout: Duration,
    pub shared: Arc<SharedRanges>,
}

impl PrefetchCache {
    pub(super) async fn start(
        settings: PrefetchSettings,
        inputs: PrefetchInputs,
    ) -> anyhow::Result<Arc<Self>> {
        let PrefetchInputs {
            id,
            pool,
            cold,
            hot,
            prefix,
            hot_timeout,
            shared,
        } = inputs;
        if settings.recovery_grace_seconds <= hot_timeout.as_secs() {
            anyhow::bail!("prefetch recovery grace must exceed the local S3 timeout");
        }
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_prefetch_ranges (cache_id BINARY(16) NOT NULL, source_hash BINARY(32) NOT NULL, source_offset BIGINT UNSIGNED NOT NULL, source_length BIGINT UNSIGNED NOT NULL, source_key VARBINARY(1024) NOT NULL, hot_key VARBINARY(1024) NOT NULL, content_sha BINARY(32) NULL, state ENUM('pending','live','deleting') NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), expires_at TIMESTAMP(6) NOT NULL, PRIMARY KEY(cache_id,source_hash,source_offset,source_length), UNIQUE KEY hot_object(cache_id,hot_key), KEY expiry(cache_id,state,expires_at)) ENGINE=InnoDB")
            .execute(&pool).await?;
        let rows = sqlx::query("SELECT source_key,source_offset,source_length,hot_key,content_sha,TIMESTAMPDIFF(MICROSECOND,CURRENT_TIMESTAMP(6),expires_at) AS remaining FROM ow_hot_prefetch_ranges WHERE cache_id=? AND state='live' AND expires_at>CURRENT_TIMESTAMP(6) ORDER BY expires_at DESC LIMIT ?")
            .bind(id.as_bytes().as_slice()).bind(settings.max_entries).fetch_all(&pool).await?;
        let mut index = HashMap::new();
        for row in rows {
            let source: Vec<u8> = row.try_get("source_key")?;
            let hot_key: Vec<u8> = row.try_get("hot_key")?;
            let digest: Vec<u8> = row.try_get("content_sha")?;
            let remaining: i64 = row.try_get("remaining")?;
            let key = Key {
                object: String::from_utf8(source)?,
                start: row.try_get("source_offset")?,
                length: row.try_get("source_length")?,
            };
            let entry = Entry {
                hot_key: Path::parse(String::from_utf8(hot_key)?)?,
                digest: digest
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid prefetch checksum"))?,
                expires: Instant::now()
                    .checked_add(Duration::from_micros(u64::try_from(remaining)?))
                    .ok_or_else(|| anyhow::anyhow!("invalid prefetch expiration"))?,
            };
            index.insert(key, entry);
        }
        let (sender, receiver) = mpsc::channel(settings.queue_capacity);
        let cache = Arc::new(Self {
            memory: Arc::new(Semaphore::new(settings.inflight_bytes)),
            settings,
            id,
            pool,
            cold,
            hot,
            prefix,
            hot_timeout,
            shared,
            index: RwLock::new(index),
            pending: Mutex::new(HashSet::new()),
            invalidated: Mutex::new(HashSet::new()),
            publish_lock: Mutex::new(()),
            save_lock: Mutex::new(()),
            sender,
        });
        cache.shared.attach_prefetch(Arc::downgrade(&cache));
        Self::spawn(&cache, receiver);
        Ok(cache)
    }

    fn spawn(cache: &Arc<Self>, mut receiver: mpsc::Receiver<Job>) {
        let weak = Arc::downgrade(cache);
        let interval = Duration::from_secs(cache.settings.maintenance_seconds);
        let concurrency = cache.settings.concurrency;
        tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            let mut timer = tokio::time::interval(interval);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    job = receiver.recv(), if tasks.len() < concurrency => {
                        let Some(job) = job else { break };
                        let Some(cache) = weak.upgrade() else { break };
                        tasks.spawn(async move {
                            let key = job.key.clone();
                            let work = cache.fetch(job.key, job.cancelled);
                            let result = work.with_context(job.context).instrument(job.span).await;
                            let _publish = cache.publish_lock.lock().await;
                            cache.pending.lock().await.remove(&key);
                            cache.invalidated.lock().await.remove(&key);
                            if let Err(error) = result { tracing::warn!(%error, "archive prefetch failed"); }
                        });
                    }
                    Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                        if let Err(error) = result { tracing::warn!(%error, "archive prefetch task failed"); }
                    }
                    _ = timer.tick() => {
                        let Some(cache) = weak.upgrade() else { break };
                        if let Err(error) = cache.maintain().await { tracing::warn!(%error, "archive prefetch maintenance failed"); }
                    }
                }
            }
        });
    }

    pub(super) fn settings(&self) -> &PrefetchSettings {
        &self.settings
    }
    pub(super) fn is_active(&self) -> bool {
        !self.sender.is_closed()
    }

    pub(super) async fn enqueue(&self, key: Key, cancelled: CancellationToken) {
        if cancelled.is_cancelled()
            || key.length == 0
            || key.length > self.settings.max_bytes
            || key.length > self.settings.inflight_bytes as u64
        {
            return;
        }
        if self
            .index
            .read()
            .await
            .get(&key)
            .is_some_and(|entry| entry.expires > Instant::now())
        {
            return;
        }
        let mut pending = self.pending.lock().await;
        if !pending.insert(key.clone()) {
            return;
        }
        let job = Job {
            key: key.clone(),
            cancelled,
            context: Context::current(),
            span: tracing::Span::current(),
        };
        if self.sender.try_send(job).is_err() {
            pending.remove(&key);
            super::observability::prefetch("queue_full", 0);
        } else {
            super::observability::prefetch("queued", key.length);
        }
    }

    pub(super) async fn read(self: &Arc<Self>, key: &Key) -> Option<Bytes> {
        let entry = self.index.read().await.get(key).cloned()?;
        if entry.expires <= Instant::now() {
            return None;
        }
        let read = async { self.hot.get(&entry.hot_key).await?.bytes().await };
        let result = tokio::time::timeout(self.hot_timeout, read).await;
        match result {
            Ok(Ok(bytes))
                if bytes.len() as u64 == key.length
                    && Sha256::digest(&bytes).as_slice() == entry.digest =>
            {
                super::observability::prefetch("hit", bytes.len() as u64);
                Some(bytes)
            }
            Ok(Ok(_)) | Ok(Err(object_store::Error::NotFound { .. })) => {
                super::observability::prefetch("invalid", 0);
                self.invalidate_entry(key, &entry.hot_key).await;
                None
            }
            _ => {
                super::observability::prefetch("unavailable", 0);
                None
            }
        }
    }

    pub(super) async fn invalidate(&self, key: &Key) {
        let _publish = self.publish_lock.lock().await;
        if self.pending.lock().await.contains(key) {
            self.invalidated.lock().await.insert(key.clone());
        }
        let entry = self.index.write().await.remove(key);
        if let Some(entry) = entry {
            self.mark_deleting(key, &entry.hot_key);
        }
    }

    async fn invalidate_entry(&self, key: &Key, path: &Path) {
        let _publish = self.publish_lock.lock().await;
        if self.pending.lock().await.contains(key) {
            self.invalidated.lock().await.insert(key.clone());
        }
        let mut index = self.index.write().await;
        if index
            .get(key)
            .is_some_and(|current| &current.hot_key == path)
        {
            index.remove(key);
            self.mark_deleting(key, path);
        }
    }

    fn mark_deleting(&self, key: &Key, path: &Path) {
        let pool = self.pool.clone();
        let id = self.id;
        let key = key.clone();
        let path = path.clone();
        tokio::spawn(async move {
            let hash = Sha256::digest(key.object.as_bytes());
            if let Err(error) = sqlx::query("UPDATE ow_hot_prefetch_ranges SET state='deleting' WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=? AND hot_key=? AND state='live'")
                .bind(id.as_bytes().as_slice()).bind(hash.as_slice()).bind(key.start).bind(key.length).bind(path.as_ref().as_bytes()).execute(&pool).await {
                tracing::warn!(%error, "unable to invalidate predictive cache entry");
            }
        });
    }

    async fn fetch(&self, key: Key, cancelled: CancellationToken) -> anyhow::Result<()> {
        if cancelled.is_cancelled()
            || self
                .index
                .read()
                .await
                .get(&key)
                .is_some_and(|entry| entry.expires > Instant::now())
        {
            return Ok(());
        }
        let permits = u32::try_from(key.length)?;
        let permit = tokio::select! {
            () = cancelled.cancelled() => return Ok(()),
            permit = self.memory.clone().acquire_many_owned(permits) => permit?,
        };
        Path::parse(&key.object)?;
        let flight = self.shared.flight(&key)?;
        let read_key = key.clone();
        let read = |progress: Arc<super::shared_ranges::Progress>| async move {
            super::stream::read_range_progress(
                self.cold.as_ref(),
                None,
                &read_key.object,
                read_key.start,
                read_key.length,
                Some(&progress),
            )
            .await
        };
        let (bytes, loaded) = tokio::select! {
            () = cancelled.cancelled() => return Ok(()),
            result = self.shared.get_or_read(key.clone(), flight, read) => result.map_err(|error| io::Error::new(error.kind(), error.to_string()))?,
        };
        if bytes.len() as u64 != key.length || cancelled.is_cancelled() {
            return Ok(());
        }
        super::observability::prefetch(
            if loaded {
                "primary_read"
            } else {
                "shared_read"
            },
            bytes.len() as u64,
        );
        self.save(&key, bytes).await?;
        drop(permit);
        Ok(())
    }

    async fn save(&self, key: &Key, bytes: Bytes) -> anyhow::Result<()> {
        let _lock = self.save_lock.lock().await;
        if self.invalidated.lock().await.contains(key) {
            return Ok(());
        }
        if self
            .index
            .read()
            .await
            .get(key)
            .is_some_and(|entry| entry.expires > Instant::now())
        {
            return Ok(());
        }
        loop {
            let row = sqlx::query("SELECT CAST(COUNT(*) AS UNSIGNED) AS entries,CAST(COALESCE(SUM(source_length),0) AS UNSIGNED) AS bytes FROM ow_hot_prefetch_ranges WHERE cache_id=?")
                .bind(self.id.as_bytes().as_slice()).fetch_one(&self.pool).await?;
            let entries: u64 = row.try_get("entries")?;
            let used: u64 = row.try_get("bytes")?;
            if entries < self.settings.max_entries
                && used.saturating_add(key.length) <= self.settings.max_bytes
            {
                break;
            }
            if !self.evict_one(false).await? {
                return Ok(());
            }
        }
        let hot_key = Path::from(format!(
            "{}/predictive/{}",
            self.prefix,
            uuid::Uuid::new_v4()
        ));
        let source_hash = Sha256::digest(key.object.as_bytes());
        let inserted = sqlx::query("INSERT IGNORE INTO ow_hot_prefetch_ranges(cache_id,source_hash,source_offset,source_length,source_key,hot_key,state,expires_at) VALUES (?,?,?,?,?,?,'pending',TIMESTAMPADD(SECOND,?,CURRENT_TIMESTAMP(6)))")
            .bind(self.id.as_bytes().as_slice()).bind(source_hash.as_slice()).bind(key.start).bind(key.length).bind(key.object.as_bytes()).bind(hot_key.as_ref().as_bytes()).bind(self.settings.recovery_grace_seconds).execute(&self.pool).await?;
        if inserted.rows_affected() != 1 {
            return Ok(());
        }
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        tokio::time::timeout(
            self.hot_timeout,
            self.hot.put_opts(
                &hot_key,
                bytes.into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            ),
        )
        .await??;
        let _publish = self.publish_lock.lock().await;
        if self.invalidated.lock().await.contains(key) {
            return Ok(());
        }
        let updated = sqlx::query("UPDATE ow_hot_prefetch_ranges SET content_sha=?,state='live',expires_at=TIMESTAMPADD(SECOND,?,CURRENT_TIMESTAMP(6)) WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=? AND hot_key=? AND state='pending'")
            .bind(digest.as_slice()).bind(self.settings.ttl_seconds).bind(self.id.as_bytes().as_slice()).bind(source_hash.as_slice()).bind(key.start).bind(key.length).bind(hot_key.as_ref().as_bytes()).execute(&self.pool).await?;
        if updated.rows_affected() == 1 {
            let expires = Instant::now()
                .checked_add(Duration::from_secs(self.settings.ttl_seconds))
                .ok_or_else(|| anyhow::anyhow!("invalid prefetch TTL"))?;
            self.index.write().await.insert(
                key.clone(),
                Entry {
                    hot_key,
                    digest,
                    expires,
                },
            );
            super::observability::prefetch("stored", key.length);
        }
        Ok(())
    }

    async fn maintain(&self) -> anyhow::Result<()> {
        let _lock = self.save_lock.lock().await;
        // A bounded pass keeps this maintenance independent of the total cache size.
        for _ in 0..self
            .settings
            .max_entries
            .min(self.settings.queue_capacity as u64)
        {
            if !self.evict_one(true).await? {
                break;
            }
        }
        Ok(())
    }

    async fn evict_one(&self, expired_only: bool) -> anyhow::Result<bool> {
        let filter = if expired_only {
            "AND (state='deleting' OR expires_at<=CURRENT_TIMESTAMP(6))"
        } else {
            "AND (state='live' OR state='deleting' OR expires_at<=CURRENT_TIMESTAMP(6))"
        };
        let sql = format!("SELECT source_hash,source_offset,source_length,source_key,hot_key FROM ow_hot_prefetch_ranges WHERE cache_id=? {filter} ORDER BY expires_at LIMIT 1");
        let Some(row) = sqlx::query(&sql)
            .bind(self.id.as_bytes().as_slice())
            .fetch_optional(&self.pool)
            .await?
        else {
            return Ok(false);
        };
        let source_hash: Vec<u8> = row.try_get("source_hash")?;
        let source_key: Vec<u8> = row.try_get("source_key")?;
        let hot_key: Vec<u8> = row.try_get("hot_key")?;
        let key = Key {
            object: String::from_utf8(source_key)?,
            start: row.try_get("source_offset")?,
            length: row.try_get("source_length")?,
        };
        let hot_key = Path::parse(String::from_utf8(hot_key)?)?;
        sqlx::query("UPDATE ow_hot_prefetch_ranges SET state='deleting' WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=?")
            .bind(self.id.as_bytes().as_slice()).bind(&source_hash).bind(key.start).bind(key.length).execute(&self.pool).await?;
        self.index.write().await.remove(&key);
        match tokio::time::timeout(self.hot_timeout, self.hot.delete(&hot_key)).await? {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        sqlx::query("DELETE FROM ow_hot_prefetch_ranges WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=? AND state='deleting'")
            .bind(self.id.as_bytes().as_slice()).bind(source_hash).bind(key.start).bind(key.length).execute(&self.pool).await?;
        super::observability::prefetch(
            if expired_only { "expired" } else { "evicted" },
            key.length,
        );
        Ok(true)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/prefetch_cache.rs"]
mod tests;
