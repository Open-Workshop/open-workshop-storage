//! Bounded background promotion and eviction for the hot S3 cache.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use object_store::{aws::AmazonS3Builder, ClientOptions, ObjectStore, ObjectStoreExt};
use sqlx::{mysql::MySqlPoolOptions, MySqlPool, Row};
use tokio::sync::{mpsc, RwLock};

use super::{
    hot_events::Event,
    hot_ledger::{Ledger, LedgerError, WriterLease},
    hot_pack::{self, Builder, Index, NewPackKey, Pack, PackError, SourceRange},
    hot_popularity::Popularity,
    hot_settings::HotSettings,
    stream::HotRead,
};

pub struct HotCache {
    store: Arc<dyn ObjectStore>,
    index: Arc<Index>,
    events: mpsc::Sender<Event>,
    timeout: Duration,
    prefetch: Arc<RwLock<Option<Arc<super::prefetch_cache::PrefetchCache>>>>,
}

/// Keeps cold delivery available while the optional cache is unavailable and
/// retries connecting without blocking the Distributor's startup or requests.
pub struct HotHandle {
    current: RwLock<Option<Arc<HotCache>>>,
}

impl HotHandle {
    /// Use an already initialized cache, e.g. when the application supplies
    /// its own isolated stores and database pool.
    pub fn from_cache(cache: Arc<HotCache>) -> Arc<Self> {
        Arc::new(Self {
            current: RwLock::new(Some(cache)),
        })
    }

    pub fn start(
        settings: HotSettings,
        cold: Arc<dyn ObjectStore>,
        shared: Arc<super::shared_ranges::SharedRanges>,
    ) -> Arc<Self> {
        let handle = Arc::new(Self {
            current: RwLock::new(None),
        });
        let weak = Arc::downgrade(&handle);
        tokio::spawn(async move {
            loop {
                let Some(handle) = weak.upgrade() else { break };
                let active = handle
                    .current
                    .read()
                    .await
                    .as_ref()
                    .is_some_and(|cache| !cache.events.is_closed());
                if !active {
                    *handle.current.write().await = None;
                    let result = Self::connect(&settings, cold.clone(), shared.clone()).await;
                    match result {
                        Ok(cache) => {
                            *handle.current.write().await = Some(cache);
                            tracing::info!("hot cache connected");
                        }
                        Err(error) => {
                            tracing::warn!(%error, "hot cache unavailable; using primary storage")
                        }
                    }
                }
                drop(handle);
                tokio::time::sleep(Duration::from_secs(settings.flush_interval_seconds)).await;
            }
        });
        handle
    }

    async fn connect(
        settings: &HotSettings,
        cold: Arc<dyn ObjectStore>,
        shared: Arc<super::shared_ranges::SharedRanges>,
    ) -> anyhow::Result<Arc<HotCache>> {
        let timeout = Duration::from_secs(settings.request_timeout_seconds);
        let pool = MySqlPoolOptions::new()
            .max_connections(settings.database_connections)
            .acquire_timeout(timeout)
            .connect(&settings.database_url)
            .await?;
        let store = AmazonS3Builder::new()
            .with_endpoint(&settings.endpoint)
            .with_bucket_name(&settings.bucket)
            .with_region(&settings.region)
            .with_access_key_id(&settings.access_key)
            .with_secret_access_key(&settings.secret_key)
            .with_client_options(ClientOptions::new().with_timeout(timeout))
            .with_allow_http(settings.endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(false)
            .build()?;
        let store = crate::shared::s3_telemetry::instrument(
            Arc::new(store),
            &settings.endpoint,
            &settings.bucket,
            "hot",
        )?;
        HotCache::start(settings.clone(), pool, cold, store, shared).await
    }

    pub async fn current(&self) -> Option<Arc<HotCache>> {
        self.current.read().await.clone()
    }
}

impl HotCache {
    /// The passed MySQL pool and S3 store must be dedicated to this configured
    /// cache. Request paths never wait for the background event channel.
    pub async fn start(
        settings: HotSettings,
        pool: MySqlPool,
        cold: Arc<dyn ObjectStore>,
        hot: Arc<dyn ObjectStore>,
        shared: Arc<super::shared_ranges::SharedRanges>,
    ) -> anyhow::Result<Arc<Self>> {
        let row = sqlx::query("SELECT DATABASE() AS name")
            .fetch_one(&pool)
            .await?;
        let actual: Option<String> = row.try_get("name")?;
        if actual.as_deref() != Some(settings.database_name.as_str()) {
            anyhow::bail!("hot database name does not match configured database");
        }
        let identity = serde_json::to_string(&(
            &settings.endpoint,
            &settings.bucket,
            settings.prefix.as_ref(),
            &settings.region,
        ))?;
        let bucket_scope =
            serde_json::to_string(&(settings.endpoint.trim_end_matches('/'), &settings.bucket))?;
        let ledger = Ledger::open_scoped(
            pool.clone(),
            settings.cache_id,
            &identity,
            &bucket_scope,
            settings.max_bytes,
        )
        .await?;
        let mut lease = ledger.acquire_writer().await?;
        let index = Arc::new(load_index(&ledger, &settings).await?);
        lease.assert_held().await?;
        let promotion_shared = shared.clone();
        let prefetch = Arc::new(RwLock::new(None));
        if let Some(config) = settings.prefetch.clone() {
            let weak = Arc::downgrade(&prefetch);
            let prefetch_pool = pool.clone();
            let prefetch_cold = cold.clone();
            let prefetch_hot = hot.clone();
            let prefix = settings.prefix.clone();
            let id = settings.cache_id;
            let timeout = Duration::from_secs(settings.request_timeout_seconds);
            let interval = Duration::from_secs(config.maintenance_seconds);
            tokio::spawn(async move {
                loop {
                    let Some(holder) = weak.upgrade() else { break };
                    let active = holder.read().await.as_ref().is_some_and(
                        |cache: &Arc<super::prefetch_cache::PrefetchCache>| cache.is_active(),
                    );
                    if !active {
                        *holder.write().await = None;
                        match super::prefetch_cache::PrefetchCache::start(
                            config.clone(),
                            super::prefetch_cache::PrefetchInputs {
                                id,
                                pool: prefetch_pool.clone(),
                                cold: prefetch_cold.clone(),
                                hot: prefetch_hot.clone(),
                                prefix: prefix.clone(),
                                hot_timeout: timeout,
                                shared: shared.clone(),
                            },
                        )
                        .await
                        {
                            Ok(cache) => {
                                *holder.write().await = Some(cache);
                                tracing::info!("archive prefetch connected");
                            }
                            Err(error) => tracing::warn!(%error, "archive prefetch unavailable"),
                        }
                    }
                    drop(holder);
                    tokio::time::sleep(interval).await;
                }
            });
        }
        let (events, receiver) = mpsc::channel(settings.queue_capacity);
        let cache = Arc::new(Self {
            store: hot.clone(),
            index: index.clone(),
            events,
            timeout: Duration::from_secs(settings.request_timeout_seconds),
            prefetch,
        });
        let worker = Worker {
            settings,
            pool,
            cold,
            shared: promotion_shared,
            hot,
            ledger,
            lease: Some(lease),
            index,
            receiver,
            popularity: None,
            builder: None,
            pending: 0,
        };
        tokio::spawn(async move {
            if let Err(error) = worker.run().await {
                tracing::error!(%error, "hot cache worker stopped");
            }
        });
        Ok(cache)
    }

    pub async fn read_context(&self) -> HotRead {
        HotRead {
            store: self.store.clone(),
            index: self.index.clone(),
            events: Some(self.events.clone()),
            timeout: self.timeout,
            prefetch: self.prefetch.read().await.clone(),
        }
    }

    pub fn observe(&self, source: SourceRange) {
        if self.events.try_send(Event::Observe(source)).is_err() {
            super::observability::dropped("observe");
        }
    }

    pub fn observe_direct(&self, source: SourceRange) {
        if self.events.try_send(Event::ObserveDirect(source)).is_err() {
            super::observability::dropped("observe");
        }
    }
}

struct Worker {
    settings: HotSettings,
    pool: MySqlPool,
    cold: Arc<dyn ObjectStore>,
    shared: Arc<super::shared_ranges::SharedRanges>,
    hot: Arc<dyn ObjectStore>,
    ledger: Ledger,
    lease: Option<WriterLease>,
    index: Arc<Index>,
    receiver: mpsc::Receiver<Event>,
    popularity: Option<Popularity>,
    builder: Option<Builder>,
    pending: usize,
}

async fn load_index(ledger: &Ledger, settings: &HotSettings) -> Result<Index, LedgerError> {
    let start = Instant::now();
    let result = ledger
        .load_index(settings.max_hits_per_range, settings.max_index_entries)
        .await;
    super::observability::index_update("load", start.elapsed(), result.is_ok());
    result
}

impl Worker {
    async fn ensure_lease(&mut self) -> anyhow::Result<()> {
        if let Some(lease) = &mut self.lease {
            if lease.assert_held().await.is_ok() {
                return Ok(());
            }
        }
        self.invalidate_index();
        let mut lease = self.ledger.acquire_writer().await?;
        let index = load_index(&self.ledger, &self.settings).await?;
        lease.assert_held().await?;
        self.index.restore(index);
        self.lease = Some(lease);
        Ok(())
    }

    /// The transaction may have committed even if its acknowledgement was lost.
    /// Readers fall through to primary storage until a validated reload succeeds.
    fn invalidate_index(&mut self) {
        self.lease = None;
        self.index.reset();
    }

    fn committed<T, E: Into<anyhow::Error>>(&mut self, result: Result<T, E>) -> anyhow::Result<T> {
        result.map_err(|error| {
            self.invalidate_index();
            error.into()
        })
    }

    async fn retire(&mut self, id: uuid::Uuid) -> anyhow::Result<Vec<SourceRange>> {
        let start = Instant::now();
        let sources = self
            .ledger
            .pack_sources(id, self.settings.max_index_entries)
            .await;
        let result = self
            .committed(sources)
            .inspect(|sources| self.index.remove_pack(id, sources));
        super::observability::index_update("retire", start.elapsed(), result.is_ok());
        result
    }

    async fn delete_claimed(
        &mut self,
        pack: super::hot_ledger::RecoveryPack,
    ) -> anyhow::Result<()> {
        self.ensure_lease().await?;
        match tokio::time::timeout(
            Duration::from_secs(self.settings.request_timeout_seconds),
            self.hot.delete(&pack.object_key),
        )
        .await?
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        self.ensure_lease().await?;
        self.ledger.release_after_delete(pack.id).await?;
        Ok(())
    }

    async fn evict_one(&mut self) -> anyhow::Result<bool> {
        self.ensure_lease().await?;
        let claim = self.ledger.claim_lru().await;
        let Some(pack) = self.committed(claim)? else {
            return Ok(false);
        };
        self.retire(pack.id).await?;
        self.delete_claimed(pack).await?;
        Ok(true)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        if self.pending == 0 {
            return Ok(());
        }
        let old = self
            .builder
            .replace(Builder::new(
                self.settings.max_pack_bytes,
                self.settings.max_pack_entries,
            )?)
            .ok_or_else(|| anyhow::anyhow!("hot pack builder missing"))?;
        self.pending = 0;
        let pack: Pack = old.seal()?;
        let result = self.persist_pack(&pack).await;
        if !matches!(result, Ok(true)) {
            if let Some(popularity) = &self.popularity {
                for entry in &pack.entries {
                    popularity.forget(&entry.source).await?;
                }
            }
        }
        result.map(|_| ())
    }

    async fn persist_pack(&mut self, pack: &Pack) -> anyhow::Result<bool> {
        self.ensure_lease().await?;
        while self.index.len().saturating_add(pack.entries.len()) > self.settings.max_index_entries
        {
            if !self.evict_one().await? {
                return Ok(false);
            }
        }
        let key = NewPackKey::allocate(&self.settings.prefix);
        loop {
            match self.ledger.reserve(&key, pack.bytes.len() as u64).await {
                Ok(()) => break,
                Err(LedgerError::Capacity) => {
                    if !self.evict_one().await? {
                        return Ok(false);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        let id = key.id();
        // An error leaves a pending reservation for safe recovery; never
        // release space while a possibly successful PUT has not been reconciled.
        self.ensure_lease().await?;
        let path = tokio::time::timeout(
            Duration::from_secs(self.settings.request_timeout_seconds),
            hot_pack::upload_new(self.hot.as_ref(), key, pack),
        )
        .await??;
        self.ensure_lease().await?;
        let published = self.ledger.publish(id, pack).await;
        if !self.committed(published)? {
            anyhow::bail!("hot pack reservation disappeared before publication");
        }
        let start = Instant::now();
        let applied = self.index.publish(id, path, pack);
        super::observability::index_update("publish", start.elapsed(), applied.is_ok());
        self.committed(applied)?;
        Ok(true)
    }

    async fn promote(&mut self, source: SourceRange, bytes: &[u8]) -> anyhow::Result<()> {
        if source.length == 0
            || source.length > self.settings.max_pack_bytes as u64
            || source.offset.checked_add(source.length).is_none()
        {
            return Ok(());
        }
        if self.index.contains(&source) {
            return Ok(());
        }
        if self
            .builder
            .as_ref()
            .is_some_and(|builder| builder.contains_source(&source))
        {
            return Ok(());
        }
        if bytes.len() as u64 != source.length {
            anyhow::bail!("shared promotion range has an unexpected length");
        }
        let result = self
            .builder
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("hot pack builder missing"))?
            .add(source.clone(), bytes);
        match result {
            Ok(_) => self.pending += 1,
            Err(PackError::Capacity) if self.pending > 0 => {
                self.flush().await?;
                self.builder
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("hot pack builder missing"))?
                    .add(source, bytes)?;
                self.pending += 1;
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    async fn handle_batch(&mut self, first: Event) -> anyhow::Result<()> {
        let mut events = vec![first];
        while events.len() < self.settings.demand_batch_size {
            match self.receiver.try_recv() {
                Ok(event) => events.push(event),
                Err(_) => break,
            }
        }
        let mut demand = Vec::new();
        let mut direct = Vec::new();
        let mut hits = Vec::new();
        let mut invalid = Vec::new();
        let mut available = Vec::new();
        for event in events {
            match event {
                Event::Observe(source)
                    if source.length > 0
                        && source.length <= self.settings.max_pack_bytes as u64
                        && source.offset.checked_add(source.length).is_some() =>
                {
                    demand.push(source)
                }
                Event::Observe(_) => {}
                Event::ObserveDirect(source)
                    if source.length > 0
                        && source.length <= self.settings.max_pack_bytes as u64
                        && source.offset.checked_add(source.length).is_some() =>
                {
                    direct.push(source.clone());
                    demand.push(source);
                }
                Event::ObserveDirect(_) => {}
                Event::Hit(id) => hits.push(id),
                Event::Available(range) => available.push(range),
                Event::Invalid(id) => invalid.push(id),
            }
        }
        self.ledger.record_hit_events(&hits).await?;
        for id in invalid {
            self.discard_invalid(id).await?;
        }
        let ready = self
            .popularity
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("popularity state missing"))?
            .observe_many(&demand)
            .await?;
        for source in ready.into_iter().filter(|s| direct.contains(s)) {
            if self.index.contains(&source) {
                continue;
            }
            let Ok(path) = object_store::path::Path::parse(&source.object_key) else {
                continue;
            };
            let fetched = tokio::time::timeout(
                Duration::from_secs(self.settings.request_timeout_seconds),
                self.cold
                    .get_range(&path, source.offset..source.offset + source.length),
            )
            .await;
            if let Ok(Ok(bytes)) = fetched {
                if bytes.len() as u64 == source.length {
                    self.promote(source, &bytes).await?;
                }
            }
        }
        for range in available {
            self.promote_available(range).await?;
        }
        Ok(())
    }

    async fn promote_available(&mut self, range: SourceRange) -> anyhow::Result<()> {
        let key = super::shared_ranges::Key {
            object: range.object_key.clone(),
            start: range.offset,
            length: range.length,
        };
        let cached = self.shared.get_cached(&key).await;
        super::observability::promotion_read(cached.is_some());
        let Some(bytes) = cached else {
            return Ok(());
        };
        let mut after = None;
        loop {
            let ready = self
                .popularity
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("popularity state missing"))?
                .eligible_inside(&range, after, self.settings.demand_batch_size as u64)
                .await?;
            if ready.is_empty() {
                break;
            }
            after = ready.last().map(|source| (source.offset, source.length));
            for source in ready {
                let start = usize::try_from(source.offset - range.offset)?;
                let length = usize::try_from(source.length)?;
                let end = start
                    .checked_add(length)
                    .ok_or_else(|| anyhow::anyhow!("promotion range overflow"))?;
                let Some(slice) = bytes.get(start..end) else {
                    continue;
                };
                self.promote(source, slice).await?;
            }
        }
        Ok(())
    }

    async fn discard_invalid(&mut self, id: uuid::Uuid) -> anyhow::Result<()> {
        self.ensure_lease().await?;
        let marked = self.ledger.mark_deleting(id).await;
        if self.committed(marked)? {
            let affected = self.retire(id).await?;
            if let Some(popularity) = &self.popularity {
                for source in affected {
                    popularity.forget(&source).await?;
                }
            }
            if let Some(pack) = self.ledger.recovery_one(id).await? {
                self.delete_claimed(pack).await?;
            }
        }
        Ok(())
    }

    async fn recover(&mut self) -> anyhow::Result<()> {
        self.ensure_lease().await?;
        let packs = self
            .ledger
            .recovery_ready(
                self.settings.recovery_grace_seconds,
                self.settings.recovery_batch_size,
            )
            .await?;
        // Pending and deleting packs were never visible at startup. Live
        // transitions already retired their placements before S3 deletion.
        for pack in packs {
            self.delete_claimed(pack).await?;
        }
        Ok(())
    }

    async fn run(mut self) -> anyhow::Result<()> {
        self.popularity = Some(
            Popularity::new(
                self.pool.clone(),
                self.settings.cache_id,
                self.settings.max_candidates,
                self.settings.promotion_threshold,
                Duration::from_secs(self.settings.popularity_window_seconds),
            )
            .await?,
        );
        self.builder = Some(Builder::new(
            self.settings.max_pack_bytes,
            self.settings.max_pack_entries,
        )?);
        let mut timer =
            tokio::time::interval(Duration::from_secs(self.settings.flush_interval_seconds));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let outcome: anyhow::Result<bool> = tokio::select! {
                event = self.receiver.recv() => match event {
                    Some(event) => self.handle_batch(event).await.map(|()| false),
                    None => { self.flush().await?; Ok(true) }
                },
                _ = timer.tick() => async {
                    super::observability::hot_writer(self.index.len(), self.receiver.len());
                    self.recover().await?;
                    self.flush().await?;
                    if std::env::var_os("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").is_some() {
                        match tokio::time::timeout(Duration::from_secs(self.settings.request_timeout_seconds), self.ledger.usage()).await {
                            Ok(Ok(states)) => super::observability::hot_usage(self.settings.max_bytes, &states),
                            Ok(Err(error)) => tracing::warn!(%error, "hot cache metrics unavailable"),
                            Err(_) => tracing::warn!("hot cache metrics timed out"),
                        }
                    }
                    Ok(false)
                }.await
            };
            match outcome {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%error, "hot cache worker will retry");
                    tokio::time::sleep(Duration::from_secs(self.settings.flush_interval_seconds))
                        .await;
                }
            }
        }
    }
}
