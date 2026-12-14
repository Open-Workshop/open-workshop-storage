//! Bounded background promotion and eviction for the hot S3 cache.
use std::{collections::HashMap, sync::Arc, time::Duration};

use object_store::{aws::AmazonS3Builder, path::Path, ClientOptions, ObjectStore, ObjectStoreExt};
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
    index: Arc<RwLock<Arc<Index>>>,
    events: mpsc::Sender<Event>,
    timeout: Duration,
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

    pub fn start(settings: HotSettings, cold: Arc<dyn ObjectStore>) -> Arc<Self> {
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
                    let result = Self::connect(&settings, cold.clone()).await;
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
        HotCache::start(settings.clone(), pool, cold, store).await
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
        let lease = ledger.acquire_writer().await?;
        let index = Arc::new(RwLock::new(Arc::new(
            ledger
                .load_index(settings.max_hits_per_range, settings.max_index_entries)
                .await?,
        )));
        let (events, receiver) = mpsc::channel(settings.queue_capacity);
        let cache = Arc::new(Self {
            store: hot.clone(),
            index: index.clone(),
            events,
            timeout: Duration::from_secs(settings.request_timeout_seconds),
        });
        let worker = Worker {
            settings,
            pool,
            cold,
            hot,
            ledger,
            lease: Some(lease),
            index,
            receiver,
            popularity: None,
            builder: None,
            pending: 0,
            hits: HashMap::new(),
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
            index: self.index.read().await.clone(),
            events: Some(self.events.clone()),
            timeout: self.timeout,
        }
    }

    pub fn observe(&self, source: SourceRange) {
        if self.events.try_send(Event::Observe(source)).is_err() {
            super::observability::dropped("observe");
        }
    }
}

struct Worker {
    settings: HotSettings,
    pool: MySqlPool,
    cold: Arc<dyn ObjectStore>,
    hot: Arc<dyn ObjectStore>,
    ledger: Ledger,
    lease: Option<WriterLease>,
    index: Arc<RwLock<Arc<Index>>>,
    receiver: mpsc::Receiver<Event>,
    popularity: Option<Popularity>,
    builder: Option<Builder>,
    pending: usize,
    hits: HashMap<uuid::Uuid, u64>,
}

impl Worker {
    async fn ensure_lease(&mut self) -> anyhow::Result<()> {
        if let Some(lease) = &mut self.lease {
            if lease.assert_held().await.is_ok() {
                return Ok(());
            }
        }
        self.lease = None;
        self.lease = Some(self.ledger.acquire_writer().await?);
        self.refresh().await?;
        Ok(())
    }

    async fn refresh(&self) -> anyhow::Result<()> {
        let index = self
            .ledger
            .load_index(
                self.settings.max_hits_per_range,
                self.settings.max_index_entries,
            )
            .await?;
        *self.index.write().await = Arc::new(index);
        Ok(())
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
        self.flush_hits().await?;
        let Some(pack) = self.ledger.claim_lru().await? else {
            return Ok(false);
        };
        self.refresh().await?;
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
        while self
            .index
            .read()
            .await
            .len()
            .saturating_add(pack.entries.len())
            > self.settings.max_index_entries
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
        tokio::time::timeout(
            Duration::from_secs(self.settings.request_timeout_seconds),
            hot_pack::upload_new(self.hot.as_ref(), key, pack),
        )
        .await??;
        self.ensure_lease().await?;
        if !self.ledger.publish(id, pack).await? {
            anyhow::bail!("hot pack reservation disappeared before publication");
        }
        self.refresh().await?;
        Ok(true)
    }

    async fn promote(&mut self, source: SourceRange) -> anyhow::Result<()> {
        if source.length == 0
            || source.length > self.settings.max_pack_bytes as u64
            || source.offset.checked_add(source.length).is_none()
        {
            return Ok(());
        }
        if self.index.read().await.get(&source).is_some() {
            return Ok(());
        }
        if self
            .builder
            .as_ref()
            .is_some_and(|builder| builder.contains_source(&source))
        {
            return Ok(());
        }
        let path = match Path::parse(&source.object_key) {
            Ok(path) => path,
            Err(_) => {
                self.popularity
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("popularity state missing"))?
                    .forget(&source)
                    .await?;
                return Ok(());
            }
        };
        let result = tokio::time::timeout(
            Duration::from_secs(self.settings.request_timeout_seconds),
            self.cold
                .get_range(&path, source.offset..source.offset + source.length),
        )
        .await;
        let bytes = match result {
            Ok(Ok(bytes)) if bytes.len() as u64 == source.length => bytes,
            _ => {
                self.popularity
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("popularity state missing"))?
                    .forget(&source)
                    .await?;
                return Ok(());
            }
        };
        let result = self
            .builder
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("hot pack builder missing"))?
            .add(source.clone(), &bytes);
        match result {
            Ok(_) => self.pending += 1,
            Err(PackError::Capacity) if self.pending > 0 => {
                self.flush().await?;
                self.builder
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("hot pack builder missing"))?
                    .add(source, &bytes)?;
                self.pending += 1;
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    async fn observe_batch(&mut self, first: SourceRange) -> anyhow::Result<()> {
        let mut batch = vec![first];
        while batch.len() < self.settings.demand_batch_size {
            match self.receiver.try_recv() {
                Ok(Event::Observe(source)) => batch.push(source),
                Ok(Event::Hit(id)) => {
                    let count = self.hits.entry(id).or_default();
                    *count = count.saturating_add(1);
                }
                Ok(Event::Invalid(id)) => self.discard_invalid(id).await?,
                Err(_) => break,
            }
        }
        batch.retain(|source| {
            source.length > 0
                && source.length <= self.settings.max_pack_bytes as u64
                && source.offset.checked_add(source.length).is_some()
        });
        let ready = self
            .popularity
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("popularity state missing"))?
            .observe_many(&batch)
            .await?;
        for source in ready {
            self.promote(source).await?;
        }
        Ok(())
    }

    async fn flush_hits(&mut self) -> anyhow::Result<()> {
        if self.hits.is_empty() {
            return Ok(());
        }
        let hits: Vec<_> = self.hits.drain().collect();
        self.ledger.record_hits(&hits).await?;
        Ok(())
    }

    async fn discard_invalid(&mut self, id: uuid::Uuid) -> anyhow::Result<()> {
        self.ensure_lease().await?;
        let affected = self.index.read().await.sources_for_pack(id);
        if self.ledger.mark_deleting(id).await? {
            self.refresh().await?;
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
        if !packs.is_empty() {
            self.refresh().await?;
        }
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
                    Some(Event::Observe(source)) => self.observe_batch(source).await.map(|()| false),
                    Some(Event::Hit(id)) => { let count = self.hits.entry(id).or_default(); *count = count.saturating_add(1); Ok(false) },
                    Some(Event::Invalid(id)) => self.discard_invalid(id).await.map(|()| false),
                    None => { self.flush_hits().await?; self.flush().await?; Ok(true) }
                },
                _ = timer.tick() => async {
                    self.ensure_lease().await?;
                    self.flush_hits().await?;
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
