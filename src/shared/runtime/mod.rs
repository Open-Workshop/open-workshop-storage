use crate::distributor::blurhash_cache::CoverMetadata;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::Message;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Request, Uri};
use bytes::Bytes;
use futures_util::FutureExt;
use http_body_util::Full;
use moka::future::Cache;
use opentelemetry::trace::{FutureExt as OtelFutureExt, SpanKind, Status, TraceContextExt, Tracer};
use opentelemetry::{global, Context, KeyValue};
use serde_json::{Map, Value};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinHandle;

use crate::distributor::blurhash_popularity::{PopularityConfig, PopularityReporter};
use crate::shared::auth;
use crate::shared::config::AppConfig;
use crate::shared::fs_utils::safe_path;
use crate::shared::http_client::build_hyper_client;
use crate::shared::limits::ConcurrencyLimiter;
use crate::shared::redis_store::{BlurhashCacheLookup, RedisBackend, RedisEventCallback};
use crate::shared::state::{
    new_job_state, state_event_payload, unix_time_seconds, JobState, WsClientHandle,
};

struct ListenerState {
    users: usize,
    task: Option<JoinHandle<()>>,
}

pub struct AppState {
    /// Archive preparation may outlive the requesting HTTP connection.
    pub archive_tasks: tokio_util::task::TaskTracker,
    pub config: Arc<AppConfig>,
    pub main_dir: PathBuf,
    pub manager_url: String,
    pub temp_dir: PathBuf,
    pub job_state: Arc<Mutex<HashMap<String, JobState>>>,
    pub job_meta: Arc<Mutex<HashMap<String, Value>>>,
    blurhash_cache: Option<Cache<String, CoverMetadata>>,
    pub blurhash_metadata_limit: Arc<Semaphore>,
    pub blurhash_compute_limit: Arc<Semaphore>,
    #[cfg(feature = "dedup-storage")]
    pub(crate) blurhash_flights: Arc<crate::distributor::blurhash_flights::Flights>,
    redis_backend: Option<Arc<RedisBackend>>,
    blurhash_redis_backend: Option<Arc<RedisBackend>>,
    blurhash_popularity: Option<PopularityReporter>,
    listener_state: Arc<Mutex<ListenerState>>,
    pub upload_limiter: ConcurrencyLimiter,
    pub download_limiter: ConcurrencyLimiter,
    pub repack_limiter: ConcurrencyLimiter,
    pub progress_push_interval: Duration,
}

impl AppState {
    pub fn new(config: AppConfig) -> anyhow::Result<Arc<Self>> {
        let main_dir = config.main_dir.clone();
        let temp_dir = main_dir.join("temp");
        std::fs::create_dir_all(&main_dir)?;
        std::fs::create_dir_all(main_dir.join("archive"))?;
        std::fs::create_dir_all(main_dir.join("resource"))?;
        std::fs::create_dir_all(main_dir.join("avatar"))?;
        std::fs::create_dir_all(&temp_dir)?;

        let blurhash_cache =
            if config.blurhash_cache_size == 0 || config.blurhash_cache_max_bytes == 0 {
                None
            } else {
                // Account conservatively for the key, value and Moka's indexing metadata.
                // The minimum weight also preserves the existing entry-count setting.
                let bytes = config.blurhash_cache_max_bytes as u64;
                let min_weight = bytes.div_ceil(config.blurhash_cache_size as u64).max(512);
                Some(
                    Cache::builder()
                        .max_capacity(bytes)
                        .weigher(move |key: &String, value: &CoverMetadata| {
                            let estimate =
                                key.capacity()
                                    .saturating_add(value.blurhash.capacity())
                                    .saturating_add(512) as u64;
                            estimate.max(min_weight).min(u32::MAX as u64) as u32
                        })
                        .build(),
                )
            };

        let redis_backend = match config.redis_url.as_deref() {
            Some(redis_url) if !redis_url.trim().is_empty() => Some(Arc::new(RedisBackend::new(
                redis_url,
                config.redis_prefix.clone(),
            )?)),
            _ => None,
        };
        let blurhash_redis_backend = match config.blurhash_redis_url.as_deref() {
            Some(url) if !url.trim().is_empty() => Some(Arc::new(RedisBackend::new(
                url,
                config.redis_prefix.clone(),
            )?)),
            _ => redis_backend.clone(),
        };
        let blurhash_popularity = match (&blurhash_redis_backend, &blurhash_cache) {
            (Some(redis), Some(_)) if tokio::runtime::Handle::try_current().is_ok() => {
                Some(PopularityReporter::start(
                    redis.clone(),
                    config.blurhash_cache_ttl_seconds,
                    PopularityConfig {
                        queue_capacity: config.blurhash_report_queue_capacity,
                        max_pending_keys: config.blurhash_report_max_pending,
                        batch_size: config.blurhash_report_batch_size,
                        max_touches_per_key: config.blurhash_report_max_touches,
                        interval_seconds: config.blurhash_report_interval_seconds,
                        timeout_seconds: config.blurhash_report_timeout_seconds,
                    },
                ))
            }
            _ => None,
        };

        Ok(Arc::new(Self {
            archive_tasks: tokio_util::task::TaskTracker::new(),
            main_dir,
            manager_url: config.manager_url.clone(),
            temp_dir,
            job_state: Arc::new(Mutex::new(HashMap::new())),
            job_meta: Arc::new(Mutex::new(HashMap::new())),
            blurhash_cache,
            blurhash_metadata_limit: Arc::new(Semaphore::new(8)),
            blurhash_compute_limit: Arc::new(Semaphore::new(config.blurhash_compute_concurrency)),
            #[cfg(feature = "dedup-storage")]
            blurhash_flights: Arc::new(crate::distributor::blurhash_flights::Flights::default()),
            redis_backend,
            blurhash_redis_backend,
            blurhash_popularity,
            listener_state: Arc::new(Mutex::new(ListenerState {
                users: 0,
                task: None,
            })),
            upload_limiter: ConcurrencyLimiter::new(config.transfer_upload_concurrency),
            download_limiter: ConcurrencyLimiter::new(config.transfer_download_concurrency),
            repack_limiter: ConcurrencyLimiter::new(config.transfer_repack_concurrency),
            progress_push_interval: Duration::from_millis(250),
            config: Arc::new(config),
        }))
    }

    pub fn new_job_state(&self) -> JobState {
        new_job_state()
    }

    pub fn job_dir(&self, job_id: &str) -> std::io::Result<PathBuf> {
        safe_path(&self.temp_dir, job_id)
    }
}

mod blurhash;
mod callback;
mod jobs;
