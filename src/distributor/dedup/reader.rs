//! Reader configuration for the deduplicated storage backend.

use std::sync::Arc;
use std::time::Duration;

use axum::http::Uri;
use object_store::{
    aws::AmazonS3Builder, path::Path, prefix::PrefixStore, ClientOptions, ObjectStore,
};
use tokio::sync::Semaphore;

use crate::distributor::dedup::{
    catalog::Catalog, hot_cache::HotHandle, hot_settings::HotSettings, integrity::IntegrityPolicy,
    signed::SignedUrls,
};

pub struct Reader {
    pub catalog: Catalog,
    pub store: Arc<dyn ObjectStore>,
    pub signed: Option<SignedUrls>,
    pub requests: Arc<Semaphore>,
    pub max_range_bytes: u64,
    pub plan_budget_bytes: usize,
    pub layout_max_bytes: usize,
    pub layout_max_checkpoints: usize,
    pub window_elements: usize,
    pub lease_ttl: Duration,
    pub lease_heartbeat: Duration,
    pub lease_idle: Duration,
    pub planning_slots: Arc<Semaphore>,
    pub max_blurhash_bytes: u64,
    pub hot: Option<Arc<HotHandle>>,
    pub integrity: Arc<IntegrityPolicy>,
    pub lookahead: super::lookahead::Settings,
}

impl Reader {
    pub async fn from_env() -> anyhow::Result<Option<Arc<Self>>> {
        match std::env::var("OW_DISTRIBUTOR_DEDUP_ENABLED").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("0") => return Ok(None),
            Ok("1") => {}
            _ => anyhow::bail!("OW_DISTRIBUTOR_DEDUP_ENABLED must be 0 or 1"),
        }
        fn required(name: &str) -> anyhow::Result<String> {
            let value =
                std::env::var(name).map_err(|_| anyhow::anyhow!("{name} must be configured"))?;
            if value.is_empty() {
                anyhow::bail!("{name} must not be empty");
            }
            Ok(value)
        }
        fn required_bounded_setting(name: &str, maximum: usize) -> anyhow::Result<usize> {
            let value = required(name)?
                .parse()
                .map_err(|_| anyhow::anyhow!("{name} must be an integer"))?;
            if value == 0 || value > maximum {
                anyhow::bail!("{name} must be between 1 and {maximum}");
            }
            Ok(value)
        }
        // Validate every bound before opening the database or S3. The second
        // argument is a safety ceiling, never a fallback for missing config.
        let concurrency = required_bounded_setting("OW_DISTRIBUTOR_MAX_ARCHIVE_READERS", 64)?;
        let integrity_percent: u8 = required("OW_DISTRIBUTOR_CHUNK_VERIFY_PERCENT")?
            .parse()
            .map_err(|_| {
                anyhow::anyhow!(
                    "OW_DISTRIBUTOR_CHUNK_VERIFY_PERCENT must be an integer from 0 to 100"
                )
            })?;
        if integrity_percent > 100 {
            anyhow::bail!("OW_DISTRIBUTOR_CHUNK_VERIFY_PERCENT must be from 0 to 100");
        }
        let integrity_concurrency =
            required_bounded_setting("OW_DISTRIBUTOR_CHUNK_VERIFY_CONCURRENCY", 64)?;
        let integrity = Arc::new(IntegrityPolicy::new(
            integrity_percent,
            integrity_concurrency,
        )?);
        let chunk_lookup_batch = required_bounded_setting(
            "OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH",
            super::catalog::MAX_CHUNK_LOOKUP_BATCH,
        )?;
        let max_range_bytes =
            required_bounded_setting("OW_DISTRIBUTOR_MAX_RANGE_BYTES", 16 * 1024 * 1024)? as u64;
        let lookahead_chunks = required_bounded_setting("OW_DISTRIBUTOR_READ_AHEAD_CHUNKS", 4096)?;
        let lookahead_window_bytes =
            required_bounded_setting("OW_DISTRIBUTOR_READ_AHEAD_WINDOW_BYTES", 64 * 1024 * 1024)?;
        let lookahead_concurrency =
            required_bounded_setting("OW_DISTRIBUTOR_READ_AHEAD_CONCURRENCY", 16)?;
        let lookahead_budget =
            required_bounded_setting("OW_DISTRIBUTOR_READ_AHEAD_TOTAL_BYTES", 1024 * 1024 * 1024)?;
        if lookahead_window_bytes < max_range_bytes as usize
            || lookahead_budget < lookahead_window_bytes
        {
            anyhow::bail!("OW_DISTRIBUTOR_READ_AHEAD_TOTAL_BYTES must be at least OW_DISTRIBUTOR_READ_AHEAD_WINDOW_BYTES, which must be at least OW_DISTRIBUTOR_MAX_RANGE_BYTES");
        }
        let lookahead = super::lookahead::Settings::new(
            lookahead_chunks,
            lookahead_window_bytes,
            lookahead_concurrency,
            max_range_bytes,
            lookahead_budget,
            required_bounded_setting("OW_DISTRIBUTOR_SHARED_RANGE_BYTES", 1024 * 1024 * 1024)?
                as u64,
            Duration::from_secs(required_bounded_setting(
                "OW_DISTRIBUTOR_SHARED_RANGE_IDLE_SECONDS",
                86400,
            )? as u64),
        )?;
        super::observability::lookahead_capacity(lookahead_budget as u64);
        super::observability::range_cache_gauges(&lookahead.shared_ranges());
        let plan_budget_bytes =
            required_bounded_setting("OW_DISTRIBUTOR_PLAN_BYTES", 128 * 1024 * 1024)?;
        let layout_max_bytes =
            required_bounded_setting("OW_DISTRIBUTOR_LAYOUT_MAX_BYTES", 16_777_215)?;
        let layout_max_checkpoints =
            required_bounded_setting("OW_DISTRIBUTOR_LAYOUT_MAX_CHECKPOINTS", 1_000_000)?;
        let window_elements = required_bounded_setting("OW_DISTRIBUTOR_WINDOW_ELEMENTS", 4096)?;
        let lease_ttl = Duration::from_secs(required_bounded_setting(
            "OW_DISTRIBUTOR_MANIFEST_LEASE_SECONDS",
            3600,
        )? as u64);
        let lease_heartbeat = Duration::from_secs(required_bounded_setting(
            "OW_DISTRIBUTOR_MANIFEST_HEARTBEAT_SECONDS",
            1200,
        )? as u64);
        let lease_idle = Duration::from_secs(required_bounded_setting(
            "OW_DISTRIBUTOR_MANIFEST_IDLE_SECONDS",
            86400,
        )? as u64);
        if lease_heartbeat
            .checked_mul(3)
            .is_none_or(|value| value > lease_ttl)
        {
            anyhow::bail!("manifest lease duration must cover at least three heartbeat intervals");
        }
        if lease_idle < lease_ttl {
            anyhow::bail!("manifest idle timeout must cover a lease duration");
        }
        let max_blurhash_bytes =
            required_bounded_setting("OW_DISTRIBUTOR_BLURHASH_MAX_BYTES", 32 * 1024 * 1024)? as u64;
        let signed_url_seconds =
            required_bounded_setting("OW_DISTRIBUTOR_SIGNED_URL_SECONDS", 300)? as u32;
        let s3_timeout_seconds =
            required_bounded_setting("OW_DISTRIBUTOR_S3_TIMEOUT_SECONDS", 3600)? as u64;
        let s3_idle_timeout_seconds =
            required_bounded_setting("OW_DISTRIBUTOR_S3_IDLE_TIMEOUT_SECONDS", 3600)? as u64;
        if s3_idle_timeout_seconds > s3_timeout_seconds {
            anyhow::bail!("S3 idle timeout must not exceed the request timeout");
        }
        let database_url = required("OW_DISTRIBUTOR_DATABASE_URL")?;
        let database_name = required("OW_DISTRIBUTOR_DATABASE_NAME")?;
        let endpoint = required("OW_DISTRIBUTOR_S3_ENDPOINT")?;
        let bucket = required("OW_DISTRIBUTOR_S3_BUCKET")?;
        let hot_settings = HotSettings::from_env(&bucket)?;
        // Empty means the bucket root, but must be explicitly configured.
        let prefix = std::env::var("OW_DISTRIBUTOR_S3_PREFIX")?;
        let region = required("OW_DISTRIBUTOR_S3_REGION")?;
        let access = required("OW_DISTRIBUTOR_S3_ACCESS_KEY")?;
        let secret = required("OW_DISTRIBUTOR_S3_SECRET_KEY")?;
        let uri: Uri = endpoint.parse()?;
        let allow_http = uri.scheme_str() == Some("http")
            && matches!(uri.host(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if uri.authority().is_none()
            || uri.query().is_some()
            || endpoint.contains('@')
            || (uri.scheme_str() != Some("https") && !allow_http)
        {
            anyhow::bail!("S3 endpoint must use HTTPS or local HTTP");
        }
        if !prefix.is_empty()
            && (prefix.starts_with('/') || prefix.ends_with('/') || Path::parse(&prefix).is_err())
        {
            anyhow::bail!("invalid S3 prefix");
        }
        let bound_bucket = if prefix.is_empty() {
            bucket.clone()
        } else {
            format!("{bucket}/{prefix}")
        };
        let catalog = Catalog::connect(
            &database_url,
            &database_name,
            &endpoint,
            &bound_bucket,
            &region,
            chunk_lookup_batch,
        )
        .await?;
        let credentials =
            s3::creds::Credentials::new(Some(&access), Some(&secret), None, None, None)?;
        let signer_bucket = s3::Bucket::new(
            &bucket,
            s3::Region::Custom {
                endpoint: endpoint.clone(),
                region: region.clone(),
            },
            credentials,
        )?
        .with_path_style();
        let signed = SignedUrls::new(signer_bucket, prefix.clone(), signed_url_seconds)?;
        let store = AmazonS3Builder::new()
            .with_endpoint(&endpoint)
            .with_bucket_name(&bucket)
            .with_region(region)
            .with_access_key_id(access)
            .with_secret_access_key(secret)
            .with_client_options(
                ClientOptions::new().with_timeout(Duration::from_secs(s3_timeout_seconds)),
            )
            .with_allow_http(allow_http)
            .with_http_connector(super::s3_idle::IdleConnector(Duration::from_secs(
                s3_idle_timeout_seconds,
            )))
            .with_virtual_hosted_style_request(false)
            .build()?;
        let store: Arc<dyn ObjectStore> = if prefix.is_empty() {
            Arc::new(store)
        } else {
            Arc::new(PrefixStore::new(store, prefix))
        };
        let store = crate::shared::s3_telemetry::instrument(store, &endpoint, &bucket, "primary")?;
        if let Some(prefetch) = hot_settings
            .as_ref()
            .and_then(|settings| settings.prefetch.as_ref())
        {
            if prefetch.inflight_bytes < max_range_bytes as usize
                || prefetch.max_ahead_bytes < max_range_bytes
                || prefetch.min_rate.saturating_mul(prefetch.horizon_seconds) < max_range_bytes
            {
                anyhow::bail!("prefetch memory, horizon and ahead limit must accommodate one maximum S3 range");
            }
        }
        let hot = hot_settings
            .map(|settings| HotHandle::start(settings, store.clone(), lookahead.shared_ranges()));
        Ok(Some(Arc::new(Self {
            catalog,
            store,
            signed: Some(signed),
            requests: Arc::new(Semaphore::new(concurrency)),
            max_range_bytes,
            plan_budget_bytes,
            layout_max_bytes,
            layout_max_checkpoints,
            window_elements,
            lease_ttl,
            lease_heartbeat,
            lease_idle,
            planning_slots: Arc::new(Semaphore::new(concurrency)),
            max_blurhash_bytes,
            hot,
            integrity,
            lookahead,
        })))
    }
}
