//! Explicit configuration of the Distributor's independent hot S3 cache.
use object_store::path::Path;

#[derive(Clone)]
pub struct HotSettings {
    pub cache_id: uuid::Uuid,
    pub database_url: String,
    pub database_name: String,
    pub database_connections: u32,
    pub endpoint: String,
    pub bucket: String,
    pub prefix: Path,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub max_bytes: u64,
    pub max_pack_bytes: usize,
    pub max_pack_entries: usize,
    pub max_index_entries: usize,
    pub max_hits_per_range: usize,
    pub promotion_threshold: u64,
    pub popularity_window_seconds: u64,
    pub max_candidates: u64,
    pub queue_capacity: usize,
    pub demand_batch_size: usize,
    pub request_timeout_seconds: u64,
    pub flush_interval_seconds: u64,
    pub recovery_grace_seconds: u64,
    pub recovery_batch_size: u32,
    pub prefetch: Option<super::prefetch_settings::PrefetchSettings>,
}

impl HotSettings {
    pub fn from_env(primary_bucket: &str) -> anyhow::Result<Option<Self>> {
        Self::from_lookup(primary_bucket, |key| std::env::var(key).ok())
    }

    fn from_lookup(
        primary_bucket: &str,
        mut lookup: impl FnMut(&str) -> Option<String>,
    ) -> anyhow::Result<Option<Self>> {
        fn required(
            f: &mut impl FnMut(&str) -> Option<String>,
            key: &str,
        ) -> anyhow::Result<String> {
            f(key)
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| anyhow::anyhow!("{key} must be configured"))
        }
        fn number(f: &mut impl FnMut(&str) -> Option<String>, key: &str) -> anyhow::Result<u64> {
            let value: u64 = required(f, key)?
                .parse()
                .map_err(|_| anyhow::anyhow!("{key} must be a positive integer"))?;
            if value == 0 {
                anyhow::bail!("{key} must be a positive integer");
            }
            Ok(value)
        }
        match required(&mut lookup, "OW_DISTRIBUTOR_HOT_ENABLED")?.as_str() {
            "0" => return Ok(None),
            "1" => {}
            _ => anyhow::bail!("OW_DISTRIBUTOR_HOT_ENABLED must be 0 or 1"),
        }
        let endpoint = required(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_ENDPOINT")?;
        let uri: axum::http::Uri = endpoint.parse()?;
        let local_http = uri.scheme_str() == Some("http")
            && matches!(uri.host(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if uri.authority().is_none()
            || uri.authority().is_some_and(|v| v.as_str().contains('@'))
            || uri.query().is_some()
            || !matches!(uri.path(), "" | "/")
            || (uri.scheme_str() != Some("https") && !local_http)
        {
            anyhow::bail!(
                "hot S3 endpoint must use HTTPS or local HTTP and have no credentials or path"
            );
        }
        let bucket = required(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_BUCKET")?;
        if bucket.eq_ignore_ascii_case(primary_bucket) {
            anyhow::bail!("hot bucket must differ from the primary bucket");
        }
        let prefix_value = required(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_PREFIX")?;
        let prefix = Path::parse(&prefix_value)?;
        let max_bytes = number(&mut lookup, "OW_DISTRIBUTOR_HOT_MAX_BYTES")?;
        let max_pack_bytes =
            usize::try_from(number(&mut lookup, "OW_DISTRIBUTOR_HOT_PACK_BYTES")?)?;
        if max_pack_bytes as u64 > max_bytes {
            anyhow::bail!("hot pack limit exceeds cache capacity");
        }
        let max_pack_entries =
            usize::try_from(number(&mut lookup, "OW_DISTRIBUTOR_HOT_PACK_ENTRIES")?)?;
        let max_index_entries =
            usize::try_from(number(&mut lookup, "OW_DISTRIBUTOR_HOT_INDEX_ENTRIES")?)?;
        let max_hits_per_range =
            usize::try_from(number(&mut lookup, "OW_DISTRIBUTOR_HOT_HITS_PER_RANGE")?)?;
        if max_pack_entries > max_index_entries || max_hits_per_range > max_index_entries {
            anyhow::bail!("hot pack/range limits exceed the index limit");
        }
        let database_connections = u32::try_from(number(
            &mut lookup,
            "OW_DISTRIBUTOR_HOT_DATABASE_CONNECTIONS",
        )?)?;
        if database_connections < 2 {
            anyhow::bail!("hot cache requires at least two database connections");
        }
        let request_timeout_seconds = number(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_TIMEOUT_SECONDS")?;
        let recovery_grace_seconds =
            number(&mut lookup, "OW_DISTRIBUTOR_HOT_RECOVERY_GRACE_SECONDS")?;
        if recovery_grace_seconds <= request_timeout_seconds {
            anyhow::bail!("hot cache recovery grace must exceed the S3 request timeout");
        }
        let queue_capacity =
            usize::try_from(number(&mut lookup, "OW_DISTRIBUTOR_HOT_QUEUE_CAPACITY")?)?;
        let demand_batch_size =
            usize::try_from(number(&mut lookup, "OW_DISTRIBUTOR_HOT_DEMAND_BATCH_SIZE")?)?;
        if demand_batch_size > queue_capacity || demand_batch_size > 1024 {
            anyhow::bail!("hot cache demand batch exceeds configured queue or safety limit");
        }
        Ok(Some(Self {
            cache_id: required(&mut lookup, "OW_DISTRIBUTOR_HOT_CACHE_ID")?.parse()?,
            database_url: required(&mut lookup, "OW_DISTRIBUTOR_HOT_DATABASE_URL")?,
            database_name: required(&mut lookup, "OW_DISTRIBUTOR_HOT_DATABASE_NAME")?,
            database_connections,
            endpoint,
            bucket,
            prefix,
            region: required(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_REGION")?,
            access_key: required(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_ACCESS_KEY")?,
            secret_key: required(&mut lookup, "OW_DISTRIBUTOR_HOT_S3_SECRET_KEY")?,
            max_bytes,
            max_pack_bytes,
            max_pack_entries,
            max_index_entries,
            max_hits_per_range,
            promotion_threshold: number(&mut lookup, "OW_DISTRIBUTOR_HOT_PROMOTION_THRESHOLD")?,
            popularity_window_seconds: number(
                &mut lookup,
                "OW_DISTRIBUTOR_HOT_POPULARITY_WINDOW_SECONDS",
            )?,
            max_candidates: number(&mut lookup, "OW_DISTRIBUTOR_HOT_MAX_CANDIDATES")?,
            queue_capacity,
            demand_batch_size,
            request_timeout_seconds,
            flush_interval_seconds: number(
                &mut lookup,
                "OW_DISTRIBUTOR_HOT_FLUSH_INTERVAL_SECONDS",
            )?,
            recovery_grace_seconds,
            recovery_batch_size: u32::try_from(number(
                &mut lookup,
                "OW_DISTRIBUTOR_HOT_RECOVERY_BATCH_SIZE",
            )?)?,
            prefetch: super::prefetch_settings::PrefetchSettings::from_lookup(&mut lookup)?,
        }))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_hot_settings.rs"]
mod tests;
