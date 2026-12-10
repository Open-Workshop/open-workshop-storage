//! Required settings for the independent, bounded incoming-object store.

#[cfg(test)]
use std::collections::HashMap;

#[derive(Clone)]
pub struct HotQueueConfig {
    pub public_listen: std::net::SocketAddr,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub max_files: u64,
    pub max_bytes: u64,
    pub part_bytes: usize,
    pub timeout_seconds: u64,
    pub upload_idle_seconds: u64,
    pub max_concurrent_uploads: usize,
    pub ticket_ttl_seconds: u64,
    pub notify_interval_ms: u64,
    pub max_image_bytes: u64,
    pub recovery_batch_size: u32,
    pub recovery_grace_seconds: u64,
}

impl HotQueueConfig {
    pub fn storage_identity(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string(&(
            &self.endpoint,
            &self.bucket,
            &self.region,
        ))?)
    }
    pub fn from_env(primary_bucket: &str) -> anyhow::Result<Self> {
        Self::from_lookup(primary_bucket, |name| std::env::var(name).ok())
    }

    fn from_lookup(
        primary_bucket: &str,
        mut lookup: impl FnMut(&str) -> Option<String>,
    ) -> anyhow::Result<Self> {
        fn required(
            lookup: &mut impl FnMut(&str) -> Option<String>,
            name: &str,
        ) -> anyhow::Result<String> {
            lookup(name)
                .filter(|v| !v.trim().is_empty())
                .ok_or_else(|| anyhow::anyhow!("{name} must be configured"))
        }
        let public_listen: std::net::SocketAddr = required(&mut lookup, "OW_HOT_PUBLIC_LISTEN")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_PUBLIC_LISTEN must be an IP address and port"))?;
        if !public_listen.ip().is_loopback() || public_listen.port() == 0 {
            anyhow::bail!(
                "OW_HOT_PUBLIC_LISTEN must use a configured loopback address and nonzero port"
            );
        }
        let endpoint = required(&mut lookup, "OW_HOT_S3_ENDPOINT")?;
        let bucket = required(&mut lookup, "OW_HOT_S3_BUCKET")?;
        if bucket == primary_bucket {
            anyhow::bail!("hot queue bucket must differ from the primary bucket");
        }
        let region = required(&mut lookup, "OW_HOT_S3_REGION")?;
        let access_key = required(&mut lookup, "OW_HOT_S3_ACCESS_KEY")?;
        let secret_key = required(&mut lookup, "OW_HOT_S3_SECRET_KEY")?;
        let max_files: u64 = required(&mut lookup, "OW_HOT_QUEUE_MAX_FILES")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_QUEUE_MAX_FILES must be a positive integer"))?;
        let max_bytes: u64 = required(&mut lookup, "OW_HOT_QUEUE_MAX_BYTES")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_QUEUE_MAX_BYTES must be a positive integer"))?;
        if max_files == 0 || max_bytes == 0 {
            anyhow::bail!("hot queue limits must be positive");
        }
        let part_bytes: usize = required(&mut lookup, "OW_HOT_S3_PART_BYTES")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_S3_PART_BYTES must be a positive integer"))?;
        // The S3 protocol requires at least 5 MiB except for the final part.
        // Bound memory per concurrent upload to at most 128 MiB.
        if !(5 * 1024 * 1024..=128 * 1024 * 1024).contains(&part_bytes) {
            anyhow::bail!("OW_HOT_S3_PART_BYTES must be between 5 MiB and 128 MiB");
        }
        let timeout_seconds: u64 = required(&mut lookup, "OW_HOT_S3_TIMEOUT_SECONDS")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_S3_TIMEOUT_SECONDS must be a positive integer"))?;
        if !(1..=3600).contains(&timeout_seconds) {
            anyhow::bail!("OW_HOT_S3_TIMEOUT_SECONDS must be between 1 and 3600");
        }
        let upload_idle_seconds: u64 = required(&mut lookup, "OW_HOT_QUEUE_UPLOAD_IDLE_SECONDS")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_QUEUE_UPLOAD_IDLE_SECONDS must be an integer"))?;
        if !(1..=86400).contains(&upload_idle_seconds) {
            anyhow::bail!("OW_HOT_QUEUE_UPLOAD_IDLE_SECONDS must be between 1 and 86400");
        }
        let max_concurrent_uploads: usize =
            required(&mut lookup, "OW_HOT_S3_MAX_CONCURRENT_UPLOADS")?
                .parse()
                .map_err(|_| {
                    anyhow::anyhow!("OW_HOT_S3_MAX_CONCURRENT_UPLOADS must be a positive integer")
                })?;
        if max_concurrent_uploads == 0
            || max_concurrent_uploads > tokio::sync::Semaphore::MAX_PERMITS
            || max_concurrent_uploads as u64 > max_files
        {
            anyhow::bail!(
                "concurrent uploads must be positive and not exceed the queue file limit"
            );
        }
        let ticket_ttl_seconds: u64 = required(&mut lookup, "OW_HOT_QUEUE_TICKET_TTL_SECONDS")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_QUEUE_TICKET_TTL_SECONDS must be an integer"))?;
        let notify_interval_ms: u64 = required(&mut lookup, "OW_HOT_QUEUE_NOTIFY_INTERVAL_MS")?
            .parse()
            .map_err(|_| anyhow::anyhow!("OW_HOT_QUEUE_NOTIFY_INTERVAL_MS must be an integer"))?;
        if !(2..=604800).contains(&ticket_ttl_seconds)
            || notify_interval_ms == 0
            || notify_interval_ms >= ticket_ttl_seconds.saturating_mul(1000)
        {
            anyhow::bail!("notification interval must be positive and shorter than the ticket TTL (2–604800 seconds)");
        }
        let max_image_bytes: u64 = required(&mut lookup, "OW_HOT_QUEUE_MAX_IMAGE_BYTES")?
            .parse()
            .map_err(|_| {
                anyhow::anyhow!("OW_HOT_QUEUE_MAX_IMAGE_BYTES must be a positive integer")
            })?;
        if max_image_bytes == 0 || max_image_bytes > max_bytes {
            anyhow::bail!("image limit must be positive and not exceed the hot queue capacity");
        }
        let recovery_batch_size: u32 = required(&mut lookup, "OW_HOT_QUEUE_RECOVERY_BATCH_SIZE")?
            .parse()
            .map_err(|_| {
                anyhow::anyhow!("OW_HOT_QUEUE_RECOVERY_BATCH_SIZE must be a positive integer")
            })?;
        if recovery_batch_size == 0 {
            anyhow::bail!("recovery batch size must be positive");
        }
        let recovery_grace_seconds: u64 =
            required(&mut lookup, "OW_HOT_S3_RECOVERY_GRACE_SECONDS")?
                .parse()
                .map_err(|_| {
                    anyhow::anyhow!("OW_HOT_S3_RECOVERY_GRACE_SECONDS must be an integer")
                })?;
        if recovery_grace_seconds <= timeout_seconds || recovery_grace_seconds > 604800 {
            anyhow::bail!(
                "hot S3 recovery grace must exceed the S3 timeout and be at most 604800 seconds"
            );
        }
        let uri: hyper::Uri = endpoint
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid OW_HOT_S3_ENDPOINT"))?;
        let host = uri
            .host()
            .ok_or_else(|| anyhow::anyhow!("OW_HOT_S3_ENDPOINT has no host"))?;
        if uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.query().is_some()
            || !matches!(uri.path(), "" | "/")
            || !(uri.scheme_str() == Some("https")
                || (uri.scheme_str() == Some("http")
                    && matches!(host, "localhost" | "127.0.0.1" | "[::1]")))
        {
            anyhow::bail!("OW_HOT_S3_ENDPOINT must use HTTPS or loopback HTTP and contain no path or credentials");
        }
        Ok(Self {
            public_listen,
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            max_files,
            max_bytes,
            part_bytes,
            timeout_seconds,
            upload_idle_seconds,
            max_concurrent_uploads,
            ticket_ttl_seconds,
            notify_interval_ms,
            max_image_bytes,
            recovery_batch_size,
            recovery_grace_seconds,
        })
    }
}

// Used by tests without mutating process-wide environment variables.
#[cfg(test)]
fn from_map(values: &HashMap<&str, &str>) -> anyhow::Result<HotQueueConfig> {
    HotQueueConfig::from_lookup("main", |name| values.get(name).map(|v| (*v).to_owned()))
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/hot_queue_config.rs"]
mod tests;
