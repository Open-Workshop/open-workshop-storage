use std::env;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct AppConfig {
    pub main_dir: PathBuf,
    pub manager_url: String,
    pub access_service_url: String,
    pub manager_transfer_callback_url: Option<String>,
    pub transfer_jwt_secret: Option<String>,
    pub redis_url: Option<String>,
    pub blurhash_redis_url: Option<String>,
    pub redis_prefix: String,
    pub transfer_callback_ttl_seconds: u64,
    pub transfer_max_bytes: Option<u64>,
    pub transfer_max_unpacked_bytes: Option<u64>,
    pub transfer_upload_concurrency: usize,
    pub transfer_download_concurrency: usize,
    pub transfer_repack_concurrency: usize,
    pub transfer_upload_timeout_seconds: Option<f64>,
    pub transfer_download_timeout_seconds: Option<f64>,
    pub transfer_callback_timeout_seconds: Option<f64>,
    pub seven_zip_timeout_seconds: Option<f64>,
    pub seven_zip_idle_timeout_seconds: Option<f64>,
    pub access_service_timeout_seconds: u64,
    pub blurhash_compute_concurrency: usize,
    pub blurhash_report_queue_capacity: usize,
    pub blurhash_report_max_pending: usize,
    pub blurhash_report_batch_size: usize,
    pub blurhash_report_max_touches: u32,
    pub blurhash_report_interval_seconds: u64,
    pub blurhash_report_timeout_seconds: u64,
    pub blurhash_metadata_concurrency: usize,
    pub blurhash_max_images: usize,
    pub blurhash_max_decoded_pixels: u64,
    pub blurhash_cache_size: usize,
    pub blurhash_cache_max_bytes: usize,
    pub blurhash_cache_ttl_seconds: u64,
    pub blurhash_components_x: Option<u32>,
    pub blurhash_components_y: Option<u32>,
    pub blurhash_max_dimension: Option<u32>,
    pub cleanup_interval_seconds: u64,
    pub job_ttl_seconds: u64,
    pub delete_file: Option<String>,
    pub upload_file: Option<String>,
    pub storage_manage_token: Option<String>,
}

impl AppConfig {
    pub fn load() -> anyhow::Result<Self> {
        Self::from_env()
    }

    fn from_env() -> anyhow::Result<Self> {
        let main_dir = read_env_string("MAIN_DIR")?;
        let manager_url = read_env_string("MANAGER_URL")?;
        let access_service_url = read_env_string("ACCESS_SERVICE_URL")?;
        let manager_transfer_callback_url =
            read_env_optional_string("MANAGER_TRANSFER_CALLBACK_URL");
        let transfer_jwt_secret = read_env_optional_string("TRANSFER_JWT_SECRET");
        let redis_url = read_env_optional_string("REDIS_URL");
        let blurhash_redis_url = read_env_optional_string("BLURHASH_REDIS_URL");
        let redis_prefix = read_env_string("REDIS_PREFIX")?;
        let transfer_callback_ttl_seconds = read_env_u64("TRANSFER_CALLBACK_TTL_SECONDS")?;
        let transfer_max_bytes = read_env_optional_u64_nonzero("TRANSFER_MAX_BYTES");
        let transfer_max_unpacked_bytes =
            read_env_optional_u64_nonzero("TRANSFER_MAX_UNPACKED_BYTES");
        let transfer_upload_concurrency = read_env_usize("TRANSFER_UPLOAD_CONCURRENCY")?;
        let transfer_download_concurrency = read_env_usize("TRANSFER_DOWNLOAD_CONCURRENCY")?;
        let transfer_repack_concurrency = read_env_usize("TRANSFER_REPACK_CONCURRENCY")?;
        let transfer_upload_timeout_seconds =
            read_env_optional_f64_positive("TRANSFER_UPLOAD_TIMEOUT_SECONDS");
        let transfer_download_timeout_seconds =
            read_env_optional_f64_positive("TRANSFER_DOWNLOAD_TIMEOUT_SECONDS");
        let transfer_callback_timeout_seconds =
            read_env_optional_f64_positive("TRANSFER_CALLBACK_TIMEOUT_SECONDS");
        let seven_zip_timeout_seconds = read_env_optional_f64_positive("SEVEN_ZIP_TIMEOUT_SECONDS");
        let seven_zip_idle_timeout_seconds =
            read_env_optional_f64_positive("SEVEN_ZIP_IDLE_TIMEOUT_SECONDS");
        let access_service_timeout_seconds = read_env_u64("ACCESS_SERVICE_TIMEOUT_SECONDS")?;
        let blurhash_cache_size = read_env_usize("BLURHASH_CACHE_SIZE")?;
        let blurhash_cache_max_bytes = read_env_usize("BLURHASH_CACHE_MAX_BYTES")?;
        let blurhash_cache_ttl_seconds = read_env_u64("BLURHASH_CACHE_TTL_SECONDS")?;
        let cleanup_interval_seconds = read_env_u64("CLEANUP_INTERVAL_SECONDS")?;
        let job_ttl_seconds = read_env_u64("JOB_TTL_SECONDS")?;
        let delete_file = read_env_optional_string_any(&["DELETE_FILE", "delete_file"]);
        let upload_file = read_env_optional_string_any(&["UPLOAD_FILE", "upload_file"]);
        let storage_manage_token =
            read_env_optional_string_any(&["STORAGE_MANAGE_TOKEN", "storage_manage_token"]);

        let config = Self {
            main_dir: PathBuf::from(main_dir),
            manager_url,
            access_service_url,
            manager_transfer_callback_url,
            transfer_jwt_secret,
            redis_url,
            blurhash_redis_url,
            redis_prefix,
            transfer_callback_ttl_seconds,
            transfer_max_bytes,
            transfer_max_unpacked_bytes,
            transfer_upload_concurrency,
            transfer_download_concurrency,
            transfer_repack_concurrency,
            transfer_upload_timeout_seconds,
            transfer_download_timeout_seconds,
            transfer_callback_timeout_seconds,
            seven_zip_timeout_seconds,
            seven_zip_idle_timeout_seconds,
            access_service_timeout_seconds,
            blurhash_compute_concurrency: read_env_usize("BLURHASH_COMPUTE_CONCURRENCY")?,
            blurhash_report_queue_capacity: read_env_usize("BLURHASH_REPORT_QUEUE_CAPACITY")?,
            blurhash_report_max_pending: read_env_usize("BLURHASH_REPORT_MAX_PENDING")?,
            blurhash_report_batch_size: read_env_usize("BLURHASH_REPORT_BATCH_SIZE")?,
            blurhash_report_max_touches: u32::try_from(read_env_u64(
                "BLURHASH_REPORT_MAX_TOUCHES",
            )?)?,
            blurhash_report_interval_seconds: read_env_u64("BLURHASH_REPORT_INTERVAL_SECONDS")?,
            blurhash_report_timeout_seconds: read_env_u64("BLURHASH_REPORT_TIMEOUT_SECONDS")?,
            blurhash_metadata_concurrency: read_env_usize("BLURHASH_METADATA_CONCURRENCY")?,
            blurhash_max_images: read_env_usize("BLURHASH_MAX_IMAGES")?,
            blurhash_max_decoded_pixels: read_env_u64("BLURHASH_MAX_DECODED_PIXELS")?,
            blurhash_cache_size,
            blurhash_cache_max_bytes,
            blurhash_cache_ttl_seconds,
            blurhash_components_x: read_env_value("BLURHASH_COMPONENTS_X")
                .and_then(|v| v.parse().ok()),
            blurhash_components_y: read_env_value("BLURHASH_COMPONENTS_Y")
                .and_then(|v| v.parse().ok()),
            blurhash_max_dimension: read_env_value("BLURHASH_MAX_DIMENSION")
                .and_then(|v| v.parse().ok()),
            cleanup_interval_seconds,
            job_ttl_seconds,
            delete_file,
            upload_file,
            storage_manage_token,
        };
        if config.transfer_callback_ttl_seconds == 0
            || config.transfer_upload_concurrency == 0
            || config.transfer_download_concurrency == 0
            || config.transfer_repack_concurrency == 0
            || config.access_service_timeout_seconds == 0
            || config.blurhash_compute_concurrency == 0
            || config.blurhash_report_queue_capacity == 0
            || config.blurhash_report_max_pending == 0
            || config.blurhash_report_batch_size == 0
            || config.blurhash_report_max_touches == 0
            || config.blurhash_report_interval_seconds == 0
            || config.blurhash_report_timeout_seconds == 0
            || config.blurhash_metadata_concurrency == 0
            || config.blurhash_max_images == 0
            || config.blurhash_max_decoded_pixels == 0
            || config.blurhash_cache_ttl_seconds == 0
            || config.cleanup_interval_seconds == 0
            || config.job_ttl_seconds == 0
        {
            anyhow::bail!("configured timeouts and concurrency must be positive");
        }
        Ok(config)
    }

    #[cfg(all(test, unix, feature = "dedup-storage"))]
    pub(crate) fn for_test() -> Self {
        Self {
            main_dir: std::env::temp_dir(),
            manager_url: "http://127.0.0.1:7776".to_string(),
            access_service_url: "http://127.0.0.1:7777".to_string(),
            manager_transfer_callback_url: None,
            transfer_jwt_secret: None,
            redis_url: None,
            blurhash_redis_url: None,
            redis_prefix: "open-workshop-storage".to_string(),
            transfer_callback_ttl_seconds: 600,
            transfer_max_bytes: None,
            transfer_max_unpacked_bytes: None,
            transfer_upload_concurrency: 1,
            transfer_download_concurrency: 1,
            transfer_repack_concurrency: 1,
            transfer_upload_timeout_seconds: Some(3600.0),
            transfer_download_timeout_seconds: Some(3600.0),
            transfer_callback_timeout_seconds: Some(30.0),
            seven_zip_timeout_seconds: Some(3600.0),
            seven_zip_idle_timeout_seconds: Some(60.0),
            access_service_timeout_seconds: 30,
            blurhash_compute_concurrency: 4,
            blurhash_report_queue_capacity: 1024,
            blurhash_report_max_pending: 1024,
            blurhash_report_batch_size: 128,
            blurhash_report_max_touches: 16,
            blurhash_report_interval_seconds: 10,
            blurhash_report_timeout_seconds: 3,
            blurhash_metadata_concurrency: 8,
            blurhash_max_images: 1024,
            blurhash_max_decoded_pixels: 8388608,
            blurhash_cache_size: 64,
            blurhash_cache_max_bytes: 5 * 1024 * 1024,
            blurhash_cache_ttl_seconds: 604800,
            blurhash_components_x: Some(6),
            blurhash_components_y: Some(4),
            blurhash_max_dimension: Some(64),
            cleanup_interval_seconds: 60,
            job_ttl_seconds: 10800,
            delete_file: None,
            upload_file: None,
            storage_manage_token: None,
        }
    }

    pub fn token_hash(&self, name: &str) -> Option<&str> {
        match name {
            "delete_file" => self.delete_file.as_deref(),
            "upload_file" => self.upload_file.as_deref(),
            "storage_manage_token" => self.storage_manage_token.as_deref(),
            _ => None,
        }
    }

    pub fn blurhash_components(&self) -> anyhow::Result<(u32, u32)> {
        match (self.blurhash_components_x, self.blurhash_components_y) {
            (Some(x @ 1..=9), Some(y @ 1..=9)) => Ok((x, y)),
            _ => anyhow::bail!("BLURHASH_COMPONENTS_X and BLURHASH_COMPONENTS_Y must be configured integers from 1 to 9"),
        }
    }

    pub fn blurhash_image_dimension(&self) -> anyhow::Result<u32> {
        match self.blurhash_max_dimension {
            Some(size @ 1..=16384) => Ok(size),
            _ => {
                anyhow::bail!("BLURHASH_MAX_DIMENSION must be a configured integer from 1 to 16384")
            }
        }
    }
}

fn read_env_value(key: &str) -> Option<String> {
    env::var(key).ok().and_then(|value| {
        let value = value.trim().to_string();
        if value.is_empty() {
            None
        } else {
            Some(value)
        }
    })
}

fn read_env_value_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| read_env_value(key))
}

fn read_env_string(key: &str) -> anyhow::Result<String> {
    read_env_value(key).ok_or_else(|| anyhow::anyhow!("{key} is required"))
}

fn read_env_optional_string(key: &str) -> Option<String> {
    read_env_value(key)
}

fn read_env_optional_string_any(keys: &[&str]) -> Option<String> {
    read_env_value_any(keys)
}

fn read_env_u64(key: &str) -> anyhow::Result<u64> {
    read_env_string(key)?
        .parse()
        .map_err(|_| anyhow::anyhow!("{key} must be a non-negative integer"))
}

fn read_env_optional_u64_nonzero(key: &str) -> Option<u64> {
    read_env_value(key)
        .and_then(|value| value.parse::<i64>().ok())
        .and_then(|value| if value > 0 { Some(value as u64) } else { None })
}

fn read_env_usize(key: &str) -> anyhow::Result<usize> {
    read_env_string(key)?
        .parse()
        .map_err(|_| anyhow::anyhow!("{key} must be a non-negative integer"))
}

fn read_env_optional_f64_positive(key: &str) -> Option<f64> {
    read_env_value(key)
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|&value| value > 0.0)
}
