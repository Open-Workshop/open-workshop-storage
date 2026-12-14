use super::*;

#[derive(Clone)]
pub struct ImageLimits {
    pub source_bytes: u64,
    pub output_bytes: usize,
    pub pixels: u64,
}

#[derive(Clone)]
pub struct Settings {
    pub socket: PathBuf,
    pub source_root: PathBuf,
    pub file_source_root: PathBuf,
    pub staging_root: PathBuf,
    pub database_url: String,
    pub database_name: String,
    pub s3_endpoint: String,
    pub s3_bucket: String,
    pub s3_prefix: String,
    pub s3_region: String,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    pub staging_limit: u64,
    pub staging_budget: Arc<StagingBudget>,
    pub checkpoint_max_chunks: usize,
    pub checkpoint_max_manifest_bytes: usize,
    pub disk_reserve: u64,
    pub max_source: u64,
    pub max_unpacked: u64,
    pub pack_limit: usize,
    pub response_layout: crate::shared::dedup_response_layout::Settings,
    pub archive_workers: usize,
    pub resource_workers: usize,
    pub db_max_connections: u32,
    pub pack_upload_concurrency: usize,
    pub pack_upload_memory_limit: usize,
    pub resource_upload_concurrency: usize,
    pub resource_upload_memory_limit: usize,
    pub chunk_params: ChunkParams,
    pub compression_level: i32,
    pub max_archive_entries: usize,
    pub max_lzma_dictionary_bytes: u64,
    pub read_bytes_per_second: u64,
    pub s3_timeout_seconds: u64,
    pub pack_confirm_timeout_seconds: u64,
    pub pack_confirm_interval_seconds: u64,
    pub worker_retry_seconds: u64,
    pub worker_idle_seconds: u64,
    pub recovery_interval_seconds: u64,
    pub cleanup_interval_seconds: u64,
    pub cleanup_timeout_seconds: u64,
    pub cleanup_grace_seconds: u64,
    pub cleanup_batch_size: u32,
    pub callback_poll_seconds: u64,
    pub callback_batch_size: u32,
    pub incoming_upload_timeout_seconds: u64,
    pub s3_checksum_verified: bool,
    /// Opt-in capacity for incoming uploads; None keeps migration mode unchanged.
    pub incoming_limit: Option<u64>,
    pub image_limits: Option<ImageLimits>,
}

impl Settings {
    pub fn from_env() -> anyhow::Result<Self> {
        fn required(key: &str) -> anyhow::Result<String> {
            let v = std::env::var(key)?;
            if v.is_empty() {
                anyhow::bail!("{key} is empty")
            }
            Ok(v)
        }
        fn number(key: &str) -> anyhow::Result<u64> {
            required(key)?
                .parse()
                .map_err(|error| anyhow::anyhow!("{key} must be an unsigned integer: {error}"))
        }
        let source_root = std::fs::canonicalize(required("OW_DEDUP_SOURCE_ROOT")?)?;
        let file_source_root = std::fs::canonicalize(required("OW_DEDUP_FILE_SOURCE_ROOT")?)?;
        let staging_root = std::fs::canonicalize(required("OW_DEDUP_STAGING_ROOT")?)?;
        if std::fs::metadata(&staging_root)?.permissions().mode() & 0o077 != 0 {
            anyhow::bail!("staging directory must be private");
        }
        if source_root == staging_root
            || staging_root.starts_with(&source_root)
            || source_root.starts_with(&staging_root)
            || file_source_root == staging_root
            || staging_root.starts_with(&file_source_root)
            || file_source_root.starts_with(&staging_root)
        {
            anyhow::bail!("both source roots and staging root must be separate");
        }
        let staging_limit = number("OW_DEDUP_STAGING_LIMIT_BYTES")?;
        let staging_total = number("OW_DEDUP_STAGING_TOTAL_BYTES")?;
        if staging_total < staging_limit {
            anyhow::bail!("shared staging limit must cover at least one per-job limit");
        }
        let settings = Self {
            socket: required("OW_DEDUP_SOCKET")?.into(),
            source_root,
            file_source_root,
            staging_root,
            database_url: required("OW_DEDUP_DATABASE_URL")?,
            database_name: required("OW_DEDUP_DATABASE_NAME")?,
            s3_endpoint: required("OW_DEDUP_S3_ENDPOINT")?,
            s3_bucket: required("OW_DEDUP_S3_BUCKET")?,
            // An empty prefix is permitted, but must be an explicit choice.
            s3_prefix: std::env::var("OW_DEDUP_S3_PREFIX")?,
            s3_region: required("OW_DEDUP_S3_REGION")?,
            s3_access_key: required("OW_DEDUP_S3_ACCESS_KEY")?,
            s3_secret_key: required("OW_DEDUP_S3_SECRET_KEY")?,
            staging_limit,
            staging_budget: Arc::new(StagingBudget::new(staging_total)?),
            checkpoint_max_chunks: usize::try_from(number("OW_DEDUP_CHECKPOINT_MAX_CHUNKS")?)?,
            checkpoint_max_manifest_bytes: usize::try_from(number(
                "OW_DEDUP_CHECKPOINT_MAX_MANIFEST_BYTES",
            )?)?,
            disk_reserve: number("OW_DEDUP_DISK_RESERVE_BYTES")?,
            max_source: number("OW_DEDUP_MAX_SOURCE_BYTES")?,
            max_unpacked: number("OW_DEDUP_MAX_UNPACKED_BYTES")?,
            pack_limit: usize::try_from(number("OW_DEDUP_PACK_BYTES")?)?,
            response_layout: crate::shared::dedup_response_layout::Settings::new(
                usize::try_from(number("OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL")?)?,
                usize::try_from(number("OW_DEDUP_LAYOUT_MAX_CHECKPOINTS")?)?,
                usize::try_from(number("OW_DEDUP_LAYOUT_MAX_BYTES")?)?,
                number("OW_DEDUP_LAYOUT_MAX_RANGE_BYTES")?,
            )?,
            archive_workers: usize::try_from(number("OW_DEDUP_ARCHIVE_WORKERS")?)?,
            resource_workers: usize::try_from(number("OW_DEDUP_RESOURCE_WORKERS")?)?,
            db_max_connections: u32::try_from(number("OW_DEDUP_DB_MAX_CONNECTIONS")?)?,
            pack_upload_concurrency: usize::try_from(number("OW_DEDUP_PACK_UPLOAD_CONCURRENCY")?)?,
            pack_upload_memory_limit: usize::try_from(number(
                "OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES",
            )?)?,
            resource_upload_concurrency: usize::try_from(number(
                "OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY",
            )?)?,
            resource_upload_memory_limit: usize::try_from(number(
                "OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES",
            )?)?,
            chunk_params: ChunkParams {
                min: usize::try_from(number("OW_DEDUP_CHUNK_MIN_BYTES")?)?,
                average: usize::try_from(number("OW_DEDUP_CHUNK_AVERAGE_BYTES")?)?,
                max: usize::try_from(number("OW_DEDUP_CHUNK_MAX_BYTES")?)?,
            },
            compression_level: i32::try_from(number("OW_DEDUP_COMPRESSION_LEVEL")?)?,
            max_archive_entries: usize::try_from(number("OW_DEDUP_MAX_ARCHIVE_ENTRIES")?)?,
            max_lzma_dictionary_bytes: number("OW_DEDUP_MAX_ZIP_LZMA_DICTIONARY_BYTES")?,
            read_bytes_per_second: number("OW_DEDUP_READ_BYTES_PER_SECOND")?,
            s3_timeout_seconds: number("OW_DEDUP_S3_TIMEOUT_SECONDS")?,
            pack_confirm_timeout_seconds: number("OW_DEDUP_PACK_CONFIRM_TIMEOUT_SECONDS")?,
            pack_confirm_interval_seconds: number("OW_DEDUP_PACK_CONFIRM_INTERVAL_SECONDS")?,
            worker_retry_seconds: number("OW_DEDUP_WORKER_RETRY_SECONDS")?,
            worker_idle_seconds: number("OW_DEDUP_WORKER_IDLE_SECONDS")?,
            recovery_interval_seconds: number("OW_DEDUP_RECOVERY_INTERVAL_SECONDS")?,
            cleanup_interval_seconds: number("OW_DEDUP_CLEANUP_INTERVAL_SECONDS")?,
            cleanup_timeout_seconds: number("OW_DEDUP_CLEANUP_TIMEOUT_SECONDS")?,
            cleanup_grace_seconds: number("OW_DEDUP_CLEANUP_GRACE_SECONDS")?,
            cleanup_batch_size: u32::try_from(number("OW_DEDUP_CLEANUP_BATCH_SIZE")?)?,
            callback_poll_seconds: number("OW_DEDUP_CALLBACK_POLL_SECONDS")?,
            callback_batch_size: u32::try_from(number("OW_DEDUP_CALLBACK_BATCH_SIZE")?)?,
            incoming_upload_timeout_seconds: number("OW_DEDUP_INCOMING_UPLOAD_TIMEOUT_SECONDS")?,
            s3_checksum_verified: match std::env::var("OW_DEDUP_S3_VERIFY_MODE").as_deref() {
                Ok("checksum") => true,
                Ok("readback") => false,
                _ => anyhow::bail!("OW_DEDUP_S3_VERIFY_MODE must be readback or checksum"),
            },
            incoming_limit: match std::env::var("OW_DEDUP_INCOMING_LIMIT_BYTES") {
                Ok(value) => Some(value.parse()?),
                Err(std::env::VarError::NotPresent) => None,
                Err(error) => return Err(error.into()),
            },
            image_limits: if std::env::var("OW_DEDUP_PUBLIC_IMAGE_UPLOADS").as_deref() == Ok("1") {
                Some(ImageLimits {
                    source_bytes: number("OW_HOT_QUEUE_MAX_IMAGE_BYTES")?,
                    output_bytes: usize::try_from(number("OW_DEDUP_IMAGE_MAX_OUTPUT_BYTES")?)?,
                    pixels: number("OW_DEDUP_IMAGE_MAX_PIXELS")?,
                })
            } else {
                None
            },
        };
        if settings.worker_retry_seconds == 0
            || settings.callback_poll_seconds == 0
            || settings.callback_batch_size == 0
            || settings.incoming_upload_timeout_seconds == 0
            || settings.worker_idle_seconds == 0
            || settings.recovery_interval_seconds == 0
            || settings.cleanup_interval_seconds == 0
            || settings.cleanup_timeout_seconds == 0
            || settings.cleanup_grace_seconds < 86_400
            || !(1..=100).contains(&settings.cleanup_batch_size)
            || settings.s3_timeout_seconds == 0
            || settings.pack_confirm_timeout_seconds == 0
            || settings.pack_confirm_timeout_seconds > i32::MAX as u64
            || settings.pack_confirm_interval_seconds == 0
            || settings.pack_confirm_interval_seconds > settings.pack_confirm_timeout_seconds
            || settings.read_bytes_per_second == 0
            || settings.staging_limit == 0
            || settings.checkpoint_max_chunks == 0
            || !(1..=64 * 1024 * 1024).contains(&settings.checkpoint_max_manifest_bytes)
            || settings.max_source == 0
            || settings.max_unpacked == 0
            || settings.max_archive_entries == 0
            || !(4096..=u64::from(u32::MAX)).contains(&settings.max_lzma_dictionary_bytes)
            || settings.incoming_limit == Some(0)
        {
            anyhow::bail!("dedup limits must be nonzero");
        }
        if settings.image_limits.as_ref().is_some_and(|limits| {
            limits.source_bytes == 0
                || limits.source_bytes > settings.max_source
                || limits.output_bytes == 0
                || limits.pixels == 0
        }) {
            anyhow::bail!("image limits must be positive and fit within source limit");
        }
        settings.chunk_params.validate()?;
        if !(1..=3).contains(&settings.compression_level) {
            anyhow::bail!("OW_DEDUP_COMPRESSION_LEVEL must be between 1 and 3");
        }
        if settings.incoming_limit.is_some() && settings.source_root != settings.file_source_root {
            anyhow::bail!("incoming uploads require the same archive and file source root");
        }
        match std::env::var("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS").as_deref() {
            Ok("1")
                if settings.incoming_limit.is_some()
                    && std::env::var("TRANSFER_JWT_SECRET").is_ok_and(|s| !s.is_empty()) => {}
            Ok("1") => anyhow::bail!(
                "public archive uploads require incoming capacity and a transfer JWT secret"
            ),
            Ok("0") => {}
            _ => anyhow::bail!("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS must be 0 or 1"),
        }
        match std::env::var("OW_DEDUP_MANAGER_CALLBACKS").as_deref() {
            Ok("1") if std::env::var("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS").as_deref() == Ok("1") => {}
            Ok("1") => anyhow::bail!("manager callbacks require public archive uploads"),
            Ok("0") => {}
            _ => anyhow::bail!("OW_DEDUP_MANAGER_CALLBACKS must be 0 or 1"),
        }
        match std::env::var("OW_DEDUP_PUBLIC_IMAGE_UPLOADS").as_deref() {
            Ok("1") if std::env::var("OW_DEDUP_MANAGER_CALLBACKS").as_deref() == Ok("1") => {}
            Ok("1") => anyhow::bail!("public image uploads require manager callbacks"),
            Ok("0") => {}
            _ => anyhow::bail!("OW_DEDUP_PUBLIC_IMAGE_UPLOADS must be 0 or 1"),
        }
        if !(1024 * 1024..=128 * 1024 * 1024).contains(&settings.pack_limit) {
            anyhow::bail!("pack size limit must be between 1 and 128 MiB");
        }
        if !(1..=16).contains(&settings.pack_upload_concurrency) {
            anyhow::bail!("OW_DEDUP_PACK_UPLOAD_CONCURRENCY must be between 1 and 16");
        }
        if settings.archive_workers == 0
            || settings.archive_workers > settings.pack_upload_concurrency
            || settings
                .archive_workers
                .checked_add(settings.resource_workers)
                .and_then(|workers| workers.checked_add(3))
                .is_none_or(|needed| {
                    usize::try_from(settings.db_max_connections).unwrap_or(0) < needed
                })
            || settings.read_bytes_per_second < settings.archive_workers as u64
        {
            anyhow::bail!("archive worker count or database connection limit is insufficient");
        }
        // Account for an assembling pack, each upload and each readback.
        let required = settings
            .pack_upload_concurrency
            .checked_div(settings.archive_workers)
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(1))
            .and_then(|n| n.checked_mul(settings.archive_workers))
            .and_then(|n| n.checked_mul(settings.pack_limit))
            .ok_or_else(|| anyhow::anyhow!("pack upload memory limit overflow"))?;
        if required > settings.pack_upload_memory_limit {
            anyhow::bail!("OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES is too small for the configured pack size and concurrency");
        }
        if !(1..=64).contains(&settings.resource_upload_concurrency) {
            anyhow::bail!("OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY must be between 1 and 64");
        }
        let minimum = crate::loader::dedup::whole_transfer::SMALL_UPLOAD_LIMIT as usize * 2;
        if !(minimum..=1024 * 1024 * 1024).contains(&settings.resource_upload_memory_limit) {
            anyhow::bail!("OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES must cover one maximum small upload and be at most 1 GiB");
        }
        if settings.resource_workers == 0
            || settings.resource_workers > settings.resource_upload_concurrency
            || settings.resource_upload_memory_limit / settings.resource_workers < minimum
        {
            anyhow::bail!("resource worker count exceeds configured upload concurrency or memory");
        }
        if settings.s3_prefix.len() > 128
            || (!settings.s3_prefix.is_empty()
                && (!safe_relative(&settings.s3_prefix)
                    || settings.s3_prefix.ends_with('/')
                    || settings.s3_prefix.contains("//")
                    || !settings
                        .s3_prefix
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_'))))
        {
            anyhow::bail!("invalid S3 prefix");
        }
        let endpoint = &settings.s3_endpoint;
        if !endpoint.starts_with("https://") {
            let host = endpoint
                .strip_prefix("http://")
                .and_then(|value| value.split([':', '/']).next());
            if !matches!(host, Some("127.0.0.1" | "localhost")) {
                anyhow::bail!("unencrypted S3 is allowed only on loopback");
            }
        }
        Ok(settings)
    }
}
