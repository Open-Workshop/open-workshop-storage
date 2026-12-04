use super::*;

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
    pub disk_reserve: u64,
    pub max_source: u64,
    pub max_unpacked: u64,
    pub pack_limit: usize,
    pub read_bytes_per_second: u64,
    pub s3_timeout_seconds: u64,
    pub s3_checksum_verified: bool,
    /// Opt-in capacity for incoming uploads; None keeps migration mode unchanged.
    pub incoming_limit: Option<u64>,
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
        fn number(key: &str, default: u64) -> anyhow::Result<u64> {
            Ok(std::env::var(key)
                .ok()
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(default))
        }
        let source_root = std::fs::canonicalize(required("OW_DEDUP_SOURCE_ROOT")?)?;
        let file_source_root = std::fs::canonicalize(
            std::env::var("OW_DEDUP_FILE_SOURCE_ROOT")
                .unwrap_or_else(|_| source_root.to_string_lossy().into_owned()),
        )?;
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
        let settings = Self {
            socket: required("OW_DEDUP_SOCKET")?.into(),
            source_root,
            file_source_root,
            staging_root,
            database_url: required("OW_DEDUP_DATABASE_URL")?,
            database_name: required("OW_DEDUP_DATABASE_NAME")?,
            s3_endpoint: required("OW_DEDUP_S3_ENDPOINT")?,
            s3_bucket: required("OW_DEDUP_S3_BUCKET")?,
            s3_prefix: std::env::var("OW_DEDUP_S3_PREFIX").unwrap_or_default(),
            s3_region: required("OW_DEDUP_S3_REGION")?,
            s3_access_key: required("OW_DEDUP_S3_ACCESS_KEY")?,
            s3_secret_key: required("OW_DEDUP_S3_SECRET_KEY")?,
            staging_limit: number("OW_DEDUP_STAGING_LIMIT_BYTES", 16 * 1024 * 1024 * 1024)?,
            disk_reserve: number("OW_DEDUP_DISK_RESERVE_BYTES", 50 * 1024 * 1024 * 1024)?,
            max_source: number("OW_DEDUP_MAX_SOURCE_BYTES", 20 * 1024 * 1024 * 1024)?,
            max_unpacked: number("OW_DEDUP_MAX_UNPACKED_BYTES", 50 * 1024 * 1024 * 1024)?,
            pack_limit: usize::try_from(number("OW_DEDUP_PACK_BYTES", 16 * 1024 * 1024)?)?,
            read_bytes_per_second: number("OW_DEDUP_READ_BYTES_PER_SECOND", 16 * 1024 * 1024)?,
            s3_timeout_seconds: number("OW_DEDUP_S3_TIMEOUT_SECONDS", 600)?,
            s3_checksum_verified: match std::env::var("OW_DEDUP_S3_VERIFY_MODE").as_deref() {
                Ok("checksum") => true,
                Ok("readback") | Err(std::env::VarError::NotPresent) => false,
                _ => anyhow::bail!("OW_DEDUP_S3_VERIFY_MODE must be readback or checksum"),
            },
            incoming_limit: match std::env::var("OW_DEDUP_INCOMING_LIMIT_BYTES") {
                Ok(value) => Some(value.parse()?),
                Err(std::env::VarError::NotPresent) => None,
                Err(error) => return Err(error.into()),
            },
        };
        if settings.s3_timeout_seconds == 0
            || settings.read_bytes_per_second == 0
            || settings.staging_limit == 0
            || settings.max_source == 0
            || settings.max_unpacked == 0
            || settings.incoming_limit == Some(0)
        {
            anyhow::bail!("dedup limits must be nonzero");
        }
        if settings.incoming_limit.is_some() && settings.source_root != settings.file_source_root {
            anyhow::bail!("incoming uploads require the same archive and file source root");
        }
        match std::env::var("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS").as_deref() {
            Ok("1")
                if settings.incoming_limit.is_some()
                    && crate::shared::config::AppConfig::load()
                        .transfer_jwt_secret
                        .as_deref()
                        .is_some_and(|s| !s.is_empty()) => {}
            Ok("1") => anyhow::bail!(
                "public archive uploads require incoming capacity and a transfer JWT secret"
            ),
            Ok("0") | Err(std::env::VarError::NotPresent) => {}
            _ => anyhow::bail!("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS must be 0 or 1"),
        }
        match std::env::var("OW_DEDUP_MANAGER_CALLBACKS").as_deref() {
            Ok("1") if std::env::var("OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS").as_deref() == Ok("1") => {}
            Ok("1") => anyhow::bail!("manager callbacks require public archive uploads"),
            Ok("0") | Err(std::env::VarError::NotPresent) => {}
            _ => anyhow::bail!("OW_DEDUP_MANAGER_CALLBACKS must be 0 or 1"),
        }
        if !(1024 * 1024..=128 * 1024 * 1024).contains(&settings.pack_limit) {
            anyhow::bail!("pack size limit must be between 1 and 128 MiB");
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
