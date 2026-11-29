//! Isolated Loader mode: durable queue, local Unix socket, S3/MySQL storage.
//! No legacy upload, delete or migration routes are exposed by this mode.
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{Path as AxumPath, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use object_store::{aws::AmazonS3Builder, ObjectStore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::UnixListener;

use crate::{
    dedup_archive::{prepare_zip, ArchiveLimits},
    dedup_commit::commit_archive,
    dedup_experimental::{ArchiveManifest, ChunkParams},
    dedup_queue::{Job, Queue, StoragePaused, Worker},
    dedup_staging::Staging,
};

#[derive(Clone)]
pub struct Settings {
    pub socket: PathBuf,
    pub source_root: PathBuf,
    pub staging_root: PathBuf,
    pub database_url: String,
    pub database_name: String,
    pub s3_endpoint: String,
    pub s3_bucket: String,
    pub s3_region: String,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    pub staging_limit: u64,
    pub disk_reserve: u64,
    pub max_source: u64,
    pub max_unpacked: u64,
    pub pack_limit: usize,
    pub read_bytes_per_second: u64,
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
        let staging_root = std::fs::canonicalize(required("OW_DEDUP_STAGING_ROOT")?)?;
        if std::fs::metadata(&staging_root)?.permissions().mode() & 0o077 != 0 {
            anyhow::bail!("staging directory must be private");
        }
        if source_root == staging_root
            || staging_root.starts_with(&source_root)
            || source_root.starts_with(&staging_root)
        {
            anyhow::bail!("source and staging roots must be separate");
        }
        let settings = Self {
            socket: required("OW_DEDUP_SOCKET")?.into(),
            source_root,
            staging_root,
            database_url: required("OW_DEDUP_DATABASE_URL")?,
            database_name: required("OW_DEDUP_DATABASE_NAME")?,
            s3_endpoint: required("OW_DEDUP_S3_ENDPOINT")?,
            s3_bucket: required("OW_DEDUP_S3_BUCKET")?,
            s3_region: required("OW_DEDUP_S3_REGION")?,
            s3_access_key: required("OW_DEDUP_S3_ACCESS_KEY")?,
            s3_secret_key: required("OW_DEDUP_S3_SECRET_KEY")?,
            staging_limit: number("OW_DEDUP_STAGING_LIMIT_BYTES", 16 * 1024 * 1024 * 1024)?,
            disk_reserve: number("OW_DEDUP_DISK_RESERVE_BYTES", 50 * 1024 * 1024 * 1024)?,
            max_source: number("OW_DEDUP_MAX_SOURCE_BYTES", 20 * 1024 * 1024 * 1024)?,
            max_unpacked: number("OW_DEDUP_MAX_UNPACKED_BYTES", 50 * 1024 * 1024 * 1024)?,
            pack_limit: usize::try_from(number("OW_DEDUP_PACK_BYTES", 16 * 1024 * 1024)?)?,
            read_bytes_per_second: number("OW_DEDUP_READ_BYTES_PER_SECOND", 16 * 1024 * 1024)?,
        };
        if settings.read_bytes_per_second == 0
            || settings.staging_limit == 0
            || settings.max_source == 0
            || settings.max_unpacked == 0
        {
            anyhow::bail!("dedup limits must be nonzero");
        }
        if !(1024 * 1024..=128 * 1024 * 1024).contains(&settings.pack_limit) {
            anyhow::bail!("pack size limit must be between 1 and 128 MiB");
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

#[derive(Clone)]
struct Api {
    queue: Queue,
}
#[derive(Deserialize)]
struct Submit {
    object_key: String,
    source: String,
    request_id: Option<uuid::Uuid>,
    #[serde(default = "empty_object")]
    attributes: serde_json::Value,
}
fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}
#[derive(Serialize)]
struct Accepted {
    id: String,
}

async fn enqueue(State(api): State<Api>, Json(req): Json<Submit>) -> impl IntoResponse {
    if !safe_relative(&req.source) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"source must be a relative path"})),
        )
            .into_response();
    }
    match api
        .queue
        .enqueue_with_id(
            &req.object_key,
            &req.source,
            &req.attributes,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup enqueue failed");
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"invalid request or queue unavailable"})),
            )
                .into_response()
        }
    }
}
async fn get_job(State(api): State<Api>, AxumPath(id): AxumPath<String>) -> impl IntoResponse {
    match api.queue.get(&id).await {
        Ok(Some(job)) => (StatusCode::OK, Json(serde_json::json!(job))).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup status failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
async fn get_stats(State(api): State<Api>) -> impl IntoResponse {
    match api.queue.stats().await {
        Ok(stats) => (StatusCode::OK, Json(serde_json::json!(stats))).into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup statistics failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
async fn get_game_stats(State(api): State<Api>) -> impl IntoResponse {
    match api.queue.game_stats().await {
        Ok(stats) => (StatusCode::OK, Json(serde_json::json!(stats))).into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup game statistics failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
fn safe_relative(value: &str) -> bool {
    !value.is_empty()
        && !value.contains('\0')
        && Path::new(value)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

struct Prepared {
    spool: Staging,
    manifest: ArchiveManifest,
    source_sha: [u8; 32],
    source_bytes: u64,
}
fn file_hash(file: &mut impl ReadSeek) -> anyhow::Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}
fn same_source(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.len() == b.len()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
}
trait ReadSeek: Read + Seek {}
impl<T: Read + Seek> ReadSeek for T {}

/// Keep a per-job read budget, and give the server a chance to recover when
/// Linux reports prolonged I/O pressure. This is a conservative feedback
/// control, not a guarantee of a particular latency for other services.
struct AdaptiveReader<R> {
    inner: R,
    limit: u64,
    window_start: Instant,
    bytes: u64,
    last_pressure: Instant,
}
impl<R: Read> Read for AdaptiveReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.limit == 0 {
            return Err(std::io::Error::other("read limit must be nonzero"));
        }
        let n = self.inner.read(buf)?;
        self.bytes = self.bytes.saturating_add(n as u64);
        let target = Duration::from_secs_f64(self.bytes as f64 / self.limit as f64);
        if let Some(wait) = target.checked_sub(self.window_start.elapsed()) {
            std::thread::sleep(wait);
        }
        if self.window_start.elapsed() >= Duration::from_secs(2) {
            self.window_start = Instant::now();
            self.bytes = 0;
        }
        if self.last_pressure.elapsed() >= Duration::from_secs(1) {
            self.last_pressure = Instant::now();
            if let Ok(pressure) = std::fs::read_to_string("/proc/pressure/io") {
                let avg = pressure
                    .lines()
                    .find(|line| line.starts_with("some "))
                    .and_then(|line| {
                        line.split_whitespace()
                            .find_map(|v| v.strip_prefix("avg10="))
                    })
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(0.0);
                if avg >= 10.0 {
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        }
        Ok(n)
    }
}
impl<R: Seek> Seek for AdaptiveReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}
fn prepare(settings: &Settings, job: &Job) -> anyhow::Result<Prepared> {
    if !safe_relative(&job.source) {
        anyhow::bail!("invalid source path");
    }
    let path = std::fs::canonicalize(settings.source_root.join(&job.source))?;
    if !path.starts_with(&settings.source_root) {
        anyhow::bail!("source outside configured root");
    }
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > settings.max_source {
        anyhow::bail!("invalid source file or size limit");
    }
    let mut input = AdaptiveReader {
        inner: file,
        limit: settings.read_bytes_per_second,
        window_start: Instant::now(),
        bytes: 0,
        last_pressure: Instant::now(),
    };
    let before = file_hash(&mut input)?;
    if !same_source(&metadata, &input.inner.metadata()?) {
        anyhow::bail!("source changed during hashing");
    }
    input.seek(SeekFrom::Start(0))?;
    let mut spool = Staging::create_with_reserve(
        &settings.staging_root,
        settings.staging_limit,
        settings.disk_reserve,
    )?;
    let params = ChunkParams {
        min: 32768,
        average: 131072,
        max: 524288,
    };
    let limits = ArchiveLimits {
        max_entries: 100_000,
        max_file_bytes: settings.max_unpacked,
        max_unpacked_bytes: settings.max_unpacked,
    };
    let manifest = prepare_zip(&mut input, params, 1, limits, &mut spool)?;
    if !same_source(&metadata, &input.inner.metadata()?) {
        anyhow::bail!("source changed during processing");
    }
    Ok(Prepared {
        spool,
        manifest,
        source_sha: before,
        source_bytes: metadata.len(),
    })
}
async fn worker_loop(
    mut worker: Worker,
    settings: Settings,
    store: Arc<dyn ObjectStore>,
) -> anyhow::Result<()> {
    loop {
        let Some(job) = worker.next().await? else {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        };
        tracing::info!(job_id=%job.id, object_key=%job.object_key, "dedup job started");
        let prep_settings = settings.clone();
        let prep_job = job.clone();
        let prepared =
            tokio::task::spawn_blocking(move || prepare(&prep_settings, &prep_job)).await?;
        let result = match prepared {
            Ok(mut prepared) => {
                commit_archive(
                    &mut worker,
                    store.as_ref(),
                    &job,
                    &prepared.manifest,
                    prepared.source_sha,
                    prepared.source_bytes,
                    &mut prepared.spool,
                    settings.pack_limit,
                )
                .await
            }
            Err(err) => Err(err),
        };
        match result {
            Ok(()) => tracing::info!(job_id=%job.id, "dedup job complete"),
            Err(err) => {
                tracing::warn!(job_id=%job.id, error=%err, "dedup job failed");
                let detail = format!("{err:#}");
                let backend_failure = err.chain().any(|cause| {
                    cause.is::<object_store::Error>()
                        || cause.is::<sqlx::Error>()
                        || cause.is::<StoragePaused>()
                });
                if detail.contains("disk reserve reached") || backend_failure {
                    worker.defer(&job.id, &detail).await?;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                } else {
                    worker.finish(&job.id, Some(&detail)).await?;
                }
            }
        }
    }
}

pub async fn run(settings: Settings) -> anyhow::Result<()> {
    // Protect the private staging directory across databases or accidental
    // second processes before removing only files that this Loader can create.
    let staging_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(settings.staging_root.join(".loader.lock"))?;
    fs2::FileExt::try_lock_exclusive(&staging_lock)?;
    // A private runtime directory allows safe recovery of a stale socket after
    // a crash. Never remove a regular file, symlink or a listening socket.
    if let Ok(meta) = std::fs::symlink_metadata(&settings.socket) {
        let parent = settings
            .socket
            .parent()
            .ok_or_else(|| anyhow::anyhow!("socket parent missing"))?;
        if !meta.file_type().is_socket()
            || std::fs::metadata(parent)?.permissions().mode() & 0o077 != 0
        {
            anyhow::bail!("socket path exists or runtime directory is not private");
        }
        match tokio::net::UnixStream::connect(&settings.socket).await {
            Ok(_) => anyhow::bail!("another process is listening on socket"),
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(&settings.socket)?
            }
            Err(err) => return Err(err.into()),
        }
    }
    let queue = Queue::open(&settings.database_url, &settings.database_name).await?;
    let worker = queue.worker().await?;
    for entry in std::fs::read_dir(&settings.staging_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(id) = name
            .strip_prefix("ow-dedup-")
            .and_then(|n| n.strip_suffix(".spool"))
        else {
            continue;
        };
        if uuid::Uuid::parse_str(id).is_ok() && entry.file_type()?.is_file() {
            std::fs::remove_file(entry.path())?;
        }
    }
    let allow_http = settings.s3_endpoint.starts_with("http://");
    let store = AmazonS3Builder::new()
        .with_endpoint(&settings.s3_endpoint)
        .with_bucket_name(&settings.s3_bucket)
        .with_region(&settings.s3_region)
        .with_access_key_id(&settings.s3_access_key)
        .with_secret_access_key(&settings.s3_secret_key)
        .with_allow_http(allow_http)
        .with_virtual_hosted_style_request(false)
        .build()?;
    let listener = UnixListener::bind(&settings.socket)?;
    std::fs::set_permissions(&settings.socket, std::fs::Permissions::from_mode(0o600))?;
    let router = Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/jobs", post(enqueue))
        .route("/jobs/{id}", get(get_job))
        .route("/stats", get(get_stats))
        .route("/stats/games", get(get_game_stats))
        .with_state(Api { queue });
    let worker = worker_loop(worker, settings, Arc::new(store));
    tokio::select! {
        result = worker => result,
        result = axum::serve(listener, router) => { result?; Ok(()) }
    }
}

#[cfg(test)]
mod tests {
    use super::same_source;

    #[test]
    fn source_identity_detects_same_size_content_changes() {
        let path = std::env::temp_dir().join(format!("ow-identity-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, b"before").unwrap();
        let before = std::fs::metadata(&path).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        std::fs::write(&path, b"after!").unwrap();
        let after = std::fs::metadata(&path).unwrap();
        assert!(!same_source(&before, &after));
        std::fs::remove_file(path).unwrap();
    }
}
