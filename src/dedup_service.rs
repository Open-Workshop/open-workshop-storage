//! Isolated Loader mode: durable queue, local Unix socket, S3/MySQL storage.
//! No legacy upload or migration routes are exposed by this mode.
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
use object_store::{aws::{AmazonS3Builder, Checksum}, prefix::PrefixStore, ClientOptions, ObjectStore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::UnixListener;

use crate::{
    dedup_archive::{prepare_zip, ArchiveLimits},
    dedup_commit::{
        cleanup_abandoned_packs, commit_archive, commit_batch, commit_delete, BatchItem,
        IngestMetrics,
    },
    dedup_experimental::{ArchiveManifest, ChunkParams},
    dedup_queue::{Job, Queue, StoragePaused, Worker},
    dedup_staging::{BufferedStaging, Staging},
    dedup_whole::{delete_file, publish_version, register_version},
    dedup_whole_transfer::{cleanup_abandoned_files, recover_multiparts, upload_verified},
};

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
        };
        if settings.s3_timeout_seconds == 0
            || settings.read_bytes_per_second == 0
            || settings.staging_limit == 0
            || settings.max_source == 0
            || settings.max_unpacked == 0
        {
            anyhow::bail!("dedup limits must be nonzero");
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

#[derive(Deserialize)]
struct DeleteRequest {
    object_key: String,
    request_id: Option<uuid::Uuid>,
}

async fn enqueue_delete(
    State(api): State<Api>,
    Json(req): Json<DeleteRequest>,
) -> impl IntoResponse {
    match api
        .queue
        .enqueue_delete(
            &req.object_key,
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
            tracing::warn!(error=%err, "dedup delete enqueue failed");
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"invalid request or queue unavailable"})),
            )
                .into_response()
        }
    }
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

async fn enqueue_replace(State(api): State<Api>, Json(req): Json<Submit>) -> impl IntoResponse {
    if !safe_relative(&req.source) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"source must be a relative path"})),
        )
            .into_response();
    }
    match api
        .queue
        .enqueue_replace(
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
            tracing::warn!(error=%err, "dedup replacement enqueue failed");
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"invalid request or queue unavailable"})),
            )
                .into_response()
        }
    }
}

async fn enqueue_file_job(
    State(api): State<Api>,
    AxumPath(operation): AxumPath<String>,
    Json(req): Json<Submit>,
) -> impl IntoResponse {
    let kind = match operation.as_str() {
        "put" => "put_file",
        "replace" => "replace_file",
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    if !safe_relative(&req.source) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match api
        .queue
        .enqueue_file(
            kind,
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
            tracing::warn!(error=%err, "file enqueue failed");
            StatusCode::BAD_REQUEST.into_response()
        }
    }
}

async fn enqueue_file_delete(
    State(api): State<Api>,
    Json(req): Json<DeleteRequest>,
) -> impl IntoResponse {
    match api
        .queue
        .enqueue_file(
            "delete_file",
            &req.object_key,
            "",
            &serde_json::json!({}),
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
            tracing::warn!(error=%err, "file delete enqueue failed");
            StatusCode::BAD_REQUEST.into_response()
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
async fn retry_job(State(api): State<Api>, AxumPath(id): AxumPath<String>) -> impl IntoResponse {
    match api.queue.retry_failed(&id).await {
        // A completed or rapidly failed job can be observed if a retry's
        // response was lost. Returning its ID makes the retry idempotent;
        // the client reconciles the authoritative status separately.
        Ok(Some(job)) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"id": job.id, "status": job.status})),
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup retry failed");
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
async fn get_queue_depth(State(api): State<Api>) -> impl IntoResponse {
    match api.queue.queue_depth().await {
        Ok(depth) => (StatusCode::OK, Json(serde_json::json!(depth))).into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup queue depth failed");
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
    metrics: IngestMetrics,
}

struct StagedJob {
    job: Job,
    prepared: Prepared,
}

fn manifest_memory_estimate(manifest: &ArchiveManifest) -> usize {
    let mut bytes = 0usize;
    for file in &manifest.files {
        bytes = bytes
            .saturating_add(256)
            .saturating_add(file.content.path.len())
            .saturating_add(file.content.chunks.len().saturating_mul(64));
    }
    for directory in &manifest.directories {
        bytes = bytes.saturating_add(128 + directory.len());
    }
    for link in &manifest.symlinks {
        bytes = bytes.saturating_add(256 + link.path.len() + link.target.len());
    }
    bytes
}

async fn flush_staged(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    pack_limit: usize,
    pending: &mut Vec<StagedJob>,
) -> anyhow::Result<bool> {
    if pending.is_empty() {
        return Ok(false);
    }
    let result = if pending.len() == 1 {
        let item = &mut pending[0];
        commit_archive(
            worker,
            store,
            &item.job,
            &item.prepared.manifest,
            item.prepared.source_sha,
            item.prepared.source_bytes,
            &mut item.prepared.spool,
            pack_limit,
            &item.prepared.metrics,
        )
        .await
    } else {
        let mut items: Vec<_> = pending
            .iter_mut()
            .map(|item| BatchItem {
                job: &item.job,
                manifest: &item.prepared.manifest,
                source_sha256: item.prepared.source_sha,
                source_bytes: item.prepared.source_bytes,
                spool: &mut item.prepared.spool,
                metrics: &item.prepared.metrics,
            })
            .collect();
        commit_batch(worker, store, &mut items, pack_limit).await
    };
    match result {
        Ok(()) => {
            tracing::info!(jobs = pending.len(), "dedup batch complete");
            pending.clear();
            Ok(false)
        }
        Err(err)
            if is_backend_failure(&err) || format!("{err:#}").contains("disk reserve reached") =>
        {
            let detail = format!("{err:#}");
            for item in pending.iter() {
                worker.defer(&item.job.id, &detail).await?;
            }
            pending.clear();
            Ok(true)
        }
        Err(err) if pending.len() > 1 => {
            // A malformed or already existing archive must not fail the other
            // archives. Retry individually to isolate the offending job.
            tracing::warn!(error=%err, jobs=pending.len(), "dedup batch falling back to individual jobs");
            let mut deferred = false;
            for mut item in pending.drain(..) {
                if deferred {
                    worker
                        .defer(&item.job.id, "backend unavailable after batch fallback")
                        .await?;
                    continue;
                }
                let result = commit_archive(
                    worker,
                    store,
                    &item.job,
                    &item.prepared.manifest,
                    item.prepared.source_sha,
                    item.prepared.source_bytes,
                    &mut item.prepared.spool,
                    pack_limit,
                    &item.prepared.metrics,
                )
                .await;
                if let Err(error) = result {
                    let detail = format!("{error:#}");
                    if is_backend_failure(&error) || detail.contains("disk reserve reached") {
                        worker.defer(&item.job.id, &detail).await?;
                        deferred = true;
                    } else {
                        worker.finish(&item.job.id, Some(&detail)).await?;
                    }
                }
            }
            Ok(deferred)
        }
        Err(err) => {
            let detail = format!("{err:#}");
            worker.finish(&pending[0].job.id, Some(&detail)).await?;
            pending.clear();
            Ok(false)
        }
    }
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

/// Additional fixed per-job source read ceiling; the host-level shared cgroup
/// imposes the scheduled budget on both Loader and S3 device I/O.
struct RateLimitedReader<R> {
    inner: R,
    limit: u64,
    window_start: Instant,
    bytes: u64,
    total_bytes: u64,
    read_calls: u64,
    seek_calls: u64,
}
impl<R: Read> Read for RateLimitedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.limit == 0 {
            return Err(std::io::Error::other("read limit must be nonzero"));
        }
        let n = self.inner.read(buf)?;
        self.bytes = self.bytes.saturating_add(n as u64);
        self.total_bytes = self.total_bytes.saturating_add(n as u64);
        self.read_calls = self.read_calls.saturating_add(1);
        let target = Duration::from_secs_f64(self.bytes as f64 / self.limit as f64);
        if let Some(wait) = target.checked_sub(self.window_start.elapsed()) {
            std::thread::sleep(wait);
        }
        if self.window_start.elapsed() >= Duration::from_secs(2) {
            self.window_start = Instant::now();
            self.bytes = 0;
        }
        Ok(n)
    }
}
impl<R: Seek> Seek for RateLimitedReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.seek_calls = self.seek_calls.saturating_add(1);
        self.inner.seek(pos)
    }
}
fn prepare(
    settings: &Settings,
    job: &Job,
    pool: sqlx::MySqlPool,
    runtime: tokio::runtime::Handle,
) -> anyhow::Result<Prepared> {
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
    let mut input = RateLimitedReader {
        inner: file,
        limit: settings.read_bytes_per_second,
        window_start: Instant::now(),
        bytes: 0,
        total_bytes: 0,
        read_calls: 0,
        seek_calls: 0,
    };
    let started = Instant::now();
    let before = file_hash(&mut input)?;
    let hash_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if !same_source(&metadata, &input.inner.metadata()?) {
        anyhow::bail!("source changed during hashing");
    }
    input.seek(SeekFrom::Start(0))?;
    let staging = Staging::create_with_reserve(
        &settings.staging_root,
        settings.staging_limit,
        settings.disk_reserve,
    )?;
    let mut spool = BufferedStaging::new(staging, pool, runtime);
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
    let started = Instant::now();
    let manifest = prepare_zip(&mut input, params, 1, limits, &mut spool)?;
    let prepare_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let (spool, lookup) = spool.into_parts();
    if !same_source(&metadata, &input.inner.metadata()?) {
        anyhow::bail!("source changed during processing");
    }
    Ok(Prepared {
        spool,
        manifest,
        source_sha: before,
        source_bytes: metadata.len(),
        metrics: IngestMetrics {
            hash_ms,
            prepare_ms,
            source_read_bytes: input.total_bytes,
            source_read_calls: input.read_calls,
            source_seek_calls: input.seek_calls,
            lookup,
            s3_checksum_verified: settings.s3_checksum_verified,
        },
    })
}

fn prepare_whole(
    settings: &Settings,
    job: &Job,
) -> anyhow::Result<(File, u64, [u8; 32], u64, String)> {
    if !safe_relative(&job.source) {
        anyhow::bail!("invalid whole-file source path");
    }
    let path = std::fs::canonicalize(settings.file_source_root.join(&job.source))?;
    if !path.starts_with(&settings.file_source_root) {
        anyhow::bail!("whole-file source outside configured root");
    }
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > settings.max_source {
        anyhow::bail!("invalid whole-file source or size limit");
    }
    if let Some(expected) = job.attributes.get("source_size_bytes") {
        if expected.as_u64() != Some(metadata.len()) {
            anyhow::bail!("whole-file source size changed since planning");
        }
    }
    if let Some(expected) = job.attributes.get("source_mtime_ns") {
        let actual = i128::from(metadata.mtime()) * 1_000_000_000
            + i128::from(metadata.mtime_nsec());
        if expected.as_u64().map(i128::from) != Some(actual) {
            anyhow::bail!("whole-file source timestamp changed since planning");
        }
    }
    let mut reader = RateLimitedReader {
        inner: file,
        limit: settings.read_bytes_per_second,
        window_start: Instant::now(),
        bytes: 0,
        total_bytes: 0,
        read_calls: 0,
        seek_calls: 0,
    };
    let started = Instant::now();
    let hash = file_hash(&mut reader)?;
    if !same_source(&metadata, &reader.inner.metadata()?) {
        anyhow::bail!("whole-file source changed during hashing");
    }
    let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let content_type = match job.attributes.get("content_type") {
        None => "application/octet-stream",
        Some(value) => value
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("content_type must be a string"))?,
    }
    .to_owned();
    Ok((reader.inner, metadata.len(), hash, elapsed, content_type))
}
async fn worker_loop(
    mut worker: Worker,
    lookup_pool: sqlx::MySqlPool,
    settings: Settings,
    store: Arc<dyn ObjectStore>,
    bucket: Box<s3::Bucket>,
) -> anyhow::Result<()> {
    let mut next_cleanup = Instant::now() + Duration::from_secs(600);
    let mut next_recovery = Instant::now();
    let mut pending = Vec::<StagedJob>::new();
    let mut pending_bytes = 0u64;
    let mut pending_manifest_memory = 0usize;
    loop {
        // Recovery precedes claiming work so a retried job never hides its
        // previous multipart upload by becoming running again.
        if Instant::now() >= next_recovery {
            match recover_multiparts(&mut worker, &bucket, &settings.s3_prefix, 10).await {
                Ok(_) => {}
                Err(error) if error.downcast_ref::<StoragePaused>().is_some() => {}
                Err(error) if is_backend_failure(&error) => {
                    tracing::warn!(%error, "multipart recovery deferred");
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    continue;
                }
                Err(error) => return Err(error),
            }
            next_recovery = Instant::now() + Duration::from_secs(60);
        }
        if Instant::now() >= next_cleanup {
            // Cleanup is part of recovering interrupted uploads, not pack
            // optimization. Leave the DB record intact on a timed-out delete.
            match tokio::time::timeout(
                Duration::from_secs(30),
                cleanup_abandoned_packs(&mut worker, store.as_ref(), 86_400, 10),
            )
            .await
            {
                Ok(Ok(count)) if count > 0 => tracing::info!(count, "abandoned packs removed"),
                Ok(Ok(_)) => {}
                Ok(Err(err)) => tracing::warn!(error=%err, "abandoned pack cleanup deferred"),
                Err(_) => tracing::warn!("abandoned pack cleanup timed out"),
            }
            next_cleanup = Instant::now() + Duration::from_secs(600);
            if let Err(error) =
                cleanup_abandoned_files(&mut worker, store.as_ref(), 86_400, 10).await
            {
                tracing::warn!(%error, "abandoned whole-file cleanup deferred");
            }
        }
        let Some(job) = worker.next().await? else {
            if flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?
            {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            pending_bytes = 0;
            pending_manifest_memory = 0;
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        };
        tracing::info!(job_id=%job.id, object_key=%job.object_key, "dedup job started");
        if matches!(
            job.operation.as_str(),
            "put_file" | "replace_file" | "delete_file"
        ) {
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer(&job.id, "backend unavailable before whole-file operation")
                    .await?;
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
            let result = if job.operation == "delete_file" {
                delete_file(&mut worker, &job).await.map(|_| ())
            } else {
                let prep_settings = settings.clone();
                let prep_job = job.clone();
                let prepared =
                    tokio::task::spawn_blocking(move || prepare_whole(&prep_settings, &prep_job))
                        .await?;
                match prepared {
                    Err(error) => Err(error),
                    Ok((file, size, hash, hash_ms, content_type)) => {
                        let version = uuid::Uuid::new_v4();
                        match register_version(
                            &mut worker,
                            &job,
                            version,
                            size,
                            hash,
                            Some(&content_type),
                        )
                        .await
                        {
                            Err(error) => Err(error),
                            Ok(()) => match upload_verified(
                                &mut worker,
                                &job,
                                version,
                                file,
                                size,
                                hash,
                                Some(hash_ms),
                                &content_type,
                                &bucket,
                                store.as_ref(),
                                &settings.s3_prefix,
                            )
                            .await
                            {
                                Err(error) => Err(error),
                                Ok(_) => publish_version(&mut worker, &job, version).await,
                            },
                        }
                    }
                }
            };
            match result {
                Ok(()) => tracing::info!(job_id=%job.id, "whole-file operation complete"),
                Err(error) if is_backend_failure(&error) => {
                    worker.defer(&job.id, &format!("{error:#}")).await?;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Err(error) => worker.finish(&job.id, Some(&format!("{error:#}"))).await?,
            }
            continue;
        }
        if job.operation == "delete" {
            // Preserve queue order: no earlier prepared write may commit after
            // this delete. On backend trouble retry the delete as well.
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer(&job.id, "backend unavailable before delete")
                    .await?;
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
            match commit_delete(&mut worker, &job).await {
                Ok(removed) => tracing::info!(job_id=%job.id, removed, "dedup delete complete"),
                Err(err) if is_backend_failure(&err) => {
                    worker.defer(&job.id, &format!("{err:#}")).await?;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                Err(err) => worker.finish(&job.id, Some(&format!("{err:#}"))).await?,
            }
            continue;
        }
        let is_replace = job.operation == "replace";
        if is_replace {
            let deferred = flush_staged(
                &mut worker,
                store.as_ref(),
                settings.pack_limit,
                &mut pending,
            )
            .await?;
            pending_bytes = 0;
            pending_manifest_memory = 0;
            if deferred {
                worker
                    .defer(&job.id, "backend unavailable before replacement")
                    .await?;
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
        }
        if job.operation != "ingest" && !is_replace {
            anyhow::bail!("unknown job operation");
        }
        let prep_settings = settings.clone();
        let prep_job = job.clone();
        let prep_pool = lookup_pool.clone();
        let runtime = tokio::runtime::Handle::current();
        let prepared = tokio::task::spawn_blocking(move || {
            prepare(&prep_settings, &prep_job, prep_pool, runtime)
        })
        .await?;
        match prepared {
            Ok(prepared) => {
                let staged_bytes = prepared.spool.bytes();
                let manifest_memory = manifest_memory_estimate(&prepared.manifest);
                if !pending.is_empty()
                    && (pending.len() >= 64
                        || pending_bytes.saturating_add(staged_bytes) > settings.pack_limit as u64
                        || pending_manifest_memory.saturating_add(manifest_memory)
                            > 16 * 1024 * 1024)
                {
                    let deferred = flush_staged(
                        &mut worker,
                        store.as_ref(),
                        settings.pack_limit,
                        &mut pending,
                    )
                    .await?;
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    if deferred {
                        worker
                            .defer(&job.id, "backend unavailable after batch deferral")
                            .await?;
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        continue;
                    }
                }
                pending_bytes = pending_bytes.saturating_add(staged_bytes);
                pending_manifest_memory = pending_manifest_memory.saturating_add(manifest_memory);
                pending.push(StagedJob { job, prepared });
                if is_replace
                    || pending.len() >= 64
                    || pending_bytes >= settings.pack_limit as u64
                    || pending_manifest_memory >= 16 * 1024 * 1024
                {
                    let deferred = flush_staged(
                        &mut worker,
                        store.as_ref(),
                        settings.pack_limit,
                        &mut pending,
                    )
                    .await?;
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    if deferred {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                }
            }
            Err(err) => {
                tracing::warn!(job_id=%job.id, error=%err, "dedup job failed");
                let detail = format!("{err:#}");
                let backend_failure = is_backend_failure(&err);
                if detail.contains("disk reserve reached") || backend_failure {
                    worker.defer(&job.id, &detail).await?;
                    for item in pending.drain(..) {
                        worker
                            .defer(&item.job.id, "backend unavailable during batch preparation")
                            .await?;
                    }
                    pending_bytes = 0;
                    pending_manifest_memory = 0;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                } else {
                    worker.finish(&job.id, Some(&detail)).await?;
                }
            }
        }
    }
}

pub(crate) fn is_backend_failure(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause.is::<object_store::Error>()
            || cause.is::<s3::error::S3Error>()
            || cause.is::<sqlx::Error>()
            || cause.is::<StoragePaused>()
            // std::io::Error does not necessarily expose the wrapped SQL
            // error itself through Error::source(). Buffered staging retains
            // it as the io error's payload, so inspect that explicitly.
            || cause.downcast_ref::<std::io::Error>().and_then(|e| e.get_ref())
                .is_some_and(|inner| inner.is::<sqlx::Error>())
    })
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
    let bucket_identity = if settings.s3_prefix.is_empty() {
        settings.s3_bucket.clone()
    } else {
        format!("{}/{}", settings.s3_bucket, settings.s3_prefix)
    };
    let worker = queue
        .worker_for_storage(&settings.s3_endpoint, &bucket_identity, &settings.s3_region)
        .await?;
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
    let store_builder = AmazonS3Builder::new()
        .with_endpoint(&settings.s3_endpoint)
        .with_bucket_name(&settings.s3_bucket)
        .with_region(&settings.s3_region)
        .with_access_key_id(&settings.s3_access_key)
        .with_secret_access_key(&settings.s3_secret_key)
        .with_client_options(
            ClientOptions::new().with_timeout(Duration::from_secs(settings.s3_timeout_seconds)),
        )
        .with_allow_http(allow_http)
        .with_virtual_hosted_style_request(false);
    let store = if settings.s3_checksum_verified {
        store_builder.with_checksum_algorithm(Checksum::SHA256)
    } else {
        store_builder
    }.build()?;
    let store: Arc<dyn ObjectStore> = if settings.s3_prefix.is_empty() {
        Arc::new(store)
    } else {
        Arc::new(PrefixStore::new(store, settings.s3_prefix.as_str()))
    };
    let credentials = s3::creds::Credentials::new(
        Some(&settings.s3_access_key),
        Some(&settings.s3_secret_key),
        None,
        None,
        None,
    )?;
    let bucket = s3::Bucket::new(
        &settings.s3_bucket,
        s3::Region::Custom {
            region: settings.s3_region.clone(),
            endpoint: settings.s3_endpoint.clone(),
        },
        credentials,
    )?
    .with_path_style()
    .with_request_timeout(Duration::from_secs(settings.s3_timeout_seconds))?;
    let listener = UnixListener::bind(&settings.socket)?;
    std::fs::set_permissions(&settings.socket, std::fs::Permissions::from_mode(0o600))?;
    let lookup_pool = queue.read_pool();
    let router = Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/jobs", post(enqueue))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/retry", post(retry_job))
        .route("/stats", get(get_stats))
        .route("/queue", get(get_queue_depth))
        .route("/jobs/delete", post(enqueue_delete))
        .route("/jobs/replace", post(enqueue_replace))
        .route("/jobs/files/{operation}", post(enqueue_file_job))
        .route("/jobs/files/delete", post(enqueue_file_delete))
        .route("/stats/games", get(get_game_stats))
        .with_state(Api { queue });
    let worker = worker_loop(worker, lookup_pool, settings, store, bucket);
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
