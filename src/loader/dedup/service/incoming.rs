//! Bounded, private staging for files received by the new Loader.
//! The file becomes visible under its stable ID only after it is complete.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::loader::dedup::queue::{IncomingRegistryError, Queue};
use axum::body::Body;
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use tokio::{io::AsyncWriteExt, sync::Semaphore};

const INCOMING: &str = ".ow-incoming";
const MAX_INCOMING_FILES: usize = 4096;
const REGISTRY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub(super) async fn registry<T>(
    future: impl std::future::Future<Output = Result<T, IncomingRegistryError>>,
) -> Result<T, IncomingError> {
    tokio::time::timeout(REGISTRY_TIMEOUT, future)
        .await
        .map_err(|_| {
            IncomingError::Storage(io::Error::new(
                io::ErrorKind::TimedOut,
                "incoming registry timed out",
            ))
        })?
        .map_err(Into::into)
}

#[derive(Debug, thiserror::Error)]
pub enum IncomingError {
    #[error("another incoming operation is running")]
    Busy,
    #[error("incoming file already exists")]
    Exists,
    #[error("incoming file not found")]
    Missing,
    #[error("incoming file size limit exceeded")]
    Limit,
    #[error("incoming storage capacity or disk reserve reached")]
    Capacity,
    #[error("incoming content length did not match")]
    Length,
    #[error("incoming stream failed")]
    Stream,
    #[error("incoming storage unavailable")]
    Storage(#[from] io::Error),
    #[error(transparent)]
    Registry(#[from] IncomingRegistryError),
}

#[derive(serde::Serialize)]
pub struct Receipt {
    pub id: uuid::Uuid,
    pub source: String,
    pub bytes: u64,
    pub sha256: String,
}

pub struct Incoming {
    dir: PathBuf,
    limit: u64,
    max_file: u64,
    max_files: usize,
    reserve: u64,
    _lock: File,
    operation: Arc<Semaphore>,
}

struct Partial(PathBuf);
impl Drop for Partial {
    fn drop(&mut self) {
        // A cancelled or failed request must not leave a partial upload.
        let _ = fs::remove_file(&self.0);
    }
}

impl Incoming {
    /// Remove recoverable local copies left by a crash. Only hot-upload IDs
    /// with a verified S3 receipt or a durably completed job are eligible;
    /// private incoming files and uncertain sources are left untouched.
    pub async fn cleanup_hot_after_restart(
        &self,
        pool: &sqlx::MySqlPool,
    ) -> Result<u64, IncomingError> {
        let _permit = self
            .operation
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| IncomingError::Busy)?;
        let dir = self.dir.clone();
        let ids = tokio::task::spawn_blocking(move || {
            let mut ids = Vec::new();
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name
                    .to_str()
                    .ok_or_else(|| io::Error::other("invalid incoming name"))?;
                if name == ".lock" {
                    continue;
                }
                let id = uuid::Uuid::parse_str(name)
                    .map_err(|_| io::Error::other("unexpected incoming entry"))?;
                if !entry.file_type()?.is_file() {
                    return Err(io::Error::other("unexpected incoming entry"));
                }
                ids.push(id);
            }
            Ok::<_, io::Error>(ids)
        })
        .await
        .map_err(|_| io::Error::other("incoming cleanup scan failed"))??;
        let mut removed = 0;
        for id in ids {
            let safe: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM ow_hot_admission a WHERE a.upload_id=? AND (EXISTS(SELECT 1 FROM ow_hot_uploads u WHERE u.upload_id=a.upload_id AND u.state='stored') OR EXISTS(SELECT 1 FROM ow_dedup_jobs j JOIN ow_dedup_job_results r ON r.job_id=j.id WHERE j.id=a.upload_id AND j.status='complete')))")
                .bind(id.to_string()).fetch_one(pool).await.map_err(io::Error::other)?;
            if safe != 0 {
                tokio::fs::remove_file(self.dir.join(id.to_string())).await?;
                removed += 1;
            }
        }
        if removed != 0 {
            tokio::fs::File::open(&self.dir).await?.sync_all().await?;
        }
        Ok(removed)
    }

    /// Restore only the source currently being processed. The final local
    /// name becomes visible after the S3 bytes have passed size and SHA-256
    /// verification; interrupted downloads remain private partial files.
    pub async fn materialize_hot(
        &self,
        hot: &super::hot_receive::HotReceiver,
        id: uuid::Uuid,
    ) -> Result<Receipt, IncomingError> {
        let permit = self
            .operation
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| IncomingError::Busy)?;
        let attempt = hot
            .stored(id)
            .await
            .map_err(|error| IncomingError::Storage(io::Error::other(error)))?;
        if attempt.size > self.max_file || attempt.size > self.limit {
            return Err(IncomingError::Capacity);
        }
        let expected = attempt
            .sha256
            .ok_or_else(|| IncomingError::Storage(io::Error::other("incoming digest missing")))?;
        let target = self.dir.join(id.to_string());
        if tokio::fs::symlink_metadata(&target).await.is_ok() {
            let dir = self.dir.clone();
            let existing = tokio::task::spawn_blocking(move || inspect_file(&dir, id))
                .await
                .map_err(|_| {
                    IncomingError::Storage(io::Error::other("incoming inspection failed"))
                })??;
            let expected_hex: String = expected.iter().map(|byte| format!("{byte:02x}")).collect();
            if existing.bytes != attempt.size || existing.sha256 != expected_hex {
                return Err(IncomingError::Storage(io::Error::other(
                    "existing incoming file differs from S3 receipt",
                )));
            }
            return Ok(existing);
        }
        let dir = self.dir.clone();
        let (used, count, pending, available) = tokio::task::spawn_blocking(move || {
            let mut used = 0u64;
            let mut count = 0usize;
            let mut pending = 0u64;
            for entry in fs::read_dir(&dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name
                    .to_str()
                    .ok_or_else(|| io::Error::other("invalid incoming name"))?;
                if name == ".lock" {
                    continue;
                }
                let part = name.strip_prefix("part-");
                if uuid::Uuid::parse_str(part.unwrap_or(name)).is_err()
                    || !entry.file_type()?.is_file()
                {
                    return Err(io::Error::other("unexpected incoming entry"));
                }
                let metadata = entry.metadata()?;
                let length = metadata.len();
                used = used
                    .checked_add(length)
                    .ok_or_else(|| io::Error::other("incoming size overflow"))?;
                if part.is_some() {
                    // Already allocated blocks are reflected in available
                    // space; reserve only the remaining sparse portion.
                    let unallocated = length.saturating_sub(metadata.blocks().saturating_mul(512));
                    pending = pending
                        .checked_add(unallocated)
                        .ok_or_else(|| io::Error::other("incoming reserve overflow"))?;
                }
                count = count
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("incoming count overflow"))?;
            }
            Ok::<_, io::Error>((used, count, pending, fs2::available_space(dir)?))
        })
        .await
        .map_err(|_| IncomingError::Storage(io::Error::other("incoming reserve check failed")))??;
        if count >= self.max_files
            || used
                .checked_add(attempt.size)
                .is_none_or(|value| value > self.limit)
            || pending
                .checked_add(attempt.size)
                .and_then(|reserved| available.checked_sub(reserved))
                .is_none_or(|value| value < self.reserve)
        {
            return Err(IncomingError::Capacity);
        }
        let partial_path = self.dir.join(format!("part-{id}"));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&partial_path)?;
        let _partial = Partial(partial_path.clone());
        // Reserve the logical quota while holding the lock. Other lanes can
        // then account for this file while its S3 stream is still in flight.
        file.set_len(attempt.size)?;
        drop(permit);
        let mut file = tokio::fs::File::from_std(file);
        hot.restore_to(id, &mut file)
            .await
            .map_err(|error| IncomingError::Storage(io::Error::other(error)))?;
        file.sync_all().await?;
        file.set_permissions(fs::Permissions::from_mode(0o400))
            .await?;
        file.sync_all().await?;
        match tokio::fs::hard_link(&partial_path, &target).await {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                return Err(IncomingError::Exists)
            }
            Err(error) => return Err(error.into()),
        }
        tokio::fs::remove_file(&partial_path).await?;
        tokio::fs::File::open(&self.dir).await?.sync_all().await?;
        Ok(receipt(id, attempt.size, &expected))
    }

    /// Drop the temporary local copy after processing; its S3 object remains
    /// reserved and can be restored again until the job is fully reconciled.
    pub async fn discard_hot_local(&self, id: uuid::Uuid) -> Result<(), IncomingError> {
        let _permit = self
            .operation
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| IncomingError::Busy)?;
        match tokio::fs::remove_file(self.dir.join(id.to_string())).await {
            Ok(()) => tokio::fs::File::open(&self.dir).await?.sync_all().await?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
    /// Only the final immutable name can be submitted as a source. The
    /// temporary `part-*` path must never enter the durable job queue.
    pub async fn is_sealed_source(&self, source: &str) -> Result<bool, IncomingError> {
        let Some(id) = source.strip_prefix(".ow-incoming/") else {
            return Ok(false);
        };
        let Ok(id) = uuid::Uuid::parse_str(id) else {
            return Ok(false);
        };
        if source != format!("{INCOMING}/{id}") {
            return Ok(false);
        }
        let permit = self
            .operation
            .clone()
            .try_acquire_owned()
            .map_err(|_| IncomingError::Busy)?;
        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let path = dir.join(id.to_string());
            let meta = match fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(IncomingError::Storage(error)),
            };
            if !meta.is_file() || meta.permissions().mode() & 0o222 != 0 {
                return Ok(false);
            }
            // A cancelled publisher may have linked the final name just
            // before it could synchronize the directory. Re-sync both before
            // allowing the durable job to reference that name.
            File::open(path)?.sync_all()?;
            File::open(dir)?.sync_all()?;
            Ok(true)
        })
        .await
        .map_err(|_| IncomingError::Storage(io::Error::other("incoming validation failed")))?
    }

    pub fn open(root: &Path, limit: u64, max_file: u64, reserve: u64) -> io::Result<Self> {
        if limit == 0 || max_file == 0 {
            return Err(io::Error::other("incoming limits must be nonzero"));
        }
        let dir = root.join(INCOMING);
        match fs::DirBuilder::new().mode(0o700).create(&dir) {
            // Persist the directory entry itself as well as future uploads.
            Ok(()) => File::open(root)?.sync_all()?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let metadata = fs::symlink_metadata(&dir)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::other("incoming directory must be private"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(dir.join(".lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        // Only our uniquely named unfinished files are removed. A complete
        // file may belong to a durable job and is never removed at startup.
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return Err(io::Error::other("invalid incoming name"));
            };
            if let Some(id) = name.strip_prefix("part-") {
                if uuid::Uuid::parse_str(id).is_ok() && entry.file_type()?.is_file() {
                    fs::remove_file(entry.path())?;
                }
            }
        }
        Ok(Self {
            dir,
            limit,
            max_file,
            max_files: MAX_INCOMING_FILES,
            reserve,
            _lock: lock,
            operation: Arc::new(Semaphore::new(1)),
        })
    }

    #[cfg(test)]
    pub async fn put(
        &self,
        id: uuid::Uuid,
        expected: u64,
        body: Body,
    ) -> Result<Receipt, IncomingError> {
        self.put_inner(None, id, expected, body).await
    }

    pub async fn put_registered(
        &self,
        queue: &Queue,
        id: uuid::Uuid,
        expected: u64,
        body: Body,
    ) -> Result<Receipt, IncomingError> {
        self.put_inner(Some(queue), id, expected, body).await
    }

    async fn put_inner(
        &self,
        queue: Option<&Queue>,
        id: uuid::Uuid,
        expected: u64,
        mut body: Body,
    ) -> Result<Receipt, IncomingError> {
        let _permit = self
            .operation
            .clone()
            .try_acquire_owned()
            .map_err(|_| IncomingError::Busy)?;
        if let Some(queue) = queue {
            if !registry(queue.can_receive(id)).await? {
                return Err(IncomingError::Exists);
            }
        }
        if expected > self.max_file {
            return Err(IncomingError::Limit);
        }
        if expected > self.limit {
            return Err(IncomingError::Capacity);
        }
        let dir = self.dir.clone();
        let used = tokio::task::spawn_blocking({
            let dir = dir.clone();
            move || {
                let mut used = 0u64;
                let mut count = 0usize;
                let mut pending = 0u64;
                for entry in fs::read_dir(dir)? {
                    let entry = entry?;
                    let name = entry.file_name();
                    let name = name
                        .to_str()
                        .ok_or_else(|| io::Error::other("invalid incoming name"))?;
                    if name == ".lock" {
                        continue;
                    }
                    if uuid::Uuid::parse_str(name.strip_prefix("part-").unwrap_or(name)).is_err()
                        || !entry.file_type()?.is_file()
                    {
                        return Err(io::Error::other("unexpected incoming entry"));
                    }
                    let metadata = entry.metadata()?;
                    let length = metadata.len();
                    used = used
                        .checked_add(length)
                        .ok_or_else(|| io::Error::other("incoming size overflow"))?;
                    if name.starts_with("part-") {
                        let unallocated =
                            length.saturating_sub(metadata.blocks().saturating_mul(512));
                        pending = pending
                            .checked_add(unallocated)
                            .ok_or_else(|| io::Error::other("incoming reserve overflow"))?;
                    }
                    count = count
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("incoming count overflow"))?;
                }
                Ok::<_, io::Error>((used, count, pending))
            }
        })
        .await
        .map_err(|_| io::Error::other("incoming quota check failed"))??;
        if used.1 >= self.max_files || used.0.checked_add(expected).is_none_or(|v| v > self.limit) {
            return Err(IncomingError::Capacity);
        }
        let available = tokio::task::spawn_blocking({
            let dir = dir.clone();
            move || fs2::available_space(dir)
        })
        .await
        .map_err(|_| io::Error::other("incoming reserve check failed"))??;
        if used
            .2
            .checked_add(expected)
            .and_then(|reserved| available.checked_sub(reserved))
            .is_none_or(|v| v < self.reserve)
        {
            return Err(IncomingError::Capacity);
        }
        let final_path = dir.join(id.to_string());
        if tokio::fs::symlink_metadata(&final_path).await.is_ok() {
            return Err(IncomingError::Exists);
        }
        let partial_path = dir.join(format!("part-{id}"));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&partial_path)?;
        let _partial = Partial(partial_path.clone());
        let mut file = tokio::fs::File::from_std(file);
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        let mut checked_at = 0u64;
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|_| IncomingError::Stream)?;
            let Ok(bytes) = frame.into_data() else {
                continue;
            };
            size = size
                .checked_add(bytes.len() as u64)
                .ok_or(IncomingError::Limit)?;
            if size > expected {
                return Err(IncomingError::Length);
            }
            if size.saturating_sub(checked_at) >= 4 * 1024 * 1024 {
                let available = tokio::task::spawn_blocking({
                    let dir = dir.clone();
                    move || fs2::available_space(dir)
                })
                .await
                .map_err(|_| io::Error::other("incoming reserve check failed"))??;
                if available < self.reserve.saturating_add(bytes.len() as u64) {
                    return Err(IncomingError::Capacity);
                }
                checked_at = size;
            }
            file.write_all(&bytes).await?;
            hasher.update(&bytes);
        }
        if size != expected {
            return Err(IncomingError::Length);
        }
        file.sync_all().await?;
        file.set_permissions(fs::Permissions::from_mode(0o400))
            .await?;
        file.sync_all().await?;
        // hard_link fails if an ID already exists and cannot replace a file
        // that is in use by a queued job, even if a response was lost.
        match tokio::fs::hard_link(&partial_path, &final_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                return Err(IncomingError::Exists)
            }
            Err(error) => return Err(error.into()),
        }
        tokio::fs::remove_file(&partial_path).await?;
        tokio::fs::File::open(&dir).await?.sync_all().await?;
        let receipt = receipt(id, size, hasher.finalize().as_slice());
        if let Some(queue) = queue {
            registry(queue.register_incoming(id, receipt.bytes, &receipt.sha256)).await?;
        }
        Ok(receipt)
    }

    /// Two-phase removal: the database tombstone is durable before unlink.
    /// The caller must keep this future alive across HTTP cancellation.
    pub async fn release(&self, queue: &Queue, id: uuid::Uuid) -> Result<(), IncomingError> {
        let _permit = self
            .operation
            .clone()
            .try_acquire_owned()
            .map_err(|_| IncomingError::Busy)?;
        if !registry(queue.begin_incoming_release(id)).await? {
            return Ok(());
        }
        let path = self.dir.join(id.to_string());
        match tokio::fs::remove_file(path).await {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        tokio::fs::File::open(&self.dir).await?.sync_all().await?;
        registry(queue.finish_incoming_release(id)).await?;
        Ok(())
    }

    pub async fn inspect(&self, id: uuid::Uuid) -> Result<Receipt, IncomingError> {
        let permit = self
            .operation
            .clone()
            .try_acquire_owned()
            .map_err(|_| IncomingError::Busy)?;
        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            inspect_file(&dir, id)
        })
        .await
        .map_err(|_| IncomingError::Storage(io::Error::other("incoming inspection failed")))?
    }
}

fn inspect_file(dir: &Path, id: uuid::Uuid) -> Result<Receipt, IncomingError> {
    let path = dir.join(id.to_string());
    let metadata = match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_file() && meta.permissions().mode() & 0o222 == 0 => meta,
        Ok(_) => {
            return Err(IncomingError::Storage(io::Error::other(
                "invalid incoming file",
            )))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(IncomingError::Missing)
        }
        Err(error) => return Err(error.into()),
    };
    let mut file = File::open(&path)?;
    file.sync_all()?;
    File::open(
        path.parent()
            .ok_or_else(|| io::Error::other("incoming parent missing"))?,
    )?
    .sync_all()?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 128 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(receipt(id, metadata.len(), hash.finalize().as_slice()))
}

fn receipt(id: uuid::Uuid, bytes: u64, digest: &[u8]) -> Receipt {
    Receipt {
        id,
        source: format!("{INCOMING}/{id}"),
        bytes,
        sha256: digest.iter().map(|b| format!("{b:02x}")).collect(),
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_incoming.rs"]
mod tests;
