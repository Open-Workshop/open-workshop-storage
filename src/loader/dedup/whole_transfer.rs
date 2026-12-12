//! Bounded-memory S3 transport for immutable whole-file versions.
//!
//! The caller registers a pending version before calling this module. The
//! low-level multipart API exposes its upload ID so it can be recorded before
//! sending parts and later recovered after a process crash.

use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::{
    path::Path, Attribute, Attributes, ObjectStore, ObjectStoreExt, PutMode, PutOptions,
};
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::loader::dedup::queue::{Job, Worker};
use crate::loader::dedup::whole::{
    clear_multipart, ensure_pending_version, interrupted_multiparts, mark_verified_with_metrics,
    record_multipart, FileVersionMetrics,
};
use crate::shared::s3_telemetry;

const MIN_PART: u64 = 8 * 1024 * 1024;
pub(crate) const SMALL_UPLOAD_LIMIT: u64 = MIN_PART;
const MAX_PART: u64 = 64 * 1024 * 1024;
const MAX_PARTS: u64 = 10_000;

#[derive(Clone, Debug, Default)]
pub struct WholeTransferMetrics {
    pub upload_ms: u64,
    pub verify_ms: u64,
    pub parts: u32,
    pub source_bytes: u64,
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn physical_key(prefix: &str, relative: &str) -> anyhow::Result<String> {
    if !prefix.is_empty()
        && (prefix.starts_with('/')
            || prefix.ends_with('/')
            || prefix.contains("//")
            || !prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_')))
    {
        anyhow::bail!("invalid S3 prefix");
    }
    Ok(if prefix.is_empty() {
        relative.to_owned()
    } else {
        format!("{prefix}/{relative}")
    })
}

/// Abort exact persisted uploads belonging to jobs that are no longer running.
pub async fn recover_multiparts(
    worker: &mut Worker,
    bucket: &s3::Bucket,
    prefix: &str,
    limit: u32,
) -> anyhow::Result<u64> {
    let rows = interrupted_multiparts(worker, limit).await?;
    let mut recovered = 0;
    for row in rows {
        worker.assert_lock().await?;
        let key = physical_key(prefix, &row.s3_key)?;
        match s3_telemetry::multipart(
            bucket,
            "primary",
            s3_telemetry::MultipartOperation::Abort,
            bucket.abort_upload(&key, &row.upload_id),
        )
        .await
        {
            Ok(()) => {}
            Err(s3::error::S3Error::HttpFailWithBody(404, ref body))
                if body.contains("NoSuchUpload") => {}
            Err(error) => return Err(error.into()),
        }
        if !clear_multipart(worker, row.version_id, &row.upload_id).await? {
            anyhow::bail!("multipart recovery record changed");
        }
        recovered += 1;
    }
    Ok(recovered)
}

/// Reclaim only old unpublished objects with no active multipart transfer.
/// Live and retired objects are intentionally never selected by this cleanup.
pub async fn cleanup_abandoned_files(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    grace_seconds: u64,
    limit: u32,
) -> anyhow::Result<u64> {
    if grace_seconds < 86_400 || limit == 0 || limit > 100 {
        anyhow::bail!("invalid whole-file cleanup limits");
    }
    worker.assert_lock().await?;
    let rows = sqlx::query("SELECT v.id,v.s3_key FROM ow_dedup_file_versions v INNER JOIN ow_dedup_jobs j ON j.id=v.job_id WHERE v.state='pending' AND v.created_at<=DATE_SUB(CURRENT_TIMESTAMP(6),INTERVAL ? SECOND) AND j.status<>'running' AND NOT EXISTS (SELECT 1 FROM ow_dedup_file_uploads u WHERE u.version_id=v.id) AND NOT EXISTS (SELECT 1 FROM ow_dedup_files f WHERE f.version_id=v.id) ORDER BY v.created_at LIMIT ?")
        .bind(grace_seconds).bind(limit).fetch_all(&mut *worker.connection).await?;
    let mut removed = 0;
    for row in rows {
        worker.assert_lock().await?;
        let bytes: Vec<u8> = row.try_get("id")?;
        let key: Vec<u8> = row.try_get("s3_key")?;
        let id = uuid::Uuid::from_slice(&bytes)?;
        let key = std::str::from_utf8(&key)?;
        if key != format!("objects/{id}") {
            anyhow::bail!("refusing cleanup of unexpected whole-file key");
        }
        match store.delete(&Path::from(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        let deleted = sqlx::query("DELETE FROM ow_dedup_file_versions WHERE id=? AND state='pending' AND NOT EXISTS (SELECT 1 FROM ow_dedup_file_uploads u WHERE u.version_id=ow_dedup_file_versions.id) AND NOT EXISTS (SELECT 1 FROM ow_dedup_files f WHERE f.version_id=ow_dedup_file_versions.id)")
            .bind(id.as_bytes().to_vec()).execute(&mut *worker.connection).await?.rows_affected();
        if deleted != 1 {
            anyhow::bail!("whole-file cleanup state changed");
        }
        removed += 1;
    }
    Ok(removed)
}

fn part_size(size: u64) -> anyhow::Result<usize> {
    let needed = size.div_ceil(MAX_PARTS).max(MIN_PART);
    let rounded = needed
        .div_ceil(1024 * 1024)
        .checked_mul(1024 * 1024)
        .ok_or_else(|| anyhow::anyhow!("file size overflow"))?;
    if rounded > MAX_PART {
        anyhow::bail!("file exceeds bounded multipart capacity");
    }
    Ok(usize::try_from(rounded)?)
}

async fn verify_object(
    store: &dyn ObjectStore,
    path: &Path,
    expected_size: u64,
    expected_hash: &[u8; 32],
) -> anyhow::Result<()> {
    let mut stream = store.get(path).await?.into_stream();
    let mut hash = Sha256::new();
    let mut size = 0u64;
    while let Some(bytes) = stream.try_next().await? {
        size = size
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| anyhow::anyhow!("object size overflow"))?;
        if size > expected_size {
            anyhow::bail!("S3 object exceeds expected size");
        }
        hash.update(&bytes);
    }
    if size != expected_size || hash.finalize().as_slice() != expected_hash {
        anyhow::bail!("S3 whole-file verification failed");
    }
    Ok(())
}

/// Transfer one already-registered immutable small object without borrowing
/// the queue connection. Publication remains the serialized worker's job.
pub(crate) async fn upload_small_object(
    store: &dyn ObjectStore,
    id: uuid::Uuid,
    source: std::fs::File,
    expected_size: u64,
    expected_hash: [u8; 32],
    content_type: &str,
) -> anyhow::Result<WholeTransferMetrics> {
    if expected_size > SMALL_UPLOAD_LIMIT
        || content_type.is_empty()
        || content_type.len() > 255
        || content_type.bytes().any(|b| b.is_ascii_control())
    {
        anyhow::bail!("invalid small object upload");
    }
    let path = Path::from(format!("objects/{id}"));
    let mut source = tokio::fs::File::from_std(source);
    source.seek(std::io::SeekFrom::Start(0)).await?;
    let start = Instant::now();
    let mut data = Vec::with_capacity(expected_size as usize);
    (&mut source)
        .take(expected_size + 1)
        .read_to_end(&mut data)
        .await?;
    if data.len() as u64 != expected_size || Sha256::digest(&data).as_slice() != expected_hash {
        anyhow::bail!("source changed during whole-file upload");
    }
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::ContentType, content_type.to_owned().into());
    let result = store
        .put_opts(
            &path,
            Bytes::from(data).into(),
            PutOptions {
                mode: PutMode::Create,
                attributes,
                ..Default::default()
            },
        )
        .await;
    let upload_ms = elapsed_ms(start);
    let verification = Instant::now();
    let check = verify_object(store, &path, expected_size, &expected_hash).await;
    let verify_ms = elapsed_ms(verification);
    match (result, check) {
        (_, Ok(())) => {}
        (Err(error), Err(_)) => return Err(error.into()),
        (Ok(_), Err(error)) => return Err(error),
    }
    Ok(WholeTransferMetrics {
        upload_ms,
        verify_ms,
        parts: 0,
        source_bytes: expected_size,
    })
}

/// Upload and verify a previously registered file version. `bucket` and
/// `store` must reference the same configured bucket/prefix; `store` is
/// already prefix-wrapped while `bucket` receives the physical key explicitly.
#[expect(
    clippy::too_many_arguments,
    reason = "Keep the existing transaction inputs explicit while preserving the ingestion API"
)]
pub async fn upload_verified(
    worker: &mut Worker,
    job: &Job,
    id: uuid::Uuid,
    source: std::fs::File,
    expected_size: u64,
    expected_hash: [u8; 32],
    source_hash_ms: Option<u64>,
    content_type: &str,
    bucket: &s3::Bucket,
    store: &dyn ObjectStore,
    prefix: &str,
) -> anyhow::Result<WholeTransferMetrics> {
    if !matches!(job.operation.as_str(), "put_file" | "replace_file") || job.status != "running" {
        anyhow::bail!("expected a running whole-file write job");
    }
    if content_type.is_empty()
        || content_type.len() > 255
        || content_type.bytes().any(|b| b.is_ascii_control())
    {
        anyhow::bail!("invalid content type");
    }
    ensure_pending_version(worker, job, id, expected_size, &expected_hash, content_type).await?;
    let part_size = part_size(expected_size)?;
    let relative_key = format!("objects/{id}");
    let physical_key = physical_key(prefix, &relative_key)?;
    let path = Path::from(relative_key);
    let mut source = tokio::fs::File::from_std(source);
    source.seek(std::io::SeekFrom::Start(0)).await?;
    let mut metrics = WholeTransferMetrics {
        source_bytes: expected_size,
        ..Default::default()
    };
    let start = Instant::now();
    if expected_size <= MIN_PART {
        let mut data = Vec::with_capacity(expected_size as usize);
        (&mut source)
            .take(expected_size + 1)
            .read_to_end(&mut data)
            .await?;
        if data.len() as u64 != expected_size || Sha256::digest(&data).as_slice() != expected_hash {
            anyhow::bail!("source changed during whole-file upload");
        }
        let mut attributes = Attributes::new();
        attributes.insert(Attribute::ContentType, content_type.to_owned().into());
        let result = store
            .put_opts(
                &path,
                Bytes::from(data).into(),
                PutOptions {
                    mode: PutMode::Create,
                    attributes,
                    ..Default::default()
                },
            )
            .await;
        metrics.upload_ms = elapsed_ms(start);
        let verification = Instant::now();
        let check = verify_object(store, &path, expected_size, &expected_hash).await;
        metrics.verify_ms = elapsed_ms(verification);
        match (result, check) {
            (_, Ok(())) => {}
            (Err(error), Err(_)) => return Err(error.into()),
            (Ok(_), Err(error)) => return Err(error),
        }
    } else {
        let initiated = s3_telemetry::multipart(
            bucket,
            "primary",
            s3_telemetry::MultipartOperation::Create,
            bucket.initiate_multipart_upload(&physical_key, content_type),
        )
        .await?;
        let upload_id = initiated.upload_id;
        if let Err(error) = record_multipart(worker, job, id, &upload_id).await {
            let _ = s3_telemetry::multipart(
                bucket,
                "primary",
                s3_telemetry::MultipartOperation::Abort,
                bucket.abort_upload(&physical_key, &upload_id),
            )
            .await;
            return Err(error);
        }
        let mut remaining = expected_size;
        let mut parts = Vec::new();
        let mut hash = Sha256::new();
        while remaining > 0 {
            worker.assert_lock().await?;
            let len = remaining.min(part_size as u64) as usize;
            let mut chunk = vec![0u8; len];
            if let Err(error) = source.read_exact(&mut chunk).await {
                if s3_telemetry::multipart(
                    bucket,
                    "primary",
                    s3_telemetry::MultipartOperation::Abort,
                    bucket.abort_upload(&physical_key, &upload_id),
                )
                .await
                .is_ok()
                {
                    clear_multipart(worker, id, &upload_id).await?;
                }
                return Err(error.into());
            }
            hash.update(&chunk);
            let part = s3_telemetry::multipart(
                bucket,
                "primary",
                s3_telemetry::MultipartOperation::UploadPart,
                bucket.put_multipart_chunk(
                    chunk,
                    &physical_key,
                    parts.len() as u32 + 1,
                    &upload_id,
                    content_type,
                ),
            )
            .await?;
            parts.push(part);
            remaining -= len as u64;
        }
        let mut extra = [0u8; 1];
        if source.read(&mut extra).await? != 0 || hash.finalize().as_slice() != expected_hash {
            if s3_telemetry::multipart(
                bucket,
                "primary",
                s3_telemetry::MultipartOperation::Abort,
                bucket.abort_upload(&physical_key, &upload_id),
            )
            .await
            .is_ok()
            {
                clear_multipart(worker, id, &upload_id).await?;
            }
            anyhow::bail!("source changed during whole-file upload");
        }
        worker.assert_lock().await?;
        metrics.parts = parts.len() as u32;
        let result = s3_telemetry::multipart(
            bucket,
            "primary",
            s3_telemetry::MultipartOperation::Complete,
            bucket.complete_multipart_upload(&physical_key, &upload_id, parts),
        )
        .await;
        metrics.upload_ms = elapsed_ms(start);
        let verification = Instant::now();
        let check = verify_object(store, &path, expected_size, &expected_hash).await;
        metrics.verify_ms = elapsed_ms(verification);
        match (result, check) {
            (_, Ok(())) => {
                clear_multipart(worker, id, &upload_id).await?;
            }
            (Err(error), Err(_)) => return Err(error.into()),
            (Ok(_), Err(error)) => {
                clear_multipart(worker, id, &upload_id).await?;
                return Err(error);
            }
        }
    }
    mark_verified_with_metrics(
        worker,
        job,
        id,
        &FileVersionMetrics {
            upload_ms: metrics.upload_ms,
            verify_ms: metrics.verify_ms,
            part_count: metrics.parts,
            source_bytes: metrics.source_bytes,
            source_hash_ms,
        },
    )
    .await?;
    Ok(metrics)
}
