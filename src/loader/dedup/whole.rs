//! Durable metadata for immutable whole-file objects in S3.
//!
//! These operations require the same single-writer lock as archive ingest.
//! Publishing, replacement, deletion and job completion are transactional.
//! Replaced objects are retired; explicit deletes remove the S3 object before
//! publishing their final metadata result.

use crate::loader::dedup::queue::{Job, Worker};
use object_store::{path::Path, ObjectStore, ObjectStoreExt};
use sqlx::{Acquire, MySql, Row, Transaction};

mod move_file;
pub use move_file::commit_file_move;

fn validate_write_job(job: &Job) -> anyhow::Result<()> {
    if job.operation == "replace_file" && job.object_key.starts_with("jar/") {
        anyhow::bail!("JAR destinations must be new");
    }
    if job.status != "running" || !matches!(job.operation.as_str(), "put_file" | "replace_file") {
        anyhow::bail!("expected a running whole-file write job");
    }
    Ok(())
}

/// Register the immutable destination before sending any bytes to S3.
/// A pending record is never exposed as the current logical object.
pub async fn register_version(
    worker: &mut Worker,
    job: &Job,
    id: uuid::Uuid,
    size_bytes: u64,
    sha256: [u8; 32],
    content_type: Option<&str>,
) -> anyhow::Result<()> {
    validate_write_job(job)?;
    if content_type
        .is_some_and(|s| s.is_empty() || s.len() > 255 || s.bytes().any(|b| b.is_ascii_control()))
    {
        anyhow::bail!("invalid content type");
    }
    worker.assert_lock().await?;
    let active: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_jobs j INNER JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? AND j.status='running' AND j.object_key=? AND o.kind=?")
            .bind(&job.id).bind(job.object_key.as_bytes()).bind(&job.operation)
            .fetch_one(&mut *worker.connection)
            .await?;
    if active != 1 {
        anyhow::bail!("whole-file job is no longer running");
    }
    let key = format!("objects/{id}");
    sqlx::query("INSERT INTO ow_dedup_file_versions (id,s3_key,job_id,state,size_bytes,sha256,content_type) VALUES (?,?,?,'pending',?,?,?)")
        .bind(id.as_bytes().to_vec()).bind(key.as_bytes()).bind(&job.id).bind(size_bytes)
        .bind(sha256.to_vec()).bind(content_type.map(str::as_bytes)).execute(&mut *worker.connection).await?;
    Ok(())
}

/// Verify that the bytes about to be sent belong to this exact pending job.
pub(crate) async fn ensure_pending_version(
    worker: &mut Worker,
    job: &Job,
    id: uuid::Uuid,
    size: u64,
    hash: &[u8; 32],
    content_type: &str,
) -> anyhow::Result<()> {
    validate_write_job(job)?;
    worker.assert_lock().await?;
    let row = sqlx::query("SELECT CAST(job_id AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS job_id,CAST(state AS CHAR) AS state,size_bytes,sha256,content_type FROM ow_dedup_file_versions WHERE id=?")
        .bind(id.as_bytes().to_vec()).fetch_optional(&mut *worker.connection).await?
        .ok_or_else(|| anyhow::anyhow!("unknown file version"))?;
    let stored_hash: Vec<u8> = row.try_get("sha256")?;
    let stored_type: Option<Vec<u8>> = row.try_get("content_type")?;
    if row.try_get::<String, _>("job_id")? != job.id
        || row.try_get::<String, _>("state")? != "pending"
        || row.try_get::<u64, _>("size_bytes")? != size
        || stored_hash.as_slice() != hash
        || stored_type.as_deref() != Some(content_type.as_bytes())
    {
        anyhow::bail!("file transfer does not match pending version metadata");
    }
    Ok(())
}

/// Call only after a complete readback verified both size and SHA-256.
pub async fn mark_verified(worker: &mut Worker, job: &Job, id: uuid::Uuid) -> anyhow::Result<()> {
    validate_write_job(job)?;
    worker.assert_lock().await?;
    let row = sqlx::query(
        "SELECT CAST(state AS CHAR) AS state,CAST(job_id AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS job_id FROM ow_dedup_file_versions WHERE id=?",
    )
    .bind(id.as_bytes().to_vec())
    .fetch_optional(&mut *worker.connection)
    .await?
    .ok_or_else(|| anyhow::anyhow!("unknown file version"))?;
    let owner: String = row.try_get("job_id")?;
    let state: String = row.try_get("state")?;
    if owner != job.id || state != "pending" {
        anyhow::bail!("invalid pending file version");
    }
    sqlx::query("UPDATE ow_dedup_file_versions SET verified_at=COALESCE(verified_at,CURRENT_TIMESTAMP(6)) WHERE id=? AND state='pending'")
        .bind(id.as_bytes().to_vec()).execute(&mut *worker.connection).await?;
    Ok(())
}

#[derive(Clone, Debug)]
pub struct FileVersionMetrics {
    pub upload_ms: u64,
    pub verify_ms: u64,
    pub part_count: u32,
    pub source_bytes: u64,
    pub source_hash_ms: Option<u64>,
}

/// Store timings and the verification marker together, so a crash cannot
/// publish a verified version whose transfer metrics were lost.
pub async fn mark_verified_with_metrics(
    worker: &mut Worker,
    job: &Job,
    id: uuid::Uuid,
    metrics: &FileVersionMetrics,
) -> anyhow::Result<()> {
    validate_write_job(job)?;
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<()> = async {
        let row = sqlx::query("SELECT CAST(job_id AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS job_id,CAST(state AS CHAR) AS state,size_bytes FROM ow_dedup_file_versions WHERE id=? FOR UPDATE")
            .bind(id.as_bytes().to_vec()).fetch_optional(&mut *tx).await?
            .ok_or_else(|| anyhow::anyhow!("unknown file version"))?;
        if row.try_get::<String,_>("job_id")? != job.id || row.try_get::<String,_>("state")? != "pending"
            || row.try_get::<u64,_>("size_bytes")? != metrics.source_bytes { anyhow::bail!("file metrics do not match pending version"); }
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_file_uploads WHERE version_id=?")
            .bind(id.as_bytes().to_vec()).fetch_one(&mut *tx).await?;
        if active != 0 { anyhow::bail!("multipart transfer has not been finalized"); }
        sqlx::query("INSERT INTO ow_dedup_file_metrics (version_id,upload_ms,verify_ms,part_count,source_bytes,source_hash_ms) VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE upload_ms=VALUES(upload_ms),verify_ms=VALUES(verify_ms),part_count=VALUES(part_count),source_bytes=VALUES(source_bytes),source_hash_ms=VALUES(source_hash_ms)")
            .bind(id.as_bytes().to_vec()).bind(metrics.upload_ms).bind(metrics.verify_ms).bind(metrics.part_count)
            .bind(metrics.source_bytes).bind(metrics.source_hash_ms).execute(&mut *tx).await?;
        sqlx::query("UPDATE ow_dedup_file_versions SET verified_at=COALESCE(verified_at,CURRENT_TIMESTAMP(6)) WHERE id=? AND state='pending'")
            .bind(id.as_bytes().to_vec()).execute(&mut *tx).await?;
        Ok(())
    }.await;
    match result {
        Ok(()) => {
            tx.commit().await?;
            Ok(())
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

/// Persist a provider upload ID before sending the first multipart chunk.
/// A crash between creating the provider upload and recording it can leave an
/// empty upload, but never untracked uploaded file parts.
pub async fn record_multipart(
    worker: &mut Worker,
    job: &Job,
    id: uuid::Uuid,
    upload_id: &str,
) -> anyhow::Result<()> {
    validate_write_job(job)?;
    if upload_id.is_empty() || upload_id.len() > 2048 || upload_id.contains('\0') {
        anyhow::bail!("invalid multipart upload ID");
    }
    worker.assert_lock().await?;
    let version = sqlx::query("SELECT CAST(job_id AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS job_id,CAST(state AS CHAR) AS state FROM ow_dedup_file_versions WHERE id=?")
        .bind(id.as_bytes().to_vec()).fetch_optional(&mut *worker.connection).await?
        .ok_or_else(|| anyhow::anyhow!("unknown file version"))?;
    if version.try_get::<String, _>("job_id")? != job.id
        || version.try_get::<String, _>("state")? != "pending"
    {
        anyhow::bail!("invalid pending file version");
    }
    sqlx::query("INSERT INTO ow_dedup_file_uploads (version_id,upload_id) VALUES (?,?) ON DUPLICATE KEY UPDATE version_id=version_id")
        .bind(id.as_bytes().to_vec()).bind(upload_id.as_bytes()).execute(&mut *worker.connection).await?;
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT upload_id FROM ow_dedup_file_uploads WHERE version_id=?")
            .bind(id.as_bytes().to_vec())
            .fetch_one(&mut *worker.connection)
            .await?;
    if stored != upload_id.as_bytes() {
        anyhow::bail!("file version already has another multipart upload");
    }
    Ok(())
}

/// Forget an upload only after S3 confirms completion or a successful abort.
pub async fn clear_multipart(
    worker: &mut Worker,
    id: uuid::Uuid,
    upload_id: &str,
) -> anyhow::Result<bool> {
    worker.assert_lock().await?;
    let changed =
        sqlx::query("DELETE FROM ow_dedup_file_uploads WHERE version_id=? AND upload_id=?")
            .bind(id.as_bytes().to_vec())
            .bind(upload_id.as_bytes())
            .execute(&mut *worker.connection)
            .await?
            .rows_affected();
    Ok(changed == 1)
}

#[derive(Debug)]
pub struct InterruptedMultipart {
    pub version_id: uuid::Uuid,
    pub s3_key: String,
    pub upload_id: String,
}

/// Only uploads whose jobs are no longer running may be recovered. The
/// caller aborts these exact IDs on the bound S3 storage before clearing rows.
pub async fn interrupted_multiparts(
    worker: &mut Worker,
    limit: u32,
) -> anyhow::Result<Vec<InterruptedMultipart>> {
    if limit == 0 || limit > 100 {
        anyhow::bail!("invalid multipart recovery limit");
    }
    worker.assert_lock().await?;
    let rows = sqlx::query("SELECT v.id,v.s3_key,u.upload_id FROM ow_dedup_file_uploads u INNER JOIN ow_dedup_file_versions v ON v.id=u.version_id INNER JOIN ow_dedup_jobs j ON j.id=v.job_id WHERE v.state='pending' AND j.status<>'running' ORDER BY u.created_at LIMIT ?")
        .bind(limit).fetch_all(&mut *worker.connection).await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let version: Vec<u8> = row.try_get("id")?;
        let key: Vec<u8> = row.try_get("s3_key")?;
        let upload: Vec<u8> = row.try_get("upload_id")?;
        let version_id = uuid::Uuid::from_slice(&version)?;
        let s3_key = String::from_utf8(key)?;
        let upload_id = String::from_utf8(upload)?;
        if s3_key != format!("objects/{version_id}")
            || upload_id.is_empty()
            || upload_id.len() > 2048
        {
            anyhow::bail!("invalid multipart recovery metadata");
        }
        result.push(InterruptedMultipart {
            version_id,
            s3_key,
            upload_id,
        });
    }
    Ok(result)
}

async fn finish_job(tx: &mut Transaction<'_, MySql>, job: &Job) -> anyhow::Result<()> {
    let changed = sqlx::query("UPDATE ow_dedup_jobs j INNER JOIN ow_dedup_job_operations o ON o.job_id=j.id SET j.status='complete',j.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND j.status='running' AND j.attempts=? AND j.object_key=? AND o.kind=?")
        .bind(&job.id).bind(job.attempts).bind(job.object_key.as_bytes()).bind(&job.operation).execute(&mut **tx).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("file job is not running");
    }
    let changed = sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
        .bind(&job.id).execute(&mut **tx).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("file job attempt is not running");
    }
    Ok(())
}

/// Atomically publish a verified version and complete its queued operation.
pub async fn publish_version(worker: &mut Worker, job: &Job, id: uuid::Uuid) -> anyhow::Result<()> {
    publish_version_with_size(worker, job, id, None).await
}

pub(crate) async fn publish_version_with_size(
    worker: &mut Worker,
    job: &Job,
    id: uuid::Uuid,
    logical_bytes: Option<u64>,
) -> anyhow::Result<()> {
    validate_write_job(job)?;
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<()> = async {
        let version = sqlx::query("SELECT CAST(job_id AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS job_id,CAST(state AS CHAR) AS state,verified_at IS NOT NULL AS verified,size_bytes,LOWER(HEX(sha256)) AS content_hash FROM ow_dedup_file_versions WHERE id=? FOR UPDATE")
            .bind(id.as_bytes().to_vec()).fetch_optional(&mut *tx).await?
            .ok_or_else(|| anyhow::anyhow!("unknown file version"))?;
        let owner: String = version.try_get("job_id")?;
        let state: String = version.try_get("state")?;
        let verified: i8 = version.try_get("verified")?;
        let size_bytes: u64 = version.try_get("size_bytes")?;
        let content_hash=version.try_get::<String,_>("content_hash")?;
        if owner != job.id || state != "pending" || verified == 0 { anyhow::bail!("file version is not verified for this job"); }
        let uploads: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_file_uploads WHERE version_id=?")
            .bind(id.as_bytes().to_vec()).fetch_one(&mut *tx).await?;
        if uploads != 0 { anyhow::bail!("multipart transfer has not been finalized"); }
        let archive: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes()).fetch_one(&mut *tx).await?;
        if archive != 0 { anyhow::bail!("logical key belongs to an archive"); }
        let old: Option<Vec<u8>> = sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=? FOR UPDATE")
            .bind(job.object_key.as_bytes()).fetch_optional(&mut *tx).await?;
        if (job.operation == "put_file" && old.is_some()) || (job.operation == "replace_file" && old.is_none()) {
            anyhow::bail!("whole-file operation conflicts with current object");
        }
        if let Some(old) = old {
            let changed = sqlx::query("UPDATE ow_dedup_file_versions SET state='retired',retired_at=CURRENT_TIMESTAMP(6) WHERE id=? AND state='live'")
                .bind(old).execute(&mut *tx).await?.rows_affected();
            if changed != 1 { anyhow::bail!("old file version is not live"); }
            sqlx::query("UPDATE ow_dedup_files SET version_id=?,attributes=? WHERE object_key=?")
                .bind(id.as_bytes().to_vec()).bind(job.attributes.to_string()).bind(job.object_key.as_bytes()).execute(&mut *tx).await?;
        } else {
            sqlx::query("INSERT INTO ow_dedup_files (object_key,version_id,attributes) VALUES (?,?,?)")
                .bind(job.object_key.as_bytes()).bind(id.as_bytes().to_vec()).bind(job.attributes.to_string()).execute(&mut *tx).await?;
        }
        let changed = sqlx::query("UPDATE ow_dedup_file_versions SET state='live' WHERE id=? AND state='pending' AND verified_at IS NOT NULL")
            .bind(id.as_bytes().to_vec()).execute(&mut *tx).await?.rows_affected();
        if changed != 1 { anyhow::bail!("file version changed before publish"); }
        crate::loader::dedup::queue::record_result(&mut tx, &job.id, &serde_json::json!({
            "version": 1, "kind": "file", "operation": job.operation,
            "object_key": job.object_key, "size_bytes": size_bytes,
            "logical_bytes":logical_bytes, "content_hash":content_hash,"object_version": id.to_string()
        })).await?;
        finish_job(&mut tx, job).await?;
        Ok(())
    }.await;
    match result {
        Ok(()) => {
            tx.commit().await?;
            worker.wake_callbacks();
            Ok(())
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

/// Persist the intended immutable object, delete it from S3, then commit the
/// logical removal and completion. A lost S3 response is safe to retry.
pub async fn delete_file(
    worker: &mut Worker,
    job: &Job,
    store: &dyn ObjectStore,
) -> anyhow::Result<bool> {
    if job.status != "running" || job.operation != "delete_file" {
        anyhow::bail!("expected a running file delete job");
    }
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let valid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_jobs j JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? AND j.status='running' AND j.attempts=? AND j.object_key=? AND o.kind='delete_file'")
        .bind(&job.id).bind(job.attempts).bind(job.object_key.as_bytes()).fetch_one(&mut *tx).await?;
    if valid != 1 {
        anyhow::bail!("file job is not running");
    }
    let current: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=? FOR UPDATE")
            .bind(job.object_key.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
    let intent = sqlx::query(
        "SELECT version_id,s3_key FROM ow_dedup_file_delete_intents WHERE job_id=? FOR UPDATE",
    )
    .bind(&job.id)
    .fetch_optional(&mut *tx)
    .await?;
    let intended: Option<(Vec<u8>, Vec<u8>)> = if let Some(row) = intent {
        Some((row.try_get("version_id")?, row.try_get("s3_key")?))
    } else if let Some(version) = &current {
        if let Some(expected) = job.attributes.get("expected_version") {
            let expected = expected
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("file version changed before deletion"))?;
            if uuid::Uuid::parse_str(expected)?.as_bytes().as_slice() != version.as_slice() {
                anyhow::bail!("file version changed before deletion");
            }
        }
        let key: Vec<u8> = sqlx::query_scalar(
            "SELECT s3_key FROM ow_dedup_file_versions WHERE id=? AND state='live' FOR UPDATE",
        )
        .bind(version)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO ow_dedup_file_delete_intents(job_id,version_id,s3_key) VALUES (?,?,?)",
        )
        .bind(&job.id)
        .bind(version)
        .bind(&key)
        .execute(&mut *tx)
        .await?;
        Some((version.clone(), key))
    } else {
        if job
            .attributes
            .get("expected_version")
            .is_some_and(|v| !v.is_null())
        {
            anyhow::bail!("file version changed before deletion");
        }
        None
    };
    if let Some((version, _)) = &intended {
        if current.as_ref().is_some_and(|current| current != version) {
            anyhow::bail!("file version changed before deletion");
        }
        let owner: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT object_key FROM ow_dedup_files WHERE version_id=? FOR UPDATE",
        )
        .bind(version)
        .fetch_optional(&mut *tx)
        .await?;
        if owner
            .as_deref()
            .is_some_and(|owner| owner != job.object_key.as_bytes())
        {
            anyhow::bail!("file version was moved before deletion");
        }
    }
    tx.commit().await?;

    if let Some((version, key)) = &intended {
        let id = uuid::Uuid::from_slice(version)?;
        let key = std::str::from_utf8(key)?;
        if key != format!("objects/{id}") {
            anyhow::bail!("unexpected whole-file S3 key");
        }
        worker.assert_lock().await?;
        match store.delete(&Path::from(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    worker.assert_lock().await?;
    let mut guarded = job.clone();
    guarded.attributes["expected_version"] = match current {
        Some(version) => serde_json::Value::String(uuid::Uuid::from_slice(&version)?.to_string()),
        None => serde_json::Value::Null,
    };
    commit_file_delete(worker, &guarded).await
}

async fn commit_file_delete(worker: &mut Worker, job: &Job) -> anyhow::Result<bool> {
    if job.status != "running" || job.operation != "delete_file" {
        anyhow::bail!("expected a running file delete job");
    }
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<bool> = async {
        let old: Option<Vec<u8>> = sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=? FOR UPDATE")
            .bind(job.object_key.as_bytes()).fetch_optional(&mut *tx).await?;
        // A delayed or retried delete must not remove a newer replacement.
        // An explicitly null version means the object was absent at admission.
        if let Some(expected) = job.attributes.get("expected_version") {
            let expected = match expected {
                serde_json::Value::Null => None,
                serde_json::Value::String(value) => Some(uuid::Uuid::parse_str(value)?.as_bytes().to_vec()),
                _ => anyhow::bail!("invalid expected file version"),
            };
            if old != expected { anyhow::bail!("file version changed before deletion"); }
        }
        let removed = if let Some(old) = old {
            let changed = sqlx::query("DELETE FROM ow_dedup_files WHERE object_key=?")
                .bind(job.object_key.as_bytes()).execute(&mut *tx).await?.rows_affected();
            if changed != 1 { anyhow::bail!("file mapping changed during delete"); }
            let changed = sqlx::query("UPDATE ow_dedup_file_versions SET state='retired',retired_at=CURRENT_TIMESTAMP(6) WHERE id=? AND state='live'")
                .bind(old).execute(&mut *tx).await?.rows_affected();
            if changed != 1 { anyhow::bail!("file version is not live"); }
            true
        } else {
            let archive: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
                .bind(job.object_key.as_bytes()).fetch_one(&mut *tx).await?;
            if archive != 0 { anyhow::bail!("logical key belongs to an archive"); }
            false
        };
        sqlx::query("UPDATE ow_dedup_file_delete_intents SET completed_at=CURRENT_TIMESTAMP(6) WHERE job_id=?")
            .bind(&job.id).execute(&mut *tx).await?;
        crate::loader::dedup::queue::record_result(&mut tx, &job.id, &serde_json::json!({
            "version": 1, "kind": "file", "operation": "delete_file",
            "object_key": job.object_key, "removed": removed
        })).await?;
        finish_job(&mut tx, job).await?;
        Ok(removed)
    }.await;
    match result {
        Ok(removed) => {
            tx.commit().await?;
            Ok(removed)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}
