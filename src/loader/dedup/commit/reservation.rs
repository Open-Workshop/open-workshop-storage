use super::*;
use crate::loader::dedup::queue::operation_locks::{self, Resource};

#[derive(Debug, thiserror::Error)]
#[error("another operation reserves one of the chunks or packs")]
pub(crate) struct ReservationBusy;

#[derive(Debug, thiserror::Error)]
#[error("archive job attempt is no longer current")]
pub(crate) struct AttemptSuperseded;

pub(super) struct ArchiveCheckpoint<'a> {
    pub job: &'a Job,
    pub manifest: &'a ArchiveManifest,
    pub source_sha256: [u8; 32],
    pub source_bytes: u64,
}

/// A reclaimed job has a new attempt number. The old worker must not create
/// or publish work under that later attempt, even if its process is still alive.
pub(super) async fn ensure_job_attempt(worker: &mut Worker, job: &Job) -> anyhow::Result<()> {
    let current: Option<(String, u32)> =
        sqlx::query_as("SELECT CAST(status AS CHAR),attempts FROM ow_dedup_jobs WHERE id=?")
            .bind(&job.id)
            .fetch_optional(&mut *worker.connection)
            .await?;
    if current
        .as_ref()
        .map(|(status, attempt)| (status.as_str(), *attempt))
        != Some(("running", job.attempts))
    {
        return Err(AttemptSuperseded.into());
    }
    Ok(())
}

pub(super) async fn ensure_attempts(
    worker: &mut Worker,
    archives: &[ArchiveCheckpoint<'_>],
) -> anyhow::Result<()> {
    for archive in archives {
        ensure_job_attempt(worker, archive.job).await?;
    }
    Ok(())
}

/// A retried job must reuse its existing intent, not compete with its own
/// durable locks or create another write of an ambiguous pack.
pub(super) async fn resume(
    worker: &mut Worker,
    archives: &[ArchiveCheckpoint<'_>],
) -> anyhow::Result<Option<uuid::Uuid>> {
    let Some(first) = archives.first() else {
        return Ok(None);
    };
    let intents: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT intent_id FROM ow_dedup_operation_jobs WHERE job_id=?")
            .bind(&first.job.id)
            .fetch_all(&mut *worker.connection)
            .await?;
    if intents.is_empty() {
        return Ok(None);
    }
    if intents.len() != 1 {
        anyhow::bail!("job has multiple archive intents");
    }
    let intent = uuid::Uuid::from_slice(&intents[0])?;
    let stored_jobs: Vec<String> = sqlx::query_scalar("SELECT CAST(job_id AS CHAR) FROM ow_dedup_operation_archives WHERE intent_id=? ORDER BY ordinal")
        .bind(intent.as_bytes().to_vec()).fetch_all(&mut *worker.connection).await?;
    let expected_jobs: Vec<_> = archives
        .iter()
        .map(|archive| archive.job.id.clone())
        .collect();
    if stored_jobs != expected_jobs {
        return Err(ReservationBusy.into());
    }
    for archive in archives {
        let row = sqlx::query("SELECT object_key,manifest,source_sha256,source_bytes FROM ow_dedup_operation_archives WHERE intent_id=? AND job_id=?")
            .bind(intent.as_bytes().to_vec()).bind(&archive.job.id)
            .fetch_optional(&mut *worker.connection).await?
            .ok_or_else(|| anyhow::anyhow!("archive intent has no durable manifest"))?;
        let key: Vec<u8> = row.try_get("object_key")?;
        let manifest: Vec<u8> = row.try_get("manifest")?;
        let sha: Vec<u8> = row.try_get("source_sha256")?;
        let bytes: u64 = row.try_get("source_bytes")?;
        if key != archive.job.object_key.as_bytes()
            || manifest != encode_manifest_bounded(archive.manifest, MAX_MANIFEST_BYTES)?
            || sha != archive.source_sha256
            || bytes != archive.source_bytes
        {
            anyhow::bail!("archive checkpoint differs from its reserved intent");
        }
    }
    let mut required = HashSet::new();
    for archive in archives {
        for file in &archive.manifest.files {
            required.extend(file.content.chunks.iter().map(|chunk| chunk.id));
        }
        if archive.job.operation == "replace" {
            let old: Option<Vec<u8>> =
                sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=?")
                    .bind(archive.job.object_key.as_bytes())
                    .fetch_optional(&mut *worker.connection)
                    .await?;
            if let Some(old) = old {
                for file in decode_archive_manifest(&old, MAX_MANIFEST_BYTES)?.files {
                    required.extend(file.content.chunks.into_iter().map(|chunk| chunk.id));
                }
            }
        }
    }
    let required: Vec<_> = required.into_iter().collect();
    for batch in required.chunks(LOOKUP_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new("SELECT COUNT(*) AS n FROM ow_dedup_operation_resources WHERE kind='chunk' AND intent_id=");
        query.push_bind(intent.as_bytes().to_vec());
        query.push(" AND resource IN (");
        let mut values = query.separated(",");
        for id in batch {
            values.push_bind(id.0.to_vec());
        }
        values.push_unseparated(")");
        let row = query.build().fetch_one(&mut *worker.connection).await?;
        if row.try_get::<i64, _>("n")? != batch.len() as i64 {
            anyhow::bail!("archive intent has lost chunk reservations");
        }
    }
    let unprotected: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_resources r JOIN ow_dedup_chunks c ON c.digest=r.resource WHERE r.intent_id=? AND r.kind='chunk' AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_resources p WHERE p.intent_id=r.intent_id AND p.kind='pack' AND p.resource=CONCAT(c.pack_id,UNHEX(REPEAT('00',16))))")
        .bind(intent.as_bytes().to_vec()).fetch_one(&mut *worker.connection).await?;
    if unprotected != 0 {
        anyhow::bail!("archive intent has lost pack reservations");
    }
    Ok(Some(intent))
}

/// Persist the archive manifests before starting any S3 upload. These records
/// are removed only when publication and the intent release commit together.
pub(super) async fn record_archives(
    worker: &mut Worker,
    intent: uuid::Uuid,
    archives: &[ArchiveCheckpoint<'_>],
) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let phase: Option<String> = sqlx::query_scalar(
        "SELECT CAST(phase AS CHAR) FROM ow_dedup_operation_intents WHERE id=? FOR UPDATE",
    )
    .bind(intent.as_bytes().to_vec())
    .fetch_optional(&mut *tx)
    .await?;
    if phase.as_deref() != Some("reserved") {
        anyhow::bail!("archive intent is not reserved");
    }
    for (ordinal, archive) in archives.iter().enumerate() {
        let current: Option<(String, u32)> = sqlx::query_as(
            "SELECT CAST(status AS CHAR),attempts FROM ow_dedup_jobs WHERE id=? FOR UPDATE",
        )
        .bind(&archive.job.id)
        .fetch_optional(&mut *tx)
        .await?;
        if current
            .as_ref()
            .map(|(status, attempt)| (status.as_str(), *attempt))
            != Some(("running", archive.job.attempts))
        {
            return Err(AttemptSuperseded.into());
        }
        let manifest = encode_manifest_bounded(archive.manifest, MAX_MANIFEST_BYTES)?;
        sqlx::query("INSERT INTO ow_dedup_operation_archives (intent_id,job_id,ordinal,object_key,manifest,source_sha256,source_bytes) VALUES (?,?,?,?,?,?,?)")
            .bind(intent.as_bytes().to_vec()).bind(&archive.job.id)
            .bind(u32::try_from(ordinal)?)
            .bind(archive.job.object_key.as_bytes()).bind(manifest)
            .bind(archive.source_sha256.to_vec()).bind(archive.source_bytes)
            .execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Acquire a complete union for a batch. For replacement, include the old
/// manifest too: removing its references touches those chunks and packs.
pub(super) async fn acquire(
    worker: &mut Worker,
    archives: &[(&str, &ArchiveManifest, bool)],
    jobs: &[&str],
) -> anyhow::Result<uuid::Uuid> {
    let mut chunks = HashSet::new();
    let mut previous = Vec::new();
    for (key, manifest, replacing) in archives {
        for file in &manifest.files {
            chunks.extend(file.content.chunks.iter().map(|chunk| chunk.id));
        }
        if *replacing {
            let blob: Option<Vec<u8>> =
                sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=?")
                    .bind(key.as_bytes())
                    .fetch_optional(&mut *worker.connection)
                    .await?;
            if let Some(blob) = &blob {
                let old = decode_archive_manifest(blob, MAX_MANIFEST_BYTES)?;
                for file in old.files {
                    chunks.extend(file.content.chunks.into_iter().map(|chunk| chunk.id));
                }
            }
            previous.push((*key, blob));
        }
    }
    let resources: Vec<_> = chunks
        .into_iter()
        .map(|chunk| Resource::Chunk(chunk.0))
        .collect();
    let intent = uuid::Uuid::new_v4();
    if !operation_locks::try_reserve_for_jobs(&worker.pool, intent, &resources, jobs).await? {
        return Err(ReservationBusy.into());
    }
    // The logical object may have changed before its resources were reserved.
    // Do not write using a stale set; retain the queue job for another attempt.
    for (key, expected) in previous {
        let current: Result<Option<Vec<u8>>, sqlx::Error> =
            sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=?")
                .bind(key.as_bytes())
                .fetch_optional(&mut *worker.connection)
                .await;
        let current = match current {
            Ok(current) => current,
            Err(error) => {
                cancel_unstarted(worker, intent).await;
                return Err(error.into());
            }
        };
        if current != expected {
            operation_locks::cancel(&worker.pool, intent).await?;
            return Err(ReservationBusy.into());
        }
    }
    Ok(intent)
}

pub(super) async fn acquire_delete(
    worker: &mut Worker,
    key: &str,
    job_id: Option<&str>,
) -> anyhow::Result<(uuid::Uuid, Option<Vec<u8>>)> {
    let blob: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_optional(&mut *worker.connection)
            .await?;
    let intent = if let Some(bytes) = &blob {
        let manifest = decode_archive_manifest(bytes, MAX_MANIFEST_BYTES)?;
        let jobs: Vec<_> = job_id.into_iter().collect();
        acquire(worker, &[(key, &manifest, true)], &jobs).await?
    } else {
        let intent = uuid::Uuid::new_v4();
        let jobs: Vec<_> = job_id.into_iter().collect();
        if !operation_locks::try_reserve_for_jobs(&worker.pool, intent, &[], &jobs).await? {
            return Err(ReservationBusy.into());
        }
        intent
    };
    let current: Result<Option<Vec<u8>>, sqlx::Error> =
        sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_optional(&mut *worker.connection)
            .await;
    match current {
        Ok(current) if current == blob => Ok((intent, blob)),
        Ok(_) => {
            operation_locks::cancel(&worker.pool, intent).await?;
            Err(ReservationBusy.into())
        }
        Err(error) => {
            cancel_unstarted(worker, intent).await;
            Err(error.into())
        }
    }
}

/// Only an intent which never issued an S3 operation can be cancelled here.
/// Pending or confirmed writes remain reserved for explicit reconciliation.
pub(super) async fn cancel_unstarted(worker: &mut Worker, intent: uuid::Uuid) {
    // A failed SQLx transaction queues its rollback on this connection when
    // dropped. Flush it before using another connection to release the intent;
    // otherwise that release can wait on our own still-open transaction.
    if let Err(error) = sqlx::query("SELECT 1")
        .execute(&mut *worker.connection)
        .await
    {
        tracing::warn!(%intent, %error, "could not finish the transaction before intent cleanup");
        return;
    }
    if let Err(error) = operation_locks::cancel(&worker.pool, intent).await {
        tracing::warn!(%intent, %error, "archive intent retained for S3 reconciliation");
    }
}

/// A lost claim between acquiring an intent and recording its manifests can
/// leave a job attached to an unusable, empty intent. Remove only that exact
/// empty reservation; never release an intent with recorded work or S3 actions.
pub(super) async fn cancel_empty_unstarted(worker: &mut Worker, intent: uuid::Uuid) {
    if let Err(error) = sqlx::query("SELECT 1")
        .execute(&mut *worker.connection)
        .await
    {
        tracing::warn!(%intent, %error, "could not finish the transaction before empty intent cleanup");
        return;
    }
    let result = sqlx::query("DELETE FROM ow_dedup_operation_intents WHERE id=? AND phase='reserved' AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_archives WHERE intent_id=?) AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_packs WHERE intent_id=?)")
        .bind(intent.as_bytes().to_vec()).bind(intent.as_bytes().to_vec()).bind(intent.as_bytes().to_vec())
        .execute(&worker.pool).await;
    if let Err(error) = result {
        tracing::warn!(%intent, %error, "empty intent cleanup deferred");
    }
}
