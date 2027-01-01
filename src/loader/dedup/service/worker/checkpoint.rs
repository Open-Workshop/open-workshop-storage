use super::*;
use crate::loader::dedup::experimental::{decode_archive_manifest, ChunkId};
use crate::loader::dedup::staging::{LookupMetrics, StagedChunk, StagingSnapshot};
use sqlx::{Acquire, MySql, QueryBuilder, Row};

const INSERT_BATCH: usize = 300;

/// Discard only an unreserved checkpoint from this attempt. Persist the
/// source identity in the same transaction so a restart cannot substitute
/// another file, even for private queue jobs without an upload receipt.
pub(super) async fn invalidate_reclaimed(
    worker: &mut Worker,
    item: &mut StagedJob,
) -> anyhow::Result<bool> {
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let job = &item.job;
    let active: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM ow_dedup_jobs WHERE id=? AND status='running' AND attempts=? FOR UPDATE",
    )
    .bind(&job.id)
    .bind(job.attempts)
    .fetch_optional(&mut *tx)
    .await?;
    if active.is_none() {
        return Err(crate::loader::dedup::commit::AttemptSuperseded.into());
    }
    let saved = sqlx::query(
        "INSERT INTO ow_dedup_restage_sources (job_id,source_sha256,source_bytes) \
         SELECT job_id,source_sha256,source_bytes FROM ow_dedup_prepared_archives \
         WHERE job_id=? AND source_sha256=? AND source_bytes=? \
         AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_jobs WHERE job_id=?)",
    )
    .bind(&job.id)
    .bind(item.prepared.source_sha.to_vec())
    .bind(item.prepared.source_bytes)
    .bind(&job.id)
    .execute(&mut *tx)
    .await?;
    if saved.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }
    let removed = sqlx::query("DELETE FROM ow_dedup_prepared_archives WHERE job_id=?")
        .bind(&job.id)
        .execute(&mut *tx)
        .await?;
    anyhow::ensure!(removed.rows_affected() == 1, "archive checkpoint changed");
    tx.commit().await?;
    item.prepared.spool.release_checkpoint();
    Ok(true)
}

/// Called from the archive preparation thread, after the source has been
/// validated. The spool is fsynced before its metadata is committed to MySQL.
pub(super) fn save(
    settings: &Settings,
    job: &Job,
    prepared: &mut Prepared,
    pool: &sqlx::MySqlPool,
    runtime: &tokio::runtime::Handle,
) -> anyhow::Result<()> {
    if prepared.spool.chunks().len() > settings.checkpoint_max_chunks {
        anyhow::bail!("prepared archive exceeds checkpoint chunk limit");
    }
    let manifest = crate::loader::dedup::commit::encode_manifest_bounded(
        &prepared.manifest,
        crate::loader::dedup::commit::MAX_MANIFEST_BYTES,
    )?;
    if manifest.len() > settings.checkpoint_max_manifest_bytes {
        anyhow::bail!("prepared archive exceeds checkpoint manifest limit");
    }
    let snapshot = prepared.spool.checkpoint()?;
    let metrics = &prepared.metrics;
    let stored_metrics = serde_json::json!({
        "hash_ms": metrics.hash_ms,
        "prepare_ms": metrics.prepare_ms,
        "source_read_bytes": metrics.source_read_bytes,
        "source_read_calls": metrics.source_read_calls,
        "source_seek_calls": metrics.source_seek_calls,
        "lookup_batches": metrics.lookup.batches,
        "lookup_chunks": metrics.lookup.chunks,
        "lookup_existing_chunks": metrics.lookup.existing_chunks,
        "lookup_existing_plain_bytes": metrics.lookup.existing_plain_bytes,
        "lookup_elapsed_ms": metrics.lookup.elapsed_ms,
    });
    let result = runtime.block_on(async {
        let mut tx = pool.begin().await?;
        let inserted = sqlx::query("INSERT INTO ow_dedup_prepared_archives (job_id,spool_name,spool_bytes,manifest,source_sha256,source_bytes,metrics) SELECT id,?,?,?,?,?,? FROM ow_dedup_jobs WHERE id=? AND status='running' AND attempts=?")
            .bind(snapshot.file_name.as_bytes()).bind(snapshot.bytes).bind(manifest)
            .bind(prepared.source_sha.to_vec()).bind(prepared.source_bytes)
            .bind(stored_metrics.to_string()).bind(&job.id).bind(job.attempts)
            .execute(&mut *tx).await?.rows_affected();
        if inserted != 1 { return Err(crate::loader::dedup::commit::AttemptSuperseded.into()); }
        if job.attempts > 1 {
            sqlx::query("DELETE FROM ow_dedup_restage_sources WHERE job_id=?")
                .bind(&job.id).execute(&mut *tx).await?;
        }
        for batch in snapshot.chunks.chunks(INSERT_BATCH) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new("INSERT INTO ow_dedup_prepared_chunks (job_id,digest,spool_offset,plain_bytes,stored_bytes) ");
            query.push_values(batch, |mut row, (digest, chunk)| {
                row.push_bind(&job.id).push_bind(digest.0.to_vec()).push_bind(chunk.offset)
                    .push_bind(chunk.plain_bytes).push_bind(chunk.stored_bytes);
            });
            query.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok::<(), anyhow::Error>(())
    });
    if result
        .as_ref()
        .is_err_and(|e| e.is::<crate::loader::dedup::commit::AttemptSuperseded>())
    {
        // The INSERT affected no row, so this spool definitely was not
        // published. Ambiguous database failures keep their spool for recovery.
        prepared.spool.release_checkpoint();
    }
    result
}

pub(super) async fn load(
    settings: &Settings,
    job: &Job,
    pool: &sqlx::MySqlPool,
) -> anyhow::Result<Option<Prepared>> {
    let row = sqlx::query("SELECT spool_name,spool_bytes,manifest,source_sha256,source_bytes,CAST(metrics AS CHAR) AS metrics FROM ow_dedup_prepared_archives WHERE job_id=?")
        .bind(&job.id).fetch_optional(pool).await?;
    let Some(row) = row else { return Ok(None) };
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_prepared_chunks WHERE job_id=?")
            .bind(&job.id)
            .fetch_one(pool)
            .await?;
    if count < 0 || count as usize > settings.checkpoint_max_chunks {
        anyhow::bail!("checkpoint exceeds configured chunk limit");
    }
    let records = sqlx::query("SELECT digest,spool_offset,plain_bytes,stored_bytes FROM ow_dedup_prepared_chunks WHERE job_id=? ORDER BY spool_offset")
        .bind(&job.id).fetch_all(pool).await?;
    let mut chunks = Vec::with_capacity(records.len());
    for record in records {
        let digest: Vec<u8> = record.try_get("digest")?;
        chunks.push((
            ChunkId(
                digest
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid checkpoint digest"))?,
            ),
            StagedChunk {
                offset: record.try_get("spool_offset")?,
                plain_bytes: record.try_get("plain_bytes")?,
                stored_bytes: record.try_get("stored_bytes")?,
            },
        ));
    }
    let manifest: Vec<u8> = row.try_get("manifest")?;
    let manifest = decode_archive_manifest(&manifest, settings.checkpoint_max_manifest_bytes)?;
    let source_sha: Vec<u8> = row.try_get("source_sha256")?;
    let source_sha = source_sha
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid checkpoint source hash"))?;
    let metrics: String = row.try_get("metrics")?;
    let metrics: serde_json::Value = serde_json::from_str(&metrics)?;
    let number = |name: &str| {
        metrics
            .get(name)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| anyhow::anyhow!("invalid checkpoint metric {name}"))
    };
    let snapshot = StagingSnapshot {
        file_name: String::from_utf8(row.try_get("spool_name")?)?,
        bytes: row.try_get("spool_bytes")?,
        chunks,
    };
    let spool = Staging::restore_checkpoint(
        &settings.staging_root,
        snapshot,
        settings.staging_limit,
        settings.disk_reserve,
        settings.staging_budget.clone(),
    )?;
    Ok(Some(Prepared {
        spool,
        manifest,
        source_sha,
        source_bytes: row.try_get("source_bytes")?,
        metrics: IngestMetrics {
            writes: Default::default(),
            hash_ms: number("hash_ms")?,
            prepare_ms: number("prepare_ms")?,
            source_read_bytes: number("source_read_bytes")?,
            source_read_calls: number("source_read_calls")?,
            source_seek_calls: number("source_seek_calls")?,
            lookup: LookupMetrics {
                batches: number("lookup_batches")?,
                chunks: number("lookup_chunks")?,
                existing_chunks: number("lookup_existing_chunks")?,
                existing_plain_bytes: number("lookup_existing_plain_bytes")?,
                elapsed_ms: number("lookup_elapsed_ms")?,
            },
            s3_checksum_verified: settings.s3_checksum_verified,
            s3_put_retries_disabled: true,
            s3_confirm_timeout: Duration::from_secs(settings.pack_confirm_timeout_seconds),
            s3_confirm_interval: Duration::from_secs(settings.pack_confirm_interval_seconds),
            response_layout: settings.response_layout,
        },
    }))
}
