use super::*;

/// Publish a prepared archive at a new key. The source manifest and packs remain unchanged.
pub async fn commit_archive_move(worker: &mut Worker, job: &Job) -> anyhow::Result<()> {
    if job.status != "running" || job.operation != "move_archive" {
        anyhow::bail!("expected a running archive move job");
    }
    if !crate::loader::dedup::queue::valid_move_keys(&job.operation, &job.source, &job.object_key) {
        anyhow::bail!("invalid prepared archive or destination");
    }
    worker.assert_lock().await?;
    reservation::ensure_job_attempt(worker, job).await?;
    let mut retirement = worker.pool.begin().await?;
    crate::shared::manifest_readers::mark_retiring(&mut retirement, &job.source, &job.id).await?;
    retirement.commit().await?;
    let source_blob: Vec<u8> =
        sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.source.as_bytes())
            .fetch_optional(&mut *worker.connection)
            .await?
            .ok_or_else(|| anyhow::anyhow!("prepared archive not found"))?;
    let source_manifest = decode_archive_manifest(&source_blob, MAX_MANIFEST_BYTES)?;
    let intent = reservation::acquire(worker, &[&source_manifest], &[&job.id]).await?;
    let result = commit_reserved_archive_move(worker, job, intent, &source_blob).await;
    if result.as_ref().is_err_and(|e| e.is::<AttemptSuperseded>()) {
        reservation::cancel_empty_unstarted(worker, intent).await;
    } else if result.is_err() {
        reservation::cancel_unstarted(worker, intent).await;
    }
    result
}

async fn commit_reserved_archive_move(
    worker: &mut Worker,
    job: &Job,
    intent: uuid::Uuid,
    expected_source: &[u8],
) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    crate::loader::dedup::queue::operation_locks::lock_for_commit(&mut tx, intent).await?;
    let result: anyhow::Result<()> = async {
    let source = sqlx::query("SELECT manifest,LOWER(HEX(source_sha256)) AS content_hash,source_bytes,logical_bytes,file_count FROM ow_dedup_archives WHERE object_key=? FOR UPDATE")
        .bind(job.source.as_bytes()).fetch_optional(&mut *tx).await?
        .ok_or_else(|| anyhow::anyhow!("prepared archive not found"))?;
    if source.try_get::<Vec<u8>,_>("manifest")? != expected_source { return Err(ReservationBusy.into()); }
    if crate::shared::manifest_readers::readers_remain(&mut tx, &job.source).await? {
        return Err(ReservationBusy.into());
    }
    let source_bytes: u64 = source.try_get("source_bytes")?;
    let logical_bytes: u64 = source.try_get("logical_bytes")?;
    let content_hash=source.try_get::<String,_>("content_hash")?;
    let file_count: u64 = source.try_get("file_count")?;
    let (direct_bytes, torrent_bytes): (u64, u64) = sqlx::query_as(
        "SELECT total_bytes,torrent_bytes FROM ow_dedup_archive_layout WHERE object_key=? AND torrent_bytes IS NOT NULL"
    ).bind(job.source.as_bytes()).fetch_one(&mut *tx).await?;
    let whole: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
        .bind(job.object_key.as_bytes())
        .fetch_one(&mut *tx)
        .await?;
    if whole != 0 {
        anyhow::bail!("destination belongs to a whole file");
    }
    // A unique-key collision rolls back the transaction and leaves both objects intact.
    let copied = sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes,created_at) SELECT ?,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes,created_at FROM ow_dedup_archives WHERE object_key=?")
        .bind(job.object_key.as_bytes()).bind(job.source.as_bytes()).execute(&mut *tx).await?.rows_affected();
    if copied != 1 {
        anyhow::bail!("prepared archive changed");
    }
    sqlx::query("INSERT INTO ow_dedup_archive_layout (object_key,manifest_sha256,format_revision,zstd_version,representation_id,total_bytes,torrent_bytes,checkpoints,checkpoints_sha256) SELECT ?,manifest_sha256,format_revision,zstd_version,representation_id,total_bytes,torrent_bytes,checkpoints,checkpoints_sha256 FROM ow_dedup_archive_layout WHERE object_key=?")
        .bind(job.object_key.as_bytes()).bind(job.source.as_bytes()).execute(&mut *tx).await?;
    for table in [
        "ow_dedup_ingest_metrics",
        "ow_dedup_lookup_metrics",
        "ow_dedup_batch_items",
    ] {
        // The identifiers are fixed constants, not client-controlled input.
        let query = format!("UPDATE {table} SET object_key=? WHERE object_key=?");
        sqlx::query(&query)
            .bind(job.object_key.as_bytes())
            .bind(job.source.as_bytes())
            .execute(&mut *tx)
            .await?;
    }
    if sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
        .bind(job.source.as_bytes())
        .execute(&mut *tx)
        .await?
        .rows_affected()
        != 1
    {
        anyhow::bail!("prepared archive changed");
    }
    crate::loader::dedup::queue::record_result(
        &mut tx,
        &job.id,
        &serde_json::json!({
            "version": 1, "kind": "archive", "operation": "move_archive",
            "object_key": job.object_key, "source_object_key": job.source,
            "content_hash":content_hash,"source_bytes": source_bytes, "logical_bytes": logical_bytes,
            "direct_bytes": direct_bytes, "torrent_bytes": torrent_bytes,
            "file_count": file_count
        }),
    )
    .await?;
    if sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running' AND attempts=?")
        .bind(&job.id).bind(job.attempts).execute(&mut *tx).await?.rows_affected() != 1 {
        return Err(AttemptSuperseded.into());
    }
    if sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
        .bind(&job.id).execute(&mut *tx).await?.rows_affected() != 1 {
        anyhow::bail!("move job attempt is not running");
    }
    Ok(())
    }.await;
    match result {
        Ok(()) => {
            crate::loader::dedup::queue::operation_locks::finish(&mut tx, intent).await?;
            tx.commit().await?;
            Ok(())
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}
