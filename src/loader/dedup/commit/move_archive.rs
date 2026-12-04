use super::*;

/// Move only the logical archive mapping. Packs stay immutable, so a reader
/// that resolved the old destination before the transaction remains valid.
pub async fn commit_archive_move(worker: &mut Worker, job: &Job) -> anyhow::Result<()> {
    if job.status != "running" || job.operation != "move_archive" {
        anyhow::bail!("expected a running archive move job");
    }
    let prepared = job
        .source
        .strip_prefix("prepared/archive/")
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .is_some_and(|id| job.source == format!("prepared/archive/{id}"));
    if !prepared
        || !job.object_key.starts_with("archive/")
        || job.object_key.len() > 512
        || job.object_key.contains('\\')
        || job.object_key.contains('\0')
        || job
            .object_key
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        anyhow::bail!("invalid prepared archive or destination");
    }
    let replace = job
        .attributes
        .get("replace")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| anyhow::anyhow!("archive move requires replacement mode"))?;
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<()> = async {
    let source = sqlx::query("SELECT source_bytes,logical_bytes,file_count FROM ow_dedup_archives WHERE object_key=? FOR UPDATE")
        .bind(job.source.as_bytes()).fetch_optional(&mut *tx).await?
        .ok_or_else(|| anyhow::anyhow!("prepared archive not found"))?;
    let source_bytes: u64 = source.try_get("source_bytes")?;
    let logical_bytes: u64 = source.try_get("logical_bytes")?;
    let file_count: u64 = source.try_get("file_count")?;
    let whole: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
        .bind(job.object_key.as_bytes())
        .fetch_one(&mut *tx)
        .await?;
    if whole != 0 {
        anyhow::bail!("destination belongs to a whole file");
    }
    let old: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=? FOR UPDATE")
            .bind(job.object_key.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
    if old.is_some() != replace {
        anyhow::bail!("archive destination conflicts with replacement mode");
    }
    if let Some(old) = old {
        decrement_manifest_refs(&mut tx, &old).await?;
        if sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
            .bind(job.object_key.as_bytes())
            .execute(&mut *tx)
            .await?
            .rows_affected()
            != 1
        {
            anyhow::bail!("archive destination changed");
        }
    }
    let copied = sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes,created_at) SELECT ?,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes,created_at FROM ow_dedup_archives WHERE object_key=?")
        .bind(job.object_key.as_bytes()).bind(job.source.as_bytes()).execute(&mut *tx).await?.rows_affected();
    if copied != 1 {
        anyhow::bail!("prepared archive changed");
    }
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
            "source_bytes": source_bytes, "logical_bytes": logical_bytes,
            "file_count": file_count, "replaced": replace
        }),
    )
    .await?;
    if sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running'")
        .bind(&job.id).execute(&mut *tx).await?.rows_affected() != 1 {
        anyhow::bail!("move job is not running");
    }
    if sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
        .bind(&job.id).execute(&mut *tx).await?.rows_affected() != 1 {
        anyhow::bail!("move job attempt is not running");
    }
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
