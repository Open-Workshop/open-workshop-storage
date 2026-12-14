use super::*;

pub(super) async fn decrement_manifest_refs(
    tx: &mut Transaction<'_, MySql>,
    blob: &[u8],
) -> anyhow::Result<()> {
    let manifest = decode_archive_manifest(blob, MAX_MANIFEST_BYTES)?;
    let mut ids: Vec<_> = manifest
        .files
        .iter()
        .flat_map(|file| file.content.chunks.iter().map(|chunk| chunk.id))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    ids.sort_unstable_by_key(|id| id.0);
    for batch in ids.chunks(LOOKUP_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "UPDATE ow_dedup_chunks SET reference_count=reference_count-1 WHERE reference_count>0 AND digest IN ("
        );
        let mut separated = query.separated(",");
        for id in batch {
            separated.push_bind(id.0.to_vec());
        }
        separated.push_unseparated(")");
        if query.build().execute(&mut **tx).await?.rows_affected() != batch.len() as u64 {
            anyhow::bail!("archive references missing or unreferenced chunks");
        }
        let mut candidates: QueryBuilder<MySql> = QueryBuilder::new(
            "INSERT INTO ow_dedup_pack_gc_queue (pack_id) SELECT DISTINCT pack_id FROM ow_dedup_chunks WHERE reference_count=0 AND digest IN ("
        );
        let mut selected = candidates.separated(",");
        for id in batch {
            selected.push_bind(id.0.to_vec());
        }
        selected.push_unseparated(") ON DUPLICATE KEY UPDATE queued_at=queued_at");
        candidates.build().execute(&mut **tx).await?;
    }
    Ok(())
}

/// Remove a logical archive and decrement each referenced chunk once, even
/// when that chunk occurs repeatedly in the manifest. Active readers finish
/// before references are decremented. Packs that become unreferenced are
/// queued for the Loader's physical cleanup and may be reused before it runs.
///
/// Call only from the single writer after claiming a durable delete job.
/// `false` means that the object was already absent. A crash rolls back both
/// the manifest removal and all decrements together.
pub async fn delete_archive_metadata(
    worker: &mut Worker,
    object_key: &str,
) -> anyhow::Result<bool> {
    delete_with_reservation(worker, object_key, None, None).await
}

/// Delete and complete the claimed durable job in the same transaction.
pub async fn commit_delete(worker: &mut Worker, job: &Job) -> anyhow::Result<bool> {
    if job.operation != "delete" || job.status != "running" {
        anyhow::bail!("expected a running delete job");
    }
    reservation::ensure_job_attempt(worker, job).await?;
    // The target may have appeared after an unguarded delete was queued.
    // Publish the durable retirement before attempting to drain readers.
    let mut tx = worker.connection.begin().await?;
    crate::shared::manifest_readers::mark_retiring(&mut tx, &job.object_key, &job.id).await?;
    tx.commit().await?;
    delete_with_reservation(
        worker,
        &job.object_key,
        Some(job),
        job.attributes.get("expected_generation"),
    )
    .await
}

async fn delete_with_reservation(
    worker: &mut Worker,
    object_key: &str,
    job: Option<&Job>,
    expected_generation: Option<&serde_json::Value>,
) -> anyhow::Result<bool> {
    worker.assert_lock().await?;
    let (intent, manifest) =
        reservation::acquire_delete(worker, object_key, job.map(|job| job.id.as_str())).await?;
    let result = delete_archive_transaction(
        worker,
        object_key,
        job,
        expected_generation,
        intent,
        manifest.as_deref(),
    )
    .await;
    if result.as_ref().is_err_and(|e| e.is::<AttemptSuperseded>()) {
        reservation::cancel_empty_unstarted(worker, intent).await;
    } else if result.is_err() {
        reservation::cancel_unstarted(worker, intent).await;
    }
    result
}

async fn delete_archive_transaction(
    worker: &mut Worker,
    object_key: &str,
    job: Option<&Job>,
    expected_generation: Option<&serde_json::Value>,
    intent: uuid::Uuid,
    reserved_manifest: Option<&[u8]>,
) -> anyhow::Result<bool> {
    if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
        anyhow::bail!("invalid object key");
    }
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    crate::loader::dedup::queue::operation_locks::lock_for_commit(&mut tx, intent).await?;
    let result: anyhow::Result<bool> = async {
    let blob: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT manifest FROM ow_dedup_archives WHERE object_key=? FOR UPDATE")
            .bind(object_key.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
    if blob.as_deref() != reserved_manifest {
        return Err(ReservationBusy.into());
    }
    if let Some(expected) = expected_generation {
        match expected {
            serde_json::Value::Null if blob.is_none() => {}
            serde_json::Value::String(value) if blob.is_some() => {
                let expected = uuid::Uuid::parse_str(value)?;
                let generation: Option<Vec<u8>> = sqlx::query_scalar("SELECT generation FROM ow_dedup_archive_generation WHERE object_key=?")
                    .bind(object_key.as_bytes()).fetch_optional(&mut *tx).await?;
                if generation.as_deref() != Some(expected.as_bytes().as_slice()) {
                    anyhow::bail!("archive generation changed before deletion");
                }
            }
            serde_json::Value::Null | serde_json::Value::String(_) => anyhow::bail!("archive generation changed before deletion"),
            _ => anyhow::bail!("invalid expected archive generation"),
        }
    }
    let removed = if let Some(blob) = blob {
    if crate::shared::manifest_readers::readers_remain(&mut tx, object_key).await? {
        return Err(ReservationBusy.into());
    }
    decrement_manifest_refs(&mut tx, &blob).await?;
    let deleted = sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
        .bind(object_key.as_bytes())
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if deleted != 1 {
        anyhow::bail!("archive changed during deletion");
    }
    true
    } else {
        let whole: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
            .bind(object_key.as_bytes()).fetch_one(&mut *tx).await?;
        if whole != 0 { anyhow::bail!("logical key belongs to a whole file"); }
        false
    };
    if let Some(job) = job {
        crate::loader::dedup::queue::record_result(&mut tx, &job.id, &serde_json::json!({
            "version": 1, "kind": "archive", "operation": "delete",
            "object_key": object_key, "removed": removed
        })).await?;
        let changed = sqlx::query("UPDATE ow_dedup_jobs SET status='complete',finished_at=CURRENT_TIMESTAMP(6) WHERE id=? AND status='running' AND attempts=?")
            .bind(&job.id).bind(job.attempts).execute(&mut *tx).await?.rows_affected();
        if changed != 1 { return Err(AttemptSuperseded.into()); }
        let changed = sqlx::query("UPDATE ow_dedup_job_attempts a INNER JOIN ow_dedup_jobs j ON j.id=a.job_id AND j.attempts=a.attempt SET a.status='complete',a.finished_at=CURRENT_TIMESTAMP(6) WHERE j.id=? AND a.status='running'")
            .bind(&job.id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 { anyhow::bail!("delete job attempt is not running"); }
    }
    Ok(removed)
    }.await;
    match result {
        Ok(deleted) => {
            crate::loader::dedup::queue::operation_locks::finish(&mut tx, intent).await?;
            tx.commit().await?;
            Ok(deleted)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}
