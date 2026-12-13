use super::*;

/// Called only after taking the archive-worker lock on startup. Unstarted
/// reservations can be released, but both verified and ambiguous S3 actions
/// remain durable: verified packs are needed to resume the interrupted job.
pub(crate) async fn reconcile_interrupted_intents(
    worker: &mut Worker,
    limit: u32,
) -> anyhow::Result<u64> {
    if limit == 0 {
        anyhow::bail!("intent reconciliation batch size must be nonzero");
    }
    worker.assert_lock().await?;
    let rows = sqlx::query("SELECT id FROM ow_dedup_operation_intents i WHERE phase='reserved' AND NOT EXISTS (SELECT 1 FROM ow_dedup_pack_gc_tasks g WHERE g.intent_id=i.id) ORDER BY created_at,id LIMIT ?")
        .bind(limit).fetch_all(&mut *worker.connection).await?;
    let mut resolved = 0;
    for row in rows {
        worker.assert_lock().await?;
        let id: Vec<u8> = row.try_get("id")?;
        let intent = uuid::Uuid::from_slice(&id)?;
        let mut tx = worker.connection.begin().await?;
        let phase: Option<String> = sqlx::query_scalar(
            "SELECT CAST(phase AS CHAR) FROM ow_dedup_operation_intents WHERE id=? FOR UPDATE",
        )
        .bind(id.clone())
        .fetch_optional(&mut *tx)
        .await?;
        if phase.as_deref() != Some("reserved") {
            tx.rollback().await?;
            continue;
        }
        let actions: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_packs WHERE intent_id=?")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        if actions != 0 {
            anyhow::bail!("reserved intent unexpectedly has S3 pack actions");
        }
        crate::loader::dedup::queue::operation_locks::finish(&mut tx, intent).await?;
        tx.commit().await?;
        resolved += 1;
    }
    Ok(resolved)
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/reconcile_intents.rs"]
mod tests;
