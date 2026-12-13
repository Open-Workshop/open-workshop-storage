//! Reclaim completely unreferenced packs without racing readers or writers.

use super::*;
use crate::loader::dedup::queue::operation_locks::{self, Resource};

#[derive(Clone, Debug, serde::Serialize)]
pub struct ChunkDeletionNotice {
    pub intent_id: String,
    pub pack_id: String,
    pub chunk_digests: Vec<String>,
}

#[async_trait::async_trait]
pub trait ChunkDeletionNotifier: Send + Sync {
    /// Return only after the broker accepts the notification. Consumers need
    /// not acknowledge it and must recheck the database before acting.
    async fn publish(&self, notice: ChunkDeletionNotice) -> anyhow::Result<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GcOutcome {
    Idle,
    Busy,
    /// One notification batch was published; yield to queued work.
    Progress,
    Deleted,
    /// A DELETE may have reached S3. Never blindly issue a second DELETE.
    AwaitingS3,
}

struct GcTask {
    pack: uuid::Uuid,
    intent: uuid::Uuid,
    key: String,
    cursor: Option<Vec<u8>>,
    phase: String,
}

async fn load_task(worker: &mut Worker, pack: uuid::Uuid) -> anyhow::Result<Option<GcTask>> {
    let row = sqlx::query("SELECT intent_id,s3_key,cursor_digest,CAST(phase AS CHAR) AS phase FROM ow_dedup_pack_gc_tasks WHERE pack_id=?")
        .bind(pack.as_bytes().to_vec()).fetch_optional(&mut *worker.connection).await?;
    row.map(|row| {
        let intent: Vec<u8> = row.try_get("intent_id")?;
        let key: Vec<u8> = row.try_get("s3_key")?;
        Ok(GcTask {
            pack,
            intent: uuid::Uuid::from_slice(&intent)?,
            key: String::from_utf8(key)?,
            cursor: row.try_get("cursor_digest")?,
            phase: row.try_get("phase")?,
        })
    })
    .transpose()
}

/// Backfill candidates that predate the durable zero-reference queue. This is
/// incremental and resumable; candidates are always rechecked before delete.
pub async fn scan_unreferenced_packs(worker: &mut Worker, batch_size: u32) -> anyhow::Result<bool> {
    anyhow::ensure!(
        (1..=1000).contains(&batch_size),
        "invalid GC scan batch size"
    );
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    let row =
        sqlx::query("SELECT last_pack,finished FROM ow_dedup_pack_gc_scan WHERE id=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
    let finished: bool = row.try_get("finished")?;
    if finished {
        tx.commit().await?;
        return Ok(false);
    }
    let cursor: Option<Vec<u8>> = row.try_get("last_pack")?;
    let ids: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT id FROM ow_dedup_packs WHERE (? IS NULL OR id>?) ORDER BY id LIMIT ?",
    )
    .bind(&cursor)
    .bind(&cursor)
    .bind(batch_size)
    .fetch_all(&mut *tx)
    .await?;
    if !ids.is_empty() {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "INSERT IGNORE INTO ow_dedup_pack_gc_queue(pack_id) SELECT p.id FROM ow_dedup_packs p WHERE p.state='committed' AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=p.id AND c.reference_count>0) AND p.id IN ("
        );
        let mut separated = query.separated(",");
        for id in &ids {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
        query.build().execute(&mut *tx).await?;
    }
    let done = ids.len() < batch_size as usize;
    let last = ids.last().or(cursor.as_ref());
    sqlx::query("UPDATE ow_dedup_pack_gc_scan SET last_pack=?,finished=? WHERE id=1")
        .bind(last)
        .bind(done)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(!done)
}

async fn candidate(worker: &mut Worker) -> anyhow::Result<Option<uuid::Uuid>> {
    let row: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT q.pack_id FROM ow_dedup_pack_gc_queue q JOIN ow_dedup_packs p ON p.id=q.pack_id \
         WHERE p.state='committed' AND NOT EXISTS (SELECT 1 FROM ow_dedup_chunks c WHERE c.pack_id=p.id AND c.reference_count>0) \
         AND NOT EXISTS (SELECT 1 FROM ow_dedup_pack_read_pins r WHERE r.pack_id=p.id) \
         AND NOT EXISTS (SELECT 1 FROM ow_dedup_late_put_guards l WHERE l.pack_id=p.id) \
         AND NOT EXISTS (SELECT 1 FROM ow_dedup_pack_gc_tasks g WHERE g.pack_id=p.id) \
         ORDER BY q.queued_at,q.pack_id LIMIT 1",
    ).fetch_optional(&mut *worker.connection).await?;
    row.map(|id| uuid::Uuid::from_slice(&id).map_err(Into::into))
        .transpose()
}

async fn reserve(worker: &mut Worker, pack: uuid::Uuid) -> anyhow::Result<bool> {
    let intent = uuid::Uuid::new_v4();
    if !operation_locks::try_reserve(&worker.pool, intent, &[Resource::Pack(*pack.as_bytes())])
        .await?
    {
        return Ok(false);
    }
    let mut tx = worker.connection.begin().await?;
    let result: anyhow::Result<bool> = async {
        operation_locks::lock_for_commit(&mut tx, intent).await?;
        let row = sqlx::query("SELECT s3_key,frame_count,CAST(state AS CHAR) AS state FROM ow_dedup_packs WHERE id=? FOR UPDATE")
            .bind(pack.as_bytes().to_vec()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else { return Ok(false) };
        let key: Vec<u8> = row.try_get("s3_key")?;
        if key != format!("packs/{pack}").as_bytes() {
            anyhow::bail!("refusing GC of an unexpected S3 key");
        }
        let state: String = row.try_get("state")?;
        let frames: u64 = row.try_get("frame_count")?;
        let (chunks, live): (i64, u64) = sqlx::query_as("SELECT COUNT(*),CAST(COALESCE(SUM(reference_count>0),0) AS UNSIGNED) FROM ow_dedup_chunks WHERE pack_id=?")
            .bind(pack.as_bytes().to_vec()).fetch_one(&mut *tx).await?;
        let pins: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
            .bind(pack.as_bytes().to_vec()).fetch_one(&mut *tx).await?;
        let late_puts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_late_put_guards WHERE pack_id=?")
            .bind(pack.as_bytes().to_vec()).fetch_one(&mut *tx).await?;
        if state != "committed" || live != 0 || pins != 0 || late_puts != 0 { return Ok(false); }
        if frames == 0 || u64::try_from(chunks)? != frames { anyhow::bail!("pack chunk count is inconsistent"); }
        sqlx::query("INSERT INTO ow_dedup_pack_gc_tasks(pack_id,intent_id,s3_key,phase) VALUES (?,?,?,'notifying')")
            .bind(pack.as_bytes().to_vec()).bind(intent.as_bytes().to_vec()).bind(key).execute(&mut *tx).await?;
        Ok(true)
    }.await;
    match result {
        Ok(true) => {
            tx.commit().await?;
            Ok(true)
        }
        Ok(false) => {
            tx.rollback().await?;
            operation_locks::cancel(&worker.pool, intent).await?;
            Ok(false)
        }
        Err(error) => {
            tx.rollback().await?;
            operation_locks::cancel(&worker.pool, intent).await?;
            Err(error)
        }
    }
}

async fn notify(
    worker: &mut Worker,
    task: &mut GcTask,
    notifier: &dyn ChunkDeletionNotifier,
    batch_size: u32,
) -> anyhow::Result<()> {
    if task.phase == "notifying" {
        worker.assert_lock().await?;
        let chunks: Vec<Vec<u8>> = sqlx::query_scalar("SELECT digest FROM ow_dedup_chunks WHERE pack_id=? AND (? IS NULL OR digest>?) ORDER BY digest LIMIT ?")
            .bind(task.pack.as_bytes().to_vec()).bind(&task.cursor).bind(&task.cursor).bind(batch_size)
            .fetch_all(&mut *worker.connection).await?;
        if chunks.is_empty() {
            let changed = sqlx::query("UPDATE ow_dedup_pack_gc_tasks SET phase='ready' WHERE pack_id=? AND phase='notifying'")
                .bind(task.pack.as_bytes().to_vec()).execute(&mut *worker.connection).await?.rows_affected();
            if changed != 1 {
                anyhow::bail!("GC task changed during notification");
            }
            task.phase = "ready".into();
            return Ok(());
        }
        if chunks.iter().any(|digest| digest.len() != 32) {
            anyhow::bail!("invalid chunk digest");
        }
        let notice = ChunkDeletionNotice {
            intent_id: task.intent.to_string(),
            pack_id: task.pack.to_string(),
            chunk_digests: chunks
                .iter()
                .map(|d| d.iter().map(|b| format!("{b:02x}")).collect())
                .collect(),
        };
        notifier.publish(notice).await?;
        let last = chunks
            .last()
            .ok_or_else(|| anyhow::anyhow!("empty notification batch"))?;
        let changed = sqlx::query("UPDATE ow_dedup_pack_gc_tasks SET cursor_digest=? WHERE pack_id=? AND phase='notifying' AND cursor_digest <=> ?")
            .bind(last).bind(task.pack.as_bytes().to_vec()).bind(&task.cursor)
            .execute(&mut *worker.connection).await?.rows_affected();
        if changed != 1 {
            anyhow::bail!("GC notification cursor changed");
        }
        task.cursor = Some(last.clone());
        // Give normal and interservice operations an opportunity to run
        // before publishing the next batch from a large pack.
        return Ok(());
    }
    Ok(())
}

async fn mark_pending(worker: &mut Worker, task: &GcTask) -> anyhow::Result<()> {
    let mut tx = worker.connection.begin().await?;
    operation_locks::lock_for_commit(&mut tx, task.intent).await?;
    let changed = sqlx::query("UPDATE ow_dedup_pack_gc_tasks SET phase='delete_pending' WHERE pack_id=? AND intent_id=? AND phase='ready'")
        .bind(task.pack.as_bytes().to_vec()).bind(task.intent.as_bytes().to_vec()).execute(&mut *tx).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("GC task is not ready to delete");
    }
    let changed = sqlx::query(
        "UPDATE ow_dedup_operation_intents SET phase='s3_pending' WHERE id=? AND phase='reserved'",
    )
    .bind(task.intent.as_bytes().to_vec())
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed != 1 {
        anyhow::bail!("GC intent is not reserved");
    }
    tx.commit().await?;
    Ok(())
}

async fn mark_confirmed(worker: &mut Worker, task: &GcTask) -> anyhow::Result<()> {
    let mut tx = worker.connection.begin().await?;
    let changed = sqlx::query("UPDATE ow_dedup_pack_gc_tasks SET phase='confirmed' WHERE pack_id=? AND intent_id=? AND phase='delete_pending'")
        .bind(task.pack.as_bytes().to_vec()).bind(task.intent.as_bytes().to_vec()).execute(&mut *tx).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("GC task is not awaiting S3");
    }
    let changed = sqlx::query("UPDATE ow_dedup_operation_intents SET phase='s3_complete' WHERE id=? AND phase='s3_pending'")
        .bind(task.intent.as_bytes().to_vec()).execute(&mut *tx).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("GC intent is not awaiting S3");
    }
    tx.commit().await?;
    Ok(())
}

async fn finalize(worker: &mut Worker, task: &GcTask) -> anyhow::Result<()> {
    worker.assert_lock().await?;
    let mut tx = worker.connection.begin().await?;
    operation_locks::lock_for_commit(&mut tx, task.intent).await?;
    let row = sqlx::query(
        "SELECT frame_count,CAST(state AS CHAR) AS state FROM ow_dedup_packs WHERE id=? FOR UPDATE",
    )
    .bind(task.pack.as_bytes().to_vec())
    .fetch_one(&mut *tx)
    .await?;
    let frames: u64 = row.try_get("frame_count")?;
    let state: String = row.try_get("state")?;
    let pins: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
            .bind(task.pack.as_bytes().to_vec())
            .fetch_one(&mut *tx)
            .await?;
    let live: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ow_dedup_chunks WHERE pack_id=? AND reference_count>0",
    )
    .bind(task.pack.as_bytes().to_vec())
    .fetch_one(&mut *tx)
    .await?;
    let late_puts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_late_put_guards WHERE pack_id=?")
            .bind(task.pack.as_bytes().to_vec())
            .fetch_one(&mut *tx)
            .await?;
    if state != "committed" || pins != 0 || live != 0 || late_puts != 0 {
        anyhow::bail!("pack became referenced during GC");
    }
    let deleted = sqlx::query("DELETE FROM ow_dedup_chunks WHERE pack_id=? AND reference_count=0")
        .bind(task.pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if deleted != frames {
        anyhow::bail!("pack chunk count changed during GC");
    }
    sqlx::query("DELETE FROM ow_dedup_pack_gc_queue WHERE pack_id=?")
        .bind(task.pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?;
    let removed = sqlx::query(
        "DELETE FROM ow_dedup_pack_gc_tasks WHERE pack_id=? AND intent_id=? AND phase='confirmed'",
    )
    .bind(task.pack.as_bytes().to_vec())
    .bind(task.intent.as_bytes().to_vec())
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if removed != 1 {
        anyhow::bail!("GC confirmation is missing");
    }
    sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
        .bind(task.pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?;
    operation_locks::finish(&mut tx, task.intent).await?;
    tx.commit().await?;
    Ok(())
}

async fn process(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    notifier: &dyn ChunkDeletionNotifier,
    batch_size: u32,
    pack: uuid::Uuid,
) -> anyhow::Result<GcOutcome> {
    let Some(mut task) = load_task(worker, pack).await? else {
        return Ok(GcOutcome::Idle);
    };
    if task.key != format!("packs/{pack}") {
        anyhow::bail!("invalid GC object key");
    }
    notify(worker, &mut task, notifier, batch_size).await?;
    if task.phase == "notifying" {
        return Ok(GcOutcome::Progress);
    }
    let path = Path::from(task.key.clone());
    if task.phase == "ready" {
        worker.assert_lock().await?;
        mark_pending(worker, &task).await?;
        task.phase = "delete_pending".into();
        match store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                mark_confirmed(worker, &task).await?;
                task.phase = "confirmed".into();
            }
            Err(error) => {
                tracing::warn!(pack_id=%pack, %error, "pack deletion outcome requires confirmation");
                return Ok(GcOutcome::AwaitingS3);
            }
        }
    } else if task.phase == "delete_pending" {
        match store.head(&path).await {
            Err(object_store::Error::NotFound { .. }) => {
                mark_confirmed(worker, &task).await?;
                task.phase = "confirmed".into();
            }
            Ok(_) | Err(_) => {
                sqlx::query("UPDATE ow_dedup_pack_gc_tasks SET updated_at=CURRENT_TIMESTAMP(6) WHERE pack_id=?")
                    .bind(pack.as_bytes().to_vec()).execute(&mut *worker.connection).await?;
                return Ok(GcOutcome::AwaitingS3);
            }
        }
    }
    if task.phase == "confirmed" {
        finalize(worker, &task).await?;
        return Ok(GcOutcome::Deleted);
    }
    anyhow::bail!("unknown GC task phase")
}

/// Process at most one pack. The per-pack advisory lock serializes recovery
/// between archive workers; durable resource locks fence writers throughout.
pub async fn collect_unreferenced_pack(
    worker: &mut Worker,
    store: &dyn ObjectStore,
    notifier: &dyn ChunkDeletionNotifier,
    batch_size: u32,
) -> anyhow::Result<GcOutcome> {
    if batch_size == 0 {
        anyhow::bail!("GC notification batch must be nonzero");
    }
    worker.assert_lock().await?;
    let existing: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT pack_id FROM ow_dedup_pack_gc_tasks WHERE phase<>'delete_pending' ORDER BY updated_at,pack_id LIMIT 1",
    )
    .fetch_optional(&mut *worker.connection)
    .await?;
    let pack = if let Some(id) = existing {
        uuid::Uuid::from_slice(&id)?
    } else if let Some(id) = candidate(worker).await? {
        if !reserve(worker, id).await? {
            return Ok(GcOutcome::Busy);
        }
        id
    } else {
        let pending: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT pack_id FROM ow_dedup_pack_gc_tasks WHERE phase='delete_pending' ORDER BY updated_at,pack_id LIMIT 1",
        ).fetch_optional(&mut *worker.connection).await?;
        match pending {
            Some(id) => uuid::Uuid::from_slice(&id)?,
            None => return Ok(GcOutcome::Idle),
        }
    };
    let name = format!("ow_gc:{pack}");
    let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
        .bind(&name)
        .fetch_one(&mut *worker.connection)
        .await?;
    if acquired != Some(1) {
        return Ok(GcOutcome::Busy);
    }
    let result = process(worker, store, notifier, batch_size, pack).await;
    let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
        .bind(&name)
        .fetch_one(&mut *worker.connection)
        .await?;
    if released != Some(1) {
        anyhow::bail!("GC task lock was lost");
    }
    result
}
