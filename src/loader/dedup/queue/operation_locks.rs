//! Durable reservations for the physical objects touched by an operation.
//!
//! An intent reserves the complete set atomically. In particular, different
//! chunks in the same pack still conflict, as do the same chunks in different
//! packs. Reservations are never implicitly released after a process crash.

use sqlx::{MySql, MySqlPool, QueryBuilder, Row, Transaction};

const INSERT_BATCH: usize = 300;

/// A chunk digest and a pack UUID are separate namespaces.  The zero padding
/// used for a pack cannot make it equal to a chunk or to a different pack.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Resource {
    Chunk([u8; 32]),
    Pack([u8; 16]),
}

/// A durable description of one compressed frame in a newly uploaded pack.
#[derive(Clone, Copy, Debug)]
pub struct PackChunk {
    pub digest: [u8; 32],
    pub plain_bytes: u32,
    pub offset: u64,
    pub stored_bytes: u32,
    pub references: u64,
}

impl Resource {
    fn key(self) -> (&'static str, [u8; 32]) {
        match self {
            Self::Chunk(digest) => ("chunk", digest),
            Self::Pack(id) => {
                let mut key = [0; 32];
                key[..16].copy_from_slice(&id);
                ("pack", key)
            }
        }
    }
}

/// Try to reserve every resource together; a conflict leaves no reservation.
///
/// Existing chunks automatically reserve their containing packs as well. If a
/// mapping changes while taking reservations, roll back and ask for a retry.
/// Every writer and remover must use this protocol; it cannot protect against
/// an older process which bypasses it.
pub async fn try_reserve(
    pool: &MySqlPool,
    intent: uuid::Uuid,
    resources: &[Resource],
) -> anyhow::Result<bool> {
    try_reserve_for_jobs(pool, intent, resources, &[]).await
}

/// Associate every queue job with its intent in the same reservation
/// transaction, so an unresolved S3 operation is attributable after restart.
pub async fn try_reserve_for_jobs(
    pool: &MySqlPool,
    intent: uuid::Uuid,
    resources: &[Resource],
    jobs: &[&str],
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let mut chunks: Vec<_> = resources
        .iter()
        .filter_map(|resource| match resource {
            Resource::Chunk(digest) => Some(*digest),
            Resource::Pack(_) => None,
        })
        .collect();
    chunks.sort_unstable();
    chunks.dedup();
    let packs = chunk_packs(&mut tx, &chunks).await?;
    let mut keys: Vec<_> = resources.iter().copied().map(Resource::key).collect();
    keys.extend(packs.iter().copied().map(Resource::Pack).map(Resource::key));
    keys.sort_unstable();
    keys.dedup();
    sqlx::query("INSERT INTO ow_dedup_operation_intents (id,phase) VALUES (?,'reserved')")
        .bind(intent.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?;
    for job in jobs {
        let parsed = uuid::Uuid::parse_str(job)?;
        if parsed.to_string() != *job {
            anyhow::bail!("invalid operation job ID");
        }
        sqlx::query("INSERT INTO ow_dedup_operation_jobs (intent_id,job_id) VALUES (?,?)")
            .bind(intent.as_bytes().to_vec())
            .bind(*job)
            .execute(&mut *tx)
            .await?;
    }
    for batch in keys.chunks(INSERT_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "INSERT INTO ow_dedup_operation_resources (kind,resource,intent_id) ",
        );
        query.push_values(batch, |mut row, (kind, key)| {
            row.push_bind(*kind)
                .push_bind(key.to_vec())
                .push_bind(intent.as_bytes().to_vec());
        });
        if let Err(error) = query.build().execute(&mut *tx).await {
            if error
                .as_database_error()
                .is_some_and(|error| error.is_unique_violation())
            {
                tx.rollback().await?;
                return Ok(false);
            }
            return Err(error.into());
        }
    }
    if chunk_packs(&mut tx, &chunks).await? != packs {
        tx.rollback().await?;
        return Ok(false);
    }
    tx.commit().await?;
    Ok(true)
}

async fn chunk_packs(
    tx: &mut Transaction<'_, MySql>,
    chunks: &[[u8; 32]],
) -> anyhow::Result<Vec<[u8; 16]>> {
    let mut packs = Vec::new();
    for batch in chunks.chunks(INSERT_BATCH) {
        let mut query: QueryBuilder<MySql> =
            QueryBuilder::new("SELECT pack_id FROM ow_dedup_chunks WHERE digest IN (");
        let mut values = query.separated(",");
        for digest in batch {
            values.push_bind(digest.to_vec());
        }
        values.push_unseparated(")");
        for row in query.build().fetch_all(&mut **tx).await? {
            let bytes: Vec<u8> = row.try_get("pack_id")?;
            packs.push(
                bytes
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid chunk pack ID"))?,
            );
        }
    }
    packs.sort_unstable();
    packs.dedup();
    Ok(packs)
}

/// Record the action before issuing an S3 request. An ambiguous request must
/// be reconciled before the intent can be completed or released.
pub async fn mark_s3_pending(pool: &MySqlPool, intent: uuid::Uuid) -> anyhow::Result<()> {
    let changed = sqlx::query(
        "UPDATE ow_dedup_operation_intents SET phase='s3_pending' WHERE id=? AND phase='reserved'",
    )
    .bind(intent.as_bytes().to_vec())
    .execute(pool)
    .await?
    .rows_affected();
    if changed != 1 {
        anyhow::bail!("intent is missing or is not reserved");
    }
    Ok(())
}

/// Register a newly allocated pack in the transaction which inserts its
/// pending pack row. Commit this transaction before issuing the S3 PUT.
/// Distinguishing newly written packs from already-existing reserved packs is
/// essential: recovery must never remove an existing shared pack.
pub async fn register_new_pack(
    tx: &mut Transaction<'_, MySql>,
    intent: uuid::Uuid,
    pack: uuid::Uuid,
    chunks: &[PackChunk],
) -> anyhow::Result<()> {
    if chunks.is_empty() {
        anyhow::bail!("a new pack must contain reserved chunks");
    }
    let phase: Option<String> = sqlx::query_scalar(
        "SELECT CAST(phase AS CHAR) FROM ow_dedup_operation_intents WHERE id=? FOR UPDATE",
    )
    .bind(intent.as_bytes().to_vec())
    .fetch_optional(&mut **tx)
    .await?;
    if !matches!(phase.as_deref(), Some("reserved" | "s3_pending")) {
        anyhow::bail!("intent is missing or its S3 work has already completed");
    }
    let row = sqlx::query("SELECT stored_bytes,frame_count,CAST(state AS CHAR) AS state FROM ow_dedup_packs WHERE id=? FOR UPDATE")
        .bind(pack.as_bytes().to_vec()).fetch_one(&mut **tx).await?;
    let expected_size: u64 = row.try_get("stored_bytes")?;
    let expected_count: u64 = row.try_get("frame_count")?;
    let pack_state: String = row.try_get("state")?;
    if pack_state != "pending" || expected_count != chunks.len() as u64 {
        anyhow::bail!("pack metadata does not match pending frames");
    }
    let mut ordered = chunks.to_vec();
    ordered.sort_unstable_by_key(|chunk| chunk.offset);
    let mut end = 0u64;
    let mut digests = Vec::with_capacity(ordered.len());
    for chunk in &ordered {
        if chunk.offset != end
            || chunk.plain_bytes == 0
            || chunk.stored_bytes == 0
            || chunk.references == 0
        {
            anyhow::bail!("invalid frame boundaries or references");
        }
        end = end
            .checked_add(u64::from(chunk.stored_bytes))
            .ok_or_else(|| anyhow::anyhow!("pack size overflow"))?;
        digests.push(chunk.digest);
    }
    if end != expected_size {
        anyhow::bail!("frames do not cover the expected pack size");
    }
    digests.sort_unstable();
    digests.dedup();
    if digests.len() != chunks.len() {
        anyhow::bail!("pack contains duplicate chunks");
    }
    for batch in digests.chunks(INSERT_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "SELECT COUNT(*) AS n FROM ow_dedup_operation_resources WHERE kind='chunk' AND intent_id=",
        );
        query.push_bind(intent.as_bytes().to_vec());
        query.push(" AND resource IN (");
        let mut values = query.separated(",");
        for digest in batch {
            values.push_bind(digest.to_vec());
        }
        values.push_unseparated(")");
        let row = query.build().fetch_one(&mut **tx).await?;
        let reserved: i64 = row.try_get("n")?;
        if reserved != batch.len() as i64 {
            anyhow::bail!("pack contains chunks not reserved by its intent");
        }
    }
    let (kind, key) = Resource::Pack(*pack.as_bytes()).key();
    sqlx::query(
        "INSERT INTO ow_dedup_operation_resources (kind,resource,intent_id) VALUES (?,?,?)",
    )
    .bind(kind)
    .bind(key.to_vec())
    .bind(intent.as_bytes().to_vec())
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO ow_dedup_operation_packs (intent_id,pack_id,state) VALUES (?,?,'ready')",
    )
    .bind(intent.as_bytes().to_vec())
    .bind(pack.as_bytes().to_vec())
    .execute(&mut **tx)
    .await?;
    for batch in ordered.chunks(INSERT_BATCH) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new(
            "INSERT INTO ow_dedup_operation_pack_chunks (pack_id,digest,plain_bytes,pack_offset,stored_bytes,reference_count) ",
        );
        query.push_values(batch, |mut row, chunk| {
            row.push_bind(pack.as_bytes().to_vec())
                .push_bind(chunk.digest.to_vec())
                .push_bind(chunk.plain_bytes)
                .push_bind(chunk.offset)
                .push_bind(chunk.stored_bytes)
                .push_bind(chunk.references);
        });
        query.build().execute(&mut **tx).await?;
    }
    sqlx::query("UPDATE ow_dedup_operation_intents SET phase='s3_pending' WHERE id=?")
        .bind(intent.as_bytes().to_vec())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Move to an ambiguous state before the request can be sent. A crash while
/// still `ready` proves that this pack has never been sent.
pub async fn mark_pack_sending(
    pool: &MySqlPool,
    intent: uuid::Uuid,
    pack: uuid::Uuid,
) -> anyhow::Result<()> {
    let changed = sqlx::query("UPDATE ow_dedup_operation_packs SET state='pending' WHERE intent_id=? AND pack_id=? AND state='ready'")
        .bind(intent.as_bytes().to_vec()).bind(pack.as_bytes().to_vec()).execute(pool).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("pack is not ready to send");
    }
    Ok(())
}

/// Only used when the transport proves it could not connect at all.
pub async fn mark_pack_unsent(
    pool: &MySqlPool,
    intent: uuid::Uuid,
    pack: uuid::Uuid,
) -> anyhow::Result<()> {
    let changed = sqlx::query("UPDATE ow_dedup_operation_packs SET state='ready' WHERE intent_id=? AND pack_id=? AND state='pending'")
        .bind(intent.as_bytes().to_vec()).bind(pack.as_bytes().to_vec()).execute(pool).await?.rows_affected();
    if changed != 1 {
        anyhow::bail!("pack is not pending");
    }
    Ok(())
}

/// Only call after confirming the actual outcome of every S3 operation.
pub async fn mark_pack_verified(
    pool: &MySqlPool,
    intent: uuid::Uuid,
    pack: uuid::Uuid,
    verification_method: &str,
) -> anyhow::Result<()> {
    if !matches!(
        verification_method,
        "readback" | "checksum" | "checksum_sample" | "readback_recovered"
    ) {
        anyhow::bail!("invalid pack verification method");
    }
    let mut tx = pool.begin().await?;
    let changed = sqlx::query("UPDATE ow_dedup_operation_packs SET state='verified' WHERE intent_id=? AND pack_id=? AND state='pending'")
        .bind(intent.as_bytes().to_vec())
        .bind(pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if changed != 1 {
        anyhow::bail!("pack is not a pending action of this intent");
    }
    let changed = sqlx::query("UPDATE ow_dedup_packs SET state='uploaded',verification_method=? WHERE id=? AND state='pending'")
        .bind(verification_method)
        .bind(pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if changed != 1 {
        anyhow::bail!("pack is not awaiting upload confirmation");
    }
    tx.commit().await?;
    Ok(())
}

pub async fn mark_s3_complete(pool: &MySqlPool, intent: uuid::Uuid) -> anyhow::Result<()> {
    let changed = sqlx::query("UPDATE ow_dedup_operation_intents SET phase='s3_complete' WHERE id=? AND phase='s3_pending' AND NOT EXISTS (SELECT 1 FROM ow_dedup_operation_packs WHERE intent_id=? AND state<>'verified')")
        .bind(intent.as_bytes().to_vec())
        .bind(intent.as_bytes().to_vec())
        .execute(pool)
        .await?
        .rows_affected();
    if changed != 1 {
        let phase: Option<String> = sqlx::query_scalar(
            "SELECT CAST(phase AS CHAR) FROM ow_dedup_operation_intents WHERE id=?",
        )
        .bind(intent.as_bytes().to_vec())
        .fetch_optional(pool)
        .await?;
        if phase.as_deref() != Some("s3_complete") {
            anyhow::bail!("intent has no fully verified S3 action");
        }
    }
    Ok(())
}

/// Release a reservation that never issued an S3 request.
pub async fn cancel(pool: &MySqlPool, intent: uuid::Uuid) -> anyhow::Result<()> {
    let changed =
        sqlx::query("DELETE FROM ow_dedup_operation_intents WHERE id=? AND phase='reserved'")
            .bind(intent.as_bytes().to_vec())
            .execute(pool)
            .await?
            .rows_affected();
    if changed != 1 {
        anyhow::bail!("intent is missing or its S3 outcome needs reconciliation");
    }
    Ok(())
}

/// Fence publication against reconciliation before changing any archive,
/// chunk, or pack row. The lock is held until the caller commits or rolls back.
pub async fn lock_for_commit(
    tx: &mut Transaction<'_, MySql>,
    intent: uuid::Uuid,
) -> anyhow::Result<()> {
    let phase: Option<String> = sqlx::query_scalar(
        "SELECT CAST(phase AS CHAR) FROM ow_dedup_operation_intents WHERE id=? FOR UPDATE",
    )
    .bind(intent.as_bytes().to_vec())
    .fetch_optional(&mut **tx)
    .await?;
    if !matches!(phase.as_deref(), Some("reserved" | "s3_complete")) {
        anyhow::bail!("intent is missing or has an unresolved S3 outcome");
    }
    Ok(())
}

/// Release only in the same transaction that publishes the logical result.
/// An operation which reused all chunks has no S3 action and remains reserved.
pub async fn finish(tx: &mut Transaction<'_, MySql>, intent: uuid::Uuid) -> anyhow::Result<()> {
    let changed = sqlx::query(
        "DELETE FROM ow_dedup_operation_intents WHERE id=? AND phase IN ('reserved','s3_complete')",
    )
    .bind(intent.as_bytes().to_vec())
    .execute(&mut **tx)
    .await?
    .rows_affected();
    if changed != 1 {
        anyhow::bail!("intent has an unresolved S3 outcome or is missing");
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/operation_locks.rs"]
mod tests;
