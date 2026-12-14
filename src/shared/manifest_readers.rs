//! Database-backed protection of archive manifests during active downloads.
//!
//! The archive row serializes the start of a read against marking deletion.
//! The reader lease protects its existing chunk references, not individual
//! chunks or their packs. Expired leases may never be renewed.

use std::time::{Duration, Instant};

use anyhow::{anyhow, ensure, Result};
use sqlx::{MySql, MySqlPool, Row, Transaction};

pub struct ManifestRead {
    pub manifest: Vec<u8>,
    pub logical_bytes: u64,
    pub lease: ReadLease,
}

pub struct ReadLease {
    reader_id: [u8; 16],
    /// Conservative monotonic deadline; never assume a network-delayed
    /// renewal extended the lease until its transaction succeeded.
    pub safe_until: Instant,
}

impl ReadLease {
    pub fn id(&self) -> [u8; 16] {
        self.reader_id
    }
}

pub enum Acquisition {
    Missing,
    Retiring,
    Active(ManifestRead),
}

fn validate_key(key: &str) -> Result<()> {
    ensure!(
        !key.is_empty() && key.len() <= 512 && !key.contains('\0'),
        "invalid archive key"
    );
    Ok(())
}

fn lease_deadline(start: Instant, ttl: Duration) -> Result<Instant> {
    ensure!(
        !ttl.is_zero() && ttl <= Duration::from_secs(3600),
        "invalid reader lease duration"
    );
    start
        .checked_add(ttl)
        .ok_or_else(|| anyhow!("reader lease deadline overflow"))
}

/// Acquire a reader while holding a shared lock on the same archive row that
/// deletion locks exclusively. A retirement cannot slip between checking its
/// state and recording the reader.
pub async fn acquire(
    pool: &MySqlPool,
    key: &str,
    ttl: Duration,
    max_manifest_bytes: usize,
) -> Result<Acquisition> {
    validate_key(key)?;
    ensure!(max_manifest_bytes > 0, "invalid manifest limit");
    let start = Instant::now();
    let safe_until = lease_deadline(start, ttl)?;
    let micros: u64 = ttl.as_micros().try_into()?;
    let mut tx = pool.begin().await?;
    let row = sqlx::query("SELECT IF(OCTET_LENGTH(manifest)<=?,manifest,NULL) AS manifest,logical_bytes FROM ow_dedup_archives WHERE object_key=? FOR SHARE")
        .bind(max_manifest_bytes as u64).bind(key.as_bytes()).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(Acquisition::Missing);
    };
    let retiring: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_manifest_retirements r JOIN ow_dedup_jobs j ON j.id=r.job_id WHERE r.object_key=? AND j.status IN ('queued','running')")
        .bind(key.as_bytes()).fetch_one(&mut *tx).await?;
    if retiring != 0 {
        tx.rollback().await?;
        return Ok(Acquisition::Retiring);
    }
    let manifest: Option<Vec<u8>> = row.try_get("manifest")?;
    let manifest = manifest.ok_or_else(|| anyhow!("stored manifest is too large"))?;
    let logical_bytes: u64 = row.try_get("logical_bytes")?;
    let reader_id = *uuid::Uuid::new_v4().as_bytes();
    sqlx::query("INSERT INTO ow_dedup_manifest_readers (reader_id,object_key,expires_at) VALUES (?,?,TIMESTAMPADD(MICROSECOND,?,CURRENT_TIMESTAMP(6)))")
        .bind(reader_id.to_vec()).bind(key.as_bytes()).bind(micros).execute(&mut *tx).await?;
    tx.commit().await?;
    ensure!(
        Instant::now() < safe_until,
        "reader lease expired during acquisition"
    );
    Ok(Acquisition::Active(ManifestRead {
        manifest,
        logical_bytes,
        lease: ReadLease {
            reader_id,
            safe_until,
        },
    }))
}

/// A lost or expired lease can never be resurrected by a late heartbeat.
pub async fn renew(pool: &MySqlPool, lease: &mut ReadLease, ttl: Duration) -> Result<bool> {
    let start = Instant::now();
    if start >= lease.safe_until {
        return Ok(false);
    }
    let safe_until = lease_deadline(start, ttl)?;
    let micros: u64 = ttl.as_micros().try_into()?;
    let changed = sqlx::query("UPDATE ow_dedup_manifest_readers SET expires_at=TIMESTAMPADD(MICROSECOND,?,CURRENT_TIMESTAMP(6)) WHERE reader_id=? AND expires_at>CURRENT_TIMESTAMP(6)")
        .bind(micros).bind(lease.reader_id.to_vec()).execute(pool).await?.rows_affected();
    if changed != 1 || Instant::now() >= lease.safe_until {
        return Ok(false);
    }
    lease.safe_until = safe_until;
    Ok(true)
}

pub async fn release(pool: &MySqlPool, lease: ReadLease) -> Result<()> {
    sqlx::query("DELETE FROM ow_dedup_manifest_readers WHERE reader_id=?")
        .bind(lease.reader_id.to_vec())
        .execute(pool)
        .await?;
    Ok(())
}

/// Bound cleanup of crashed readers independently from archive deletion.
pub async fn purge_expired(pool: &MySqlPool, limit: u32) -> Result<u64> {
    ensure!((1..=1000).contains(&limit), "invalid reader cleanup limit");
    Ok(sqlx::query("DELETE FROM ow_dedup_manifest_readers WHERE expires_at<=CURRENT_TIMESTAMP(6) ORDER BY expires_at LIMIT ?")
        .bind(limit).execute(pool).await?.rows_affected())
}

/// Verify an existing reader while locking its manifest against mutation.
/// Keep this transaction open until the derived metadata is committed.
pub async fn lock_valid_reader(
    tx: &mut Transaction<'_, MySql>,
    key: &str,
    reader_id: [u8; 16],
) -> Result<bool> {
    validate_key(key)?;
    let archive: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT object_key FROM ow_dedup_archives WHERE object_key=? FOR SHARE")
            .bind(key.as_bytes())
            .fetch_optional(&mut **tx)
            .await?;
    if archive.is_none() {
        return Ok(false);
    }
    let alive: Option<Vec<u8>> = sqlx::query_scalar("SELECT reader_id FROM ow_dedup_manifest_readers WHERE object_key=? AND reader_id=? AND expires_at>CURRENT_TIMESTAMP(6) FOR SHARE")
        .bind(key.as_bytes()).bind(reader_id.to_vec()).fetch_optional(&mut **tx).await?;
    Ok(alive.is_some())
}

/// Tie retirement to a durable archive mutation in the caller's transaction. A job
/// that fails or is abandoned cannot leave the archive permanently hidden.
pub async fn mark_retiring(
    tx: &mut Transaction<'_, MySql>,
    key: &str,
    job_id: &str,
) -> Result<bool> {
    validate_key(key)?;
    let archive: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT object_key FROM ow_dedup_archives WHERE object_key=? FOR UPDATE",
    )
    .bind(key.as_bytes())
    .fetch_optional(&mut **tx)
    .await?;
    if archive.is_none() {
        return Ok(false);
    }
    let valid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_jobs j JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.id=? AND j.status IN ('queued','running') AND ((o.kind IN ('delete','replace') AND j.object_key=?) OR (o.kind='move_archive' AND (j.object_key=? OR j.source=?)))")
        .bind(job_id).bind(key.as_bytes()).bind(key.as_bytes()).bind(key.as_bytes()).fetch_one(&mut **tx).await?;
    ensure!(
        valid == 1,
        "retirement requires an active archive mutation job"
    );
    sqlx::query(
        "INSERT IGNORE INTO ow_dedup_manifest_retirements (object_key,job_id) VALUES (?,?)",
    )
    .bind(key.as_bytes())
    .bind(job_id)
    .execute(&mut **tx)
    .await?;
    Ok(true)
}

/// Check reader drain under the archive's exclusive row lock. The caller
/// must keep the transaction open until the manifest mutation is committed.
pub async fn readers_remain(tx: &mut Transaction<'_, MySql>, key: &str) -> Result<bool> {
    validate_key(key)?;
    let archive: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT object_key FROM ow_dedup_archives WHERE object_key=? FOR UPDATE",
    )
    .bind(key.as_bytes())
    .fetch_optional(&mut **tx)
    .await?;
    if archive.is_none() {
        return Ok(false);
    }
    sqlx::query("DELETE FROM ow_dedup_manifest_readers WHERE object_key=? AND expires_at<=CURRENT_TIMESTAMP(6)")
        .bind(key.as_bytes()).execute(&mut **tx).await?;
    // Locking reads see current committed rows even if an earlier query in
    // this transaction created a repeatable-read snapshot before acquisition.
    let reader: Option<Vec<u8>> = sqlx::query_scalar("SELECT reader_id FROM ow_dedup_manifest_readers WHERE object_key=? AND expires_at>CURRENT_TIMESTAMP(6) LIMIT 1 FOR UPDATE")
        .bind(key.as_bytes()).fetch_optional(&mut **tx).await?;
    Ok(reader.is_some())
}
