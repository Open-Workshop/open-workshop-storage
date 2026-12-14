//! Compact, derived response plans. The index never owns archive data.
use std::io::{Cursor, Read};

use anyhow::{anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;

use super::{
    catalog::{Catalog, PackReadPin},
    plan::{ArchivePlan, Segment, VerifiedFrame},
};

const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Index {
    version: u8,
    plan: ArchivePlan,
}

#[derive(Serialize)]
struct IndexRef<'a> {
    version: u8,
    plan: &'a ArchivePlan,
}

fn wire_limit(budget: usize) -> anyhow::Result<usize> {
    budget
        .checked_mul(2)
        .ok_or_else(|| anyhow!("plan index limit overflow"))
}

pub(super) struct IndexedPlan {
    pub plan: ArchivePlan,
    pub guard: PackReadPin,
}

pub enum StoreOutcome {
    Stored,
    Superseded,
    BudgetFull,
}

impl Catalog {
    /// An index is only an optimization: its manifest must still match and
    /// every referenced pack must pass the normal GC/pinning protocol.
    pub(super) async fn indexed_plan(
        &self,
        key: &str,
        budget: usize,
        range_limit: u64,
    ) -> anyhow::Result<Option<IndexedPlan>> {
        let row = sqlx::query(
            "SELECT i.encoded,i.encoded_sha256 FROM ow_dedup_archive_response_index i \
             JOIN ow_dedup_archives a ON a.object_key=i.object_key \
             WHERE i.object_key=? AND i.range_bytes=? AND OCTET_LENGTH(i.encoded)<=? \
             AND i.manifest_sha256=UNHEX(SHA2(a.manifest,256))",
        )
        .bind(key.as_bytes())
        .bind(range_limit)
        .bind(wire_limit(budget)? as u64)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else { return Ok(None) };
        let encoded: Vec<u8> = row.try_get("encoded")?;
        let expected: Vec<u8> = row.try_get("encoded_sha256")?;
        let (plan, packs) = tokio::task::spawn_blocking(move || {
            let actual: [u8; 32] = Sha256::digest(&encoded).into();
            ensure!(
                actual.as_slice() == expected,
                "plan index checksum mismatch"
            );
            let plan = decode(&encoded, budget, range_limit)?;
            let packs = validate(&plan, budget, range_limit)?;
            Ok::<_, anyhow::Error>((plan, packs))
        })
        .await??;
        let guard = self.pin_packs(packs).await?;
        Ok(Some(IndexedPlan { plan, guard }))
    }

    /// The conditional insert cannot attach a plan to a replacement archive.
    /// Its foreign key removes the index when the archive is deleted.
    pub async fn store_index(
        &self,
        key: &str,
        manifest_sha256: [u8; 32],
        range_limit: u64,
        encoded: Vec<u8>,
        max_total_bytes: u64,
    ) -> anyhow::Result<StoreOutcome> {
        let (encoded, encoded_sha256) = tokio::task::spawn_blocking(move || {
            let hash: [u8; 32] = Sha256::digest(&encoded).into();
            (encoded, hash)
        })
        .await?;
        let new_size = encoded.len() as u64;
        let mut tx = self.pool.begin().await?;
        let present: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT object_key FROM ow_dedup_archives WHERE object_key=? \
             AND UNHEX(SHA2(manifest,256))=? FOR SHARE",
        )
        .bind(key.as_bytes())
        .bind(manifest_sha256.to_vec())
        .fetch_optional(&mut *tx)
        .await?;
        if present.is_none() {
            tx.rollback().await?;
            return Ok(StoreOutcome::Superseded);
        }
        let mut allocated: u64 = sqlx::query_scalar(
            "SELECT allocated_bytes FROM ow_dedup_archive_response_budget WHERE id=1 FOR UPDATE",
        )
        .fetch_one(&mut *tx)
        .await?;
        let old_size: Option<u64> = sqlx::query_scalar(
            "SELECT CAST(OCTET_LENGTH(encoded) AS UNSIGNED) FROM ow_dedup_archive_response_index \
             WHERE object_key=? FOR UPDATE",
        )
        .bind(key.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let old_size = old_size.unwrap_or(0);
        let next = |total: u64| {
            total
                .checked_sub(old_size)
                .and_then(|n| n.checked_add(new_size))
        };
        if next(allocated).is_none_or(|n| n > max_total_bytes) {
            // Cascading archive deletion removes index rows without touching
            // this counter. Recount only when the conservative budget fills.
            allocated = sqlx::query_scalar(
                "SELECT CAST(COALESCE(SUM(OCTET_LENGTH(encoded)),0) AS UNSIGNED) \
                 FROM ow_dedup_archive_response_index",
            )
            .fetch_one(&mut *tx)
            .await?;
        }
        let total = next(allocated).ok_or_else(|| anyhow!("response index budget overflow"))?;
        if total > max_total_bytes {
            sqlx::query("UPDATE ow_dedup_archive_response_budget SET allocated_bytes=? WHERE id=1")
                .bind(allocated)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(StoreOutcome::BudgetFull);
        }
        sqlx::query(
            "INSERT INTO ow_dedup_archive_response_index \
             (object_key,manifest_sha256,range_bytes,encoded,encoded_sha256) \
             VALUES (?,?,?,?,?) \
             ON DUPLICATE KEY UPDATE manifest_sha256=VALUES(manifest_sha256), \
             range_bytes=VALUES(range_bytes),encoded=VALUES(encoded),encoded_sha256=VALUES(encoded_sha256)",
        )
        .bind(key.as_bytes())
        .bind(manifest_sha256.to_vec())
        .bind(range_limit)
        .bind(encoded)
        .bind(encoded_sha256.to_vec())
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE ow_dedup_archive_response_budget SET allocated_bytes=? WHERE id=1")
            .bind(total)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(StoreOutcome::Stored)
    }
}

pub fn encode(plan: &ArchivePlan, budget: usize, range_limit: u64) -> anyhow::Result<Vec<u8>> {
    validate(plan, budget, range_limit)?;
    let bytes = rmp_serde::to_vec_named(&IndexRef {
        version: VERSION,
        plan,
    })?;
    ensure!(
        bytes.len() <= wire_limit(budget)?,
        "plan index exceeds limit"
    );
    Ok(zstd::stream::encode_all(Cursor::new(bytes), 1)?)
}

pub fn decode(bytes: &[u8], budget: usize, range_limit: u64) -> anyhow::Result<ArchivePlan> {
    let limit = wire_limit(budget)?;
    ensure!(bytes.len() <= limit, "compressed plan index exceeds limit");
    let mut raw = Vec::new();
    let decoder = zstd::stream::read::Decoder::new(Cursor::new(bytes))?;
    decoder.take(limit as u64 + 1).read_to_end(&mut raw)?;
    ensure!(raw.len() <= limit, "plan index exceeds limit");
    let index: Index = rmp_serde::from_slice(&raw)?;
    ensure!(index.version == VERSION, "unsupported plan index version");
    validate(&index.plan, budget, range_limit)?;
    Ok(index.plan)
}

/// Verify the same limits as the planner before trusting persisted offsets.
/// Return distinct pack IDs in lock order for the existing GC/pin protocol.
pub fn validate(
    plan: &ArchivePlan,
    budget: usize,
    range_limit: u64,
) -> anyhow::Result<Vec<Vec<u8>>> {
    ensure!(range_limit > 0, "invalid range limit");
    let mut packs = Vec::new();
    let mut bytes = 0u64;
    let mut memory = plan
        .segments
        .len()
        .checked_mul(std::mem::size_of::<Segment>())
        .ok_or_else(|| anyhow!("plan memory overflow"))?;
    for segment in &plan.segments {
        let length = match segment {
            Segment::Inline(data) => {
                memory = memory
                    .checked_add(data.len())
                    .ok_or_else(|| anyhow!("plan memory overflow"))?;
                data.len() as u64
            }
            Segment::Range { .. } => bail!("unexpected unverified range in full plan"),
            Segment::VerifiedRange {
                key,
                start,
                length,
                frames,
                output_start,
                output_end,
            } => {
                let id = key
                    .strip_prefix("packs/")
                    .ok_or_else(|| anyhow!("invalid pack key"))?;
                let id = uuid::Uuid::parse_str(id)?;
                ensure!(key == &format!("packs/{id}"), "noncanonical pack key");
                packs.push(id.as_bytes().to_vec());
                ensure!(
                    *length > 0 && *length <= range_limit,
                    "invalid range length"
                );
                start
                    .checked_add(*length)
                    .ok_or_else(|| anyhow!("range overflow"))?;
                ensure!(
                    *output_start == 0 && *output_end == *length,
                    "partial range in full plan"
                );
                let mut end = 0u64;
                for frame in frames {
                    ensure!(
                        frame.offset == end && frame.length > 0 && frame.plain_size > 0,
                        "invalid chunk frames"
                    );
                    end = end
                        .checked_add(u64::from(frame.length))
                        .ok_or_else(|| anyhow!("frame overflow"))?;
                }
                ensure!(end == *length, "chunk frames do not cover range");
                memory = memory
                    .checked_add(key.len())
                    .and_then(|n| {
                        n.checked_add(
                            frames
                                .len()
                                .checked_mul(std::mem::size_of::<VerifiedFrame>())?,
                        )
                    })
                    .ok_or_else(|| anyhow!("plan memory overflow"))?;
                *length
            }
        };
        bytes = bytes
            .checked_add(length)
            .ok_or_else(|| anyhow!("plan size overflow"))?;
    }
    ensure!(memory <= budget, "plan exceeds memory budget");
    ensure!(
        bytes == plan.compressed_bytes,
        "plan size does not match segments"
    );
    packs.sort_unstable();
    packs.dedup();
    Ok(packs)
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_plan_index.rs"]
mod tests;
