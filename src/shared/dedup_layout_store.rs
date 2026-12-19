//! Sparse HTTP representation metadata shared by Loader and Distributor.

use std::sync::Arc;

use anyhow::{anyhow, ensure, Result};
use sha2::{Digest, Sha256};
use sqlx::{MySql, MySqlPool, Row, Transaction};

use super::dedup_response_layout::{self, Layout};

pub struct StoredLayout {
    pub layout: Layout,
    pub manifest_sha256: [u8; 32],
    pub representation_id: uuid::Uuid,
}

pub struct PreparedLayout {
    manifest_sha256: [u8; 32],
    checkpoints: Vec<u8>,
    checkpoints_sha256: [u8; 32],
    representation_id: uuid::Uuid,
    total: u64,
    torrent: u64,
}

/// Called in bounded blocking work before the short publishing transaction.
pub fn prepare(
    manifest: &[u8],
    layout: &Layout,
    torrent_bytes: u64,
    max_bytes: usize,
    max_checkpoints: usize,
) -> Result<PreparedLayout> {
    let checkpoints = layout.encode(max_bytes, max_checkpoints)?;
    Ok(PreparedLayout {
        manifest_sha256: Sha256::digest(manifest).into(),
        checkpoints_sha256: Sha256::digest(&checkpoints).into(),
        checkpoints,
        representation_id: uuid::Uuid::new_v4(),
        total: layout.total,
        torrent: torrent_bytes,
    })
}

impl PreparedLayout {
    pub fn direct_bytes(&self) -> u64 {
        self.total
    }
    pub fn torrent_bytes(&self) -> u64 {
        self.torrent
    }
}

/// Store with the manifest in one transaction. Replacing the archive deletes
/// this row through its foreign key; no physical pack locations are cached.
pub async fn insert(
    tx: &mut Transaction<'_, MySql>,
    key: &str,
    prepared: &PreparedLayout,
) -> Result<()> {
    let inserted = sqlx::query("INSERT INTO ow_dedup_archive_layout (object_key,manifest_sha256,format_revision,zstd_version,representation_id,total_bytes,torrent_bytes,checkpoints,checkpoints_sha256) SELECT object_key,?,?,?,?,?,?,?,? FROM ow_dedup_archives WHERE object_key=? AND UNHEX(SHA2(manifest,256))=?")
        .bind(prepared.manifest_sha256.to_vec()).bind(dedup_response_layout::FORMAT_REVISION)
        .bind(dedup_response_layout::zstd_version()).bind(prepared.representation_id.as_bytes().to_vec())
        .bind(prepared.total).bind(prepared.torrent).bind(&prepared.checkpoints).bind(prepared.checkpoints_sha256.to_vec())
        .bind(key.as_bytes()).bind(prepared.manifest_sha256.to_vec()).execute(&mut **tx).await?.rows_affected();
    ensure!(inserted == 1, "archive changed before layout publication");
    Ok(())
}

/// A HEAD may read only this small row. A GET additionally checks the hash
/// against the manifest acquired under the reader lease.
pub async fn load(
    pool: &MySqlPool,
    key: &str,
    max_bytes: usize,
    max_checkpoints: usize,
    planning_slots: Arc<tokio::sync::Semaphore>,
) -> Result<Option<StoredLayout>> {
    let row = sqlx::query("SELECT manifest_sha256,representation_id,total_bytes,checkpoints,checkpoints_sha256 FROM ow_dedup_archive_layout WHERE object_key=? AND format_revision=? AND zstd_version=? AND OCTET_LENGTH(checkpoints)<=?")
        .bind(key.as_bytes()).bind(dedup_response_layout::FORMAT_REVISION)
        .bind(dedup_response_layout::zstd_version()).bind(max_bytes as u64)
        .fetch_optional(pool).await?;
    let Some(row) = row else { return Ok(None) };
    let encoded: Vec<u8> = row.try_get("checkpoints")?;
    let expected: Vec<u8> = row.try_get("checkpoints_sha256")?;
    let total: u64 = row.try_get("total_bytes")?;
    let manifest: Vec<u8> = row.try_get("manifest_sha256")?;
    let manifest_sha256 = manifest
        .try_into()
        .map_err(|_| anyhow!("invalid manifest hash"))?;
    let id: Vec<u8> = row.try_get("representation_id")?;
    let representation_id = uuid::Uuid::from_slice(&id)?;
    ensure!(!representation_id.is_nil(), "invalid representation id");
    let slot = planning_slots.acquire_owned().await?;
    let layout = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let actual: [u8; 32] = Sha256::digest(&encoded).into();
        ensure!(
            actual.as_slice() == expected,
            "archive layout checksum mismatch"
        );
        let layout = Layout::decode(&encoded, max_bytes, max_checkpoints)?;
        ensure!(layout.total == total, "archive layout length mismatch");
        Ok::<_, anyhow::Error>(layout)
    })
    .await??;
    Ok(Some(StoredLayout {
        layout,
        manifest_sha256,
        representation_id,
    }))
}
