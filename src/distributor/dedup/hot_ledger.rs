//! Durable capacity reservations for an independent hot S3 cache.
//!
//! Pending, published and deleting objects all consume capacity until deletion
//! is confirmed. This ledger never mutates the authoritative storage catalog.
use super::hot_index::Location;
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use sqlx::{pool::PoolConnection, MySql, MySqlPool, QueryBuilder, Row};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::distributor::dedup::hot_pack::{CachedRange, Index, NewPackKey, Pack, SourceRange};

#[derive(Clone)]
pub struct Ledger {
    pool: MySqlPool,
    cache_id: uuid::Uuid,
    limit: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("hot cache settings are invalid or changed")]
    InvalidConfiguration,
    #[error("hot cache capacity is exhausted")]
    Capacity,
    #[error("hot pack reservation conflicts with existing data")]
    Conflict,
    #[error("hot cache ledger contains invalid metadata")]
    CorruptMetadata,
    #[error("another hot cache worker owns this cache")]
    Busy,
    #[error("hot cache worker lost its exclusive lease")]
    LostLease,
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// A database advisory lock held on a dedicated connection for the entire
/// worker lifetime. Closing the connection releases it after process failure.
pub struct WriterLease {
    connection: PoolConnection<MySql>,
    lock_name: String,
}

impl WriterLease {
    pub async fn assert_held(&mut self) -> Result<(), LedgerError> {
        let held: Option<i64> = sqlx::query_scalar("SELECT IS_USED_LOCK(?) = CONNECTION_ID()")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if held != Some(1) {
            return Err(LedgerError::LostLease);
        }
        Ok(())
    }

    pub async fn release(mut self) -> Result<(), LedgerError> {
        let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if released != Some(1) {
            return Err(LedgerError::LostLease);
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RecoveryState {
    Pending,
    Deleting,
}

#[derive(Debug)]
pub struct RecoveryPack {
    pub id: uuid::Uuid,
    pub object_key: object_store::path::Path,
    pub bytes: u64,
    pub state: RecoveryState,
}

fn validate_pack(pack: &Pack) -> Result<[u8; 32], LedgerError> {
    if pack.entries.is_empty() || Sha256::digest(&pack.bytes).as_slice() != pack.sha256 {
        return Err(LedgerError::CorruptMetadata);
    }
    let mut checksum = Sha256::new();
    checksum.update((pack.entries.len() as u64).to_be_bytes());
    let mut sources = HashSet::with_capacity(pack.entries.len());
    let mut position = 0usize;
    for entry in &pack.entries {
        let begin = usize::try_from(entry.offset).map_err(|_| LedgerError::CorruptMetadata)?;
        let len = usize::try_from(entry.length).map_err(|_| LedgerError::CorruptMetadata)?;
        let end = begin.checked_add(len).ok_or(LedgerError::CorruptMetadata)?;
        if entry.source.object_key.is_empty()
            || entry.source.object_key.len() > 1024
            || entry.source.length != entry.length
            || entry.length == 0
            || begin != position
            || !sources.insert(&entry.source)
            || entry.source.offset.checked_add(entry.length).is_none()
            || end > pack.bytes.len()
            || !entry.matches(&pack.bytes[begin..end])
        {
            return Err(LedgerError::CorruptMetadata);
        }
        let source_key = entry.source.object_key.as_bytes();
        checksum.update((source_key.len() as u64).to_be_bytes());
        checksum.update(source_key);
        checksum.update(entry.source.offset.to_be_bytes());
        checksum.update(entry.length.to_be_bytes());
        checksum.update(entry.offset.to_be_bytes());
        checksum.update(entry.sha256);
        position = end;
    }
    if position != pack.bytes.len() {
        return Err(LedgerError::CorruptMetadata);
    }
    Ok(checksum.finalize().into())
}

impl Ledger {
    /// A snapshot of reservations, including pending and deleting packs.
    pub(crate) async fn usage(&self) -> Result<Vec<(String, u64, u64)>, LedgerError> {
        let rows = sqlx::query("SELECT CAST(state AS CHAR) AS state, CAST(COALESCE(SUM(reserved_bytes),0) AS UNSIGNED) AS bytes, CAST(COUNT(*) AS UNSIGNED) AS packs FROM ow_hot_cache_packs WHERE cache_id=? GROUP BY state")
            .bind(self.cache_id.as_bytes().as_slice()).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok((
                    row.try_get("state")?,
                    row.try_get("bytes")?,
                    row.try_get("packs")?,
                ))
            })
            .collect()
    }
    pub async fn acquire_writer(&self) -> Result<WriterLease, LedgerError> {
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        let lock_name = format!("ow_hot_cache:{}", self.cache_id);
        let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
            .bind(&lock_name)
            .fetch_one(&mut *connection)
            .await?;
        if acquired != Some(1) {
            return Err(LedgerError::Busy);
        }
        Ok(WriterLease {
            connection,
            lock_name,
        })
    }
    /// `cache_id` identifies one configured hot bucket namespace, not a
    /// process. Never reuse it for a different endpoint/bucket/prefix.
    pub async fn open(
        pool: MySqlPool,
        cache_id: uuid::Uuid,
        identity: &str,
        limit: u64,
    ) -> Result<Self, LedgerError> {
        Self::open_scoped(pool, cache_id, identity, identity, limit).await
    }

    /// One shared database coordinates a single budget per hot bucket even
    /// when a second process accidentally configures another cache ID/prefix.
    pub async fn open_scoped(
        pool: MySqlPool,
        cache_id: uuid::Uuid,
        identity: &str,
        bucket_scope: &str,
        limit: u64,
    ) -> Result<Self, LedgerError> {
        if identity.is_empty()
            || identity.len() > 2048
            || bucket_scope.is_empty()
            || bucket_scope.len() > 2048
            || limit == 0
        {
            return Err(LedgerError::InvalidConfiguration);
        }
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_cache_control (cache_id BINARY(16) PRIMARY KEY, identity_value VARBINARY(2048) NOT NULL, byte_limit BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB")
            .execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_cache_bucket_claim (scope_hash BINARY(32) PRIMARY KEY,scope_value VARBINARY(2048) NOT NULL,cache_id BINARY(16) NOT NULL UNIQUE,FOREIGN KEY(cache_id) REFERENCES ow_hot_cache_control(cache_id) ON DELETE CASCADE) ENGINE=InnoDB")
            .execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_cache_packs (cache_id BINARY(16) NOT NULL, pack_id BINARY(16) NOT NULL, object_key VARBINARY(1024) NOT NULL, reserved_bytes BIGINT UNSIGNED NOT NULL, pack_sha BINARY(32) NULL, metadata_sha BINARY(32) NULL, state ENUM('pending','live','deleting') NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), accessed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), hit_count BIGINT UNSIGNED NOT NULL DEFAULT 0, PRIMARY KEY(cache_id,pack_id), KEY eviction(cache_id,state,accessed_at,created_at), FOREIGN KEY(cache_id) REFERENCES ow_hot_cache_control(cache_id)) ENGINE=InnoDB")
            .execute(&pool).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS ow_hot_cache_entries (cache_id BINARY(16) NOT NULL, source_hash BINARY(32) NOT NULL, source_offset BIGINT UNSIGNED NOT NULL, source_length BIGINT UNSIGNED NOT NULL, source_key VARBINARY(1024) NOT NULL, pack_id BINARY(16) NOT NULL, pack_offset BIGINT UNSIGNED NOT NULL, content_sha BINARY(32) NOT NULL, PRIMARY KEY(cache_id,source_hash,source_offset,source_length), KEY pack_entries(cache_id,pack_id), FOREIGN KEY(cache_id,pack_id) REFERENCES ow_hot_cache_packs(cache_id,pack_id) ON DELETE CASCADE) ENGINE=InnoDB")
            .execute(&pool).await?;
        let mut tx = pool.begin().await?;
        sqlx::query("INSERT INTO ow_hot_cache_control(cache_id,identity_value,byte_limit) VALUES (?,?,?) ON DUPLICATE KEY UPDATE cache_id=cache_id")
            .bind(cache_id.as_bytes().as_slice()).bind(identity.as_bytes()).bind(limit).execute(&mut *tx).await?;
        let row = sqlx::query(
            "SELECT identity_value FROM ow_hot_cache_control WHERE cache_id=? FOR UPDATE",
        )
        .bind(cache_id.as_bytes().as_slice())
        .fetch_one(&mut *tx)
        .await?;
        let existing: Vec<u8> = row.try_get("identity_value")?;
        if existing != identity.as_bytes() {
            return Err(LedgerError::InvalidConfiguration);
        }
        let scope_hash = Sha256::digest(bucket_scope.as_bytes());
        sqlx::query("INSERT INTO ow_hot_cache_bucket_claim(scope_hash,scope_value,cache_id) VALUES (?,?,?) ON DUPLICATE KEY UPDATE scope_hash=scope_hash")
            .bind(scope_hash.as_slice()).bind(bucket_scope.as_bytes()).bind(cache_id.as_bytes().as_slice()).execute(&mut *tx).await?;
        let claim = sqlx::query("SELECT scope_value,cache_id FROM ow_hot_cache_bucket_claim WHERE scope_hash=? FOR UPDATE")
            .bind(scope_hash.as_slice()).fetch_optional(&mut *tx).await?;
        let Some(claim) = claim else {
            return Err(LedgerError::InvalidConfiguration);
        };
        let owner: Vec<u8> = claim.try_get("cache_id")?;
        let stored_scope: Vec<u8> = claim.try_get("scope_value")?;
        if owner.as_slice() != cache_id.as_bytes() || stored_scope != bucket_scope.as_bytes() {
            return Err(LedgerError::InvalidConfiguration);
        }
        sqlx::query("UPDATE ow_hot_cache_control SET byte_limit=? WHERE cache_id=?")
            .bind(limit)
            .bind(cache_id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Self {
            pool,
            cache_id,
            limit,
        })
    }

    /// Record the exact S3 key before issuing PUT. Retrying the reservation
    /// after a lost database response is safe if all parameters match.
    pub async fn reserve(&self, key: &NewPackKey, bytes: u64) -> Result<(), LedgerError> {
        if bytes == 0 || bytes > self.limit || key.path().as_ref().len() > 1024 {
            return Err(LedgerError::InvalidConfiguration);
        }
        let mut tx = self.pool.begin().await?;
        let control =
            sqlx::query("SELECT byte_limit FROM ow_hot_cache_control WHERE cache_id=? FOR UPDATE")
                .bind(self.cache_id.as_bytes().as_slice())
                .fetch_one(&mut *tx)
                .await?;
        if control.try_get::<u64, _>("byte_limit")? != self.limit {
            return Err(LedgerError::InvalidConfiguration);
        }
        let existing = sqlx::query("SELECT object_key,reserved_bytes,CAST(state AS CHAR) AS state FROM ow_hot_cache_packs WHERE cache_id=? AND pack_id=?")
            .bind(self.cache_id.as_bytes().as_slice()).bind(key.id().as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        if let Some(row) = existing {
            let object_key: Vec<u8> = row.try_get("object_key")?;
            let state: String = row.try_get("state")?;
            if object_key != key.path().as_ref().as_bytes()
                || row.try_get::<u64, _>("reserved_bytes")? != bytes
                || state != "pending"
            {
                return Err(LedgerError::Conflict);
            }
            tx.commit().await?;
            return Ok(());
        }
        let used: u64 = sqlx::query_scalar("SELECT CAST(COALESCE(SUM(reserved_bytes),0) AS UNSIGNED) FROM ow_hot_cache_packs WHERE cache_id=?")
            .bind(self.cache_id.as_bytes().as_slice()).fetch_one(&mut *tx).await?;
        if used
            .checked_add(bytes)
            .is_none_or(|total| total > self.limit)
        {
            return Err(LedgerError::Capacity);
        }
        sqlx::query("INSERT INTO ow_hot_cache_packs(cache_id,pack_id,object_key,reserved_bytes,state) VALUES (?,?,?,?,'pending')")
            .bind(self.cache_id.as_bytes().as_slice()).bind(key.id().as_bytes().as_slice())
            .bind(key.path().as_ref().as_bytes()).bind(bytes).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Publish the pack and all its range mappings in one transaction after S3
    /// confirmation. No reader can observe a live pack with partial metadata.
    pub async fn publish(&self, id: uuid::Uuid, pack: &Pack) -> Result<bool, LedgerError> {
        let owned = pack.clone();
        let metadata_sha = tokio::task::spawn_blocking(move || validate_pack(&owned))
            .await
            .map_err(|_| LedgerError::CorruptMetadata)??;
        let mut tx = self.pool.begin().await?;
        let control =
            sqlx::query("SELECT byte_limit FROM ow_hot_cache_control WHERE cache_id=? FOR UPDATE")
                .bind(self.cache_id.as_bytes().as_slice())
                .fetch_one(&mut *tx)
                .await?;
        if control.try_get::<u64, _>("byte_limit")? != self.limit {
            return Err(LedgerError::InvalidConfiguration);
        }
        let row = sqlx::query("SELECT reserved_bytes,pack_sha,metadata_sha,CAST(state AS CHAR) AS state FROM ow_hot_cache_packs WHERE cache_id=? AND pack_id=? FOR UPDATE")
            .bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(false);
        };
        let state: String = row.try_get("state")?;
        let existing_sha: Option<Vec<u8>> = row.try_get("pack_sha")?;
        let existing_metadata: Option<Vec<u8>> = row.try_get("metadata_sha")?;
        if row.try_get::<u64, _>("reserved_bytes")? != pack.bytes.len() as u64 {
            return Err(LedgerError::Conflict);
        }
        if state == "live" {
            if existing_sha.as_deref() != Some(pack.sha256.as_slice())
                || existing_metadata.as_deref() != Some(metadata_sha.as_slice())
            {
                return Err(LedgerError::Conflict);
            }
            tx.commit().await?;
            return Ok(true);
        }
        if state != "pending" {
            tx.commit().await?;
            return Ok(false);
        }
        for entry in &pack.entries {
            let path = entry.source.object_key.as_bytes();
            let source_hash = Sha256::digest(path);
            let existing = sqlx::query("SELECT source_key,content_sha FROM ow_hot_cache_entries WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=? FOR UPDATE")
                .bind(self.cache_id.as_bytes().as_slice()).bind(source_hash.as_slice()).bind(entry.source.offset).bind(entry.source.length)
                .fetch_optional(&mut *tx).await?;
            if let Some(row) = existing {
                let old_path: Vec<u8> = row.try_get("source_key")?;
                let old_sha: Vec<u8> = row.try_get("content_sha")?;
                if old_path != path || old_sha != entry.sha256 {
                    return Err(LedgerError::Conflict);
                }
                // An older pack may already be deleting. Move the mapping in
                // this transaction so its later deletion cannot remove it.
                sqlx::query("UPDATE ow_hot_cache_entries SET pack_id=?,pack_offset=? WHERE cache_id=? AND source_hash=? AND source_offset=? AND source_length=?")
                    .bind(id.as_bytes().as_slice()).bind(entry.offset).bind(self.cache_id.as_bytes().as_slice())
                    .bind(source_hash.as_slice()).bind(entry.source.offset).bind(entry.source.length).execute(&mut *tx).await?;
            } else {
                sqlx::query("INSERT INTO ow_hot_cache_entries(cache_id,source_hash,source_offset,source_length,source_key,pack_id,pack_offset,content_sha) VALUES (?,?,?,?,?,?,?,?)")
                    .bind(self.cache_id.as_bytes().as_slice()).bind(source_hash.as_slice()).bind(entry.source.offset)
                    .bind(entry.source.length).bind(path).bind(id.as_bytes().as_slice()).bind(entry.offset).bind(entry.sha256.as_slice())
                    .execute(&mut *tx).await?;
            }
        }
        sqlx::query("UPDATE ow_hot_cache_packs SET state='live',pack_sha=?,metadata_sha=? WHERE cache_id=? AND pack_id=?")
            .bind(pack.sha256.as_slice()).bind(metadata_sha.as_slice()).bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Rebuild a bounded lookup from committed metadata after restart. A
    /// too-small configured limit is an error, never a silently partial index.
    pub async fn load_index(
        &self,
        max_hits_per_range: usize,
        max_entries: usize,
    ) -> Result<Index, LedgerError> {
        let limit = u64::try_from(max_entries)
            .ok()
            .and_then(|v| v.checked_add(1))
            .ok_or(LedgerError::InvalidConfiguration)?;
        let mut index = Index::new(max_hits_per_range, max_entries)
            .map_err(|_| LedgerError::InvalidConfiguration)?;
        let mut rows = sqlx::query("SELECT e.source_key,e.source_offset,e.source_length,e.pack_offset,e.content_sha,p.object_key,p.pack_id FROM ow_hot_cache_entries e JOIN ow_hot_cache_packs p ON p.cache_id=e.cache_id AND p.pack_id=e.pack_id WHERE e.cache_id=? AND p.state='live' ORDER BY e.source_hash,e.source_offset,e.source_length LIMIT ?")
            .bind(self.cache_id.as_bytes().as_slice()).bind(limit).fetch(&self.pool);
        let mut packs: HashMap<_, Arc<Location>> = HashMap::new();
        while let Some(row) = rows.try_next().await? {
            if index.len() >= max_entries {
                return Err(LedgerError::Capacity);
            }
            let source_key: Vec<u8> = row.try_get("source_key")?;
            let sha: &[u8] = row.try_get("content_sha")?;
            let pack_id = uuid::Uuid::from_slice(row.try_get("pack_id")?)
                .map_err(|_| LedgerError::CorruptMetadata)?;
            let location = match packs.entry(pack_id) {
                std::collections::hash_map::Entry::Occupied(e) => e.get().clone(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let key = std::str::from_utf8(row.try_get("object_key")?)
                        .map_err(|_| LedgerError::CorruptMetadata)?;
                    let key = object_store::path::Path::parse(key)
                        .map_err(|_| LedgerError::CorruptMetadata)?;
                    e.insert(Arc::new(Location { id: pack_id, key })).clone()
                }
            };
            let source = SourceRange {
                object_key: String::from_utf8(source_key)
                    .map_err(|_| LedgerError::CorruptMetadata)?,
                offset: row.try_get("source_offset")?,
                length: row.try_get("source_length")?,
            };
            let entry = CachedRange {
                length: source.length,
                source,
                offset: row.try_get("pack_offset")?,
                sha256: sha.try_into().map_err(|_| LedgerError::CorruptMetadata)?,
            };
            index
                .insert_entry(&entry, location)
                .map_err(|_| LedgerError::CorruptMetadata)?;
        }
        Ok(index)
    }

    /// The secondary key (cache_id,pack_id) keeps this bounded to the retired
    /// pack. Read after the deleting transition but before the cascading delete.
    pub(super) async fn pack_sources(
        &self,
        id: uuid::Uuid,
        limit: usize,
    ) -> Result<Vec<SourceRange>, LedgerError> {
        let limit = u64::try_from(limit)
            .ok()
            .and_then(|v| v.checked_add(1))
            .ok_or(LedgerError::InvalidConfiguration)?;
        let mut rows = sqlx::query(
            "SELECT source_key, source_offset, source_length FROM ow_hot_cache_entries
             WHERE cache_id=? AND pack_id=? LIMIT ?",
        )
        .bind(self.cache_id.as_bytes().as_slice())
        .bind(id.as_bytes().as_slice())
        .bind(limit)
        .fetch(&self.pool);
        let mut sources = Vec::new();
        while let Some(row) = rows.try_next().await? {
            if sources.len() as u64 >= limit - 1 {
                return Err(LedgerError::Capacity);
            }
            sources.push(SourceRange {
                object_key: String::from_utf8(row.try_get("source_key")?)
                    .map_err(|_| LedgerError::CorruptMetadata)?,
                offset: row.try_get("source_offset")?,
                length: row.try_get("source_length")?,
            });
        }
        Ok(sources)
    }

    /// Stop advertising a pack before removing it from S3. The reservation
    /// remains charged while a deletion is in flight or needs recovery.
    pub async fn mark_deleting(&self, id: uuid::Uuid) -> Result<bool, LedgerError> {
        self.transition(id, "live", "deleting").await
    }

    /// Record a batch of observed cache hits. This is advisory, not a
    /// correctness prerequisite: dropping events cannot expose stale bytes.
    pub async fn record_hits(&self, hits: &[(uuid::Uuid, u64)]) -> Result<(), LedgerError> {
        let mut tx = self.pool.begin().await?;
        for (id, count) in hits {
            if *count == 0 {
                continue;
            }
            sqlx::query("UPDATE ow_hot_cache_packs SET accessed_at=CURRENT_TIMESTAMP(6), hit_count=IF(hit_count > 18446744073709551615 - ?,18446744073709551615,hit_count+?) WHERE cache_id=? AND pack_id=? AND state='live'")
                .bind(count).bind(count).bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Persist unaggregated hit events in one database statement; the counts
    /// themselves never reside in the worker's memory.
    pub async fn record_hit_events(&self, hits: &[uuid::Uuid]) -> Result<(), LedgerError> {
        if hits.is_empty() {
            return Ok(());
        }
        let mut query = QueryBuilder::<MySql>::new(
            "UPDATE ow_hot_cache_packs p JOIN (SELECT pack_id, COUNT(*) AS hits FROM (",
        );
        {
            let mut rows = query.separated(" UNION ALL ");
            for id in hits {
                rows.push("SELECT CAST(")
                    .push_bind_unseparated(id.as_bytes().to_vec())
                    .push_unseparated(" AS BINARY(16)) AS pack_id");
            }
        }
        query.push(") events GROUP BY pack_id) demand ON demand.pack_id=p.pack_id SET p.accessed_at=CURRENT_TIMESTAMP(6),p.hit_count=IF(p.hit_count > 18446744073709551615-demand.hits,18446744073709551615,p.hit_count+demand.hits) WHERE p.state='live' AND p.cache_id=");
        query.push_bind(self.cache_id.as_bytes().to_vec());
        query.build().execute(&self.pool).await?;
        Ok(())
    }

    /// Atomically withdraw the least recently used live pack from new
    /// indexes. Physical capacity stays charged until S3 deletion succeeds.
    pub async fn claim_lru(&self) -> Result<Option<RecoveryPack>, LedgerError> {
        let mut tx = self.pool.begin().await?;
        let control =
            sqlx::query("SELECT byte_limit FROM ow_hot_cache_control WHERE cache_id=? FOR UPDATE")
                .bind(self.cache_id.as_bytes().as_slice())
                .fetch_one(&mut *tx)
                .await?;
        if control.try_get::<u64, _>("byte_limit")? != self.limit {
            return Err(LedgerError::InvalidConfiguration);
        }
        let row = sqlx::query("SELECT pack_id,object_key,reserved_bytes FROM ow_hot_cache_packs WHERE cache_id=? AND state='live' ORDER BY accessed_at,created_at,pack_id LIMIT 1 FOR UPDATE")
            .bind(self.cache_id.as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let raw_id: Vec<u8> = row.try_get("pack_id")?;
        let raw_key: Vec<u8> = row.try_get("object_key")?;
        let id = uuid::Uuid::from_slice(&raw_id).map_err(|_| LedgerError::CorruptMetadata)?;
        let key = std::str::from_utf8(&raw_key).map_err(|_| LedgerError::CorruptMetadata)?;
        let object_key =
            object_store::path::Path::parse(key).map_err(|_| LedgerError::CorruptMetadata)?;
        let bytes = row.try_get("reserved_bytes")?;
        sqlx::query("UPDATE ow_hot_cache_packs SET state='deleting' WHERE cache_id=? AND pack_id=? AND state='live'")
            .bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Some(RecoveryPack {
            id,
            object_key,
            bytes,
            state: RecoveryState::Deleting,
        }))
    }

    async fn transition(&self, id: uuid::Uuid, from: &str, to: &str) -> Result<bool, LedgerError> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT CAST(state AS CHAR) AS state FROM ow_hot_cache_packs WHERE cache_id=? AND pack_id=? FOR UPDATE")
            .bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(false);
        };
        let state: String = row.try_get("state")?;
        if state == to {
            tx.commit().await?;
            return Ok(true);
        }
        if state != from {
            tx.commit().await?;
            return Ok(false);
        }
        sqlx::query("UPDATE ow_hot_cache_packs SET state=? WHERE cache_id=? AND pack_id=?")
            .bind(to)
            .bind(self.cache_id.as_bytes().as_slice())
            .bind(id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Recovery must run only after the cache writer has exclusive ownership;
    /// a pending entry may otherwise still be receiving its S3 upload.
    pub async fn recovery_batch(&self, limit: u32) -> Result<Vec<RecoveryPack>, LedgerError> {
        if limit == 0 {
            return Err(LedgerError::InvalidConfiguration);
        }
        let rows = sqlx::query("SELECT pack_id,object_key,reserved_bytes,CAST(state AS CHAR) AS state FROM ow_hot_cache_packs WHERE cache_id=? AND state IN ('pending','deleting') ORDER BY created_at,pack_id LIMIT ?")
            .bind(self.cache_id.as_bytes().as_slice()).bind(limit).fetch_all(&self.pool).await?;
        Self::decode_recovery(rows)
    }

    /// Do not reclaim fresh pending uploads: they may have received an
    /// ambiguous response from S3 immediately before a worker restart.
    pub async fn recovery_ready(
        &self,
        grace_seconds: u64,
        limit: u32,
    ) -> Result<Vec<RecoveryPack>, LedgerError> {
        if grace_seconds == 0 || limit == 0 {
            return Err(LedgerError::InvalidConfiguration);
        }
        let age = i64::try_from(grace_seconds).map_err(|_| LedgerError::InvalidConfiguration)?;
        let rows = sqlx::query("SELECT pack_id,object_key,reserved_bytes,CAST(state AS CHAR) AS state FROM ow_hot_cache_packs WHERE cache_id=? AND (state='deleting' OR (state='pending' AND TIMESTAMPDIFF(SECOND,created_at,CURRENT_TIMESTAMP(6)) >= ?)) ORDER BY created_at,pack_id LIMIT ?")
            .bind(self.cache_id.as_bytes().as_slice()).bind(age).bind(limit).fetch_all(&self.pool).await?;
        Self::decode_recovery(rows)
    }

    pub async fn recovery_one(&self, id: uuid::Uuid) -> Result<Option<RecoveryPack>, LedgerError> {
        let rows = sqlx::query("SELECT pack_id,object_key,reserved_bytes,CAST(state AS CHAR) AS state FROM ow_hot_cache_packs WHERE cache_id=? AND pack_id=? AND state IN ('pending','deleting')")
            .bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).fetch_all(&self.pool).await?;
        Ok(Self::decode_recovery(rows)?.into_iter().next())
    }

    fn decode_recovery(rows: Vec<sqlx::mysql::MySqlRow>) -> Result<Vec<RecoveryPack>, LedgerError> {
        rows.into_iter()
            .map(|row| {
                let raw_id: Vec<u8> = row.try_get("pack_id")?;
                let raw_key: Vec<u8> = row.try_get("object_key")?;
                let key =
                    std::str::from_utf8(&raw_key).map_err(|_| LedgerError::CorruptMetadata)?;
                let state: String = row.try_get("state")?;
                Ok(RecoveryPack {
                    id: uuid::Uuid::from_slice(&raw_id)
                        .map_err(|_| LedgerError::CorruptMetadata)?,
                    object_key: object_store::path::Path::parse(key)
                        .map_err(|_| LedgerError::CorruptMetadata)?,
                    bytes: row.try_get("reserved_bytes")?,
                    state: match state.as_str() {
                        "pending" => RecoveryState::Pending,
                        "deleting" => RecoveryState::Deleting,
                        _ => return Err(LedgerError::CorruptMetadata),
                    },
                })
            })
            .collect()
    }

    /// Only after confirmed removal/absence in S3; never remove a live record.
    pub async fn release_after_delete(&self, id: uuid::Uuid) -> Result<bool, LedgerError> {
        let result = sqlx::query("DELETE FROM ow_hot_cache_packs WHERE cache_id=? AND pack_id=? AND state IN ('pending','deleting')")
            .bind(self.cache_id.as_bytes().as_slice()).bind(id.as_bytes().as_slice()).execute(&self.pool).await?;
        Ok(result.rows_affected() == 1)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_hot_ledger.rs"]
mod tests;
