//! Catalog reads and durable, narrowly scoped pack-read pins for Distributor.

use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    os::unix::fs::PermissionsExt,
    path::Path as FsPath,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use object_store::path::Path;
use opentelemetry::KeyValue;
use sha2::{Digest, Sha256};
use sqlx::{mysql::MySqlPoolOptions, Acquire, MySql, MySqlPool, QueryBuilder, Row};

use crate::distributor::dedup::plan::StoredChunk;
use crate::shared::dedup_format::{
    decode_archive_manifest, ArchiveManifest, ChunkId, ChunkLocation,
};

const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
const LOOKUP_BATCH: usize = 300;
pub const MAX_CHUNK_LOOKUP_BATCH: usize = 10_000;
const MAX_CHUNK_OCCURRENCES: usize = 1_000_000;

pub struct Catalog {
    pub(super) pool: MySqlPool,
    chunk_lookup_batch: usize,
    owner: Arc<PinOwner>,
}

/// A stable operator-assigned node and instance identity with an exclusive
/// lock on local, persistent storage. Do not reuse node IDs on other hosts.
pub struct PinOwner {
    id: [u8; 32],
    _lock: File,
    bound: AtomicBool,
}

impl PinOwner {
    pub fn acquire(
        directory: &FsPath,
        node: uuid::Uuid,
        instance: uuid::Uuid,
    ) -> anyhow::Result<Arc<Self>> {
        anyhow::ensure!(
            !node.is_nil() && !instance.is_nil(),
            "pin identities must be nonzero UUIDs"
        );
        let metadata = std::fs::symlink_metadata(directory)?;
        anyhow::ensure!(
            metadata.file_type().is_dir() && metadata.permissions().mode() & 0o077 == 0,
            "read pin lock directory must be a private directory"
        );
        let path = directory.join(format!("ow-distributor-{node}-{instance}.lock"));
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let mut id = [0; 32];
        id[..16].copy_from_slice(node.as_bytes());
        id[16..].copy_from_slice(instance.as_bytes());
        Ok(Arc::new(Self {
            id,
            _lock: lock,
            bound: AtomicBool::new(false),
        }))
    }
}

/// A live, immutable whole-file version. Physical keys are internal and must
/// not be exposed without an explicit, time-limited authorization mechanism.
#[derive(Clone, Debug)]
pub struct WholeObject {
    pub key: String,
    pub size: u64,
    pub sha256: [u8; 32],
    pub content_type: Option<String>,
}

pub struct ResolvedArchive {
    pub manifest: ArchiveManifest,
    pub manifest_sha256: [u8; 32],
    pub chunks: HashMap<ChunkId, StoredChunk>,
    /// Persistent pins survive a dropped database session; unconfirmed pins
    /// must never be treated as permission to delete their packs.
    pub pack_guard: Option<PackReadPin>,
}

pub struct PackReadPin {
    pool: MySqlPool,
    reader_id: [u8; 16],
    _owner: Arc<PinOwner>,
}

impl Drop for PackReadPin {
    fn drop(&mut self) {
        let pool = self.pool.clone();
        let reader_id = self.reader_id;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) =
                    sqlx::query("DELETE FROM ow_dedup_pack_read_pins WHERE reader_id=?")
                        .bind(reader_id.to_vec())
                        .execute(&pool)
                        .await
                {
                    tracing::warn!(%error, "pack read pin release failed; pins retained");
                }
            });
        } else {
            tracing::warn!("pack read pins retained because no runtime is available");
        }
    }
}

impl Catalog {
    /// A reader must never initialize or bind a database. Refuse mismatched
    /// buckets and prefixes instead of serving data from the wrong store.
    pub async fn connect(
        url: &str,
        database: &str,
        endpoint: &str,
        bucket_and_prefix: &str,
        region: &str,
        chunk_lookup_batch: usize,
        owner: Arc<PinOwner>,
    ) -> anyhow::Result<Self> {
        if !(1..=MAX_CHUNK_LOOKUP_BATCH).contains(&chunk_lookup_batch) {
            anyhow::bail!("invalid chunk lookup batch size");
        }
        if !database.starts_with("ow_dedup_")
            || database.len() > 48
            || !database
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            anyhow::bail!("invalid dedup database name");
        }
        let pool = MySqlPoolOptions::new()
            .max_connections(8)
            .after_connect(|connection, _| {
                Box::pin(async move {
                    sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            })
            .connect(url)
            .await?;
        let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&pool)
            .await?;
        if actual.as_deref() != Some(database) {
            anyhow::bail!("connected database does not match configured dedup database");
        }
        let row =
            sqlx::query("SELECT endpoint,bucket,region FROM ow_dedup_storage_identity WHERE id=1")
                .fetch_optional(&pool)
                .await?
                .ok_or_else(|| anyhow::anyhow!("dedup database has no bound storage identity"))?;
        let stored_endpoint: Vec<u8> = row.try_get("endpoint")?;
        let stored_bucket: Vec<u8> = row.try_get("bucket")?;
        let stored_region: Vec<u8> = row.try_get("region")?;
        if stored_endpoint != endpoint.as_bytes()
            || stored_bucket != bucket_and_prefix.as_bytes()
            || stored_region != region.as_bytes()
        {
            anyhow::bail!("dedup database is bound to a different S3 storage identity");
        }
        // Verify narrow pin-table permissions at startup without modifying
        // rows. A read-only catalog account cannot safely participate in GC.
        let mut permissions = pool.begin().await?;
        sqlx::query("INSERT INTO ow_dedup_pack_read_pins(reader_id,pack_id) SELECT id,id FROM ow_dedup_packs WHERE 1=0")
            .execute(&mut *permissions).await?;
        sqlx::query("DELETE FROM ow_dedup_pack_read_pins WHERE 1=0")
            .execute(&mut *permissions)
            .await?;
        permissions.rollback().await?;
        // The local lock proves that the previous process for this specific
        // node+instance is gone. Keep its lock alive with every streaming pin.
        anyhow::ensure!(
            !owner.bound.swap(true, Ordering::AcqRel),
            "pin owner already bound to a catalog"
        );
        sqlx::query("DELETE FROM ow_dedup_pack_read_pins WHERE owner_id=?")
            .bind(owner.id.to_vec())
            .execute(&pool)
            .await?;
        Ok(Self {
            pool,
            chunk_lookup_batch,
            owner,
        })
    }

    /// Look up only published, verified immutable whole-file versions.
    pub async fn whole(&self, object_key: &str) -> anyhow::Result<Option<WholeObject>> {
        Ok(self
            .whole_many(&[object_key.to_owned()])
            .await?
            .remove(object_key))
    }

    /// Batch lookups to avoid one database round trip per image on a page.
    pub async fn whole_many(
        &self,
        keys: &[String],
    ) -> anyhow::Result<HashMap<String, WholeObject>> {
        if keys.len() > 1024
            || keys
                .iter()
                .any(|k| k.is_empty() || k.len() > 512 || k.contains('\0'))
        {
            anyhow::bail!("invalid whole-file keys");
        }
        let mut objects = HashMap::new();
        for batch in keys.chunks(LOOKUP_BATCH) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new("SELECT f.object_key,v.s3_key,v.size_bytes,v.sha256,v.content_type FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON v.id=f.version_id WHERE v.state='live' AND v.verified_at IS NOT NULL AND f.object_key IN (");
            let mut separated = query.separated(",");
            for key in batch {
                separated.push_bind(key.as_bytes().to_vec());
            }
            separated.push_unseparated(")");
            for row in query.build().fetch_all(&self.pool).await? {
                let logical = String::from_utf8(row.try_get("object_key")?)?;
                let key = String::from_utf8(row.try_get("s3_key")?)?;
                if !key.starts_with("objects/") || Path::parse(&key).is_err() {
                    anyhow::bail!("invalid whole-file location in catalog");
                }
                let raw_digest: Vec<u8> = row.try_get("sha256")?;
                let sha256 = raw_digest
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid whole-file digest"))?;
                let raw_type: Option<Vec<u8>> = row.try_get("content_type")?;
                let content_type = raw_type.map(String::from_utf8).transpose()?;
                if content_type
                    .as_ref()
                    .is_some_and(|v| v.is_empty() || axum::http::HeaderValue::from_str(v).is_err())
                {
                    anyhow::bail!("invalid whole-file content type");
                }
                objects.insert(
                    logical,
                    WholeObject {
                        key,
                        size: row.try_get("size_bytes")?,
                        sha256,
                        content_type,
                    },
                );
            }
        }
        Ok(objects)
    }

    /// Resolve an immutable snapshot and pin all packs until the response ends.
    pub async fn archive(&self, object_key: &str) -> anyhow::Result<Option<ResolvedArchive>> {
        self.archive_for_response(object_key, true).await
    }

    /// HEAD only needs metadata and never reads the pack body.
    pub async fn archive_for_response(
        &self,
        object_key: &str,
        pin_packs: bool,
    ) -> anyhow::Result<Option<ResolvedArchive>> {
        if object_key.is_empty() || object_key.len() > 512 || object_key.contains('\0') {
            anyhow::bail!("invalid archive key");
        }
        let mut connection = self.pool.acquire().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *connection)
            .await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *connection)
            .await?;
        let mut tx = connection.begin().await?;
        // Do not transfer or allocate a corrupt oversized LONGBLOB.
        let row = sqlx::query("SELECT IF(OCTET_LENGTH(manifest)<=?,manifest,NULL) AS manifest,logical_bytes FROM ow_dedup_archives WHERE object_key=?")
                .bind(MAX_MANIFEST_BYTES as u64)
                .bind(object_key.as_bytes())
                .fetch_optional(&mut *tx)
                .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let blob: Option<Vec<u8>> = row.try_get("manifest")?;
        let blob = blob.ok_or_else(|| anyhow::anyhow!("stored manifest is too large"))?;
        let expected_logical: u64 = row.try_get("logical_bytes")?;
        let manifest_sha256: [u8; 32] = Sha256::digest(&blob).into();
        let manifest =
            tokio::task::spawn_blocking(move || decode_archive_manifest(&blob, MAX_MANIFEST_BYTES))
                .await??;
        let mut ids = HashSet::new();
        let mut occurrences = 0usize;
        let mut logical_bytes = 0u64;
        for file in &manifest.files {
            occurrences = occurrences
                .checked_add(file.content.chunks.len())
                .ok_or_else(|| anyhow::anyhow!("chunk count overflow"))?;
            if occurrences > MAX_CHUNK_OCCURRENCES {
                anyhow::bail!("archive exceeds maximum chunk count");
            }
            logical_bytes = logical_bytes
                .checked_add(file.content.plain_size)
                .ok_or_else(|| anyhow::anyhow!("archive length overflow"))?;
            ids.extend(file.content.chunks.iter().map(|chunk| chunk.id));
        }
        // Loader records the original ZIP payload of symbolic links in the
        // archive's logical byte count, even though TAR stores the target in
        // the link header rather than as an ordinary file body.
        for link in &manifest.symlinks {
            logical_bytes = logical_bytes
                .checked_add(link.target.len() as u64)
                .ok_or_else(|| anyhow::anyhow!("archive length overflow"))?;
        }
        if logical_bytes != expected_logical {
            anyhow::bail!("archive size disagrees with catalog");
        }
        // MySQL's primary key is the digest. Keep consecutive batches in key
        // order so a cold catalog does not repeatedly sweep the entire index
        // and evict pages between otherwise adjacent lookups.
        let mut ids: Vec<_> = ids.into_iter().collect();
        ids.sort_unstable_by_key(|a| a.0);
        let (chunks, pack_ids) = crate::shared::telemetry::operation(
            "Storage: resolve chunk locations",
            vec![
                KeyValue::new("ow.storage.archive.distinct_chunks", ids.len() as i64),
                KeyValue::new(
                    "ow.storage.archive.lookup_batch_size",
                    self.chunk_lookup_batch as i64,
                ),
            ],
            async {
        let mut chunks = HashMap::with_capacity(ids.len());
        let mut pack_ids = HashSet::<Vec<u8>>::new();
        for batch in ids.chunks(self.chunk_lookup_batch) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new("SELECT c.digest,c.plain_bytes,c.pack_offset,c.stored_bytes,p.id AS pack_id,p.s3_key,p.stored_bytes AS pack_bytes FROM ow_dedup_chunks c JOIN ow_dedup_packs p ON p.id=c.pack_id WHERE p.state='committed' AND c.digest IN (");
            let mut separated = query.separated(",");
            for id in batch {
                separated.push_bind(id.0.to_vec());
            }
            separated.push_unseparated(")");
            for row in query.build().fetch_all(&mut *tx).await? {
                let pack_id: Vec<u8> = row.try_get("pack_id")?;
                if pack_id.len() != 16 {
                    anyhow::bail!("invalid pack identifier");
                }
                pack_ids.insert(pack_id);
                let digest: Vec<u8> = row.try_get("digest")?;
                let id = ChunkId(
                    digest
                        .try_into()
                        .map_err(|_| anyhow::anyhow!("invalid chunk digest"))?,
                );
                let plain_size: u32 = row.try_get("plain_bytes")?;
                let offset: u64 = row.try_get("pack_offset")?;
                let stored_size: u32 = row.try_get("stored_bytes")?;
                let pack_size: u64 = row.try_get("pack_bytes")?;
                let raw_key: Vec<u8> = row.try_get("s3_key")?;
                let key = String::from_utf8(raw_key)?;
                if !key.starts_with("packs/")
                    || Path::parse(&key).is_err()
                    || stored_size == 0
                    || offset
                        .checked_add(u64::from(stored_size))
                        .is_none_or(|end| end > pack_size)
                {
                    anyhow::bail!("invalid pack location in catalog");
                }
                chunks.insert(
                    id,
                    StoredChunk {
                        plain_size,
                        location: ChunkLocation {
                            pack_key: key,
                            offset,
                            stored_size,
                        },
                    },
                );
            }
        }
        if chunks.len() != ids.len() {
            anyhow::bail!("archive references missing or unpublished chunks");
        }
        Ok::<_, anyhow::Error>((chunks, pack_ids))
            },
        )
        .await?;
        tx.commit().await?;
        drop(connection);
        if !pin_packs {
            return Ok(Some(ResolvedArchive {
                manifest,
                manifest_sha256,
                chunks,
                pack_guard: None,
            }));
        }
        let pack_guard = self.pin_packs(pack_ids.into_iter().collect()).await?;
        Ok(Some(ResolvedArchive {
            manifest,
            manifest_sha256,
            chunks,
            pack_guard: Some(pack_guard),
        }))
    }

    /// Validate and pin immutable packs while holding the same row locks used
    /// by garbage collection. An indexed plan uses this exact protocol too.
    pub(super) async fn pin_packs(
        &self,
        mut pack_ids: Vec<Vec<u8>>,
    ) -> anyhow::Result<PackReadPin> {
        // Lock in a fresh READ COMMITTED transaction: a pack retired between
        // snapshot resolution and lock acquisition must never be served.
        let mut pack_guard = self.pool.begin().await?;
        pack_ids.sort_unstable();
        pack_ids.dedup();
        for batch in pack_ids.chunks(self.chunk_lookup_batch) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new(
                "SELECT id FROM ow_dedup_packs WHERE state='committed' AND id IN (",
            );
            let mut separated = query.separated(",");
            for id in batch {
                separated.push_bind(id);
            }
            separated.push_unseparated(") ORDER BY id FOR SHARE");
            let rows = query.build().fetch_all(&mut *pack_guard).await?;
            if rows.len() != batch.len() {
                anyhow::bail!("archive pack changed during planning; retry");
            }
            // GC holds an exclusive lock on these same pack rows when it
            // installs an intent. Do not start a read after that intent.
            let mut query: QueryBuilder<MySql> =
                QueryBuilder::new("SELECT COUNT(*) FROM ow_dedup_pack_gc_tasks WHERE pack_id IN (");
            let mut values = query.separated(",");
            for id in batch {
                values.push_bind(id);
            }
            values.push_unseparated(")");
            let deleting: i64 = query
                .build_query_scalar()
                .fetch_one(&mut *pack_guard)
                .await?;
            if deleting != 0 {
                anyhow::bail!("archive pack has a pending deletion; retry");
            }
        }
        let reader_id = *uuid::Uuid::new_v4().as_bytes();
        for batch in pack_ids.chunks(self.chunk_lookup_batch) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new(
                "INSERT INTO ow_dedup_pack_read_pins (reader_id,pack_id,owner_id) ",
            );
            query.push_values(batch, |mut row, pack_id| {
                row.push_bind(reader_id.to_vec())
                    .push_bind(pack_id)
                    .push_bind(self.owner.id.to_vec());
            });
            query.build().execute(&mut *pack_guard).await?;
        }
        pack_guard.commit().await?;
        Ok(PackReadPin {
            pool: self.pool.clone(),
            reader_id,
            _owner: self.owner.clone(),
        })
    }
}
