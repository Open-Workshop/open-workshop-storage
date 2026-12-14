//! Catalog reads for deduplicated archives and whole-file objects.

use std::collections::{HashMap, HashSet};

use object_store::path::Path;
use sqlx::{mysql::MySqlPoolOptions, Acquire, MySql, MySqlPool, QueryBuilder, Row};

use crate::distributor::dedup::plan::StoredChunk;
use crate::shared::dedup_format::{
    decode_archive_manifest, ArchiveManifest, ChunkId, ChunkLocation, ChunkRef,
};

pub(super) const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
const LOOKUP_BATCH: usize = 300;
pub const MAX_CHUNK_LOOKUP_BATCH: usize = 10_000;
pub(super) const MAX_CHUNK_OCCURRENCES: usize = 1_000_000;

pub struct Catalog {
    pool: MySqlPool,
    chunk_lookup_batch: usize,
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
    pub chunks: HashMap<ChunkId, StoredChunk>,
}

impl Catalog {
    pub(super) fn pool(&self) -> &MySqlPool {
        &self.pool
    }
    /// Resolve only the requested window of manifest chunks. Callers must
    /// hold a valid manifest reader lease for the entire lookup and use.
    pub async fn chunks_for_window(
        &self,
        requested: &[ChunkRef],
    ) -> anyhow::Result<HashMap<ChunkId, StoredChunk>> {
        let mut ids: Vec<_> = requested
            .iter()
            .map(|chunk| chunk.id)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        ids.sort_unstable_by_key(|id| id.0);
        let mut found = HashMap::with_capacity(ids.len());
        for batch in ids.chunks(self.chunk_lookup_batch) {
            let mut query: QueryBuilder<MySql> = QueryBuilder::new(
                "SELECT c.digest,c.plain_bytes,c.pack_offset,c.stored_bytes,p.s3_key,p.stored_bytes AS pack_bytes \
                 FROM ow_dedup_chunks c JOIN ow_dedup_packs p ON p.id=c.pack_id \
                 WHERE p.state='committed' AND c.reference_count>0 AND c.digest IN (",
            );
            let mut list = query.separated(",");
            for id in batch {
                list.push_bind(id.0.to_vec());
            }
            list.push_unseparated(")");
            for row in query.build().fetch_all(&self.pool).await? {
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
                let key = String::from_utf8(row.try_get("s3_key")?)?;
                if !key.starts_with("packs/")
                    || Path::parse(&key).is_err()
                    || stored_size == 0
                    || offset
                        .checked_add(u64::from(stored_size))
                        .is_none_or(|end| end > pack_size)
                {
                    anyhow::bail!("invalid pack location in catalog");
                }
                found.insert(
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
        if found.len() != ids.len()
            || requested.iter().any(|chunk| {
                found
                    .get(&chunk.id)
                    .is_none_or(|entry| entry.plain_size != chunk.plain_size)
            })
        {
            anyhow::bail!("archive references missing or mismatched chunks");
        }
        Ok(found)
    }

    /// A reader must never initialize or bind a database. Refuse mismatched
    /// buckets and prefixes instead of serving data from the wrong store.
    pub async fn connect(
        url: &str,
        database: &str,
        endpoint: &str,
        bucket_and_prefix: &str,
        region: &str,
        chunk_lookup_batch: usize,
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
        Ok(Self {
            pool,
            chunk_lookup_batch,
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

    /// Resolve an immutable snapshot of the requested archive metadata.
    pub async fn archive(&self, object_key: &str) -> anyhow::Result<Option<ResolvedArchive>> {
        self.archive_for_response(object_key).await
    }

    /// Resolve all locations for offline migration; HTTP uses bounded windows.
    pub async fn archive_for_response(
        &self,
        object_key: &str,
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
        let mut ids: Vec<_> = ids.into_iter().collect();
        ids.sort_unstable_by_key(|id| id.0);
        let mut chunks = HashMap::with_capacity(ids.len());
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
        tx.commit().await?;
        drop(connection);
        Ok(Some(ResolvedArchive { manifest, chunks }))
    }
}
