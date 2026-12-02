//! Bounded per-job spool of independent Zstd frames. The spool is temporary;
//! authoritative metadata and committed packs belong in MySQL and S3.
use crate::dedup_experimental::{ChunkId, ChunkSink};
use sqlx::{MySql, MySqlPool, QueryBuilder, Row};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const LOOKUP_BATCH_CHUNKS: usize = 128;
const LOOKUP_BATCH_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Default)]
pub struct LookupMetrics {
    pub batches: u64,
    pub chunks: u64,
    pub existing_chunks: u64,
    pub existing_plain_bytes: u64,
    pub elapsed_ms: u64,
}

struct PendingChunk {
    id: ChunkId,
    plain_size: u32,
    data: Vec<u8>,
    level: i32,
}

/// Bounded batching keeps MySQL round trips low and avoids compressing blocks
/// that are already committed. This runs only inside `spawn_blocking`.
pub struct BufferedStaging {
    staging: Staging,
    pool: MySqlPool,
    runtime: tokio::runtime::Handle,
    pending: Vec<PendingChunk>,
    pending_sizes: HashMap<ChunkId, u32>,
    pending_bytes: usize,
    existing: HashMap<ChunkId, u32>,
    metrics: LookupMetrics,
}

impl BufferedStaging {
    pub fn new(staging: Staging, pool: MySqlPool, runtime: tokio::runtime::Handle) -> Self {
        Self {
            staging,
            pool,
            runtime,
            pending: Vec::new(),
            pending_sizes: HashMap::new(),
            pending_bytes: 0,
            existing: HashMap::new(),
            metrics: LookupMetrics::default(),
        }
    }

    pub fn into_parts(self) -> (Staging, LookupMetrics) {
        debug_assert!(self.pending.is_empty(), "buffer must be flushed first");
        (self.staging, self.metrics)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let started = Instant::now();
        let mut query: QueryBuilder<MySql> =
            QueryBuilder::new("SELECT digest,plain_bytes FROM ow_dedup_chunks WHERE digest IN (");
        let mut list = query.separated(",");
        for chunk in &self.pending {
            list.push_bind(chunk.id.0.to_vec());
        }
        list.push_unseparated(")");
        let rows = self
            .runtime
            .block_on(query.build().fetch_all(&self.pool))
            .map_err(io::Error::other)?;
        let mut found = HashMap::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.try_get("digest").map_err(io::Error::other)?;
            let id = ChunkId(
                bytes
                    .try_into()
                    .map_err(|_| io::Error::other("invalid stored digest"))?,
            );
            let size: u32 = row.try_get("plain_bytes").map_err(io::Error::other)?;
            found.insert(id, size);
        }
        self.metrics.batches = self.metrics.batches.saturating_add(1);
        self.metrics.chunks = self
            .metrics
            .chunks
            .saturating_add(self.pending.len() as u64);
        self.metrics.elapsed_ms = self
            .metrics
            .elapsed_ms
            .saturating_add(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX));
        for chunk in self.pending.drain(..) {
            if let Some(size) = found.get(&chunk.id) {
                if *size != chunk.plain_size {
                    return Err(io::Error::other("existing chunk size mismatch"));
                }
                self.metrics.existing_chunks = self.metrics.existing_chunks.saturating_add(1);
                self.metrics.existing_plain_bytes = self
                    .metrics
                    .existing_plain_bytes
                    .saturating_add(u64::from(chunk.plain_size));
                self.existing.insert(chunk.id, *size);
            } else {
                let frame = zstd::bulk::compress(&chunk.data, chunk.level)?;
                self.staging.put(chunk.id, chunk.plain_size, &frame)?;
            }
        }
        self.pending_sizes.clear();
        self.pending_bytes = 0;
        Ok(())
    }
}

impl ChunkSink for BufferedStaging {
    fn contains(&mut self, id: ChunkId) -> io::Result<bool> {
        Ok(self.existing.contains_key(&id)
            || self.pending_sizes.contains_key(&id)
            || self.staging.chunks.contains_key(&id))
    }

    fn put(&mut self, id: ChunkId, plain_size: u32, frame: &[u8]) -> io::Result<()> {
        self.staging.put(id, plain_size, frame)
    }

    fn prepare_chunk(
        &mut self,
        id: ChunkId,
        plain_size: u32,
        data: &[u8],
        level: i32,
    ) -> io::Result<()> {
        let known_size = self
            .existing
            .get(&id)
            .copied()
            .or_else(|| self.pending_sizes.get(&id).copied())
            .or_else(|| self.staging.chunks.get(&id).map(|c| c.plain_bytes));
        if let Some(size) = known_size {
            return if size == plain_size {
                Ok(())
            } else {
                Err(io::Error::other("duplicate chunk size mismatch"))
            };
        }
        if !self.pending.is_empty()
            && (self.pending.len() >= LOOKUP_BATCH_CHUNKS
                || self.pending_bytes.saturating_add(data.len()) > LOOKUP_BATCH_BYTES)
        {
            self.flush()?;
        }
        self.pending_sizes.insert(id, plain_size);
        self.pending_bytes = self.pending_bytes.saturating_add(data.len());
        self.pending.push(PendingChunk {
            id,
            plain_size,
            data: data.to_vec(),
            level,
        });
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        self.flush()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedChunk {
    pub offset: u64,
    pub stored_bytes: u32,
    pub plain_bytes: u32,
}

pub struct Staging {
    path: PathBuf,
    file: Option<File>,
    chunks: HashMap<ChunkId, StagedChunk>,
    bytes: u64,
    limit: u64,
    minimum_free: u64,
}

impl Staging {
    /// `directory` must be a dedicated Loader scratch directory, not the
    /// original storage tree. The generated filename is never user supplied.
    pub fn create(directory: &Path, limit: u64) -> io::Result<Self> {
        Self::create_with_reserve(directory, limit, 0)
    }

    pub fn create_with_reserve(
        directory: &Path,
        limit: u64,
        minimum_free: u64,
    ) -> io::Result<Self> {
        if limit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "staging limit is zero",
            ));
        }
        if fs2::available_space(directory)? <= minimum_free {
            return Err(io::Error::other("disk reserve reached"));
        }
        let path = directory.join(format!("ow-dedup-{}.spool", uuid::Uuid::new_v4()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self {
            path,
            file: Some(file),
            chunks: HashMap::new(),
            bytes: 0,
            limit,
            minimum_free,
        })
    }

    pub fn chunks(&self) -> &HashMap<ChunkId, StagedChunk> {
        &self.chunks
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn check_reserve(&self, additional: u64) -> io::Result<()> {
        if fs2::available_space(&self.path)? < self.minimum_free.saturating_add(additional) {
            return Err(io::Error::other("disk reserve reached"));
        }
        Ok(())
    }

    /// Reads one frame by validated in-memory location; frame buffers stay
    /// bounded by the maximum chunk size rather than the archive size.
    pub fn read_frame(&mut self, id: ChunkId) -> io::Result<Vec<u8>> {
        let chunk = self
            .chunks
            .get(&id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not staged"))?;
        let file = self.file.as_mut().expect("staging file is open");
        file.seek(SeekFrom::Start(chunk.offset))?;
        let mut frame = vec![0; chunk.stored_bytes as usize];
        file.read_exact(&mut frame)?;
        Ok(frame)
    }
}

impl ChunkSink for Staging {
    fn contains(&mut self, id: ChunkId) -> io::Result<bool> {
        Ok(self.chunks.contains_key(&id))
    }

    fn put(&mut self, id: ChunkId, plain_bytes: u32, frame: &[u8]) -> io::Result<()> {
        if self.chunks.contains_key(&id) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "chunk already staged",
            ));
        }
        let stored_bytes = u32::try_from(frame.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
        let end = self
            .bytes
            .checked_add(stored_bytes as u64)
            .ok_or_else(|| io::Error::other("staging size overflow"))?;
        if stored_bytes == 0 || plain_bytes == 0 || end > self.limit {
            return Err(io::Error::other("staging limit exceeded or empty chunk"));
        }
        self.check_reserve(frame.len() as u64)?;
        let file = self.file.as_mut().expect("staging file is open");
        file.seek(SeekFrom::Start(self.bytes))?;
        file.write_all(frame)?;
        self.chunks.insert(
            id,
            StagedChunk {
                offset: self.bytes,
                stored_bytes,
                plain_bytes,
            },
        );
        self.bytes = end;
        Ok(())
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod buffered_tests {
    use super::*;
    use crate::dedup_experimental::{prepare_file, ChunkParams};
    use crate::dedup_queue::Queue;
    use sha2::{Digest, Sha256};

    #[tokio::test]
    async fn batch_lookup_skips_existing_compression_and_keeps_new_data() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
            return Ok(());
        };
        let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
        assert!(name.ends_with("_test"), "dedicated test database required");
        let _queue = Queue::open(&url, &name).await?;
        let pool = MySqlPool::connect(&url).await?;
        let token = uuid::Uuid::new_v4().to_string();
        let known = format!("existing-content-{token}").into_bytes();
        let fresh = format!("new-content-{token}-0").into_bytes();
        let digest: [u8; 32] = Sha256::digest(&known).into();
        let pack = *uuid::Uuid::new_v4().as_bytes();
        sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'committed',1,1,?)")
            .bind(pack.to_vec()).bind(format!("test/{token}").into_bytes()).bind(vec![0u8; 32])
            .execute(&pool).await?;
        sqlx::query("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) VALUES (?,?,?,0,1,1)")
            .bind(digest.to_vec()).bind(known.len() as u32).bind(pack.to_vec())
            .execute(&pool).await?;
        let root = std::env::temp_dir().join(format!("ow-buffered-{token}"));
        std::fs::create_dir(&root)?;
        let staging = Staging::create(&root, 1024 * 1024)?;
        let runtime = tokio::runtime::Handle::current();
        let lookup_pool = pool.clone();
        let expected_known = known.clone();
        let result = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let mut sink = BufferedStaging::new(staging, lookup_pool, runtime);
            let params = ChunkParams {
                min: 32768,
                average: 131072,
                max: 524288,
            };
            let a = prepare_file("first".into(), known.as_slice(), params, 1, &mut sink)?;
            let b = prepare_file("same".into(), known.as_slice(), params, 1, &mut sink)?;
            let c = prepare_file("fresh".into(), fresh.as_slice(), params, 1, &mut sink)?;
            // Cross the batch boundary and ask for the known chunk again after
            // the first lookup has completed.
            for index in 1..130 {
                let value = format!("new-content-{token}-{index}");
                prepare_file(
                    format!("fresh-{index}"),
                    value.as_bytes(),
                    params,
                    1,
                    &mut sink,
                )?;
            }
            prepare_file(
                "same-after-flush".into(),
                known.as_slice(),
                params,
                1,
                &mut sink,
            )?;
            sink.finish()?;
            let (mut staged, metrics) = sink.into_parts();
            assert_eq!(a.chunks, b.chunks);
            assert!(!staged.chunks().contains_key(&a.chunks[0].id));
            assert_eq!(staged.chunks().len(), 130);
            assert_eq!(
                zstd::bulk::decompress(&staged.read_frame(c.chunks[0].id)?, fresh.len())?,
                fresh
            );
            Ok(metrics)
        })
        .await??;
        assert_eq!(result.batches, 2);
        assert_eq!(result.chunks, 131);
        assert_eq!(result.existing_chunks, 1);
        assert_eq!(result.existing_plain_bytes, expected_known.len() as u64);
        sqlx::query("DELETE FROM ow_dedup_chunks WHERE digest=?")
            .bind(digest.to_vec())
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
            .bind(pack.to_vec())
            .execute(&pool)
            .await?;
        std::fs::remove_dir(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn lookup_failure_is_reported_as_database_failure() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
            return Ok(());
        };
        let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
        assert!(name.ends_with("_test"), "dedicated test database required");
        let pool = MySqlPool::connect(&url).await?;
        pool.close().await;
        let root = std::env::temp_dir().join(format!("ow-buffered-error-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root)?;
        let staging = Staging::create(&root, 1024 * 1024)?;
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let mut sink = BufferedStaging::new(staging, pool, runtime);
            let params = ChunkParams {
                min: 32768,
                average: 131072,
                max: 524288,
            };
            prepare_file("file".into(), b"contents".as_slice(), params, 1, &mut sink)?;
            let error = anyhow::Error::from(crate::dedup_archive::ArchiveError::Prepare(
                crate::dedup_experimental::PrepareError::Io(
                    sink.finish().expect_err("closed pool must fail"),
                ),
            ));
            assert!(
                crate::dedup_service::is_backend_failure(&error),
                "{error:#}"
            );
            Ok(())
        })
        .await??;
        std::fs::remove_dir(root)?;
        Ok(())
    }
}
