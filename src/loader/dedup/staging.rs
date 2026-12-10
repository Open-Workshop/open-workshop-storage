//! Bounded per-job spool of independent Zstd frames. The spool is temporary;
//! authoritative metadata and committed packs belong in MySQL and S3.
use crate::loader::dedup::experimental::{ChunkId, ChunkSink};
use sqlx::{MySql, MySqlPool, QueryBuilder, Row};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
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
    budget: Option<Arc<StagingBudget>>,
    reserved: u64,
    pending: u64,
}

/// Shared by the archive and resource preparation lanes in one Loader.
pub struct StagingBudget {
    limit: u64,
    usage: Mutex<BudgetUsage>,
}

#[derive(Default)]
struct BudgetUsage {
    used: u64,
    pending: u64,
}

#[derive(Debug)]
pub struct StagingBudgetExhausted;

#[derive(Debug)]
pub struct DiskReserveReached;

impl std::fmt::Display for DiskReserveReached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "disk reserve reached")
    }
}
impl std::error::Error for DiskReserveReached {}

impl std::fmt::Display for StagingBudgetExhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "shared staging budget exhausted")
    }
}
impl std::error::Error for StagingBudgetExhausted {}

impl StagingBudget {
    pub fn new(limit: u64) -> io::Result<Self> {
        if limit == 0 {
            return Err(io::Error::other("shared staging budget is zero"));
        }
        Ok(Self {
            limit,
            usage: Mutex::new(BudgetUsage::default()),
        })
    }

    fn reserve(&self, path: &Path, minimum_free: u64, bytes: u64) -> io::Result<()> {
        let mut usage = self
            .usage
            .lock()
            .map_err(|_| io::Error::other("staging budget poisoned"))?;
        let next = usage
            .used
            .checked_add(bytes)
            .ok_or_else(|| io::Error::other(StagingBudgetExhausted))?;
        if next > self.limit {
            return Err(io::Error::other(StagingBudgetExhausted));
        }
        if fs2::available_space(path)?
            < minimum_free
                .saturating_add(usage.pending)
                .saturating_add(bytes)
        {
            return Err(io::Error::other(DiskReserveReached));
        }
        usage.used = next;
        usage.pending = usage
            .pending
            .checked_add(bytes)
            .ok_or_else(|| io::Error::other(StagingBudgetExhausted))?;
        Ok(())
    }

    fn finish_write(&self, bytes: u64) {
        if let Ok(mut usage) = self.usage.lock() {
            usage.pending = usage.pending.saturating_sub(bytes);
        }
    }

    fn release(&self, bytes: u64, pending: u64) {
        if let Ok(mut usage) = self.usage.lock() {
            usage.used = usage.used.saturating_sub(bytes);
            usage.pending = usage.pending.saturating_sub(pending);
        }
    }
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
            return Err(io::Error::other(DiskReserveReached));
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
            budget: None,
            reserved: 0,
            pending: 0,
        })
    }

    pub fn create_with_budget(
        directory: &Path,
        limit: u64,
        minimum_free: u64,
        budget: Arc<StagingBudget>,
    ) -> io::Result<Self> {
        let mut staging = Self::create_with_reserve(directory, limit, minimum_free)?;
        staging.budget = Some(budget);
        Ok(staging)
    }

    fn reserve_write(&mut self, length: u64) -> io::Result<()> {
        if let Some(budget) = &self.budget {
            budget.reserve(&self.path, self.minimum_free, length)?;
            self.reserved = self
                .reserved
                .checked_add(length)
                .ok_or_else(|| io::Error::other("staging reservation overflow"))?;
            self.pending = self
                .pending
                .checked_add(length)
                .ok_or_else(|| io::Error::other("staging reservation overflow"))?;
            Ok(())
        } else {
            self.check_reserve(length)
        }
    }

    fn finish_write(&mut self, length: u64) {
        if let Some(budget) = &self.budget {
            budget.finish_write(length);
            self.pending = self.pending.saturating_sub(length);
        }
    }

    pub fn chunks(&self) -> &HashMap<ChunkId, StagedChunk> {
        &self.chunks
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn check_reserve(&self, additional: u64) -> io::Result<()> {
        if fs2::available_space(&self.path)? < self.minimum_free.saturating_add(additional) {
            return Err(io::Error::other(DiskReserveReached));
        }
        Ok(())
    }

    /// Stage a single converted file with the same disk limits and cleanup
    /// guarantees as an archive spool. The returned descriptor is for reading;
    /// keep this Staging value alive until the upload has finished.
    pub fn write_whole_file(&mut self, data: &[u8]) -> io::Result<File> {
        if self.bytes != 0 || !self.chunks.is_empty() || data.is_empty() {
            return Err(io::Error::other("whole-file staging must be empty"));
        }
        let length = u64::try_from(data.len()).map_err(io::Error::other)?;
        if length > self.limit {
            return Err(io::Error::other("staging limit exceeded"));
        }
        self.reserve_write(length)?;
        let result = (|| {
            let file = self
                .file
                .as_mut()
                .ok_or_else(|| io::Error::other("staging file closed"))?;
            file.write_all(data)?;
            file.seek(SeekFrom::Start(0))?;
            file.try_clone()
        })();
        self.finish_write(length);
        let file = result?;
        self.bytes = length;
        Ok(file)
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
        self.reserve_write(frame.len() as u64)?;
        let result = (|| {
            let file = self.file.as_mut().expect("staging file is open");
            file.seek(SeekFrom::Start(self.bytes))?;
            file.write_all(frame)
        })();
        self.finish_write(frame.len() as u64);
        result?;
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
        let removed = std::fs::remove_file(&self.path);
        let gone = match removed {
            Ok(()) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => {
                tracing::error!(path=%self.path.display(), %error,
                    reserved_bytes=self.reserved, "staging cleanup failed; space remains charged");
                false
            }
        };
        if gone {
            if let Some(budget) = &self.budget {
                budget.release(self.reserved, self.pending);
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/loader/dedup_staging.rs"]
mod buffered_tests;
