//! Bounded per-job spool of independent Zstd frames. The spool is temporary;
//! authoritative metadata and committed packs belong in MySQL and S3.
use crate::dedup_experimental::{ChunkId, ChunkSink};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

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
