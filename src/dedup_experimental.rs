//! Experimental per-file chunk preparation for the storage loader.
//!
//! This module is not wired into production storage. Chunk boundaries and the
//! on-disk/database representation remain subject to corpus measurements.

use std::io::{self, Read};

use fastcdc::v2020::{self, StreamCDC};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// FastCDC parameters are explicit so different candidates can be compared.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChunkParams {
    pub min: usize,
    pub average: usize,
    pub max: usize,
}

impl ChunkParams {
    pub fn validate(self) -> Result<(), PrepareError> {
        let in_range = (v2020::MINIMUM_MIN..=v2020::MINIMUM_MAX).contains(&self.min)
            && (v2020::AVERAGE_MIN..=v2020::AVERAGE_MAX).contains(&self.average)
            && (v2020::MAXIMUM_MIN..=v2020::MAXIMUM_MAX).contains(&self.max);
        if !in_range
            || self.min > self.average
            || self.average > self.max
            || [self.min, self.average, self.max]
                .iter()
                .any(|value| value % 2 != 0)
        {
            return Err(PrepareError::InvalidChunkParams);
        }
        Ok(())
    }
}

/// The digest is of the uncompressed block, independent of its filename.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct ChunkId(pub [u8; 32]);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ChunkRef {
    pub id: ChunkId,
    pub plain_size: u32,
}

/// A provisional data model, not a committed database or wire format.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileManifest {
    pub path: String,
    pub plain_size: u64,
    pub chunks: Vec<ChunkRef>,
}

impl FileManifest {
    pub fn validate(&self) -> Result<(), PrepareError> {
        validate_path(&self.path)?;
        let mut size = 0u64;
        for chunk in &self.chunks {
            if chunk.plain_size == 0 {
                return Err(PrepareError::InvalidManifest);
            }
            size = size
                .checked_add(u64::from(chunk.plain_size))
                .ok_or(PrepareError::InvalidManifest)?;
        }
        if size != self.plain_size {
            return Err(PrepareError::InvalidManifest);
        }
        Ok(())
    }
}

/// Only the storage adapter knows whether a block is already present. Callers
/// must serialize mutations and make writes durable before publishing a
/// manifest; this prototype does not implement transactions or garbage collection.
pub trait ChunkSink {
    fn contains(&mut self, id: ChunkId) -> io::Result<bool>;
    fn put(&mut self, id: ChunkId, plain_size: u32, frame: &[u8]) -> io::Result<()>;
}

#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    #[error("invalid FastCDC chunk size parameters")]
    InvalidChunkParams,
    #[error("invalid archive member path")]
    InvalidPath,
    #[error("invalid file manifest")]
    InvalidManifest,
    #[error("input, compression, or chunk store failed: {0}")]
    Io(#[from] io::Error),
    #[error("chunker failed: {0}")]
    Chunker(#[from] v2020::Error),
}

/// Prepare one file with bounded chunk buffers. File path is deliberately
/// separate from chunk contents. Each call resets the chunking state.
pub fn prepare_file<R: Read, S: ChunkSink>(
    path: String,
    source: R,
    params: ChunkParams,
    compression_level: i32,
    sink: &mut S,
) -> Result<FileManifest, PrepareError> {
    params.validate()?;
    validate_path(&path)?;

    let mut manifest = FileManifest {
        path,
        plain_size: 0,
        chunks: Vec::new(),
    };
    let chunker = StreamCDC::new(source, params.min, params.average, params.max);
    for chunk in chunker {
        let chunk = chunk?;
        let plain_size =
            u32::try_from(chunk.data.len()).map_err(|_| PrepareError::InvalidManifest)?;
        if plain_size == 0 {
            return Err(PrepareError::InvalidManifest);
        }
        let id = ChunkId(Sha256::digest(&chunk.data).into());
        if !sink.contains(id)? {
            // bulk::compress returns a complete, independent Zstandard frame.
            let frame = zstd::bulk::compress(&chunk.data, compression_level)?;
            sink.put(id, plain_size, &frame)?;
        }
        manifest.plain_size = manifest
            .plain_size
            .checked_add(u64::from(plain_size))
            .ok_or(PrepareError::InvalidManifest)?;
        manifest.chunks.push(ChunkRef { id, plain_size });
    }
    manifest.validate()?;
    Ok(manifest)
}

fn validate_path(path: &str) -> Result<(), PrepareError> {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || path
            .split('/')
            .next()
            .is_some_and(|part| part.contains(':'))
    {
        return Err(PrepareError::InvalidPath);
    }
    Ok(())
}

/// Physical position of a complete compressed frame inside an immutable pack.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChunkLocation {
    pub pack_key: String,
    pub offset: u64,
    pub stored_size: u32,
}

/// A range that preserves the order of frames in the requested manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PackedRange {
    pub pack_key: String,
    pub offset: u64,
    pub stored_size: u64,
}

/// Combine adjacent frames from the same pack without reordering them. Ranges
/// must be fetched in order; the returned byte stream consists of complete
/// Zstandard frames. The cap bounds read-ahead memory when a caller buffers a
/// complete range. This is a planning primitive, not yet a live S3 client.
pub fn plan_packed_ranges(
    chunks: &[ChunkLocation],
    max_range_bytes: u64,
) -> Result<Vec<PackedRange>, RangeError> {
    if max_range_bytes == 0 {
        return Err(RangeError::InvalidLimit);
    }
    let mut planned: Vec<PackedRange> = Vec::new();
    for chunk in chunks {
        let size = u64::from(chunk.stored_size);
        if chunk.pack_key.is_empty() || size == 0 || size > max_range_bytes {
            return Err(RangeError::InvalidLocation);
        }
        let _end = chunk.offset.checked_add(size).ok_or(RangeError::Overflow)?;
        if let Some(previous) = planned.last_mut() {
            let previous_end = previous
                .offset
                .checked_add(previous.stored_size)
                .ok_or(RangeError::Overflow)?;
            let combined_size = previous
                .stored_size
                .checked_add(size)
                .ok_or(RangeError::Overflow)?;
            if previous.pack_key == chunk.pack_key
                && previous_end == chunk.offset
                && combined_size <= max_range_bytes
            {
                previous.stored_size = combined_size;
                continue;
            }
        }
        planned.push(PackedRange {
            pack_key: chunk.pack_key.clone(),
            offset: chunk.offset,
            stored_size: size,
        });
    }
    Ok(planned)
}

#[derive(Debug, thiserror::Error)]
pub enum RangeError {
    #[error("range limit must be greater than zero")]
    InvalidLimit,
    #[error("invalid chunk location or chunk larger than the range limit")]
    InvalidLocation,
    #[error("chunk range offset or length overflow")]
    Overflow,
}
