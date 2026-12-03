//! Versioned per-file chunk preparation and archive metadata for the Loader.
//! Existing manifests and independent compressed frames remain readable when
//! the chunker parameters are tuned for new writes.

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
pub struct ChunkId(#[serde(with = "serde_bytes")] pub [u8; 32]);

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

    /// Implementations may buffer raw data and batch an existence lookup.
    fn prepare_chunk(
        &mut self,
        id: ChunkId,
        plain_size: u32,
        data: &[u8],
        level: i32,
    ) -> io::Result<()> {
        if !self.contains(id)? {
            let frame = zstd::bulk::compress(data, level)?;
            self.put(id, plain_size, &frame)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        Ok(())
    }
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
        sink.prepare_chunk(id, plain_size, &chunk.data, compression_level)?;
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

/// Versioned archive metadata stored in the database. Readers must retain
/// compatibility with earlier manifest versions already present in storage.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveManifest {
    pub version: u32,
    pub chunker: String,
    pub parameters: [u32; 3],
    pub compression: String,
    /// Requested level for new chunks; reused chunks may have other levels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_chunks_compression_level: Option<u8>,
    pub files: Vec<ArchiveFile>,
    pub directories: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directory_metadata: Vec<ArchiveDirectoryMetadata>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symlinks: Vec<ArchiveSymlink>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveSymlink {
    pub path: String,
    #[serde(with = "serde_bytes")]
    pub target: Vec<u8>,
    pub unix_mode: u32,
    pub zip_datetime: [u16; 6],
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveDirectoryMetadata {
    pub path: String,
    pub unix_mode: u32,
    pub zip_datetime: [u16; 6],
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveFile {
    #[serde(flatten)]
    pub content: FileManifest,
    pub unix_mode: u32,
    pub zip_datetime: [u16; 6],
    /// Captured while reading the source, without a second pass over its data.
    /// Old manifests do not contain this information.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_metrics: Option<SourceFileMetrics>,
}

/// Lossless source facts, useful for integrity checks and later analysis.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceFileMetrics {
    #[serde(with = "serde_bytes")]
    pub sha256: [u8; 32],
    pub zip_compressed_bytes: u64,
    pub zip_crc32: u32,
    pub zip_method: u16,
    /// Optional bottom-k sketch of hashed 32-byte text shingles. The algorithm
    /// is versioned; this is a similarity hint, never a content identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_sketch: Option<TextSketch>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TextSketch {
    pub version: u8,
    pub windows: u64,
    /// Sorted little-endian 64-bit hashes, at most 16 (128 bytes).
    #[serde(with = "serde_bytes")]
    pub hashes: Vec<u8>,
}

impl ArchiveManifest {
    pub fn validate(&self) -> Result<(), ManifestCodecError> {
        if !matches!(self.version, 1..=3)
            || (self.version == 1 && !self.symlinks.is_empty())
            || self.chunker.is_empty()
            || self.compression.is_empty()
            || self
                .new_chunks_compression_level
                .is_some_and(|level| !(1..=22).contains(&level))
        {
            return Err(ManifestCodecError::InvalidManifest);
        }
        ChunkParams {
            min: self.parameters[0] as usize,
            average: self.parameters[1] as usize,
            max: self.parameters[2] as usize,
        }
        .validate()?;
        let mut names = std::collections::HashSet::new();
        let mut directories = std::collections::HashSet::new();
        for directory in &self.directories {
            validate_path(directory)?;
            if !names.insert(directory.as_str()) {
                return Err(ManifestCodecError::InvalidManifest);
            }
            directories.insert(directory.as_str());
        }
        for file in &self.files {
            file.content.validate()?;
            if (self.version >= 3) != file.source_metrics.is_some() {
                return Err(ManifestCodecError::InvalidManifest);
            }
            if let Some(sketch) = file
                .source_metrics
                .as_ref()
                .and_then(|v| v.text_sketch.as_ref())
            {
                if sketch.version != 1
                    || sketch.hashes.is_empty()
                    || sketch.hashes.len() > 128
                    || sketch.hashes.len() % 8 != 0
                    || sketch.windows < (sketch.hashes.len() / 8) as u64
                    || sketch.windows != file.content.plain_size.saturating_sub(31)
                {
                    return Err(ManifestCodecError::InvalidManifest);
                }
                let values: Vec<u64> = sketch
                    .hashes
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|part| u64::from_le_bytes(*part))
                    .collect();
                if !values.windows(2).all(|pair| pair[0] < pair[1]) {
                    return Err(ManifestCodecError::InvalidManifest);
                }
            }
            if !names.insert(file.content.path.as_str()) {
                return Err(ManifestCodecError::InvalidManifest);
            }
        }
        for link in &self.symlinks {
            validate_path(&link.path)?;
            if link.target.is_empty()
                || link.target.len() > 4096
                || link.target.contains(&0)
                || !names.insert(link.path.as_str())
            {
                return Err(ManifestCodecError::InvalidManifest);
            }
        }
        let mut directory_names = std::collections::HashSet::new();
        for directory in &self.directory_metadata {
            if !directories.contains(directory.path.as_str())
                || !directory_names.insert(&directory.path)
            {
                return Err(ManifestCodecError::InvalidManifest);
            }
        }
        Ok(())
    }
}

const MANIFEST_MAGIC: &[u8; 4] = b"OWM1";

#[derive(Debug, thiserror::Error)]
pub enum ManifestCodecError {
    #[error("invalid or unsupported archive manifest")]
    InvalidManifest,
    #[error("manifest exceeds allowed unpacked size")]
    TooLarge,
    #[error("invalid unpacked size limit")]
    InvalidLimit,
    #[error("manifest input is not a supported compact format")]
    InvalidFormat,
    #[error("manifest validation failed: {0}")]
    Prepare(#[from] PrepareError),
    #[error("manifest compression failed: {0}")]
    Io(#[from] io::Error),
    #[error("manifest serialization failed: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("manifest deserialization failed: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
}

/// Serialize named MessagePack, then compress metadata independently at Zstd
/// level 1. The result is an opaque database value with a format marker.
pub fn encode_archive_manifest(
    manifest: &ArchiveManifest,
    max_unpacked_size: usize,
) -> Result<Vec<u8>, ManifestCodecError> {
    if max_unpacked_size == 0 {
        return Err(ManifestCodecError::InvalidLimit);
    }
    manifest.validate()?;
    let packed = rmp_serde::to_vec_named(manifest)?;
    if packed.len() > max_unpacked_size {
        return Err(ManifestCodecError::TooLarge);
    }
    let mut result = MANIFEST_MAGIC.to_vec();
    result.extend_from_slice(&zstd::bulk::compress(&packed, 1)?);
    Ok(result)
}

/// Decompress metadata with an explicit output bound before parsing. A caller
/// must also apply production limits to counts and database value sizes.
pub fn decode_archive_manifest(
    value: &[u8],
    max_unpacked_size: usize,
) -> Result<ArchiveManifest, ManifestCodecError> {
    if max_unpacked_size == 0 {
        return Err(ManifestCodecError::InvalidLimit);
    }
    let limit = u64::try_from(max_unpacked_size)
        .ok()
        .and_then(|n| n.checked_add(1))
        .ok_or(ManifestCodecError::InvalidLimit)?;
    let frame = value
        .strip_prefix(MANIFEST_MAGIC)
        .ok_or(ManifestCodecError::InvalidFormat)?;
    let decoder = zstd::stream::read::Decoder::new(frame)?;
    let mut bytes = Vec::new();
    decoder.take(limit).read_to_end(&mut bytes)?;
    if bytes.len() > max_unpacked_size {
        return Err(ManifestCodecError::TooLarge);
    }
    let manifest: ArchiveManifest = rmp_serde::from_slice(&bytes)?;
    manifest.validate()?;
    Ok(manifest)
}
