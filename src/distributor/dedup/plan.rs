//! Build an ordered, bounded plan for a tar.zst response from a manifest.
//!
//! The plan holds metadata frames and locations, never the compressed archive
//! body. Object-store reads happen later and therefore respect backpressure.

use std::collections::HashMap;
use std::io;

use bytes::Bytes;

use crate::distributor::dedup::tar_frames;
use crate::shared::dedup_format::{ArchiveManifest, ChunkId, ChunkLocation, RangeError};

const DEFAULT_DIRECTORY_TIME: [u16; 6] = [1980, 1, 1, 0, 0, 0];

#[derive(Clone, Debug)]
pub struct StoredChunk {
    pub plain_size: u32,
    pub location: ChunkLocation,
}

#[derive(Clone, Debug)]
pub enum Segment {
    Inline(Bytes),
    Range {
        key: String,
        start: u64,
        length: u64,
    },
}

#[derive(Clone, Debug)]
pub struct ArchivePlan {
    pub segments: Vec<Segment>,
    pub compressed_bytes: u64,
    pub unpacked_bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error("invalid archive manifest: {0}")]
    Manifest(#[from] crate::shared::dedup_format::ManifestCodecError),
    #[error("unsupported archive chunk compression")]
    UnsupportedCompression,
    #[error("missing chunk or mismatched chunk size")]
    MissingChunk,
    #[error("invalid physical chunk location: {0}")]
    InvalidRange(#[from] crate::shared::dedup_format::RangeError),
    #[error("unable to build archive metadata: {0}")]
    Metadata(#[from] io::Error),
    #[error("archive plan exceeds its memory budget")]
    MemoryLimit,
    #[error("invalid or unsatisfiable response byte range")]
    InvalidSlice,
    #[error("archive size overflow")]
    Overflow,
}

struct Builder {
    segments: Vec<Segment>,
    inline_bytes: usize,
    metadata_budget: usize,
    compressed_bytes: u64,
}

impl Builder {
    fn push(&mut self, segment: Segment) -> Result<(), PlanError> {
        let len = match &segment {
            Segment::Inline(data) => {
                self.inline_bytes = self
                    .inline_bytes
                    .checked_add(data.len())
                    .ok_or(PlanError::Overflow)?;
                data.len() as u64
            }
            Segment::Range { key, length, .. } => {
                self.inline_bytes = self
                    .inline_bytes
                    .checked_add(key.len())
                    .ok_or(PlanError::Overflow)?;
                *length
            }
        };
        let plan_bytes = self
            .segments
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(std::mem::size_of::<Segment>()))
            .and_then(|n| n.checked_add(self.inline_bytes))
            .ok_or(PlanError::Overflow)?;
        if plan_bytes > self.metadata_budget {
            return Err(PlanError::MemoryLimit);
        }
        self.compressed_bytes = self
            .compressed_bytes
            .checked_add(len)
            .ok_or(PlanError::Overflow)?;
        self.segments.push(segment);
        Ok(())
    }
}

/// The caller resolves chunk identities against a consistent catalog snapshot.
/// `max_range_bytes` bounds every individual S3 read; `metadata_budget` limits
/// the resulting plan independently of the size of the archive itself.
pub fn build(
    manifest: &ArchiveManifest,
    chunks: &HashMap<ChunkId, StoredChunk>,
    max_range_bytes: u64,
    metadata_budget: usize,
) -> Result<ArchivePlan, PlanError> {
    manifest.validate()?;
    let known_level = manifest
        .compression
        .strip_prefix("zstd-")
        .and_then(|v| v.parse::<u8>().ok())
        .is_some_and(|level| (1..=22).contains(&level));
    if manifest.compression != "zstd-independent-frames" && !known_level {
        return Err(PlanError::UnsupportedCompression);
    }
    if max_range_bytes == 0 {
        return Err(crate::shared::dedup_format::RangeError::InvalidLimit.into());
    }
    let mut builder = Builder {
        segments: Vec::new(),
        inline_bytes: 0,
        metadata_budget,
        compressed_bytes: 0,
    };
    let directory_metadata: HashMap<_, _> = manifest
        .directory_metadata
        .iter()
        .map(|d| (d.path.as_str(), d))
        .collect();
    for directory in &manifest.directories {
        let info = directory_metadata.get(directory.as_str());
        let (mode, time) = info.map_or((0o755, DEFAULT_DIRECTORY_TIME), |v| {
            (v.unix_mode, v.zip_datetime)
        });
        builder.push(Segment::Inline(tar_frames::directory(
            directory, mode, time,
        )?))?;
    }
    let mut unpacked_bytes = 0u64;
    for file in &manifest.files {
        builder.push(Segment::Inline(tar_frames::file(
            &file.content.path,
            file.content.plain_size,
            file.unix_mode,
            file.zip_datetime,
        )?))?;
        unpacked_bytes = unpacked_bytes
            .checked_add(file.content.plain_size)
            .ok_or(PlanError::Overflow)?;
        let mut pending: Option<(String, u64, u64)> = None;
        for chunk in &file.content.chunks {
            let stored = chunks.get(&chunk.id).ok_or(PlanError::MissingChunk)?;
            if stored.plain_size != chunk.plain_size {
                return Err(PlanError::MissingChunk);
            }
            let location = &stored.location;
            let size = u64::from(location.stored_size);
            if location.pack_key.is_empty() || size == 0 || size > max_range_bytes {
                return Err(RangeError::InvalidLocation.into());
            }
            location
                .offset
                .checked_add(size)
                .ok_or(RangeError::Overflow)?;
            let can_merge = pending.as_ref().is_some_and(|(key, start, length)| {
                key == &location.pack_key
                    && start.checked_add(*length) == Some(location.offset)
                    && length
                        .checked_add(size)
                        .is_some_and(|v| v <= max_range_bytes)
            });
            if can_merge {
                if let Some((_, _, length)) = &mut pending {
                    *length += size;
                }
            } else {
                if let Some((key, start, length)) = pending.take() {
                    builder.push(Segment::Range { key, start, length })?;
                }
                pending = Some((location.pack_key.clone(), location.offset, size));
            }
        }
        if let Some((key, start, length)) = pending {
            builder.push(Segment::Range { key, start, length })?;
        }
        if let Some(padding) = tar_frames::file_padding(file.content.plain_size)? {
            builder.push(Segment::Inline(padding))?;
        }
    }
    for link in &manifest.symlinks {
        builder.push(Segment::Inline(tar_frames::symlink(
            &link.path,
            &link.target,
            link.unix_mode,
            link.zip_datetime,
        )?))?;
    }
    builder.push(Segment::Inline(tar_frames::end_of_archive()?))?;
    Ok(ArchivePlan {
        segments: builder.segments,
        compressed_bytes: builder.compressed_bytes,
        unpacked_bytes,
    })
}

impl ArchivePlan {
    /// Keep a byte range of the generated compressed response. Byte offsets
    /// refer to the stable tar.zst representation, not uncompressed TAR data.
    pub fn slice(&self, start: u64, end: u64) -> Result<Self, PlanError> {
        if start >= end || end > self.compressed_bytes {
            return Err(PlanError::InvalidSlice);
        }
        let mut segments = Vec::new();
        let mut offset = 0u64;
        for segment in &self.segments {
            let length = match segment {
                Segment::Inline(bytes) => bytes.len() as u64,
                Segment::Range { length, .. } => *length,
            };
            let next = offset.checked_add(length).ok_or(PlanError::Overflow)?;
            let begin = start.max(offset);
            let finish = end.min(next);
            if begin < finish {
                let from = begin - offset;
                let to = finish - offset;
                let selected = match segment {
                    Segment::Inline(bytes) => {
                        Segment::Inline(bytes.slice(from as usize..to as usize))
                    }
                    Segment::Range {
                        key,
                        start: original,
                        ..
                    } => Segment::Range {
                        key: key.clone(),
                        start: original.checked_add(from).ok_or(PlanError::Overflow)?,
                        length: to - from,
                    },
                };
                segments.push(selected);
            }
            offset = next;
            if offset >= end {
                break;
            }
        }
        Ok(Self {
            segments,
            compressed_bytes: end - start,
            unpacked_bytes: self.unpacked_bytes,
        })
    }
}
