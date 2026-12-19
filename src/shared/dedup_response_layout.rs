//! Sparse positions in the logical tar.zst stream, without physical pack locations.
//!
//! This module builds and traverses metadata only. It does not publish an
//! archive or authorize a read; callers must retain the manifest separately.

use std::{collections::HashMap, sync::Arc};

use anyhow::{anyhow, ensure, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::dedup_tar_frames as tar_frames;
use crate::shared::dedup_format::{ArchiveManifest, ChunkId, ChunkRef};

const DEFAULT_DIRECTORY_TIME: [u16; 6] = [1980, 1, 1, 0, 0, 0];
/// Bump when metadata-frame generation changes, even if Zstd is unchanged.
pub const FORMAT_REVISION: u32 = 1;

pub fn zstd_version() -> u32 {
    zstd::zstd_safe::version_number()
}

/// A position before the next logical stream element. This deliberately does
/// not contain a pack key or offset, which are resolved only when needed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Cursor {
    Directory(usize),
    FileHeader(usize),
    FileChunk(usize, usize),
    FilePadding(usize),
    Symlink(usize),
    End,
    Done,
}

pub enum Element<'a> {
    Inline(Bytes),
    Chunk(&'a ChunkRef),
}

pub struct DirectoryIndex {
    positions: HashMap<String, usize>,
}

impl DirectoryIndex {
    pub fn new(manifest: &ArchiveManifest) -> Self {
        Self {
            positions: manifest
                .directory_metadata
                .iter()
                .enumerate()
                .map(|(i, d)| (d.path.clone(), i))
                .collect(),
        }
    }
}

pub struct Sequence<'a> {
    manifest: &'a ArchiveManifest,
    directories: Arc<DirectoryIndex>,
    cursor: Cursor,
}

impl<'a> Sequence<'a> {
    pub fn new(manifest: &'a ArchiveManifest, cursor: Cursor) -> Self {
        Self::with_index(manifest, cursor, Arc::new(DirectoryIndex::new(manifest)))
    }

    pub fn with_index(
        manifest: &'a ArchiveManifest,
        cursor: Cursor,
        directories: Arc<DirectoryIndex>,
    ) -> Self {
        Self {
            manifest,
            directories,
            cursor,
        }
    }

    pub fn cursor(&self) -> Cursor {
        self.cursor
    }

    pub fn next_element(&mut self) -> Result<Option<Element<'a>>> {
        loop {
            match self.cursor {
                Cursor::Directory(i) if i < self.manifest.directories.len() => {
                    let path = &self.manifest.directories[i];
                    let (mode, time) = self.directories.positions.get(path.as_str()).map_or(
                        (0o755, DEFAULT_DIRECTORY_TIME),
                        |i| {
                            let v = &self.manifest.directory_metadata[*i];
                            (v.unix_mode, v.zip_datetime)
                        },
                    );
                    self.cursor = Cursor::Directory(i + 1);
                    return Ok(Some(Element::Inline(tar_frames::directory(
                        path, mode, time,
                    )?)));
                }
                Cursor::Directory(i) if i == self.manifest.directories.len() => {
                    self.cursor = Cursor::FileHeader(0)
                }
                Cursor::Directory(_) => return Err(anyhow!("invalid directory cursor")),
                Cursor::FileHeader(i) if i < self.manifest.files.len() => {
                    let f = &self.manifest.files[i];
                    self.cursor = Cursor::FileChunk(i, 0);
                    return Ok(Some(Element::Inline(tar_frames::file(
                        &f.content.path,
                        f.content.plain_size,
                        f.unix_mode,
                        f.zip_datetime,
                    )?)));
                }
                Cursor::FileHeader(i) if i == self.manifest.files.len() => {
                    self.cursor = Cursor::Symlink(0)
                }
                Cursor::FileHeader(_) => return Err(anyhow!("invalid file header cursor")),
                Cursor::FileChunk(i, j) => {
                    let f = self
                        .manifest
                        .files
                        .get(i)
                        .ok_or_else(|| anyhow!("invalid file cursor"))?;
                    if let Some(chunk) = f.content.chunks.get(j) {
                        self.cursor = Cursor::FileChunk(i, j + 1);
                        return Ok(Some(Element::Chunk(chunk)));
                    }
                    ensure!(j == f.content.chunks.len(), "invalid chunk cursor");
                    self.cursor = Cursor::FilePadding(i);
                }
                Cursor::FilePadding(i) => {
                    let f = self
                        .manifest
                        .files
                        .get(i)
                        .ok_or_else(|| anyhow!("invalid padding cursor"))?;
                    self.cursor = Cursor::FileHeader(i + 1);
                    if let Some(padding) = tar_frames::file_padding(f.content.plain_size)? {
                        return Ok(Some(Element::Inline(padding)));
                    }
                }
                Cursor::Symlink(i) if i < self.manifest.symlinks.len() => {
                    let link = &self.manifest.symlinks[i];
                    self.cursor = Cursor::Symlink(i + 1);
                    return Ok(Some(Element::Inline(tar_frames::symlink(
                        &link.path,
                        &link.target,
                        link.unix_mode,
                        link.zip_datetime,
                    )?)));
                }
                Cursor::Symlink(i) if i == self.manifest.symlinks.len() => {
                    self.cursor = Cursor::End
                }
                Cursor::Symlink(_) => return Err(anyhow!("invalid symlink cursor")),
                Cursor::End => {
                    self.cursor = Cursor::Done;
                    return Ok(Some(Element::Inline(tar_frames::end_of_archive()?)));
                }
                Cursor::Done => return Ok(None),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub offset: u64,
    pub cursor: Cursor,
}

/// The sparse index has a bounded number of checkpoints rather than one
/// entry for every block. `total` is the exact compressed HTTP body length.
#[derive(Debug, Serialize, Deserialize)]
pub struct Layout {
    pub total: u64,
    pub unpacked: u64,
    pub max_chunk_bytes: u32,
    pub checkpoints: Vec<Checkpoint>,
}

/// Sizes needed for response framing; no S3 key or pack offset is retained.
#[derive(Clone, Copy, Debug)]
pub struct ChunkSize {
    pub plain: u32,
    pub stored: u32,
}

/// All operational limits must be supplied by configuration.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub checkpoint_interval: usize,
    pub max_checkpoints: usize,
    pub max_bytes: usize,
    pub max_range_bytes: u64,
}

impl Settings {
    pub fn new(
        checkpoint_interval: usize,
        max_checkpoints: usize,
        max_bytes: usize,
        max_range_bytes: u64,
    ) -> Result<Self> {
        ensure!(
            checkpoint_interval > 0 && max_checkpoints > 0 && max_bytes >= 41,
            "invalid layout limits"
        );
        ensure!(
            max_bytes <= 16_777_215 && max_range_bytes > 0 && max_range_bytes <= 16 * 1024 * 1024,
            "layout limits exceed storage bounds"
        );
        Ok(Self {
            checkpoint_interval,
            max_checkpoints,
            max_bytes,
            max_range_bytes,
        })
    }
}

impl Layout {
    pub fn validate(&self, max_checkpoints: usize) -> Result<()> {
        ensure!(
            self.total > 0
                && !self.checkpoints.is_empty()
                && self.checkpoints.len() <= max_checkpoints,
            "invalid layout size"
        );
        ensure!(
            self.checkpoints[0].offset == 0 && self.checkpoints[0].cursor == Cursor::Directory(0),
            "missing initial checkpoint"
        );
        ensure!(
            self.checkpoints.iter().all(|v| v.offset < self.total),
            "checkpoint outside archive"
        );
        ensure!(
            self.checkpoints.iter().all(|v| v.cursor != Cursor::Done),
            "checkpoint after end of archive"
        );
        ensure!(
            self.checkpoints
                .windows(2)
                .all(|p| p[0].offset < p[1].offset),
            "unordered checkpoints"
        );
        Ok(())
    }

    pub fn encode(&self, max_bytes: usize, max_checkpoints: usize) -> Result<Vec<u8>> {
        self.validate(max_checkpoints)?;
        let len = self
            .checkpoints
            .len()
            .checked_mul(17)
            .and_then(|n| n.checked_add(24))
            .ok_or_else(|| anyhow!("layout length overflow"))?;
        ensure!(len <= max_bytes, "layout exceeds configured budget");
        let mut encoded = Vec::with_capacity(len);
        encoded.extend_from_slice(&self.total.to_le_bytes());
        encoded.extend_from_slice(&self.unpacked.to_le_bytes());
        encoded.extend_from_slice(&self.max_chunk_bytes.to_le_bytes());
        encoded.extend_from_slice(&u32::try_from(self.checkpoints.len())?.to_le_bytes());
        for checkpoint in &self.checkpoints {
            let (kind, first, second) = match checkpoint.cursor {
                Cursor::Directory(i) => (0u8, i, 0),
                Cursor::FileHeader(i) => (1, i, 0),
                Cursor::FileChunk(i, j) => (2, i, j),
                Cursor::FilePadding(i) => (3, i, 0),
                Cursor::Symlink(i) => (4, i, 0),
                Cursor::End => (5, 0, 0),
                Cursor::Done => (6, 0, 0),
            };
            encoded.extend_from_slice(&checkpoint.offset.to_le_bytes());
            encoded.push(kind);
            encoded.extend_from_slice(&u32::try_from(first)?.to_le_bytes());
            encoded.extend_from_slice(&u32::try_from(second)?.to_le_bytes());
        }
        Ok(encoded)
    }

    pub fn decode(bytes: &[u8], max_bytes: usize, max_checkpoints: usize) -> Result<Self> {
        ensure!(
            bytes.len() >= 24 && bytes.len() <= max_bytes,
            "layout exceeds configured budget"
        );
        let total = u64::from_le_bytes(bytes[..8].try_into()?);
        let unpacked = u64::from_le_bytes(bytes[8..16].try_into()?);
        let max_chunk_bytes = u32::from_le_bytes(bytes[16..20].try_into()?);
        let count = u32::from_le_bytes(bytes[20..24].try_into()?) as usize;
        let expected = count
            .checked_mul(17)
            .and_then(|n| n.checked_add(24))
            .ok_or_else(|| anyhow!("layout length overflow"))?;
        ensure!(
            count <= max_checkpoints && bytes.len() == expected,
            "invalid encoded layout length"
        );
        let mut checkpoints = Vec::with_capacity(count);
        for entry in bytes[24..].as_chunks::<17>().0 {
            let offset = u64::from_le_bytes(entry[..8].try_into()?);
            let first = u32::from_le_bytes(entry[9..13].try_into()?) as usize;
            let second = u32::from_le_bytes(entry[13..17].try_into()?) as usize;
            let cursor = match (entry[8], first, second) {
                (0, i, 0) => Cursor::Directory(i),
                (1, i, 0) => Cursor::FileHeader(i),
                (2, i, j) => Cursor::FileChunk(i, j),
                (3, i, 0) => Cursor::FilePadding(i),
                (4, i, 0) => Cursor::Symlink(i),
                (5, 0, 0) => Cursor::End,
                (6, 0, 0) => Cursor::Done,
                _ => return Err(anyhow!("invalid checkpoint cursor")),
            };
            checkpoints.push(Checkpoint { offset, cursor });
        }
        let decoded = Self {
            total,
            unpacked,
            max_chunk_bytes,
            checkpoints,
        };
        decoded.validate(max_checkpoints)?;
        Ok(decoded)
    }

    pub fn checkpoint_for(&self, offset: u64) -> Result<Checkpoint> {
        ensure!(offset < self.total, "range begins beyond archive");
        let index = self
            .checkpoints
            .partition_point(|entry| entry.offset <= offset);
        self.checkpoints
            .get(
                index
                    .checked_sub(1)
                    .ok_or_else(|| anyhow!("missing initial checkpoint"))?,
            )
            .copied()
            .ok_or_else(|| anyhow!("invalid checkpoint"))
    }
}

/// Compressed payload bytes required to download each distinct chunk once.
pub fn torrent_bytes(
    manifest: &ArchiveManifest,
    chunks: &HashMap<ChunkId, ChunkSize>,
) -> Result<u64> {
    let mut seen = std::collections::HashSet::new();
    let mut total = 0u64;
    for chunk in manifest.files.iter().flat_map(|file| &file.content.chunks) {
        if seen.insert(chunk.id) {
            let size = chunks
                .get(&chunk.id)
                .ok_or_else(|| anyhow!("missing chunk"))?;
            ensure!(
                size.plain == chunk.plain_size && size.stored > 0,
                "invalid chunk size"
            );
            total = total
                .checked_add(u64::from(size.stored))
                .ok_or_else(|| anyhow!("torrent length overflow"))?;
        }
    }
    Ok(total)
}

/// Build once when a manifest is committed or migrated. This needs the stored
/// sizes but persists neither the pack names nor individual block locations.
pub fn build(
    manifest: &ArchiveManifest,
    chunks: &HashMap<ChunkId, ChunkSize>,
    checkpoint_interval: usize,
    max_checkpoints: usize,
    max_range_bytes: u64,
) -> Result<Layout> {
    ensure!(
        checkpoint_interval > 0 && max_checkpoints > 0 && max_range_bytes > 0,
        "invalid layout limits"
    );
    manifest.validate()?;
    let known_level = manifest
        .compression
        .strip_prefix("zstd-")
        .and_then(|v| v.parse::<u8>().ok())
        .is_some_and(|level| (1..=22).contains(&level));
    ensure!(
        manifest.compression == "zstd-independent-frames" || known_level,
        "unsupported archive compression"
    );
    let mut sequence = Sequence::new(manifest, Cursor::Directory(0));
    let mut checkpoints = Vec::new();
    let mut total = 0u64;
    let mut max_chunk_bytes = 0u32;
    let mut count = 0usize;
    loop {
        let cursor = sequence.cursor();
        let Some(element) = sequence.next_element()? else {
            break;
        };
        if count.is_multiple_of(checkpoint_interval) {
            ensure!(
                checkpoints.len() < max_checkpoints,
                "checkpoint budget exceeded"
            );
            checkpoints.push(Checkpoint {
                offset: total,
                cursor,
            });
        }
        let length = match element {
            Element::Inline(bytes) => bytes.len() as u64,
            Element::Chunk(chunk) => {
                let stored = chunks
                    .get(&chunk.id)
                    .ok_or_else(|| anyhow!("missing chunk"))?;
                ensure!(
                    stored.plain == chunk.plain_size && chunk.plain_size <= manifest.parameters[2],
                    "invalid chunk size"
                );
                let length = u64::from(stored.stored);
                max_chunk_bytes = max_chunk_bytes.max(stored.stored);
                ensure!(
                    length > 0 && length <= max_range_bytes,
                    "invalid compressed chunk size"
                );
                length
            }
        };
        total = total
            .checked_add(length)
            .ok_or_else(|| anyhow!("archive length overflow"))?;
        count = count
            .checked_add(1)
            .ok_or_else(|| anyhow!("element count overflow"))?;
    }
    let unpacked = manifest.files.iter().try_fold(0u64, |sum, file| {
        sum.checked_add(file.content.plain_size)
            .ok_or_else(|| anyhow!("unpacked archive length overflow"))
    })?;
    Ok(Layout {
        total,
        unpacked,
        max_chunk_bytes,
        checkpoints,
    })
}

#[cfg(test)]
#[path = "../../tests/unit/distributor/response_layout.rs"]
mod tests;
