//! ZIP ingestion for the new storage format. This module never modifies the source.
//!
//! It only prepares content and metadata; committing data to persistent storage
//! must be handled separately and atomically by the storage adapter.

use sha2::{Digest, Sha256};
use std::{
    collections::{BinaryHeap, HashMap},
    io::{Read, Seek, SeekFrom},
};

use crate::loader::dedup::experimental::{
    prepare_file, ArchiveDirectoryMetadata, ArchiveFile, ArchiveManifest, ArchiveSymlink,
    ChunkParams, ChunkSink, ManifestCodecError, PrepareError, SourceFileMetrics, TextSketch,
};

const SKETCH_WINDOW: usize = 32;
const SKETCH_SIZE: usize = 16;
const MAX_SKETCHES_PER_ARCHIVE: usize = 8192;

/// A bounded bottom-k sketch over rolling text windows. It stores hashes, not
/// text, and does not influence chunk boundaries, identity or reconstruction.
struct Sketcher {
    window: [u8; SKETCH_WINDOW],
    position: usize,
    filled: usize,
    rolling: u64,
    factor: u64,
    windows: u64,
    bottom: BinaryHeap<u64>,
}

impl Sketcher {
    fn new() -> Self {
        Self {
            window: [0; SKETCH_WINDOW],
            position: 0,
            filled: 0,
            rolling: 0,
            factor: (0..SKETCH_WINDOW).fold(1u64, |v, _| v.wrapping_mul(257)),
            windows: 0,
            bottom: BinaryHeap::with_capacity(SKETCH_SIZE),
        }
    }
    fn observe(&mut self, data: &[u8]) {
        for &byte in data {
            let value = u64::from(byte) + 1;
            if self.filled < SKETCH_WINDOW {
                self.window[self.position] = byte;
                self.position = (self.position + 1) % SKETCH_WINDOW;
                self.filled += 1;
                self.rolling = self.rolling.wrapping_mul(257).wrapping_add(value);
                if self.filled < SKETCH_WINDOW {
                    continue;
                }
            } else {
                let old = u64::from(self.window[self.position]) + 1;
                self.window[self.position] = byte;
                self.position = (self.position + 1) % SKETCH_WINDOW;
                self.rolling = self
                    .rolling
                    .wrapping_mul(257)
                    .wrapping_add(value)
                    .wrapping_sub(old.wrapping_mul(self.factor));
            }
            self.windows = self.windows.saturating_add(1);
            // Mix the rolling polynomial before comparing ranks.
            let mut h = self.rolling;
            h ^= h >> 30;
            h = h.wrapping_mul(0xbf58476d1ce4e5b9);
            h ^= h >> 27;
            h = h.wrapping_mul(0x94d049bb133111eb);
            h ^= h >> 31;
            if (self.bottom.len() < SKETCH_SIZE || self.bottom.peek().is_some_and(|max| h < *max))
                && !self.bottom.iter().any(|existing| *existing == h)
            {
                if self.bottom.len() == SKETCH_SIZE {
                    self.bottom.pop();
                }
                self.bottom.push(h);
            }
        }
    }
    fn finish(self) -> Option<TextSketch> {
        if self.windows == 0 {
            return None;
        }
        let mut values = self.bottom.into_vec();
        values.sort_unstable();
        Some(TextSketch {
            version: 1,
            windows: self.windows,
            hashes: values.into_iter().flat_map(u64::to_le_bytes).collect(),
        })
    }
}

fn is_text_candidate(path: &str) -> bool {
    let ext = path.rsplit_once('.').map(|(_, ext)| ext).unwrap_or("");
    [
        "xml", "json", "yaml", "yml", "ini", "cfg", "lua", "cs", "txt", "md",
    ]
    .iter()
    .any(|known| ext.eq_ignore_ascii_case(known))
}

struct HashingReader<R> {
    inner: R,
    sha256: Sha256,
    sketch: Option<Sketcher>,
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.sha256.update(&buf[..n]);
        if let Some(sketch) = &mut self.sketch {
            sketch.observe(&buf[..n]);
        }
        Ok(n)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ArchiveLimits {
    pub max_entries: usize,
    pub max_file_bytes: u64,
    pub max_unpacked_bytes: u64,
    pub max_lzma_dictionary_bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    #[error("cannot read ZIP: {0}")]
    Zip(#[from] zip::result::ZipError),
    #[error("archive exceeds configured limits")]
    Limit,
    #[error("ZIP entry has a non-UTF-8 name")]
    InvalidName,
    #[error("ZIP entry has an unsupported file type")]
    UnsupportedFileType,
    #[error("ZIP LZMA dictionary exceeds configured memory limit")]
    LzmaDictionaryLimit,
    #[error("ZIP LZMA properties are invalid")]
    InvalidLzmaProperties,
    #[error("archive member preparation failed: {0}")]
    Prepare(#[from] PrepareError),
    #[error("archive manifest validation failed: {0}")]
    Manifest(#[from] ManifestCodecError),
    #[error("invalid compression level")]
    CompressionLevel,
    #[error("malformed or unsupported ZIP central directory")]
    InvalidDirectory,
    #[error("ZIP has duplicate or conflicting entry names")]
    DuplicateNames,
    #[error("reading ZIP directory failed: {0}")]
    Io(#[from] std::io::Error),
}

// zip's filename index can collapse duplicate entries. Compare its length to
// the EOCD count so an archive is never silently imported without some files.
fn declared_entries<R: Read + Seek>(source: &mut R) -> Result<u64, ArchiveError> {
    let end = source.seek(SeekFrom::End(0))?;
    let tail_len = end.min(65_557) as usize;
    let mut tail = vec![0; tail_len];
    source.seek(SeekFrom::End(-(tail_len as i64)))?;
    source.read_exact(&mut tail)?;
    if tail.len() < 22 {
        return Err(ArchiveError::InvalidDirectory);
    }
    let pos = (0..=tail.len() - 22)
        .rev()
        .find(|&i| {
            let comment_end = i + 22 + u16::from_le_bytes([tail[i + 20], tail[i + 21]]) as usize;
            tail[i..i + 4] == *b"PK\x05\x06"
                && comment_end <= tail.len()
                && tail[comment_end..].iter().all(|&byte| byte == 0)
        })
        .ok_or(ArchiveError::InvalidDirectory)?;
    let u16at = |i: usize| u16::from_le_bytes([tail[pos + i], tail[pos + i + 1]]);
    if u16at(4) != 0 || u16at(6) != 0 || u16at(8) != u16at(10) {
        return Err(ArchiveError::InvalidDirectory);
    }
    let count = u16at(10);
    if count != u16::MAX {
        return Ok(u64::from(count));
    }
    let eocd_pos = end - tail_len as u64 + pos as u64;
    if eocd_pos < 20 {
        return Err(ArchiveError::InvalidDirectory);
    }
    source.seek(SeekFrom::Start(eocd_pos - 20))?;
    let mut loc = [0u8; 20];
    source.read_exact(&mut loc)?;
    if &loc[..4] != b"PK\x06\x07" || loc[4..8] != [0; 4] || loc[16..20] != [1, 0, 0, 0] {
        return Err(ArchiveError::InvalidDirectory);
    }
    let off = u64::from_le_bytes(loc[8..16].try_into().unwrap());
    if off >= eocd_pos - 20 {
        return Err(ArchiveError::InvalidDirectory);
    }
    source.seek(SeekFrom::Start(off))?;
    let mut zip64 = [0u8; 56];
    source.read_exact(&mut zip64)?;
    if &zip64[..4] != b"PK\x06\x06" || zip64[16..24] != [0; 8] {
        return Err(ArchiveError::InvalidDirectory);
    }
    let per_disk = u64::from_le_bytes(zip64[24..32].try_into().unwrap());
    let total = u64::from_le_bytes(zip64[32..40].try_into().unwrap());
    if per_disk != total {
        return Err(ArchiveError::InvalidDirectory);
    }
    Ok(total)
}

/// A ZIP index collapses duplicate names. Permit that only when every hidden
/// entry is a byte-for-byte identical, empty directory record. File entries
/// and differing directory metadata must never be silently discarded.
fn validate_duplicate_directories<R: Read + Seek>(
    source: &mut R,
    start: u64,
    count: u64,
    canonical: &HashMap<[u8; 32], Vec<u64>>,
) -> Result<(), ArchiveError> {
    fn record<R: Read>(source: &mut R) -> Result<([u8; 46], Vec<u8>), ArchiveError> {
        let mut header = [0u8; 46];
        source.read_exact(&mut header)?;
        if header[..4] != *b"PK\x01\x02" {
            return Err(ArchiveError::InvalidDirectory);
        }
        let field = |at| u16::from_le_bytes([header[at], header[at + 1]]) as usize;
        let mut rest = vec![0; field(28) + field(30) + field(32)];
        source.read_exact(&mut rest)?;
        Ok((header, rest))
    }

    source.seek(SeekFrom::Start(start))?;
    for _ in 0..count {
        let offset = source.stream_position()?;
        let (header, payload) = record(source)?;
        let next = source.stream_position()?;
        let name_len = u16::from_le_bytes([header[28], header[29]]) as usize;
        let name = &payload[..name_len];
        let digest: [u8; 32] = Sha256::digest(name).into();
        let candidates = canonical
            .get(&digest)
            .ok_or(ArchiveError::InvalidDirectory)?;
        if candidates.contains(&offset) {
            continue;
        }
        // Header bytes 20..28 are the compressed and uncompressed lengths.
        if !name.ends_with(b"/") || header[20..28] != [0; 8] {
            return Err(ArchiveError::DuplicateNames);
        }
        let mut identical = false;
        for &original in candidates {
            source.seek(SeekFrom::Start(original))?;
            let (other_header, other_payload) = record(source)?;
            // The final four header bytes are the distinct local-header offset.
            if header[4..42] == other_header[4..42] && payload == other_payload {
                identical = true;
                break;
            }
        }
        source.seek(SeekFrom::Start(next))?;
        if !identical {
            return Err(ArchiveError::DuplicateNames);
        }
    }
    Ok(())
}

/// Read one ZIP sequentially into the provided sink. A failed call may have
/// written unreferenced staging chunks: the sink must not publish them until
/// the complete archive and its metadata have been committed successfully.
pub fn prepare_zip<R: Read + Seek, S: ChunkSink>(
    mut source: R,
    params: ChunkParams,
    compression_level: i32,
    limits: ArchiveLimits,
    sink: &mut S,
) -> Result<ArchiveManifest, ArchiveError> {
    if !(1..=3).contains(&compression_level) {
        return Err(ArchiveError::CompressionLevel);
    }
    params.validate()?;
    let expected = declared_entries(&mut source)?;
    if expected > limits.max_entries as u64 {
        return Err(ArchiveError::Limit);
    }
    source.seek(SeekFrom::Start(0))?;
    let mut zip = zip::ZipArchive::new(source)?;
    if zip.len() as u64 != expected {
        let start = zip.central_directory_start();
        let mut canonical = HashMap::<[u8; 32], Vec<u64>>::with_capacity(zip.len());
        for index in 0..zip.len() {
            let entry = zip.by_index_data(index)?;
            canonical
                .entry(Sha256::digest(entry.name_raw()).into())
                .or_default()
                .push(entry.central_header_start());
        }
        let mut source = zip.into_inner();
        validate_duplicate_directories(&mut source, start, expected, &canonical)?;
        source.seek(SeekFrom::Start(0))?;
        zip = zip::ZipArchive::new(source)?;
    }
    let mut manifest = ArchiveManifest {
        version: 3,
        chunker: "fastcdc-2020".into(),
        parameters: [params.min as u32, params.average as u32, params.max as u32],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(compression_level as u8),
        files: Vec::new(),
        directories: Vec::new(),
        directory_metadata: Vec::new(),
        symlinks: Vec::new(),
    };
    let mut total = 0u64;
    let mut sketches = 0usize;
    for index in 0..zip.len() {
        // Check before constructing the decoder: its dictionary is allocated
        // from the untrusted ZIP header when by_index opens an LZMA entry.
        let metadata = zip.by_index_data(index)?;
        if !metadata.is_dir() && metadata.size() > limits.max_file_bytes {
            return Err(ArchiveError::Limit);
        }
        if metadata.compression() == zip::CompressionMethod::Lzma && !metadata.encrypted() {
            let mut raw = zip.by_index_raw(index)?;
            let mut header = [0u8; 9];
            raw.read_exact(&mut header)?;
            if u16::from_le_bytes([header[2], header[3]]) != 5 {
                return Err(ArchiveError::InvalidLzmaProperties);
            }
            let dictionary = u64::from(u32::from_le_bytes([
                header[5], header[6], header[7], header[8],
            ]));
            // The decoder rounds its effective dictionary up to 4096 bytes
            // and caps it to the uncompressed size before allocating.
            let effective = (dictionary.max(4096).min(raw.size().max(4096)) + 15) & !15;
            if effective > limits.max_lzma_dictionary_bytes {
                return Err(ArchiveError::LzmaDictionaryLimit);
            }
        }
        let mut entry = zip.by_index(index)?;
        // Refuse legacy or malformed names rather than silently changing a path.
        let raw_name =
            std::str::from_utf8(entry.name_raw()).map_err(|_| ArchiveError::InvalidName)?;
        let directory = entry.is_dir();
        // A leading current-directory component does not change the path;
        // later path validation still rejects parent components and collisions.
        let mut relative_name = raw_name;
        while let Some(rest) = relative_name.strip_prefix("./") {
            relative_name = rest;
        }
        if directory && relative_name.is_empty() {
            if entry.size() != 0 {
                return Err(ArchiveError::UnsupportedFileType);
            }
            continue;
        }
        let path = if directory {
            relative_name.strip_suffix('/').unwrap_or(relative_name)
        } else {
            relative_name
        }
        .to_owned();
        let mut mode = entry
            .unix_mode()
            .unwrap_or(if directory { 0o755 } else { 0o644 });
        // Some DOS ZIPs mark an empty directory only by the trailing slash;
        // zip's synthesized Unix mode then incorrectly says regular file.
        // Preserve the permissions and add directory search bits wherever
        // their corresponding read bits were present.
        if directory && entry.size() == 0 && mode & 0o170000 == 0o100000 {
            let permissions = mode & 0o7777;
            mode = 0o040000 | permissions | ((permissions & 0o444) >> 2);
        }
        let kind = mode & 0o170000;
        let symlink = !directory && kind == 0o120000;
        if !symlink && kind != 0 && kind != if directory { 0o040000 } else { 0o100000 } {
            return Err(ArchiveError::UnsupportedFileType);
        }
        let timestamp = entry
            .last_modified()
            .map(|dt| {
                [
                    dt.year(),
                    u16::from(dt.month()),
                    u16::from(dt.day()),
                    u16::from(dt.hour()),
                    u16::from(dt.minute()),
                    u16::from(dt.second()),
                ]
            })
            .unwrap_or([1980, 1, 1, 0, 0, 0]);
        if directory {
            if entry.size() != 0 {
                return Err(ArchiveError::UnsupportedFileType);
            }
            manifest.directory_metadata.push(ArchiveDirectoryMetadata {
                path: path.clone(),
                unix_mode: mode,
                zip_datetime: timestamp,
            });
            manifest.directories.push(path);
            continue;
        }
        let declared = entry.size();
        total = total.checked_add(declared).ok_or(ArchiveError::Limit)?;
        if declared > limits.max_file_bytes || total > limits.max_unpacked_bytes {
            return Err(ArchiveError::Limit);
        }
        if symlink {
            if declared == 0 || declared > 4096 {
                return Err(ArchiveError::UnsupportedFileType);
            }
            let mut target = Vec::with_capacity(declared as usize);
            (&mut entry).take(declared + 1).read_to_end(&mut target)?;
            if target.len() as u64 != declared || target.contains(&0) {
                return Err(ArchiveError::UnsupportedFileType);
            }
            manifest.symlinks.push(ArchiveSymlink {
                path,
                target,
                unix_mode: mode,
                zip_datetime: timestamp,
            });
            continue;
        }
        let max_read = declared.checked_add(1).ok_or(ArchiveError::Limit)?;
        let compressed_bytes = entry.compressed_size();
        let crc32 = entry.crc32();
        #[allow(deprecated)]
        let method = entry.compression().to_u16();
        let collect_sketch = declared >= SKETCH_WINDOW as u64
            && sketches < MAX_SKETCHES_PER_ARCHIVE
            && is_text_candidate(&path);
        if collect_sketch {
            sketches += 1;
        }
        let mut hashing = HashingReader {
            inner: (&mut entry).take(max_read),
            sha256: Sha256::new(),
            sketch: collect_sketch.then(Sketcher::new),
        };
        let content = prepare_file(path, &mut hashing, params, compression_level, sink)?;
        if content.plain_size != declared {
            return Err(ArchiveError::Limit);
        }
        manifest.files.push(ArchiveFile {
            content,
            unix_mode: mode,
            zip_datetime: timestamp,
            source_metrics: Some(SourceFileMetrics {
                sha256: hashing.sha256.finalize().into(),
                zip_compressed_bytes: compressed_bytes,
                zip_crc32: crc32,
                zip_method: method,
                text_sketch: hashing.sketch.and_then(Sketcher::finish),
            }),
        });
    }
    // Nothing buffered by a sink may remain unpublished when preparation
    // succeeds; on any error the entire temporary spool is discarded.
    sink.finish()?;
    manifest.validate()?;
    Ok(manifest)
}
