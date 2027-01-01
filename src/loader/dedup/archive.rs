//! Archive ingestion for the new storage format. This module never modifies the source.
//!
//! It only prepares content and metadata; committing data to persistent storage
//! must be handled separately and atomically by the storage adapter.

use sha2::{Digest, Sha256};
use std::{
    collections::{BinaryHeap, HashSet},
    fs::File,
    io::{self, Read},
    os::fd::AsRawFd,
    os::unix::fs::FileExt,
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
    #[error("cannot decode archive: {0}")]
    Decode(#[from] libarchive::Error),
    #[error("unsupported archive or declared format does not match its signature")]
    Format,
    #[error("encrypted archives are not supported")]
    Encrypted,
    #[error("ZIP Deflate64 is not supported")]
    Deflate64,
    #[error("archive exceeds configured limits")]
    Limit,
    #[error("archive entry has a non-UTF-8 name")]
    InvalidName,
    #[error("archive entry has an unsupported file type")]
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
    #[error("archive has duplicate or conflicting entry names")]
    DuplicateNames,
    #[error("reading archive failed: {0}")]
    Io(#[from] std::io::Error),
}

mod zip_index;

pub const ARCHIVE_FORMATS: &[&str] = &["zip", "7z", "rar", "tar", "tar.gz", "tar.xz", "tar.zst"];

fn signature(file: &File) -> Result<&'static str, ArchiveError> {
    let mut block = [0; 512];
    let len = file.read_at(&mut block, 0)?;
    match &block[..len] {
        [b'P', b'K', 3, 4, ..] | [b'P', b'K', 5, 6, ..] => Ok("zip"),
        [0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c, ..] => Ok("7z"),
        [b'R', b'a', b'r', b'!', 0x1a, 7, 0..=1, ..] => Ok("rar"),
        [0x1f, 0x8b, 8, ..] => Ok("tar.gz"),
        [0xfd, 0x37, 0x7a, 0x58, 0x5a, 0, ..] => Ok("tar.xz"),
        [0x28, 0xb5, 0x2f, 0xfd, ..] => Ok("tar.zst"),
        bytes if len == 512 && &bytes[257..262] == b"ustar" => Ok("tar"),
        _ => Err(ArchiveError::Format),
    }
}

struct EntryBody<'a> {
    archive: &'a mut libarchive::ReadArchive,
    bytes: &'a mut u64,
    files: u64,
    report: &'a mut dyn FnMut(u64, u64),
}
impl Read for EntryBody<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.archive.read_data(buf).map_err(io::Error::other)?;
        *self.bytes = self.bytes.saturating_add(n as u64);
        (self.report)(*self.bytes, self.files);
        Ok(n)
    }
}

fn timestamp(entry: &libarchive::Entry) -> Result<[u16; 6], ArchiveError> {
    let Some(value) = entry.mtime() else {
        return Ok([1980, 1, 1, 0, 0, 0]);
    };
    let seconds = value
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let t = time::OffsetDateTime::from_unix_timestamp(
        i64::try_from(seconds).map_err(|_| ArchiveError::Limit)?,
    )
    .map_err(|_| ArchiveError::Limit)?;
    Ok([
        t.year() as u16,
        t.month() as u16,
        t.day().into(),
        t.hour().into(),
        t.minute().into(),
        t.second().into(),
    ])
}

/// Validate the container without repacking the JAR or running its contents.
/// Preserve the uploaded bytes, including any embedded signatures.
pub(crate) fn jar_size(
    mut source: &File,
    limits: ArchiveLimits,
    mut report: impl FnMut(u64, u64),
) -> Result<u64, ArchiveError> {
    use libarchive::FileType;
    if signature(source)? != "zip" {
        return Err(ArchiveError::Format);
    }
    let expected = zip_index::check(&mut source, limits)?;
    let mut archive =
        libarchive::ReadArchive::open(format!("/proc/self/fd/{}", source.as_raw_fd()))?;
    let mut total = 0u64;
    let mut files = 0u64;
    let mut bytes = 0u64;
    let mut count = 0usize;
    while let Some(entry) = archive.next_entry()? {
        count += 1;
        if count > limits.max_entries {
            return Err(ArchiveError::Limit);
        }
        if entry.is_data_encrypted() || entry.is_metadata_encrypted() {
            return Err(ArchiveError::Encrypted);
        }
        let raw = entry.pathname().ok_or(ArchiveError::InvalidName)?;
        if raw.is_empty()
            || raw.starts_with('/')
            || raw.contains(['\\', '\u{fffd}'])
            || raw.split('/').any(|s| s == "..")
        {
            return Err(ArchiveError::InvalidName);
        }
        if entry.hardlink().is_some() || entry.symlink().is_some() {
            return Err(ArchiveError::UnsupportedFileType);
        }
        let size = u64::try_from(entry.size()).map_err(|_| ArchiveError::Limit)?;
        if entry.file_type() == FileType::Directory && size == 0 {
            continue;
        }
        if entry.file_type() != FileType::RegularFile {
            return Err(ArchiveError::UnsupportedFileType);
        }
        total = total.checked_add(size).ok_or(ArchiveError::Limit)?;
        if size > limits.max_file_bytes || total > limits.max_unpacked_bytes {
            return Err(ArchiveError::Limit);
        }
        if std::io::copy(
            &mut EntryBody {
                archive: &mut archive,
                bytes: &mut bytes,
                files,
                report: &mut report,
            }
            .take(size.saturating_add(1)),
            &mut std::io::sink(),
        )? != size
        {
            return Err(ArchiveError::Format);
        }
        files += 1;
        report(bytes, files);
    }
    if count as u64 != expected || total == 0 {
        return Err(ArchiveError::Format);
    }
    Ok(total)
}

#[cfg(test)]
#[path = "../../../tests/unit/loader/jar.rs"]
mod jar_tests;

/// Stream a verified file into staging. Reopen the same inode, even if an
/// incoming path is renamed or replaced while the job is running.
pub fn prepare_archive<S: ChunkSink>(
    source: &File,
    expected_format: Option<&str>,
    params: ChunkParams,
    compression_level: i32,
    limits: ArchiveLimits,
    sink: &mut S,
) -> Result<ArchiveManifest, ArchiveError> {
    prepare_archive_with_progress(
        source,
        expected_format,
        params,
        compression_level,
        limits,
        sink,
        |_, _| {},
    )
}

pub(crate) fn prepare_archive_with_progress<S: ChunkSink>(
    mut source: &File,
    expected_format: Option<&str>,
    params: ChunkParams,
    compression_level: i32,
    limits: ArchiveLimits,
    sink: &mut S,
    mut report: impl FnMut(u64, u64),
) -> Result<ArchiveManifest, ArchiveError> {
    use libarchive::FileType;
    if !(1..=3).contains(&compression_level) {
        return Err(ArchiveError::CompressionLevel);
    }
    params.validate()?;
    let format = signature(source)?;
    if expected_format.is_some_and(|expected| expected != format) {
        return Err(ArchiveError::Format);
    }
    let expected_entries = if format == "zip" {
        Some(zip_index::check(&mut source, limits)?)
    } else {
        None
    };
    let mut archive =
        libarchive::ReadArchive::open(format!("/proc/self/fd/{}", source.as_raw_fd()))?;
    let mut manifest = ArchiveManifest {
        version: super::experimental::MANIFEST_VERSION,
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
    let mut bytes = 0u64;
    let mut sketches = 0;
    let mut count = 0usize;
    let mut zip_dirs = HashSet::new();
    while let Some(entry) = archive.next_entry()? {
        count += 1;
        if count > limits.max_entries {
            return Err(ArchiveError::Limit);
        }
        if entry.is_data_encrypted() || entry.is_metadata_encrypted() {
            return Err(ArchiveError::Encrypted);
        }
        if entry.hardlink().is_some() {
            return Err(ArchiveError::UnsupportedFileType);
        }
        let raw = entry
            .pathname()
            .filter(|s| !s.contains('\u{fffd}'))
            .ok_or(ArchiveError::InvalidName)?;
        let name = raw.trim_start_matches("./");
        let mode = entry.mode();
        let mtime = timestamp(&entry)?;
        let size = u64::try_from(entry.size()).map_err(|_| ArchiveError::Limit)?;
        if entry.file_type() == FileType::Directory {
            if size != 0 {
                return Err(ArchiveError::UnsupportedFileType);
            }
            if name.is_empty() || name == "." {
                continue;
            }
            if format == "zip" && !zip_dirs.insert(raw.clone()) {
                continue;
            }
            let path = name.strip_suffix('/').unwrap_or(name).to_owned();
            manifest.directory_metadata.push(ArchiveDirectoryMetadata {
                path: path.clone(),
                unix_mode: mode,
                mtime,
            });
            manifest.directories.push(path);
            continue;
        }
        let path = name.to_owned();
        let target = match entry.file_type() {
            FileType::SymbolicLink if size == 0 => Some(
                entry
                    .symlink()
                    .filter(|s| !s.is_empty() && s.len() <= 4096 && !s.contains('\u{fffd}'))
                    .ok_or(ArchiveError::UnsupportedFileType)?,
            ),
            FileType::RegularFile if entry.symlink().is_none() => None,
            _ => return Err(ArchiveError::UnsupportedFileType),
        };
        let declared = target.as_ref().map_or(size, |s| s.len() as u64);
        total = total.checked_add(declared).ok_or(ArchiveError::Limit)?;
        if declared > limits.max_file_bytes || total > limits.max_unpacked_bytes {
            return Err(ArchiveError::Limit);
        }
        if let Some(target) = target {
            manifest.symlinks.push(ArchiveSymlink {
                path,
                target: target.into_bytes(),
                unix_mode: mode,
                mtime,
            });
            continue;
        }
        let max_read = declared.checked_add(1).ok_or(ArchiveError::Limit)?;
        let collect_sketch = declared >= SKETCH_WINDOW as u64
            && sketches < MAX_SKETCHES_PER_ARCHIVE
            && is_text_candidate(&path);
        if collect_sketch {
            sketches += 1;
        }
        let mut hashing = HashingReader {
            inner: EntryBody {
                archive: &mut archive,
                bytes: &mut bytes,
                files: manifest.files.len() as u64,
                report: &mut report,
            }
            .take(max_read),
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
            mtime,
            source_metrics: Some(SourceFileMetrics {
                sha256: hashing.sha256.finalize().into(),
                text_sketch: hashing.sketch.and_then(Sketcher::finish),
            }),
        });
        report(bytes, manifest.files.len() as u64);
    }
    if expected_entries.is_some_and(|n| n != count as u64) {
        return Err(ArchiveError::InvalidDirectory);
    }
    manifest.validate()?;
    sink.finish()?;
    Ok(manifest)
}
