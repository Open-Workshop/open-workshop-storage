//! Bound ZIP index size and LZMA memory before libarchive opens the decoder.
use super::{ArchiveError, ArchiveLimits};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::{Read, Seek, SeekFrom},
};

fn declared_entries<R: Read + Seek>(source: &mut R) -> Result<(u64, u64), ArchiveError> {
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
    let start = u32::from_le_bytes(tail[pos + 16..pos + 20].try_into().unwrap());
    if count != u16::MAX && start != u32::MAX {
        return Ok((u64::from(count), u64::from(start)));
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
    Ok((total, u64::from_le_bytes(zip64[48..56].try_into().unwrap())))
}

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

pub(super) fn check<R: Read + Seek>(
    source: &mut R,
    limits: ArchiveLimits,
) -> Result<u64, ArchiveError> {
    let (count, start) = declared_entries(source)?;
    if count > limits.max_entries as u64 {
        return Err(ArchiveError::Limit);
    }
    source.seek(SeekFrom::Start(start))?;
    let mut names = HashMap::new();
    for _ in 0..count {
        let (header, payload) = record(source)?;
        let name_len = u16::from_le_bytes([header[28], header[29]]) as usize;
        let name = &payload[..name_len];
        if std::str::from_utf8(name).is_err() || name.contains(&0) {
            return Err(ArchiveError::InvalidName);
        }
        // libarchive can map unsupported Unix modes to regular files in ZIP.
        let kind = u16::from_le_bytes([header[40], header[41]]) & 0o170000;
        if header[5] == 3 && !matches!(kind, 0 | 0o040000 | 0o100000 | 0o120000) {
            return Err(ArchiveError::UnsupportedFileType);
        }
        if header[8] & 1 != 0 {
            return Err(ArchiveError::Encrypted);
        }
        let method = u16::from_le_bytes([header[10], header[11]]);
        if method == 9 {
            return Err(ArchiveError::Deflate64);
        }
        let size = u64::from(u32::from_le_bytes(header[24..28].try_into().unwrap()));
        if name.ends_with(b"/") && size != 0 {
            return Err(ArchiveError::UnsupportedFileType);
        }
        // Permit repeated empty directory records only when identical except for
        // the local header offset. No files or differing metadata can collapse.
        let hash = Sha256::new()
            .chain_update(&header[4..42])
            .chain_update(&payload)
            .finalize();
        if let Some(previous) = names.insert(Sha256::digest(name), hash) {
            if !name.ends_with(b"/") || header[20..28] != [0; 8] || previous != hash {
                return Err(ArchiveError::DuplicateNames);
            }
        }
        if method == 14 {
            let next = source.stream_position()?;
            let off = u32::from_le_bytes(header[42..46].try_into().unwrap());
            if off == u32::MAX {
                return Err(ArchiveError::InvalidLzmaProperties);
            }
            source.seek(SeekFrom::Start(u64::from(off)))?;
            let mut local = [0; 30];
            source.read_exact(&mut local)?;
            if &local[..4] != b"PK\x03\x04" || local[8..10] != header[10..12] {
                return Err(ArchiveError::InvalidDirectory);
            }
            let skip = |i| i64::from(u16::from_le_bytes([local[i], local[i + 1]]));
            source.seek(SeekFrom::Current(skip(26) + skip(28)))?;
            let mut props = [0; 9];
            source.read_exact(&mut props)?;
            if props[2..4] != [5, 0] {
                return Err(ArchiveError::InvalidLzmaProperties);
            }
            let dictionary = u64::from(u32::from_le_bytes(props[5..9].try_into().unwrap()));
            if dictionary.max(4096) > limits.max_lzma_dictionary_bytes {
                return Err(ArchiveError::LzmaDictionaryLimit);
            }
            source.seek(SeekFrom::Start(next))?;
        }
    }
    Ok(count)
}
