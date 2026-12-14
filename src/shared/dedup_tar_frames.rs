//! TAR metadata encoded as independent Zstandard frames.
//!
//! File contents are emitted separately as their existing compressed chunk
//! frames. Concatenating metadata frames, content frames and the final frame
//! yields a normal tar.zst stream without recompressing file contents.

use std::io::{self, Cursor};

use bytes::Bytes;
use tar::{Builder, EntryType, Header};
use time::{Date, Month, PrimitiveDateTime, Time};

const TAR_BLOCK: usize = 512;
const COMPRESSION_LEVEL: i32 = 1;

/// TAR uses UTC seconds; ZIP timestamps do not include a timezone. Treat them
/// as UTC consistently, rather than depending on the host's local timezone.
fn timestamp(parts: [u16; 6]) -> io::Result<u64> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid ZIP timestamp");
    let month = u8::try_from(parts[1])
        .ok()
        .and_then(|v| Month::try_from(v).ok())
        .ok_or_else(invalid)?;
    let date = Date::from_calendar_date(
        i32::from(parts[0]),
        month,
        u8::try_from(parts[2]).map_err(|_| invalid())?,
    )
    .map_err(|_| invalid())?;
    let time = Time::from_hms(
        u8::try_from(parts[3]).map_err(|_| invalid())?,
        u8::try_from(parts[4]).map_err(|_| invalid())?,
        u8::try_from(parts[5]).map_err(|_| invalid())?,
    )
    .map_err(|_| invalid())?;
    u64::try_from(
        PrimitiveDateTime::new(date, time)
            .assume_utc()
            .unix_timestamp(),
    )
    .map_err(|_| invalid())
}

/// Generate a GNU TAR entry header, including long-name/long-link records.
/// The TAR library creates the header with an empty body; we then set the real
/// length and checksum in that header because content frames follow separately.
fn entry(
    path: &str,
    size: u64,
    mode: u32,
    modified: [u16; 6],
    kind: EntryType,
    target: Option<&[u8]>,
) -> io::Result<Bytes> {
    let mut builder = Builder::new(Vec::new());
    let mut header = Header::new_gnu();
    header.set_mode(mode & 0o7777);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(timestamp(modified)?);
    header.set_entry_type(kind);
    header.set_size(0);
    if let Some(target) = target {
        if target.is_empty() || target.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid symlink target",
            ));
        }
        if target.len() > 100 {
            let mut long_header = Header::new_gnu();
            long_header.set_entry_type(EntryType::GNULongLink);
            let mut name = Vec::with_capacity(target.len() + 1);
            name.extend_from_slice(target);
            name.push(0);
            long_header.set_size(name.len() as u64);
            long_header.set_mode(0o644);
            builder.append_data(&mut long_header, "././@LongLink", Cursor::new(name))?;
        }
        header.set_link_name_literal(&target[..target.len().min(100)])?;
    }
    builder.append_data(&mut header, path, io::empty())?;
    header.set_size(size);
    header.set_cksum();
    let output = builder.get_mut();
    let start = output
        .len()
        .checked_sub(TAR_BLOCK)
        .ok_or_else(|| io::Error::other("missing TAR entry header"))?;
    output[start..].copy_from_slice(header.as_bytes());
    let mut raw = builder.into_inner()?;
    // Builder appends the two mandatory end blocks on finish. Entries are
    // assembled individually, so only the archive's final frame retains them.
    raw.truncate(
        raw.len()
            .checked_sub(2 * TAR_BLOCK)
            .ok_or_else(|| io::Error::other("missing TAR end marker"))?,
    );
    Ok(Bytes::from(zstd::bulk::compress(&raw, COMPRESSION_LEVEL)?))
}

pub fn file(path: &str, size: u64, mode: u32, modified: [u16; 6]) -> io::Result<Bytes> {
    entry(path, size, mode, modified, EntryType::Regular, None)
}

pub fn directory(path: &str, mode: u32, modified: [u16; 6]) -> io::Result<Bytes> {
    entry(path, 0, mode, modified, EntryType::Directory, None)
}

pub fn symlink(path: &str, target: &[u8], mode: u32, modified: [u16; 6]) -> io::Result<Bytes> {
    entry(path, 0, mode, modified, EntryType::Symlink, Some(target))
}

/// Pad a file's plaintext to the next TAR block without touching its content.
pub fn file_padding(size: u64) -> io::Result<Option<Bytes>> {
    let padding = (TAR_BLOCK as u64 - size % TAR_BLOCK as u64) % TAR_BLOCK as u64;
    if padding == 0 {
        return Ok(None);
    }
    Ok(Some(Bytes::from(zstd::bulk::compress(
        &vec![0; padding as usize],
        COMPRESSION_LEVEL,
    )?)))
}

pub fn end_of_archive() -> io::Result<Bytes> {
    Ok(Bytes::from(zstd::bulk::compress(
        &[0; 2 * TAR_BLOCK],
        COMPRESSION_LEVEL,
    )?))
}
