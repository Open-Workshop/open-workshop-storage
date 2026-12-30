//! Immutable cache packs built from exact ranges of the authoritative S3 objects.
//!
//! Range identity includes the original immutable object and byte positions:
//! a hash of decompressed data alone cannot identify the compressed bytes that
//! an existing tar.zst response and its Range/ETag contract must reproduce.
pub use super::hot_index::Index;
use std::collections::HashMap;

use bytes::{Bytes, BytesMut};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SourceRange {
    pub object_key: String,
    pub offset: u64,
    pub length: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CachedRange {
    pub source: SourceRange,
    pub offset: u64,
    pub length: u64,
    pub sha256: [u8; 32],
}

#[derive(Clone, Debug)]
pub struct CacheHit {
    pub pack_id: uuid::Uuid,
    pub pack_key: Path,
    pub entry: CachedRange,
}

impl CachedRange {
    /// A cache hit must reproduce the exact cold bytes. A short or corrupted
    /// response is a miss; callers can fetch the original range instead.
    pub fn matches(&self, bytes: &[u8]) -> bool {
        u64::try_from(bytes.len()).ok() == Some(self.length)
            && Sha256::digest(bytes).as_slice() == self.sha256
    }
}

/// Read just one cached range. Corruption, truncation and cache outages are
/// treated as misses, never as valid response bytes. The caller still owns
/// the authoritative source range and can fall back to the cold store.
pub async fn read_verified(
    store: &dyn ObjectStore,
    pack_key: &Path,
    entry: &CachedRange,
) -> Option<Bytes> {
    match read_checked(store, pack_key, entry).await {
        ReadResult::Hit(bytes) => Some(bytes),
        ReadResult::Invalid | ReadResult::Unavailable => None,
    }
}

pub enum ReadResult {
    Hit(Bytes),
    Invalid,
    Unavailable,
}

pub async fn read_checked(
    store: &dyn ObjectStore,
    pack_key: &Path,
    entry: &CachedRange,
) -> ReadResult {
    let Some(end) = entry.offset.checked_add(entry.length) else {
        return ReadResult::Invalid;
    };
    match store.get_range(pack_key, entry.offset..end).await {
        Ok(bytes) if entry.matches(&bytes) => ReadResult::Hit(bytes),
        Ok(_) | Err(object_store::Error::NotFound { .. }) => ReadResult::Invalid,
        Err(_) => ReadResult::Unavailable,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PackError {
    #[error("hot pack limit must be positive")]
    InvalidLimit,
    #[error("invalid source range")]
    InvalidRange,
    #[error("range bytes differ from a previous copy of the same source")]
    ConflictingSource,
    #[error("hot pack capacity exceeded")]
    Capacity,
    #[error("cannot seal an empty hot pack")]
    Empty,
}

/// Build in request/selection order, so frequently co-requested frames can be
/// fetched together later. The caller chooses the bound explicitly.
pub struct Builder {
    limit: usize,
    max_entries: usize,
    bytes: BytesMut,
    entries: Vec<CachedRange>,
    by_source: HashMap<SourceRange, usize>,
}

#[derive(Clone)]
pub struct Pack {
    pub bytes: Bytes,
    pub entries: Vec<CachedRange>,
    pub sha256: [u8; 32],
}

/// The key can be recorded in a durable capacity reservation before upload.
/// A key token is consumed on write, so a retry allocates a different key and
/// cleans up the recorded ambiguous write separately.
pub struct NewPackKey {
    id: uuid::Uuid,
    path: Path,
}

impl NewPackKey {
    pub fn allocate(prefix: &Path) -> Self {
        let id = uuid::Uuid::new_v4();
        Self {
            id,
            path: prefix.clone().join(id.to_string()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn id(&self) -> uuid::Uuid {
        self.id
    }
}

/// Allocate a fresh random object key and confirm the object size before a
/// cache index may publish references to it. Some S3-compatible providers do
/// not enforce conditional PUT; the caller cannot choose or reuse a key.
/// The owner must durably record reservations and clean up ambiguous writes.
pub async fn upload_new(
    store: &dyn ObjectStore,
    key: NewPackKey,
    pack: &Pack,
) -> anyhow::Result<Path> {
    let key = key.path;
    store
        .put_opts(
            &key,
            pack.bytes.clone().into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await?;
    let object = store.head(&key).await?;
    if object.size != pack.bytes.len() as u64 {
        anyhow::bail!("hot S3 object has unexpected length");
    }
    Ok(key)
}

impl Builder {
    pub fn new(limit: usize, max_entries: usize) -> Result<Self, PackError> {
        if limit == 0 || max_entries == 0 {
            return Err(PackError::InvalidLimit);
        }
        Ok(Self {
            limit,
            max_entries,
            bytes: BytesMut::new(),
            entries: Vec::new(),
            by_source: HashMap::new(),
        })
    }

    pub fn contains_source(&self, source: &SourceRange) -> bool {
        self.by_source.contains_key(source)
    }

    /// Add a full cold range; this does not read any neighbouring pack bytes.
    /// A failed insert leaves the existing builder untouched.
    pub fn add(&mut self, source: SourceRange, bytes: &[u8]) -> Result<&CachedRange, PackError> {
        if source.object_key.is_empty()
            || source.length == 0
            || source.offset.checked_add(source.length).is_none()
            || u64::try_from(bytes.len()).ok() != Some(source.length)
        {
            return Err(PackError::InvalidRange);
        }
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        if let Some(&index) = self.by_source.get(&source) {
            let previous = &self.entries[index];
            let start = previous.offset as usize;
            let end = start + previous.length as usize;
            if &self.bytes[start..end] != bytes {
                return Err(PackError::ConflictingSource);
            }
            return Ok(previous);
        }
        let end = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or(PackError::Capacity)?;
        if end > self.limit || self.entries.len() >= self.max_entries {
            return Err(PackError::Capacity);
        }
        let entry = CachedRange {
            source: source.clone(),
            offset: self.bytes.len() as u64,
            length: source.length,
            sha256: digest,
        };
        self.bytes.extend_from_slice(bytes);
        self.by_source.insert(source, self.entries.len());
        self.entries.push(entry);
        Ok(&self.entries[self.entries.len() - 1])
    }

    pub fn seal(self) -> Result<Pack, PackError> {
        if self.entries.is_empty() {
            return Err(PackError::Empty);
        }
        let sha256 = Sha256::digest(&self.bytes).into();
        Ok(Pack {
            bytes: self.bytes.freeze(),
            entries: self.entries,
            sha256,
        })
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_hot_pack.rs"]
mod tests;
