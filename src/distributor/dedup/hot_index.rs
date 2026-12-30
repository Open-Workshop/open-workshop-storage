//! Hot placements for the current writer. Readers only copy candidates for
//! their next range, so no download can pin a previous catalogue.
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use object_store::path::Path;
use uuid::Uuid;

use super::hot_pack::{CacheHit, CachedRange, Pack, PackError, SourceRange};

pub struct Index {
    data: RwLock<Entries>,
    max_hits_per_range: usize,
    max_entries: usize,
}

#[derive(Default)]
struct Entries {
    by_object: HashMap<String, Vec<Placement>>,
    count: usize,
}

#[derive(Debug)]
pub(super) struct Location {
    pub id: Uuid,
    pub key: Path,
}

#[derive(Clone, Debug)]
pub(super) struct Placement {
    pub source_offset: u64,
    pub length: u64,
    pub offset: u64,
    pub sha256: [u8; 32],
    pub pack: Arc<Location>,
}

impl Placement {
    fn key(&self) -> (u64, u64) {
        (self.source_offset, self.length)
    }

    fn from_entry(entry: &CachedRange, pack: Arc<Location>) -> Result<Self, PackError> {
        let source = &entry.source;
        if source.object_key.is_empty()
            || source.object_key.len() > 1024
            || pack.key.as_ref().len() > 1024
            || source.length == 0
            || entry.length != source.length
            || source.offset.checked_add(source.length).is_none()
            || entry.offset.checked_add(entry.length).is_none()
        {
            return Err(PackError::InvalidRange);
        }
        Ok(Self {
            source_offset: source.offset,
            length: source.length,
            offset: entry.offset,
            sha256: entry.sha256,
            pack,
        })
    }
}

impl Entries {
    fn insert(&mut self, source: &str, item: Placement, limit: usize) -> Result<(), PackError> {
        let bucket = if let Some(bucket) = self.by_object.get_mut(source) {
            bucket
        } else {
            if self.count >= limit {
                return Err(PackError::Capacity);
            }
            self.by_object.entry(source.to_owned()).or_default()
        };
        match bucket.binary_search_by_key(&item.key(), Placement::key) {
            Ok(pos) => bucket[pos] = item,
            Err(_) if self.count >= limit => return Err(PackError::Capacity),
            Err(pos) => {
                bucket.insert(pos, item);
                self.count += 1;
            }
        }
        Ok(())
    }

    fn find(&self, source: &SourceRange) -> Option<&Placement> {
        let bucket = self.by_object.get(&source.object_key)?;
        let pos = bucket
            .binary_search_by_key(&(source.offset, source.length), Placement::key)
            .ok()?;
        bucket.get(pos)
    }

    fn remove(&mut self, id: Uuid, source: &SourceRange) {
        let Some(bucket) = self.by_object.get_mut(&source.object_key) else {
            return;
        };
        let Ok(pos) = bucket.binary_search_by_key(&(source.offset, source.length), Placement::key)
        else {
            return;
        };
        // A mapping can be moved to another pack before the old one is deleted.
        if bucket[pos].pack.id != id {
            return;
        }
        bucket.remove(pos);
        self.count -= 1;
        if bucket.is_empty() {
            self.by_object.remove(&source.object_key);
        } else if bucket.capacity() > 4 * bucket.len().max(4) {
            bucket.shrink_to_fit();
        }
    }
}

impl Index {
    pub fn new(max_hits_per_range: usize, max_entries: usize) -> Result<Self, PackError> {
        if max_hits_per_range == 0 || max_entries == 0 {
            return Err(PackError::InvalidLimit);
        }
        Ok(Self {
            data: RwLock::default(),
            max_hits_per_range,
            max_entries,
        })
    }

    pub fn insert(&mut self, hit: CacheHit) -> Result<(), PackError> {
        self.insert_entry(
            &hit.entry,
            Arc::new(Location {
                id: hit.pack_id,
                key: hit.pack_key,
            }),
        )
    }

    pub(super) fn insert_entry(
        &mut self,
        entry: &CachedRange,
        pack: Arc<Location>,
    ) -> Result<(), PackError> {
        let item = Placement::from_entry(entry, pack)?;
        self.data
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .insert(&entry.source.object_key, item, self.max_entries)
    }

    pub fn get(&self, source: &SourceRange) -> Option<CacheHit> {
        let data = self.data.read().ok()?;
        let item = data.find(source)?;
        Some(CacheHit {
            pack_id: item.pack.id,
            pack_key: item.pack.key.clone(),
            entry: CachedRange {
                source: source.clone(),
                length: item.length,
                offset: item.offset,
                sha256: item.sha256,
            },
        })
    }

    pub(super) fn contains(&self, source: &SourceRange) -> bool {
        self.data
            .read()
            .is_ok_and(|data| data.find(source).is_some())
    }

    pub(super) fn range(&self, key: &str, start: u64, end: u64) -> Option<Vec<Placement>> {
        let data = self.data.read().ok()?;
        let items = data.by_object.get(key)?;
        let first = items.partition_point(|item| item.source_offset < start);
        let last = items
            .partition_point(|item| item.source_offset < end)
            .min(first.saturating_add(self.max_hits_per_range));
        (first < last).then(|| items[first..last].to_vec())
    }

    pub fn len(&self) -> usize {
        self.data.read().map_or(0, |data| data.count)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The ledger has already checked pack integrity and source uniqueness.
    /// Preflight the full change before making any part visible to readers.
    pub(super) fn publish(&self, id: Uuid, key: Path, pack: &Pack) -> Result<(), PackError> {
        let location = Arc::new(Location { id, key });
        let items = pack
            .entries
            .iter()
            .map(|e| Placement::from_entry(e, location.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let added = pack
            .entries
            .iter()
            .filter(|e| data.find(&e.source).is_none())
            .count();
        if data.count.saturating_add(added) > self.max_entries {
            return Err(PackError::Capacity);
        }
        for (entry, item) in pack.entries.iter().zip(items) {
            data.insert(&entry.source.object_key, item, self.max_entries)?;
        }
        Ok(())
    }

    pub(super) fn remove_pack(&self, id: Uuid, sources: &[SourceRange]) {
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        for source in sources {
            data.remove(id, source)
        }
    }

    pub(super) fn reset(&self) {
        self.replace_data(Entries::default());
    }

    pub(super) fn restore(&self, next: Self) {
        self.replace_data(next.data.into_inner().unwrap_or_else(|e| e.into_inner()));
    }

    fn replace_data(&self, next: Entries) {
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let old = std::mem::replace(&mut *data, next);
        drop(data);
        drop(old);
    }
}
