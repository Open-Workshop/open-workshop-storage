//! Completed immutable reads. In-flight buffers are charged to the separate
//! read-ahead / prefetch budgets. One mutex protects both queues and their sum.
use super::shared_ranges::Key;
use bytes::Bytes;
use hashlink::LinkedHashMap;
use std::time::{Duration, Instant};

// Bound metadata too, even for streams of tiny ranges. Recently evicted keys
// carry no payload and give a second access a chance to enter the protected set.
const MAX_ENTRIES: usize = 16_384;
const MAX_RECENT: usize = MAX_ENTRIES / 2;

#[derive(Debug, Default)]
struct Queue {
    entries: LinkedHashMap<Key, (Bytes, Instant)>,
    bytes: usize,
}

impl Queue {
    fn push(&mut self, key: Key, value: Bytes, now: Instant) {
        self.bytes += value.len();
        if let Some((old, _)) = self.entries.insert(key, (value, now)) {
            self.bytes -= old.len();
        }
    }

    fn remove(&mut self, key: &Key) -> Option<Bytes> {
        let (bytes, _) = self.entries.remove(key)?;
        self.bytes -= bytes.len();
        Some(bytes)
    }

    fn pop(&mut self) -> Option<(Key, Bytes)> {
        let (key, (bytes, _)) = self.entries.pop_front()?;
        self.bytes -= bytes.len();
        Some((key, bytes))
    }

    fn expire(&mut self, now: Instant, idle: Duration) {
        while self
            .entries
            .front()
            .is_some_and(|(_, (_, at))| now.duration_since(*at) >= idle)
        {
            self.pop();
        }
    }
}

#[derive(Debug)]
pub(super) struct RangeCache {
    first: Queue,
    protected: Queue,
    recent: LinkedHashMap<Key, Instant>,
    limit: usize,
    idle: Duration,
}

impl RangeCache {
    pub fn new(limit: usize, idle: Duration) -> Self {
        Self {
            first: Queue::default(),
            protected: Queue::default(),
            recent: LinkedHashMap::new(),
            limit,
            idle,
        }
    }

    pub fn bytes(&self) -> usize {
        self.first.bytes + self.protected.bytes
    }

    pub fn usage(&mut self) -> (usize, usize) {
        self.expire(Instant::now());
        (self.bytes(), self.limit)
    }

    pub fn clear(&mut self) {
        *self = Self::new(self.limit, self.idle);
    }

    pub fn invalidate(&mut self, key: &Key) {
        self.first.remove(key);
        self.protected.remove(key);
        self.recent.remove(key);
    }

    fn expire(&mut self, now: Instant) {
        self.first.expire(now, self.idle);
        self.protected.expire(now, self.idle);
    }

    fn protected_limit(&self) -> usize {
        self.limit * 3 / 4
    }

    /// Keep a quarter of the budget open to new reads when the hot set is full.
    /// A single large range may still occupy the entire budget.
    fn admit(&mut self, key: Key, value: Bytes, repeated: bool, now: Instant) {
        let target = self.protected_limit();
        if repeated && value.len() <= target {
            while self.protected.bytes + value.len() > target {
                let Some((k, b)) = self.protected.pop() else {
                    break;
                };
                self.first.push(k, b, now);
            }
            self.protected.push(key, value, now);
        } else {
            self.first.push(key, value, now);
        }
    }

    pub fn get(&mut self, key: &Key, consumer: bool) -> Option<Bytes> {
        let now = Instant::now();
        self.expire(now);
        // Background promotion must not turn a single HTTP access into two.
        if !consumer {
            return self
                .protected
                .entries
                .get(key)
                .or_else(|| self.first.entries.get(key))
                .map(|(b, _)| b.clone());
        }
        if let Some((value, at)) = self.protected.entries.to_back(key) {
            *at = now;
            return Some(value.clone());
        }
        let bytes = self.first.remove(key)?;
        self.admit(key.clone(), bytes.clone(), true, now);
        Some(bytes)
    }

    pub fn insert(&mut self, key: Key, bytes: Bytes) {
        if bytes.is_empty() || bytes.len() > self.limit {
            return;
        }
        let now = Instant::now();
        self.expire(now);
        let repeated = self
            .recent
            .remove(&key)
            .is_some_and(|at| now.duration_since(at) < self.idle);
        self.first.remove(&key);
        self.protected.remove(&key);
        while self.bytes() + bytes.len() > self.limit
            || self.first.entries.len() + self.protected.entries.len() >= MAX_ENTRIES
        {
            let Some((victim, _)) = self.first.pop().or_else(|| self.protected.pop()) else {
                return;
            };
            if self.recent.len() >= MAX_RECENT {
                self.recent.pop_front();
            }
            self.recent.insert(victim, now);
        }
        // A history hit means the data has already been evicted once. It
        // may fill unused protected space, but must not displace a resident
        // hit. Otherwise a cyclic scan larger than the cache churns both
        // queues in order. A hit in the first queue can always promote.
        let protect = repeated && self.protected.bytes + bytes.len() <= self.protected_limit();
        self.admit(key, bytes, protect, now);
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/range_cache.rs"]
mod tests;
