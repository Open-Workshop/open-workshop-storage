//! Bounded recent-demand admission for hot S3 candidates.
//!
//! This is deliberately independent from physical cache eviction. The caller
//! owns one instance in its cache worker and records successful user requests,
//! not speculative retries or internal warming reads.
use std::time::{Duration, Instant};

use moka::future::Cache;

use crate::distributor::dedup::hot_pack::SourceRange;

#[derive(Clone)]
struct Count {
    started: Instant,
    hits: u64,
}

pub struct Popularity {
    counts: Cache<SourceRange, Count>,
    threshold: u64,
    window: Duration,
}

impl Popularity {
    /// All operational bounds come from the caller's required configuration.
    pub fn new(max_candidates: u64, threshold: u64, window: Duration) -> anyhow::Result<Self> {
        if max_candidates == 0
            || threshold == 0
            || window.is_zero()
            || Instant::now().checked_add(window).is_none()
        {
            anyhow::bail!("hot-cache popularity settings must be positive and representable");
        }
        let counts = Cache::builder()
            .max_capacity(max_candidates)
            .time_to_idle(window)
            .build();
        Ok(Self {
            counts,
            threshold,
            window,
        })
    }

    /// `&mut self` makes increments sequential: repeated concurrent requests
    /// must enter through the single cache worker rather than race a get/put.
    /// Returns true only when demand first reaches the threshold in this window.
    pub async fn observe(&mut self, source: &SourceRange) -> bool {
        let now = Instant::now();
        let old = self
            .counts
            .get(source)
            .await
            .filter(|count| now.duration_since(count.started) < self.window);
        let previous = old.as_ref().map_or(0, |count| count.hits);
        let count = Count {
            started: old.map_or(now, |count| count.started),
            hits: previous.saturating_add(1),
        };
        let promote = previous < self.threshold && count.hits >= self.threshold;
        self.counts.insert(source.clone(), count).await;
        promote
    }

    pub async fn forget(&self, source: &SourceRange) {
        self.counts.invalidate(source).await;
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/dedup_hot_popularity.rs"]
mod tests;
