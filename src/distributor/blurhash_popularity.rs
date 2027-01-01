use crate::distributor::blurhash_cache::CoverMetadata;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::shared::redis_store::{BlurhashPopularityItem, RedisBackend};

#[derive(Clone)]
pub struct PopularityConfig {
    pub queue_capacity: usize,
    pub max_pending_keys: usize,
    pub batch_size: usize,
    pub max_touches_per_key: u32,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
}

#[derive(Default)]
pub struct PopularityStats {
    pub queued: AtomicU64,
    pub dropped: AtomicU64,
    pub forwarded: AtomicU64,
    pub restored: AtomicU64,
    pub renewed: AtomicU64,
    pub failed: AtomicU64,
}

#[derive(Clone)]
pub struct PopularityReporter {
    sender: mpsc::Sender<(String, CoverMetadata)>,
    pub stats: Arc<PopularityStats>,
}

impl PopularityReporter {
    pub fn start(redis: Arc<RedisBackend>, ttl: u64, config: PopularityConfig) -> Self {
        let (sender, receiver) = mpsc::channel(config.queue_capacity);
        let stats = Arc::new(PopularityStats::default());
        tokio::spawn(run(redis, ttl, receiver, stats.clone(), config));
        Self { sender, stats }
    }

    pub fn record(&self, key: &str, value: &CoverMetadata) {
        if self
            .sender
            .try_send((key.to_owned(), value.clone()))
            .is_ok()
        {
            self.stats.queued.fetch_add(1, Ordering::Relaxed);
        } else {
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn run(
    redis: Arc<RedisBackend>,
    ttl: u64,
    mut receiver: mpsc::Receiver<(String, CoverMetadata)>,
    stats: Arc<PopularityStats>,
    config: PopularityConfig,
) {
    let mut pending: HashMap<String, BlurhashPopularityItem> = HashMap::new();
    let mut interval = tokio::time::interval(Duration::from_secs(config.interval_seconds));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            event = receiver.recv() => match event {
                Some((key, value)) => {
                    if let Some(item) = pending.get_mut(&key) {
                        if item.hits < config.max_touches_per_key { item.hits += 1; }
                        else { stats.dropped.fetch_add(1, Ordering::Relaxed); }
                    } else if pending.len() < config.max_pending_keys {
                        pending.insert(key.clone(), BlurhashPopularityItem { key, value, hits: 1 });
                    } else {
                        stats.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
                None => break,
            },
            _ = interval.tick() => {
                let items: Vec<_> = pending.drain().map(|(_, value)| value).collect();
                for chunk in items.chunks(config.batch_size) {
                    match tokio::time::timeout(Duration::from_secs(config.timeout_seconds), redis.update_blurhash_popularity(chunk, ttl)).await {
                        Ok(Ok(result)) => {
                            stats.forwarded.fetch_add(result.forwarded, Ordering::Relaxed);
                            stats.restored.fetch_add(result.restored, Ordering::Relaxed);
                            stats.renewed.fetch_add(result.renewed, Ordering::Relaxed);
                        }
                        _ => { stats.failed.fetch_add(chunk.len() as u64, Ordering::Relaxed); }
                    }
                }
            }
        }
    }
}
