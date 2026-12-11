use super::*;

impl AppState {
    pub async fn read_local_blurhash_cache(&self, cache_key: &str) -> Option<(String, u32, u32)> {
        let Some(cache) = &self.blurhash_cache else {
            return None;
        };
        let result = cache.get(cache_key).await;
        if let (Some(reporter), Some(value)) = (&self.blurhash_popularity, &result) {
            reporter.record(cache_key, value);
        }
        result
    }

    pub fn take_blurhash_popularity_stats(&self) -> [u64; 6] {
        use std::sync::atomic::Ordering;
        let Some(reporter) = &self.blurhash_popularity else {
            return [0; 6];
        };
        let s = &reporter.stats;
        [
            s.queued.swap(0, Ordering::Relaxed),
            s.dropped.swap(0, Ordering::Relaxed),
            s.forwarded.swap(0, Ordering::Relaxed),
            s.restored.swap(0, Ordering::Relaxed),
            s.renewed.swap(0, Ordering::Relaxed),
            s.failed.swap(0, Ordering::Relaxed),
        ]
    }

    pub async fn write_local_blurhash_cache(&self, cache_key: &str, data: (String, u32, u32)) {
        let Some(cache) = &self.blurhash_cache else {
            return;
        };
        cache.insert(cache_key.to_string(), data).await;
    }

    /// Flush Moka's deferred accounting without delaying a user request.
    pub async fn maintain_local_blurhash_cache(&self) {
        if let Some(cache) = &self.blurhash_cache {
            cache.run_pending_tasks().await;
        }
    }

    /// Moka maintains its entry count asynchronously, so this is an estimate.
    pub fn local_blurhash_cache_entries(&self) -> u64 {
        self.blurhash_cache.as_ref().map_or(0, Cache::entry_count)
    }

    pub fn local_blurhash_cache_weight_bytes(&self) -> u64 {
        self.blurhash_cache.as_ref().map_or(0, Cache::weighted_size)
    }

    pub async fn read_blurhash_cache(&self, cache_key: &str) -> Option<Value> {
        let redis = self.blurhash_redis_backend.as_ref()?;
        redis.read_blurhash_cache(cache_key).await
    }

    pub async fn read_blurhash_cache_checked(&self, cache_key: &str) -> BlurhashCacheLookup {
        match &self.blurhash_redis_backend {
            Some(redis) => redis.read_blurhash_cache_checked(cache_key).await,
            None => BlurhashCacheLookup::Disabled,
        }
    }

    pub async fn write_blurhash_cache(&self, cache_key: &str, data: Value) {
        let Some(redis) = &self.blurhash_redis_backend else {
            return;
        };
        redis
            .write_blurhash_cache(cache_key, &data, self.config.blurhash_cache_ttl_seconds)
            .await;
    }
}
