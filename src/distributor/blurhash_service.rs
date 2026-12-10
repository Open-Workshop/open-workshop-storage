use std::time::Instant;

use serde_json::Value;

use crate::distributor::blurhash_cache::{
    decode_blurhash_cache_value, encode_blurhash_cache_value,
};
use crate::shared::redis_store::BlurhashCacheLookup;
use crate::shared::runtime::AppState;

#[derive(Default)]
pub struct BlurhashOutcome {
    pub value: Option<(String, u32, u32)>,
    pub source: &'static str,
    pub redis_status: &'static str,
    pub local_us: u64,
    pub redis_us: u64,
    pub read_us: u64,
    pub encode_us: u64,
    pub compute_us: u64,
    pub compute_queue_us: u64,
}

/// Look up S3-backed images in the local and Redis caches.
pub(crate) async fn lookup_cache(state: &AppState, cache_key: &str) -> BlurhashOutcome {
    let mut outcome = BlurhashOutcome {
        source: "failed",
        redis_status: "not_checked",
        ..Default::default()
    };
    let started = Instant::now();
    let local = state.read_local_blurhash_cache(cache_key).await;
    outcome.local_us = started.elapsed().as_micros() as u64;
    if let Some(cached) = local {
        outcome.source = "local";
        outcome.value = Some(cached);
        return outcome;
    }
    let started = Instant::now();
    let redis = state.read_blurhash_cache_checked(cache_key).await;
    outcome.redis_us = started.elapsed().as_micros() as u64;
    match redis {
        BlurhashCacheLookup::Hit(cached) => {
            if let Some(result) = cached.as_object().and_then(decode_blurhash_cache_value) {
                state
                    .write_local_blurhash_cache(cache_key, result.clone())
                    .await;
                outcome.redis_status = "hit";
                outcome.source = "redis";
                outcome.value = Some(result);
                return outcome;
            }
            outcome.redis_status = "error";
        }
        BlurhashCacheLookup::Miss => outcome.redis_status = "miss",
        BlurhashCacheLookup::Error => outcome.redis_status = "error",
        BlurhashCacheLookup::Disabled => outcome.redis_status = "disabled",
    }
    outcome
}

pub(crate) async fn store_cache(state: &AppState, cache_key: &str, result: &(String, u32, u32)) {
    let (blurhash, width, height) = result;
    state
        .write_local_blurhash_cache(cache_key, result.clone())
        .await;
    state
        .write_blurhash_cache(
            cache_key,
            Value::Object(encode_blurhash_cache_value(blurhash, *width, *height)),
        )
        .await;
}
