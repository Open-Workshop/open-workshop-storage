//! BlurHash generation for whole files in S3, retaining local and Redis caches.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::Extension,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::{stream, StreamExt};
use object_store::{path::Path, ObjectStoreExt};
use opentelemetry::{
    global,
    trace::{FutureExt, TraceContextExt, Tracer},
    Context, KeyValue,
};
use sha2::{Digest, Sha256};

use crate::distributor::{
    blurhash_cache::{build_blurhash_cache_key, CoverMetadata},
    blurhash_service::{lookup_cache, store_cache, BlurhashOutcome},
    dedup::{catalog::WholeObject, reader::Reader, whole},
    requests::{
        normalize_blurhash_target, BlurhashBatchRequest, BlurhashBatchResponse, BlurhashItemRead,
    },
};
use crate::shared::{access_client, runtime::AppState};

async fn compute(
    state: Arc<AppState>,
    reader: Arc<Reader>,
    object: WholeObject,
) -> BlurhashOutcome {
    let Ok((components_x, components_y)) = state.config.blurhash_components() else {
        return BlurhashOutcome::default();
    };
    let Ok(max_dimension) = state.config.blurhash_image_dimension() else {
        return BlurhashOutcome::default();
    };
    let max_decoded_pixels = state.config.blurhash_max_decoded_pixels;
    let digest: String = object.sha256.iter().map(|b| format!("{b:02x}")).collect();
    let cache_key = build_blurhash_cache_key(
        &format!("s3-sha256:{digest}"),
        0,
        object.size,
        components_x,
        components_y,
        max_dimension,
    );
    let mut outcome = lookup_cache(&state, &cache_key).await;
    if outcome.value.is_some() {
        return outcome;
    }
    if object.size == 0 || object.size > reader.max_blurhash_bytes {
        return outcome;
    }
    let queued = Instant::now();
    let flight = state.blurhash_flights.acquire(&cache_key);
    let (mut shared, waited_for_key) = match flight.calculation.try_lock() {
        Ok(shared) => (shared, false),
        Err(_) => (flight.calculation.lock().await, true),
    };
    if let Some(value) = shared.as_ref() {
        outcome.compute_queue_us = queued.elapsed().as_micros() as u64;
        // This request waited for a calculation, rather than a pre-existing cache hit.
        outcome.source = "computed";
        outcome.value = Some(value.clone());
        return outcome;
    }
    let (permit, waited_for_slot) = match state.blurhash_compute_limit.clone().try_acquire_owned() {
        Ok(permit) => (permit, false),
        Err(tokio::sync::TryAcquireError::Closed) => return outcome,
        Err(tokio::sync::TryAcquireError::NoPermits) => {
            let Ok(permit) = state.blurhash_compute_limit.clone().acquire_owned().await else {
                return outcome;
            };
            (permit, true)
        }
    };
    if waited_for_key || waited_for_slot {
        let mut rechecked = lookup_cache(&state, &cache_key).await;
        if rechecked.value.is_some() {
            rechecked.compute_queue_us = queued.elapsed().as_micros() as u64;
            return rechecked;
        }
    }
    outcome.compute_queue_us = queued.elapsed().as_micros() as u64;
    let compute_started = Instant::now();
    let started = Instant::now();
    let bytes = reader
        .store
        .get_range(&Path::from(object.key), 0..object.size)
        .await;
    outcome.read_us = started.elapsed().as_micros() as u64;
    let Ok(bytes) = bytes else {
        super::observability::read("blurhash", "primary", "error", 0, started.elapsed());
        return outcome;
    };
    if bytes.len() as u64 != object.size {
        super::observability::read("blurhash", "primary", "invalid", 0, started.elapsed());
        return outcome;
    }
    super::observability::read(
        "blurhash",
        "primary",
        "success",
        bytes.len() as u64,
        started.elapsed(),
    );
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let encode_started = Instant::now();
        let result = if Sha256::digest(&bytes).as_slice() == object.sha256 {
            crate::shared::images::image_bytes_to_blurhash_bounded(
                &bytes,
                components_x,
                components_y,
                max_dimension,
                max_decoded_pixels,
            )
            .ok()
            .and_then(|(blurhash, width, height)| {
                let reader = image_webp::WebPDecoder::new(std::io::Cursor::new(&bytes)).ok()?;
                Some(CoverMetadata {
                    blurhash,
                    width,
                    height,
                    animated: reader.is_animated(),
                })
            })
        } else {
            None
        };
        (result, encode_started.elapsed().as_micros() as u64)
    })
    .await;
    outcome.compute_us = compute_started.elapsed().as_micros() as u64;
    let Ok((Some(value), encode_us)) = result else {
        return outcome;
    };
    outcome.encode_us = encode_us;
    *shared = Some(value.clone());
    store_cache(&state, &cache_key, &value).await;
    outcome.source = "computed";
    outcome.value = Some(value);
    outcome
}

/// Returns placeholders in input order. Hidden/missing/invalid images never
/// disclose a hash; Access or catalog outages fail the request explicitly.
pub async fn blurhashes(
    Extension(state): Extension<Arc<AppState>>,
    Extension(reader): Extension<Arc<Reader>>,
    headers: HeaderMap,
    Json(payload): Json<BlurhashBatchRequest>,
) -> Response {
    let request_started = Instant::now();
    if payload.paths.len() > state.config.blurhash_max_images {
        return (StatusCode::PAYLOAD_TOO_LARGE, "Too many images").into_response();
    }
    let root = Context::current();
    let tracer = global::tracer("open-workshop-storage.blurhash");
    let span = tracer.start_with_context("Blurhash: cache and generate", &root);
    let context = root.with_span(span);
    let requested = payload.paths.len();
    let prepare_started = Instant::now();
    let parsed: Vec<_> = payload
        .paths
        .iter()
        .map(|raw| {
            normalize_blurhash_target(raw).and_then(|(kind, path)| whole::classify(&kind, &path))
        })
        .collect();
    let owners: HashSet<_> = parsed
        .iter()
        .filter_map(|v| v.as_ref().and_then(|(_, owner)| *owner))
        .collect();
    let owners: Vec<_> = owners.into_iter().collect();
    let rights = match access_client::resolve_resource_visibility_batch(
        &headers,
        &owners,
        &state.config.access_service_url,
        state.config.access_service_timeout_seconds,
    )
    .with_context(context.clone())
    .await
    {
        Ok(rights) => rights,
        Err(_) => {
            context.span().end();
            return super::http::unavailable("access", "Access service unavailable");
        }
    };
    let authorized: Vec<_> = parsed
        .into_iter()
        .map(|entry| {
            entry.and_then(|(key, owner)| {
                if owner.is_none_or(|value| rights.get(&value) == Some(&true)) {
                    Some(key)
                } else {
                    None
                }
            })
        })
        .collect();
    let keys: Vec<String> = authorized
        .iter()
        .flatten()
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let objects = match reader
        .catalog
        .whole_many(&keys)
        .with_context(context.clone())
        .await
    {
        Ok(objects) => objects,
        Err(err) => {
            tracing::error!(error = %err, "blurhash catalog read failed");
            context.span().end();
            return super::http::unavailable("image_catalog", "Image catalog unavailable");
        }
    };
    let prepare_us = prepare_started
        .elapsed()
        .as_micros()
        .min(u128::from(u64::MAX)) as u64;
    let mut unique: HashMap<[u8; 32], WholeObject> = HashMap::new();
    for object in objects.values() {
        if unique
            .get(&object.sha256)
            .is_some_and(|existing| existing.size != object.size)
        {
            tracing::error!("whole-file catalog has inconsistent sizes for one digest");
            context.span().end();
            return super::http::unavailable("image_size", "Image catalog unavailable");
        }
        unique
            .entry(object.sha256)
            .or_insert_with(|| object.clone());
    }
    let computed = stream::iter(unique.into_values())
        .map(|object| {
            let state = state.clone();
            let reader = reader.clone();
            async move {
                let digest = object.sha256;
                (digest, compute(state, reader, object).await)
            }
        })
        .buffer_unordered(state.config.blurhash_metadata_concurrency)
        .collect::<Vec<_>>()
        .with_context(context.clone())
        .await;
    let local = computed
        .iter()
        .filter(|(_, out)| out.source == "local")
        .count();
    let redis = computed
        .iter()
        .filter(|(_, out)| out.source == "redis")
        .count();
    let generated = computed
        .iter()
        .filter(|(_, out)| out.source == "computed")
        .count();
    let failed = computed
        .iter()
        .filter(|(_, out)| out.source == "failed")
        .count();
    super::observability::blurhash(local, redis, generated, failed, request_started.elapsed());
    for (name, value) in [
        ("ow.blurhash.requested", requested),
        ("ow.blurhash.unique", computed.len()),
        ("ow.blurhash.local_hits", local),
        ("ow.blurhash.redis_hits", redis),
        ("ow.blurhash.generated", generated),
        ("ow.blurhash.failed", failed),
        (
            "ow.blurhash.invalid",
            authorized
                .iter()
                .filter(|k| k.as_ref().is_none_or(|key| !objects.contains_key(key)))
                .count(),
        ),
    ] {
        context
            .span()
            .set_attribute(KeyValue::new(name, value as i64));
    }
    let span = context.span();
    span.set_attribute(KeyValue::new(
        "ow.blurhash.cache_policy",
        if state.config.blurhash_cache_size == 0 || state.config.blurhash_cache_max_bytes == 0 {
            "disabled"
        } else {
            "moka_tinylfu"
        },
    ));
    let popularity = state.take_blurhash_popularity_stats();
    for (name, value) in [
        ("ow.blurhash.prepare_us", prepare_us),
        (
            "ow.blurhash.local_lookup_us_sum",
            computed
                .iter()
                .map(|(_, v)| v.local_us)
                .fold(0, u64::saturating_add),
        ),
        (
            "ow.blurhash.redis_lookup_us_sum",
            computed
                .iter()
                .map(|(_, v)| v.redis_us)
                .fold(0, u64::saturating_add),
        ),
        (
            "ow.blurhash.read_us_sum",
            computed
                .iter()
                .map(|(_, v)| v.read_us)
                .fold(0, u64::saturating_add),
        ),
        (
            "ow.blurhash.encode_us_sum",
            computed
                .iter()
                .map(|(_, v)| v.encode_us)
                .fold(0, u64::saturating_add),
        ),
        (
            "ow.blurhash.redis_misses",
            computed
                .iter()
                .filter(|(_, out)| out.redis_status == "miss")
                .count() as u64,
        ),
        (
            "ow.blurhash.redis_errors",
            computed
                .iter()
                .filter(|(_, out)| out.redis_status == "error")
                .count() as u64,
        ),
        (
            "ow.blurhash.redis_disabled",
            computed
                .iter()
                .filter(|(_, out)| out.redis_status == "disabled")
                .count() as u64,
        ),
        (
            "ow.blurhash.local_entries_estimate",
            state.local_blurhash_cache_entries(),
        ),
        (
            "ow.blurhash.local_capacity",
            state.config.blurhash_cache_size as u64,
        ),
        (
            "ow.blurhash.local_weight_bytes_estimate",
            state.local_blurhash_cache_weight_bytes(),
        ),
        (
            "ow.blurhash.local_budget_bytes",
            state.config.blurhash_cache_max_bytes as u64,
        ),
        ("ow.blurhash.popularity_queued", popularity[0]),
        ("ow.blurhash.popularity_dropped", popularity[1]),
        ("ow.blurhash.popularity_forwarded", popularity[2]),
        ("ow.blurhash.popularity_restored", popularity[3]),
        ("ow.blurhash.popularity_renewed", popularity[4]),
        ("ow.blurhash.popularity_failed", popularity[5]),
        (
            "ow.blurhash.read_us_max",
            computed.iter().map(|(_, v)| v.read_us).max().unwrap_or(0),
        ),
        (
            "ow.blurhash.encode_us_max",
            computed.iter().map(|(_, v)| v.encode_us).max().unwrap_or(0),
        ),
        (
            "ow.blurhash.compute_us_max",
            computed
                .iter()
                .map(|(_, v)| v.compute_us)
                .max()
                .unwrap_or(0),
        ),
        (
            "ow.blurhash.compute_queue_us_max",
            computed
                .iter()
                .map(|(_, v)| v.compute_queue_us)
                .max()
                .unwrap_or(0),
        ),
    ] {
        span.set_attribute(KeyValue::new(name, value.min(i64::MAX as u64) as i64));
    }
    let results: HashMap<_, _> = computed
        .into_iter()
        .map(|(digest, outcome)| (digest, outcome.value))
        .collect();
    let items = payload
        .paths
        .into_iter()
        .zip(authorized)
        .map(|(path, key)| {
            let value = key
                .and_then(|key| objects.get(&key))
                .and_then(|object| results.get(&object.sha256))
                .and_then(|v| v.clone());
            BlurhashItemRead {
                path,
                width: value.as_ref().map(|v| v.width),
                height: value.as_ref().map(|v| v.height),
                animated: value.as_ref().map(|v| v.animated),
                blurhash: value.map(|v| v.blurhash),
            }
        })
        .collect();
    context.span().end();
    Json(BlurhashBatchResponse { items }).into_response()
}
