//! Low-cardinality metrics for actual S3 reads, independent of trace sampling.
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    },
    time::Duration,
};

use opentelemetry::{
    global,
    metrics::{Counter, Gauge, Histogram},
    KeyValue,
};

pub fn blurhash_metrics_snapshot_interval(
    endpoint: Option<&str>,
    configured: Option<&str>,
) -> anyhow::Result<Option<Duration>> {
    if endpoint.is_none_or(str::is_empty) {
        return Ok(None);
    }
    let seconds: u64 = configured
        .ok_or_else(|| {
            anyhow::anyhow!(
                "OW_DISTRIBUTOR_METRICS_SNAPSHOT_SECONDS is required when exporting metrics"
            )
        })?
        .parse()
        .map_err(|_| {
            anyhow::anyhow!("OW_DISTRIBUTOR_METRICS_SNAPSHOT_SECONDS must be an integer")
        })?;
    if !(1..=86_400).contains(&seconds) {
        anyhow::bail!("OW_DISTRIBUTOR_METRICS_SNAPSHOT_SECONDS must be between 1 and 86400");
    }
    Ok(Some(Duration::from_secs(seconds)))
}

/// Observe the per-process cache even when no requests arrive. Weak references
/// prevent the SDK's callbacks and maintenance task from retaining application state.
pub fn register_blurhash_cache_metrics(
    state: &std::sync::Arc<crate::shared::runtime::AppState>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    let meter = global::meter("open-workshop-storage.distributor");
    let state_ref = std::sync::Arc::downgrade(state);
    meter
        .u64_observable_gauge("ow.blurhash.local_cache.entries")
        .with_description("Estimated local BlurHash cache entries")
        .with_callback(move |observer| {
            if let Some(state) = state_ref.upgrade() {
                observer.observe(state.local_blurhash_cache_entries(), &[]);
            }
        })
        .build();
    let state_ref = std::sync::Arc::downgrade(state);
    meter
        .u64_observable_gauge("ow.blurhash.local_cache.capacity")
        .with_description("Configured local BlurHash cache entry limit")
        .with_callback(move |observer| {
            if let Some(state) = state_ref.upgrade() {
                observer.observe(state.config.blurhash_cache_size as u64, &[]);
            }
        })
        .build();
    let state_ref = std::sync::Arc::downgrade(state);
    meter
        .u64_observable_gauge("ow.blurhash.local_cache.bytes")
        .with_description("Estimated local BlurHash cache weight, not process RSS")
        .with_unit("By")
        .with_callback(move |observer| {
            if let Some(state) = state_ref.upgrade() {
                observer.observe(state.local_blurhash_cache_weight_bytes(), &[]);
            }
        })
        .build();
    let state_ref = std::sync::Arc::downgrade(state);
    meter
        .u64_observable_gauge("ow.blurhash.local_cache.max_bytes")
        .with_description("Configured local BlurHash cache byte budget")
        .with_unit("By")
        .with_callback(move |observer| {
            if let Some(state) = state_ref.upgrade() {
                observer.observe(state.config.blurhash_cache_max_bytes as u64, &[]);
            }
        })
        .build();
    let state_ref = std::sync::Arc::downgrade(state);
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            timer.tick().await;
            let Some(state) = state_ref.upgrade() else {
                break;
            };
            state.maintain_local_blurhash_cache().await;
        }
    })
}

struct Instruments {
    reads: Counter<u64>,
    bytes: Counter<u64>,
    duration: Histogram<f64>,
    events_dropped: Counter<u64>,
    deliveries: Counter<u64>,
    integrity_failures: Counter<u64>,
    integrity_samples: Counter<u64>,
    s3_idle_timeouts: Counter<u64>,
    prefetch_events: Counter<u64>,
    prefetch_bytes: Counter<u64>,
    lookahead_ranges: Counter<u64>,
    lookahead_bytes: Counter<u64>,
    blurhash_images: Counter<u64>,
    blurhash_requests: Counter<u64>,
    blurhash_duration: Histogram<f64>,
    hot_bytes: Gauge<u64>,
    hot_packs: Gauge<u64>,
    hot_capacity: Gauge<u64>,
    hot_queue: Gauge<u64>,
    hot_entries: Gauge<u64>,
    hot_update: Histogram<f64>,
    promotion_reads: Counter<u64>,
    unavailable: Counter<u64>,
}

fn instruments() -> &'static Instruments {
    static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();
    INSTRUMENTS.get_or_init(|| {
        let meter = global::meter("open-workshop-storage.distributor");
        meter.u64_observable_gauge("ow.storage.read_ahead.resident").with_description("Range bytes held by active responses; shared payloads may be counted multiple times, excludes the shared cache").with_unit("By").with_callback(|observer| {
            observer.observe(LOOKAHEAD_RESIDENT.load(Ordering::Relaxed), &[]);
        }).build();
        meter.u64_observable_gauge("ow.storage.read_ahead.capacity").with_description("Process-wide read-ahead reservation budget").with_unit("By").with_callback(|observer| {
            let capacity = LOOKAHEAD_CAPACITY.load(Ordering::Relaxed);
            if capacity != 0 { observer.observe(capacity, &[]); }
        }).build();
        Instruments {
            reads: meter.u64_counter("ow.storage.s3.reads").with_description("S3 range read attempts").build(),
            bytes: meter.u64_counter("ow.storage.s3.read.bytes").with_description("Bytes from complete S3 range reads").with_unit("By").build(),
            duration: meter.f64_histogram("ow.storage.s3.read.duration").with_description("S3 range read duration").with_unit("ms").build(),
            events_dropped: meter.u64_counter("ow.storage.hot_cache.events.dropped").with_description("Hot cache bookkeeping events that could not be queued").build(),
            deliveries: meter.u64_counter("ow.storage.resource.deliveries").with_description("Resource responses by delivery method; redirects do not measure subsequent client downloads").build(),
            integrity_failures: meter.u64_counter("ow.storage.chunk.integrity_failures").with_description("Archive chunk verification failures during downloads").build(),
            integrity_samples: meter.u64_counter("ow.storage.chunk.integrity_samples").with_description("Chunks selected or skipped for integrity verification").build(),
            s3_idle_timeouts: meter.u64_counter("ow.storage.s3.idle_timeouts").with_description("Primary S3 attempts interrupted for lack of progress").build(),
            prefetch_events: meter.u64_counter("ow.storage.prefetch.events").with_description("Predictive cache events by outcome").build(),
            prefetch_bytes: meter.u64_counter("ow.storage.prefetch.bytes").with_description("Predictive cache traffic by outcome").with_unit("By").build(),
            lookahead_ranges: meter.u64_counter("ow.storage.read_ahead.ranges").with_description("Buffered physical range fetches and logical range outputs").build(),
            lookahead_bytes: meter.u64_counter("ow.storage.read_ahead.bytes").with_description("Bytes fetched, emitted to HTTP, or left unused in read-ahead buffers").with_unit("By").build(),
            blurhash_images: meter.u64_counter("ow.blurhash.images").with_description("Unique image outcomes per completed BlurHash request").build(),
            blurhash_requests: meter.u64_counter("ow.blurhash.requests").with_description("Completed BlurHash batches by outcome").build(),
            blurhash_duration: meter.f64_histogram("ow.blurhash.request.duration").with_description("Completed BlurHash batch request duration").with_unit("ms").build(),
            hot_bytes: meter.u64_gauge("ow.storage.hot_cache.bytes").with_description("Reserved hot-cache pack bytes by state").with_unit("By").build(),
            hot_packs: meter.u64_gauge("ow.storage.hot_cache.packs").with_description("Hot-cache packs by state").build(),
            hot_capacity: meter.u64_gauge("ow.storage.hot_cache.capacity").with_description("Configured hot-cache capacity").with_unit("By").build(),
            hot_queue: meter.u64_gauge("ow.storage.hot_cache.queue").with_description("Events awaiting processing by the hot cache writer").build(),
            hot_entries: meter.u64_gauge("ow.storage.hot_cache.index.entries").with_description("Live hot range placements in this process").build(),
            hot_update: meter.f64_histogram("ow.storage.hot_cache.index.duration").with_description("Time to load or apply hot range placements").with_unit("ms").build(),
            promotion_reads: meter.u64_counter("ow.storage.hot_cache.promotion_reads").with_description("Completed range availability when processing promotion events").build(),
            unavailable: meter.u64_counter("ow.storage.distributor.unavailable").with_description("Distributor HTTP 503 responses by failure stage").build(),
        }
    })
}

pub(super) fn s3_idle_timeout(stage: &'static str) {
    instruments()
        .s3_idle_timeouts
        .add(1, &[KeyValue::new("stage", stage)]);
}

pub(super) fn prefetch(kind: &'static str, bytes: u64) {
    let instruments = instruments();
    let attributes = [KeyValue::new("kind", kind)];
    instruments.prefetch_events.add(1, &attributes);
    if bytes != 0 {
        instruments.prefetch_bytes.add(bytes, &attributes);
    }
}

pub(super) fn lookahead_fetched(bytes: u64, loaded: bool) {
    let m = instruments();
    LOOKAHEAD_RESIDENT.fetch_add(bytes, Ordering::Relaxed);
    let kind = if loaded { "fetched" } else { "shared" };
    m.lookahead_ranges.add(1, &[KeyValue::new("kind", kind)]);
    m.lookahead_bytes.add(bytes, &[KeyValue::new("kind", kind)]);
}

pub(super) fn lookahead_served(bytes: u64, reused: bool) {
    let m = instruments();
    m.lookahead_ranges.add(
        1,
        &[KeyValue::new(
            "kind",
            if reused { "reused" } else { "served" },
        )],
    );
    m.lookahead_bytes
        .add(bytes, &[KeyValue::new("kind", "emitted")]);
}

static LOOKAHEAD_RESIDENT: AtomicU64 = AtomicU64::new(0);
static LOOKAHEAD_CAPACITY: AtomicU64 = AtomicU64::new(0);

pub(super) fn lookahead_capacity(bytes: u64) {
    instruments();
    LOOKAHEAD_CAPACITY.store(bytes, Ordering::Relaxed);
}

pub(super) fn lookahead_released(bytes: u64, unused: u64) {
    let m = instruments();
    m.lookahead_bytes
        .add(unused, &[KeyValue::new("kind", "unused")]);
    LOOKAHEAD_RESIDENT.fetch_sub(bytes, Ordering::Relaxed);
}

pub(super) fn range_cache_gauges(cache: &std::sync::Arc<super::shared_ranges::SharedRanges>) {
    let cache = std::sync::Arc::downgrade(cache);
    global::meter("open-workshop-storage.distributor")
        .u64_observable_gauge("ow.storage.shared_ranges.bytes")
        .with_description("Completed range payload bytes held in the local cache")
        .with_unit("By")
        .with_callback(move |observer| {
            if let Some(cache) = cache.upgrade() {
                let (used, limit) = cache.usage();
                observer.observe(used as u64, &[KeyValue::new("kind", "cached")]);
                observer.observe(limit as u64, &[KeyValue::new("kind", "capacity")]);
            }
        })
        .build();
}

pub(super) fn index_update(kind: &'static str, elapsed: Duration, success: bool) {
    instruments().hot_update.record(
        elapsed.as_secs_f64() * 1000.0,
        &[
            KeyValue::new("kind", kind),
            KeyValue::new("outcome", if success { "ok" } else { "error" }),
        ],
    );
}

pub(super) fn hot_writer(entries: usize, queued: usize) {
    let m = instruments();
    m.hot_entries.record(entries as u64, &[]);
    m.hot_queue.record(queued as u64, &[]);
}

pub(super) fn promotion_read(found: bool) {
    instruments().promotion_reads.add(
        1,
        &[KeyValue::new("kind", if found { "hit" } else { "miss" })],
    );
}

pub(super) fn unavailable(reason: &'static str) {
    instruments()
        .unavailable
        .add(1, &[KeyValue::new("reason", reason)]);
}

pub(super) fn hot_usage(limit: u64, states: &[(String, u64, u64)]) {
    let instruments = instruments();
    instruments.hot_capacity.record(limit, &[]);
    for state in ["live", "pending", "deleting"] {
        let (_, bytes, packs) = states
            .iter()
            .find(|row| row.0 == state)
            .cloned()
            .unwrap_or_else(|| (state.to_owned(), 0, 0));
        let attributes = [KeyValue::new("state", state)];
        instruments.hot_bytes.record(bytes, &attributes);
        instruments.hot_packs.record(packs, &attributes);
    }
}

pub(super) fn blurhash(
    local: usize,
    redis: usize,
    computed: usize,
    failed: usize,
    duration: Duration,
) {
    let instruments = instruments();
    for (source, count) in [
        ("local", local),
        ("redis", redis),
        ("computed", computed),
        ("failed", failed),
    ] {
        instruments
            .blurhash_images
            .add(count as u64, &[KeyValue::new("source", source)]);
    }
    let outcome = if computed > 0 {
        "computed"
    } else if failed > 0 {
        "failed"
    } else if local + redis > 0 {
        "all_cached"
    } else {
        "empty"
    };
    let attributes = [KeyValue::new("outcome", outcome)];
    instruments.blurhash_requests.add(1, &attributes);
    instruments
        .blurhash_duration
        .record(duration.as_secs_f64() * 1000.0, &attributes);
}

pub(super) fn read(
    operation: &'static str,
    source: &'static str,
    outcome: &'static str,
    bytes: u64,
    duration: Duration,
) {
    let attrs = [
        KeyValue::new("operation", operation),
        KeyValue::new("source", source),
        KeyValue::new("outcome", outcome),
    ];
    let instruments = instruments();
    instruments.reads.add(1, &attrs);
    instruments.bytes.add(bytes, &attrs);
    instruments
        .duration
        .record(duration.as_secs_f64() * 1000.0, &attrs);
}

pub(super) fn delivery(method: &'static str) {
    instruments()
        .deliveries
        .add(1, &[KeyValue::new("method", method)]);
}

pub(super) fn chunk_integrity_failure() {
    instruments().integrity_failures.add(1, &[]);
}

pub(super) fn chunk_integrity_samples(selected: usize, skipped: usize) {
    let counter = &instruments().integrity_samples;
    counter.add(selected as u64, &[KeyValue::new("decision", "selected")]);
    counter.add(skipped as u64, &[KeyValue::new("decision", "skipped")]);
}

pub(super) fn dropped(event: &'static str) {
    instruments()
        .events_dropped
        .add(1, &[KeyValue::new("event", event)]);
}
