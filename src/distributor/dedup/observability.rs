//! Low-cardinality metrics for actual S3 reads, independent of trace sampling.
use std::{sync::OnceLock, time::Duration};

use opentelemetry::{
    global,
    metrics::{Counter, Gauge, Histogram},
    KeyValue,
};

struct Instruments {
    reads: Counter<u64>,
    bytes: Counter<u64>,
    duration: Histogram<f64>,
    events_dropped: Counter<u64>,
    deliveries: Counter<u64>,
    blurhash_images: Counter<u64>,
    blurhash_requests: Counter<u64>,
    blurhash_duration: Histogram<f64>,
    hot_bytes: Gauge<u64>,
    hot_packs: Gauge<u64>,
    hot_capacity: Gauge<u64>,
}

fn instruments() -> &'static Instruments {
    static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();
    INSTRUMENTS.get_or_init(|| {
        let meter = global::meter("open-workshop-storage.distributor");
        Instruments {
            reads: meter.u64_counter("ow.storage.s3.reads").with_description("S3 range read attempts").build(),
            bytes: meter.u64_counter("ow.storage.s3.read.bytes").with_description("Bytes from complete S3 range reads").with_unit("By").build(),
            duration: meter.f64_histogram("ow.storage.s3.read.duration").with_description("S3 range read duration").with_unit("ms").build(),
            events_dropped: meter.u64_counter("ow.storage.hot_cache.events.dropped").with_description("Hot cache bookkeeping events that could not be queued").build(),
            deliveries: meter.u64_counter("ow.storage.resource.deliveries").with_description("Resource responses by delivery method; redirects do not measure subsequent client downloads").build(),
            blurhash_images: meter.u64_counter("ow.blurhash.images").with_description("Unique image outcomes per completed BlurHash request").build(),
            blurhash_requests: meter.u64_counter("ow.blurhash.requests").with_description("Completed BlurHash batches by outcome").build(),
            blurhash_duration: meter.f64_histogram("ow.blurhash.request.duration").with_description("Completed BlurHash batch request duration").with_unit("ms").build(),
            hot_bytes: meter.u64_gauge("ow.storage.hot_cache.bytes").with_description("Reserved hot-cache pack bytes by state").with_unit("By").build(),
            hot_packs: meter.u64_gauge("ow.storage.hot_cache.packs").with_description("Hot-cache packs by state").build(),
            hot_capacity: meter.u64_gauge("ow.storage.hot_cache.capacity").with_description("Configured hot-cache capacity").with_unit("By").build(),
        }
    })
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

pub(super) fn dropped(event: &'static str) {
    instruments()
        .events_dropped
        .add(1, &[KeyValue::new("event", event)]);
}
