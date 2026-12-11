//! Loader work counters; never use job IDs as metric labels.
use std::sync::OnceLock;

use opentelemetry::{
    global,
    metrics::{Counter, Gauge, Histogram},
    KeyValue,
};

struct Instruments {
    claims: Counter<u64>,
    prepared: Counter<u64>,
    source_bytes: Counter<u64>,
    staged_bytes: Counter<u64>,
    prepare_duration: Histogram<f64>,
    callbacks: Counter<u64>,
    queue_jobs: Gauge<u64>,
    hot_files: Gauge<u64>,
    hot_bytes: Gauge<u64>,
    hot_max_files: Gauge<u64>,
    hot_max_bytes: Gauge<u64>,
}

fn instruments() -> &'static Instruments {
    static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();
    INSTRUMENTS.get_or_init(|| {
        let meter = global::meter("open-workshop-storage.loader");
        Instruments {
            claims: meter
                .u64_counter("ow.storage.loader.claims")
                .with_description("Job attempts claimed by the worker")
                .build(),
            prepared: meter
                .u64_counter("ow.storage.loader.prepared")
                .with_description("Completed archive preparation attempts")
                .build(),
            source_bytes: meter
                .u64_counter("ow.storage.loader.source.bytes")
                .with_description("Source archive bytes read during preparation")
                .with_unit("By")
                .build(),
            staged_bytes: meter
                .u64_counter("ow.storage.loader.staged.bytes")
                .with_description(
                    "Compressed bytes staged during preparation; not physical committed bytes",
                )
                .with_unit("By")
                .build(),
            prepare_duration: meter
                .f64_histogram("ow.storage.loader.prepare.duration")
                .with_description("Archive preparation duration")
                .with_unit("ms")
                .build(),
            callbacks: meter
                .u64_counter("ow.storage.loader.callbacks")
                .with_description("Manager notification delivery attempts")
                .build(),
            queue_jobs: meter
                .u64_gauge("ow.storage.loader.queue.jobs")
                .with_description("Durable worker queue depth by state")
                .build(),
            hot_files: meter
                .u64_gauge("ow.storage.loader.hot_queue.files")
                .with_description("Incoming upload tickets by state")
                .build(),
            hot_bytes: meter
                .u64_gauge("ow.storage.loader.hot_queue.bytes")
                .with_description(
                    "Incoming upload ticket sizes by state; waiting bytes are not reserved",
                )
                .with_unit("By")
                .build(),
            hot_max_files: meter
                .u64_gauge("ow.storage.loader.hot_queue.max_files")
                .with_description("Maximum reserved or stored uploads")
                .build(),
            hot_max_bytes: meter
                .u64_gauge("ow.storage.loader.hot_queue.max_bytes")
                .with_description("Maximum reserved or stored upload bytes")
                .with_unit("By")
                .build(),
        }
    })
}

pub(super) async fn snapshot_loop(
    queue: super::Queue,
    admission: Option<super::hot_admission::HotAdmission>,
    interval: std::time::Duration,
) {
    let mut timer = tokio::time::interval(interval);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        timer.tick().await;
        match queue.queue_depth().await {
            Ok(depth) => {
                for (state, count) in [
                    ("queued", depth.queued_jobs),
                    ("running", depth.running_jobs),
                ] {
                    instruments()
                        .queue_jobs
                        .record(count, &[KeyValue::new("state", state)]);
                }
            }
            Err(error) => tracing::warn!(%error, "queue metrics unavailable"),
        }
        if let Some(admission) = &admission {
            match admission.metrics_snapshot().await {
                Ok((max_files, max_bytes, states)) => {
                    instruments().hot_max_files.record(max_files, &[]);
                    instruments().hot_max_bytes.record(max_bytes, &[]);
                    for (state, (files, bytes)) in
                        ["waiting", "reserved", "stored"].into_iter().zip(states)
                    {
                        let attrs = [KeyValue::new("state", state)];
                        instruments().hot_files.record(files, &attrs);
                        instruments().hot_bytes.record(bytes, &attrs);
                    }
                }
                Err(error) => tracing::warn!(%error, "hot queue metrics unavailable"),
            }
        }
    }
}

pub(super) fn claimed(operation: &str) {
    let operation = match operation {
        "ingest" => "ingest",
        "replace" => "replace",
        "put_file" => "put_file",
        "replace_file" => "replace_file",
        "delete_file" => "delete_file",
        "move_file" => "move_file",
        "move_archive" => "move_archive",
        "delete" => "delete",
        _ => "unknown",
    };
    instruments()
        .claims
        .add(1, &[KeyValue::new("operation", operation)]);
}

pub(super) fn prepared(source_bytes: u64, staged_bytes: u64, duration_ms: u64) {
    let instruments = instruments();
    instruments.prepared.add(1, &[]);
    instruments.source_bytes.add(source_bytes, &[]);
    instruments.staged_bytes.add(staged_bytes, &[]);
    instruments.prepare_duration.record(duration_ms as f64, &[]);
}

pub(super) fn callback(success: bool) {
    instruments().callbacks.add(
        1,
        &[KeyValue::new(
            "outcome",
            if success { "success" } else { "error" },
        )],
    );
}
