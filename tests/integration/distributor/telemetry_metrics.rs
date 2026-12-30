use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::BodyExt;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use open_workshop_storage::distributor::dedup::{
    hot_pack::{Builder, CacheHit, Index, SourceRange},
    plan::{ArchivePlan, Segment, VerifiedFrame},
    stream,
};
use opentelemetry::global;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    metrics::{
        data::{AggregatedMetrics, MetricData, ResourceMetrics},
        exporter::PushMetricExporter,
        SdkMeterProvider, Temporality,
    },
};

#[derive(Clone, Debug)]
struct Capture(Arc<Mutex<HashMap<(String, String), u64>>>);
impl PushMetricExporter for Capture {
    async fn export(&self, resource: &ResourceMetrics) -> OTelSdkResult {
        let mut captured = self.0.lock().unwrap();
        for scope in resource.scope_metrics() {
            for metric in scope.metrics() {
                if let AggregatedMetrics::U64(MetricData::Gauge(gauge)) = metric.data() {
                    for point in gauge.data_points() {
                        captured.insert((metric.name().to_owned(), String::new()), point.value());
                    }
                }
                if let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() {
                    for point in sum.data_points() {
                        let source = point
                            .attributes()
                            .find(|kv| matches!(kv.key.as_str(), "source" | "decision" | "kind"))
                            .map(|attribute| attribute.value.to_string())
                            .unwrap_or_default();
                        captured.insert((metric.name().to_owned(), source), point.value());
                    }
                }
            }
        }
        Ok(())
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

#[tokio::test]
async fn mixed_archive_read_reports_actual_hot_and_primary_bytes() {
    let captured = Arc::new(Mutex::new(HashMap::new()));
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(Capture(captured.clone()))
        .build();
    global::set_meter_provider(provider.clone());
    let cold = Arc::new(InMemory::new());
    let hot = Arc::new(InMemory::new());
    cold.put(&Path::from("pack"), Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    let mut builder = Builder::new(8, 1).unwrap();
    builder
        .add(
            SourceRange {
                object_key: "pack".into(),
                offset: 0,
                length: 4,
            },
            b"abcd",
        )
        .unwrap();
    let pack = builder.seal().unwrap();
    let hot_key = Path::from("hot");
    hot.put(&hot_key, pack.bytes.into()).await.unwrap();
    let mut index = Index::new(10, 100).unwrap();
    index
        .insert(CacheHit {
            pack_id: uuid::Uuid::new_v4(),
            pack_key: hot_key,
            entry: pack.entries[0].clone(),
        })
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: "pack".into(),
            start: 0,
            length: 8,
        }],
        compressed_bytes: 8,
        unpacked_bytes: 8,
    };
    let body = stream::body_with_hot_cache(
        plan,
        cold.clone(),
        Some((hot.clone(), Arc::new(index), Duration::from_secs(1))),
        None,
    );
    assert_eq!(body.collect().await.unwrap().to_bytes(), "abcdefgh");
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        assert_eq!(
            values.get(&("ow.storage.s3.read.bytes".into(), "hot".into())),
            Some(&4)
        );
        assert_eq!(
            values.get(&("ow.storage.s3.read.bytes".into(), "primary".into())),
            Some(&4)
        );
        assert_eq!(
            values.get(&("ow.storage.s3.reads".into(), "hot".into())),
            Some(&1)
        );
        assert_eq!(
            values.get(&("ow.storage.s3.reads".into(), "primary".into())),
            Some(&1)
        );
    }

    let lookahead_plan = ArchivePlan {
        segments: vec![
            Segment::Range {
                key: "pack".into(),
                start: 4,
                length: 4,
            },
            Segment::Range {
                key: "pack".into(),
                start: 0,
                length: 4,
            },
            Segment::Range {
                key: "pack".into(),
                start: 4,
                length: 4,
            },
        ],
        compressed_bytes: 12,
        unpacked_bytes: 12,
    };
    let limits = open_workshop_storage::distributor::dedup::lookahead::Settings::new(
        8,
        16,
        2,
        16,
        16,
        1024 * 1024,
        std::time::Duration::from_secs(60),
    )
    .unwrap();
    let policy = Arc::new(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(0, 1).unwrap(),
    );
    let result = open_workshop_storage::distributor::dedup::lookahead::body(
        lookahead_plan,
        cold.clone(),
        None,
        None,
        policy,
        limits,
    )
    .collect()
    .await
    .unwrap()
    .to_bytes();
    assert_eq!(result, "efghabcdefgh");
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        assert_eq!(
            values.get(&("ow.storage.read_ahead.ranges".into(), "fetched".into())),
            Some(&1)
        );
        assert_eq!(
            values.get(&("ow.storage.read_ahead.ranges".into(), "served".into())),
            Some(&1)
        );
        assert_eq!(
            values.get(&("ow.storage.read_ahead.ranges".into(), "reused".into())),
            Some(&2)
        );
        assert_eq!(
            values.get(&("ow.storage.read_ahead.bytes".into(), "fetched".into())),
            Some(&8)
        );
        assert_eq!(
            values.get(&("ow.storage.read_ahead.bytes".into(), "emitted".into())),
            Some(&12)
        );
    }

    let cancelled = ArchivePlan {
        segments: vec![
            Segment::Range {
                key: "pack".into(),
                start: 0,
                length: 4,
            },
            Segment::Range {
                key: "pack".into(),
                start: 4,
                length: 4,
            },
        ],
        compressed_bytes: 8,
        unpacked_bytes: 8,
    };
    let limits = open_workshop_storage::distributor::dedup::lookahead::Settings::new(
        8,
        8,
        2,
        8,
        8,
        1024 * 1024,
        std::time::Duration::from_secs(60),
    )
    .unwrap();
    let policy = Arc::new(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(0, 1).unwrap(),
    );
    let mut body = open_workshop_storage::distributor::dedup::lookahead::body(
        cancelled,
        cold.clone(),
        None,
        None,
        policy,
        limits,
    );
    assert!(body.frame().await.unwrap().is_ok());
    provider.force_flush().unwrap();
    assert_eq!(
        captured
            .lock()
            .unwrap()
            .get(&("ow.storage.read_ahead.resident".into(), String::new())),
        Some(&8)
    );
    drop(body);
    // Cancellation may race successful completion on the fetch task.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            tokio::task::yield_now().await;
            provider.force_flush().unwrap();
            let values = captured.lock().unwrap();
            if values.get(&("ow.storage.read_ahead.resident".into(), String::new())) == Some(&0) {
                break;
            }
        }
    })
    .await
    .expect("cancelled read retained resident bytes");
    {
        let values = captured.lock().unwrap();
        assert_eq!(
            values.get(&("ow.storage.read_ahead.bytes".into(), "unused".into())),
            Some(&4)
        );
    }

    let mut builder = Builder::new(8, 2).unwrap();
    for (offset, data) in [(0, &b"abcd"[..]), (4, &b"efgh"[..])] {
        builder
            .add(
                SourceRange {
                    object_key: "pack".into(),
                    offset,
                    length: 4,
                },
                data,
            )
            .unwrap();
    }
    let pack = builder.seal().unwrap();
    let hot_key = Path::from("grouped");
    hot.put(&hot_key, pack.bytes.into()).await.unwrap();
    let mut index = Index::new(10, 100).unwrap();
    let id = uuid::Uuid::new_v4();
    for entry in pack.entries {
        index
            .insert(CacheHit {
                pack_id: id,
                pack_key: hot_key.clone(),
                entry,
            })
            .unwrap();
    }
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: "pack".into(),
            start: 0,
            length: 8,
        }],
        compressed_bytes: 8,
        unpacked_bytes: 8,
    };
    assert_eq!(
        stream::body_with_hot_cache(
            plan,
            cold.clone(),
            Some((hot, Arc::new(index), Duration::from_secs(1))),
            None
        )
        .collect()
        .await
        .unwrap()
        .to_bytes(),
        "abcdefgh"
    );
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        assert_eq!(
            values.get(&("ow.storage.s3.reads".into(), "hot".into())),
            Some(&2)
        );
        assert_eq!(
            values.get(&("ow.storage.s3.read.bytes".into(), "hot".into())),
            Some(&12)
        );
    }
    let bad_frame = zstd::bulk::compress(b"bad", 1).unwrap();
    cold.put(
        &Path::from("broken"),
        Bytes::copy_from_slice(&bad_frame).into(),
    )
    .await
    .unwrap();
    let broken = ArchivePlan {
        segments: vec![Segment::VerifiedRange {
            key: "broken".into(),
            start: 0,
            length: bad_frame.len() as u64,
            frames: vec![VerifiedFrame {
                id: open_workshop_storage::shared::dedup_format::ChunkId([0; 32]),
                plain_size: 3,
                offset: 0,
                length: bad_frame.len() as u32,
            }],
            output_start: 0,
            output_end: bad_frame.len() as u64,
        }],
        compressed_bytes: bad_frame.len() as u64,
        unpacked_bytes: 3,
    };
    let policy = Arc::new(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2).unwrap(),
    );
    assert!(
        stream::body_with_integrity(broken, cold.clone(), None, None, policy)
            .collect()
            .await
            .is_err()
    );
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        assert_eq!(
            values.get(&("ow.storage.chunk.integrity_failures".into(), "".into())),
            Some(&1)
        );
    }
    use sha2::{Digest, Sha256};
    let frame = zstd::bulk::compress(b"data", 1).unwrap();
    let packed = frame.repeat(1000);
    cold.put(&Path::from("sample"), Bytes::from(packed.clone()).into())
        .await
        .unwrap();
    let frames = (0..1000)
        .map(|i| VerifiedFrame {
            id: open_workshop_storage::shared::dedup_format::ChunkId(
                Sha256::digest(b"data").into(),
            ),
            plain_size: 4,
            offset: (i * frame.len()) as u64,
            length: frame.len() as u32,
        })
        .collect();
    let sampled = ArchivePlan {
        segments: vec![Segment::VerifiedRange {
            key: "sample".into(),
            start: 0,
            length: packed.len() as u64,
            frames,
            output_start: 0,
            output_end: packed.len() as u64,
        }],
        compressed_bytes: packed.len() as u64,
        unpacked_bytes: 4000,
    };
    let policy = Arc::new(
        open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(50, 2).unwrap(),
    );
    assert!(
        stream::body_with_integrity(sampled, cold, None, None, policy)
            .collect()
            .await
            .is_ok()
    );
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        let selected = values
            .get(&(
                "ow.storage.chunk.integrity_samples".into(),
                "selected".into(),
            ))
            .copied()
            .unwrap();
        let skipped = values
            .get(&(
                "ow.storage.chunk.integrity_samples".into(),
                "skipped".into(),
            ))
            .copied()
            .unwrap();
        assert_eq!(selected + skipped, 1001);
        assert!(
            (300..=700).contains(&selected),
            "50% sampling selected {selected} of 1000"
        );
    }
    provider.shutdown().unwrap();
}
