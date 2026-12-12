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
    plan::{ArchivePlan, Segment},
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
                if let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() {
                    for point in sum.data_points() {
                        if let Some(source) =
                            point.attributes().find(|kv| kv.key.as_str() == "source")
                        {
                            captured.insert(
                                (metric.name().to_owned(), source.value.to_string()),
                                point.value(),
                            );
                        }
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
    drop(values);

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
            cold,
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
    let values = captured.lock().unwrap();
    assert_eq!(
        values.get(&("ow.storage.s3.reads".into(), "hot".into())),
        Some(&2)
    );
    assert_eq!(
        values.get(&("ow.storage.s3.read.bytes".into(), "hot".into())),
        Some(&12)
    );
    drop(values);
    provider.shutdown().unwrap();
}
