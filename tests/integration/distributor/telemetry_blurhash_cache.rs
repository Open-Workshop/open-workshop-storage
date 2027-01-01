use open_workshop_storage::distributor::blurhash_cache::CoverMetadata;
#[path = "../../common/mod.rs"]
mod common;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use open_workshop_storage::{
    distributor::dedup::{blurhash_metrics_snapshot_interval, register_blurhash_cache_metrics},
    shared::runtime::AppState,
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
struct Capture(Arc<Mutex<HashMap<String, u64>>>);

impl PushMetricExporter for Capture {
    async fn export(&self, resource: &ResourceMetrics) -> OTelSdkResult {
        let mut captured = self.0.lock().unwrap();
        for scope in resource.scope_metrics() {
            for metric in scope.metrics() {
                if let AggregatedMetrics::U64(MetricData::Gauge(gauge)) = metric.data() {
                    for point in gauge.data_points() {
                        captured.insert(metric.name().to_owned(), point.value());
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
async fn cache_gauges_refresh_without_requests_and_release_state() {
    let captured = Arc::new(Mutex::new(HashMap::new()));
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(Capture(captured.clone()))
        .build();
    global::set_meter_provider(provider.clone());
    let directory = common::temp_dir("blurhash-cache-metrics");
    let config = common::test_config(directory.path());
    let capacity = config.blurhash_cache_size as u64;
    let budget = config.blurhash_cache_max_bytes as u64;
    let state = AppState::new(config).unwrap();
    let maintenance = register_blurhash_cache_metrics(&state, Duration::from_millis(20));
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        assert_eq!(values.get("ow.blurhash.local_cache.entries"), Some(&0));
        assert_eq!(values.get("ow.blurhash.local_cache.bytes"), Some(&0));
        assert_eq!(
            values.get("ow.blurhash.local_cache.capacity"),
            Some(&capacity)
        );
        assert_eq!(
            values.get("ow.blurhash.local_cache.max_bytes"),
            Some(&budget)
        );
    }
    state
        .write_local_blurhash_cache(
            "key",
            CoverMetadata {
                blurhash: "hash".into(),
                width: 1,
                height: 1,
                animated: false,
            },
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.local_blurhash_cache_entries() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    provider.force_flush().unwrap();
    {
        let values = captured.lock().unwrap();
        assert_eq!(values.get("ow.blurhash.local_cache.entries"), Some(&1));
        assert!(
            values
                .get("ow.blurhash.local_cache.bytes")
                .copied()
                .unwrap()
                > 0
        );
    }
    maintenance.abort();
    let _ = maintenance.await;
    let weak = Arc::downgrade(&state);
    drop(state);
    assert!(
        weak.upgrade().is_none(),
        "callbacks must not retain application state"
    );
    provider.shutdown().unwrap();
}

#[test]
fn enabled_metrics_require_explicit_bounded_interval() {
    assert_eq!(
        blurhash_metrics_snapshot_interval(None, None).unwrap(),
        None
    );
    assert!(blurhash_metrics_snapshot_interval(Some("http://collector"), None).is_err());
    assert!(blurhash_metrics_snapshot_interval(Some("http://collector"), Some("0")).is_err());
    assert!(blurhash_metrics_snapshot_interval(Some("http://collector"), Some("86401")).is_err());
    assert_eq!(
        blurhash_metrics_snapshot_interval(Some("http://collector"), Some("30")).unwrap(),
        Some(Duration::from_secs(30))
    );
}
