use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use open_workshop_storage::shared::telemetry;
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    common::v1::any_value::Value,
    resource::v1::Resource,
};
use prost::Message;

type ReceivedSignals = Arc<Mutex<HashMap<String, (String, Bytes)>>>;
use opentelemetry::global;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exports_all_three_signals_to_otlp_http() {
    let received = Arc::new(Mutex::new(HashMap::<String, (String, Bytes)>::new()));
    let app = Router::new()
        .route(
            "/v1/{signal}",
            post(
                |Path(signal): Path<String>,
                 State(received): State<ReceivedSignals>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    let content_type = headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    received
                        .lock()
                        .unwrap()
                        .insert(signal, (content_type, body));
                    StatusCode::OK
                },
            ),
        )
        .with_state(received.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for (variable, signal) in [
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "traces"),
        ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "metrics"),
        ("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "logs"),
    ] {
        std::env::set_var(variable, format!("http://{address}/v1/{signal}"));
    }
    std::env::set_var("RUST_LOG", "info");
    std::env::set_var(
        "OTEL_RESOURCE_ATTRIBUTES",
        "host.name=test-host,deployment.environment=test",
    );
    std::env::remove_var("OW_STORAGE_OTEL_EXPORT_TIMEOUT_MS");
    let error = tokio::task::spawn_blocking(|| telemetry::init("storage-test"))
        .await
        .unwrap()
        .err()
        .expect("an enabled exporter must require a timeout");
    assert!(error
        .to_string()
        .contains("OW_STORAGE_OTEL_EXPORT_TIMEOUT_MS"));
    std::env::set_var("OW_STORAGE_OTEL_EXPORT_TIMEOUT_MS", "0");
    assert!(
        tokio::task::spawn_blocking(|| telemetry::init("storage-test"))
            .await
            .unwrap()
            .is_err()
    );
    std::env::set_var("OW_STORAGE_OTEL_EXPORT_TIMEOUT_MS", "3000");
    let providers = tokio::task::spawn_blocking(|| telemetry::init("storage-test"))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    telemetry::init_logging(providers.logs()).unwrap();
    telemetry::operation("test operation", vec![], async {
        tracing::info!(target: "open_workshop_storage::test", "otlp log");
        global::meter("test")
            .u64_counter("ow.test.counter")
            .build()
            .add(1, &[]);
        Ok::<_, ()>(())
    })
    .await
    .unwrap();
    open_workshop_storage::shared::shutdown::finish_telemetry(Some(providers), Ok(()))
        .await
        .unwrap();
    let received = received.lock().unwrap();
    for signal in ["traces", "metrics", "logs"] {
        let (content_type, body) = received
            .get(signal)
            .unwrap_or_else(|| panic!("missing {signal} export"));
        assert!(
            content_type.starts_with("application/x-protobuf"),
            "{signal}: {content_type}"
        );
        assert!(!body.is_empty(), "{signal} payload is empty");
    }
    let traces = ExportTraceServiceRequest::decode(received["traces"].1.clone()).unwrap();
    let metrics = ExportMetricsServiceRequest::decode(received["metrics"].1.clone()).unwrap();
    let logs = ExportLogsServiceRequest::decode(received["logs"].1.clone()).unwrap();
    let trace_resource = traces.resource_spans[0].resource.as_ref().unwrap();
    let metric_resource = metrics.resource_metrics[0].resource.as_ref().unwrap();
    let log_resource = logs.resource_logs[0].resource.as_ref().unwrap();
    fn attribute(resource: &Resource, name: &str) -> String {
        match resource
            .attributes
            .iter()
            .find(|kv| kv.key == name)
            .and_then(|kv| kv.value.as_ref())
            .and_then(|v| v.value.as_ref())
        {
            Some(Value::StringValue(value)) => value.clone(),
            other => panic!("missing or non-string resource attribute {name}: {other:?}"),
        }
    }
    let instance_id = attribute(trace_resource, "service.instance.id");
    assert!(uuid::Uuid::parse_str(&instance_id).is_ok());
    for resource in [trace_resource, metric_resource, log_resource] {
        assert_eq!(attribute(resource, "service.instance.id"), instance_id);
        assert_eq!(attribute(resource, "service.name"), "storage-test");
        assert_eq!(attribute(resource, "host.name"), "test-host");
        assert_eq!(attribute(resource, "deployment.environment"), "test");
    }
    let span = &traces.resource_spans[0].scope_spans[0].spans[0];
    let log = &logs.resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(log.trace_id, span.trace_id);
    assert_eq!(log.span_id, span.span_id);
    drop(received);
    server.abort();
}
