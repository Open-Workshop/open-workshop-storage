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

type ReceivedSignals = Arc<Mutex<HashMap<String, (String, usize)>>>;
use opentelemetry::global;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exports_all_three_signals_to_otlp_http() {
    let received = Arc::new(Mutex::new(HashMap::<String, (String, usize)>::new()));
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
                        .insert(signal, (content_type, body.len()));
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
    let providers = tokio::task::spawn_blocking(|| telemetry::init("storage-test"))
        .await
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
    tokio::task::spawn_blocking(move || providers.shutdown())
        .await
        .unwrap()
        .unwrap();
    let received = received.lock().unwrap();
    for signal in ["traces", "metrics", "logs"] {
        let (content_type, size) = received
            .get(signal)
            .unwrap_or_else(|| panic!("missing {signal} export"));
        assert!(
            content_type.starts_with("application/x-protobuf"),
            "{signal}: {content_type}"
        );
        assert!(*size > 0, "{signal} payload is empty");
    }
    drop(received);
    server.abort();
}
