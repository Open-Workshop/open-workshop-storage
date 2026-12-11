use std::sync::{Arc, Mutex};

use axum::{body::Body, middleware, routing::get, Router};
use bytes::Bytes;
use http_body_util::BodyExt;
use opentelemetry::global;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};
use tower::ServiceExt;

#[derive(Debug, Clone)]
struct Capture(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Capture {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(batch);
        Ok(())
    }
}

#[tokio::test]
async fn operations_polled_after_headers_remain_children_of_server_span() {
    let spans = Arc::new(Mutex::new(Vec::new()));
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(Capture(spans.clone()))
        .build();
    global::set_tracer_provider(provider.clone());
    let app = Router::new()
        .route(
            "/file",
            get(|| async {
                let body = futures_util::stream::once(async {
                    open_workshop_storage::shared::telemetry::operation("S3 read", vec![], async {
                        Ok::<_, std::io::Error>(Bytes::from_static(b"data"))
                    })
                    .await
                });
                Body::from_stream(body)
            }),
        )
        .route(
            "/prepare",
            get(|| async {
                open_workshop_storage::shared::telemetry::spawn_with_context(
                    &tokio_util::task::TaskTracker::new(),
                    async {
                        open_workshop_storage::shared::telemetry::operation(
                            "Storage: resolve archive catalog",
                            vec![],
                            async { Ok::<_, std::io::Error>("prepared") },
                        )
                        .await
                    },
                )
                .await
                .unwrap()
                .unwrap()
            }),
        )
        .layer(middleware::from_fn(
            open_workshop_storage::shared::telemetry::trace_request,
        ));
    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/file")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "data"
    );
    let response = app
        .oneshot(
            axum::http::Request::builder()
                .uri("/prepare")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "prepared"
    );
    let spans = spans.lock().unwrap();
    let server = spans.iter().find(|span| span.name == "GET /file").unwrap();
    let child = spans.iter().find(|span| span.name == "S3 read").unwrap();
    assert_eq!(child.parent_span_id, server.span_context.span_id());
    assert_eq!(
        child.span_context.trace_id(),
        server.span_context.trace_id()
    );
    let server = spans
        .iter()
        .find(|span| span.name == "GET /prepare")
        .unwrap();
    let child = spans
        .iter()
        .find(|span| span.name == "Storage: resolve archive catalog")
        .unwrap();
    assert_eq!(child.parent_span_id, server.span_context.span_id());
    assert_eq!(
        child.span_context.trace_id(),
        server.span_context.trace_id()
    );
    drop(spans);
    provider.shutdown().unwrap();
}
