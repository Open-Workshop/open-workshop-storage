use std::sync::{Arc, Mutex};

use axum::{body::Body, middleware, routing::get, Router};
use bytes::Bytes;
use http_body_util::BodyExt;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use open_workshop_storage::distributor::dedup::{
    integrity::IntegrityPolicy,
    lookahead::{self, Settings},
    plan::{ArchivePlan, Segment, VerifiedFrame},
};
use opentelemetry::global;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

#[derive(Debug, Clone)]
struct Capture(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Capture {
    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}

#[tokio::test]
async fn buffered_s3_read_remains_in_http_trace_after_headers() {
    let spans = Arc::new(Mutex::new(Vec::new()));
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(Capture(spans.clone()))
        .build();
    global::set_tracer_provider(provider.clone());
    let store = Arc::new(InMemory::new());
    store
        .put(
            &Path::from("pack"),
            Bytes::from_static(b"abcdXXXXefgh").into(),
        )
        .await
        .unwrap();
    let frame = zstd::bulk::compress(b"data", 1).unwrap();
    store
        .put(&Path::from("verified"), Bytes::from(frame.clone()).into())
        .await
        .unwrap();
    let verified_store = store.clone();
    let app = Router::new()
        .route(
            "/file",
            get(move || {
                let store = store.clone();
                async move {
                    let plan = ArchivePlan {
                        segments: vec![
                            Segment::Range {
                                key: "pack".into(),
                                start: 8,
                                length: 4,
                            },
                            Segment::Range {
                                key: "pack".into(),
                                start: 0,
                                length: 4,
                            },
                        ],
                        compressed_bytes: 8,
                        unpacked_bytes: 8,
                    };
                    lookahead::body(
                        plan,
                        store,
                        None,
                        None,
                        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
                        Settings::new(
                            8,
                            8,
                            2,
                            8,
                            8,
                            1024 * 1024,
                            std::time::Duration::from_secs(60),
                        )
                        .unwrap(),
                    )
                }
            }),
        )
        .route(
            "/verified",
            get(move || {
                let store = verified_store.clone();
                let frame = frame.clone();
                async move {
                    let length = frame.len() as u64;
                    let plan = ArchivePlan {
                        segments: vec![Segment::VerifiedRange {
                            key: "verified".into(),
                            start: 0,
                            length,
                            frames: vec![VerifiedFrame {
                                id: open_workshop_storage::shared::dedup_format::ChunkId(
                                    Sha256::digest(b"data").into(),
                                ),
                                plain_size: 4,
                                offset: 0,
                                length: length as u32,
                            }],
                            output_start: 0,
                            output_end: length,
                        }],
                        compressed_bytes: length,
                        unpacked_bytes: 4,
                    };
                    lookahead::body(
                        plan,
                        store,
                        None,
                        None,
                        Arc::new(IntegrityPolicy::new(100, 1).unwrap()),
                        Settings::new(
                            8,
                            1024,
                            2,
                            1024,
                            1024,
                            1024 * 1024,
                            std::time::Duration::from_secs(60),
                        )
                        .unwrap(),
                    )
                }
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
        "efghabcd"
    );
    // An HTTP consumer may stop as soon as Content-Length bytes arrive,
    // without polling the stream once more for EOF.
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
    let mut body = response.into_body();
    assert!(body.frame().await.unwrap().is_ok());
    assert!(body.frame().await.unwrap().is_ok());
    drop(body);
    app.oneshot(
        axum::http::Request::builder()
            .uri("/verified")
            .body(Body::empty())
            .unwrap(),
    )
    .await
    .unwrap()
    .into_body()
    .collect()
    .await
    .unwrap();
    provider.force_flush().unwrap();
    let spans = spans.lock().unwrap();
    let server = spans.iter().find(|span| span.name == "GET /file").unwrap();
    let reads: Vec<_> = spans
        .iter()
        .filter(|span| {
            span.name == "Storage: read ahead archive range"
                && span.parent_span_id == server.span_context.span_id()
        })
        .collect();
    assert_eq!(reads.len(), 2);
    for read in reads {
        assert_eq!(read.parent_span_id, server.span_context.span_id());
        assert_eq!(read.span_context.trace_id(), server.span_context.trace_id());
    }
    let delivery = spans
        .iter()
        .find(|span| {
            span.name == "Storage: deliver archive window"
                && span.parent_span_id == server.span_context.span_id()
        })
        .unwrap();
    let attr = |name| {
        delivery
            .attributes
            .iter()
            .find(|value| value.key.as_str() == name)
            .map(|value| value.value.to_string())
    };
    assert_eq!(attr("ow.storage.delivery.bytes").as_deref(), Some("8"));
    assert_eq!(
        attr("ow.storage.delivery.outcome").as_deref(),
        Some("complete")
    );
    assert!(attr("ow.storage.delivery.max_pending_ms").is_some());
    let deliveries: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "Storage: deliver archive window")
        .filter(|span| {
            span.attributes.iter().any(|a| {
                a.key.as_str() == "ow.storage.delivery.bytes" && a.value.to_string() == "8"
            })
        })
        .collect();
    assert_eq!(deliveries.len(), 2);
    assert!(deliveries.iter().all(|span| span
        .attributes
        .iter()
        .any(|a| a.key.as_str() == "ow.storage.delivery.outcome"
            && a.value.to_string() == "complete")));
    let verified = spans
        .iter()
        .find(|span| span.name == "GET /verified")
        .unwrap();
    let checked = spans
        .iter()
        .find(|span| span.name == "Storage: verify archive chunks")
        .unwrap();
    assert_eq!(checked.parent_span_id, verified.span_context.span_id());
    assert_eq!(
        checked.span_context.trace_id(),
        verified.span_context.trace_id()
    );
}
