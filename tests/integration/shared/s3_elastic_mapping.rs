//! Opt-in smoke test for an isolated local Elastic APM Server.
use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use opentelemetry::{
    global,
    trace::{FutureExt, Span, SpanKind, TraceContextExt, Tracer, TracerProvider},
    Context, KeyValue,
};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{trace::SdkTracerProvider, Resource};

#[tokio::test]
#[ignore = "requires isolated local APM Server; see OBSERVABILITY.md"]
async fn export_s3_spans_to_local_apm() {
    let endpoint = std::env::var("OW_TEST_OTLP_TRACES_ENDPOINT").expect("local endpoint required");
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .with_timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let provider = SdkTracerProvider::builder()
        .with_resource(
            Resource::builder_empty()
                .with_attributes([
                    KeyValue::new("service.name", "ow-s3-telemetry-test"),
                    KeyValue::new("host.name", "local-test"),
                    KeyValue::new("deployment.environment", "test"),
                ])
                .build(),
        )
        .with_batch_exporter(exporter)
        .build();
    global::set_tracer_provider(provider.clone());
    let tracer = provider.tracer("local-s3-test");
    let root = tracer
        .span_builder("GET /test")
        .with_kind(SpanKind::Server)
        .start(&tracer);
    let trace_id = root.span_context().trace_id();
    let context = Context::current_with_span(root);
    let store = open_workshop_storage::shared::s3_telemetry::instrument(
        Arc::new(InMemory::new()),
        "https://s3.example.test",
        "test-bucket",
        "primary",
    )
    .unwrap();
    async {
        let path = Path::from("private/test-key");
        store
            .put(&path, Bytes::from_static(b"test").into())
            .await
            .unwrap();
        assert_eq!(store.get_range(&path, 0..4).await.unwrap(), "test");
        store.delete(&path).await.unwrap();
        let credentials =
            s3::creds::Credentials::new(Some("test-key"), Some("test-secret"), None, None, None)
                .unwrap();
        let bucket = s3::Bucket::new(
            "staging-bucket",
            s3::Region::Custom {
                endpoint: "https://s3.example.test".into(),
                region: "test".into(),
            },
            credentials,
        )
        .unwrap()
        .with_path_style();
        let result: Result<(), &str> = open_workshop_storage::shared::s3_telemetry::multipart(
            &bucket,
            "staging",
            open_workshop_storage::shared::s3_telemetry::MultipartOperation::UploadPart,
            async { Ok(()) },
        )
        .await;
        result.unwrap();
    }
    .with_context(context.clone())
    .await;
    context.span().end();
    tokio::task::spawn_blocking(move || provider.shutdown().unwrap())
        .await
        .unwrap();
    eprintln!("TEST_TRACE_ID={trace_id}");
}
