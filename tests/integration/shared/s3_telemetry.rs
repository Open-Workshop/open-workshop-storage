use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::StreamExt;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use opentelemetry::{
    global,
    trace::{FutureExt, Span, SpanKind, Status, TraceContextExt, Tracer, TracerProvider},
    Context,
};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};

#[derive(Debug, Clone)]
struct Capture(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Capture {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(batch);
        Ok(())
    }
}

#[tokio::test]
async fn s3_calls_are_child_spans_covering_body_and_not_object_keys() {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(Capture(captured.clone()))
        .build();
    global::set_tracer_provider(provider.clone());
    let store = open_workshop_storage::shared::s3_telemetry::instrument(
        Arc::new(InMemory::new()),
        "https://s3.example.test:8443",
        "hot-test",
        "hot",
    )
    .unwrap();
    let secret_path = Path::from("private-token/object-name");
    // Unrelated background work must not appear as a standalone transaction.
    store
        .put(&secret_path, Bytes::from_static(b"hello").into())
        .await
        .unwrap();
    assert!(captured.lock().unwrap().is_empty());

    let tracer = provider.tracer("s3-test");
    let parent = tracer.start("request");
    let parent_id = parent.span_context().span_id();
    let context = Context::current_with_span(parent);
    async {
        store
            .put(&secret_path, Bytes::from_static(b"hello").into())
            .await
            .unwrap();
        assert_eq!(store.head(&secret_path).await.unwrap().size, 5);
        assert_eq!(store.get_range(&secret_path, 1..4).await.unwrap(), "ell");
        assert!(store
            .get(&Path::from("private-token/missing"))
            .await
            .is_err());
        let mut stream = store.get(&secret_path).await.unwrap().into_stream();
        assert!(stream.next().await.unwrap().is_ok());
        drop(stream);
    }
    .with_context(context.clone())
    .await;
    context.span().end();

    let find_attr = |span: &SpanData, key: &str| {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.to_string())
    };
    {
        let spans = captured.lock().unwrap();
        let children: Vec<_> = spans
            .iter()
            .filter(|s| s.parent_span_id == parent_id)
            .collect();
        assert_eq!(children.len(), 5);
        assert!(children
            .iter()
            .all(|span| span.span_kind == SpanKind::Client));
        assert!(children
            .iter()
            .all(|span| find_attr(span, "server.address").as_deref() == Some("s3.example.test")));
        assert!(children
            .iter()
            .all(|span| find_attr(span, "server.port").as_deref() == Some("8443")));
        assert!(children
            .iter()
            .all(|span| find_attr(span, "ow.storage.s3.tier").as_deref() == Some("hot")));
        assert!(children.iter().any(|span| span.name == "S3.PutObject"
            && find_attr(span, "http.request.body.size").as_deref() == Some("5")));
        let range = children
            .iter()
            .find(|span| {
                span.name == "S3.GetObject"
                    && find_attr(span, "http.response.body.size").as_deref() == Some("3")
            })
            .unwrap();
        assert_eq!(range.status, Status::Unset);
        assert_eq!(
            children
                .iter()
                .filter(|span| matches!(span.status, Status::Error { .. }))
                .count(),
            2
        );
        for span in children {
            assert!(!format!("{:?}", span.attributes).contains("private-token"));
            assert!(!format!("{:?}", span.status).contains("private-token"));
        }
    }

    // Exercise the real network S3 client with a response that pauses halfway.
    // The span must remain open until the caller consumes the entire body.
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let release = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
    let app = axum::Router::new().route(
        "/{*path}",
        axum::routing::get(move || {
            let release = release.clone();
            async move {
                let first = futures_util::stream::once(async {
                    Ok::<_, std::io::Error>(Bytes::from_static(b"abc"))
                });
                let rest = futures_util::stream::once(async move {
                    release.lock().await.take().unwrap().await.unwrap();
                    Ok::<_, std::io::Error>(Bytes::from_static(b"def"))
                });
                (
                    [(axum::http::header::CONTENT_LENGTH, "6")],
                    axum::body::Body::from_stream(first.chain(rest)),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let endpoint = format!("http://{address}");
    let client = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(&endpoint)
        .with_bucket_name("test-bucket")
        .with_region("test-region")
        .with_access_key_id("test-key")
        .with_secret_access_key("test-secret")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .build()
        .unwrap();
    let client = open_workshop_storage::shared::s3_telemetry::instrument(
        Arc::new(client),
        &endpoint,
        "test-bucket",
        "primary",
    )
    .unwrap();
    let parent = tracer.start("network-request");
    let network_parent = parent.span_context().span_id();
    let context = Context::current_with_span(parent);
    async {
        let mut body = client.get(&secret_path).await.unwrap().into_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), "abc");
        assert!(
            captured
                .lock()
                .unwrap()
                .iter()
                .all(|span| span.parent_span_id != network_parent),
            "span ended before the body finished"
        );
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            release_tx.send(()).unwrap();
        });
        assert_eq!(body.next().await.unwrap().unwrap(), "def");
        assert!(body.next().await.is_none());
    }
    .with_context(context.clone())
    .await;
    context.span().end();
    server.abort();
    {
        let spans = captured.lock().unwrap();
        let network = spans
            .iter()
            .find(|span| span.parent_span_id == network_parent)
            .unwrap();
        assert_eq!(network.name, "S3.GetObject");
        assert_eq!(
            find_attr(network, "ow.storage.s3.outcome").as_deref(),
            Some("complete")
        );
        assert!(find_attr(network, "ow.storage.s3.headers.elapsed_ms").is_some());
        assert!(find_attr(network, "ow.storage.s3.body.first_byte_ms").is_some());
        let pause: f64 = find_attr(network, "ow.storage.s3.body.max_pending_ms")
            .unwrap()
            .parse()
            .unwrap();
        assert!(pause >= 50.0, "network pause was not recorded: {pause} ms");
        assert_eq!(
            find_attr(network, "http.response.body.size").as_deref(),
            Some("6")
        );
    }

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
    let parent = tracer.start("multipart-request");
    let multipart_parent = parent.span_context().span_id();
    let context = Context::current_with_span(parent);
    async {
        let result: Result<(), &str> = open_workshop_storage::shared::s3_telemetry::multipart(
            &bucket,
            "staging",
            open_workshop_storage::shared::s3_telemetry::MultipartOperation::UploadPart,
            async { Ok(()) },
        )
        .await;
        assert!(result.is_ok());
        let result: Result<(), &str> = open_workshop_storage::shared::s3_telemetry::multipart(
            &bucket,
            "staging",
            open_workshop_storage::shared::s3_telemetry::MultipartOperation::Complete,
            async { Err("secret-error") },
        )
        .await;
        assert!(result.is_err());
    }
    .with_context(context.clone())
    .await;
    context.span().end();
    {
        let spans = captured.lock().unwrap();
        let multipart: Vec<_> = spans
            .iter()
            .filter(|span| span.parent_span_id == multipart_parent)
            .collect();
        assert_eq!(multipart.len(), 2);
        assert!(multipart
            .iter()
            .all(|span| find_attr(span, "ow.storage.s3.tier").as_deref() == Some("staging")));
        assert!(multipart
            .iter()
            .all(|span| !format!("{:?} {:?}", span.attributes, span.status).contains("secret")));
        assert_eq!(
            multipart
                .iter()
                .filter(|span| matches!(span.status, Status::Error { .. }))
                .count(),
            1
        );
    }
    let parent = tracer.start("delete-request");
    let delete_parent = parent.span_context().span_id();
    let context = Context::current_with_span(parent);
    async { store.delete(&secret_path).await.unwrap() }
        .with_context(context.clone())
        .await;
    context.span().end();
    let spans = captured.lock().unwrap();
    let deleted = spans
        .iter()
        .find(|span| span.parent_span_id == delete_parent)
        .unwrap();
    assert_eq!(deleted.name, "S3.DeleteObjects");
    assert_eq!(
        find_attr(deleted, "ow.storage.s3.deleted_objects").as_deref(),
        Some("1")
    );
    assert!(!format!("{:?}", deleted.attributes).contains("private-token"));
}

#[test]
fn endpoint_metadata_omits_userinfo_path_and_query() {
    let store = open_workshop_storage::shared::s3_telemetry::instrument(
        Arc::new(InMemory::new()),
        "https://user:private-password@s3.example.test:8443/path?token=private-token",
        "bucket",
        "primary",
    )
    .unwrap();
    let debug = format!("{store:?}");
    assert!(debug.contains("s3.example.test"));
    assert!(!debug.contains("private-password"));
    assert!(!debug.contains("private-token"));
    assert!(!debug.contains("/path"));
}
