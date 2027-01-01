use super::*;
use axum::{body::to_bytes, http::Request};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use futures_util::StreamExt;
use hmac::{Hmac, KeyInit, Mac};
use opentelemetry::global;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    propagation::TraceContextPropagator,
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};
use tower::ServiceExt;

#[derive(Debug, Clone)]
struct CaptureSpans(std::sync::Arc<std::sync::Mutex<Vec<SpanData>>>);
impl SpanExporter for CaptureSpans {
    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}

fn token(id: uuid::Uuid, mod_id: u64) -> String {
    signed(serde_json::json!({
        "job_id": id.simple().to_string(), "aud": "storage", "iss": "manager",
        "transfer_kind": "archive", "mod_id": mod_id, "build_id": mod_id,
        "target_path": format!("mods/{mod_id}/builds/{}",id.simple()), "pack_format": "zip",
    }))
}

fn signed(mut payload: serde_json::Value) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300;
    payload["exp"] = exp.into();
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
    let input = format!("{header}.{payload}");
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(b"test-only-secret").unwrap();
    mac.update(input.as_bytes());
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    )
}

#[tokio::test]
#[ignore = "requires isolated local MySQL and Garage test bucket"]
async fn websocket_queue_upload_and_restart_recovery() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(CaptureSpans(captured.clone()))
        .build();
    global::set_tracer_provider(provider.clone());
    global::set_text_map_propagator(TraceContextPropagator::new());
    let url = std::env::var("OW_DEDUP_TEST_DATABASE_URL")?;
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    let endpoint = std::env::var("OW_HOT_TEST_ENDPOINT")?;
    let bucket = std::env::var("OW_HOT_TEST_BUCKET")?;
    anyhow::ensure!(
        db.ends_with("_test")
            && matches!(
                endpoint.as_str(),
                "http://127.0.0.1:3900" | "http://127.0.0.1:13900"
            )
            && bucket.starts_with("ow-hot-cache-test-"),
        "isolated local test stores required"
    );
    let config = super::super::hot_queue_config::HotQueueConfig {
        public_listen: "127.0.0.1:18081".parse()?,
        endpoint,
        bucket,
        region: std::env::var("OW_HOT_TEST_REGION")?,
        access_key: std::env::var("OW_HOT_TEST_ACCESS_KEY")?,
        secret_key: std::env::var("OW_HOT_TEST_SECRET_KEY")?,
        max_files: 1,
        max_bytes: 10,
        part_bytes: 5 * 1024 * 1024,
        timeout_seconds: 30,
        upload_idle_seconds: 30,
        max_concurrent_uploads: 1,
        ticket_ttl_seconds: 120,
        notify_interval_ms: 20,
        max_image_bytes: 10,
        recovery_batch_size: 10,
        recovery_grace_seconds: 60,
    };
    let queue = Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(
        pool.clone(),
        config.max_files,
        config.max_bytes,
        config.ticket_ttl_seconds,
        &config.storage_identity()?,
    )
    .await?;
    let uploads = super::super::hot_uploads::HotUploads::open(pool.clone()).await?;
    let receiver = Arc::new(HotReceiver::new(uploads, &config).await?);
    let mut app_config = AppConfig::for_test();
    app_config.transfer_jwt_secret = Some("test-only-secret".into());
    app_config.transfer_max_bytes = Some(100);
    let public = HotPublic {
        queue: queue.clone(),
        admission: admission.clone(),
        receiver: receiver.clone(),
        config: app_config,
        image_enabled: true,
        max_source_bytes: 100,
        max_image_bytes: 10,
        max_queue_bytes: 10,
        notify_interval_ms: 20,
        recovery_batch_size: 10,
        recovery_grace_seconds: 60,
        shutdown: tokio_util::sync::CancellationToken::new(),
        tasks: tokio_util::task::TaskTracker::new(),
    };
    let app = router(public.clone());
    assert_eq!(
        app.clone()
            .oneshot(Request::get("/healthz").body(Body::empty())?)
            .await?
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(Request::get("/jobs").body(Body::empty())?)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let private = super::super::api::router(queue.clone(), None, 60);
    assert_eq!(
        private
            .oneshot(Request::post("/transfer/prepare").body(Body::empty())?)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    for path in ["/transfer/prepare", "/transfer/upload"] {
        let preflight = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri(path)
                    .header("origin", "https://openworkshop.miskler.ru")
                    .header("access-control-request-method", "POST")
                    .header("access-control-request-headers", "content-type")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(preflight.status(), StatusCode::OK);
        assert_eq!(preflight.headers()["access-control-allow-origin"], "*");
        assert!(preflight.headers()["access-control-allow-methods"]
            .to_str()?
            .contains("POST"));
        assert!(preflight.headers()["access-control-allow-headers"]
            .to_str()?
            .contains("Content-Type"));
    }
    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    let tok_a = token(a, 1);
    let tok_b = token(b, 2);
    let prepare = |token: &str| {
        Request::post("/transfer/prepare")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"size":4}"#))
            .unwrap()
    };
    let stale = Request::post("/transfer/upload?offset=2")
        .header("authorization", format!("Bearer {tok_a}"))
        .header("content-length", 2)
        .body(Body::from("ta"))?;
    assert_eq!(
        app.clone().oneshot(stale).await?.status(),
        StatusCode::CONFLICT
    );
    for (job_id, status) in [(a, StatusCode::OK), (b, StatusCode::FORBIDDEN)] {
        let grant = signed(serde_json::json!({
            "job_id":a.to_string(),"operation":"progress","aud":"storage-management","iss":"manager",
        }));
        let probe = Request::post("/transfer/progress")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!("job_id={job_id}")))?;
        assert_eq!(app.clone().oneshot(probe).await?.status(), status);
    }
    let first = app.clone().oneshot(prepare(&tok_a)).await?;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()["access-control-allow-origin"], "*");
    let first: serde_json::Value =
        serde_json::from_slice(&to_bytes(first.into_body(), 4096).await?)?;
    assert_eq!(first["status"], "ready");
    assert_eq!(first["retry_interval_ms"], config.notify_interval_ms);
    let cancel = |id: uuid::Uuid, authorized: bool| {
        let grant = if authorized {
            signed(serde_json::json!({
                "job_id": id.to_string(), "operation": "abandon",
                "aud": "storage-management", "iss": "manager",
            }))
        } else {
            "invalid".to_owned()
        };
        Request::post("/transfer/abandon")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!("job_id={id}")))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(cancel(a, false)).await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone().oneshot(cancel(a, true)).await?.status(),
        StatusCode::CONFLICT
    );
    let separate = uuid::Uuid::new_v4();
    for (operation, expected) in [
        ("abandon", StatusCode::FORBIDDEN),
        ("cancel", StatusCode::NO_CONTENT),
    ] {
        let grant = signed(
            serde_json::json!({"operation":operation, "job_id":separate.to_string(),
            "aud":"storage-management","iss":"manager"}),
        );
        let req = Request::post("/transfer/cancel")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("authorization", format!("Bearer {grant}"))
            .body(Body::from(format!("job_id={separate}")))?;
        assert_eq!(app.clone().oneshot(req).await?.status(), expected);
    }
    assert_eq!(
        app.clone()
            .oneshot(prepare(&token(separate, 4)))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let abandoned = uuid::Uuid::new_v4();
    assert_eq!(
        app.clone().oneshot(cancel(abandoned, true)).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.clone()
            .oneshot(prepare(&token(abandoned, 3)))
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let second = app.clone().oneshot(prepare(&tok_b)).await?;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&to_bytes(second.into_body(), 4096).await?)?
            ["status"],
        "waiting"
    );
    assert_eq!(
        app.clone().oneshot(prepare(&token(a, 99))).await?.status(),
        StatusCode::CONFLICT
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let (mut socket, _) = tokio_tungstenite::connect_async(format!(
        "ws://{address}/transfer/ws/{}?token={tok_b}",
        b.simple()
    ))
    .await?;
    let first = tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("websocket closed"))??;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(first.to_text()?)?["status"],
        "waiting"
    );
    let heartbeat = tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("websocket closed before heartbeat"))??;
    assert!(heartbeat.is_ping());
    drop(socket);
    let (mut socket, _) = tokio_tungstenite::connect_async(format!(
        "ws://{address}/transfer/ws/{}?token={tok_b}",
        b.simple()
    ))
    .await?;
    let reconnected = tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("reconnected websocket closed"))??;
    let reconnected: serde_json::Value = serde_json::from_str(reconnected.to_text()?)?;
    assert_eq!(reconnected["status"], "waiting");
    assert_eq!(reconnected["position"], 1);
    admission.release_after_cleanup(a).await?;
    let next = tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("websocket closed"))??;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(next.to_text()?)?["status"],
        "ready"
    );
    drop(socket);
    server.abort();
    let request = Request::post("/transfer/upload")
        .header("authorization", format!("Bearer {tok_b}"))
        .header(
            "traceparent",
            "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01",
        )
        .header("content-length", 4)
        .body(Body::from("data"))?;
    let result = router(public.clone())
        .layer(axum::middleware::from_fn(
            crate::shared::telemetry::trace_request,
        ))
        .oneshot(request)
        .await?;
    assert_eq!(result.status(), StatusCode::ACCEPTED);
    let _ = to_bytes(result.into_body(), 4096).await?;
    for _ in 0..50 {
        if captured
            .lock()
            .unwrap()
            .iter()
            .any(|span| span.name == "Storage: upload progress")
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    {
        let spans = captured.lock().unwrap();
        let server = spans
            .iter()
            .find(|span| span.name == "POST /transfer/upload")
            .unwrap();
        let child = spans
            .iter()
            .find(|span| span.name == "Storage: receive upload")
            .unwrap();
        assert_eq!(child.parent_span_id, server.span_context.span_id());
        assert_eq!(
            child.span_context.trace_id(),
            server.span_context.trace_id()
        );
        assert!(
            server
                .attributes
                .iter()
                .any(|a| a.key.as_str() == "ow.storage.job.id"
                    && a.value.to_string() == b.to_string())
        );
        assert!(!format!("{:?}", server.attributes).contains(&tok_b));
        let progress = spans
            .iter()
            .find(|span| span.name == "Storage: upload progress")
            .unwrap();
        assert_eq!(progress.parent_span_id, opentelemetry::SpanId::INVALID);
        assert_ne!(
            progress.span_context.trace_id(),
            server.span_context.trace_id()
        );
        assert!(
            progress
                .attributes
                .iter()
                .any(|a| a.key.as_str() == "ow.storage.job.id"
                    && a.value.to_string() == b.to_string())
        );
    }
    let queued = serde_json::to_value(public.receiver.progress(b).await?)?;
    assert_eq!(queued["state"], "queued");
    assert_eq!(queued["work"]["phase"], "waiting");
    assert_eq!(queued["work"]["attempt"], 0);
    sqlx::query("UPDATE ow_dedup_jobs SET attempts=1 WHERE id=?")
        .bind(b.to_string())
        .execute(&pool)
        .await?;
    let retrying = serde_json::to_value(public.receiver.progress(b).await?)?;
    assert_eq!(retrying["work"]["phase"], "retrying");
    assert_eq!(retrying["work"]["attempt"], 1);
    assert!(retrying["work"].get("verified_bytes").is_none());
    assert!(!public.receiver.cancel_partial(&public.admission, b).await?);
    assert!(queue.get(&b.to_string()).await?.is_some());
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(b.to_string())
        .execute(&pool)
        .await?;
    assert_eq!(public.recover_jobs().await?, 1);
    assert!(queue.get(&b.to_string()).await?.is_some());
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(b.to_string())
        .execute(&pool)
        .await?;
    receiver.release_stored(b).await?;

    // The client can disappear while the S3 receiver is still completing.
    // Shutdown must wait for that detached receiver and leave its completed
    // upload recoverable even though the HTTP handler never enqueued it.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !public.tasks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let c = uuid::Uuid::new_v4();
    let tok_c = token(c, 4);
    let prepared = router(public.clone()).oneshot(prepare(&tok_c)).await?;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&to_bytes(prepared.into_body(), 4096).await?)?
            ["status"],
        "ready"
    );
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let body = futures_util::stream::once(async move {
        let _ = release_rx.await;
        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"data"))
    });
    let upload = tokio::spawn(
        router(public.clone()).oneshot(
            Request::post("/transfer/upload")
                .header("authorization", format!("Bearer {tok_c}"))
                .header("content-length", 4)
                .body(Body::from_stream(body))?,
        ),
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while public.tasks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    upload.abort();
    public.shutdown.cancel();
    public.tasks.close();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), public.tasks.wait())
            .await
            .is_err(),
        "shutdown must wait for the detached S3 receiver"
    );
    release_tx.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), public.tasks.wait()).await?;
    assert!(public.recover_jobs().await? >= 1);
    assert!(queue.get(&c.to_string()).await?.is_some());
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(c.to_string())
        .execute(&pool)
        .await?;
    receiver.release_stored(c).await?;
    provider.shutdown()?;
    Ok(())
}
