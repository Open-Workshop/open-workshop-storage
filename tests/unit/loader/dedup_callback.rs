use super::*;
use axum::{
    body::Body,
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn callback_transmits_trace_context_without_exposing_credentials() -> anyhow::Result<()> {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::{propagation::TraceContextPropagator, trace::SdkTracerProvider};

    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = Arc::new(tokio::sync::Mutex::new(Some(tx)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let app = Router::new().route(
        "/callback",
        post(move |headers: HeaderMap| {
            let tx = tx.clone();
            async move {
                if let Some(tx) = tx.lock().await.take() {
                    let _ = tx.send(headers.get("traceparent").cloned());
                }
                StatusCode::OK
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    global::set_text_map_propagator(TraceContextPropagator::new());
    let provider = SdkTracerProvider::builder().build();
    let span = provider.tracer("callback-test").start("loader callback");
    let context = Context::current_with_span(span);
    let trace_id = context.span().span_context().trace_id().to_string();
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("test-secret".into());
    let uri = format!("http://{address}/callback").parse()?;
    send_callback_inner(
        &config,
        &uri,
        &serde_json::json!({"job_id":"test"}),
        &context,
    )
    .await?;
    let header = rx
        .await?
        .ok_or_else(|| anyhow::anyhow!("traceparent missing"))?;
    assert!(header.to_str()?.starts_with(&format!("00-{trace_id}-")));
    context.span().end();
    provider.shutdown()?;
    server.abort();
    Ok(())
}

#[test]
fn only_final_success_acknowledges_delivery() -> anyhow::Result<()> {
    let mut headers = HeaderMap::new();
    for invalid in [
        None,
        Some("0"),
        Some("later"),
        Some("-1"),
        Some("4294967296"),
    ] {
        headers.clear();
        if let Some(value) = invalid {
            headers.insert(header::RETRY_AFTER, value.parse()?);
        }
        assert!(delivery_response(StatusCode::ACCEPTED, &headers).is_err());
    }
    headers.insert(header::RETRY_AFTER, "2".parse()?);
    assert_eq!(
        delivery_response(StatusCode::ACCEPTED, &headers)?,
        Delivery::Pending(2)
    );
    assert_eq!(
        delivery_response(StatusCode::OK, &headers)?,
        Delivery::Final
    );
    let error = delivery_response(StatusCode::SERVICE_UNAVAILABLE, &headers).unwrap_err();
    assert_eq!(
        error.downcast_ref::<Rejected>().and_then(|e| e.retry_after),
        Some(2)
    );
    assert!(delivery_response(StatusCode::NO_CONTENT, &headers).is_err());
    Ok(())
}

#[tokio::test]
async fn image_callback_retries_until_manager_commits() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let root = std::env::temp_dir().join(format!("ow-image-callback-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let id = uuid::Uuid::new_v4();
    let receipt = incoming
        .put_registered(&queue, id, 3, Body::from("img"))
        .await?;
    let key = format!("prepared/file/{id}");
    let attrs = serde_json::json!({"upload":{"job_id":id.simple().to_string(),"image_conversion":"webp",
        "storage_type":"avatar","callback_action":"avatar_set","callback_context":{"user_id":7},"target_path":"7.webp","resource_sort_order":null}});
    queue
        .enqueue_file("put_file", &key, &receipt.source, &attrs, id)
        .await?;
    queue.subscribe_notifications(&id.to_string()).await?;
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete',attempts=1 WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,?)").bind(id.to_string())
        .bind(serde_json::json!({"kind":"file","operation":"put_file","object_key":key,"size_bytes":3}).to_string()).execute(&db).await?;
    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("callback-test-secret".into());
    let checked = config.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let app = Router::new().route(
        "/callback",
        post(move |headers: HeaderMap| {
            let config = checked.clone();
            let calls = calls.clone();
            async move {
                let token = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "));
                let Some(payload) =
                    token.and_then(|t| auth::decode_transfer_jwt(&config, t, "manager"))
                else {
                    return StatusCode::FORBIDDEN.into_response();
                };
                if payload.get("transfer_kind").and_then(|v| v.as_str()) != Some("img")
                    || payload.get("target_path").and_then(|v| v.as_str()) != Some("7.webp")
                    || payload
                        .get("callback_context")
                        .and_then(|v| v.get("user_id"))
                        .and_then(|v| v.as_u64())
                        != Some(7)
                {
                    return StatusCode::FORBIDDEN.into_response();
                }
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    (StatusCode::ACCEPTED, [(header::RETRY_AFTER, "1")]).into_response()
                } else {
                    StatusCode::OK.into_response()
                }
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    config.manager_transfer_callback_url = Some(format!("http://{address}/callback"));
    let sender = Sender::new(
        queue.clone(),
        incoming.clone(),
        None,
        config.clone(),
        60,
        20,
    )?;
    let events = queue.pending_manager_uploads(20, "").await?;
    let event = events
        .iter()
        .find(|e| e.id == id.to_string())
        .ok_or_else(|| anyhow::anyhow!("image event missing"))?;
    sender.notify(event).await?;
    assert!(root.join(&receipt.source).exists());
    let reopened = Queue::open(&url, &name).await?;
    assert!(reopened
        .pending_notifications(100)
        .await?
        .iter()
        .any(|e| e.id == event.id));
    assert!(!reopened
        .pending_manager_uploads(20, "")
        .await?
        .iter()
        .any(|e| e.id == event.id));
    // The restarted sender must honor the deadline and not sleep for the
    // full 60-second fallback interval or release the source on 202.
    let restart = Sender::new(reopened, incoming.clone(), None, config, 60, 20)?;
    let shutdown = tokio_util::sync::CancellationToken::new();
    let task = tokio::spawn(restart.run(shutdown.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        while queue
            .pending_notifications(100)
            .await?
            .iter()
            .any(|e| e.id == event.id)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    shutdown.cancel();
    task.await?;
    queue.defer_callback(event, 2).await?;
    let deferred: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ow_dedup_job_notifications WHERE job_id=? AND retry_at IS NOT NULL",
    )
    .bind(&event.id)
    .fetch_one(&db)
    .await?;
    assert_eq!(deferred, 0);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(!root.join(&receipt.source).exists());
    assert!(!queue
        .pending_manager_uploads(20, "")
        .await?
        .iter()
        .any(|e| e.id == id.to_string()));
    server.abort();
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    drop(sender);
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn retries_until_manager_accepts_then_releases_and_acknowledges() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let root = std::env::temp_dir().join(format!("ow-callback-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let id = uuid::Uuid::new_v4();
    let receipt = incoming
        .put_registered(&queue, id, 3, Body::from("abc"))
        .await?;
    let key = format!("prepared/archive/{id}");
    let attributes = serde_json::json!({"upload":{"job_id":id.simple().to_string(),"mod_id":42,"pack_format":"7z"}});
    queue
        .enqueue_with_id(&key, &receipt.source, &attributes, id)
        .await?;
    queue.subscribe_notifications(&id.to_string()).await?;
    sqlx::query("UPDATE ow_dedup_jobs SET status='complete',attempts=1,finished_at=CURRENT_TIMESTAMP(6) WHERE id=?").bind(id.to_string()).execute(&db).await?;
    let result = serde_json::json!({"kind":"archive","operation":"ingest","object_key":key,"source_bytes":3,"logical_bytes":7});
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,?)")
        .bind(id.to_string())
        .bind(result.to_string())
        .execute(&db)
        .await?;

    let mut config = AppConfig::for_test();
    config.transfer_jwt_secret = Some("callback-test-secret".into());
    let checked_config = config.clone();
    let received = Arc::new(AtomicUsize::new(0));
    let calls = received.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let app = Router::new().route(
        "/callback",
        post(move |headers: HeaderMap| {
            let config = checked_config.clone();
            let calls = calls.clone();
            async move {
                let token = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "));
                let claims = token.and_then(|t| auth::decode_transfer_jwt(&config, t, "manager"));
                if claims
                    .as_ref()
                    .and_then(|p| p.get("storage_layout"))
                    .and_then(|v| v.as_str())
                    != Some("dedup-v1")
                    || claims
                        .as_ref()
                        .and_then(|p| p.get("mod_id"))
                        .and_then(|v| v.as_u64())
                        != Some(42)
                    || claims
                        .as_ref()
                        .and_then(|p| p.get("pack_format"))
                        .and_then(|v| v.as_str())
                        != Some("7z")
                {
                    return StatusCode::FORBIDDEN;
                }
                if claims
                    .as_ref()
                    .and_then(|p| p.get("status"))
                    .and_then(|v| v.as_str())
                    == Some("failed")
                    && claims
                        .as_ref()
                        .and_then(|p| p.get("reason"))
                        .and_then(|v| v.as_str())
                        != Some("processing_failed")
                {
                    return StatusCode::FORBIDDEN;
                }
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                }
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    config.manager_transfer_callback_url = Some(format!("http://{address}/callback"));
    let sender = Sender::new(queue.clone(), incoming.clone(), None, config, 1, 20)?;
    let events = queue.pending_manager_uploads(20, "").await?;
    let event = events
        .iter()
        .find(|e| e.id == id.to_string())
        .ok_or_else(|| anyhow::anyhow!("event missing"))?;
    assert!(sender.deliver(event).await.is_err());
    assert!(root.join(&receipt.source).exists());
    assert!(queue
        .pending_manager_uploads(20, "")
        .await?
        .iter()
        .any(|e| e.id == event.id));
    sender.deliver(event).await?;
    assert_eq!(received.load(Ordering::SeqCst), 2);
    assert!(!root.join(&receipt.source).exists());
    assert!(!queue
        .pending_manager_uploads(20, "")
        .await?
        .iter()
        .any(|e| e.id == event.id));
    assert!(queue.result(&id.to_string()).await?.is_some());
    let failed = uuid::Uuid::new_v4();
    let failed_receipt = incoming
        .put_registered(&queue, failed, 3, Body::from("bad"))
        .await?;
    let failed_key = format!("prepared/archive/{failed}");
    let failed_attrs = serde_json::json!({"upload":{"job_id":failed.simple().to_string(),"mod_id":42,"pack_format":"7z"}});
    queue
        .enqueue_with_id(&failed_key, &failed_receipt.source, &failed_attrs, failed)
        .await?;
    queue.subscribe_notifications(&failed.to_string()).await?;
    sqlx::query("UPDATE ow_dedup_jobs SET status='failed',attempts=1,error='private diagnostic',finished_at=CURRENT_TIMESTAMP(6) WHERE id=?").bind(failed.to_string()).execute(&db).await?;
    let events = queue.pending_manager_uploads(20, "").await?;
    let failure = events
        .iter()
        .find(|e| e.id == failed.to_string())
        .ok_or_else(|| anyhow::anyhow!("failure event missing"))?;
    assert!(queue
        .retry_failed(&failed.to_string())
        .await
        .unwrap_err()
        .is::<crate::loader::dedup::queue::NotificationPending>());
    received.store(0, Ordering::SeqCst);
    assert!(sender.deliver(failure).await.is_err());
    assert!(root.join(&failed_receipt.source).exists());
    sender.deliver(failure).await?;
    assert!(
        root.join(&failed_receipt.source).exists(),
        "failed source remains available for review"
    );
    assert!(!queue
        .pending_manager_uploads(20, "")
        .await?
        .iter()
        .any(|e| e.id == failure.id));
    assert!(queue
        .retry_failed(&failed.to_string())
        .await
        .unwrap_err()
        .is::<crate::loader::dedup::queue::UploadFailureReported>());
    assert_eq!(queue.abandon_failed(&failed.to_string()).await?, Some(true));
    incoming.release(&queue, failed).await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(failed.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(failed.to_string())
        .execute(&db)
        .await?;
    server.abort();
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    drop(sender);
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
