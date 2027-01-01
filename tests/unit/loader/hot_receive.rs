use super::*;
use crate::loader::dedup::service::hot_admission::{test_spec, AdmissionStatus, HotAdmission};
use http_body_util::BodyExt;
use object_store::aws::AmazonS3Builder;

#[tokio::test]
async fn read_ahead_overlaps_one_write_and_waits_for_checkpoint_on_disconnect() -> anyhow::Result<()>
{
    use std::time::Duration;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let stream = futures_util::stream::once(async move {
        let _ = tx.send(());
        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"abcdefgh"))
    });
    let mut reader = PartReader::new(
        Body::from_stream(stream),
        9,
        0,
        Sha256::new(),
        Duration::from_secs(2),
        4,
    );
    let save = async {
        rx.await?;
        Ok(())
    };
    let (_, first) =
        tokio::time::timeout(Duration::from_secs(2), reader.while_saving(save)).await??;
    assert_eq!(first.as_deref(), Some(&b"abcd"[..]));
    assert_eq!(reader.position, 4);
    assert_eq!(reader.next().await?.as_deref(), Some(&b"efgh"[..]));
    let mut saved = false;
    let checkpoint = async {
        tokio::task::yield_now().await;
        saved = true;
        Ok(())
    };
    assert!(reader.while_saving(checkpoint).await.is_err());
    assert!(saved);
    Ok(())
}

#[tokio::test]
async fn failed_put_does_not_wait_for_idle_client() {
    use std::time::Duration;
    let body = Body::from_stream(futures_util::stream::pending::<
        Result<bytes::Bytes, std::io::Error>,
    >());
    let mut reader = PartReader::new(body, 3, 0, Sha256::new(), Duration::from_secs(30), 3);
    let save = async { Err::<(), _>(anyhow::anyhow!("failed PUT")) };
    let result = tokio::time::timeout(Duration::from_secs(2), reader.while_saving(save)).await;
    assert!(matches!(result, Ok(Err(err)) if err.to_string() == "failed PUT"));
}

/// This test requires a freshly created, disposable Garage bucket and DB.
#[tokio::test]
#[ignore = "requires isolated local MySQL and Garage test bucket"]
async fn stream_to_s3_records_receipt_and_keeps_incomplete_attempt() -> anyhow::Result<()> {
    use opentelemetry::{global, trace::SpanId};
    use opentelemetry_sdk::{
        error::OTelSdkResult,
        logs::{LogBatch, LogExporter, SdkLogRecord, SdkLoggerProvider},
        trace::{SdkTracerProvider, SpanData, SpanExporter},
    };
    use std::sync::Mutex as StdMutex;
    #[derive(Debug, Clone)]
    struct CaptureSpans(Arc<StdMutex<Vec<SpanData>>>);
    impl SpanExporter for CaptureSpans {
        async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
            self.0.lock().unwrap().extend(spans);
            Ok(())
        }
    }
    #[derive(Debug, Clone)]
    struct CaptureLogs(Arc<StdMutex<Vec<SdkLogRecord>>>);
    impl LogExporter for CaptureLogs {
        async fn export(&self, logs: LogBatch<'_>) -> OTelSdkResult {
            self.0
                .lock()
                .unwrap()
                .extend(logs.iter().map(|(record, _)| record.clone()));
            Ok(())
        }
    }
    let captured_spans = Arc::new(StdMutex::new(Vec::new()));
    let captured_logs = Arc::new(StdMutex::new(Vec::new()));
    let trace_provider = SdkTracerProvider::builder()
        .with_simple_exporter(CaptureSpans(captured_spans.clone()))
        .build();
    let log_provider = SdkLoggerProvider::builder()
        .with_simple_exporter(CaptureLogs(captured_logs.clone()))
        .build();
    global::set_tracer_provider(trace_provider.clone());
    std::env::set_var("RUST_LOG", "info");
    crate::shared::telemetry::init_logging(Some(&log_provider))?;
    let url = std::env::var("OW_DEDUP_TEST_DATABASE_URL")?;
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "isolated test database required");
    let endpoint = std::env::var("OW_HOT_TEST_ENDPOINT")?;
    let bucket_name = std::env::var("OW_HOT_TEST_BUCKET")?;
    anyhow::ensure!(
        matches!(
            endpoint.as_str(),
            "http://127.0.0.1:3900" | "http://127.0.0.1:13900"
        ) && bucket_name.starts_with("ow-hot-cache-test-"),
        "isolated local bucket required"
    );
    let region = std::env::var("OW_HOT_TEST_REGION")?;
    let key = std::env::var("OW_HOT_TEST_ACCESS_KEY")?;
    let secret = std::env::var("OW_HOT_TEST_SECRET_KEY")?;
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let config = HotQueueConfig {
        public_listen: "127.0.0.1:18081".parse()?,
        endpoint: endpoint.clone(),
        bucket: bucket_name.clone(),
        region: region.clone(),
        access_key: key.clone(),
        secret_key: secret.clone(),
        max_files: 2,
        max_bytes: 20 * 1024 * 1024,
        part_bytes: 5 * 1024 * 1024,
        timeout_seconds: 30,
        upload_idle_seconds: 1,
        max_concurrent_uploads: 2,
        ticket_ttl_seconds: 120,
        notify_interval_ms: 2000,
        max_image_bytes: 1024 * 1024,
        recovery_batch_size: 50,
        recovery_grace_seconds: 60,
    };
    let admission = HotAdmission::open(
        pool.clone(),
        2,
        20 * 1024 * 1024,
        120,
        &config.storage_identity()?,
    )
    .await?;
    let uploads = HotUploads::open(pool.clone()).await?;
    let creds = s3::creds::Credentials::new(Some(&key), Some(&secret), None, None, None)?;
    let bucket = s3::Bucket::new(
        &bucket_name,
        s3::Region::Custom {
            region: region.clone(),
            endpoint: endpoint.clone(),
        },
        creds,
    )?
    .with_path_style();
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket_name)
            .with_region(region)
            .with_access_key_id(key)
            .with_secret_access_key(secret)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()?,
    );
    let receiver = HotReceiver::new(uploads.clone(), &config).await?;
    let mut other_config = config.clone();
    other_config.bucket.push_str("-different");
    assert!(HotReceiver::new(uploads.clone(), &other_config)
        .await
        .is_err());
    let id = uuid::Uuid::new_v4();
    let payload = vec![0x5a; 5 * 1024 * 1024 + 7];
    admission
        .register(id, payload.len() as u64, [1; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    let result = receiver
        .receive(
            id,
            [1; 32],
            payload.len() as u64,
            Body::from(payload.clone()),
        )
        .await?;
    assert_eq!(result.state, "stored");
    assert_eq!(result.sha256, Some(Sha256::digest(&payload).into()));
    assert_eq!(
        admission.status(id, [1; 32]).await?,
        Some(AdmissionStatus::Stored)
    );
    assert_eq!(
        store
            .get(&Path::from(result.object_key.clone()))
            .await?
            .bytes()
            .await?
            .as_ref(),
        payload
    );
    use tokio::io::AsyncReadExt;
    let (mut writer, mut reader) = tokio::io::duplex(64 * 1024);
    let task = tokio::spawn(async move {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.map(|_| bytes)
    });
    receiver.restore_to(id, &mut writer).await?;
    drop(writer);
    let restored_bytes = task.await??;
    assert_eq!(restored_bytes, payload);
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let root = std::env::temp_dir().join(format!("ow-hot-restore-{}", uuid::Uuid::new_v4()));
    std::fs::DirBuilder::new().mode(0o700).create(&root)?;
    let incoming = crate::loader::dedup::service::incoming::Incoming::open(
        &root,
        20 * 1024 * 1024,
        20 * 1024 * 1024,
        0,
    )?;
    let reserved_partial = root
        .join(".ow-incoming")
        .join(format!("part-{}", uuid::Uuid::new_v4()));
    std::fs::File::create(&reserved_partial)?.set_len(15 * 1024 * 1024)?;
    assert!(
        matches!(
            incoming.materialize_hot(&receiver, id).await,
            Err(crate::loader::dedup::service::incoming::IncomingError::Capacity)
        ),
        "an in-flight reservation counts against local capacity"
    );
    std::fs::remove_file(reserved_partial)?;
    let receipt = incoming.materialize_hot(&receiver, id).await?;
    assert_eq!(receipt.bytes, payload.len() as u64);
    let local = root.join(".ow-incoming").join(id.to_string());
    assert_eq!(std::fs::read(&local)?, payload);
    assert_eq!(std::fs::metadata(&local)?.permissions().mode() & 0o222, 0);
    incoming.materialize_hot(&receiver, id).await?;
    let unrelated = root
        .join(".ow-incoming")
        .join(uuid::Uuid::new_v4().to_string());
    std::fs::write(&unrelated, b"private source")?;
    std::fs::set_permissions(&unrelated, std::fs::Permissions::from_mode(0o400))?;
    drop(incoming);
    let incoming = crate::loader::dedup::service::incoming::Incoming::open(
        &root,
        20 * 1024 * 1024,
        20 * 1024 * 1024,
        0,
    )?;
    assert_eq!(incoming.cleanup_hot_after_restart(&pool).await?, 1);
    assert!(!local.exists());
    assert_eq!(std::fs::read(&unrelated)?, b"private source");
    std::fs::remove_file(unrelated)?;
    incoming.materialize_hot(&receiver, id).await?;
    assert_eq!(std::fs::read(&local)?, payload);
    std::fs::set_permissions(&local, std::fs::Permissions::from_mode(0o600))?;
    std::fs::write(&local, b"corrupt")?;
    assert!(incoming.materialize_hot(&receiver, id).await.is_err());
    drop(incoming);
    std::fs::remove_dir_all(&root)?;
    let held = receiver.hold(id)?;
    assert!(
        receiver.release_stored(id).await.is_err(),
        "active operation cannot race cleanup"
    );
    drop(held);
    receiver.release_stored(id).await?;
    receiver.release_stored(id).await?;
    assert_eq!(
        admission.status(id, [1; 32]).await?,
        Some(AdmissionStatus::Released)
    );
    // A final part ending exactly on the boundary must not be followed by
    // an empty part. Use uneven frames to verify the bytes at the join.
    let exact = uuid::Uuid::new_v4();
    assert!(receiver
        .receive(exact, [7; 32], 0, Body::empty())
        .await
        .is_err());
    assert!(uploads.get(exact).await?.is_none());
    let part = config.part_bytes;
    admission
        .register(exact, part as u64, [7; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    let frames = [
        bytes::Bytes::from(vec![1; part - 3]),
        bytes::Bytes::new(),
        bytes::Bytes::from_static(b"xyz"),
    ];
    let body = Body::from_stream(futures_util::stream::iter(
        frames.into_iter().map(Ok::<_, std::io::Error>),
    ));
    let stored = receiver.receive(exact, [7; 32], part as u64, body).await?;
    let saved = store
        .get(&Path::from(stored.object_key))
        .await?
        .bytes()
        .await?;
    assert_eq!(saved.len(), part);
    assert!(saved[..part - 3].iter().all(|&b| b == 1));
    assert_eq!(&saved[part - 3..], b"xyz");
    assert_eq!(stored.sha256, Some(Sha256::digest(&saved).into()));
    receiver.release_stored(exact).await?;

    // A disconnected browser can resume an archive after Loader restarts.
    let paused = uuid::Uuid::new_v4();
    let mut archive = vec![42u8; part * 2 + 37];
    archive[part..].fill(123);
    let total = archive.len() as u64;
    admission
        .register(paused, total, [31; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    assert!(receiver
        .receive_at(
            paused,
            [31; 32],
            total,
            Some(0),
            Body::from(archive[..part + 3].to_vec())
        )
        .await
        .is_err());
    let restarted = HotReceiver::new(uploads.clone(), &config).await?;
    assert!(!restarted.pending(0, 20).await?.contains(&paused));
    restarted.recover_pending(paused).await?;
    assert!(!admission.retire_abandoned(paused).await?);
    let progress = restarted.progress(paused).await?;
    use super::super::hot_resume::{OffsetConflict, UploadState, RESUME_SECONDS};
    assert_eq!(progress.state, UploadState::Paused);
    assert_eq!(progress.bytes, part as u64);
    assert!(progress
        .resume_seconds
        .is_some_and(
            |s| (RESUME_SECONDS.saturating_sub(100) as u64..=u64::from(RESUME_SECONDS))
                .contains(&s)
        ));
    let promoted: i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM ow_dedup_incoming WHERE id=?) OR EXISTS(SELECT 1 FROM ow_dedup_jobs WHERE id=?)")
        .bind(paused.to_string()).bind(paused.to_string()).fetch_one(&pool).await?;
    assert_eq!(promoted, 0);

    assert_eq!(
        restarted.parts(paused).await?[0]["sha256"],
        Sha256::digest(&archive[..part])
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    for (binding, offset) in [([32; 32], part), ([31; 32], part + 1), ([31; 32], 0)] {
        assert!(restarted
            .receive_at(
                paused,
                binding,
                total,
                Some(offset as u64),
                Body::from(archive[offset..].to_vec())
            )
            .await
            .is_err());
        assert_eq!(restarted.parts(paused).await?.len(), 1);
    }
    // Lose the connection again after another full part and a short prefix.
    assert!(restarted
        .receive_at(
            paused,
            [31; 32],
            total,
            Some(part as u64),
            Body::from(archive[part..2 * part + 5].to_vec()),
        )
        .await
        .is_err());
    restarted.recover_pending(paused).await?;
    assert_eq!(restarted.progress(paused).await?.bytes, 2 * part as u64);
    assert_eq!(restarted.parts(paused).await?.len(), 2);
    let stored = restarted
        .receive_at(
            paused,
            [31; 32],
            total,
            Some(2 * part as u64),
            Body::from(archive[2 * part..].to_vec()),
        )
        .await?;
    assert_eq!(stored.sha256, Some(Sha256::digest(&archive).into()));
    assert_eq!(
        store
            .get(&Path::from(stored.object_key))
            .await?
            .bytes()
            .await?[..],
        archive
    );
    assert!(!restarted.cancel_partial(&admission, paused).await?);
    restarted.release_stored(paused).await?;
    assert!(restarted.parts(paused).await?.is_empty());

    let cancelled = uuid::Uuid::new_v4();
    admission
        .register(cancelled, total, [37; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    assert!(receiver
        .receive_at(
            cancelled,
            [37; 32],
            total,
            Some(0),
            Body::from(archive[..part].to_vec())
        )
        .await
        .is_err());
    let active = receiver.hold(cancelled)?;
    assert!(!receiver.cancel_partial(&admission, cancelled).await?);
    drop(active);
    assert_eq!(receiver.parts(cancelled).await?.len(), 1);
    assert!(receiver.cancel_partial(&admission, cancelled).await?);
    assert!(receiver.cancel_partial(&admission, cancelled).await?);
    assert!(receiver.parts(cancelled).await?.is_empty());
    assert!(admission
        .register(cancelled, total, [37; 32], &test_spec())
        .await
        .is_err());
    assert!(uploads.is_released(cancelled).await?);

    let expired = uuid::Uuid::new_v4();
    admission
        .register(expired, total, [35; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    assert!(receiver
        .receive_at(
            expired,
            [35; 32],
            total,
            Some(0),
            Body::from(archive[..part].to_vec())
        )
        .await
        .is_err());
    sqlx::query("UPDATE ow_hot_uploads SET updated_at=CURRENT_TIMESTAMP(6)-INTERVAL ? SECOND WHERE upload_id=?")
        .bind(RESUME_SECONDS+1).bind(expired.to_string()).execute(&pool).await?;
    let elapsed = receiver.progress(expired).await?;
    assert_eq!(elapsed.state, UploadState::Recovering);
    assert!(elapsed.resume_seconds.is_none());
    assert!(receiver.pending(0, 20).await?.contains(&expired));
    let late = receiver
        .receive_at(
            expired,
            [35; 32],
            total,
            Some(2 * part as u64),
            Body::from(archive[2 * part..].to_vec()),
        )
        .await;
    assert!(matches!(late, Err(e) if e.is::<OffsetConflict>()));
    receiver.recover_pending(expired).await?;
    assert!(uploads.get(expired).await?.is_none());
    assert!(receiver.parts(expired).await?.is_empty());
    admission.release_after_cleanup(expired).await?;

    let oversized = uuid::Uuid::new_v4();
    admission
        .register(oversized, 3, [8; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    assert!(receiver
        .receive(oversized, [8; 32], 3, Body::from("abcd"))
        .await
        .is_err());
    receiver.recover_pending(oversized).await?;
    admission.release_after_cleanup(oversized).await?;

    // S3 completed but the Loader lost the response before publishing the
    // receipt. A fresh reader must verify the object before committing it.
    let ambiguous = uuid::Uuid::new_v4();
    admission
        .register(ambiguous, 4, [3; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    let attempt = uploads.begin(ambiguous, [3; 32], 4).await?;
    let initialized = bucket
        .initiate_multipart_upload(&attempt.object_key, "application/octet-stream")
        .await?;
    uploads
        .set_multipart(&attempt, &initialized.upload_id)
        .await?;
    let part = bucket
        .put_multipart_chunk(
            b"data".to_vec(),
            &attempt.object_key,
            1,
            &initialized.upload_id,
            "application/octet-stream",
        )
        .await?;
    uploads
        .completing(&attempt, Sha256::digest(b"data").into())
        .await?;
    assert!(
        !receiver.reconcile_completed(ambiguous).await?,
        "uncompleted object cannot be published"
    );
    bucket
        .complete_multipart_upload(&attempt.object_key, &initialized.upload_id, vec![part])
        .await?;
    store
        .put(
            &Path::from(attempt.object_key.clone()),
            bytes::Bytes::from_static(b"evil").into(),
        )
        .await?;
    assert!(
        receiver.reconcile_completed(ambiguous).await.is_err(),
        "digest mismatch cannot be published"
    );
    assert_eq!(
        admission.status(ambiguous, [3; 32]).await?,
        Some(AdmissionStatus::Reserved)
    );
    store
        .put(
            &Path::from(attempt.object_key.clone()),
            bytes::Bytes::from_static(b"data").into(),
        )
        .await?;
    assert!(receiver.reconcile_completed(ambiguous).await?);
    assert_eq!(
        admission.status(ambiguous, [3; 32]).await?,
        Some(AdmissionStatus::Stored)
    );
    receiver.release_stored(ambiguous).await?;
    let truncated = uuid::Uuid::new_v4();
    admission
        .register(truncated, 100, [2; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    assert!(receiver
        .receive(truncated, [2; 32], 100, Body::from("short"))
        .await
        .is_err());
    let failed = uploads
        .get(truncated)
        .await?
        .ok_or_else(|| anyhow::anyhow!("attempt missing"))?;
    assert_eq!(failed.state, "receiving");
    assert!(admission.release_after_cleanup(truncated).await.is_err());
    assert!(uploads.pending(0, 10).await?.contains(&truncated));
    let active = receiver.hold(truncated)?;
    assert!(receiver.recover_pending(truncated).await.is_err());
    drop(active);
    receiver.recover_pending(truncated).await?;
    assert!(uploads.get(truncated).await?.is_none());
    assert_eq!(
        admission.status(truncated, [2; 32]).await?,
        Some(AdmissionStatus::Reserved)
    );
    admission.release_after_cleanup(truncated).await?;
    let stalled = uuid::Uuid::new_v4();
    admission
        .register(stalled, 10, [4; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    let body = Body::from_stream(futures_util::stream::pending::<
        Result<bytes::Bytes, std::io::Error>,
    >());
    let error = receiver
        .receive(stalled, [4; 32], 10, body)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("stalled"));
    receiver.recover_pending(stalled).await?;
    admission.release_after_cleanup(stalled).await?;

    // Exercise the actual worker with a ZIP received through the hot bucket.
    // The main bucket is a separate local Garage bucket under a unique prefix.
    use object_store::prefix::PrefixStore;
    use std::io::{Cursor, Read};
    let main_bucket = std::env::var("GARAGE_DEFAULT_BUCKET")?;
    anyhow::ensure!(
        main_bucket == "ow-storage-dev",
        "local main bucket required"
    );
    let prefix = format!("__ow_hot_worker_test/{}", uuid::Uuid::new_v4());
    let main_store: Arc<dyn ObjectStore> = Arc::new(PrefixStore::new(
        AmazonS3Builder::new()
            .with_endpoint(&config.endpoint)
            .with_bucket_name(&main_bucket)
            .with_region(&config.region)
            .with_access_key_id(&config.access_key)
            .with_secret_access_key(&config.secret_key)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()?,
        prefix.as_str(),
    ));
    let main_store = crate::shared::s3_telemetry::instrument(
        main_store,
        &config.endpoint,
        &main_bucket,
        "primary",
    )?;
    let main_s3 = s3::Bucket::new(
        &main_bucket,
        s3::Region::Custom {
            region: config.region.clone(),
            endpoint: config.endpoint.clone(),
        },
        s3::creds::Credentials::new(
            Some(&config.access_key),
            Some(&config.secret_key),
            None,
            None,
            None,
        )?,
    )?
    .with_path_style();
    let root = std::env::temp_dir().join(format!("ow-hot-worker-{}", uuid::Uuid::new_v4()));
    let source = root.join("sources");
    let staging = root.join("staging");
    std::fs::create_dir(&root)?;
    std::fs::create_dir(&source)?;
    std::fs::DirBuilder::new().mode(0o700).create(&staging)?;
    let incoming = Arc::new(crate::loader::dedup::service::incoming::Incoming::open(
        &source,
        1024 * 1024,
        1024 * 1024,
        0,
    )?);
    let settings = crate::loader::dedup::service::Settings {
        socket: root.join("unused.sock"),
        source_root: source.clone(),
        file_source_root: source.clone(),
        staging_root: staging.clone(),
        database_url: url.clone(),
        database_name: db.clone(),
        s3_endpoint: config.endpoint.clone(),
        s3_bucket: main_bucket.clone(),
        s3_prefix: prefix.clone(),
        s3_region: config.region.clone(),
        s3_access_key: config.access_key.clone(),
        s3_secret_key: config.secret_key.clone(),
        staging_limit: 10 * 1024 * 1024,
        staging_budget: Arc::new(crate::loader::dedup::staging::StagingBudget::new(
            10 * 1024 * 1024,
        )?),
        checkpoint_max_chunks: 10000,
        checkpoint_max_manifest_bytes: 1048576,
        disk_reserve: 0,
        max_source: 1024 * 1024,
        max_unpacked: 1024 * 1024,
        pack_limit: 1024 * 1024,
        response_layout: crate::shared::dedup_response_layout::Settings::new(
            4, 4096, 1048576, 1048576,
        )
        .unwrap(),
        archive_workers: 1,
        resource_workers: 1,
        db_max_connections: 5,
        pack_upload_concurrency: 2,
        pack_upload_memory_limit: 1024 * 1024 * 1024,
        resource_upload_concurrency: 2,
        resource_upload_memory_limit: 33554432,
        chunk_params: crate::loader::dedup::service::ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        },
        compression_level: 1,
        max_lzma_dictionary_bytes: 64 * 1024 * 1024,
        max_archive_entries: 100_000,
        read_bytes_per_second: 100 * 1024 * 1024,
        s3_timeout_seconds: 30,
        pack_confirm_timeout_seconds: 30,
        pack_confirm_interval_seconds: 1,
        worker_retry_seconds: 60,
        worker_idle_seconds: 2,
        recovery_interval_seconds: 60,
        cleanup_interval_seconds: 600,
        cleanup_timeout_seconds: 30,
        cleanup_grace_seconds: 86400,
        cleanup_batch_size: 10,
        callback_poll_seconds: 1,
        callback_batch_size: 20,
        incoming_upload_timeout_seconds: 60,
        s3_checksum_verified: false,
        incoming_limit: Some(1024 * 1024),
        image_limits: None,
    };
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let worker = queue
        .worker_for_storage(
            &config.endpoint,
            &format!("{main_bucket}/{prefix}"),
            &config.region,
        )
        .await?;
    let receiver = Arc::new(receiver);
    let background = tokio::spawn(crate::loader::dedup::service::worker::worker_loop(
        worker,
        queue.read_pool(),
        settings,
        main_store.clone(),
        main_s3,
        crate::loader::dedup::service::worker::Sources {
            incoming: Some(incoming),
            hot: Some(receiver.clone()),
            resource_gate: None,
            resource_leader: true,
        },
        tokio_util::sync::CancellationToken::new(),
    ));
    let content = format!("hot worker roundtrip {}", uuid::Uuid::new_v4());
    let bytes = crate::loader::dedup::zip_fixture::zip_files(&[("file.txt", content.as_bytes())]);
    let upload = uuid::Uuid::new_v4();
    admission
        .register(upload, bytes.len() as u64, [5; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    receiver
        .receive(upload, [5; 32], bytes.len() as u64, Body::from(bytes))
        .await?;
    let object_key = format!("prepared/archive/{upload}");
    queue
        .enqueue_with_id(
            &object_key,
            &format!(".ow-incoming/{upload}"),
            &serde_json::json!({}),
            upload,
        )
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&upload.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("job missing"))?;
            if job.status == "complete" {
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "failed" {
                anyhow::bail!("worker failed: {:?}", job.error);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await??;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let complete = {
                let spans = captured_spans.lock().unwrap();
                spans.iter().any(|span| {
                    span.name == "Storage: process job attempt"
                        && span.attributes.iter().any(|a| {
                            a.key.as_str() == "ow.storage.job.id"
                                && a.value.to_string() == upload.to_string()
                        })
                }) && spans
                    .iter()
                    .any(|span| span.name == "Storage: commit archive batch")
            };
            if complete {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await?;
    log_provider.force_flush()?;
    {
        let spans = captured_spans.lock().unwrap();
        let job = spans
            .iter()
            .find(|span| {
                span.name == "Storage: process job attempt"
                    && span.attributes.iter().any(|a| {
                        a.key.as_str() == "ow.storage.job.id"
                            && a.value.to_string() == upload.to_string()
                    })
            })
            .unwrap();
        let restore = spans
            .iter()
            .find(|span| {
                span.name == "Storage: restore queued upload"
                    && span.parent_span_id == job.span_context.span_id()
            })
            .unwrap();
        let s3_read = spans
            .iter()
            .find(|span| {
                span.name == "S3.GetObject" && span.parent_span_id == restore.span_context.span_id()
            })
            .unwrap();
        assert_eq!(job.span_context.trace_id(), s3_read.span_context.trace_id());
        let batch = spans
            .iter()
            .find(|span| {
                span.name == "Storage: commit archive batch"
                    && span.attributes.iter().any(|a| {
                        a.key.as_str() == "ow.storage.job.ids"
                            && a.value.to_string().contains(&upload.to_string())
                    })
            })
            .unwrap();
        assert_eq!(batch.parent_span_id, SpanId::INVALID);
        assert_ne!(batch.span_context.trace_id(), job.span_context.trace_id());
        assert!(spans.iter().any(|span| span.name == "S3.PutObject"
            && span.span_context.trace_id() == batch.span_context.trace_id()));
        let logs = captured_logs.lock().unwrap();
        let started = logs
            .iter()
            .find(|record| {
                record
                    .body()
                    .is_some_and(|body| format!("{body:?}").contains("dedup job started"))
            })
            .unwrap();
        assert_eq!(
            started.trace_context().unwrap().trace_id,
            job.span_context.trace_id()
        );
        let done = logs
            .iter()
            .find(|record| {
                record
                    .body()
                    .is_some_and(|body| format!("{body:?}").contains("dedup batch complete"))
            })
            .unwrap();
        assert_eq!(
            done.trace_context().unwrap().trace_id,
            batch.span_context.trace_id()
        );
    }
    assert!(!source
        .join(".ow-incoming")
        .join(upload.to_string())
        .exists());
    // A bad archive must keep the failure log in the same attempt trace.
    let bad_upload = uuid::Uuid::new_v4();
    admission
        .register(bad_upload, 4, [6; 32], &test_spec())
        .await?;
    admission.admit_next().await?;
    receiver
        .receive(bad_upload, [6; 32], 4, Body::from("nope"))
        .await?;
    queue
        .enqueue_with_id(
            &format!("prepared/archive/{bad_upload}"),
            &format!(".ow-incoming/{bad_upload}"),
            &serde_json::json!({"upload":{"job_id":bad_upload.simple().to_string(),"mod_id":42}}),
            bad_upload,
        )
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let failed = queue
                .get(&bad_upload.to_string())
                .await?
                .is_some_and(|job| job.status == "failed");
            let traced = captured_spans.lock().unwrap().iter().any(|span| {
                span.name == "Storage: process job attempt"
                    && span.attributes.iter().any(|a| {
                        a.key.as_str() == "ow.storage.job.id"
                            && a.value.to_string() == bad_upload.to_string()
                    })
            });
            if failed && traced {
                break Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await??;
    log_provider.force_flush()?;
    {
        let spans = captured_spans.lock().unwrap();
        let failed = spans
            .iter()
            .find(|span| {
                span.name == "Storage: process job attempt"
                    && span.attributes.iter().any(|a| {
                        a.key.as_str() == "ow.storage.job.id"
                            && a.value.to_string() == bad_upload.to_string()
                    })
            })
            .unwrap();
        assert!(matches!(
            failed.status,
            opentelemetry::trace::Status::Error { .. }
        ));
        let logs = captured_logs.lock().unwrap();
        let failure = logs
            .iter()
            .find(|record| {
                record
                    .body()
                    .is_some_and(|body| format!("{body:?}").contains("dedup job failed"))
            })
            .unwrap();
        assert_eq!(
            failure.trace_context().unwrap().trace_id,
            failed.span_context.trace_id()
        );
    }
    let catalog = crate::distributor::dedup::catalog::Catalog::connect(
        &url,
        &db,
        &config.endpoint,
        &format!("{main_bucket}/{prefix}"),
        &config.region,
        3000,
    )
    .await?;
    let archive = catalog
        .archive(&object_key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("archive missing"))?;
    let plan = crate::distributor::dedup::plan::build(
        &archive.manifest,
        &archive.chunks,
        1024 * 1024,
        1024 * 1024,
    )?;
    let compressed = crate::distributor::dedup::stream::body_with_integrity(
        plan,
        main_store.clone(),
        None,
        None,
        Arc::new(crate::distributor::dedup::integrity::IntegrityPolicy::new(
            100, 2,
        )?),
    )
    .collect()
    .await?
    .to_bytes();
    let mut tar = tar::Archive::new(Cursor::new(zstd::stream::decode_all(Cursor::new(
        compressed,
    ))?));
    let mut entry = tar
        .entries()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("empty archive"))??;
    let mut decoded = String::new();
    entry.read_to_string(&mut decoded)?;
    assert_eq!(decoded, content);
    receiver.release_stored(upload).await?;
    let failed_id = bad_upload.to_string();
    queue.subscribe_notifications(&failed_id).await?;
    assert!(!queue
        .reported_failed_hot_uploads(20, "")
        .await?
        .contains(&failed_id));
    let failed = queue
        .get(&failed_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("failed job missing"))?;
    assert_eq!(
        queue
            .acknowledge_notification(&failed_id, failed.attempts, "failed")
            .await?,
        crate::loader::dedup::queue::NotificationAck::Acknowledged
    );
    assert!(queue
        .reported_failed_hot_uploads(20, "")
        .await?
        .contains(&failed_id));
    assert_eq!(queue.abandon_failed(&failed_id).await?, Some(true));
    receiver.release_stored(bad_upload).await?;
    assert_eq!(
        admission.status(bad_upload, [6; 32]).await?,
        Some(AdmissionStatus::Released)
    );
    assert!(!queue
        .reported_failed_hot_uploads(20, "")
        .await?
        .contains(&failed_id));
    assert_eq!(
        queue
            .get(&failed_id)
            .await?
            .map(|job| job.status)
            .as_deref(),
        Some("failed")
    );
    background.abort();
    while let Some(item) = main_store.list(None).try_next().await? {
        main_store.delete(&item.location).await?;
    }
    std::fs::remove_dir_all(root)?;
    log_provider.shutdown()?;
    trace_provider.shutdown()?;
    Ok(())
}
