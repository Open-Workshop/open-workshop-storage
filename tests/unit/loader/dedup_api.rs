use super::*;
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use tower::ServiceExt;

#[test]
fn queue_outages_are_retryable_and_retired_sources_conflict() {
    let outage: anyhow::Error = sqlx::Error::PoolTimedOut.into();
    assert_eq!(
        queue_error(&outage).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let retired: anyhow::Error = crate::loader::dedup::queue::IncomingRegistryError::Retired.into();
    assert_eq!(queue_error(&retired).status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn disconnected_release_remains_tracked_until_it_finishes() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let root = std::env::temp_dir().join(format!("ow-release-shutdown-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let tasks = tokio_util::task::TaskTracker::new();
    let app = router_tracked(queue, Some(incoming.clone()), 60, tasks.clone());
    let id = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{id}"))
                .header("content-length", "5")
                .body(Body::from("hello"))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let mut lock = db.begin().await?;
    sqlx::query("SELECT id FROM ow_dedup_incoming WHERE id=? FOR UPDATE")
        .bind(id.to_string())
        .fetch_one(&mut *lock)
        .await?;
    let request = tokio::spawn(
        app.clone()
            .oneshot(Request::delete(format!("/incoming/{id}")).body(Body::empty())?),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while tasks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    request.abort();
    tasks.close();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), tasks.wait())
            .await
            .is_err(),
        "shutdown must wait for the disconnected release"
    );
    lock.commit().await?;
    tokio::time::timeout(Duration::from_secs(5), tasks.wait()).await?;
    let state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_incoming WHERE id=?")
            .bind(id.to_string())
            .fetch_one(&db)
            .await?;
    assert_eq!(state, "deleted");
    assert!(!root.join(".ow-incoming").join(id.to_string()).exists());
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    drop(app);
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn enqueue_and_release_cannot_both_claim_the_same_source() -> anyhow::Result<()> {
    use crate::loader::dedup::queue::IncomingRegistryError;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    for operation in ["ingest", "put_file", "replace_file"]
        .into_iter()
        .cycle()
        .take(8)
    {
        let id = uuid::Uuid::new_v4();
        let job = uuid::Uuid::new_v4();
        let source = format!(".ow-incoming/{id}");
        let key = format!("race-test/{id}");
        queue.register_incoming(id, 1, &"0".repeat(64)).await?;
        let attrs = serde_json::json!({});
        let submit = async {
            match operation {
                "ingest" => queue.enqueue_with_id(&key, &source, &attrs, job).await,
                _ => {
                    queue
                        .enqueue_file(operation, &key, &source, &attrs, job)
                        .await
                }
            }
        };
        let (enqueued, released) = tokio::join!(submit, queue.begin_incoming_release(id));
        match (enqueued, released) {
            (Ok(_), Err(IncomingRegistryError::InUse)) => {
                sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
                    .bind(job.to_string())
                    .execute(&db)
                    .await?;
                assert!(queue.begin_incoming_release(id).await?);
            }
            (Err(_), Ok(true)) => {}
            (other_job, other_release) => anyhow::bail!(
                "unsafe race outcome: enqueue={other_job:?}, release={other_release:?}"
            ),
        }
        queue.finish_incoming_release(id).await?;
        sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
            .bind(id.to_string())
            .execute(&db)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn upload_and_recovery_enqueue_the_same_receipt_once() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = queue.read_pool();
    for operation in ["ingest", "put_file"] {
        let id = uuid::Uuid::new_v4();
        let source = format!(".ow-incoming/{id}");
        let key = format!("recovery-test/{id}");
        let attrs = serde_json::json!({});
        queue.register_incoming(id, 1, &"0".repeat(64)).await?;
        // Simulate the receipt being locked when HTTP and recovery meet.
        let mut receipt = db.begin().await?;
        sqlx::query("SELECT id FROM ow_dedup_incoming WHERE id=? FOR UPDATE")
            .bind(id.to_string())
            .fetch_one(&mut *receipt)
            .await?;
        let submit = || async {
            if operation == "ingest" {
                queue.enqueue_with_id(&key, &source, &attrs, id).await
            } else {
                queue
                    .enqueue_file(operation, &key, &source, &attrs, id)
                    .await
            }
        };
        let (http, recovery, released) = tokio::join!(submit(), submit(), async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            receipt.commit().await
        });
        released?;
        assert_eq!(http?, id.to_string());
        assert_eq!(recovery?, id.to_string());
        assert!(queue
            .enqueue_with_id("other", &source, &attrs, id)
            .await
            .is_err());
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id.to_string())
            .execute(&db)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
            .bind(id.to_string())
            .execute(&db)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn every_job_using_a_source_must_finish_before_release() -> anyhow::Result<()> {
    use crate::loader::dedup::queue::IncomingRegistryError;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let id = uuid::Uuid::new_v4();
    let source = format!(".ow-incoming/{id}");
    queue.register_incoming(id, 1, &"0".repeat(64)).await?;
    let first = uuid::Uuid::new_v4();
    let second = uuid::Uuid::new_v4();
    queue
        .enqueue_with_id(
            &format!("shared-test/{first}"),
            &source,
            &serde_json::json!({}),
            first,
        )
        .await?;
    queue
        .enqueue_with_id(
            &format!("shared-test/{second}"),
            &source,
            &serde_json::json!({}),
            second,
        )
        .await?;
    for (number, job) in [first, second].into_iter().enumerate() {
        sqlx::query("UPDATE ow_dedup_jobs SET status='complete' WHERE id=?")
            .bind(job.to_string())
            .execute(&db)
            .await?;
        sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,JSON_OBJECT())")
            .bind(job.to_string())
            .execute(&db)
            .await?;
        if number == 0 {
            assert!(matches!(
                queue.begin_incoming_release(id).await,
                Err(IncomingRegistryError::InUse)
            ));
        }
    }
    assert!(queue.begin_incoming_release(id).await?);
    queue.finish_incoming_release(id).await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id IN (?,?)")
        .bind(first.to_string())
        .bind(second.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    Ok(())
}

// Requires a dedicated local test database; no external service is contacted.
#[tokio::test]
async fn only_a_complete_incoming_file_can_enter_the_durable_queue() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let root = std::env::temp_dir().join(format!("ow-incoming-api-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let incoming = Arc::new(incoming::Incoming::open(&root, 100, 100, 0)?);
    let app = router(queue.clone(), Some(incoming.clone()), 60);
    let id = uuid::Uuid::new_v4();
    let source = format!(".ow-incoming/{id}");
    let key = format!("incoming-test/{id}");
    let job = uuid::Uuid::new_v4();
    let payload = serde_json::json!({"object_key":key,"source":source,"request_id":job});
    let submit = |body: &serde_json::Value| {
        Request::post("/jobs")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(submit(&payload)).await?.status(),
        StatusCode::BAD_REQUEST
    );
    let partial = serde_json::json!({"object_key":key,"source":format!(".ow-incoming/part-{id}")});
    assert_eq!(
        app.clone().oneshot(submit(&partial)).await?.status(),
        StatusCode::BAD_REQUEST
    );
    let request = Request::put(format!("/incoming/{id}"))
        .header("content-length", "5")
        .body(Body::from("hello"))?;
    let response = app.clone().oneshot(request).await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let receipt: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert_eq!(receipt["source"], source);
    assert_eq!(receipt["bytes"], 5);
    let another = uuid::Uuid::new_v4();
    let full = Request::put(format!("/incoming/{another}"))
        .header("content-length", "96")
        .body(Body::from(vec![0u8; 96]))?;
    assert_eq!(
        app.clone().oneshot(full).await?.status(),
        StatusCode::INSUFFICIENT_STORAGE
    );
    assert_eq!(
        app.clone().oneshot(submit(&payload)).await?.status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        app.clone().oneshot(submit(&payload)).await?.status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(queue.get(&job.to_string()).await?.unwrap().source, source);
    let delete_request = || {
        Request::delete(format!("/incoming/{id}"))
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(delete_request()).await?.status(),
        StatusCode::CONFLICT
    );
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let mut worker = queue.worker().await?;
    let picked = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("job missing"))?;
    anyhow::ensure!(
        picked.id == job.to_string(),
        "unexpected job in dedicated test DB"
    );
    worker.finish(&picked.id, Some("simulated failure")).await?;
    assert_eq!(
        app.clone().oneshot(delete_request()).await?.status(),
        StatusCode::CONFLICT
    );
    queue.retry_failed(&picked.id).await?;
    let picked = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("retry missing"))?;
    worker.finish(&picked.id, None).await?;
    assert_eq!(
        app.clone().oneshot(delete_request()).await?.status(),
        StatusCode::CONFLICT,
        "completion without verified result cannot release a source"
    );
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,JSON_OBJECT())")
        .bind(&picked.id)
        .execute(&db)
        .await?;
    worker.shutdown().await?;
    let response = app
        .clone()
        .oneshot(Request::get(format!("/incoming/{id}")).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let inspected: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert_eq!(inspected["sha256"], receipt["sha256"]);
    assert_eq!(
        app.clone().oneshot(delete_request()).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.clone().oneshot(delete_request()).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert!(!root.join(&source).exists());
    assert_eq!(
        app.clone().oneshot(submit(&payload)).await?.status(),
        StatusCode::ACCEPTED,
        "a lost enqueue response is reconcilable after release"
    );
    let reuse = Request::put(format!("/incoming/{id}"))
        .header("content-length", "5")
        .body(Body::from("again"))?;
    assert_eq!(
        app.clone().oneshot(reuse).await?.status(),
        StatusCode::CONFLICT
    );
    let interrupted = uuid::Uuid::new_v4();
    let request = Request::put(format!("/incoming/{interrupted}"))
        .header("content-length", "1")
        .body(Body::from("x"))?;
    assert_eq!(
        app.clone().oneshot(request).await?.status(),
        StatusCode::CREATED
    );
    assert!(
        queue.begin_incoming_release(interrupted).await?,
        "simulate interruption after recording deletion"
    );
    assert_eq!(
        app.clone()
            .oneshot(Request::delete(format!("/incoming/{interrupted}")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    assert!(!root
        .join(".ow-incoming")
        .join(interrupted.to_string())
        .exists());
    let lost = uuid::Uuid::new_v4();
    incoming.put(lost, 1, Body::from("x")).await?;
    assert_eq!(
        app.clone()
            .oneshot(Request::get(format!("/incoming/{lost}")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::OK,
        "inspection restores a receipt lost after sealing"
    );
    assert_eq!(
        app.clone()
            .oneshot(Request::delete(format!("/incoming/{lost}")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=? AND object_key=?")
        .bind(job.to_string())
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(id.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(interrupted.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(lost.to_string())
        .execute(&db)
        .await?;
    drop(app);
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Full local path: private upload -> durable worker -> Garage -> TAR.ZST.
/// Uses only the explicitly selected isolated reader database and S3 prefix.
#[tokio::test]
async fn incoming_archive_roundtrips_through_the_worker_and_s3() -> anyhow::Result<()> {
    use crate::distributor::dedup::{catalog::Catalog, plan, stream};
    use crate::loader::dedup::service::{worker, Settings};
    use object_store::{aws::AmazonS3Builder, prefix::PrefixStore, ObjectStore, ObjectStoreExt};
    use std::{
        io::{Cursor, Read},
        os::unix::fs::PermissionsExt,
        time::Duration,
    };

    if std::env::var("OW_DEDUP_READER_REAL_S3").as_deref() != Ok("1") {
        eprintln!("skipped: set OW_DEDUP_READER_REAL_S3=1 for local Garage integration");
        return Ok(());
    }
    let url = std::env::var("OW_DEDUP_READER_TEST_DATABASE_URL")?;
    let name = std::env::var("OW_DEDUP_READER_TEST_DATABASE_NAME")?;
    let endpoint = std::env::var("AWS_ENDPOINT_URL")?;
    let bucket_name = std::env::var("GARAGE_DEFAULT_BUCKET")?;
    anyhow::ensure!(
        name.ends_with("_test")
            && endpoint == "http://127.0.0.1:3900"
            && bucket_name == "ow-storage-dev",
        "only isolated local services are allowed"
    );
    let region = std::env::var("AWS_DEFAULT_REGION")?;
    let access = std::env::var("GARAGE_DEFAULT_ACCESS_KEY")?;
    let secret = std::env::var("GARAGE_DEFAULT_SECRET_KEY")?;
    let root = std::env::temp_dir().join(format!("ow-incoming-roundtrip-{}", uuid::Uuid::new_v4()));
    let sources = root.join("sources");
    let staging = root.join("staging");
    std::fs::create_dir(&root)?;
    std::fs::create_dir(&sources)?;
    std::fs::create_dir(&staging)?;
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o700))?;
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let prefix = format!("__ow_reader_test_{}", uuid::Uuid::new_v4());
    let worker = queue
        .worker_for_storage(&endpoint, &format!("{bucket_name}/{prefix}"), &region)
        .await?;
    let raw = AmazonS3Builder::new()
        .with_endpoint(&endpoint)
        .with_bucket_name(&bucket_name)
        .with_region(&region)
        .with_access_key_id(&access)
        .with_secret_access_key(&secret)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .build()?;
    let store: Arc<dyn ObjectStore> = Arc::new(PrefixStore::new(raw, prefix.as_str()));
    let creds = s3::creds::Credentials::new(Some(&access), Some(&secret), None, None, None)?;
    let bucket = s3::Bucket::new(
        &bucket_name,
        s3::Region::Custom {
            endpoint: endpoint.clone(),
            region: region.clone(),
        },
        creds,
    )?
    .with_path_style();
    let settings = Settings {
        socket: root.join("unused.sock"),
        source_root: sources.clone(),
        file_source_root: sources.clone(),
        staging_root: staging.clone(),
        database_url: url.clone(),
        database_name: name.clone(),
        s3_endpoint: endpoint.clone(),
        s3_bucket: bucket_name.clone(),
        s3_prefix: prefix.clone(),
        s3_region: region.clone(),
        s3_access_key: access,
        s3_secret_key: secret,
        staging_limit: 10 * 1024 * 1024,
        staging_budget: Arc::new(StagingBudget::new(10 * 1024 * 1024)?),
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
        chunk_params: ChunkParams {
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
    let incoming = Arc::new(incoming::Incoming::open(
        &sources,
        1024 * 1024,
        1024 * 1024,
        0,
    )?);
    let app = router(queue.clone(), Some(incoming.clone()), 60);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let background = tokio::spawn(worker::worker_loop(
        worker,
        queue.read_pool(),
        settings.clone(),
        store.clone(),
        bucket.clone(),
        worker::Sources {
            incoming: Some(incoming.clone()),
            hot: None,
            resource_gate: None,
            resource_leader: true,
        },
        shutdown.clone(),
    ));
    let content = format!("unique roundtrip {}", uuid::Uuid::new_v4());
    let bytes = crate::loader::dedup::zip_fixture::zip_files(&[("file.txt", content.as_bytes())]);
    let id = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{id}"))
                .header("content-length", bytes.len())
                .body(Body::from(bytes.clone()))?,
        )
        .await?;
    anyhow::ensure!(
        response.status() == StatusCode::CREATED,
        "incoming upload failed: {}",
        response.status()
    );
    let receipt: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    let key = format!("prepared/archive/{id}");
    let payload = serde_json::json!({"object_key":key,"source":receipt["source"],"request_id":id});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    anyhow::ensure!(
        response.status() == StatusCode::ACCEPTED,
        "incoming enqueue failed"
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&id.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("job vanished"))?;
            if job.status == "complete" {
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "failed" {
                anyhow::bail!("job failed: {:?}", job.error);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    let catalog = Catalog::connect(
        &url,
        &name,
        &endpoint,
        &format!("{bucket_name}/{prefix}"),
        &region,
        3000,
    )
    .await?;
    let archive = catalog
        .archive(&key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("archive missing"))?;
    let planned = plan::build(&archive.manifest, &archive.chunks, 1024 * 1024, 1024 * 1024)?;
    let compressed = stream::body_with_integrity(
        planned,
        store.clone(),
        None,
        None,
        Arc::new(crate::distributor::dedup::integrity::IntegrityPolicy::new(
            100, 2,
        )?),
    )
    .collect()
    .await?
    .to_bytes();
    let decoded = zstd::stream::decode_all(Cursor::new(compressed))?;
    let mut archive = tar::Archive::new(Cursor::new(decoded));
    let mut member = archive
        .entries()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("archive empty"))??;
    let mut actual = String::new();
    member.read_to_string(&mut actual)?;
    assert_eq!(actual, content);
    assert_eq!(
        queue.result(&id.to_string()).await?.unwrap()["object_key"],
        key
    );
    let move_id = uuid::Uuid::new_v4();
    let destination = format!("archive/mods/42/{move_id}.zip");
    let move_request =
        serde_json::json!({"source": key,"object_key": destination,"request_id": move_id});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs/archive/move")
                .header("content-type", "application/json")
                .body(Body::from(move_request.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&move_id.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("move job vanished"))?;
            if job.status == "complete" {
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "failed" {
                anyhow::bail!("move failed: {:?}", job.error);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert!(catalog.archive(&key).await?.is_none());
    let moved = catalog
        .archive(&destination)
        .await?
        .ok_or_else(|| anyhow::anyhow!("moved archive missing"))?;
    let moved_plan = plan::build(&moved.manifest, &moved.chunks, 1024 * 1024, 1024 * 1024)?;
    let moved_bytes = stream::body_with_integrity(
        moved_plan,
        store.clone(),
        None,
        None,
        Arc::new(crate::distributor::dedup::integrity::IntegrityPolicy::new(
            100, 2,
        )?),
    )
    .collect()
    .await?
    .to_bytes();
    let moved_tar = zstd::stream::decode_all(Cursor::new(moved_bytes))?;
    let mut moved_archive = tar::Archive::new(Cursor::new(moved_tar));
    let mut moved_entry = moved_archive
        .entries()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("moved archive empty"))??;
    let mut moved_content = String::new();
    moved_entry.read_to_string(&mut moved_content)?;
    assert_eq!(moved_content, content);
    assert_eq!(
        app.clone()
            .oneshot(Request::delete(format!("/incoming/{id}")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    let whole = uuid::Uuid::new_v4();
    let whole_bytes = b"whole file test bytes";
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{whole}"))
                .header("content-length", whole_bytes.len())
                .body(Body::from(whole_bytes.as_slice()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let whole_key = format!("prepared/file/{whole}");
    let whole_payload = serde_json::json!({"object_key":whole_key,"source":format!(".ow-incoming/{whole}"),"request_id":whole});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs/files/put")
                .header("content-type", "application/json")
                .body(Body::from(whole_payload.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&whole.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("job vanished"))?;
            if job.status == "complete" {
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "failed" {
                anyhow::bail!("whole job failed: {:?}", job.error);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    let object = catalog
        .whole(&whole_key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("whole object missing"))?;
    assert_eq!(
        store
            .get_range(&object_store::path::Path::from(object.key), 0..object.size)
            .await?
            .as_ref(),
        whole_bytes
    );
    assert_eq!(
        queue.result(&whole.to_string()).await?.unwrap()["size_bytes"],
        whole_bytes.len()
    );
    let move_whole_id = uuid::Uuid::new_v4();
    let whole_destination = format!("resource/mods/42/{whole}.webp");
    let move_payload = serde_json::json!({"source": whole_key,"object_key":whole_destination,"replace":false,"request_id":move_whole_id});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs/files/move")
                .header("content-type", "application/json")
                .body(Body::from(move_payload.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&move_whole_id.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("file move job vanished"))?;
            if job.status == "complete" {
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "failed" {
                anyhow::bail!("file move failed: {:?}", job.error);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert!(catalog.whole(&whole_key).await?.is_none());
    let moved_whole = catalog
        .whole(&whole_destination)
        .await?
        .ok_or_else(|| anyhow::anyhow!("moved file missing"))?;
    assert_eq!(
        store
            .get_range(
                &object_store::path::Path::from(moved_whole.key),
                0..moved_whole.size
            )
            .await?
            .as_ref(),
        whole_bytes
    );
    assert_eq!(
        app.clone()
            .oneshot(Request::delete(format!("/incoming/{whole}")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    let corrupt = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{corrupt}"))
                .header("content-length", bytes.len())
                .body(Body::from(bytes.clone()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let path = sources.join(".ow-incoming").join(corrupt.to_string());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    let mut changed = bytes;
    let last = changed.len() - 1;
    changed[last] ^= 1;
    std::fs::write(&path, changed)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400))?;
    let corrupt_key = format!("incoming-test/{corrupt}.zip");
    let payload = serde_json::json!({"object_key":corrupt_key,"source":format!(".ow-incoming/{corrupt}"),"request_id":corrupt});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&corrupt.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("job vanished"))?;
            if job.status == "failed" {
                anyhow::ensure!(
                    job.error
                        .as_deref()
                        .is_some_and(|s| s.contains("registered receipt")),
                    "unexpected failure"
                );
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "complete" {
                anyhow::bail!("corrupted source was published");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert!(queue.result(&corrupt.to_string()).await?.is_none());
    assert_eq!(
        app.clone()
            .oneshot(Request::delete(format!("/incoming/{corrupt}")).body(Body::empty())?)
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let bad_whole = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{bad_whole}"))
                .header("content-length", "5")
                .body(Body::from("short"))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let path = sources.join(".ow-incoming").join(bad_whole.to_string());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    std::fs::write(&path, b"other")?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400))?;
    let key = format!("resource/mods/42/{bad_whole}.webp");
    let payload = serde_json::json!({"object_key":key,"source":format!(".ow-incoming/{bad_whole}"),"request_id":bad_whole});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs/files/put")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&bad_whole.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("job vanished"))?;
            if job.status == "failed" {
                anyhow::ensure!(
                    job.error
                        .as_deref()
                        .is_some_and(|s| s.contains("registered receipt")),
                    "unexpected failure"
                );
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "complete" {
                anyhow::bail!("corrupted whole file was published");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert!(catalog.whole(&key).await?.is_none());
    // Cancel at the exact end of archive preparation, before the worker can
    // put the prepared job into a batch. Graceful shutdown must publish it.
    #[derive(Debug, Clone)]
    struct StopAfterPreparation(tokio_util::sync::CancellationToken);
    impl opentelemetry_sdk::trace::SpanExporter for StopAfterPreparation {
        async fn export(
            &self,
            spans: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            if spans
                .iter()
                .any(|span| span.name == "Storage: prepare archive")
            {
                self.0.cancel();
            }
            Ok(())
        }
    }
    let trace_provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(StopAfterPreparation(shutdown.clone()))
        .build();
    opentelemetry::global::set_tracer_provider(trace_provider.clone());
    let final_bytes = crate::loader::dedup::zip_fixture::zip_files(&[(
        "on-shutdown.txt",
        b"persisted before shutdown",
    )]);
    let final_id = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{final_id}"))
                .header("content-length", final_bytes.len())
                .body(Body::from(final_bytes))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let final_key = format!("prepared/archive/{final_id}");
    let payload = serde_json::json!({"object_key":final_key,"source":format!(".ow-incoming/{final_id}"),"request_id":final_id});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(30), background).await???;
    assert!(
        shutdown.is_cancelled(),
        "preparation span must trigger shutdown"
    );
    assert_eq!(
        queue.get(&final_id.to_string()).await?.unwrap().status,
        "complete"
    );
    assert!(catalog.archive(&final_key).await?.is_some());
    // Successful shutdown releases the advisory writer lock for a restart.
    let restart_worker = queue
        .worker_for_storage(&endpoint, &format!("{bucket_name}/{prefix}"), &region)
        .await?;
    trace_provider.shutdown()?;

    // Interrupt a real queued write after the pending-pack row is durable but
    // before the delayed S3 PUT starts. Restart must recover and finish it.
    let delayed = Arc::new(object_store::throttle::ThrottledStore::new(
        store.clone(),
        object_store::throttle::ThrottleConfig {
            wait_put_per_call: Duration::from_secs(30),
            ..Default::default()
        },
    ));
    let pending_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_packs WHERE state='pending'")
            .fetch_one(&db)
            .await?;
    let forced_shutdown = tokio_util::sync::CancellationToken::new();
    let interrupted = tokio::spawn(worker::worker_loop(
        restart_worker,
        queue.read_pool(),
        settings.clone(),
        delayed,
        bucket.clone(),
        worker::Sources {
            incoming: Some(incoming.clone()),
            hot: None,
            resource_gate: None,
            resource_leader: true,
        },
        forced_shutdown,
    ));
    let interrupted_bytes = crate::loader::dedup::zip_fixture::zip_files(&[(
        "interrupted.txt",
        format!("unique interrupted data {}", uuid::Uuid::new_v4()).as_bytes(),
    )]);
    let interrupted_id = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{interrupted_id}"))
                .header("content-length", interrupted_bytes.len())
                .body(Body::from(interrupted_bytes))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let interrupted_key = format!("prepared/archive/{interrupted_id}");
    let payload = serde_json::json!({"object_key":interrupted_key,"source":format!(".ow-incoming/{interrupted_id}"),"request_id":interrupted_id});
    let response = app
        .clone()
        .oneshot(
            Request::post("/jobs")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_packs WHERE state='pending'")
                    .fetch_one(&db)
                    .await?;
            if count > pending_before {
                break Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    interrupted.abort();
    assert!(interrupted.await.unwrap_err().is_cancelled());
    let worker = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match queue
                .worker_for_storage(&endpoint, &format!("{bucket_name}/{prefix}"), &region)
                .await
            {
                Ok(worker) => break Ok::<_, anyhow::Error>(worker),
                Err(error) if error.to_string().contains("another dedup worker") => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                Err(error) => break Err(error),
            }
        }
    })
    .await??;
    assert_eq!(
        queue
            .get(&interrupted_id.to_string())
            .await?
            .unwrap()
            .status,
        "queued"
    );
    let restarted_shutdown = tokio_util::sync::CancellationToken::new();
    let restarted = tokio::spawn(worker::worker_loop(
        worker,
        queue.read_pool(),
        settings,
        store.clone(),
        bucket,
        worker::Sources {
            incoming: Some(incoming.clone()),
            hot: None,
            resource_gate: None,
            resource_leader: true,
        },
        restarted_shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let job = queue
                .get(&interrupted_id.to_string())
                .await?
                .ok_or_else(|| anyhow::anyhow!("interrupted job missing"))?;
            if job.status == "complete" {
                break Ok::<_, anyhow::Error>(());
            }
            if job.status == "failed" {
                anyhow::bail!("recovered job failed: {:?}", job.error);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert!(catalog.archive(&interrupted_key).await?.is_some());
    restarted_shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), restarted).await???;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(corrupt.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(corrupt.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(bad_whole.to_string())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_incoming WHERE id=?")
        .bind(bad_whole.to_string())
        .execute(&db)
        .await?;
    drop(app);
    drop(incoming);
    use futures_util::TryStreamExt;
    let mut objects = store.list(None);
    while let Some(item) = objects.try_next().await? {
        store.delete(&item.location).await?;
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}
