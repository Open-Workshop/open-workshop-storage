use super::*;
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use tower::ServiceExt;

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
    let app = router(queue.clone(), Some(incoming.clone()));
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
    let response = app
        .oneshot(Request::get(format!("/incoming/{id}")).body(Body::empty())?)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let inspected: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    assert_eq!(inspected["sha256"], receipt["sha256"]);
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=? AND object_key=?")
        .bind(job.to_string())
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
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
    use object_store::{aws::AmazonS3Builder, prefix::PrefixStore, ObjectStore};
    use std::{
        io::{Cursor, Read, Write},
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
    let prefix = "__ow_reader_test";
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
    let store: Arc<dyn ObjectStore> = Arc::new(PrefixStore::new(raw, prefix));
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
        staging_root: staging,
        database_url: url.clone(),
        database_name: name.clone(),
        s3_endpoint: endpoint.clone(),
        s3_bucket: bucket_name.clone(),
        s3_prefix: prefix.into(),
        s3_region: region.clone(),
        s3_access_key: access,
        s3_secret_key: secret,
        staging_limit: 10 * 1024 * 1024,
        disk_reserve: 0,
        max_source: 1024 * 1024,
        max_unpacked: 1024 * 1024,
        pack_limit: 1024 * 1024,
        read_bytes_per_second: 100 * 1024 * 1024,
        s3_timeout_seconds: 30,
        s3_checksum_verified: false,
        incoming_limit: Some(1024 * 1024),
    };
    let incoming = Arc::new(incoming::Incoming::open(
        &sources,
        1024 * 1024,
        1024 * 1024,
        0,
    )?);
    let app = router(queue.clone(), Some(incoming.clone()));
    let background = tokio::spawn(worker::worker_loop(
        worker,
        queue.read_pool(),
        settings,
        store.clone(),
        bucket,
    ));
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let content = format!("unique roundtrip {}", uuid::Uuid::new_v4());
    zip.start_file("file.txt", zip::write::SimpleFileOptions::default())?;
    zip.write_all(content.as_bytes())?;
    let bytes = zip.finish()?.into_inner();
    let id = uuid::Uuid::new_v4();
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/incoming/{id}"))
                .header("content-length", bytes.len())
                .body(Body::from(bytes))?,
        )
        .await?;
    anyhow::ensure!(
        response.status() == StatusCode::CREATED,
        "incoming upload failed: {}",
        response.status()
    );
    let receipt: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
    let key = format!("incoming-test/{id}.zip");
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
    )
    .await?;
    let archive = catalog
        .archive(&key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("archive missing"))?;
    let planned = plan::build(&archive.manifest, &archive.chunks, 1024 * 1024, 1024 * 1024)?;
    let compressed = stream::body(planned, store).collect().await?.to_bytes();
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
    background.abort();
    let _ = background.await;
    drop(app);
    drop(incoming);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
