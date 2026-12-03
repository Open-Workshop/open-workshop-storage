#![cfg(all(feature = "dedup-storage", unix))]

#[path = "../../common/mod.rs"]
mod common;

use axum::{
    body::Body,
    http::{Method, StatusCode},
    routing::post,
    Json, Router,
};
use open_workshop_storage::distributor::{
    dedup::reader::Reader, routes::build_dedup_distributor_router,
};
use std::io::{Cursor, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Semaphore;

use http_body_util::BodyExt;
use object_store::{
    aws::AmazonS3Builder, memory::InMemory, path::Path as ObjectPath, prefix::PrefixStore,
    ObjectStore, ObjectStoreExt,
};
use open_workshop_storage::distributor::dedup::{catalog::Catalog, plan, stream};
use open_workshop_storage::loader::dedup::{
    commit::{commit_archive, delete_archive_metadata, IngestMetrics},
    queue::Queue,
    staging::Staging,
};
use open_workshop_storage::shared::dedup_format::{
    prepare_file, ArchiveFile, ArchiveManifest, ChunkParams,
};

/// Opt-in: use a database dedicated to this test, never a production catalog.
#[tokio::test]
async fn loader_data_is_readable_as_tar_zst_during_delete() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_READER_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_READER_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "database must be a dedicated test database"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP(6) WHERE id=1",
    )
    .execute(&db)
    .await?;
    let use_s3 = std::env::var("OW_DEDUP_READER_REAL_S3").as_deref() == Ok("1");
    let region = if use_s3 {
        std::env::var("AWS_DEFAULT_REGION")?
    } else {
        "garage".into()
    };
    let (bucket_identity, store): (String, Arc<dyn ObjectStore>) = if use_s3 {
        let endpoint = std::env::var("AWS_ENDPOINT_URL")?;
        let bucket = std::env::var("GARAGE_DEFAULT_BUCKET")?;
        anyhow::ensure!(
            endpoint == "http://127.0.0.1:3900" && bucket == "ow-storage-dev",
            "refusing nonlocal S3 test"
        );
        let s3 = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(&bucket)
            .with_region(&region)
            .with_access_key_id(std::env::var("GARAGE_DEFAULT_ACCESS_KEY")?)
            .with_secret_access_key(std::env::var("GARAGE_DEFAULT_SECRET_KEY")?)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()?;
        (
            format!("{bucket}/__ow_reader_test"),
            Arc::new(PrefixStore::new(s3, "__ow_reader_test")),
        )
    } else {
        ("local-test".into(), Arc::new(InMemory::new()))
    };
    let mut worker = queue
        .worker_for_storage("http://127.0.0.1:3900", &bucket_identity, &region)
        .await?;
    let catalog = Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        &bucket_identity,
        &region,
    )
    .await?;
    assert!(Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        "wrong-bucket",
        "garage"
    )
    .await
    .is_err());
    let root = std::env::temp_dir().join(format!("ow-reader-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let source = format!(
        "An archive in the new shared storage format: {}",
        uuid::Uuid::new_v4()
    )
    .into_bytes();
    let mut spool = Staging::create(&root, 10 * 1024 * 1024)?;
    let file = prepare_file(
        "data/test.txt".into(),
        source.as_slice(),
        ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        },
        1,
        &mut spool,
    )?;
    let manifest = ArchiveManifest {
        version: 1,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![ArchiveFile {
            content: file,
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let key = format!("archive/mods/42/{}.zip", uuid::Uuid::new_v4());
    let id = queue
        .enqueue(&key, "source", &serde_json::json!({}))
        .await?;
    let job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing queued job"))?;
    anyhow::ensure!(job.id == id, "unexpected job in dedicated test database");
    commit_archive(
        &mut worker,
        store.as_ref(),
        &job,
        &manifest,
        [3; 32],
        source.len() as u64,
        &mut spool,
        1024 * 1024,
        &IngestMetrics::default(),
    )
    .await?;
    let resolved = catalog
        .archive(&key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing published archive"))?;
    let plan = plan::build(
        &resolved.manifest,
        &resolved.chunks,
        1024 * 1024,
        1024 * 1024,
    )?;
    let allowed = Arc::new(AtomicBool::new(false));
    let access_flag = allowed.clone();
    let access = common::spawn_server(Router::new().route("/mod/{id}", post(move || {
        let allowed = access_flag.load(Ordering::SeqCst);
        async move { Json(serde_json::json!({"download":{"value":allowed,"reason":"denied","reason_code":"test"}})) }
    }))).await;
    let home = common::temp_dir("dedup-http");
    let mut config = common::test_config(home.path());
    config.access_service_url = access.base_url.clone();
    let reader = Arc::new(Reader {
        catalog,
        store: store.clone(),
        requests: Arc::new(Semaphore::new(1)),
        max_range_bytes: 1024 * 1024,
        plan_budget_bytes: 1024 * 1024,
    });
    let app =
        build_dedup_distributor_router(common::test_state_with_config(config), reader.clone());
    let uri = format!("/download/{}?filename=Example", key);
    let denied = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    allowed.store(true, Ordering::SeqCst);
    let head = common::call(&app, Method::HEAD, &uri, Body::empty()).await;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers()["content-disposition"],
        "attachment; filename=\"Example.tar.zst\""
    );
    assert_eq!(
        head.headers()["content-length"].to_str()?.parse::<u64>()?,
        plan.compressed_bytes
    );
    let tag = head.headers()["etag"].to_str()?.to_owned();
    assert!(common::response_bytes(head).await.is_empty());
    let unicode_uri = format!("/download/{}?filename=%D0%9C%D0%BE%D0%B4.zip", key);
    let unicode = common::call(&app, Method::HEAD, &unicode_uri, Body::empty()).await;
    assert_eq!(unicode.status(), StatusCode::OK);
    assert!(unicode.headers()["content-disposition"]
        .to_str()?
        .contains("filename*=UTF-8''%D0%9C%D0%BE%D0%B4.tar.zst"));
    let _ = common::response_bytes(unicode).await;
    let response = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let busy = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    let full = common::response_bytes(response).await;
    let decoded = zstd::stream::decode_all(Cursor::new(full.clone()))?;
    let mut downloaded = tar::Archive::new(Cursor::new(decoded));
    let mut entry = downloaded
        .entries()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("empty HTTP archive"))??;
    let mut downloaded_content = Vec::new();
    entry.read_to_end(&mut downloaded_content)?;
    assert_eq!(downloaded_content, source);
    let partial = common::call_with_headers(
        &app,
        Method::GET,
        &uri,
        &[("range", "bytes=2-8"), ("if-range", &tag)],
        Body::empty(),
    )
    .await;
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(common::response_bytes(partial).await.as_ref(), &full[2..9]);
    let stale = common::call_with_headers(
        &app,
        Method::GET,
        &uri,
        &[("range", "bytes=2-8"), ("if-range", "\"stale\"")],
        Body::empty(),
    )
    .await;
    assert_eq!(stale.status(), StatusCode::OK);
    drop(stale);
    let invalid = common::call_with_headers(
        &app,
        Method::GET,
        &uri,
        &[("range", "bytes=999999999-")],
        Body::empty(),
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert!(delete_archive_metadata(&mut worker, &key).await?);
    assert!(reader.catalog.archive(&key).await?.is_none());
    let compressed = stream::body(plan, store.clone())
        .collect()
        .await?
        .to_bytes();
    let tar = zstd::stream::decode_all(Cursor::new(compressed))?;
    let mut archive = tar::Archive::new(Cursor::new(tar));
    let mut member = archive
        .entries()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("empty archive"))??;
    assert_eq!(member.path_bytes().as_ref(), b"data/test.txt");
    let mut bytes = Vec::new();
    member.read_to_end(&mut bytes)?;
    assert_eq!(bytes, source);
    // Whole files use immutable S3 objects and become visible only after
    // verification and publication of their database version.
    let whole_key = format!("resource/mods/42/{}.webp", uuid::Uuid::new_v4());
    let bytes = b"test whole object";
    let digest: [u8; 32] = {
        use sha2::Digest;
        sha2::Sha256::digest(bytes).into()
    };
    let put_id = queue
        .enqueue_file(
            "put_file",
            &whole_key,
            "source.webp",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let put_job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing whole-file job"))?;
    anyhow::ensure!(put_job.id == put_id, "unexpected whole-file job");
    let version = uuid::Uuid::new_v4();
    use open_workshop_storage::loader::dedup::whole::{
        delete_file, mark_verified, publish_version, register_version,
    };
    register_version(
        &mut worker,
        &put_job,
        version,
        bytes.len() as u64,
        digest,
        Some("image/webp"),
    )
    .await?;
    assert!(reader.catalog.whole(&whole_key).await?.is_none());
    store
        .put(
            &ObjectPath::from(format!("objects/{version}")),
            bytes::Bytes::from_static(bytes).into(),
        )
        .await?;
    mark_verified(&mut worker, &put_job, version).await?;
    publish_version(&mut worker, &put_job, version).await?;
    let object = reader
        .catalog
        .whole(&whole_key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("whole file not published"))?;
    assert_eq!(object.key, format!("objects/{version}"));
    assert_eq!(object.sha256, digest);
    assert_eq!(object.size, bytes.len() as u64);
    assert_eq!(object.content_type.as_deref(), Some("image/webp"));
    let delete_id = queue
        .enqueue_file(
            "delete_file",
            &whole_key,
            "",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let delete_job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing delete job"))?;
    anyhow::ensure!(delete_job.id == delete_id, "unexpected delete job");
    assert!(delete_file(&mut worker, &delete_job).await?);
    assert!(reader.catalog.whole(&whole_key).await?.is_none());
    assert_eq!(
        store
            .get_range(&ObjectPath::from(object.key), 0..object.size)
            .await?
            .as_ref(),
        bytes
    );
    worker.shutdown().await?;
    drop(spool);
    std::fs::remove_dir(&root)?;
    Ok(())
}
