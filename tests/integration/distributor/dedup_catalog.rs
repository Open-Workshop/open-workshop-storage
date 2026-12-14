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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Semaphore;

use http_body_util::BodyExt;
use object_store::{
    aws::AmazonS3Builder, memory::InMemory, path::Path as ObjectPath, prefix::PrefixStore,
    ObjectStore, ObjectStoreExt,
};
use open_workshop_storage::distributor::dedup::{
    catalog::{Catalog, PinOwner},
    plan, stream,
};
use open_workshop_storage::loader::dedup::{
    commit::{
        collect_unreferenced_pack, commit_archive, delete_archive_metadata, ChunkDeletionNotice,
        ChunkDeletionNotifier, GcOutcome, IngestMetrics,
    },
    queue::Queue,
    staging::Staging,
};
use open_workshop_storage::shared::dedup_format::{
    prepare_file, ArchiveFile, ArchiveManifest, ArchiveSymlink, ChunkParams,
};

struct TestNotifier(AtomicUsize);
#[async_trait::async_trait]
impl ChunkDeletionNotifier for TestNotifier {
    async fn publish(&self, _notice: ChunkDeletionNotice) -> anyhow::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
use std::os::unix::fs::PermissionsExt;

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
            endpoint == "http://127.0.0.1:3900"
                && matches!(
                    bucket.as_str(),
                    "ow-storage-dev" | "ow-read-ahead-integration-test"
                ),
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
    let root = std::env::temp_dir().join(format!("ow-reader-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
    let new_owner = || PinOwner::acquire(&root, uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    let catalog = Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        &bucket_identity,
        &region,
        3000,
        new_owner()?,
    )
    .await?;
    assert!(Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        "wrong-bucket",
        "garage",
        3000,
        new_owner()?,
    )
    .await
    .is_err());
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
        version: 2,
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
        symlinks: vec![ArchiveSymlink {
            path: "data/link.txt".into(),
            target: b"test.txt".to_vec(),
            unix_mode: 0o120777,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
        }],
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
        2,
        &IngestMetrics::new(
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(1),
        )?,
    )
    .await?;
    sqlx::query("UPDATE ow_dedup_archives SET logical_bytes=logical_bytes+1 WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    assert!(
        catalog.archive(&key).await.is_err(),
        "incorrect metadata must still be rejected"
    );
    sqlx::query("UPDATE ow_dedup_archives SET logical_bytes=logical_bytes-1 WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&db)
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
    let another_reader = catalog.archive(&key).await?.expect("parallel reader");
    let pack_id: Vec<u8> = sqlx::query_scalar("SELECT pack_id FROM ow_dedup_chunks LIMIT 1")
        .fetch_one(&db)
        .await?;
    let node = uuid::Uuid::new_v4();
    let instance = uuid::Uuid::new_v4();
    let mut stale_owner = node.as_bytes().to_vec();
    stale_owner.extend_from_slice(instance.as_bytes());
    let held = PinOwner::acquire(&root, node, instance)?;
    assert!(
        PinOwner::acquire(&root, node, instance).is_err(),
        "live instance must keep its exclusive lock"
    );
    let stale_reader = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO ow_dedup_pack_read_pins(reader_id,pack_id,owner_id) VALUES (?,?,?)")
        .bind(stale_reader.as_bytes().to_vec())
        .bind(&pack_id)
        .bind(&stale_owner)
        .execute(&db)
        .await?;
    drop(held);
    let recovered_owner = PinOwner::acquire(&root, node, instance)?;
    let recovered = Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        &bucket_identity,
        &region,
        3000,
        recovered_owner.clone(),
    )
    .await?;
    let stale_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE reader_id=?")
            .bind(stale_reader.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        stale_count, 0,
        "restart should release this instance's stale pins"
    );
    assert!(
        Catalog::connect(
            &url,
            &database,
            "http://127.0.0.1:3900",
            &bucket_identity,
            &region,
            3000,
            recovered_owner
        )
        .await
        .is_err(),
        "rebinding a live owner must never erase active pins"
    );
    drop(recovered);
    let pins: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
            .bind(&pack_id)
            .fetch_one(&db)
            .await?;
    assert_eq!(pins, 2, "parallel readers must both pin the pack");
    let resolved_chunk_count = resolved.chunks.len();
    let resolved_location = resolved
        .chunks
        .values()
        .next()
        .expect("chunk location")
        .location
        .clone();
    drop(another_reader);
    drop(resolved);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
                    .bind(&pack_id)
                    .fetch_one(&db)
                    .await?;
            if count == 0 {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    let allowed = Arc::new(AtomicBool::new(false));
    let visible = Arc::new(AtomicBool::new(false));
    let access_flag = allowed.clone();
    let visibility_flag = visible.clone();
    let batch_visibility = visible.clone();
    let pack_visibility = visible.clone();
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let calls = batch_calls.clone();
    let access = common::spawn_server(Router::new()
        .route("/mod/{id}", post(move || {
            let allowed = access_flag.load(Ordering::SeqCst);
            let visible = visibility_flag.load(Ordering::SeqCst);
            async move { Json(serde_json::json!({"download":{"value":allowed,"reason":"denied","reason_code":"test"},"info":{"value":visible,"reason":"hidden","reason_code":"test"}})) }
        }))
        .route("/mods", post(move |Json(body): Json<serde_json::Value>| {
            calls.fetch_add(1, Ordering::SeqCst);
            let allowed = batch_visibility.load(Ordering::SeqCst);
            async move {
                let mut out = serde_json::Map::new();
                for id in body["mods_ids"].as_array().expect("batch owner ids") {
                    if id.as_u64() == Some(13) { continue; }
                    out.insert(id.to_string(), serde_json::json!({"info":{"value":allowed}}));
                }
                Json(serde_json::Value::Object(out))
            }
        }))
        .route("/modpacks", post(move |Json(body): Json<serde_json::Value>| {
            let allowed = pack_visibility.load(Ordering::SeqCst);
            async move {
                let mut out = serde_json::Map::new();
                for id in body["modpacks_ids"].as_array().expect("batch modpack ids") {
                    out.insert(id.to_string(), serde_json::json!({"info":{"value":allowed}}));
                }
                Json(serde_json::Value::Object(out))
            }
        }))
    ).await;
    let home = common::temp_dir("dedup-http");
    let mut config = common::test_config(home.path());
    config.access_service_url = access.base_url.clone();
    let signed = if use_s3 {
        let credentials = s3::creds::Credentials::new(
            Some(&std::env::var("GARAGE_DEFAULT_ACCESS_KEY")?),
            Some(&std::env::var("GARAGE_DEFAULT_SECRET_KEY")?),
            None,
            None,
            None,
        )?;
        let bucket = s3::Bucket::new(
            &std::env::var("GARAGE_DEFAULT_BUCKET")?,
            s3::Region::Custom {
                endpoint: "http://127.0.0.1:3900".into(),
                region: region.clone(),
            },
            credentials,
        )?
        .with_path_style();
        Some(
            open_workshop_storage::distributor::dedup::signed::SignedUrls::new(
                bucket,
                "__ow_reader_test".into(),
                60,
            )?,
        )
    } else {
        None
    };
    // A full index budget must leave the archive downloadable without
    // persisting an oversized cache entry.
    let limited_index_builds = Arc::new(Semaphore::new(1));
    let limited_reader = Arc::new(Reader {
        catalog: Catalog::connect(
            &url,
            &database,
            "http://127.0.0.1:3900",
            &bucket_identity,
            &region,
            3000,
            new_owner()?,
        )
        .await?,
        store: store.clone(),
        signed: None,
        requests: Arc::new(Semaphore::new(1)),
        max_range_bytes: 1024 * 1024,
        lookahead: open_workshop_storage::distributor::dedup::lookahead::Settings::new(
            64,
            1024 * 1024,
            2,
            1024 * 1024,
            2 * 1024 * 1024,
        )?,
        plan_budget_bytes: 1024 * 1024,
        index_builds: limited_index_builds.clone(),
        index_max_total_bytes: 1,
        max_blurhash_bytes: 8 * 1024 * 1024,
        hot: None,
        integrity: Arc::new(
            open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
        ),
    });
    let limited_app = build_dedup_distributor_router(
        common::test_state_with_config(config.clone()),
        limited_reader,
    );
    let uri = format!("/download/{}?filename=Example", key);
    allowed.store(true, Ordering::SeqCst);
    let limited = common::call(&limited_app, Method::HEAD, &uri, Body::empty()).await;
    assert_eq!(limited.status(), StatusCode::OK);
    let _ = common::response_bytes(limited).await;
    let completed = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        limited_index_builds.acquire(),
    )
    .await??;
    drop(completed);
    let limited_entries: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archive_response_index")
            .fetch_one(&db)
            .await?;
    assert_eq!(limited_entries, 0, "index budget must be enforced");
    drop(limited_app);
    allowed.store(false, Ordering::SeqCst);

    let run_backfill = || async {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_archive_plan_backfill"))
            .env("OW_DISTRIBUTOR_DATABASE_URL", &url)
            .env("OW_DISTRIBUTOR_DATABASE_NAME", &database)
            .env("OW_DISTRIBUTOR_S3_ENDPOINT", "http://127.0.0.1:3900")
            .env("OW_DISTRIBUTOR_S3_BUCKET", &bucket_identity)
            .env("OW_DISTRIBUTOR_S3_PREFIX", "")
            .env("OW_DISTRIBUTOR_S3_REGION", &region)
            .env("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH", "3000")
            .env("OW_DISTRIBUTOR_MAX_RANGE_BYTES", "1048576")
            .env("OW_DISTRIBUTOR_PLAN_BYTES", "1048576")
            .env("OW_DISTRIBUTOR_INDEX_MAX_TOTAL_BYTES", "67108864")
            .env("OW_INDEX_BACKFILL_BATCH", "10")
            .env("OW_INDEX_BACKFILL_PAUSE_MS", "0")
            .env("OW_INDEX_BACKFILL_MAX_ITEMS", "1")
            .env(
                "OW_INDEX_BACKFILL_PIN_NODE_ID",
                uuid::Uuid::new_v4().to_string(),
            )
            .env(
                "OW_INDEX_BACKFILL_PIN_INSTANCE_ID",
                uuid::Uuid::new_v4().to_string(),
            )
            .env("OW_DISTRIBUTOR_PIN_LOCK_DIR", &root)
            .output()
            .await
    };
    let first_backfill = run_backfill().await?;
    assert!(
        first_backfill.status.success(),
        "{}",
        String::from_utf8_lossy(&first_backfill.stderr)
    );
    let backfilled: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archive_response_index")
            .fetch_one(&db)
            .await?;
    assert_eq!(backfilled, 1, "standalone backfill should store the index");
    let repeated_backfill = run_backfill().await?;
    assert!(
        repeated_backfill.status.success(),
        "{}",
        String::from_utf8_lossy(&repeated_backfill.stderr)
    );
    assert!(String::from_utf8_lossy(&repeated_backfill.stderr).contains("finished indexed=0"));
    sqlx::query("DELETE FROM ow_dedup_archive_response_index WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    sqlx::query("UPDATE ow_dedup_archive_response_budget SET allocated_bytes=0 WHERE id=1")
        .execute(&db)
        .await?;

    let reader = Arc::new(Reader {
        catalog,
        store: store.clone(),
        signed,
        requests: Arc::new(Semaphore::new(1)),
        max_range_bytes: 1024 * 1024,
        lookahead: open_workshop_storage::distributor::dedup::lookahead::Settings::new(
            64,
            1024 * 1024,
            2,
            1024 * 1024,
            2 * 1024 * 1024,
        )?,
        plan_budget_bytes: 1024 * 1024,
        index_builds: Arc::new(Semaphore::new(1)),
        index_max_total_bytes: 64 * 1024 * 1024,
        max_blurhash_bytes: 8 * 1024 * 1024,
        hot: None,
        integrity: Arc::new(
            open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
        ),
    });
    let app_state = common::test_state_with_config(config);
    let app = build_dedup_distributor_router(app_state.clone(), reader.clone());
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
    let indexed: i64 = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM ow_dedup_archive_response_index WHERE object_key=?",
            )
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
            if count != 0 {
                break Ok::<_, sqlx::Error>(count);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert_eq!(indexed, 1, "first response should persist a reusable index");
    let (allocated, actual): (u64, u64) = sqlx::query_as(
        "SELECT b.allocated_bytes,CAST(OCTET_LENGTH(i.encoded) AS UNSIGNED) \
         FROM ow_dedup_archive_response_budget b JOIN ow_dedup_archive_response_index i \
         ON b.id=1 WHERE i.object_key=?",
    )
    .bind(key.as_bytes())
    .fetch_one(&db)
    .await?;
    assert_eq!(
        allocated, actual,
        "the budget must account for the stored index"
    );
    let unicode_uri = format!("/download/{}?filename=%D0%9C%D0%BE%D0%B4.zip", key);
    let unicode = common::call(&app, Method::HEAD, &unicode_uri, Body::empty()).await;
    assert_eq!(unicode.status(), StatusCode::OK);
    assert!(unicode.headers()["content-disposition"]
        .to_str()?
        .contains("filename*=UTF-8''%D0%9C%D0%BE%D0%B4.tar.zst"));
    assert_eq!(unicode.headers()["etag"], tag);
    let _ = common::response_bytes(unicode).await;
    sqlx::query("UPDATE ow_dedup_archive_response_index SET encoded_sha256=? WHERE object_key=?")
        .bind([0u8; 32].as_slice())
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    let recovered = common::call(&app, Method::HEAD, &uri, Body::empty()).await;
    assert_eq!(
        recovered.status(),
        StatusCode::OK,
        "a corrupt index must be rebuilt"
    );
    assert_eq!(recovered.headers()["etag"], tag);
    let _ = common::response_bytes(recovered).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let hash: Vec<u8> = sqlx::query_scalar(
                "SELECT encoded_sha256 FROM ow_dedup_archive_response_index WHERE object_key=?",
            )
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
            if hash != [0u8; 32] {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
                    .bind(&pack_id)
                    .fetch_one(&db)
                    .await?;
            if count == 0 {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    let response = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let pins: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
            .bind(&pack_id)
            .fetch_one(&db)
            .await?;
    assert_eq!(pins, 1, "streaming response must retain the pack pin");
    let busy = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    let full = common::response_bytes(response).await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
                    .bind(&pack_id)
                    .fetch_one(&db)
                    .await?;
            if count == 0 {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    let decoded = zstd::stream::decode_all(Cursor::new(full.clone()))?;
    let mut downloaded = tar::Archive::new(Cursor::new(decoded));
    let mut entries = downloaded.entries()?;
    let mut entry = entries
        .next()
        .ok_or_else(|| anyhow::anyhow!("empty HTTP archive"))??;
    let mut downloaded_content = Vec::new();
    entry.read_to_end(&mut downloaded_content)?;
    assert_eq!(downloaded_content, source);
    drop(entry);
    let link = entries
        .next()
        .ok_or_else(|| anyhow::anyhow!("missing symlink"))??;
    assert_eq!(link.path_bytes().as_ref(), b"data/link.txt");
    assert_eq!(
        link.link_name_bytes().as_deref(),
        Some(b"test.txt".as_slice())
    );
    assert!(link.header().entry_type().is_symlink());
    let location = &resolved_location;
    let pack_path = ObjectPath::from(location.pack_key.clone());
    let original_pack = store.get(&pack_path).await?.bytes().await?;
    let mut damaged_pack = original_pack.to_vec();
    damaged_pack[location.offset as usize] ^= 0xff;
    store
        .put(&pack_path, bytes::Bytes::from(damaged_pack).into())
        .await?;
    let damaged = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(damaged.status(), StatusCode::OK);
    let damaged_result = damaged.into_body().collect().await;
    store.put(&pack_path, original_pack.clone().into()).await?;
    assert!(
        damaged_result.is_err(),
        "corrupt chunk must interrupt the response"
    );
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

    // Exercise real HTTP request admission and hot reads against a separate
    // in-memory hot S3 and this test's isolated MySQL database.
    use open_workshop_storage::distributor::dedup::{
        hot_cache::{HotCache, HotHandle},
        hot_pack::SourceRange,
        hot_settings::HotSettings,
    };
    let hot_settings = HotSettings {
        cache_id: uuid::Uuid::new_v4(),
        database_url: url.clone(),
        database_name: database.clone(),
        database_connections: 4,
        endpoint: "http://127.0.0.1:3900".into(),
        bucket: "dedicated-hot-test".into(),
        prefix: ObjectPath::from("cache"),
        region: "test".into(),
        access_key: "test".into(),
        secret_key: "test".into(),
        max_bytes: 10 * 1024 * 1024,
        max_pack_bytes: 1024 * 1024,
        max_pack_entries: 100,
        max_index_entries: 1000,
        max_hits_per_range: 100,
        promotion_threshold: 2,
        popularity_window_seconds: 60,
        max_candidates: 1000,
        queue_capacity: 1000,
        request_timeout_seconds: 5,
        flush_interval_seconds: 1,
        recovery_grace_seconds: 15,
        recovery_batch_size: 100,
    };
    let hot_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let hot_cache = HotCache::start(hot_settings, db.clone(), store.clone(), hot_store).await?;
    let hot_catalog = Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        &bucket_identity,
        &region,
        3000,
        new_owner()?,
    )
    .await?;
    let credentials = s3::creds::Credentials::new(Some("test"), Some("test"), None, None, None)?;
    let signing_bucket = s3::Bucket::new(
        "dedup-test",
        s3::Region::Custom {
            endpoint: "http://127.0.0.1:3900".into(),
            region: "test".into(),
        },
        credentials,
    )?
    .with_path_style();
    let hot_reader = Arc::new(Reader {
        catalog: hot_catalog,
        store: store.clone(),
        signed: Some(
            open_workshop_storage::distributor::dedup::signed::SignedUrls::new(
                signing_bucket,
                "".into(),
                60,
            )?,
        ),
        requests: Arc::new(Semaphore::new(2)),
        max_range_bytes: 1024 * 1024,
        lookahead: open_workshop_storage::distributor::dedup::lookahead::Settings::new(
            64,
            1024 * 1024,
            2,
            1024 * 1024,
            2 * 1024 * 1024,
        )?,
        plan_budget_bytes: 1024 * 1024,
        index_builds: Arc::new(Semaphore::new(1)),
        index_max_total_bytes: 64 * 1024 * 1024,
        max_blurhash_bytes: 8 * 1024 * 1024,
        hot: Some(HotHandle::from_cache(hot_cache.clone())),
        integrity: Arc::new(
            open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
        ),
    });
    let hot_app = build_dedup_distributor_router(app_state.clone(), hot_reader);
    for _ in 0..2 {
        let response = common::call(&hot_app, Method::GET, &uri, Body::empty()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(common::response_bytes(response).await, full);
    }
    anyhow::ensure!(
        resolved_chunk_count == 1,
        "test archive must use a single chunk"
    );
    let hot_source = SourceRange {
        object_key: resolved_location.pack_key.clone(),
        offset: resolved_location.offset,
        length: u64::from(resolved_location.stored_size),
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if hot_cache
                .read_context()
                .await
                .index
                .get(&hot_source)
                .is_some()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await?;
    let cold_key = ObjectPath::from(hot_source.object_key.clone());
    let cold_bytes = store.get(&cold_key).await?.bytes().await?;
    store.delete(&cold_key).await?;
    let response = common::call(&hot_app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["etag"].to_str()?, tag);
    assert_eq!(common::response_bytes(response).await, full);
    store.put(&cold_key, cold_bytes.into()).await?;

    let active_download = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(active_download.status(), StatusCode::OK);
    assert!(delete_archive_metadata(&mut worker, &key).await?);
    let notifier = TestNotifier(AtomicUsize::new(0));
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 100).await?,
        GcOutcome::Idle
    );
    assert_eq!(common::response_bytes(active_download).await, full);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_read_pins WHERE pack_id=?")
                    .bind(&pack_id)
                    .fetch_one(&db)
                    .await?;
            if count == 0 {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    let candidates: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_gc_queue WHERE pack_id=?")
            .bind(&pack_id)
            .fetch_one(&db)
            .await?;
    assert_eq!(
        candidates, 1,
        "last archive reference must schedule the pack for future cleanup"
    );
    assert!(reader.catalog.archive(&key).await?.is_none());
    let compressed =
        stream::body_with_integrity(plan, store.clone(), None, None, reader.integrity.clone())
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
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 100).await?,
        GcOutcome::Progress
    );
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 100).await?,
        GcOutcome::Deleted
    );
    assert_eq!(notifier.0.load(Ordering::SeqCst), 1);
    // Whole files use immutable S3 objects and become visible only after
    // verification and publication of their database version.
    let whole_key = format!("resource/mods/42/{}.webp", uuid::Uuid::new_v4());
    let image_path = home.path().join("resource.webp");
    common::write_png(&image_path, 6, 4, [255, 64, 0]);
    let bytes = std::fs::read(image_path)?;
    let digest: [u8; 32] = {
        use sha2::Digest;
        sha2::Sha256::digest(&bytes).into()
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
            bytes::Bytes::copy_from_slice(&bytes).into(),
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
    let whole_uri = format!("/download/{}", whole_key);
    let hidden = common::call(&app, Method::GET, &whole_uri, Body::empty()).await;
    assert_eq!(hidden.status(), StatusCode::FORBIDDEN);
    assert!(!hidden.headers().contains_key("location"));
    // Visibility and download are different rights: an image can be visible
    // even if downloading the associated archive is forbidden.
    allowed.store(false, Ordering::SeqCst);
    let batch = serde_json::json!({"paths":[whole_uri, whole_uri, "/download/resource/mods/42/missing.webp"]}).to_string();
    let hidden_hash = common::call_with_headers(
        &app,
        Method::POST,
        "/blurhashes",
        &[("content-type", "application/json")],
        Body::from(batch.clone()),
    )
    .await;
    let hidden_json: serde_json::Value =
        serde_json::from_slice(&common::response_bytes(hidden_hash).await)?;
    assert!(hidden_json["items"][0]["blurhash"].is_null());
    visible.store(true, Ordering::SeqCst);
    use open_workshop_storage::shared::access_client::{
        resolve_resource_visibility_batch, ResourceOwner,
    };
    let rights = resolve_resource_visibility_batch(
        &axum::http::HeaderMap::new(),
        &[
            (ResourceOwner::Mod, 42),
            (ResourceOwner::Mod, 13),
            (ResourceOwner::Modpack, 9),
        ],
        &access.base_url,
        5,
    )
    .await?;
    assert_eq!(rights.get(&(ResourceOwner::Mod, 42)), Some(&true));
    assert_eq!(
        rights.get(&(ResourceOwner::Mod, 13)),
        Some(&false),
        "missing Access result must fail closed"
    );
    assert_eq!(rights.get(&(ResourceOwner::Modpack, 9)), Some(&true));
    let response = common::call_with_headers(
        &app,
        Method::POST,
        "/blurhashes",
        &[("content-type", "application/json")],
        Body::from(batch.clone()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: serde_json::Value =
        serde_json::from_slice(&common::response_bytes(response).await)?;
    let hash = result["items"][0]["blurhash"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing S3 blurhash"))?
        .to_owned();
    assert_eq!(result["items"][1]["blurhash"], hash);
    assert_eq!(result["items"][0]["width"], 6);
    assert_eq!(result["items"][0]["height"], 4);
    assert!(result["items"][2]["blurhash"].is_null());
    // Remove only this test's object to prove a local hit does not fetch S3.
    let physical = ObjectPath::from(format!("objects/{version}"));
    store.delete(&physical).await?;
    let cached = common::call_with_headers(
        &app,
        Method::POST,
        "/blurhashes",
        &[("content-type", "application/json")],
        Body::from(batch),
    )
    .await;
    let cached_json: serde_json::Value =
        serde_json::from_slice(&common::response_bytes(cached).await)?;
    assert_eq!(cached_json["items"][0]["blurhash"], hash);
    store
        .put(&physical, bytes::Bytes::copy_from_slice(&bytes).into())
        .await?;
    let owners: Vec<String> = (1..=25)
        .map(|id| format!("/download/resource/mods/{id}/missing.webp"))
        .collect();
    let before = batch_calls.load(Ordering::SeqCst);
    let response = common::call_with_headers(
        &app,
        Method::POST,
        "/blurhashes",
        &[("content-type", "application/json")],
        Body::from(serde_json::json!({"paths": owners}).to_string()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        batch_calls.load(Ordering::SeqCst) - before,
        1,
        "25 owners require one batch request"
    );
    let whole_head = common::call(&app, Method::HEAD, &whole_uri, Body::empty()).await;
    assert_eq!(whole_head.status(), StatusCode::OK);
    assert_eq!(whole_head.headers()["content-type"], "image/webp");
    assert_eq!(
        whole_head.headers()["content-length"]
            .to_str()?
            .parse::<u64>()?,
        bytes.len() as u64
    );
    let redirect = common::call(&app, Method::GET, &whole_uri, Body::empty()).await;
    if use_s3 {
        assert_eq!(redirect.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(redirect.headers()["cache-control"], "private, no-store");
        let target = redirect.headers()["location"]
            .to_str()?
            .parse::<axum::http::Uri>()?;
        let request = axum::http::Request::get(target)
            .body(http_body_util::Full::new(bytes::Bytes::new()))?;
        let response = open_workshop_storage::shared::http_client::build_hyper_client()
            .request(request)
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("private, no-store")
        );
        assert_eq!(
            response.into_body().collect().await?.to_bytes().as_ref(),
            bytes.as_slice()
        );
    } else {
        assert_eq!(redirect.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
    for _ in 0..2 {
        let response = common::call(&hot_app, Method::GET, &whole_uri, Body::empty()).await;
        assert!(matches!(
            response.status(),
            StatusCode::TEMPORARY_REDIRECT | StatusCode::OK
        ));
    }
    let resource_source = SourceRange {
        object_key: object.key.clone(),
        offset: 0,
        length: object.size,
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if hot_cache
                .read_context()
                .await
                .index
                .get(&resource_source)
                .is_some()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await?;
    store.delete(&physical).await?;
    let response = common::call(&hot_app, Method::GET, &whole_uri, Body::empty()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        common::response_bytes(response).await.as_ref(),
        bytes.as_slice()
    );
    visible.store(false, Ordering::SeqCst);
    let hidden_hot = common::call(&hot_app, Method::GET, &whole_uri, Body::empty()).await;
    assert_eq!(hidden_hot.status(), StatusCode::FORBIDDEN);
    visible.store(true, Ordering::SeqCst);
    store
        .put(&physical, bytes::Bytes::copy_from_slice(&bytes).into())
        .await?;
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
    assert!(delete_file(&mut worker, &delete_job, store.as_ref()).await?);
    assert!(reader.catalog.whole(&whole_key).await?.is_none());
    assert!(store.get(&ObjectPath::from(object.key)).await.is_err());
    worker.shutdown().await?;
    drop(spool);
    std::fs::remove_dir_all(&root)?;
    Ok(())
}
