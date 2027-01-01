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
use open_workshop_storage::distributor::dedup::{catalog::Catalog, plan, stream};
use open_workshop_storage::loader::dedup::{
    commit::{
        collect_unreferenced_pack, commit_archive, commit_delete, ChunkDeletionNotice,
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
    let endpoint = if use_s3 {
        std::env::var("AWS_ENDPOINT_URL")?
    } else {
        "http://127.0.0.1:3900".to_owned()
    };
    let region = if use_s3 {
        std::env::var("AWS_DEFAULT_REGION")?
    } else {
        "garage".into()
    };
    let (bucket_identity, store): (String, Arc<dyn ObjectStore>) = if use_s3 {
        let bucket = std::env::var("GARAGE_DEFAULT_BUCKET")?;
        anyhow::ensure!(
            matches!(
                endpoint.as_str(),
                "http://127.0.0.1:3900" | "http://127.0.0.1:13900"
            ) && matches!(
                bucket.as_str(),
                "ow-storage-dev" | "ow-read-ahead-integration-test"
            ),
            "refusing nonlocal S3 test"
        );
        let s3 = AmazonS3Builder::new()
            .with_endpoint(&endpoint)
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
        .worker_for_storage(&endpoint, &bucket_identity, &region)
        .await?;
    let root = std::env::temp_dir().join(format!("ow-reader-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
    let catalog =
        Catalog::connect(&url, &database, &endpoint, &bucket_identity, &region, 3000).await?;
    assert!(
        Catalog::connect(&url, &database, &endpoint, "wrong-bucket", "garage", 3000,)
            .await
            .is_err()
    );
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
        version: 4,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![ArchiveFile {
            content: file,
            unix_mode: 0o100644,
            mtime: [2026, 12, 3, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![ArchiveSymlink {
            path: "data/link.txt".into(),
            target: b"test.txt".to_vec(),
            unix_mode: 0o120777,
            mtime: [2026, 12, 3, 0, 0, 0],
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
            open_workshop_storage::shared::dedup_response_layout::Settings::new(
                4, 4096, 1048576, 1048576,
            )?,
        )?,
    )
    .await?;
    let built: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archive_layout WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        built, 1,
        "Loader must publish sparse metadata with the archive"
    );
    // Simulate an existing archive created before sparse metadata existed.
    sqlx::query("DELETE FROM ow_dedup_archive_layout WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    // Give the backfill multiple real manifests sharing the same chunks, so
    // its concurrent workers contend on realistic reference data.
    let mut extra_keys = Vec::new();
    let unique_chunks: std::collections::HashSet<_> = manifest
        .files
        .iter()
        .flat_map(|file| file.content.chunks.iter().map(|chunk| chunk.id))
        .collect();
    for _ in 0..3 {
        let extra = format!("archive/mods/42/{}.zip", uuid::Uuid::new_v4());
        sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) SELECT ?,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes FROM ow_dedup_archives WHERE object_key=?")
            .bind(extra.as_bytes()).bind(key.as_bytes()).execute(&db).await?;
        extra_keys.push(extra);
    }
    for id in &unique_chunks {
        sqlx::query("UPDATE ow_dedup_chunks SET reference_count=reference_count+3 WHERE digest=?")
            .bind(id.0.as_slice())
            .execute(&db)
            .await?;
    }
    let backfill = || async {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_archive_layout_backfill"))
            .env("OW_DISTRIBUTOR_DATABASE_URL", &url)
            .env("OW_DISTRIBUTOR_DATABASE_NAME", &database)
            .env("OW_DISTRIBUTOR_S3_ENDPOINT", &endpoint)
            .env("OW_DISTRIBUTOR_S3_BUCKET", &bucket_identity)
            .env("OW_DISTRIBUTOR_S3_PREFIX", "")
            .env("OW_DISTRIBUTOR_S3_REGION", &region)
            .env("OW_DISTRIBUTOR_CHUNK_LOOKUP_BATCH", "3000")
            .env("OW_LAYOUT_BACKFILL_CHECKPOINT_INTERVAL", "4")
            .env("OW_LAYOUT_BACKFILL_MAX_CHECKPOINTS", "4096")
            .env("OW_LAYOUT_BACKFILL_MAX_BYTES", "1048576")
            .env("OW_LAYOUT_BACKFILL_MAX_RANGE_BYTES", "1048576")
            .env("OW_LAYOUT_BACKFILL_MAX_MANIFEST_BYTES", "67108864")
            .env("OW_DISTRIBUTOR_MANIFEST_LEASE_SECONDS", "30")
            .env("OW_DISTRIBUTOR_MANIFEST_HEARTBEAT_SECONDS", "5")
            .env("OW_DISTRIBUTOR_MANIFEST_IDLE_SECONDS", "60")
            .env("OW_LAYOUT_BACKFILL_BATCH", "10")
            .env("OW_LAYOUT_BACKFILL_CONCURRENCY", "4")
            .env("OW_LAYOUT_BACKFILL_PAUSE_MS", "0")
            .env("OW_LAYOUT_BACKFILL_MAX_ITEMS", "0")
            .env("OW_LAYOUT_BACKFILL_LOG_EVERY", "1")
            .output()
            .await
    };
    let first = backfill().await?;
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(String::from_utf8_lossy(&first.stderr).contains("finished indexed=4"));
    let second = backfill().await?;
    assert!(
        second.status.success(),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert!(String::from_utf8_lossy(&second.stderr).contains("finished indexed=0"));
    for extra in &extra_keys {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archive_layout WHERE object_key=?")
                .bind(extra.as_bytes())
                .fetch_one(&db)
                .await?;
        assert_eq!(count, 1, "every concurrent archive must be prepared");
        sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
            .bind(extra.as_bytes())
            .execute(&db)
            .await?;
    }
    for id in &unique_chunks {
        sqlx::query("UPDATE ow_dedup_chunks SET reference_count=reference_count-3 WHERE digest=?")
            .bind(id.0.as_slice())
            .execute(&db)
            .await?;
    }
    let remaining_leases: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        remaining_leases, 0,
        "finished one-shot backfill must release its manifest lease"
    );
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
    let first_chunk = &manifest.files[0].content.chunks[..1];
    let window = catalog.chunks_for_window(first_chunk).await?;
    assert_eq!(
        window.len(),
        1,
        "only the requested chunk window is resolved"
    );
    assert!(window.contains_key(&first_chunk[0].id));
    let mut invalid_chunk = first_chunk[0].clone();
    invalid_chunk.plain_size += 1;
    assert!(catalog.chunks_for_window(&[invalid_chunk]).await.is_err());
    let plan = plan::build(
        &resolved.manifest,
        &resolved.chunks,
        1024 * 1024,
        1024 * 1024,
    )?;
    let pack_id: Vec<u8> = sqlx::query_scalar("SELECT pack_id FROM ow_dedup_chunks LIMIT 1")
        .fetch_one(&db)
        .await?;
    let resolved_chunk_count = resolved.chunks.len();
    let resolved_location = resolved
        .chunks
        .values()
        .next()
        .expect("chunk location")
        .location
        .clone();
    drop(resolved);
    let allowed = Arc::new(AtomicBool::new(false));
    let visible = Arc::new(AtomicBool::new(false));
    let renamed = Arc::new(AtomicBool::new(false));
    let name_flag = renamed.clone();
    let download_flag = allowed.clone();
    let access_flag = allowed.clone();
    let visibility_flag = visible.clone();
    let batch_visibility = visible.clone();
    let pack_visibility = visible.clone();
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let calls = batch_calls.clone();
    let access = common::spawn_server(Router::new()
        .route("/mods/{id}/resolve-file", post(move || {
            let ok = download_flag.load(Ordering::SeqCst);
            let filename = if name_flag.load(Ordering::SeqCst) { "Мод.tar.gz" } else { "Example.zip" };
            async move {
                (if ok {StatusCode::OK} else {StatusCode::FORBIDDEN}, Json(serde_json::json!({"pack_format":"zip","filename":filename})))
            }
        }))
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
    config.manager_url = access.base_url.clone();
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
                endpoint: endpoint.clone(),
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
            1024 * 1024,
            std::time::Duration::from_secs(60),
        )?,
        plan_budget_bytes: 1024 * 1024,
        layout_max_bytes: 1048576,
        layout_max_checkpoints: 4096,
        window_elements: 4,
        lease_ttl: std::time::Duration::from_secs(30),
        lease_heartbeat: std::time::Duration::from_secs(5),
        lease_idle: std::time::Duration::from_secs(300),
        planning_slots: Arc::new(Semaphore::new(4)),
        max_blurhash_bytes: 8 * 1024 * 1024,
        hot: None,
        integrity: Arc::new(
            open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
        ),
    });
    let app_state = common::test_state_with_config(config);
    let app = build_dedup_distributor_router(app_state.clone(), reader.clone());
    let uri = format!("/download/{}?filename=Ignored", key);
    let denied = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(denied.status(), StatusCode::NOT_FOUND);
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
    renamed.store(true, Ordering::SeqCst);
    let unicode = common::call(&app, Method::HEAD, &uri, Body::empty()).await;
    assert_eq!(unicode.headers()["etag"], tag);
    assert_eq!(unicode.status(), StatusCode::OK);
    assert!(unicode.headers()["content-disposition"]
        .to_str()?
        .contains("filename*=UTF-8''%D0%9C%D0%BE%D0%B4.tar.zst"));
    let _ = common::response_bytes(unicode).await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE object_key=?",
            )
            .bind(key.as_bytes())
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
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(pins, 1, "streaming response must retain the manifest lease");
    let pin_table: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='ow_dedup_pack_read_pins'")
        .fetch_one(&db).await?;
    assert_eq!(pin_table, 0, "streaming must not reserve packs");
    let busy = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    let full = common::response_bytes(response).await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE object_key=?",
            )
            .bind(key.as_bytes())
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
    let interrupted = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(interrupted.status(), StatusCode::OK);
    sqlx::query("UPDATE ow_dedup_manifest_readers SET expires_at=TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP(6)) WHERE object_key=?")
        .bind(key.as_bytes()).execute(&db).await?;
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
    assert!(
        interrupted.into_body().collect().await.is_err(),
        "stream must stop if its manifest lease cannot be renewed"
    );
    let location = &resolved_location;
    let pack_path = ObjectPath::from(location.pack_key.clone());
    let original_pack = store.get(&pack_path).await?.bytes().await?;
    // Force the verification path to read the intentionally damaged source.
    reader.lookahead.shared_ranges().clear().await;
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
        endpoint: endpoint.clone(),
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
        demand_batch_size: 256,
        request_timeout_seconds: 5,
        flush_interval_seconds: 1,
        recovery_grace_seconds: 15,
        recovery_batch_size: 100,
        prefetch: Some(
            open_workshop_storage::distributor::dedup::prefetch_settings::PrefetchSettings {
                min_archive_bytes: 1,
                horizon_seconds: 10,
                initial_rate: 1024 * 1024,
                min_rate: 1024 * 1024,
                max_rate: 2 * 1024 * 1024,
                max_ahead_bytes: 1024 * 1024,
                max_bytes: 2 * 1024 * 1024,
                max_entries: 64,
                ttl_seconds: 60,
                queue_capacity: 32,
                concurrency: 2,
                inflight_bytes: 2 * 1024 * 1024,
                maintenance_seconds: 1,
                recovery_grace_seconds: 15,
            },
        ),
    };
    let prediction_id = hot_settings.cache_id;
    let hot_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let hot_lookahead = open_workshop_storage::distributor::dedup::lookahead::Settings::new(
        64,
        1024 * 1024,
        2,
        1024 * 1024,
        2 * 1024 * 1024,
        1024 * 1024,
        std::time::Duration::from_secs(60),
    )?;
    let hot_cache = HotCache::start(
        hot_settings,
        db.clone(),
        store.clone(),
        hot_store.clone(),
        hot_lookahead.shared_ranges(),
    )
    .await?;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if hot_cache.read_context().await.prefetch.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await?;
    let hot_catalog =
        Catalog::connect(&url, &database, &endpoint, &bucket_identity, &region, 3000).await?;
    let credentials = s3::creds::Credentials::new(Some("test"), Some("test"), None, None, None)?;
    let signing_bucket = s3::Bucket::new(
        "dedup-test",
        s3::Region::Custom {
            endpoint: endpoint.clone(),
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
        lookahead: hot_lookahead,
        plan_budget_bytes: 1024 * 1024,
        layout_max_bytes: 1048576,
        layout_max_checkpoints: 4096,
        window_elements: 4,
        lease_ttl: std::time::Duration::from_secs(30),
        lease_heartbeat: std::time::Duration::from_secs(5),
        lease_idle: std::time::Duration::from_secs(300),
        planning_slots: Arc::new(Semaphore::new(4)),
        max_blurhash_bytes: 8 * 1024 * 1024,
        hot: Some(HotHandle::from_cache(hot_cache.clone())),
        integrity: Arc::new(
            open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
        ),
    });
    let hot_app = build_dedup_distributor_router(app_state.clone(), hot_reader.clone());
    // Hold the response open while its future range is promoted to the
    // separate predictive S3 policy; the serving path and warmer share memory.
    let predicted = common::call(&hot_app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(predicted.status(), StatusCode::OK);
    let mut predicted_body = predicted.into_body();
    let first = predicted_body.frame().await.unwrap()?.into_data().unwrap();
    let predictive_key: Vec<u8> = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let key: Option<Vec<u8>> = sqlx::query_scalar("SELECT hot_key FROM ow_hot_prefetch_ranges WHERE cache_id=? AND state='live' LIMIT 1")
                .bind(prediction_id.as_bytes().as_slice()).fetch_optional(&db).await?;
            if let Some(key) = key { break Ok::<_, sqlx::Error>(key); }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }).await??;
    let mut bytes = first.to_vec();
    bytes.extend_from_slice(&predicted_body.collect().await?.to_bytes());
    assert_eq!(bytes, full);
    // The local predictive copy must actually serve the download when the
    // original S3 object and shared RAM copy are temporarily unavailable.
    let source_path = ObjectPath::from(resolved_location.pack_key.clone());
    let source_bytes = store.get(&source_path).await?.bytes().await?;
    store.delete(&source_path).await?;
    hot_reader.lookahead.shared_ranges().clear().await;
    let from_prediction = common::call(&hot_app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(from_prediction.status(), StatusCode::OK);
    assert_eq!(common::response_bytes(from_prediction).await, full);
    store.put(&source_path, source_bytes.into()).await?;
    // Keep the later popular-cache check independent of the predictive copy.
    hot_store
        .delete(&ObjectPath::parse(String::from_utf8(predictive_key)?)?)
        .await?;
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
    hot_reader.lookahead.shared_ranges().clear().await;
    let response = common::call(&hot_app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["etag"].to_str()?, tag);
    assert_eq!(common::response_bytes(response).await, full);
    store.put(&cold_key, cold_bytes.into()).await?;

    let active_download = common::call(&app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(active_download.status(), StatusCode::OK);
    let delete_id = queue.enqueue_delete(&key, uuid::Uuid::new_v4()).await?;
    let job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("delete job not claimed"))?;
    assert_eq!(job.id, delete_id);
    let rejected = common::call(&hot_app, Method::GET, &uri, Body::empty()).await;
    assert_eq!(
        rejected.status(),
        StatusCode::NOT_FOUND,
        "new readers must be rejected once deletion is queued"
    );
    assert!(
        commit_delete(&mut worker, &job).await.is_err(),
        "active manifest reader must defer deletion"
    );
    let references: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE pack_id=? LIMIT 1")
            .bind(&pack_id)
            .fetch_one(&db)
            .await?;
    assert!(
        references > 0,
        "deferred deletion must retain chunk references"
    );
    let notifier = TestNotifier(AtomicUsize::new(0));
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 100).await?,
        GcOutcome::Idle
    );
    assert_eq!(common::response_bytes(active_download).await, full);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE object_key=?",
            )
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
            if count == 0 {
                break Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert!(commit_delete(&mut worker, &job).await?);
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
