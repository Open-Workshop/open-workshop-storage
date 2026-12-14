#![cfg(all(feature = "dedup-storage", unix))]

#[path = "../../common/mod.rs"]
mod common;

use axum::{
    body::Body,
    http::{header, Method, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use object_store::{aws::AmazonS3Builder, ObjectStore};
use open_workshop_storage::{
    distributor::{
        dedup::{catalog::Catalog, reader::Reader},
        routes::build_dedup_distributor_router,
    },
    loader::dedup::{
        queue::Queue,
        whole::{mark_verified, publish_version, register_version},
    },
};
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::Semaphore;

fn redis_command_calls(info: &str, name: &str) -> u64 {
    let prefix = format!("cmdstat_{name}:calls=");
    info.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .and_then(|line| line.split(',').next())
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn parallel_cold_requests_read_the_same_image_once() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_READER_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_READER_TEST_DATABASE_NAME")?;
    anyhow::ensure!(database.starts_with("ow_dedup_") && database.ends_with("_test"));
    let options: sqlx::mysql::MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    let probe = sqlx::MySqlPool::connect(&url).await?;
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()",
    )
    .fetch_one(&probe)
    .await?;
    anyhow::ensure!(tables == 0, "test database must be empty");
    probe.close().await;
    let root = common::temp_dir("blurhash-singleflight");
    std::fs::set_permissions(
        root.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )?;
    let image = root.path().join("image.png");
    common::write_png(&image, 6, 4, [128, 64, 32]);
    let image = Arc::new(std::fs::read(image)?);
    let digest: [u8; 32] = Sha256::digest(image.as_slice()).into();
    let reads = Arc::new(AtomicUsize::new(0));
    let fail_next = Arc::new(AtomicBool::new(false));
    let server = common::spawn_server(Router::new().route(
        "/{*key}",
        get({
            let image = image.clone();
            let reads = reads.clone();
            let fail_next = fail_next.clone();
            move || {
                let image = image.clone();
                let reads = reads.clone();
                let fail_next = fail_next.clone();
                async move {
                    reads.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    if fail_next.swap(false, Ordering::SeqCst) {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [
                            (
                                header::CONTENT_RANGE,
                                format!("bytes 0-{}/{}", image.len() - 1, image.len()),
                            ),
                            (header::CONTENT_LENGTH, image.len().to_string()),
                        ],
                        image.as_ref().clone(),
                    )
                        .into_response()
                }
            }
        }),
    ))
    .await;
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(&server.base_url)
            .with_bucket_name("test")
            .with_region("test")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()?,
    );
    let queue = Queue::open(&url, &database).await?;
    let mut worker = queue
        .worker_for_storage(&server.base_url, "test", "test")
        .await?;
    let catalog = Catalog::connect(&url, &database, &server.base_url, "test", "test", 3000).await?;
    let key = format!("resource/mods/42/{}.png", uuid::Uuid::new_v4());
    let id = queue
        .enqueue_file(
            "put_file",
            &key,
            "source.png",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing job"))?;
    assert_eq!(job.id, id);
    let version = uuid::Uuid::new_v4();
    register_version(
        &mut worker,
        &job,
        version,
        image.len() as u64,
        digest,
        Some("image/png"),
    )
    .await?;
    mark_verified(&mut worker, &job, version).await?;
    publish_version(&mut worker, &job, version).await?;
    let access = common::spawn_server(Router::new().route(
        "/mods",
        post(|Json(body): Json<serde_json::Value>| async move {
            let mut out = serde_json::Map::new();
            for id in body["mods_ids"].as_array().unwrap() {
                out.insert(id.to_string(), serde_json::json!({"info":{"value":true}}));
            }
            Json(serde_json::Value::Object(out))
        }),
    ))
    .await;
    let redis = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let redis_url = format!("redis://{}", redis.local_addr()?);
    let redis_task = tokio::spawn(async move {
        while let Ok((connection, _)) = redis.accept().await {
            drop(connection);
        }
    });
    for (limit, cached, broken_redis) in [
        (4, true, false),
        (1, true, false),
        (4, false, false),
        (1, false, false),
        (4, false, true),
    ] {
        let mut config = common::test_config(root.path());
        config.access_service_url = access.base_url.clone();
        config.blurhash_compute_concurrency = limit;
        if !cached {
            config.blurhash_cache_size = 0;
            config.blurhash_cache_max_bytes = 0;
        }
        if broken_redis {
            config.blurhash_redis_url = Some(redis_url.clone());
        }
        let state = common::test_state_with_config(config);
        let reader = Arc::new(Reader {
            catalog: Catalog::connect(&url, &database, &server.base_url, "test", "test", 3000)
                .await?,
            store: store.clone(),
            signed: None,
            requests: Arc::new(Semaphore::new(8)),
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
            max_blurhash_bytes: 1024 * 1024,
            hot: None,
            integrity: Arc::new(
                open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
            ),
        });
        let app = build_dedup_distributor_router(state, reader);
        let batch = serde_json::json!({"paths":[format!("/download/{key}")]}).to_string();
        let headers = [("content-type", "application/json")];
        let before = reads.load(Ordering::SeqCst);
        let calls = (0..4).map(|_| {
            common::call_with_headers(
                &app,
                Method::POST,
                "/blurhashes",
                &headers,
                Body::from(batch.clone()),
            )
        });
        for response in futures_util::future::join_all(calls).await {
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&common::response_bytes(response).await)?;
            assert!(body["items"][0]["blurhash"].is_string());
        }
        assert_eq!(
            reads.load(Ordering::SeqCst) - before,
            1,
            "compute limit {limit}, cache {cached}, broken redis {broken_redis}"
        );
        if !cached && limit == 1 {
            fail_next.store(true, Ordering::SeqCst);
            let response = common::call_with_headers(
                &app,
                Method::POST,
                "/blurhashes",
                &headers,
                Body::from(batch.clone()),
            )
            .await;
            let body: serde_json::Value =
                serde_json::from_slice(&common::response_bytes(response).await)?;
            assert!(body["items"][0]["blurhash"].is_null());
            let response = common::call_with_headers(
                &app,
                Method::POST,
                "/blurhashes",
                &headers,
                Body::from(batch.clone()),
            )
            .await;
            let body: serde_json::Value =
                serde_json::from_slice(&common::response_bytes(response).await)?;
            assert!(body["items"][0]["blurhash"].is_string());

            let before_cancel = reads.load(Ordering::SeqCst);
            let cancelled_app = app.clone();
            let cancelled_batch = batch.clone();
            let task = tokio::spawn(async move {
                common::call_with_headers(
                    &cancelled_app,
                    Method::POST,
                    "/blurhashes",
                    &[("content-type", "application/json")],
                    Body::from(cancelled_batch),
                )
                .await
            });
            tokio::time::timeout(Duration::from_secs(3), async {
                while reads.load(Ordering::SeqCst) == before_cancel {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            task.abort();
            let _ = task.await;
            let response = common::call_with_headers(
                &app,
                Method::POST,
                "/blurhashes",
                &headers,
                Body::from(batch.clone()),
            )
            .await;
            let body: serde_json::Value =
                serde_json::from_slice(&common::response_bytes(response).await)?;
            assert!(body["items"][0]["blurhash"].is_string());
            assert_eq!(reads.load(Ordering::SeqCst) - before_cancel, 2);
        }
    }
    if let Ok(shared_redis_url) = std::env::var("OW_BLURHASH_TEST_REDIS_URL") {
        let uri: axum::http::Uri = shared_redis_url.parse()?;
        anyhow::ensure!(
            uri.scheme_str() == Some("redis")
                && matches!(uri.host(), Some("localhost" | "127.0.0.1" | "[::1]"))
        );
        let redis_client = redis::Client::open(shared_redis_url.clone())?;
        let mut redis_connection = redis_client.get_multiplexed_async_connection().await?;
        let before_info: String = redis::cmd("INFO")
            .arg("commandstats")
            .query_async(&mut redis_connection)
            .await?;
        let mut config = common::test_config(root.path());
        config.access_service_url = access.base_url.clone();
        config.blurhash_redis_url = Some(shared_redis_url);
        config.redis_prefix = format!("ow-blurhash-test-{}", uuid::Uuid::new_v4());
        let reader = Arc::new(Reader {
            catalog: Catalog::connect(&url, &database, &server.base_url, "test", "test", 3000)
                .await?,
            store: store.clone(),
            signed: None,
            requests: Arc::new(Semaphore::new(8)),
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
            max_blurhash_bytes: 1024 * 1024,
            hot: None,
            integrity: Arc::new(
                open_workshop_storage::distributor::dedup::integrity::IntegrityPolicy::new(100, 2)?,
            ),
        });
        let app_a = build_dedup_distributor_router(
            common::test_state_with_config(config.clone()),
            reader.clone(),
        );
        let app_b = build_dedup_distributor_router(
            common::test_state_with_config(config.clone()),
            reader.clone(),
        );
        let batch = serde_json::json!({"paths":[format!("/download/{key}")]}).to_string();
        let headers = [("content-type", "application/json")];
        let before_reads = reads.load(Ordering::SeqCst);
        let started = std::time::Instant::now();
        let (a, b) = tokio::join!(
            common::call_with_headers(
                &app_a,
                Method::POST,
                "/blurhashes",
                &headers,
                Body::from(batch.clone())
            ),
            common::call_with_headers(
                &app_b,
                Method::POST,
                "/blurhashes",
                &headers,
                Body::from(batch.clone())
            ),
        );
        let cold_duration = started.elapsed();
        for response in [a, b] {
            let body: serde_json::Value =
                serde_json::from_slice(&common::response_bytes(response).await)?;
            assert!(body["items"][0]["blurhash"].is_string());
        }
        assert_eq!(reads.load(Ordering::SeqCst) - before_reads, 2);
        let cold_info: String = redis::cmd("INFO")
            .arg("commandstats")
            .query_async(&mut redis_connection)
            .await?;
        let app_c = build_dedup_distributor_router(common::test_state_with_config(config), reader);
        let started = std::time::Instant::now();
        let response = common::call_with_headers(
            &app_c,
            Method::POST,
            "/blurhashes",
            &headers,
            Body::from(batch),
        )
        .await;
        let warm_duration = started.elapsed();
        let body: serde_json::Value =
            serde_json::from_slice(&common::response_bytes(response).await)?;
        assert!(body["items"][0]["blurhash"].is_string());
        assert_eq!(
            reads.load(Ordering::SeqCst) - before_reads,
            2,
            "third instance must use Redis"
        );
        let warm_info: String = redis::cmd("INFO")
            .arg("commandstats")
            .query_async(&mut redis_connection)
            .await?;
        eprintln!("two cold instances: {} S3 reads, {} Redis GET, {} Redis SET, {:?}; third instance: {} S3 reads, {} Redis GET, {:?}",
            2, redis_command_calls(&cold_info, "get") - redis_command_calls(&before_info, "get"),
            redis_command_calls(&cold_info, "set") - redis_command_calls(&before_info, "set"), cold_duration,
            0, redis_command_calls(&warm_info, "get") - redis_command_calls(&cold_info, "get"), warm_duration);
        // Measure the minimum uncontended coordination cost, not a production
        // recommendation: one acquisition and ownership-checked release.
        let lock_key = format!("ow-blurhash-benchmark-{}", uuid::Uuid::new_v4());
        let started = std::time::Instant::now();
        for _ in 0..30 {
            let acquired: Option<String> = redis::cmd("SET")
                .arg(&lock_key)
                .arg("test-owner")
                .arg("NX")
                .arg("PX")
                .arg(10_000)
                .query_async(&mut redis_connection)
                .await?;
            assert_eq!(acquired.as_deref(), Some("OK"));
            let released: i64 = redis::cmd("EVAL")
                .arg("if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) else return 0 end")
                .arg(1).arg(&lock_key).arg("test-owner")
                .query_async(&mut redis_connection).await?;
            assert_eq!(released, 1);
        }
        eprintln!(
            "30 uncontended Redis lock/release pairs: {:?}",
            started.elapsed()
        );
    }
    redis_task.abort();
    drop(catalog);
    worker.shutdown().await?;
    Ok(())
}
