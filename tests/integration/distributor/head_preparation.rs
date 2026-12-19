#![cfg(all(feature = "dedup-storage", unix))]

#[path = "../../common/mod.rs"]
mod common;

use axum::{
    body::Body,
    http::{Method, StatusCode},
    routing::post,
    Json, Router,
};
use object_store::memory::InMemory;
use open_workshop_storage::{
    distributor::{
        dedup::{catalog::Catalog, reader::Reader},
        routes::build_dedup_distributor_router,
    },
    loader::dedup::queue::Queue,
    shared::dedup_format::{
        encode_archive_manifest, ArchiveFile, ArchiveManifest, ChunkId, ChunkRef, FileManifest,
    },
};
use sqlx::{MySql, MySqlPool, QueryBuilder, Row};
use std::{sync::Arc, time::Instant};
use tokio::sync::Semaphore;

fn digest(i: usize) -> [u8; 32] {
    let mut digest = [0; 32];
    digest[..8].copy_from_slice(&(i as u64).to_le_bytes());
    digest
}

async fn selects(pool: &MySqlPool) -> anyhow::Result<u64> {
    let row = sqlx::query("SHOW GLOBAL STATUS LIKE 'Com_select'")
        .fetch_one(pool)
        .await?;
    Ok(row.try_get::<String, _>("Value")?.parse()?)
}

fn cpu_ticks(pid: &str) -> anyhow::Result<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields: Vec<&str> = stat
        .rsplit_once(") ")
        .ok_or_else(|| anyhow::anyhow!("bad proc stat"))?
        .1
        .split_whitespace()
        .collect();
    Ok(fields[11].parse::<u64>()? + fields[12].parse::<u64>()?)
}

#[tokio::test]
async fn measure_head_preparation_for_different_catalog_sizes() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_HEAD_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_HEAD_TEST_DATABASE_NAME")?;
    let chunk_lookup_batch = std::env::var("OW_HEAD_TEST_BATCH")?.parse()?;
    anyhow::ensure!(database.starts_with("ow_dedup_") && database.ends_with("_test"));
    let options: sqlx::mysql::MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(matches!(
        options.get_host(),
        "localhost" | "127.0.0.1" | "::1"
    ));
    let pool = MySqlPool::connect(&url).await?;
    let existing: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()",
    )
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(existing == 0, "test database must be empty");
    let queue = Queue::open(&url, &database).await?;
    let worker = queue
        .worker_for_storage("http://127.0.0.1:3900", "head-test", "test")
        .await?;
    let catalog = Catalog::connect(
        &url,
        &database,
        "http://127.0.0.1:3900",
        "head-test",
        "test",
        chunk_lookup_batch,
    )
    .await?;
    let id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'committed',?,?,?)")
        .bind(id.as_bytes().as_slice()).bind(b"packs/benchmark".as_slice()).bind(30_000u64 * 16).bind(30_000u64).bind(vec![1u8;32])
        .execute(&pool).await?;
    for batch_start in (0..30_000usize).step_by(500) {
        let mut query: QueryBuilder<MySql> = QueryBuilder::new("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) ");
        query.push_values(batch_start..batch_start + 500, |mut row, i| {
            row.push_bind(digest(i).to_vec())
                .push_bind(32768u32)
                .push_bind(id.as_bytes().to_vec())
                .push_bind(i as u64 * 16)
                .push_bind(16u32)
                .push_bind(1u64);
        });
        query.build().execute(&pool).await?;
    }
    let cases = [(100usize, 1usize), (3_000, 1), (30_000, 1), (30_000, 1_000)];
    for (number, files) in cases {
        let mut offset = 0;
        let mut entries = Vec::new();
        for i in 0..files {
            let count = number / files + usize::from(i < number % files);
            let chunks = (offset..offset + count)
                .map(|id| ChunkRef {
                    id: ChunkId(digest(id)),
                    plain_size: 32768,
                })
                .collect();
            offset += count;
            entries.push(ArchiveFile {
                content: FileManifest {
                    path: format!("file-{i}.bin"),
                    plain_size: count as u64 * 32768,
                    chunks,
                },
                unix_mode: 0o100644,
                zip_datetime: [2026, 12, 12, 0, 0, 0],
                source_metrics: None,
            });
        }
        let manifest = ArchiveManifest {
            version: 2,
            chunker: "fastcdc".into(),
            parameters: [32768, 131072, 524288],
            compression: "zstd-independent-frames".into(),
            new_chunks_compression_level: Some(1),
            files: entries,
            directories: vec![],
            directory_metadata: vec![],
            symlinks: vec![],
        };
        let blob = encode_archive_manifest(&manifest, 64 * 1024 * 1024)?;
        let key = format!("archive/mods/42/{number}-{files}.zip");
        sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,'{}',?,?,?,?,?,?,?,?)")
            .bind(key.as_bytes()).bind(vec![2u8;32]).bind(&blob).bind(number as u64 * 16).bind(number as u64 * 32768)
            .bind(files as u64).bind(number as u64).bind(number as u64).bind(number as u64)
            .bind(number as u64 * 32768).bind(number as u64 * 16).execute(&pool).await?;
        let sizes = (0..number)
            .map(|id| {
                (
                    ChunkId(digest(id)),
                    open_workshop_storage::shared::dedup_response_layout::ChunkSize {
                        plain: 32768,
                        stored: 16,
                    },
                )
            })
            .collect();
        let layout = open_workshop_storage::shared::dedup_response_layout::build(
            &manifest,
            &sizes,
            512,
            4096,
            16 * 1024 * 1024,
        )?;
        let prepared = open_workshop_storage::shared::dedup_layout_store::prepare(
            &blob,
            &layout,
            open_workshop_storage::shared::dedup_response_layout::torrent_bytes(&manifest, &sizes)?,
            1024 * 1024,
            4096,
        )?;
        let mut tx = pool.begin().await?;
        open_workshop_storage::shared::dedup_layout_store::insert(&mut tx, &key, &prepared).await?;
        tx.commit().await?;
    }
    let access = common::spawn_server(Router::new().route(
        "/mod/{id}",
        post(|| async {
            Json(serde_json::json!({"download":{"value":true,"reason":"ok","reason_code":"ok"}}))
        }),
    ))
    .await;
    let root = common::temp_dir("head-benchmark");
    let mut config = common::test_config(root.path());
    config.access_service_url = access.base_url.clone();
    let reader = Arc::new(Reader {
        catalog,
        store: Arc::new(InMemory::new()),
        signed: None,
        requests: Arc::new(Semaphore::new(4)),
        max_range_bytes: 16 * 1024 * 1024,
        lookahead: open_workshop_storage::distributor::dedup::lookahead::Settings::new(
            64,
            16 * 1024 * 1024,
            2,
            16 * 1024 * 1024,
            32 * 1024 * 1024,
            1024 * 1024,
            std::time::Duration::from_secs(60),
        )?,
        plan_budget_bytes: 128 * 1024 * 1024,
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
    let app = build_dedup_distributor_router(common::test_state_with_config(config), reader);
    let mysql_pid = std::env::var("OW_HEAD_TEST_MYSQL_PID").ok();
    for (number, files) in cases {
        let path = format!("/download/archive/mods/42/{number}-{files}.zip");
        let warm = common::call(&app, Method::HEAD, &path, Body::empty()).await;
        assert_eq!(warm.status(), StatusCode::OK);
        for sample in 0..3 {
            let selects_before = selects(&pool).await?;
            let cpu_before = cpu_ticks("self")?;
            let mysql_before = mysql_pid.as_deref().map(cpu_ticks).transpose()?;
            let start = Instant::now();
            let result = common::call(&app, Method::HEAD, &path, Body::empty()).await;
            let elapsed = start.elapsed();
            let cpu = cpu_ticks("self")? - cpu_before;
            let mysql_cpu = mysql_pid
                .as_deref()
                .map(cpu_ticks)
                .transpose()?
                .zip(mysql_before)
                .map(|(a, b)| a - b);
            let queries = selects(&pool).await? - selects_before;
            assert_eq!(result.status(), StatusCode::OK);
            eprintln!("HEAD sample={sample} chunks={number} files={files} elapsed={elapsed:?} selects={queries} app_cpu_ticks={cpu} mysql_cpu_ticks={mysql_cpu:?}");
        }
    }
    let path = "/download/archive/mods/42/30000-1000.zip";
    let selects_before = selects(&pool).await?;
    let started = Instant::now();
    let (a, b, get) = tokio::join!(
        common::call(&app, Method::HEAD, path, Body::empty()),
        common::call(&app, Method::HEAD, path, Body::empty()),
        common::call(&app, Method::GET, path, Body::empty()),
    );
    let elapsed = started.elapsed();
    let queries = selects(&pool).await? - selects_before;
    assert_eq!(
        (a.status(), b.status(), get.status()),
        (StatusCode::OK, StatusCode::OK, StatusCode::OK)
    );
    assert_eq!(
        a.headers()["content-length"],
        get.headers()["content-length"]
    );
    assert_eq!(a.headers()["etag"], get.headers()["etag"]);
    eprintln!("2 HEAD + 1 GET headers chunks=30000 files=1000 elapsed={elapsed:?} selects={queries}; GET body not consumed");
    worker.shutdown().await?;
    pool.close().await;
    Ok(())
}
