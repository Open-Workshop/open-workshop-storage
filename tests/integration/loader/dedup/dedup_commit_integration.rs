#![cfg(feature = "dedup-storage")]

use object_store::{
    aws::AmazonS3Builder,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
    ClientOptions, ObjectStoreExt, RetryConfig,
};
use open_workshop_storage::loader::dedup::commit::{
    commit_archive, delete_archive_metadata, IngestMetrics,
};
use open_workshop_storage::loader::dedup::experimental::{
    prepare_file, ArchiveFile, ArchiveManifest, ChunkParams,
};
use open_workshop_storage::loader::dedup::queue::Queue;
use open_workshop_storage::loader::dedup::staging::Staging;
use sqlx::Row;

#[tokio::test]
async fn stale_attempt_cannot_publish_after_job_is_reclaimed() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-stale-attempt-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let key = format!("test/stale/{}", uuid::Uuid::new_v4());
    let id = queue
        .enqueue(&key, "source", &serde_json::json!({}))
        .await?;
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, id);
    let mut spool = Staging::create(&root, 1024 * 1024)?;
    let content = prepare_file(
        "data".into(),
        b"stale attempt".as_slice(),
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
            content,
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 13, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    // Model a new owner reclaiming the job after the old owner lost its
    // queue lease, while the old operation still has its original Job value.
    sqlx::query("UPDATE ow_dedup_jobs SET attempts=attempts+1 WHERE id=?")
        .bind(&id)
        .execute(&db)
        .await?;
    sqlx::query("INSERT INTO ow_dedup_job_attempts(job_id,attempt,status) VALUES (?,?,'running')")
        .bind(&id)
        .bind(job.attempts + 1)
        .execute(&db)
        .await?;
    let store = InMemory::new();
    let result = commit_archive(
        &mut worker,
        &store,
        &job,
        &manifest,
        [3; 32],
        13,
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
    .await;
    assert!(
        result.is_err(),
        "a superseded attempt must not publish the archive"
    );
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(count, 0);
    assert_eq!(queue.get(&id).await?.unwrap().status, "running");
    // The test created the successor directly, without running a successor
    // worker. Retire only that synthetic job so later tests do not claim it.
    sqlx::query("UPDATE ow_dedup_job_attempts SET status='failed' WHERE job_id=? AND attempt=? AND status='running'")
        .bind(&id).bind(job.attempts + 1).execute(&db).await?;
    sqlx::query(
        "UPDATE ow_dedup_jobs SET status='failed' WHERE id=? AND attempts=? AND status='running'",
    )
    .bind(&id)
    .bind(job.attempts + 1)
    .execute(&db)
    .await?;
    worker.shutdown().await?;
    drop(spool);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn reclaimed_attempt_reuses_pack_from_stale_inflight_writer() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-reclaimed-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let key = format!("test/reclaimed/{}", uuid::Uuid::new_v4());
    let id = queue
        .enqueue(&key, "source", &serde_json::json!({}))
        .await?;
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.unwrap();
    let mut spool = Staging::create(&root, 1024 * 1024)?;
    let content = prepare_file(
        "data".into(),
        b"inflight attempt".as_slice(),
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
            content,
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 13, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let store = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: std::time::Duration::from_secs(2),
            ..Default::default()
        },
    );
    let updater_db = db.clone();
    let updater_id = id.clone();
    let attempt = job.attempts;
    let updater = tokio::spawn(async move {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_packs p JOIN ow_dedup_operation_jobs j ON j.intent_id=p.intent_id WHERE j.job_id=? AND p.state='pending'")
                    .bind(&updater_id).fetch_one(&updater_db).await?;
                if pending != 0 { break; }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let mut tx = updater_db.begin().await?;
            sqlx::query("UPDATE ow_dedup_job_attempts SET status='interrupted' WHERE job_id=? AND attempt=?")
                .bind(&updater_id).bind(attempt).execute(&mut *tx).await?;
            sqlx::query("UPDATE ow_dedup_jobs SET attempts=attempts+1 WHERE id=? AND attempts=?")
                .bind(&updater_id).bind(attempt).execute(&mut *tx).await?;
            sqlx::query("INSERT INTO ow_dedup_job_attempts(job_id,attempt,status) VALUES (?,?,'running')")
                .bind(&updater_id).bind(attempt+1).execute(&mut *tx).await?;
            tx.commit().await?;
            Ok::<(), anyhow::Error>(())
        }).await??;
        Ok::<(), anyhow::Error>(())
    });
    let metrics = IngestMetrics::new(
        std::time::Duration::from_secs(2),
        std::time::Duration::from_secs(1),
        open_workshop_storage::shared::dedup_response_layout::Settings::new(
            4, 4096, 1048576, 1048576,
        )?,
    )?;
    let result = commit_archive(
        &mut worker,
        &store,
        &job,
        &manifest,
        [3; 32],
        16,
        &mut spool,
        1024 * 1024,
        2,
        &metrics,
    )
    .await;
    updater.await??;
    assert!(
        result.is_err(),
        "an old in-flight attempt cannot publish for its successor"
    );
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(count, 0);
    let pack: Vec<u8> = sqlx::query_scalar("SELECT p.id FROM ow_dedup_packs p JOIN ow_dedup_operation_packs a ON a.pack_id=p.id JOIN ow_dedup_operation_jobs j ON j.intent_id=a.intent_id WHERE j.job_id=? AND p.state='uploaded'")
        .bind(&id).fetch_one(&db).await?;
    let mut reclaimed = job.clone();
    reclaimed.attempts += 1;
    commit_archive(
        &mut worker,
        &store,
        &reclaimed,
        &manifest,
        [3; 32],
        16,
        &mut spool,
        1024 * 1024,
        2,
        &metrics,
    )
    .await?;
    let committed: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_packs WHERE id=?")
            .bind(pack)
            .fetch_one(&db)
            .await?;
    assert_eq!(
        committed, "committed",
        "the successor must reuse the in-flight writer's pack"
    );
    assert_eq!(queue.get(&id).await?.unwrap().status, "complete");
    worker.shutdown().await?;
    drop(spool);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn multiple_packs_overlap_without_changing_published_content() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(database.ends_with("_test"));
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-parallel-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let mut random = u64::from_le_bytes(uuid::Uuid::new_v4().as_bytes()[..8].try_into()?);
    if random == 0 {
        random = 1;
    }
    let data: Vec<u8> = (0..5 * 1024 * 1024)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random as u8
        })
        .collect();
    let mut spool = Staging::create(&root, 10 * 1024 * 1024)?;
    let file = prepare_file(
        "random.bin".into(),
        data.as_slice(),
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
    let store = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: std::time::Duration::from_millis(400),
            wait_get_per_call: std::time::Duration::from_millis(400),
            ..Default::default()
        },
    );
    let key = format!("parallel-test/{}", uuid::Uuid::new_v4());
    let job_id = queue
        .enqueue(&key, "source", &serde_json::json!({}))
        .await?;
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.expect("queued job");
    assert_eq!(job.id, job_id);
    let started = std::time::Instant::now();
    commit_archive(
        &mut worker,
        &store,
        &job,
        &manifest,
        [3; 32],
        data.len() as u64,
        &mut spool,
        1024 * 1024,
        4,
        &IngestMetrics::new(
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(1),
            open_workshop_storage::shared::dedup_response_layout::Settings::new(
                4, 4096, 1048576, 1048576,
            )?,
        )?,
    )
    .await?;
    let wall_ms = started.elapsed().as_millis() as u64;
    let (put_ms, get_ms): (u64, u64) = sqlx::query_as(
        "SELECT s3_put_ms,s3_verify_ms FROM ow_dedup_ingest_metrics WHERE object_key=?",
    )
    .bind(key.as_bytes())
    .fetch_one(&db)
    .await?;
    assert!(
        put_ms + get_ms > 2400,
        "test must contain multiple delayed packs"
    );
    assert!(
        wall_ms.saturating_mul(2) < put_ms + get_ms,
        "expected overlap: wall={wall_ms}, network sum={}",
        put_ms + get_ms
    );
    assert_eq!(queue.get(&job_id).await?.unwrap().status, "complete");
    let result = queue.result(&job_id).await?.unwrap();
    assert_eq!(result["kind"], "archive");
    assert_eq!(result["object_key"], key);
    assert_eq!(result["source_bytes"], data.len() as u64);
    assert_eq!(result["logical_bytes"], data.len() as u64);
    assert_eq!(result["file_count"], 1);
    store.config_mut(|cfg| {
        cfg.wait_get_per_call = std::time::Duration::ZERO;
    });
    let mut restored = Vec::new();
    for chunk in &manifest.files[0].content.chunks {
        let (pack, offset, length): (Vec<u8>, u64, u32) = sqlx::query_as("SELECT p.s3_key,c.pack_offset,c.stored_bytes FROM ow_dedup_chunks c JOIN ow_dedup_packs p ON p.id=c.pack_id WHERE c.digest=? AND p.state='committed'")
            .bind(chunk.id.0.to_vec()).fetch_one(&db).await?;
        let path = object_store::path::Path::from(std::str::from_utf8(&pack)?);
        let frame = store
            .get_range(&path, offset..offset + u64::from(length))
            .await?;
        restored.extend(zstd::bulk::decompress(&frame, chunk.plain_size as usize)?);
    }
    assert_eq!(restored, data);
    worker.shutdown().await?;
    drop(spool);
    std::fs::remove_dir(&root)?;
    Ok(())
}

#[tokio::test]
async fn commit_publishes_verified_packs_metadata_and_reuses_content() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")
        .unwrap_or_else(|_| "ow_dedup_integration_test".into());
    assert!(
        database.ends_with("_test"),
        "tests require a dedicated test database"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE, updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE object_key LIKE 'test/%'")
        .execute(&db)
        .await?;
    let root = std::env::temp_dir().join(format!("ow-dedup-commit-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let store = InMemory::new();
    let contents = format!("unique test contents {}", uuid::Uuid::new_v4());
    let params = ChunkParams {
        min: 32768,
        average: 131072,
        max: 524288,
    };
    let mut worker = queue.worker().await?;
    let mut first_chunk = None;
    let mut keys = Vec::new();
    for n in 1..=2u8 {
        let key = format!("test/{}/{}", uuid::Uuid::new_v4(), n);
        keys.push(key.clone());
        let id = queue
            .enqueue(&key, "input.zip", &serde_json::json!({"game": 2}))
            .await?;
        let job = worker.next().await?.expect("queued job");
        assert_eq!(job.id, id);
        let mut spool = Staging::create(&root, 1024 * 1024)?;
        let file = prepare_file(
            "data.txt".into(),
            contents.as_bytes(),
            params,
            1,
            &mut spool,
        )?;
        if n == 1 {
            first_chunk = Some(file.chunks[0].id);
        }
        let mut files = vec![ArchiveFile {
            content: file,
            unix_mode: 0o100644,
            zip_datetime: [2026, 11, 29, 0, 0, 0],
            source_metrics: None,
        }];
        if n == 1 {
            let mut repeated = files[0].clone();
            repeated.content.path = "copy.txt".into();
            files.push(repeated);
        }
        let manifest = ArchiveManifest {
            version: 1,
            chunker: "fastcdc-2020".into(),
            parameters: [32768, 131072, 524288],
            compression: "zstd-independent-frames".into(),
            new_chunks_compression_level: Some(1),
            files,
            directories: vec![],
            directory_metadata: vec![],
            symlinks: vec![],
        };
        commit_archive(
            &mut worker,
            &store,
            &job,
            &manifest,
            [n; 32],
            123,
            &mut spool,
            1024 * 1024,
            2,
            &IngestMetrics {
                hash_ms: 17,
                prepare_ms: 23,
                source_read_bytes: 1234,
                source_read_calls: 4,
                source_seek_calls: 2,
                ..IngestMetrics::new(
                    std::time::Duration::from_secs(2),
                    std::time::Duration::from_secs(1),
                    open_workshop_storage::shared::dedup_response_layout::Settings::new(
                        4, 4096, 1048576, 1048576,
                    )?,
                )?
            },
        )
        .await?;
        assert_eq!(queue.get(&id).await?.unwrap().status, "complete");
        let result = queue.result(&id).await?.unwrap();
        assert_eq!(result["source_bytes"], 123);
        assert_eq!(result["file_count"], if n == 1 { 2 } else { 1 });
        if n == 1 {
            // A new request for an already-published identical source also
            // produces a durable outcome, without creating another archive.
            let retry_id = queue
                .enqueue(&key, "input.zip", &serde_json::json!({"game": 2}))
                .await?;
            let retry = worker.next().await?.expect("queued repeated ingest");
            assert_eq!(retry.id, retry_id);
            commit_archive(
                &mut worker,
                &store,
                &retry,
                &manifest,
                [n; 32],
                123,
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
            let retry_result = queue.result(&retry_id).await?.unwrap();
            assert_eq!(retry_result["already_present"], true);
            assert_eq!(retry_result["file_count"], 2);
            assert_eq!(queue.get(&retry_id).await?.unwrap().status, "complete");
        }
        let row = sqlx::query("SELECT new_chunks,new_stored_bytes,source_bytes FROM ow_dedup_archives WHERE object_key=?")
            .bind(key.as_bytes()).fetch_one(&db).await?;
        assert_eq!(
            row.try_get::<u64, _>("new_chunks")?,
            if n == 1 { 1 } else { 0 }
        );
        assert_eq!(row.try_get::<u64, _>("source_bytes")?, 123);
        assert_eq!(row.try_get::<u64, _>("new_stored_bytes")? > 0, n == 1);
        let metrics = sqlx::query("SELECT hash_ms,prepare_ms,source_read_bytes,source_read_calls,source_seek_calls,staged_chunks,manifest_bytes FROM ow_dedup_ingest_metrics WHERE object_key=?")
            .bind(key.as_bytes()).fetch_one(&db).await?;
        assert_eq!(metrics.try_get::<u64, _>("hash_ms")?, 17);
        assert_eq!(metrics.try_get::<u64, _>("prepare_ms")?, 23);
        assert_eq!(metrics.try_get::<u64, _>("source_read_bytes")?, 1234);
        assert_eq!(metrics.try_get::<u64, _>("source_read_calls")?, 4);
        assert_eq!(metrics.try_get::<u64, _>("source_seek_calls")?, 2);
        assert_eq!(metrics.try_get::<u64, _>("staged_chunks")?, 1);
        assert!(metrics.try_get::<u64, _>("manifest_bytes")? > 0);
    }
    let refs: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(first_chunk.unwrap().0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(refs, 2);
    let stats = queue.stats().await?;
    assert!(stats.archives >= 2);
    assert!(stats.unique_chunks >= 1);
    assert!(stats.committed_packs >= 1);
    assert!(queue
        .game_stats()
        .await?
        .iter()
        .any(|v| v.game.as_deref() == Some("2")));
    let update_id = queue
        .enqueue_replace(
            &keys[0],
            "updated.zip",
            &serde_json::json!({"game": 3}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let update_job = worker.next().await?.expect("replacement job");
    assert_eq!(update_job.id, update_id);
    let mut spool = Staging::create(&root, 1024 * 1024)?;
    let shared_file = prepare_file(
        "data.txt".into(),
        contents.as_bytes(),
        params,
        1,
        &mut spool,
    )?;
    let new_contents = format!("new data for updated archive {}", uuid::Uuid::new_v4());
    let added_file = prepare_file(
        "added.txt".into(),
        new_contents.as_bytes(),
        params,
        1,
        &mut spool,
    )?;
    let added_id = added_file.chunks[0].id;
    let updated = ArchiveManifest {
        version: 1,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![shared_file, added_file]
            .into_iter()
            .map(|content| ArchiveFile {
                content,
                unix_mode: 0o100644,
                zip_datetime: [2026, 11, 29, 0, 0, 0],
                source_metrics: None,
            })
            .collect(),
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    let offline = AmazonS3Builder::new()
        .with_endpoint(format!("http://127.0.0.1:{port}"))
        .with_bucket_name("test")
        .with_region("test")
        .with_access_key_id("test")
        .with_secret_access_key("test")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(std::time::Duration::from_secs(2)),
        )
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()?;
    let before: std::collections::HashSet<Vec<u8>> =
        sqlx::query_scalar("SELECT id FROM ow_dedup_packs WHERE state='pending'")
            .fetch_all(&db)
            .await?
            .into_iter()
            .collect();
    let offline_result = commit_archive(
        &mut worker,
        &offline,
        &update_job,
        &updated,
        [9; 32],
        456,
        &mut spool,
        1024 * 1024,
        2,
        &IngestMetrics {
            s3_put_retries_disabled: true,
            ..IngestMetrics::new(
                std::time::Duration::from_secs(2),
                std::time::Duration::from_secs(1),
                open_workshop_storage::shared::dedup_response_layout::Settings::new(
                    4, 4096, 1048576, 1048576,
                )?,
            )?
        },
    )
    .await;
    assert!(offline_result.is_err());
    let (retry_pack, action): (Vec<u8>, String) = sqlx::query_as("SELECT a.pack_id,CAST(a.state AS CHAR) FROM ow_dedup_operation_packs a JOIN ow_dedup_operation_jobs j ON j.intent_id=a.intent_id WHERE j.job_id=?")
        .bind(&update_id).fetch_one(&db).await?;
    assert_eq!(
        action, "ready",
        "a refused TCP connection must leave the pack safe to retry"
    );
    let still_original: u64 =
        sqlx::query_scalar("SELECT source_bytes FROM ow_dedup_archives WHERE object_key=?")
            .bind(keys[0].as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        still_original, 123,
        "failed S3 write leaves old archive visible"
    );
    worker.defer(&update_id, "temporary S3 failure").await?;
    worker.shutdown().await?;
    let mut worker = queue.worker().await?;
    let update_job = worker.next().await?.expect("deferred replacement retried");
    assert_eq!(update_job.id, update_id);
    sqlx::query("UPDATE ow_dedup_chunks SET reference_count=0 WHERE digest=?")
        .bind(first_chunk.unwrap().0.to_vec())
        .execute(&db)
        .await?;
    assert!(commit_archive(
        &mut worker,
        &store,
        &update_job,
        &updated,
        [9; 32],
        456,
        &mut spool,
        1024 * 1024,
        2,
        &IngestMetrics::new(
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(1),
            open_workshop_storage::shared::dedup_response_layout::Settings::new(
                4, 4096, 1048576, 1048576
            )?
        )?
    )
    .await
    .is_err());
    worker
        .defer(&update_id, "test inconsistent references")
        .await?;
    let still_original: u64 =
        sqlx::query_scalar("SELECT source_bytes FROM ow_dedup_archives WHERE object_key=?")
            .bind(keys[0].as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        still_original, 123,
        "transaction failure keeps the old archive"
    );
    sqlx::query("UPDATE ow_dedup_chunks SET reference_count=2 WHERE digest=?")
        .bind(first_chunk.unwrap().0.to_vec())
        .execute(&db)
        .await?;
    let update_job = worker
        .next()
        .await?
        .expect("replacement retried after rollback");
    assert_eq!(update_job.id, update_id);
    commit_archive(
        &mut worker,
        &store,
        &update_job,
        &updated,
        [9; 32],
        456,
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
    let retry_state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_packs WHERE id=?")
            .bind(retry_pack)
            .fetch_one(&db)
            .await?;
    assert_eq!(
        retry_state, "committed",
        "retry must reuse the original pack intent"
    );
    drop(spool);
    let after: std::collections::HashSet<Vec<u8>> =
        sqlx::query_scalar("SELECT id FROM ow_dedup_packs WHERE state='pending'")
            .fetch_all(&db)
            .await?
            .into_iter()
            .collect();
    for id in after.difference(&before) {
        sqlx::query("DELETE FROM ow_dedup_packs WHERE id=? AND state='pending'")
            .bind(id)
            .execute(&db)
            .await?;
    }
    assert_eq!(queue.get(&update_id).await?.unwrap().status, "complete");
    let refs: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(first_chunk.unwrap().0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        refs, 2,
        "replacement preserves a chunk used by both archives"
    );
    let refs: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(added_id.0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(refs, 1, "replacement adds new chunks once");
    let source_bytes: u64 =
        sqlx::query_scalar("SELECT source_bytes FROM ow_dedup_archives WHERE object_key=?")
            .bind(keys[0].as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(source_bytes, 456);
    assert!(delete_archive_metadata(&mut worker, &keys[0]).await?);
    assert!(!delete_archive_metadata(&mut worker, &keys[0]).await?);
    let refs: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(first_chunk.unwrap().0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(refs, 1, "another archive still owns the shared chunk");
    assert!(delete_archive_metadata(&mut worker, &keys[1]).await?);
    let refs: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(first_chunk.unwrap().0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(refs, 0, "unreferenced data is retained for safe readers");
    // Cross the 300-row SQL batch boundary for both new and reused chunks.
    let namespace = uuid::Uuid::new_v4().to_string();
    let mut first_ids = Vec::new();
    for n in 1..=2u8 {
        let key = format!("test/{namespace}/batch-{n}");
        let id = queue
            .enqueue(&key, "batch.zip", &serde_json::json!({}))
            .await?;
        let job = worker.next().await?.unwrap();
        assert_eq!(job.id, id);
        let mut spool = Staging::create(&root, 1024 * 1024)?;
        let mut files = Vec::new();
        for i in 0..310 {
            let content = format!("{namespace}-unique-file-{i}");
            let file = prepare_file(
                format!("{i}.txt"),
                content.as_bytes(),
                params,
                1,
                &mut spool,
            )?;
            if n == 1 {
                first_ids.push(file.chunks[0].id);
            }
            files.push(ArchiveFile {
                content: file,
                unix_mode: 0o100644,
                zip_datetime: [2026, 11, 29, 0, 0, 0],
                source_metrics: None,
            });
        }
        let manifest = ArchiveManifest {
            version: 1,
            chunker: "fastcdc-2020".into(),
            parameters: [32768, 131072, 524288],
            compression: "zstd-independent-frames".into(),
            new_chunks_compression_level: Some(1),
            files,
            directories: vec![],
            directory_metadata: vec![],
            symlinks: vec![],
        };
        commit_archive(
            &mut worker,
            &store,
            &job,
            &manifest,
            [n + 2; 32],
            5000,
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
        let count: u64 =
            sqlx::query_scalar("SELECT new_chunks FROM ow_dedup_archives WHERE object_key=?")
                .bind(key.as_bytes())
                .fetch_one(&db)
                .await?;
        assert_eq!(count, if n == 1 { 310 } else { 0 });
    }
    for id in [first_ids[0], first_ids[299], first_ids[309]] {
        let refs: u64 =
            sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
                .bind(id.0.to_vec())
                .fetch_one(&db)
                .await?;
        assert_eq!(refs, 2);
    }
    let broken = first_ids[309];
    sqlx::query("UPDATE ow_dedup_chunks SET reference_count=0 WHERE digest=?")
        .bind(broken.0.to_vec())
        .execute(&db)
        .await?;
    assert!(
        delete_archive_metadata(&mut worker, &format!("test/{namespace}/batch-1"))
            .await
            .is_err()
    );
    let still_exists: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(format!("test/{namespace}/batch-1").as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        still_exists, 1,
        "inconsistent references do not delete the archive"
    );
    let refs: u64 =
        sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(first_ids[0].0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(refs, 2, "decrements across SQL batches roll back");
    sqlx::query("UPDATE ow_dedup_chunks SET reference_count=2 WHERE digest=?")
        .bind(broken.0.to_vec())
        .execute(&db)
        .await?;
    worker.shutdown().await?;
    std::fs::remove_dir(root)?;
    Ok(())
}
