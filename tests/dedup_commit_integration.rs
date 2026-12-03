#![cfg(feature = "dedup-storage")]

use object_store::memory::InMemory;
use open_workshop_storage::dedup_commit::{commit_archive, delete_archive_metadata, IngestMetrics};
use open_workshop_storage::dedup_experimental::{
    prepare_file, ArchiveFile, ArchiveManifest, ChunkParams,
};
use open_workshop_storage::dedup_queue::Queue;
use open_workshop_storage::dedup_staging::Staging;
use sqlx::Row;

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
            &IngestMetrics {
                hash_ms: 17,
                prepare_ms: 23,
                source_read_bytes: 1234,
                source_read_calls: 4,
                source_seek_calls: 2,
                ..IngestMetrics::default()
            },
        )
        .await?;
        assert_eq!(queue.get(&id).await?.unwrap().status, "complete");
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
            &IngestMetrics::default(),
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
