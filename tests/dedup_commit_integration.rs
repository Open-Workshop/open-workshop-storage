#![cfg(feature = "dedup-storage")]

use object_store::memory::InMemory;
use open_workshop_storage::dedup_commit::commit_archive;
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
    let queue = Queue::open(&url, "ow_dedup_integration_test").await?;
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
    for n in 1..=2u8 {
        let key = format!("test/{}/{}", uuid::Uuid::new_v4(), n);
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
        let manifest = ArchiveManifest {
            version: 1,
            chunker: "fastcdc-2020".into(),
            parameters: [32768, 131072, 524288],
            compression: "zstd-independent-frames".into(),
            new_chunks_compression_level: Some(1),
            files: vec![ArchiveFile {
                content: file,
                unix_mode: 0o100644,
                zip_datetime: [2026, 11, 29, 0, 0, 0],
            }],
            directories: vec![],
            directory_metadata: vec![],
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
    worker.shutdown().await?;
    std::fs::remove_dir(root)?;
    Ok(())
}
