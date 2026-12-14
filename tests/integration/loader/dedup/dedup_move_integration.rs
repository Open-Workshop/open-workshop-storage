#![cfg(feature = "dedup-storage")]

use object_store::memory::InMemory;
use open_workshop_storage::loader::dedup::commit::{
    commit_archive, commit_archive_move, commit_delete, IngestMetrics,
};
use open_workshop_storage::loader::dedup::experimental::{
    prepare_file, ArchiveFile, ArchiveManifest, ChunkParams,
};
use open_workshop_storage::loader::dedup::queue::{operation_locks, Queue, Worker};
use open_workshop_storage::loader::dedup::staging::Staging;
use std::path::Path;

async fn put_archive(
    queue: &Queue,
    worker: &mut Worker,
    store: &InMemory,
    root: &Path,
    key: &str,
    data: &[u8],
) -> anyhow::Result<ArchiveManifest> {
    let mut spool = Staging::create(root, 1024 * 1024)?;
    let content = prepare_file(
        "mod.txt".into(),
        data,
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
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let id = queue
        .enqueue(key, "source", &serde_json::json!({"game": 7}))
        .await?;
    let job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("job missing"))?;
    anyhow::ensure!(job.id == id, "unexpected job");
    commit_archive(
        worker,
        store,
        &job,
        &manifest,
        [3; 32],
        data.len() as u64,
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
    Ok(manifest)
}

#[tokio::test]
async fn move_replaces_atomically_and_preserves_shared_chunks() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-move-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let mut worker = queue.worker().await?;
    let store = InMemory::new();
    let prepared = format!("prepared/archive/{}", uuid::Uuid::new_v4());
    let destination = format!("archive/mods/{}/main.zip", uuid::Uuid::new_v4().as_u128());
    let content = format!("shared mod data {}", uuid::Uuid::new_v4());
    let manifest = put_archive(
        &queue,
        &mut worker,
        &store,
        &root,
        &prepared,
        content.as_bytes(),
    )
    .await?;
    let batch_id = uuid::Uuid::new_v4().as_bytes().to_vec();
    sqlx::query("INSERT INTO ow_dedup_batches(id,archives,packs,new_chunks,new_stored_bytes,s3_put_ms,s3_verify_ms) VALUES (?,1,0,0,0,0,0)")
        .bind(&batch_id).execute(&db).await?;
    sqlx::query("INSERT INTO ow_dedup_batch_items(object_key,batch_id,batch_reused_chunks,batch_reused_plain_bytes) VALUES (?,?,0,0)")
        .bind(prepared.as_bytes()).bind(&batch_id).execute(&db).await?;
    put_archive(
        &queue,
        &mut worker,
        &store,
        &root,
        &destination,
        content.as_bytes(),
    )
    .await?;
    let digest = manifest.files[0].content.chunks[0].id.0.to_vec();
    let count = |digest: Vec<u8>| async {
        sqlx::query_scalar::<_, u64>("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
            .bind(digest)
            .fetch_one(&db)
            .await
    };
    assert_eq!(count(digest.clone()).await?, 2);

    let rejected = uuid::Uuid::new_v4();
    queue
        .enqueue_archive_move(&prepared, &destination, false, rejected)
        .await?;
    let job = worker.next().await?.unwrap();
    assert!(commit_archive_move(&mut worker, &job).await.is_err());
    worker.finish(&job.id, Some("destination exists")).await?;
    assert_eq!(
        count(digest.clone()).await?,
        2,
        "failed move must roll back references"
    );
    let objects: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key IN (?,?)")
            .bind(prepared.as_bytes())
            .bind(destination.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(objects, 2);

    let request_id = uuid::Uuid::new_v4();
    queue
        .enqueue_archive_move(&prepared, &destination, true, request_id)
        .await?;
    let job = worker.next().await?.unwrap();
    let pack_id: Vec<u8> = sqlx::query_scalar("SELECT pack_id FROM ow_dedup_chunks WHERE digest=?")
        .bind(&digest)
        .fetch_one(&db)
        .await?;
    let pack = uuid::Uuid::from_slice(&pack_id)?;
    let competing = uuid::Uuid::new_v4();
    assert!(
        operation_locks::try_reserve(
            &db,
            competing,
            &[operation_locks::Resource::Pack(*pack.as_bytes())]
        )
        .await?
    );
    assert!(
        commit_archive_move(&mut worker, &job).await.is_err(),
        "move must wait for an operation using the same pack"
    );
    assert_eq!(count(digest.clone()).await?, 2);
    operation_locks::cancel(&db, competing).await?;
    // Fail after the source and destination mappings have been modified inside
    // the transaction, before commit, to exercise rollback of every change.
    let delete_request = uuid::Uuid::new_v4();
    let guarded_delete = queue
        .enqueue_guarded_archive_delete(&destination, delete_request)
        .await?;
    let old_generation =
        queue.get(&guarded_delete).await?.unwrap().attributes["expected_generation"].clone();
    assert!(old_generation.is_string());
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,JSON_OBJECT())")
        .bind(&job.id)
        .execute(&db)
        .await?;
    assert!(commit_archive_move(&mut worker, &job).await.is_err());
    assert_eq!(count(digest.clone()).await?, 2);
    let intact: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key IN (?,?)")
            .bind(prepared.as_bytes())
            .bind(destination.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(intact, 2);
    sqlx::query("DELETE FROM ow_dedup_job_results WHERE job_id=?")
        .bind(&job.id)
        .execute(&db)
        .await?;
    commit_archive_move(&mut worker, &job).await?;
    assert_eq!(
        queue
            .enqueue_guarded_archive_delete(&destination, delete_request)
            .await?,
        guarded_delete
    );
    assert_eq!(
        queue.get(&guarded_delete).await?.unwrap().attributes["expected_generation"],
        old_generation
    );
    let stale = worker.next().await?.unwrap();
    assert_eq!(stale.id, guarded_delete);
    assert!(
        commit_delete(&mut worker, &stale).await.is_err(),
        "queued delete must not remove a replacement"
    );
    worker.finish(&stale.id, Some("generation changed")).await?;
    assert_eq!(count(digest.clone()).await?, 1);
    let source_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(prepared.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(source_count, 0);
    let result = queue.result(&request_id.to_string()).await?.unwrap();
    assert_eq!(result["source_object_key"], prepared);
    assert_eq!(result["object_key"], destination);
    assert_eq!(result["logical_bytes"], content.len());
    assert_eq!(result["replaced"], true);
    assert_eq!(
        queue
            .enqueue_archive_move(&prepared, &destination, true, request_id)
            .await?,
        request_id.to_string()
    );
    assert!(queue
        .enqueue_archive_move(&prepared, &destination, false, request_id)
        .await
        .is_err());
    let metric_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_ingest_metrics WHERE object_key=?")
            .bind(destination.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(metric_count, 1);
    let moved_batch: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ow_dedup_batch_items WHERE object_key=? AND batch_id=?",
    )
    .bind(destination.as_bytes())
    .bind(&batch_id)
    .fetch_one(&db)
    .await?;
    assert_eq!(moved_batch, 1);
    let prepared_new = format!("prepared/archive/{}", uuid::Uuid::new_v4());
    let destination_new = format!("archive/mods/{}/main.zip", uuid::Uuid::new_v4().as_u128());
    put_archive(
        &queue,
        &mut worker,
        &store,
        &root,
        &prepared_new,
        content.as_bytes(),
    )
    .await?;
    let new_id = uuid::Uuid::new_v4();
    queue
        .enqueue_archive_move(&prepared_new, &destination_new, false, new_id)
        .await?;
    let job = worker.next().await?.unwrap();
    let absent_guard = queue
        .enqueue_guarded_archive_delete(&destination_new, uuid::Uuid::new_v4())
        .await?;
    assert!(queue.get(&absent_guard).await?.unwrap().attributes["expected_generation"].is_null());
    commit_archive_move(&mut worker, &job).await?;
    let stale = worker.next().await?.unwrap();
    assert_eq!(stale.id, absent_guard);
    assert!(
        commit_delete(&mut worker, &stale).await.is_err(),
        "delete of an absent key must not remove a later creation"
    );
    worker
        .finish(&stale.id, Some("archive created after request"))
        .await?;
    assert_eq!(
        queue.result(&new_id.to_string()).await?.unwrap()["replaced"],
        false
    );
    assert_eq!(count(digest.clone()).await?, 2);
    assert!(queue
        .enqueue_archive_move(
            "archive/mods/1/main.zip",
            &destination_new,
            true,
            uuid::Uuid::new_v4()
        )
        .await
        .is_err());
    let missing = format!("prepared/archive/{}", uuid::Uuid::new_v4());
    queue
        .enqueue_archive_move(&missing, &destination_new, true, uuid::Uuid::new_v4())
        .await?;
    let job = worker.next().await?.unwrap();
    assert!(commit_archive_move(&mut worker, &job).await.is_err());
    worker.finish(&job.id, Some("source missing")).await?;
    assert_eq!(
        count(digest.clone()).await?,
        2,
        "missing source cannot remove the target"
    );
    open_workshop_storage::loader::dedup::commit::delete_archive_metadata(
        &mut worker,
        &destination_new,
    )
    .await?;
    open_workshop_storage::loader::dedup::commit::delete_archive_metadata(
        &mut worker,
        &destination,
    )
    .await?;
    sqlx::query("DELETE FROM ow_dedup_batches WHERE id=?")
        .bind(&batch_id)
        .execute(&db)
        .await?;
    worker.shutdown().await?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn move_waits_for_replaced_pack_but_not_an_unrelated_pack() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-move-packs-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let mut worker = queue.worker().await?;
    let store = InMemory::new();
    let source = format!("prepared/archive/{}", uuid::Uuid::new_v4());
    let destination = format!("archive/mods/{}/main.zip", uuid::Uuid::new_v4().as_u128());
    let other = format!("archive/mods/{}/main.zip", uuid::Uuid::new_v4().as_u128());
    let nonce = uuid::Uuid::new_v4();
    put_archive(
        &queue,
        &mut worker,
        &store,
        &root,
        &source,
        format!("source-{nonce}").as_bytes(),
    )
    .await?;
    let old = put_archive(
        &queue,
        &mut worker,
        &store,
        &root,
        &destination,
        format!("old-{nonce}").as_bytes(),
    )
    .await?;
    let unrelated = put_archive(
        &queue,
        &mut worker,
        &store,
        &root,
        &other,
        format!("unrelated-{nonce}").as_bytes(),
    )
    .await?;
    let old_pack: Vec<u8> =
        sqlx::query_scalar("SELECT pack_id FROM ow_dedup_chunks WHERE digest=?")
            .bind(old.files[0].content.chunks[0].id.0.to_vec())
            .fetch_one(&db)
            .await?;
    let other_pack: Vec<u8> =
        sqlx::query_scalar("SELECT pack_id FROM ow_dedup_chunks WHERE digest=?")
            .bind(unrelated.files[0].content.chunks[0].id.0.to_vec())
            .fetch_one(&db)
            .await?;
    assert_ne!(old_pack, other_pack);
    let request = uuid::Uuid::new_v4();
    queue
        .enqueue_archive_move(&source, &destination, true, request)
        .await?;
    let job = worker.next().await?.unwrap();
    let active = open_workshop_storage::shared::manifest_readers::acquire(
        &db,
        &destination,
        std::time::Duration::from_secs(30),
        64 * 1024 * 1024,
    )
    .await?;
    let open_workshop_storage::shared::manifest_readers::Acquisition::Active(active) = active
    else {
        anyhow::bail!("destination reader was not admitted")
    };
    let mut stale_move = job.clone();
    stale_move.attempts = job.attempts.saturating_sub(1);
    assert!(
        commit_archive_move(&mut worker, &stale_move).await.is_err(),
        "a superseded move must not run"
    );
    let conflict = uuid::Uuid::new_v4();
    let old_pack = uuid::Uuid::from_slice(&old_pack)?;
    assert!(
        operation_locks::try_reserve(
            &db,
            conflict,
            &[operation_locks::Resource::Pack(*old_pack.as_bytes())]
        )
        .await?
    );
    assert!(
        commit_archive_move(&mut worker, &job).await.is_err(),
        "replacement must wait for the old destination pack"
    );
    operation_locks::cancel(&db, conflict).await?;
    assert!(matches!(
        open_workshop_storage::shared::manifest_readers::acquire(
            &db,
            &destination,
            std::time::Duration::from_secs(30),
            64 * 1024 * 1024,
        )
        .await?,
        open_workshop_storage::shared::manifest_readers::Acquisition::Retiring
    ));
    assert!(
        commit_archive_move(&mut worker, &job).await.is_err(),
        "replacement must wait for active destination readers"
    );
    open_workshop_storage::shared::manifest_readers::release(&db, active.lease).await?;
    let other_intent = uuid::Uuid::new_v4();
    let other_pack = uuid::Uuid::from_slice(&other_pack)?;
    assert!(
        operation_locks::try_reserve(
            &db,
            other_intent,
            &[operation_locks::Resource::Pack(*other_pack.as_bytes())]
        )
        .await?
    );
    commit_archive_move(&mut worker, &job).await?;
    operation_locks::cancel(&db, other_intent).await?;
    assert_eq!(
        queue.get(&request.to_string()).await?.unwrap().status,
        "complete"
    );
    let delete_id = queue
        .enqueue_delete(&destination, uuid::Uuid::new_v4())
        .await?;
    let delete = worker.next().await?.unwrap();
    assert_eq!(delete.id, delete_id);
    let mut stale_delete = delete.clone();
    stale_delete.attempts = delete.attempts.saturating_sub(1);
    assert!(
        commit_delete(&mut worker, &stale_delete).await.is_err(),
        "a superseded delete must not run"
    );
    let remains: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
            .bind(destination.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(remains, 1);
    assert!(commit_delete(&mut worker, &delete).await?);
    open_workshop_storage::loader::dedup::commit::delete_archive_metadata(&mut worker, &other)
        .await?;
    worker.shutdown().await?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}
