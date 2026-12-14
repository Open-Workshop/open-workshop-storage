#![cfg(feature = "dedup-storage")]

use object_store::{
    aws::AmazonS3Builder, memory::InMemory, path::Path, ClientOptions, ObjectStoreExt,
};
use open_workshop_storage::loader::dedup::commit::{
    commit_archive, delete_archive_metadata, IngestMetrics,
};
use open_workshop_storage::loader::dedup::experimental::ArchiveManifest;
use open_workshop_storage::loader::dedup::queue::Queue;
use open_workshop_storage::loader::dedup::staging::Staging;
use open_workshop_storage::loader::dedup::whole::{
    clear_multipart, delete_file, interrupted_multiparts, mark_verified, publish_version,
    record_multipart, register_version,
};
use sqlx::Row;

#[tokio::test]
async fn whole_file_versions_publish_atomically_and_retire_safely() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")
        .unwrap_or_else(|_| "ow_dedup_integration_test".into());
    assert!(
        database.ends_with("_test"),
        "tests require an isolated database"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let key = format!("whole-test/{}", uuid::Uuid::new_v4());
    let attrs = serde_json::json!({"kind":"image"});
    let first_request = uuid::Uuid::new_v4();
    let first_job_id = queue
        .enqueue_file("put_file", &key, "source.webp", &attrs, first_request)
        .await?;
    assert_eq!(
        queue
            .enqueue_file("put_file", &key, "source.webp", &attrs, first_request)
            .await?,
        first_job_id
    );
    assert!(queue
        .enqueue_file("replace_file", &key, "source.webp", &attrs, first_request)
        .await
        .is_err());
    let mut worker = queue.worker().await?;
    let first = worker.next().await?.expect("queued file job");
    assert_eq!(first.id, first_job_id);
    let old_id = uuid::Uuid::new_v4();
    register_version(&mut worker, &first, old_id, 42, [1; 32], Some("image/webp")).await?;
    assert!(
        publish_version(&mut worker, &first, old_id).await.is_err(),
        "unverified data is not published"
    );
    assert_eq!(queue.get(&first.id).await?.unwrap().status, "running");
    assert!(queue.result(&first.id).await?.is_none());
    record_multipart(&mut worker, &first, old_id, "upload-id-1").await?;
    record_multipart(&mut worker, &first, old_id, "upload-id-1").await?;
    assert!(
        record_multipart(&mut worker, &first, old_id, "different-id")
            .await
            .is_err()
    );
    assert!(
        interrupted_multiparts(&mut worker, 10).await?.is_empty(),
        "a running upload is never selected for recovery"
    );
    worker.defer(&first.id, "simulated interruption").await?;
    let interrupted = interrupted_multiparts(&mut worker, 10).await?;
    assert_eq!(interrupted.len(), 1);
    assert_eq!(interrupted[0].version_id, old_id);
    assert_eq!(interrupted[0].s3_key, format!("objects/{old_id}"));
    assert_eq!(interrupted[0].upload_id, "upload-id-1");
    let first = worker.next().await?.expect("retry whole-file job");
    mark_verified(&mut worker, &first, old_id).await?;
    mark_verified(&mut worker, &first, old_id).await?;
    assert!(
        publish_version(&mut worker, &first, old_id).await.is_err(),
        "pending multipart prevents publish"
    );
    assert!(!clear_multipart(&mut worker, old_id, "different-id").await?);
    assert!(clear_multipart(&mut worker, old_id, "upload-id-1").await?);
    let mut stale = first.clone();
    stale.attempts = first.attempts.saturating_sub(1);
    assert!(
        publish_version(&mut worker, &stale, old_id).await.is_err(),
        "a superseded resource attempt must not publish"
    );
    let mut forged = first.clone();
    forged.object_key.push_str("-other");
    assert!(publish_version(&mut worker, &forged, old_id).await.is_err());
    let forged_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
            .bind(forged.object_key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(forged_count, 0, "job mismatch rolls back the file mapping");
    publish_version(&mut worker, &first, old_id).await?;
    assert_eq!(queue.get(&first.id).await?.unwrap().status, "complete");
    let first_result = queue.result(&first.id).await?.unwrap();
    assert_eq!(first_result["object_version"], old_id.to_string());
    assert_eq!(first_result["size_bytes"], 42);
    let row = sqlx::query("SELECT f.version_id,CAST(v.state AS CHAR) AS state,v.size_bytes FROM ow_dedup_files f JOIN ow_dedup_file_versions v ON v.id=f.version_id WHERE f.object_key=?")
        .bind(key.as_bytes()).fetch_one(&db).await?;
    assert_eq!(row.try_get::<Vec<u8>, _>("version_id")?, old_id.as_bytes());
    assert_eq!(row.try_get::<String, _>("state")?, "live");
    assert_eq!(row.try_get::<u64, _>("size_bytes")?, 42);
    assert!(
        delete_archive_metadata(&mut worker, &key).await.is_err(),
        "archive delete must not silently succeed on a whole-file key"
    );

    let collision_id = queue
        .enqueue(&key, "archive.zip", &serde_json::json!({}))
        .await?;
    let collision = worker.next().await?.unwrap();
    assert_eq!(collision.id, collision_id);
    let root = std::env::temp_dir().join(format!("ow-whole-namespace-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let mut spool = Staging::create(&root, 1024 * 1024)?;
    let empty_archive = ArchiveManifest {
        version: 1,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let result = commit_archive(
        &mut worker,
        &object_store::memory::InMemory::new(),
        &collision,
        &empty_archive,
        [3; 32],
        0,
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
        "an archive cannot overwrite a whole-file key"
    );
    worker
        .finish(&collision.id, Some("namespace conflict"))
        .await?;
    drop(spool);
    std::fs::remove_dir(root)?;

    let replacement_id = queue
        .enqueue_file(
            "replace_file",
            &key,
            "next.webp",
            &attrs,
            uuid::Uuid::new_v4(),
        )
        .await?;
    let replacement = worker.next().await?.unwrap();
    assert_eq!(replacement.id, replacement_id);
    let new_id = uuid::Uuid::new_v4();
    register_version(
        &mut worker,
        &replacement,
        new_id,
        80,
        [2; 32],
        Some("image/webp"),
    )
    .await?;
    assert!(publish_version(&mut worker, &replacement, new_id)
        .await
        .is_err());
    let current: Vec<u8> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        current,
        old_id.as_bytes(),
        "old version stays visible while upload is unverified"
    );
    let delete_request = uuid::Uuid::new_v4();
    let stale_delete_id = queue
        .enqueue_guarded_file_delete(&key, delete_request)
        .await?;
    assert_eq!(
        queue.get(&stale_delete_id).await?.unwrap().attributes["expected_version"],
        old_id.to_string()
    );
    mark_verified(&mut worker, &replacement, new_id).await?;
    publish_version(&mut worker, &replacement, new_id).await?;
    assert_eq!(
        queue
            .enqueue_guarded_file_delete(&key, delete_request)
            .await?,
        stale_delete_id
    );
    assert!(queue
        .enqueue_guarded_file_delete(&format!("{key}-other"), delete_request)
        .await
        .is_err());
    assert_eq!(
        queue.get(&stale_delete_id).await?.unwrap().attributes["expected_version"],
        old_id.to_string()
    );
    assert_eq!(
        queue.result(&replacement.id).await?.unwrap()["size_bytes"],
        80
    );
    let current: Vec<u8> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(current, new_id.as_bytes());
    let state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_file_versions WHERE id=?")
            .bind(old_id.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(
        state, "retired",
        "prior object is retained for existing readers"
    );

    let stale_delete = worker.next().await?.unwrap();
    assert_eq!(stale_delete.id, stale_delete_id);
    let unchanged_store = InMemory::new();
    let replacement_object = Path::from(format!("objects/{new_id}"));
    unchanged_store
        .put(
            &replacement_object,
            bytes::Bytes::from_static(b"replacement").into(),
        )
        .await?;
    assert!(
        delete_file(&mut worker, &stale_delete, &unchanged_store)
            .await
            .is_err(),
        "an old delete must not remove a replacement"
    );
    assert!(unchanged_store.get(&replacement_object).await.is_ok());
    let current: Vec<u8> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(current, new_id.as_bytes());
    worker
        .finish(&stale_delete.id, Some("version changed"))
        .await?;

    let delete_id = queue
        .enqueue_guarded_file_delete(&key, uuid::Uuid::new_v4())
        .await?;
    assert_eq!(
        queue.get(&delete_id).await?.unwrap().attributes["expected_version"],
        new_id.to_string()
    );
    let delete = worker.next().await?.unwrap();
    assert_eq!(delete.id, delete_id);
    let unavailable = AmazonS3Builder::new()
        .with_endpoint("http://127.0.0.1:1")
        .with_bucket_name("test")
        .with_region("test")
        .with_access_key_id("test")
        .with_secret_access_key("test")
        .with_allow_http(true)
        .with_client_options(ClientOptions::new().with_timeout(std::time::Duration::from_secs(1)))
        .build()?;
    assert!(delete_file(&mut worker, &delete, &unavailable)
        .await
        .is_err());
    let pending: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM ow_dedup_file_delete_intents WHERE job_id=? AND completed_at IS NULL),(SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?)")
        .bind(&delete.id).bind(key.as_bytes()).fetch_one(&db).await?;
    assert_eq!(
        pending,
        (1, 1),
        "failure must retain intent and the logical file"
    );
    assert_eq!(queue.get(&delete.id).await?.unwrap().status, "running");
    let store = InMemory::new();
    let object = Path::from(format!("objects/{new_id}"));
    store
        .put(&object, bytes::Bytes::from_static(b"avatar").into())
        .await?;
    let trigger = format!("ow_test_delete_{}", uuid::Uuid::new_v4().simple());
    let create_trigger = format!("CREATE TRIGGER {trigger} BEFORE UPDATE ON ow_dedup_file_versions FOR EACH ROW BEGIN IF OLD.id=UNHEX('{}') AND NEW.state='retired' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='simulated database failure'; END IF; END", new_id.simple());
    sqlx::raw_sql(&create_trigger).execute(&db).await?;
    let result = delete_file(&mut worker, &delete, &store).await;
    sqlx::raw_sql(&format!("DROP TRIGGER {trigger}"))
        .execute(&db)
        .await?;
    assert!(
        result.is_err(),
        "database failure must not complete deletion"
    );
    assert!(
        store.get(&object).await.is_err(),
        "S3 delete happened before database failure"
    );
    let pending: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM ow_dedup_file_delete_intents WHERE job_id=? AND completed_at IS NULL),(SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?)")
        .bind(&delete.id).bind(key.as_bytes()).fetch_one(&db).await?;
    assert_eq!(pending, (1, 1));
    assert!(delete_file(&mut worker, &delete, &store).await?);
    assert!(store.get(&object).await.is_err());
    let completed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_file_delete_intents WHERE job_id=? AND completed_at IS NOT NULL")
        .bind(&delete.id).fetch_one(&db).await?;
    assert_eq!(completed, 1);
    assert_eq!(queue.get(&delete.id).await?.unwrap().status, "complete");
    assert_eq!(queue.result(&delete.id).await?.unwrap()["removed"], true);
    assert_eq!(queue.result(&first.id).await?.unwrap(), first_result);
    let remaining: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(remaining, 0);
    let retired: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ow_dedup_file_versions WHERE id IN (?,?) AND state='retired'",
    )
    .bind(old_id.as_bytes().to_vec())
    .bind(new_id.as_bytes().to_vec())
    .fetch_one(&db)
    .await?;
    assert_eq!(retired, 2);
    let repeated_id = queue
        .enqueue_file(
            "delete_file",
            &key,
            "",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let repeated = worker.next().await?.unwrap();
    assert_eq!(repeated.id, repeated_id);
    assert!(
        !delete_file(
            &mut worker,
            &repeated,
            &object_store::memory::InMemory::new()
        )
        .await?
    );
    assert_eq!(queue.result(&repeated.id).await?.unwrap()["removed"], false);
    assert_eq!(queue.get(&repeated.id).await?.unwrap().status, "complete");
    let archive_key = format!("whole-test/archive-{}", uuid::Uuid::new_v4());
    let archive_job_id = queue
        .enqueue(&archive_key, "empty.zip", &serde_json::json!({}))
        .await?;
    let archive_job = worker.next().await?.unwrap();
    assert_eq!(archive_job.id, archive_job_id);
    let root = std::env::temp_dir().join(format!("ow-whole-reverse-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let mut spool = Staging::create(&root, 1024 * 1024)?;
    commit_archive(
        &mut worker,
        &object_store::memory::InMemory::new(),
        &archive_job,
        &empty_archive,
        [4; 32],
        0,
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
    drop(spool);
    std::fs::remove_dir(root)?;
    let wrong_delete_id = queue
        .enqueue_file(
            "delete_file",
            &archive_key,
            "",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let wrong_delete = worker.next().await?.unwrap();
    assert_eq!(wrong_delete.id, wrong_delete_id);
    assert!(
        delete_file(
            &mut worker,
            &wrong_delete,
            &object_store::memory::InMemory::new()
        )
        .await
        .is_err(),
        "whole-file delete must not silently succeed on an archive key"
    );
    worker
        .finish(&wrong_delete.id, Some("namespace conflict"))
        .await?;
    let rejected_id = queue
        .enqueue_file(
            "put_file",
            &archive_key,
            "source.webp",
            &attrs,
            uuid::Uuid::new_v4(),
        )
        .await?;
    let rejected = worker.next().await?.unwrap();
    assert_eq!(rejected.id, rejected_id);
    let rejected_version = uuid::Uuid::new_v4();
    register_version(
        &mut worker,
        &rejected,
        rejected_version,
        42,
        [5; 32],
        Some("image/webp"),
    )
    .await?;
    mark_verified(&mut worker, &rejected, rejected_version).await?;
    assert!(
        publish_version(&mut worker, &rejected, rejected_version)
            .await
            .is_err(),
        "whole file cannot replace an archive key"
    );
    worker
        .finish(&rejected.id, Some("namespace conflict"))
        .await?;
    assert!(delete_archive_metadata(&mut worker, &archive_key).await?);
    worker.shutdown().await?;
    // Test versions contain metadata only: no S3 calls have been made.
    sqlx::query("DELETE FROM ow_dedup_file_versions WHERE id IN (?,?,?)")
        .bind(old_id.as_bytes().to_vec())
        .bind(new_id.as_bytes().to_vec())
        .bind(rejected_version.as_bytes().to_vec())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE object_key=?")
        .bind(archive_key.as_bytes())
        .execute(&db)
        .await?;
    Ok(())
}
