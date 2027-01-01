#![cfg(feature = "dedup-storage")]

use open_workshop_storage::loader::dedup::commit::commit_delete;
use open_workshop_storage::loader::dedup::queue::Queue;

#[tokio::test]
async fn uncertain_pack_delays_only_related_queue_work() -> anyhow::Result<()> {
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
    let token = uuid::Uuid::new_v4();
    let key = format!("test/{token}/shared");
    let first = queue
        .enqueue(&key, "one.zip", &serde_json::json!({}))
        .await?;
    let same = queue
        .enqueue(&key, "two.zip", &serde_json::json!({}))
        .await?;
    let other = queue
        .enqueue(
            &format!("test/{token}/other"),
            "three.zip",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    assert_eq!(worker.next().await?.unwrap().id, first);
    worker.defer_for(&first, "S3 outcome unknown", 3600).await?;
    assert_eq!(
        worker.next().await?.unwrap().id,
        other,
        "an unrelated archive can proceed"
    );
    worker.finish(&other, None).await?;
    assert!(
        worker.next().await?.is_none(),
        "a later job for the same key remains blocked"
    );
    sqlx::query("UPDATE ow_dedup_retry_schedule SET retry_at=CURRENT_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE job_id=?")
        .bind(&first).execute(&db).await?;
    assert_eq!(worker.next().await?.unwrap().id, first);
    worker.finish(&first, None).await?;
    assert_eq!(worker.next().await?.unwrap().id, same);
    worker.finish(&same, None).await?;
    worker.shutdown().await?;
    Ok(())
}

// Explicit opt-in: the database must be isolated and dedicated to tests.
#[tokio::test]
async fn queue_is_durable_and_only_one_worker_can_claim() -> anyhow::Result<()> {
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
    let pool = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE, updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE object_key LIKE 'test/%'")
        .execute(&pool)
        .await?;
    let token = uuid::Uuid::new_v4().to_string();
    let request_id = uuid::Uuid::new_v4();
    let duplicate = queue
        .enqueue_with_id(
            &format!("test/{token}-idempotent"),
            "sample.zip",
            &serde_json::json!({}),
            request_id,
        )
        .await?;
    assert_eq!(
        duplicate,
        queue
            .enqueue_with_id(
                &format!("test/{token}-idempotent"),
                "sample.zip",
                &serde_json::json!({}),
                request_id
            )
            .await?
    );
    assert!(queue
        .enqueue_with_id(
            "different",
            "sample.zip",
            &serde_json::json!({}),
            request_id
        )
        .await
        .is_err());
    // Consume the idempotence test job before checking the next request.
    let mut first = queue.worker().await?;
    assert_eq!(first.next().await?.unwrap().id, duplicate);
    first.finish(&duplicate, None).await?;
    first.shutdown().await?;
    let id = queue
        .enqueue(
            &format!("test/{token}"),
            "sample.zip",
            &serde_json::json!({"game": 2}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    assert!(queue.worker().await.is_err());
    sqlx::query("UPDATE ow_dedup_control SET disk_paused=TRUE WHERE id=1")
        .execute(&pool)
        .await?;
    assert!(worker.next().await?.is_none());
    sqlx::query("UPDATE ow_dedup_control SET disk_paused=FALSE WHERE id=1")
        .execute(&pool)
        .await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP()-INTERVAL 2 MINUTE WHERE id=1",
    )
    .execute(&pool)
    .await?;
    assert!(worker.next().await?.is_none());
    sqlx::query("UPDATE ow_dedup_control SET updated_at=CURRENT_TIMESTAMP() WHERE id=1")
        .execute(&pool)
        .await?;
    let job = worker.next().await?.expect("enqueued job");
    assert_eq!(job.id, id);
    assert_eq!(job.status, "running");
    assert_eq!(job.attributes["game"], 2);
    worker.defer(&id, "S3 timeout: временный сбой").await?;
    assert_eq!(
        queue.get(&id).await?.unwrap().error.as_deref(),
        Some("S3 timeout: временный сбой")
    );
    let retried = worker.next().await?.expect("deferred job retried");
    assert_eq!(retried.id, id);
    assert_eq!(retried.attempts, 2);
    worker.finish(&id, None).await?;
    worker.shutdown().await?;
    let completed = queue.get(&id).await?.unwrap();
    assert_eq!(completed.status, "complete");
    assert_eq!(completed.attempts, 2);
    let attempts: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(status AS CHAR) FROM ow_dedup_job_attempts WHERE job_id=? ORDER BY attempt",
    )
    .bind(&id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(attempts, ["deferred", "complete"]);

    let id2 = queue
        .enqueue(
            &format!("test/{token}-interrupted"),
            "sample.zip",
            &serde_json::json!({}),
        )
        .await?;
    let mut interrupted = queue.worker().await?;
    assert_eq!(interrupted.next().await?.unwrap().id, id2);
    drop(interrupted);
    // close_on_drop closes the connection asynchronously, releasing its lock.
    let mut recovered = None;
    for _ in 0..50 {
        match queue.worker().await {
            Ok(w) => {
                recovered = Some(w);
                break;
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
        }
    }
    let mut worker = recovered.expect("worker lock released on drop");
    let job = worker.next().await?.expect("interrupted job recovered");
    assert_eq!(job.id, id2);
    assert_eq!(job.attempts, 2);
    worker.finish(&id2, Some("test failure")).await?;
    worker.shutdown().await?;
    let failed = queue.get(&id2).await?.unwrap();
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.error.as_deref(), Some("test failure"));
    let queued = queue.retry_failed(&id2).await?.unwrap();
    assert_eq!(queued.status, "queued");
    assert_eq!(queued.attempts, 2);
    assert!(queued.error.is_none());
    assert_eq!(queue.retry_failed(&id2).await?.unwrap().status, "queued");
    let mut worker = queue.worker().await?;
    let retried = worker.next().await?.unwrap();
    assert_eq!(retried.id, id2);
    assert_eq!(retried.attempts, 3);
    worker.finish(&id2, None).await?;
    worker.shutdown().await?;
    assert_eq!(queue.retry_failed(&id2).await?.unwrap().status, "complete");
    let attempts: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(status AS CHAR) FROM ow_dedup_job_attempts WHERE job_id=? ORDER BY attempt",
    )
    .bind(&id2)
    .fetch_all(&pool)
    .await?;
    assert_eq!(attempts, ["interrupted", "failed", "complete"]);
    assert!(queue.retry_failed("missing").await?.is_none());

    let archive_id = uuid::Uuid::new_v4();
    let archive_key = format!("test/{token}-immutable");
    let attrs = serde_json::json!({"game": 3});
    let id = queue
        .enqueue_with_id(&archive_key, "updated.zip", &attrs, archive_id)
        .await?;
    assert_eq!(
        queue
            .enqueue_with_id(&archive_key, "updated.zip", &attrs, archive_id)
            .await?,
        id
    );
    assert!(queue
        .enqueue_with_id(&archive_key, "another.zip", &attrs, archive_id)
        .await
        .is_err());
    assert!(queue
        .enqueue_delete(&archive_key, archive_id)
        .await
        .is_err());
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, id);
    assert_eq!(job.operation, "ingest");
    worker.finish(&id, Some("queue test only")).await?;
    worker.shutdown().await?;

    let delete_id = uuid::Uuid::new_v4();
    let delete_key = format!("test/{token}-delete");
    let id = queue.enqueue_delete(&delete_key, delete_id).await?;
    assert_eq!(queue.enqueue_delete(&delete_key, delete_id).await?, id);
    assert!(queue
        .enqueue_delete("test/different", delete_id)
        .await
        .is_err());
    assert!(queue
        .enqueue_with_id(&delete_key, "input.zip", &serde_json::json!({}), delete_id)
        .await
        .is_err());
    assert_eq!(queue.get(&id).await?.unwrap().operation, "delete");
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, id);
    assert!(
        !commit_delete(&mut worker, &job).await?,
        "absent objects delete idempotently"
    );
    assert_eq!(queue.get(&id).await?.unwrap().status, "complete");
    assert_eq!(queue.result(&id).await?.unwrap()["removed"], false);
    assert_eq!(queue.enqueue_delete(&delete_key, delete_id).await?, id);
    worker.shutdown().await?;

    // Repeated recoverable S3 errors are not repeated process crashes.
    let id3 = queue
        .enqueue(
            &format!("test/{token}-deferred-before-crash"),
            "sample.zip",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    for _ in 0..3 {
        assert_eq!(worker.next().await?.unwrap().id, id3);
        worker.defer(&id3, "temporary S3 failure").await?;
    }
    assert_eq!(worker.next().await?.unwrap().id, id3);
    drop(worker);
    let mut recovered = None;
    for _ in 0..50 {
        match queue.worker().await {
            Ok(w) => {
                recovered = Some(w);
                break;
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
        }
    }
    let mut worker = recovered.expect("worker lock released on drop");
    assert_eq!(worker.next().await?.unwrap().id, id3);
    worker.finish(&id3, None).await?;
    worker.shutdown().await?;
    Ok(())
}
