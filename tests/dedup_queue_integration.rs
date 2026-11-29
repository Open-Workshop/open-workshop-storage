#![cfg(feature = "dedup-storage")]

use open_workshop_storage::dedup_queue::Queue;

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
    Ok(())
}
