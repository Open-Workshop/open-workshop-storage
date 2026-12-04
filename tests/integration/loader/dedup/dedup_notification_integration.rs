#![cfg(feature = "dedup-storage")]

use open_workshop_storage::loader::dedup::queue::{NotificationAck, Queue};

#[tokio::test]
async fn notifications_survive_retries_and_require_matching_ack() -> anyhow::Result<()> {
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
    let key = format!("notify-test/{}", uuid::Uuid::new_v4());
    let id = queue
        .enqueue(&key, "source", &serde_json::json!({}))
        .await?;
    assert!(queue.subscribe_notifications(&id).await?);
    assert!(queue.subscribe_notifications(&id).await?);
    assert!(queue
        .pending_notifications(100)
        .await?
        .iter()
        .all(|n| n.id != id));
    let mut worker = queue.worker().await?;
    assert_eq!(worker.next().await?.unwrap().id, id);
    worker.finish(&id, Some("temporary failure")).await?;
    let messages = queue.pending_notifications(100).await?;
    let failure = messages.iter().find(|n| n.id == id).unwrap();
    assert_eq!(failure.status, "failed");
    assert_eq!(failure.attempt, 1);
    assert_eq!(failure.error.as_deref(), Some("temporary failure"));
    assert!(failure.result.is_none());
    assert_eq!(
        queue.acknowledge_notification(&id, 1, "failed").await?,
        NotificationAck::Acknowledged
    );
    assert_eq!(
        queue.acknowledge_notification(&id, 1, "failed").await?,
        NotificationAck::Acknowledged
    );
    assert!(queue
        .pending_notifications(100)
        .await?
        .iter()
        .all(|n| n.id != id));
    queue.retry_failed(&id).await?;
    assert_eq!(
        queue.acknowledge_notification(&id, 1, "failed").await?,
        NotificationAck::Changed
    );
    assert_eq!(worker.next().await?.unwrap().id, id);
    worker.finish(&id, Some("second failure")).await?;
    let messages = queue.pending_notifications(100).await?;
    let second = messages.iter().find(|n| n.id == id).unwrap();
    assert_eq!(second.attempt, 2);
    assert_eq!(
        queue.acknowledge_notification(&id, 1, "failed").await?,
        NotificationAck::Changed
    );
    let error = queue.retry_failed(&id).await.unwrap_err();
    assert!(error.is::<open_workshop_storage::loader::dedup::queue::NotificationPending>());
    assert_eq!(
        queue.acknowledge_notification(&id, 2, "failed").await?,
        NotificationAck::Acknowledged
    );
    queue.retry_failed(&id).await?;
    assert_eq!(worker.next().await?.unwrap().id, id);
    worker.finish(&id, None).await?;
    assert!(
        queue
            .pending_notifications(100)
            .await?
            .iter()
            .all(|n| n.id != id),
        "success without a durable result is not deliverable"
    );
    assert_eq!(
        queue.acknowledge_notification(&id, 3, "complete").await?,
        NotificationAck::Changed
    );
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,?)")
        .bind(&id)
        .bind(serde_json::json!({"object_key":key,"size_bytes":42}).to_string())
        .execute(&db)
        .await?;
    let reconnected = Queue::open(&url, &name).await?;
    let messages = reconnected.pending_notifications(100).await?;
    let completed = messages.iter().find(|n| n.id == id).unwrap();
    assert_eq!(completed.status, "complete");
    assert_eq!(completed.attempt, 3);
    assert_eq!(completed.result.as_ref().unwrap()["size_bytes"], 42);
    assert_eq!(
        reconnected
            .acknowledge_notification(&id, 3, "complete")
            .await?,
        NotificationAck::Acknowledged
    );
    assert!(queue
        .pending_notifications(100)
        .await?
        .iter()
        .all(|n| n.id != id));
    assert!(!queue.subscribe_notifications("missing").await?);
    assert_eq!(
        queue
            .acknowledge_notification("missing", 1, "failed")
            .await?,
        NotificationAck::Missing
    );
    worker.shutdown().await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(&id)
        .execute(&db)
        .await?;
    Ok(())
}
