use super::*;

#[tokio::test]
async fn archive_children_stop_after_supervisor_loses_the_lock() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open_with_capacity(&url, &name, 7).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&queue.read_pool())
    .await?;
    let (mut supervisor, resources) = queue
        .workers_for_storage("http://test.invalid", "test", "test")
        .await?;
    let mut first = queue.archive_child(&mut supervisor).await?;
    let mut second = queue.archive_child(&mut supervisor).await?;
    let id1 = queue
        .enqueue(
            &format!("test/parallel/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let id2 = queue
        .enqueue(
            &format!("test/parallel/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let (a, b) = tokio::try_join!(first.next(), second.next())?;
    let ids = [
        a.as_ref().unwrap().id.as_str(),
        b.as_ref().unwrap().id.as_str(),
    ];
    assert!(ids.contains(&id1.as_str()) && ids.contains(&id2.as_str()));
    supervisor.shutdown().await?;
    assert!(first.next().await.is_err());
    assert!(second.next().await.is_err());
    first.shutdown().await?;
    second.shutdown().await?;
    resources.shutdown().await?;
    let (supervisor, resources) = queue
        .workers_for_storage("http://test.invalid", "test", "test")
        .await?;
    assert_eq!(queue.get(&id1).await?.unwrap().status, "queued");
    assert_eq!(queue.get(&id2).await?.unwrap().status, "queued");
    supervisor.shutdown().await?;
    resources.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn supervisors_keep_both_queue_locks_through_mysql_idle_timeout() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open_with_capacity(&url, &name, 6).await?;
    let (mut archives, mut resources) = queue
        .workers_for_storage("http://test.invalid", "test", "test")
        .await?;
    let mut archive = queue.archive_child(&mut archives).await?;
    let mut resource = queue.resource_child(&mut resources).await?;
    for supervisor in [&mut archives, &mut resources] {
        sqlx::query("SET SESSION wait_timeout = 2")
            .execute(&mut *supervisor.connection)
            .await?;
    }
    tokio::try_join!(
        archives.supervise(async move {
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            archive.assert_lock_owner().await?;
            Ok(vec![])
        }),
        resources.supervise(async move {
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            resource.assert_lock_owner().await?;
            Ok(vec![])
        }),
    )?;
    Ok(())
}

#[tokio::test]
async fn stale_worker_cannot_finish_or_defer_the_new_attempt() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let id = queue
        .enqueue(
            &format!("test/stale-queue/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    let current = worker.next().await?.unwrap();
    assert_eq!(current.id, id);
    let mut stale = current.clone();
    stale.attempts = current.attempts.saturating_sub(1);
    assert!(worker
        .finish_claimed(&stale, Some("old failure"))
        .await
        .is_err());
    assert!(worker.defer_claimed(&stale, "old retry").await.is_err());
    assert!(worker
        .defer_claimed_for(&stale, "old scheduled retry", 1)
        .await
        .is_err());
    assert_eq!(queue.get(&id).await?.unwrap().status, "running");
    let scheduled: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_retry_schedule WHERE job_id=?")
            .bind(&id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(scheduled, 0);
    worker.finish_claimed(&current, None).await?;
    worker.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn conflict_lookup_uses_key_indexes_in_mysql_plan() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let job = queue
        .enqueue(
            &format!("resource/test/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let query = format!("EXPLAIN FORMAT=JSON SELECT j.id FROM ow_dedup_jobs j LEFT JOIN ow_dedup_job_operations o ON o.job_id=j.id WHERE j.status='queued'{} ORDER BY j.created_at,j.id LIMIT 1", conflict_filter(false));
    let plan: String = sqlx::query_scalar(&query)
        .fetch_one(&queue.read_pool())
        .await?;
    let parsed: serde_json::Value = serde_json::from_str(&plan)?;
    fn keys(value: &serde_json::Value, found: &mut Vec<String>) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(key) = map.get("key").and_then(serde_json::Value::as_str) {
                    found.push(key.to_owned());
                }
                for child in map.values() {
                    keys(child, found);
                }
            }
            serde_json::Value::Array(items) => {
                for child in items {
                    keys(child, found);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    keys(&parsed, &mut found);
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(job)
        .execute(&queue.read_pool())
        .await?;
    assert!(
        found.iter().any(|key| key == "object_queue"),
        "object-key lookup must use its index: {found:?}"
    );
    assert!(
        found.iter().any(|key| key == "incoming_source"),
        "move-source lookup must use its index: {found:?}"
    );
    Ok(())
}
