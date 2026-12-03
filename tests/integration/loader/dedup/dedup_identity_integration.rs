#![cfg(feature = "dedup-storage")]

use open_workshop_storage::loader::dedup::queue::Queue;
use sqlx::MySqlPool;

#[tokio::test]
async fn storage_identity_prevents_rebinding_and_checks_before_recovery() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_IDENTITY_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_IDENTITY_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let endpoint = "http://127.0.0.1:3900";
    let worker = queue
        .worker_for_storage(endpoint, "identity-test", "local")
        .await?;
    worker.shutdown().await?;
    let id = queue
        .enqueue(
            &format!("identity/{}", uuid::Uuid::new_v4()),
            "source.zip",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue
        .worker_for_storage(&format!("{endpoint}/"), "identity-test", "local")
        .await?;
    assert_eq!(worker.next().await?.unwrap().id, id);
    drop(worker);
    // Drop closes the lock-owning connection asynchronously.
    for _ in 0..50 {
        let held: Option<i64> = sqlx::query_scalar("SELECT IS_FREE_LOCK(?)")
            .bind(format!("ow_dedup_worker:{name}"))
            .fetch_one(&db)
            .await?;
        if held == Some(1) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(queue
        .worker_for_storage(endpoint, "wrong-bucket", "local")
        .await
        .is_err());
    assert_eq!(queue.get(&id).await?.unwrap().status, "running");
    // Again wait for the rejected connection to close and release the lock.
    for _ in 0..50 {
        let held: Option<i64> = sqlx::query_scalar("SELECT IS_FREE_LOCK(?)")
            .bind(format!("ow_dedup_worker:{name}"))
            .fetch_one(&db)
            .await?;
        if held == Some(1) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut worker = queue
        .worker_for_storage(endpoint, "identity-test", "local")
        .await?;
    assert_eq!(worker.next().await?.unwrap().id, id);
    worker.finish(&id, None).await?;
    worker.shutdown().await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(id)
        .execute(&db)
        .await?;
    Ok(())
}

#[tokio::test]
async fn existing_unbound_database_cannot_be_attached_automatically() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives")
        .fetch_one(&db)
        .await?;
    assert!(
        count > 0,
        "this test requires an already populated test database"
    );
    let identity: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_storage_identity")
        .fetch_one(&db)
        .await?;
    assert_eq!(identity, 0, "test database must not already be bound");
    let error = match queue
        .worker_for_storage("http://127.0.0.1:3900", "other", "local")
        .await
    {
        Ok(_) => anyhow::bail!("unbound populated database was accepted"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("contains data but has no S3 identity"));
    Ok(())
}

#[tokio::test]
async fn unbound_database_with_only_whole_file_versions_cannot_be_rebound() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_IDENTITY_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_IDENTITY_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    // Separate identity database: no archive data or pre-existing identity.
    let populated: i64 = sqlx::query_scalar("SELECT (EXISTS(SELECT 1 FROM ow_dedup_archives) OR EXISTS(SELECT 1 FROM ow_dedup_chunks) OR EXISTS(SELECT 1 FROM ow_dedup_packs) OR EXISTS(SELECT 1 FROM ow_dedup_file_versions))")
        .fetch_one(&db).await?;
    assert_eq!(populated, 0);
    sqlx::query("DELETE FROM ow_dedup_storage_identity")
        .execute(&db)
        .await?;
    let job = queue
        .enqueue_file(
            "put_file",
            &format!("identity/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO ow_dedup_file_versions(id,s3_key,job_id,state,size_bytes,sha256) VALUES(?,?,?,'pending',0,?)")
        .bind(id.as_bytes().to_vec()).bind(format!("objects/{id}").as_bytes()).bind(&job).bind(vec![0u8;32])
        .execute(&db).await?;
    let result = queue
        .worker_for_storage("http://127.0.0.1:3900", "other", "local")
        .await;
    assert!(
        result.is_err(),
        "pending whole-file object must prevent automatic rebinding"
    );
    assert!(result
        .err()
        .unwrap()
        .to_string()
        .contains("contains data but has no S3 identity"));
    sqlx::query("DELETE FROM ow_dedup_file_versions WHERE id=?")
        .bind(id.as_bytes().to_vec())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(job)
        .execute(&db)
        .await?;
    Ok(())
}
