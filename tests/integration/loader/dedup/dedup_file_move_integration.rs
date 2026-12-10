#![cfg(feature = "dedup-storage")]

use open_workshop_storage::loader::dedup::queue::{Queue, Worker};
use open_workshop_storage::loader::dedup::whole::{
    commit_file_move, mark_verified, publish_version, register_version,
};

async fn put(
    queue: &Queue,
    worker: &mut Worker,
    key: &str,
    size: u64,
) -> anyhow::Result<uuid::Uuid> {
    let id = queue
        .enqueue_file(
            "put_file",
            key,
            "upload.webp",
            &serde_json::json!({"kind":"image"}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("job missing"))?;
    anyhow::ensure!(job.id == id, "unexpected job");
    let version = uuid::Uuid::new_v4();
    register_version(worker, &job, version, size, [3; 32], Some("image/webp")).await?;
    mark_verified(worker, &job, version).await?;
    publish_version(worker, &job, version).await?;
    Ok(version)
}

#[tokio::test]
async fn verified_file_move_is_atomic_and_keeps_old_s3_version() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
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
    let mut worker = queue.worker().await?;
    let source = format!("prepared/file/{}", uuid::Uuid::new_v4());
    let dest = format!("resource/mods/42/{}.webp", uuid::Uuid::new_v4());
    let new_version = put(&queue, &mut worker, &source, 47).await?;
    let old_version = put(&queue, &mut worker, &dest, 25).await?;
    assert!(queue
        .enqueue_file_move("resource/mods/42/x.webp", &dest, true, uuid::Uuid::new_v4())
        .await
        .is_err());
    let failure = uuid::Uuid::new_v4();
    queue
        .enqueue_file_move(&source, &dest, false, failure)
        .await?;
    let job = worker.next().await?.unwrap();
    assert!(commit_file_move(&mut worker, &job).await.is_err());
    worker.finish(&job.id, Some("destination exists")).await?;

    let id = uuid::Uuid::new_v4();
    queue.enqueue_file_move(&source, &dest, true, id).await?;
    let job = worker.next().await?.unwrap();
    // Fail at result insertion, after both mappings have changed in the
    // transaction; rollback must immediately restore both live versions.
    sqlx::query("INSERT INTO ow_dedup_job_results(job_id,result) VALUES (?,JSON_OBJECT())")
        .bind(&job.id)
        .execute(&db)
        .await?;
    assert!(commit_file_move(&mut worker, &job).await.is_err());
    let current: Vec<u8> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=?")
            .bind(dest.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(current, old_version.as_bytes());
    let prepared: Vec<u8> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=?")
            .bind(source.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(prepared, new_version.as_bytes());
    sqlx::query("DELETE FROM ow_dedup_job_results WHERE job_id=?")
        .bind(&job.id)
        .execute(&db)
        .await?;
    commit_file_move(&mut worker, &job).await?;
    let current: Vec<u8> =
        sqlx::query_scalar("SELECT version_id FROM ow_dedup_files WHERE object_key=?")
            .bind(dest.as_bytes())
            .fetch_one(&db)
            .await?;
    assert_eq!(current, new_version.as_bytes());
    let old_state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_file_versions WHERE id=?")
            .bind(old_version.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(old_state, "retired");
    let result = queue.result(&id.to_string()).await?.unwrap();
    assert_eq!(result["size_bytes"], 47);
    assert_eq!(result["object_version"], new_version.to_string());
    assert_eq!(result["replaced"], true);
    assert_eq!(
        queue.enqueue_file_move(&source, &dest, true, id).await?,
        id.to_string()
    );
    assert!(queue
        .enqueue_file_move(&source, &dest, false, id)
        .await
        .is_err());

    let second = format!("prepared/file/{}", uuid::Uuid::new_v4());
    let avatar = format!("avatar/{}.webp", uuid::Uuid::new_v4().as_u128());
    let avatar_version = put(&queue, &mut worker, &second, 35).await?;
    let request_id = uuid::Uuid::new_v4();
    queue
        .enqueue_file_upsert(&second, &avatar, request_id)
        .await?;
    let job = worker.next().await?.unwrap();
    commit_file_move(&mut worker, &job).await?;
    assert_eq!(
        queue.result(&request_id.to_string()).await?.unwrap()["object_version"],
        avatar_version.to_string()
    );
    assert_eq!(
        queue.result(&request_id.to_string()).await?.unwrap()["replaced"],
        false
    );
    let third = format!("prepared/file/{}", uuid::Uuid::new_v4());
    let replacement_version = put(&queue, &mut worker, &third, 61).await?;
    let replace_id = uuid::Uuid::new_v4();
    queue
        .enqueue_file_upsert(&third, &avatar, replace_id)
        .await?;
    let job = worker.next().await?.unwrap();
    commit_file_move(&mut worker, &job).await?;
    let result = queue.result(&replace_id.to_string()).await?.unwrap();
    assert_eq!(result["object_version"], replacement_version.to_string());
    assert_eq!(result["replaced"], true);
    let old_state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_file_versions WHERE id=?")
            .bind(avatar_version.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(old_state, "retired");
    worker.shutdown().await?;
    Ok(())
}
