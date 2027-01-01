use super::*;
use object_store::{
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};
use sha2::{Digest, Sha256};

#[tokio::test]
async fn upload_memory_is_shared_and_released_after_reservation_drop() -> anyhow::Result<()> {
    let budget = Arc::new(tokio::sync::Semaphore::new(12));
    let permit = budget
        .clone()
        .acquire_many_owned(reservation_bytes(6)?)
        .await?;
    assert!(budget
        .clone()
        .try_acquire_many_owned(reservation_bytes(1)?)
        .is_err());
    drop(permit);
    let small = budget
        .clone()
        .acquire_many_owned(reservation_bytes(1)?)
        .await?;
    assert_eq!(budget.available_permits(), 10);
    drop(small);
    assert_eq!(budget.available_permits(), 12);
    assert_eq!(reservation_bytes(0)?, 1);
    Ok(())
}

#[tokio::test]
async fn overlapping_small_uploads_publish_only_after_verified_and_bad_data_fails(
) -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let root = std::env::temp_dir().join(format!("ow-small-uploads-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: Duration::from_millis(300),
            wait_get_per_call: Duration::from_millis(300),
            ..Default::default()
        },
    ));
    let mut worker = queue.worker().await?;
    let mut uploads = Uploads::new();
    let budget = Arc::new(tokio::sync::Semaphore::new(1024));
    let mut ids = Vec::new();
    let started = Instant::now();
    for i in 0..2 {
        let data = format!("resource-{i}");
        let path = root.join(format!("{i}"));
        std::fs::write(&path, data.as_bytes())?;
        let hash: [u8; 32] = Sha256::digest(data.as_bytes()).into();
        let key = format!("resource/test/{}/{}", uuid::Uuid::new_v4(), i);
        let id = queue
            .enqueue_file(
                "put_file",
                &key,
                "source",
                &serde_json::json!({}),
                uuid::Uuid::new_v4(),
            )
            .await?;
        let job = worker.next().await?.expect("queued file");
        assert_eq!(job.id, id);
        let version = uuid::Uuid::new_v4();
        register_version(
            &mut worker,
            &job,
            version,
            data.len() as u64,
            hash,
            Some("text/plain"),
        )
        .await?;
        start(
            &mut uploads,
            store.clone(),
            job,
            version,
            PreparedWhole {
                logical_bytes: None,
                file: File::open(path)?,
                size: data.len() as u64,
                hash,
                hash_ms: 0,
                content_type: "text/plain".into(),
                _scratch: None,
            },
            None,
            (
                budget
                    .clone()
                    .acquire_many_owned(reservation_bytes(data.len() as u64)?)
                    .await?,
                None,
            ),
        );
        ids.push(id);
    }
    while let Some(completed) = uploads.join_next().await {
        assert!(!finish(&mut worker, &None, completed).await?);
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(1050),
        "uploads did not overlap: {elapsed:?}"
    );
    for id in &ids {
        assert_eq!(queue.get(id).await?.expect("job").status, "complete");
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 2);

    let bad_path = root.join("bad");
    std::fs::write(&bad_path, b"bad")?;
    let bad = queue
        .enqueue_file(
            "put_file",
            "resource/test/corrupt",
            "source",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let job = worker.next().await?.expect("bad job");
    let version = uuid::Uuid::new_v4();
    register_version(&mut worker, &job, version, 3, [0; 32], Some("text/plain")).await?;
    start(
        &mut uploads,
        store.clone(),
        job,
        version,
        PreparedWhole {
            logical_bytes: None,
            file: File::open(bad_path)?,
            size: 3,
            hash: [0; 32],
            hash_ms: 0,
            content_type: "text/plain".into(),
            _scratch: None,
        },
        None,
        (
            budget
                .clone()
                .acquire_many_owned(reservation_bytes(3)?)
                .await?,
            None,
        ),
    );
    let completed = uploads.join_next().await.expect("bad task");
    assert!(!finish(&mut worker, &None, completed).await?);
    assert_eq!(queue.get(&bad).await?.expect("bad job").status, "failed");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_files")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 2, "corrupt file must never be published");
    let recover_path = root.join("recover");
    std::fs::write(&recover_path, b"recover")?;
    let hash: [u8; 32] = Sha256::digest(b"recover").into();
    let retry = queue
        .enqueue_file(
            "put_file",
            "resource/test/recover",
            "source",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let job = worker.next().await?.expect("recovery job");
    let version = uuid::Uuid::new_v4();
    register_version(&mut worker, &job, version, 7, hash, Some("text/plain")).await?;
    start(
        &mut uploads,
        store.clone(),
        job,
        version,
        PreparedWhole {
            logical_bytes: None,
            file: File::open(&recover_path)?,
            size: 7,
            hash,
            hash_ms: 0,
            content_type: "text/plain".into(),
            _scratch: None,
        },
        None,
        (
            budget
                .clone()
                .acquire_many_owned(reservation_bytes(7)?)
                .await?,
            None,
        ),
    );
    drop(uploads);
    tokio::time::timeout(Duration::from_secs(3), async {
        while budget.available_permits() != 1024 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    worker.shutdown().await?;
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.expect("interrupted job recovered");
    assert_eq!(job.id, retry);
    let version = uuid::Uuid::new_v4();
    register_version(&mut worker, &job, version, 7, hash, Some("text/plain")).await?;
    let mut uploads = Uploads::new();
    start(
        &mut uploads,
        store,
        job,
        version,
        PreparedWhole {
            logical_bytes: None,
            file: File::open(recover_path)?,
            size: 7,
            hash,
            hash_ms: 0,
            content_type: "text/plain".into(),
            _scratch: None,
        },
        None,
        (
            budget
                .clone()
                .acquire_many_owned(reservation_bytes(7)?)
                .await?,
            None,
        ),
    );
    assert!(
        !finish(
            &mut worker,
            &None,
            uploads.join_next().await.expect("retry task")
        )
        .await?
    );
    assert_eq!(
        queue.get(&retry).await?.expect("recovered job").status,
        "complete"
    );
    worker.shutdown().await?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}
