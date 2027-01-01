use super::*;
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn simultaneous_resource_retries_use_the_same_job() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let id = uuid::Uuid::new_v4();
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let queue = queue.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            queue
                .enqueue_file(
                    "put_file",
                    "resource/test/same-request",
                    "source",
                    &serde_json::json!({}),
                    id,
                )
                .await
        });
    }
    while let Some(result) = tasks.join_next().await {
        assert_eq!(result??, id.to_string());
    }
    assert!(queue
        .enqueue_file(
            "put_file",
            "resource/test/different",
            "source",
            &serde_json::json!({}),
            id
        )
        .await
        .is_err());
    assert_eq!(
        queue.get(&id.to_string()).await?.expect("job").object_key,
        "resource/test/same-request"
    );
    Ok(())
}

#[tokio::test]
async fn simultaneous_archive_ingest_retries_use_the_same_job() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let id = uuid::Uuid::new_v4();
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let queue = queue.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            queue
                .enqueue_with_id(
                    "archive/test/same-request",
                    "source",
                    &serde_json::json!({}),
                    id,
                )
                .await
        });
    }
    while let Some(result) = tasks.join_next().await {
        assert_eq!(result??, id.to_string());
    }
    Ok(())
}

#[tokio::test]
async fn queue_inserts_do_not_deadlock_with_concurrent_claims() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let isolation: String = sqlx::query_scalar("SELECT @@transaction_isolation")
        .fetch_one(&pool)
        .await?;
    assert_eq!(isolation, "READ-COMMITTED");
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let (archives, mut resources) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    let prefix = uuid::Uuid::new_v4();
    let mut producers = tokio::task::JoinSet::new();
    for producer in 0..8 {
        let queue = queue.clone();
        producers.spawn(async move {
            for index in 0..20 {
                queue
                    .enqueue_file(
                        "put_file",
                        &format!("resource/test/{prefix}/{producer}/{index}"),
                        "source",
                        &serde_json::json!({}),
                        uuid::Uuid::new_v4(),
                    )
                    .await?;
            }
            Ok::<(), anyhow::Error>(())
        });
    }
    let consumer = tokio::spawn(async move {
        let mut finished = 0;
        while finished < 160 {
            if let Some(job) = resources.next_ordered(false).await? {
                resources.finish(&job.id, None).await?;
                finished += 1;
            } else {
                tokio::task::yield_now().await;
            }
        }
        resources.shutdown().await?;
        Ok::<(), anyhow::Error>(())
    });
    tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(result) = producers.join_next().await {
            result??;
        }
        consumer.await??;
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    archives.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn migration_lanes_exclude_overlapping_keys_but_claim_independent_jobs() -> anyhow::Result<()>
{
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
    let key = format!("test/{}", uuid::Uuid::new_v4());
    let other = format!("test/{}", uuid::Uuid::new_v4());
    let archive = queue
        .enqueue(&key, "archive-source", &serde_json::json!({}))
        .await?;
    let same = queue
        .enqueue_file(
            "put_file",
            &key,
            "file-source",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let independent = queue
        .enqueue_file(
            "put_file",
            &other,
            "file-source",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    // Explicit timestamps make the order independent of clock resolution.
    sqlx::query(
        "UPDATE ow_dedup_jobs SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 2 SECOND WHERE id=?",
    )
    .bind(&archive)
    .execute(&pool)
    .await?;
    sqlx::query(
        "UPDATE ow_dedup_jobs SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?",
    )
    .bind(&same)
    .execute(&pool)
    .await?;
    let (mut archives, mut resources) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    let (a, r) = tokio::join!(archives.next_ordered(false), resources.next_ordered(false));
    assert_eq!(a?.expect("archive claimed").id, archive);
    assert_eq!(r?.expect("independent resource claimed").id, independent);
    resources.finish(&independent, None).await?;
    assert!(resources.next_ordered(false).await?.is_none());
    archives.finish(&archive, None).await?;
    assert_eq!(
        resources
            .next_ordered(false)
            .await?
            .expect("blocked resource claimed after archive")
            .id,
        same
    );
    resources.finish(&same, None).await?;
    let prepared = format!("prepared/file/{}", uuid::Uuid::new_v4());
    let prepare = queue
        .enqueue(&prepared, "archive-source", &serde_json::json!({}))
        .await?;
    let moved = queue
        .enqueue_file_move(&prepared, "resource/test-move", false, uuid::Uuid::new_v4())
        .await?;
    sqlx::query(
        "UPDATE ow_dedup_jobs SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?",
    )
    .bind(&prepare)
    .execute(&pool)
    .await?;
    assert_eq!(
        archives
            .next_ordered(false)
            .await?
            .expect("prepare claimed")
            .id,
        prepare
    );
    assert!(
        resources.next_ordered(false).await?.is_none(),
        "move must wait for its source"
    );
    archives.finish(&prepare, None).await?;
    assert_eq!(
        resources
            .next_ordered(false)
            .await?
            .expect("move claimed")
            .id,
        moved
    );
    resources.finish(&moved, None).await?;
    let prepared = format!("prepared/file/{}", uuid::Uuid::new_v4());
    let moving = queue
        .enqueue_file_move(
            &prepared,
            "resource/test-moving",
            false,
            uuid::Uuid::new_v4(),
        )
        .await?;
    assert_eq!(
        resources
            .next_ordered(false)
            .await?
            .expect("move running")
            .id,
        moving
    );
    let later = queue
        .enqueue(&prepared, "archive-source", &serde_json::json!({}))
        .await?;
    assert!(
        archives.next_ordered(false).await?.is_none(),
        "write must wait for a move using its key as a source"
    );
    resources.finish(&moving, None).await?;
    assert_eq!(
        archives
            .next_ordered(false)
            .await?
            .expect("write after move")
            .id,
        later
    );
    archives.finish(&later, None).await?;
    let prepared = format!("prepared/file/{}", uuid::Uuid::new_v4());
    let first = queue
        .enqueue_file_move(&prepared, "resource/test-a", false, uuid::Uuid::new_v4())
        .await?;
    let second = queue
        .enqueue_file_move(&prepared, "resource/test-b", false, uuid::Uuid::new_v4())
        .await?;
    sqlx::query(
        "UPDATE ow_dedup_jobs SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?",
    )
    .bind(&first)
    .execute(&pool)
    .await?;
    assert_eq!(
        resources.next_ordered(false).await?.expect("first move").id,
        first
    );
    assert!(
        resources.next_ordered(false).await?.is_none(),
        "moves cannot share a source concurrently"
    );
    resources.finish(&first, None).await?;
    assert_eq!(
        resources
            .next_ordered(false)
            .await?
            .expect("second move")
            .id,
        second
    );
    resources.finish(&second, None).await?;
    archives.shutdown().await?;
    resources.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn signed_service_can_shrink_reserved_maximum_before_upload() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 2, 10, 120, "test-bucket").await?;
    let id = uuid::Uuid::new_v4();
    let other = uuid::Uuid::new_v4();
    let mut spec = test_spec();
    spec.operation = "put_file".into();
    spec.attributes = serde_json::json!({"queue_priority":"service","reservation_max_bytes":10});
    admission.register(id, 10, [1; 32], &spec).await?;
    assert_eq!(
        admission.metrics_snapshot().await?,
        (2, 10, [(1, 10), (0, 0), (0, 0)])
    );
    assert!(
        admission
            .shrink_service_reservation(id, 4, [1; 32], &spec)
            .await
            .is_err(),
        "waiting cannot receive bytes"
    );
    assert_eq!(admission.admit_next().await?.unwrap().id, id);
    assert_eq!(
        admission.metrics_snapshot().await?,
        (2, 10, [(0, 0), (1, 10), (0, 0)])
    );
    assert!(admission
        .shrink_service_reservation(id, 4, [2; 32], &spec)
        .await
        .is_err());
    assert!(admission
        .shrink_service_reservation(id, 11, [1; 32], &spec)
        .await
        .is_err());
    admission
        .shrink_service_reservation(id, 4, [1; 32], &spec)
        .await?;
    admission.register(id, 10, [1; 32], &spec).await?;
    admission.register(other, 6, [3; 32], &test_spec()).await?;
    assert_eq!(
        admission.metrics_snapshot().await?,
        (2, 10, [(1, 6), (1, 4), (0, 0)])
    );
    assert_eq!(admission.admit_next().await?.unwrap().id, other);
    let uploads = super::super::hot_uploads::HotUploads::open(pool.clone()).await?;
    uploads.begin(id, [1; 32], 4).await?;
    assert!(
        admission
            .shrink_service_reservation(id, 3, [1; 32], &spec)
            .await
            .is_err(),
        "an active attempt fixes its size"
    );
    sqlx::query("DELETE FROM ow_hot_uploads WHERE upload_id=?")
        .bind(id.to_string())
        .execute(&pool)
        .await?;
    for (upload, binding) in [(id, [1; 32]), (other, [3; 32])] {
        admission.release_after_cleanup(upload).await?;
        assert_eq!(
            admission.status(upload, binding).await?,
            Some(AdmissionStatus::Released)
        );
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(upload.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn jar_destinations_are_immutable() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let id = uuid::Uuid::new_v4();
    let target = format!("jar/mods/42/builds/{}", id.simple());
    let source = format!("prepared/file/{id}");
    assert!(queue
        .enqueue_file_move(&source, &target, true, id)
        .await
        .is_err());
    assert!(queue
        .enqueue_file(
            "replace_file",
            &target,
            "local/file.jar",
            &serde_json::json!({}),
            id
        )
        .await
        .is_err());
    assert!(queue.get(&id.to_string()).await?.is_none());
    let job = queue.enqueue_jar_move(&source, &target, id).await?;
    assert_eq!(
        queue.get(&job).await?.unwrap().attributes,
        serde_json::json!({})
    );
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(job)
        .execute(&queue.read_pool())
        .await?;
    Ok(())
}

#[tokio::test]
async fn paused_upload_does_not_block_independent_archive_jobs() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("requires an isolated MySQL queue");
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 4, 100, 120, "test-bucket").await?;
    let spec = |target: &str| {
        let mut value = test_spec();
        value.attributes =
            serde_json::json!({"upload":{"storage_type":"archive","target_path":target}});
        value
    };
    let path = "mods/94/builds/00000000000000000000000000000001";
    let first = uuid::Uuid::new_v4();
    admission.register(first, 1, [1; 32], &spec(path)).await?;
    admission.admit_next().await?;
    let mut worker = queue.worker().await?;
    let mut jobs = Vec::new();
    for target in [
        path,
        "mods/94/builds/00000000000000000000000000000002",
        "mods/95/builds/00000000000000000000000000000003",
    ] {
        let id = uuid::Uuid::new_v4();
        let data = spec(target);
        admission.register(id, 1, [2; 32], &data).await?;
        admission.admit_next().await?;
        admission.mark_stored(id).await?;
        jobs.push(
            queue
                .enqueue_with_id(
                    &format!("prepared/archive/{id}"),
                    "local/test",
                    &data.attributes,
                    id,
                )
                .await?,
        );
    }
    for job in &jobs[1..] {
        assert_eq!(worker.next_ordered(true).await?.unwrap().id, *job);
        worker.finish(job, Some("test cleanup")).await?;
    }
    assert!(worker.next_ordered(true).await?.is_none());
    admission.release_after_cleanup(first).await?;
    assert_eq!(worker.next_ordered(true).await?.unwrap().id, jobs[0]);
    worker.finish(&jobs[0], Some("test cleanup")).await?;
    worker.shutdown().await?;
    for id in jobs {
        admission
            .release_after_cleanup(uuid::Uuid::parse_str(&id)?)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id)
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn archive_service_mutations_keep_same_object_order() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 2, 100, 120, "test-bucket").await?;
    let waiting = uuid::Uuid::new_v4();
    let mut spec = test_spec();
    spec.attributes = serde_json::json!({"upload":{"mod_id":7,"build_id":7,"storage_type":"archive","target_path":"mods/7/builds/00000000000000000000000000000007"}});
    admission.register(waiting, 1, [1; 32], &spec).await?;
    let unrelated = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_archive_delete(
            "archive/mods/8/builds/00000000000000000000000000000008",
            unrelated,
        )
        .await?;
    let (mut archives, _) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    assert_eq!(
        archives.next_ordered(true).await?.unwrap().id,
        unrelated.to_string()
    );
    archives
        .finish(&unrelated.to_string(), Some("test cleanup"))
        .await?;
    let same = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_archive_delete(
            "archive/mods/7/builds/00000000000000000000000000000007",
            same,
        )
        .await?;
    assert!(archives.next_ordered(true).await?.is_none());
    admission.cancel_waiting(waiting, [1; 32]).await?;
    assert_eq!(
        archives.next_ordered(true).await?.unwrap().id,
        same.to_string()
    );
    archives
        .finish(&same.to_string(), Some("test cleanup"))
        .await?;
    archives.shutdown().await?;
    for id in [unrelated, same] {
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
        .bind(waiting.to_string())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn service_mutations_are_prioritized_in_private_queue_too() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let upload = uuid::Uuid::new_v4();
    queue
        .enqueue_file(
            "put_file",
            "avatar/7.webp",
            "local/image",
            &serde_json::json!({}),
            upload,
        )
        .await?;
    let same = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_file_delete("avatar/7.webp", same)
        .await?;
    let unrelated = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_file_delete("avatar/8.webp", unrelated)
        .await?;
    let mut worker = queue.worker().await?;
    for id in [unrelated, upload, same] {
        assert_eq!(worker.next().await?.unwrap().id, id.to_string());
        worker.finish(&id.to_string(), Some("test cleanup")).await?;
    }
    worker.shutdown().await?;
    for id in [unrelated, upload, same] {
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn service_mutations_overtake_unrelated_uploads_but_not_same_target() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 2, 100, 120, "test-bucket").await?;
    let waiting = uuid::Uuid::new_v4();
    let mut spec = test_spec();
    spec.operation = "put_file".into();
    spec.attributes =
        serde_json::json!({"upload":{"storage_type":"avatar","target_path":"7.webp"}});
    admission.register(waiting, 1, [1; 32], &spec).await?;
    let unrelated = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_file_delete("avatar/8.webp", unrelated)
        .await?;
    let (_, mut resources) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    assert_eq!(
        resources.next_ordered(true).await?.unwrap().id,
        unrelated.to_string()
    );
    resources
        .finish(&unrelated.to_string(), Some("test cleanup"))
        .await?;
    let same = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_file_delete("avatar/7.webp", same)
        .await?;
    let later = uuid::Uuid::new_v4();
    queue
        .enqueue_guarded_file_delete("avatar/7.webp", later)
        .await?;
    assert!(
        resources.next_ordered(true).await?.is_none(),
        "earlier upload to the same target must finish first"
    );
    admission.cancel_waiting(waiting, [1; 32]).await?;
    assert_eq!(
        resources.next_ordered(true).await?.unwrap().id,
        same.to_string()
    );
    resources
        .finish(&same.to_string(), Some("test cleanup"))
        .await?;
    assert_eq!(
        resources.next_ordered(true).await?.unwrap().id,
        later.to_string()
    );
    resources
        .finish(&later.to_string(), Some("test cleanup"))
        .await?;
    resources.shutdown().await?;
    for id in [unrelated, same, later] {
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
        .bind(waiting.to_string())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn touch_and_admit_use_same_lock_order_under_contention() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 1, 100, 120, "test-bucket").await?;
    let active = uuid::Uuid::new_v4();
    let waiting = uuid::Uuid::new_v4();
    admission.register(active, 1, [1; 32], &test_spec()).await?;
    admission.admit_next().await?;
    admission
        .register(waiting, 1, [2; 32], &test_spec())
        .await?;
    let left = admission.clone();
    let right = admission.clone();
    let (a, b) = tokio::join!(
        async move {
            for _ in 0..100 {
                left.touch(active, [1; 32]).await?;
            }
            Ok::<(), anyhow::Error>(())
        },
        async move {
            for _ in 0..100 {
                right.admit_next().await?;
            }
            Ok::<(), anyhow::Error>(())
        },
    );
    a?;
    b?;
    admission.release_after_cleanup(active).await?;
    admission.cancel_waiting(waiting, [2; 32]).await?;
    for id in [active, waiting] {
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn priority_does_not_overtake_an_earlier_change_to_same_object() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 2, 100, 120, "test-bucket").await?;
    let first = uuid::Uuid::new_v4();
    let service = uuid::Uuid::new_v4();
    let mut normal = test_spec();
    normal.operation = "put_file".into();
    normal.attributes =
        serde_json::json!({"upload":{"storage_type":"avatar","target_path":"7.webp"}});
    let mut internal = normal.clone();
    internal.attributes["queue_priority"] = "service".into();
    admission.register(first, 1, [1; 32], &normal).await?;
    admission.register(service, 1, [2; 32], &internal).await?;
    assert_eq!(
        admission.status(service, [2; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 2 })
    );
    assert_eq!(admission.admit_next().await?.unwrap().id, first);
    assert_eq!(admission.admit_next().await?.unwrap().id, service);
    let first_job = queue
        .enqueue_file(
            "put_file",
            "prepared/file/first",
            "local/first",
            &normal.attributes,
            first,
        )
        .await?;
    let service_job = queue
        .enqueue_file(
            "put_file",
            "prepared/file/second",
            "local/second",
            &internal.attributes,
            service,
        )
        .await?;
    let (_, mut resources) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    assert_eq!(resources.next_ordered(true).await?.unwrap().id, first_job);
    resources.finish(&first_job, Some("test cleanup")).await?;
    admission.release_after_cleanup(first).await?;
    assert_eq!(resources.next_ordered(true).await?.unwrap().id, service_job);
    resources.finish(&service_job, Some("test cleanup")).await?;
    resources.shutdown().await?;
    admission.release_after_cleanup(service).await?;
    for id in [first, service] {
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn service_upload_overtakes_waiting_user_without_stealing_reserved_capacity(
) -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"));
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 1, 100, 120, "test-bucket").await?;
    let first = uuid::Uuid::new_v4();
    let waiting = uuid::Uuid::new_v4();
    let service = uuid::Uuid::new_v4();
    let mut normal = test_spec();
    normal.operation = "put_file".into();
    let mut internal = normal.clone();
    internal.attributes = serde_json::json!({"queue_priority":"service"});
    admission.register(first, 1, [1; 32], &normal).await?;
    assert_eq!(admission.admit_next().await?.unwrap().id, first);
    admission.register(waiting, 1, [2; 32], &normal).await?;
    admission.register(service, 1, [3; 32], &internal).await?;
    assert_eq!(
        admission.status(waiting, [2; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 2 })
    );
    assert_eq!(
        admission.status(service, [3; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 1 })
    );
    assert!(admission.admit_next().await?.is_none());
    let first_job = queue
        .enqueue_file(
            "put_file",
            "avatar/2.webp",
            "local/first",
            &normal.attributes,
            first,
        )
        .await?;
    let (_, mut resources) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    assert_eq!(
        resources.next_ordered(true).await?.unwrap().id,
        first_job,
        "a later priority waiter cannot prevent the active job from freeing capacity"
    );
    resources.finish(&first_job, Some("test cleanup")).await?;
    admission.release_after_cleanup(first).await?;
    assert_eq!(admission.admit_next().await?.unwrap().id, service);
    let service_job = queue
        .enqueue_file(
            "put_file",
            "avatar/1.webp",
            "local/image",
            &internal.attributes,
            service,
        )
        .await?;
    assert_eq!(resources.next_ordered(true).await?.unwrap().id, service_job);
    resources.finish(&service_job, Some("test cleanup")).await?;
    resources.shutdown().await?;
    admission.release_after_cleanup(service).await?;
    admission.cancel_waiting(waiting, [2; 32]).await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(service.to_string())
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(first.to_string())
        .execute(&pool)
        .await?;
    for id in [first, waiting, service] {
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_admissions_remain_bounded_and_fifo_across_reconnect() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let queue = crate::loader::dedup::queue::Queue::open(&url, &database).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 2, 10, 120, "test-bucket").await?;
    let other = HotAdmission::open(pool.clone(), 2, 10, 120, "test-bucket").await?;
    assert!(
        HotAdmission::open(pool.clone(), 3, 12, 120, "different-bucket")
            .await
            .is_err()
    );
    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    let c = uuid::Uuid::new_v4();
    let cancelled = uuid::Uuid::new_v4();
    admission.register(a, 6, [1; 32], &test_spec()).await?;
    admission.register(b, 5, [2; 32], &test_spec()).await?;
    admission.register(c, 4, [3; 32], &test_spec()).await?;
    admission
        .register(cancelled, 1, [5; 32], &test_spec())
        .await?;
    assert!(admission.cancel_waiting(cancelled, [5; 32]).await?);
    assert_eq!(
        admission.status(cancelled, [5; 32]).await?,
        Some(AdmissionStatus::Released)
    );
    assert_eq!(
        admission.status(a, [1; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 1 })
    );
    assert_eq!(
        admission.status(c, [3; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 3 })
    );
    assert!(admission.status(a, [2; 32]).await.is_err());
    assert!(!admission.cancel_waiting(a, [2; 32]).await.is_ok());
    admission.register(a, 6, [1; 32], &test_spec()).await?;
    assert!(admission
        .register(a, 6, [7; 32], &test_spec())
        .await
        .is_err());
    let mut changed = test_spec();
    changed.object_key = "prepared/other".into();
    assert!(admission.register(a, 6, [1; 32], &changed).await.is_err());
    assert!(admission
        .register(uuid::Uuid::new_v4(), 11, [4; 32], &test_spec())
        .await
        .is_err());
    let (one, two) = tokio::join!(admission.admit_next(), other.admit_next());
    let admitted: Vec<_> = [one?, two?].into_iter().flatten().collect();
    assert_eq!(admitted, vec![Reservation { id: a, size: 6 }]);
    assert_eq!(
        admission.status(a, [1; 32]).await?,
        Some(AdmissionStatus::Reserved)
    );
    assert_eq!(
        admission.status(c, [3; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 2 })
    );
    assert!(!admission.cancel_waiting(a, [1; 32]).await?);
    assert!(
        other.admit_next().await?.is_none(),
        "earlier request must not be bypassed"
    );
    assert!(admission.mark_stored(a).await?);
    assert_eq!(
        admission.status(a, [1; 32]).await?,
        Some(AdmissionStatus::Stored)
    );
    drop(admission);
    let admission = HotAdmission::open(pool.clone(), 2, 10, 120, "test-bucket").await?;
    assert!(
        admission.admit_next().await?.is_none(),
        "stored object remains charged after restart"
    );
    assert!(admission.release_after_cleanup(a).await?);
    assert_eq!(
        admission.status(a, [1; 32]).await?,
        Some(AdmissionStatus::Released)
    );
    assert_eq!(
        admission.admit_next().await?,
        Some(Reservation { id: b, size: 5 })
    );
    assert_eq!(
        other.admit_next().await?,
        Some(Reservation { id: c, size: 4 })
    );
    assert!(admission.admit_next().await?.is_none());
    assert!(
        admission
            .register(a, 6, [1; 32], &test_spec())
            .await
            .is_err(),
        "released ID is a tombstone"
    );
    let updated = HotAdmission::open(pool.clone(), 3, 12, 120, "test-bucket").await?;
    assert!(
        admission.admit_next().await.is_err(),
        "older process must not apply stale limits"
    );
    assert!(updated.admit_next().await?.is_none());
    for id in [b, c] {
        assert!(admission.release_after_cleanup(id).await?);
    }
    for id in [a, b, c, cancelled] {
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn expired_unclaimed_slots_release_but_active_uploads_remain_charged() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 2, 20, 120, "test-bucket").await?;
    let uploads =
        crate::loader::dedup::service::hot_uploads::HotUploads::open(pool.clone()).await?;
    let expired = uuid::Uuid::new_v4();
    let active = uuid::Uuid::new_v4();
    let waiting = uuid::Uuid::new_v4();
    admission
        .register(expired, 6, [1; 32], &test_spec())
        .await?;
    admission.register(active, 6, [2; 32], &test_spec()).await?;
    admission.admit_next().await?;
    admission.admit_next().await?;
    let attempt = uploads.begin(active, [2; 32], 6).await?;
    admission
        .register(waiting, 6, [3; 32], &test_spec())
        .await?;
    for id in [expired, active, waiting] {
        sqlx::query("UPDATE ow_hot_admission SET updated_at=CURRENT_TIMESTAMP(6)-INTERVAL 180 SECOND WHERE upload_id=?")
            .bind(id.to_string()).execute(&pool).await?;
    }
    assert!(admission.touch(waiting, [9; 32]).await.is_err());
    admission.touch(waiting, [3; 32]).await?;
    assert_eq!(
        admission.admit_next().await?,
        Some(Reservation {
            id: waiting,
            size: 6
        })
    );
    assert_eq!(
        admission.status(expired, [1; 32]).await?,
        Some(AdmissionStatus::Released)
    );
    assert_eq!(
        admission.status(active, [2; 32]).await?,
        Some(AdmissionStatus::Reserved)
    );
    assert_eq!(
        admission.status(waiting, [3; 32]).await?,
        Some(AdmissionStatus::Reserved)
    );
    assert!(uploads.claim_cleanup(&attempt).await?);
    uploads.finish_cleanup(&attempt, true).await?;
    admission.release_after_cleanup(waiting).await?;
    for id in [expired, active, waiting] {
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn unrelated_registration_without_a_signed_target_cannot_block_writes() -> anyhow::Result<()>
{
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 2, 100, 120, "test-bucket").await?;
    let first = uuid::Uuid::new_v4();
    admission.register(first, 4, [1; 32], &test_spec()).await?;
    sqlx::query("UPDATE ow_hot_admission SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 2 SECOND WHERE upload_id=?")
        .bind(first.to_string()).execute(&pool).await?;
    let later = queue
        .enqueue("archive/later", "local/later", &serde_json::json!({}))
        .await?;
    let mut worker = queue.worker().await?;
    assert_eq!(worker.next_ordered(true).await?.unwrap().id, later);
    assert!(admission.cancel_waiting(first, [1; 32]).await?);
    worker.finish(&later, Some("test cleanup")).await?;
    drop(worker);
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(later)
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
        .bind(first.to_string())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn promotion_keeps_uploads_place_even_if_the_hot_queue_is_full() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 1, 10, 120, "test-bucket").await?;
    let first = uuid::Uuid::new_v4();
    let waiting = uuid::Uuid::new_v4();
    admission.register(first, 10, [1; 32], &test_spec()).await?;
    admission.admit_next().await?;
    assert!(admission.mark_stored(first).await?);
    let upload = queue
        .enqueue_with_id(
            &format!("prepared/archive/{first}"),
            "local/test",
            &serde_json::json!({}),
            first,
        )
        .await?;
    let mut worker = queue.worker().await?;
    assert_eq!(worker.next_ordered(true).await?.unwrap().id, upload);
    worker.finish(&upload, None).await?;
    admission
        .register(waiting, 1, [2; 32], &test_spec())
        .await?;
    sqlx::query("UPDATE ow_hot_admission SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 2 SECOND WHERE upload_id=?")
        .bind(first.to_string()).execute(&pool).await?;
    let later = queue
        .enqueue("archive/later", "local/later", &serde_json::json!({}))
        .await?;
    let promotion = queue
        .enqueue_archive_move(
            &format!("prepared/archive/{first}"),
            "archive/mods/1/main.zip",
            uuid::Uuid::new_v4(),
        )
        .await?;
    assert_eq!(worker.next_ordered(true).await?.unwrap().id, promotion);
    worker.finish(&promotion, None).await?;
    assert_eq!(worker.next_ordered(true).await?.unwrap().id, later);
    assert!(admission.release_after_cleanup(first).await?);
    assert!(admission.cancel_waiting(waiting, [2; 32]).await?);
    worker.finish(&later, Some("test cleanup")).await?;
    drop(worker);
    for id in [upload, promotion, later] {
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id)
            .execute(&pool)
            .await?;
    }
    for id in [first, waiting] {
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn retirement_does_not_delete_live_or_inflight_uploads() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 2, 20, 120, "test-bucket").await?;
    let uploads =
        crate::loader::dedup::service::hot_uploads::HotUploads::open(pool.clone()).await?;
    let missing = uuid::Uuid::new_v4();
    assert!(admission.retire_abandoned(missing).await?);
    assert!(admission
        .register(missing, 1, [1; 32], &test_spec())
        .await
        .is_err());
    let waiting = uuid::Uuid::new_v4();
    admission
        .register(waiting, 1, [2; 32], &test_spec())
        .await?;
    assert!(!admission.retire_abandoned(waiting).await?);
    sqlx::query("UPDATE ow_hot_admission SET updated_at=CURRENT_TIMESTAMP(6)-INTERVAL 180 SECOND WHERE upload_id=?").bind(waiting.to_string()).execute(&pool).await?;
    assert!(admission.retire_abandoned(waiting).await?);
    assert!(admission
        .register(waiting, 1, [2; 32], &test_spec())
        .await
        .is_err());
    let active = uuid::Uuid::new_v4();
    admission.register(active, 1, [3; 32], &test_spec()).await?;
    admission.admit_next().await?;
    let attempt = uploads.begin(active, [3; 32], 1).await?;
    sqlx::query("UPDATE ow_hot_admission SET updated_at=CURRENT_TIMESTAMP(6)-INTERVAL 180 SECOND WHERE upload_id=?").bind(active.to_string()).execute(&pool).await?;
    assert!(!admission.retire_abandoned(active).await?);
    assert!(uploads.claim_cleanup(&attempt).await?);
    uploads.finish_cleanup(&attempt, true).await?;
    assert!(admission.retire_abandoned(active).await?);
    let queued = uuid::Uuid::new_v4();
    queue
        .enqueue_with_id(
            "archive/queued",
            "local/queued",
            &serde_json::json!({}),
            queued,
        )
        .await?;
    assert!(!admission.retire_abandoned(queued).await?);
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
        .bind(queued.to_string())
        .execute(&pool)
        .await?;
    let racing = uuid::Uuid::new_v4();
    let racing_spec = test_spec();
    let (registration, retirement) = tokio::join!(
        admission.register(racing, 1, [4; 32], &racing_spec),
        admission.retire_abandoned(racing)
    );
    match (registration, retirement?) {
        (Ok(()), false) => {
            assert!(admission.cancel_waiting(racing, [4; 32]).await?);
            assert!(admission.retire_abandoned(racing).await?);
        }
        (Err(error), true) => assert!(error.to_string().contains("cancelled")),
        result => panic!("admission and retirement disagreed: {result:?}"),
    }
    for id in [missing, waiting, active, racing] {
        sqlx::query("DELETE FROM ow_hot_cancelled WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn resources_can_use_space_left_by_waiting_archives_without_bypassing_their_own_queue(
) -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    let admission = HotAdmission::open(pool.clone(), 4, 10, 120, "test-bucket").await?;
    let archive = test_spec();
    let mut resource = test_spec();
    resource.operation = "put_file".into();
    let occupying = uuid::Uuid::new_v4();
    let large = uuid::Uuid::new_v4();
    let small_archive = uuid::Uuid::new_v4();
    let image = uuid::Uuid::new_v4();
    admission.register(occupying, 6, [1; 32], &archive).await?;
    assert_eq!(admission.admit_next().await?.unwrap().id, occupying);
    admission.register(large, 5, [2; 32], &archive).await?;
    admission
        .register(small_archive, 1, [3; 32], &archive)
        .await?;
    admission.register(image, 3, [4; 32], &resource).await?;
    assert_eq!(
        admission.status(large, [2; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 1 })
    );
    assert_eq!(
        admission.status(small_archive, [3; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 2 })
    );
    assert_eq!(
        admission.status(image, [4; 32]).await?,
        Some(AdmissionStatus::Waiting { position: 1 })
    );
    assert_eq!(admission.admit_next().await?.unwrap().id, image);
    assert!(
        admission.admit_next().await?.is_none(),
        "a later archive must not bypass its own queue"
    );
    admission.release_after_cleanup(occupying).await?;
    assert_eq!(admission.admit_next().await?.unwrap().id, large);
    assert_eq!(admission.admit_next().await?.unwrap().id, small_archive);
    for id in [occupying, large, small_archive, image] {
        admission.release_after_cleanup(id).await?;
        sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
            .bind(id.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn workers_claim_separate_lanes_without_overtaking_their_own_waiting_uploads(
) -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let db = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(db.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &db).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let admission = HotAdmission::open(pool.clone(), 2, 100, 120, "test-bucket").await?;
    let waiting_archive = uuid::Uuid::new_v4();
    admission
        .register(waiting_archive, 4, [1; 32], &test_spec())
        .await?;
    sqlx::query("UPDATE ow_hot_admission SET created_at=CURRENT_TIMESTAMP(6)-INTERVAL 2 SECOND WHERE upload_id=?")
        .bind(waiting_archive.to_string()).execute(&pool).await?;
    let image_id = uuid::Uuid::new_v4();
    let image = queue
        .enqueue_file(
            "put_file",
            "avatar/1.webp",
            "local/image",
            &serde_json::json!({}),
            image_id,
        )
        .await?;
    let (mut archives, mut resources) = queue
        .workers_for_storage("http://127.0.0.1:3900", "test-primary", "test-region")
        .await?;
    assert!(
        queue.worker().await.is_err(),
        "combined workers cannot run concurrently"
    );
    assert_eq!(resources.next_ordered(true).await?.unwrap().id, image);
    assert!(archives.next_ordered(true).await?.is_none());
    let archive = queue
        .enqueue_with_id(
            "archive/mods/1/main.zip",
            "local/archive",
            &serde_json::json!({}),
            waiting_archive,
        )
        .await?;
    assert_eq!(archives.next_ordered(true).await?.unwrap().id, archive);
    assert_eq!(queue.get(&image).await?.unwrap().status, "running");
    assert_eq!(queue.get(&archive).await?.unwrap().status, "running");
    // Recovering one domain must never reset the other domain's live job.
    resources.recover_interrupted().await?;
    assert_eq!(queue.get(&archive).await?.unwrap().status, "running");
    assert_eq!(queue.get(&image).await?.unwrap().status, "queued");
    assert_eq!(resources.next_ordered(true).await?.unwrap().id, image);
    archives.finish(&archive, Some("test cleanup")).await?;
    archives.shutdown().await?;
    assert!(
        queue.worker().await.is_err(),
        "combined worker must wait for the resource lane even after the archive lock is released"
    );
    resources.finish(&image, Some("test cleanup")).await?;
    resources.shutdown().await?;
    for id in [image, archive] {
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE id=?")
            .bind(id)
            .execute(&pool)
            .await?;
    }
    assert!(admission.cancel_waiting(waiting_archive, [1; 32]).await?);
    sqlx::query("DELETE FROM ow_hot_admission WHERE upload_id=?")
        .bind(waiting_archive.to_string())
        .execute(&pool)
        .await?;
    Ok(())
}
