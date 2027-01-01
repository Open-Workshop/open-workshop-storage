#![cfg(feature = "dedup-storage")]

use object_store::memory::InMemory;
use open_workshop_storage::loader::dedup::commit::{
    commit_archive, commit_batch, BatchItem, IngestMetrics,
};
use open_workshop_storage::loader::dedup::experimental::{
    prepare_file, ArchiveFile, ArchiveManifest, ChunkParams,
};
use open_workshop_storage::loader::dedup::queue::{
    operation_locks::{self, Resource},
    Queue,
};
use open_workshop_storage::loader::dedup::staging::Staging;
use sqlx::MySqlPool;

fn manifest(spool: &mut Staging, files: &[(&str, &[u8])]) -> anyhow::Result<ArchiveManifest> {
    let params = ChunkParams {
        min: 32768,
        average: 131072,
        max: 524288,
    };
    let mut result = ArchiveManifest {
        version: 4,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: Vec::new(),
        directories: Vec::new(),
        directory_metadata: Vec::new(),
        symlinks: Vec::new(),
    };
    for (name, data) in files {
        result.files.push(ArchiveFile {
            content: prepare_file((*name).into(), *data, params, 1, spool)?,
            unix_mode: 0o100644,
            mtime: [2026, 1, 1, 0, 0, 0],
            source_metrics: None,
        });
    }
    Ok(result)
}

#[tokio::test]
async fn batch_shares_one_pack_and_counts_references_per_archive() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"));
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let token = uuid::Uuid::new_v4().to_string();
    let root = std::env::temp_dir().join(format!("ow-batch-{token}"));
    std::fs::create_dir(&root)?;
    let store = InMemory::new();
    let existing = format!("existing-{token}");
    let shared = format!("shared-{token}");
    let unique1 = format!("unique-a-{token}");
    let unique2 = format!("unique-b-{token}");
    let mut worker = queue.worker().await?;
    let seed_id = queue
        .enqueue(
            &format!("batch/{token}/seed"),
            "seed.zip",
            &serde_json::json!({}),
        )
        .await?;
    let seed = worker.next().await?.unwrap();
    assert_eq!(seed.id, seed_id);
    let mut seed_spool = Staging::create(&root, 1024 * 1024)?;
    let seed_manifest = manifest(&mut seed_spool, &[("existing", existing.as_bytes())])?;
    let existing_id = seed_manifest.files[0].content.chunks[0].id;
    commit_archive(
        &mut worker,
        &store,
        &seed,
        &seed_manifest,
        [1; 32],
        1,
        &mut seed_spool,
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
    let id1 = queue
        .enqueue(
            &format!("batch/{token}/one"),
            "one.zip",
            &serde_json::json!({}),
        )
        .await?;
    let id2 = queue
        .enqueue(
            &format!("batch/{token}/two"),
            "two.zip",
            &serde_json::json!({}),
        )
        .await?;
    let job1 = worker.next().await?.unwrap();
    let job2 = worker.next().await?.unwrap();
    assert_eq!((&job1.id, &job2.id), (&id1, &id2));
    let mut spool1 = Staging::create(&root, 1024 * 1024)?;
    let mut spool2 = Staging::create(&root, 1024 * 1024)?;
    let m1 = manifest(
        &mut spool1,
        &[
            ("existing", existing.as_bytes()),
            ("shared", shared.as_bytes()),
            ("shared-again", shared.as_bytes()),
            ("unique", unique1.as_bytes()),
        ],
    )?;
    let m2 = manifest(
        &mut spool2,
        &[
            ("existing", existing.as_bytes()),
            ("shared", shared.as_bytes()),
            ("unique", unique2.as_bytes()),
        ],
    )?;
    let shared_id = m1.files[1].content.chunks[0].id;
    let metrics = IngestMetrics::new(
        std::time::Duration::from_secs(2),
        std::time::Duration::from_secs(1),
        open_workshop_storage::shared::dedup_response_layout::Settings::new(
            4, 4096, 1048576, 1048576,
        )?,
    )?;
    let metrics2 = IngestMetrics {
        writes: Default::default(),
        ..metrics.clone()
    };
    let mut items = [
        BatchItem {
            job: &job1,
            manifest: &m1,
            source_sha256: [2; 32],
            source_bytes: 12,
            spool: &mut spool1,
            metrics: &metrics,
        },
        BatchItem {
            job: &job2,
            manifest: &m2,
            source_sha256: [3; 32],
            source_bytes: 13,
            spool: &mut spool2,
            metrics: &metrics2,
        },
    ];
    // A competing archive can reserve a new shared chunk or an existing
    // pack. Neither conflict may publish even one of the two new archives.
    let pack_id: Vec<u8> = sqlx::query_scalar("SELECT pack_id FROM ow_dedup_chunks WHERE digest=?")
        .bind(existing_id.0.to_vec())
        .fetch_one(&db)
        .await?;
    let pack = uuid::Uuid::from_slice(&pack_id)?;
    for resource in [
        Resource::Chunk(shared_id.0),
        Resource::Pack(*pack.as_bytes()),
    ] {
        let owner = uuid::Uuid::new_v4();
        assert!(operation_locks::try_reserve(&db, owner, &[resource]).await?);
        let conflict = commit_batch(&mut worker, &store, &mut items, 1024 * 1024, 2).await;
        assert!(
            conflict.is_err(),
            "published despite a reservation on {resource:?}"
        );
        let published: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key IN (?,?)")
                .bind(job1.object_key.as_bytes())
                .bind(job2.object_key.as_bytes())
                .fetch_one(&db)
                .await?;
        assert_eq!(published, 0);
        operation_locks::cancel(&db, owner).await?;
    }
    commit_batch(&mut worker, &store, &mut items, 1024 * 1024, 2).await?;
    assert_eq!(queue.result(&id1).await?.unwrap()["source_bytes"], 12);
    assert_eq!(queue.result(&id2).await?.unwrap()["source_bytes"], 13);
    for (id, references) in [(existing_id, 3u64), (shared_id, 2u64)] {
        let actual: u64 =
            sqlx::query_scalar("SELECT reference_count FROM ow_dedup_chunks WHERE digest=?")
                .bind(id.0.to_vec())
                .fetch_one(&db)
                .await?;
        assert_eq!(actual, references);
    }
    let row: (u32,u32,u64) = sqlx::query_as("SELECT b.archives,b.packs,b.new_chunks FROM ow_dedup_batch_items i JOIN ow_dedup_batches b ON b.id=i.batch_id WHERE i.object_key=?")
        .bind(job2.object_key.as_bytes()).fetch_one(&db).await?;
    assert_eq!(row, (2, 1, 3));
    // A single physical pack contains both jobs and a shared frame.
    for (job, job_metrics) in [(&job1, &metrics), (&job2, &metrics2)] {
        let own: u64 =
            sqlx::query_scalar("SELECT new_stored_bytes FROM ow_dedup_archives WHERE object_key=?")
                .bind(job.object_key.as_bytes())
                .fetch_one(&db)
                .await?;
        let progress = job_metrics.writes.snapshot().unwrap();
        assert_eq!((progress.verified, progress.total), (own, own));
    }
    let reused: u64 = sqlx::query_scalar(
        "SELECT batch_reused_chunks FROM ow_dedup_batch_items WHERE object_key=?",
    )
    .bind(job2.object_key.as_bytes())
    .fetch_one(&db)
    .await?;
    assert_eq!(reused, 1);
    assert_eq!(queue.get(&id1).await?.unwrap().status, "complete");
    assert_eq!(queue.get(&id2).await?.unwrap().status, "complete");
    worker.shutdown().await?;
    drop((seed_spool, spool1, spool2));
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn corrupt_batch_does_not_publish_any_archive() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"));
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let token = uuid::Uuid::new_v4().to_string();
    let root = std::env::temp_dir().join(format!("ow-batch-bad-{token}"));
    let first = root.join("first");
    let second = root.join("second");
    std::fs::create_dir_all(&first)?;
    std::fs::create_dir(&second)?;
    let id1 = queue
        .enqueue(
            &format!("batch/{token}/one"),
            "one.zip",
            &serde_json::json!({}),
        )
        .await?;
    let id2 = queue
        .enqueue(
            &format!("batch/{token}/two"),
            "two.zip",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    let job1 = worker.next().await?.unwrap();
    let job2 = worker.next().await?.unwrap();
    assert_eq!((&job1.id, &job2.id), (&id1, &id2));
    let mut spool1 = Staging::create(&first, 1024 * 1024)?;
    let mut spool2 = Staging::create(&second, 1024 * 1024)?;
    let data1 = format!("one-{token}");
    let data2 = format!("two-{token}");
    let m1 = manifest(&mut spool1, &[("file", data1.as_bytes())])?;
    let m2 = manifest(&mut spool2, &[("file", data2.as_bytes())])?;
    let path = std::fs::read_dir(&second)?.next().unwrap()?.path();
    std::fs::write(path, b"corrupt")?;
    let metrics = IngestMetrics::new(
        std::time::Duration::from_secs(2),
        std::time::Duration::from_secs(1),
        open_workshop_storage::shared::dedup_response_layout::Settings::new(
            4, 4096, 1048576, 1048576,
        )?,
    )?;
    let mut items = [
        BatchItem {
            job: &job1,
            manifest: &m1,
            source_sha256: [1; 32],
            source_bytes: 1,
            spool: &mut spool1,
            metrics: &metrics,
        },
        BatchItem {
            job: &job2,
            manifest: &m2,
            source_sha256: [2; 32],
            source_bytes: 1,
            spool: &mut spool2,
            metrics: &metrics,
        },
    ];
    assert!(
        commit_batch(&mut worker, &InMemory::new(), &mut items, 1024 * 1024, 2)
            .await
            .is_err()
    );
    for job in [&job1, &job2] {
        assert_eq!(queue.get(&job.id).await?.unwrap().status, "running");
        assert!(queue.result(&job.id).await?.is_none());
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
                .bind(job.object_key.as_bytes())
                .fetch_one(&db)
                .await?;
        assert_eq!(count, 0);
        worker
            .finish(&job.id, Some("deliberate test failure"))
            .await?;
    }
    worker.shutdown().await?;
    drop((spool1, spool2));
    std::fs::remove_dir(first)?;
    std::fs::remove_dir(second)?;
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn failed_s3_batch_can_be_deferred_and_retried_without_partial_publish() -> anyhow::Result<()>
{
    use object_store::{aws::AmazonS3Builder, ClientOptions, RetryConfig};
    use std::{collections::HashSet, time::Duration};
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"));
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let before: HashSet<Vec<u8>> =
        sqlx::query_scalar("SELECT id FROM ow_dedup_packs WHERE state='pending'")
            .fetch_all(&db)
            .await?
            .into_iter()
            .collect();
    let token = uuid::Uuid::new_v4().to_string();
    let root = std::env::temp_dir().join(format!("ow-batch-s3-{token}"));
    std::fs::create_dir(&root)?;
    let id1 = queue
        .enqueue(
            &format!("batch/{token}/one"),
            "one.zip",
            &serde_json::json!({}),
        )
        .await?;
    let id2 = queue
        .enqueue(
            &format!("batch/{token}/two"),
            "two.zip",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    let job1 = worker.next().await?.unwrap();
    let job2 = worker.next().await?.unwrap();
    assert_eq!((&job1.id, &job2.id), (&id1, &id2));
    let mut spool1 = Staging::create(&root, 5 * 1024 * 1024)?;
    let mut spool2 = Staging::create(&root, 1024 * 1024)?;
    let mut state = u64::from_le_bytes(uuid::Uuid::new_v4().as_bytes()[..8].try_into()?);
    if state == 0 {
        state = 1;
    }
    let data1: Vec<u8> = (0..3 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let data2 = format!("two-{token}");
    let m1 = manifest(&mut spool1, &[("file", data1.as_slice())])?;
    let m2 = manifest(&mut spool2, &[("file", data2.as_bytes())])?;
    let mut metrics = IngestMetrics::new(
        std::time::Duration::from_secs(2),
        std::time::Duration::from_secs(1),
        open_workshop_storage::shared::dedup_response_layout::Settings::new(
            4, 4096, 1048576, 1048576,
        )?,
    )?;
    metrics.s3_put_retries_disabled = true;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    let offline = AmazonS3Builder::new()
        .with_endpoint(format!("http://127.0.0.1:{port}"))
        .with_bucket_name("test")
        .with_region("test")
        .with_access_key_id("test")
        .with_secret_access_key("test")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(Duration::from_secs(2)),
        )
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()?;
    let mut items = [
        BatchItem {
            job: &job1,
            manifest: &m1,
            source_sha256: [1; 32],
            source_bytes: 1,
            spool: &mut spool1,
            metrics: &metrics,
        },
        BatchItem {
            job: &job2,
            manifest: &m2,
            source_sha256: [2; 32],
            source_bytes: 1,
            spool: &mut spool2,
            metrics: &metrics,
        },
    ];
    let error = commit_batch(&mut worker, &offline, &mut items, 1024 * 1024, 2)
        .await
        .unwrap_err();
    assert!(error.chain().any(|e| e.is::<object_store::Error>()));
    for job in [&job1, &job2] {
        assert_eq!(queue.get(&job.id).await?.unwrap().status, "running");
        assert!(queue.result(&job.id).await?.is_none());
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_archives WHERE object_key=?")
                .bind(job.object_key.as_bytes())
                .fetch_one(&db)
                .await?;
        assert_eq!(count, 0);
        worker.defer(&job.id, "temporary S3 failure").await?;
    }
    let after: HashSet<Vec<u8>> =
        sqlx::query_scalar("SELECT id FROM ow_dedup_packs WHERE state='pending'")
            .fetch_all(&db)
            .await?
            .into_iter()
            .collect();
    let created: Vec<_> = after.difference(&before).cloned().collect();
    assert_eq!(
        created.len(),
        2,
        "both in-flight packs must be tracked before the S3 failure"
    );
    let first = worker.next().await?.unwrap();
    let group = worker
        .claim_resume_group(&first)
        .await?
        .expect("interrupted batch has an intent");
    assert_eq!(
        group.iter().map(|job| &job.id).collect::<Vec<_>>(),
        vec![&id1, &id2]
    );
    let retried1 = &group[0];
    let retried2 = &group[1];
    let mut retry_items = [
        BatchItem {
            job: retried1,
            manifest: &m1,
            source_sha256: [1; 32],
            source_bytes: 1,
            spool: &mut spool1,
            metrics: &metrics,
        },
        BatchItem {
            job: retried2,
            manifest: &m2,
            source_sha256: [2; 32],
            source_bytes: 1,
            spool: &mut spool2,
            metrics: &metrics,
        },
    ];
    commit_batch(
        &mut worker,
        &InMemory::new(),
        &mut retry_items,
        1024 * 1024,
        2,
    )
    .await?;
    for job in [retried1, retried2] {
        let states:Vec<String> = sqlx::query_scalar("SELECT CAST(status AS CHAR) FROM ow_dedup_job_attempts WHERE job_id=? ORDER BY attempt")
            .bind(&job.id).fetch_all(&db).await?;
        assert_eq!(states, ["deferred", "complete"]);
    }
    worker.shutdown().await?;
    // Only the specific pending test packs created against the closed port.
    for id in created {
        sqlx::query("DELETE FROM ow_dedup_packs WHERE id=? AND state='pending'")
            .bind(id)
            .execute(&db)
            .await?;
    }
    drop((spool1, spool2));
    std::fs::remove_dir(root)?;
    Ok(())
}
