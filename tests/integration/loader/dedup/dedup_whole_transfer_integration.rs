#![cfg(feature = "dedup-storage")]

use object_store::{
    aws::AmazonS3Builder, path::Path, prefix::PrefixStore, ClientOptions, ObjectStoreExt,
};
use open_workshop_storage::loader::dedup::queue::Queue;
use open_workshop_storage::loader::dedup::whole::{
    delete_file, publish_version, record_multipart, register_version,
};
use open_workshop_storage::loader::dedup::whole_transfer::{
    cleanup_abandoned_files, recover_multiparts, upload_verified,
};
use sha2::{Digest, Sha256};

/// Explicit opt-in; the test owns one unique prefix in a designated bucket.
#[tokio::test]
async fn whole_files_are_streamed_verified_and_published() -> anyhow::Result<()> {
    if std::env::var("OW_WHOLE_S3_TEST").as_deref() != Ok("1") {
        return Ok(());
    }
    let url = std::env::var("OW_DEDUP_TEST_DATABASE_URL")?;
    let dbname = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(dbname.ends_with("_test"));
    let endpoint = std::env::var("AWS_ENDPOINT_URL")?;
    let remote = std::env::var("OW_WHOLE_REMOTE_S3").as_deref() == Ok("1");
    assert_eq!(
        endpoint,
        if remote {
            "https://s3.buckets.ru"
        } else {
            "http://127.0.0.1:3900"
        }
    );
    let bucket_name = std::env::var("GARAGE_DEFAULT_BUCKET")?;
    let access = std::env::var("GARAGE_DEFAULT_ACCESS_KEY")?;
    let secret = std::env::var("GARAGE_DEFAULT_SECRET_KEY")?;
    let region = std::env::var("AWS_DEFAULT_REGION").unwrap_or_else(|_| "garage".into());
    let token = if remote {
        uuid::Uuid::parse_str(&std::env::var("OW_WHOLE_TEST_RUN")?)?
    } else {
        uuid::Uuid::new_v4()
    };
    let prefix = format!("__ow_probe__/whole-{token}");
    let base = AmazonS3Builder::new()
        .with_endpoint(&endpoint)
        .with_bucket_name(&bucket_name)
        .with_region(&region)
        .with_access_key_id(&access)
        .with_secret_access_key(&secret)
        .with_client_options(ClientOptions::new().with_timeout(std::time::Duration::from_secs(120)))
        .with_allow_http(!remote)
        .with_virtual_hosted_style_request(false)
        .build()?;
    let store = PrefixStore::new(base, prefix.as_str());
    let credentials = s3::creds::Credentials::new(Some(&access), Some(&secret), None, None, None)?;
    let bucket = s3::Bucket::new(
        &bucket_name,
        s3::Region::Custom { region, endpoint },
        credentials,
    )?
    .with_path_style()
    .with_request_timeout(std::time::Duration::from_secs(90))?;
    let queue = Queue::open(&url, &dbname).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    // Production has a separate disk watchdog. A remote S3 test can run
    // longer than its freshness window, so keep the isolated test database's
    // heartbeat fresh for the lifetime of this test runtime as well.
    let watchdog_db = db.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
        loop {
            tick.tick().await;
            if let Err(error) = sqlx::query(
                "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
            )
            .execute(&watchdog_db)
            .await
            {
                eprintln!("test watchdog update failed: {error}");
            }
        }
    });
    let mut worker = queue.worker().await?;
    let root = std::env::temp_dir().join(format!("ow-whole-transfer-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    for (index, size) in [0usize, 4096, 8 * 1024 * 1024 + 123]
        .into_iter()
        .enumerate()
    {
        let key = format!("whole-transfer-test/{}/{}", uuid::Uuid::new_v4(), index);
        let request = uuid::Uuid::new_v4();
        let job_id = queue
            .enqueue_file("put_file", &key, "source", &serde_json::json!({}), request)
            .await?;
        let job = worker.next().await?.expect("queued file");
        assert_eq!(job.id, job_id);
        let id = uuid::Uuid::new_v4();
        let mut state = u64::from_le_bytes(id.as_bytes()[..8].try_into()?);
        let data: Vec<u8> = (0..size)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let hash: [u8; 32] = Sha256::digest(&data).into();
        let source = root.join(format!("{index}.bin"));
        std::fs::write(&source, &data)?;
        register_version(
            &mut worker,
            &job,
            id,
            size as u64,
            hash,
            Some("application/octet-stream"),
        )
        .await?;
        let wrong_hash = [0u8; 32];
        assert!(upload_verified(
            &mut worker,
            &job,
            id,
            std::fs::File::open(&source)?,
            size as u64,
            wrong_hash,
            Some(17),
            "application/octet-stream",
            &bucket,
            &store,
            &prefix
        )
        .await
        .is_err());
        if size == 4096 {
            let mut changed = data.clone();
            changed[0] ^= 1;
            std::fs::write(&source, &changed)?;
            assert!(
                upload_verified(
                    &mut worker,
                    &job,
                    id,
                    std::fs::File::open(&source)?,
                    size as u64,
                    hash,
                    Some(17),
                    "application/octet-stream",
                    &bucket,
                    &store,
                    &prefix
                )
                .await
                .is_err(),
                "changed source must never be published"
            );
            std::fs::write(&source, &data)?;
        }
        let metrics = upload_verified(
            &mut worker,
            &job,
            id,
            std::fs::File::open(&source)?,
            size as u64,
            hash,
            Some(17),
            "application/octet-stream",
            &bucket,
            &store,
            &prefix,
        )
        .await?;
        assert_eq!(metrics.source_bytes, size as u64);
        assert_eq!(metrics.parts, if size > 8 * 1024 * 1024 { 2 } else { 0 });
        let persisted = sqlx::query_as::<_, (u32,u64,Option<u64>)>("SELECT part_count,source_bytes,source_hash_ms FROM ow_dedup_file_metrics WHERE version_id=?")
            .bind(id.as_bytes().to_vec()).fetch_one(&db).await?;
        assert_eq!(persisted, (metrics.parts, size as u64, Some(17)));
        publish_version(&mut worker, &job, id).await?;
        assert_eq!(queue.get(&job_id).await?.unwrap().status, "complete");
        let object = Path::from(format!("objects/{id}"));
        assert_eq!(
            store.get(&object).await?.bytes().await?.as_ref(),
            data.as_slice()
        );
        let delete_id = queue
            .enqueue_file(
                "delete_file",
                &key,
                "",
                &serde_json::json!({}),
                uuid::Uuid::new_v4(),
            )
            .await?;
        let delete = worker.next().await?.unwrap();
        assert_eq!(delete.id, delete_id);
        assert!(delete_file(&mut worker, &delete, &store).await?);
        assert!(
            store.get(&object).await.is_err(),
            "deleted file remains in S3"
        );
        sqlx::query("DELETE FROM ow_dedup_file_versions WHERE id=? AND state='retired'")
            .bind(id.as_bytes().to_vec())
            .execute(&db)
            .await?;
        sqlx::query("DELETE FROM ow_dedup_jobs WHERE object_key=?")
            .bind(key.as_bytes())
            .execute(&db)
            .await?;
        std::fs::remove_file(source)?;
    }
    let key = format!("whole-transfer-test/recovery-{}", uuid::Uuid::new_v4());
    let job_id = queue
        .enqueue_file(
            "put_file",
            &key,
            "source",
            &serde_json::json!({}),
            uuid::Uuid::new_v4(),
        )
        .await?;
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, job_id);
    let id = uuid::Uuid::new_v4();
    register_version(
        &mut worker,
        &job,
        id,
        8 * 1024 * 1024,
        [7; 32],
        Some("application/octet-stream"),
    )
    .await?;
    let physical = format!("{prefix}/objects/{id}");
    let initiated = bucket
        .initiate_multipart_upload(&physical, "application/octet-stream")
        .await?;
    record_multipart(&mut worker, &job, id, &initiated.upload_id).await?;
    bucket
        .put_multipart_chunk(
            vec![7; 8 * 1024 * 1024],
            &physical,
            1,
            &initiated.upload_id,
            "application/octet-stream",
        )
        .await?;
    worker.defer(&job.id, "simulated restart").await?;
    sqlx::query("UPDATE ow_dedup_file_versions SET created_at=CURRENT_TIMESTAMP()-INTERVAL 2 DAY WHERE id=?")
        .bind(id.as_bytes().to_vec()).execute(&db).await?;
    assert_eq!(
        cleanup_abandoned_files(&mut worker, &store, 86400, 10).await?,
        0,
        "an un-aborted multipart cannot be cleaned as an object"
    );
    assert_eq!(
        recover_multiparts(&mut worker, &bucket, &prefix, 10).await?,
        1
    );
    assert_eq!(
        recover_multiparts(&mut worker, &bucket, &prefix, 10).await?,
        0
    );
    assert!(
        bucket
            .put_multipart_chunk(
                vec![1; 8 * 1024 * 1024],
                &physical,
                2,
                &initiated.upload_id,
                "application/octet-stream"
            )
            .await
            .is_err(),
        "aborted upload cannot accept new parts"
    );
    assert_eq!(
        cleanup_abandoned_files(&mut worker, &store, 86400, 10).await?,
        1
    );
    let retried = worker.next().await?.unwrap();
    assert_eq!(retried.id, job_id);
    let already_aborted_id = uuid::Uuid::new_v4();
    register_version(
        &mut worker,
        &retried,
        already_aborted_id,
        0,
        [0; 32],
        Some("application/octet-stream"),
    )
    .await?;
    let second_key = format!("{prefix}/objects/{already_aborted_id}");
    let second = bucket
        .initiate_multipart_upload(&second_key, "application/octet-stream")
        .await?;
    record_multipart(&mut worker, &retried, already_aborted_id, &second.upload_id).await?;
    bucket.abort_upload(&second_key, &second.upload_id).await?;
    worker.defer(&retried.id, "abort response lost").await?;
    assert_eq!(
        recover_multiparts(&mut worker, &bucket, &prefix, 10).await?,
        1,
        "already aborted upload is recoverable"
    );
    let retried = worker.next().await?.unwrap();
    worker
        .finish(&retried.id, Some("recovery test complete"))
        .await?;
    sqlx::query("DELETE FROM ow_dedup_file_versions WHERE id=? AND state='pending'")
        .bind(already_aborted_id.as_bytes().to_vec())
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_jobs WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&db)
        .await?;
    worker.shutdown().await?;
    std::fs::remove_dir(root)?;
    Ok(())
}
