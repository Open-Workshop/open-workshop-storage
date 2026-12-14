//! Requires an isolated local MySQL database named exactly
//! ow_dedup_manifest_reader_test_20261214 and explicit OW_TEST_MYSQL_URL.

use std::time::Duration;

use anyhow::Result;
use open_workshop_storage::{
    loader::dedup::queue::Queue,
    shared::manifest_readers::{self, Acquisition},
};
use sqlx::MySqlPool;

#[tokio::test]
async fn retirement_blocks_new_readers_and_expired_readers_cannot_revive() -> Result<()> {
    let Ok(url) = std::env::var("OW_TEST_MYSQL_URL") else {
        eprintln!("skipped: OW_TEST_MYSQL_URL is not set");
        return Ok(());
    };
    anyhow::ensure!(
        url.contains("@127.0.0.1:") && url.ends_with("/ow_dedup_manifest_reader_test_20261214"),
        "refusing non-isolated MySQL target"
    );
    let queue = Queue::open(&url, "ow_dedup_manifest_reader_test_20261214").await?;
    let pool = MySqlPool::connect(&url).await?;
    let key = format!("archive/mods/42/{}.zip", uuid::Uuid::new_v4());
    sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,JSON_OBJECT(),0,17,0,0,0,0,0,0)")
        .bind(key.as_bytes()).bind([3u8;32].as_slice()).bind(b"fixture".as_slice()).execute(&pool).await?;
    // A transaction may already have a repeatable-read snapshot before a
    // new download is admitted. Deletion must still see that live reader.
    let mut snapshot = pool.begin().await?;
    let _: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_manifest_readers")
        .fetch_one(&mut *snapshot)
        .await?;
    let first = manifest_readers::acquire(&pool, &key, Duration::from_secs(30), 1024).await?;
    assert!(
        manifest_readers::readers_remain(&mut snapshot, &key).await?,
        "a pre-existing snapshot must not hide a new reader"
    );
    snapshot.commit().await?;
    let Acquisition::Active(first) = first else {
        anyhow::bail!("initial reader was not admitted")
    };
    assert_eq!(first.manifest, b"fixture");
    assert_eq!(first.logical_bytes, 17);
    let id = queue.enqueue_delete(&key, uuid::Uuid::new_v4()).await?;
    let mut tx = pool.begin().await?;
    assert!(manifest_readers::mark_retiring(&mut tx, &key, &id).await?);
    tx.commit().await?;
    assert!(matches!(
        manifest_readers::acquire(&pool, &key, Duration::from_secs(30), 1024).await?,
        Acquisition::Retiring
    ));
    let mut tx = pool.begin().await?;
    assert!(manifest_readers::readers_remain(&mut tx, &key).await?);
    tx.commit().await?;
    // A permanently failed delete job must not hide an archive indefinitely.
    sqlx::query("UPDATE ow_dedup_jobs SET status='failed' WHERE id=?")
        .bind(&id)
        .execute(&pool)
        .await?;
    let Acquisition::Active(second) =
        manifest_readers::acquire(&pool, &key, Duration::from_secs(30), 1024).await?
    else {
        anyhow::bail!("failed deletion still blocks readers")
    };
    sqlx::query("UPDATE ow_dedup_jobs SET status='queued' WHERE id=?")
        .bind(&id)
        .execute(&pool)
        .await?;
    manifest_readers::release(&pool, first.lease).await?;
    sqlx::query("UPDATE ow_dedup_manifest_readers SET expires_at=TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP(6)) WHERE object_key=?")
        .bind(key.as_bytes()).execute(&pool).await?;
    let mut lease = second.lease;
    assert!(!manifest_readers::renew(&pool, &mut lease, Duration::from_secs(30)).await?);
    assert!(manifest_readers::purge_expired(&pool, 100).await? >= 1);
    let remaining: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_manifest_readers WHERE object_key=?")
            .bind(key.as_bytes())
            .fetch_one(&pool)
            .await?;
    assert_eq!(remaining, 0, "expired lease should be cleaned");
    let mut tx = pool.begin().await?;
    assert!(!manifest_readers::readers_remain(&mut tx, &key).await?);
    sqlx::query("DELETE FROM ow_dedup_archives WHERE object_key=?")
        .bind(key.as_bytes())
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(matches!(
        manifest_readers::acquire(&pool, &key, Duration::from_secs(30), 1024).await?,
        Acquisition::Missing
    ));

    let race_key = format!("archive/mods/43/{}.zip", uuid::Uuid::new_v4());
    sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,JSON_OBJECT(),0,17,0,0,0,0,0,0)")
        .bind(race_key.as_bytes()).bind([4u8;32].as_slice()).bind(b"fixture".as_slice()).execute(&pool).await?;
    let race_job = queue
        .enqueue_delete(&race_key, uuid::Uuid::new_v4())
        .await?;
    // Reproduce the instant immediately before a deletion marks the archive.
    sqlx::query("DELETE FROM ow_dedup_manifest_retirements WHERE object_key=?")
        .bind(race_key.as_bytes())
        .execute(&pool)
        .await?;
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let read = {
        let pool = pool.clone();
        let key = race_key.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            manifest_readers::acquire(&pool, &key, Duration::from_secs(30), 1024).await
        })
    };
    let retirement = {
        let pool = pool.clone();
        let key = race_key.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            let mut tx = pool.begin().await?;
            manifest_readers::mark_retiring(&mut tx, &key, &race_job).await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        })
    };
    let race_result = read.await??;
    retirement.await??;
    assert!(matches!(
        manifest_readers::acquire(&pool, &race_key, Duration::from_secs(30), 1024).await?,
        Acquisition::Retiring
    ));
    let mut tx = pool.begin().await?;
    let remains = manifest_readers::readers_remain(&mut tx, &race_key).await?;
    tx.commit().await?;
    match race_result {
        Acquisition::Active(reader) => {
            assert!(
                remains,
                "an admitted racing reader must block final deletion"
            );
            manifest_readers::release(&pool, reader.lease).await?;
        }
        Acquisition::Retiring => assert!(!remains),
        Acquisition::Missing => anyhow::bail!("racing archive unexpectedly disappeared"),
    }

    let heartbeat_key = format!("archive/mods/44/{}.zip", uuid::Uuid::new_v4());
    sqlx::query("INSERT INTO ow_dedup_archives (object_key,source_sha256,manifest,attributes,source_bytes,logical_bytes,file_count,chunk_occurrences,distinct_chunks,new_chunks,new_plain_bytes,new_stored_bytes) VALUES (?,?,?,JSON_OBJECT(),0,17,0,0,0,0,0,0)")
        .bind(heartbeat_key.as_bytes()).bind([5u8;32].as_slice()).bind(b"fixture".as_slice()).execute(&pool).await?;
    let Acquisition::Active(heartbeat) =
        manifest_readers::acquire(&pool, &heartbeat_key, Duration::from_secs(3), 1024).await?
    else {
        anyhow::bail!("heartbeat reader was not admitted")
    };
    let guard = open_workshop_storage::distributor::dedup::manifest_lease::ManifestLease::start(
        pool.clone(),
        heartbeat.lease,
        Duration::from_secs(3),
        Duration::from_secs(1),
        Duration::from_secs(10),
    )?;
    guard
        .while_valid(tokio::time::sleep(Duration::from_millis(3300)))
        .await?;
    sqlx::query("UPDATE ow_dedup_manifest_readers SET expires_at=TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP(6)) WHERE object_key=?")
        .bind(heartbeat_key.as_bytes()).execute(&pool).await?;
    assert!(
        guard
            .while_valid(tokio::time::sleep(Duration::from_secs(5)))
            .await
            .is_err(),
        "stream must stop after lease loss"
    );
    drop(guard);
    let Acquisition::Active(idle) =
        manifest_readers::acquire(&pool, &heartbeat_key, Duration::from_secs(3), 1024).await?
    else {
        anyhow::bail!("idle reader was not admitted")
    };
    let guard = open_workshop_storage::distributor::dedup::manifest_lease::ManifestLease::start(
        pool.clone(),
        idle.lease,
        Duration::from_secs(3),
        Duration::from_secs(1),
        Duration::from_secs(3),
    )?;
    assert!(
        guard
            .while_valid(tokio::time::sleep(Duration::from_secs(6)))
            .await
            .is_err(),
        "reader without progress must not block removal indefinitely"
    );
    guard.finish().await?;
    Ok(())
}
