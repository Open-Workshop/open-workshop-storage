use super::*;
use crate::loader::dedup::experimental::{prepare_file, ChunkParams};
use crate::loader::dedup::queue::Queue;
use sha2::{Digest, Sha256};

#[test]
fn checkpoint_survives_drop_and_restart_without_bypassing_budget() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("ow-stage-checkpoint-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let budget = Arc::new(StagingBudget::new(8)?);
    let chunk = ChunkId([7; 32]);
    let mut spool = Staging::create_with_budget(&root, 8, 0, budget.clone())?;
    spool.put(chunk, 4, b"1234")?;
    let snapshot = spool.checkpoint()?;
    assert!(spool.put(ChunkId([8; 32]), 1, b"x").is_err());
    assert!(
        Staging::restore_checkpoint(&root, snapshot.clone(), 8, 0, budget.clone()).is_err(),
        "one checkpoint cannot be active twice"
    );
    let path = root.join(&snapshot.file_name);
    drop(spool);
    assert!(path.exists());
    let mut other = Staging::create_with_budget(&root, 8, 0, budget.clone())?;
    assert!(
        other.write_whole_file(b"12345").is_err(),
        "preserved bytes remain charged"
    );
    drop(other);
    let restarted = Arc::new(StagingBudget::new(8)?);
    restarted.account_checkpoint(&path, snapshot.bytes)?;
    let mut invalid = snapshot.clone();
    invalid.chunks[0].1.offset = 1;
    assert!(Staging::restore_checkpoint(&root, invalid, 8, 0, restarted.clone()).is_err());
    let mut restored = Staging::restore_checkpoint(&root, snapshot, 8, 0, restarted.clone())?;
    assert_eq!(restored.read_frame(chunk)?, b"1234");
    restored.release_checkpoint();
    drop(restored);
    assert!(!path.exists());
    let mut next = Staging::create_with_budget(&root, 8, 0, restarted)?;
    next.write_whole_file(b"12345678")?;
    drop(next);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[test]
fn budget_tracks_bytes_reserved_before_they_reach_disk() -> anyhow::Result<()> {
    let budget = StagingBudget::new(10)?;
    let root = std::env::temp_dir();
    budget.reserve(&root, 0, 6)?;
    {
        let usage = budget.usage.lock().unwrap();
        assert_eq!((usage.used, usage.pending), (6, 6));
    }
    budget.finish_write(6);
    {
        let usage = budget.usage.lock().unwrap();
        assert_eq!((usage.used, usage.pending), (6, 0));
    }
    budget.release(6, 0);
    {
        let usage = budget.usage.lock().unwrap();
        assert_eq!((usage.used, usage.pending), (0, 0));
    }
    Ok(())
}

#[test]
fn shared_budget_bounds_concurrent_spools_and_releases_after_drop() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("ow-stage-budget-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let budget = Arc::new(StagingBudget::new(10)?);
    let gate = Arc::new(std::sync::Barrier::new(3));
    let finish = Arc::new(std::sync::Barrier::new(3));
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut threads = Vec::new();
    for _ in 0..2 {
        let (root, budget, gate, finish, sender) = (
            root.clone(),
            budget.clone(),
            gate.clone(),
            finish.clone(),
            sender.clone(),
        );
        threads.push(std::thread::spawn(move || -> io::Result<()> {
            let mut spool = Staging::create_with_budget(&root, 10, 0, budget)?;
            gate.wait();
            let result = spool.write_whole_file(b"123456");
            sender.send(result.is_ok()).unwrap();
            finish.wait();
            Ok(())
        }));
    }
    gate.wait();
    assert_eq!(
        usize::from(receiver.recv()?) + usize::from(receiver.recv()?),
        1
    );
    finish.wait();
    for thread in threads {
        thread.join().unwrap()?;
    }
    let mut next = Staging::create_with_budget(&root, 10, 0, budget)?;
    next.write_whole_file(b"1234567890")?;
    drop(next);
    assert_eq!(std::fs::read_dir(&root)?.count(), 0);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[test]
fn whole_file_staging_obeys_limits_and_removes_spool() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("ow-whole-stage-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    {
        let mut staging = Staging::create(&root, 4)?;
        assert!(staging.write_whole_file(b"12345").is_err());
        let mut file = staging.write_whole_file(b"1234")?;
        let mut read = Vec::new();
        file.read_to_end(&mut read)?;
        assert_eq!(read, b"1234");
        assert!(staging.write_whole_file(b"more").is_err());
    }
    assert_eq!(std::fs::read_dir(&root)?.count(), 0);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[test]
fn exhausted_staging_and_disk_reserve_are_retryable() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("ow-stage-retry-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let budget = Arc::new(StagingBudget::new(1)?);
    let mut spool = Staging::create_with_budget(&root, 4, 0, budget)?;
    let budget_error = spool.write_whole_file(b"12").unwrap_err();
    assert!(crate::loader::dedup::service::is_backend_failure(
        &budget_error.into()
    ));
    let reserve_error = match Staging::create_with_reserve(&root, 4, u64::MAX) {
        Ok(_) => anyhow::bail!("disk reserve should prevent staging"),
        Err(error) => error,
    };
    assert!(crate::loader::dedup::service::is_backend_failure(
        &reserve_error.into()
    ));
    drop(spool);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn buffered_archive_budget_exhaustion_remains_retryable() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"));
    let queue = Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let root = std::env::temp_dir().join(format!("ow-buffered-budget-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let spool = Staging::create_with_budget(&root, 1024, 0, Arc::new(StagingBudget::new(1)?))?;
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let mut sink = BufferedStaging::new(spool, pool, runtime);
        let params = ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        };
        prepare_file(
            "test".into(),
            b"a fresh unique value".as_slice(),
            params,
            1,
            &mut sink,
        )?;
        let err = sink
            .finish()
            .expect_err("shared budget should prevent staging");
        assert!(crate::loader::dedup::service::is_backend_failure(
            &err.into()
        ));
        Ok(())
    })
    .await??;
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn batch_lookup_skips_existing_compression_and_keeps_new_data() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"), "dedicated test database required");
    let _queue = Queue::open(&url, &name).await?;
    let pool = MySqlPool::connect(&url).await?;
    let token = uuid::Uuid::new_v4().to_string();
    let known = format!("existing-content-{token}").into_bytes();
    let fresh = format!("new-content-{token}-0").into_bytes();
    let digest: [u8; 32] = Sha256::digest(&known).into();
    let pack = *uuid::Uuid::new_v4().as_bytes();
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'committed',1,1,?)")
        .bind(pack.to_vec()).bind(format!("test/{token}").into_bytes()).bind(vec![0u8; 32])
        .execute(&pool).await?;
    sqlx::query("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) VALUES (?,?,?,0,1,1)")
        .bind(digest.to_vec()).bind(known.len() as u32).bind(pack.to_vec())
        .execute(&pool).await?;
    let root = std::env::temp_dir().join(format!("ow-buffered-{token}"));
    std::fs::create_dir(&root)?;
    let staging = Staging::create(&root, 1024 * 1024)?;
    let runtime = tokio::runtime::Handle::current();
    let lookup_pool = pool.clone();
    let expected_known = known.clone();
    let result = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let mut sink = BufferedStaging::new(staging, lookup_pool, runtime);
        let params = ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        };
        let a = prepare_file("first".into(), known.as_slice(), params, 1, &mut sink)?;
        let b = prepare_file("same".into(), known.as_slice(), params, 1, &mut sink)?;
        let c = prepare_file("fresh".into(), fresh.as_slice(), params, 1, &mut sink)?;
        // Cross the batch boundary and ask for the known chunk again after
        // the first lookup has completed.
        for index in 1..130 {
            let value = format!("new-content-{token}-{index}");
            prepare_file(
                format!("fresh-{index}"),
                value.as_bytes(),
                params,
                1,
                &mut sink,
            )?;
        }
        prepare_file(
            "same-after-flush".into(),
            known.as_slice(),
            params,
            1,
            &mut sink,
        )?;
        sink.finish()?;
        let (mut staged, metrics) = sink.into_parts();
        assert_eq!(a.chunks, b.chunks);
        assert!(!staged.chunks().contains_key(&a.chunks[0].id));
        assert_eq!(staged.chunks().len(), 130);
        assert_eq!(
            zstd::bulk::decompress(&staged.read_frame(c.chunks[0].id)?, fresh.len())?,
            fresh
        );
        Ok(metrics)
    })
    .await??;
    assert_eq!(result.batches, 2);
    assert_eq!(result.chunks, 131);
    assert_eq!(result.existing_chunks, 1);
    assert_eq!(result.existing_plain_bytes, expected_known.len() as u64);
    sqlx::query("DELETE FROM ow_dedup_chunks WHERE digest=?")
        .bind(digest.to_vec())
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
        .bind(pack.to_vec())
        .execute(&pool)
        .await?;
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn lookup_failure_is_reported_as_database_failure() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"), "dedicated test database required");
    let pool = MySqlPool::connect(&url).await?;
    pool.close().await;
    let root = std::env::temp_dir().join(format!("ow-buffered-error-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let staging = Staging::create(&root, 1024 * 1024)?;
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let mut sink = BufferedStaging::new(staging, pool, runtime);
        let params = ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        };
        prepare_file("file".into(), b"contents".as_slice(), params, 1, &mut sink)?;
        let error = anyhow::Error::from(crate::loader::dedup::archive::ArchiveError::Prepare(
            crate::loader::dedup::experimental::PrepareError::Io(
                sink.finish().expect_err("closed pool must fail"),
            ),
        ));
        assert!(
            crate::loader::dedup::service::is_backend_failure(&error),
            "{error:#}"
        );
        Ok(())
    })
    .await??;
    std::fs::remove_dir(root)?;
    Ok(())
}
