use super::*;
use crate::loader::dedup::experimental::{prepare_file, ChunkParams};
use crate::loader::dedup::queue::Queue;
use sha2::{Digest, Sha256};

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
