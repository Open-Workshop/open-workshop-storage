use super::*;
use crate::loader::dedup::queue::{operation_locks, Queue};
use object_store::memory::InMemory;

#[tokio::test]
async fn recovery_keeps_uncertain_and_uploaded_packs_for_resume() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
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
    let mut worker = queue.worker().await?;
    let reserved = uuid::Uuid::new_v4();
    let uncertain = uuid::Uuid::new_v4();
    let complete = uuid::Uuid::new_v4();
    let candidate = uuid::Uuid::new_v4();
    let mut a = [0; 32];
    a[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let mut b = [0; 32];
    b[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let mut c = [0; 32];
    c[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    use operation_locks::Resource;
    assert!(operation_locks::try_reserve(&pool, reserved, &[Resource::Chunk(a)]).await?);
    assert!(operation_locks::try_reserve(&pool, uncertain, &[Resource::Chunk(b)]).await?);
    operation_locks::mark_s3_pending(&pool, uncertain).await?;
    assert!(operation_locks::try_reserve(&pool, complete, &[Resource::Chunk(c)]).await?);
    let pack = uuid::Uuid::new_v4();
    let key = format!("packs/{pack}");
    let store = InMemory::new();
    store
        .put(&Path::from(key.clone()), Bytes::from_static(b"pack").into())
        .await?;
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',4,1,?)")
        .bind(pack.as_bytes().to_vec()).bind(key.as_bytes()).bind(vec![0u8;32])
        .execute(&mut *tx).await?;
    operation_locks::register_new_pack(
        &mut tx,
        complete,
        pack,
        &[operation_locks::PackChunk {
            digest: c,
            plain_bytes: 4,
            offset: 0,
            stored_bytes: 4,
            references: 1,
        }],
    )
    .await?;
    tx.commit().await?;
    operation_locks::mark_pack_sending(&pool, complete, pack).await?;
    operation_locks::mark_pack_verified(&pool, complete, pack, "readback").await?;
    operation_locks::mark_s3_complete(&pool, complete).await?;

    assert_eq!(reconcile_interrupted_intents(&mut worker, 10).await?, 1);
    assert!(store.get(&Path::from(key.clone())).await.is_ok());
    let state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_packs WHERE id=?")
            .bind(pack.as_bytes().to_vec())
            .fetch_one(&pool)
            .await?;
    assert_eq!(state, "uploaded");
    assert!(!operation_locks::try_reserve(&pool, candidate, &[Resource::Chunk(c)]).await?);
    assert!(!operation_locks::try_reserve(&pool, candidate, &[Resource::Chunk(b)]).await?);

    // Test cleanup touches only the objects and intents created above.
    store.delete(&Path::from(key)).await?;
    let mut tx = pool.begin().await?;
    operation_locks::finish(&mut tx, complete).await?;
    sqlx::query("DELETE FROM ow_dedup_packs WHERE id=? AND state='uploaded'")
        .bind(pack.as_bytes().to_vec())
        .execute(&mut *tx)
        .await?;
    operation_locks::mark_s3_complete(&pool, uncertain).await?;
    operation_locks::finish(&mut tx, uncertain).await?;
    tx.commit().await?;
    worker.shutdown().await?;
    Ok(())
}
