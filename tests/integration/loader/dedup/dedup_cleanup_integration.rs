#![cfg(feature = "dedup-storage")]

use bytes::Bytes;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use open_workshop_storage::loader::dedup::commit::cleanup_abandoned_packs;
use open_workshop_storage::loader::dedup::queue::Queue;
use sqlx::MySqlPool;

#[tokio::test]
async fn cleanup_removes_only_old_unreferenced_generated_packs() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    assert!(name.ends_with("_test"), "dedicated test database required");
    let queue = Queue::open(&url, &name).await?;
    let db = MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let store = InMemory::new();
    let ids: Vec<_> = (0..4).map(|_| uuid::Uuid::new_v4()).collect();
    let keys: Vec<_> = ids.iter().map(|id| format!("packs/{id}")).collect();
    for (index, id) in ids.iter().enumerate() {
        let state = if index == 2 { "committed" } else { "pending" };
        let age = if index == 1 { 0u32 } else { 2u32 };
        sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256,created_at) VALUES (?,?,?,4,1,?,CURRENT_TIMESTAMP()-INTERVAL ? DAY)")
            .bind(id.as_bytes().to_vec()).bind(keys[index].as_bytes()).bind(state)
            .bind(vec![0u8;32]).bind(age).execute(&db).await?;
        store
            .put(
                &Path::from(keys[index].as_str()),
                Bytes::from_static(b"data").into(),
            )
            .await?;
    }
    // A malformed pending row with an actual reference must never be removed.
    let digest = uuid::Uuid::new_v4().as_u128().to_be_bytes().repeat(2);
    sqlx::query("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) VALUES (?,4,?,0,4,1)")
        .bind(&digest).bind(ids[3].as_bytes().to_vec()).execute(&db).await?;
    let mut worker = queue.worker().await?;
    assert_eq!(
        cleanup_abandoned_packs(&mut worker, &store, 86_400, 10).await?,
        1
    );
    assert!(store.get(&Path::from(keys[0].as_str())).await.is_err());
    for key in &keys[1..] {
        assert!(store.get(&Path::from(key.as_str())).await.is_ok());
    }
    assert_eq!(
        cleanup_abandoned_packs(&mut worker, &store, 86_400, 10).await?,
        0
    );
    assert!(cleanup_abandoned_packs(&mut worker, &store, 60, 10)
        .await
        .is_err());
    worker.shutdown().await?;
    sqlx::query("DELETE FROM ow_dedup_chunks WHERE digest=?")
        .bind(digest)
        .execute(&db)
        .await?;
    for id in &ids[1..] {
        sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
            .bind(id.as_bytes().to_vec())
            .execute(&db)
            .await?;
    }
    Ok(())
}
