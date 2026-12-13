use super::*;

static DATABASE_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn new_pack_intent_is_atomic_and_survives_reconnection() -> anyhow::Result<()> {
    let _database_guard = DATABASE_TEST.lock().await;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let intent = uuid::Uuid::new_v4();
    let contender = uuid::Uuid::new_v4();
    let pack = uuid::Uuid::new_v4();
    let mut digest = [0; 32];
    digest[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    assert!(try_reserve(&pool, intent, &[Resource::Chunk(digest)]).await?);
    let mut other_digest = [0; 32];
    other_digest[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let mut rejected = pool.begin().await?;
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',1,1,?)")
        .bind(pack.as_bytes().to_vec()).bind(format!("packs/{pack}").into_bytes())
        .bind(vec![0u8; 32]).execute(&mut *rejected).await?;
    assert!(
        register_new_pack(
            &mut rejected,
            intent,
            pack,
            &[PackChunk {
                digest: other_digest,
                plain_bytes: 1,
                offset: 0,
                stored_bytes: 1,
                references: 1
            }]
        )
        .await
        .is_err(),
        "pack must not contain a chunk owned by another operation"
    );
    rejected.rollback().await?;
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'pending',1,1,?)")
        .bind(pack.as_bytes().to_vec()).bind(format!("packs/{pack}").into_bytes())
        .bind(vec![0u8; 32]).execute(&mut *tx).await?;
    register_new_pack(
        &mut tx,
        intent,
        pack,
        &[PackChunk {
            digest,
            plain_bytes: 1,
            offset: 0,
            stored_bytes: 1,
            references: 1,
        }],
    )
    .await?;
    tx.commit().await?;
    pool.close().await;
    drop(queue);
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    assert!(!try_reserve(&pool, contender, &[Resource::Pack(*pack.as_bytes())]).await?);
    assert!(
        cancel(&pool, intent).await.is_err(),
        "an uncertain PUT cannot be cancelled"
    );
    let actions: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM ow_dedup_operation_packs WHERE intent_id=? AND pack_id=?",
    )
    .bind(intent.as_bytes().to_vec())
    .bind(pack.as_bytes().to_vec())
    .fetch_one(&pool)
    .await?;
    assert_eq!(actions, 1, "recovery must identify the exact new pack");
    let persisted: (Vec<u8>, u64, u32) = sqlx::query_as("SELECT digest,pack_offset,stored_bytes FROM ow_dedup_operation_pack_chunks WHERE pack_id=?")
        .bind(pack.as_bytes().to_vec()).fetch_one(&pool).await?;
    assert_eq!(persisted, (digest.to_vec(), 0, 1));
    assert!(
        mark_s3_complete(&pool, intent).await.is_err(),
        "an unverified pack must prevent completion"
    );
    mark_pack_sending(&pool, intent, pack).await?;
    mark_pack_verified(&pool, intent, pack, "readback").await?;
    let state: String =
        sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_dedup_packs WHERE id=?")
            .bind(pack.as_bytes().to_vec())
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        state, "uploaded",
        "confirmed pack must wait for archive publication"
    );
    mark_s3_complete(&pool, intent).await?;
    let mut tx = pool.begin().await?;
    finish(&mut tx, intent).await?;
    tx.commit().await?;
    sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
        .bind(pack.as_bytes().to_vec())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn existing_chunk_automatically_reserves_its_pack() -> anyhow::Result<()> {
    let _database_guard = DATABASE_TEST.lock().await;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let pack = uuid::Uuid::new_v4();
    let mut first_digest = [0; 32];
    first_digest[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let mut second_digest = [0; 32];
    second_digest[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    sqlx::query("INSERT INTO ow_dedup_packs (id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'committed',2,2,?)")
        .bind(pack.as_bytes().to_vec()).bind(format!("packs/{pack}").into_bytes())
        .bind(vec![0u8; 32]).execute(&pool).await?;
    for (offset, digest) in [first_digest, second_digest].into_iter().enumerate() {
        sqlx::query("INSERT INTO ow_dedup_chunks (digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) VALUES (?,1,?,?,1,1)")
            .bind(digest.to_vec()).bind(pack.as_bytes().to_vec()).bind(offset as u64)
            .execute(&pool).await?;
    }
    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    assert!(try_reserve(&pool, a, &[Resource::Chunk(first_digest)]).await?);
    assert!(!try_reserve(&pool, b, &[Resource::Pack(*pack.as_bytes())]).await?);
    assert!(
        !try_reserve(&pool, b, &[Resource::Chunk(second_digest)]).await?,
        "different chunks of the same pack still overlap"
    );
    cancel(&pool, a).await?;
    assert!(try_reserve(&pool, b, &[Resource::Chunk(second_digest)]).await?);
    cancel(&pool, b).await?;
    sqlx::query("DELETE FROM ow_dedup_chunks WHERE digest IN (?,?)")
        .bind(first_digest.to_vec())
        .bind(second_digest.to_vec())
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM ow_dedup_packs WHERE id=?")
        .bind(pack.as_bytes().to_vec())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn overlapping_chunks_or_packs_block_and_crash_intents_are_not_released() -> anyhow::Result<()>
{
    let _database_guard = DATABASE_TEST.lock().await;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let pack_a = Resource::Pack(*uuid::Uuid::new_v4().as_bytes());
    let pack_b = Resource::Pack(*uuid::Uuid::new_v4().as_bytes());
    let mut digest = [0; 32];
    digest[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let chunk_a = Resource::Chunk(digest);
    digest[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let chunk_b = Resource::Chunk(digest);
    let first = uuid::Uuid::new_v4();
    let second = uuid::Uuid::new_v4();
    let third = uuid::Uuid::new_v4();
    let fourth = uuid::Uuid::new_v4();

    assert!(try_reserve(&pool, first, &[chunk_a, pack_a]).await?);
    assert!(
        !try_reserve(&pool, second, &[chunk_b, pack_a]).await?,
        "same pack must conflict even for different chunks"
    );
    assert!(
        !try_reserve(&pool, third, &[chunk_a, pack_b]).await?,
        "same chunk must conflict even for different packs"
    );
    assert!(
        try_reserve(&pool, fourth, &[chunk_b, pack_b]).await?,
        "unrelated resources must proceed"
    );
    cancel(&pool, fourth).await?;

    // Dropping the connection or restarting the worker is not proof that an
    // already issued S3 delete failed: the intent must stay reserved.
    mark_s3_pending(&pool, first).await?;
    pool.close().await;
    drop(queue);
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    assert!(cancel(&pool, first).await.is_err());
    assert!(!try_reserve(&pool, second, &[chunk_a, pack_a]).await?);
    mark_s3_complete(&pool, first).await?;
    let mut tx = pool.begin().await?;
    finish(&mut tx, first).await?;
    tx.rollback().await?;
    assert!(
        !try_reserve(&pool, second, &[chunk_a, pack_a]).await?,
        "rolled-back metadata must retain locks"
    );
    let mut tx = pool.begin().await?;
    finish(&mut tx, first).await?;
    tx.commit().await?;
    assert!(try_reserve(&pool, second, &[chunk_a, pack_a]).await?);
    cancel(&pool, second).await?;
    Ok(())
}

#[tokio::test]
async fn racing_reservations_cannot_both_claim_same_resources() -> anyhow::Result<()> {
    let _database_guard = DATABASE_TEST.lock().await;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let pack = Resource::Pack(*uuid::Uuid::new_v4().as_bytes());
    let mut bytes = [0; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let chunk = Resource::Chunk(bytes);
    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    let a_resources = [chunk, pack];
    let b_resources = [pack, chunk];
    let (a_result, b_result) = tokio::join!(
        try_reserve(&pool, a, &a_resources),
        try_reserve(&pool, b, &b_resources),
    );
    let a_result = a_result?;
    let b_result = b_result?;
    assert_ne!(a_result, b_result, "exactly one competing intent must win");
    cancel(&pool, if a_result { a } else { b }).await?;
    Ok(())
}

#[tokio::test]
async fn conflict_after_multiple_insert_batches_rolls_back_every_resource() -> anyhow::Result<()> {
    let _database_guard = DATABASE_TEST.lock().await;
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: dedicated OW_DEDUP_TEST_DATABASE_URL is not set");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    let pack = Resource::Pack(*uuid::Uuid::new_v4().as_bytes());
    let holder = uuid::Uuid::new_v4();
    let rejected = uuid::Uuid::new_v4();
    let independent = uuid::Uuid::new_v4();
    let prefix = *uuid::Uuid::new_v4().as_bytes();
    let mut chunks = Vec::new();
    for i in 0u32..301 {
        let mut digest = [0; 32];
        digest[..16].copy_from_slice(&prefix);
        digest[16..20].copy_from_slice(&i.to_be_bytes());
        chunks.push(Resource::Chunk(digest));
    }
    assert!(try_reserve(&pool, holder, &[pack]).await?);
    let mut conflicting = chunks.clone();
    conflicting.push(pack);
    assert!(!try_reserve(&pool, rejected, &conflicting).await?);
    assert!(
        try_reserve(&pool, independent, &chunks).await?,
        "a rejected operation must not leave earlier batches locked"
    );
    cancel(&pool, independent).await?;
    cancel(&pool, holder).await?;
    Ok(())
}
