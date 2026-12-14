//! Requires an isolated MySQL database in OW_HOT_POPULARITY_TEST_DATABASE_URL.
use bytes::Bytes;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use open_workshop_storage::distributor::dedup::{hot_cache::HotCache, hot_settings::HotSettings};
use open_workshop_storage::distributor::dedup::{
    hot_pack::SourceRange, hot_popularity::Popularity,
};
use sqlx::mysql::MySqlPoolOptions;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn demand_survives_restart_and_stays_within_its_database_limit() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_HOT_POPULARITY_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_HOT_POPULARITY_TEST_DATABASE_URL is not configured");
        return Ok(());
    };
    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    let id = uuid::Uuid::new_v4();
    let source = SourceRange {
        object_key: "pack/a".into(),
        offset: 0,
        length: 10,
    };
    let other = SourceRange {
        object_key: "pack/b".into(),
        offset: 0,
        length: 10,
    };
    let third = SourceRange {
        object_key: "pack/c".into(),
        offset: 0,
        length: 10,
    };
    assert!(
        Popularity::new(pool.clone(), id, 0, 3, Duration::from_secs(60))
            .await
            .is_err()
    );
    let first = Popularity::new(pool.clone(), id, 2, 3, Duration::from_secs(60)).await?;
    assert!(first
        .observe_many(std::slice::from_ref(&source))
        .await?
        .is_empty());
    assert!(first
        .observe_many(std::slice::from_ref(&source))
        .await?
        .is_empty());
    drop(first);
    let after_restart = Popularity::new(pool.clone(), id, 2, 3, Duration::from_secs(60)).await?;
    assert_eq!(
        after_restart
            .observe_many(std::slice::from_ref(&source))
            .await?,
        vec![source.clone()]
    );
    after_restart.observe_many(&[other, third]).await?;
    let count: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM ow_hot_cache_popularity WHERE cache_id=?",
    )
    .bind(id.as_bytes().as_slice())
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, 2);
    sqlx::query("DELETE FROM ow_hot_cache_popularity WHERE cache_id=?")
        .bind(id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn worker_promotes_batched_demand_using_the_database() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_HOT_POPULARITY_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_HOT_POPULARITY_TEST_DATABASE_URL is not configured");
        return Ok(());
    };
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await?;
    let cold = Arc::new(InMemory::new());
    cold.put(&Path::from("pack/a"), Bytes::from_static(b"abcdef").into())
        .await?;
    let hot = Arc::new(InMemory::new());
    let id = uuid::Uuid::new_v4();
    let database_name: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await?;
    let settings = HotSettings {
        cache_id: id,
        database_url: url,
        database_name,
        database_connections: 4,
        endpoint: "http://127.0.0.1:3904".into(),
        bucket: "test-hot".into(),
        prefix: Path::from(format!("test/{id}")),
        region: "test".into(),
        access_key: "test".into(),
        secret_key: "test".into(),
        max_bytes: 64,
        max_pack_bytes: 64,
        max_pack_entries: 4,
        max_index_entries: 16,
        max_hits_per_range: 4,
        promotion_threshold: 2,
        popularity_window_seconds: 60,
        max_candidates: 16,
        queue_capacity: 32,
        demand_batch_size: 16,
        request_timeout_seconds: 5,
        flush_interval_seconds: 1,
        recovery_grace_seconds: 10,
        recovery_batch_size: 8,
    };
    let cache = HotCache::start(settings, pool.clone(), cold, hot).await?;
    let source = SourceRange {
        object_key: "pack/a".into(),
        offset: 0,
        length: 6,
    };
    cache.observe(source.clone());
    cache.observe(source.clone());
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if cache.read_context().await.index.get(&source).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    let hits: u64 = sqlx::query_scalar("SELECT hits FROM ow_hot_cache_popularity WHERE cache_id=?")
        .bind(id.as_bytes().as_slice())
        .fetch_one(&pool)
        .await?;
    assert_eq!(hits, 2);
    drop(cache);
    Ok(())
}
