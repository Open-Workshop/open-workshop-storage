//! Real S3 test; run only with an isolated local Garage bucket.
//! OW_HOT_TEST_ENDPOINT must be on 127.0.0.1:3900 or 127.0.0.1:13900 and
//! OW_HOT_TEST_BUCKET must start with ow-hot-cache-test-.
#![cfg(feature = "dedup-storage")]

use object_store::{aws::AmazonS3Builder, path::Path, ObjectStoreExt};
use open_workshop_storage::distributor::dedup::hot_ledger::{Ledger, RecoveryState};
use open_workshop_storage::distributor::dedup::hot_pack::{
    read_verified, upload_new, Builder, NewPackKey, SourceRange,
};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};

async fn serve_for_promotion(
    cache: &std::sync::Arc<open_workshop_storage::distributor::dedup::hot_cache::HotCache>,
    cold: std::sync::Arc<dyn object_store::ObjectStore>,
    shared: std::sync::Arc<open_workshop_storage::distributor::dedup::shared_ranges::SharedRanges>,
    source: &SourceRange,
) -> anyhow::Result<()> {
    use http_body_util::BodyExt;
    use open_workshop_storage::distributor::dedup::{
        integrity::IntegrityPolicy,
        lookahead,
        plan::{ArchivePlan, Segment},
    };
    let settings =
        lookahead::Settings::new(8, 64, 2, 64, 64, 1024, std::time::Duration::from_secs(60))?
            .with_shared_ranges(shared);
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: source.object_key.clone(),
            start: source.offset,
            length: source.length,
        }],
        compressed_bytes: source.length,
        unpacked_bytes: 0,
    };
    lookahead::body(
        plan,
        cold,
        Some(cache.read_context().await),
        None,
        std::sync::Arc::new(IntegrityPolicy::new(0, 1)?),
        settings,
    )
    .collect()
    .await?;
    Ok(())
}

fn validate_test_database(url: &str, name: &str) -> anyhow::Result<()> {
    let options: MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(name.starts_with("ow_dedup_") && name.ends_with("_test"));
    anyhow::ensure!(options.get_host() == "127.0.0.1" && options.get_database() == Some(name));
    Ok(())
}

fn isolated_store() -> anyhow::Result<object_store::aws::AmazonS3> {
    let endpoint = std::env::var("OW_HOT_TEST_ENDPOINT")?;
    let bucket = std::env::var("OW_HOT_TEST_BUCKET")?;
    anyhow::ensure!(matches!(
        endpoint.as_str(),
        "http://127.0.0.1:3900" | "http://127.0.0.1:13900"
    ));
    anyhow::ensure!(bucket.starts_with("ow-hot-cache-test-"));
    Ok(AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket)
        .with_region(std::env::var("OW_HOT_TEST_REGION")?)
        .with_access_key_id(std::env::var("OW_HOT_TEST_ACCESS_KEY")?)
        .with_secret_access_key(std::env::var("OW_HOT_TEST_SECRET_KEY")?)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .build()?)
}

#[tokio::test]
#[ignore = "requires dedicated local Garage test bucket and OW_HOT_TEST_* credentials"]
async fn immutable_packs_and_individual_range_reads_work_on_real_s3() -> anyhow::Result<()> {
    let store = isolated_store()?;
    let prefix = Path::from(format!("test/{}", uuid::Uuid::new_v4()));
    let mut builder = Builder::new(1024, 2)?;
    for (offset, bytes) in [(0, b"first".as_slice()), (10, b"second".as_slice())] {
        builder.add(
            SourceRange {
                object_key: "cold/pack".into(),
                offset,
                length: bytes.len() as u64,
            },
            bytes,
        )?;
    }
    let pack = builder.seal()?;
    let key = upload_new(&store, NewPackKey::allocate(&prefix), &pack).await?;
    assert_eq!(
        read_verified(&store, &key, &pack.entries[1]).await.unwrap(),
        &b"second"[..]
    );
    let mut replacement = Builder::new(1024, 1)?;
    replacement.add(
        SourceRange {
            object_key: "cold/other".into(),
            offset: 0,
            length: 8,
        },
        b"replaced",
    )?;
    let replacement = replacement.seal()?;
    let replacement_key = upload_new(&store, NewPackKey::allocate(&prefix), &replacement).await?;
    assert_ne!(key, replacement_key);
    assert_eq!(
        read_verified(&store, &key, &pack.entries[1]).await.unwrap(),
        &b"second"[..]
    );
    store.delete(&key).await?;
    store.delete(&replacement_key).await?;
    assert!(read_verified(&store, &key, &pack.entries[0])
        .await
        .is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated local MySQL and Garage test bucket"]
async fn reservation_and_s3_objects_survive_and_recover_after_restart() -> anyhow::Result<()> {
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use object_store::memory::InMemory;
    use open_workshop_storage::distributor::dedup::{
        plan::{ArchivePlan, Segment},
        stream::body_with_hot_cache,
    };
    use std::sync::Arc;
    let db_url = std::env::var("OW_HOT_TEST_DATABASE_URL")?;
    let db_name = std::env::var("OW_HOT_TEST_DATABASE_NAME")?;
    validate_test_database(&db_url, &db_name)?;
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await?;
    let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(actual.as_deref() == Some(db_name.as_str()));
    let store = isolated_store()?;
    let cache_id = uuid::Uuid::new_v4();
    let identity = format!("local:{}", std::env::var("OW_HOT_TEST_BUCKET")?);
    let ledger = Ledger::open(pool.clone(), cache_id, &identity, 6).await?;
    let mut builder = Builder::new(10, 1)?;
    builder.add(
        SourceRange {
            object_key: "cold/pack".into(),
            offset: 0,
            length: 6,
        },
        b"cached",
    )?;
    let pack = builder.seal()?;
    let reserved = NewPackKey::allocate(&Path::from("crash-test"));
    let id = reserved.id();
    ledger.reserve(&reserved, pack.bytes.len() as u64).await?;
    let object_key = upload_new(&store, reserved, &pack).await?;
    // Simulate a process crash after PUT and before the DB publication.
    drop(ledger);
    let recovered = Ledger::open(pool.clone(), cache_id, &identity, 6).await?;
    let rows = recovered.recovery_batch(1).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, id);
    assert_eq!(rows[0].state, RecoveryState::Pending);
    assert_eq!(rows[0].object_key, object_key);
    assert!(recovered
        .reserve(&NewPackKey::allocate(&Path::from("crash-test")), 1)
        .await
        .is_err());
    store.delete(&rows[0].object_key).await?;
    assert!(recovered.release_after_delete(id).await?);
    let next = NewPackKey::allocate(&Path::from("crash-test"));
    recovered.reserve(&next, 6).await?;
    let next_id = next.id();
    let next_key = upload_new(&store, next, &pack).await?;
    assert!(recovered.publish(next_id, &pack).await?);
    drop(recovered);
    let recovered = Ledger::open(pool.clone(), cache_id, &identity, 6).await?;
    let index = Arc::new(recovered.load_index(4, 10).await?);
    let cold = Arc::new(InMemory::new());
    let hot = Arc::new(store);
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: "cold/pack".into(),
            start: 0,
            length: 6,
        }],
        compressed_bytes: 6,
        unpacked_bytes: 6,
    };
    let body = body_with_hot_cache(
        plan.clone(),
        cold.clone(),
        Some((
            hot.clone(),
            index.clone(),
            std::time::Duration::from_secs(1),
        )),
        None,
    );
    assert_eq!(body.collect().await?.to_bytes(), &b"cached"[..]);
    cold.put(
        &Path::from("cold/pack"),
        Bytes::from_static(b"cached").into(),
    )
    .await?;
    assert!(recovered.mark_deleting(next_id).await?);
    hot.delete(&next_key).await?;
    assert!(recovered.release_after_delete(next_id).await?);
    let body = body_with_hot_cache(
        plan,
        cold,
        Some((hot, index, std::time::Duration::from_secs(1))),
        None,
    );
    assert_eq!(body.collect().await?.to_bytes(), &b"cached"[..]);
    sqlx::query("DELETE FROM ow_hot_cache_control WHERE cache_id=?")
        .bind(cache_id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated local MySQL and Garage test bucket"]
async fn repeated_requests_promote_a_chunk_and_capacity_evicts_old_pack() -> anyhow::Result<()> {
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use open_workshop_storage::distributor::dedup::{
        hot_cache::HotCache, hot_settings::HotSettings,
    };
    use std::{sync::Arc, time::Duration};
    let db_url = std::env::var("OW_HOT_TEST_DATABASE_URL")?;
    let db_name = std::env::var("OW_HOT_TEST_DATABASE_NAME")?;
    validate_test_database(&db_url, &db_name)?;
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await?;
    let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(actual.as_deref() == Some(db_name.as_str()));
    let bucket = std::env::var("OW_HOT_TEST_BUCKET")?;
    let hot = Arc::new(isolated_store()?);
    let cold = Arc::new(InMemory::new());
    cold.put(&Path::from("cold/a"), Bytes::from_static(b"first!").into())
        .await?;
    cold.put(&Path::from("cold/b"), Bytes::from_static(b"second").into())
        .await?;
    let settings = HotSettings {
        cache_id: uuid::Uuid::new_v4(),
        database_url: db_url,
        database_name: db_name,
        database_connections: 4,
        endpoint: std::env::var("OW_HOT_TEST_ENDPOINT")?,
        bucket,
        prefix: Path::from(format!("promotion/{}", uuid::Uuid::new_v4())),
        region: std::env::var("OW_HOT_TEST_REGION")?,
        access_key: std::env::var("OW_HOT_TEST_ACCESS_KEY")?,
        secret_key: std::env::var("OW_HOT_TEST_SECRET_KEY")?,
        max_bytes: 6,
        max_pack_bytes: 6,
        max_pack_entries: 1,
        max_index_entries: 10,
        max_hits_per_range: 4,
        promotion_threshold: 2,
        popularity_window_seconds: 60,
        max_candidates: 10,
        queue_capacity: 32,
        demand_batch_size: 16,
        request_timeout_seconds: 10,
        flush_interval_seconds: 1,
        recovery_grace_seconds: 30,
        recovery_batch_size: 10,
        prefetch: None,
    };
    let mut index_limited = settings.clone();
    index_limited.max_bytes = 12;
    index_limited.max_index_entries = 1;
    index_limited.max_hits_per_range = 1;
    let identity = serde_json::to_string(&(
        &settings.endpoint,
        &settings.bucket,
        settings.prefix.as_ref(),
        &settings.region,
    ))?;
    let bucket_scope =
        serde_json::to_string(&(settings.endpoint.trim_end_matches('/'), &settings.bucket))?;
    let ledger = Ledger::open_scoped(
        pool.clone(),
        settings.cache_id,
        &identity,
        &bucket_scope,
        settings.max_bytes,
    )
    .await?;
    let pending = NewPackKey::allocate(&settings.prefix);
    let pending_id = pending.id();
    let mut orphan_builder = Builder::new(6, 1)?;
    orphan_builder.add(
        SourceRange {
            object_key: "cold/a".into(),
            offset: 0,
            length: 6,
        },
        b"first!",
    )?;
    let orphan = orphan_builder.seal()?;
    ledger.reserve(&pending, 6).await?;
    let orphan_key = upload_new(hot.as_ref(), pending, &orphan).await?;
    sqlx::query("UPDATE ow_hot_cache_packs SET created_at='2020-01-01 00:00:00' WHERE cache_id=? AND pack_id=?")
        .bind(settings.cache_id.as_bytes().as_slice()).bind(pending_id.as_bytes().as_slice()).execute(&pool).await?;
    let shared = open_workshop_storage::distributor::dedup::shared_ranges::SharedRanges::new(
        1024 * 1024,
        std::time::Duration::from_secs(60),
    )?;
    let cache = HotCache::start(
        settings,
        pool.clone(),
        cold.clone(),
        hot.clone(),
        shared.clone(),
    )
    .await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if ledger.recovery_one(pending_id).await.unwrap().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    assert!(hot.head(&orphan_key).await.is_err());
    let a = SourceRange {
        object_key: "cold/a".into(),
        offset: 0,
        length: 6,
    };
    let b = SourceRange {
        object_key: "cold/b".into(),
        offset: 0,
        length: 6,
    };
    let existing_reader = cache.read_context().await;
    cache.observe(a.clone());
    cache.observe(a.clone());
    serve_for_promotion(&cache, cold.clone(), shared.clone(), &a).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cache.read_context().await.index.get(&a).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    assert!(existing_reader.index.get(&a).is_some());
    cache.observe(b.clone());
    cache.observe(b.clone());
    serve_for_promotion(&cache, cold.clone(), shared.clone(), &b).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cache.read_context().await.index.get(&b).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    assert!(cache.read_context().await.index.get(&a).is_none());
    assert!(existing_reader.index.get(&a).is_none());
    assert!(existing_reader.index.get(&b).is_some());
    drop(existing_reader);
    drop(cache);

    // The index bound must also trigger eviction, even with free S3 space.
    let cache = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(cache) = HotCache::start(
                index_limited.clone(),
                pool.clone(),
                cold.clone(),
                hot.clone(),
                shared.clone(),
            )
            .await
            {
                break cache;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    cache.observe(a.clone());
    cache.observe(a.clone());
    serve_for_promotion(&cache, cold.clone(), shared.clone(), &a).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cache.read_context().await.index.get(&a).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    cache.observe(b.clone());
    cache.observe(b.clone());
    serve_for_promotion(&cache, cold.clone(), shared.clone(), &b).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cache.read_context().await.index.get(&b).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    assert!(cache.read_context().await.index.get(&a).is_none());
    drop(cache);
    Ok(())
}
