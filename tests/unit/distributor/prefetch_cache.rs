use super::*;
use bytes::Bytes;
use object_store::{aws::AmazonS3Builder, memory::InMemory, ObjectStoreExt};
use sqlx::mysql::MySqlPoolOptions;

#[tokio::test]
async fn predictive_storage_is_bounded_verified_and_recovers_pending_objects() -> anyhow::Result<()>
{
    let Ok(url) = std::env::var("OW_HOT_POPULARITY_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_HOT_POPULARITY_TEST_DATABASE_URL is not configured");
        return Ok(());
    };
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await?;
    let cold = Arc::new(InMemory::new());
    cold.put(
        &Path::from("pack"),
        Bytes::from_static(b"abcdefghijkl").into(),
    )
    .await?;
    let hot: Arc<dyn ObjectStore> = match std::env::var("OW_PREFETCH_TEST_S3_ENDPOINT") {
        Ok(endpoint) => {
            anyhow::ensure!(
                endpoint == "http://127.0.0.1:13904",
                "refusing non-isolated S3 test"
            );
            Arc::new(
                AmazonS3Builder::new()
                    .with_endpoint(endpoint)
                    .with_bucket_name("ow-prefetch-isolated-test")
                    .with_region("test")
                    .with_access_key_id(std::env::var("OW_PREFETCH_TEST_S3_ACCESS_KEY")?)
                    .with_secret_access_key(std::env::var("OW_PREFETCH_TEST_S3_SECRET_KEY")?)
                    .with_allow_http(true)
                    .with_virtual_hosted_style_request(false)
                    .build()?,
            )
        }
        Err(_) => Arc::new(InMemory::new()),
    };
    let settings = PrefetchSettings {
        min_archive_bytes: 1,
        horizon_seconds: 1,
        initial_rate: 4,
        min_rate: 1,
        max_rate: 16,
        max_ahead_bytes: 8,
        max_bytes: 8,
        max_entries: 2,
        ttl_seconds: 60,
        queue_capacity: 8,
        concurrency: 2,
        inflight_bytes: 8,
        maintenance_seconds: 60,
        recovery_grace_seconds: 3,
    };
    let id = uuid::Uuid::new_v4();
    let shared = SharedRanges::new(16, Duration::from_secs(60))?;
    let cache = PrefetchCache::start(
        settings,
        PrefetchInputs {
            id,
            pool: pool.clone(),
            cold,
            hot: hot.clone(),
            prefix: Path::from(format!("test/{id}")),
            hot_timeout: Duration::from_secs(1),
            shared,
        },
    )
    .await?;
    let token = CancellationToken::new();
    let a = Key {
        object: "pack".into(),
        start: 0,
        length: 4,
    };
    let b = Key {
        object: "pack".into(),
        start: 4,
        length: 4,
    };
    let c = Key {
        object: "pack".into(),
        start: 8,
        length: 4,
    };
    for key in [&a, &b, &c] {
        cache.enqueue(key.clone(), token.clone()).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while cache.read(key).await.is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
    }
    assert!(cache.read(&a).await.is_none());
    assert_eq!(&cache.read(&b).await.unwrap()[..], b"efgh");
    assert_eq!(&cache.read(&c).await.unwrap()[..], b"ijkl");
    let (count, size): (u64, u64) = sqlx::query_as("SELECT CAST(COUNT(*) AS UNSIGNED), CAST(COALESCE(SUM(source_length),0) AS UNSIGNED) FROM ow_hot_prefetch_ranges WHERE cache_id=?")
        .bind(id.as_bytes().as_slice()).fetch_one(&pool).await?;
    assert_eq!((count, size), (2, 8));

    let entry = cache.index.read().await.get(&c).cloned().unwrap();
    hot.put(&entry.hot_key, Bytes::from_static(b"xxxx").into())
        .await?;
    assert!(cache.read(&c).await.is_none());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Option<String> = sqlx::query_scalar("SELECT CAST(state AS CHAR) FROM ow_hot_prefetch_ranges WHERE cache_id=? AND source_offset=8")
                .bind(id.as_bytes().as_slice()).fetch_optional(&pool).await.unwrap();
            if state.as_deref() == Some("deleting") { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await?;
    cache.maintain().await?;
    assert!(hot.head(&entry.hot_key).await.is_err());

    let orphan = Path::from(format!("test/{id}/orphan"));
    hot.put(&orphan, Bytes::from_static(b"x").into()).await?;
    sqlx::query("INSERT INTO ow_hot_prefetch_ranges(cache_id,source_hash,source_offset,source_length,source_key,hot_key,state,expires_at) VALUES (?,?,?,?,?,?,'pending',TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP(6)))")
        .bind(id.as_bytes().as_slice()).bind(Sha256::digest(b"orphan").as_slice())
        .bind(0u64).bind(1u64).bind(b"orphan".as_slice()).bind(orphan.as_ref().as_bytes())
        .execute(&pool).await?;
    cache.maintain().await?;
    assert!(hot.head(&orphan).await.is_err());
    drop(cache);
    sqlx::query("DELETE FROM ow_hot_prefetch_ranges WHERE cache_id=?")
        .bind(id.as_bytes().as_slice())
        .execute(&pool)
        .await?;
    Ok(())
}

#[derive(Debug, Default)]
struct SlowPut {
    inner: InMemory,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
impl std::fmt::Display for SlowPut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "slow-put-test")
    }
}
#[async_trait::async_trait]
impl ObjectStore for SlowPut {
    async fn put_opts(
        &self,
        path: &Path,
        data: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.started.notify_one();
        self.release.notified().await;
        self.inner.put_opts(path, data, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(
        &self,
        path: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn invalidation_during_upload_cannot_publish_bad_prefetch() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_HOT_POPULARITY_TEST_DATABASE_URL") else {
        eprintln!("skipped: OW_HOT_POPULARITY_TEST_DATABASE_URL is not configured");
        return Ok(());
    };
    let pool = MySqlPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await?;
    let cold = Arc::new(InMemory::new());
    cold.put(&Path::from("pack"), Bytes::from_static(b"bad!").into())
        .await?;
    let hot = Arc::new(SlowPut::default());
    let settings = PrefetchSettings {
        min_archive_bytes: 1,
        horizon_seconds: 1,
        initial_rate: 4,
        min_rate: 1,
        max_rate: 16,
        max_ahead_bytes: 8,
        max_bytes: 8,
        max_entries: 2,
        ttl_seconds: 60,
        queue_capacity: 8,
        concurrency: 2,
        inflight_bytes: 8,
        maintenance_seconds: 60,
        recovery_grace_seconds: 10,
    };
    let id = uuid::Uuid::new_v4();
    let cache = PrefetchCache::start(
        settings,
        PrefetchInputs {
            id,
            pool: pool.clone(),
            cold,
            hot: hot.clone(),
            prefix: Path::from(format!("test/{id}")),
            hot_timeout: Duration::from_secs(5),
            shared: SharedRanges::new(16, Duration::from_secs(60))?,
        },
    )
    .await?;
    let key = Key {
        object: "pack".into(),
        start: 0,
        length: 4,
    };
    cache.enqueue(key.clone(), CancellationToken::new()).await;
    tokio::time::timeout(Duration::from_secs(5), hot.started.notified()).await?;
    cache.shared.invalidate(&key).await;
    hot.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while cache.pending.lock().await.contains(&key) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert!(cache.read(&key).await.is_none());
    let state: String = sqlx::query_scalar(
        "SELECT CAST(state AS CHAR) FROM ow_hot_prefetch_ranges WHERE cache_id=?",
    )
    .bind(id.as_bytes().as_slice())
    .fetch_one(&pool)
    .await?;
    assert_eq!(state, "pending");
    sqlx::query("UPDATE ow_hot_prefetch_ranges SET expires_at=TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP(6)) WHERE cache_id=?")
        .bind(id.as_bytes().as_slice()).execute(&pool).await?;
    cache.maintain().await?;
    let count: u64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM ow_hot_prefetch_ranges WHERE cache_id=?",
    )
    .bind(id.as_bytes().as_slice())
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, 0);
    Ok(())
}
