#![cfg(feature = "dedup-storage")]

use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{stream::BoxStream, StreamExt};
use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
use open_workshop_storage::loader::dedup::{
    commit::{
        collect_unreferenced_pack, scan_unreferenced_packs, ChunkDeletionNotice,
        ChunkDeletionNotifier, GcOutcome,
    },
    queue::{
        operation_locks::{self, Resource},
        Queue,
    },
};

#[derive(Default)]
struct Notifier {
    fail: AtomicBool,
    notices: Mutex<Vec<ChunkDeletionNotice>>,
}

#[async_trait]
impl ChunkDeletionNotifier for Notifier {
    async fn publish(&self, notice: ChunkDeletionNotice) -> anyhow::Result<()> {
        if self.fail.load(Ordering::SeqCst) {
            anyhow::bail!("simulated NATS outage");
        }
        self.notices.lock().unwrap().push(notice);
        Ok(())
    }
}

#[derive(Debug)]
struct LostDelete {
    inner: Arc<InMemory>,
    apply: bool,
    calls: Arc<AtomicUsize>,
}

impl std::fmt::Display for LostDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "lost-delete-test")
    }
}

#[async_trait]
impl ObjectStore for LostDelete {
    async fn put_opts(
        &self,
        p: &Path,
        v: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let inner = self.inner.clone();
        let calls = self.calls.clone();
        let apply = self.apply;
        paths
            .then(move |path| {
                let inner = inner.clone();
                let calls = calls.clone();
                async move {
                    let path = path?;
                    calls.fetch_add(1, Ordering::SeqCst);
                    if apply {
                        inner.delete(&path).await?;
                    }
                    Err(object_store::Error::Generic {
                        store: "test",
                        source: Box::new(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "lost DELETE response",
                        )),
                    })
                }
            })
            .boxed()
    }
    fn list(
        &self,
        p: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &Path,
        b: &Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

async fn pack(
    db: &sqlx::MySqlPool,
    store: &dyn ObjectStore,
    refs: u64,
) -> anyhow::Result<(uuid::Uuid, [u8; 32], Path)> {
    let id = uuid::Uuid::new_v4();
    let mut digest = [0u8; 32];
    digest[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let path = Path::from(format!("packs/{id}"));
    store.put(&path, Bytes::from_static(b"pack").into()).await?;
    sqlx::query("INSERT INTO ow_dedup_packs(id,s3_key,state,stored_bytes,frame_count,sha256) VALUES (?,?,'committed',4,1,?)")
        .bind(id.as_bytes().to_vec()).bind(path.to_string().as_bytes()).bind(vec![0u8;32]).execute(db).await?;
    sqlx::query("INSERT INTO ow_dedup_chunks(digest,plain_bytes,pack_id,pack_offset,stored_bytes,reference_count) VALUES (?,4,?,0,4,?)")
        .bind(digest.to_vec()).bind(id.as_bytes().to_vec()).bind(refs).execute(db).await?;
    sqlx::query("INSERT INTO ow_dedup_pack_gc_queue(pack_id) VALUES (?)")
        .bind(id.as_bytes().to_vec())
        .execute(db)
        .await?;
    Ok((id, digest, path))
}

#[tokio::test]
async fn upgrade_refuses_to_ignore_legacy_pack_readers() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: isolated MySQL not configured");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let options: sqlx::mysql::MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(
        matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1")
            && options.get_database() == Some(name.as_str()),
        "test database must be local and match configured name"
    );
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "CREATE TABLE ow_dedup_pack_read_pins (reader_id BINARY(16) PRIMARY KEY) ENGINE=InnoDB",
    )
    .execute(&db)
    .await?;
    sqlx::query("INSERT INTO ow_dedup_pack_read_pins VALUES (?)")
        .bind(uuid::Uuid::new_v4().as_bytes().to_vec())
        .execute(&db)
        .await?;
    assert!(
        Queue::open(&url, &name).await.is_err(),
        "active legacy readers must block the upgrade"
    );
    sqlx::query("DELETE FROM ow_dedup_pack_read_pins")
        .execute(&db)
        .await?;
    assert!(Queue::open(&url, &name).await.is_ok());
    sqlx::query("DROP TABLE ow_dedup_pack_read_pins")
        .execute(&db)
        .await?;
    drop(queue);
    Ok(())
}

#[tokio::test]
async fn gc_fences_writers_and_recovers_ambiguous_deletes() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        eprintln!("skipped: isolated MySQL not configured");
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let options: sqlx::mysql::MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(
        matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1")
            && options.get_database() == Some(name.as_str()),
        "test database must be local and match configured name"
    );
    let queue = Queue::open(&url, &name).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&db)
    .await?;
    let mut worker = queue.worker().await?;
    let store = Arc::new(InMemory::new());
    let notifier = Notifier::default();
    let (id, digest, path) = pack(&db, store.as_ref(), 1).await?;
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1).await?,
        GcOutcome::Idle
    );
    sqlx::query("UPDATE ow_dedup_chunks SET reference_count=0 WHERE digest=?")
        .bind(digest.to_vec())
        .execute(&db)
        .await?;
    notifier.fail.store(true, Ordering::SeqCst);
    let error = collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1)
        .await
        .expect_err("failed notification must stop collection");
    assert!(
        format!("{error:#}").contains("simulated NATS outage"),
        "unexpected error: {error:#}"
    );
    assert!(store.head(&path).await.is_ok());
    let competing = uuid::Uuid::new_v4();
    assert!(!operation_locks::try_reserve(&db, competing, &[Resource::Chunk(digest)]).await?);
    notifier.fail.store(false, Ordering::SeqCst);
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1).await?,
        GcOutcome::Progress
    );
    assert!(
        store.head(&path).await.is_ok(),
        "notification must precede deletion"
    );
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1).await?,
        GcOutcome::Deleted
    );
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_packs WHERE id=?")
        .bind(id.as_bytes().to_vec())
        .fetch_one(&db)
        .await?;
    assert_eq!(count, 0);
    assert_eq!(notifier.notices.lock().unwrap().len(), 1);

    let (guarded, _, guarded_path) = pack(&db, store.as_ref(), 0).await?;
    sqlx::query("INSERT INTO ow_dedup_late_put_guards(pack_id) VALUES (?)")
        .bind(guarded.as_bytes().to_vec())
        .execute(&db)
        .await?;
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1).await?,
        GcOutcome::Idle
    );
    assert!(
        store.head(&guarded_path).await.is_ok(),
        "a possibly late PUT must prevent deletion"
    );
    // The test simulates independent proof that the old PUT has finished.
    sqlx::query("DELETE FROM ow_dedup_late_put_guards WHERE pack_id=?")
        .bind(guarded.as_bytes().to_vec())
        .execute(&db)
        .await?;
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1).await?,
        GcOutcome::Progress
    );
    assert_eq!(
        collect_unreferenced_pack(&mut worker, store.as_ref(), &notifier, 1).await?,
        GcOutcome::Deleted
    );

    for apply in [true, false] {
        let (id, _, path) = pack(&db, store.as_ref(), 0).await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let lost = LostDelete {
            inner: store.clone(),
            apply,
            calls: calls.clone(),
        };
        assert_eq!(
            collect_unreferenced_pack(&mut worker, &lost, &notifier, 1).await?,
            GcOutcome::Progress
        );
        assert_eq!(
            collect_unreferenced_pack(&mut worker, &lost, &notifier, 1).await?,
            GcOutcome::AwaitingS3
        );
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_packs WHERE id=?")
            .bind(id.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
        assert_eq!(count, 1, "metadata must survive a lost DELETE response");
        if apply {
            assert_eq!(
                collect_unreferenced_pack(&mut worker, &lost, &notifier, 1).await?,
                GcOutcome::Deleted
            );
        } else {
            assert_eq!(
                collect_unreferenced_pack(&mut worker, &lost, &notifier, 1).await?,
                GcOutcome::AwaitingS3
            );
            assert!(store.head(&path).await.is_ok());
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "an ambiguous DELETE must not be repeated"
            );
            // The test itself resolves the simulated in-flight request.
            store.delete(&path).await?;
            assert_eq!(
                collect_unreferenced_pack(&mut worker, &lost, &notifier, 1).await?,
                GcOutcome::Deleted
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    let (old_orphan, _, _) = pack(&db, store.as_ref(), 0).await?;
    let (old_live, _, _) = pack(&db, store.as_ref(), 1).await?;
    sqlx::query("DELETE FROM ow_dedup_pack_gc_queue WHERE pack_id IN (?,?)")
        .bind(old_orphan.as_bytes().to_vec())
        .bind(old_live.as_bytes().to_vec())
        .execute(&db)
        .await?;
    while scan_unreferenced_packs(&mut worker, 1).await? {}
    let queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_gc_queue WHERE pack_id=?")
            .bind(old_orphan.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(queued, 1, "old unreferenced pack must be discovered");
    let queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_pack_gc_queue WHERE pack_id=?")
            .bind(old_live.as_bytes().to_vec())
            .fetch_one(&db)
            .await?;
    assert_eq!(queued, 0, "referenced pack must not be queued");
    worker.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn gc_deletes_from_isolated_local_s3() -> anyhow::Result<()> {
    let Ok(bucket) = std::env::var("OW_DEDUP_GC_TEST_S3_BUCKET") else {
        eprintln!("skipped: isolated S3 GC test not configured");
        return Ok(());
    };
    let endpoint = std::env::var("AWS_ENDPOINT_URL")?;
    anyhow::ensure!(
        endpoint == "http://127.0.0.1:3900" && bucket.starts_with("ow-gc-e2e-"),
        "only dedicated loopback S3 allowed"
    );
    let database = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(
        database.ends_with("_test"),
        "dedicated test database required"
    );
    let url = std::env::var("OW_DEDUP_TEST_DATABASE_URL")?;
    let options: sqlx::mysql::MySqlConnectOptions = url.parse()?;
    anyhow::ensure!(
        matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1")
            && options.get_database() == Some(database.as_str()),
        "test database must be local and match configured name"
    );
    let queue = Queue::open(&url, &database).await?;
    let db = sqlx::MySqlPool::connect(&url).await?;
    let store = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket)
        .with_region(std::env::var("AWS_DEFAULT_REGION")?)
        .with_access_key_id(std::env::var("AWS_ACCESS_KEY_ID")?)
        .with_secret_access_key(std::env::var("AWS_SECRET_ACCESS_KEY")?)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .build()?;
    let mut worker = queue.worker().await?;
    let (_id, _, path) = pack(&db, &store, 0).await?;
    let notifier = Notifier::default();
    assert_eq!(
        collect_unreferenced_pack(&mut worker, &store, &notifier, 1).await?,
        GcOutcome::Progress
    );
    assert!(store.head(&path).await.is_ok());
    assert_eq!(
        collect_unreferenced_pack(&mut worker, &store, &notifier, 1).await?,
        GcOutcome::Deleted
    );
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    worker.shutdown().await?;
    Ok(())
}
