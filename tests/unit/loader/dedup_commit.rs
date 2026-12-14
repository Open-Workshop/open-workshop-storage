use super::*;
use crate::loader::dedup::experimental::{
    ArchiveFile, ChunkRef, FileManifest, SourceFileMetrics, TextSketch,
};

#[derive(Debug)]
struct LostPutStore {
    inner: object_store::memory::InMemory,
    puts: std::sync::atomic::AtomicUsize,
    gets: std::sync::atomic::AtomicUsize,
    hidden_gets: usize,
    fail_puts: usize,
}

#[tokio::test]
async fn superseded_attempt_releases_only_an_empty_intent() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("OW_DEDUP_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let name = std::env::var("OW_DEDUP_TEST_DATABASE_NAME")?;
    anyhow::ensure!(name.ends_with("_test"), "dedicated test database required");
    let queue = crate::loader::dedup::queue::Queue::open(&url, &name).await?;
    let pool = queue.read_pool();
    sqlx::query(
        "UPDATE ow_dedup_control SET disk_paused=FALSE,updated_at=CURRENT_TIMESTAMP() WHERE id=1",
    )
    .execute(&pool)
    .await?;
    let id = queue
        .enqueue(
            &format!("test/empty-intent/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    let job = worker.next().await?.unwrap();
    assert_eq!(job.id, id);
    let empty = uuid::Uuid::new_v4();
    assert!(
        crate::loader::dedup::queue::operation_locks::try_reserve_for_jobs(
            &pool,
            empty,
            &[],
            &[&id]
        )
        .await?
    );
    reservation::cancel_empty_unstarted(&mut worker, empty).await;
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_intents WHERE id=?")
            .bind(empty.as_bytes().to_vec())
            .fetch_one(&pool)
            .await?;
    assert_eq!(count, 0);
    let recorded = uuid::Uuid::new_v4();
    assert!(
        crate::loader::dedup::queue::operation_locks::try_reserve_for_jobs(
            &pool,
            recorded,
            &[],
            &[&id]
        )
        .await?
    );
    sqlx::query("INSERT INTO ow_dedup_operation_archives (intent_id,job_id,ordinal,object_key,manifest,source_sha256,source_bytes) VALUES (?,?,0,?,?,?,0)")
        .bind(recorded.as_bytes().to_vec()).bind(&id).bind(job.object_key.as_bytes()).bind(vec![1u8]).bind(vec![0u8;32]).execute(&pool).await?;
    reservation::cancel_empty_unstarted(&mut worker, recorded).await;
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_operation_intents WHERE id=?")
            .bind(recorded.as_bytes().to_vec())
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        count, 1,
        "an intent with a recorded manifest must remain reserved"
    );
    crate::loader::dedup::queue::operation_locks::cancel(&pool, recorded).await?;
    worker.finish(&id, None).await?;
    worker.shutdown().await?;
    Ok(())
}

impl std::fmt::Display for LostPutStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "lost-put-test-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for LostPutStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: object_store::PutPayload,
        options: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let attempt = self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let result = self.inner.put_opts(path, payload, options).await?;
        if attempt >= self.fail_puts {
            return Ok(result);
        }
        Err(object_store::Error::Generic {
            store: "test",
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "lost PUT response",
            )),
        })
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
        let attempt = self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if attempt < self.hidden_gets {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "not visible yet",
                )),
            });
        }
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
async fn delayed_put_confirmation_retries_only_readback() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let store = LostPutStore {
        inner: object_store::memory::InMemory::new(),
        puts: AtomicUsize::new(0),
        gets: AtomicUsize::new(0),
        hidden_gets: 2,
        fail_puts: usize::MAX,
    };
    let data = b"confirmed after a lost response".to_vec();
    let hash = Sha256::digest(&data).to_vec();
    let result = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        [7; 16],
        "packs/delayed-confirmation".into(),
        hash.clone(),
        true,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_millis(20),
    )
    .await;
    assert!(result.is_err(), "invisible object must be deferred");
    assert_eq!(
        store.gets.load(Ordering::SeqCst),
        1,
        "initial failure must yield after one read"
    );
    let path = Path::from("packs/delayed-confirmation");
    assert!(pack::probe_existing_pack(
        &store,
        &path,
        data.len() as u64,
        &hash,
        std::time::Duration::from_secs(2)
    )
    .await
    .is_err());
    pack::probe_existing_pack(
        &store,
        &path,
        data.len() as u64,
        &hash,
        std::time::Duration::from_secs(2),
    )
    .await?;
    assert_eq!(
        store.puts.load(Ordering::SeqCst),
        1,
        "an ambiguous PUT must not be repeated"
    );
    assert_eq!(store.gets.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn unresolved_put_yields_after_a_single_probe() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let store = LostPutStore {
        inner: object_store::memory::InMemory::new(),
        puts: AtomicUsize::new(0),
        gets: AtomicUsize::new(0),
        hidden_gets: usize::MAX,
        fail_puts: usize::MAX,
    };
    let data = b"unconfirmed".to_vec();
    let hash = Sha256::digest(&data).to_vec();
    let result = upload_registered_pack(
        &store,
        data,
        vec![],
        [7; 16],
        "packs/unresolved".into(),
        hash,
        true,
        std::time::Duration::from_millis(120),
        std::time::Duration::from_millis(20),
    )
    .await;
    assert!(result.is_err());
    assert_eq!(store.puts.load(Ordering::SeqCst), 1);
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn single_pack_probe_never_sends_a_put() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let store = LostPutStore {
        inner: object_store::memory::InMemory::new(),
        puts: AtomicUsize::new(0),
        gets: AtomicUsize::new(0),
        hidden_gets: 1,
        fail_puts: usize::MAX,
    };
    let path = Path::from("packs/probe-once");
    let bytes = b"eventually visible";
    let hash = Sha256::digest(bytes).to_vec();
    store
        .inner
        .put(&path, Bytes::from_static(bytes).into())
        .await?;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        pack::probe_existing_pack(
            &store,
            &path,
            bytes.len() as u64,
            &hash,
            std::time::Duration::from_secs(30),
        ),
    )
    .await?;
    assert!(result.is_err(), "invisible object must remain unresolved");
    assert_eq!(
        store.gets.load(Ordering::SeqCst),
        1,
        "one recovery attempt must perform one read"
    );
    assert_eq!(store.puts.load(Ordering::SeqCst), 0);
    pack::probe_existing_pack(
        &store,
        &path,
        bytes.len() as u64,
        &hash,
        std::time::Duration::from_secs(30),
    )
    .await?;
    assert_eq!(store.gets.load(Ordering::SeqCst), 2);
    assert_eq!(store.puts.load(Ordering::SeqCst), 0);
    assert!(
        pack::probe_existing_pack(
            &store,
            &path,
            bytes.len() as u64,
            &[0; 32],
            std::time::Duration::from_secs(30)
        )
        .await
        .is_err(),
        "an object with mismatched content must never be accepted"
    );
    Ok(())
}

#[tokio::test]
async fn uncertain_pack_probe_is_bounded_even_if_storage_stalls() {
    use object_store::{
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    use std::time::Duration;
    let store = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(2),
            ..Default::default()
        },
    );
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        pack::probe_existing_pack(
            &store,
            &Path::from("packs/stalled"),
            7,
            &[0; 32],
            Duration::from_millis(30),
        ),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(_))),
        "a stalled read must release the worker within its configured deadline"
    );
}

#[tokio::test]
async fn interrupted_archive_reuses_the_same_pack_after_restart() -> anyhow::Result<()> {
    use crate::loader::dedup::experimental::{prepare_file, ArchiveManifest, ChunkParams};
    use crate::loader::dedup::queue::Queue;
    use crate::loader::dedup::staging::{Staging, StagingBudget};
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };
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
    let root = std::env::temp_dir().join(format!("ow-resume-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let budget = Arc::new(StagingBudget::new(1024 * 1024)?);
    let mut spool = Staging::create_with_budget(&root, 1024 * 1024, 0, budget)?;
    let source = format!("durable archive content {}", uuid::Uuid::new_v4());
    let content = prepare_file(
        "data".into(),
        source.as_bytes(),
        ChunkParams {
            min: 32768,
            average: 131072,
            max: 524288,
        },
        1,
        &mut spool,
    )?;
    let manifest = ArchiveManifest {
        version: 1,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![ArchiveFile {
            content,
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 13, 0, 0, 0],
            source_metrics: None,
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let snapshot = spool.checkpoint()?;
    let job_id = queue
        .enqueue(
            &format!("archive/test/{}", uuid::Uuid::new_v4()),
            "source",
            &serde_json::json!({}),
        )
        .await?;
    let mut worker = queue.worker().await?;
    let job = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("job not claimed"))?;
    assert_eq!(job.id, job_id);
    let store = LostPutStore {
        inner: object_store::memory::InMemory::new(),
        puts: AtomicUsize::new(0),
        gets: AtomicUsize::new(0),
        hidden_gets: 2,
        fail_puts: 1,
    };
    let metrics = IngestMetrics::new(
        Duration::from_millis(120),
        Duration::from_millis(20),
        crate::shared::dedup_response_layout::Settings::new(4, 4096, 1048576, 1048576)?,
    )?;
    let first_attempt = commit_archive(
        &mut worker,
        &store,
        &job,
        &manifest,
        [3; 32],
        source.len() as u64,
        &mut spool,
        1024 * 1024,
        2,
        &metrics,
    )
    .await;
    assert!(
        first_attempt.is_err(),
        "the simulated lost response must fail"
    );
    assert_eq!(store.puts.load(Ordering::SeqCst), 1);
    let action: String = sqlx::query_scalar("SELECT CAST(p.state AS CHAR) FROM ow_dedup_operation_packs p JOIN ow_dedup_operation_jobs j ON j.intent_id=p.intent_id WHERE j.job_id=?")
        .bind(&job_id).fetch_one(&pool).await?;
    assert_eq!(
        action, "pending",
        "an ambiguous upload must never be treated as unsent"
    );
    let (pack_id, pack_key): (Vec<u8>, Vec<u8>) = sqlx::query_as("SELECT p.id,p.s3_key FROM ow_dedup_packs p JOIN ow_dedup_operation_packs a ON a.pack_id=p.id JOIN ow_dedup_operation_jobs j ON j.intent_id=a.intent_id WHERE j.job_id=?")
        .bind(&job_id).fetch_one(&pool).await?;
    let path = Path::from(String::from_utf8(pack_key)?);
    let original = store.inner.get(&path).await?.bytes().await?;
    drop(spool);
    worker.shutdown().await?;

    // Restore the sealed spool while the original object is still hidden.
    let mut worker = queue.worker().await?;
    let retry = worker
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("interrupted job not recovered"))?;
    assert_eq!(retry.id, job_id);
    let mut spool = Staging::restore_checkpoint(
        &root,
        snapshot,
        1024 * 1024,
        0,
        Arc::new(StagingBudget::new(1024 * 1024)?),
    )?;
    // A visible object with unexpected bytes is an incident, not permission
    // to overwrite it. Keep the original reservation intact.
    store
        .inner
        .put(&path, Bytes::from(vec![0; original.len()]).into())
        .await?;
    store.gets.store(2, Ordering::SeqCst);
    let corrupted = commit_archive(
        &mut worker,
        &store,
        &retry,
        &manifest,
        [3; 32],
        source.len() as u64,
        &mut spool,
        1024 * 1024,
        2,
        &metrics,
    )
    .await;
    assert!(
        corrupted.is_err(),
        "a mismatched pack must not be overwritten"
    );
    assert_eq!(store.puts.load(Ordering::SeqCst), 1);
    store.inner.put(&path, original.clone().into()).await?;
    store.gets.store(1, Ordering::SeqCst);
    commit_archive(
        &mut worker,
        &store,
        &retry,
        &manifest,
        [3; 32],
        source.len() as u64,
        &mut spool,
        1024 * 1024,
        2,
        &metrics,
    )
    .await?;
    assert_eq!(
        store.puts.load(Ordering::SeqCst),
        2,
        "resume must retry the same pack"
    );
    assert_eq!(store.inner.get(&path).await?.bytes().await?, original);
    let guards: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ow_dedup_late_put_guards WHERE pack_id=?")
            .bind(&pack_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(guards, 1, "a late PUT must prevent physical deletion");
    // An old in-flight PUT can finish after publication; it has identical bytes.
    store.inner.put(&path, original.clone().into()).await?;
    assert_eq!(store.inner.get(&path).await?.bytes().await?, original);
    assert_eq!(
        queue
            .get(&job_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("job missing"))?
            .status,
        "complete"
    );
    drop(spool);
    worker.shutdown().await?;
    assert_eq!(std::fs::read_dir(&root)?.count(), 0);
    std::fs::remove_dir(root)?;
    Ok(())
}

#[tokio::test]
async fn s3_client_does_not_repeat_put_after_server_error() -> anyhow::Result<()> {
    use axum::{
        body::Body,
        http::{header, Response, StatusCode},
        routing::put,
        Router,
    };
    use object_store::{aws::AmazonS3Builder, BackoffConfig, ClientOptions, RetryConfig};
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };

    let puts = Arc::new(AtomicUsize::new(0));
    let gets = Arc::new(AtomicUsize::new(0));
    let put_count = puts.clone();
    let get_count = gets.clone();
    let router = Router::new().route(
        "/{*key}",
        put(move || {
            let put_count = put_count.clone();
            async move {
                put_count.fetch_add(1, Ordering::SeqCst);
                (StatusCode::SERVICE_UNAVAILABLE, "response lost")
            }
        })
        .get(move || {
            let get_count = get_count.clone();
            async move {
                let attempt = get_count.fetch_add(1, Ordering::SeqCst);
                if attempt < 2 {
                    return Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Body::from("not visible"))
                        .expect("valid test response");
                }
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::ETAG, "\"test\"")
                    .header(header::LAST_MODIFIED, "Wed, 21 Oct 2015 07:28:00 GMT")
                    .header(header::CONTENT_LENGTH, "7")
                    .body(Body::from("payload"))
                    .expect("valid test response")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let store = AmazonS3Builder::new()
        .with_endpoint(format!("http://{address}"))
        .with_bucket_name("test")
        .with_region("test")
        .with_access_key_id("test")
        .with_secret_access_key("test")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(Duration::from_secs(2)),
        )
        .with_retry(RetryConfig {
            max_retries: 0,
            retry_timeout: Duration::from_secs(2),
            backoff: BackoffConfig {
                init_backoff: Duration::from_millis(20),
                max_backoff: Duration::from_millis(20),
                base: 2.0,
            },
        })
        .build()?;
    let payload = b"payload".to_vec();
    let hash = Sha256::digest(&payload).to_vec();
    let result = upload_registered_pack(
        &store,
        payload,
        vec![],
        [7; 16],
        "packs/test".into(),
        hash,
        true,
        Duration::from_secs(2),
        Duration::from_millis(20),
    )
    .await;
    assert!(result.is_err(), "first unavailable read must defer the job");
    let path = Path::from("packs/test");
    assert!(pack::probe_existing_pack(
        &store,
        &path,
        7,
        &Sha256::digest(b"payload"),
        Duration::from_secs(2)
    )
    .await
    .is_err());
    pack::probe_existing_pack(
        &store,
        &path,
        7,
        &Sha256::digest(b"payload"),
        Duration::from_secs(2),
    )
    .await?;
    server.abort();
    assert_eq!(puts.load(Ordering::SeqCst), 1);
    assert_eq!(gets.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn checksum_mode_samples_and_recovers_ambiguous_puts() {
    use object_store::{
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    let store = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: std::time::Duration::from_millis(100),
            ..Default::default()
        },
    );
    let data = b"payload".to_vec();
    let hash = Sha256::digest(&data).to_vec();
    let mut unsampled = [1u8; 16];
    unsampled[0] = 1;
    let (pack, timings) = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        unsampled,
        "packs/checksum".into(),
        hash.clone(),
        true,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(pack.verification_method, "checksum");
    assert_eq!(timings.verify_ms, 0);
    let sampled = [0u8; 16];
    let (pack, timings) = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        sampled,
        "packs/sample".into(),
        hash.clone(),
        true,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(pack.verification_method, "checksum_sample");
    assert!(timings.verify_ms >= 90);
    // Existing object simulates a persisted PUT whose response was lost:
    // the conditional retry fails, so we must read and compare its bytes.
    let (pack, _) = upload_registered_pack(
        &store,
        data.clone(),
        vec![],
        unsampled,
        "packs/checksum".into(),
        hash.clone(),
        true,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(pack.verification_method, "readback_recovered");
    assert!(upload_registered_pack(
        &store,
        data,
        vec![],
        unsampled,
        "packs/checksum".into(),
        vec![0; 32],
        true,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_millis(100)
    )
    .await
    .is_err());
}

#[test]
fn optional_sketch_cannot_reject_an_otherwise_valid_manifest() {
    let manifest = ArchiveManifest {
        version: 3,
        chunker: "fastcdc-2020".into(),
        parameters: [32768, 131072, 524288],
        compression: "zstd-independent-frames".into(),
        new_chunks_compression_level: Some(1),
        files: vec![ArchiveFile {
            content: FileManifest {
                path: "test.xml".into(),
                plain_size: 32,
                chunks: vec![ChunkRef {
                    id: ChunkId([7; 32]),
                    plain_size: 32,
                }],
            },
            unix_mode: 0o100644,
            zip_datetime: [2026, 12, 3, 0, 0, 0],
            source_metrics: Some(SourceFileMetrics {
                sha256: [9; 32],
                zip_compressed_bytes: 20,
                zip_crc32: 1,
                zip_method: 8,
                text_sketch: Some(TextSketch {
                    version: 1,
                    windows: 1,
                    hashes: 123u64.to_le_bytes().to_vec(),
                }),
            }),
        }],
        directories: vec![],
        directory_metadata: vec![],
        symlinks: vec![],
    };
    let mut reduced = manifest.clone();
    reduced.files[0]
        .source_metrics
        .as_mut()
        .unwrap()
        .text_sketch = None;
    let limit = rmp_serde::to_vec_named(&reduced).unwrap().len();
    assert!(rmp_serde::to_vec_named(&manifest).unwrap().len() > limit);
    let encoded = encode_manifest_bounded(&manifest, limit).unwrap();
    assert_eq!(decode_archive_manifest(&encoded, limit).unwrap(), reduced);
    assert!(encode_manifest_bounded(&manifest, limit - 1).is_err());
}
