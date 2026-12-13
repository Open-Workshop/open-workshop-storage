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
        self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.put_opts(path, payload, options).await?;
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
    };
    let data = b"confirmed after a lost response".to_vec();
    let hash = Sha256::digest(&data).to_vec();
    let (pack, _) = upload_registered_pack(
        &store,
        data,
        vec![],
        [7; 16],
        "packs/delayed-confirmation".into(),
        hash,
        true,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_millis(20),
    )
    .await?;
    assert_eq!(pack.verification_method, "readback_recovered");
    assert_eq!(
        store.puts.load(Ordering::SeqCst),
        1,
        "an ambiguous PUT must not be repeated"
    );
    assert_eq!(store.gets.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn unresolved_put_stops_after_configured_confirmation_deadline() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let store = LostPutStore {
        inner: object_store::memory::InMemory::new(),
        puts: AtomicUsize::new(0),
        gets: AtomicUsize::new(0),
        hidden_gets: usize::MAX,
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
    assert!(store.gets.load(Ordering::SeqCst) >= 2);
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
    server.abort();
    let (pack, _) = result?;
    assert_eq!(pack.verification_method, "readback_recovered");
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
