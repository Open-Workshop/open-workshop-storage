use super::*;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use http_body_util::BodyExt;
use object_store::{memory::InMemory, path::Path, *};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A cold object streams its first half and stalls until the test permits the rest.
#[derive(Debug, Default)]
struct SlowBodyStore {
    inner: InMemory,
    reads: AtomicUsize,
    split: AtomicUsize,
    release: Arc<tokio::sync::Notify>,
}
impl std::fmt::Display for SlowBodyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "slow-body-store")
    }
}
#[async_trait]
impl ObjectStore for SlowBodyStore {
    async fn put_opts(
        &self,
        p: &Path,
        v: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> object_store::Result<GetResult> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let result = self.inner.get_opts(p, o).await?;
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let bytes = result.bytes().await?;
        let split = self.split.load(Ordering::SeqCst).max(2).min(bytes.len());
        let first = bytes.slice(..split);
        let rest = bytes.slice(split..);
        let release = self.release.clone();
        let body = futures_util::stream::once(async move { Ok(first) }).chain(
            futures_util::stream::once(async move {
                release.notified().await;
                Ok(rest)
            }),
        );
        Ok(GetResult {
            payload: GetResultPayload::Stream(Box::pin(body)),
            meta,
            range,
            attributes,
        })
    }
    fn delete_stream(
        &self,
        p: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(p)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

#[tokio::test]
async fn verifies_and_sends_first_frame_before_next_frame_arrives() {
    use super::super::plan::VerifiedFrame;
    use crate::shared::dedup_format::ChunkId;
    use sha2::{Digest, Sha256};
    let first = b"first checked chunk";
    let second = b"second checked chunk";
    let a = zstd::bulk::compress(first, 1).unwrap();
    let b = zstd::bulk::compress(second, 1).unwrap();
    let store = Arc::new(SlowBodyStore::default());
    store.split.store(a.len(), Ordering::SeqCst);
    let combined = [a.as_slice(), b.as_slice()].concat();
    store
        .inner
        .put(&Path::from("pack"), combined.clone().into())
        .await
        .unwrap();
    let segment = Segment::VerifiedRange {
        key: "pack".into(),
        start: 0,
        length: combined.len() as u64,
        frames: vec![
            VerifiedFrame {
                id: ChunkId(Sha256::digest(first).into()),
                plain_size: first.len() as u32,
                offset: 0,
                length: a.len() as u32,
            },
            VerifiedFrame {
                id: ChunkId(Sha256::digest(second).into()),
                plain_size: second.len() as u32,
                offset: a.len() as u64,
                length: b.len() as u32,
            },
        ],
        output_start: 0,
        output_end: combined.len() as u64,
    };
    let plan = ArchivePlan {
        segments: vec![segment],
        compressed_bytes: combined.len() as u64,
        unpacked_bytes: 0,
    };
    let mut response = body(
        plan,
        store.clone(),
        None,
        None,
        Arc::new(IntegrityPolicy::new(100, 1).unwrap()),
        settings(1024),
    );
    let frame = tokio::time::timeout(std::time::Duration::from_secs(2), response.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(frame, a);
    store.release.notify_one();
    assert_eq!(response.collect().await.unwrap().to_bytes(), b);
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn corrupt_early_frame_is_not_delivered_or_left_in_shared_cache() {
    use super::super::plan::VerifiedFrame;
    use crate::shared::dedup_format::ChunkId;
    let raw = b"checked chunk";
    let a = zstd::bulk::compress(raw, 1).unwrap();
    let b = zstd::bulk::compress(b"later", 1).unwrap();
    let store = Arc::new(SlowBodyStore::default());
    store.split.store(a.len(), Ordering::SeqCst);
    let combined = [a.as_slice(), b.as_slice()].concat();
    store
        .inner
        .put(&Path::from("pack"), combined.clone().into())
        .await
        .unwrap();
    let segment = Segment::VerifiedRange {
        key: "pack".into(),
        start: 0,
        length: combined.len() as u64,
        frames: vec![
            VerifiedFrame {
                id: ChunkId([9; 32]),
                plain_size: raw.len() as u32,
                offset: 0,
                length: a.len() as u32,
            },
            VerifiedFrame {
                id: ChunkId([0; 32]),
                plain_size: 5,
                offset: a.len() as u64,
                length: b.len() as u32,
            },
        ],
        output_start: 0,
        output_end: combined.len() as u64,
    };
    let plan = ArchivePlan {
        segments: vec![segment],
        compressed_bytes: combined.len() as u64,
        unpacked_bytes: 0,
    };
    let config = settings(1024);
    let key = super::super::shared_ranges::Key {
        object: "pack".into(),
        start: 0,
        length: combined.len() as u64,
    };
    let flight = config.shared.flight(&key).unwrap();
    let prefetch_shared = config.shared.clone();
    let prefetch_key = key.clone();
    let prefetch_flight = flight.clone();
    let prefetch_store = store.clone();
    let prefetch = tokio::spawn(async move {
        prefetch_shared
            .get_or_read(
                prefetch_key.clone(),
                prefetch_flight,
                |progress| async move {
                    super::super::stream::read_range_progress(
                        prefetch_store.as_ref(),
                        None,
                        &prefetch_key.object,
                        0,
                        prefetch_key.length,
                        Some(&progress),
                    )
                    .await
                },
            )
            .await
    });
    flight.slice(0, a.len()).await.unwrap();
    let mut response = body(
        plan,
        store.clone(),
        None,
        None,
        Arc::new(IntegrityPolicy::new(100, 1).unwrap()),
        config.clone(),
    );
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), response.frame())
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.is_err(),
        "a failed integrity check must not emit the frame"
    );
    drop(response);
    store.release.notify_one();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), prefetch)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(config.shared.get_cached(&key).await.is_none());
}

#[tokio::test]
async fn sends_complete_chunks_while_the_remaining_range_is_still_downloading() {
    let store = Arc::new(SlowBodyStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcd").into())
        .await
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![piece(0, 2), piece(2, 2)],
        compressed_bytes: 4,
        unpacked_bytes: 0,
    };
    let mut response = body(
        plan,
        store.clone(),
        None,
        None,
        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
        settings(16),
    );
    let frame = tokio::time::timeout(std::time::Duration::from_secs(1), response.frame())
        .await
        .expect("a completed first chunk must not wait for the rest of the S3 response")
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(&frame[..], b"ab");
    store.release.notify_one();
    assert_eq!(&response.collect().await.unwrap().to_bytes()[..], b"cd");
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn other_download_continues_when_the_first_subscriber_disconnects() {
    let store = Arc::new(SlowBodyStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcd").into())
        .await
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![piece(0, 2), piece(2, 2)],
        compressed_bytes: 4,
        unpacked_bytes: 0,
    };
    let config = settings(16);
    let policy = Arc::new(IntegrityPolicy::new(0, 1).unwrap());
    let mut first = body(
        plan.clone(),
        store.clone(),
        None,
        None,
        policy.clone(),
        config.clone(),
    );
    let first_bytes = tokio::time::timeout(std::time::Duration::from_secs(2), first.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(&first_bytes[..], b"ab");
    let mut second = body(plan, store.clone(), None, None, policy, config);
    let second_bytes = tokio::time::timeout(std::time::Duration::from_secs(2), second.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(&second_bytes[..], b"ab");
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    drop(first);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while store.reads.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("another subscriber must retry after the first owner disconnects");
    store.release.notify_one();
    assert_eq!(
        &tokio::time::timeout(std::time::Duration::from_secs(2), second.collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes()[..],
        b"cd"
    );
}

#[derive(Debug, Default)]
struct CountStore {
    inner: InMemory,
    reads: AtomicUsize,
    inflight: AtomicUsize,
    blocked: AtomicBool,
    delay_ms: AtomicUsize,
    ranges: Mutex<Vec<String>>,
}
impl std::fmt::Display for CountStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "count-store")
    }
}
#[async_trait]
impl ObjectStore for CountStore {
    async fn put_opts(
        &self,
        p: &Path,
        v: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> object_store::Result<GetResult> {
        struct InFlight<'a>(&'a AtomicUsize);
        impl Drop for InFlight<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.inflight.fetch_add(1, Ordering::SeqCst);
        let _inflight = InFlight(&self.inflight);
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.blocked.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let delay = self.delay_ms.load(Ordering::SeqCst);
        if delay != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay as u64)).await;
        }
        self.ranges.lock().unwrap().push(format!("{:?}", o.range));
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(p)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

fn settings(bytes: usize) -> Settings {
    Settings {
        chunks: 64,
        window_bytes: bytes,
        concurrency: 2,
        max_range_bytes: bytes as u64,
        budget: Arc::new(Semaphore::new(bytes)),
        shared: super::super::shared_ranges::SharedRanges::new(
            bytes as u64,
            std::time::Duration::from_secs(60),
        )
        .unwrap(),
    }
}
fn piece(start: u64, length: u64) -> Segment {
    Segment::Range {
        key: "pack".into(),
        start,
        length,
    }
}

#[test]
fn prefetch_uses_foreground_ranges_in_output_order_with_a_byte_limit() {
    let plan = ArchivePlan {
        segments: vec![piece(6, 2), piece(0, 2), piece(2, 2), piece(9, 1)],
        compressed_bytes: 7,
        unpacked_bytes: 0,
    };
    let selected = prefetch_ranges(&plan, &settings(16), 6).unwrap();
    assert_eq!(selected.len(), 2);
    assert_eq!((selected[0].start, selected[0].length), (6, 2));
    assert_eq!((selected[1].start, selected[1].length), (0, 4));
}

#[tokio::test]
async fn concurrent_downloads_share_identical_ranges() {
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    store.delay_ms.store(50, Ordering::SeqCst);
    let plan = ArchivePlan {
        segments: vec![piece(0, 4)],
        compressed_bytes: 4,
        unpacked_bytes: 0,
    };
    let config = settings(16);
    let policy = Arc::new(IntegrityPolicy::new(0, 1).unwrap());
    let first = body(
        plan.clone(),
        store.clone(),
        None,
        None,
        policy.clone(),
        config.clone(),
    )
    .collect();
    let second = body(
        plan.clone(),
        store.clone(),
        None,
        None,
        policy.clone(),
        config.clone(),
    )
    .collect();
    let (a, b) = tokio::join!(first, second);
    assert_eq!(&a.unwrap().to_bytes()[..], b"abcd");
    assert_eq!(&b.unwrap().to_bytes()[..], b"abcd");
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    let next = body(plan, store.clone(), None, None, policy, config)
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&next[..], b"abcd");
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn prefetches_next_distinct_s3_range_while_serving_first_range() {
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(
            &Path::from("pack"),
            Bytes::from_static(b"abcdefghijklmnop").into(),
        )
        .await
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![piece(0, 2), piece(2, 2), piece(4, 2), piece(10, 2)],
        compressed_bytes: 8,
        unpacked_bytes: 0,
    };
    let mut response = body(
        plan,
        store.clone(),
        None,
        None,
        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
        settings(16),
    );
    let first = response
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(&first[..], b"ab");
    tokio::time::timeout(std::time::Duration::from_millis(100), async {
        while store.reads.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the next S3 read should start while bytes from the first range are served");
    assert_eq!(&response.collect().await.unwrap().to_bytes()[..], b"cdefkl");
}

#[tokio::test]
async fn limits_and_cancels_stalled_prefetch_reads() {
    let store = Arc::new(CountStore::default());
    store.blocked.store(true, Ordering::SeqCst);
    let plan = ArchivePlan {
        segments: vec![piece(0, 2), piece(4, 2), piece(8, 2)],
        compressed_bytes: 6,
        unpacked_bytes: 0,
    };
    let response = body(
        plan,
        store.clone(),
        None,
        None,
        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
        settings(16),
    );
    let consumer = tokio::spawn(response.collect());
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while store.reads.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    consumer.abort();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while store.inflight.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelling the response must stop speculative reads");
}

#[tokio::test]
async fn unordered_ranges_merge_without_gaps_and_keep_output_order() {
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(
            &Path::from("pack"),
            Bytes::from_static(b"abcdefghij").into(),
        )
        .await
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![
            Segment::Inline(Bytes::from_static(b"H")),
            piece(6, 2),
            piece(0, 2),
            Segment::Inline(Bytes::from_static(b"!")),
            piece(2, 2),
            piece(6, 2),
            piece(9, 1),
        ],
        compressed_bytes: 11,
        unpacked_bytes: 0,
    };
    let result = body(
        plan,
        store.clone(),
        None,
        None,
        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
        settings(16),
    )
    .collect()
    .await
    .unwrap()
    .to_bytes();
    assert_eq!(&result[..], b"Hghab!cdghj");
    assert_eq!(store.reads.load(Ordering::SeqCst), 3);
    let ranges = store.ranges.lock().unwrap();
    assert!(ranges.iter().any(|r| r.contains("0..4")));
    assert!(ranges.iter().any(|r| r.contains("6..8")));
    assert!(ranges.iter().any(|r| r.contains("9..10")));
}

#[tokio::test]
async fn verified_partial_frames_are_checked_and_sliced() {
    use super::super::plan::VerifiedFrame;
    use crate::shared::dedup_format::ChunkId;
    use sha2::{Digest, Sha256};
    let raw = b"verified contents";
    let frame = zstd::bulk::compress(raw, 1).unwrap();
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from(frame.clone()).into())
        .await
        .unwrap();
    let make = |id| Segment::VerifiedRange {
        key: "pack".into(),
        start: 0,
        length: frame.len() as u64,
        frames: vec![VerifiedFrame {
            id: ChunkId(id),
            plain_size: raw.len() as u32,
            offset: 0,
            length: frame.len() as u32,
        }],
        output_start: 2,
        output_end: (frame.len() - 2) as u64,
    };
    let mut plan = ArchivePlan {
        segments: vec![make(Sha256::digest(raw).into())],
        compressed_bytes: (frame.len() - 4) as u64,
        unpacked_bytes: raw.len() as u64,
    };
    let checked = Arc::new(IntegrityPolicy::new(100, 1).unwrap());
    let result = body(
        plan.clone(),
        store.clone(),
        None,
        None,
        checked.clone(),
        settings(1024),
    )
    .collect()
    .await
    .unwrap()
    .to_bytes();
    assert_eq!(&result[..], &frame[2..frame.len() - 2]);
    plan.segments = vec![make([0; 32])];
    assert!(body(plan, store, None, None, checked, settings(1024))
        .collect()
        .await
        .is_err());
}

#[tokio::test]
async fn cancellation_releases_process_budget() {
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    let config = settings(8);
    let budget = config.budget.clone();
    let plan = ArchivePlan {
        segments: vec![piece(0, 4), piece(4, 4)],
        compressed_bytes: 8,
        unpacked_bytes: 0,
    };
    let mut body = body(
        plan,
        store,
        None,
        None,
        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
        config,
    );
    assert!(body.frame().await.unwrap().is_ok());
    drop(body);
    tokio::task::yield_now().await;
    assert_eq!(budget.available_permits(), 8);
}

#[tokio::test]
async fn adjacent_windows_share_a_single_window_budget_without_deadlock() {
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![piece(0, 4), piece(4, 4)],
        compressed_bytes: 8,
        unpacked_bytes: 0,
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        body(
            plan,
            store,
            None,
            None,
            Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
            settings(4),
        )
        .collect(),
    )
    .await
    .unwrap()
    .unwrap()
    .to_bytes();
    assert_eq!(&result[..], b"abcdefgh");
}

#[tokio::test]
async fn simultaneous_downloads_finish_with_one_shared_reservation() {
    let store = Arc::new(CountStore::default());
    store
        .inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    let plan = ArchivePlan {
        segments: vec![piece(0, 4), piece(4, 4)],
        compressed_bytes: 8,
        unpacked_bytes: 0,
    };
    let config = settings(8);
    let budget = config.budget.clone();
    let policy = Arc::new(IntegrityPolicy::new(0, 1).unwrap());
    let first = body(
        plan.clone(),
        store.clone(),
        None,
        None,
        policy.clone(),
        config.clone(),
    )
    .collect();
    let second = body(plan, store, None, None, policy, config).collect();
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(first, second)
    })
    .await
    .unwrap();
    assert_eq!(&a.unwrap().to_bytes()[..], b"abcdefgh");
    assert_eq!(&b.unwrap().to_bytes()[..], b"abcdefgh");
    assert_eq!(budget.available_permits(), 8);
}

#[tokio::test]
async fn merged_read_uses_hot_cache_and_cold_ranges_together() {
    use crate::distributor::dedup::hot_pack::{Builder, CacheHit, Index, SourceRange};
    let cold = Arc::new(CountStore::default());
    cold.inner
        .put(&Path::from("pack"), Bytes::from_static(b"abcdXXXX").into())
        .await
        .unwrap();
    let hot = Arc::new(InMemory::new());
    let mut builder = Builder::new(4, 1).unwrap();
    builder
        .add(
            SourceRange {
                object_key: "pack".into(),
                offset: 4,
                length: 4,
            },
            b"efgh",
        )
        .unwrap();
    let pack = builder.seal().unwrap();
    hot.put(&Path::from("hot"), pack.bytes.into())
        .await
        .unwrap();
    let mut index = Index::new(8, 8).unwrap();
    index
        .insert(CacheHit {
            pack_id: uuid::Uuid::new_v4(),
            pack_key: Path::from("hot"),
            entry: pack.entries[0].clone(),
        })
        .unwrap();
    let context = HotRead {
        store: hot,
        index: Arc::new(index),
        events: None,
        timeout: std::time::Duration::from_secs(1),
        prefetch: None,
    };
    let plan = ArchivePlan {
        segments: vec![piece(4, 4), piece(0, 4)],
        compressed_bytes: 8,
        unpacked_bytes: 0,
    };
    let result = body(
        plan,
        cold.clone(),
        Some(context),
        None,
        Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
        settings(8),
    )
    .collect()
    .await
    .unwrap()
    .to_bytes();
    assert_eq!(&result[..], b"efghabcd");
    assert_eq!(cold.reads.load(Ordering::SeqCst), 1);
    assert!(cold.ranges.lock().unwrap()[0].contains("0..4"));
}
