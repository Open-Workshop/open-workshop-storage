use super::*;
use crate::distributor::dedup::hot_pack::{Builder, CacheHit, SourceRange};
use bytes::Bytes;
use http_body_util::BodyExt;
use object_store::memory::InMemory;
use sha2::Digest;

#[tokio::test]
async fn slow_hot_store_falls_back_to_cold_without_marking_corrupt() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let cold = Arc::new(InMemory::new());
    let hot_inner = InMemory::new();
    let path = Path::from("pack");
    cold.put(&path, Bytes::from_static(b"data").into())
        .await
        .unwrap();
    hot_inner
        .put(&path, Bytes::from_static(b"data").into())
        .await
        .unwrap();
    let mut builder = Builder::new(4, 1).unwrap();
    builder
        .add(
            SourceRange {
                object_key: "pack".into(),
                offset: 0,
                length: 4,
            },
            b"data",
        )
        .unwrap();
    let pack = builder.seal().unwrap();
    let id = uuid::Uuid::new_v4();
    let mut index = Index::new(1, 1).unwrap();
    index
        .insert(CacheHit {
            pack_id: id,
            pack_key: path,
            entry: pack.entries[0].clone(),
        })
        .unwrap();
    let hot = Arc::new(ThrottledStore::new(
        hot_inner,
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(2),
            ..Default::default()
        },
    ));
    let (events, mut received) = tokio::sync::mpsc::channel(1);
    let context = HotRead {
        store: hot,
        index: Arc::new(index),
        events: Some(events),
        timeout: Duration::from_millis(20),
        prefetch: None,
    };
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: "pack".into(),
            start: 0,
            length: 4,
        }],
        compressed_bytes: 4,
        unpacked_bytes: 4,
    };
    let body = body_with_hot_context(plan, cold, Some(context), None);
    let bytes = tokio::time::timeout(Duration::from_secs(1), body.collect())
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
    assert_eq!(bytes, &b"data"[..]);
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn streaming_uses_verified_hot_bytes_and_falls_back_to_cold() {
    let cold = Arc::new(InMemory::new());
    let hot = Arc::new(InMemory::new());
    cold.put(
        &Path::from("cold/pack"),
        Bytes::from_static(b"0123456789").into(),
    )
    .await
    .unwrap();
    let source = SourceRange {
        object_key: "cold/pack".into(),
        offset: 2,
        length: 4,
    };
    let mut builder = Builder::new(16, 1).unwrap();
    builder.add(source.clone(), b"2345").unwrap();
    let pack = builder.seal().unwrap();
    let hot_key = Path::from("hot/pack");
    hot.put(&hot_key, pack.bytes.into()).await.unwrap();
    let mut index = Index::new(10, 100).unwrap();
    index
        .insert(CacheHit {
            pack_id: uuid::Uuid::new_v4(),
            pack_key: hot_key.clone(),
            entry: pack.entries[0].clone(),
        })
        .unwrap();
    let index = Arc::new(index);
    let plan = ArchivePlan {
        segments: vec![
            Segment::Inline(Bytes::from_static(b"A")),
            Segment::Range {
                key: "cold/pack".into(),
                start: 2,
                length: 4,
            },
            Segment::Inline(Bytes::from_static(b"Z")),
        ],
        compressed_bytes: 6,
        unpacked_bytes: 0,
    };
    cold.delete(&Path::from("cold/pack")).await.unwrap();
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
    assert_eq!(body.collect().await.unwrap().to_bytes(), &b"A2345Z"[..]);
    cold.put(
        &Path::from("cold/pack"),
        Bytes::from_static(b"0123456789").into(),
    )
    .await
    .unwrap();
    let mut wrong = Index::new(10, 100).unwrap();
    let mut hit = CacheHit {
        pack_id: uuid::Uuid::new_v4(),
        pack_key: hot_key.clone(),
        entry: pack.entries[0].clone(),
    };
    hit.entry.length = 3;
    hit.entry.sha256 = sha2::Sha256::digest(b"234").into();
    assert!(wrong.insert(hit).is_err());
    hot.put(&hot_key, Bytes::from_static(b"XXXX").into())
        .await
        .unwrap();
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
    assert_eq!(body.collect().await.unwrap().to_bytes(), &b"A2345Z"[..]);
    hot.delete(&hot_key).await.unwrap();
    let body = body_with_hot_cache(
        plan,
        cold,
        Some((hot, index, std::time::Duration::from_secs(1))),
        None,
    );
    assert_eq!(body.collect().await.unwrap().to_bytes(), &b"A2345Z"[..]);
}

#[tokio::test]
async fn hot_chunks_can_be_used_inside_a_merged_cold_range() {
    let cold = InMemory::new();
    let hot = InMemory::new();
    cold.put(
        &Path::from("cold/pack"),
        Bytes::from_static(b"01XXXX6789").into(),
    )
    .await
    .unwrap();
    let source = SourceRange {
        object_key: "cold/pack".into(),
        offset: 2,
        length: 4,
    };
    let mut builder = Builder::new(20, 2).unwrap();
    builder.add(source, b"2345").unwrap();
    let pack = builder.seal().unwrap();
    let key = Path::from("hot/pack");
    hot.put(&key, pack.bytes.into()).await.unwrap();
    let mut index = Index::new(10, 100).unwrap();
    index
        .insert(CacheHit {
            pack_id: uuid::Uuid::new_v4(),
            pack_key: key,
            entry: pack.entries[0].clone(),
        })
        .unwrap();
    assert_eq!(
        read_range(
            &cold,
            Some((&hot, &index, None, std::time::Duration::from_secs(1))),
            "cold/pack",
            0,
            10
        )
        .await
        .unwrap(),
        &b"0123456789"[..]
    );
    // A partial HTTP range doesn't trust an unverifiable piece of a cached
    // chunk; it falls back to the corresponding cold bytes.
    assert_eq!(
        read_range(
            &cold,
            Some((&hot, &index, None, std::time::Duration::from_secs(1))),
            "cold/pack",
            3,
            2
        )
        .await
        .unwrap(),
        &b"XX"[..]
    );
}

#[tokio::test]
async fn grouped_read_reports_each_verified_or_corrupted_block() {
    let cold = InMemory::new();
    let hot = InMemory::new();
    cold.put(&Path::from("cold"), Bytes::from_static(b"abcdef").into())
        .await
        .unwrap();
    let mut builder = Builder::new(6, 3).unwrap();
    for (offset, bytes) in [(0, &b"ab"[..]), (2, &b"cd"[..]), (4, &b"ef"[..])] {
        builder
            .add(
                SourceRange {
                    object_key: "cold".into(),
                    offset,
                    length: 2,
                },
                bytes,
            )
            .unwrap();
    }
    let pack = builder.seal().unwrap();
    let mut corrupt = pack.bytes.to_vec();
    corrupt[2] ^= 0xff;
    let key = Path::from("hot");
    hot.put(&key, corrupt.into()).await.unwrap();
    let id = uuid::Uuid::new_v4();
    let mut index = Index::new(3, 3).unwrap();
    for entry in pack.entries {
        index
            .insert(CacheHit {
                pack_id: id,
                pack_key: key.clone(),
                entry,
            })
            .unwrap();
    }
    let (events, mut received) = tokio::sync::mpsc::channel(3);
    let body = read_range(
        &cold,
        Some((
            &hot,
            &index,
            Some(&events),
            std::time::Duration::from_secs(1),
        )),
        "cold",
        0,
        6,
    )
    .await
    .unwrap();
    assert_eq!(body, "abcdef");
    assert!(matches!(received.recv().await, Some(Event::Hit(value)) if value == id));
    assert!(matches!(received.recv().await, Some(Event::Invalid(value)) if value == id));
    assert!(matches!(received.recv().await, Some(Event::Hit(value)) if value == id));
}

#[tokio::test]
async fn overlapping_index_entries_do_not_join_or_corrupt_a_range() {
    let cold = InMemory::new();
    let hot = InMemory::new();
    cold.put(&Path::from("cold"), Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    let mut builder = Builder::new(9, 3).unwrap();
    for (offset, bytes) in [(0, &b"abcd"[..]), (1, &b"b"[..]), (4, &b"efgh"[..])] {
        builder
            .add(
                SourceRange {
                    object_key: "cold".into(),
                    offset,
                    length: bytes.len() as u64,
                },
                bytes,
            )
            .unwrap();
    }
    let pack = builder.seal().unwrap();
    let key = Path::from("hot");
    hot.put(&key, pack.bytes.into()).await.unwrap();
    let mut index = Index::new(8, 8).unwrap();
    let id = uuid::Uuid::new_v4();
    for entry in pack.entries {
        index
            .insert(CacheHit {
                pack_id: id,
                pack_key: key.clone(),
                entry,
            })
            .unwrap();
    }
    assert_eq!(
        read_range(
            &cold,
            Some((&hot, &index, None, std::time::Duration::from_secs(1))),
            "cold",
            0,
            8
        )
        .await
        .unwrap(),
        "abcdefgh"
    );
}

#[tokio::test]
async fn verified_hits_and_corruption_are_reported_without_blocking_response() {
    let cold = Arc::new(InMemory::new());
    let hot = Arc::new(InMemory::new());
    cold.put(&Path::from("cold/a"), Bytes::from_static(b"data").into())
        .await
        .unwrap();
    let source = SourceRange {
        object_key: "cold/a".into(),
        offset: 0,
        length: 4,
    };
    let mut builder = Builder::new(4, 1).unwrap();
    builder.add(source, b"data").unwrap();
    let pack = builder.seal().unwrap();
    let key = Path::from("hot/a");
    hot.put(&key, pack.bytes.into()).await.unwrap();
    let id = uuid::Uuid::new_v4();
    let mut index = Index::new(1, 1).unwrap();
    index
        .insert(CacheHit {
            pack_id: id,
            pack_key: key.clone(),
            entry: pack.entries[0].clone(),
        })
        .unwrap();
    let (events, mut received) = tokio::sync::mpsc::channel(1);
    let context = HotRead {
        store: hot.clone(),
        index: Arc::new(index),
        events: Some(events),
        timeout: std::time::Duration::from_secs(1),
        prefetch: None,
    };
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: "cold/a".into(),
            start: 0,
            length: 4,
        }],
        compressed_bytes: 4,
        unpacked_bytes: 4,
    };
    let body = body_with_hot_context(plan.clone(), cold.clone(), Some(context.clone()), None);
    assert_eq!(body.collect().await.unwrap().to_bytes(), &b"data"[..]);
    assert!(matches!(received.recv().await, Some(Event::Hit(value)) if value==id));
    hot.put(&key, Bytes::from_static(b"bad!").into())
        .await
        .unwrap();
    let body = body_with_hot_context(plan, cold, Some(context), None);
    assert_eq!(body.collect().await.unwrap().to_bytes(), &b"data"[..]);
    assert!(matches!(received.recv().await, Some(Event::Invalid(value)) if value==id));
}
