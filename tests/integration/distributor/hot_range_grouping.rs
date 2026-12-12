#![cfg(all(feature = "dedup-storage", unix))]

#[path = "../../common/mod.rs"]
mod common;

use axum::{
    extract::{Path as AxumPath, State},
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
    Router,
};
use bytes::Bytes;
use http_body_util::BodyExt;
use object_store::{aws::AmazonS3Builder, path::Path, ObjectStore};
use open_workshop_storage::distributor::dedup::{
    hot_pack::{Builder, CacheHit, Index, SourceRange},
    plan::{ArchivePlan, Segment},
    stream,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Default)]
struct Server {
    objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    reads: Arc<Mutex<Vec<(String, u64, u64)>>>,
    hot_missing: bool,
}

async fn get_object(
    State(state): State<Server>,
    AxumPath((_bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let data = state.objects.lock().unwrap().get(&key).cloned().unwrap();
    let range = headers
        .get(header::RANGE)
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("bytes=")
        .unwrap();
    let (start, end) = range.split_once('-').unwrap();
    let start: usize = start.parse().unwrap();
    let end: usize = end.parse().unwrap();
    state
        .reads
        .lock()
        .unwrap()
        .push((key.clone(), start as u64, (end + 1) as u64));
    tokio::time::sleep(Duration::from_millis(20)).await;
    if key == "hot" && state.hot_missing {
        return StatusCode::NOT_FOUND.into_response();
    }
    (
        StatusCode::PARTIAL_CONTENT,
        [
            (
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{}", data.len()),
            ),
            (header::CONTENT_LENGTH, (end + 1 - start).to_string()),
        ],
        data[start..=end].to_vec(),
    )
        .into_response()
}

async fn run_case(
    gap: bool,
    corrupt: bool,
    hot_missing: bool,
    range: (u64, u64),
    hot: bool,
    max_hits: usize,
    cached_mask: u8,
) -> (Bytes, Vec<(String, u64, u64)>, Duration) {
    let (start, length) = range;
    let server = Server {
        hot_missing,
        ..Server::default()
    };
    let mut builder = Builder::new(16, 5).unwrap();
    for (i, chunk) in [b"ab", b"cd", b"ef", b"gh"].into_iter().enumerate() {
        if gap && i == 2 {
            builder
                .add(
                    SourceRange {
                        object_key: "other".into(),
                        offset: 0,
                        length: 2,
                    },
                    b"XY",
                )
                .unwrap();
        }
        builder
            .add(
                SourceRange {
                    object_key: "cold".into(),
                    offset: (i * 2) as u64,
                    length: 2,
                },
                chunk,
            )
            .unwrap();
    }
    let pack = builder.seal().unwrap();
    let mut pack_bytes = pack.bytes.to_vec();
    if corrupt {
        pack_bytes[2] ^= 0xff;
    }
    server
        .objects
        .lock()
        .unwrap()
        .insert("cold".into(), b"abcdefgh".to_vec());
    server
        .objects
        .lock()
        .unwrap()
        .insert("hot".into(), pack_bytes);
    let mut index = Index::new(max_hits, 16).unwrap();
    let id = uuid::Uuid::new_v4();
    for entry in pack.entries.into_iter().filter(|e| {
        e.source.object_key == "cold" && cached_mask & (1 << (e.source.offset / 2)) != 0
    }) {
        index
            .insert(CacheHit {
                pack_id: id,
                pack_key: Path::from("hot"),
                entry,
            })
            .unwrap();
    }
    let endpoint = common::spawn_server(
        Router::new()
            .route("/{bucket}/{*key}", get(get_object))
            .with_state(server.clone()),
    )
    .await;
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(&endpoint.base_url)
            .with_bucket_name("test")
            .with_region("test")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()
            .unwrap(),
    );
    let plan = ArchivePlan {
        segments: vec![Segment::Range {
            key: "cold".into(),
            start,
            length,
        }],
        compressed_bytes: length,
        unpacked_bytes: length,
    };
    let started = Instant::now();
    let response = stream::body_with_hot_cache(
        plan,
        store.clone(),
        hot.then(|| (store, Arc::new(index), Duration::from_secs(2))),
        None,
    )
    .collect()
    .await
    .unwrap()
    .to_bytes();
    let duration = started.elapsed();
    let reads = server.reads.lock().unwrap().clone();
    (response, reads, duration)
}

#[tokio::test]
async fn contiguous_hits_match_one_cold_request() {
    let (cold, cold_reads, cold_time) = run_case(false, false, false, (0, 8), false, 16, 15).await;
    let (hot, hot_reads, hot_time) = run_case(false, false, false, (0, 8), true, 16, 15).await;
    eprintln!(
        "cold: {:?}, {:?}; hot: {:?}, {:?}",
        cold_reads, cold_time, hot_reads, hot_time
    );
    assert_eq!(cold, hot);
    assert_eq!(cold_reads, vec![("cold".into(), 0, 8)]);
    assert_eq!(hot_reads, vec![("hot".into(), 0, 8)]);
}

#[tokio::test]
async fn gaps_corruption_and_partial_ranges_preserve_original_bytes() {
    let (body, reads, _) = run_case(true, false, false, (0, 8), true, 16, 15).await;
    assert_eq!(body, "abcdefgh");
    assert_eq!(reads, vec![("hot".into(), 0, 4), ("hot".into(), 6, 10)]);
    let (body, reads, _) = run_case(false, true, false, (0, 8), true, 16, 15).await;
    assert_eq!(body, "abcdefgh");
    assert_eq!(reads, vec![("hot".into(), 0, 8), ("cold".into(), 2, 4)]);
    let (body, reads, _) = run_case(false, false, false, (1, 6), true, 16, 15).await;
    assert_eq!(body, "bcdefg");
    assert_eq!(
        reads,
        vec![
            ("hot".into(), 2, 6),
            ("cold".into(), 1, 2),
            ("cold".into(), 6, 7)
        ]
    );
    let (body, reads, _) = run_case(false, false, true, (0, 8), true, 16, 15).await;
    assert_eq!(body, "abcdefgh");
    assert_eq!(reads, vec![("hot".into(), 0, 8), ("cold".into(), 0, 8)]);
    let (body, reads, _) = run_case(false, false, false, (0, 8), true, 2, 15).await;
    assert_eq!(body, "abcdefgh");
    assert_eq!(reads, vec![("hot".into(), 0, 4), ("cold".into(), 4, 8)]);
    let (body, reads, _) = run_case(false, false, false, (0, 8), true, 16, 13).await;
    assert_eq!(body, "abcdefgh");
    assert_eq!(
        reads,
        vec![
            ("hot".into(), 0, 2),
            ("hot".into(), 4, 8),
            ("cold".into(), 2, 4)
        ]
    );
}
