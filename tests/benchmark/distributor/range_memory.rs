//! Manual Linux benchmark with isolated in-memory object-store fixtures.
//! Run in separate processes, e.g. OW_BENCH_CLIENTS=8 cargo test --locked
//! --all-features --test range_memory_bench -- --ignored --nocapture.
#![cfg(all(feature = "dedup-storage", target_os = "linux"))]
use bytes::Bytes;
use http_body_util::BodyExt;
use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
use open_workshop_storage::distributor::dedup::{
    integrity::IntegrityPolicy,
    lookahead,
    plan::{ArchivePlan, Segment},
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual memory benchmark"]
async fn measure_concurrent_active_downloads() {
    let clients: usize = std::env::var("OW_BENCH_CLIENTS").unwrap().parse().unwrap();
    assert!((1..=16).contains(&clients));
    let store = Arc::new(InMemory::new());
    let settings = lookahead::Settings::new(
        64,
        4 * 1024 * 1024,
        2,
        4 * 1024 * 1024,
        64 * 1024 * 1024,
        64 * 1024 * 1024,
        Duration::from_secs(60),
    )
    .unwrap();
    let payload = vec![42u8; 4 * 1024 * 1024];
    for i in 0..clients {
        store
            .put(
                &Path::from(format!("pack/{i}")),
                Bytes::copy_from_slice(&payload).into(),
            )
            .await
            .unwrap();
    }
    drop(payload);
    let (ready_tx, mut ready_rx) = tokio::sync::mpsc::channel(clients);
    let (release_tx, release_rx) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let mut tasks = Vec::new();
    for i in 0..clients {
        let mut release = release_rx.clone();
        let tx = ready_tx.clone();
        let cold = store.clone();
        let config = settings.clone();
        tasks.push(tokio::spawn(async move {
            let segments = (0..4)
                .map(|n| Segment::Range {
                    key: format!("pack/{i}"),
                    start: n * 1024 * 1024,
                    length: 1024 * 1024,
                })
                .collect();
            let plan = ArchivePlan {
                segments,
                compressed_bytes: 4 * 1024 * 1024,
                unpacked_bytes: 0,
            };
            let mut body = lookahead::body(
                plan,
                cold,
                None,
                None,
                Arc::new(IntegrityPolicy::new(0, 1).unwrap()),
                config,
            );
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            tx.send(first.len()).await.unwrap();
            while !*release.borrow() {
                release.changed().await.unwrap();
            }
            drop(first);
            let mut total = 1024 * 1024;
            while let Some(frame) = body.frame().await {
                total += frame.unwrap().into_data().unwrap().len();
            }
            assert_eq!(total, 4 * 1024 * 1024);
        }));
    }
    for _ in 0..clients {
        ready_rx.recv().await.unwrap();
    }
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    for line in status
        .lines()
        .filter(|s| s.starts_with("VmRSS:") || s.starts_with("VmHWM:"))
    {
        println!("BENCH {line}");
    }
    println!(
        "BENCH clients={clients} first_frames_ms={}",
        started.elapsed().as_millis()
    );
    release_tx.send(true).unwrap();
    for t in tasks {
        t.await.unwrap();
    }
    println!("BENCH total_ms={}", started.elapsed().as_millis());
}
