use std::{convert::Infallible, time::Duration};

use axum::{body::Body, routing::get, Router};
use bytes::Bytes;
use futures_util::StreamExt;
use open_workshop_storage::shared::shutdown;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[test]
fn grace_period_must_be_explicit_and_positive() {
    assert!(shutdown::grace_period(None).is_err());
    assert!(shutdown::grace_period(Some("0")).is_err());
    assert!(shutdown::grace_period(Some("bad")).is_err());
    assert_eq!(
        shutdown::grace_period(Some("3")).unwrap(),
        Duration::from_secs(3)
    );
}

#[tokio::test]
async fn active_stream_drains_before_service_stops() {
    let (release_tx, release_rx) = oneshot::channel();
    let release = std::sync::Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
    let app = Router::new().route(
        "/file",
        get(move || {
            let release = release.clone();
            async move {
                let first = futures_util::stream::once(async {
                    Ok::<_, Infallible>(Bytes::from_static(b"first"))
                });
                let last = futures_util::stream::once(async move {
                    release.lock().await.take().unwrap().await.unwrap();
                    Ok::<_, Infallible>(Bytes::from_static(b"last"))
                });
                Body::from_stream(first.chain(last))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let token = CancellationToken::new();
    let service_token = token.clone();
    let (signal_tx, signal_rx) = oneshot::channel();
    let driver = tokio::spawn(shutdown::drive(
        async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(service_token.cancelled_owned())
                .await?;
            Ok(())
        },
        async move {
            signal_rx.await?;
            Ok(())
        },
        token.clone(),
        Duration::from_secs(5),
    ));
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    client
        .write_all(b"GET /file HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buffer = vec![0; 4096];
    let n = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&buffer[..n]).contains("200 OK"));
    signal_tx.send(()).unwrap();
    token.cancelled().await;
    assert!(
        !driver.is_finished(),
        "the active response must be allowed to finish"
    );
    release_tx.send(()).unwrap();
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).await.unwrap();
    assert!(rest.windows(4).any(|window| window == b"last"));
    tokio::time::timeout(Duration::from_secs(5), driver)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn bounded_shutdown_reports_a_timeout() {
    let token = CancellationToken::new();
    let result = shutdown::drive(
        std::future::pending(),
        async { Ok(()) },
        token.clone(),
        Duration::from_millis(10),
    )
    .await;
    assert!(token.is_cancelled());
    assert!(result.unwrap_err().to_string().contains("grace period"));
}

#[tokio::test]
async fn detached_archive_preparation_finishes_before_service_shutdown() {
    let tracker = TaskTracker::new();
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let (finished_tx, finished_rx) = oneshot::channel();
    let service_tracker = tracker.clone();
    let (signal_tx, signal_rx) = oneshot::channel();
    let token = CancellationToken::new();
    let service_token = token.clone();
    let driver = tokio::spawn(shutdown::drive(
        shutdown::drain_tracked(
            async move {
                let task = open_workshop_storage::shared::telemetry::spawn_with_context(
                    &service_tracker,
                    async move {
                        started_tx.send(()).unwrap();
                        release_rx.await.unwrap();
                        finished_tx.send(()).unwrap();
                    },
                );
                // A disconnected client drops its JoinHandle, not the work.
                drop(task);
                service_token.cancelled().await;
                Ok(())
            },
            tracker,
        ),
        async move {
            signal_rx.await?;
            Ok(())
        },
        token.clone(),
        Duration::from_secs(5),
    ));
    started_rx.await.unwrap();
    signal_tx.send(()).unwrap();
    token.cancelled().await;
    assert!(!driver.is_finished(), "shutdown must await detached work");
    release_tx.send(()).unwrap();
    finished_rx.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), driver)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
