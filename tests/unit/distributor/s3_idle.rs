use super::*;
use std::sync::{Arc, Mutex};

use axum::{
    body::Body,
    http::{header, HeaderMap, StatusCode},
    routing::get,
    Router,
};
use futures_util::StreamExt;
use object_store::{aws::AmazonS3Builder, path::Path, ObjectStoreExt};

#[tokio::test]
async fn stalled_response_retries_only_the_missing_bytes() {
    let ranges = Arc::new(Mutex::new(Vec::new()));
    let server_ranges = ranges.clone();
    let app = Router::new().route(
        "/{*path}",
        get(move |headers: HeaderMap| {
            let ranges = server_ranges.clone();
            async move {
                let range = headers
                    .get(header::RANGE)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned();
                ranges.lock().unwrap().push(range.clone());
                if range == "bytes=0-5" {
                    let first = futures_util::stream::once(async {
                        Ok::<_, io::Error>(Bytes::from_static(b"abc"))
                    });
                    let stalled = futures_util::stream::pending::<Result<Bytes, io::Error>>();
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [
                            (header::CONTENT_RANGE, "bytes 0-5/6"),
                            (header::CONTENT_LENGTH, "6"),
                            (header::ETAG, "\"stable\""),
                        ],
                        Body::from_stream(first.chain(stalled)),
                    )
                } else {
                    assert_eq!(range, "bytes=3-5");
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [
                            (header::CONTENT_RANGE, "bytes 3-5/6"),
                            (header::CONTENT_LENGTH, "3"),
                            (header::ETAG, "\"stable\""),
                        ],
                        Body::from("def"),
                    )
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let store = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name("test")
        .with_region("test")
        .with_access_key_id("test")
        .with_secret_access_key("test")
        .with_virtual_hosted_style_request(false)
        .with_client_options(ClientOptions::new().with_timeout(Duration::from_secs(3)))
        .with_allow_http(true)
        .with_http_connector(IdleConnector(Duration::from_millis(100)))
        .build()
        .unwrap();
    let value = tokio::time::timeout(
        Duration::from_secs(3),
        store.get_range(&Path::from("object"), 0..6),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&value[..], b"abcdef");
    assert_eq!(&*ranges.lock().unwrap(), &["bytes=0-5", "bytes=3-5"]);
    server.abort();
}
