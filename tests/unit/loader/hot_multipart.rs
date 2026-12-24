use super::*;
use axum::{extract::RawQuery, routing::get, Router};

async fn mock_bucket(
    response: impl Fn(Option<String>) -> &'static str + Clone + Send + Sync + 'static,
) -> anyhow::Result<(Box<s3::Bucket>, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let app = Router::new().fallback(get(move |RawQuery(query)| {
        let response = response.clone();
        async move { response(query) }
    }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let credentials = s3::creds::Credentials::new(Some("test"), Some("test"), None, None, None)?;
    let bucket = s3::Bucket::new(
        "staging",
        s3::Region::Custom {
            region: "test".into(),
            endpoint,
        },
        credentials,
    )?
    .with_path_style();
    Ok((bucket, server))
}

#[tokio::test]
async fn lists_only_exact_key_across_pages_without_storage_class() -> anyhow::Result<()> {
    let (bucket, server) = mock_bucket(|query| {
        let query = query.unwrap_or_default();
        assert!(query.contains("prefix=incoming%2Fitem"));
        if !query.contains("key-marker=") {
            r#"<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Bucket>staging</Bucket><IsTruncated>true</IsTruncated>
                <NextKeyMarker>incoming/item</NextKeyMarker><NextUploadIdMarker>one</NextUploadIdMarker>
                <Upload><Key>incoming/item</Key><Initiated>2026-12-23T08:13:25Z</Initiated><UploadId>one</UploadId></Upload>
               </ListMultipartUploadsResult>"#
        } else {
            assert!(query.contains("upload-id-marker=one"));
            r#"<ListMultipartUploadsResult>
                <Bucket>staging</Bucket><IsTruncated>false</IsTruncated>
                <Upload><Key>incoming/item</Key><UploadId>two</UploadId></Upload>
                <Upload><Key>incoming/item-other</Key><UploadId>unrelated</UploadId></Upload>
               </ListMultipartUploadsResult>"#
        }
    })
    .await?;
    let ids = list_multipart_ids(&bucket, "incoming/item").await?;
    server.abort();
    assert_eq!(ids, ["one", "two"]);
    Ok(())
}

#[tokio::test]
async fn rejects_incomplete_multipart_listings() -> anyhow::Result<()> {
    let (bucket, server) = mock_bucket(|_| {
        "<ListMultipartUploadsResult><Bucket>staging</Bucket><IsTruncated>true</IsTruncated></ListMultipartUploadsResult>"
    })
    .await?;
    let result = list_multipart_ids(&bucket, "incoming/item").await;
    server.abort();
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("no next key marker"));
    Ok(())
}
