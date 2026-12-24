//! Read multipart listings from the staging bucket, including SeaweedFS.
use std::collections::HashSet;

use anyhow::{ensure, Context};
use s3::{
    command::Command,
    request::{tokio_backend::ReqwestRequest, Request},
};
use serde::Deserialize;

use crate::shared::s3_telemetry;

// SeaweedFS omits StorageClass. Recovery only needs the key and upload ID.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct MultipartPage {
    bucket: String,
    is_truncated: bool,
    next_key_marker: Option<String>,
    next_upload_id_marker: Option<String>,
    #[serde(rename = "Upload", default)]
    uploads: Vec<MultipartUpload>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct MultipartUpload {
    key: String,
    upload_id: String,
}

pub(super) async fn list_multipart_ids(
    bucket: &s3::Bucket,
    object_key: &str,
) -> anyhow::Result<Vec<String>> {
    s3_telemetry::multipart(
        bucket,
        "staging",
        s3_telemetry::MultipartOperation::List,
        read_multipart_ids(bucket, object_key),
    )
    .await
}

async fn read_multipart_ids(bucket: &s3::Bucket, object_key: &str) -> anyhow::Result<Vec<String>> {
    let mut marker = (None, None);
    let mut seen = HashSet::new();
    let mut ids = Vec::new();

    loop {
        ensure!(
            seen.insert(marker.clone()),
            "S3 multipart listing repeated a cursor"
        );
        let command = Command::ListMultipartUploads {
            prefix: Some(object_key),
            delimiter: None,
            key_marker: marker.0,
            upload_id_marker: marker.1,
            max_uploads: None,
        };
        let request = ReqwestRequest::new(bucket, "/", command).await?;
        let response = request.response_data(false).await?;
        ensure!(
            response.status_code() == 200,
            "S3 multipart listing returned HTTP {}",
            response.status_code()
        );
        let page: MultipartPage = quick_xml::de::from_reader(response.as_slice())
            .context("invalid S3 multipart listing")?;
        ensure!(
            page.bucket == bucket.name(),
            "unexpected multipart listing bucket"
        );
        for upload in page.uploads {
            if upload.key == object_key {
                ensure!(!upload.upload_id.is_empty(), "empty multipart upload ID");
                ids.push(upload.upload_id);
            }
        }
        if !page.is_truncated {
            return Ok(ids);
        }
        let key_marker = page
            .next_key_marker
            .filter(|key| !key.is_empty())
            .context("truncated S3 multipart listing has no next key marker")?;
        marker = (Some(key_marker), page.next_upload_id_marker);
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/hot_multipart.rs"]
mod tests;
