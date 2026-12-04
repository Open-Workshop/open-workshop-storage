//! Short-lived direct access to immutable whole-file objects.

use std::collections::HashMap;

pub struct SignedUrls {
    bucket: Box<s3::Bucket>,
    prefix: String,
    ttl_seconds: u32,
}

impl SignedUrls {
    pub fn new(bucket: Box<s3::Bucket>, prefix: String, ttl_seconds: u32) -> anyhow::Result<Self> {
        if ttl_seconds == 0 || ttl_seconds > 300 {
            anyhow::bail!("signed URL lifetime must be between 1 and 300 seconds");
        }
        if !prefix.is_empty()
            && (prefix.starts_with('/')
                || prefix.ends_with('/')
                || object_store::path::Path::parse(&prefix).is_err())
        {
            anyhow::bail!("invalid object prefix");
        }
        Ok(Self {
            bucket,
            prefix,
            ttl_seconds,
        })
    }

    /// Only catalog-validated immutable object keys are eligible for signing.
    pub async fn get(&self, key: &str) -> anyhow::Result<String> {
        if !key.starts_with("objects/") || object_store::path::Path::parse(key).is_err() {
            anyhow::bail!("invalid whole-file object key");
        }
        let physical = if self.prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{}/{key}", self.prefix)
        };
        let params = HashMap::from([(
            "response-cache-control".to_owned(),
            "private, no-store".to_owned(),
        )]);
        Ok(self
            .bucket
            .presign_get(physical, self.ttl_seconds, Some(params))
            .await?)
    }
}
