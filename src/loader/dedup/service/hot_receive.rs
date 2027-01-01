//! Streaming incoming uploads into the dedicated queue bucket.
//!
//! Failures leave the durable attempt intact for reconciliation. The caller
//! must run this future independently of the HTTP connection's lifetime and
//! recover or abort the recorded multipart before releasing its reservation.
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use crate::shared::s3_telemetry;
use axum::body::Body;
use futures_util::TryStreamExt;
use object_store::{aws::AmazonS3Builder, path::Path, ClientOptions, ObjectStore, ObjectStoreExt};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::{
    hot_admission::HotAdmission,
    hot_multipart::list_multipart_ids,
    hot_parts::PartReader,
    hot_queue_config::HotQueueConfig,
    hot_resume::{OffsetConflict, Progress},
    hot_uploads::{Attempt, HotUploads},
};

pub struct HotReceiver {
    pub(super) work: Arc<super::work_progress::Registry>,
    uploads: HotUploads,
    bucket: Box<s3::Bucket>,
    store: Arc<dyn ObjectStore>,
    part_bytes: usize,
    upload_idle: std::time::Duration,
    active: tokio::sync::Semaphore,
    inflight: Mutex<HashSet<uuid::Uuid>>,
}

struct UploadGuard<'a> {
    inflight: &'a Mutex<HashSet<uuid::Uuid>>,
    id: uuid::Uuid,
}
impl Drop for UploadGuard<'_> {
    fn drop(&mut self) {
        self.inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.id);
    }
}

impl HotReceiver {
    pub async fn stored(&self, upload: uuid::Uuid) -> anyhow::Result<Attempt> {
        let attempt = self
            .uploads
            .get(upload)
            .await?
            .ok_or_else(|| anyhow::anyhow!("upload attempt missing"))?;
        if attempt.state != "stored" || attempt.sha256.is_none() {
            anyhow::bail!("incoming upload is not stored");
        }
        Ok(attempt)
    }
    /// Construct both S3 clients from the same validated bucket settings.
    pub async fn new(uploads: HotUploads, config: &HotQueueConfig) -> anyhow::Result<Self> {
        if !(5 * 1024 * 1024..=128 * 1024 * 1024).contains(&config.part_bytes) {
            anyhow::bail!("multipart part size must be between 5 MiB and 128 MiB");
        }
        if !(1..=3600).contains(&config.timeout_seconds) {
            anyhow::bail!("S3 timeout must be between 1 and 3600 seconds");
        }
        if config.max_concurrent_uploads == 0
            || config.max_concurrent_uploads > tokio::sync::Semaphore::MAX_PERMITS
            || config.max_concurrent_uploads as u64 > config.max_files
        {
            anyhow::bail!("invalid concurrent upload limit");
        }
        uploads.assert_storage(&config.storage_identity()?).await?;
        let credentials = s3::creds::Credentials::new(
            Some(&config.access_key),
            Some(&config.secret_key),
            None,
            None,
            None,
        )?;
        let timeout = std::time::Duration::from_secs(config.timeout_seconds);
        let bucket = s3::Bucket::new(
            &config.bucket,
            s3::Region::Custom {
                region: config.region.clone(),
                endpoint: config.endpoint.clone(),
            },
            credentials,
        )?
        .with_path_style()
        .with_request_timeout(timeout)?;
        let store: Arc<dyn ObjectStore> = Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(&config.endpoint)
                .with_bucket_name(&config.bucket)
                .with_region(&config.region)
                .with_access_key_id(&config.access_key)
                .with_secret_access_key(&config.secret_key)
                .with_client_options(ClientOptions::new().with_timeout(timeout))
                .with_allow_http(config.endpoint.starts_with("http://"))
                .with_virtual_hosted_style_request(false)
                .build()?,
        );
        let store = crate::shared::s3_telemetry::instrument(
            store,
            &config.endpoint,
            &config.bucket,
            "staging",
        )?;
        Ok(Self {
            uploads,
            work: Arc::default(),
            bucket,
            store,
            part_bytes: config.part_bytes,
            upload_idle: std::time::Duration::from_secs(config.upload_idle_seconds),
            active: tokio::sync::Semaphore::new(config.max_concurrent_uploads),
            inflight: Mutex::new(HashSet::new()),
        })
    }

    fn hold(&self, id: uuid::Uuid) -> anyhow::Result<UploadGuard<'_>> {
        let mut inflight = self
            .inflight
            .lock()
            .map_err(|_| anyhow::anyhow!("upload activity lock poisoned"))?;
        if !inflight.insert(id) {
            anyhow::bail!("upload operation already running");
        }
        Ok(UploadGuard {
            inflight: &self.inflight,
            id,
        })
    }

    pub async fn receive(
        &self,
        upload: uuid::Uuid,
        binding: [u8; 32],
        expected: u64,
        body: Body,
    ) -> anyhow::Result<Attempt> {
        self.receive_at(upload, binding, expected, None, body).await
    }

    pub(super) async fn receive_at(
        &self,
        upload: uuid::Uuid,
        binding: [u8; 32],
        expected: u64,
        offset: Option<u64>,
        body: Body,
    ) -> anyhow::Result<Attempt> {
        let max_size = (self.part_bytes as u64)
            .checked_mul(10_000)
            .ok_or_else(|| anyhow::anyhow!("multipart size overflow"))?;
        if expected == 0 || expected > max_size {
            anyhow::bail!("upload size exceeds multipart capacity");
        }
        let _guard = self.hold(upload)?;
        let _permit = self.active.acquire().await?;
        let size = offset.unwrap_or(0);
        let (attempt, multipart, mut parts, sha) =
            if let Some(attempt) = self.uploads.get(upload).await? {
                anyhow::ensure!(offset.is_some(), "upload already exists");
                let (parts, sha) = self
                    .uploads
                    .resume(&attempt, binding, expected, size)
                    .await?;
                let multipart = attempt
                    .multipart_id
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("multipart initiation incomplete"))?;
                (attempt, multipart, parts, sha)
            } else {
                anyhow::ensure!(size == 0, OffsetConflict);
                let attempt = self.uploads.begin(upload, binding, expected).await?;
                let initiated = s3_telemetry::multipart(
                    &self.bucket,
                    "staging",
                    s3_telemetry::MultipartOperation::Create,
                    self.bucket
                        .initiate_multipart_upload(&attempt.object_key, "application/octet-stream"),
                )
                .await?;
                let multipart = initiated.upload_id;
                self.uploads.set_multipart(&attempt, &multipart).await?;
                (attempt, multipart, Vec::new(), Sha256::new())
            };
        let mut reader =
            PartReader::new(body, expected, size, sha, self.upload_idle, self.part_bytes);
        let mut next = reader.next().await?;
        while let Some(bytes) = next {
            let end = reader.position;
            // Keep the exact prefix here. The reader can already be hashing later bytes.
            let prefix = (offset.is_some() && end < expected).then(|| reader.sha.clone());
            let save = async {
                let digest = prefix.as_ref().map(|_| Sha256::digest(&bytes).into());
                let part = s3_telemetry::multipart(
                    &self.bucket,
                    "staging",
                    s3_telemetry::MultipartOperation::UploadPart,
                    self.bucket.put_multipart_chunk(
                        bytes,
                        &attempt.object_key,
                        u32::try_from(parts.len() + 1)?,
                        &multipart,
                        "application/octet-stream",
                    ),
                )
                .await?;
                if let Some((digest, sha)) = digest.zip(prefix.as_ref()) {
                    self.uploads
                        .checkpoint(&attempt, &part, end, digest, sha)
                        .await?;
                }
                Ok(part)
            };
            let (part, following) = reader.while_saving(save).await?;
            parts.push(part);
            next = following;
        }
        let digest: [u8; 32] = reader.sha.finalize().into();
        self.uploads.completing(&attempt, digest).await?;
        s3_telemetry::multipart(
            &self.bucket,
            "staging",
            s3_telemetry::MultipartOperation::Complete,
            self.bucket
                .complete_multipart_upload(&attempt.object_key, &multipart, parts),
        )
        .await?;
        let metadata = self
            .store
            .head(&Path::from(attempt.object_key.clone()))
            .await?;
        if metadata.size != expected {
            anyhow::bail!("S3 object size does not match upload");
        }
        self.uploads.mark_stored(&attempt).await?;
        self.uploads
            .get(upload)
            .await?
            .ok_or_else(|| anyhow::anyhow!("stored upload disappeared"))
    }

    /// Reconcile a completion whose response was lost. Readback is performed
    /// only on this ambiguous path; no receipt is published for a mismatch.
    pub async fn reconcile_completed(&self, upload: uuid::Uuid) -> anyhow::Result<bool> {
        let _guard = self.hold(upload)?;
        let attempt = self
            .uploads
            .get(upload)
            .await?
            .ok_or_else(|| anyhow::anyhow!("upload attempt missing"))?;
        self.reconcile_attempt(&attempt).await
    }

    async fn reconcile_attempt(&self, attempt: &Attempt) -> anyhow::Result<bool> {
        if attempt.state == "stored" {
            return Ok(true);
        }
        if attempt.state != "completing" {
            return Ok(false);
        }
        let expected = attempt
            .sha256
            .ok_or_else(|| anyhow::anyhow!("upload digest missing"))?;
        let result = match self
            .store
            .get(&Path::from(attempt.object_key.clone()))
            .await
        {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let mut stream = result.into_stream();
        let mut size = 0u64;
        let mut sha = Sha256::new();
        while let Some(bytes) = stream.try_next().await? {
            size = size
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| anyhow::anyhow!("S3 object size overflow"))?;
            if size > attempt.size {
                anyhow::bail!("S3 object exceeds expected size");
            }
            sha.update(bytes);
        }
        if size != attempt.size || sha.finalize().as_slice() != expected {
            anyhow::bail!("S3 object does not match incoming upload");
        }
        self.uploads.mark_stored(attempt).await?;
        Ok(true)
    }

    pub(super) fn active_upload(&self, id: uuid::Uuid) -> bool {
        self.inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains(&id)
    }

    pub(super) async fn progress(&self, id: uuid::Uuid) -> anyhow::Result<Progress> {
        self.uploads
            .progress(id, self.active_upload(id), &self.work)
            .await
    }

    pub(super) async fn parts(&self, id: uuid::Uuid) -> anyhow::Result<Vec<serde_json::Value>> {
        self.uploads.parts(id).await
    }

    pub async fn pending(&self, age_seconds: u64, limit: u32) -> anyhow::Result<Vec<uuid::Uuid>> {
        self.uploads.pending(age_seconds, limit).await
    }

    pub async fn attempt_state(&self, upload: uuid::Uuid) -> anyhow::Result<Option<String>> {
        Ok(self.uploads.get(upload).await?.map(|value| value.state))
    }

    /// Call only after the configured grace has passed since startup and the
    /// last activity. A live upload in this process excludes this operation.
    pub async fn recover_pending(&self, upload: uuid::Uuid) -> anyhow::Result<()> {
        let _guard = self.hold(upload)?;
        if self.uploads.retained(upload).await? {
            return Ok(());
        }

        let Some(attempt) = self.uploads.get(upload).await? else {
            return Ok(());
        };
        if attempt.state == "stored" {
            return Ok(());
        }
        if attempt.state == "completing" && self.reconcile_attempt(&attempt).await? {
            return Ok(());
        }
        self.uploads.claim_cleanup(&attempt).await?;
        self.abort_parts(&attempt, attempt.admission_state == "stored")
            .await
    }

    pub(super) async fn cancel_partial(
        &self,
        admission: &HotAdmission,
        id: uuid::Uuid,
    ) -> anyhow::Result<bool> {
        if self.active_upload(id) {
            return Ok(false);
        }
        let _guard = self.hold(id)?;
        if let Some(attempt) = self.uploads.get(id).await? {
            match (attempt.admission_state.as_str(), attempt.state.as_str()) {
                ("reserved", "receiving") if self.uploads.claim_partial(&attempt).await? => {}
                ("reserved", "deleting") => {}
                _ => return Ok(false),
            }
            self.abort_parts(&attempt, true).await?;
        }
        admission.retire_cancelled(id).await
    }

    async fn abort_parts(&self, attempt: &Attempt, release: bool) -> anyhow::Result<()> {
        for multipart_id in list_multipart_ids(&self.bucket, &attempt.object_key).await? {
            s3_telemetry::multipart(
                &self.bucket,
                "staging",
                s3_telemetry::MultipartOperation::Abort,
                self.bucket.abort_upload(&attempt.object_key, &multipart_id),
            )
            .await?;
        }
        let path = Path::from(attempt.object_key.clone());
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        match self.store.head(&path).await {
            Err(object_store::Error::NotFound { .. }) => {}
            Ok(_) => anyhow::bail!("S3 object remains after recovery cleanup"),
            Err(error) => return Err(error.into()),
        }
        if !list_multipart_ids(&self.bucket, &attempt.object_key)
            .await?
            .is_empty()
        {
            anyhow::bail!("multipart upload remains after recovery cleanup");
        }
        self.uploads.finish_cleanup(attempt, release).await
    }

    /// Retire a completed source only after no queued job still references it.
    /// Deletion stays recorded until S3 confirms absence, including on retry.
    pub async fn release_stored(&self, upload: uuid::Uuid) -> anyhow::Result<()> {
        let _guard = self.hold(upload)?;
        let Some(attempt) = self.uploads.get(upload).await? else {
            if self.uploads.is_released(upload).await? {
                return Ok(());
            }
            anyhow::bail!("upload attempt is missing");
        };
        if !matches!(attempt.state.as_str(), "stored" | "deleting") {
            anyhow::bail!("upload is not ready for release");
        }
        self.uploads.claim_cleanup(&attempt).await?;
        let path = Path::from(attempt.object_key.clone());
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        match self.store.head(&path).await {
            Err(object_store::Error::NotFound { .. }) => {}
            Ok(_) => anyhow::bail!("S3 object remains after delete"),
            Err(error) => return Err(error.into()),
        }
        self.uploads.finish_cleanup(&attempt, true).await?;
        Ok(())
    }

    /// Restore a staged source to a private temporary writer for the single
    /// Loader worker. The caller must not expose or enqueue the written bytes
    /// until this method succeeds and must delete them on any error.
    pub async fn restore_to(
        &self,
        upload: uuid::Uuid,
        writer: &mut (impl AsyncWrite + Unpin),
    ) -> anyhow::Result<()> {
        let attempt = self.stored(upload).await?;
        let expected = attempt
            .sha256
            .ok_or_else(|| anyhow::anyhow!("upload digest missing"))?;
        let mut stream = self
            .store
            .get(&Path::from(attempt.object_key))
            .await?
            .into_stream();
        let mut size = 0u64;
        let mut sha = Sha256::new();
        let meter = self.work.meter(upload);
        while let Some(bytes) = stream.try_next().await? {
            size = size
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| anyhow::anyhow!("S3 object size overflow"))?;
            if size > attempt.size {
                anyhow::bail!("S3 object exceeds expected size");
            }
            sha.update(&bytes);
            writer.write_all(&bytes).await?;
            if let Some(meter) = &meter {
                meter.report(super::work_progress::Phase::Restoring, Some(size), None);
            }
        }
        if size != attempt.size || sha.finalize().as_slice() != expected {
            anyhow::bail!("S3 object does not match incoming upload");
        }
        writer.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/hot_receive.rs"]
mod tests;
