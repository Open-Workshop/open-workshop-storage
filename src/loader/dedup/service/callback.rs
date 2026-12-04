//! Opt-in delivery of archive upload outcomes to Manager.
use super::*;
use crate::loader::dedup::queue::JobNotification;
use crate::shared::{auth, config::AppConfig, http_client::build_hyper_client};
use axum::http::{header, Request, Uri};
use bytes::Bytes;
use http_body_util::Full;

pub(super) struct Sender {
    queue: Queue,
    incoming: Arc<incoming::Incoming>,
    config: AppConfig,
    uri: Uri,
}

impl Sender {
    pub fn new(
        queue: Queue,
        incoming: Arc<incoming::Incoming>,
        config: AppConfig,
    ) -> anyhow::Result<Self> {
        let target = config
            .manager_transfer_callback_url
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                format!(
                    "{}/internal/storage/transfer-completions",
                    config.manager_url.trim_end_matches('/')
                )
            });
        let uri: Uri = target.parse()?;
        let secure = uri.scheme_str() == Some("https")
            || (uri.scheme_str() == Some("http")
                && matches!(uri.host(), Some("127.0.0.1" | "localhost" | "[::1]")));
        if !secure
            || uri.host().is_none()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.query().is_some()
            || config
                .transfer_jwt_secret
                .as_deref()
                .is_none_or(str::is_empty)
        {
            anyhow::bail!("invalid manager callback configuration");
        }
        Ok(Self {
            queue,
            incoming,
            config,
            uri,
        })
    }

    async fn deliver(&self, event: &JobNotification) -> anyhow::Result<()> {
        let job = self
            .queue
            .get(&event.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("upload job missing"))?;
        if !matches!(job.status.as_str(), "complete" | "failed")
            || job.status != event.status
            || job.attempts != event.attempt
            || job.operation != "ingest"
            || job.object_key != event.object_key
        {
            anyhow::bail!("upload notification changed");
        }
        let internal_id = uuid::Uuid::parse_str(&job.id)?;
        let upload = &job.attributes["upload"];
        let external_id = upload
            .get("job_id")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("upload ID missing"))?;
        if uuid::Uuid::parse_str(external_id)? != internal_id
            || job.source != format!(".ow-incoming/{internal_id}")
            || job.object_key != format!("prepared/archive/{internal_id}")
        {
            anyhow::bail!("upload binding mismatch");
        }
        let mod_id = upload
            .get("mod_id")
            .and_then(serde_json::Value::as_u64)
            .filter(|v| *v != 0)
            .ok_or_else(|| anyhow::anyhow!("mod ID missing"))?;
        let mode = upload
            .get("mode")
            .and_then(serde_json::Value::as_str)
            .filter(|v| matches!(*v, "create" | "replace"))
            .ok_or_else(|| anyhow::anyhow!("upload mode missing"))?;
        let value = if job.status == "complete" {
            let result = event
                .result
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("upload result missing"))?;
            if result["kind"] != "archive"
                || result["operation"] != "ingest"
                || result["object_key"] != job.object_key
            {
                anyhow::bail!("upload result mismatch");
            }
            let size = result["source_bytes"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("upload size missing"))?;
            let logical = result["logical_bytes"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("logical size missing"))?;
            serde_json::json!({"job_id":external_id,"transfer_kind":"archive","status":"success", "mod_id":mod_id,
                "mode":mode,"pack_format":"zip","bytes":size,"unpacked_bytes":logical,"storage_layout":"dedup-v1"})
        } else {
            // Internal errors can contain paths and other diagnostic details;
            // Manager receives a stable reason, while the private job retains
            // the complete error for an operator.
            serde_json::json!({"job_id":external_id,"transfer_kind":"archive","status":"failed", "mod_id":mod_id,
                "mode":mode,"pack_format":"zip","reason":"processing_failed","storage_layout":"dedup-v1"})
        };
        let payload = value
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("invalid callback payload"))?;
        let token = auth::encode_transfer_jwt(
            &self.config,
            payload,
            "manager",
            self.config.transfer_callback_ttl_seconds,
        )
        .ok_or_else(|| anyhow::anyhow!("callback signing failed"))?;
        let request = Request::post(self.uri.clone())
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(serde_json::to_vec(&value)?)))?;
        let timeout = self
            .config
            .transfer_callback_timeout_seconds
            .unwrap_or(30.0)
            .clamp(1.0, 60.0);
        let response = tokio::time::timeout(
            Duration::from_secs_f64(timeout),
            build_hyper_client().request(request),
        )
        .await??;
        if !response.status().is_success() {
            anyhow::bail!("manager callback returned {}", response.status());
        }
        // If a crash occurs between these steps, Manager returns success for
        // the repeated callback and release is idempotent on its tombstone.
        if job.status == "complete" {
            self.incoming.release(&self.queue, internal_id).await?;
        }
        match self
            .queue
            .acknowledge_notification(&event.id, event.attempt, &event.status)
            .await?
        {
            crate::loader::dedup::queue::NotificationAck::Acknowledged => Ok(()),
            _ => anyhow::bail!("notification changed before acknowledgement"),
        }
    }

    pub async fn run(self) {
        let mut cursor = String::new();
        loop {
            match self.queue.pending_archive_uploads(20, &cursor).await {
                Ok(events) if events.is_empty() => {
                    cursor.clear();
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                Ok(events) => {
                    for event in events {
                        cursor.clone_from(&event.id);
                        if let Err(error) = self.deliver(&event).await {
                            tracing::warn!(job_id=%event.id, %error, "manager callback deferred");
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "manager notification query failed");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_callback.rs"]
mod tests;
