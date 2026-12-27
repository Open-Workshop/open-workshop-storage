//! Opt-in delivery of upload outcomes to Manager.
use super::*;
use crate::loader::dedup::queue::JobNotification;
use crate::shared::{
    access_client::TraceHeaders, auth, config::AppConfig, http_client::build_hyper_client,
    telemetry,
};
use axum::http::{header, Request, Uri};
use bytes::Bytes;
use http_body_util::Full;
use opentelemetry::{
    global,
    trace::{FutureExt, SpanKind, Status, TraceContextExt, Tracer},
    Context, KeyValue,
};
use tracing::Instrument;

pub(super) struct Sender {
    queue: Queue,
    incoming: Arc<incoming::Incoming>,
    hot: Option<Arc<hot_receive::HotReceiver>>,
    config: AppConfig,
    uri: Uri,
    poll_seconds: u64,
    batch_size: u32,
}

impl Sender {
    pub fn new(
        queue: Queue,
        incoming: Arc<incoming::Incoming>,
        hot: Option<Arc<hot_receive::HotReceiver>>,
        config: AppConfig,
        poll_seconds: u64,
        batch_size: u32,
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
        if poll_seconds == 0
            || batch_size == 0
            || !secure
            || uri.host().is_none()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.query().is_some()
            || config
                .transfer_jwt_secret
                .as_deref()
                .is_none_or(str::is_empty)
            || !config
                .transfer_callback_timeout_seconds
                .is_some_and(|timeout| (1.0..=60.0).contains(&timeout))
        {
            anyhow::bail!("invalid manager callback configuration");
        }
        Ok(Self {
            queue,
            incoming,
            hot,
            config,
            uri,
            poll_seconds,
            batch_size,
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
            || !matches!(job.operation.as_str(), "ingest" | "put_file")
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
        let expected_key = if job.operation == "ingest" {
            format!("prepared/archive/{internal_id}")
        } else {
            format!("prepared/file/{internal_id}")
        };
        if uuid::Uuid::parse_str(external_id)? != internal_id
            || job.source != format!(".ow-incoming/{internal_id}")
            || job.object_key != expected_key
        {
            anyhow::bail!("upload binding mismatch");
        }
        if job.operation == "put_file" {
            return self
                .deliver_image(&job, event, upload, external_id, internal_id)
                .await;
        }
        let mod_id = upload
            .get("mod_id")
            .and_then(serde_json::Value::as_u64)
            .filter(|v| *v != 0)
            .ok_or_else(|| anyhow::anyhow!("mod ID missing"))?;
        let format = upload
            .get("pack_format")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow::anyhow!("upload format missing"))?;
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
                "mode":mode,"pack_format":format,"bytes":size,"unpacked_bytes":logical,"storage_layout":"dedup-v1"})
        } else {
            // Internal errors can contain paths and other diagnostic details;
            // Manager receives a stable reason, while the private job retains
            // the complete error for an operator.
            serde_json::json!({"job_id":external_id,"transfer_kind":"archive","status":"failed", "mod_id":mod_id,
                "mode":mode,"pack_format":format,"reason":"processing_failed","storage_layout":"dedup-v1"})
        };
        self.send_callback(&value).await?;
        self.finish_delivery(&job, event, internal_id).await
    }

    async fn deliver_image(
        &self,
        job: &Job,
        event: &JobNotification,
        upload: &serde_json::Value,
        external_id: &str,
        internal_id: uuid::Uuid,
    ) -> anyhow::Result<()> {
        let storage_type = upload
            .get("storage_type")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("image storage type missing"))?;
        let action = upload
            .get("callback_action")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("image callback action missing"))?;
        let target = upload
            .get("target_path")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("image target missing"))?;
        let context = upload
            .get("callback_context")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| anyhow::anyhow!("image context missing"))?;
        if upload
            .get("image_conversion")
            .and_then(serde_json::Value::as_str)
            != Some("webp")
            || !matches!(
                (storage_type, action),
                ("resource", "resource_add" | "resource_edit") | ("avatar", "avatar_set")
            )
        {
            anyhow::bail!("image upload binding mismatch");
        }
        let mut value = serde_json::json!({"job_id":external_id,"transfer_kind":"img",
            "storage_type":storage_type,"file_kind":"img","callback_action":action,
            "callback_context":context,"target_path":target,"resource_sort_order":upload.get("resource_sort_order"),
            "storage_layout":"dedup-v1"});
        if job.status == "complete" {
            let result = event
                .result
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("image result missing"))?;
            if result["kind"] != "file"
                || result["operation"] != "put_file"
                || result["object_key"] != job.object_key
                || result["size_bytes"].as_u64().is_none()
            {
                anyhow::bail!("image result mismatch");
            }
            value["status"] = "success".into();
        } else {
            value["status"] = "failed".into();
            value["reason"] = "processing_failed".into();
        }
        self.send_callback(&value).await?;
        self.finish_delivery(job, event, internal_id).await
    }

    async fn send_callback(&self, value: &serde_json::Value) -> anyhow::Result<()> {
        send_callback(&self.config, &self.uri, value).await
    }

    async fn finish_delivery(
        &self,
        job: &Job,
        event: &JobNotification,
        internal_id: uuid::Uuid,
    ) -> anyhow::Result<()> {
        // If a crash occurs between these steps, Manager returns success for
        // the repeated callback and release is idempotent on its tombstone.
        if job.status == "complete" {
            if let Some(hot) = &self.hot {
                hot.release_stored(internal_id).await?;
                self.incoming.discard_hot_local(internal_id).await?;
            } else {
                self.incoming.release(&self.queue, internal_id).await?;
            }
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

    async fn cleanup_reported_failure(
        &self,
        hot: &hot_receive::HotReceiver,
        id: &str,
    ) -> anyhow::Result<()> {
        if self.queue.abandon_failed(id).await? != Some(true) {
            anyhow::bail!("reported failure changed before cleanup");
        }
        let upload = uuid::Uuid::parse_str(id)?;
        hot.release_stored(upload).await?;
        self.incoming.discard_hot_local(upload).await?;
        Ok(())
    }

    pub async fn run(self, shutdown: tokio_util::sync::CancellationToken) {
        let mut cursor = String::new();
        let mut cleanup_cursor = String::new();
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            if let Some(hot) = &self.hot {
                match self
                    .queue
                    .reported_failed_hot_uploads(self.batch_size, &cleanup_cursor)
                    .await
                {
                    Ok(ids) if ids.is_empty() => cleanup_cursor.clear(),
                    Ok(ids) => {
                        for id in ids {
                            if shutdown.is_cancelled() {
                                break;
                            }
                            cleanup_cursor.clone_from(&id);
                            if let Err(error) = self.cleanup_reported_failure(hot, &id).await {
                                tracing::warn!(job_id=%id, %error, "reported upload cleanup deferred");
                            }
                        }
                    }
                    Err(error) => tracing::warn!(%error, "reported upload cleanup query failed"),
                }
            }
            match self
                .queue
                .pending_manager_uploads(self.batch_size, &cursor)
                .await
            {
                Ok(events) if events.is_empty() => {
                    cursor.clear();
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(self.poll_seconds)) => {},
                        _ = shutdown.cancelled() => {},
                    }
                }
                Ok(events) => {
                    for event in events {
                        if shutdown.is_cancelled() {
                            break;
                        }
                        cursor.clone_from(&event.id);
                        let attributes = vec![KeyValue::new("ow.storage.job.id", event.id.clone())];
                        let _ = telemetry::operation("Storage: notify Manager", attributes, async {
                            let result = self.deliver(&event).await;
                            if let Err(error) = &result {
                                tracing::warn!(job_id=%event.id, %error, "manager callback deferred");
                            }
                            super::observability::callback(result.is_ok());
                            result
                        }).await;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "manager notification query failed");
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(self.poll_seconds)) => {},
                        _ = shutdown.cancelled() => {},
                    }
                }
            }
        }
    }
}

async fn send_callback(
    config: &AppConfig,
    uri: &Uri,
    value: &serde_json::Value,
) -> anyhow::Result<()> {
    let tracer = global::tracer("open-workshop-storage.loader.callback");
    let mut attributes = telemetry::client_http_attributes(uri);
    attributes.push(KeyValue::new("http.request.method", "POST"));
    attributes.push(KeyValue::new(
        "http.route",
        "/internal/storage/transfer-completions",
    ));
    if let Some(id) = value
        .get("job_id")
        .and_then(serde_json::Value::as_str)
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
    {
        attributes.push(KeyValue::new("ow.storage.job.id", id.to_string()));
    }
    let span = tracer
        .span_builder("POST /internal/storage/transfer-completions")
        .with_kind(SpanKind::Client)
        .with_attributes(attributes)
        .start(&tracer);
    let context = Context::current_with_span(span);
    let span_context = context.span().span_context().clone();
    let scope = tracing::info_span!("manager_callback", trace_id=%span_context.trace_id(), span_id=%span_context.span_id());
    let result = send_callback_inner(config, uri, value, &context)
        .with_context(context.clone())
        .instrument(scope)
        .await;
    if result.is_err() {
        context
            .span()
            .set_status(Status::error("manager callback failed"));
    }
    context.span().end();
    result
}

async fn send_callback_inner(
    config: &AppConfig,
    uri: &Uri,
    value: &serde_json::Value,
    context: &Context,
) -> anyhow::Result<()> {
    let payload = value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("invalid callback payload"))?;
    let token = auth::encode_transfer_jwt(
        config,
        payload,
        "manager",
        config.transfer_callback_ttl_seconds,
    )
    .ok_or_else(|| anyhow::anyhow!("callback signing failed"))?;
    let mut request = Request::post(uri.clone())
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(value)?)))?;
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(context, &mut TraceHeaders(request.headers_mut()));
    });
    let timeout = config
        .transfer_callback_timeout_seconds
        .ok_or_else(|| anyhow::anyhow!("TRANSFER_CALLBACK_TIMEOUT_SECONDS is required"))?;
    let response = tokio::time::timeout(
        Duration::from_secs_f64(timeout),
        build_hyper_client().request(request),
    )
    .await??;
    context.span().set_attribute(KeyValue::new(
        "http.response.status_code",
        i64::from(response.status().as_u16()),
    ));
    if !response.status().is_success() {
        anyhow::bail!("manager callback returned {}", response.status());
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_callback.rs"]
mod tests;
