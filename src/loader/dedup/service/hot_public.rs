//! Public admission and upload protocol for the S3-backed Loader queue.
use std::sync::Arc;

use axum::{
    body::Body,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Request, State,
    },
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use opentelemetry::{trace::FutureExt, Context, KeyValue};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::{
    hot_admission::{AdmissionStatus, HotAdmission, UploadSpec},
    hot_receive::HotReceiver,
    public_upload::{claims, management_authorized, Claims},
    Queue,
};
use crate::shared::config::AppConfig;

#[derive(Clone)]
pub(super) struct HotPublic {
    pub queue: Queue,
    pub admission: HotAdmission,
    pub receiver: Arc<HotReceiver>,
    pub config: AppConfig,
    pub image_enabled: bool,
    pub max_source_bytes: u64,
    pub max_image_bytes: u64,
    pub max_queue_bytes: u64,
    pub notify_interval_ms: u64,
    pub recovery_batch_size: u32,
    pub recovery_grace_seconds: u64,
    pub shutdown: tokio_util::sync::CancellationToken,
    pub tasks: tokio_util::task::TaskTracker,
}

#[derive(Deserialize)]
struct Prepare {
    size: u64,
}

#[derive(Deserialize)]
struct TransferJob {
    job_id: String,
}

impl TransferJob {
    fn authorize(
        &self,
        api: &HotPublic,
        headers: &HeaderMap,
        operation: &str,
    ) -> Result<uuid::Uuid, StatusCode> {
        if !management_authorized(&api.config, headers, operation, &[("job_id", &self.job_id)]) {
            return Err(StatusCode::FORBIDDEN);
        }
        let id = uuid::Uuid::parse_str(&self.job_id).map_err(|_| StatusCode::BAD_REQUEST)?;
        crate::shared::telemetry::record_job_id(id.to_string());
        Ok(id)
    }
}

/// Manager calls this only for an expired job while holding its own row lock.
/// A successful response permanently prevents a delayed admission by this ID.
async fn abandon(
    State(api): State<HotPublic>,
    headers: HeaderMap,
    axum::Form(data): axum::Form<TransferJob>,
) -> Response {
    let id = match data.authorize(&api, &headers, "abandon") {
        Ok(id) => id,
        Err(status) => return status.into_response(),
    };
    match api.admission.retire_abandoned(id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::CONFLICT.into_response(),
        Err(error) => {
            tracing::warn!(%error, "retiring stale admission deferred");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

async fn cancel(
    State(api): State<HotPublic>,
    headers: HeaderMap,
    axum::Form(data): axum::Form<TransferJob>,
) -> Response {
    let id = match data.authorize(&api, &headers, "cancel") {
        Ok(id) => id,
        Err(status) => return status.into_response(),
    };
    match api.receiver.cancel_partial(&api.admission, id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::CONFLICT.into_response(),
        Err(error) => {
            tracing::warn!(%error, "partial upload cancellation deferred");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

async fn progress(
    State(api): State<HotPublic>,
    headers: HeaderMap,
    axum::Form(data): axum::Form<TransferJob>,
) -> Response {
    let id = match data.authorize(&api, &headers, "progress") {
        Ok(id) => id,
        Err(status) => return status.into_response(),
    };
    match api.receiver.progress(id).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => {
            tracing::warn!(%error,"reading upload progress failed");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

#[derive(Deserialize)]
struct UploadQuery {
    offset: Option<u64>,
}

fn binding(claims: &Claims) -> anyhow::Result<[u8; 32]> {
    let encoded = serde_json::to_vec(&(
        &claims.id,
        &claims.object_key,
        claims.operation,
        &claims.attributes,
    ))?;
    let mut sha = Sha256::new();
    sha.update(b"open-workshop/hot-upload-binding/v1\0");
    sha.update(encoded);
    Ok(sha.finalize().into())
}

fn spec(claims: &Claims) -> UploadSpec {
    UploadSpec {
        object_key: claims.object_key.clone(),
        operation: claims.operation.to_owned(),
        attributes: claims.attributes.clone(),
    }
}

fn valid_size(api: &HotPublic, claims: &Claims, size: u64) -> bool {
    size > 0
        && size <= api.max_source_bytes
        && size <= api.max_queue_bytes
        && (claims.attributes["upload"]["image_conversion"] != "webp"
            || size <= api.max_image_bytes)
        && api
            .config
            .transfer_max_bytes
            .is_none_or(|limit| size <= limit)
}

async fn advance(admission: &HotAdmission) -> anyhow::Result<()> {
    while admission.admit_next().await?.is_some() {}
    Ok(())
}

fn status_json(claims: &Claims, status: AdmissionStatus) -> serde_json::Value {
    match status {
        AdmissionStatus::Waiting { position } => {
            serde_json::json!({"event":"queue","status":"waiting","position":position,"job_id":claims.external_id})
        }
        AdmissionStatus::Reserved => {
            serde_json::json!({"event":"queue","status":"ready","job_id":claims.external_id})
        }
        AdmissionStatus::Stored => {
            serde_json::json!({"event":"queue","status":"stored","job_id":claims.external_id})
        }
        AdmissionStatus::Released => {
            serde_json::json!({"event":"queue","status":"expired","job_id":claims.external_id})
        }
    }
}

async fn prepare(
    State(api): State<HotPublic>,
    headers: axum::http::HeaderMap,
    uri: axum::http::Uri,
    Json(data): Json<Prepare>,
) -> Response {
    let claims = match claims(&api.config, &headers, &uri, api.image_enabled) {
        Ok(value) => value,
        Err(status) => return status.into_response(),
    };
    crate::shared::telemetry::record_job_id(claims.id.to_string());
    if !valid_size(&api, &claims, data.size) {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    if claims
        .attributes
        .get("reservation_max_bytes")
        .is_some_and(|v| v.as_u64() != Some(data.size))
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let binding = match binding(&claims) {
        Ok(value) => value,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    if let Err(error) = api
        .admission
        .register(claims.id, data.size, binding, &spec(&claims))
        .await
    {
        tracing::warn!(%error, "hot upload admission failed");
        // A service import may resume after the ticket expired while Manager
        // was offline. Tell it explicitly so it can issue a fresh job ID;
        // never reuse the tombstoned one.
        if !error.chain().any(|cause| cause.is::<sqlx::Error>())
            && claims.attributes.get("reservation_max_bytes").is_some()
            && matches!(
                api.admission.status(claims.id, binding).await,
                Ok(Some(AdmissionStatus::Released))
            )
        {
            let mut response = status_json(&claims, AdmissionStatus::Released);
            response["retry_interval_ms"] = api.notify_interval_ms.into();
            return (StatusCode::OK, Json(response)).into_response();
        }
        return if error.chain().any(|cause| cause.is::<sqlx::Error>()) {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::CONFLICT
        }
        .into_response();
    }
    if let Err(error) = api.admission.touch(claims.id, binding).await {
        tracing::warn!(%error, "touching hot upload admission failed");
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if let Err(error) = advance(&api.admission).await {
        tracing::warn!(%error, "advancing hot upload admission failed");
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match api.admission.status(claims.id, binding).await {
        Ok(Some(status)) => {
            let mut response = status_json(&claims, status);
            response["retry_interval_ms"] = api.notify_interval_ms.into();
            (StatusCode::OK, Json(response)).into_response()
        }
        Ok(None) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Err(error) => {
            tracing::warn!(%error, "reading hot upload admission failed");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

async fn enqueue(api: &HotPublic, claims: &Claims) -> anyhow::Result<String> {
    enqueue_spec(&api.queue, claims.id, &spec(claims)).await
}

async fn enqueue_spec(
    queue: &Queue,
    upload: uuid::Uuid,
    spec: &UploadSpec,
) -> anyhow::Result<String> {
    let expected = match spec.operation.as_str() {
        "ingest" => format!("prepared/archive/{upload}"),
        "put_file" => format!("prepared/file/{upload}"),
        _ => anyhow::bail!("invalid stored upload operation"),
    };
    let external = spec
        .attributes
        .pointer("/upload/job_id")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("stored upload ID missing"))?;
    if spec.object_key != expected || uuid::Uuid::parse_str(external)? != upload {
        anyhow::bail!("stored upload identity mismatch");
    }
    let source = format!(".ow-incoming/{upload}");
    let id = if spec.operation == "ingest" {
        queue
            .enqueue_with_id(&spec.object_key, &source, &spec.attributes, upload)
            .await?
    } else {
        queue
            .enqueue_file(
                "put_file",
                &spec.object_key,
                &source,
                &spec.attributes,
                upload,
            )
            .await?
    };
    if !queue.subscribe_notifications(&id).await? {
        anyhow::bail!("queued job disappeared");
    }
    Ok(id)
}

impl HotPublic {
    /// Rebuild missing queue or notification rows after a process crash.
    pub async fn recover_jobs(&self) -> anyhow::Result<usize> {
        let pending = self
            .admission
            .stored_without_job(self.recovery_batch_size)
            .await?;
        let mut recovered = 0;
        for (id, spec) in pending {
            match enqueue_spec(&self.queue, id, &spec).await {
                Ok(_) => recovered += 1,
                Err(error) => {
                    tracing::warn!(upload_id=%id, %error, "stored upload enqueue recovery deferred")
                }
            }
        }
        Ok(recovered)
    }

    pub async fn recovery_loop(self) {
        let mut ticker =
            tokio::time::interval(std::time::Duration::from_millis(self.notify_interval_ms));
        let started = std::time::Instant::now();
        loop {
            tokio::select! {
                _ = ticker.tick() => {},
                _ = self.shutdown.cancelled() => break,
            }
            if let Err(error) = advance(&self.admission).await {
                tracing::warn!(%error, "hot queue admission deferred");
            }
            if started.elapsed() >= std::time::Duration::from_secs(self.recovery_grace_seconds) {
                match self
                    .receiver
                    .pending(self.recovery_grace_seconds, self.recovery_batch_size)
                    .await
                {
                    Ok(pending) => {
                        for id in pending {
                            if self.receiver.active_upload(id) {
                                continue;
                            }
                            if let Err(error) = self.receiver.recover_pending(id).await {
                                tracing::warn!(upload_id=%id, %error, "interrupted hot upload recovery deferred");
                            }
                        }
                    }
                    Err(error) => tracing::warn!(%error, "hot upload recovery scan failed"),
                }
            }
            if let Err(error) = self.recover_jobs().await {
                tracing::warn!(%error, "hot queue recovery deferred");
            }
        }
    }
}

async fn upload(State(api): State<HotPublic>, request: Request<Body>) -> Response {
    let claims = match claims(
        &api.config,
        request.headers(),
        request.uri(),
        api.image_enabled,
    ) {
        Ok(value) => value,
        Err(status) => return status.into_response(),
    };
    crate::shared::telemetry::record_job_id(claims.id.to_string());
    let size = match request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
    {
        Some(value) => value,
        None => return StatusCode::LENGTH_REQUIRED.into_response(),
    };
    let Ok(query) =
        serde_urlencoded::from_str::<UploadQuery>(request.uri().query().unwrap_or_default())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if size == 0 || (query.offset.is_some() && !claims.attributes["upload"]["build_id"].is_u64()) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(size) = size.checked_add(query.offset.unwrap_or_default()) else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    if !valid_size(&api, &claims, size) {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let binding = match binding(&claims) {
        Ok(value) => value,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let spec = spec(&claims);
    // A non-zero suffix must refer to an existing reservation. Reject a
    // stale client before allocating space or reading a potentially large body.
    if let Some(offset) = query.offset.filter(|n| *n > 0) {
        match api.receiver.progress(claims.id).await {
            Ok(p)
                if p.state == super::hot_resume::UploadState::Paused
                    && p.bytes == offset
                    && p.total == Some(size) => {}
            Ok(_) => return StatusCode::CONFLICT.into_response(),
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    }
    let reservation = if spec.attributes.get("reservation_max_bytes").is_some() {
        api.admission
            .shrink_service_reservation(claims.id, size, binding, &spec)
            .await
    } else {
        api.admission
            .register(claims.id, size, binding, &spec)
            .await
    };
    if let Err(error) = reservation {
        return if error.chain().any(|cause| cause.is::<sqlx::Error>()) {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::CONFLICT
        }
        .into_response();
    }
    if advance(&api.admission).await.is_err() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match api.admission.status(claims.id, binding).await {
        Ok(Some(AdmissionStatus::Reserved)) => {
            let receiver = api.receiver.clone();
            let id = claims.id;
            let parent = Context::current();
            // Continue reconciliation even if the HTTP response future is dropped.
            let task = api.tasks.spawn(
                crate::shared::telemetry::operation(
                    "Storage: receive upload",
                    vec![KeyValue::new("ow.storage.job.id", id.to_string())],
                    async move {
                        receiver
                            .receive_at(id, binding, size, query.offset, request.into_body())
                            .await
                    },
                )
                .with_context(parent),
            );
            match task.await {
                Ok(Ok(_)) => {}
                Ok(Err(error)) if error.is::<super::hot_resume::OffsetConflict>() => {
                    return StatusCode::CONFLICT.into_response();
                }
                Ok(Err(error)) => {
                    tracing::warn!(%error, "hot upload failed; attempt retained for recovery");
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                Err(error) => {
                    tracing::error!(%error, "hot upload task failed");
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
            }
        }
        Ok(Some(AdmissionStatus::Stored)) => {}
        Ok(Some(AdmissionStatus::Waiting { .. } | AdmissionStatus::Released)) | Ok(None) => {
            return StatusCode::CONFLICT.into_response()
        }
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
    match enqueue(&api, &claims).await {
        Ok(_) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"job_id":claims.external_id,"status":"queued"})),
        )
            .into_response(),
        Err(error) => {
            tracing::warn!(%error, "hot upload enqueue deferred");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

async fn websocket(
    State(api): State<HotPublic>,
    Path(job_id): Path<String>,
    headers: axum::http::HeaderMap,
    uri: axum::http::Uri,
    ws: WebSocketUpgrade,
) -> Response {
    let claims = match claims(&api.config, &headers, &uri, api.image_enabled) {
        Ok(value) => value,
        Err(status) => return status.into_response(),
    };
    if claims.external_id != job_id {
        return StatusCode::FORBIDDEN.into_response();
    }
    crate::shared::telemetry::record_job_id(claims.id.to_string());
    let binding = match binding(&claims) {
        Ok(value) => value,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    match api.admission.status(claims.id, binding).await {
        Ok(Some(_)) => {
            let guard = api.tasks.token();
            ws.on_upgrade(move |socket| async move {
                let _guard = guard;
                let id = claims.id.to_string();
                let _ = crate::shared::telemetry::operation(
                    "Storage: upload progress",
                    vec![KeyValue::new("ow.storage.job.id", id)],
                    async move {
                        watch(socket, api, claims, binding).await;
                        Ok::<_, std::convert::Infallible>(())
                    },
                )
                .with_context(Context::new())
                .await;
            })
            .into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn queue_event(
    api: &HotPublic,
    claims: &Claims,
    status: AdmissionStatus,
) -> anyhow::Result<serde_json::Value> {
    if !matches!(status, AdmissionStatus::Reserved) {
        return Ok(status_json(claims, status));
    }
    let id = claims.id;
    if api.receiver.active_upload(id)
        || matches!(
            api.receiver.attempt_state(id).await?.as_deref(),
            Some("deleting" | "completing")
        )
    {
        return Ok(
            serde_json::json!({"event":"queue","status":"receiving","job_id":claims.external_id}),
        );
    }
    let mut message = status_json(claims, status);
    if claims.attributes["upload"]["build_id"].is_u64() {
        message["parts"] = api.receiver.parts(id).await?.into();
    }
    Ok(message)
}

async fn watch(mut socket: WebSocket, api: HotPublic, claims: Claims, binding: [u8; 32]) {
    let mut ticker =
        tokio::time::interval(std::time::Duration::from_millis(api.notify_interval_ms));
    let mut previous = String::new();
    loop {
        tokio::select! {
            _ = api.shutdown.cancelled() => {
                let _ = socket.send(Message::Close(None)).await;
                break;
            }
            _ = ticker.tick() => {
                if api.admission.touch(claims.id, binding).await.is_err() || advance(&api.admission).await.is_err() { break; }
                let status = match api.admission.status(claims.id, binding).await { Ok(Some(value)) => value, _ => break };
                if matches!(status, AdmissionStatus::Stored) {
                    // Reconcile a lost enqueue response without requiring the
                    // client to send the file again.
                    if let Err(error) = enqueue(&api, &claims).await { tracing::warn!(%error, "hot upload enqueue retry failed"); }
                }
                let job = match api.queue.get(&claims.id.to_string()).await { Ok(value) => value, Err(_) => break };
                let (message, terminal) = if let Some(job) = job {
                    if job.object_key != claims.object_key || job.source != format!(".ow-incoming/{}", claims.id)
                        || job.operation != claims.operation || job.attributes != claims.attributes { break; }
                    match job.status.as_str() {
                        "complete" => (serde_json::json!({"event":"complete","job_id":claims.external_id}), true),
                        "failed" => (serde_json::json!({"event":"error","message":"Не удалось обработать файл","job_id":claims.external_id}), true),
                        _ => (serde_json::json!({"event":"stage","stage":super::hot_resume::UploadState::from_job(&job.status),"job_id":claims.external_id}), false),
                    }
                } else {
                    let terminal = matches!(status, AdmissionStatus::Released);
                    let Ok(message) = queue_event(&api,&claims,status).await else {break};
                    (message, terminal)
                };
                let message = message.to_string();
                if message != previous {
                    if socket.send(Message::Text(message.clone().into())).await.is_err() { break; }
                    previous = message;
                } else if socket.send(Message::Ping(bytes::Bytes::new())).await.is_err() {
                    // A quiet queue must still send traffic through reverse proxies.
                    break;
                }
                if terminal { break; }
            }
            message = socket.recv() => match message {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                Some(Ok(Message::Text(_))) => previous.clear(),
                _ => {}
            }
        }
    }
}

pub(super) fn router(api: HotPublic) -> Router {
    let browser = Router::new()
        .route("/transfer/prepare", post(prepare))
        .route("/transfer/upload", post(upload))
        .route("/transfer/ws/{job_id}", get(websocket))
        .layer(axum::middleware::from_fn(
            crate::shared::web::cors_middleware,
        ));
    let manager = Router::new()
        .route(
            "/healthz",
            get(|| async { Json(serde_json::json!({"status": "ok"})) }),
        )
        .route("/transfer/progress", post(progress))
        .route("/transfer/cancel", post(cancel))
        .route("/transfer/abandon", post(abandon));
    browser.merge(manager).with_state(api)
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/hot_public.rs"]
mod tests;
