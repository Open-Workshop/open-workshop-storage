use super::*;
use opentelemetry::{trace::FutureExt, Context, KeyValue};

#[derive(Clone)]
struct Api {
    queue: Queue,
    incoming: Option<Arc<incoming::Incoming>>,
    incoming_upload_timeout_seconds: u64,
    tasks: tokio_util::task::TaskTracker,
}

async fn valid_source(api: &Api, source: &str) -> Result<bool, incoming::IncomingError> {
    if !safe_relative(source) {
        return Ok(false);
    }
    if source == ".ow-incoming" || source.starts_with(".ow-incoming/") {
        return match &api.incoming {
            Some(incoming) => incoming.is_sealed_source(source).await,
            None => Ok(false),
        };
    }
    Ok(true)
}

fn incoming_error(error: incoming::IncomingError) -> axum::response::Response {
    let status = match error {
        incoming::IncomingError::Busy => StatusCode::SERVICE_UNAVAILABLE,
        incoming::IncomingError::Exists => StatusCode::CONFLICT,
        incoming::IncomingError::Missing => StatusCode::NOT_FOUND,
        incoming::IncomingError::Limit => StatusCode::PAYLOAD_TOO_LARGE,
        incoming::IncomingError::Capacity => StatusCode::INSUFFICIENT_STORAGE,
        incoming::IncomingError::Length | incoming::IncomingError::Stream => {
            StatusCode::BAD_REQUEST
        }
        incoming::IncomingError::Storage(_) => StatusCode::SERVICE_UNAVAILABLE,
        incoming::IncomingError::Registry(ref error) => match error {
            crate::loader::dedup::queue::IncomingRegistryError::Missing => StatusCode::NOT_FOUND,
            crate::loader::dedup::queue::IncomingRegistryError::Database(_) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            _ => StatusCode::CONFLICT,
        },
    };
    tracing::warn!(%error, "incoming file operation failed");
    (status, error.to_string()).into_response()
}

fn queue_error(error: &anyhow::Error) -> axum::response::Response {
    let status = if error.chain().any(|cause| cause.is::<sqlx::Error>()) {
        StatusCode::SERVICE_UNAVAILABLE
    } else if error
        .downcast_ref::<crate::loader::dedup::queue::IncomingRegistryError>()
        .is_some()
    {
        StatusCode::CONFLICT
    } else {
        StatusCode::BAD_REQUEST
    };
    (
        status,
        Json(serde_json::json!({"error":"request could not be queued"})),
    )
        .into_response()
}

async fn put_incoming(
    State(api): State<Api>,
    AxumPath(id): AxumPath<uuid::Uuid>,
    headers: axum::http::HeaderMap,
    body: axum::body::Body,
) -> axum::response::Response {
    let Some(incoming) = api.incoming else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(size) = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
    else {
        return StatusCode::LENGTH_REQUIRED.into_response();
    };
    match tokio::time::timeout(
        Duration::from_secs(api.incoming_upload_timeout_seconds),
        incoming.put_registered(&api.queue, id, size, body),
    )
    .await
    {
        Ok(Ok(result)) => (StatusCode::CREATED, Json(result)).into_response(),
        Ok(Err(error)) => incoming_error(error),
        Err(_) => StatusCode::REQUEST_TIMEOUT.into_response(),
    }
}

async fn get_incoming(
    State(api): State<Api>,
    AxumPath(id): AxumPath<uuid::Uuid>,
) -> axum::response::Response {
    let Some(incoming) = api.incoming else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match incoming.inspect(id).await {
        Ok(result) => match incoming::registry(api.queue.register_incoming(
            id,
            result.bytes,
            &result.sha256,
        ))
        .await
        {
            Ok(()) => (StatusCode::OK, Json(result)).into_response(),
            Err(error) => incoming_error(error),
        },
        Err(error) => incoming_error(error),
    }
}

async fn delete_incoming(
    State(api): State<Api>,
    AxumPath(id): AxumPath<uuid::Uuid>,
) -> axum::response::Response {
    let Some(incoming) = api.incoming else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // Keep the entire release alive even when the HTTP client disconnects.
    // A crash leaves a durable `deleting` tombstone and the same call retries.
    let parent = Context::current();
    let tasks = api.tasks.clone();
    match tasks
        .spawn(
            crate::shared::telemetry::operation(
                "Storage: release incoming upload",
                vec![KeyValue::new("ow.storage.job.id", id.to_string())],
                async move { incoming.release(&api.queue, id).await },
            )
            .with_context(parent),
        )
        .await
    {
        Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(Err(error)) => incoming_error(error),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
#[derive(Deserialize)]
struct Submit {
    object_key: String,
    source: String,
    request_id: Option<uuid::Uuid>,
    #[serde(default = "empty_object")]
    attributes: serde_json::Value,
}
fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}
#[derive(Serialize)]
struct Accepted {
    id: String,
}

/// A lost enqueue response is safe to retry even after its source was released.
async fn duplicate_submission(
    api: &Api,
    req: &Submit,
    operation: &str,
) -> Option<axum::response::Response> {
    // Legacy/migration sources are not reclaimed by this API and already use
    // the queue's idempotence check, so do not add a database round trip.
    if !req.source.starts_with(".ow-incoming/") {
        return None;
    }
    let id = req.request_id?;
    match api.queue.get(&id.to_string()).await {
        Ok(None) => None,
        Ok(Some(job))
            if job.object_key == req.object_key
                && job.source == req.source
                && job.attributes == req.attributes
                && job.operation == operation =>
        {
            Some(
                (
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!(Accepted { id: id.to_string() })),
                )
                    .into_response(),
            )
        }
        Ok(Some(_)) => Some(StatusCode::CONFLICT.into_response()),
        Err(error) => {
            tracing::warn!(%error, "dedup duplicate lookup failed");
            Some(StatusCode::SERVICE_UNAVAILABLE.into_response())
        }
    }
}

#[derive(Deserialize)]
struct DeleteRequest {
    object_key: String,
    request_id: Option<uuid::Uuid>,
}

#[derive(Deserialize)]
struct MoveArchiveRequest {
    source: String,
    object_key: String,
    replace: bool,
    request_id: Option<uuid::Uuid>,
}

async fn enqueue_archive_move(
    State(api): State<Api>,
    Json(req): Json<MoveArchiveRequest>,
) -> impl IntoResponse {
    match api
        .queue
        .enqueue_archive_move(
            &req.source,
            &req.object_key,
            req.replace,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "archive move enqueue failed");
            queue_error(&err)
        }
    }
}

async fn enqueue_file_move(
    State(api): State<Api>,
    Json(req): Json<MoveArchiveRequest>,
) -> impl IntoResponse {
    match api
        .queue
        .enqueue_file_move(
            &req.source,
            &req.object_key,
            req.replace,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "file move enqueue failed");
            queue_error(&err)
        }
    }
}

async fn enqueue_delete(
    State(api): State<Api>,
    Json(req): Json<DeleteRequest>,
) -> impl IntoResponse {
    match api
        .queue
        .enqueue_delete(
            &req.object_key,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup delete enqueue failed");
            queue_error(&err)
        }
    }
}

async fn enqueue(State(api): State<Api>, Json(req): Json<Submit>) -> impl IntoResponse {
    if let Some(response) = duplicate_submission(&api, &req, "ingest").await {
        return response;
    }
    let valid = match valid_source(&api, &req.source).await {
        Ok(valid) => valid,
        Err(error) => return incoming_error(error),
    };
    if !valid {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"source is invalid, missing, or not fully received"})),
        )
            .into_response();
    }
    match api
        .queue
        .enqueue_with_id(
            &req.object_key,
            &req.source,
            &req.attributes,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup enqueue failed");
            queue_error(&err)
        }
    }
}

async fn enqueue_replace(State(api): State<Api>, Json(req): Json<Submit>) -> impl IntoResponse {
    if let Some(response) = duplicate_submission(&api, &req, "replace").await {
        return response;
    }
    let valid = match valid_source(&api, &req.source).await {
        Ok(valid) => valid,
        Err(error) => return incoming_error(error),
    };
    if !valid {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"source is invalid, missing, or not fully received"})),
        )
            .into_response();
    }
    match api
        .queue
        .enqueue_replace(
            &req.object_key,
            &req.source,
            &req.attributes,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup replacement enqueue failed");
            queue_error(&err)
        }
    }
}

async fn enqueue_file_job(
    State(api): State<Api>,
    AxumPath(operation): AxumPath<String>,
    Json(req): Json<Submit>,
) -> impl IntoResponse {
    let kind = match operation.as_str() {
        "put" => "put_file",
        "replace" => "replace_file",
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    if let Some(response) = duplicate_submission(&api, &req, kind).await {
        return response;
    }
    let valid = match valid_source(&api, &req.source).await {
        Ok(valid) => valid,
        Err(error) => return incoming_error(error),
    };
    if !valid {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match api
        .queue
        .enqueue_file(
            kind,
            &req.object_key,
            &req.source,
            &req.attributes,
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "file enqueue failed");
            queue_error(&err)
        }
    }
}

async fn enqueue_file_delete(
    State(api): State<Api>,
    Json(req): Json<DeleteRequest>,
) -> impl IntoResponse {
    match api
        .queue
        .enqueue_file(
            "delete_file",
            &req.object_key,
            "",
            &serde_json::json!({}),
            req.request_id.unwrap_or_else(uuid::Uuid::new_v4),
        )
        .await
    {
        Ok(id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!(Accepted { id })),
        )
            .into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "file delete enqueue failed");
            queue_error(&err)
        }
    }
}
async fn get_job(State(api): State<Api>, AxumPath(id): AxumPath<String>) -> impl IntoResponse {
    match api.queue.get(&id).await {
        Ok(Some(job)) => (StatusCode::OK, Json(serde_json::json!(job))).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup status failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
async fn get_job_result(
    State(api): State<Api>,
    AxumPath(id): AxumPath<String>,
) -> impl IntoResponse {
    match api.queue.result(&id).await {
        Ok(Some(result)) => (StatusCode::OK, Json(result)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup result lookup failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[derive(Deserialize)]
struct NotificationQuery {
    limit: Option<u32>,
}

#[derive(Deserialize)]
struct NotificationAckRequest {
    attempt: u32,
    status: String,
}

async fn subscribe_notification(
    State(api): State<Api>,
    AxumPath(id): AxumPath<String>,
) -> impl IntoResponse {
    match api.queue.subscribe_notifications(&id).await {
        Ok(true) => StatusCode::NO_CONTENT,
        Ok(false) => StatusCode::NOT_FOUND,
        Err(error) => {
            tracing::warn!(%error, "notification registration failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

async fn pending_notifications(
    State(api): State<Api>,
    axum::extract::Query(query): axum::extract::Query<NotificationQuery>,
) -> axum::response::Response {
    let limit = query.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match api.queue.pending_notifications(limit).await {
        Ok(items) => (StatusCode::OK, Json(items)).into_response(),
        Err(error) => {
            tracing::warn!(%error, "notification listing failed");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

async fn acknowledge_notification(
    State(api): State<Api>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<NotificationAckRequest>,
) -> impl IntoResponse {
    if !matches!(req.status.as_str(), "complete" | "failed") {
        return StatusCode::BAD_REQUEST;
    }
    match api
        .queue
        .acknowledge_notification(&id, req.attempt, &req.status)
        .await
    {
        Ok(crate::loader::dedup::queue::NotificationAck::Acknowledged) => StatusCode::NO_CONTENT,
        Ok(crate::loader::dedup::queue::NotificationAck::Missing) => StatusCode::NOT_FOUND,
        Ok(crate::loader::dedup::queue::NotificationAck::Changed) => StatusCode::CONFLICT,
        Err(error) => {
            tracing::warn!(%error, "notification acknowledgement failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}
async fn retry_job(State(api): State<Api>, AxumPath(id): AxumPath<String>) -> impl IntoResponse {
    match api.queue.retry_failed(&id).await {
        // A completed or rapidly failed job can be observed if a retry's
        // response was lost. Returning its ID makes the retry idempotent;
        // the client reconciles the authoritative status separately.
        Ok(Some(job)) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"id": job.id, "status": job.status})),
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) if err.is::<crate::loader::dedup::queue::JobAbandoned>() => {
            StatusCode::CONFLICT.into_response()
        }
        Err(err) if err.is::<crate::loader::dedup::queue::NotificationPending>() => {
            StatusCode::CONFLICT.into_response()
        }
        Err(err) if err.is::<crate::loader::dedup::queue::UploadFailureReported>() => {
            StatusCode::CONFLICT.into_response()
        }
        Err(err) => {
            tracing::warn!(error=%err, "dedup retry failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
async fn abandon_job(State(api): State<Api>, AxumPath(id): AxumPath<String>) -> impl IntoResponse {
    match api.queue.abandon_failed(&id).await {
        Ok(Some(true)) => StatusCode::NO_CONTENT,
        Ok(Some(false)) => StatusCode::CONFLICT,
        Ok(None) => StatusCode::NOT_FOUND,
        Err(err) => {
            tracing::warn!(error=%err, "dedup abandon failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}
async fn get_stats(State(api): State<Api>) -> impl IntoResponse {
    match api.queue.stats().await {
        Ok(stats) => (StatusCode::OK, Json(serde_json::json!(stats))).into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup statistics failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
async fn get_queue_depth(State(api): State<Api>) -> impl IntoResponse {
    match api.queue.queue_depth().await {
        Ok(depth) => (StatusCode::OK, Json(serde_json::json!(depth))).into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup queue depth failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
async fn get_game_stats(State(api): State<Api>) -> impl IntoResponse {
    match api.queue.game_stats().await {
        Ok(stats) => (StatusCode::OK, Json(serde_json::json!(stats))).into_response(),
        Err(err) => {
            tracing::warn!(error=%err, "dedup game statistics failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
#[cfg(test)]
pub(super) fn router(
    queue: Queue,
    incoming: Option<Arc<incoming::Incoming>>,
    incoming_upload_timeout_seconds: u64,
) -> Router {
    router_tracked(
        queue,
        incoming,
        incoming_upload_timeout_seconds,
        tokio_util::task::TaskTracker::new(),
    )
}

pub(super) fn router_tracked(
    queue: Queue,
    incoming: Option<Arc<incoming::Incoming>>,
    incoming_upload_timeout_seconds: u64,
    tasks: tokio_util::task::TaskTracker,
) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/jobs", post(enqueue))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/result", get(get_job_result))
        .route(
            "/jobs/{id}/notification",
            post(subscribe_notification).delete(acknowledge_notification),
        )
        .route("/notifications", get(pending_notifications))
        .route(
            "/incoming/{id}",
            get(get_incoming).put(put_incoming).delete(delete_incoming),
        )
        .route("/jobs/{id}/retry", post(retry_job))
        .route("/jobs/{id}/abandon", post(abandon_job))
        .route("/stats", get(get_stats))
        .route("/queue", get(get_queue_depth))
        .route("/jobs/delete", post(enqueue_delete))
        .route("/jobs/archive/move", post(enqueue_archive_move))
        .route("/jobs/replace", post(enqueue_replace))
        .route("/jobs/files/{operation}", post(enqueue_file_job))
        .route("/jobs/files/move", post(enqueue_file_move))
        .route("/jobs/files/delete", post(enqueue_file_delete))
        .route("/stats/games", get(get_game_stats))
        .with_state(Api {
            queue,
            incoming,
            incoming_upload_timeout_seconds,
            tasks,
        })
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_api.rs"]
mod tests;

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_abandon.rs"]
mod abandon_tests;

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_notifications_api.rs"]
mod notification_tests;
