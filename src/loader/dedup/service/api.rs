use super::*;

#[derive(Clone)]
struct Api {
    queue: Queue,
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

#[derive(Deserialize)]
struct DeleteRequest {
    object_key: String,
    request_id: Option<uuid::Uuid>,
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
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"invalid request or queue unavailable"})),
            )
                .into_response()
        }
    }
}

async fn enqueue(State(api): State<Api>, Json(req): Json<Submit>) -> impl IntoResponse {
    if !safe_relative(&req.source) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"source must be a relative path"})),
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
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"invalid request or queue unavailable"})),
            )
                .into_response()
        }
    }
}

async fn enqueue_replace(State(api): State<Api>, Json(req): Json<Submit>) -> impl IntoResponse {
    if !safe_relative(&req.source) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"source must be a relative path"})),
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
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":"invalid request or queue unavailable"})),
            )
                .into_response()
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
    if !safe_relative(&req.source) {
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
            StatusCode::BAD_REQUEST.into_response()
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
            StatusCode::BAD_REQUEST.into_response()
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
        Err(err) => {
            tracing::warn!(error=%err, "dedup retry failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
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
pub(super) fn router(queue: Queue) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/jobs", post(enqueue))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/result", get(get_job_result))
        .route("/jobs/{id}/retry", post(retry_job))
        .route("/stats", get(get_stats))
        .route("/queue", get(get_queue_depth))
        .route("/jobs/delete", post(enqueue_delete))
        .route("/jobs/replace", post(enqueue_replace))
        .route("/jobs/files/{operation}", post(enqueue_file_job))
        .route("/jobs/files/delete", post(enqueue_file_delete))
        .route("/stats/games", get(get_game_stats))
        .with_state(Api { queue })
}
