//! Opt-in archive receive endpoint. Only this route may be reverse-proxied;
//! the other routes on the private socket are trusted internal operations.
use super::*;
use crate::shared::{auth, config::AppConfig};
#[cfg(test)]
use axum::{body::Body, extract::Request};
use axum::{
    http::{header, HeaderMap},
    response::Response,
};

#[path = "footprint.rs"]
mod footprint;

#[derive(Clone)]
struct UploadApi {
    sizes: footprint::Sizes,
    queue: Queue,
    #[cfg(test)]
    incoming: Arc<incoming::Incoming>,
    config: AppConfig,
    image_enabled: bool,
    poll_interval_ms: u64,
}

#[derive(Deserialize)]
struct Query {
    token: Option<String>,
    job_id: Option<String>,
}

#[derive(Debug)]
pub(super) struct Claims {
    pub(super) id: uuid::Uuid,
    pub(super) external_id: String,
    pub(super) object_key: String,
    pub(super) operation: &'static str,
    pub(super) attributes: serde_json::Value,
}

#[derive(Deserialize)]
struct MoveForm {
    job_id: String,
    #[serde(rename = "type")]
    storage_type: String,
    #[serde(rename = "path")]
    path: String,
}

#[derive(Deserialize)]
struct DeleteForm {
    request_id: String,
    #[serde(rename = "type")]
    storage_type: String,
    path: String,
}

pub(super) fn management_authorized(
    config: &AppConfig,
    headers: &HeaderMap,
    operation: &str,
    fields: &[(&str, &str)],
) -> bool {
    let Some(token) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
    else {
        return false;
    };
    let Some(claims) = auth::decode_transfer_jwt(config, token, "storage-management") else {
        return false;
    };
    claims.get("iss").and_then(serde_json::Value::as_str) == Some("manager")
        && claims.get("operation").and_then(serde_json::Value::as_str) == Some(operation)
        && fields.iter().all(|(name, value)| {
            claims.get(*name).and_then(serde_json::Value::as_str) == Some(*value)
        })
}

async fn delete_resource(
    State(api): State<UploadApi>,
    headers: HeaderMap,
    axum::Form(form): axum::Form<DeleteForm>,
) -> Response {
    if !management_authorized(
        &api.config,
        &headers,
        "delete",
        &[
            ("type", &form.storage_type),
            ("path", &form.path),
            ("request_id", &form.request_id),
        ],
    ) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !matches!(
        form.storage_type.as_str(),
        "archive" | "jar" | "resource" | "avatar"
    ) || !safe_relative(&form.path)
        || form.path.contains('\\')
        || form.path.split('/').any(str::is_empty)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Ok(request_id) = uuid::Uuid::parse_str(&form.request_id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let key = format!("{}/{}", form.storage_type, form.path);
    if key.len() > 512 {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let is_archive = form.storage_type == "archive";
    let queued = if is_archive {
        api.queue
            .enqueue_guarded_archive_delete(&key, request_id)
            .await
    } else {
        api.queue
            .enqueue_guarded_file_delete(&key, request_id)
            .await
    };
    let id = match queued {
        Ok(id) => id,
        Err(error) if error.downcast_ref::<sqlx::Error>().is_some() => {
            return StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(_) => return StatusCode::CONFLICT.into_response(),
    };
    match api.queue.get(&id).await {
        Ok(Some(job)) if matches!(job.status.as_str(), "queued" | "running") => {
            let retry_seconds = api.poll_interval_ms.div_ceil(1000).to_string();
            (
                StatusCode::ACCEPTED,
                [(header::RETRY_AFTER, retry_seconds)],
                Json(serde_json::json!({"request_id": id, "status": job.status})),
            )
                .into_response()
        }
        Ok(Some(job)) if job.status == "complete" => match api.queue.result(&id).await {
            Ok(Some(result))
                if result["operation"] == (if is_archive { "delete" } else { "delete_file" })
                    && result["object_key"] == key =>
            {
                (StatusCode::OK, Json(result)).into_response()
            }
            _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        Ok(Some(job)) if job.status == "failed" => StatusCode::CONFLICT.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn move_id(upload: uuid::Uuid) -> uuid::Uuid {
    let mut hash = Sha256::new();
    hash.update(b"open-workshop/dedup/archive-move/v1\0");
    hash.update(upload.as_bytes());
    let digest = hash.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // Distinguish derived IDs from ordinary random UUIDs in the queue.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes)
}

async fn move_archive(
    State(api): State<UploadApi>,
    headers: HeaderMap,
    axum::Form(form): axum::Form<MoveForm>,
) -> Response {
    if !management_authorized(
        &api.config,
        &headers,
        "move",
        &[
            ("job_id", &form.job_id),
            ("type", &form.storage_type),
            ("path", &form.path),
        ],
    ) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !matches!(
        form.storage_type.as_str(),
        "archive" | "jar" | "resource" | "avatar"
    ) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Ok(upload_id) = uuid::Uuid::parse_str(&form.job_id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if form.job_id != upload_id.simple().to_string() && form.job_id != upload_id.to_string() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    crate::shared::telemetry::record_job_id(upload_id.to_string());
    let upload = match api.queue.get(&upload_id.to_string()).await {
        Ok(Some(job)) => job,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let data = &upload.attributes["upload"];
    if upload.operation == "put_file" {
        return move_whole(&api, &form, &upload, upload_id).await;
    }
    let Some(mod_id) = data
        .get("mod_id")
        .and_then(serde_json::Value::as_u64)
        .filter(|id| *id != 0)
    else {
        return StatusCode::CONFLICT.into_response();
    };
    if upload.operation != "ingest"
        || upload.status != "complete"
        || upload.object_key != format!("prepared/archive/{upload_id}")
        || data.get("job_id").and_then(serde_json::Value::as_str) != Some(form.job_id.as_str())
        || form.storage_type != "archive"
        || form.path != format!("mods/{mod_id}/builds/{}", form.job_id)
        || data["target_path"] != form.path
        || data["storage_type"] != form.storage_type
    {
        return StatusCode::CONFLICT.into_response();
    }
    match api.queue.result(&upload.id).await {
        Ok(Some(_)) => {}
        Ok(None) => return StatusCode::CONFLICT.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
    let destination = format!("archive/{}", form.path);
    let request_id = move_id(upload_id);
    let move_job = match api
        .queue
        .enqueue_archive_move(&upload.object_key, &destination, request_id)
        .await
    {
        Ok(id) => id,
        Err(error) if error.downcast_ref::<sqlx::Error>().is_some() => {
            return StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(_) => return StatusCode::CONFLICT.into_response(),
    };
    let job = match api.queue.get(&move_job).await {
        Ok(Some(job)) => job,
        _ => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    match job.status.as_str() {
        "queued" | "running" => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"job_id":form.job_id,"status":"pending"})),
        )
            .into_response(),
        "complete" => match api.queue.result(&move_job).await {
            Ok(Some(result))
                if result["operation"] == "move_archive" && result["object_key"] == destination =>
            {
                match (
                    result["direct_bytes"].as_u64(),
                    result["torrent_bytes"].as_u64(),
                    result["logical_bytes"].as_u64(),
                ) {
                    (Some(direct), Some(torrent), Some(unpacked)) => (
                        StatusCode::OK,
                        Json(serde_json::json!({
                            "job_id": form.job_id,
                            "final_path": destination,
                            "direct_bytes": direct, "content_hash":result["content_hash"],
                            "torrent_bytes": torrent,
                            "unpacked_bytes": unpacked
                        })),
                    )
                        .into_response(),
                    _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                }
            }
            _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        "failed" => StatusCode::CONFLICT.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn move_whole(
    api: &UploadApi,
    form: &MoveForm,
    upload: &Job,
    upload_id: uuid::Uuid,
) -> Response {
    let data = &upload.attributes["upload"];
    let kind = data.get("storage_type").and_then(serde_json::Value::as_str);
    let action = data
        .get("callback_action")
        .and_then(serde_json::Value::as_str);
    let jar = kind == Some("jar") && data["pack_format"] == "jar" && action.is_none();
    if (!jar && !api.image_enabled)
        || upload.status != "complete"
        || upload.object_key != format!("prepared/file/{upload_id}")
        || !jar
            && data
                .get("image_conversion")
                .and_then(serde_json::Value::as_str)
                != Some("webp")
        || data.get("job_id").and_then(serde_json::Value::as_str) != Some(form.job_id.as_str())
        || kind != Some(form.storage_type.as_str())
        || data.get("target_path").and_then(serde_json::Value::as_str) != Some(form.path.as_str())
        || !jar
            && !matches!(
                (kind, action),
                (Some("resource"), Some("resource_add" | "resource_edit"))
                    | (Some("avatar"), Some("avatar_set"))
            )
    {
        return StatusCode::CONFLICT.into_response();
    }
    let source = match api.queue.result(&upload.id).await {
        Ok(Some(result))
            if result["kind"] == "file"
                && result["operation"] == "put_file"
                && result["object_key"] == upload.object_key =>
        {
            result
        }
        Ok(_) => return StatusCode::CONFLICT.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let destination = format!("{}/{}", form.storage_type, form.path);
    let request_id = move_id(upload_id);
    let queued = if jar {
        api.queue
            .enqueue_jar_move(&upload.object_key, &destination, request_id)
            .await
    } else if kind == Some("avatar") || action == Some("resource_edit") {
        api.queue
            .enqueue_file_upsert(&upload.object_key, &destination, request_id)
            .await
    } else {
        api.queue
            .enqueue_file_move(&upload.object_key, &destination, false, request_id)
            .await
    };
    let id = match queued {
        Ok(id) => id,
        Err(error) if error.downcast_ref::<sqlx::Error>().is_some() => {
            return StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(_) => return StatusCode::CONFLICT.into_response(),
    };
    let job = match api.queue.get(&id).await {
        Ok(Some(job)) => job,
        _ => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    match job.status.as_str() {
        "queued" | "running" => (StatusCode::ACCEPTED, Json(serde_json::json!({"job_id":form.job_id,"status":"pending"}))).into_response(),
        "complete" => match api.queue.result(&id).await {
            Ok(Some(result)) if result["operation"] == "move_file" && result["object_key"] == destination => match result["size_bytes"].as_u64() {
                Some(size) if jar => (StatusCode::OK,Json(serde_json::json!({
                    "job_id":form.job_id,"final_path":destination,"direct_bytes":size,"torrent_bytes":size,
                    "unpacked_bytes":source["logical_bytes"],"content_hash":source["content_hash"]
                }))).into_response(),
                Some(size) => (StatusCode::OK, Json(serde_json::json!({"job_id":form.job_id,"final_path":destination,"final_bytes":size}))).into_response(),
                None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            },
            _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        "failed" => StatusCode::CONFLICT.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

pub(super) fn claims(
    config: &AppConfig,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
    image_enabled: bool,
) -> Result<Claims, StatusCode> {
    let query: Query = serde_urlencoded::from_str(uri.query().unwrap_or(""))
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let header_token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let token = header_token
        .or(query.token.as_deref())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let payload =
        auth::decode_transfer_jwt(config, token, "storage").ok_or(StatusCode::FORBIDDEN)?;
    if payload.get("iss").and_then(|v| v.as_str()) != Some("manager") {
        return Err(StatusCode::FORBIDDEN);
    }
    let external_id = payload
        .get("job_id")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let id = uuid::Uuid::parse_str(external_id).map_err(|_| StatusCode::BAD_REQUEST)?;
    if external_id != id.simple().to_string() && external_id != id.to_string() {
        return Err(StatusCode::BAD_REQUEST);
    }
    if query.job_id.as_deref().is_some_and(|id| id != external_id) {
        return Err(StatusCode::FORBIDDEN);
    }
    if payload.get("transfer_kind").and_then(|v| v.as_str()) == Some("img") {
        if !image_enabled {
            return Err(StatusCode::FORBIDDEN);
        }
        return image_claims(&payload, id, external_id);
    }
    let format = payload
        .get("pack_format")
        .and_then(|v| v.as_str())
        .filter(|f| *f == "jar" || crate::loader::dedup::archive::ARCHIVE_FORMATS.contains(f))
        .ok_or(StatusCode::FORBIDDEN)?;
    if payload.get("transfer_kind").and_then(|v| v.as_str()) != Some("archive") {
        return Err(StatusCode::FORBIDDEN);
    }
    let mod_id = payload
        .get("mod_id")
        .and_then(|v| v.as_u64())
        .filter(|id| *id != 0)
        .ok_or(StatusCode::BAD_REQUEST)?;
    let build_id = payload
        .get("build_id")
        .and_then(|v| v.as_u64())
        .filter(|v| *v > 0)
        .ok_or(StatusCode::FORBIDDEN)?;
    let target_path = format!("mods/{mod_id}/builds/{external_id}");
    if payload.get("target_path").and_then(|v| v.as_str()) != Some(target_path.as_str()) {
        return Err(StatusCode::FORBIDDEN);
    }
    let jar = format == "jar";
    let storage_type = if jar { "jar" } else { "archive" };
    let mut attributes = serde_json::json!({"upload":{"job_id":external_id,"mod_id":mod_id,"build_id":build_id,
        "pack_format":format,"target_path":target_path,"storage_type":storage_type}});
    if jar {
        attributes["content_type"] = "application/java-archive".into();
    }
    Ok(Claims {
        id,
        external_id: external_id.to_owned(),
        object_key: if jar {
            format!("prepared/file/{id}")
        } else {
            format!("prepared/archive/{id}")
        },
        operation: if jar { "put_file" } else { "ingest" },
        attributes,
    })
}

fn image_claims(
    payload: &serde_json::Map<String, serde_json::Value>,
    id: uuid::Uuid,
    external_id: &str,
) -> Result<Claims, StatusCode> {
    // Priority is a Manager-signed claim; request headers or query parameters
    // never select it. Only server-to-server avatar imports receive it.
    let service_priority = match payload.get("queue_priority") {
        None => false,
        Some(value) if value.as_str() == Some("service") => true,
        Some(_) => return Err(StatusCode::FORBIDDEN),
    };
    let reservation_max = match payload.get("reservation_max_bytes") {
        None => None,
        Some(value) if service_priority => Some(
            value
                .as_u64()
                .filter(|n| *n > 0)
                .ok_or(StatusCode::FORBIDDEN)?,
        ),
        Some(_) => return Err(StatusCode::FORBIDDEN),
    };
    let storage_type = payload
        .get("storage_type")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::FORBIDDEN)?;
    let action = payload
        .get("callback_action")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::FORBIDDEN)?;
    let target = payload
        .get("target_path")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::FORBIDDEN)?;
    let context = payload
        .get("callback_context")
        .and_then(|v| v.as_object())
        .ok_or(StatusCode::FORBIDDEN)?;
    if payload.get("file_kind").and_then(|v| v.as_str()) != Some("img") {
        return Err(StatusCode::FORBIDDEN);
    }
    match (storage_type, action) {
        ("resource", "resource_add" | "resource_edit") => {
            let resource_id = context
                .get("resource_id")
                .and_then(|v| v.as_u64())
                .filter(|v| *v > 0)
                .ok_or(StatusCode::FORBIDDEN)?;
            let parts: Vec<_> = target.split('/').collect();
            if parts.len() != 3
                || !matches!(parts[0], "mods" | "modpacks" | "games")
                || parts[1]
                    .parse::<u64>()
                    .ok()
                    .filter(|v| *v > 0)
                    .is_none_or(|v| parts[1] != v.to_string())
                || parts[2] != format!("{resource_id}.webp")
            {
                return Err(StatusCode::FORBIDDEN);
            }
        }
        ("avatar", "avatar_set") => {
            let user_id = context
                .get("user_id")
                .and_then(|v| v.as_u64())
                .filter(|v| *v > 0)
                .ok_or(StatusCode::FORBIDDEN)?;
            if target != format!("{user_id}.webp") {
                return Err(StatusCode::FORBIDDEN);
            }
        }
        _ => return Err(StatusCode::FORBIDDEN),
    }
    if service_priority && (storage_type != "avatar" || action != "avatar_set") {
        return Err(StatusCode::FORBIDDEN);
    }
    let sort_order = payload
        .get("resource_sort_order")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    if !sort_order.is_null() && sort_order.as_i64().is_none() {
        return Err(StatusCode::FORBIDDEN);
    }
    let mut attributes = serde_json::json!({"upload":{
        "job_id": external_id, "image_conversion":"webp", "storage_type":storage_type,
        "callback_action":action, "callback_context":context, "target_path":target,
        "resource_sort_order":sort_order
    }});
    if service_priority {
        attributes["queue_priority"] = "service".into();
    }
    if let Some(maximum) = reservation_max {
        attributes["reservation_max_bytes"] = maximum.into();
    }
    Ok(Claims {
        id,
        external_id: external_id.to_owned(),
        object_key: format!("prepared/file/{id}"),
        operation: "put_file",
        attributes,
    })
}

#[cfg(test)]
fn error(error: incoming::IncomingError) -> Response {
    let status = match error {
        incoming::IncomingError::Busy | incoming::IncomingError::Storage(_) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        incoming::IncomingError::Limit => StatusCode::PAYLOAD_TOO_LARGE,
        incoming::IncomingError::Capacity => StatusCode::INSUFFICIENT_STORAGE,
        incoming::IncomingError::Length | incoming::IncomingError::Stream => {
            StatusCode::BAD_REQUEST
        }
        incoming::IncomingError::Registry(
            crate::loader::dedup::queue::IncomingRegistryError::Database(_),
        ) => StatusCode::SERVICE_UNAVAILABLE,
        incoming::IncomingError::Exists | incoming::IncomingError::Registry(_) => {
            StatusCode::CONFLICT
        }
        incoming::IncomingError::Missing => StatusCode::NOT_FOUND,
    };
    status.into_response()
}

#[cfg(test)]
async fn upload(State(api): State<UploadApi>, request: Request<Body>) -> Response {
    let claims = match claims(
        &api.config,
        request.headers(),
        request.uri(),
        api.image_enabled,
    ) {
        Ok(claims) => claims,
        Err(status) => return status.into_response(),
    };
    let source = format!(".ow-incoming/{}", claims.id);
    let object_key = &claims.object_key;
    let attributes = &claims.attributes;
    let id = claims.id.to_string();
    match api.queue.get(&id).await {
        Ok(Some(job))
            if job.object_key == *object_key
                && job.source == source
                && job.attributes == *attributes
                && job.operation == claims.operation =>
        {
            if api.queue.subscribe_notifications(&id).await.is_err() {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            return (
                StatusCode::ACCEPTED,
                Json(serde_json::json!({"job_id":claims.external_id,"status":job.status})),
            )
                .into_response();
        }
        Ok(Some(_)) => return StatusCode::CONFLICT.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Ok(None) => {}
    }
    let size = match request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
    {
        Some(size) => size,
        None => return StatusCode::LENGTH_REQUIRED.into_response(),
    };
    if claims.attributes["upload"]["image_conversion"] == "webp" && size > 32 * 1024 * 1024 {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    if api
        .config
        .transfer_max_bytes
        .is_some_and(|limit| size > limit)
    {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let received = tokio::time::timeout(
        Duration::from_secs(3600),
        api.incoming
            .put_registered(&api.queue, claims.id, size, request.into_body()),
    )
    .await;
    match received {
        Ok(Ok(_)) => {}
        Ok(Err(incoming::IncomingError::Exists)) => {
            // A response may be lost after a file is sealed, including before
            // its receipt was committed. Re-inspection restores the receipt.
            let receipt = match api.incoming.inspect(claims.id).await {
                Ok(v) => v,
                Err(e) => return error(e),
            };
            if receipt.bytes != size {
                return StatusCode::CONFLICT.into_response();
            }
            if let Err(e) = incoming::registry(api.queue.register_incoming(
                claims.id,
                receipt.bytes,
                &receipt.sha256,
            ))
            .await
            {
                return error(e);
            }
        }
        Ok(Err(e)) => return error(e),
        Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
    }
    let queued = if claims.operation == "ingest" {
        api.queue
            .enqueue_with_id(object_key, &source, attributes, claims.id)
            .await
    } else {
        api.queue
            .enqueue_file("put_file", object_key, &source, attributes, claims.id)
            .await
    };
    match queued {
        Ok(_) => {}
        Err(e) if e.downcast_ref::<sqlx::Error>().is_some() => {
            return StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(_) => return StatusCode::CONFLICT.into_response(),
    }
    if api.queue.subscribe_notifications(&id).await.is_err() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({"job_id":claims.external_id,"status":"queued"})),
    )
        .into_response()
}

#[cfg(test)]
pub(super) fn router(
    queue: Queue,
    incoming: Arc<incoming::Incoming>,
    config: AppConfig,
    image_enabled: bool,
) -> Router {
    Router::new()
        .route("/transfer/upload", post(upload))
        .route("/transfer/move", post(move_archive))
        .route(
            "/transfer/sizes",
            post(footprint::measure).layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route("/transfer/delete", post(delete_resource))
        .with_state(UploadApi {
            sizes: footprint::Sizes::default(),
            queue,
            incoming,
            config,
            image_enabled,
            poll_interval_ms: 1000,
        })
}

pub(super) fn move_router(
    queue: Queue,
    incoming: Arc<incoming::Incoming>,
    config: AppConfig,
    image_enabled: bool,
    poll_interval_ms: u64,
) -> Router {
    #[cfg(not(test))]
    let _ = incoming;
    Router::new()
        .route("/transfer/move", post(move_archive))
        .route(
            "/transfer/sizes",
            post(footprint::measure).layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route("/transfer/delete", post(delete_resource))
        .with_state(UploadApi {
            sizes: footprint::Sizes::default(),
            queue,
            #[cfg(test)]
            incoming,
            config,
            image_enabled,
            poll_interval_ms,
        })
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_public_upload.rs"]
mod tests;
