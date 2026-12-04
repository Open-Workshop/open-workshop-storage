//! Opt-in archive receive endpoint. Only this route may be reverse-proxied;
//! the other routes on the private socket are trusted internal operations.
use super::*;
use crate::shared::{auth, config::AppConfig};
use axum::{
    body::Body,
    extract::Request,
    http::{header, HeaderMap},
    response::Response,
};

#[derive(Clone)]
struct UploadApi {
    queue: Queue,
    incoming: Arc<incoming::Incoming>,
    config: AppConfig,
}

#[derive(Deserialize)]
struct Query {
    token: Option<String>,
    job_id: Option<String>,
}

#[derive(Debug)]
struct Claims {
    id: uuid::Uuid,
    external_id: String,
    mod_id: u64,
    mode: String,
}

#[derive(Deserialize)]
struct MoveForm {
    job_id: String,
    #[serde(rename = "type")]
    storage_type: String,
    #[serde(rename = "path")]
    path: String,
    token: Option<String>,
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
    axum::Form(form): axum::Form<MoveForm>,
) -> Response {
    let Some(token) = form.token else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let config = api.config.clone();
    let authorized = tokio::task::spawn_blocking(move || {
        auth::check_token(&config, "storage_manage_token", &token)
    })
    .await;
    if !matches!(authorized, Ok(true)) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if form.storage_type != "archive" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Ok(upload_id) = uuid::Uuid::parse_str(&form.job_id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if form.job_id != upload_id.simple().to_string() && form.job_id != upload_id.to_string() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let upload = match api.queue.get(&upload_id.to_string()).await {
        Ok(Some(job)) => job,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let data = &upload.attributes["upload"];
    let Some(mod_id) = data
        .get("mod_id")
        .and_then(serde_json::Value::as_u64)
        .filter(|id| *id != 0)
    else {
        return StatusCode::CONFLICT.into_response();
    };
    let mode = data.get("mode").and_then(serde_json::Value::as_str);
    if upload.operation != "ingest"
        || upload.status != "complete"
        || upload.object_key != format!("prepared/archive/{upload_id}")
        || data.get("job_id").and_then(serde_json::Value::as_str) != Some(form.job_id.as_str())
        || form.path != format!("mods/{mod_id}/main.zip")
        || !matches!(mode, Some("create" | "replace"))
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
        .enqueue_archive_move(
            &upload.object_key,
            &destination,
            mode == Some("replace"),
            request_id,
        )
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
                // This is the original ZIP size, not the generated tar.zst size.
                match (result["source_bytes"].as_u64(), result["logical_bytes"].as_u64()) {
                    (Some(size), Some(unpacked)) => (StatusCode::OK, Json(serde_json::json!({"job_id":form.job_id,"final_path":destination,"final_bytes":size,"unpacked_bytes":unpacked}))).into_response(),
                    _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                }
            }
            _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        "failed" => StatusCode::CONFLICT.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn claims(
    config: &AppConfig,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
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
    if payload.get("iss").and_then(|v| v.as_str()) != Some("manager")
        || payload.get("transfer_kind").and_then(|v| v.as_str()) != Some("archive")
        || payload
            .get("pack_format")
            .and_then(|v| v.as_str())
            .unwrap_or("zip")
            != "zip"
    {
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
    let mod_id = payload
        .get("mod_id")
        .and_then(|v| v.as_u64())
        .filter(|id| *id != 0)
        .ok_or(StatusCode::BAD_REQUEST)?;
    let mode = payload
        .get("mode")
        .and_then(|v| v.as_str())
        .filter(|v| matches!(*v, "create" | "replace"))
        .ok_or(StatusCode::BAD_REQUEST)?
        .to_owned();
    Ok(Claims {
        id,
        external_id: external_id.to_owned(),
        mod_id,
        mode,
    })
}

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

async fn upload(State(api): State<UploadApi>, request: Request<Body>) -> Response {
    let claims = match claims(&api.config, request.headers(), request.uri()) {
        Ok(claims) => claims,
        Err(status) => return status.into_response(),
    };
    let source = format!(".ow-incoming/{}", claims.id);
    let object_key = format!("prepared/archive/{}", claims.id);
    let attributes = serde_json::json!({"upload":{"job_id":claims.external_id,"mod_id":claims.mod_id,"mode":claims.mode}});
    let id = claims.id.to_string();
    match api.queue.get(&id).await {
        Ok(Some(job))
            if job.object_key == object_key
                && job.source == source
                && job.attributes == attributes
                && job.operation == "ingest" =>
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
    match api
        .queue
        .enqueue_with_id(&object_key, &source, &attributes, claims.id)
        .await
    {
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

pub(super) fn router(queue: Queue, incoming: Arc<incoming::Incoming>, config: AppConfig) -> Router {
    Router::new()
        .route("/transfer/upload", post(upload))
        .route("/transfer/move", post(move_archive))
        .with_state(UploadApi {
            queue,
            incoming,
            config,
        })
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/dedup_public_upload.rs"]
mod tests;
