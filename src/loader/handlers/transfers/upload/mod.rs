use super::*;

#[derive(Debug, Clone)]
struct UploadSpec {
    job_id: String,
    transfer_kind: String,
    mod_id: Option<Value>,
    storage_type: String,
    file_kind: String,
    pack_format: String,
    pack_level: u32,
    callback_payload: Map<String, Value>,
    max_bytes: Option<u64>,
    safe_name: String,
    upload_rel: String,
    upload_abs: PathBuf,
}

#[derive(Debug, Clone)]
struct UploadStreamResult {
    downloaded: u64,
    final_total: u64,
}

mod execute;
mod process;
mod spec;
mod state;
mod stream;

use execute::execute_transfer_upload;
use process::{process_archive_upload, process_image_upload};
use spec::build_upload_spec;
use state::{initialize_upload_job, notify_upload_error};
use stream::stream_upload_body;

pub async fn transfer_upload(
    Extension(state): Extension<Arc<AppState>>,
    request: Request,
) -> impl IntoResponse {
    let headers = request.headers().clone();
    let uri = request.uri().clone();
    let query = parse_query_map(&uri);
    let token = extract_bearer_token(&headers, &query);
    let Some(token) = token else {
        return error_response(StatusCode::UNAUTHORIZED, "Token not found");
    };
    let Some(payload) = auth::decode_transfer_jwt(&state.config, &token, "storage") else {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    };

    let spec = match build_upload_spec(&state, &headers, &query, &payload).await {
        Ok(spec) => spec,
        Err(response) => return response,
    };
    let total = headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .or_else(|| parse_non_negative_int(query_value(&query, "size").as_deref()))
        .or_else(|| {
            headers
                .get("X-File-Size")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    headers
                        .get("X-Upload-Size")
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                })
        });

    let Some(_permit) = state.upload_limiter.try_acquire() else {
        tracing::warn!(
            job_id = %spec.job_id,
            transfer_kind = %spec.transfer_kind,
            callback_action = payload_string(&spec.callback_payload, "callback_action").unwrap_or("-"),
            mode = payload_string(&spec.callback_payload, "mode").unwrap_or("-"),
            condition = payload_string(&spec.callback_payload, "condition").unwrap_or("-"),
            "transfer upload rejected: busy"
        );
        notify_upload_error(&state, &spec, "busy").await;
        return busy_response();
    };

    let upload_future =
        execute_transfer_upload(state.clone(), spec.clone(), total, request.into_body());
    let upload_timeout = read_timeout_seconds(state.config.transfer_upload_timeout_seconds, 3600.0);
    let response = match upload_timeout {
        Some(timeout) => match tokio::time::timeout(timeout, upload_future).await {
            Ok(response) => response,
            Err(_) => {
                tracing::warn!(
                    job_id = %spec.job_id,
                    transfer_kind = %spec.transfer_kind,
                    callback_action = payload_string(&spec.callback_payload, "callback_action").unwrap_or("-"),
                    mode = payload_string(&spec.callback_payload, "mode").unwrap_or("-"),
                    condition = payload_string(&spec.callback_payload, "condition").unwrap_or("-"),
                    timeout_seconds = timeout.as_secs_f64(),
                    "transfer upload rejected: timeout"
                );
                notify_upload_error(&state, &spec, "timeout").await;
                state.close_clients(&spec.job_id).await;
                state.job_error_cleanup(&spec.job_id, "timeout").await;
                return error_response(StatusCode::REQUEST_TIMEOUT, "Upload timed out");
            }
        },
        None => upload_future.await,
    };
    response
}
