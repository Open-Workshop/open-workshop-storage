use super::*;

pub(super) async fn execute_transfer_upload(
    state: Arc<AppState>,
    spec: UploadSpec,
    total: Option<u64>,
    body: Body,
) -> Response {
    let response = match execute_transfer_upload_inner(state.clone(), &spec, total, body).await {
        Ok(response) => response,
        Err(response) => response,
    };
    state.close_clients(&spec.job_id).await;
    response
}

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
async fn execute_transfer_upload_inner(
    state: Arc<AppState>,
    spec: &UploadSpec,
    total: Option<u64>,
    body: Body,
) -> Result<Response, Response> {
    initialize_upload_job(&state, spec, total).await?;
    let start_ts = Instant::now();
    let stream_result = stream_upload_body(&state, body, spec, total).await?;
    let duration = start_ts.elapsed().as_secs_f64();
    tracing::info!(
        job_id = %spec.job_id,
        transfer_kind = %spec.transfer_kind,
        bytes = stream_result.downloaded,
        total = ?stream_result.final_total,
        duration = duration,
        "transfer upload completed"
    );

    let unpacked_bytes = if spec.transfer_kind == "archive" {
        process_archive_upload(&state, spec).await?
    } else {
        process_image_upload(&state, spec).await?;
        None
    };

    let event = state
        .build_state_event(&spec.job_id, "complete", None)
        .await;
    state.broadcast(&spec.job_id, event).await;
    let mut callback_success_payload = spec.callback_payload.clone();
    callback_success_payload.insert("job_id".to_string(), Value::String(spec.job_id.clone()));
    callback_success_payload.insert("status".to_string(), Value::String("success".to_string()));
    callback_success_payload.insert("bytes".to_string(), Value::from(stream_result.downloaded));
    callback_success_payload.insert("total".to_string(), Value::from(stream_result.final_total));
    callback_success_payload.insert(
        "packed_format".to_string(),
        Value::String(
            if spec.transfer_kind == "archive" {
                "zip"
            } else {
                "webp"
            }
            .to_string(),
        ),
    );
    if let Some(unpacked_bytes) = unpacked_bytes {
        callback_success_payload.insert("unpacked_bytes".to_string(), Value::from(unpacked_bytes));
    }
    tracing::info!(
        job_id = %spec.job_id,
        transfer_kind = %spec.transfer_kind,
        callback_action = payload_string(&callback_success_payload, "callback_action").unwrap_or("-"),
        mode = payload_string(&callback_success_payload, "mode").unwrap_or("-"),
        condition = payload_string(&callback_success_payload, "condition").unwrap_or("-"),
        bytes = stream_result.downloaded,
        total = ?stream_result.final_total,
        unpacked_bytes = ?unpacked_bytes,
        "sending transfer success callback"
    );
    state.notify_manager(callback_success_payload).await;
    Ok(Json(TransferUploadResponse {
        job_id: spec.job_id.clone(),
        bytes: stream_result.downloaded,
        total: Some(stream_result.final_total),
    })
    .into_response())
}
