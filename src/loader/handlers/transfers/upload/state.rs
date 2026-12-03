use super::*;

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
pub(super) async fn initialize_upload_job(
    state: &Arc<AppState>,
    spec: &UploadSpec,
    total: Option<u64>,
) -> Result<(), Response> {
    let mut job_state = state
        .read_job_state(&spec.job_id)
        .await
        .unwrap_or_else(new_job_state);
    reset_job_state(&mut job_state, true, "uploading", "uploading", total);
    state.save_job_state(&spec.job_id, Some(job_state)).await;
    let mut meta = Map::new();
    meta.insert("job_id".to_string(), Value::String(spec.job_id.clone()));
    meta.insert(
        "mod_id".to_string(),
        spec.mod_id.clone().unwrap_or(Value::Null),
    );
    meta.insert(
        "transfer_kind".to_string(),
        Value::String(spec.transfer_kind.clone()),
    );
    meta.insert(
        "storage_type".to_string(),
        Value::String(spec.storage_type.clone()),
    );
    meta.insert(
        "file_kind".to_string(),
        Value::String(spec.file_kind.clone()),
    );
    meta.insert(
        "filename".to_string(),
        Value::String(spec.safe_name.clone()),
    );
    meta.insert(
        "download_path".to_string(),
        Value::String(spec.upload_rel.clone()),
    );
    meta.insert(
        "pack_format".to_string(),
        Value::String(spec.pack_format.clone()),
    );
    meta.insert("pack_level".to_string(), Value::from(spec.pack_level));
    meta.insert("status".to_string(), Value::String("uploading".to_string()));
    meta.insert(
        "created_at".to_string(),
        Value::from(now_unix_seconds() as i64),
    );
    state.write_meta(&spec.job_id, Value::Object(meta)).await;
    state.set_stage(&spec.job_id, "uploading").await;
    tracing::info!(
        job_id = %spec.job_id,
        transfer_kind = %spec.transfer_kind,
        callback_action = payload_string(&spec.callback_payload, "callback_action").unwrap_or("-"),
        mode = payload_string(&spec.callback_payload, "mode").unwrap_or("-"),
        condition = payload_string(&spec.callback_payload, "condition").unwrap_or("-"),
        total = ?total,
        max_bytes = ?spec.max_bytes,
        upload_path = %spec.upload_rel,
        "transfer upload accepted"
    );
    Ok(())
}

pub(super) async fn notify_upload_error(state: &Arc<AppState>, spec: &UploadSpec, reason: &str) {
    tracing::warn!(
        job_id = %spec.job_id,
        transfer_kind = %spec.transfer_kind,
        callback_action = payload_string(&spec.callback_payload, "callback_action").unwrap_or("-"),
        mode = payload_string(&spec.callback_payload, "mode").unwrap_or("-"),
        condition = payload_string(&spec.callback_payload, "condition").unwrap_or("-"),
        reason,
        "transfer upload callback error"
    );
    let mut payload = spec.callback_payload.clone();
    payload.insert("job_id".to_string(), Value::String(spec.job_id.clone()));
    payload.insert("status".to_string(), Value::String("error".to_string()));
    payload.insert("reason".to_string(), Value::String(reason.to_string()));
    state.notify_manager(payload).await;
}
