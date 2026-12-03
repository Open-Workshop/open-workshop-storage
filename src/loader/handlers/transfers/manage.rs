use super::*;

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
async fn authorize_manage_request(
    state: &Arc<AppState>,
    token: Option<String>,
    action: &str,
    job_id: &str,
) -> Result<(), Response> {
    let Some(token) = token else {
        return Err(error_response(StatusCode::UNAUTHORIZED, "Token not found"));
    };
    if !manage_token_ok(state, &token) {
        let _ = action;
        let _ = job_id;
        return Err(error_response(StatusCode::FORBIDDEN, "Access denied"));
    }
    Ok(())
}

pub async fn transfer_repack(
    Extension(state): Extension<Arc<AppState>>,
    Form(form): Form<TransferRepackForm>,
) -> impl IntoResponse {
    if let Err(response) =
        authorize_manage_request(&state, form.token.clone(), "repack", &form.job_id).await
    {
        return response;
    }
    if !auth::is_safe_job_id(&form.job_id) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid job id");
    }

    let Some(meta) = state.read_meta(&form.job_id).await else {
        return error_response(StatusCode::NOT_FOUND, "Job not found");
    };
    let Some(download_rel) = meta.get("download_path").and_then(|value| value.as_str()) else {
        return error_response(StatusCode::NOT_FOUND, "Source file not found");
    };
    let Ok(download_abs) = safe_path(&state.main_dir, download_rel) else {
        return error_response(StatusCode::NOT_FOUND, "Source file not found");
    };
    let pack_format = form.pack_format.unwrap_or_else(|| "zip".to_string());
    if pack_format != "zip" {
        return error_response(StatusCode::BAD_REQUEST, "Unsupported format");
    }
    let pack_level = parse_pack_level(form.compression_level, 3);
    tracing::info!(
        job_id = %form.job_id,
        pack_format = %pack_format,
        pack_level = pack_level,
        "transfer repack requested"
    );
    let (repack_ok, packed_rel, packed_bytes, unpacked_bytes, repack_reason) =
        transfer_jobs::run_repack_job(
            state.clone(),
            &form.job_id,
            download_abs,
            &pack_format,
            pack_level,
        )
        .await;
    if !repack_ok {
        return match repack_reason.as_deref() {
            Some("encrypted_zip") => {
                tracing::warn!(job_id = %form.job_id, "transfer repack rejected: encrypted zip");
                error_response(StatusCode::BAD_REQUEST, "Encrypted zip not allowed")
            }
            Some("unpacked_size_limit") => {
                tracing::warn!(job_id = %form.job_id, "transfer repack rejected: unpacked size limit");
                error_response(StatusCode::PAYLOAD_TOO_LARGE, "Archive too large")
            }
            Some("busy") => {
                tracing::warn!(job_id = %form.job_id, "transfer repack rejected: busy");
                busy_response()
            }
            _ => {
                tracing::warn!(
                    job_id = %form.job_id,
                    reason = ?repack_reason,
                    "transfer repack failed"
                );
                error_response(StatusCode::INTERNAL_SERVER_ERROR, "Repack failed")
            }
        };
    }
    tracing::info!(
        job_id = %form.job_id,
        packed_path = ?packed_rel,
        packed_bytes = ?packed_bytes,
        unpacked_bytes = ?unpacked_bytes,
        "transfer repack completed"
    );

    Json(TransferRepackResponse {
        job_id: form.job_id,
        packed_bytes,
        packed_path: packed_rel,
        unpacked_bytes,
    })
    .into_response()
}

pub async fn transfer_move(
    Extension(state): Extension<Arc<AppState>>,
    Form(form): Form<TransferMoveForm>,
) -> impl IntoResponse {
    if let Err(response) =
        authorize_manage_request(&state, form.token.clone(), "move", &form.job_id).await
    {
        return response;
    }
    if !auth::is_safe_job_id(&form.job_id) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid job id");
    }
    if !is_allowed_type(&form.storage_type) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid type");
    }
    tracing::info!(
        job_id = %form.job_id,
        storage_type = %form.storage_type,
        target_path = %form.target_path,
        "transfer move requested"
    );

    let Some(meta) = state.read_meta(&form.job_id).await else {
        return error_response(StatusCode::NOT_FOUND, "Job not found");
    };
    let Some(packed_rel) = meta.get("packed_path").and_then(|value| value.as_str()) else {
        return error_response(StatusCode::NOT_FOUND, "Packed file not found");
    };
    let Ok(packed_abs) = safe_path(&state.main_dir, packed_rel) else {
        return error_response(StatusCode::NOT_FOUND, "Packed file not found");
    };
    let base_dir = state.main_dir.join(&form.storage_type);
    let Ok(real_path) = safe_path(&base_dir, &form.target_path) else {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    };
    if let Some(parent) = real_path.parent() {
        let _ = fs::create_dir_all(parent).await;
    }
    if let Err(err) = fs::rename(&packed_abs, &real_path).await {
        tracing::warn!(
            job_id = %form.job_id,
            storage_type = %form.storage_type,
            target_path = %form.target_path,
            error = %err,
            "transfer move failed"
        );
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }
    let final_rel = real_path
        .strip_prefix(&state.main_dir)
        .map(|value| value.to_string_lossy().to_string())
        .unwrap_or_else(|_| real_path.to_string_lossy().to_string());
    let final_bytes = fs::metadata(&real_path)
        .await
        .map(|meta| meta.len())
        .unwrap_or(0);
    let mut meta = meta.clone();
    if let Some(map) = meta.as_object_mut() {
        map.insert("final_path".to_string(), Value::String(final_rel.clone()));
        map.insert("final_bytes".to_string(), Value::from(final_bytes));
        map.insert("status".to_string(), Value::String("moved".to_string()));
        map.insert(
            "moved_at".to_string(),
            Value::from(now_unix_seconds() as i64),
        );
        state.write_meta(&form.job_id, meta).await;
    }
    state.delete_job_and_dir(&form.job_id).await;
    tracing::info!(
        job_id = %form.job_id,
        storage_type = %form.storage_type,
        final_path = %final_rel,
        final_bytes = final_bytes,
        "transfer move completed"
    );

    Json(TransferMoveResponse {
        job_id: form.job_id,
        final_path: final_rel,
        final_bytes,
    })
    .into_response()
}
