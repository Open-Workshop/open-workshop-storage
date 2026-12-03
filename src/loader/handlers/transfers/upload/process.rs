use super::*;

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
pub(super) async fn process_archive_upload(
    state: &Arc<AppState>,
    spec: &UploadSpec,
) -> Result<Option<u64>, Response> {
    state.set_stage(&spec.job_id, "uploaded").await;
    let (repack_ok, _, _, unpacked_bytes, repack_reason) = transfer_jobs::run_repack_job(
        state.clone(),
        &spec.job_id,
        &spec.upload_abs,
        &spec.pack_format,
        spec.pack_level,
    )
    .await;
    if repack_ok {
        return Ok(unpacked_bytes);
    }
    notify_upload_error(
        state,
        spec,
        repack_reason.as_deref().unwrap_or("repack_failed"),
    )
    .await;
    state
        .job_error_cleanup(
            &spec.job_id,
            repack_reason.as_deref().unwrap_or("repack_failed"),
        )
        .await;
    let response = match repack_reason.as_deref() {
        Some("encrypted_zip") => {
            error_response(StatusCode::BAD_REQUEST, "Encrypted zip not allowed")
        }
        Some("unpacked_size_limit") => {
            error_response(StatusCode::PAYLOAD_TOO_LARGE, "Archive too large")
        }
        Some("busy") => busy_response(),
        _ => error_response(StatusCode::INTERNAL_SERVER_ERROR, "Repack failed"),
    };
    Err(response)
}

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
pub(super) async fn process_image_upload(
    state: &Arc<AppState>,
    spec: &UploadSpec,
) -> Result<(), Response> {
    state.set_stage(&spec.job_id, "processing").await;
    let packed_rel = PathBuf::from("temp").join(&spec.job_id).join("packed.webp");
    let packed_abs = state.temp_dir.join(&spec.job_id).join("packed.webp");

    let raw_bytes = match fs::read(&spec.upload_abs).await {
        Ok(bytes) => bytes,
        Err(err) => {
            notify_upload_error(state, spec, "image_prepare_failed").await;
            state
                .job_error_cleanup(&spec.job_id, "image_prepare_failed")
                .await;
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                err.to_string(),
            ));
        }
    };

    let webp_bytes = match tokio::task::spawn_blocking(move || {
        images::image_bytes_to_webp(&raw_bytes, 80)
    })
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            let _ = fs::remove_file(&spec.upload_abs).await;
            notify_upload_error(state, spec, "not_image").await;
            state.job_error_cleanup(&spec.job_id, "not_image").await;
            return Err(error_response(StatusCode::BAD_REQUEST, "Image expected"));
        }
        Err(_) => {
            let _ = fs::remove_file(&spec.upload_abs).await;
            let _ = fs::remove_file(&packed_abs).await;
            notify_upload_error(state, spec, "image_prepare_failed").await;
            state
                .job_error_cleanup(&spec.job_id, "image_prepare_failed")
                .await;
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Image preparation failed",
            ));
        }
    };

    if let Err(err) = fs::write(&packed_abs, webp_bytes).await {
        let _ = fs::remove_file(&spec.upload_abs).await;
        let _ = fs::remove_file(&packed_abs).await;
        notify_upload_error(state, spec, "image_prepare_failed").await;
        state
            .job_error_cleanup(&spec.job_id, "image_prepare_failed")
            .await;
        return Err(error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            err.to_string(),
        ));
    }

    let _ = fs::remove_file(&spec.upload_abs).await;
    let packed_bytes = fs::metadata(&packed_abs)
        .await
        .map(|meta| meta.len())
        .unwrap_or(0);
    let mut meta = Map::new();
    meta.insert(
        "packed_path".to_string(),
        Value::String(packed_rel.to_string_lossy().to_string()),
    );
    meta.insert("packed_bytes".to_string(), Value::from(packed_bytes));
    meta.insert("status".to_string(), Value::String("packed".to_string()));
    meta.insert(
        "packed_format".to_string(),
        Value::String("webp".to_string()),
    );
    update_job_meta(
        state,
        &spec.job_id,
        meta,
        "failed to update image meta for job_id=%s",
    )
    .await;
    state.set_stage(&spec.job_id, "packed").await;
    Ok(())
}
