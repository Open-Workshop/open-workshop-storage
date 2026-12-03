use super::*;

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
pub(super) async fn stream_upload_body(
    state: &Arc<AppState>,
    mut body: Body,
    spec: &UploadSpec,
    total: Option<u64>,
) -> Result<UploadStreamResult, Response> {
    let mut downloaded = 0u64;
    let mut last_push = Instant::now() - state.progress_push_interval;
    if let Some(parent) = spec.upload_abs.parent() {
        if let Err(err) = fs::create_dir_all(parent).await {
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                err.to_string(),
            ));
        }
    }
    let mut out_file = match fs::File::create(&spec.upload_abs).await {
        Ok(file) => file,
        Err(err) => {
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                err.to_string(),
            ));
        }
    };

    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(err) => {
                let _ = fs::remove_file(&spec.upload_abs).await;
                let mut meta = Map::new();
                meta.insert("status".to_string(), Value::String("error".to_string()));
                meta.insert("error".to_string(), Value::String(err.to_string()));
                meta.insert(
                    "upload_completed_at".to_string(),
                    Value::from(now_unix_seconds() as i64),
                );
                update_job_meta(
                    state,
                    &spec.job_id,
                    meta,
                    "failed to update meta for job_id=%s",
                )
                .await;
                let mut updates = Map::new();
                updates.insert("status".to_string(), Value::String("error".to_string()));
                updates.insert("error".to_string(), Value::String(err.to_string()));
                state.set_state(&spec.job_id, updates).await;
                let event = build_state_event_with_message(
                    "error",
                    &state.read_job_state(&spec.job_id).await.unwrap_or_default(),
                    Some("upload failed"),
                );
                state.broadcast(&spec.job_id, event).await;
                notify_upload_error(state, spec, "exception").await;
                state.job_error_cleanup(&spec.job_id, "exception").await;
                return Err(error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Upload failed",
                ));
            }
        };
        let Ok(chunk) = frame.into_data() else {
            continue;
        };
        if chunk.is_empty() {
            continue;
        }
        downloaded += chunk.len() as u64;
        if let Some(limit) = spec.max_bytes {
            if downloaded > limit {
                let mut updates = Map::new();
                updates.insert("status".to_string(), Value::String("error".to_string()));
                updates.insert("error".to_string(), Value::String("size_limit".to_string()));
                state.set_state(&spec.job_id, updates).await;
                let event = build_state_event_with_message(
                    "error",
                    &state.read_job_state(&spec.job_id).await.unwrap_or_default(),
                    Some("file too large"),
                );
                state.broadcast(&spec.job_id, event).await;
                let _ = fs::remove_file(&spec.upload_abs).await;
                notify_upload_error(state, spec, "size_limit").await;
                state.job_error_cleanup(&spec.job_id, "size_limit").await;
                return Err(error_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "File too large",
                ));
            }
        }
        if let Err(err) = out_file.write_all(&chunk).await {
            let _ = fs::remove_file(&spec.upload_abs).await;
            let mut meta = Map::new();
            meta.insert("status".to_string(), Value::String("error".to_string()));
            meta.insert("error".to_string(), Value::String(err.to_string()));
            meta.insert(
                "upload_completed_at".to_string(),
                Value::from(now_unix_seconds() as i64),
            );
            update_job_meta(
                state,
                &spec.job_id,
                meta,
                "failed to update meta for job_id=%s",
            )
            .await;
            let mut updates = Map::new();
            updates.insert("status".to_string(), Value::String("error".to_string()));
            updates.insert("error".to_string(), Value::String(err.to_string()));
            state.set_state(&spec.job_id, updates).await;
            let event = build_state_event_with_message(
                "error",
                &state.read_job_state(&spec.job_id).await.unwrap_or_default(),
                Some("upload failed"),
            );
            state.broadcast(&spec.job_id, event).await;
            notify_upload_error(state, spec, "exception").await;
            state.job_error_cleanup(&spec.job_id, "exception").await;
            return Err(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Upload failed",
            ));
        }

        if last_push.elapsed() >= state.progress_push_interval {
            last_push = Instant::now();
            let mut updates = Map::new();
            updates.insert("bytes".to_string(), Value::from(downloaded));
            state.set_state(&spec.job_id, updates).await;
            let event = state
                .build_state_event(&spec.job_id, "progress", None)
                .await;
            state.broadcast(&spec.job_id, event).await;
        }
    }

    let final_total = total.unwrap_or(downloaded);
    let mut updates = Map::new();
    updates.insert("bytes".to_string(), Value::from(downloaded));
    updates.insert("total".to_string(), Value::from(final_total));
    state.set_state(&spec.job_id, updates).await;
    let event = state
        .build_state_event(&spec.job_id, "progress", None)
        .await;
    state.broadcast(&spec.job_id, event).await;
    let mut updates = Map::new();
    updates.insert("status".to_string(), Value::String("done".to_string()));
    updates.insert("bytes".to_string(), Value::from(downloaded));
    updates.insert("total".to_string(), Value::from(final_total));
    state.set_state(&spec.job_id, updates).await;
    let mut meta = Map::new();
    meta.insert("status".to_string(), Value::String("uploaded".to_string()));
    meta.insert("downloaded_bytes".to_string(), Value::from(downloaded));
    meta.insert("total_bytes".to_string(), Value::from(final_total));
    meta.insert(
        "upload_completed_at".to_string(),
        Value::from(now_unix_seconds() as i64),
    );
    update_job_meta(
        state,
        &spec.job_id,
        meta,
        "failed to update meta for job_id=%s",
    )
    .await;
    Ok(UploadStreamResult {
        downloaded,
        final_total,
    })
}
