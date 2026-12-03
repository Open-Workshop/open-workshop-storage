use super::*;

pub async fn run_download_job(
    state: Arc<AppState>,
    job_id: &str,
    download_url: &str,
    download_abs: impl AsRef<Path>,
    max_bytes: Option<u64>,
    callback_payload: Map<String, Value>,
) {
    let Some(_permit) = state.download_limiter.try_acquire() else {
        tracing::warn!(job_id, "transfer download rejected: busy");
        update_state_error_and_broadcast(&state, job_id, "busy", "storage busy").await;
        let mut updates = Map::new();
        updates.insert("status".to_string(), Value::String("error".to_string()));
        updates.insert(
            "error_reason".to_string(),
            Value::String("busy".to_string()),
        );
        update_job_meta(
            &state,
            job_id,
            updates,
            "failed to update meta for job_id=%s",
        )
        .await;
        let mut callback = callback_payload.clone();
        callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
        callback.insert("status".to_string(), Value::String("error".to_string()));
        callback.insert("reason".to_string(), Value::String("busy".to_string()));
        state.notify_manager(callback).await;
        state.job_error_cleanup(job_id, "busy").await;
        return;
    };

    _run_download_job_limited(
        state,
        job_id,
        download_url,
        download_abs.as_ref(),
        max_bytes,
        callback_payload,
    )
    .await;
}

async fn _run_download_job_limited(
    state: Arc<AppState>,
    job_id: &str,
    download_url: &str,
    download_abs: &Path,
    max_bytes: Option<u64>,
    callback_payload: Map<String, Value>,
) {
    tracing::info!(
        job_id,
        download_url = %download_url.split('?').next().unwrap_or(download_url),
        max_bytes = ?max_bytes,
        "transfer download started"
    );
    let mut updates = Map::new();
    updates.insert(
        "status".to_string(),
        Value::String("downloading".to_string()),
    );
    updates.insert("error".to_string(), Value::Null);
    state.set_state(job_id, updates).await;
    let _ = state.set_stage(job_id, "downloading").await;
    let mut downloaded: u64 = 0;
    let mut total = None;
    let mut last_push = Instant::now() - state.progress_push_interval;
    let mut meta_updates = Map::new();
    meta_updates.insert(
        "status".to_string(),
        Value::String("downloading".to_string()),
    );
    meta_updates.insert(
        "download_started_at".to_string(),
        Value::from(now_unix_seconds() as i64),
    );
    update_job_meta(
        &state,
        job_id,
        meta_updates,
        "failed to update meta (start) for job_id=%s",
    )
    .await;

    let download_timeout =
        read_timeout_seconds(state.config.transfer_download_timeout_seconds, 3600.0);
    let result = http_get_bytes(download_url, download_timeout).await;
    let (status, content_length, mut body) = match result {
        Ok(value) => value,
        Err(err) if err == "timeout" => {
            tracing::warn!(job_id, "transfer download timed out");
            update_state_error_and_broadcast(&state, job_id, "timeout", "download timed out").await;
            let mut callback = callback_payload.clone();
            callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
            callback.insert("status".to_string(), Value::String("error".to_string()));
            callback.insert("reason".to_string(), Value::String("timeout".to_string()));
            state.notify_manager(callback).await;
            state.job_error_cleanup(job_id, "timeout").await;
            return;
        }
        Err(err) => {
            tracing::warn!(job_id, error = %err, "transfer download failed");
            let mut meta_updates = Map::new();
            meta_updates.insert("status".to_string(), Value::String("error".to_string()));
            meta_updates.insert("error".to_string(), Value::String(err.to_string()));
            meta_updates.insert(
                "download_completed_at".to_string(),
                Value::from(now_unix_seconds() as i64),
            );
            update_job_meta(
                &state,
                job_id,
                meta_updates,
                "failed to update meta for job_id=%s",
            )
            .await;
            update_state_error_and_broadcast(&state, job_id, &err, "download failed").await;
            let mut callback = callback_payload.clone();
            callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
            callback.insert("status".to_string(), Value::String("error".to_string()));
            callback.insert("reason".to_string(), Value::String("exception".to_string()));
            state.notify_manager(callback).await;
            state.job_error_cleanup(job_id, "download_exception").await;
            return;
        }
    };

    if status != StatusCode::OK {
        update_state_error_and_broadcast(
            &state,
            job_id,
            &format!("status:{status}"),
            &format!("download failed with status {status}"),
        )
        .await;
        let mut callback = callback_payload.clone();
        callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
        callback.insert("status".to_string(), Value::String("error".to_string()));
        callback.insert(
            "reason".to_string(),
            Value::String(format!("status:{status}")),
        );
        state.notify_manager(callback).await;
        return;
    }

    if let Some(total_bytes) = content_length {
        total = Some(total_bytes);
        let mut updates = Map::new();
        updates.insert("total".to_string(), Value::from(total_bytes));
        state.set_state(job_id, updates).await;
        if let Some(limit) = max_bytes {
            if total_bytes > limit {
                update_state_error_and_broadcast(&state, job_id, "size_limit", "file too large")
                    .await;
                let _ = fs::remove_file(download_abs).await;
                let mut callback = callback_payload.clone();
                callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
                callback.insert("status".to_string(), Value::String("error".to_string()));
                callback.insert(
                    "reason".to_string(),
                    Value::String("size_limit".to_string()),
                );
                state.notify_manager(callback).await;
                return;
            }
        }
    }

    if let Some(parent) = download_abs.parent() {
        let _ = fs::create_dir_all(parent).await;
    }
    let mut out_file = match fs::File::create(download_abs).await {
        Ok(file) => file,
        Err(err) => {
            tracing::warn!(job_id, error = %err, "failed to create download file");
            update_state_error_and_broadcast(&state, job_id, &err.to_string(), "download failed")
                .await;
            let mut callback = callback_payload.clone();
            callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
            callback.insert("status".to_string(), Value::String("error".to_string()));
            callback.insert("reason".to_string(), Value::String("exception".to_string()));
            state.notify_manager(callback).await;
            state.job_error_cleanup(job_id, "download_exception").await;
            return;
        }
    };

    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(job_id, error = %err, "transfer download failed");
                let _ = fs::remove_file(download_abs).await;
                let mut meta_updates = Map::new();
                meta_updates.insert("status".to_string(), Value::String("error".to_string()));
                meta_updates.insert("error".to_string(), Value::String(err.to_string()));
                meta_updates.insert(
                    "download_completed_at".to_string(),
                    Value::from(now_unix_seconds() as i64),
                );
                update_job_meta(
                    &state,
                    job_id,
                    meta_updates,
                    "failed to update meta for job_id=%s",
                )
                .await;
                update_state_error_and_broadcast(
                    &state,
                    job_id,
                    &err.to_string(),
                    "download failed",
                )
                .await;
                let mut callback = callback_payload.clone();
                callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
                callback.insert("status".to_string(), Value::String("error".to_string()));
                callback.insert("reason".to_string(), Value::String("exception".to_string()));
                state.notify_manager(callback).await;
                state.job_error_cleanup(job_id, "download_exception").await;
                return;
            }
        };
        let Ok(chunk) = frame.into_data() else {
            continue;
        };
        downloaded += chunk.len() as u64;
        if let Some(limit) = max_bytes {
            if downloaded > limit {
                update_state_error_and_broadcast(&state, job_id, "size_limit", "file too large")
                    .await;
                let _ = fs::remove_file(download_abs).await;
                let mut callback = callback_payload.clone();
                callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
                callback.insert("status".to_string(), Value::String("error".to_string()));
                callback.insert(
                    "reason".to_string(),
                    Value::String("size_limit".to_string()),
                );
                state.notify_manager(callback).await;
                return;
            }
        }
        if let Err(err) = out_file.write_all(&chunk).await {
            tracing::warn!(job_id, error = %err, "transfer download write failed");
            let _ = fs::remove_file(download_abs).await;
            update_state_error_and_broadcast(&state, job_id, &err.to_string(), "download failed")
                .await;
            let mut callback = callback_payload.clone();
            callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
            callback.insert("status".to_string(), Value::String("error".to_string()));
            callback.insert("reason".to_string(), Value::String("exception".to_string()));
            state.notify_manager(callback).await;
            state.job_error_cleanup(job_id, "download_exception").await;
            return;
        }
        if last_push.elapsed() >= state.progress_push_interval {
            last_push = Instant::now();
            let mut updates = Map::new();
            updates.insert("bytes".to_string(), Value::from(downloaded));
            state.set_state(job_id, updates).await;
            let event = state_event_with_message(&state, job_id, "progress", None).await;
            state.broadcast(job_id, event).await;
        }
    }

    let mut updates = Map::new();
    updates.insert("status".to_string(), Value::String("done".to_string()));
    updates.insert("bytes".to_string(), Value::from(downloaded));
    updates.insert(
        "total".to_string(),
        total.map(Value::from).unwrap_or(Value::Null),
    );
    state.set_state(job_id, updates).await;
    let mut meta_updates = Map::new();
    meta_updates.insert(
        "status".to_string(),
        Value::String("downloaded".to_string()),
    );
    meta_updates.insert("downloaded_bytes".to_string(), Value::from(downloaded));
    meta_updates.insert(
        "total_bytes".to_string(),
        total.map(Value::from).unwrap_or(Value::Null),
    );
    meta_updates.insert(
        "download_completed_at".to_string(),
        Value::from(now_unix_seconds() as i64),
    );
    update_job_meta(
        &state,
        job_id,
        meta_updates,
        "failed to update meta for job_id=%s",
    )
    .await;
    let _ = state.set_stage(job_id, "downloaded").await;

    let pack_format = callback_payload
        .get("pack_format")
        .and_then(|value| value.as_str())
        .unwrap_or("zip");
    let pack_level = callback_payload
        .get("pack_level")
        .and_then(|value| value.as_u64())
        .unwrap_or(3) as u32;

    let (repack_ok, _packed_rel, _packed_bytes, unpacked_bytes, repack_reason) =
        run_repack_job(state.clone(), job_id, download_abs, pack_format, pack_level).await;
    if !repack_ok {
        if repack_reason.as_deref() == Some("encrypted_zip") {
            let _ = fs::remove_file(download_abs).await;
        }
        let mut callback = callback_payload.clone();
        callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
        callback.insert("status".to_string(), Value::String("error".to_string()));
        callback.insert(
            "reason".to_string(),
            Value::String(
                repack_reason
                    .clone()
                    .unwrap_or_else(|| "repack_failed".to_string()),
            ),
        );
        state.notify_manager(callback).await;
        state
            .job_error_cleanup(job_id, repack_reason.as_deref().unwrap_or("repack_failed"))
            .await;
        return;
    }

    let event = state_event_with_message(&state, job_id, "complete", None).await;
    state.broadcast(job_id, event).await;
    let mut callback = callback_payload.clone();
    callback.insert("job_id".to_string(), Value::String(job_id.to_string()));
    callback.insert("status".to_string(), Value::String("success".to_string()));
    callback.insert("bytes".to_string(), Value::from(downloaded));
    callback.insert(
        "total".to_string(),
        total.map(Value::from).unwrap_or(Value::Null),
    );
    if let Some(unpacked_bytes) = unpacked_bytes {
        callback.insert("unpacked_bytes".to_string(), Value::from(unpacked_bytes));
    }
    tracing::info!(
        job_id,
        bytes = downloaded,
        total = ?total,
        unpacked_bytes = ?unpacked_bytes,
        "transfer download completed"
    );
    state.notify_manager(callback).await;
    state.close_clients(job_id).await;
}
