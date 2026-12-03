use super::*;

pub async fn run_repack_job(
    state: Arc<AppState>,
    job_id: &str,
    download_abs: impl AsRef<Path>,
    pack_format: &str,
    pack_level: u32,
) -> (
    bool,
    Option<String>,
    Option<u64>,
    Option<u64>,
    Option<String>,
) {
    tracing::info!(job_id, pack_format, pack_level, "transfer repack requested");
    let Some(_permit) = state.repack_limiter.try_acquire() else {
        tracing::warn!(
            job_id,
            pack_format,
            pack_level,
            "transfer repack rejected: busy"
        );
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
        return (false, None, None, None, Some("busy".to_string()));
    };

    _run_repack_job_limited(
        state,
        job_id,
        download_abs.as_ref(),
        pack_format,
        pack_level,
    )
    .await
}

async fn _run_repack_job_limited(
    state: Arc<AppState>,
    job_id: &str,
    download_abs: &Path,
    pack_format: &str,
    pack_level: u32,
) -> (
    bool,
    Option<String>,
    Option<u64>,
    Option<u64>,
    Option<String>,
) {
    tracing::info!(job_id, pack_format, pack_level, "transfer repack started");
    if pack_format != "zip" {
        tracing::warn!(
            job_id,
            pack_format,
            "transfer repack rejected: unsupported format"
        );
        update_state_error_and_broadcast(
            &state,
            job_id,
            "unsupported_format",
            "unsupported format",
        )
        .await;
        return (
            false,
            None,
            None,
            None,
            Some("unsupported_format".to_string()),
        );
    }

    let packed_rel = PathBuf::from("temp").join(job_id).join("packed.zip");
    let packed_abs = state.temp_dir.join(job_id).join("packed.zip");

    let probe_timeout = read_timeout_seconds(
        state.config.seven_zip_timeout_seconds,
        crate::shared::archive::DEFAULT_SEVEN_ZIP_TIMEOUT_SECONDS as f64,
    );
    let probe = probe_archive(download_abs, probe_timeout).await;
    let (archive_type, is_encrypted, archive_entries) = match probe {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(job_id, error = %err, "transfer archive probe failed");
            let mut updates = Map::new();
            updates.insert("status".to_string(), Value::String("error".to_string()));
            updates.insert("error".to_string(), Value::String(err.to_string()));
            state.set_state(job_id, updates).await;
            let event =
                state_event_with_message(&state, job_id, "error", Some("archive probe failed"))
                    .await;
            state.broadcast(job_id, event).await;
            return (false, None, None, None, Some("repack_failed".to_string()));
        }
    };
    let unpacked_bytes = archive_entries_unpacked_bytes(archive_entries.as_deref());

    let max_unpacked_bytes = read_positive_int_setting(
        state
            .config
            .transfer_max_unpacked_bytes
            .map(|value| value as f64),
        0,
    );
    if is_encrypted {
        tracing::warn!(job_id, "transfer repack denied: encrypted zip");
        update_state_error_and_broadcast(&state, job_id, "encrypted_zip", "zip encrypted").await;
        let mut updates = Map::new();
        updates.insert("status".to_string(), Value::String("error".to_string()));
        updates.insert(
            "error_reason".to_string(),
            Value::String("encrypted_zip".to_string()),
        );
        update_job_meta(
            &state,
            job_id,
            updates,
            "failed to update meta for job_id=%s",
        )
        .await;
        tracing::warn!(job_id, "transfer repack denied (encrypted zip)");
        return (
            false,
            None,
            None,
            unpacked_bytes,
            Some("encrypted_zip".to_string()),
        );
    }

    if let (Some(limit), Some(unpacked_bytes)) = (max_unpacked_bytes, unpacked_bytes) {
        if unpacked_bytes > limit {
            tracing::warn!(
                job_id,
                unpacked_bytes,
                limit,
                "transfer repack denied: unpacked size limit"
            );
            update_state_error_and_broadcast(
                &state,
                job_id,
                "unpacked_size_limit",
                "archive too large",
            )
            .await;
            let mut updates = Map::new();
            updates.insert("status".to_string(), Value::String("error".to_string()));
            updates.insert(
                "error_reason".to_string(),
                Value::String("unpacked_size_limit".to_string()),
            );
            updates.insert("unpacked_bytes".to_string(), Value::from(unpacked_bytes));
            update_job_meta(
                &state,
                job_id,
                updates,
                "failed to update meta for job_id=%s",
            )
            .await;
            tracing::warn!(
                job_id,
                unpacked_bytes,
                limit,
                "transfer repack denied (unpacked size limit)"
            );
            return (
                false,
                None,
                None,
                Some(unpacked_bytes),
                Some("unpacked_size_limit".to_string()),
            );
        }
    }

    if archive_type.as_deref() == Some("zip")
        && zip_uses_deflated_or_better(archive_entries.as_deref())
    {
        match fs::metadata(download_abs).await {
            Ok(metadata) => {
                let packed_bytes = metadata.len();
                let packed_rel = download_abs
                    .strip_prefix(&state.main_dir)
                    .map(|path| path.to_path_buf())
                    .unwrap_or_else(|_| download_abs.to_path_buf());
                let mut updates = Map::new();
                updates.insert(
                    "packed_path".to_string(),
                    Value::String(packed_rel.to_string_lossy().to_string()),
                );
                updates.insert("packed_bytes".to_string(), Value::from(packed_bytes));
                updates.insert(
                    "pack_format".to_string(),
                    Value::String(pack_format.to_string()),
                );
                updates.insert("pack_level".to_string(), Value::from(pack_level));
                updates.insert("status".to_string(), Value::String("packed".to_string()));
                update_job_meta(
                    &state,
                    job_id,
                    updates,
                    "failed to update meta for job_id=%s",
                )
                .await;
                let _ = state.set_stage(job_id, "packed").await;
                tracing::info!(
                    job_id,
                    packed_bytes,
                    unpacked_bytes = ?unpacked_bytes,
                    "transfer repack skipped: zip already acceptable"
                );
                return (
                    true,
                    Some(packed_rel.to_string_lossy().to_string()),
                    Some(packed_bytes),
                    unpacked_bytes,
                    None,
                );
            }
            Err(err) => {
                tracing::warn!(job_id, error = %err, "failed to stat packed file");
            }
        }
    }

    if fs::metadata(&packed_abs).await.is_ok() {
        let packed_bytes = fs::metadata(&packed_abs).await.map(|meta| meta.len()).ok();
        if let Some(packed_bytes) = packed_bytes {
            let mut updates = Map::new();
            updates.insert(
                "packed_path".to_string(),
                Value::String(packed_rel.to_string_lossy().to_string()),
            );
            updates.insert("packed_bytes".to_string(), Value::from(packed_bytes));
            updates.insert(
                "pack_format".to_string(),
                Value::String(pack_format.to_string()),
            );
            updates.insert("pack_level".to_string(), Value::from(pack_level));
            updates.insert("status".to_string(), Value::String("packed".to_string()));
            update_job_meta(
                &state,
                job_id,
                updates,
                "failed to update meta for job_id=%s",
            )
            .await;
            let _ = state.set_stage(job_id, "packed").await;
            return (
                true,
                Some(packed_rel.to_string_lossy().to_string()),
                Some(packed_bytes),
                unpacked_bytes,
                None,
            );
        }
    }

    let _repack_rel = PathBuf::from("temp").join(job_id).join("repack");
    let repack_abs = state.temp_dir.join(job_id).join("repack");
    if repack_abs.exists() {
        let _ = tokio::fs::remove_dir_all(&repack_abs).await;
    }
    if let Err(err) = fs::create_dir_all(&repack_abs).await {
        tracing::warn!(job_id, error = %err, "failed to create repack dir");
        return (
            false,
            None,
            None,
            unpacked_bytes,
            Some("repack_failed".to_string()),
        );
    }

    let start_ts = Instant::now();
    let _extract_progress = (Instant::now(), -1i32);
    let _repack_progress = (Instant::now(), -1i32);

    let _ = state.set_stage(job_id, "extracting").await;
    broadcast_extract_progress(&state, job_id, 0).await;

    if archive_type.is_some() {
        let state_for_progress = state.clone();
        let job_id_for_progress = job_id.to_string();
        let on_extract_progress = move |percent: u32| {
            let state = state_for_progress.clone();
            let job_id = job_id_for_progress.clone();
            tokio::spawn(async move {
                broadcast_extract_progress(&state, &job_id, percent).await;
            });
        };
        let result = safe_extract_archive(
            download_abs,
            &repack_abs,
            archive_entries.as_deref(),
            Some(&on_extract_progress),
            probe_timeout,
            probe_timeout,
        )
        .await;
        if let Err(err) = result {
            tracing::warn!(job_id, error = %err, "transfer repack failed");
            update_state_error_and_broadcast(&state, job_id, "repack_failed", "repack failed")
                .await;
            return (
                false,
                None,
                None,
                unpacked_bytes,
                Some("repack_failed".to_string()),
            );
        }
    } else {
        let dest_name = download_abs
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("input.bin");
        let dest_path = repack_abs.join(dest_name);
        if let Err(err) = fs::rename(download_abs, &dest_path).await {
            tracing::warn!(job_id, error = %err, "transfer repack move failed");
            update_state_error_and_broadcast(&state, job_id, "repack_failed", "repack failed")
                .await;
            return (
                false,
                None,
                None,
                unpacked_bytes,
                Some("repack_failed".to_string()),
            );
        }
        let mut updates = Map::new();
        updates.insert(
            "download_path".to_string(),
            Value::String(
                PathBuf::from("temp")
                    .join(job_id)
                    .join(dest_name)
                    .to_string_lossy()
                    .to_string(),
            ),
        );
        update_job_meta(
            &state,
            job_id,
            updates,
            "failed to update meta download_path for job_id=%s",
        )
        .await;
    }

    let _ = state.set_stage(job_id, "repacking").await;
    broadcast_repack_progress(&state, job_id, 0).await;

    let state_for_progress = state.clone();
    let job_id_for_progress = job_id.to_string();
    let on_repack_progress = move |percent: u32| {
        let state = state_for_progress.clone();
        let job_id = job_id_for_progress.clone();
        tokio::spawn(async move {
            broadcast_repack_progress(&state, &job_id, percent).await;
        });
    };

    if let Err(err) = zip_dir_with_level(
        &repack_abs,
        &packed_abs,
        pack_level,
        Some(&on_repack_progress),
        probe_timeout,
        probe_timeout,
    )
    .await
    {
        tracing::warn!(job_id, error = %err, "transfer repack failed");
        update_state_error_and_broadcast(&state, job_id, "repack_failed", "repack failed").await;
        return (
            false,
            None,
            None,
            unpacked_bytes,
            Some("repack_failed".to_string()),
        );
    }

    let _ = broadcast_repack_progress(&state, job_id, 100).await;
    let packed_bytes = fs::metadata(&packed_abs).await.map(|meta| meta.len()).ok();
    let Some(packed_bytes) = packed_bytes else {
        update_state_error_and_broadcast(&state, job_id, "repack_failed", "repack failed").await;
        return (
            false,
            None,
            None,
            unpacked_bytes,
            Some("repack_failed".to_string()),
        );
    };

    let mut updates = Map::new();
    updates.insert(
        "packed_path".to_string(),
        Value::String(packed_rel.to_string_lossy().to_string()),
    );
    updates.insert("packed_bytes".to_string(), Value::from(packed_bytes));
    updates.insert(
        "pack_format".to_string(),
        Value::String(pack_format.to_string()),
    );
    updates.insert("pack_level".to_string(), Value::from(pack_level));
    updates.insert("status".to_string(), Value::String("packed".to_string()));
    update_job_meta(
        &state,
        job_id,
        updates,
        "failed to update meta for job_id=%s",
    )
    .await;
    let _ = state.set_stage(job_id, "packed").await;
    tracing::info!(
        job_id,
        packed_bytes,
        unpacked_bytes = ?unpacked_bytes,
        duration = start_ts.elapsed().as_secs_f64(),
        "transfer repack completed"
    );

    (
        true,
        Some(packed_rel.to_string_lossy().to_string()),
        Some(packed_bytes),
        unpacked_bytes,
        None,
    )
}
