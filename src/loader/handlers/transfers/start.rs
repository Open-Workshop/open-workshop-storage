use super::*;

async fn start_transfer(state: Arc<AppState>, token: Option<String>) -> Response {
    let Some(token) = token else {
        return error_response(StatusCode::UNAUTHORIZED, "Token not found");
    };
    let Some(payload) = auth::decode_transfer_jwt(&state.config, &token, "storage") else {
        return error_response(StatusCode::FORBIDDEN, "Access denied");
    };

    let job_id = payload
        .get("job_id")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_string();
    if !auth::is_safe_job_id(&job_id) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid job id");
    }
    let Some(download_url) = payload.get("download_url").and_then(|value| value.as_str()) else {
        return error_response(StatusCode::BAD_REQUEST, "Download URL missing");
    };
    let parsed: Uri = match download_url.parse() {
        Ok(uri) => uri,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "Invalid download URL"),
    };
    if !matches!(parsed.scheme_str(), Some("http") | Some("https")) {
        return error_response(StatusCode::BAD_REQUEST, "Invalid download URL");
    }

    let filename = payload
        .get("filename")
        .and_then(|value| value.as_str())
        .or_else(|| {
            Path::new(parsed.path())
                .file_name()
                .and_then(|value| value.to_str())
        })
        .unwrap_or("upload.bin");
    let safe_name = sanitize_filename(Some(filename), "upload.bin");
    let download_rel = PathBuf::from("temp").join(&job_id).join(&safe_name);
    let download_abs = state.temp_dir.join(&job_id).join(&safe_name);

    let pack_format = payload
        .get("pack_format")
        .and_then(|value| value.as_str())
        .unwrap_or("zip")
        .to_string();
    let pack_level = parse_pack_level(
        payload.get("pack_level").and_then(|value| value.as_i64()),
        3,
    );
    let mod_id = payload.get("mod_id").cloned();
    let max_bytes = payload
        .get("max_bytes")
        .and_then(|value| value.as_u64())
        .or(state.config.transfer_max_bytes);

    if let Some(existing) = state.read_job_state(&job_id).await {
        if existing.started {
            tracing::info!(
                job_id = %job_id,
                status = %existing.status,
                "transfer start already active"
            );
            return Json(TransferStartResponse {
                job_id,
                status: existing.status,
                ws_url: format!(
                    "/transfer/ws/{}",
                    payload
                        .get("job_id")
                        .and_then(|value| value.as_str())
                        .unwrap_or("")
                ),
            })
            .into_response();
        }
    }

    let mut job_state = new_job_state();
    reset_job_state(&mut job_state, true, "pending", "pending", None);
    state.save_job_state(&job_id, Some(job_state)).await;
    let mut meta = Map::new();
    meta.insert("job_id".to_string(), Value::String(job_id.clone()));
    meta.insert("mod_id".to_string(), mod_id.clone().unwrap_or(Value::Null));
    meta.insert(
        "download_url".to_string(),
        Value::String(download_url.to_string()),
    );
    meta.insert("filename".to_string(), Value::String(safe_name.clone()));
    meta.insert(
        "download_path".to_string(),
        Value::String(download_rel.to_string_lossy().to_string()),
    );
    meta.insert(
        "pack_format".to_string(),
        Value::String(pack_format.clone()),
    );
    meta.insert("pack_level".to_string(), Value::from(pack_level));
    meta.insert("status".to_string(), Value::String("pending".to_string()));
    meta.insert(
        "created_at".to_string(),
        Value::from(now_unix_seconds() as i64),
    );
    state.write_meta(&job_id, Value::Object(meta)).await;

    let mut callback_payload = Map::new();
    callback_payload.insert("mod_id".to_string(), mod_id.clone().unwrap_or(Value::Null));
    callback_payload.insert(
        "pack_format".to_string(),
        Value::String(pack_format.clone()),
    );
    callback_payload.insert("pack_level".to_string(), Value::from(pack_level));
    if let Some(mode) = normalize_archive_mode(payload.get("mode")) {
        callback_payload.insert("mode".to_string(), Value::String(mode));
    }
    callback_payload.insert(
        "condition".to_string(),
        Value::String(archive_condition_from_payload(&payload)),
    );
    callback_payload.insert(
        "update_only".to_string(),
        Value::Bool(
            payload
                .get("update_only")
                .and_then(|value| value.as_bool())
                .unwrap_or(false)
                || payload
                    .get("keep_condition")
                    .and_then(|value| value.as_bool())
                    .unwrap_or(false),
        ),
    );

    tracing::info!(
        job_id = %job_id,
        mod_id = ?mod_id.as_ref().and_then(|value| value.as_u64()),
        pack_format = %pack_format,
        pack_level = pack_level,
        mode = payload_string(&callback_payload, "mode").unwrap_or("-"),
        condition = payload_string(&callback_payload, "condition").unwrap_or("-"),
        max_bytes = ?max_bytes,
        download_path = %download_rel.to_string_lossy(),
        "transfer start accepted"
    );

    let state_clone = state.clone();
    let download_url = download_url.to_string();
    let job_id_for_task = job_id.clone();
    let parent_context = opentelemetry::Context::current();
    tokio::spawn(
        async move {
            transfer_jobs::run_download_job(
                state_clone,
                &job_id_for_task,
                &download_url,
                download_abs,
                max_bytes,
                callback_payload,
            )
            .await;
        }
        .with_context(parent_context)
        .in_current_span(),
    );

    Json(TransferStartResponse {
        job_id: job_id.clone(),
        status: "started".to_string(),
        ws_url: format!("/transfer/ws/{job_id}"),
    })
    .into_response()
}

pub async fn transfer_start_get(
    Extension(state): Extension<Arc<AppState>>,
    Query(query): Query<TransferStartQuery>,
) -> impl IntoResponse {
    start_transfer(state, query.token).await
}

pub async fn transfer_start_post(
    Extension(state): Extension<Arc<AppState>>,
    Form(form): Form<TransferStartForm>,
) -> impl IntoResponse {
    start_transfer(state, form.token).await
}
