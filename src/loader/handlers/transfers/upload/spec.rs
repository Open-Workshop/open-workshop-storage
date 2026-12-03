use super::*;

#[expect(
    clippy::result_large_err,
    reason = "Preserve the existing Axum response without an allocation on error paths"
)]
pub(super) async fn build_upload_spec(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    payload: &Map<String, Value>,
) -> Result<UploadSpec, Response> {
    let job_id = payload
        .get("job_id")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_string();
    if !auth::is_safe_job_id(&job_id) {
        return Err(error_response(StatusCode::BAD_REQUEST, "Invalid job id"));
    }

    let transfer_kind = payload
        .get("transfer_kind")
        .and_then(|value| value.as_str())
        .unwrap_or("archive")
        .trim()
        .to_lowercase();
    if !matches!(transfer_kind.as_str(), "archive" | "img") {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "Unsupported transfer kind",
        ));
    }

    let callback_context = match payload.get("callback_context") {
        Some(Value::Object(map)) => Value::Object(map.clone()),
        _ => Value::Object(Map::new()),
    };
    let mut callback_payload = Map::new();
    callback_payload.insert(
        "transfer_kind".to_string(),
        Value::String(transfer_kind.clone()),
    );
    callback_payload.insert(
        "callback_action".to_string(),
        payload
            .get("callback_action")
            .cloned()
            .unwrap_or(Value::Null),
    );
    callback_payload.insert("callback_context".to_string(), callback_context);
    callback_payload.insert(
        "target_path".to_string(),
        payload.get("target_path").cloned().unwrap_or(Value::Null),
    );

    let mut mod_id = None;
    let mut pack_format = "zip".to_string();
    let mut pack_level = 3u32;
    let mut storage_type = String::new();
    let mut file_kind = String::new();

    if transfer_kind == "archive" {
        if let Some(mode) = normalize_archive_mode(payload.get("mode")) {
            callback_payload.insert("mode".to_string(), Value::String(mode));
        }
        callback_payload.insert(
            "condition".to_string(),
            Value::String(archive_condition_from_payload(payload)),
        );
        pack_format = payload
            .get("pack_format")
            .and_then(|value| value.as_str())
            .unwrap_or("zip")
            .to_string();
        if pack_format != "zip" {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "Unsupported format",
            ));
        }
        pack_level = parse_pack_level(
            payload.get("pack_level").and_then(|value| value.as_i64()),
            3,
        );
        mod_id = payload.get("mod_id").cloned();
        callback_payload.insert("mod_id".to_string(), mod_id.clone().unwrap_or(Value::Null));
        callback_payload.insert(
            "pack_format".to_string(),
            Value::String(pack_format.clone()),
        );
        callback_payload.insert("pack_level".to_string(), Value::from(pack_level));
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
    } else {
        storage_type = payload
            .get("storage_type")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .trim()
            .to_lowercase();
        if !is_allowed_upload_type(&storage_type) {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "Invalid storage type",
            ));
        }
        file_kind = normalize_file_kind(
            payload
                .get("file_kind")
                .and_then(|value| value.as_str())
                .unwrap_or(""),
            "",
        );
        if file_kind != "img" {
            return Err(error_response(StatusCode::BAD_REQUEST, "Invalid file kind"));
        }
        callback_payload.insert(
            "storage_type".to_string(),
            Value::String(storage_type.clone()),
        );
        callback_payload.insert("file_kind".to_string(), Value::String(file_kind.clone()));
    }

    tracing::debug!(
        job_id = %job_id,
        transfer_kind = %transfer_kind,
        callback_action = payload_string(&callback_payload, "callback_action").unwrap_or("-"),
        mode = payload_string(&callback_payload, "mode").unwrap_or("-"),
        condition = payload_string(&callback_payload, "condition").unwrap_or("-"),
        target_path = payload_string(&callback_payload, "target_path").unwrap_or("-"),
        pack_format = %pack_format,
        pack_level,
        storage_type = %storage_type,
        file_kind = %file_kind,
        "parsed transfer upload JWT"
    );

    let default_name = if transfer_kind == "archive" {
        "upload.zip"
    } else {
        "upload.img"
    };
    let safe_name = sanitize_filename(
        query_value(query, "filename")
            .or_else(|| {
                headers
                    .get("X-File-Name")
                    .and_then(|value| value.to_str().ok())
                    .map(|value| value.to_string())
            })
            .as_deref(),
        default_name,
    );
    let upload_rel = format!("temp/{job_id}/{safe_name}");
    let upload_abs = state
        .job_dir(&job_id)
        .unwrap_or_else(|_| state.temp_dir.join(&job_id))
        .join(&safe_name);

    let max_bytes = payload
        .get("max_bytes")
        .and_then(|value| value.as_u64())
        .or(state.config.transfer_max_bytes);

    Ok(UploadSpec {
        job_id,
        transfer_kind,
        mod_id,
        storage_type,
        file_kind,
        pack_format,
        pack_level,
        callback_payload,
        max_bytes,
        safe_name,
        upload_rel,
        upload_abs,
    })
}
