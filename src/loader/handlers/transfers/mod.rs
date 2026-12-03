use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, Form, Path as AxumPath, Query, Request};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Json, Response};
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt as _;
use opentelemetry::trace::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tracing::Instrument;

use crate::loader::transfer_jobs;
use crate::shared::auth;
use crate::shared::fs_utils::{
    is_allowed_type, is_allowed_upload_type, normalize_file_kind, safe_path, sanitize_filename,
};
use crate::shared::images;
use crate::shared::job_meta::update_job_meta;
use crate::shared::runtime::AppState;
use crate::shared::state::{
    new_job_state, next_client_id, reset_job_state, state_event_payload, WsClientHandle,
};

#[derive(Debug, Deserialize)]
pub struct TransferStartQuery {
    token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TransferStartForm {
    token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TransferRepackForm {
    job_id: String,
    #[serde(rename = "format")]
    pack_format: Option<String>,
    compression_level: Option<i64>,
    token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TransferMoveForm {
    job_id: String,
    #[serde(rename = "type")]
    storage_type: String,
    #[serde(rename = "path")]
    target_path: String,
    token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TransferWsPath {
    job_id: String,
}

#[derive(Debug, Serialize)]
struct TransferStartResponse {
    job_id: String,
    status: String,
    ws_url: String,
}

#[derive(Debug, Serialize)]
struct TransferUploadResponse {
    job_id: String,
    bytes: u64,
    total: Option<u64>,
}

#[derive(Debug, Serialize)]
struct TransferRepackResponse {
    job_id: String,
    packed_bytes: Option<u64>,
    packed_path: Option<String>,
    unpacked_bytes: Option<u64>,
}

#[derive(Debug, Serialize)]
struct TransferMoveResponse {
    job_id: String,
    final_path: String,
    final_bytes: u64,
}

mod manage;
mod start;
mod upload;
mod websocket;

pub use manage::{transfer_move, transfer_repack};
pub use start::{transfer_start_get, transfer_start_post};
pub use upload::transfer_upload;
pub use websocket::transfer_ws;

fn error_response(status: StatusCode, content: impl Into<String>) -> Response {
    (status, content.into()).into_response()
}

fn busy_response() -> Response {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("Retry-After", "30")
        .body(Body::from("Storage busy"))
        .unwrap_or_else(|err| error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))
}

fn now_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn parse_query_map(uri: &Uri) -> HashMap<String, String> {
    uri.query()
        .and_then(|query| serde_urlencoded::from_str::<HashMap<String, String>>(query).ok())
        .unwrap_or_default()
}

fn query_value(query: &HashMap<String, String>, key: &str) -> Option<String> {
    query
        .get(key)
        .cloned()
        .filter(|value| !value.trim().is_empty())
}

fn extract_bearer_token(headers: &HeaderMap, query: &HashMap<String, String>) -> Option<String> {
    if let Some(token) = query_value(query, "token") {
        return Some(token);
    }
    let auth = headers.get(AUTHORIZATION)?.to_str().ok()?;
    auth.strip_prefix("Bearer ")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn parse_non_negative_int(raw: Option<&str>) -> Option<u64> {
    raw.and_then(|value| value.parse::<i64>().ok())
        .and_then(|value| if value >= 0 { Some(value as u64) } else { None })
}

fn parse_pack_level(raw_value: Option<i64>, default: i64) -> u32 {
    let level = raw_value.unwrap_or(default).clamp(0, 9);
    level as u32
}

fn payload_string<'a>(payload: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    payload.get(key).and_then(Value::as_str)
}

fn normalize_archive_mode(raw_value: Option<&Value>) -> Option<String> {
    let mode = raw_value?.as_str()?.trim().to_lowercase();
    if matches!(mode.as_str(), "create" | "replace") {
        Some(mode)
    } else {
        None
    }
}

fn archive_condition_from_payload(payload: &Map<String, Value>) -> String {
    if let Some(mode) = normalize_archive_mode(payload.get("mode")) {
        return if mode == "replace" {
            "published".to_string()
        } else {
            "draft".to_string()
        };
    }

    if payload
        .get("update_only")
        .and_then(|value| value.as_bool())
        .unwrap_or(false)
        || payload
            .get("keep_condition")
            .and_then(|value| value.as_bool())
            .unwrap_or(false)
    {
        "published".to_string()
    } else {
        "draft".to_string()
    }
}

fn read_timeout_seconds(raw_value: Option<f64>, default: f64) -> Option<Duration> {
    let value = raw_value.unwrap_or(default);
    if value <= 0.0 {
        None
    } else {
        Some(Duration::from_secs_f64(value))
    }
}

fn manage_token_ok(state: &Arc<AppState>, token: &str) -> bool {
    auth::check_token(&state.config, "storage_manage_token", token)
}

fn build_state_event_with_message(
    event: &str,
    state: &crate::shared::state::JobState,
    message: Option<&str>,
) -> Value {
    let extra = message.map(|message| {
        let mut map = Map::new();
        map.insert("message".to_string(), Value::String(message.to_string()));
        map
    });
    state_event_payload(event, state, extra)
}
