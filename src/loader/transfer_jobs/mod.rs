use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::http::header::CONTENT_LENGTH;
use axum::http::{Request, Uri};
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::StatusCode;
use serde_json::{Map, Value};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::time::sleep;

use crate::shared::archive::{
    archive_entries_unpacked_bytes, probe_archive, safe_extract_archive, zip_dir_with_level,
    zip_uses_deflated_or_better,
};
use crate::shared::http_client::build_hyper_client;
use crate::shared::job_meta::update_job_meta;
use crate::shared::runtime::AppState;
use crate::shared::state::state_event_payload;

fn now_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn read_positive_int_setting(raw_value: Option<f64>, default: u64) -> Option<u64> {
    let value = raw_value.unwrap_or(default as f64);
    if value <= 0.0 {
        None
    } else {
        Some(value as u64)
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

async fn state_event_with_message(
    state: &Arc<AppState>,
    job_id: &str,
    event: &str,
    message: Option<&str>,
) -> Value {
    let extra = message.map(|message| {
        let mut map = Map::new();
        map.insert("message".to_string(), Value::String(message.to_string()));
        map
    });
    state.build_state_event(job_id, event, extra).await
}

async fn broadcast_progress(state: &Arc<AppState>, job_id: &str, stage: &str, percent: u32) {
    let percent = percent.min(100);
    let mut updates = Map::new();
    updates.insert("stage".to_string(), Value::String(stage.to_string()));
    updates.insert("percent".to_string(), Value::from(percent));
    state.set_state(job_id, updates).await;
    let snapshot = state_event_payload(
        "progress",
        &state.read_job_state(job_id).await.unwrap_or_default(),
        None,
    );
    state.broadcast(job_id, snapshot).await;
}

async fn broadcast_repack_progress(state: &Arc<AppState>, job_id: &str, percent: u32) {
    broadcast_progress(state, job_id, "repacking", percent).await;
}

async fn broadcast_extract_progress(state: &Arc<AppState>, job_id: &str, percent: u32) {
    broadcast_progress(state, job_id, "extracting", percent).await;
}

async fn update_state_error_and_broadcast(
    state: &Arc<AppState>,
    job_id: &str,
    error: &str,
    message: &str,
) {
    let mut updates = Map::new();
    updates.insert("status".to_string(), Value::String("error".to_string()));
    updates.insert("error".to_string(), Value::String(error.to_string()));
    state.set_state(job_id, updates).await;
    let event = state_event_with_message(state, job_id, "error", Some(message)).await;
    state.broadcast(job_id, event).await;
}

async fn http_get_bytes(
    url: &str,
    timeout: Option<Duration>,
) -> Result<(StatusCode, Option<u64>, Incoming), String> {
    let uri: Uri = url.parse::<Uri>().map_err(|err| err.to_string())?;
    let client = build_hyper_client();
    let request = Request::get(uri)
        .body(Full::new(Bytes::new()))
        .map_err(|err| err.to_string())?;
    let response = match timeout {
        Some(timeout) => tokio::time::timeout(timeout, client.request(request))
            .await
            .map_err(|_| "timeout".to_string())?
            .map_err(|err| err.to_string())?,
        None => client
            .request(request)
            .await
            .map_err(|err| err.to_string())?,
    };
    let total = response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    Ok((response.status(), total, response.into_body()))
}

mod cleanup;
mod download;
mod repack;

pub use cleanup::{cleanup_loop, run_cleanup};
pub use download::run_download_job;
pub use repack::run_repack_job;
