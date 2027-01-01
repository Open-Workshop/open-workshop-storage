use std::collections::HashMap;
use std::time::Duration;

use axum::http::header::{CONTENT_TYPE, COOKIE};
use axum::http::{HeaderMap, HeaderValue, Request, Response, Uri};
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::Incoming;
use hyper::StatusCode;
use opentelemetry::propagation::Injector;
use opentelemetry::trace::{FutureExt, SpanKind, Status, TraceContextExt, Tracer};
use opentelemetry::{global, Context, KeyValue};
use serde::Deserialize;

use crate::shared::http_client::build_hyper_client;

#[derive(Debug, Clone, Deserialize)]
pub struct ModDownloadAccessResult {
    pub allowed: bool,
    pub reason: String,
    pub reason_code: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct AccessServiceError {
    pub message: String,
    pub status_code: Option<u16>,
    pub response_text: Option<String>,
}

fn extract_cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let cookie_header = headers.get(COOKIE)?.to_str().ok()?;
    for pair in cookie_header.split(';') {
        let (key, value) = pair.trim().split_once('=')?;
        if key.trim() == name {
            return Some(value.trim().to_string());
        }
    }
    None
}

fn session_cookies(headers: &HeaderMap) -> Option<String> {
    let mut pairs = Vec::new();
    if let Some(access_token) = extract_cookie_value(headers, "accessToken") {
        pairs.push(format!("accessToken={access_token}"));
    }
    if let Some(refresh_token) = extract_cookie_value(headers, "refreshToken") {
        pairs.push(format!("refreshToken={refresh_token}"));
    }
    if pairs.is_empty() {
        None
    } else {
        Some(pairs.join("; "))
    }
}

fn extract_error_message(response_text: &str) -> String {
    let text = response_text.trim();
    if text.is_empty() {
        return "Access service unavailable".to_string();
    }
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(text) {
        if let Some(map) = json.as_object() {
            for key in ["detail", "message", "reason", "title"] {
                if let Some(value) = map.get(key).and_then(|value| value.as_str()) {
                    let trimmed = value.trim();
                    if !trimmed.is_empty() {
                        return trimmed.to_string();
                    }
                }
            }
        } else if let Some(value) = json.as_str() {
            if !value.trim().is_empty() {
                return value.trim().to_string();
            }
        }
    }
    text.to_string()
}

async fn read_response_text(response: Response<Incoming>) -> Result<String, AccessServiceError> {
    let status = response.status();
    let body = Limited::new(response.into_body(), 16 * 1024 * 1024);
    let bytes = body.collect().await.map_err(|err| AccessServiceError {
        message: if status == StatusCode::OK {
            "Access service unavailable".to_string()
        } else {
            err.to_string()
        },
        status_code: Some(status.as_u16()),
        response_text: None,
    })?;
    Ok(String::from_utf8_lossy(&bytes.to_bytes()).to_string())
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ResourceOwner {
    Mod,
    Modpack,
}

#[derive(Clone, Copy)]
enum AccessTarget {
    ModDownload,
    ModInfo,
    ModpackInfo,
}

impl AccessTarget {
    fn prefix(self) -> &'static str {
        match self {
            Self::ModDownload | Self::ModInfo => "mod",
            Self::ModpackInfo => "modpack",
        }
    }
    fn route(self) -> &'static str {
        match self {
            Self::ModDownload | Self::ModInfo => "/mod/{mod_id}",
            Self::ModpackInfo => "/modpack/{modpack_id}",
        }
    }
    fn right(self) -> &'static str {
        match self {
            Self::ModDownload => "download",
            Self::ModInfo | Self::ModpackInfo => "info",
        }
    }
}

pub async fn resolve_mod_download_access(
    request_headers: &HeaderMap,
    mod_id: u64,
    access_service_url: &str,
    timeout_seconds: u64,
) -> Result<ModDownloadAccessResult, AccessServiceError> {
    resolve_access(
        request_headers,
        mod_id,
        access_service_url,
        timeout_seconds,
        AccessTarget::ModDownload,
    )
    .await
}

/// The `info` right controls visibility and is distinct from archive download.
pub async fn resolve_resource_visibility(
    request_headers: &HeaderMap,
    owner_id: u64,
    owner: ResourceOwner,
    access_service_url: &str,
    timeout_seconds: u64,
) -> Result<ModDownloadAccessResult, AccessServiceError> {
    let target = match owner {
        ResourceOwner::Mod => AccessTarget::ModInfo,
        ResourceOwner::Modpack => AccessTarget::ModpackInfo,
    };
    resolve_access(
        request_headers,
        owner_id,
        access_service_url,
        timeout_seconds,
        target,
    )
    .await
}

async fn resolve_access(
    request_headers: &HeaderMap,
    owner_id: u64,
    access_service_url: &str,
    timeout_seconds: u64,
    target: AccessTarget,
) -> Result<ModDownloadAccessResult, AccessServiceError> {
    let tracer = global::tracer("open-workshop-storage.access");
    let span = tracer
        .span_builder(format!("POST {}", target.route()))
        .with_kind(SpanKind::Client)
        .with_attributes(vec![
            KeyValue::new("http.request.method", "POST"),
            KeyValue::new("http.route", target.route()),
        ])
        .start(&tracer);
    let context = Context::current_with_span(span);
    let result = resolve_access_inner(
        request_headers,
        owner_id,
        access_service_url,
        timeout_seconds,
        target,
    )
    .with_context(context.clone())
    .await;
    let span = context.span();
    match &result {
        Ok(_) => span.set_attribute(KeyValue::new("http.response.status_code", 200_i64)),
        Err(error) => {
            if let Some(code) = error.status_code {
                span.set_attribute(KeyValue::new("http.response.status_code", i64::from(code)));
            }
            span.set_status(Status::error("access request failed"));
        }
    }
    span.end();
    result
}

pub(crate) struct TraceHeaders<'a>(pub(crate) &'a mut HeaderMap);
impl Injector for TraceHeaders<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(name), Ok(value)) = (
            axum::http::header::HeaderName::try_from(key),
            HeaderValue::try_from(value),
        ) {
            self.0.insert(name, value);
        }
    }
}

/// Perform one bounded Access request, preserving cookies and trace context.
pub(crate) async fn post_access_json(
    request_headers: &HeaderMap,
    access_service_url: &str,
    timeout_seconds: u64,
    route: &str,
    body: Bytes,
) -> Result<serde_json::Value, AccessServiceError> {
    let url = format!("{}{}", access_service_url.trim_end_matches('/'), route);
    let uri: Uri = url.parse::<Uri>().map_err(|err| AccessServiceError {
        message: err.to_string(),
        status_code: Some(503),
        response_text: None,
    })?;
    let context = Context::current();
    for attribute in crate::shared::telemetry::client_http_attributes(&uri) {
        context.span().set_attribute(attribute);
    }
    let timeout = Duration::from_secs(timeout_seconds.max(1));

    let client = build_hyper_client();

    let mut request_builder = Request::post(uri)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(body))
        .map_err(|err| AccessServiceError {
            message: err.to_string(),
            status_code: Some(503),
            response_text: None,
        })?;

    if let Some(cookie_header) = session_cookies(request_headers) {
        request_builder.headers_mut().insert(
            COOKIE,
            cookie_header
                .parse::<HeaderValue>()
                .map_err(|err| AccessServiceError {
                    message: err.to_string(),
                    status_code: Some(503),
                    response_text: None,
                })?,
        );
    }

    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(
            &Context::current(),
            &mut TraceHeaders(request_builder.headers_mut()),
        )
    });

    let response = match tokio::time::timeout(timeout, client.request(request_builder)).await {
        Ok(Ok(response)) => response,
        Ok(Err(_err)) => {
            return Err(AccessServiceError {
                message: "Access service unavailable".to_string(),
                status_code: Some(503),
                response_text: None,
            });
        }
        Err(_) => {
            return Err(AccessServiceError {
                message: "Access service unavailable".to_string(),
                status_code: Some(503),
                response_text: None,
            });
        }
    };

    if response.status() != StatusCode::OK {
        let status_code = response.status().as_u16();
        let response_text = tokio::time::timeout(timeout, read_response_text(response))
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
        return Err(AccessServiceError {
            message: extract_error_message(&response_text),
            status_code: Some(status_code),
            response_text: Some(response_text),
        });
    }

    let response_text = tokio::time::timeout(timeout, read_response_text(response))
        .await
        .map_err(|_| AccessServiceError {
            message: "Access service unavailable".to_string(),
            status_code: Some(503),
            response_text: None,
        })?
        .map_err(|err| AccessServiceError {
            message: if err.message == "Access service unavailable" {
                "Access service unavailable".to_string()
            } else {
                "Access service returned invalid JSON".to_string()
            },
            status_code: Some(502),
            response_text: None,
        })?;

    serde_json::from_str(&response_text).map_err(|_| AccessServiceError {
        message: "Access service returned invalid JSON".to_string(),
        status_code: Some(502),
        response_text: None,
    })
}

/// Resolve all owners in at most one request per type; absent rights fail closed.
pub async fn resolve_resource_visibility_batch(
    headers: &HeaderMap,
    owners: &[(ResourceOwner, u64)],
    access_service_url: &str,
    timeout_seconds: u64,
) -> Result<HashMap<(ResourceOwner, u64), bool>, AccessServiceError> {
    if owners.len() > 1024 {
        return Err(AccessServiceError {
            message: "Too many owners".into(),
            status_code: Some(400),
            response_text: None,
        });
    }
    let mods: Vec<u64> = owners
        .iter()
        .filter_map(|(kind, id)| (*kind == ResourceOwner::Mod).then_some(*id))
        .collect();
    let packs: Vec<u64> = owners
        .iter()
        .filter_map(|(kind, id)| (*kind == ResourceOwner::Modpack).then_some(*id))
        .collect();
    let (mods, packs) = tokio::try_join!(
        visibility_group(
            headers,
            access_service_url,
            timeout_seconds,
            ResourceOwner::Mod,
            &mods
        ),
        visibility_group(
            headers,
            access_service_url,
            timeout_seconds,
            ResourceOwner::Modpack,
            &packs
        ),
    )?;
    Ok(mods.into_iter().chain(packs).collect())
}

async fn visibility_group(
    headers: &HeaderMap,
    url: &str,
    timeout: u64,
    owner: ResourceOwner,
    ids: &[u64],
) -> Result<HashMap<(ResourceOwner, u64), bool>, AccessServiceError> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let (route, field) = match owner {
        ResourceOwner::Mod => ("/mods", "mods_ids"),
        ResourceOwner::Modpack => ("/modpacks", "modpacks_ids"),
    };
    let body =
        serde_json::to_vec(&serde_json::json!({field: ids})).map_err(|_| AccessServiceError {
            message: "Invalid Access request".into(),
            status_code: Some(500),
            response_text: None,
        })?;
    let tracer = global::tracer("open-workshop-storage.access");
    let span = tracer
        .span_builder(format!("POST {route}"))
        .with_kind(SpanKind::Client)
        .with_attributes(vec![
            KeyValue::new("http.request.method", "POST"),
            KeyValue::new("http.route", route),
        ])
        .start(&tracer);
    let context = Context::current_with_span(span);
    let result = post_access_json(headers, url, timeout, route, Bytes::from(body))
        .with_context(context.clone())
        .await;
    if result.is_err() {
        context
            .span()
            .set_status(Status::error("access request failed"));
    }
    context.span().end();
    let payload = result?;
    let map = payload.as_object().ok_or_else(|| AccessServiceError {
        message: "Access service returned unexpected response".into(),
        status_code: Some(502),
        response_text: None,
    })?;
    Ok(ids
        .iter()
        .map(|id| {
            let allowed = map
                .get(&id.to_string())
                .and_then(|v| v.get("info"))
                .and_then(|v| v.get("value"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            ((owner, *id), allowed)
        })
        .collect())
}

async fn resolve_access_inner(
    request_headers: &HeaderMap,
    mod_id: u64,
    access_service_url: &str,
    timeout_seconds: u64,
    target: AccessTarget,
) -> Result<ModDownloadAccessResult, AccessServiceError> {
    let route = format!("/{}/{mod_id}", target.prefix());
    let payload = post_access_json(
        request_headers,
        access_service_url,
        timeout_seconds,
        &route,
        Bytes::from_static(b"{}"),
    )
    .await?;

    let download = payload
        .get(target.right())
        .and_then(|value| value.as_object())
        .ok_or_else(|| AccessServiceError {
            message: "Access service returned unexpected response".to_string(),
            status_code: Some(502),
            response_text: None,
        })?;

    let allowed = download
        .get("value")
        .and_then(|value| value.as_bool())
        .unwrap_or(false);
    let reason = download
        .get("reason")
        .and_then(|value| value.as_str())
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.to_string())
        .unwrap_or_else(|| {
            if allowed {
                if matches!(target, AccessTarget::ModDownload) {
                    "Мод доступен для скачивания.".to_string()
                } else {
                    "Доступно.".to_string()
                }
            } else {
                "Access denied".to_string()
            }
        });
    let reason_code = download
        .get("reason_code")
        .and_then(|value| value.as_str())
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.to_string())
        .unwrap_or_else(|| {
            if allowed {
                "public".to_string()
            } else {
                "forbidden".to_string()
            }
        });

    Ok(ModDownloadAccessResult {
        allowed,
        reason,
        reason_code,
    })
}
