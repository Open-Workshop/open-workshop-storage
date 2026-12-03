use super::*;

impl AppState {
    pub fn transfer_callback_url(&self) -> String {
        self.config
            .manager_transfer_callback_url
            .clone()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| {
                format!(
                    "{}/internal/storage/transfer-completions",
                    self.manager_url.trim_end_matches('/')
                )
            })
    }

    pub fn transfer_jwt_ttl_seconds(&self) -> u64 {
        self.config.transfer_callback_ttl_seconds
    }

    pub async fn notify_manager(&self, payload: Map<String, Value>) {
        let job_id = payload
            .get("job_id")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        let status = payload
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        let reason = payload
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        let transfer_kind = payload
            .get("transfer_kind")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        let callback_action = payload
            .get("callback_action")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        let mode = payload
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        let condition = payload
            .get("condition")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_string();
        tracing::info!(
            job_id = %job_id,
            status = %status,
            reason = %reason,
            transfer_kind = %transfer_kind,
            callback_action = %callback_action,
            mode = %mode,
            condition = %condition,
            "sending transfer callback"
        );
        let Some(token) = auth::encode_transfer_jwt(
            &self.config,
            &payload,
            "manager",
            self.transfer_jwt_ttl_seconds(),
        ) else {
            return;
        };
        let url = self.transfer_callback_url();
        let body = match serde_json::to_vec(&Value::Object(payload)) {
            Ok(bytes) => bytes,
            Err(_) => return,
        };
        let uri: Uri = match url.parse() {
            Ok(uri) => uri,
            Err(_) => return,
        };
        let client = build_hyper_client();
        let mut request = match Request::post(uri.clone())
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
        {
            Ok(request) => request,
            Err(_) => return,
        };
        let timeout = Duration::from_secs(
            self.config
                .transfer_callback_timeout_seconds
                .unwrap_or(30.0) as u64,
        );
        let tracer = global::tracer("open-workshop-storage.manager");
        let mut attributes = crate::shared::telemetry::client_http_attributes(&uri);
        attributes.push(KeyValue::new("http.request.method", "POST"));
        let span = tracer
            .span_builder("POST /internal/storage/transfer-completions")
            .with_kind(SpanKind::Client)
            .with_attributes(attributes)
            .start(&tracer);
        let context = Context::current_with_span(span);
        global::get_text_map_propagator(|propagator| {
            propagator.inject_context(
                &context,
                &mut crate::shared::access_client::TraceHeaders(request.headers_mut()),
            )
        });
        let result = tokio::time::timeout(timeout, client.request(request))
            .with_context(context.clone())
            .await;
        match &result {
            Ok(Ok(response)) => {
                context.span().set_attribute(KeyValue::new(
                    "http.response.status_code",
                    i64::from(response.status().as_u16()),
                ));
                if response.status().is_client_error() || response.status().is_server_error() {
                    context
                        .span()
                        .set_status(Status::error("manager callback failed"));
                }
            }
            _ => context
                .span()
                .set_status(Status::error("manager callback failed")),
        }
        context.span().end();
        match result {
            Ok(Ok(response)) => {
                tracing::info!(
                    job_id = %job_id,
                    status_code = %response.status(),
                    "transfer callback delivered"
                );
            }
            Ok(Err(err)) => {
                tracing::warn!(
                    job_id = %job_id,
                    error = %err,
                    "transfer callback request failed"
                );
            }
            Err(_) => {
                tracing::warn!(
                    job_id = %job_id,
                    timeout_seconds = timeout.as_secs_f64(),
                    "transfer callback timed out"
                );
            }
        }
    }
}
