use std::sync::{Arc, Mutex};

use opentelemetry::{global, trace::TracerProvider as _};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    logs::{LogBatch, LogExporter, SdkLogRecord, SdkLoggerProvider},
    trace::SdkTracerProvider,
};

#[derive(Debug, Clone)]
struct Capture(Arc<Mutex<Vec<SdkLogRecord>>>);
impl LogExporter for Capture {
    async fn export(&self, batch: LogBatch<'_>) -> OTelSdkResult {
        self.0
            .lock()
            .unwrap()
            .extend(batch.iter().map(|(record, _)| record.clone()));
        Ok(())
    }
}

#[tokio::test]
async fn application_log_has_current_operation_trace_context() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let logs = SdkLoggerProvider::builder()
        .with_simple_exporter(Capture(records.clone()))
        .build();
    let traces = SdkTracerProvider::builder().build();
    global::set_tracer_provider(traces.clone());
    std::env::set_var("RUST_LOG", "info");
    open_workshop_storage::shared::telemetry::init_logging(Some(&logs)).unwrap();

    let tracer = traces.tracer("test");
    use opentelemetry::trace::{Span, TraceContextExt, Tracer};
    let span = tracer.start("test parent");
    let expected = span.span_context().trace_id();
    let context = opentelemetry::Context::current_with_span(span);
    use opentelemetry::trace::FutureExt;
    open_workshop_storage::shared::telemetry::operation("test operation", vec![], async {
        tracing::info!(target: "open_workshop_storage::test", "upload log");
        Ok::<_, ()>(())
    })
    .with_context(context.clone())
    .await
    .unwrap();
    context.span().end();
    logs.force_flush().unwrap();
    let captured = records.lock().unwrap();
    let record = captured
        .iter()
        .find(|record| {
            record
                .body()
                .is_some_and(|body| format!("{body:?}").contains("upload log"))
        })
        .unwrap();
    assert_eq!(record.trace_context().unwrap().trace_id, expected);
    assert_ne!(
        record.trace_context().unwrap().span_id,
        context.span().span_context().span_id()
    );
    drop(captured);
    logs.shutdown().unwrap();
    traces.shutdown().unwrap();
}
