//! Timing of producing a bounded archive window for the HTTP body.
use std::{
    io,
    pin::Pin,
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures_util::Stream;
use opentelemetry::{
    global,
    trace::{SpanKind, TraceContextExt, Tracer},
    Context, KeyValue,
};

pub(super) struct Delivery<S> {
    source: Pin<Box<S>>,
    trace: Option<Context>,
    pending_since: Option<Instant>,
    last_ready: Option<Instant>,
    pending_total: Duration,
    pending_max: Duration,
    unpolled_total: Duration,
    unpolled_max: Duration,
    bytes: u64,
    expected: u64,
}

impl<S> Delivery<S> {
    pub(super) fn new(source: S, expected: u64) -> Self {
        let parent = Context::current();
        let sampled = {
            let span = parent.span();
            let id = span.span_context();
            id.is_valid() && id.is_sampled()
        };
        let trace = sampled.then(|| {
            let span = global::tracer("open-workshop-storage.distributor")
                .span_builder("Storage: deliver archive window")
                .with_kind(SpanKind::Internal)
                .start_with_context(
                    &global::tracer("open-workshop-storage.distributor"),
                    &parent,
                );
            parent.with_span(span)
        });
        Self {
            source: Box::pin(source),
            trace,
            pending_since: None,
            last_ready: None,
            pending_total: Duration::ZERO,
            pending_max: Duration::ZERO,
            unpolled_total: Duration::ZERO,
            unpolled_max: Duration::ZERO,
            bytes: 0,
            expected,
        }
    }
    fn finish(&mut self, outcome: &'static str) {
        let Some(trace) = self.trace.take() else {
            return;
        };
        if let Some(since) = self.pending_since.take() {
            let elapsed = since.elapsed();
            self.pending_total += elapsed;
            self.pending_max = self.pending_max.max(elapsed);
        }
        let span = trace.span();
        let ms = |d: Duration| d.as_secs_f64() * 1000.0;
        span.set_attribute(KeyValue::new(
            "ow.storage.delivery.pending_ms",
            ms(self.pending_total),
        ));
        span.set_attribute(KeyValue::new(
            "ow.storage.delivery.max_pending_ms",
            ms(self.pending_max),
        ));
        span.set_attribute(KeyValue::new(
            "ow.storage.delivery.unpolled_ms",
            ms(self.unpolled_total),
        ));
        span.set_attribute(KeyValue::new(
            "ow.storage.delivery.max_unpolled_ms",
            ms(self.unpolled_max),
        ));
        span.set_attribute(KeyValue::new(
            "ow.storage.delivery.bytes",
            i64::try_from(self.bytes).unwrap_or(i64::MAX),
        ));
        span.set_attribute(KeyValue::new("ow.storage.delivery.outcome", outcome));
        span.end();
    }
}

impl<S: Stream<Item = Result<Bytes, io::Error>>> Stream for Delivery<S> {
    type Item = Result<Bytes, io::Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if self.trace.is_none() {
            return self.source.as_mut().poll_next(cx);
        }
        let now = Instant::now();
        if let Some(last) = self.last_ready.take() {
            let elapsed = now.duration_since(last);
            self.unpolled_total += elapsed;
            self.unpolled_max = self.unpolled_max.max(elapsed);
        }
        match self.source.as_mut().poll_next(cx) {
            Poll::Pending => {
                self.pending_since.get_or_insert(now);
                Poll::Pending
            }
            Poll::Ready(value) => {
                if let Some(since) = self.pending_since.take() {
                    let elapsed = now.duration_since(since);
                    self.pending_total += elapsed;
                    self.pending_max = self.pending_max.max(elapsed);
                }
                match value {
                    Some(Ok(bytes)) => {
                        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
                        self.last_ready = Some(now);
                        Poll::Ready(Some(Ok(bytes)))
                    }
                    Some(Err(error)) => {
                        self.finish("error");
                        Poll::Ready(Some(Err(error)))
                    }
                    None => {
                        self.finish("complete");
                        Poll::Ready(None)
                    }
                }
            }
        }
    }
}
impl<S> Drop for Delivery<S> {
    fn drop(&mut self) {
        let outcome = if self.bytes == self.expected {
            "complete"
        } else {
            "cancelled"
        };
        self.finish(outcome);
    }
}
