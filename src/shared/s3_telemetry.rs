//! Instrument the S3 operations used by storage without recording object keys.
//!
//! The wrapper delegates uninstrumented methods unchanged. GET spans cover
//! response-body consumption, including errors and cancellation, not just the
//! response headers. Background operations without a sampled parent do not
//! create misleading standalone transactions.
use std::{
    fmt,
    future::Future,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context as TaskContext, Poll},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{stream::BoxStream, Stream};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use opentelemetry::{
    global,
    trace::{FutureExt, SpanKind, Status, TraceContextExt, Tracer},
    Context, KeyValue,
};

#[derive(Clone, Debug)]
struct Destination {
    host: String,
    port: u16,
    scheme: String,
    bucket: String,
    tier: &'static str,
}

/// Wrap an already configured S3 client. The endpoint and bucket are metadata;
/// credentials, endpoint paths, object paths, and query strings are never sent.
pub fn instrument(
    store: Arc<dyn ObjectStore>,
    endpoint: &str,
    bucket: &str,
    tier: &'static str,
) -> anyhow::Result<Arc<dyn ObjectStore>> {
    let destination = destination(endpoint, bucket, tier)?;
    Ok(Arc::new(Instrumented {
        inner: store,
        destination,
    }))
}

fn destination(endpoint: &str, bucket: &str, tier: &'static str) -> anyhow::Result<Destination> {
    let uri: axum::http::Uri = endpoint
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid S3 endpoint"))?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| anyhow::anyhow!("S3 endpoint has no scheme"))?;
    let default_port = match scheme {
        "https" => 443,
        "http" => 80,
        _ => anyhow::bail!("invalid S3 endpoint scheme"),
    };
    let host = uri
        .host()
        .ok_or_else(|| anyhow::anyhow!("S3 endpoint has no host"))?;
    if bucket.is_empty() {
        anyhow::bail!("invalid S3 destination");
    }
    Ok(Destination {
        host: host.to_owned(),
        port: uri.port_u16().unwrap_or(default_port),
        scheme: scheme.to_owned(),
        bucket: bucket.to_owned(),
        tier,
    })
}

/// Observe one rust-s3 multipart call. Telemetry can never reject the call;
/// failures to derive a safe destination simply leave it uninstrumented.
#[derive(Clone, Copy)]
pub enum MultipartOperation {
    Create,
    UploadPart,
    Complete,
    Abort,
    List,
}

pub async fn multipart<T, E>(
    bucket: &s3::Bucket,
    tier: &'static str,
    operation: MultipartOperation,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let (method, name) = match operation {
        MultipartOperation::Create => ("POST", "S3.CreateMultipartUpload"),
        MultipartOperation::UploadPart => ("PUT", "S3.UploadPart"),
        MultipartOperation::Complete => ("POST", "S3.CompleteMultipartUpload"),
        MultipartOperation::Abort => ("DELETE", "S3.AbortMultipartUpload"),
        MultipartOperation::List => ("GET", "S3.ListMultipartUploads"),
    };
    let destination = destination(&bucket.url(), &bucket.name(), tier).ok();
    let mut trace = destination
        .as_ref()
        .and_then(|d| Trace::start(d, method, name));
    let context = trace
        .as_ref()
        .map(|t| t.context.clone())
        .unwrap_or_else(Context::current);
    let result = future.with_context(context).await;
    if let Some(trace) = trace.as_mut() {
        trace.finish(result.is_ok(), None);
    }
    result
}

struct Instrumented {
    inner: Arc<dyn ObjectStore>,
    destination: Destination,
}

impl fmt::Debug for Instrumented {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InstrumentedS3")
            .field("destination", &self.destination)
            .finish_non_exhaustive()
    }
}
impl fmt::Display for Instrumented {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "instrumented S3")
    }
}

struct Trace {
    context: Context,
    finished: bool,
}
impl Trace {
    fn start(
        destination: &Destination,
        method: &'static str,
        operation: &'static str,
    ) -> Option<Self> {
        let parent = Context::current();
        let parent_span = parent.span();
        let parent_id = parent_span.span_context();
        if !parent_id.is_valid() || !parent_id.is_sampled() {
            return None;
        }
        let tracer = global::tracer("open-workshop-storage.s3");
        let span = tracer
            .span_builder(operation)
            .with_kind(SpanKind::Client)
            .with_attributes(vec![
                KeyValue::new("server.address", destination.host.clone()),
                KeyValue::new("server.port", i64::from(destination.port)),
                KeyValue::new("url.scheme", destination.scheme.clone()),
                KeyValue::new("http.request.method", method),
                KeyValue::new("rpc.system", "aws-api"),
                KeyValue::new("rpc.service", "S3"),
                KeyValue::new("rpc.method", operation.trim_start_matches("S3.")),
                KeyValue::new("aws.s3.bucket", destination.bucket.clone()),
                KeyValue::new("ow.storage.s3.tier", destination.tier),
            ])
            .start_with_context(&tracer, &parent);
        Some(Self {
            context: parent.with_span(span),
            finished: false,
        })
    }

    fn finish(&mut self, success: bool, bytes: Option<u64>) {
        if self.finished {
            return;
        }
        if let Some(bytes) = bytes {
            self.context.span().set_attribute(KeyValue::new(
                "http.response.body.size",
                i64::try_from(bytes).unwrap_or(i64::MAX),
            ));
        }
        if !success {
            self.context
                .span()
                .set_status(Status::error("S3 operation failed or was cancelled"));
        }
        self.context.span().end();
        self.finished = true;
    }
}
impl Drop for Trace {
    fn drop(&mut self) {
        self.finish(false, None);
    }
}

struct TracedStream {
    inner: BoxStream<'static, object_store::Result<Bytes>>,
    trace: Option<Trace>,
    bytes: u64,
}
impl Stream for TracedStream {
    type Item = object_store::Result<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                self.bytes = self.bytes.saturating_add(bytes.len() as u64);
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => {
                let bytes = self.bytes;
                if let Some(trace) = self.trace.as_mut() {
                    trace.finish(false, Some(bytes));
                }
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                let bytes = self.bytes;
                if let Some(trace) = self.trace.as_mut() {
                    trace.finish(true, Some(bytes));
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
impl Drop for TracedStream {
    fn drop(&mut self) {
        if let Some(trace) = self.trace.as_mut() {
            trace.finish(false, Some(self.bytes));
        }
    }
}

/// A delete stream can batch many underlying requests; this span represents
/// the complete logical operation, not a count of individual HTTP requests.
struct TracedDeletes {
    inner: BoxStream<'static, object_store::Result<Path>>,
    trace: Option<Trace>,
    failed: bool,
    count: u64,
}
impl Stream for TracedDeletes {
    type Item = object_store::Result<Path>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let context = self.trace.as_ref().map(|trace| trace.context.clone());
        let _guard = context.map(Context::attach);
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(path))) => {
                self.count = self.count.saturating_add(1);
                Poll::Ready(Some(Ok(path)))
            }
            Poll::Ready(Some(Err(error))) => {
                self.failed = true;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                let count = self.count;
                let success = !self.failed;
                if let Some(trace) = self.trace.as_mut() {
                    trace.context.span().set_attribute(KeyValue::new(
                        "ow.storage.s3.deleted_objects",
                        i64::try_from(count).unwrap_or(i64::MAX),
                    ));
                    trace.finish(success, None);
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for Instrumented {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let mut trace = Trace::start(&self.destination, "PUT", "S3.PutObject");
        if let Some(trace) = trace.as_ref() {
            trace.context.span().set_attribute(KeyValue::new(
                "http.request.body.size",
                i64::try_from(payload.content_length()).unwrap_or(i64::MAX),
            ));
        }
        let context = trace
            .as_ref()
            .map(|t| t.context.clone())
            .unwrap_or_else(Context::current);
        let result = self
            .inner
            .put_opts(location, payload, opts)
            .with_context(context)
            .await;
        if let Some(trace) = trace.as_mut() {
            trace.finish(result.is_ok(), None);
        }
        result
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let head = options.head;
        let mut trace = Trace::start(
            &self.destination,
            if head { "HEAD" } else { "GET" },
            if head {
                "S3.HeadObject"
            } else {
                "S3.GetObject"
            },
        );
        let context = trace
            .as_ref()
            .map(|t| t.context.clone())
            .unwrap_or_else(Context::current);
        let result = self
            .inner
            .get_opts(location, options)
            .with_context(context)
            .await;
        match result {
            Err(error) => {
                if let Some(trace) = trace.as_mut() {
                    trace.finish(false, None);
                }
                Err(error)
            }
            Ok(mut result) => {
                if head {
                    if let Some(trace) = trace.as_mut() {
                        trace.finish(true, None);
                    }
                } else if let Some(trace) = trace {
                    // This wrapper is installed only around network S3 stores;
                    // preserve other payload variants if features are unified.
                    #[allow(unreachable_patterns)]
                    match result.payload {
                        GetResultPayload::Stream(inner) => {
                            result.payload = GetResultPayload::Stream(Box::pin(TracedStream {
                                inner,
                                trace: Some(trace),
                                bytes: 0,
                            }));
                        }
                        other => {
                            let mut trace = trace;
                            trace.finish(true, None);
                            result.payload = other;
                        }
                    }
                }
                Ok(result)
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let trace = Trace::start(&self.destination, "POST", "S3.DeleteObjects");
        if let Some(trace) = trace.as_ref() {
            trace
                .context
                .span()
                .set_attribute(KeyValue::new("ow.storage.s3.operation.scope", "batch"));
        }
        Box::pin(TracedDeletes {
            inner: self.inner.delete_stream(locations),
            trace,
            failed: false,
            count: 0,
        })
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}
