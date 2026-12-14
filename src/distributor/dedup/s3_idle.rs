//! Interrupt stalled HTTP responses so object_store can retry the remaining range.
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
    HttpResponseBody, HttpService, ReqwestConnector,
};
use tokio::time::Sleep;

#[derive(Debug)]
pub(super) struct IdleConnector(pub Duration);

impl HttpConnector for IdleConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = ReqwestConnector::default().connect(options)?;
        Ok(HttpClient::new(IdleService {
            client,
            timeout: self.0,
        }))
    }
}

#[derive(Debug)]
struct IdleService {
    client: HttpClient,
    timeout: Duration,
}

fn timeout_error() -> HttpError {
    HttpError::new(
        HttpErrorKind::Timeout,
        io::Error::new(io::ErrorKind::TimedOut, "S3 response stalled"),
    )
}

#[async_trait]
impl HttpService for IdleService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let response = tokio::time::timeout(self.timeout, self.client.execute(request))
            .await
            .map_err(|_| {
                super::observability::s3_idle_timeout("headers");
                tracing::warn!(
                    stage = "headers",
                    timeout_ms = self.timeout.as_millis() as u64,
                    "primary S3 response stalled"
                );
                timeout_error()
            })??;
        let (parts, body) = response.into_parts();
        Ok(HttpResponse::from_parts(
            parts,
            HttpResponseBody::new(IdleBody {
                inner: body,
                timeout: self.timeout,
                timer: None,
                failed: false,
            }),
        ))
    }
}

struct IdleBody {
    inner: HttpResponseBody,
    timeout: Duration,
    timer: Option<Pin<Box<Sleep>>>,
    failed: bool,
}

impl Body for IdleBody {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        if self.failed {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(frame) => {
                self.timer = None;
                Poll::Ready(frame)
            }
            Poll::Pending => {
                let timeout = self.timeout;
                let timer = self
                    .timer
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
                if timer.as_mut().poll(cx).is_ready() {
                    self.failed = true;
                    super::observability::s3_idle_timeout("body");
                    tracing::warn!(
                        stage = "body",
                        timeout_ms = timeout.as_millis() as u64,
                        "primary S3 response stalled"
                    );
                    Poll::Ready(Some(Err(timeout_error())))
                } else {
                    Poll::Pending
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.failed || self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/s3_idle.rs"]
mod tests;
