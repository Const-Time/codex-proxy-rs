//! Optional raw HTTP capture for model routes. Never wrap the management plane.
use axum::{
    body::{Body, Bytes},
    extract::Request,
    middleware::Next,
    response::Response,
};
use gateway_core::diagnostics::TraceContext;
use http_body::{Body as _, Frame, SizeHint};
use serde_json::json;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tower_http::request_id::RequestId;

pub(crate) async fn record_ingress(mut request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if !(path.starts_with("/v1/") || path.starts_with("/v1beta/"))
        || !tracing::enabled!(target:"request_dump::ingress",tracing::Level::INFO)
    {
        return next.run(request).await;
    }
    let correlation_id = request
        .extensions()
        .get::<RequestId>()
        .and_then(|id| id.header_value().to_str().ok())
        .map(str::to_owned);
    let method = request.method().clone();
    let trace = TraceContext::new(correlation_id.as_deref().unwrap_or("ingress"));
    trace.dump(
        "ingress.request",
        &serde_json::to_vec(&json!({
            "method":method.as_str(), "uri":request.uri().to_string(),
        }))
        .unwrap_or_default(),
    );
    trace.headers(
        "ingress.request.headers",
        json!({}),
        request
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    let body = std::mem::replace(request.body_mut(), Body::empty());
    *request.body_mut() = Body::new(DumpBody::new(body, trace.clone(), "ingress.request.body"));

    let mut response = next.run(request).await;
    let status = response.status();
    trace.dump(
        "ingress.response",
        &serde_json::to_vec(&json!({"status":status.as_u16()})).unwrap_or_default(),
    );
    trace.headers(
        "ingress.response.headers",
        json!({"status":status.as_u16()}),
        response
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    let body = std::mem::replace(response.body_mut(), Body::empty());
    *response.body_mut() = Body::new(DumpBody::new(body, trace, "ingress.response.body"));
    response
}

struct DumpBody {
    inner: Body,
    trace: TraceContext,
    stage: &'static str,
    complete: bool,
}

impl DumpBody {
    fn new(inner: Body, trace: TraceContext, stage: &'static str) -> Self {
        let complete = inner.is_end_stream();
        Self {
            inner,
            trace,
            stage,
            complete,
        }
    }
}

impl http_body::Body for DumpBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let result = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &result
            && let Some(bytes) = frame.data_ref()
        {
            self.trace.dump(self.stage, bytes);
        }
        if matches!(result, Poll::Ready(Some(Err(_)))) {
            self.complete = false;
        } else if matches!(result, Poll::Ready(None)) || self.inner.is_end_stream() {
            self.complete = true;
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for DumpBody {
    fn drop(&mut self) {
        // 不为诊断主动读取剩余正文；取消或未消费的请求必须明确标出转储不完整
        self.trace.dump(
            "ingress.body.finished",
            &serde_json::to_vec(&json!({
                "stage":self.stage, "complete":self.complete,
            }))
            .unwrap_or_default(),
        );
    }
}
