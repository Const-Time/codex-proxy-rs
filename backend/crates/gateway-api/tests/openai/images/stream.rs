//! 图像生成的首帧提交、原生 SSE 交付和单文档兼容测试

use super::*;
use futures::StreamExt;

const REQUEST: &str =
    r#"{ "model":"gpt-image-2","prompt":"a tree","stream":true,"partial_images":1 }"#;
const PREVIEW: &[u8] =
    b"event: image_generation.partial_image\r\ndata: {\"b64_json\":\"AAEC\"}\r\n\r\n";
const COMPLETED: &[u8] = b"data: {\"type\":\"image_generation.completed\",\"b64_json\":\"AQI=\",\"usage\":{\"total_tokens\":7}}\n\n";

async fn generate(
    execution: Arc<ImageExecution>,
    request: &'static str,
) -> axum::response::Response {
    api_router(execution)
        .await
        .oneshot(
            Request::post("/v1/images/generations")
                .header(AUTHORIZATION, "Bearer sk_images_test")
                .header("content-type", "application/json")
                .body(Body::from(request))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn image_stream_delivers_previews_and_completion_without_extra_bytes() {
    let mut execution = ImageExecution::new();
    let fixture = Arc::get_mut(&mut execution).unwrap();
    fixture.stream_frames = [Bytes::from_static(PREVIEW), Bytes::from_static(COMPLETED)].into();
    let response = generate(execution.clone(), REQUEST).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    assert_eq!(response.headers()["x-image-rate-limit"], "42");
    assert_eq!(response.headers()["x-accel-buffering"], "no");
    assert_eq!(
        response.headers()["x-gateway-request-id"],
        "req_images_test"
    );
    let mut frames = response.into_body().into_data_stream();
    assert_eq!(frames.next().await.unwrap().unwrap().as_ref(), PREVIEW);
    assert_eq!(frames.next().await.unwrap().unwrap().as_ref(), COMPLETED);
    while let Some(chunk) = frames.next().await {
        assert!(chunk.unwrap().is_empty());
    }
    let captured = execution.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].transport, ClientTransport::HttpSse);
    assert_eq!(captured[0].body, REQUEST);
    assert_eq!(execution.committed_statuses(), vec![201]);
}

#[tokio::test]
async fn image_stream_request_preserves_json_and_precommit_errors() {
    for request in [REQUEST, r#"{"stream":false}"#] {
        let execution = ImageExecution::new();
        let response = generate(execution.clone(), request).await;
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            IMAGE_RESPONSE
        );
        assert_eq!(execution.committed_statuses(), vec![201]);
    }
    let execution = ImageExecution::failing();
    let response = generate(execution.clone(), REQUEST).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        response.headers()["content-type"],
        "application/problem+json"
    );
    assert_eq!(response.headers()["x-future-image-error"], "preserved");
    assert!(execution.committed_statuses().is_empty());
}

#[tokio::test]
async fn image_stream_accepts_large_previews_but_never_synthesizes_completion() {
    let mut execution = ImageExecution::new();
    let preview = Bytes::from(format!(
        "event: image_generation.partial_image\ndata: {{\"b64_json\":\"{}\"}}\n\n",
        "A".repeat(8 * 1024 * 1024),
    ));
    Arc::get_mut(&mut execution).unwrap().stream_frames = [preview.clone()].into();
    let response = generate(execution.clone(), REQUEST).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let mut stream = response.into_body().into_data_stream();
    assert_eq!(stream.next().await.unwrap().unwrap(), preview);
    let error = stream.next().await.unwrap().unwrap();
    assert!(
        std::str::from_utf8(&error)
            .unwrap()
            .contains("incomplete_image_stream")
    );
    assert!(stream.next().await.is_none());
    assert_eq!(execution.committed_statuses(), vec![201]);
}
