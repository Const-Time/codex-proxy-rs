//! Images 流式请求、原生帧、完成用量与失败边界

use super::*;
use gateway_core::event::ProviderEvent;

const REQUEST: &[u8] =
    br#"{ "model":"gpt-image-2","prompt":"a tree","stream":true,"partial_images":1 }"#;
const PREVIEW: &str = "event: image_generation.partial_image\r\ndata: {\"type\":\"image_generation.partial_image\",\"b64_json\":\"AQI=\",\"usage\":{\"total_tokens\":9}}\r\n\r\n";
const COMPLETE: &str = concat!(
    "event: image_generation.completed\ndata: ",
    r#"{"type":"image_generation.completed","b64_json":"AAEC","usage":{"input_tokens":18,"input_tokens_details":{"text_tokens":18,"image_tokens":0},"output_tokens":229,"output_tokens_details":{"text_tokens":0,"image_tokens":229},"total_tokens":247}}"#,
    "\n\n"
);
const DONE: &str = "data: [DONE]\n\n";

fn image_request(kind: ImageRequestKind, body: &'static [u8]) -> ProviderRequest {
    let payload = RawJsonPayload::new("openai", Bytes::from_static(body)).unwrap();
    planned_provider_endpoint_request(
        "openai",
        Operation::GenerateImage(ImageRequest::from_raw_json(kind, payload)),
    )
}

#[tokio::test]
async fn image_rate_limit_preserves_wire_error_and_prefers_header_then_body() {
    use gateway_core::provider_ports::{ProviderCooldownPort as _, ProviderCooldownScope};

    for (header_value, expected) in [(None, 1), (Some("17"), 17), (Some("invalid"), 1)] {
        let server = MockServer::start().await;
        let store = Arc::new(MemoryAccountStore::default());
        create_account(&store, "acct_provider_contract").await;
        let body = br#"{"error":{"type":"tokens","code":"rate_limit_exceeded","message":"Rate limit reached for gpt-image-2-codex (for limit gpt-image) on tokens per min (TPM). Please try again in 459ms."}}"#;
        let mut response =
            ResponseTemplate::new(429).set_body_raw(body.to_vec(), "application/json");
        if let Some(value) = header_value {
            response = response.insert_header("retry-after", value);
        }
        Mock::given(method("POST"))
            .and(path("/codex/images/edits"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let cooldowns = Arc::new(MemoryCooldownPort::new());
        let (provider, _) = provider_and_quota_with_cooldowns(
            &store,
            Arc::default(),
            server.uri(),
            Arc::default(),
            2,
            Arc::clone(&cooldowns),
        );
        let before = SystemTime::now();
        let mut stream = provider
            .execute(
                image_request(
                    ImageRequestKind::Edit,
                    br#"{"model":"gpt-image-2.6-sunburst","images":[]}"#,
                ),
                context("req_edit_limited", CancellationToken::new()),
            )
            .await
            .unwrap();
        let (_, failure) = precommit::stream_failure(&mut stream).await;
        assert_eq!(failure.kind(), ProviderErrorKind::RateLimited);
        let wait = Duration::from_secs(expected);
        assert_eq!(failure.retry_after(), Some(wait));
        let id = stream.metadata().provider_account_id();
        assert!(cooldowns.read(id).await.unwrap().is_none());
        let scope = ProviderCooldownScope::Operation(OperationKind::GenerateImage);
        let limit = cooldowns.read_scoped(id, &scope).await.unwrap().unwrap();
        assert!((before + wait..=SystemTime::now() + wait).contains(&limit.until()));
        let wire = failure.client_visible_upstream_response().unwrap();
        assert_eq!(wire.status(), 429);
        assert_eq!(wire.body().as_ref(), body);
        drop(stream);
        let text = provider
            .execute(
                planned_request("openai", http_generate_operation()),
                context("req_text_after_edit", CancellationToken::new()),
            )
            .await
            .expect("image TPM must not block text");
        drop(text);
        server.verify().await;
    }
}

#[tokio::test]
async fn image_rate_limit_is_shared_across_edits_models_and_model_less_generations() {
    assert_image_limit_survives_cookie_update(false).await;
}

#[tokio::test]
async fn image_rate_limit_from_an_in_flight_request_survives_text_cookie_rotation() {
    assert_image_limit_survives_cookie_update(true).await;
}

async fn assert_image_limit_survives_cookie_update(cookie_before_rejection: bool) {
    let server = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    let account = "acct_provider_contract";
    create_account(&store, account).await;
    let before = store.account(account).unwrap().revision();
    let provider = cookies::cookie_provider(&store, server.uri());
    Mock::given(method("POST"))
        .and(path("/codex/images/generations"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({
            "error":{"code":"rate_limit_exceeded","message":"Too many requests"}
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/codex/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("set-cookie", "cf_clearance=updated; Path=/; Max-Age=3600")
                .set_body_raw(CAPTURE_COMPLETED_SSE, "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut stream = provider
        .execute(
            image_request(ImageRequestKind::Generation, REQUEST),
            context("req_image_limit", CancellationToken::new()),
        )
        .await
        .unwrap();
    let send_text = async || {
        let mut text = provider
            .execute(
                planned_request("openai", http_generate_operation()),
                context("req_text_during_image_limit", CancellationToken::new()),
            )
            .await
            .expect("image cooldown must not block text");
        while let Some(event) = text.next().await {
            event.unwrap();
        }
    };
    // 图片请求已拿到旧版本租约，分别验证 Cookie 在 429 之前和之后写回。
    if cookie_before_rejection {
        send_text().await;
    }
    let (_, failure) = precommit::stream_failure(&mut stream).await;
    assert_eq!(failure.kind(), ProviderErrorKind::RateLimited);
    assert_eq!(failure.retry_after(), None);
    drop(stream);
    if !cookie_before_rejection {
        send_text().await;
    }
    assert_eq!(
        store.account(account).unwrap().revision(),
        before.next().unwrap()
    );
    for request in [
        image_request(
            ImageRequestKind::Edit,
            br#"{"model":"gpt-image-2.6-flare","images":[]}"#,
        ),
        image_request(ImageRequestKind::Generation, br#"{"prompt":"tree"}"#),
    ] {
        let blocked = provider
            .execute(
                request,
                context("req_image_later", CancellationToken::new()),
            )
            .await
            .err()
            .expect("text success must not clear the image cooldown");
        assert_eq!(
            blocked.kind(),
            ProviderErrorKind::AccountCapacityUnavailable
        );
        assert_eq!(blocked.send_state(), UpstreamSendState::NotSent);
        assert!(
            blocked
                .retry_after()
                .is_some_and(|duration| duration > Duration::from_secs(45)
                    && duration <= Duration::from_secs(60))
        );
    }
    server.verify().await;
}

#[tokio::test]
async fn image_rate_limit_borrows_another_account_without_moving_the_text_session() {
    assert_image_borrow_preserves_text(false).await;
}

#[tokio::test]
async fn image_retry_after_zero_delay_does_not_move_the_text_session() {
    assert_image_borrow_preserves_text(true).await;
}

async fn assert_image_borrow_preserves_text(retry: bool) {
    let store = Arc::new(MemoryAccountStore::default());
    let primary = "acct_affinity_switch_a";
    let spare = "acct_affinity_switch_b";
    create_account(&store, primary).await;
    create_account(&store, spare).await;
    store.set_scheduling(primary, None, AccountWeight::new(100).unwrap());
    store.set_scheduling(spare, None, AccountWeight::new(1).unwrap());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/codex/images/edits"))
        .and(header("authorization", format!("Bearer at-{primary}")))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", if retry { "0" } else { "60" })
                .set_body_json(json!({"error":{"code":"rate_limit_exceeded"}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(if retry {
            "/codex/images/edits"
        } else {
            "/codex/images/generations"
        }))
        .and(header("authorization", format!("Bearer at-{spare}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
        .expect(1)
        .mount(&server)
        .await;
    let provider = provider_with_base_url(&store, server.uri());
    let text = |id| {
        provider.execute(
            planned_request(
                "openai",
                Operation::Generate(generate_with_session_context("image-fallback", None, None)),
            ),
            context(id, CancellationToken::new()),
        )
    };
    let before = text("req_bind_text").await.unwrap();
    assert_eq!(before.metadata().provider_account_id().as_str(), primary);
    drop(before);
    let image = |kind| image_request(kind, br#"{"session_id":"image-fallback","prompt":"tree"}"#);
    let id = "req_limit_primary";
    let mut first = provider
        .execute(
            image(ImageRequestKind::Edit),
            context(id, CancellationToken::new()),
        )
        .await
        .unwrap();
    assert_eq!(first.metadata().provider_account_id().as_str(), primary);
    let (_, failure) = precommit::stream_failure(&mut first).await;
    assert_eq!(failure.kind(), ProviderErrorKind::RateLimited);
    assert!(failure.replay_is_safe());
    drop(first);
    let (kind, attempt) = if retry {
        assert_eq!(failure.retry_after(), Some(Duration::ZERO));
        // Core 在本次请求内排除已拒绝的账号，零等待时间不会留下可读的 Redis 冷却。
        let attempt = AttemptContext::new(
            RequestAttemptContext::new(
                ModelRequestId::new(id).unwrap(),
                ClientApiKeyId::new("key_openai_contract").unwrap(),
            ),
            NonZeroU32::new(2).unwrap(),
            gateway_core::lifecycle::Deadline::default(),
            account_policy(),
            AccountAttemptContext::new(
                BTreeSet::from([ProviderAccountId::new(primary).unwrap()]),
                None,
                None,
            )
            .with_account_scope(contract_account_scope()),
            None,
            CancellationToken::new(),
        );
        (ImageRequestKind::Edit, attempt)
    } else {
        (
            ImageRequestKind::Generation,
            context("req_borrow_spare", CancellationToken::new()),
        )
    };
    let mut second = provider.execute(image(kind), attempt).await.unwrap();
    assert_eq!(second.metadata().provider_account_id().as_str(), spare);
    while let Some(event) = second.next().await {
        event.unwrap();
    }
    drop(second);
    store.set_scheduling(primary, None, AccountWeight::new(1).unwrap());
    store.set_scheduling(spare, None, AccountWeight::new(100).unwrap());
    let after = text("req_resume_text").await.unwrap();
    assert_eq!(after.metadata().provider_account_id().as_str(), primary);
    server.verify().await;
}

#[tokio::test]
async fn image_rate_limit_keeps_the_existing_responses_websocket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_codex_test_websocket(socket).await;
        for id in ["resp_before_image", "resp_after_image"] {
            assert!(ws.next().await.unwrap().unwrap().is_text());
            ws.send(Message::Text(
                crate::transport::completed_websocket_response(id, 1, 1).into(),
            ))
            .await
            .unwrap();
            if id == "resp_before_image" {
                let (mut http, _) = listener.accept().await.unwrap();
                let request = capture_http_request(&mut http).await;
                assert!(request.starts_with(b"POST /codex/images/edits "));
                let body = r#"{"error":{"code":"rate_limit_exceeded","message":"Please try again in 17s."}}"#;
                http.write_all(format!(
                    "HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                ).as_bytes()).await.unwrap();
            }
        }
    });
    let store = Arc::new(MemoryAccountStore::default());
    let account = "acct_provider_contract";
    create_account(&store, account).await;
    let provider = provider_with_base_url(&store, base_url);
    timeout(Duration::from_secs(5), async {
        for id in ["req_before_image", "req_after_image"] {
            let op = Operation::Generate(generate_with_persisted_session_context(
                account,
                "conversation",
                "same-session",
                "turn",
            ));
            let mut stream = provider
                .execute(
                    planned_request("openai", op),
                    context(id, CancellationToken::new()),
                )
                .await
                .unwrap();
            assert_eq!(stream.metadata().transport().as_str(), "websocket");
            while let Some(event) = stream.next().await {
                event.unwrap();
            }
            drop(stream);
            if id == "req_before_image" {
                let mut edit = provider
                    .execute(
                        image_request(ImageRequestKind::Edit, br#"{"images":[]}"#),
                        context("req_during_ws", CancellationToken::new()),
                    )
                    .await
                    .unwrap();
                let (_, failure) = precommit::stream_failure(&mut edit).await;
                assert_eq!(failure.kind(), ProviderErrorKind::RateLimited);
            }
        }
        server.await.unwrap();
    })
    .await
    .expect("the second turn must reuse the original WS");
}

#[tokio::test]
async fn image_account_quota_exhaustion_still_blocks_text() {
    let store = Arc::new(MemoryAccountStore::default());
    create_account(&store, "acct_provider_contract").await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/codex/images/edits"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({
            "error":{"type":"usage_limit_reached","message":"Usage limit reached","resets_in_seconds":120}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let provider = provider_with_base_url(&store, server.uri());
    let mut stream = provider
        .execute(
            image_request(ImageRequestKind::Edit, br#"{"images":[]}"#),
            context("req_edit_exhausted", CancellationToken::new()),
        )
        .await
        .unwrap();
    let (_, failure) = precommit::stream_failure(&mut stream).await;
    assert_eq!(failure.kind(), ProviderErrorKind::QuotaExhausted);
    assert_eq!(failure.retry_after(), Some(Duration::from_secs(120)));
    drop(stream);
    let blocked = provider
        .execute(
            planned_request("openai", http_generate_operation()),
            context("req_text_after_exhaustion", CancellationToken::new()),
        )
        .await
        .err()
        .expect("account quota still applies to text");
    assert_eq!(blocked.kind(), ProviderErrorKind::QuotaExhausted);
    assert_eq!(blocked.send_state(), UpstreamSendState::NotSent);
}

#[tokio::test]
async fn images_publish_only_the_five_undated_oauth_presets() {
    let provider = provider(&Arc::new(MemoryAccountStore::default()));
    let catalog = provider.image_catalog().unwrap();
    assert_eq!(catalog.authentication_kind, "oauth");
    assert_eq!(
        catalog.models,
        [
            "gpt-image-2",
            "gpt-image-2.5-sunburst",
            "gpt-image-2.5-flare",
            "gpt-image-2.6-sunburst",
            "gpt-image-2.6-flare",
        ]
    );
}

async fn run(
    upstream: &str,
    media: &str,
) -> (
    Vec<ProviderEvent>,
    Option<gateway_core::error::ProviderError>,
) {
    let server = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    create_account(&store, "acct_provider_contract").await;
    let endpoint = "/codex/images/generations";
    Mock::given(method("POST"))
        .and(path(endpoint))
        .and(body_bytes(REQUEST.to_vec()))
        .respond_with(ResponseTemplate::new(200).set_body_raw(upstream.as_bytes().to_vec(), media))
        .expect(1)
        .mount(&server)
        .await;
    let mut stream = start(provider_with_base_url(&store, server.uri())).await;
    let mut events = Vec::new();
    let mut failure = None;
    while let Some(event) = stream.next().await {
        match event {
            Ok(event) => events.push(event),
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    server.verify().await;
    (events, failure)
}

async fn start(provider: CodexProvider) -> gateway_core::engine::provider::ProviderStream {
    let stream = provider
        .execute(
            image_request(ImageRequestKind::Generation, REQUEST),
            context("req_image_stream", CancellationToken::new()),
        )
        .await
        .unwrap();
    assert_eq!(stream.metadata().transport().as_str(), "http_sse");
    stream
}

#[tokio::test]
async fn image_preview_arrives_before_the_rest_of_the_completion_frame() {
    let (head, tail) = COMPLETE.split_at(50);
    let (base, release, _, server) =
        paused_chunked_sse_server(format!("{PREVIEW}{head}"), tail.to_owned()).await;
    let store = Arc::new(MemoryAccountStore::default());
    create_account(&store, "acct_provider_contract").await;
    let mut stream = start(provider_with_base_url(&store, base)).await;
    let first = timeout(Duration::from_secs(3), async {
        loop {
            let event = stream.next().await.unwrap().unwrap();
            if let Some(bytes) = event.wire_event().and_then(|wire| wire.raw_sse_frame()) {
                return bytes.clone();
            }
        }
    })
    .await
    .expect("preview must not wait for completion");
    assert_eq!(first, PREVIEW);
    release.send(()).unwrap();
    let mut frames = Vec::new();
    while let Some(event) = stream.next().await {
        if let Some(raw) = event
            .unwrap()
            .wire_event()
            .and_then(|wire| wire.raw_sse_frame())
        {
            frames.push(raw.clone());
        }
    }
    assert_eq!(frames, [COMPLETE]);
    server.await.unwrap();
}

#[tokio::test]
async fn image_stream_preserves_frames_and_meters_only_completion() {
    for frames in [vec![PREVIEW, COMPLETE], vec![COMPLETE, DONE]] {
        let (events, failure) = run(&frames.concat(), "Text/Event-Stream; charset=utf-8").await;
        assert!(failure.is_none(), "{failure:?}");
        let raw = events
            .iter()
            .filter_map(|event| event.wire_event()?.raw_sse_frame())
            .map(|bytes| std::str::from_utf8(bytes).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(raw, frames);
        let facts = events
            .iter()
            .flat_map(ProviderEvent::canonical_facts)
            .collect::<Vec<_>>();
        assert!(matches!(facts.as_slice(), [
            GatewayEvent::Started(_), GatewayEvent::Usage(usage), GatewayEvent::CalculatedCost(_), GatewayEvent::Completed(_)
        ] if usage.total_tokens == Some(247) && usage.image_output_tokens == Some(229)));
    }
}

#[tokio::test]
async fn image_stream_request_can_receive_an_unchanged_json_document() {
    let json = r#"{ "data":[{"b64_json":"AAEC"}], "usage":{"total_tokens":7} }"#;
    let (events, failure) = run(json, "application/json").await;
    assert!(failure.is_none());
    assert_eq!(
        events
            .iter()
            .find_map(|event| event.wire_event()?.raw_json_body())
            .unwrap()
            .as_ref(),
        json.as_bytes()
    );
    assert!(
        events.iter().flat_map(ProviderEvent::canonical_facts).any(
            |fact| matches!(fact, GatewayEvent::Usage(usage) if usage.total_tokens == Some(7))
        )
    );
}

#[tokio::test]
async fn image_stream_truncation_is_not_a_success_or_retry() {
    for tail in [
        "",
        DONE,
        "event: image_generation.completed\ndata: {\"b64_json\":\"AQ",
        "event: error\ndata: {\"error\":{\"message\":\"failed\"}}\n\n",
    ] {
        let (events, failure) = run(&format!("{PREVIEW}{tail}"), "text/event-stream").await;
        let error = failure.expect("incomplete image");
        assert!(error.retry_is_prohibited());
        assert_eq!(
            error.has_atomic_client_events(),
            tail.starts_with("event: error")
        );
        assert!(
            !events
                .iter()
                .flat_map(ProviderEvent::canonical_facts)
                .any(|fact| matches!(fact, GatewayEvent::Completed(_)))
        );
    }
}
