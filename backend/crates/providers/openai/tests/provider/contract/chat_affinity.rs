use super::*;

/// Chat Completions 请求与等价的 Responses 请求必须解析出同一个会话亲和键。
#[tokio::test]
async fn chat_completions_requests_honor_inbound_session_affinity_headers() {
    let store = Arc::new(MemoryAccountStore::default());
    create_account(&store, "acct_chat_affinity").await;
    let affinity = Arc::new(MemorySessionAffinity::default());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/codex/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(CAPTURE_COMPLETED_SSE),
        )
        .mount(&server)
        .await;
    let provider = provider_with_affinity_and_base_url(&store, Arc::clone(&affinity), server.uri());

    let request_context = Map::from_iter([
        (
            "turn_metadata".to_owned(),
            json!(r#"{"session_id":"root-session","thread_id":"child-thread"}"#),
        ),
        ("session_id".to_owned(), json!("root-session")),
        ("use_websocket".to_owned(), json!(false)),
    ]);
    for (request_id, protocol, body) in [
        (
            "req_responses_affinity",
            "openai",
            Map::from_iter([
                ("model".to_owned(), json!("gpt-5.4")),
                ("input".to_owned(), json!("hello")),
            ]),
        ),
        (
            "req_chat_affinity",
            gateway_protocol::chat_completions::CHAT_PROTOCOL,
            Map::from_iter([
                ("model".to_owned(), json!("gpt-5.4")),
                (
                    "messages".to_owned(),
                    json!([{"role":"user","content":"hello"}]),
                ),
                ("stream".to_owned(), json!(true)),
            ]),
        ),
    ] {
        let payload = ProtocolPayload::json_object(protocol, body)
            .expect("payload")
            .with_context(request_context.clone());
        let mut stream = provider
            .execute(
                planned_request(
                    "openai",
                    Operation::Generate(GenerateRequest::from_protocol_payload(payload)),
                ),
                context(request_id, CancellationToken::new()),
            )
            .await
            .expect("prepare provider stream");
        while let Some(event) = stream.next().await {
            event.expect("response");
        }
    }

    let keys = affinity.lookup_keys();
    assert_eq!(
        keys.len(),
        3,
        "root request resolves the child key and its root fallback; chat request reuses the child key"
    );
    assert_ne!(keys[0], keys[1], "child and root keys must be distinct");
    assert_eq!(
        keys[0], keys[2],
        "chat completions must reuse the inbound child-thread affinity key"
    );
}
