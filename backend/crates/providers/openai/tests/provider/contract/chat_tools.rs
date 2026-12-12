use super::*;
use sha2::{Digest, Sha256};

#[tokio::test]
async fn translated_calls_reserve_short_ids_and_keep_names_and_payloads_intact() {
    let store = Arc::new(MemoryAccountStore::default());
    create_account(&store, "acct_chat_affinity").await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/codex/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(CAPTURE_COMPLETED_SSE),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = provider_with_base_url(&store, server.uri());
    let long = "z".repeat(90);
    let reserved = format!(
        "call_{}",
        &hex::encode(Sha256::digest(long.as_bytes()))[..59]
    );
    let function = |id: &str| json!({"id":id,"type":"function","function":{"name":"remote.search","arguments":"{}"}});
    let body = json!({"model":"gpt-5.4","messages":[
        {"role":"assistant","tool_calls":[function(&long),function(&reserved)]},
        {"role":"tool","tool_call_id":long,"content":long},
        {"role":"tool","tool_call_id":reserved,"content":"second"}],
        "tools":[{"type":"function","function":{"name":"remote.search","parameters":{"type":"object"}}}]});
    let payload = ProtocolPayload::json_object(
        gateway_protocol::chat_completions::CHAT_PROTOCOL,
        body.as_object().unwrap().clone(),
    )
    .unwrap()
    .with_context(Map::from_iter([("use_websocket".to_owned(), json!(false))]));
    let mut stream = provider
        .execute(
            planned_request(
                "openai",
                Operation::Generate(GenerateRequest::from_protocol_payload(payload)),
            ),
            context("req_chat_tools", CancellationToken::new()),
        )
        .await
        .unwrap();
    while let Some(event) = stream.next().await {
        event.unwrap();
    }
    let request: Value = captured_request_body(&server.received_requests().await.unwrap()[0]);
    let input = &request["input"];
    assert!(input[0]["call_id"].as_str().unwrap().len() <= 64);
    assert_ne!(input[0]["call_id"], reserved);
    assert_eq!(input[0]["call_id"], input[2]["call_id"]);
    assert_eq!(input[1]["call_id"], reserved);
    assert_eq!(input[3]["call_id"], reserved);
    assert_eq!(input[2]["output"], long);
    assert_eq!(input[0]["name"], "remote.search");
    assert_eq!(request["tools"][0]["name"], "remote.search");
}
