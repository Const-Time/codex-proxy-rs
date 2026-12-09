use std::time::SystemTime;

use super::*;

/// 发布目标账号的模型目录，只声明推理强度这一项能力。
async fn publish_reasoning_catalog(
    store: &MemoryAccountStore,
    provider: &CodexProvider,
    levels: &[&str],
) {
    let account = store.account("acct_provider_contract").unwrap();
    let levels: Vec<_> = levels
        .iter()
        .map(|effort| json!({"effort": effort}))
        .collect();
    let mut document = vec![0];
    serde_json::to_writer(
        &mut document,
        &json!({"models":[{
            "slug": "gpt-5.4",
            "display_name": "GPT-5.4",
            "supported_reasoning_levels": levels,
        }]}),
    )
    .unwrap();
    assert!(
        store
            .save_account_catalog(
                &gateway_core::account::AccountCatalogObservation {
                    account_id: account.id().clone(),
                    revision: account.revision(),
                    plan: account.plan_type().map(str::to_owned),
                    etag: None,
                    observed_at: SystemTime::now(),
                },
                &document,
            )
            .await
            .unwrap()
    );
    provider.query_model_capabilities().await.unwrap();
}

#[tokio::test]
async fn explicit_none_reasoning_effort_follows_the_selected_account_catalog() {
    for (levels, expected) in [
        (&["high", "minimal", "low"][..], "low"),
        (&["high", "medium"], "none"),
        (&["low", "none"], "none"),
        (&[], "none"),
    ] {
        let store = Arc::new(MemoryAccountStore::default());
        create_account(&store, "acct_provider_contract").await;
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
        publish_reasoning_catalog(&store, &provider, levels).await;

        let Operation::Generate(request) = http_generate_operation() else {
            panic!("generate");
        };
        let mut body = request.protocol_payload().body().clone();
        body.insert(
            "reasoning".into(),
            json!({"effort":"none","summary":"auto"}),
        );
        body.insert(
            "input".into(),
            json!([
                {"type":"configuration_update","reasoning":{"effort":"none","other":1}},
                {"type":"configuration_update","reasoning":{"effort":"high"}},
                {"type":"configuration_update","reasoning":{"summary":"auto"}},
                {"type":"future","reasoning":{"effort":"none"}},
                {"type":"message","role":"system","content":"be brief"},
            ]),
        );
        let request = planned_request(
            "openai",
            Operation::Generate(request.with_protocol_body(body)),
        );
        let mut stream = provider
            .execute(
                request,
                context("req_reasoning_effort", CancellationToken::new()),
            )
            .await
            .unwrap();
        while let Some(event) = stream.next().await {
            event.unwrap();
        }

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let sent = captured_request_body(&requests[0]);
        assert_eq!(
            sent["reasoning"],
            json!({"effort":expected,"summary":"auto"}),
            "levels={levels:?}"
        );
        assert_eq!(
            sent["input"][0]["reasoning"],
            json!({"effort":expected,"other":1}),
            "levels={levels:?}"
        );
        assert_eq!(sent["input"][1]["reasoning"], json!({"effort":"high"}));
        assert_eq!(sent["input"][2]["reasoning"], json!({"summary":"auto"}));
        assert_eq!(sent["input"][3]["reasoning"], json!({"effort":"none"}));
        assert_eq!(sent["input"][4]["role"], "developer");
    }
}
