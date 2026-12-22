//! 验证真实响应头只写回一次，流内失败不重复处理 Cookie

use super::*;

pub(super) fn cookie_provider(
    store: &Arc<MemoryAccountStore>,
    base_url: String,
) -> Arc<CodexProvider> {
    cookie_services(store, base_url).0
}

fn cookie_services(
    store: &Arc<MemoryAccountStore>,
    base_url: String,
) -> (
    Arc<CodexProvider>,
    Arc<CodexCredentialSelector>,
    Arc<CodexCredentialCatalogService>,
) {
    let profile = wire_profile();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let leases = Arc::new(TestLeaseCoordinator::default());
    let catalog = Arc::new(CodexCredentialCatalogService::new(
        store.repository(),
        profile.clone(),
        http.clone(),
        base_url.clone(),
        catalog_cache(),
    ));
    let quota = Arc::new(CodexCredentialQuotaService::new(
        store.repository(),
        profile.clone(),
        http.clone(),
        base_url.clone(),
        Arc::new(MemoryCooldownPort::new()),
    ));
    let feedback = Arc::new(AccountFeedbackStats::default());
    let selector = Arc::new(CodexCredentialSelector::new(
        ProviderKind::new("openai").unwrap(),
        store.repository(),
        leases,
        Arc::new(MemorySessionAffinity::default()),
        Arc::new(MemorySessionExclusions::default()),
        Arc::clone(&catalog),
        Arc::clone(&quota),
        Arc::clone(&feedback),
        // 测试仅允许本机模拟上游，生产 Cookie 白名单不放宽
        CodexCookiePolicy::new(["cf_clearance"], ["127.0.0.1"]).unwrap(),
    ));
    (
        Arc::new(
            CodexProvider::new(
                Arc::clone(&selector),
                Arc::clone(&catalog),
                quota,
                feedback,
                http,
                profile,
                base_url,
                Arc::new(CodexWebSocketPool::default()),
                0,
            )
            .unwrap(),
        ),
        selector,
        catalog,
    )
}

#[tokio::test]
async fn response_cookies_are_saved_once_for_stream_and_opening_failures() {
    for streaming in [true, false] {
        let store = Arc::new(MemoryAccountStore::default());
        create_account(&store, "acct_provider_contract").await;
        let original = store.account("acct_provider_contract").unwrap();
        let server = MockServer::start().await;
        let failure = json!({"type":"error", "error":{"type":"server_error", "code":"server_error", "message":"backend unavailable"}});
        let response = if streaming {
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(format!("event: error\ndata: {failure}\n\n"))
        } else {
            ResponseTemplate::new(503).set_body_json(&failure)
        }
        .insert_header("set-cookie", "cf_clearance=current; Path=/; Max-Age=3600");
        Mock::given(method("POST"))
            .and(path("/codex/responses"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let mut stream = cookie_provider(&store, server.uri())
            .execute(
                planned_request("openai", http_generate_operation()),
                context("req_cookie_failure", CancellationToken::new()),
            )
            .await
            .unwrap();
        let mut failure = None;
        while let Some(event) = stream.next().await {
            if let Err(error) = event {
                failure = Some(error);
                break;
            }
        }
        assert!(failure.is_some(), "simulated upstream must fail");
        let current = store.account("acct_provider_contract").unwrap();
        assert_eq!(
            current.revision().get(),
            original.revision().get() + 1,
            "streaming={streaming}"
        );
        let data = store
            .repository()
            .load_complete_data(&current)
            .await
            .unwrap();
        assert_eq!(data.cookies()[0].value, "current");
        server.verify().await;
    }
}

async fn send_fast(provider: &Arc<CodexProvider>, request: &str) {
    let mut stream = Arc::clone(provider)
        .execute(
            planned_request("openai", http_generate_operation()),
            AttemptContext::new(
                RequestAttemptContext::new(
                    ModelRequestId::new(request).expect("request id"),
                    ClientApiKeyId::new("key_openai_contract").expect("client key id"),
                )
                .with_fast_mode(gateway_core::account::FastMode::Enabled),
                NonZeroU32::new(1).expect("attempt"),
                gateway_core::lifecycle::Deadline::default(),
                account_policy(),
                AccountAttemptContext::new(BTreeSet::<ProviderAccountId>::new(), None, None)
                    .with_account_scope(contract_account_scope()),
                None,
                CancellationToken::new(),
            ),
        )
        .await
        .unwrap();
    while let Some(event) = stream.next().await {
        event.unwrap();
    }
}

#[tokio::test]
async fn confirmed_cookie_revisions_carry_applied_pending_and_claimed_model_tags() {
    let store = Arc::new(MemoryAccountStore::default());
    let id = "acct_provider_contract";
    create_account(&store, id).await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("etag", "\"v1\"")
                .set_body_json(json!({"models":[{"slug":"gpt-5.4","display_name":"Test"}]})),
        )
        .expect(2)
        .mount(&server)
        .await;
    let (_, selector, catalog) = cookie_services(&store, server.uri());
    catalog.refresh_catalogs().await.unwrap();
    let origin = url::Url::parse(&server.uri()).unwrap();
    let mut account = store.account(id).unwrap();
    assert!(catalog.observe_response_etag(&account, "\"v2\"").unwrap());
    for value in ["pending", "inflight"] {
        selector
            .capture_response_cookies(
                &account,
                &origin,
                &[format!("cf_clearance={value}; Path=/; Max-Age=3600")],
            )
            .await
            .unwrap();
        let next = store.account(id).unwrap();
        assert_ne!(next.revision(), account.revision());
        assert!(!catalog.observe_response_etag(&next, "\"v1\"").unwrap());
        assert!(!catalog.observe_response_etag(&next, "\"v2\"").unwrap());
        if value == "pending" {
            assert!(catalog.wait_for_etag_refresh().await);
        }
        account = next;
    }
    catalog.refresh().await.unwrap();
    assert!(!catalog.observe_response_etag(&account, "\"v2\"").unwrap());
    server.verify().await;
}

#[tokio::test]
async fn cookie_capture_and_recovery_keep_confirmed_fast_without_refetching() {
    use provider_openai::credential::CodexAccountFailure;

    let store = Arc::new(MemoryAccountStore::default());
    let id = "acct_provider_contract";
    create_account(&store, id).await;
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/codex/models")).respond_with(ResponseTemplate::new(200)
        .set_body_json(json!({"models":[{"slug":"gpt-5.4","display_name":"Test","service_tiers":[{"id":"priority","name":"Fast","description":"Fast"}]}]}))).expect(1).mount(&server).await;
    let (provider, selector, catalog) = cookie_services(&store, server.uri());
    let scope = contract_account_scope();
    catalog.refresh_catalogs().await.unwrap();
    let before = catalog
        .client_model_catalog(&scope, "openai")
        .await
        .unwrap();
    let original = store.account(id).unwrap();
    let completed = json!({"type":"response.completed","response":{
        "id":"resp_cookie_catalog","model":"gpt-5.4","status":"completed","output":[]}});
    Mock::given(method("POST"))
        .and(path("/codex/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(format!("event: response.completed\ndata: {completed}\n\n")),
        )
        .expect(3)
        .mount(&server)
        .await;

    let origin = url::Url::parse(&server.uri()).unwrap();
    // 让下一条请求在数据库已提交、内存尚未发布的窗口入场，不靠 sleep 命中竞态
    let (committed, resume) = store.after_cookie_commit.hold();
    let cookie = ["cf_clearance=fixture; Path=/; Max-Age=3600".to_owned()];
    let writer = selector.capture_response_cookies(&original, &origin, &cookie);
    let reader = async {
        committed.await.unwrap();
        let read = catalog.client_model_catalog(&scope, "openai");
        tokio::pin!(read);
        assert!(futures::poll!(&mut read).is_pending());
        let next_request = send_fast(&provider, "req_racing_cookie");
        tokio::pin!(next_request);
        assert!(futures::poll!(&mut next_request).is_pending());
        resume.send(()).unwrap();
        assert_eq!(read.await.unwrap(), before);
        next_request.await;
    };
    let (captured, ()) = tokio::join!(writer, reader);
    assert!(captured.unwrap().credential_revision.is_some());
    for (i, request) in ["req_after_capture", "req_after_clear"]
        .into_iter()
        .enumerate()
    {
        let account = store.account(id).unwrap();
        assert_eq!(
            account.revision().get(),
            original.revision().get() + 1 + i as u64
        );
        assert_eq!(
            catalog
                .client_model_catalog(&scope, "openai")
                .await
                .unwrap(),
            before
        );
        send_fast(&provider, request).await;
        if i == 0 {
            selector
                .record_failure(&account, CodexAccountFailure::CloudflarePathBlocked, None)
                .await
                .unwrap();
        }
    }
    catalog.refresh_catalogs().await.unwrap();
    let (_, _, restarted) = cookie_services(&store, server.uri());
    restarted.restored_snapshot().await.unwrap();
    assert_eq!(
        restarted
            .client_model_catalog(&scope, "openai")
            .await
            .unwrap(),
        before
    );
    let sent = server.received_requests().await.unwrap();
    assert_eq!(
        sent.iter().filter(|r| r.method.as_str() == "GET").count(),
        1
    );
    let tiers: Vec<_> = sent
        .iter()
        .filter(|r| r.method.as_str() == "POST")
        .map(|r| captured_request_body(r)["service_tier"].clone())
        .collect();
    assert_eq!(
        tiers,
        [json!("priority"), json!("priority"), json!("priority")]
    );
    server.verify().await;
}

#[tokio::test]
async fn cookie_update_fences_a_late_catalog_write_without_losing_confirmed_models() {
    use provider_openai::credential::CodexCredentialCatalogError;
    let store = Arc::new(MemoryAccountStore::default());
    let id = "acct_provider_contract";
    create_account(&store, id).await;
    let server = MockServer::start().await;
    let (_, selector, catalog) = cookie_services(&store, server.uri());
    let captured: std::sync::atomic::AtomicUsize = Default::default();
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(move |_: &wiremock::Request| {
            let slug = match captured.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => "confirmed",
                1 => "stale",
                _ => "retried",
            };
            ResponseTemplate::new(200)
                .set_body_json(json!({"models":[{"slug":slug,"display_name":slug}]}))
        })
        .expect(3)
        .mount(&server)
        .await;
    catalog.refresh_catalogs().await.unwrap();
    let original = store.account(id).unwrap();
    let (held, release) = store.before_catalog_write.hold();
    let racing = catalog.refresh_account_catalog(original.id());
    let rotate = async {
        held.await.unwrap();
        selector
            .capture_response_cookies(
                &original,
                &url::Url::parse(&server.uri()).unwrap(),
                &["cf_clearance=synthetic; Path=/; Max-Age=3600".to_owned()],
            )
            .await
            .unwrap();
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(racing, rotate);
    assert!(matches!(
        result,
        Err(CodexCredentialCatalogError::ConcurrentUpdate)
    ));
    let current = store.account(id).unwrap();
    assert_eq!(
        catalog.cached_account_models(&current).unwrap().unwrap(),
        ["confirmed"]
    );
    assert_eq!(
        catalog
            .refresh_account_catalog(current.id())
            .await
            .unwrap()
            .models(),
        ["retried"]
    );
    server.verify().await;
}

#[tokio::test]
async fn cookie_capture_does_not_discard_another_accounts_concurrent_catalog() {
    let store = Arc::new(MemoryAccountStore::default());
    let id = "acct_cookie_primary";
    let peer_id = "acct_cookie_peer";
    create_account(&store, id).await;
    create_account(&store, peer_id).await;
    let server = MockServer::start().await;
    let (_, selector, catalog) = cookie_services(&store, server.uri());
    let calls = std::sync::atomic::AtomicUsize::new(0);
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(move |_: &wiremock::Request| {
            let slug = if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                "first"
            } else {
                "updated"
            };
            ResponseTemplate::new(200)
                .set_body_json(json!({"models":[{"slug":slug,"display_name":slug}]}))
        })
        .expect(3)
        .mount(&server)
        .await;
    catalog.refresh_catalogs().await.unwrap();
    let old = store.account(id).unwrap();
    let peer = store.account(peer_id).unwrap();
    let (held, resume) = store.before_catalog_write.hold();
    let refresh = catalog.refresh_account_catalog(peer.id());
    let capture = async {
        held.await.unwrap();
        selector
            .capture_response_cookies(
                &old,
                &url::Url::parse(&server.uri()).unwrap(),
                &["cf_clearance=synthetic; Path=/".into()],
            )
            .await
            .unwrap();
        resume.send(()).unwrap();
    };
    let (refreshed, ()) = tokio::join!(refresh, capture);
    assert_eq!(refreshed.unwrap().models(), ["updated"]);
    assert_eq!(
        catalog.cached_account_models(&peer).unwrap().unwrap(),
        ["updated"]
    );
    server.verify().await;
}

#[tokio::test]
async fn persisted_catalog_refresh_survives_cookie_updates_before_publication() {
    let store = Arc::new(MemoryAccountStore::default());
    let id = "acct_provider_contract";
    create_account(&store, id).await;
    let server = MockServer::start().await;
    let requests = std::sync::atomic::AtomicUsize::new(0);
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(move |_: &wiremock::Request| {
            let slug = match requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => "initial",
                _ => "updated",
            };
            ResponseTemplate::new(200)
                .set_body_json(json!({"models":[{"slug":slug,"display_name":slug}]}))
        })
        .expect(2)
        .mount(&server)
        .await;
    let (_, selector, catalog) = cookie_services(&store, server.uri());
    catalog.refresh_catalogs().await.unwrap();
    let original = store.account(id).unwrap();
    let (persisted, release) = store.after_catalog_write.hold();
    let refresh = catalog.refresh_account_catalog(original.id());
    let rotate = async {
        persisted.await.unwrap();
        let origin = url::Url::parse(&server.uri()).unwrap();
        for value in ["first", "second"] {
            selector
                .capture_response_cookies(
                    &store.account(id).unwrap(),
                    &origin,
                    &[format!("cf_clearance={value}; Path=/")],
                )
                .await
                .unwrap();
        }
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(refresh, rotate);
    assert_eq!(result.unwrap().models(), ["updated"]);
    let current = store.account(id).unwrap();
    assert_eq!(current.revision().get(), original.revision().get() + 2);
    let (_, _, restored) = cookie_services(&store, server.uri());
    restored.restored_snapshot().await.unwrap();
    for service in [&catalog, &restored] {
        assert_eq!(
            service.cached_account_models(&current).unwrap().unwrap(),
            ["updated"]
        );
        assert!(service.cached_account_models(&original).unwrap().is_none());
    }
    server.verify().await;
}
