use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::{TimeZone as _, Utc};
use futures::executor::block_on;
use gateway_core::account::{ProviderAccount, ProviderAccountId, ProviderAccountStore};
use gateway_core::provider_ports::ProviderCatalogCachePort;
use gateway_core::routing::{
    ClientRoutingScope, FrozenAccountScope, ModelServiceTier, ProviderKind, RuntimeAccount,
    RuntimeAccountDirectory,
};
use provider_openai::OFFICIAL_CODEX_BASE_URL;
use provider_openai::credential::{
    CodexCredentialCatalogError, CodexCredentialCatalogService, ImportCodexOAuthCredential,
};
use provider_openai::transport::profile::{CodexWireProfile, CodexWireProfileState};
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use crate::support::{MemoryAccountStore, catalog_cache, profile, secret};

const OFFICIAL_FIXTURE: &[u8] =
    include_bytes!("../../transport/fixtures/official_models_snapshot.json");

struct ReplacingCatalogResponder {
    calls: Arc<AtomicUsize>,
}

impl Respond for ReplacingCatalogResponder {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let body = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            OFFICIAL_FIXTURE.to_vec()
        } else {
            br#"{"models":[{"slug":"gpt-5.5","display_name":"GPT-5.5"}]}"#.to_vec()
        };
        ResponseTemplate::new(200)
            .insert_header("content-type", "application/json")
            .set_body_raw(body, "application/json")
    }
}

/// 按调用顺序为不同套餐 scope 返回不同的目录正文。
struct SequencedCatalogResponder {
    calls: Arc<AtomicUsize>,
    bodies: [&'static [u8]; 2],
}

impl Respond for SequencedCatalogResponder {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let index = self.calls.fetch_add(1, Ordering::SeqCst).min(1);
        ResponseTemplate::new(200)
            .insert_header("content-type", "application/json")
            .set_body_raw(self.bodies[index].to_vec(), "application/json")
    }
}

fn wire_profile() -> CodexWireProfileState {
    CodexWireProfileState::new(CodexWireProfile {
        originator: "codex_cli_rs".to_owned(),
        codex_version: "0.144.0".to_owned(),
        desktop_version: "1.0.0".to_owned(),
        desktop_build: "1".to_owned(),
        os_type: "linux".to_owned(),
        os_version: "6.8".to_owned(),
        arch: "x86_64".to_owned(),
        terminal: "catalog-contract".to_owned(),
        residency: None,
        verified_at: Utc
            .with_ymd_and_hms(2026, 7, 18, 0, 0, 0)
            .single()
            .expect("fixture time"),
    })
}

fn service(store: &Arc<MemoryAccountStore>) -> CodexCredentialCatalogService {
    service_with_catalog_cache(store, OFFICIAL_CODEX_BASE_URL.to_owned(), catalog_cache())
}

fn service_with_catalog_cache(
    store: &Arc<MemoryAccountStore>,
    base_url: String,
    catalog_cache: Arc<dyn ProviderCatalogCachePort>,
) -> CodexCredentialCatalogService {
    CodexCredentialCatalogService::new(
        store.repository(),
        wire_profile(),
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client"),
        base_url,
        catalog_cache,
    )
}

async fn seed_account(store: &Arc<MemoryAccountStore>, account_id: &str) -> ProviderAccount {
    seed_account_with_plan(store, account_id, "pro").await
}

async fn seed_account_with_plan(
    store: &Arc<MemoryAccountStore>,
    account_id: &str,
    plan: &str,
) -> ProviderAccount {
    let mut verified_account = profile(&format!("chatgpt-{account_id}"));
    verified_account.plan_type = Some(plan.to_owned());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: account_id.to_owned(),
            name: account_id.to_owned(),
            secret: secret(&format!("access-{account_id}")),
            verified_account,
            next_refresh_at: Some(Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    store.account(account_id).expect("seeded account")
}

fn client_scope(accounts: &[ProviderAccount]) -> FrozenAccountScope {
    FrozenAccountScope::new(
        Arc::new(RuntimeAccountDirectory::new(
            accounts
                .iter()
                .map(|account| {
                    (
                        account.id().clone(),
                        RuntimeAccount::new(
                            ProviderKind::new("openai").expect("provider"),
                            Default::default(),
                        )
                        .with_model_access(account.model_access().clone()),
                    )
                })
                .collect(),
        )),
        ClientRoutingScope::all_accounts(),
    )
}

async fn plan_response(server: &MockServer, account: &str, status: u16, models: &[&str]) {
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .and(header("chatgpt-account-id", format!("chatgpt-{account}")))
        .respond_with(ResponseTemplate::new(status).set_body_json(serde_json::json!({
            "models": models.iter().map(|model| serde_json::json!({"slug":model,"display_name":model})).collect::<Vec<_>>()
        })))
        .mount(server).await;
}

#[tokio::test]
async fn unavailable_plan_is_unknown_not_a_negative_model_entitlement() {
    let store = Arc::new(MemoryAccountStore::default());
    let pro = seed_account_with_plan(&store, "acct_pro", "pro").await;
    let team = seed_account_with_plan(&store, "acct_team", "team").await;
    let server = MockServer::start().await;
    plan_response(&server, "acct_pro", 503, &[]).await;
    plan_response(&server, "acct_team", 200, &["gpt-5.4"]).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service
        .synchronize()
        .await
        .expect("healthy scope remains available on cold start");
    assert_eq!(
        service.observed_model_support(&pro, "gpt-5.4").unwrap(),
        None
    );
    assert_eq!(
        service.observed_model_support(&team, "gpt-5.4").unwrap(),
        Some(true)
    );
    assert_eq!(
        service.observed_model_support(&team, "not-listed").unwrap(),
        Some(false)
    );
    assert!(service.read_account_catalog(&pro).await.unwrap().is_none());
}

#[tokio::test]
async fn partial_refresh_retains_only_the_failed_scopes_previous_entitlements() {
    let store = Arc::new(MemoryAccountStore::default());
    let pro = seed_account_with_plan(&store, "acct_pro", "pro").await;
    let team = seed_account_with_plan(&store, "acct_team", "team").await;
    let server = MockServer::start().await;
    plan_response(&server, "acct_pro", 200, &["pro-only"]).await;
    plan_response(&server, "acct_team", 200, &["team-old"]).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service.synchronize().await.unwrap();
    let prior_pro = service.read_account_catalog(&pro).await.unwrap().unwrap();
    server.reset().await;
    plan_response(&server, "acct_pro", 503, &[]).await;
    plan_response(&server, "acct_team", 200, &["team-new"]).await;
    assert!(
        service.refresh().await.is_err(),
        "partial refresh must not report complete success"
    );
    assert_eq!(
        service.cached_account_models(&pro).unwrap().unwrap(),
        ["pro-only"]
    );
    assert_eq!(
        service.cached_account_models(&team).unwrap().unwrap(),
        ["team-new"]
    );
    assert_eq!(
        service.observed_model_support(&pro, "team-new").unwrap(),
        Some(false)
    );
    assert_eq!(
        service.read_account_catalog(&pro).await.unwrap().unwrap(),
        prior_pro,
        "failure must not extend the last observed Redis TTL or timestamp"
    );
    let snapshot = service.cached().unwrap().unwrap();
    assert_eq!(
        snapshot.model_catalog_accounts()["pro-only"],
        std::collections::BTreeSet::from([pro.id().clone()])
    );
    assert!(!snapshot.model_catalog_accounts().contains_key("team-old"));
    // A successful replacement revokes models absent from the new catalog.
    server.reset().await;
    plan_response(&server, "acct_pro", 200, &["pro-new"]).await;
    plan_response(&server, "acct_team", 200, &["team-new"]).await;
    service.refresh().await.unwrap();
    assert_eq!(
        service.observed_model_support(&pro, "pro-only").unwrap(),
        Some(false)
    );
    assert!(
        !service
            .cached()
            .unwrap()
            .unwrap()
            .model_catalog_accounts()
            .contains_key("pro-only")
    );
}

#[tokio::test]
async fn partial_etag_refresh_retries_until_every_scope_recovers() {
    use std::time::Duration;
    let store = Arc::new(MemoryAccountStore::default());
    let pro = seed_account_with_plan(&store, "acct_pro", "pro").await;
    seed_account_with_plan(&store, "acct_team", "team").await;
    let server = MockServer::start().await;
    plan_response(&server, "acct_pro", 503, &[]).await;
    plan_response(&server, "acct_team", 200, &["team-model"]).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service.observe_response_etag(&pro, "new-version").unwrap();
    service.wait_for_etag_refresh().await;
    assert!(service.refresh().await.is_err());
    assert!(service.cached().unwrap().is_some());
    tokio::time::timeout(Duration::from_secs(1), service.wait_for_etag_refresh())
        .await
        .expect("partial refresh must requeue its ETag");
    server.reset().await;
    plan_response(&server, "acct_pro", 200, &["pro-model"]).await;
    plan_response(&server, "acct_team", 200, &["team-model"]).await;
    service.refresh().await.unwrap();
    assert_eq!(
        service.observed_model_support(&pro, "pro-model").unwrap(),
        Some(true)
    );
    assert!(!service.observe_response_etag(&pro, "new-version").unwrap());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), service.wait_for_etag_refresh())
            .await
            .is_err()
    );
    let generation = service.catalog_generation();
    server.reset().await;
    plan_response(&server, "acct_pro", 503, &[]).await;
    plan_response(&server, "acct_team", 503, &[]).await;
    assert!(service.refresh().await.is_err());
    assert_eq!(service.catalog_generation(), generation);
    assert_eq!(
        service.observed_model_support(&pro, "pro-model").unwrap(),
        Some(true)
    );
}

#[tokio::test]
async fn retained_scope_uses_current_membership_and_cannot_survive_invalidation() {
    let store = Arc::new(MemoryAccountStore::default());
    let original = seed_account_with_plan(&store, "acct_pro", "pro").await;
    seed_account_with_plan(&store, "acct_team", "team").await;
    let server = MockServer::start().await;
    plan_response(&server, "acct_pro", 200, &["pro-model"]).await;
    plan_response(&server, "acct_team", 200, &["team-model"]).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service.synchronize().await.unwrap();
    store.delete_account(original.id()).await.unwrap();
    let replacement = seed_account_with_plan(&store, "acct_replacement", "pro").await;
    server.reset().await;
    plan_response(&server, "acct_replacement", 503, &[]).await;
    plan_response(&server, "acct_team", 200, &["team-model"]).await;
    assert!(service.refresh().await.is_err());
    assert!(
        !service
            .cached()
            .unwrap()
            .unwrap()
            .model_catalog_accounts()
            .contains_key("pro-model")
    );
    assert_eq!(
        service
            .observed_model_support(&replacement, "pro-model")
            .unwrap(),
        None
    );
    service.invalidate().unwrap();
    service.synchronize().await.unwrap();
    assert_eq!(
        service
            .observed_model_support(&replacement, "pro-model")
            .unwrap(),
        None
    );
    assert!(
        !service
            .cached()
            .unwrap()
            .unwrap()
            .model_catalog_accounts()
            .contains_key("pro-model")
    );
}

#[tokio::test]
async fn selector_keeps_unobserved_oauth_available_but_rejects_explicit_model_denial() {
    use crate::support::{
        MemoryCooldownPort, MemorySessionAffinity, MemorySessionExclusions, TestLeaseCoordinator,
        account_policy,
    };
    use gateway_core::{
        account::AccountFeedbackStats,
        diagnostics::TraceContext,
        engine::{AccountAttemptContext, AttemptContext, ModelRequestId, RequestAttemptContext},
        lifecycle::CancellationToken,
        policy::ClientApiKeyId,
    };
    use provider_openai::credential::{
        CodexCookiePolicy, CodexCredentialQuotaService, CodexCredentialSelector,
        CredentialSelectionError, SelectCodexCredential,
    };
    use std::{
        collections::BTreeSet,
        num::NonZeroU32,
        time::{Duration, SystemTime},
    };
    let store = Arc::new(MemoryAccountStore::default());
    let pro = seed_account_with_plan(&store, "acct_pro", "pro").await;
    seed_account_with_plan(&store, "acct_team", "team").await;
    let server = MockServer::start().await;
    store
        .seed_api_key(
            "acct_api",
            format!("{}/api", server.uri()),
            provider_openai::credential::ApiKeyTransport::Http,
        )
        .await;
    let api = store.account("acct_api").unwrap();
    plan_response(&server, "acct_pro", 503, &[]).await;
    plan_response(&server, "acct_team", 200, &["gpt-5.4"]).await;
    let catalog = Arc::new(service_with_catalog_cache(
        &store,
        server.uri(),
        catalog_cache(),
    ));
    catalog.synchronize().await.unwrap();
    let selector = CodexCredentialSelector::new(
        ProviderKind::new("openai").unwrap(),
        store.repository(),
        Arc::new(TestLeaseCoordinator::default()),
        Arc::new(MemorySessionAffinity::default()),
        Arc::new(MemorySessionExclusions::default()),
        catalog.clone(),
        Arc::new(CodexCredentialQuotaService::new(
            store.repository(),
            wire_profile(),
            reqwest::Client::new(),
            server.uri(),
            Arc::new(MemoryCooldownPort::new()),
        )),
        Arc::new(AccountFeedbackStats::default()),
        CodexCookiePolicy::official().unwrap(),
    );
    let trace = TraceContext::new("req_partial_catalog");
    let attempt = AttemptContext::new(
        RequestAttemptContext::new(
            ModelRequestId::new("req_partial_catalog").unwrap(),
            ClientApiKeyId::new("key_catalog").unwrap(),
        )
        .with_trace(trace.clone()),
        NonZeroU32::new(1).unwrap(),
        SystemTime::now() + Duration::from_secs(30),
        account_policy(),
        AccountAttemptContext::new(BTreeSet::new(), None, None)
            .with_account_scope(Arc::new(client_scope(&[pro.clone(), api]))),
        None,
        CancellationToken::new(),
    );
    let url = url::Url::parse(&format!("{}/codex/responses", server.uri())).unwrap();
    let request = SelectCodexCredential {
        upstream_model: "gpt-5.4",
        request_url: &url,
        attempt: &attempt,
        session_affinity_key: None,
    };
    let lease = selector
        .select(&request)
        .await
        .expect("unobserved OAuth scope remains eligible");
    assert_eq!(lease.account_id(), pro.id());
    drop(lease);
    server.reset().await;
    plan_response(&server, "acct_pro", 200, &["different-model"]).await;
    plan_response(&server, "acct_team", 200, &["gpt-5.4"]).await;
    assert!(
        catalog.refresh().await.is_err(),
        "API scope is still unavailable"
    );
    assert!(matches!(
        selector.select(&request).await,
        Err(CredentialSelectionError::NoEligibleCredential)
    ));
    let snapshot = trace.snapshot().unwrap();
    let eligibility = snapshot["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["stage"] == "account.eligibility")
        .collect::<Vec<_>>();
    assert_eq!(eligibility.len(), 2);
    assert_eq!(eligibility[0]["data"]["eligibleCount"], 1);
    assert_eq!(eligibility[1]["data"]["eligibleCount"], 0);
    assert_eq!(
        eligibility[0]["data"]["exclusions"]["catalog_unobserved"],
        1
    );
    assert_eq!(
        eligibility[1]["data"]["exclusions"]["catalog_unobserved"],
        1
    );
    assert_eq!(
        eligibility[1]["data"]["exclusions"]["model_not_supported"],
        1
    );
    assert!(
        eligibility[1]["data"]["exclusions"]["outside_scope"].is_null(),
        "out-of-scope accounts are excluded by the storage query"
    );
    assert!(
        !serde_json::to_string(&eligibility)
            .unwrap()
            .contains("acct_team")
    );
}

#[tokio::test]
async fn client_catalog_is_account_and_version_scoped_and_keeps_original_objects() {
    let store = Arc::new(MemoryAccountStore::default());
    let first = seed_account(&store, "acct_client_a").await;
    let second = seed_account(&store, "acct_client_b").await;
    let denied = second.clone().with_model_access(
        gateway_core::account::AccountModelAccess::new(
            gateway_core::account::AccountModelAccessMode::Denylist,
            vec!["gpt-native".into()],
        )
        .unwrap(),
    );
    let server = MockServer::start().await;
    for (account, _version, text) in [
        ("acct_client_a", "0.154.0", "a-original"),
        ("acct_client_b", "0.154.0", "b-original"),
    ] {
        Mock::given(method("GET")).and(path("/codex/models"))
            .and(header("authorization", format!("Bearer access-{account}")))
            .and(header("chatgpt-account-id", format!("chatgpt-{account}")))
            .and(query_param("client_version", "0.144.0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"models":[{
                "slug":"gpt-native", "display_name":"Native", "base_instructions":text,
                "future_field":{"null":null,"list":[1,true]}, "model_messages":{"new_template":text}
            }]}))).expect(1).mount(&server).await;
    }
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    for (accounts, version, text) in [
        (vec![second.clone(), first.clone()], "0.154.0", "a-original"),
        (vec![second.clone()], "0.154.0", "b-original"),
        (vec![first.clone()], "0.155.0", "a-original"),
        (vec![first], "0.154.0", "a-original"),
    ] {
        let models = service
            .client_model_catalog(&client_scope(&accounts), version)
            .await
            .expect("catalog");
        let document: serde_json::Value = serde_json::from_slice(match &models[0].content {
            gateway_core::routing::ProviderModelContent::Native(payload) => payload.body(),
            _ => panic!("expected native model"),
        })
        .expect("document");
        assert_eq!(
            document,
            serde_json::json!({
                "slug":"gpt-native", "display_name":"Native", "base_instructions":text,
                "future_field":{"null":null,"list":[1,true]}, "model_messages":{"new_template":text}
            })
        );
    }
    assert!(
        service
            .client_model_catalog(&client_scope(&[]), "0.154.0")
            .await
            .is_err()
    );
    assert!(
        service
            .client_model_catalog(&client_scope(&[denied]), "0.154.0")
            .await
            .unwrap()
            .is_empty()
    );
    server.verify().await;
}

#[tokio::test]
async fn client_catalog_coalesces_reads_and_invalidates_on_etag_expiry_and_explicit_reset() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_client_cache").await;
    let scope = client_scope(std::slice::from_ref(&account));
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(OFFICIAL_FIXTURE, "application/json")
                .set_delay(std::time::Duration::from_millis(20)),
        )
        .expect(1)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    let (first, second) = tokio::join!(
        service.client_model_catalog(&scope, "0.154.0"),
        service.client_model_catalog(&scope, "0.154.0")
    );
    assert_eq!(first.expect("first"), second.expect("second"));
    service
        .invalidate()
        .expect("reset without a routing snapshot");
    service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("after reset");
    assert!(
        service
            .observe_response_etag(&account, "catalog-new")
            .expect("ETag")
    );
    service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("after ETag");
    assert!(
        !service
            .observe_response_etag(&account, "catalog-new")
            .expect("same ETag")
    );
    service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("still cached");
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(301)).await;
    tokio::time::resume();
    service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("after TTL");
    server.verify().await;
}

#[tokio::test]
async fn client_catalog_unions_more_than_three_peers_without_leaking_outside_key_scope() {
    let store = Arc::new(MemoryAccountStore::default());
    let server = MockServer::start().await;
    let mut accounts = Vec::new();
    for index in 0..6 {
        let id = format!("acct_union_{index}");
        let account = seed_account(&store, &id).await;
        Mock::given(method("GET"))
            .and(path("/codex/models"))
            .and(header("chatgpt-account-id", format!("chatgpt-{id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "models": [{"slug":format!("model-{index}"), "display_name":format!("Model {index}")}]
            })))
            .expect(1)
            .mount(&server).await;
        if index < 5 {
            accounts.push(account);
        }
    }
    accounts.reverse();
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    let models = service
        .client_model_catalog(&client_scope(&accounts), "0.154.0")
        .await
        .unwrap();
    assert_eq!(
        models
            .iter()
            .map(|model| model.model.as_str())
            .collect::<Vec<_>>(),
        ["model-0", "model-1", "model-2", "model-3", "model-4"]
    );
    server.verify().await;
}

#[tokio::test]
async fn client_catalog_cache_does_not_survive_credential_rotation() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_client_rotate").await;
    let scope = client_scope(std::slice::from_ref(&account));
    let server = MockServer::start().await;
    for (token, text) in [
        ("access-acct_client_rotate", "old"),
        ("rotated-access", "new"),
    ] {
        Mock::given(method("GET"))
            .and(path("/codex/models"))
            .and(header("authorization", format!("Bearer {token}")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"models":[{
                    "slug":"gpt-native", "display_name":"Native", "base_instructions":text
                }]})),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    let first = service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("old");
    store
        .repository()
        .rotate_refreshed_oauth_secret(&account, secret("rotated-access"), None, None)
        .await
        .expect("rotate");
    assert!(
        service
            .client_model_catalog(&scope, "0.154.0")
            .await
            .is_err(),
        "rotated credential must not borrow old evidence"
    );
    service.refresh().await.unwrap();
    let second = service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("new");
    assert_ne!(first, second);
    server.verify().await;
}

#[tokio::test]
async fn failed_client_catalog_never_falls_back_to_an_out_of_scope_account_or_cached_profile() {
    let store = Arc::new(MemoryAccountStore::default());
    let allowed = seed_account(&store, "acct_client_allowed").await;
    seed_account(&store, "acct_client_outside").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .and(header("authorization", "Bearer access-acct_client_allowed"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    let scope = client_scope(&[allowed]);
    for _ in 0..2 {
        assert!(
            service
                .client_model_catalog(&scope, "0.154.0")
                .await
                .is_err()
        );
    }
    assert_eq!(server.received_requests().await.expect("requests").len(), 2);
    server.verify().await;
}

#[tokio::test]
async fn raw_instructions_only_change_advances_catalog_generation() {
    let store = Arc::new(MemoryAccountStore::default());
    seed_account(&store, "acct_raw_generation").await;
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/codex/models"))
        .respond_with(SequencedCatalogResponder {
            calls: Arc::new(AtomicUsize::new(0)),
            bodies: [
                br#"{"models":[{"slug":"gpt-native","display_name":"Native","model_messages":{"future":"old"}}]}"#,
                br#"{"models":[{"slug":"gpt-native","display_name":"Native","model_messages":{"future":"new"}}]}"#,
            ],
        }).expect(2).mount(&server).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service.synchronize().await.expect("initial");
    let generation = service.catalog_generation();
    service.refresh().await.expect("refresh");
    assert!(service.catalog_generation() > generation);
    server.verify().await;
}

#[tokio::test]
async fn client_versions_share_one_global_profile_catalog() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_client_bounded").await;
    let scope = client_scope(&[account]);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(OFFICIAL_FIXTURE, "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    for patch in 0..33 {
        service
            .client_model_catalog(&scope, &format!("0.154.{patch}"))
            .await
            .expect("catalog");
    }
    service
        .client_model_catalog(&scope, "0.154.32")
        .await
        .expect("newest is cached");
    service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("oldest was evicted");
    server.verify().await;
}

#[tokio::test]
async fn client_catalog_recovers_only_after_background_refresh() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_client_retry").await;
    let scope = client_scope(&[account]);
    let server = MockServer::start().await;
    let failure = Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount_as_scoped(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    assert!(
        service
            .client_model_catalog(&scope, "0.154.0")
            .await
            .is_err()
    );
    drop(failure);
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(OFFICIAL_FIXTURE, "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    assert!(
        service
            .client_model_catalog(&scope, "0.154.0")
            .await
            .is_err()
    );
    service.refresh().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    tokio::time::resume();
    service
        .client_model_catalog(&scope, "0.154.0")
        .await
        .expect("recovered after failure TTL");
    server.verify().await;
}

#[test]
fn catalog_starts_without_a_snapshot_or_generation() {
    let store = Arc::new(MemoryAccountStore::default());
    let service = service(&store);

    assert!(service.cached().expect("cache read").is_none());
    assert_eq!(service.catalog_generation().get(), 0);
}

#[test]
fn catalog_without_openai_accounts_fails_before_network_io() {
    let store = Arc::new(MemoryAccountStore::default());

    let error = block_on(service(&store).synchronize()).expect_err("empty account set");

    assert!(matches!(
        error,
        CodexCredentialCatalogError::NoEligibleCredential
    ));
}

#[tokio::test]
async fn missing_account_refresh_fails_before_network_io() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = ProviderAccountId::new("acct_missing").expect("account id");

    let error = service(&store)
        .refresh_account_catalog(&account)
        .await
        .expect_err("missing account");

    assert!(matches!(
        error,
        CodexCredentialCatalogError::NoEligibleCredential
    ));
}

#[tokio::test]
async fn disabled_account_refresh_discovers_models_with_the_pinned_account() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_disabled_models").await;
    store
        .set_enabled(account.id(), false)
        .await
        .expect("disable account");
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/json")
                .set_body_raw(
                    br#"{"models":[{"slug":"gpt-5.4","display_name":"GPT-5.4"}]}"#.to_vec(),
                    "application/json",
                ),
        )
        .expect(1)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());

    let catalog = service
        .refresh_account_catalog(account.id())
        .await
        .expect("disabled account refresh still discovers models");

    assert_eq!(catalog.models(), ["gpt-5.4"]);
    server.verify().await;
}

#[tokio::test]
async fn refreshing_one_account_does_not_replace_a_peers_cached_catalog() {
    let store = Arc::new(MemoryAccountStore::default());
    let first = seed_account(&store, "acct_catalog_a").await;
    let second = seed_account(&store, "acct_catalog_b").await;
    let server = MockServer::start().await;
    let calls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ReplacingCatalogResponder {
            calls: Arc::clone(&calls),
        })
        .expect(2)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());

    let initial = service
        .cached_or_refresh_account_catalog(&first)
        .await
        .expect("cold cache fetch");
    let cached = service
        .cached_or_refresh_account_catalog(&first)
        .await
        .expect("account cache hit");
    let refreshed = service
        .refresh_account_catalog(second.id())
        .await
        .expect("manual refresh");
    let replaced = service
        .cached_or_refresh_account_catalog(&first)
        .await
        .expect("peer cache hit");

    assert_eq!(initial.models(), ["gpt-5.4"]);
    assert_eq!(cached.models(), ["gpt-5.4"]);
    assert_eq!(refreshed.models(), ["gpt-5.5"]);
    assert_eq!(replaced.models(), ["gpt-5.4"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    server.verify().await;
}

#[tokio::test]
async fn service_tier_changes_should_replace_cached_metadata_and_advance_generation() {
    let store = Arc::new(MemoryAccountStore::default());
    seed_account(&store, "acct_service_tiers").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(SequencedCatalogResponder {
            calls: Arc::new(AtomicUsize::new(0)),
            bodies: [
                br#"{"models":[{"slug":"gpt-5.4","display_name":"GPT-5.4","service_tiers":[{"id":"priority","name":"Fast","description":"Priority processing."}]}]}"#,
                br#"{"models":[{"slug":"gpt-5.4","display_name":"GPT-5.4","service_tiers":[]}]}"#,
            ],
        })
        .expect(2)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());

    let initial = service.synchronize().await.expect("initial catalog");
    let generation = service.catalog_generation().get();
    let cached = service.synchronize().await.expect("cached catalog");
    assert_eq!(cached.models(), initial.models());
    assert_eq!(
        cached.models()[0].metadata().service_tiers(),
        [ModelServiceTier::new(
            "priority",
            "Fast",
            "Priority processing."
        )]
    );
    assert_eq!(service.catalog_generation().get(), generation);

    let refreshed = service.refresh().await.expect("updated catalog");
    assert!(refreshed.models()[0].metadata().service_tiers().is_empty());
    assert_eq!(service.catalog_generation().get(), generation + 1);
    assert_eq!(
        service
            .cached()
            .expect("cache read")
            .expect("cached snapshot")
            .models(),
        refreshed.models()
    );
}

#[tokio::test]
async fn failed_oauth_catalog_does_not_hide_healthy_peers_or_borrow_their_models() {
    let store = Arc::new(MemoryAccountStore::default());
    let failed = seed_account(&store, "acct_failed").await;
    let healthy = seed_account(&store, "acct_healthy").await;
    let server = MockServer::start().await;
    for (account, status) in [(&failed, 503), (&healthy, 200)] {
        Mock::given(method("GET"))
            .and(path("/codex/models"))
            .and(header(
                "chatgpt-account-id",
                format!("chatgpt-{}", account.id()),
            ))
            .respond_with(
                ResponseTemplate::new(status).set_body_raw(OFFICIAL_FIXTURE, "application/json"),
            )
            .expect(if status == 503 { 2 } else { 1 })
            .mount(&server)
            .await;
    }
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let _ = service.synchronize().await;
    let models = service
        .client_model_catalog(&client_scope(&[failed.clone(), healthy]), "0.154.0")
        .await
        .unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].model.as_str(), "gpt-5.4");
    let error = service
        .refresh_account_catalog(failed.id())
        .await
        .expect_err("account refresh must not use a peer");

    assert!(matches!(
        error,
        CodexCredentialCatalogError::Upstream { .. }
    ));
    server.verify().await;
}

#[tokio::test]
async fn cross_plan_presentation_drift_unions_on_the_first_seen_model() {
    let store = Arc::new(MemoryAccountStore::default());
    seed_account_with_plan(&store, "acct_union_plus", "plus").await;
    seed_account_with_plan(&store, "acct_union_pro", "pro").await;
    let server = MockServer::start().await;
    for (account, name) in [
        ("acct_union_plus", "GPT-5.4 Plus"),
        ("acct_union_pro", "GPT-5.4 Pro"),
    ] {
        Mock::given(method("GET"))
            .and(path("/codex/models"))
            .and(header("chatgpt-account-id", format!("chatgpt-{account}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "models":[{"slug":"gpt-5.4","display_name":name,"supported_in_api":true}]
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());

    let snapshot = service
        .synchronize()
        .await
        .expect("presentation drift must not wedge the union");

    assert_eq!(snapshot.models().len(), 1);
    assert_eq!(snapshot.models()[0].display_name(), "GPT-5.4 Plus");
    server.verify().await;
}

#[tokio::test]
async fn cross_plan_supported_in_api_drift_unions_on_the_first_seen_model() {
    let store = Arc::new(MemoryAccountStore::default());
    seed_account_with_plan(&store, "acct_conflict_plus", "plus").await;
    seed_account_with_plan(&store, "acct_conflict_pro", "pro").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(SequencedCatalogResponder {
            calls: Arc::new(AtomicUsize::new(0)),
            bodies: [
                br#"{"models":[{"slug":"gpt-5.4","display_name":"GPT-5.4","supported_in_api":true}]}"#,
                br#"{"models":[{"slug":"gpt-5.4","display_name":"GPT-5.4","supported_in_api":false}]}"#,
            ],
        })
        .expect(2)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());

    let snapshot = service
        .synchronize()
        .await
        .expect("supported_in_api drift must not block catalog publication");

    assert_eq!(snapshot.models().len(), 1);
    server.verify().await;
}

#[tokio::test]
async fn account_entitlements_keep_the_discovering_account_across_plans() {
    let store = Arc::new(MemoryAccountStore::default());
    let first_free = seed_account_with_plan(&store, "acct_free_a", "free").await;
    let second_free = seed_account_with_plan(&store, "acct_free_b", "free").await;
    let k12 = seed_account_with_plan(&store, "acct_k12", "k12").await;
    let server = MockServer::start().await;
    for (account, extra) in [(&first_free, false), (&second_free, true), (&k12, true)] {
        let mut models = vec![serde_json::json!({"slug":"gpt-5.4","display_name":"GPT-5.4"})];
        if extra {
            models.push(serde_json::json!({"slug":"gpt-5.6-sol","display_name":"Sol"}));
        }
        Mock::given(method("GET"))
            .and(path("/codex/models"))
            .and(header(
                "chatgpt-account-id",
                format!("chatgpt-{}", account.id()),
            ))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"models":models})),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());

    let snapshot = service.synchronize().await.expect("mixed-plan catalog");

    assert_eq!(snapshot.models().len(), 2);
    assert_eq!(
        service
            .cached_account_models(&first_free)
            .expect("first free entitlement"),
        Some(vec!["gpt-5.4".to_owned()])
    );
    assert_eq!(
        service
            .cached_account_models(&second_free)
            .expect("second free entitlement"),
        Some(vec!["gpt-5.4".to_owned(), "gpt-5.6-sol".to_owned()])
    );
    assert_eq!(
        service
            .observed_model_support(&first_free, "gpt-5.6-sol")
            .expect("free support fact"),
        Some(false)
    );
    assert_eq!(
        service
            .observed_model_support(&k12, "gpt-5.6-sol")
            .expect("K12 support fact"),
        Some(true)
    );
    let synchronized_generation = service.catalog_generation().get();
    service.invalidate().expect("invalidate mixed-plan catalog");
    assert!(
        service
            .cached()
            .expect("cache read after invalidation")
            .is_some()
    );
    assert_eq!(service.catalog_generation().get(), synchronized_generation);
    assert_eq!(
        service
            .observed_model_support(&k12, "gpt-5.6-sol")
            .expect("support fact after invalidation"),
        Some(true)
    );
    server.verify().await;
}

async fn catalog_with_etag(server: &MockServer, account: &str, tag: &str) {
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .and(header("chatgpt-account-id", format!("chatgpt-{account}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("etag", tag)
                .set_body_json(
                    serde_json::json!({"models":[{"slug":"same","display_name":"same"}]}),
                ),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn restored_account_etags_do_not_ping_pong_or_refresh_unrelated_scopes() {
    let store = Arc::new(MemoryAccountStore::default());
    let a = seed_account(&store, "acct_a").await;
    let b = seed_account(&store, "acct_b").await;
    let server = MockServer::start().await;
    catalog_with_etag(&server, "acct_a", "\"a1\"").await;
    catalog_with_etag(&server, "acct_b", "\"b1\"").await;
    let initial = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    initial.synchronize().await.unwrap();
    assert!(!initial.observe_response_etag(&a, "\"a1\"").unwrap());
    assert!(!initial.observe_response_etag(&b, "\"b1\"").unwrap());
    server.reset().await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service.restored_snapshot().await.unwrap();
    assert!(!service.wait_for_etag_refresh().await);
    let prior_b = service.read_account_catalog(&b).await.unwrap();
    let generation = service.catalog_generation();
    for _ in 0..100 {
        assert!(!service.observe_response_etag(&a, "\"a1\"").unwrap());
        assert!(!service.observe_response_etag(&b, "\"b1\"").unwrap());
    }
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(30),
            service.wait_for_etag_refresh()
        )
        .await
        .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());

    // Even a tag already known on B is new for A. A later hint must survive the first claim.
    assert!(service.observe_response_etag(&a, "\"b1\"").unwrap());
    assert!(service.wait_for_etag_refresh().await);
    assert!(!service.observe_response_etag(&a, "\"b1\"").unwrap());
    assert!(service.observe_response_etag(&a, "\"a3\"").unwrap());
    catalog_with_etag(&server, "acct_a", "\"b1\"").await;
    service.refresh().await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert_eq!(service.read_account_catalog(&b).await.unwrap(), prior_b);
    assert_eq!(service.catalog_generation(), generation);

    server.reset().await;
    catalog_with_etag(&server, "acct_a", "\"a3\"").await;
    assert!(service.wait_for_etag_refresh().await);
    service.refresh().await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert!(!service.observe_response_etag(&a, "\"a3\"").unwrap());
    assert!(!service.observe_response_etag(&b, "\"b1\"").unwrap());
    assert_eq!(service.read_account_catalog(&b).await.unwrap(), prior_b);
}

#[tokio::test]
async fn partial_etag_failure_only_retries_the_failed_account() {
    let store = Arc::new(MemoryAccountStore::default());
    let a = seed_account(&store, "acct_a").await;
    let b = seed_account(&store, "acct_b").await;
    let server = MockServer::start().await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    plan_response(&server, "acct_a", 503, &[]).await;
    catalog_with_etag(&server, "acct_b", "\"b1\"").await;
    assert!(service.observe_response_etag(&a, "\"a1\"").unwrap());
    assert!(service.observe_response_etag(&b, "\"b1\"").unwrap());
    assert!(service.wait_for_etag_refresh().await);
    assert!(service.refresh().await.is_err());
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    server.reset().await;
    assert!(!service.observe_response_etag(&b, "\"b1\"").unwrap());
    assert!(service.wait_for_etag_refresh().await);
    catalog_with_etag(&server, "acct_a", "\"a1\"").await;
    service.refresh().await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert!(!service.observe_response_etag(&a, "\"a1\"").unwrap());
}

#[tokio::test]
async fn an_unrelated_account_in_backoff_cannot_acknowledge_a_failed_etag() {
    let store = Arc::new(MemoryAccountStore::default());
    let a = seed_account(&store, "acct_a").await;
    let b = seed_account(&store, "acct_b").await;
    let server = MockServer::start().await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    catalog_with_etag(&server, "acct_a", "\"a1\"").await;
    catalog_with_etag(&server, "acct_b", "\"b1\"").await;
    service.synchronize().await.unwrap();
    server.reset().await;
    plan_response(&server, "acct_a", 503, &[]).await;
    plan_response(&server, "acct_b", 503, &[]).await;
    assert!(service.refresh().await.is_err());
    assert!(service.observe_response_etag(&a, "\"a2\"").unwrap());
    assert!(service.wait_for_etag_refresh().await);
    assert!(service.refresh().await.is_err());
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    server.reset().await;
    catalog_with_etag(&server, "acct_a", "\"a2\"").await;
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            service.wait_for_etag_refresh()
        )
        .await
        .unwrap()
    );
    service.refresh().await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert!(!service.observe_response_etag(&a, "\"a2\"").unwrap());
    assert!(!service.observe_response_etag(&b, "\"b1\"").unwrap());
}

#[tokio::test]
async fn response_etag_change_is_deduplicated_and_queued_once() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_etag").await;
    let service = service(&store);

    assert!(
        service
            .observe_response_etag(&account, "\"models-v2\"")
            .expect("new ETag")
    );
    assert!(
        !service
            .observe_response_etag(&account, "\"models-v2\"")
            .expect("duplicate ETag")
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        service.wait_for_etag_refresh(),
    )
    .await
    .expect("queued ETag refresh");
}

#[tokio::test]
async fn periodic_catalog_refresh_does_not_complete_an_etag_refresh_it_did_not_claim() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_etag").await;
    store.delete_account(account.id()).await.unwrap();
    let service = service(&store);

    assert!(
        service
            .observe_response_etag(&account, "\"models-v2\"")
            .expect("new ETag")
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        service.wait_for_etag_refresh(),
    )
    .await
    .expect("ETag daemon claims the refresh");

    assert!(matches!(
        service.refresh_catalogs().await,
        Err(CodexCredentialCatalogError::NoEligibleCredential)
    ));
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            service.wait_for_etag_refresh(),
        )
        .await
        .is_err(),
        "periodic refresh must not requeue or finish the daemon-owned ETag"
    );
}

#[tokio::test]
async fn invalid_response_etag_is_rejected_without_touching_the_catalog() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_etag").await;
    store.delete_account(account.id()).await.unwrap();
    let account = seed_account(&store, "acct_etag").await;
    let service = service(&store);

    let error = service
        .observe_response_etag(&account, "invalid\netag")
        .expect_err("invalid ETag");

    assert!(matches!(error, CodexCredentialCatalogError::InvalidEtag));
    assert!(service.cached().expect("cache read").is_none());
    assert_eq!(service.catalog_generation().get(), 0);
}

#[tokio::test]
async fn catalog_account_membership_changes_advance_generation_without_model_changes() {
    use std::collections::BTreeSet;
    let store = Arc::new(MemoryAccountStore::default());
    let first = seed_account(&store, "acct_source_a").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "models": [{"slug": "gpt-5.4", "display_name": "GPT-5.4"}]
        })))
        .expect(3)
        .mount(&server)
        .await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let initial = service.synchronize().await.unwrap();
    let generation = service.catalog_generation();
    let second = seed_account(&store, "acct_source_b").await;
    let refreshed = service.refresh().await.unwrap();
    assert_eq!(initial.models(), refreshed.models());
    assert!(service.catalog_generation() > generation);
    assert_eq!(
        initial.model_catalog_accounts()["gpt-5.4"],
        BTreeSet::from([first.id().clone()])
    );
    assert_eq!(
        refreshed.model_catalog_accounts()["gpt-5.4"],
        BTreeSet::from([first.id().clone(), second.id().clone()])
    );
}

#[tokio::test]
async fn large_native_catalog_is_shared_across_client_versions() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_catalog_bytes").await;
    let scope = client_scope(&[account]);
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/codex/models"))
        .and(query_param("client_version", "0.144.0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"models":[{
            "slug":"gpt-large", "display_name":"Large", "base_instructions":"x".repeat(33 * 1024 * 1024)
        }]}))).expect(1).mount(&server).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    service.synchronize().await.unwrap();
    for version in ["0.154.0", "0.155.0", "0.999.0"] {
        let models = service.client_model_catalog(&scope, version).await.unwrap();
        assert_eq!(models.len(), 1);
        let gateway_core::routing::ProviderModelContent::Native(document) = &models[0].content
        else {
            panic!("native catalog");
        };
        assert!(document.body().len() > 33 * 1024 * 1024);
    }
    server.verify().await;
}

#[tokio::test]
async fn api_key_catalogs_are_isolated_and_join_oauth_without_claiming_native_metadata() {
    use provider_openai::credential::ApiKeyTransport;
    let oauth = MockServer::start().await;
    let first = MockServer::start().await;
    let second = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    let oauth_account = seed_account(&store, "acct_oauth").await;
    store
        .seed_api_key("acct_first", first.uri(), ApiKeyTransport::Http)
        .await;
    store
        .seed_api_key("acct_second", second.uri(), ApiKeyTransport::Http)
        .await;
    let a = store.account("acct_first").unwrap();
    let b = store.account("acct_second").unwrap();
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            serde_json::json!({"models":[{"slug":"oauth-model","display_name":"OAuth model"}]}),
        ))
        .mount(&oauth)
        .await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"data":[{"id":"api-first"}]})),
        )
        .mount(&first)
        .await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"data":[{"id":"api-second"}]})),
        )
        .mount(&second)
        .await;
    let service = service_with_catalog_cache(&store, oauth.uri(), catalog_cache());
    service.synchronize().await.unwrap();
    assert_eq!(
        service.cached_account_models(&a).unwrap().unwrap(),
        ["api-first"]
    );
    assert_eq!(
        service.cached_account_models(&b).unwrap().unwrap(),
        ["api-second"]
    );
    let combined = service
        .client_model_catalog(&client_scope(&[oauth_account, a.clone()]), "1.0.0")
        .await
        .unwrap();
    assert_eq!(
        combined
            .iter()
            .map(|entry| entry.model.as_str())
            .collect::<Vec<_>>(),
        ["oauth-model", "api-first"]
    );
    assert!(matches!(
        combined[0].content,
        gateway_core::routing::ProviderModelContent::Native(_)
    ));
    assert!(matches!(
        combined[1].content,
        gateway_core::routing::ProviderModelContent::Adapted(_)
    ));
    first.reset().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&first)
        .await;
    service.invalidate().unwrap();
    service
        .synchronize()
        .await
        .expect("failed upstream must not hide other accounts");
    assert_eq!(
        service.cached_account_models(&b).unwrap().unwrap(),
        ["api-second"]
    );
}

#[tokio::test]
async fn api_key_catalog_accepts_namespaced_model_ids_without_inventing_capabilities() {
    use provider_openai::credential::ApiKeyTransport;
    use provider_openai::transport::CodexCatalogCapabilityEvidence;

    let upstream = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_api_key("acct_api", upstream.uri(), ApiKeyTransport::Http)
        .await;
    let ids = [
        "gpt-5.4",
        "ft:gpt-4.1-mini:example:custom:abc",
        "vendor/model",
    ];
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": ids.map(|id| serde_json::json!({"id": id}))
        })))
        .mount(&upstream)
        .await;
    let service = service_with_catalog_cache(&store, upstream.uri(), catalog_cache());
    let snapshot = service.synchronize().await.expect("standard API IDs");
    assert_eq!(
        snapshot
            .models()
            .iter()
            .map(|model| model.request_model().as_str())
            .collect::<Vec<_>>(),
        ids
    );
    for model in snapshot.models() {
        assert_eq!(
            model.capabilities().reasoning(),
            CodexCatalogCapabilityEvidence::Unknown
        );
        assert_eq!(model.limits().context_window_tokens(), None);
    }
    let account = store.account("acct_api").expect("API account");
    let models = service
        .client_model_catalog(&client_scope(&[account]), "1.0.0")
        .await
        .expect("client catalog");
    assert_eq!(
        models
            .iter()
            .map(|model| model.model.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        ids.into_iter().collect()
    );
}

#[tokio::test]
async fn api_key_catalog_rejects_invalid_ids_and_duplicates() {
    use provider_openai::credential::ApiKeyTransport;

    let upstream = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_api_key("acct_api", upstream.uri(), ApiKeyTransport::Http)
        .await;
    let service = service_with_catalog_cache(&store, upstream.uri(), catalog_cache());
    for invalid in [
        String::new(),
        "__reserved".to_owned(),
        "model\nname".to_owned(),
        " model".to_owned(),
        "x".repeat(257),
        "valid-model".to_owned(),
    ] {
        upstream.reset().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": [{"id":"valid-model"}, {"id":invalid}]
            })))
            .mount(&upstream)
            .await;
        assert!(
            service.synchronize().await.is_err(),
            "invalid entry accepted: {invalid:?}"
        );
        assert!(service.cached().expect("cache").is_none());
    }
}

#[tokio::test]
async fn api_key_catalog_does_not_replace_native_metadata_for_shared_models() {
    use gateway_core::routing::ProviderModelContent;
    use provider_openai::credential::ApiKeyTransport;

    let oauth = MockServer::start().await;
    let upstream = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    let oauth_account = seed_account(&store, "acct_oauth").await;
    Mock::given(method("GET")).and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"models":[{
            "slug":"gpt-5.4", "display_name":"Official Model", "context_window":272000,
            "input_modalities":["text","image"], "supported_reasoning_levels":[{"effort":"high"}]
        }]})))
        .mount(&oauth).await;
    let service = service_with_catalog_cache(&store, oauth.uri(), catalog_cache());
    let before = service.synchronize().await.expect("OAuth directory");
    store
        .seed_api_key("acct_api", upstream.uri(), ApiKeyTransport::Http)
        .await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"data":[{"id":"gpt-5.4"}]})),
        )
        .mount(&upstream)
        .await;
    service.invalidate().expect("invalidate");
    service.refresh().await.unwrap();
    let after = service.synchronize().await.expect("mixed directory");
    assert_eq!(
        after.models(),
        before.models(),
        "preserve the complete native model"
    );

    let api_account = store.account("acct_api").expect("API account");
    assert_eq!(
        service.cached_account_models(&api_account).unwrap(),
        service.cached_account_models(&oauth_account).unwrap()
    );
    let mixed = service
        .client_model_catalog(
            &client_scope(&[oauth_account, api_account.clone()]),
            "1.0.0",
        )
        .await
        .expect("mixed client catalog");
    assert_eq!(mixed.len(), 1);
    let ProviderModelContent::Native(payload) = &mixed[0].content else {
        panic!("native metadata expected")
    };
    assert_eq!(payload, before.models()[0].document());
    let api_only = service
        .client_model_catalog(&client_scope(&[api_account]), "1.0.0")
        .await
        .expect("API client catalog");
    assert!(matches!(
        api_only[0].content,
        ProviderModelContent::Adapted(_)
    ));
}

#[tokio::test]
async fn slow_api_key_catalogs_share_a_deadline_and_preserve_healthy_catalogs() {
    use provider_openai::credential::ApiKeyTransport;
    use std::time::Duration;

    let upstream = MockServer::start().await;
    let store = Arc::new(MemoryAccountStore::default());
    let mut accounts = vec![seed_account(&store, "acct_oauth").await];
    Mock::given(method("GET"))
        .and(path("/codex/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            serde_json::json!({"models":[{"slug":"oauth-model","display_name":"OAuth model"}]}),
        ))
        .mount(&upstream)
        .await;
    Mock::given(method("GET"))
        .and(path("/fast/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"data":[{"id":"api-model"}]})),
        )
        .mount(&upstream)
        .await;
    Mock::given(method("GET"))
        .and(path("/slow/models"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"data":[{"id":"slow-model"}]}))
                .set_delay(Duration::from_secs(60)),
        )
        .mount(&upstream)
        .await;
    store
        .seed_api_key(
            "acct_fast",
            format!("{}/fast", upstream.uri()),
            ApiKeyTransport::Http,
        )
        .await;
    accounts.push(store.account("acct_fast").expect("fast API account"));
    let service = service_with_catalog_cache(&store, upstream.uri(), catalog_cache());
    service.synchronize().await.unwrap();
    for index in 0..6 {
        let id = format!("acct_slow_{index}");
        store
            .seed_api_key(
                &id,
                format!("{}/slow", upstream.uri()),
                ApiKeyTransport::Http,
            )
            .await;
        accounts.push(store.account(&id).expect("slow API account"));
    }
    let scope = client_scope(&accounts);
    let slow_id = ProviderAccountId::new("acct_slow_0").expect("account ID");
    let (client, refresh) = tokio::time::timeout(Duration::from_secs(35), async {
        tokio::join!(
            service.client_model_catalog(&scope, "1.0.0"),
            service.refresh_account_catalog(&slow_id)
        )
    })
    .await
    .expect("catalog deadline must bound both client reads and account refreshes");
    let models = client.expect("healthy catalogs remain available");
    assert_eq!(
        models
            .iter()
            .map(|model| model.model.as_str())
            .collect::<Vec<_>>(),
        ["oauth-model", "api-model"]
    );
    assert!(matches!(
        refresh,
        Err(CodexCredentialCatalogError::Upstream { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn manual_refresh_deadline_includes_waiting_for_the_catalog_lock() {
    use std::time::Duration;

    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_queued").await;
    let started = Arc::new(tokio::sync::Notify::new());
    let hook_started = started.clone();
    store.on_credential_load(Arc::new(move |_, _, _| {
        let started = hook_started.clone();
        Box::pin(async move {
            started.notify_one();
            std::future::pending().await
        })
    }));

    let service = service(&store);
    let first_service = service.clone();
    let first_id = account.id().clone();
    let first = tokio::spawn(async move { first_service.refresh_account_catalog(&first_id).await });
    started.notified().await;

    let queued_at = tokio::time::Instant::now();
    let result = service.refresh_account_catalog(account.id()).await;
    assert!(matches!(
        result,
        Err(CodexCredentialCatalogError::Upstream { .. })
    ));
    assert!(queued_at.elapsed() < Duration::from_secs(31));
    assert!(first.await.unwrap().is_err());
}

#[tokio::test]
async fn catalog_restore_is_network_free_and_fenced_by_current_credential() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_restore").await;
    let scope = client_scope(std::slice::from_ref(&account));
    let server = MockServer::start().await;
    plan_response(&server, "acct_restore", 200, &["gpt-observed"]).await;
    let initial = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    initial.synchronize().await.unwrap();
    server.reset().await;
    let restarted = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    let catalog = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        restarted.client_model_catalog(&scope, "client-version-is-not-global-profile"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(catalog[0].model.as_str(), "gpt-observed");
    assert_eq!(
        restarted
            .observed_model_support(&account, "not-listed")
            .unwrap(),
        Some(false)
    );
    restarted.invalidate().unwrap();
    assert_eq!(
        restarted
            .observed_model_support(&account, "not-listed")
            .unwrap(),
        Some(false),
        "unchanged accounts retain explicit exclusions during refresh"
    );
    restarted.refresh_catalogs().await.unwrap();
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "fresh restored scopes need no fetch"
    );
    store
        .repository()
        .rotate_refreshed_oauth_secret(&account, secret("new-token"), None, None)
        .await
        .unwrap();
    let rotated = store.account("acct_restore").unwrap();
    assert_eq!(
        restarted
            .observed_model_support(&rotated, "gpt-observed")
            .unwrap(),
        None
    );
    let restarted = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    assert!(
        restarted
            .client_model_catalog(&scope, "anything")
            .await
            .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_cold_catalog_is_unobserved_until_an_explicit_or_background_refresh() {
    let store = Arc::new(MemoryAccountStore::default());
    let account = seed_account(&store, "acct_cold").await;
    let server = MockServer::start().await;
    plan_response(&server, "acct_cold", 200, &["gpt-observed"]).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    assert!(matches!(
        service.restored_snapshot().await,
        Err(CodexCredentialCatalogError::NoEligibleCredential)
    ));
    assert!(service.cached().unwrap().is_none());
    assert!(
        service
            .read_account_catalog(&account)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        service
            .observed_model_support(&account, "gpt-observed")
            .unwrap(),
        None
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    service.refresh_account_catalog(account.id()).await.unwrap();
    assert_eq!(
        service
            .observed_model_support(&account, "gpt-observed")
            .unwrap(),
        Some(true)
    );
    assert_eq!(
        service
            .observed_model_support(&account, "gpt-denied")
            .unwrap(),
        Some(false)
    );
}

#[tokio::test]
async fn failed_catalog_scope_backs_off_before_retrying() {
    let store = Arc::new(MemoryAccountStore::default());
    seed_account_with_plan(&store, "acct_backoff", "pro").await;
    let server = MockServer::start().await;
    plan_response(&server, "acct_backoff", 503, &[]).await;
    let service = service_with_catalog_cache(&store, server.uri(), catalog_cache());
    assert!(service.refresh_catalogs().await.is_err());
    let after_first = server.received_requests().await.unwrap().len();
    // 同一作用域在退避窗口内不再发起上游请求
    let _ = service.refresh_catalogs().await;
    assert_eq!(server.received_requests().await.unwrap().len(), after_first);
}
