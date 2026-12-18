use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, TimeZone as _, Utc};
use futures::{StreamExt, future::BoxFuture};
use gateway_admin::model::accounts::AccountRecord;
use gateway_admin::model::observability::{
    CurrencyCost, DesktopReleaseStatus, ProviderBillingInput,
};
use gateway_admin::model::provider_credentials::{
    AuthorizationMutationTarget, AuthorizationOwnerBinding, CompleteAuthorization,
    ConsumeProviderResetCredit, PendingAuthorizationMutation, PrepareCredentialImport,
    PrepareCredentialRefresh, PrepareCredentialRotation, ProviderDocument,
    ProviderExportCredentialInput, ProviderQuotaReadRequest, ProviderQuotaRequest,
    ProviderQuotaWindowRole, QuotaLocalUsageAttribution,
};
use gateway_admin::model::{MutationActor, MutationContext, Revision};
use gateway_admin::ports::provider::ProviderAdminErrorKind;
use gateway_core::account::{
    CredentialRevision, CredentialState, OpaqueProviderData, ProviderAccount, ProviderAccountId,
    ProviderAccountStore, QuotaAccessChange, QuotaEvidence, QuotaObservation, QuotaState,
};
use gateway_core::engine::provider::ProviderRequest;
use gateway_core::engine::{
    AccountAttemptContext, AttemptContext, ModelRequestId, RequestAttemptContext,
};
use gateway_core::lifecycle::CancellationToken;
use gateway_core::operation::{GenerateRequest, Operation, ProtocolPayload};
use gateway_core::policy::ClientApiKeyId;
use gateway_core::provider_ports::{
    NewOAuthPendingFlow, OAuthPendingClaimOutcome, OAuthPendingConsumeOutcome,
    OAuthPendingFlowPort, OAuthPendingPutOutcome, OAuthPendingReleaseOutcome,
    ProviderArtifactProfile, ProviderArtifactProfileCachePort, ProviderCatalogCacheKey,
    ProviderCatalogCachePort, ProviderCooldown, ProviderCooldownPort, ProviderCooldownScope,
    ProviderCredentialState, ProviderCredentialStatePort, ProviderRefreshPolicy,
    ProviderRuntimePolicyPort, ProviderScopedCooldown, ProviderStoreError, ProviderStorePorts,
};
use gateway_core::routing::{
    ClientRoutingScope, ConfigRevision, FrozenAccountScope, ModelCapabilities, ProviderKind,
    ProviderModel, PublicModelId, RoutingContext, RuntimeAccount, RuntimeAccountDirectory,
    RuntimeSnapshot, UpstreamModelId,
};
use gateway_core::task::{WorkerContribution, WorkerKind, WorkerRunnable};
use provider_openai::config::{CodexWireProfileConfig, OpenAiConfig};
use provider_openai::credential::{CodexCredentialCodec, ImportCodexOAuthCredential};
use provider_openai::transport::profile::APPCAST_POLL_INTERVAL;
use secrecy::SecretString;
use serde_json::{Map, Value, json};
use tempfile::TempDir;
use url::Url;
use uuid::Uuid;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::support::{
    MemoryAccountStore, MemorySessionAffinity, MemorySessionExclusions, TestLeaseCoordinator,
    account_policy, profile, secret,
};

const COMPLETED_SESSION_SSE: &str = concat!(
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_initialized_session\",\"model\":\"gpt-5.4\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n"
);

#[tokio::test]
async fn openai_bundle_exposes_one_core_provider_and_drains_worker_contributions_once() {
    let config = valid_config();
    let mut bundle = provider_openai::initialize(config.config.clone(), provider_ports())
        .await
        .expect("OpenAI bundle");

    assert_eq!(bundle.core_provider().name(), "openai");
    assert_eq!(bundle.admin_provider().provider_kind().as_str(), "openai");
    assert!(bundle.turn_state_service().is_none());
    let contributions = bundle.take_worker_contributions();
    assert_eq!(contributions.len(), 5);
    assert!(contributions.iter().all(|item| !matches!(
        item,
        WorkerContribution::Registration(registration)
            if registration.id.owner() == "openai-turn-state"
    )));
    assert!(
        contributions
            .iter()
            .any(|item| item.kind() == WorkerKind::OAuthRefresh)
    );
    assert!(
        contributions
            .iter()
            .any(|item| item.kind() == WorkerKind::QuotaCatalogHealth)
    );
    let release_worker = contributions
        .iter()
        .find_map(|contribution| match contribution {
            WorkerContribution::Registration(registration)
                if registration.id.owner() == "openai-desktop-release" =>
            {
                Some(registration)
            }
            WorkerContribution::Registration(_) | WorkerContribution::Disabled { .. } => None,
        })
        .expect("Desktop release worker");
    assert_eq!(release_worker.id.kind(), WorkerKind::QuotaCatalogHealth);
    let WorkerRunnable::Scheduled { schedule, .. } = &release_worker.runnable else {
        panic!("Desktop release worker must be scheduled");
    };
    assert_eq!(schedule.interval(), APPCAST_POLL_INTERVAL);
    for (owner, interval) in [
        ("openai", Duration::from_secs(30)),
        (
            "openai-model-catalog",
            config.config.quota_refresh_policy().interval(),
        ),
    ] {
        let schedule = contributions
            .iter()
            .find_map(|contribution| match contribution {
                WorkerContribution::Registration(registration)
                    if registration.id.kind() == WorkerKind::QuotaCatalogHealth
                        && registration.id.owner() == owner =>
                {
                    match &registration.runnable {
                        WorkerRunnable::Scheduled { schedule, .. } => Some(schedule),
                        WorkerRunnable::Daemon { .. } => None,
                    }
                }
                _ => None,
            })
            .expect("quota/catalog scheduled worker");
        assert_eq!(schedule.interval(), interval, "{owner}");
    }
    assert!(contributions.iter().any(|contribution| {
        matches!(
            contribution,
            WorkerContribution::Registration(registration)
                if registration.id.owner() == "openai-model-etag"
                    && matches!(&registration.runnable, WorkerRunnable::Daemon { .. })
        )
    }));
    assert!(bundle.take_worker_contributions().is_empty());
}

#[tokio::test]
async fn initialized_provider_keeps_thread_spawn_transport_conversations_distinct() {
    let account_id = "acct_initialized_thread_spawn";
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: account_id.to_owned(),
            name: account_id.to_owned(),
            secret: secret("at-initialized-thread-spawn"),
            verified_account: profile("chatgpt-initialized-thread-spawn"),
            next_refresh_at: Some(Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/codex/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(COMPLETED_SESSION_SSE),
        )
        .expect(2)
        .mount(&server)
        .await;
    let mut config = valid_config();
    config.config.api.base_url = server.uri();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(store, Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("initialized OpenAI provider");
    let provider = bundle.core_provider();
    let thread_spawn = r#"{"subagent_kind":"thread_spawn"}"#;
    let mut conversation_ids = Vec::new();

    for (request_id, thread_id) in [
        ("req_initialized_thread_spawn_first", "child-one"),
        ("req_initialized_thread_spawn_second", "child-two"),
    ] {
        let payload = ProtocolPayload::json_object(
            "openai",
            Map::from_iter([
                ("model".to_owned(), json!("gpt-5.4")),
                ("input".to_owned(), json!("child task")),
                ("session_id".to_owned(), json!("parent-session")),
                ("thread_id".to_owned(), json!(thread_id)),
                ("turnMetadata".to_owned(), json!(thread_spawn)),
            ]),
        )
        .expect("OpenAI payload")
        .with_context(Map::from_iter([("use_websocket".to_owned(), json!(false))]));
        let operation = Operation::Generate(GenerateRequest::from_protocol_payload(payload));
        let mut stream = provider
            .execute(
                initialized_provider_request(operation, account_id),
                initialized_attempt_context(request_id, account_id),
            )
            .await
            .expect("prepare child provider stream");
        let mut conversation_id = None;
        while let Some(event) = stream.next().await {
            let event = event.expect("child provider response");
            if let Some(update) = event.session_update() {
                conversation_id = update
                    .payload()
                    .get("conversation_id")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
            }
        }
        conversation_ids.push(conversation_id.expect("child transport conversation id"));
    }

    assert_ne!(conversation_ids[0], conversation_ids[1]);
}

#[tokio::test]
async fn openai_admin_provider_exposes_live_wire_profile_and_validated_billing() {
    let config = valid_config();
    let bundle = provider_openai::initialize(config.config.clone(), provider_ports())
        .await
        .expect("OpenAI bundle");
    let admin = bundle.admin_provider();
    let profile = admin.dashboard_wire_profile().expect("wire profile");
    assert_eq!(profile.version, "0.102.0");
    assert_eq!(profile.build, None);
    assert_eq!(profile.target.os_type, "Mac OS");
    assert_eq!(profile.target.os_version, "15.5.0");
    assert_eq!(
        profile.user_agent,
        "Codex Desktop/0.102.0 (Mac OS 15.5.0; arm64) xterm-256color (Codex Desktop; 1.2026.190)"
    );
    assert_eq!(
        profile
            .attributes
            .iter()
            .find(|attribute| attribute.label == "客户端标识")
            .map(|attribute| attribute.value.as_str()),
        Some("Codex Desktop; 1.2026.190")
    );
    assert_eq!(
        profile.release.as_ref().map(|release| release.status),
        Some(DesktopReleaseStatus::Unchecked)
    );
    let billing = admin
        .calculated_billing(&ProviderBillingInput {
            upstream_model_id: "gpt-4o".to_owned(),
            service_tier: None,
            input_tokens: Some(1_000_000),
            output_tokens: Some(0),
            cached_tokens: Some(0),
            cache_write_tokens: Some(0),
            total: CurrencyCost {
                currency: "USD".to_owned(),
                amount: "2.5".parse().expect("amount"),
            },
        })
        .expect("billing")
        .expect("known pricing");
    assert_eq!(billing.total_amount.amount.as_str(), "2.5");
    assert_eq!(billing.input_price_per_million.amount.as_str(), "2.5");

    let fast_billing = admin
        .calculated_billing(&ProviderBillingInput {
            upstream_model_id: "gpt-4o".to_owned(),
            service_tier: Some("priority".to_owned()),
            input_tokens: Some(1_000_000),
            output_tokens: Some(0),
            cached_tokens: Some(0),
            cache_write_tokens: Some(0),
            total: CurrencyCost {
                currency: "USD".to_owned(),
                amount: "5".parse().expect("fast amount"),
            },
        })
        .expect("fast billing")
        .expect("known fast pricing");
    assert_eq!(fast_billing.service_tier.as_deref(), Some("priority"));
    assert_eq!(fast_billing.multiplier_percent, 200);
    assert_eq!(fast_billing.standard_amount.amount.as_str(), "2.5");
    assert_eq!(fast_billing.total_amount.amount.as_str(), "5");
}

#[tokio::test]
async fn reset_credit_success_with_invalid_body_should_remain_an_unknown_consume_result() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/codex/rate-limit-reset-credits/consume"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    let (bundle, account_id, _config) = reset_credit_admin(&server).await;

    let error = bundle
        .admin_provider()
        .consume_reset_credit(reset_credit_command(account_id))
        .await
        .expect_err("invalid success body must be ambiguous");

    assert_eq!(error.kind(), ProviderAdminErrorKind::Ambiguous);
    assert_eq!(
        error.message(),
        Some(
            "OpenAI reset-credit consume result is unknown; refresh the credit list before retrying"
        )
    );
}

#[tokio::test]
async fn reset_credit_explicit_http_rejection_should_preserve_the_raw_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/codex/rate-limit-reset-credits/consume"))
        .respond_with(ResponseTemplate::new(409).set_body_raw(
            r#"{"code":"other_rejection","detail":"window is fresh"}"#,
            "application/json",
        ))
        .expect(1)
        .mount(&server)
        .await;
    let (bundle, account_id, _config) = reset_credit_admin(&server).await;

    let error = bundle
        .admin_provider()
        .consume_reset_credit(reset_credit_command(account_id))
        .await
        .expect_err("explicit upstream rejection");

    assert_eq!(error.kind(), ProviderAdminErrorKind::BadGateway);
    assert_eq!(
        error.message(),
        Some(
            r#"OpenAI reset-credit upstream returned HTTP 409: {"code":"other_rejection","detail":"window is fresh"}"#
        )
    );
    let debug = format!("{error:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains("window is fresh"));
}

#[tokio::test]
async fn reset_credit_explicit_nothing_to_reset_is_a_confirmed_non_consumption() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/codex/rate-limit-reset-credits/consume"))
        .respond_with(ResponseTemplate::new(409).set_body_raw(
            r#"{"code":"nothing_to_reset","detail":"window is fresh"}"#,
            "application/json",
        ))
        .expect(1)
        .mount(&server)
        .await;
    let (bundle, account_id, _config) = reset_credit_admin(&server).await;

    let result = bundle
        .admin_provider()
        .consume_reset_credit(reset_credit_command(account_id))
        .await
        .unwrap();
    assert_eq!(result.code, "nothing_to_reset");
    assert!(result.credit.is_none());
}

#[tokio::test]
async fn openai_core_provider_projects_codex_request_observation_without_routing_side_effects() {
    let config = valid_config();
    let bundle = provider_openai::initialize(config.config.clone(), provider_ports())
        .await
        .expect("OpenAI bundle");
    let payload = ProtocolPayload::json_object(
        "openai",
        Map::from_iter([
            ("model".to_owned(), json!("gpt-5.4")),
            ("input".to_owned(), json!("summarize")),
            ("reasoning".to_owned(), json!({"effort": "high"})),
        ]),
    )
    .expect("OpenAI payload")
    .with_context(Map::from_iter([(
        "turn_metadata".to_owned(),
        json!(r#"{"request_kind":"compaction","subagent_kind":"review","reasoning_effort":"persistent"}"#),
    )]));
    let operation = Operation::Generate(GenerateRequest::from_protocol_payload(payload));

    let client_key_id = ClientApiKeyId::new("key_openai_admin_observation").expect("client key");
    let observation = bundle
        .core_provider()
        .request_observation(&operation, &client_key_id);

    assert_eq!(observation.request_kind.as_deref(), Some("compaction"));
    assert_eq!(observation.subagent_kind.as_deref(), Some("review"));
    assert_eq!(observation.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(observation.reasoning_preset, None);
    assert!(observation.compact);
}

#[tokio::test]
async fn openai_admin_provider_persists_the_full_pending_envelope_and_binds_owner() {
    let pending = Arc::new(TestOAuthPending::default());
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(
            Arc::new(MemoryAccountStore::default()),
            Arc::clone(&pending),
        ),
    )
    .await
    .expect("OpenAI bundle");
    let start_context = MutationContext {
        actor: MutationActor::AdminSession {
            admin_user_id: "admin-owner".to_owned(),
        },
        request_id: "request-start".to_owned(),
    };
    let started = bundle
        .admin_provider()
        .start_authorization(PendingAuthorizationMutation::new(
            ProviderKind::new("openai").expect("provider"),
            AuthorizationMutationTarget::Create {
                name: "OAuth account".to_owned(),
            },
            AuthorizationOwnerBinding::from_context(&start_context),
        ))
        .await
        .expect("start authorization");
    {
        let values = pending.values.lock().expect("OAuth pending");
        let (_, payload, _, _) = values.values().next().expect("stored pending");
        let mutation = payload
            .expose_to_provider()
            .get("mutation")
            .and_then(Value::as_object)
            .expect("pending mutation");
        assert!(
            payload
                .expose_to_provider()
                .get("reauthorization_credential_revision")
                .is_none()
        );
        assert!(
            payload
                .expose_to_provider()
                .get("installation_id")
                .and_then(Value::as_str)
                .and_then(|value| uuid::Uuid::parse_str(value).ok())
                .is_some_and(|value| value.get_version_num() == 4)
        );
        assert_eq!(
            mutation.get("schema_version").and_then(Value::as_u64),
            Some(3)
        );
        assert!(mutation.get("expected_config_revision").is_none());
        assert!(
            mutation
                .get("target")
                .and_then(Value::as_object)
                .is_some_and(|target| target.get("expected_credential_revision").is_none())
        );
        assert_eq!(
            mutation.get("started_request_id").and_then(Value::as_str),
            Some("request-start")
        );
    }
    let error = bundle
        .admin_provider()
        .complete_authorization(CompleteAuthorization {
            settings: None,
            context: MutationContext {
                actor: MutationActor::AdminSession {
                    admin_user_id: "different-owner".to_owned(),
                },
                request_id: "request-complete".to_owned(),
            },
            flow_id: started.flow_id,
            callback_url: "http://localhost:1455/auth/callback?code=unused&state=unused".to_owned(),
        })
        .await
        .expect_err("wrong owner");
    assert_eq!(error.kind(), ProviderAdminErrorKind::NotFound);
    assert_eq!(pending.values.lock().expect("OAuth pending").len(), 1);
}

#[tokio::test]
async fn openai_reauthorization_pending_payload_reuses_the_account_installation_id() {
    let accounts = Arc::new(MemoryAccountStore::default());
    accounts
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_pending_reauth".to_owned(),
            name: "pending reauthorization".to_owned(),
            secret: secret("pending-reauth-access"),
            verified_account: profile("chatgpt-pending-reauth"),
            next_refresh_at: Some(Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let account_id = ProviderAccountId::new("acct_pending_reauth").expect("account id");
    let existing = accounts
        .load_current_credential(&account_id)
        .await
        .expect("seeded credential");
    let expected_installation_id = CodexCredentialCodec::decode(&existing.credential)
        .expect("decode seeded credential")
        .installation_id;
    let pending = Arc::new(TestOAuthPending::default());
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(accounts, Arc::clone(&pending)),
    )
    .await
    .expect("OpenAI bundle");
    let context = MutationContext {
        actor: MutationActor::AdminApiKey,
        request_id: "request-pending-reauth".to_owned(),
    };

    bundle
        .admin_provider()
        .start_authorization(PendingAuthorizationMutation::new(
            ProviderKind::new("openai").expect("provider"),
            AuthorizationMutationTarget::Reauthorize { account_id },
            AuthorizationOwnerBinding::from_context(&context),
        ))
        .await
        .expect("start reauthorization");

    let values = pending.values.lock().expect("OAuth pending");
    let (_, payload, _, _) = values.values().next().expect("stored pending");
    let document = payload.expose_to_provider();
    let mutation = document
        .get("mutation")
        .and_then(Value::as_object)
        .expect("pending mutation");
    let target = mutation
        .get("target")
        .and_then(Value::as_object)
        .expect("pending target");
    assert_eq!(
        mutation.get("schema_version").and_then(Value::as_u64),
        Some(3)
    );
    assert_eq!(
        document
            .get("reauthorization_account_id")
            .and_then(Value::as_str),
        Some("acct_pending_reauth")
    );
    assert_eq!(
        document.get("installation_id").and_then(Value::as_str),
        Some(expected_installation_id.as_str())
    );
    assert!(
        document
            .get("reauthorization_credential_revision")
            .is_none()
    );
    assert_eq!(
        target.get("kind").and_then(Value::as_str),
        Some("reauthorize")
    );
    assert_eq!(
        target.get("account_id").and_then(Value::as_str),
        Some("acct_pending_reauth")
    );
    assert!(target.get("expected_credential_revision").is_none());
}

/// Provider 管理边界的重新授权身份校验：即使底层 token exchange 成功，身份不一致
/// 也必须以 `Conflict` + 静态公开文案失败，且不得泄漏上游身份或令牌。
#[tokio::test]
async fn openai_reauthorization_with_a_different_upstream_identity_is_rejected() {
    let server = MockServer::start().await;
    let id_token = {
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "email": "other-account@example.com",
                "https://api.openai.com/auth": {
                    "chatgpt_user_id": "chatgpt-other-user",
                    "chatgpt_account_id": "other-workspace-id"
                }
            }))
            .expect("payload JSON"),
        );
        format!("unverified-header.{payload}.unverified-signature")
    };
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "mismatched-access",
            "refresh_token": "mismatched-refresh",
            "id_token": id_token
        })))
        .expect(1)
        .mount(&server)
        .await;

    let accounts = Arc::new(MemoryAccountStore::default());
    accounts
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_admin_identity".to_owned(),
            name: "admin identity".to_owned(),
            secret: secret("admin-identity-access"),
            verified_account: profile("chatgpt-admin-identity"),
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let before = accounts
        .load_current_credential(
            &ProviderAccountId::new("acct_admin_identity").expect("account id"),
        )
        .await
        .expect("seeded credential");
    let account_id = ProviderAccountId::new("acct_admin_identity").expect("account id");

    let mut config = valid_config();
    config.config.auth.oauth_token_endpoint = format!("{}/oauth/token", server.uri());
    let pending = Arc::new(TestOAuthPending::default());
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(Arc::clone(&accounts), Arc::clone(&pending)),
    )
    .await
    .expect("OpenAI bundle");
    let context = MutationContext {
        actor: MutationActor::AdminApiKey,
        request_id: "request-identity-mismatch".to_owned(),
    };
    let started = bundle
        .admin_provider()
        .start_authorization(PendingAuthorizationMutation::new(
            ProviderKind::new("openai").expect("provider"),
            AuthorizationMutationTarget::Reauthorize {
                account_id: account_id.clone(),
            },
            AuthorizationOwnerBinding::from_context(&context),
        ))
        .await
        .expect("start reauthorization");
    let state = Url::parse(&started.authorization_url)
        .expect("authorization URL")
        .query_pairs()
        .find_map(|(key, value)| (key == "authorize_url").then(|| value.into_owned()))
        .and_then(|inner| Url::parse(&inner).ok())
        .and_then(|inner| {
            inner
                .query_pairs()
                .find_map(|(key, value)| (key == "state").then(|| value.into_owned()))
        })
        .expect("state parameter");

    let error = bundle
        .admin_provider()
        .complete_authorization(CompleteAuthorization {
            settings: None,
            context,
            flow_id: started.flow_id,
            callback_url: format!(
                "http://localhost:1455/auth/callback?code=code-from-browser&state={state}"
            ),
        })
        .await
        .expect_err("a different upstream identity must be rejected");

    assert_eq!(error.kind(), ProviderAdminErrorKind::Conflict);
    assert_eq!(
        error.public_message(),
        Some(
            "所选 ChatGPT 账号与账号记录不一致，无法完成授权：请改为新建账号并重新授权，不要重复提交本次回调"
        )
    );
    assert!(!format!("{error:?}").contains("chatgpt-other-user"));
    assert!(!format!("{error:?}").contains("mismatched-access"));
    let after = accounts
        .load_current_credential(&account_id)
        .await
        .expect("credential after rejection");
    assert_eq!(
        after.account.upstream_user_id(),
        before.account.upstream_user_id()
    );
    assert_eq!(
        after.account.upstream_account_id(),
        before.account.upstream_account_id()
    );
    assert_eq!(after.credential, before.credential);
}

#[tokio::test]
async fn openai_admin_provider_projects_cached_quota_models_and_canonical_export() {
    let store = Arc::new(MemoryAccountStore::default());
    let mut oauth_secret = secret("admin-projection-access");
    oauth_secret.id_token = Some(SecretString::from("header.id-token.signature"));
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_admin_projection".to_owned(),
            name: "admin projection".to_owned(),
            secret: oauth_secret,
            verified_account: profile("chatgpt-admin-projection"),
            next_refresh_at: Some(chrono::Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let account = store
        .account("acct_admin_projection")
        .expect("stored account");
    let record = account_record(&account);
    let config = valid_config();
    let catalog_cache = Arc::new(TestCatalogCache::default());
    catalog_cache.seed(
        provider_openai::credential::CodexCatalogScope::for_account(&account)
            .unwrap()
            .as_str(),
        ["gpt-5.4"],
    );
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with_catalog(
            Arc::clone(&store),
            Arc::new(TestOAuthPending::default()),
            catalog_cache,
        ),
    )
    .await
    .expect("OpenAI bundle");
    let admin = bundle.admin_provider();

    let operation = admin
        .connection_test_operation(
            &UpstreamModelId::new("gpt-5.4").expect("upstream model"),
            "Reply with exactly OK.",
        )
        .expect("connection test operation");
    let Operation::Generate(request) = operation else {
        panic!("connection test must be a generate operation");
    };
    let encoded = provider_openai::encode_generate_request(&request, "gpt-5.4")
        .expect("official OpenAI request");
    assert_eq!(
        encoded.body().get("model").and_then(Value::as_str),
        Some("gpt-5.4")
    );
    assert_eq!(
        encoded.body().get("stream").and_then(Value::as_bool),
        Some(true)
    );

    let account_id = account.id().clone();
    let quota = admin
        .quota(ProviderQuotaRequest {
            account_id: account_id.clone(),
            refresh: false,
            rolling_usage: None,
        })
        .await
        .expect("cached quota");
    assert!(quota.windows.is_empty());
    let models = admin
        .models(&account_id, false)
        .await
        .expect("cached models");
    assert_eq!(models.models[0].id.as_str(), "gpt-5.4");
    let loaded = store
        .load_credential(account.id(), account.revision())
        .await
        .expect("loaded credential");
    let exported = admin
        .export_credentials(vec![ProviderExportCredentialInput {
            account: record,
            provider_material: ProviderDocument::new(OpaqueProviderData::new(
                loaded.credential.into_inner(),
            )),
        }])
        .await
        .expect("canonical export");
    assert_eq!(exported.account_ids, vec![account_id]);
    let document = exported.document.expose_to_provider().expose_to_provider();
    assert_eq!(
        document.get("sourceFormat").and_then(Value::as_str),
        Some("cpr")
    );
    let exported_account = document
        .get("accounts")
        .and_then(Value::as_array)
        .and_then(|accounts| accounts.first())
        .expect("exported OAuth account");
    assert_eq!(
        exported_account.get("accessToken").and_then(Value::as_str),
        Some("admin-projection-access")
    );
    assert_eq!(
        exported_account.get("idToken").and_then(Value::as_str),
        Some("header.id-token.signature")
    );
    assert!(exported_account.get("token").is_none());
}

#[tokio::test]
async fn manual_token_refresh_preserves_profile_at_commit() {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_manual_plan".to_owned(),
            name: "manual plan".to_owned(),
            secret: secret("manual-plan-token"),
            verified_account: profile("chatgpt-manual-plan"),
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let account = store.account("acct_manual_plan").unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "new-access-token", "expires_in": 3600
        })))
        .expect(1)
        .mount(&server)
        .await;
    let mut config = valid_config();
    config.config.auth.oauth_token_endpoint = format!("{}/oauth/token", server.uri());
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with_leases(
            store.clone(),
            Arc::new(TestOAuthPending::default()),
            Arc::new(TestCatalogCache::default()),
            Arc::new(ManualRefreshLeases),
        ),
    )
    .await
    .unwrap();
    let prepared = bundle
        .admin_provider()
        .prepare_refresh(PrepareCredentialRefresh {
            account: account_record(&account),
        })
        .await
        .unwrap();
    assert!(prepared.facts().preserve_profile);
    // 准备只交换 Token，不提前改写账号资料或凭据版本。
    assert_eq!(store.account("acct_manual_plan").unwrap(), account);
}

#[tokio::test]
async fn openai_admin_quota_refresh_updates_the_account_plan() {
    let store = Arc::new(MemoryAccountStore::default());
    let mut verified_account = profile("chatgpt-upgraded-plan");
    verified_account.plan_type = Some("plus".to_owned());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_upgraded_plan".to_owned(),
            name: "upgraded plan".to_owned(),
            secret: secret("upgraded-plan-test-token"),
            verified_account,
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let account = store.account("acct_upgraded_plan").unwrap();
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/api/codex/usage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "plan_type": "pro", "rate_limit": {"allowed": true, "primary_window": {"used_percent": 1}}
        })))
        .expect(1).mount(&server).await;
    let mut config = valid_config();
    config.config.api.base_url = server.uri();
    let bundle = provider_openai::initialize(
        config.config,
        provider_ports_with(store.clone(), Arc::new(TestOAuthPending::default())),
    )
    .await
    .unwrap();
    for refresh in [true, false] {
        let quota = bundle
            .admin_provider()
            .quota(ProviderQuotaRequest {
                account_id: account.id().clone(),
                refresh,
                rolling_usage: None,
            })
            .await
            .unwrap();
        assert_eq!(quota.plan_type.as_deref(), Some("pro"));
        assert_eq!(
            store.account("acct_upgraded_plan").unwrap().plan_type(),
            Some("pro")
        );
    }
}

#[tokio::test]
async fn openai_admin_projects_free_plan_from_cached_quota_when_account_claims_omit_it() {
    let store = Arc::new(MemoryAccountStore::default());
    let mut verified_account = profile("chatgpt-free-plan");
    verified_account.plan_type = None;
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_free_plan".to_owned(),
            name: "free plan".to_owned(),
            secret: secret("free-plan-test-token"),
            verified_account,
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let account = store.account("acct_free_plan").expect("stored account");
    let observed_at = SystemTime::now();
    store
        .compare_and_swap_quota(QuotaObservation {
            plan_type: None,
            account_id: account.id().clone(),
            expected_revision: account.revision(),
            quota: OpaqueProviderData::new(
                json!({
                    "plan_type": "free",
                    "rate_limit": {
                        "allowed": true,
                        "primary_window": {
                            "used_percent": 0,
                            "limit_window_seconds": 2_592_000,
                            "reset_at": 1_900_000_000
                        }
                    }
                })
                .as_object()
                .expect("quota object")
                .clone(),
            ),
            observed_at,
            state: QuotaState::allowed(observed_at),
        })
        .await
        .expect("persist existing quota");
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(store, Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");
    let admin = bundle.admin_provider();
    let quota = admin
        .quota(ProviderQuotaRequest {
            account_id: account.id().clone(),
            refresh: false,
            rolling_usage: None,
        })
        .await
        .expect("read cached free quota");
    assert_eq!(quota.plan_type.as_deref(), Some("free"));
    assert_eq!(
        admin.plan_type_display(quota.plan_type.as_deref().expect("plan")),
        "Free"
    );
}

#[tokio::test]
async fn openai_admin_provider_projects_official_codex_quota_and_independent_buckets_with_chinese_labels()
 {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_admin_canonical_quota".to_owned(),
            name: "admin canonical quota".to_owned(),
            secret: secret("admin-canonical-quota-access"),
            verified_account: profile("chatgpt-admin-canonical-quota"),
            next_refresh_at: Some(chrono::Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let account = store
        .account("acct_admin_canonical_quota")
        .expect("stored account");
    let raw = json!({
        "active_limit": "premium",
        "rate_limit": {
            "primary_window": {
                "used_percent": 91,
                "reset_at": 1_900_000_000,
                "limit_window_seconds": 2_592_000
            },
            "secondary_window": {
                "used_percent": 88
            }
        },
        "additional_rate_limits": [{
            "limit_name": "custom_codex_label",
            "metered_feature": "codex",
            "rate_limit": {
                "primary_window": {
                    "used_percent": 2,
                    "reset_at": 1_900_000_000,
                    "limit_window_seconds": 2_592_000
                },
                "secondary_window": {
                    "used_percent": 0
                }
            }
        }, {
            "limit_name": "code_review",
            "metered_feature": "code_review",
            "rate_limit": {
                "primary_window": {
                    "used_percent": 12,
                    "reset_at": 1_900_000_000,
                    "limit_window_seconds": 604_800
                }
            }
        }, {
            "limit_name": "GPT-5.3-Codex-Spark",
            "metered_feature": "codex_bengalfox",
            "rate_limit": {
                "primary_window": {
                    "used_percent": 0,
                    "reset_at": 1_900_000_000,
                    "limit_window_seconds": 604_800
                }
            }
        }]
    });
    let observed_at = SystemTime::now();
    store
        .compare_and_swap_quota(QuotaObservation {
            plan_type: None,
            account_id: account.id().clone(),
            expected_revision: account.revision(),
            quota: OpaqueProviderData::new(raw.as_object().expect("quota object").clone()),
            observed_at,
            state: QuotaState::observed_unknown(observed_at),
        })
        .await
        .expect("persist quota");
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(Arc::clone(&store), Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");

    let quota = bundle
        .admin_provider()
        .quota(ProviderQuotaRequest {
            account_id: account.id().clone(),
            refresh: false,
            rolling_usage: None,
        })
        .await
        .expect("cached quota");
    let monthly = quota
        .windows
        .iter()
        .filter(|window| window.group == "monthly")
        .collect::<Vec<_>>();

    assert_eq!(monthly.len(), 1);
    assert!(monthly.iter().any(|window| {
        window.label == "月额度"
            && window.limit_id.as_deref() == Some("codex")
            && window.used_percent == Some(91.0)
    }));
    assert!(
        !quota
            .windows
            .iter()
            .any(|window| window.key.starts_with("additional-0-codex")),
        "the additional codex alias should not become a second display bucket"
    );
    let secondary = quota
        .windows
        .iter()
        .find(|window| {
            window.limit_id.as_deref() == Some("codex")
                && window.role == Some(ProviderQuotaWindowRole::Secondary)
        })
        .expect("core secondary quota");
    assert_eq!(secondary.label, "次级额度");
    assert_eq!(secondary.used_percent, Some(88.0));
    let review = quota
        .windows
        .iter()
        .find(|window| window.limit_id.as_deref() == Some("code_review"))
        .expect("code review quota");
    assert_eq!(review.label, "周额度");
    assert_eq!(review.limit_name.as_deref(), Some("code_review"));
    assert_eq!(review.role, Some(ProviderQuotaWindowRole::Primary));
    let spark = quota
        .windows
        .iter()
        .find(|window| window.limit_id.as_deref() == Some("codex_bengalfox"))
        .expect("Spark quota");
    assert_eq!(
        (
            monthly[0].local_usage_attribution,
            review.local_usage_attribution,
            spark.local_usage_attribution,
        ),
        (
            QuotaLocalUsageAttribution::AccountWide,
            QuotaLocalUsageAttribution::Unavailable,
            QuotaLocalUsageAttribution::Unavailable,
        ),
    );
}

#[tokio::test]
async fn openai_admin_keeps_confirmed_exhaustion_separate_from_raw_usage_display() {
    let store = Arc::new(MemoryAccountStore::default());
    let account_id = "acct_admin_confirmed_exhaustion";
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: account_id.to_owned(),
            name: "admin confirmed exhaustion".to_owned(),
            secret: secret("admin-confirmed-exhaustion-access"),
            verified_account: profile("chatgpt-admin-confirmed-exhaustion"),
            next_refresh_at: Some(Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let account = store.account(account_id).expect("stored account");
    let reset_at = 1_900_000_000_u64;
    let observed_at = SystemTime::now();
    store
        .compare_and_swap_quota(QuotaObservation {
            plan_type: None,
            account_id: account.id().clone(),
            expected_revision: account.revision(),
            quota: OpaqueProviderData::new(
                json!({
                    "rate_limit": {
                        "allowed": true,
                        "limit_reached": false,
                        "primary_window": {"used_percent": 86, "reset_at": reset_at}
                    }
                })
                .as_object()
                .expect("quota object")
                .clone(),
            ),
            observed_at,
            state: QuotaState::allowed(observed_at),
        })
        .await
        .expect("persist raw quota");
    store
        .apply_quota_access(QuotaAccessChange {
            account_id: account.id().clone(),
            expected_revision: account.revision(),
            state: QuotaState::exhausted(QuotaEvidence::UsageLimitReached, SystemTime::now(), None),
        })
        .await
        .expect("mark account exhausted");
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(Arc::clone(&store), Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");

    let exhausted = bundle
        .admin_provider()
        .quota(ProviderQuotaRequest {
            account_id: account.id().clone(),
            refresh: false,
            rolling_usage: None,
        })
        .await
        .expect("project exhausted quota");

    assert_eq!(exhausted.windows.len(), 1);
    assert_eq!(exhausted.windows[0].used_percent, Some(86.0));
    let raw = store
        .get_quotas(std::slice::from_ref(account.id()))
        .await
        .expect("read raw quota")
        .pop()
        .expect("raw quota");
    assert_eq!(
        raw.quota.expose_to_provider()["rate_limit"]["primary_window"]["used_percent"],
        86
    );

    store
        .apply_quota_access(QuotaAccessChange {
            account_id: account.id().clone(),
            expected_revision: account.revision(),
            state: QuotaState::allowed(SystemTime::now()),
        })
        .await
        .expect("recover account");
    let recovered = bundle
        .admin_provider()
        .quota(ProviderQuotaRequest {
            account_id: account.id().clone(),
            refresh: false,
            rolling_usage: None,
        })
        .await
        .expect("project recovered quota");

    assert_eq!(recovered.windows[0].used_percent, Some(86.0));
}

#[tokio::test]
async fn openai_admin_provider_rejects_unprepared_mutations_before_store_commit() {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_admin_invalid".to_owned(),
            name: "admin invalid".to_owned(),
            secret: secret("admin-invalid-access"),
            verified_account: profile("chatgpt-admin-invalid"),
            next_refresh_at: Some(chrono::Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let account = store.account("acct_admin_invalid").expect("stored account");
    let record = account_record(&account);
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(store, Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");
    let admin = bundle.admin_provider();
    let import_error = admin
        .prepare_import(PrepareCredentialImport {
            default_outbound_proxy: None,
            document: ProviderDocument::new(OpaqueProviderData::new(Map::new())),
        })
        .await
        .expect_err("invalid import");
    assert_eq!(import_error.kind(), ProviderAdminErrorKind::Invalid);
    let mut stale_record = record.clone();
    stale_record.name = "stale name".to_owned();
    stale_record.email = None;
    stale_record.plan_type = None;
    stale_record.credential_revision = Revision::new(99).expect("stale revision");
    stale_record.has_refresh_token = false;
    stale_record.access_token_expires_at = None;
    stale_record.next_refresh_at = None;
    stale_record.enabled = false;
    stale_record.credential_state = CredentialState::Banned;
    let rotation_error = admin
        .prepare_rotation(PrepareCredentialRotation {
            account: stale_record,
            provider_material: ProviderDocument::new(OpaqueProviderData::new(Map::new())),
        })
        .await
        .expect_err("invalid rotation");
    assert_eq!(rotation_error.kind(), ProviderAdminErrorKind::Invalid);
    let mut missing = record;
    missing.id = "acct_admin_missing".to_owned();
    let refresh_error = admin
        .prepare_refresh(PrepareCredentialRefresh { account: missing })
        .await
        .expect_err("missing refresh target");
    assert_eq!(refresh_error.kind(), ProviderAdminErrorKind::NotFound);
}

#[tokio::test]
async fn initialized_provider_reports_a_safe_pat_format_error_before_network_access() {
    let config = valid_config();
    let bundle = provider_openai::initialize(config.config.clone(), provider_ports())
        .await
        .expect("OpenAI bundle");
    let error = bundle
        .admin_provider()
        .prepare_import(PrepareCredentialImport {
            default_outbound_proxy: None,
            document: ProviderDocument::new(OpaqueProviderData::new(Map::from_iter([(
                "accessToken".to_owned(),
                json!("at-sensitive-token with whitespace"),
            )]))),
        })
        .await
        .expect_err("PAT format must be checked by the initialized provider");
    assert_eq!(error.kind(), ProviderAdminErrorKind::Invalid);
    assert_eq!(
        error.public_message(),
        Some("Codex PAT 格式无效：应为 at- 开头的完整令牌，不能包含空白或控制字符")
    );
    assert!(error.message().is_none());
    assert!(!format!("{error:?}").contains("sensitive-token"));
}

#[tokio::test]
async fn file_reauthorization_preserves_target_and_rejects_other_accounts() {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_file_reauth".to_owned(),
            name: "keep existing name".to_owned(),
            secret: secret("old-access"),
            verified_account: profile("chatgpt-file"),
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let account = store.account("acct_file_reauth").expect("stored account");
    let record = account_record(&account);
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(store, Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("bundle");
    let token = |id: &str| {
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "exp": 2_000_000_000,
                "https://api.openai.com/auth": {
                    "chatgpt_account_id": id,
                    "chatgpt_user_id": format!("user-{id}")
                }
            }))
            .unwrap(),
        );
        format!("header.{payload}.signature")
    };
    let valid = token("chatgpt-file");
    for document in [
        json!({"accessToken": valid, "refreshToken": "new-refresh"}),
        json!({"tokens": {"access_token": valid, "refresh_token": "new-refresh"}}),
        json!({"accounts": [{"accessToken": valid, "name": "do not overwrite"}]}),
    ] {
        let prepared = bundle
            .admin_provider()
            .prepare_file_reauthorization(PrepareCredentialRotation {
                account: record.clone(),
                provider_material: ProviderDocument::new(OpaqueProviderData::new(
                    document.as_object().unwrap().clone(),
                )),
            })
            .await
            .expect("same account file");
        assert_eq!(prepared.facts().account_id, *account.id());
        assert!(prepared.facts().preserve_profile);
        assert!(prepared.facts().replacement_identity.is_none());
        assert_eq!(prepared.facts().name, record.name);
        assert_eq!(
            prepared.facts().expected_credential_revision,
            record.credential_revision
        );
    }
    for document in [
        json!({"accessToken": token("wrong-account")}),
        json!({"accessToken": token("wrong-account"), "idToken": valid}),
        json!({"accounts": [{"accessToken": valid}, {"accessToken": valid}]}),
        json!({"accessToken": "not-a-jwt"}),
    ] {
        let error = bundle
            .admin_provider()
            .prepare_file_reauthorization(PrepareCredentialRotation {
                account: record.clone(),
                provider_material: ProviderDocument::new(OpaqueProviderData::new(
                    document.as_object().unwrap().clone(),
                )),
            })
            .await
            .expect_err("reject invalid target/file");
        assert_eq!(error.kind(), ProviderAdminErrorKind::Invalid);
    }
}

#[tokio::test]
async fn openai_rotation_preserves_the_new_access_token_jwt_expiration() {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_admin_rotation_expiration".to_owned(),
            name: "admin rotation expiration".to_owned(),
            secret: secret("admin-rotation-access"),
            verified_account: profile("chatgpt-admin-rotation-expiration"),
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let account = store
        .account("acct_admin_rotation_expiration")
        .expect("stored account");
    let record = account_record(&account);
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(store, Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");

    let expires_at = Utc
        .timestamp_opt(2_000_000_000, 0)
        .single()
        .expect("valid test timestamp");
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&serde_json::json!({"exp": expires_at.timestamp()}))
            .expect("test JWT payload"),
    );
    let mut material = Map::new();
    material.insert(
        "access_token".to_owned(),
        Value::String(format!("unverified-header.{payload}.unverified-signature")),
    );
    material.insert(
        "refresh_token".to_owned(),
        Value::String("admin-rotation-refresh".to_owned()),
    );

    let prepared = bundle
        .admin_provider()
        .prepare_rotation(PrepareCredentialRotation {
            account: record,
            provider_material: ProviderDocument::new(OpaqueProviderData::new(material)),
        })
        .await
        .expect("JWT rotation should be prepared");

    assert_eq!(prepared.facts().access_token_expires_at, Some(expires_at));
}

async fn reset_credit_admin(
    server: &MockServer,
) -> (
    provider_openai::ProviderBundle,
    ProviderAccountId,
    TestOpenAiConfig,
) {
    let account_id = ProviderAccountId::new("acct_reset_credit").expect("account ID");
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: account_id.to_string(),
            name: "reset credit".to_owned(),
            secret: secret("reset-credit-access"),
            verified_account: profile("chatgpt-reset-credit"),
            next_refresh_at: Some(Utc::now() + chrono::Duration::minutes(30)),
            enabled: true,
        })
        .await;
    let mut config = valid_config();
    config.config.api.base_url = server.uri();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(store, Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI reset-credit bundle");
    (bundle, account_id, config)
}

fn reset_credit_command(account_id: ProviderAccountId) -> ConsumeProviderResetCredit {
    ConsumeProviderResetCredit {
        account_id,
        credit_id: Some("credit_1".to_owned()),
        redeem_request_id: Uuid::parse_str("8fbf302d-11df-4bd5-82e4-08e4b3df7874")
            .expect("UUID v4"),
    }
}

pub(crate) fn initialized_provider_request(
    operation: Operation,
    account_id: &str,
) -> ProviderRequest {
    let provider = ProviderKind::new("openai").expect("provider");
    let upstream_model = UpstreamModelId::new("gpt-5.4").expect("upstream model");
    let public_model = PublicModelId::new(upstream_model.as_str()).expect("public model");
    let account_scope = initialized_account_scope(account_id);
    let snapshot = RuntimeSnapshot::new(
        ConfigRevision::new(1).expect("revision"),
        account_policy(),
        vec![provider.clone()],
        vec![ProviderModel::new(
            provider,
            upstream_model,
            ModelCapabilities::new(BTreeSet::from([operation.kind()]), Some(32_000))
                .with_upstream_feature_validation(),
        )],
        Vec::new(),
    )
    .expect("runtime snapshot");
    let plan = snapshot
        .plan(
            &public_model,
            &operation,
            account_scope,
            &RoutingContext::default(),
        )
        .expect("routing plan");

    ProviderRequest::new(operation, plan.candidates()[0].clone())
}

fn initialized_attempt_context(request_id: &str, account_id: &str) -> AttemptContext {
    AttemptContext::new(
        RequestAttemptContext::new(
            ModelRequestId::new(request_id).expect("request id"),
            ClientApiKeyId::new("key_openai_initialized").expect("client key id"),
        ),
        NonZeroU32::new(1).expect("attempt"),
        SystemTime::now() + Duration::from_secs(30),
        account_policy(),
        AccountAttemptContext::new(BTreeSet::new(), None, None)
            .with_account_scope(initialized_account_scope(account_id)),
        None,
        CancellationToken::new(),
    )
}

pub(crate) fn initialized_account_scope(account_id: &str) -> Arc<FrozenAccountScope> {
    let provider = ProviderKind::new("openai").expect("provider");
    Arc::new(FrozenAccountScope::new(
        Arc::new(RuntimeAccountDirectory::new(BTreeMap::from([(
            ProviderAccountId::new(account_id).expect("account id"),
            RuntimeAccount::new(provider, BTreeSet::new()),
        )]))),
        ClientRoutingScope::all_accounts(),
    ))
}

fn provider_ports() -> ProviderStorePorts {
    provider_ports_with(
        Arc::new(MemoryAccountStore::default()),
        Arc::new(TestOAuthPending::default()),
    )
}

pub(crate) fn provider_ports_with(
    accounts: Arc<MemoryAccountStore>,
    pending: Arc<TestOAuthPending>,
) -> ProviderStorePorts {
    provider_ports_with_catalog(accounts, pending, Arc::new(TestCatalogCache::default()))
}

fn provider_ports_with_catalog(
    accounts: Arc<MemoryAccountStore>,
    pending: Arc<TestOAuthPending>,
    catalog_cache: Arc<TestCatalogCache>,
) -> ProviderStorePorts {
    provider_ports_with_leases(
        accounts,
        pending,
        catalog_cache,
        Arc::new(TestLeaseCoordinator::default()),
    )
}

struct ManualRefreshLeases;

impl gateway_core::provider_ports::ProviderLeasePort for ManualRefreshLeases {
    fn load_state<'a>(
        &'a self,
        _: &'a ClientApiKeyId,
        _: &'a ProviderKind,
        _: &'a [ProviderAccountId],
    ) -> BoxFuture<
        'a,
        Result<gateway_core::provider_ports::ProviderSchedulingState, ProviderStoreError>,
    > {
        Box::pin(async { panic!("manual refresh must not load scheduling state") })
    }

    fn try_acquire(
        &self,
        request: gateway_core::provider_ports::ProviderLeaseRequest,
    ) -> BoxFuture<
        '_,
        Result<gateway_core::provider_ports::ProviderLeaseAcquisition, ProviderStoreError>,
    > {
        use gateway_core::provider_ports::{ProviderLeaseAcquisition, ProviderLeaseRequest};
        Box::pin(async move {
            assert!(matches!(
                request,
                ProviderLeaseRequest::RefreshCapacity(_) | ProviderLeaseRequest::Refresh(_)
            ));
            Ok(ProviderLeaseAcquisition::Acquired(Box::new(())))
        })
    }
}

fn provider_ports_with_leases(
    accounts: Arc<MemoryAccountStore>,
    pending: Arc<TestOAuthPending>,
    catalog_cache: Arc<TestCatalogCache>,
    leases: Arc<dyn gateway_core::provider_ports::ProviderLeasePort>,
) -> ProviderStorePorts {
    ProviderStorePorts::new(
        accounts,
        leases,
        Arc::new(MemorySessionAffinity::default()),
        Arc::new(MemorySessionExclusions::default()),
        catalog_cache,
        Arc::new(TestArtifactProfiles),
        Arc::new(TestCredentialState),
        Arc::new(TestCooldown),
        Arc::new(TestRuntimePolicy),
        pending,
    )
}

fn account_record(account: &ProviderAccount) -> AccountRecord {
    let now = Utc::now();
    AccountRecord {
        outbound_proxy_summary: None,
        dispatch_hours: Default::default(),
        quota_usage_limits: Default::default(),
        auto_use_quota_credits: false,
        model_access: Default::default(),
        outbound_proxy: None,
        id: account.id().to_string(),
        provider_kind: account.provider().clone(),
        groups: Vec::new(),
        name: account.name().to_owned(),
        email: account.email().map(str::to_owned),
        upstream_user_id: account.upstream_user_id().map(str::to_owned),
        upstream_account_id: account.upstream_account_id().map(str::to_owned),
        plan_type: account.plan_type().map(str::to_owned),
        authentication_kind: account.authentication_kind().to_owned(),
        credential_revision: Revision::new(account.revision().get()).expect("revision"),
        has_refresh_token: account.has_refresh_token(),
        access_token_expires_at: account.access_token_expires_at().map(DateTime::<Utc>::from),
        next_refresh_at: account.next_refresh_at().map(DateTime::<Utc>::from),
        enabled: account.enabled(),
        concurrency_limit: account.concurrency_limit(),
        weight: account.weight(),
        credential_state: account.credential_state(),
        credential_observed_at: now,
        quota: account.quota(),
        last_error_reason: account.last_error_reason(),
        last_error_message: None,
        created_at: now,
        updated_at: now,
    }
}

pub(crate) struct TestOpenAiConfig {
    pub(crate) config: OpenAiConfig,
    _runtime: TempDir,
}

pub(crate) fn valid_config() -> TestOpenAiConfig {
    let mut config = OpenAiConfig::default();
    config.wire_profile = CodexWireProfileConfig {
        originator: "Codex Desktop".to_owned(),
        codex_version: "0.102.0".to_owned(),
        desktop_version: "1.2026.190".to_owned(),
        desktop_build: "19012345678".to_owned(),
        os_type: "Mac OS".to_owned(),
        os_version: "15.5.0".to_owned(),
        arch: "arm64".to_owned(),
        terminal: "xterm-256color".to_owned(),
        residency: None,
        verified_at: Utc
            .with_ymd_and_hms(2026, 7, 19, 0, 0, 0)
            .single()
            .expect("valid test time"),
    };
    let runtime = tempfile::tempdir().expect("test runtime directory");
    config
        .resolve_and_validate(&runtime.path().join("deploy"))
        .expect("valid OpenAI test configuration");
    TestOpenAiConfig {
        config,
        _runtime: runtime,
    }
}

struct TestArtifactProfiles;

impl ProviderArtifactProfileCachePort for TestArtifactProfiles {
    fn replace_if_newer(
        &self,
        _profile: ProviderArtifactProfile,
        _ttl: Duration,
    ) -> BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(true) })
    }

    fn read<'a>(
        &'a self,
        _provider_kind: &'a ProviderKind,
    ) -> BoxFuture<'a, Result<Option<ProviderArtifactProfile>, ProviderStoreError>> {
        Box::pin(async { Ok(None) })
    }
}

#[derive(Default)]
struct TestCatalogCache {
    values: Mutex<BTreeMap<String, OpaqueProviderData>>,
}

impl ProviderCatalogCachePort for TestCatalogCache {
    fn replace<'a>(
        &'a self,
        key: &'a ProviderCatalogCacheKey,
        catalog: &'a OpaqueProviderData,
        _ttl: Duration,
    ) -> BoxFuture<'a, Result<(), ProviderStoreError>> {
        Box::pin(async move {
            self.values
                .lock()
                .expect("catalog cache")
                .insert(key.scope().as_str().to_owned(), catalog.clone());
            Ok(())
        })
    }

    fn read<'a>(
        &'a self,
        key: &'a ProviderCatalogCacheKey,
    ) -> BoxFuture<'a, Result<Option<OpaqueProviderData>, ProviderStoreError>> {
        Box::pin(async move {
            Ok(self
                .values
                .lock()
                .expect("catalog cache")
                .get(key.scope().as_str())
                .cloned())
        })
    }
}

impl TestCatalogCache {
    fn seed(&self, scope: &str, models: impl IntoIterator<Item = &'static str>) {
        let mut document = Map::new();
        document.insert("version".to_owned(), Value::from(1));
        document.insert("scope".to_owned(), Value::String(scope.to_owned()));
        document.insert(
            "observedAt".to_owned(),
            Value::String(Utc::now().to_rfc3339()),
        );
        document.insert(
            "models".to_owned(),
            Value::Array(
                models
                    .into_iter()
                    .map(|model| Value::String(model.to_owned()))
                    .collect(),
            ),
        );
        self.values
            .lock()
            .expect("catalog cache")
            .insert(scope.to_owned(), OpaqueProviderData::new(document));
    }
}

struct TestCredentialState;

impl ProviderCredentialStatePort for TestCredentialState {
    fn replace(
        &self,
        _state: ProviderCredentialState,
    ) -> BoxFuture<'_, Result<(), ProviderStoreError>> {
        Box::pin(async { Ok(()) })
    }

    fn read<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<Option<ProviderCredentialState>, ProviderStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn clear<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn record_refresh_backoff<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _window: Duration,
    ) -> BoxFuture<'a, Result<u32, ProviderStoreError>> {
        Box::pin(async { Ok(1) })
    }

    fn clear_refresh_backoff<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<(), ProviderStoreError>> {
        Box::pin(async { Ok(()) })
    }
}

struct TestCooldown;

impl ProviderCooldownPort for TestCooldown {
    fn put_if_later(
        &self,
        _cooldown: ProviderCooldown,
    ) -> BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn read<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<Option<ProviderCooldown>, ProviderStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn read_many<'a>(
        &'a self,
        accounts: &'a [ProviderAccountId],
    ) -> futures::future::BoxFuture<'a, Vec<Result<Option<ProviderCooldown>, ProviderStoreError>>>
    {
        Box::pin(async move {
            let mut results = Vec::new();
            for account in accounts {
                results.push(self.read(account).await);
            }
            results
        })
    }

    fn clear<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _through_revision: CredentialRevision,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn put_scoped_if_later(
        &self,
        _cooldown: ProviderScopedCooldown,
    ) -> BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn read_scoped<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _scope: &'a ProviderCooldownScope,
    ) -> BoxFuture<'a, Result<Option<ProviderScopedCooldown>, ProviderStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn clear_scoped<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _scope: &'a ProviderCooldownScope,
        _through_revision: CredentialRevision,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn clear_all<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }
}

struct TestRuntimePolicy;

impl ProviderRuntimePolicyPort for TestRuntimePolicy {
    fn load_account_selection_policy(
        &self,
    ) -> futures::future::BoxFuture<
        '_,
        Result<gateway_core::account::AccountSelectionPolicy, ProviderStoreError>,
    > {
        Box::pin(async {
            Ok(gateway_core::account::AccountSelectionPolicy::new(
                gateway_core::account::RotationStrategy::Smart,
                NonZeroU32::new(4).expect("positive concurrency"),
                Duration::ZERO,
            ))
        })
    }
    fn load_refresh_policy(
        &self,
    ) -> BoxFuture<'_, Result<ProviderRefreshPolicy, ProviderStoreError>> {
        Box::pin(async {
            ProviderRefreshPolicy::try_new(
                Duration::from_secs(300),
                NonZeroU32::new(4).expect("nonzero concurrency"),
            )
        })
    }
}

#[derive(Default)]
pub(crate) struct TestOAuthPending {
    values: Mutex<BTreeMap<PendingKey, PendingValue>>,
}

type PendingKey = (String, String);
type PendingValue = (String, OpaqueProviderData, SystemTime, Option<String>);

impl OAuthPendingFlowPort for TestOAuthPending {
    fn put_if_absent(
        &self,
        flow: NewOAuthPendingFlow,
    ) -> BoxFuture<'_, Result<OAuthPendingPutOutcome, ProviderStoreError>> {
        Box::pin(async move {
            let key = (
                flow.provider_kind().as_str().to_owned(),
                flow.flow().expose_to_store().to_owned(),
            );
            let mut values = self.values.lock().expect("OAuth pending");
            if values.contains_key(&key) {
                return Ok(OAuthPendingPutOutcome::AlreadyExists);
            }
            values.insert(
                key,
                (
                    flow.owner().expose_to_store().to_owned(),
                    flow.payload().clone(),
                    SystemTime::now() + flow.ttl(),
                    None,
                ),
            );
            Ok(OAuthPendingPutOutcome::Stored)
        })
    }

    fn claim_if_owner<'a>(
        &'a self,
        provider_kind: &'a ProviderKind,
        flow: &'a gateway_core::provider_ports::OAuthPendingBinding,
        owner: &'a gateway_core::provider_ports::OAuthPendingBinding,
        claim: &'a gateway_core::provider_ports::OAuthPendingBinding,
        _claim_ttl: Duration,
    ) -> BoxFuture<'a, Result<OAuthPendingClaimOutcome, ProviderStoreError>> {
        Box::pin(async move {
            let key = (
                provider_kind.as_str().to_owned(),
                flow.expose_to_store().to_owned(),
            );
            let mut values = self.values.lock().expect("OAuth pending");
            let Some((stored_owner, payload, expires_at, stored_claim)) = values.get_mut(&key)
            else {
                return Ok(OAuthPendingClaimOutcome::NotFound);
            };
            if *expires_at <= SystemTime::now() {
                values.remove(&key);
                return Ok(OAuthPendingClaimOutcome::NotFound);
            }
            if stored_owner != owner.expose_to_store() {
                return Ok(OAuthPendingClaimOutcome::OwnerMismatch);
            }
            if stored_claim.is_some() {
                return Ok(OAuthPendingClaimOutcome::InProgress);
            }
            *stored_claim = Some(claim.expose_to_store().to_owned());
            Ok(OAuthPendingClaimOutcome::Claimed(payload.clone()))
        })
    }

    fn release_claim<'a>(
        &'a self,
        provider_kind: &'a ProviderKind,
        flow: &'a gateway_core::provider_ports::OAuthPendingBinding,
        owner: &'a gateway_core::provider_ports::OAuthPendingBinding,
        claim: &'a gateway_core::provider_ports::OAuthPendingBinding,
    ) -> BoxFuture<'a, Result<OAuthPendingReleaseOutcome, ProviderStoreError>> {
        Box::pin(async move {
            let key = (
                provider_kind.as_str().to_owned(),
                flow.expose_to_store().to_owned(),
            );
            let mut values = self.values.lock().expect("OAuth pending");
            let Some((stored_owner, _, _, stored_claim)) = values.get_mut(&key) else {
                return Ok(OAuthPendingReleaseOutcome::NotFound);
            };
            if stored_owner != owner.expose_to_store() {
                return Ok(OAuthPendingReleaseOutcome::OwnerMismatch);
            }
            if stored_claim.as_deref() != Some(claim.expose_to_store()) {
                return Ok(OAuthPendingReleaseOutcome::ClaimMismatch);
            }
            *stored_claim = None;
            Ok(OAuthPendingReleaseOutcome::Released)
        })
    }

    fn consume_claim<'a>(
        &'a self,
        provider_kind: &'a ProviderKind,
        flow: &'a gateway_core::provider_ports::OAuthPendingBinding,
        owner: &'a gateway_core::provider_ports::OAuthPendingBinding,
        claim: &'a gateway_core::provider_ports::OAuthPendingBinding,
    ) -> BoxFuture<'a, Result<OAuthPendingConsumeOutcome, ProviderStoreError>> {
        Box::pin(async move {
            let key = (
                provider_kind.as_str().to_owned(),
                flow.expose_to_store().to_owned(),
            );
            let mut values = self.values.lock().expect("OAuth pending");
            let Some((stored_owner, _, _, stored_claim)) = values.get(&key) else {
                return Ok(OAuthPendingConsumeOutcome::NotFound);
            };
            if stored_owner != owner.expose_to_store() {
                return Ok(OAuthPendingConsumeOutcome::OwnerMismatch);
            }
            if stored_claim.as_deref() != Some(claim.expose_to_store()) {
                return Ok(OAuthPendingConsumeOutcome::ClaimMismatch);
            }
            values.remove(&key);
            Ok(OAuthPendingConsumeOutcome::Consumed)
        })
    }
}

#[tokio::test]
async fn quota_refresh_exposes_safe_failure_reasons_and_recovers_without_account_errors() {
    use gateway_admin::ports::provider::ProviderAdminErrorKind as Kind;
    let store = Arc::new(MemoryAccountStore::default());
    let account_id = "acct_quota_error";
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: account_id.to_owned(),
            name: "quota error".to_owned(),
            secret: secret("quota-error-test-token"),
            verified_account: profile("chatgpt-quota-error"),
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let before = store.account(account_id).expect("account");
    let server = MockServer::start().await;
    let mut config = valid_config();
    config.config.api.base_url = server.uri();
    let bundle = provider_openai::initialize(
        config.config,
        provider_ports_with(store.clone(), Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");
    for (status, code, expected_kind, expected_message) in [
        (
            401,
            "unknown_code",
            Kind::BadGateway,
            "OpenAI 拒绝了额度查询（HTTP 401），请检查账号授权状态；若令牌已在服务端失效，请重新授权",
        ),
        (
            403,
            "forbidden",
            Kind::BadGateway,
            "OpenAI 拒绝了额度查询（HTTP 403），请检查账号授权状态",
        ),
        (
            429,
            "rate_limited",
            Kind::BadGateway,
            "OpenAI 额度查询被限流，请稍后重试",
        ),
        (
            503,
            "unavailable",
            Kind::BadGateway,
            "OpenAI 额度查询服务异常，请稍后重试",
        ),
        (
            400,
            "invalid_request",
            Kind::Unavailable,
            "OpenAI 额度查询失败，请检查出站连接与上游服务",
        ),
    ] {
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/codex/usage"))
            .respond_with(ResponseTemplate::new(status).set_body_json(json!({
                "error": {"code": code, "message": "raw-secret-marker"}
            })))
            .mount(&server)
            .await;
        let error = bundle
            .admin_provider()
            .quota(ProviderQuotaRequest {
                account_id: before.id().clone(),
                refresh: true,
                rolling_usage: None,
            })
            .await
            .expect_err("quota rejection");
        assert_eq!(error.kind(), expected_kind);
        assert_eq!(error.public_message(), Some(expected_message));
        assert!(!format!("{error:?} {error}").contains("raw-secret-marker"));
        assert_eq!(
            store.account(account_id).expect("account after rejection"),
            before
        );
    }
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/codex/usage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "rate_limit": {"allowed": true, "primary_window": {"used_percent": 8}}
        })))
        .mount(&server)
        .await;
    let quota = bundle
        .admin_provider()
        .quota(ProviderQuotaRequest {
            account_id: before.id().clone(),
            refresh: true,
            rolling_usage: None,
        })
        .await
        .expect("quota recovered");
    assert_eq!(quota.representative_used_percent(), Some(8.0));
    let current = store.account(account_id).expect("account after recovery");
    assert_eq!(current.credential_state(), CredentialState::Ready);
    assert!(current.last_error_message().is_none());

    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/codex/usage"))
        .respond_with(ResponseTemplate::new(401).set_body_json(json!({
            "error": {"code": "token_revoked", "message": "raw-secret-marker"}
        })))
        .mount(&server)
        .await;
    let error = bundle
        .admin_provider()
        .quota(ProviderQuotaRequest {
            account_id: before.id().clone(),
            refresh: true,
            rolling_usage: None,
        })
        .await
        .expect_err("revoked token");
    assert_eq!(error.kind(), Kind::BadGateway);
    assert_eq!(
        error.public_message(),
        Some(
            "OpenAI 拒绝了额度查询（HTTP 401，token_revoked）：访问令牌已被撤销，请刷新令牌或重新授权"
        )
    );
    let revoked = store.account(account_id).expect("account after revocation");
    assert!(revoked.access_token_expires_at().unwrap() <= SystemTime::now());
    assert_eq!(revoked.revision(), current.revision());
    assert_eq!(revoked.quota(), current.quota());
}

#[tokio::test]
async fn openai_admin_quota_projects_credit_balance_from_refresh_and_cached_observation() {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_oauth_credential(ImportCodexOAuthCredential {
            account_id: "acct_credit_balance".to_owned(),
            name: "credit balance".to_owned(),
            secret: secret("credit-balance-test-token"),
            verified_account: profile("chatgpt-credit-balance"),
            next_refresh_at: None,
            enabled: true,
        })
        .await;
    let account = store.account("acct_credit_balance").unwrap();
    let server = MockServer::start().await;
    let mut config = valid_config();
    config.config.api.base_url = server.uri();
    let bundle = provider_openai::initialize(
        config.config,
        provider_ports_with(store.clone(), Arc::new(TestOAuthPending::default())),
    )
    .await
    .unwrap();
    for (wire, expected) in [
        (
            json!({"has_credits": true, "unlimited": false, "balance": "62500"}),
            Some((true, false, Some("62500"))),
        ),
        (
            json!({"has_credits": false, "unlimited": false, "balance": 0}),
            Some((false, false, Some("0"))),
        ),
        (
            json!({"has_credits": true, "unlimited": false, "balance": "9007199254740993.1234567890"}),
            Some((true, false, Some("9007199254740993.1234567890"))),
        ),
        (
            json!({"has_credits": true, "unlimited": false, "balance": null}),
            Some((true, false, None)),
        ),
        (
            json!({"has_credits": false, "unlimited": true}),
            Some((false, true, None)),
        ),
        (Value::Null, None),
    ] {
        let _mock = Mock::given(method("GET"))
            .and(path("/api/codex/usage"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "rate_limit": {"allowed": true, "primary_window": {"used_percent": 28}},
                "credits": wire,
            })))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        for refresh in [true, false] {
            let quota = bundle
                .admin_provider()
                .quota(ProviderQuotaRequest {
                    account_id: account.id().clone(),
                    refresh,
                    rolling_usage: None,
                })
                .await
                .expect("quota with credits");
            assert_eq!(
                quota.credits.as_ref().map(|credits| (
                    credits.has_credits,
                    credits.unlimited,
                    credits.balance.as_deref(),
                )),
                expected
            );
            assert_eq!(quota.windows[0].used_percent, Some(28.0));
            assert!(!quota.limit_reached);
        }
    }
}

#[tokio::test]
async fn openai_admin_reads_a_full_quota_page_in_one_store_call() {
    let store = Arc::new(MemoryAccountStore::default());
    let mut records = Vec::new();
    for index in 0..200 {
        let id = format!("acct_admin_quota_page_{index}");
        store
            .seed_oauth_credential(ImportCodexOAuthCredential {
                account_id: id.clone(),
                name: id.clone(),
                secret: secret("synthetic-quota-page-access"),
                verified_account: profile(&format!("chatgpt-quota-page-{index}")),
                next_refresh_at: None,
                enabled: false,
            })
            .await;
        records.push(account_record(&store.account(&id).expect("stored account")));
    }
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(Arc::clone(&store), Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");
    let requests = records
        .iter()
        .map(|account| ProviderQuotaReadRequest {
            account,
            rolling_usage: None,
        })
        .collect::<Vec<_>>();
    let account_reads = store.account_reads();
    let credential_loads = store.credential_loads();
    let quota_reads = store.quota_reads();

    let results = bundle.admin_provider().read_quotas(&requests).await;

    assert_eq!(results.len(), records.len());
    assert!(
        results
            .into_iter()
            .all(|result| result.expect("cached quota").windows.is_empty())
    );
    assert_eq!(store.quota_reads() - quota_reads, 1);
    assert_eq!(store.account_reads(), account_reads);
    assert_eq!(store.credential_loads(), credential_loads);
}

#[tokio::test]
async fn openai_admin_batch_quota_isolates_stale_and_invalid_observations() {
    let store = Arc::new(MemoryAccountStore::default());
    let mut records = Vec::new();
    for suffix in ["healthy", "stale", "invalid", "missing"] {
        let id = format!("acct_admin_quota_batch_{suffix}");
        store
            .seed_oauth_credential(ImportCodexOAuthCredential {
                account_id: id.clone(),
                name: id.clone(),
                secret: secret("synthetic-quota-batch-access"),
                verified_account: profile(&format!("chatgpt-quota-batch-{suffix}")),
                next_refresh_at: None,
                enabled: false,
            })
            .await;
        let account = store.account(&id).expect("stored account");
        if suffix != "missing" {
            let used = if suffix == "invalid" {
                json!("invalid")
            } else {
                json!(25)
            };
            store
                .compare_and_swap_quota(QuotaObservation {
                    account_id: account.id().clone(),
                    expected_revision: account.revision(),
                    observed_at: SystemTime::now(),
                    plan_type: None,
                    state: QuotaState::allowed(SystemTime::now()),
                    quota: OpaqueProviderData::new(
                        json!({
                            "rate_limit": { "primary_window": {
                                "used_percent": used,
                                "reset_at": Utc::now().timestamp() + 3600,
                                "limit_window_seconds": 18000
                            }}
                        })
                        .as_object()
                        .expect("quota object")
                        .clone(),
                    ),
                })
                .await
                .expect("store quota");
        }
        let mut record = account_record(&store.account(&id).expect("stored quota facts"));
        if suffix == "stale" {
            record.credential_revision =
                Revision::new(record.credential_revision.get() + 1).unwrap();
        }
        records.push(record);
    }
    let mut foreign = records[0].clone();
    foreign.provider_kind = ProviderKind::new("xai").unwrap();
    records.push(foreign);
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(Arc::clone(&store), Arc::new(TestOAuthPending::default())),
    )
    .await
    .expect("OpenAI bundle");
    let requests = records
        .iter()
        .map(|account| ProviderQuotaReadRequest {
            account,
            rolling_usage: None,
        })
        .collect::<Vec<_>>();
    let quota_reads = store.quota_reads();
    let account_reads = store.account_reads();

    let results = bundle.admin_provider().read_quotas(&requests).await;

    assert_eq!(results.len(), 5);
    assert_eq!(
        results[0].as_ref().unwrap().windows[0].used_percent,
        Some(25.0)
    );
    assert_eq!(
        results[1].as_ref().unwrap_err().kind(),
        ProviderAdminErrorKind::Conflict
    );
    assert_eq!(
        results[2].as_ref().unwrap_err().kind(),
        ProviderAdminErrorKind::Invalid
    );
    assert!(results[3].as_ref().unwrap().windows.is_empty());
    assert_eq!(
        results[4].as_ref().unwrap_err().kind(),
        ProviderAdminErrorKind::NotFound
    );
    assert_eq!(store.quota_reads() - quota_reads, 1);
    assert_eq!(store.account_reads(), account_reads);

    assert!(bundle.admin_provider().read_quotas(&[]).await.is_empty());
    assert_eq!(store.quota_reads() - quota_reads, 1);
}

#[tokio::test]
async fn api_key_admin_exposes_only_configuration_and_preserves_key_when_rotating_address() {
    let store = Arc::new(MemoryAccountStore::default());
    store
        .seed_api_key(
            "acct_api_admin",
            "https://first.example/v1".to_owned(),
            provider_openai::credential::ApiKeyTransport::Http,
        )
        .await;
    let account = store.account("acct_api_admin").unwrap();
    let config = valid_config();
    let bundle = provider_openai::initialize(
        config.config.clone(),
        provider_ports_with(Arc::clone(&store), Arc::new(TestOAuthPending::default())),
    )
    .await
    .unwrap();
    let admin = bundle.admin_provider();
    let configuration = admin
        .account_configuration(account.id())
        .await
        .unwrap()
        .unwrap();
    let configuration = configuration.expose_to_provider().expose_to_provider();
    assert_eq!(configuration.len(), 3);
    assert_eq!(
        configuration.get("base_url"),
        Some(&json!("https://first.example/v1"))
    );
    assert!(!configuration.contains_key("api_key"));
    assert_eq!(configuration.get("protocol"), Some(&json!("responses")));
    for base_url in [
        "https://second.example/root",
        "http://10.0.0.7:8080/v1",
        "http://[fd00::7]:8080/v1",
        "http://relay:8080/v1",
    ] {
        let prepared = admin
            .prepare_rotation(PrepareCredentialRotation {
                account: account_record(&account),
                provider_material: ProviderDocument::new(OpaqueProviderData::new(
                    json!({"base_url":base_url, "transport":"prefer_websocket"})
                        .as_object()
                        .unwrap()
                        .clone(),
                )),
            })
            .await
            .unwrap();
        let material = prepared
            .facts()
            .provider_material
            .expose_to_provider()
            .expose_to_provider();
        assert_eq!(material.get("api_key"), Some(&json!("sk-api-test-only")));
        assert_eq!(material.get("base_url"), Some(&json!(base_url)));
        assert!(!prepared.facts().has_refresh_token);
        assert_eq!(prepared.facts().account_id, *account.id());
    }
    assert_eq!(
        admin
            .prepare_refresh(PrepareCredentialRefresh {
                account: account_record(&account)
            })
            .await
            .unwrap_err()
            .kind(),
        ProviderAdminErrorKind::Unsupported
    );
    assert_eq!(
        admin.reset_credits(account.id()).await.unwrap_err().kind(),
        ProviderAdminErrorKind::Unsupported
    );
}

#[tokio::test]
async fn quota_history_interprets_only_observed_windows_with_stable_keys() {
    let config = valid_config();
    let bundle = provider_openai::initialize(config.config.clone(), provider_ports())
        .await
        .unwrap();
    let provider = bundle.admin_provider();
    let history = provider.quota_history_parser().unwrap();
    let document = ProviderDocument::new(OpaqueProviderData::new(
        json!({"rateLimitHeaders":[
            ["x-codex-primary-used-percent","4"],["x-codex-primary-window-minutes","300"],
            ["x-codex-primary-reset-at","1789218647"]
        ]})
        .as_object()
        .unwrap()
        .clone(),
    ));
    let short = history(&document, "codex:18000s").unwrap();
    assert_eq!(short.used_percent, 4.0);
    assert_eq!(short.reset_at.unwrap().timestamp(), 1789218647);
    assert!(history(&document, "codex:604800s").is_none());
    let named = ProviderDocument::new(OpaqueProviderData::new(
        json!({"rateLimitHeaders":[
            ["x-codex-primary-used-percent","23"],["x-codex-primary-window-minutes","1"],
            ["x-feature-primary-used-percent","23"],["x-feature-primary-window-minutes","1"],
            ["x-feature-secondary-used-percent","56"],["x-feature-secondary-window-minutes","1"]
        ]})
        .as_object()
        .unwrap()
        .clone(),
    ));
    assert!(history(&named, "codex:60s").is_none());
    assert!(history(&named, "feature:60s").is_none());
    assert_eq!(
        history(&named, "feature:60s:primary_window")
            .unwrap()
            .used_percent,
        23.0
    );
    assert_eq!(
        history(&named, "feature:60s:secondary_window")
            .unwrap()
            .used_percent,
        56.0
    );
}
