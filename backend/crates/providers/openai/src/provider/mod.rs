//! Codex 的 `gateway-core` Provider adapter。

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture};
use gateway_core::account::{AccountFeedbackStats, ProviderAccount};
use gateway_core::engine::continuation::{ContinuationBinding, NativeContinuationScope};
use gateway_core::engine::provider::{
    ContinuationRequestObservation, EventStream, Provider, ProviderCallMetadata,
    ProviderCatalogGeneration, ProviderModelCapabilities, ProviderRequest,
    ProviderRequestObservation, ProviderSelectionObservation, ProviderStream,
};
use gateway_core::engine::{AttemptContext, AttemptTransport, ContinuationAttempt};
use gateway_core::error::{
    ClientVisibleUpstreamError, ClientVisibleUpstreamResponse, ContinuationFailure,
    ContinuationRecoveryDisposition, OpaqueUpstreamValue, ProviderConnectionObservation,
    ProviderDiagnostic, ProviderError, ProviderErrorKind, RawUpstreamError,
};
use gateway_core::event::{
    FinishReason, GatewayEvent, ProtocolWireEvent, ProviderEvent, ProviderResponseHeader,
    ProviderResponseMetadata, ProviderResponseObservation, ProviderResponseTimings, ResponseMeta,
    UpstreamHttpVersion, WebSocketPoolKind,
};
use gateway_core::lifecycle::CancellationToken;
use gateway_core::operation::{
    GenerateRequest, ImageRequest, ImageRequestKind, Operation, OperationKind,
    ProviderSessionState, StandaloneSearchRequest,
};
use gateway_core::provider_ports::ProviderSessionAffinityKey;
use gateway_core::routing::{
    ModelCapabilities, ModelPresentation, ProviderCandidate, ProviderKind, UpstreamModelId,
};
use gateway_core::task::{
    DaemonRestartPolicy, DaemonTask, ScheduledTask, WorkerContribution, WorkerCycleContext,
    WorkerDefinitionError, WorkerId, WorkerKind, WorkerLeaseRequest, WorkerRegistration,
    WorkerRunnable, WorkerSchedule, WorkerTaskError,
};
use gateway_core::upstream::{UpstreamSendState, UpstreamTransport};
use gateway_protocol::openai::events::{
    ParsedRateLimits, parse_rate_limit_headers, rate_limits_to_header_pairs,
};
use reqwest::Client;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use url::Url;
use uuid::Uuid;

use crate::credential::{
    CodexAccountFailure, CodexCredentialCatalogError, CodexCredentialCatalogService,
    CodexCredentialLease, CodexCredentialQuotaService, CodexCredentialRefreshOutcome,
    CodexCredentialRefreshService, CodexCredentialSelector, CodexCyberPolicyScope,
    CodexQuotaRefreshPolicy, CodexSessionAffinity, CredentialSelectionError, RuntimeCodexCookie,
    SelectCodexCredential, SelectCodexProviderEndpointCredential, derive_chat_session_affinity,
    derive_codex_cyber_policy_session_key, derive_codex_endpoint_session_affinity,
    derive_codex_session_affinity, derive_previous_response_id_hash,
};
use crate::session_transport::CodexSessionTransportRecovery;
use crate::transport::canonical::{
    CodexCanonicalDecoder, CodexCanonicalError, CodexCanonicalOutcome,
};
use crate::transport::catalog::{
    CodexCatalogCapabilityEvidence, CodexCatalogModel, CodexCatalogVisibility,
};
use crate::transport::diagnostics::{
    CodexFailureCategory, CodexUpstreamFailure, CodexUpstreamSendPhase,
};
use crate::transport::profile::{
    APPCAST_POLL_INTERVAL, CodexDesktopReleaseService, CodexWireProfileState,
};
use crate::transport::protocol::responses::{
    CodexResponsesRequest, PREVIOUS_RESPONSE_NOT_FOUND_CODE, PREVIOUS_RESPONSE_NOT_FOUND_MESSAGE,
    PreviousResponseScope, ResponseEventSignals, TransportRequirement, transport_requirement,
};
use crate::transport::protocol::websocket::WEBSOCKET_CONNECTION_LIMIT_REACHED_CODE;
use crate::transport::request::{
    CodexRequestEncodeError, RequestAccountScope, encode_generate_request,
    map_none_reasoning_effort_to_low, scope_request_to_account,
};
use crate::transport::session::CodexSessionIdentity;
use crate::transport::usage::normalize_service_tier;
use crate::transport::websocket::{
    CodexWebSocketExchangeError, PreviousResponseUnavailableReason, WEBSOCKET_CLOSE_MESSAGE_TOO_BIG,
};
use crate::transport::{
    CODEX_ALPHA_SEARCH_PATH, CODEX_IMAGE_EDITS_PATH, CODEX_IMAGE_GENERATIONS_PATH,
    CODEX_RESPONSES_PATH, CodexAccountSelectionTelemetry, CodexBackendClient,
    CodexBackendJsonResponse, CodexBackendStreamingResponse, CodexBackendTransport,
    CodexClientError, CodexRateLimitUpdates, CodexRequestContext, CodexResponseMetadata,
    CodexResponseMetadataUpdates, CodexTransportMetrics, CodexUpstreamDiagnostics,
    CodexWebSocketPool, endpoint_url,
};

mod execution;
mod failure;
mod guardian;
mod images;
mod messages;
mod observation;
mod upstream_adapter;
mod workers;

use execution::*;
#[doc(hidden)]
pub use failure::openai_failure_affects_account_score;
use failure::*;
use observation::*;
pub(crate) use workers::worker_contributions;

const PROVIDER_NAME: &str = "openai";
const HTTP_SSE_TRANSPORT: &str = "http_sse";
const HTTP_JSON_TRANSPORT: &str = "http_json";
const WEBSOCKET_TRANSPORT: &str = "websocket";
const MAX_COOKIE_HEADER_BYTES: usize = 16 * 1024;
/// 提交边界前最多保留 128 KiB 原始上游 chunk；达到阈值后结束无感换号窗口，
// 额度拒绝后先给上游额度结算留出时间，再以受限时长同步 usage 快照。
const QUOTA_FAILURE_REFRESH_DELAY: Duration = Duration::from_secs(2);
const QUOTA_FAILURE_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);
pub const OFFICIAL_CODEX_BASE_PATH: &str = "/backend-api";
pub const OFFICIAL_CODEX_BASE_URL: &str = "https://chatgpt.com/backend-api";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexProviderTransport {
    HttpOnly,
    PreferWebSocket,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CodexProviderConfigError {
    #[error("Codex provider URL is invalid")]
    InvalidBaseUrl,
}

pub struct CodexProvider {
    turn_state: Option<Arc<crate::turn_state::StateManager>>,
    selector: Arc<CodexCredentialSelector>,
    catalog: Arc<CodexCredentialCatalogService>,
    quota: Arc<CodexCredentialQuotaService>,
    account_feedback: Arc<AccountFeedbackStats>,
    client: CodexBackendClient,
    responses_url: Url,
    image_generations_url: Url,
    image_edits_url: Url,
    search_url: Url,
    session_identity: Option<CodexSessionIdentity>,
    session_transport_recovery: CodexSessionTransportRecovery,
    guardian_routing: guardian::GuardianRouting,
    stream_max_retries: u32,
}

impl CodexProvider {
    // Provider 构造集中装配独立领域服务和透明传输依赖，拆分参数会模糊所有权。
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        selector: Arc<CodexCredentialSelector>,
        catalog: Arc<CodexCredentialCatalogService>,
        quota: Arc<CodexCredentialQuotaService>,
        account_feedback: Arc<AccountFeedbackStats>,
        http: Client,
        profile: CodexWireProfileState,
        base_url: String,
        websocket_pool: Arc<CodexWebSocketPool>,
        stream_max_retries: u32,
    ) -> Result<Self, CodexProviderConfigError> {
        let responses_url = Url::parse(&endpoint_url(&base_url, CODEX_RESPONSES_PATH))
            .map_err(|_| CodexProviderConfigError::InvalidBaseUrl)?;
        let image_generations_url =
            Url::parse(&endpoint_url(&base_url, CODEX_IMAGE_GENERATIONS_PATH))
                .map_err(|_| CodexProviderConfigError::InvalidBaseUrl)?;
        let image_edits_url = Url::parse(&endpoint_url(&base_url, CODEX_IMAGE_EDITS_PATH))
            .map_err(|_| CodexProviderConfigError::InvalidBaseUrl)?;
        let search_url = Url::parse(&endpoint_url(&base_url, CODEX_ALPHA_SEARCH_PATH))
            .map_err(|_| CodexProviderConfigError::InvalidBaseUrl)?;
        let client =
            CodexBackendClient::new(http, base_url, profile).with_websocket_pool(websocket_pool);
        Ok(Self {
            turn_state: None,
            selector,
            catalog,
            quota,
            account_feedback,
            client,
            responses_url,
            image_generations_url,
            image_edits_url,
            search_url,
            session_identity: None,
            session_transport_recovery: CodexSessionTransportRecovery::default(),
            guardian_routing: guardian::GuardianRouting::default(),
            stream_max_retries,
        })
    }

    pub(crate) fn with_session_identity(mut self, identity: CodexSessionIdentity) -> Self {
        self.session_identity = Some(identity);
        self
    }

    pub(crate) fn with_turn_state(
        mut self,
        manager: Option<Arc<crate::turn_state::StateManager>>,
    ) -> Self {
        self.turn_state = manager;
        self
    }
}

impl fmt::Debug for CodexProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CodexProvider")
            .field("selector", &"<account-selector>")
            .field("catalog", &"<ttl-catalog>")
            .finish()
    }
}

#[async_trait]
impl Provider for CodexProvider {
    fn name(&self) -> &'static str {
        PROVIDER_NAME
    }

    fn catalog_generation(&self) -> ProviderCatalogGeneration {
        self.catalog.catalog_generation()
    }

    fn image_catalog(&self) -> Option<gateway_core::routing::ProviderImageCatalog> {
        Some(gateway_core::routing::ProviderImageCatalog {
            models: crate::transport::usage::PUBLIC_IMAGE_MODELS,
            authentication_kind: crate::credential::CODEX_AUTHENTICATION_KIND_OAUTH,
        })
    }

    fn request_observation(
        &self,
        operation: &Operation,
        client_api_key_id: &gateway_core::policy::ClientApiKeyId,
    ) -> ProviderRequestObservation {
        let Operation::Generate(request) = operation else {
            let affinity = match operation {
                Operation::Search(request) => derive_codex_endpoint_session_affinity(
                    request.payload(),
                    client_api_key_id,
                    "id",
                ),
                Operation::GenerateImage(request) => derive_codex_endpoint_session_affinity(
                    request.payload(),
                    client_api_key_id,
                    "session_id",
                ),
                _ => None,
            };
            return ProviderRequestObservation {
                requested_model: match operation {
                    Operation::Search(request) => {
                        observation::endpoint_requested_model(request.payload())
                    }
                    Operation::GenerateImage(request) => {
                        observation::endpoint_requested_model(request.payload())
                    }
                    _ => None,
                },
                continuation: ContinuationRequestObservation {
                    affinity_hash: affinity.map(|affinity| affinity.persistence_hash().to_owned()),
                    ..Default::default()
                },
                ..Default::default()
            };
        };
        if request.protocol_payload().protocol() == gateway_protocol::anthropic::ANTHROPIC_PROTOCOL
        {
            let payload = request.protocol_payload();
            let affinity =
                crate::credential::derive_messages_session_affinity(payload, client_api_key_id);
            return ProviderRequestObservation {
                reasoning_effort: gateway_protocol::anthropic::messages_request_effort(
                    payload.body(),
                )
                .map(str::to_owned),
                continuation: ContinuationRequestObservation {
                    affinity_hash: affinity.map(|value| value.persistence_hash().to_owned()),
                    ..Default::default()
                },
                ..Default::default()
            };
        }
        let Ok(encoded) = encode_generate_request(request, "observability") else {
            return ProviderRequestObservation::default();
        };
        let previous_session = decode_openai_session_state(request);
        let semantics = encoded.semantics(
            previous_session
                .as_ref()
                .and_then(|state| state.reasoning_effort_override.as_deref()),
        );
        let reasoning_effort = semantics.reasoning_effort.clone();
        let previous_response_id = encoded.previous_response_id();
        let continuation = ContinuationRequestObservation {
            affinity_hash: derive_codex_session_affinity(&encoded, client_api_key_id)
                .map(|affinity| affinity.persistence_hash().to_owned()),
            previous_response_id_hash: previous_response_id.map(|response_id| {
                derive_previous_response_id_hash(response_id, client_api_key_id)
            }),
            requested: previous_response_id.is_some(),
        };
        ProviderRequestObservation {
            requested_model: None,
            reasoning_effort,
            reasoning_preset: semantics.reasoning_preset.map(str::to_owned),
            request_kind: semantics.request_kind,
            subagent_kind: semantics.subagent_kind,
            compact: semantics.compact,
            continuation,
        }
    }

    async fn query_model_capabilities(
        &self,
    ) -> Result<Vec<ProviderModelCapabilities>, ProviderError> {
        let snapshot = self.catalog.restored_snapshot().await.map_err(|_| {
            provider_error(ProviderErrorKind::Unavailable, UpstreamSendState::NotSent)
        })?;
        let mut accounts = snapshot.model_catalog_accounts();
        let mut protocols = snapshot.model_protocols();
        Ok(snapshot
            .models()
            .iter()
            .map(|model| {
                compile_model_capabilities(
                    model,
                    protocols
                        .remove(model.request_model().as_str())
                        .unwrap_or_default(),
                )
                .with_catalog_accounts(
                    accounts
                        .remove(model.request_model().as_str())
                        .unwrap_or_default(),
                )
            })
            .collect())
    }

    fn diagnostic_selects_generation_protocol(&self) -> bool {
        true
    }

    async fn query_client_model_catalog(
        &self,
        scope: &gateway_core::account::scope::FrozenAccountScope,
        protocol: &str,
        client_version: &str,
    ) -> Result<
        Option<Vec<gateway_core::routing::ProviderModelDescriptor>>,
        gateway_core::routing::ProviderCatalogUnavailable,
    > {
        if protocol != "codex" {
            return Ok(None);
        }
        self.catalog
            .client_model_catalog(scope, client_version)
            .await
            .map(Some)
            .map_err(|_| gateway_core::routing::ProviderCatalogUnavailable)
    }

    fn prepare_operation(
        &self,
        operation: Operation,
        candidate: &ProviderCandidate,
        _fast_mode: gateway_core::account::FastMode,
    ) -> Operation {
        if candidate.provider().as_str() != PROVIDER_NAME {
            return operation;
        }
        let Operation::Generate(generate) = operation else {
            return operation;
        };
        Operation::Generate(match translate_chat_request(&generate) {
            Ok(Some(translated)) => translated,
            Ok(None) | Err(_) => generate,
        })
    }

    async fn execute(
        &self,
        request: ProviderRequest,
        context: AttemptContext,
    ) -> Result<ProviderStream, ProviderError> {
        if request.candidate().provider().as_str() != PROVIDER_NAME {
            return Err(provider_error(
                ProviderErrorKind::InvalidRequest,
                UpstreamSendState::NotSent,
            ));
        }
        let candidate = request.candidate();
        if context.cancellation().is_cancelled() {
            return Err(provider_error(
                ProviderErrorKind::Cancelled,
                UpstreamSendState::NotSent,
            ));
        }
        if context.deadline().is_elapsed() {
            return Err(provider_error(
                ProviderErrorKind::Timeout,
                UpstreamSendState::NotSent,
            ));
        }
        if let Operation::GenerateImage(image) = request.operation() {
            return self.execute_image(image, candidate, context).await;
        }
        if let Operation::Search(search) = request.operation() {
            return self.execute_search(search, candidate, context).await;
        }
        if let Operation::CountTokens(count) = request.operation() {
            return self.execute_messages_count(count, candidate, context).await;
        }
        let Operation::Generate(generate) = request.operation() else {
            return Err(provider_error(
                ProviderErrorKind::Unsupported,
                UpstreamSendState::NotSent,
            ));
        };
        if generate.protocol_payload().protocol() == gateway_protocol::anthropic::ANTHROPIC_PROTOCOL
        {
            return self.execute_messages(generate, candidate, context).await;
        }
        let converted = translate_chat_request(generate)?;
        let chat_converted = converted.is_some();
        let generate = converted.as_ref().unwrap_or(generate);
        let Some(upstream_model) = candidate.upstream_model() else {
            return Err(provider_error(
                ProviderErrorKind::Protocol,
                UpstreamSendState::NotSent,
            ));
        };
        if let Some(adapter) = context.upstream_adapter(candidate.provider(), upstream_model)? {
            return self
                .execute_upstream_adapter(generate, upstream_model.clone(), context, adapter)
                .await;
        }
        if generate
            .provider_session_state(PROVIDER_NAME)
            .is_some_and(|state| state.extension_owner().is_some())
        {
            return Err(continuation_replay_required_error("scope_unavailable"));
        }
        let previous_session = decode_openai_session_state(generate);
        let continuation_requested = generate.native_continuation_requested();
        let mut upstream_request = encode_generate_request(generate, upstream_model.as_str())
            .map_err(map_request_error)?;
        if let Some(conversation_id) = previous_session
            .as_ref()
            .and_then(|state| state.conversation_id.as_ref())
        {
            upstream_request.local_conversation_id = Some(conversation_id.clone());
        }
        if let Some(identity) = &self.session_identity {
            identity.prepare_local_conversation(&mut upstream_request);
        }
        if let Some(previous_session) = previous_session.as_ref() {
            upstream_request.turn_state = if same_client_turn(
                previous_session.client_turn_id.as_deref(),
                upstream_request.client_turn_id.as_deref(),
            ) {
                upstream_request
                    .turn_state
                    .take()
                    .or_else(|| previous_session.turn_state.clone())
            } else {
                None
            };
        }
        // Chat 转换保留入站会话头，正文中的 Responses 专用字段不会进入转换结果
        let session_affinity = if chat_converted {
            derive_chat_session_affinity(generate.protocol_payload(), context.client_api_key_ref())
        } else {
            derive_codex_session_affinity(&upstream_request, context.client_api_key_ref())
        };
        let cyber_policy_session_key =
            derive_codex_cyber_policy_session_key(&upstream_request, context.client_api_key_ref());

        let requires_websocket = transport_requirement(&upstream_request).requires_websocket()
            || (context.continuation_attempt() == ContinuationAttempt::Native
                && (previous_session.as_ref().is_some_and(|state| {
                    state.continuation_scope == OpenAiContinuationScope::ConnectionLocal
                }) || matches!(context.continuation(), Some(ContinuationBinding::Pinned(binding))
                        if binding.scope() == NativeContinuationScope::ConnectionLocal)));
        let selection_started_at = Instant::now();
        let selection = async {
            self.selector
                .select_with_cyber_policy(
                    &SelectCodexCredential {
                        upstream_model: upstream_model.as_str(),
                        request_url: &self.responses_url,
                        attempt: &context,
                        session_affinity_key: session_affinity
                            .as_ref()
                            .map(|affinity| affinity.key()),
                    },
                    cyber_policy_session_key.as_ref(),
                    session_affinity.as_ref(),
                    requires_websocket,
                    upstream_request.responses_lite.is_some()
                        || upstream_request.memgen_request.is_some(),
                )
                .await
                .map_err(map_selection_error)
        };
        let lease = if let Some(remaining) = context.connection_budget().startup_remaining() {
            tokio::time::timeout(remaining, selection)
                .await
                .map_err(|_| {
                    provider_error(ProviderErrorKind::Timeout, UpstreamSendState::NotSent)
                })??
        } else {
            selection.await?
        };
        let account_selection_wait_ms =
            u64::try_from(selection_started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        // A probe uses the saved protocol of its revision-checked credential lease.
        if context.is_diagnostic_required_account()
            && matches!(lease.authentication(), crate::credential::CodexRuntimeAuthentication::ApiKey(auth)
                if auth.configuration.protocol == crate::credential::ApiKeyProtocol::Messages)
        {
            return self.execute_messages_probe(
                generate,
                candidate,
                context,
                lease,
                account_selection_wait_ms,
            );
        }
        // Select the effective tier from the group that actually matched this account.
        let (fast_mode, group_policy_configured) =
            context.fast_mode_for_account(lease.account_id(), upstream_model.as_str());
        upstream_request.apply_fast_policy(fast_mode, group_policy_configured, |tier| {
            self.catalog
                .account_advertises_tier(lease.account(), upstream_model.as_str(), tier)
        });
        // 显式 `none` 只在该账号目录已不接受 `none` 时才降级为 `low`
        if self
            .catalog
            .should_replace_none_with_low(lease.account(), upstream_model.as_str())
        {
            map_none_reasoning_effort_to_low(upstream_request.body_mut());
        }
        let lease = Arc::new(lease);
        // 首字计时的起点：账号选择完成之后、上游建立之前。
        if previous_session.as_ref().is_some_and(|state| {
            state
                .credential_revision
                .is_some_and(|revision| revision != lease.account().revision().get())
        }) {
            return Err(continuation_replay_required_error("scope_unavailable"));
        }
        let output_started_at = Instant::now();
        let provider_kind = ProviderKind::new(PROVIDER_NAME)
            .map_err(|_| provider_error(ProviderErrorKind::Protocol, UpstreamSendState::NotSent))?;
        let state_owner_cross_account = context
            .account_state_owner()
            .is_some_and(|owner| !owner.matches(&provider_kind, lease.account_id()))
            || previous_session
                .as_ref()
                .is_some_and(|state| state.account_id != lease.account_id().as_str());
        let has_explicit_state_owner =
            context.account_state_owner().is_some() || previous_session.is_some();
        let account_scope =
            if state_owner_cross_account || (!has_explicit_state_owner && lease.account_switch()) {
                RequestAccountScope::Different
            } else if has_explicit_state_owner || lease.affinity_hit() {
                RequestAccountScope::Same
            } else {
                RequestAccountScope::Unknown
            };
        if context.continuation_attempt() != ContinuationAttempt::None
            && let Some(continuation) = context.continuation()
        {
            match continuation {
                ContinuationBinding::Pinned(continuation) => {
                    let native_scope = match previous_session
                        .as_ref()
                        .map(|state| state.continuation_scope)
                    {
                        Some(OpenAiContinuationScope::Persisted) => {
                            PreviousResponseScope::Persisted
                        }
                        Some(OpenAiContinuationScope::ConnectionLocal) => {
                            PreviousResponseScope::ConnectionLocal
                        }
                        Some(OpenAiContinuationScope::ReplayRequired) => {
                            PreviousResponseScope::ExternalUnknown
                        }
                        None => match continuation.scope() {
                            NativeContinuationScope::Persisted => PreviousResponseScope::Persisted,
                            NativeContinuationScope::ConnectionLocal => {
                                PreviousResponseScope::ConnectionLocal
                            }
                        },
                    };
                    if matches!(
                        context.continuation_attempt(),
                        ContinuationAttempt::ReplayOwner | ContinuationAttempt::ReplayAny
                    ) && native_scope == PreviousResponseScope::ConnectionLocal
                    {
                        tracing::warn!(
                            request_id = context.request_id().as_str(),
                            attempt_index = context.attempt_index().get(),
                            continuation_scope = "connection_local",
                            continuation_attempt = context.continuation_attempt().as_str(),
                            continuation_recovery_disposition = "client_replay_required",
                            continuation_recovery_action = "stop_proxy_recovery",
                            "OpenAI connection-local continuation replay was rejected before send"
                        );
                        return Err(continuation_replay_required_error("scope_unavailable"));
                    }
                    let previous_response_scope = match context.continuation_attempt() {
                        ContinuationAttempt::Native => native_scope,
                        ContinuationAttempt::ReplayOwner | ContinuationAttempt::ReplayAny => {
                            PreviousResponseScope::ExternalUnknown
                        }
                        ContinuationAttempt::None => PreviousResponseScope::ExternalUnknown,
                    };
                    upstream_request.set_previous_response_id(Some(
                        continuation.upstream_response_id().as_str().to_owned(),
                    ));
                    upstream_request.previous_response_scope = Some(previous_response_scope);
                }
                ContinuationBinding::External(previous_response_id) => {
                    upstream_request
                        .set_previous_response_id(Some(previous_response_id.as_str().to_owned()));
                    upstream_request.previous_response_scope =
                        Some(PreviousResponseScope::ExternalUnknown);
                }
            }
        }
        if upstream_request.previous_response_id().is_some()
            && !account_scope.can_reuse_account_state()
        {
            return Err(continuation_replay_required_error("scope_unavailable"));
        }
        if upstream_request.previous_response_id().is_some()
            && upstream_request.generate()
            && previous_session.as_ref().is_some_and(|state| {
                state.continuation_scope == OpenAiContinuationScope::ReplayRequired
            })
        {
            // HTTP store=false 没有原生续链，完整历史仍由客户端持有；不能把 delta
            // 当作独立新请求发送，也不能用 previous_response_id 猜测上游存储状态。
            return Err(continuation_replay_required_error("scope_unavailable"));
        }

        let location_application = crate::transport::location::apply_request_location(
            upstream_request.body_mut(),
            lease
                .account()
                .outbound_proxy()
                .and_then(gateway_core::account::OutboundProxy::location),
            chrono::Utc::now(),
        );
        context.trace().record("upstream.location.applied", serde_json::json!({
            "accountId": lease.account_id().as_str(),
            "proxy": lease.account().outbound_proxy().and_then(gateway_core::account::OutboundProxy::request_context),
            "viaProxy": lease.account().outbound_proxy().is_some(),
            "effectiveLocation": lease.account().outbound_proxy().and_then(gateway_core::account::OutboundProxy::location),
            "changes": location_application,
            "phase": "prepared_payload",
        }));
        let is_codex_guardian = upstream_request.subagent_kind().as_deref() == Some("guardian")
            && matches!(
                lease.authentication(),
                crate::credential::CodexRuntimeAuthentication::OAuth(_)
            );
        let guardian_parent = (!state_owner_cross_account && is_codex_guardian)
            .then(|| {
                upstream_request
                    .client_metadata()?
                    .get("parent_response_id")?
                    .as_str()
            })
            .flatten()
            .and_then(|response_id| {
                self.guardian_routing
                    .get(
                        context.client_api_key_ref(),
                        lease.account_id(),
                        response_id,
                    )
                    .map(|affinity| (response_id.to_owned(), affinity))
            });
        scope_request_to_account(
            &mut upstream_request,
            lease.installation_id(),
            account_scope,
        );
        if is_codex_guardian
            && let Some(Value::Object(metadata)) =
                upstream_request.body_mut().get_mut("client_metadata")
        {
            metadata.remove("parent_response_id");
        }
        if let Some((response_id, _)) = &guardian_parent
            && let Some(Value::Object(metadata)) =
                upstream_request.body_mut().get_mut("client_metadata")
        {
            metadata.insert(
                "parent_response_id".into(),
                Value::String(response_id.clone()),
            );
        }
        // 本地 turn/affinity 保持原客户端身份；只在最终账号确定后做 wire 投影。
        let original_client_turn_id = upstream_request.client_turn_id.clone();
        if let Some(manager) = &self.turn_state {
            manager
                .note_traffic(lease.account_id().as_str(), upstream_request.model())
                .await;
            manager
                .guard_request(
                    lease.account(),
                    &mut upstream_request,
                    manager.identity_binding(
                        lease.account(),
                        lease.authentication(),
                        lease.installation_id(),
                    ),
                )
                .await;
            manager.converge(
                &mut upstream_request,
                lease.account_id().as_str(),
                context.client_api_key_ref().as_str(),
            );
        }
        if !upstream_request.fingerprint_convergence && !context.is_diagnostic_required_account() {
            crate::transport::fingerprint::scope_client_request(
                &mut upstream_request,
                context.client_api_key_ref().as_str(),
            );
        }
        let requirement = transport_requirement(&upstream_request);
        let api_http = matches!(lease.authentication(), crate::credential::CodexRuntimeAuthentication::ApiKey(auth)
            if auth.configuration.transport == crate::credential::ApiKeyTransport::Http);
        if api_http && requirement.requires_websocket() {
            return Err(provider_error(
                ProviderErrorKind::Unsupported,
                UpstreamSendState::NotSent,
            ));
        }
        let requested_transport = if api_http {
            CodexProviderTransport::HttpOnly
        } else {
            selected_transport(&upstream_request)
        };
        let session_http_fallback = requirement.allows_pre_send_http_fallback()
            && session_affinity.as_ref().is_some_and(|affinity| {
                self.session_transport_recovery.uses_http(
                    affinity.key(),
                    context.attempt_index().get() == 1
                        && context.transport() == AttemptTransport::Default,
                )
            });
        let transport = if requirement.requires_websocket() {
            CodexProviderTransport::PreferWebSocket
        } else if context.transport() == AttemptTransport::Fallback || session_http_fallback {
            CodexProviderTransport::HttpOnly
        } else {
            requested_transport
        };
        apply_transport(&mut upstream_request, transport);
        // 每个 attempt 独立选择候选，不把接管标记或候选绑定到可复用的 WS 连接。
        // 同轮/native continuation 沿用原有状态，绝不在续接中途从池中换票。
        let same_turn = previous_session.as_ref().is_some_and(|previous| {
            same_client_turn(
                previous.client_turn_id.as_deref(),
                original_client_turn_id.as_deref(),
            )
        });
        let can_project_state = transport == CodexProviderTransport::HttpOnly
            || upstream_request
                .client_metadata()
                .is_none_or(Value::is_object);
        // 有历史会话却缺少任一侧 turn ID 时，WS 无法证明这是新轮次。
        // 宁可沿用既有处理，也不在未知的工具调用/重放边界重新注入候选。
        let known_ws_turn = transport == CodexProviderTransport::HttpOnly
            || previous_session.as_ref().is_none_or(|previous| {
                previous
                    .client_turn_id
                    .as_deref()
                    .zip(original_client_turn_id.as_deref())
                    .is_some_and(|(previous, current)| !previous.is_empty() && !current.is_empty())
            });
        if can_project_state
            && known_ws_turn
            && !continuation_requested
            && !same_turn
            && upstream_request.previous_response_id().is_none()
            && let Some(manager) = &self.turn_state
            && let Some(token) = manager
                .select(
                    lease.account(),
                    upstream_model.as_str(),
                    &upstream_request
                        .turn_state_binding
                        .expect("account boundary binding"),
                )
                .await
        {
            // 显式覆盖优先级：清掉可覆盖生成头的原始值，不改业务 input。
            upstream_request
                .passthrough_headers
                .remove("x-codex-turn-state");
            for key in ["turnState", "turn_state", "x-codex-turn-state"] {
                upstream_request.body_mut().remove(key);
                if let Some(metadata) = upstream_request
                    .body_mut()
                    .get_mut("client_metadata")
                    .and_then(Value::as_object_mut)
                {
                    metadata.remove(key);
                }
            }
            upstream_request.turn_state = Some(token);
            upstream_request.managed_turn_state = true;
            // WS transport 在每次 response.create 序列化前把该值投影到
            // client_metadata，覆盖旧值但保留其他 metadata；不能仅改握手头。
        }
        let metadata = ProviderCallMetadata::new(
            provider_kind,
            upstream_model.clone(),
            lease.account_id().clone(),
            UpstreamTransport::new(transport_name(transport)).map_err(|_| {
                provider_error(ProviderErrorKind::Protocol, UpstreamSendState::NotSent)
            })?,
        )
        .with_selection_observation(ProviderSelectionObservation::new(
            account_selection_wait_ms,
            lease.capacity_snapshot(),
        ));
        let response_store = upstream_request.store();
        let session_capture =
            (!continuation_requested || previous_session.is_some()).then(|| OpenAiSessionCapture {
                account_id: lease.account_id().as_str().to_owned(),
                credential_revision: matches!(
                    lease.authentication(),
                    crate::credential::CodexRuntimeAuthentication::ApiKey(_)
                )
                .then_some(lease.account().revision().get()),
                conversation_id: upstream_request.local_conversation_id.clone(),
                turn_state: upstream_request.turn_state.clone(),
                client_turn_id: original_client_turn_id,
                reasoning_effort_override: upstream_request
                    .semantics(
                        previous_session
                            .as_ref()
                            .and_then(|state| state.reasoning_effort_override.as_deref()),
                    )
                    .reasoning_effort_override,
                response_store,
                continuation_scope: None,
            });
        let allows_account_state_mutation = lease.allows_account_state_mutation();
        let session_affinity_key_hash = session_affinity
            .as_ref()
            .map(|affinity| affinity.key_hash().to_owned());
        let session_affinity_key = session_affinity.map(CodexSessionAffinity::into_key);
        let websocket_retry_count = match context.transport() {
            AttemptTransport::Retry(retry_index) => retry_index.get(),
            AttemptTransport::Default | AttemptTransport::Fallback => 0,
        };
        let events = cold_response_stream(ColdResponse {
            turn_state: self.turn_state.clone(),
            client: self
                .client
                .for_account(lease.account())
                .map_err(|_| {
                    provider_error(ProviderErrorKind::Unavailable, UpstreamSendState::NotSent)
                })?
                .with_authentication(lease.authentication())
                .with_routing_affinity(guardian_parent.map(|(_, affinity)| affinity))
                .with_connection_budget(context.connection_budget().clone())
                .with_response_control(context.response_control().cloned()),
            response_origin: self.responses_url.clone(),
            request: upstream_request,
            upstream_model: upstream_model.clone(),
            transport_policy: transport,
            context,
            selector: Arc::clone(&self.selector),
            quota: Arc::clone(&self.quota),
            catalog: Arc::clone(&self.catalog),
            lease: Arc::clone(&lease),
            output_started_at,
            session_affinity_key,
            session_affinity_key_hash,
            session_transport_recovery: self.session_transport_recovery.clone(),
            guardian_routing: self.guardian_routing.clone(),
            websocket_retry_count,
            stream_max_retries: self.stream_max_retries,
            session_capture,
        });
        let stream = ProviderStream::new(metadata, events, lease);
        Ok(if allows_account_state_mutation {
            stream.with_filtered_account_feedback(
                Arc::clone(&self.account_feedback),
                openai_failure_affects_account_score,
            )
        } else {
            stream
        })
    }
}

fn translate_chat_request(
    generate: &GenerateRequest,
) -> Result<Option<GenerateRequest>, ProviderError> {
    let source = generate.protocol_payload();
    if source.protocol() != gateway_protocol::chat_completions::CHAT_PROTOCOL {
        return Ok(None);
    }
    let invalid = || {
        provider_error(
            ProviderErrorKind::InvalidRequest,
            UpstreamSendState::NotSent,
        )
    };
    let mut body = gateway_protocol::chat_completions::responses::convert_request(source.body())
        .map_err(|error| {
            if error.is_target_unsupported()
                && gateway_protocol::chat_completions::validate_request(source.body()).is_ok()
            {
                provider_error(ProviderErrorKind::Unsupported, UpstreamSendState::NotSent)
            } else {
                invalid()
            }
        })?;
    crate::compat::shorten_translated_call_ids(&mut body);
    let payload = gateway_core::operation::ProtocolPayload::json_object(PROVIDER_NAME, body)
        .map_err(|_| invalid())?
        .with_context(source.context().clone());
    Ok(Some(generate.clone().with_protocol_payload(payload)))
}
