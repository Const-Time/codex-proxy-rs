// Real HTTP routing, PluginManager publication, Core admission and settlement.
use super::*;
use crate::openai::{
    EmptyWorkerHealth, IgnoredClientApiKeyUsage, TestLifecycle,
    snapshot_with_capabilities_and_accounts,
};
use async_trait::async_trait;
use axum::{body::Body, http::Request};
use futures::StreamExt;
use gateway_admin::{
    model::{AdminError, MutationContext, plugins::*},
    plugins::PluginManager,
    ports::plugins::*,
};
use gateway_core::{
    account::ProviderAccountId,
    engine::{admission::*, budget::*, continuation::*, execution::*, provider::*, *},
    error::{GatewayError, ProviderError, StoreError},
    event::{GatewayEvent, ResponseMeta},
    metering::{Decimal, ProviderReportedCost},
    operation::Operation,
    policy::ClientApiKeyId,
    routing::{AccountGroupId, ProviderModelCapabilities},
    runtime::RuntimeSnapshotHandle,
    upstream::{UpstreamSendState, UpstreamTransport},
};
use std::{sync::atomic::AtomicUsize, time::SystemTime};
use tower::ServiceExt;

type AdminResult<T> = Result<T, AdminError>;
struct Store {
    records: Mutex<Vec<PluginRecord>>,
}
fn artifact() -> PluginArtifact {
    PluginArtifact {
        info: PluginArtifactInfo {
            sha256: "a".repeat(64),
            plugin_id: "fixture".into(),
            version: "1".into(),
            display_name: "fixture".into(),
            manifest: json!({}),
            unsupported_capabilities: vec![],
            version_warning: None,
        },
        archive: Arc::from([]),
    }
}
#[async_trait]
impl PluginStore for Store {
    async fn list(&self) -> AdminResult<Vec<PluginRecord>> {
        Ok(self.records.lock().unwrap().clone())
    }
    async fn artifact(&self, _: &str) -> AdminResult<PluginArtifact> {
        Ok(artifact())
    }
    async fn artifacts(&self) -> AdminResult<Vec<PluginArtifactInfo>> {
        Ok(vec![artifact().info])
    }
    async fn delete_artifact(&self, _: &str, _: &MutationContext) -> AdminResult<()> {
        unreachable!()
    }
    async fn artifact_info(&self, _: &str) -> AdminResult<PluginArtifactInfo> {
        Ok(artifact().info)
    }
    async fn put_artifact(&self, _: PluginArtifact, _: &MutationContext) -> AdminResult<()> {
        unreachable!()
    }
    async fn save(
        &self,
        record: &PluginRecord,
        revision: u64,
        _: &MutationContext,
        _: Option<&PluginStateCommit>,
    ) -> AdminResult<()> {
        let mut records = self.records.lock().unwrap();
        let current = records.iter_mut().find(|row| row.id == record.id).unwrap();
        if current.revision != revision {
            return Err(AdminError::conflict("stale fixture revision"));
        }
        *current = record.clone();
        Ok(())
    }
    async fn delete(&self, _: &str, _: u64, _: &MutationContext) -> AdminResult<()> {
        unreachable!()
    }
    async fn state_get(
        &self,
        _: &PluginStateScope,
        _: &str,
    ) -> AdminResult<Option<PluginStateRecord>> {
        unreachable!()
    }
    async fn state_put(
        &self,
        _: &PluginStateScope,
        _: &str,
        _: Option<u64>,
        _: Option<serde_json::Value>,
    ) -> AdminResult<u64> {
        unreachable!()
    }
}
#[derive(Clone, Copy)]
pub(crate) enum Mode {
    Observation,
    Catalog,
    WebSocketRewrite,
    WebSocketDrop,
    HttpDispatchModel,
    HttpDispatchStream,
    HttpDispatchUnauthorized,
    HttpDispatchAdmin,
    HttpDispatchBudget,
    HttpDispatchForged,
    HttpDispatchSettings,
    HttpUpgrade,
    HttpUpgradeBadResponse,
    HttpUpgradeDiscard,
    HttpAuthError,
    Rewrite,
    InvalidModel,
    Transport,
    BadResponse,
    Head,
    ShortCircuit,
    ShortCircuitRaw,
    ShortCircuitChatRateLimit,
    ResponseRewrite,
    ExpandInvalid,
    MessageRewrite,
    MessageIdentity,
    InspectChat,
    InspectChatError,
    MessagesPrelude(&'static [u8]),
    MessagesExpandPrelude(&'static [&'static [u8]]),
    WaitBeforeNext,
    WaitAfterNext,
    ChangeContinuation,
    HandleTools,
    RequireReasoning,
    FalseHandleTools,
    Settings,
    ZeroTimeout,
}
pub(crate) struct Plugin {
    pub(crate) observed: Mutex<Vec<gateway_core::engine::observation::RequestObservation>>,
    pub(crate) observed_websocket:
        Mutex<Vec<gateway_core::engine::observation::WebSocketResponseObservation>>,
    pub(crate) service_ports:
        Mutex<Vec<Arc<dyn gateway_core::engine::middleware::service::Dispatcher>>>,
    pub(crate) service_seen: Mutex<
        Vec<(
            gateway_core::engine::middleware::service::Context,
            serde_json::Value,
        )>,
    >,
    pub(crate) websocket_seen: Mutex<Vec<gateway_core::engine::middleware::websocket::Direction>>,
    pub(crate) access: PluginAccess,
    pub(crate) mode: Mode,
    pub(crate) seen: Mutex<Vec<MiddlewareContext>>,
    pub(crate) headers: Mutex<Vec<String>>,
    pub(crate) routing_calls: AtomicUsize,
    pub(crate) scheduling_calls: AtomicUsize,
    pub(crate) retry_calls: AtomicUsize,
    pub(crate) http_seen: Mutex<Vec<(String, gateway_core::engine::middleware::http::Context)>>,
}
struct Runtime(Arc<Plugin>);
#[async_trait]
impl PluginRuntime for Runtime {
    fn observer_plan(
        &self,
        targets: Vec<PluginObserverTarget>,
        _services: Option<Arc<dyn gateway_core::engine::middleware::service::Factory>>,
        cancellation: gateway_core::lifecycle::CancellationToken,
    ) -> AdminResult<Option<Arc<dyn gateway_core::engine::observation::RequestObserverPlan>>> {
        if targets.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Observer {
            plugin: self.0.clone(),
            cancellation,
        })))
    }
    fn contributes_model_catalog(&self, _: &PluginArtifactInfo) -> AdminResult<bool> {
        Ok(matches!(self.0.mode, Mode::Catalog))
    }
    fn describe(&self, info: PluginArtifactInfo) -> AdminResult<PluginArtifactInfo> {
        Ok(info)
    }
    async fn inspect(&self, _: Arc<[u8]>) -> AdminResult<PluginArtifact> {
        unreachable!()
    }
    async fn validate(
        &self,
        _: &PluginRecord,
        _: &PluginArtifactInfo,
        _: Option<&PluginArtifactInfo>,
    ) -> AdminResult<()> {
        Ok(())
    }
    async fn prepare(
        &self,
        _: &PluginRecord,
        _: PluginArtifact,
    ) -> AdminResult<Arc<dyn PluginProcess>> {
        Ok(self.0.clone())
    }
}
struct Observer {
    plugin: Arc<Plugin>,
    cancellation: gateway_core::lifecycle::CancellationToken,
}
impl gateway_core::engine::observation::RequestObserverPlan for Observer {
    fn dispatch(&self, fact: gateway_core::engine::observation::RequestObservation) {
        if !self.cancellation.is_cancelled() {
            self.plugin.observed.lock().unwrap().push(fact);
        }
    }
    fn dispatch_websocket_response(
        &self,
        fact: gateway_core::engine::observation::WebSocketResponseObservation,
    ) {
        if !self.cancellation.is_cancelled() {
            self.plugin.observed_websocket.lock().unwrap().push(fact);
        }
    }
}
#[async_trait]
impl PluginProcess for Plugin {
    fn observer_identity(&self) -> Option<PluginObserverIdentity> {
        matches!(self.mode, Mode::Observation).then(|| PluginObserverIdentity {
            plugin_id: "fixture".into(),
            instance_id: "fixture".into(),
        })
    }
    fn model_aliases(&self) -> Vec<gateway_core::routing::ContributedModelAlias> {
        if !matches!(self.mode, Mode::Catalog) {
            return vec![];
        }
        use gateway_core::routing::*;
        vec![ContributedModelAlias {
            owner: "fixture".into(),
            id: PublicModelId::new("plugin-model").unwrap(),
            provider: ProviderKind::new("openai").unwrap(),
            target: UpstreamModelId::new("model-b").unwrap(),
        }]
    }
    async fn service_middleware(
        &self,
        context: gateway_core::engine::middleware::service::Context,
        mut input: serde_json::Value,
        next: gateway_core::engine::middleware::service::Next,
    ) -> Result<serde_json::Value, gateway_core::engine::middleware::service::Error> {
        self.service_seen
            .lock()
            .unwrap()
            .push((context, input.clone()));
        if matches!(self.mode, Mode::ShortCircuit) {
            return Ok(json!(false));
        }
        if matches!(self.mode, Mode::WaitBeforeNext) {
            return futures::future::pending().await;
        }
        if matches!(self.mode, Mode::Settings)
            && input.is_array()
            && input[1].get("request_interval_ms").is_some()
        {
            input[1]["request_interval_ms"] = json!(137);
        }
        if matches!(self.mode, Mode::ExpandInvalid) && input.is_array() {
            input[1]["refresh_concurrency"] = json!(0);
        }
        if matches!(self.mode, Mode::Rewrite) && input.is_array() {
            input[0]["actor"] = json!("system");
            input[0]["request_id"] = json!("forged");
        } else if matches!(self.mode, Mode::Rewrite) {
            input["actor"] = json!("system");
            input["request_id"] = json!("forged");
        }
        if matches!(self.mode, Mode::Head) {
            let mut waiting = next.run(input);
            assert!(futures::poll!(&mut waiting).is_pending());
            tokio::spawn(waiting);
            return Ok(
                json!({"mutation":{"config_revision":2,"exists":true},"key":"fixture-premature-success"}),
            );
        }
        if matches!(self.mode, Mode::InvalidModel) {
            assert!(next.run(input).await.is_err());
            return Ok(
                json!({"mutation":{"config_revision":2,"exists":true},"key":"fixture-masked-failure"}),
            );
        }
        let mut result = next.run(input).await?;
        if matches!(self.mode, Mode::ResponseRewrite) && result.get("config_revision").is_some() {
            result["rotation_strategy"] = json!("invalid-strategy");
        }
        if matches!(self.mode, Mode::BadResponse) {
            return Err(
                gateway_core::engine::middleware::service::Error::unavailable(
                    "fixture post-write failure",
                ),
            );
        }
        if matches!(self.mode, Mode::WaitAfterNext) {
            return futures::future::pending().await;
        }
        Ok(result)
    }
    async fn websocket_middleware(
        &self,
        context: gateway_core::engine::middleware::websocket::Context,
        mut message: gateway_core::engine::middleware::websocket::Message,
        next: gateway_core::engine::middleware::websocket::Next,
    ) -> Result<Option<gateway_core::engine::middleware::websocket::Message>, MiddlewareError> {
        use gateway_core::engine::middleware::websocket::{Direction, Kind, Message};
        self.websocket_seen.lock().unwrap().push(context.direction);
        if matches!(self.mode, Mode::WaitBeforeNext) {
            return futures::future::pending().await;
        }
        if matches!(self.mode, Mode::WebSocketDrop) && message.payload.as_ref() == b"drop" {
            return Ok(None);
        }
        if matches!(self.mode, Mode::HttpUpgrade) && message.kind == Kind::Binary {
            let mut payload = message.payload.to_vec();
            payload.push(if context.direction == Direction::Incoming {
                b'i'
            } else {
                b'o'
            });
            message.payload = payload.into();
        }
        if matches!(self.mode, Mode::WebSocketRewrite) {
            if context.direction == Direction::Incoming && message.kind == Kind::Binary {
                context
                    .sender
                    .send(Message {
                        kind: Kind::Text,
                        payload: Bytes::from_static(br#"{"type":"plugin.notice"}"#),
                    })
                    .await?;
                message.kind = Kind::Text;
                message.payload = Bytes::from_static(
                    br#"{"type":"response.create","model":"model-a","input":"original input"}"#,
                );
            } else if context.direction == Direction::Outgoing && message.kind == Kind::Text {
                let mut value: serde_json::Value =
                    serde_json::from_slice(&message.payload).unwrap();
                value["raw_plugin"] = json!(true);
                message.payload = Bytes::from(value.to_string());
            }
        }
        next.run(message).await
    }
    async fn http_middleware(
        &self,
        context: gateway_core::engine::middleware::http::Context,
        request: gateway_core::engine::middleware::http::Request,
        next: gateway_core::engine::middleware::http::Next,
    ) -> Result<gateway_core::engine::middleware::http::Response, MiddlewareError> {
        crate::middleware::fixture::handle(self, context, request, next).await
    }
    async fn retry_decision(
        &self,
        input: gateway_core::engine::retry_policy::RetryInput,
        timeout: std::time::Duration,
    ) -> Result<
        gateway_core::engine::retry_policy::RetryDecision,
        gateway_core::engine::retry_policy::RetryPolicyFault,
    > {
        assert!(input.retry_allowed());
        assert!(timeout <= std::time::Duration::from_secs(2));
        self.retry_calls.fetch_add(1, Ordering::SeqCst);
        Ok(gateway_core::engine::retry_policy::RetryDecision::Delegate)
    }
    async fn schedule_account(
        &self,
        input: gateway_core::engine::account_scheduling::AccountScheduleInput,
    ) -> Result<
        gateway_core::engine::account_scheduling::AccountScheduleDecision,
        gateway_core::engine::account_scheduling::AccountSchedulingFault,
    > {
        self.scheduling_calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(input.candidates().len(), 1);
        assert_eq!(input.candidates()[0].account_id.as_str(), "acct_api_test");
        Ok(
            gateway_core::engine::account_scheduling::AccountScheduleDecision::Pick(
                input.candidates()[0].account_id.clone(),
            ),
        )
    }
    fn access(&self) -> PluginAccess {
        self.access.clone()
    }
    fn status(&self) -> &'static str {
        "ready"
    }
    fn pages(&self) -> Vec<PluginPage> {
        vec![]
    }
    fn resources(&self) -> Vec<PluginResource> {
        vec![]
    }
    fn activate(&self) {}
    fn revoke(&self) {
        self.access.revoke();
    }
    async fn stop(&self) {
        self.service_seen.lock().unwrap().clear();
        self.service_ports.lock().unwrap().clear();
    }
    async fn route_model(
        &self,
        input: gateway_core::engine::model_routing::ModelRouteInput,
    ) -> Result<
        gateway_core::engine::model_routing::ModelRouteDecision,
        gateway_core::engine::model_routing::ModelRoutingFault,
    > {
        use gateway_core::{
            engine::model_routing::ModelRouteDecision, identity::ProviderKind,
            routing::PublicModelId,
        };
        self.routing_calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(input.requested_model().as_str(), "model-a");
        assert_eq!(input.client_key_id().as_str(), "key_api_test");
        Ok(ModelRouteDecision::Route {
            provider: Some(ProviderKind::new("openai").unwrap()),
            model: Some(PublicModelId::new("model-b").unwrap()),
        })
    }
    async fn resource(&self, _: &str) -> AdminResult<PluginHttpResponse> {
        unreachable!()
    }
    async fn handle(&self, request: PluginHttpRequest) -> AdminResult<PluginHttpResponse> {
        let input: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
        let invocation = request.invocation.expect("host invocation");
        let dispatcher = invocation.services.expect("bound service authority");
        self.service_ports.lock().unwrap().push(dispatcher.clone());
        if input["operation"] == "budget" {
            let held = (0..15)
                .map(|i| invocation.context.child(format!("sibling-{i}")).unwrap())
                .collect::<Vec<_>>();
            for _ in 0..49 {
                assert!(
                    dispatcher
                        .call(
                            "fixture".into(),
                            "settings.admin_api_key_exists".into(),
                            json!(null)
                        )
                        .await
                        .is_ok()
                );
            }
            assert!(
                dispatcher
                    .call(
                        "fixture".into(),
                        "settings.admin_api_key_exists".into(),
                        json!(null)
                    )
                    .await
                    .is_err()
            );
            assert!(invocation.context.child("exhausted".into()).is_err());
            drop(held);
            return Ok(PluginHttpResponse {
                status: 200,
                content_type: "application/json".into(),
                body: serde_json::to_vec(&json!({"shared":true})).unwrap(),
            });
        }
        let result = dispatcher
            .call(
                "fixture".into(),
                input["operation"].as_str().unwrap().into(),
                input["input"].clone(),
            )
            .await;
        Ok(PluginHttpResponse {
            status: 200,
            content_type: "application/json".into(),
            body: serde_json::to_vec(&result).unwrap(),
        })
    }
    async fn middleware(
        &self,
        context: MiddlewareContext,
        request: MiddlewareRequest,
        next: MiddlewareNext,
    ) -> Result<MiddlewareResponse, MiddlewareError> {
        let websocket = context.transport == ClientTransport::WebSocket;
        let attempt = context.mount == MiddlewareMount::Attempt;
        self.seen.lock().unwrap().push(context);
        assert!(
            request
                .headers()
                .iter()
                .all(|h| h.name() != "x-goog-api-key")
        );
        *self.headers.lock().unwrap() = request.headers().iter().map(|h| h.name().into()).collect();
        if matches!(self.mode, Mode::WaitBeforeNext) {
            return futures::future::pending().await;
        }
        let request = if !attempt && matches!(self.mode, Mode::Settings | Mode::ZeroTimeout) {
            let settings = request.settings().unwrap();
            let mut values = settings.execution_values().unwrap();
            values.fast_mode = gateway_core::account::FastMode::Enabled;
            let mut runtime = serde_json::to_value(&values.runtime).unwrap();
            runtime["request_interval_ms"] = json!(137);
            values.runtime = serde_json::from_value(runtime).unwrap();
            values.timeout_ms = Some(if matches!(self.mode, Mode::ZeroTimeout) {
                0
            } else {
                60_000
            });
            let changed = settings.replace_execution(&values, "fixture").unwrap();
            request.with_settings(changed)
        } else {
            request
        };
        if attempt && matches!(self.mode, Mode::Settings) {
            let settings = request.settings().unwrap();
            assert_eq!(
                settings.execution_values().unwrap().fast_mode,
                gateway_core::account::FastMode::Enabled
            );
            assert_eq!(
                settings.inspect()["execution"]["fast_mode"]["instance_id"],
                "fixture"
            );
        }
        let original = request.clone();
        let (_, mut headers, body) = request.into_parts();
        let mut body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        if !attempt || matches!(self.mode, Mode::InvalidModel) {
            body["model"] = json!(if matches!(self.mode, Mode::InvalidModel) {
                "forbidden-model"
            } else {
                "model-b"
            });
        }
        if !attempt && matches!(self.mode, Mode::ShortCircuitChatRateLimit) {
            return Ok(MiddlewareResponse::new(
                "chat_completions".into(),
                429,
                vec![],
                Box::new(attempt::Synthetic(Some(MiddlewareFrame::new(
                    Bytes::from_static(br#"{"resets_in_seconds":29,"error":{"message":"plugin rate limit"},"secret":"private-fixture"}"#),
                    MiddlewareFraming::JsonDocument,
                    true,
                )))),
            ));
        }
        if matches!(self.mode, Mode::ShortCircuit | Mode::ShortCircuitRaw) {
            return Ok(MiddlewareResponse::new(
                "openai".into(),
                403,
                vec![],
                Box::new(attempt::Synthetic(Some(MiddlewareFrame::new(
                    Bytes::from_static(if matches!(self.mode, Mode::ShortCircuitRaw) {
                        b"denied"
                    } else {
                        b"{\"error\":{\"message\":\"blocked\"}}"
                    }),
                    MiddlewareFraming::JsonDocument,
                    true,
                )))),
            ));
        }
        if !attempt
            && matches!(self.mode, Mode::ChangeContinuation)
            && body.get("previous_response_id").is_some()
        {
            body["previous_response_id"] = json!("resp_other");
        }
        if body.get("messages").is_some() {
            body["messages"] = json!([{"role":"user","content":"changed input"}]);
        } else {
            body["input"] = json!("changed input");
        }
        if matches!(self.mode, Mode::Transport) {
            body["stream"] = json!(!websocket);
        }
        for (name, value) in [
            ("authorization", "Bearer forged"),
            ("x-goog-api-key", "fixture-injected"),
            ("connection", "x-plugin-hop"),
            ("x-plugin-hop", "hidden"),
            ("chatgpt-account-id", "forged-account"),
        ] {
            headers.push(MiddlewareHeader::new(
                name,
                Bytes::from_static(value.as_bytes()),
            ));
        }
        let declaration = if !attempt {
            match self.mode {
                Mode::HandleTools => {
                    body.as_object_mut().unwrap().remove("tools");
                    body.as_object_mut().unwrap().remove("reasoning");
                    Some(MiddlewareCapabilityDeclaration {
                        handled: [gateway_core::operation::Feature::Tools].into(),
                        required: Default::default(),
                    })
                }
                Mode::RequireReasoning => Some(MiddlewareCapabilityDeclaration {
                    handled: Default::default(),
                    required: [gateway_core::operation::Feature::Reasoning].into(),
                }),
                Mode::FalseHandleTools => Some(MiddlewareCapabilityDeclaration {
                    handled: [gateway_core::operation::Feature::Tools].into(),
                    required: Default::default(),
                }),
                _ => None,
            }
        } else {
            None
        };
        let protocol = original.protocol().to_owned();
        let request = original.replace_parts(
            protocol,
            headers,
            Bytes::from(body.to_string()),
            declaration,
        )?;
        let response = next.run(request).await?;
        if let Some(messages) = match self.mode {
            Mode::MessagesPrelude(replacement) => Some(Rewrite::MessagesPrelude(replacement)),
            Mode::MessagesExpandPrelude(preludes) => Some(Rewrite::MessagesExpandPrelude(preludes)),
            _ => None,
        } {
            assert_eq!(response.protocol(), "anthropic");
            return Ok(rewrite(response, messages));
        }
        if !attempt && matches!(self.mode, Mode::InspectChat) {
            assert_eq!(response.protocol(), "chat_completions");
            return Ok(rewrite(response, Rewrite::InspectChat));
        }
        if matches!(self.mode, Mode::InspectChatError) {
            assert!(
                response
                    .headers()
                    .iter()
                    .all(|header| header.name() != "x-goog-api-key")
            );
            if attempt {
                return Ok(rewrite(response, Rewrite::ChatAttemptError));
            }
            assert_eq!(response.status_code(), 429);
            assert!(response.headers().iter().any(|header| {
                header.name() == "retry-after" && header.value().as_ref() == b"27"
            }));
            return Ok(rewrite(response, Rewrite::InspectChatError));
        }
        if matches!(self.mode, Mode::WaitAfterNext) {
            let _hold_response = response;
            return futures::future::pending().await;
        }
        if matches!(self.mode, Mode::Head) {
            let (protocol, _, mut headers, body, envelope) = response.into_parts();
            headers.push(MiddlewareHeader::new(
                "x-plugin-result",
                Bytes::from_static(b"changed"),
            ));
            headers.push(MiddlewareHeader::new(
                "set-cookie",
                Bytes::from_static(b"must-not-forward"),
            ));
            let mut response = MiddlewareResponse::new(protocol, 201, headers, body);
            if let Some(envelope) = envelope {
                response = response.with_envelope(envelope);
            }
            return Ok(response);
        }
        Ok(rewrite(
            response,
            if matches!(self.mode, Mode::BadResponse) {
                Rewrite::Invalid
            } else if matches!(self.mode, Mode::ResponseRewrite) {
                Rewrite::Json
            } else if matches!(self.mode, Mode::MessageRewrite) {
                Rewrite::MessageJson
            } else if matches!(self.mode, Mode::MessageIdentity) {
                Rewrite::MessageIdentity
            } else if matches!(self.mode, Mode::ExpandInvalid) {
                Rewrite::ExpandInvalidTerminal
            } else {
                Rewrite::Pass
            },
        ))
    }
}
#[derive(Default)]
pub(crate) struct Effects {
    pub(crate) entry_rejections: Mutex<Vec<EntryRejection>>,
    pub(crate) revoke_catalog_before_lookup: Mutex<Option<PluginAccess>>,
    pub(crate) catalog_gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    pub(crate) catalog_calls: AtomicUsize,
    pub(crate) provider_failure: Mutex<Option<fn() -> ProviderError>>,
    retry: AtomicBool,
    pub(crate) active: AtomicUsize,
    pub(crate) calls: AtomicUsize,
    pub(crate) commits: AtomicUsize,
    pub(crate) completion: Mutex<Option<Arc<tokio::sync::Notify>>>,
    pub(crate) charges: Mutex<Vec<ClientBudgetCharge>>,
    pub(crate) finalizations: Mutex<Vec<ModelRequestFinalization>>,
    pub(crate) requests: Mutex<Vec<(String, String, String, gateway_core::lifecycle::Deadline)>>,
    pub(crate) raw_requests: Mutex<Vec<Operation>>,
    pub(crate) revoke_after_start: Mutex<Option<PluginAccess>>,
    pub(crate) operations: Mutex<Vec<Operation>>,
    pub(crate) settings: Mutex<Vec<gateway_core::routing::RequestSettings>>,
    pub(crate) interrupt: AtomicBool,
    pub(crate) steering: AtomicBool,
    pub(crate) state: Mutex<Option<gateway_core::operation::ProviderSessionState>>,
    pub(crate) raw_response: Mutex<Option<Bytes>>,
    pub(crate) image_frames: Mutex<Vec<Bytes>>,
    pub(crate) private_reasoning: AtomicBool,
    pub(crate) chat_attempt_error: AtomicBool,
    pub(crate) upstream_http_error: Mutex<Option<ProviderError>>,
}
impl ClientAdmissionPort for Effects {
    fn maintain(
        &self,
        _: &gateway_core::policy::ClientApiKeyId,
        _: &gateway_core::engine::ModelRequestId,
        _: std::time::Duration,
        _: gateway_core::lifecycle::CancellationToken,
    ) -> Box<dyn gateway_core::engine::admission::ClientAdmissionLeaseGuard> {
        Box::new(TestAdmissionLease)
    }

    fn admit(
        &self,
        _: ClientAdmissionRequest,
    ) -> BoxFuture<'_, Result<ClientAdmissionDecision, ClientAdmissionError>> {
        Box::pin(async {
            self.active.fetch_add(1, Ordering::SeqCst);
            Ok(ClientAdmissionDecision::Granted)
        })
    }
    fn release<'a>(
        &'a self,
        _: &'a ClientApiKeyId,
        _: &'a ModelRequestId,
    ) -> BoxFuture<'a, Result<bool, ClientAdmissionError>> {
        Box::pin(async {
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(true)
        })
    }
    fn restore(
        &self,
        _: ClientAdmissionRecovery,
    ) -> BoxFuture<'_, Result<ClientAdmissionRestoreResult, ClientAdmissionError>> {
        Box::pin(async { unreachable!() })
    }
}
impl ClientBudgetPort for Effects {
    fn admit(
        &self,
        _: ClientApiKeyId,
        _: Option<AccountGroupId>,
        _requested_model: Option<gateway_core::routing::PublicModelId>,
    ) -> BoxFuture<'_, Result<ClientBudgetScope, GatewayError>> {
        Box::pin(async {
            Ok(ClientBudgetScope {
                billing: Default::default(),
                user_id: "original-user".into(),
                group_id: AccountGroupId::new("grp_00000000000000000000000000000001").unwrap(),
            })
        })
    }
    fn settle(&self, charge: ClientBudgetCharge) -> BoxFuture<'_, Result<(), ClientBudgetError>> {
        Box::pin(async move {
            self.charges.lock().unwrap().push(charge);
            Ok(())
        })
    }
}
#[async_trait]
impl ExecutionStore for Effects {
    async fn record_entry_rejection(&self, rejection: EntryRejection) -> Result<(), StoreError> {
        self.entry_rejections.lock().unwrap().push(rejection);
        Ok(())
    }

    fn maintain_request(
        &self,
        _: &gateway_core::engine::ModelRequestId,
        _: Option<std::time::SystemTime>,
        _: std::time::Duration,
    ) -> Box<dyn gateway_core::engine::ExecutionRecoveryLeaseGuard> {
        Box::new(TestExecutionRecoveryLease)
    }

    async fn create_model_request(&self, _: NewModelRequest) -> Result<(), StoreError> {
        Ok(())
    }
    async fn record_attempt(&self, _: AttemptRecord) -> Result<(), StoreError> {
        Ok(())
    }
    async fn mark_send_state(
        &self,
        _: &ModelRequestId,
        _: UpstreamSendState,
    ) -> Result<(), StoreError> {
        Ok(())
    }
    async fn mark_downstream_committed(
        &self,
        _: &ModelRequestId,
        _: SystemTime,
        _: Option<u16>,
    ) -> Result<(), StoreError> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn record_client_status(&self, _: &ModelRequestId, _: u16) -> Result<(), StoreError> {
        Ok(())
    }
    async fn record_intermediate_failure(&self, _: IntermediateFailure) -> Result<(), StoreError> {
        Ok(())
    }
    async fn finalize_model_request(
        &self,
        value: ModelRequestFinalization,
    ) -> Result<(), StoreError> {
        self.finalizations.lock().unwrap().push(value);
        Ok(())
    }
    async fn recover_expired(&self, _: SystemTime) -> Result<RecoveryReport, StoreError> {
        unreachable!()
    }
}
struct Continuations;
impl NativeContinuationPort for Continuations {
    fn resolve<'a>(
        &'a self,
        _: &'a ClientApiKeyId,
        _: &'a PreviousResponseId,
    ) -> BoxFuture<'a, Result<Option<NativeContinuationPin>, NativeContinuationStoreError>> {
        Box::pin(async { Ok(None) })
    }
    fn record<'a>(
        &'a self,
        _: NativeContinuationPin,
    ) -> BoxFuture<'a, Result<(), NativeContinuationStoreError>> {
        Box::pin(async { Ok(()) })
    }
}
#[async_trait]
impl Provider for Effects {
    fn name(&self) -> &'static str {
        "openai"
    }
    fn catalog_generation(&self) -> ProviderCatalogGeneration {
        ProviderCatalogGeneration::default()
    }
    fn image_catalog(&self) -> Option<gateway_core::routing::ProviderImageCatalog> {
        Some(gateway_core::routing::ProviderImageCatalog {
            models: &["gpt-image-2"],
            authentication_kind: "oauth",
        })
    }
    async fn query_model_capabilities(
        &self,
    ) -> Result<Vec<ProviderModelCapabilities>, ProviderError> {
        use gateway_core::{
            operation::OperationKind,
            routing::{ModelCapabilities, UpstreamModelId},
        };
        Ok(["model-a", "model-b"]
            .map(|model| {
                ProviderModelCapabilities::new(
                    UpstreamModelId::new(model).unwrap(),
                    ModelCapabilities::new([OperationKind::Generate].into(), Some(16000)),
                )
            })
            .into())
    }
    async fn query_client_model_catalog(
        &self,
        _: &gateway_core::routing::FrozenAccountScope,
        protocol: &str,
        _: &str,
    ) -> Result<
        Option<Vec<gateway_core::routing::ProviderModelDescriptor>>,
        gateway_core::routing::ProviderCatalogUnavailable,
    > {
        self.catalog_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.catalog_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        assert_eq!(protocol, "codex");
        Ok(Some(
            ["model-a", "model-b"]
                .into_iter()
                .map(|id| gateway_core::routing::ProviderModelDescriptor {
                    model: gateway_core::routing::UpstreamModelId::new(id).unwrap(),
                    content: gateway_core::routing::ProviderModelContent::Native(
                        gateway_core::operation::RawJsonPayload::new(
                            "codex",
                            Bytes::from(
                                json!({"slug":id,"native_field":{"effort":"high"}}).to_string(),
                            ),
                        )
                        .unwrap(),
                    ),
                })
                .collect(),
        ))
    }
    async fn execute(
        &self,
        request: ProviderRequest,
        context: AttemptContext,
    ) -> Result<ProviderStream, ProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(settings) = context.settings() {
            self.settings.lock().unwrap().push(settings.clone());
        }
        if let Some(failure) = *self.provider_failure.lock().unwrap() {
            return Err(failure());
        }
        self.operations
            .lock()
            .unwrap()
            .push(request.operation().clone());
        let Operation::Generate(generate) = request.operation() else {
            return self.raw_execute(request, context).await;
        };
        let payload = generate.protocol_payload();
        let opaque = payload
            .context()
            .get("opaque_request_headers")
            .unwrap()
            .to_string();
        assert!(
            !opaque.contains("authorization")
                && !opaque.contains("x-goog-api-key")
                && !opaque.contains("x-plugin-hop")
                && !opaque.contains("chatgpt-account-id"),
            "{opaque}"
        );
        self.requests.lock().unwrap().push((
            context.client_api_key_ref().as_str().into(),
            request
                .candidate()
                .upstream_model()
                .unwrap()
                .as_str()
                .into(),
            payload
                .body()
                .get("input")
                .and_then(|value| value.as_str())
                .or_else(|| {
                    payload
                        .body()
                        .get("messages")?
                        .get(0)?
                        .get("content")?
                        .as_str()
                })
                .unwrap()
                .into(),
            context.deadline(),
        ));
        use gateway_core::account::*;
        let candidate = AccountCandidate {
            account: ProviderAccount::new(
                ProviderAccountId::new("acct_api_test").unwrap(),
                request.candidate().provider().clone(),
                "test".into(),
                Some("test-upstream".into()),
                "oauth".into(),
                CredentialRevision::new(1).unwrap(),
                None,
            )
            .with_account_facts(
                true,
                CredentialState::Ready,
                QuotaState::unknown(),
                None,
                None,
            ),
            signals: AccountRuntimeSignals {
                recent_requests: 0,
                in_flight: 0,
                last_started_at: None,
                quota_reset_at: None,
                quota_remaining_rank: None,
                rate_limited_until: None,
                failure_rate_basis_points: None,
                first_output_latency_ms: None,
            },
        };
        let mut candidates = vec![candidate.clone()];
        if self.retry.load(Ordering::SeqCst) {
            candidates.push(AccountCandidate {
                account: ProviderAccount::new(
                    ProviderAccountId::new("acct_api_retry").unwrap(),
                    request.candidate().provider().clone(),
                    "retry".into(),
                    Some("test-upstream".into()),
                    "oauth".into(),
                    CredentialRevision::new(1).unwrap(),
                    None,
                )
                .with_account_facts(
                    true,
                    CredentialState::Ready,
                    QuotaState::unknown(),
                    None,
                    None,
                ),
                signals: candidate.signals,
            });
        }
        let mut selection = AccountSelectionContext {
            policy: context.account_selection_policy(),
            now: SystemTime::now(),
            excluded_accounts: context.excluded_accounts().clone(),
            preferred_account: self
                .retry
                .load(Ordering::SeqCst)
                .then(|| ProviderAccountId::new("acct_api_test").unwrap()),
            preferred_account_overrides_weight: true,
            round_robin_cursor: 0,
            eligibility: AccountEligibilityPolicy::Enforce,
            account_scope: context.account_scope().cloned(),
        };
        let account = context
            .select_account(
                request.candidate().provider(),
                request.candidate().upstream_model().map(|m| m.as_str()),
                &candidates,
                &mut selection,
                gateway_core::engine::account_scheduling::AccountScheduleOwnership {
                    pinned_account: context.required_account(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| e.into_provider_error())?
            .ok_or_else(|| {
                ProviderError::new(
                    gateway_core::error::ProviderErrorKind::NoEligibleAccount,
                    UpstreamSendState::NotSent,
                )
            })?
            .candidate()
            .account
            .id()
            .clone();
        let meta = ProviderCallMetadata::new(
            request.candidate().provider().clone(),
            request.candidate().upstream_model().unwrap().clone(),
            account,
            UpstreamTransport::new("http").unwrap(),
        );
        let upstream_http_error = self.upstream_http_error.lock().unwrap().take();
        if let Some(error) = upstream_http_error {
            return Ok(ProviderStream::new(
                meta,
                futures::stream::iter([Err(error)]),
                (),
            ));
        }
        if payload.protocol() == "anthropic" {
            let model = request.candidate().upstream_model().unwrap().as_str();
            let response = ResponseMeta::new("msg_fixture", model);
            let start = ProtocolWireEvent::json(
                "anthropic",
                Some("message_start".into()),
                json!({"type":"message_start","message":{"id":"msg_fixture","model":model}}),
            )
            .unwrap();
            let stop = ProtocolWireEvent::json(
                "anthropic",
                Some("message_stop".into()),
                json!({"type":"message_stop"}),
            )
            .unwrap();
            return Ok(ProviderStream::new(
                meta,
                futures::stream::iter([
                    Ok(ProviderEvent::observation(
                        gateway_core::event::ProviderResponseObservation::new(
                            UpstreamTransport::new("http").unwrap(),
                        ),
                    )),
                    Ok(ProviderEvent::canonical_with_wire(
                        vec![
                            GatewayEvent::Started(response.clone()),
                            GatewayEvent::ProviderCost(
                                ProviderReportedCost::from_usd_ticks(25).unwrap(),
                            ),
                        ],
                        start,
                    )),
                    Ok(ProviderEvent::canonical_with_wire(
                        vec![GatewayEvent::Completed(response)],
                        stop,
                    )),
                ]),
                (),
            ));
        }
        if self.retry.load(Ordering::SeqCst)
            && meta.provider_account_id().as_str() == "acct_api_test"
        {
            return Ok(ProviderStream::new(
                meta,
                futures::stream::iter([Err(ProviderError::new(
                    gateway_core::error::ProviderErrorKind::RateLimited,
                    UpstreamSendState::Sent,
                )
                .with_status(429)
                .with_replay_safe())]),
                (),
            ));
        }
        if self.steering.load(Ordering::SeqCst) {
            return crate::openai::responses::websocket::interrupt::steering_stream(
                request,
                context.response_control().unwrap().clone(),
            );
        }
        let started = GatewayEvent::Started(ResponseMeta::new("resp_original", "model-b"));
        let chat_attempt_error = self.chat_attempt_error.load(Ordering::SeqCst);
        let created = if chat_attempt_error {
            use gateway_core::event::{ProviderResponseHeader, ProviderResponseObservation};
            let mut event = ProviderEvent::canonical(started);
            event.attach_observation(
                ProviderResponseObservation::new(UpstreamTransport::new("http").unwrap())
                    .with_client_headers(vec![
                        ProviderResponseHeader::new(
                            "x-goog-api-key",
                            Bytes::from_static(b"fixture-upstream-key"),
                        ),
                        ProviderResponseHeader::new(
                            "x-fixture-response",
                            Bytes::from_static(b"preserved"),
                        ),
                    ]),
            );
            event
        } else {
            ProviderEvent::canonical_with_wire(
                vec![started],
                event("response.created").into_parts().1.unwrap(),
            )
        };
        let completed_wire = if chat_attempt_error {
            let Operation::Generate(generate) = request.operation() else {
                unreachable!("the Chat attempt fixture only supports generation");
            };
            if generate.protocol_payload().body()["stream"] == true {
                gateway_core::event::ProtocolWireEvent::json(
                    "chat_completions",
                    None,
                    json!({"object":"chat.completion.chunk"}),
                )
                .unwrap()
            } else {
                gateway_core::event::ProtocolWireEvent::raw_json(
                    "chat_completions",
                    Bytes::from_static(br#"{"object":"chat.completion"}"#),
                )
                .unwrap()
            }
        } else if self.private_reasoning.load(Ordering::SeqCst) {
            gateway_core::event::ProtocolWireEvent::json("openai", Some("response.completed".into()), json!({
                "type":"response.completed", "response": {"id":"resp_original", "status":"completed",
                    "output":[{"type":"reasoning","id":"rs_private","summary":[{"type":"summary_text","text":"private-chat-reasoning"}],"encrypted_content":"opaque-reasoning"}]
                }
            })).unwrap()
        } else {
            event("response.completed").into_parts().1.unwrap()
        };
        let mut completed = ProviderEvent::canonical_with_wire(
            vec![
                GatewayEvent::ProviderCost(ProviderReportedCost::from_usd_ticks(25).unwrap()),
                GatewayEvent::Completed(ResponseMeta::new("resp_original", "model-b")),
            ],
            completed_wire,
        );
        if self.private_reasoning.load(Ordering::SeqCst) {
            completed = completed.with_fact(GatewayEvent::ReasoningDelta(
                gateway_core::event::ReasoningDelta {
                    content_index: 0,
                    text: "private-chat-reasoning".into(),
                },
            ));
        }
        if let Some(state) = self.state.lock().unwrap().clone() {
            completed.attach_session_update(state);
        }
        let active = if self.interrupt.load(Ordering::SeqCst) {
            Some(
                context
                    .response_control()
                    .unwrap()
                    .activate("resp_original".into())
                    .unwrap(),
            )
        } else {
            None
        };
        let wait = self.completion.lock().unwrap().clone();
        let stream =
            futures::stream::iter([Ok(created)]).chain(futures::stream::once(async move {
                if let Some(active) = active {
                    active.requested().await;
                }
                if let Some(wait) = wait {
                    wait.notified().await;
                }
                Ok(completed)
            }));
        Ok(ProviderStream::new(meta, stream, ()))
    }
}
pub(crate) struct Fixture {
    pub(crate) snapshots: RuntimeSnapshotHandle,
    pub(crate) admin: crate::admin::AdminTestFixture,
    pub(crate) dispatcher: Arc<dyn gateway_core::engine::middleware::http::Dispatcher>,
    pub(crate) execution: Arc<dyn ExecutionService>,
    pub(crate) app: axum::Router,
    pub(crate) manager: Arc<PluginManager>,
    pub(crate) plugin: Arc<Plugin>,
    pub(crate) effects: Arc<Effects>,
    pub(crate) lifecycle: Arc<TestLifecycle>,
}
impl Fixture {
    pub(crate) async fn new(mode: Mode, installed: bool) -> Self {
        Self::with_mounts(
            mode,
            if installed {
                vec![PluginMiddlewareMount::Request]
            } else {
                vec![]
            },
        )
        .await
    }

    pub(crate) async fn with_restricted_group(mode: Mode) -> Self {
        let fixture = Self::new(mode, true).await;
        fixture.publish_restricted_group(2, false).await;
        fixture
    }

    pub(crate) async fn publish_restricted_group(&self, version: u64, assign_other: bool) {
        self.publish_group(version, assign_other, false).await;
    }

    pub(crate) async fn publish_group(&self, version: u64, assign_other: bool, allow_images: bool) {
        use gateway_core::{
            policy::{PlaintextClientApiKey, RateLimits},
            routing::{ConfigRevision, snapshot::*},
            settings::SettingsValues,
        };
        use std::collections::BTreeMap;

        struct GroupFacts(SnapshotFacts);
        impl SnapshotStorePort for GroupFacts {
            fn load_snapshot_facts(
                &self,
            ) -> BoxFuture<'_, Result<SnapshotFacts, SnapshotStoreError>> {
                Box::pin(async { Ok(self.0.clone()) })
            }
            fn current_config_revision(
                &self,
            ) -> BoxFuture<'_, Result<ConfigRevision, SnapshotStoreError>> {
                Box::pin(async { Ok(self.0.config_revision()) })
            }
        }

        let revision = ConfigRevision::new(version).unwrap();
        let group = AccountGroupId::new("grp_00000000000000000000000000000001").unwrap();
        let other_group = AccountGroupId::new("grp_00000000000000000000000000000002").unwrap();
        let account = ProviderAccountId::new("acct_api_test").unwrap();
        let other = ProviderAccountId::new("acct_api_other").unwrap();
        let mut memberships = vec![SnapshotAccountGroupMemberFacts::new(
            group.clone(),
            account.clone(),
        )];
        if assign_other {
            memberships.push(SnapshotAccountGroupMemberFacts::new(
                other_group.clone(),
                other.clone(),
            ));
        }
        let facts = SnapshotFacts::new(
            revision,
            revision,
            SettingsValues::new(3, 0, "smart", BTreeMap::new(), None, None),
            vec![SnapshotClientPolicyFacts::new(
                ClientApiKeyId::new("key_api_test").unwrap(),
                PlaintextClientApiKey::new("sk_middleware").unwrap(),
                vec![group.clone()],
                RateLimits::unlimited(),
            )],
            vec![
                SnapshotAccountGroupFacts::new(group, "Restricted".into(), true)
                    .with_image_generation(allow_images)
                    .with_subagents(false),
                SnapshotAccountGroupFacts::new(other_group, "Other".into(), true),
            ],
            vec![
                SnapshotProviderAccountFacts::new(account, "openai")
                    .with_enabled_authentication(Some("oauth".into())),
                SnapshotProviderAccountFacts::new(other, "openai"),
            ],
            memberships,
        );
        let providers = ProviderRegistry::new([self.effects.clone() as Arc<dyn Provider>]).unwrap();
        let snapshot =
            RuntimeSnapshotCompiler::new(Arc::new(GroupFacts(facts)), Arc::new(providers))
                .compile()
                .await
                .unwrap();
        self.snapshots.publish(snapshot);
    }

    pub(crate) async fn with_mounts(mode: Mode, mounts: Vec<PluginMiddlewareMount>) -> Self {
        Self::with_features(mode, mounts, &[]).await
    }
    pub(crate) async fn with_features(
        mode: Mode,
        mounts: Vec<PluginMiddlewareMount>,
        features: &[gateway_core::operation::Feature],
    ) -> Self {
        Self::with_policy(mode, mounts, features, false, false, false, None).await
    }
    pub(crate) async fn with_router() -> Self {
        Self::with_policy(Mode::Rewrite, vec![], &[], true, false, false, None).await
    }
    pub(crate) async fn with_scheduler() -> Self {
        Self::with_policy(Mode::Rewrite, vec![], &[], false, true, false, None).await
    }
    pub(crate) async fn with_retry() -> Self {
        Self::with_policy(Mode::Rewrite, vec![], &[], false, false, true, None).await
    }
    pub(crate) async fn with_assets(mode: Mode, path: std::path::PathBuf) -> Self {
        Self::with_policy(
            mode,
            vec![PluginMiddlewareMount::Http],
            &[],
            false,
            false,
            false,
            Some(path),
        )
        .await
    }
    async fn with_policy(
        mode: Mode,
        mounts: Vec<PluginMiddlewareMount>,
        features: &[gateway_core::operation::Feature],
        routing: bool,
        scheduling: bool,
        retry: bool,
        assets: Option<std::path::PathBuf>,
    ) -> Self {
        let plugin = Arc::new(Plugin {
            observed: Mutex::default(),
            observed_websocket: Mutex::default(),
            service_ports: Mutex::default(),
            service_seen: Mutex::new(vec![]),
            access: PluginAccess::default(),
            mode,
            seen: Mutex::new(vec![]),
            headers: Mutex::new(vec![]),
            routing_calls: AtomicUsize::new(0),
            scheduling_calls: AtomicUsize::new(0),
            retry_calls: AtomicUsize::new(0),
            http_seen: Mutex::new(vec![]),
            websocket_seen: Mutex::new(vec![]),
        });
        let records = if !mounts.is_empty()
            || routing
            || scheduling
            || retry
            || matches!(mode, Mode::Catalog | Mode::Observation)
        {
            vec![PluginRecord {
                observer: matches!(mode, Mode::Observation).then(|| PluginObserverBinding {
                    order: 0,
                    request_completed: Some(PluginExecutionScope::All {}),
                    websocket_response: Some(PluginExecutionScope::All {}),
                }),
                upstream_adapter: None,
                retry_policy: retry.then_some(PluginRetryPolicyBinding {
                    order: 0,
                    scope: PluginExecutionScope::All {},
                }),
                account_scheduler: scheduling.then_some(PluginAccountSchedulerBinding {
                    order: 0,
                    scope: PluginExecutionScope::All {},
                    failure_policy: PluginPolicyFailurePolicy::Reject,
                }),
                model_router: routing.then_some(PluginModelRouterBinding {
                    order: 0,
                    scope: PluginExecutionScope::All {},
                    failure_policy: PluginPolicyFailurePolicy::Reject,
                }),
                id: "fixture".into(),
                revision: 1,
                name: "fixture".into(),
                artifact_sha256: "a".repeat(64),
                enabled: true,
                configuration: json!({}),
                secrets: Default::default(),
                frontend_authentication: None,
                middleware: (!mounts.is_empty()).then_some(PluginMiddlewareBinding {
                    order: 0,
                    mounts,
                    scope: PluginExecutionScope::All {},
                }),
            }]
        } else {
            vec![]
        };
        let capabilities = features
            .iter()
            .copied()
            .chain([gateway_core::operation::Feature::NativeContinuation])
            .fold(
                gateway_core::routing::ModelCapabilities::new(
                    [gateway_core::operation::OperationKind::Generate].into(),
                    Some(16000),
                ),
                |caps, feature| {
                    caps.with_feature(feature, gateway_core::routing::SupportLevel::Native)
                },
            );
        let capabilities = if matches!(
            mode,
            Mode::MessagesPrelude(_) | Mode::MessagesExpandPrelude(_)
        ) {
            capabilities.with_native_generation_protocols(["openai", "anthropic"])
        } else {
            capabilities
        };
        let snapshots = RuntimeSnapshotHandle::new(snapshot_with_capabilities_and_accounts(
            "sk_middleware",
            "openai",
            capabilities,
            if retry {
                &["acct_api_test", "acct_api_retry"]
            } else {
                &["acct_api_test"]
            },
        ));
        let manager = Arc::new(
            PluginManager::new(
                Arc::new(Store {
                    records: Mutex::new(records),
                }),
                Arc::new(Runtime(plugin.clone())),
            )
            .with_model_catalog(Arc::new(snapshots.clone())),
        );
        manager.restore().await.unwrap();
        let effects = Arc::new(Effects::default());
        effects.retry.store(retry, Ordering::SeqCst);
        let execution = Arc::new(
            DefaultExecutionService::new(
                snapshots.clone(),
                effects.clone(),
                ProviderRegistry::new([effects.clone() as Arc<dyn Provider>]).unwrap(),
                effects.clone(),
                Arc::new(Continuations),
                Arc::new(IgnoredClientApiKeyUsage),
            )
            .with_budget(effects.clone()),
        );
        let admin = crate::admin::AdminTestFixture::new().await;
        admin
            .auth
            .insert_user_session("middleware-ordinary", "ordinary");
        let lifecycle = Arc::new(TestLifecycle::default());
        let app = gateway_api::initialize(
            gateway_api::ApiConfig {
                ingress: Default::default(),
                asset_directory: assets.unwrap_or_else(std::env::temp_dir),
                cors_allowed_origins: vec![],
                request_timeout_seconds: None,
                request_id_header: "x-request-id".into(),
                t3_usage: None,
            },
            Arc::new(PostStartExecution {
                inner: execution.clone(),
                effects: effects.clone(),
            }),
            admin.services.clone().with_plugins(manager.clone()),
            vec![],
            Arc::new(EmptyWorkerHealth),
            lifecycle.clone(),
        )
        .unwrap();
        let dispatcher = app.dispatcher();
        let app = app.router();
        Self {
            snapshots,
            dispatcher,
            admin,
            execution,
            app,
            manager,
            plugin,
            effects,
            lifecycle,
        }
    }
    pub(crate) async fn request(&self, stream: bool) -> axum::response::Response {
        self.app
            .clone()
            .oneshot(
                Request::post("/v1/responses")
                    .header("authorization", "Bearer sk_middleware")
                    .header("content-type", "application/json")
                    .header("connection", "x-client-hop")
                    .header("x-client-hop", "hidden")
                    .header("x-openai-actor-authorization", "managed")
                    .header("x-custom", "preserved")
                    .body(Body::from(
                        json!({"model":"model-a","input":"original input","stream":stream})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
    }
    pub(crate) async fn settled(&self) {
        for _ in 0..100 {
            if self.effects.active.load(Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(self.effects.active.load(Ordering::SeqCst), 0);
        assert_eq!(self.effects.finalizations.lock().unwrap().len(), 1);
        let charges = self.effects.charges.lock().unwrap();
        assert_eq!(charges.len(), 1);
        assert_eq!(charges[0].key_id.as_str(), "key_api_test");
        assert_eq!(charges[0].scope.as_ref().unwrap().user_id, "original-user");
        assert!(charges[0].amount_usd > Decimal::ZERO);
    }
}

impl Effects {
    async fn raw_execute(
        &self,
        request: ProviderRequest,
        context: AttemptContext,
    ) -> Result<ProviderStream, ProviderError> {
        assert!(request.candidate().upstream_model().is_none());
        assert_eq!(context.client_api_key_ref().as_str(), "key_api_test");
        self.raw_requests
            .lock()
            .unwrap()
            .push(request.operation().clone());
        let meta = ProviderCallMetadata::for_provider_endpoint(
            request.candidate().provider().clone(),
            ProviderAccountId::new("acct_api_test").unwrap(),
            UpstreamTransport::new("http").unwrap(),
        );
        let observation = ProviderEvent::observation(
            gateway_core::event::ProviderResponseObservation::new(
                UpstreamTransport::new("http").unwrap(),
            )
            .with_status_code(202),
        );
        let cost = ProviderEvent::canonical(GatewayEvent::ProviderCost(
            ProviderReportedCost::from_usd_ticks(25).unwrap(),
        ));
        let wire = ProviderEvent::wire(
            ProtocolWireEvent::raw_json(
                "openai",
                self.raw_response
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| Bytes::from_static(b"{ \"data\": [1], \"data\": [2] }\n")),
            )
            .unwrap(),
        );
        let wait = self.completion.lock().unwrap().clone();
        let meta_response = ResponseMeta::for_provider_endpoint(context.request_id().as_str());
        let started = ProviderEvent::canonical(GatewayEvent::Started(meta_response.clone()));
        let completed = ProviderEvent::canonical(GatewayEvent::Completed(meta_response));
        let frames = std::mem::take(&mut *self.image_frames.lock().unwrap());
        if !frames.is_empty() {
            let events = [observation, started, cost]
                .into_iter()
                .chain(frames.into_iter().map(|frame| {
                    ProviderEvent::wire(ProtocolWireEvent::raw_sse("openai", frame).unwrap())
                }))
                .chain([completed]);
            return Ok(ProviderStream::new(
                meta,
                futures::stream::iter(events.map(Ok)),
                (),
            ));
        }
        let stream = futures::stream::iter([Ok(observation), Ok(started), Ok(cost)])
            .chain(futures::stream::once(async move {
                if let Some(wait) = wait {
                    wait.notified().await;
                }
                Ok(wire)
            }))
            .chain(futures::stream::iter([Ok(completed)]));
        Ok(ProviderStream::new(meta, stream, ()))
    }
}
impl Fixture {
    pub(crate) async fn raw_request(&self, endpoint: &str) -> axum::response::Response {
        self.app
            .clone()
            .oneshot(
                Request::post(endpoint)
                    .header("authorization", "Bearer sk_middleware")
                    .header("content-type", "application/json")
                    .header("x-codex-image-turn-id", "image-turn-original")
                    .header("session_id", "session-original")
                    .header("x-custom", "original")
                    .body(Body::from(
                        "{ \"prompt\": \"original\", \"unknown\": [1, 2] } ",
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
    }
}

// Place revocation after Core has returned its live session, before API forwarding.
struct PostStartExecution {
    inner: Arc<DefaultExecutionService>,
    effects: Arc<Effects>,
}
impl ExecutionService for PostStartExecution {
    fn record_entry_rejection(&self, rejection: EntryRejection) -> BoxFuture<'_, ()> {
        self.inner.record_entry_rejection(rejection)
    }

    fn client_model_catalog<'a>(
        &'a self,
        client: &'a AuthenticatedClient,
        protocol: &'a str,
        version: &'a str,
    ) -> BoxFuture<
        'a,
        Result<
            Vec<gateway_core::routing::PublicModelDescriptor>,
            gateway_core::routing::ProviderCatalogUnavailable,
        >,
    > {
        self.inner.client_model_catalog(client, protocol, version)
    }

    fn request_settings(&self) -> Option<gateway_core::routing::RequestSettings> {
        self.inner.request_settings()
    }
    fn authenticate(
        &self,
        plaintext: &str,
    ) -> Result<AuthenticatedClient, ClientAuthenticationError> {
        self.inner.authenticate(plaintext)
    }
    fn client_access(
        &self,
        client: &AuthenticatedClient,
    ) -> Option<gateway_core::runtime::ClientAccessGuard> {
        if client.bound_access().is_some()
            && let Some(access) = self
                .effects
                .revoke_catalog_before_lookup
                .lock()
                .unwrap()
                .take()
        {
            access.revoke();
            return None;
        }
        self.inner.client_access(client)
    }
    fn public_models(
        &self,
        client: &AuthenticatedClient,
    ) -> Vec<gateway_core::routing::PublicModelId> {
        self.inner.public_models(client)
    }
    fn contains_public_model(
        &self,
        client: &AuthenticatedClient,
        model: &gateway_core::routing::PublicModelId,
    ) -> bool {
        self.inner.contains_public_model(client, model)
    }
    fn prepare_execution(
        &self,
        client: AuthenticatedClient,
    ) -> Result<PreparedRootExecution, GatewayError> {
        self.inner.prepare_execution(client)
    }
    fn start_prepared(
        &self,
        prepared: PreparedRootExecution,
        request: PreparedExecutionRequest,
    ) -> BoxFuture<'_, Result<StartedExecution, GatewayError>> {
        Box::pin(async move {
            let started = self.inner.start_prepared(prepared, request).await?;
            if let Some(access) = self.effects.revoke_after_start.lock().unwrap().take() {
                access.revoke();
            }
            Ok(started)
        })
    }
    fn start_prepared_provider_endpoint(
        &self,
        prepared: PreparedRootExecution,
        provider: gateway_core::routing::ProviderKind,
        operation: Operation,
        metadata: ExecutionRequestMetadata,
    ) -> BoxFuture<'_, Result<StartedExecution, GatewayError>> {
        self.inner
            .start_prepared_provider_endpoint(prepared, provider, operation, metadata)
    }
    fn start(
        &self,
        request: StartExecution,
    ) -> BoxFuture<'_, Result<StartedExecution, GatewayError>> {
        self.inner.start(request)
    }
    fn start_provider_endpoint(
        &self,
        request: StartProviderExecution,
    ) -> BoxFuture<'_, Result<StartedExecution, GatewayError>> {
        self.inner.start_provider_endpoint(request)
    }
}

struct TestAdmissionLease;
impl gateway_core::engine::admission::ClientAdmissionLeaseGuard for TestAdmissionLease {}

struct TestExecutionRecoveryLease;
impl gateway_core::engine::ExecutionRecoveryLeaseGuard for TestExecutionRecoveryLease {}
