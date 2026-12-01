use super::*;
use gateway_core::{
    engine::{
        attempt_middleware::{AttemptMiddleware, AttemptNext, AttemptOutput},
        execution::PreparedExecutionRequest,
        middleware::MiddlewareError,
    },
    routing::{
        AccountGroupId,
        snapshot::{
            RuntimeSnapshotCompiler, SnapshotAccountGroupFacts, SnapshotAccountGroupMemberFacts,
            SnapshotClientPolicyFacts, SnapshotFacts, SnapshotProviderAccountFacts,
            SnapshotStoreError, SnapshotStorePort,
        },
    },
    settings::SettingsValues,
};

struct PolicySnapshot(SnapshotFacts);

impl SnapshotStorePort for PolicySnapshot {
    fn load_snapshot_facts(&self) -> BoxFuture<'_, Result<SnapshotFacts, SnapshotStoreError>> {
        Box::pin(async { Ok(self.0.clone()) })
    }

    fn current_config_revision(&self) -> BoxFuture<'_, Result<ConfigRevision, SnapshotStoreError>> {
        Box::pin(async { Ok(self.0.config_revision()) })
    }
}

struct NeverDispatched;

#[async_trait]
impl Provider for NeverDispatched {
    fn name(&self) -> &'static str {
        "openai"
    }

    fn catalog_generation(&self) -> ProviderCatalogGeneration {
        ProviderCatalogGeneration::default()
    }

    async fn query_model_capabilities(
        &self,
    ) -> Result<Vec<ProviderModelCapabilities>, ProviderError> {
        Ok(vec![ProviderModelCapabilities::new(
            UpstreamModelId::new("gpt-start").unwrap(),
            ModelCapabilities::new(BTreeSet::from([OperationKind::Generate]), None)
                .with_upstream_feature_validation(),
        )])
    }

    async fn execute(
        &self,
        _: ProviderRequest,
        _: AttemptContext,
    ) -> Result<ProviderStream, ProviderError> {
        panic!("denied operation must not reach any provider");
    }
}

struct ReplaceOperation(Operation);

impl AttemptMiddleware for ReplaceOperation {
    fn invoke(
        &self,
        _: ProviderRequest,
        _: AttemptContext,
        next: AttemptNext,
    ) -> BoxFuture<'static, Result<AttemptOutput, MiddlewareError>> {
        let operation = self.0.clone();
        Box::pin(async move { Ok(next.run(operation).await?.into_events().into()) })
    }
}

#[test]
fn image_and_subagent_policy_applies_before_admission_and_after_attempt_middleware() {
    block_on(async {
        let account = ProviderAccountId::new("acct_start").unwrap();
        let group = AccountGroupId::new("grp_00000000000000000000000000000001").unwrap();
        let revision = ConfigRevision::new(1).unwrap();
        let providers = Arc::new(
            ProviderRegistry::new([Arc::new(NeverDispatched) as Arc<dyn Provider>]).unwrap(),
        );
        let facts = SnapshotFacts::new(
            revision,
            revision,
            SettingsValues::new(3, 0, "smart", BTreeMap::new(), None, None),
            vec![SnapshotClientPolicyFacts::new(
                ClientApiKeyId::new("key_start_test").unwrap(),
                PlaintextClientApiKey::new("sk_start_test").unwrap(),
                vec![group.clone()],
                RateLimits::unlimited(),
            )],
            vec![
                SnapshotAccountGroupFacts::new(group.clone(), "Restricted features".into(), true)
                    .with_image_generation(false)
                    .with_subagents(false),
            ],
            vec![SnapshotProviderAccountFacts::new(account.clone(), "openai")],
            vec![SnapshotAccountGroupMemberFacts::new(group, account)],
        );
        let snapshot =
            RuntimeSnapshotCompiler::new(Arc::new(PolicySnapshot(facts)), providers.clone())
                .compile()
                .await
                .unwrap();
        let store = Arc::new(TrackingExecutionStore::default());
        let admissions = Arc::new(Admissions::default());
        let service = DefaultExecutionService::new(
            RuntimeSnapshotHandle::new(snapshot),
            store.clone(),
            providers.as_ref().clone(),
            admissions.clone(),
            Arc::new(UnusedContinuation),
            Arc::new(RecordingClientApiKeyUsage::default()),
        );
        let client = service.authenticate("sk_start_test").unwrap();
        for body in [
            json!({"client_metadata":{"x-openai-subagent":"guardian"}}),
            json!({"input":[{"type":"function_call","name":"spawn_agent"}]}),
        ] {
            let payload =
                ProtocolPayload::json_object("openai", body.as_object().unwrap().clone()).unwrap();
            let operation = Operation::Generate(GenerateRequest::from_protocol_payload(payload));
            client.check_group_permissions(&operation).unwrap();
        }
        for transport in [ClientTransport::HttpJson, ClientTransport::WebSocket] {
            for (body, context, code) in [
                (
                    json!({"model":"gpt-start","input":"hello","tools":[{"type":"image_generation"}]}),
                    json!({}),
                    "image_generation_disabled",
                ),
                (
                    json!({"model":"gpt-start","input":[{"type":"additional_tools","tools":[{"type":"image_generation"}]}]}),
                    json!({}),
                    "image_generation_disabled",
                ),
                (
                    json!({"model":"gpt-start","input":"hello","tool_choice":{"type":"allowed_tools","tools":[{"type":"image_generation"}]}}),
                    json!({}),
                    "image_generation_disabled",
                ),
                (
                    json!({"model":"gpt-start","input":"hello","tool_choice":{"type":"image_generation"}}),
                    json!({}),
                    "image_generation_disabled",
                ),
                (
                    json!({"model":"gpt-start","input":"hello","client_metadata":{"x-openai-subagent":"collab_spawn"}}),
                    json!({}),
                    "subagents_disabled",
                ),
                (
                    json!({"model":"gpt-start","input":"hello"}),
                    json!({"subagent":"thread_spawn"}),
                    "subagents_disabled",
                ),
                (
                    json!({"model":"gpt-start","input":"hello"}),
                    json!({"turn_metadata":r#"{"subagent_kind":"thread_spawn"}"#}),
                    "subagents_disabled",
                ),
            ] {
                let operation = Operation::Generate(GenerateRequest::from_protocol_payload(
                    ProtocolPayload::json_object("openai", body.as_object().unwrap().clone())
                        .unwrap()
                        .with_context(context.as_object().unwrap().clone()),
                ));
                let mut denied = request(&service, transport);
                denied.operation = operation.clone();
                let error = service.start(denied).await.err().unwrap();
                assert_eq!(error.client_error_code(), Some(code));
                assert!(!admissions.active.load(Ordering::SeqCst));

                let unmodified = request(&service, transport);
                let prepared = service
                    .prepare_execution(unmodified.client)
                    .unwrap()
                    .with_attempt_middleware(Arc::new(ReplaceOperation(operation)));
                let mut started = service
                    .start_prepared(
                        prepared,
                        PreparedExecutionRequest {
                            public_model: unmodified.public_model,
                            operation: unmodified.operation,
                            metadata: unmodified.metadata,
                        },
                    )
                    .await
                    .unwrap();
                let error = started.session.next_event().await.unwrap_err();
                let EngineError::Provider(error) = error else {
                    panic!("expected policy rejection: {error}")
                };
                assert_eq!(error.send_state(), UpstreamSendState::NotSent);
                assert_eq!(
                    GatewayError::from_provider(&error).client_error_code(),
                    Some(code)
                );
                started.session.detach_finalize().await;
                assert!(store.attempts.lock().unwrap().is_empty());
            }
        }
    });
}
