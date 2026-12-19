use gateway_core::settings::SettingsValues;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::executor::block_on;
use futures::future::BoxFuture;

use gateway_core::engine::AttemptContext;
use gateway_core::engine::provider::{
    Provider, ProviderCatalogGeneration, ProviderModelCapabilities, ProviderRegistry,
    ProviderRequest, ProviderStream,
};
use gateway_core::error::{ProviderError, ProviderErrorKind};
use gateway_core::operation::OperationKind;
use gateway_core::policy::{ClientApiKeyId, PlaintextClientApiKey, RateLimits};
use gateway_core::routing::snapshot::{
    RuntimeSnapshotCompileError, RuntimeSnapshotCompiler, SnapshotAccountGroupFacts,
    SnapshotAccountGroupMemberFacts, SnapshotClientPolicyFacts, SnapshotFacts,
    SnapshotProviderAccountFacts, SnapshotStoreError, SnapshotStorePort,
};
use gateway_core::routing::{
    ConfigRevision, ModelCapabilities, ModelPresentation, ProviderKind, PublicModelId,
    UpstreamModelId,
};
use gateway_core::upstream::UpstreamSendState;

#[derive(Clone)]
struct TestSnapshotStore {
    facts: Arc<Mutex<Result<SnapshotFacts, SnapshotStoreError>>>,
    current_revision: Arc<Mutex<Result<ConfigRevision, SnapshotStoreError>>>,
}

impl TestSnapshotStore {
    fn new(facts: Result<SnapshotFacts, SnapshotStoreError>) -> Self {
        let current_revision = facts.as_ref().map(facts_revision).map_err(Clone::clone);
        Self {
            facts: Arc::new(Mutex::new(facts)),
            current_revision: Arc::new(Mutex::new(current_revision)),
        }
    }
}

impl SnapshotStorePort for TestSnapshotStore {
    fn load_snapshot_facts(&self) -> BoxFuture<'_, Result<SnapshotFacts, SnapshotStoreError>> {
        Box::pin(async move { self.facts.lock().expect("facts lock").clone() })
    }

    fn current_config_revision(&self) -> BoxFuture<'_, Result<ConfigRevision, SnapshotStoreError>> {
        Box::pin(async move { self.current_revision.lock().expect("revision lock").clone() })
    }
}

struct PublishingCatalogProvider {
    generation: AtomicU64,
    queries: AtomicUsize,
}

enum TestCatalogProvider {
    Unavailable,
    Empty,
    Sourced(Vec<gateway_core::account::ProviderAccountId>),
    Entries(Vec<ProviderModelCapabilities>),
}

#[async_trait]
impl Provider for TestCatalogProvider {
    fn name(&self) -> &'static str {
        "alpha"
    }

    fn catalog_generation(&self) -> ProviderCatalogGeneration {
        ProviderCatalogGeneration::new(0)
    }

    fn image_catalog(&self) -> Option<gateway_core::routing::ProviderImageCatalog> {
        Some(gateway_core::routing::ProviderImageCatalog {
            models: &["image-a", "image-b", "image-c"],
            authentication_kind: "oauth",
        })
    }

    async fn query_model_capabilities(
        &self,
    ) -> Result<Vec<ProviderModelCapabilities>, ProviderError> {
        match self {
            Self::Unavailable => Err(ProviderError::new(
                ProviderErrorKind::Unavailable,
                UpstreamSendState::NotSent,
            )),
            Self::Empty => Ok(Vec::new()),
            Self::Entries(entries) => Ok(entries.clone()),
            Self::Sourced(accounts) => Ok(vec![
                ProviderModelCapabilities::new(
                    UpstreamModelId::new("upstream-model").unwrap(),
                    ModelCapabilities::new(
                        std::collections::BTreeSet::from([OperationKind::Generate]),
                        None,
                    ),
                )
                .with_presentation(ModelPresentation::new(
                    Some("Catalog model".to_owned()),
                    None,
                ))
                .with_catalog_accounts(accounts.iter().cloned().collect()),
            ]),
        }
    }

    async fn execute(
        &self,
        _: ProviderRequest,
        _: AttemptContext,
    ) -> Result<ProviderStream, ProviderError> {
        Err(ProviderError::new(
            ProviderErrorKind::Unavailable,
            UpstreamSendState::NotSent,
        ))
    }
}

#[async_trait]
impl Provider for PublishingCatalogProvider {
    fn name(&self) -> &'static str {
        "alpha"
    }

    fn catalog_generation(&self) -> ProviderCatalogGeneration {
        ProviderCatalogGeneration::new(self.generation.load(Ordering::SeqCst))
    }

    async fn query_model_capabilities(
        &self,
    ) -> Result<Vec<ProviderModelCapabilities>, ProviderError> {
        if self.queries.fetch_add(1, Ordering::SeqCst) == 0 {
            self.generation.store(1, Ordering::SeqCst);
        }
        Ok(vec![
            ProviderModelCapabilities::new(
                UpstreamModelId::new("upstream-model").expect("model"),
                ModelCapabilities::new(
                    std::collections::BTreeSet::from([OperationKind::Generate]),
                    None,
                ),
            )
            .with_presentation(ModelPresentation::new(
                Some("Upstream Model".to_owned()),
                None,
            )),
        ])
    }

    async fn execute(
        &self,
        _: ProviderRequest,
        _: AttemptContext,
    ) -> Result<ProviderStream, ProviderError> {
        Err(ProviderError::new(
            ProviderErrorKind::Unavailable,
            UpstreamSendState::NotSent,
        ))
    }
}

#[test]
fn compiler_should_reject_revision_changed_during_consistent_read() {
    let facts = facts(1, 2);
    let compiler = compiler(Arc::new(TestSnapshotStore::new(Ok(facts))));

    let error = block_on(compiler.compile()).expect_err("revision drift must fail closed");

    assert_eq!(error, RuntimeSnapshotCompileError::RevisionChanged);
}

#[test]
fn compiler_should_preserve_passthrough_when_provider_catalog_is_unavailable() {
    let providers =
        ProviderRegistry::new([Arc::new(TestCatalogProvider::Unavailable) as Arc<dyn Provider>])
            .expect("provider registry");
    let compiler = RuntimeSnapshotCompiler::new(
        Arc::new(TestSnapshotStore::new(Ok(facts(3, 3)))),
        Arc::new(providers),
    );

    let snapshot = block_on(compiler.compile()).expect("compile snapshot");
    let provider = ProviderKind::new("alpha").expect("provider");

    assert_eq!(snapshot.revision().get(), 3);
    assert!(snapshot.contains_public_model_for_provider(
        &PublicModelId::new("unknown-upstream-model").expect("model"),
        &provider,
    ));
    assert_eq!(snapshot.mapped_model("public-model"), "upstream-model");
    assert_eq!(snapshot.client_policies().count(), 1);
}

#[test]
fn known_empty_catalog_should_report_model_not_found() {
    let providers =
        ProviderRegistry::new([Arc::new(TestCatalogProvider::Empty) as Arc<dyn Provider>])
            .expect("provider registry");
    let compiler = RuntimeSnapshotCompiler::new(
        Arc::new(TestSnapshotStore::new(Ok(facts(3, 3)))),
        Arc::new(providers),
    );
    let snapshot = block_on(compiler.compile()).expect("compile empty catalog");
    assert!(
        snapshot
            .public_models_for_provider(&ProviderKind::new("alpha").unwrap())
            .is_empty()
    );
    let error = snapshot
        .plan(
            &PublicModelId::new("public-model").expect("model"),
            &super::operation(),
            snapshot.all_account_scope(),
            &gateway_core::routing::RoutingContext {
                required_provider: Some(ProviderKind::new("alpha").expect("provider")),
                ..gateway_core::routing::RoutingContext::default()
            },
        )
        .expect_err("a successfully published empty catalog proves model absence");

    assert_eq!(
        error,
        gateway_core::error::RoutingError::ModelNotFound {
            model: "public-model".to_owned(),
            mapped_model: "upstream-model".to_owned(),
        },
    );
}

#[test]
fn compiler_retries_when_provider_publishes_catalog_during_compilation() {
    let provider = Arc::new(PublishingCatalogProvider {
        generation: AtomicU64::new(0),
        queries: AtomicUsize::new(0),
    });
    let providers =
        ProviderRegistry::new([provider.clone() as Arc<dyn Provider>]).expect("provider registry");
    let compiler = RuntimeSnapshotCompiler::new(
        Arc::new(TestSnapshotStore::new(Ok(facts(3, 3)))),
        Arc::new(providers),
    );

    let snapshot = block_on(compiler.compile()).expect("stable catalog snapshot");

    assert_eq!(provider.queries.load(Ordering::SeqCst), 2);
    assert_eq!(
        snapshot
            .provider_catalog_generations()
            .get(&ProviderKind::new("alpha").expect("provider"))
            .map(|generation| generation.get()),
        Some(1),
    );
    let profiles =
        snapshot.public_model_profiles_for_provider(&ProviderKind::new("alpha").expect("provider"));
    assert_eq!(
        profiles
            .iter()
            .map(|profile| profile.model().as_str())
            .collect::<Vec<_>>(),
        vec!["public-model", "upstream-model"],
    );
}

#[test]
fn compiler_should_freeze_valid_client_min_versions() {
    let store = Arc::new(TestSnapshotStore::new(Ok(facts_with_min_versions(
        1,
        1,
        Some("26.825.6671".to_owned()),
        Some("0.40.0".to_owned()),
    ))));

    let snapshot = block_on(compiler(store).compile()).expect("valid min versions");

    assert_eq!(
        snapshot
            .min_codex_client_versions()
            .desktop()
            .map(ToString::to_string)
            .as_deref(),
        Some("26.825.6671")
    );
    assert_eq!(
        snapshot
            .min_codex_client_versions()
            .cli()
            .map(ToString::to_string)
            .as_deref(),
        Some("0.40.0")
    );
}

#[test]
fn compiler_should_reject_invalid_persisted_client_min_version() {
    let store = Arc::new(TestSnapshotStore::new(Ok(facts_with_min_versions(
        1,
        1,
        None,
        Some("v0.40.0".to_owned()),
    ))));

    assert_eq!(
        block_on(compiler(store).compile()).expect_err("invalid min version"),
        RuntimeSnapshotCompileError::InvalidData
    );
}

fn facts(config_revision: u64, observed_current_revision: u64) -> SnapshotFacts {
    facts_with_min_versions(config_revision, observed_current_revision, None, None)
}

fn facts_with_min_versions(
    config_revision: u64,
    observed_current_revision: u64,
    desktop: Option<String>,
    cli: Option<String>,
) -> SnapshotFacts {
    SnapshotFacts::new(
        revision(config_revision),
        revision(observed_current_revision),
        SettingsValues::new(
            3,
            50,
            "smart",
            BTreeMap::from([("public-model".to_owned(), "upstream-model".to_owned())]),
            desktop,
            cli,
        ),
        vec![SnapshotClientPolicyFacts::new(
            ClientApiKeyId::new("key_one").expect("key ID"),
            PlaintextClientApiKey::new("sk_test").expect("plaintext key"),
            Vec::new(),
            RateLimits::unlimited(),
        )],
        Vec::<SnapshotAccountGroupFacts>::new(),
        Vec::<SnapshotProviderAccountFacts>::new(),
        Vec::<SnapshotAccountGroupMemberFacts>::new(),
    )
}

fn facts_revision(facts: &SnapshotFacts) -> ConfigRevision {
    facts.config_revision()
}

fn compiler(store: Arc<dyn SnapshotStorePort>) -> RuntimeSnapshotCompiler {
    RuntimeSnapshotCompiler::new(store, Arc::new(ProviderRegistry::default()))
}

fn revision(value: u64) -> ConfigRevision {
    ConfigRevision::new(value).expect("positive revision")
}

#[test]
fn catalog_visibility_requires_a_source_account_in_the_current_scope() {
    use gateway_core::account::ProviderAccountId;
    use gateway_core::routing::AccountGroupId;
    let source = ProviderAccountId::new("acct_source").unwrap();
    let other = ProviderAccountId::new("acct_other").unwrap();
    let group = AccountGroupId::new("grp_00000000000000000000000000000001").unwrap();
    for (member, visible) in [(source.clone(), true), (other.clone(), false)] {
        let facts = SnapshotFacts::new(
            revision(1),
            revision(1),
            SettingsValues::new(
                3,
                0,
                "smart",
                BTreeMap::from([("alias".to_owned(), "upstream-model".to_owned())]),
                None,
                None,
            ),
            vec![SnapshotClientPolicyFacts::new(
                ClientApiKeyId::new("key_catalog").unwrap(),
                PlaintextClientApiKey::new("sk_catalog").unwrap(),
                vec![group.clone()],
                RateLimits::unlimited(),
            )],
            vec![SnapshotAccountGroupFacts::new(
                group.clone(),
                "Catalog scope".to_owned(),
                true,
            )],
            vec![
                SnapshotProviderAccountFacts::new(source.clone(), "alpha"),
                SnapshotProviderAccountFacts::new(other.clone(), "alpha"),
            ],
            vec![SnapshotAccountGroupMemberFacts::new(group.clone(), member)],
        );
        let providers = ProviderRegistry::new([Arc::new(TestCatalogProvider::Sourced(vec![
            source.clone(),
        ])) as Arc<dyn Provider>])
        .unwrap();
        let snapshot = block_on(
            RuntimeSnapshotCompiler::new(
                Arc::new(TestSnapshotStore::new(Ok(facts))),
                Arc::new(providers),
            )
            .compile(),
        )
        .unwrap();
        let snapshot = snapshot
            .with_model_aliases(vec![gateway_core::routing::ContributedModelAlias {
                owner: "catalog-plugin".into(),
                id: PublicModelId::new("plugin-alias").unwrap(),
                provider: ProviderKind::new("alpha").unwrap(),
                target: UpstreamModelId::new("upstream-model").unwrap(),
            }])
            .unwrap();
        let scope = snapshot.client_policies().next().unwrap().account_scope();
        let listed = snapshot.public_models_for_scope(scope);
        assert_eq!(!listed.is_empty(), visible);
        for name in ["alias", "upstream-model", "plugin-alias"] {
            assert_eq!(
                snapshot.contains_public_model_for_scope(
                    &PublicModelId::from_client_wire(name).unwrap(),
                    scope
                ),
                visible
            );
        }
        assert_eq!(
            !snapshot.public_model_profiles_for_scope(scope).is_empty(),
            visible
        );
    }
}

#[test]
fn image_models_require_one_eligible_account_with_both_account_and_group_access() {
    use gateway_core::account::{AccountModelAccess, AccountModelAccessMode, ProviderAccountId};
    use gateway_core::routing::AccountGroupId;

    let member = ProviderAccountId::new("acct_member").unwrap();
    let outside = ProviderAccountId::new("acct_outside").unwrap();
    let key = ProviderAccountId::new("acct_api_key").unwrap();
    let group = AccountGroupId::new("grp_00000000000000000000000000000001").unwrap();
    let account_access = AccountModelAccess::new(
        AccountModelAccessMode::Allowlist,
        vec!["image-a".into(), "image-b".into()],
    )
    .unwrap();
    let group_access =
        AccountModelAccess::new(AccountModelAccessMode::Denylist, vec!["image-b".into()]).unwrap();
    // 有些兼容上游的文本目录也会列出生图型号，不能由此向 API Key 账号开放 Images。
    let collision = ProviderModelCapabilities::new(
        UpstreamModelId::new("image-c").unwrap(),
        ModelCapabilities::new([OperationKind::Generate].into(), None),
    );
    for (auth, catalog) in [
        (Some("oauth"), TestCatalogProvider::Unavailable),
        (
            Some("api_key"),
            TestCatalogProvider::Entries(vec![collision]),
        ),
        (None, TestCatalogProvider::Empty),
    ] {
        let facts = SnapshotFacts::new(
            revision(1),
            revision(1),
            SettingsValues::new(
                3,
                0,
                "smart",
                BTreeMap::from([
                    ("alias".into(), "image-a".into()),
                    ("image-a".into(), "text".into()),
                ]),
                None,
                None,
            ),
            vec![SnapshotClientPolicyFacts::new(
                ClientApiKeyId::new("key_image").unwrap(),
                PlaintextClientApiKey::new("sk_image").unwrap(),
                vec![group.clone()],
                RateLimits::unlimited(),
            )],
            vec![
                SnapshotAccountGroupFacts::new(group.clone(), "Images".into(), true)
                    .with_model_access(group_access.clone()),
            ],
            vec![
                SnapshotProviderAccountFacts::new(member.clone(), "alpha")
                    .with_enabled_authentication(auth.map(str::to_owned))
                    .with_model_access(account_access.clone()),
                SnapshotProviderAccountFacts::new(outside.clone(), "alpha")
                    .with_enabled_authentication(Some("oauth".into())),
                SnapshotProviderAccountFacts::new(key.clone(), "alpha")
                    .with_enabled_authentication(Some("api_key".into())),
            ],
            vec![
                SnapshotAccountGroupMemberFacts::new(group.clone(), member.clone()),
                SnapshotAccountGroupMemberFacts::new(group.clone(), key.clone()),
            ],
        );
        let providers = ProviderRegistry::new([Arc::new(catalog) as Arc<dyn Provider>]).unwrap();
        let snapshot = block_on(
            RuntimeSnapshotCompiler::new(
                Arc::new(TestSnapshotStore::new(Ok(facts))),
                Arc::new(providers),
            )
            .compile(),
        )
        .unwrap();
        let scope = snapshot.client_policies().next().unwrap().account_scope();
        let listed = snapshot.public_models_for_scope(scope);
        let expected = if auth == Some("oauth") {
            vec![PublicModelId::new("image-a").unwrap()]
        } else {
            Vec::new()
        };
        assert_eq!(listed, expected);
        for name in ["image-a", "image-b", "image-c", "alias", "text"] {
            let id = PublicModelId::new(name).unwrap();
            assert_eq!(
                snapshot.contains_public_model_for_scope(&id, scope),
                listed.contains(&id),
                "{name}"
            );
        }
        assert!(
            !snapshot
                .public_models()
                .contains(&PublicModelId::new("image-a").unwrap())
        );
        assert!(snapshot.public_model_profiles_for_scope(scope).is_empty());
    }
}

struct RacingSnapshotStore {
    loads: AtomicUsize,
    persistent: bool,
    race_after_read: bool,
}
impl SnapshotStorePort for RacingSnapshotStore {
    fn load_snapshot_facts(&self) -> BoxFuture<'_, Result<SnapshotFacts, SnapshotStoreError>> {
        Box::pin(async move {
            let call = self.loads.fetch_add(1, Ordering::SeqCst);
            Ok(if call == 0 || self.persistent {
                facts(1, if self.race_after_read { 1 } else { 2 })
            } else {
                facts(2, 2)
            })
        })
    }
    fn current_config_revision(&self) -> BoxFuture<'_, Result<ConfigRevision, SnapshotStoreError>> {
        Box::pin(async { Ok(ConfigRevision::new(2).unwrap()) })
    }
}
#[test]
fn compiler_reloads_whole_snapshot_after_a_revision_race() {
    for race_after_read in [false, true] {
        let store = Arc::new(RacingSnapshotStore {
            loads: AtomicUsize::new(0),
            persistent: false,
            race_after_read,
        });
        let snapshot = block_on(compiler(store.clone()).compile()).unwrap();
        assert_eq!(snapshot.revision().get(), 2);
        assert_eq!(store.loads.load(Ordering::SeqCst), 2);
    }
}
#[test]
fn compiler_bounds_retries_when_revision_keeps_changing() {
    let store = Arc::new(RacingSnapshotStore {
        loads: AtomicUsize::new(0),
        persistent: true,
        race_after_read: false,
    });
    assert_eq!(
        block_on(compiler(store.clone()).compile()).unwrap_err(),
        RuntimeSnapshotCompileError::RevisionChanged
    );
    assert_eq!(store.loads.load(Ordering::SeqCst), 4);
}

#[test]
fn standalone_genai_group_search_requires_one_group_to_allow_variant_and_target() {
    use gateway_core::{
        account::{AccountModelAccess, AccountModelAccessMode, FastMode, ProviderAccountId},
        operation::{GenerateRequest, Operation, ProtocolPayload},
        routing::{AccountGroupId, ReasoningModelVariant, RoutingContext},
        validation::RoutingError,
    };
    use std::collections::BTreeSet;

    let model = |name: &str| UpstreamModelId::new(name).unwrap();
    let physical = model("physical");
    let search = model("search");
    let account = ProviderAccountId::new("acct_search").unwrap();
    let generation_account = ProviderAccountId::new("acct_generation_only").unwrap();
    let owners = BTreeSet::from([account.clone()]);
    let capabilities = ModelCapabilities::new(BTreeSet::from([OperationKind::Generate]), None)
        .with_generation_protocol(gateway_protocol::genai::GENAI_PROTOCOL)
        .with_upstream_feature_validation()
        .with_native_web_search_helper(
            "helper",
            BTreeMap::from([(account.clone(), search.clone())]),
        );
    let providers = Arc::new(
        ProviderRegistry::new([Arc::new(TestCatalogProvider::Entries(vec![
            ProviderModelCapabilities::new(
                model("group"),
                capabilities
                    .clone()
                    .with_reasoning_variants(BTreeMap::from([(
                        "low".into(),
                        ReasoningModelVariant {
                            model: physical.clone(),
                            accounts: owners.clone(),
                        },
                    )])),
            )
            .with_catalog_accounts(owners.clone()),
            ProviderModelCapabilities::new(search.clone(), capabilities.clone())
                .with_catalog_accounts(BTreeSet::from([generation_account.clone()])),
            ProviderModelCapabilities::new(physical.clone(), capabilities)
                .with_catalog_accounts(owners),
        ])) as Arc<dyn Provider>])
        .unwrap(),
    );
    let first = AccountGroupId::new(format!("grp_{:032x}", 1)).unwrap();
    let second = AccountGroupId::new(format!("grp_{:032x}", 2)).unwrap();
    let disabled = AccountGroupId::new(format!("grp_{:032x}", 3)).unwrap();
    let allow = |models: &[&str]| {
        AccountModelAccess::new(
            AccountModelAccessMode::Allowlist,
            models.iter().map(|m| (*m).to_owned()).collect(),
        )
        .unwrap()
    };
    let native = |body: serde_json::Value| {
        Operation::Generate(GenerateRequest::from_protocol_payload(
            ProtocolPayload::json_object(
                gateway_protocol::genai::GENAI_PROTOCOL,
                body.as_object().unwrap().clone(),
            )
            .unwrap()
            .with_context(serde_json::Map::from_iter([(
                "stream".into(),
                serde_json::json!(false),
            )])),
        ))
    };
    let operation = native(serde_json::json!({"tools":[{"googleSearch":{}}]}));
    let direct = native(
        serde_json::json!({"tools":[{"googleSearch":{}}],"generationConfig":{"thinkingConfig":{"thinkingLevel":"low"}}}),
    );
    let kind = ProviderKind::new("alpha").unwrap();
    assert!(operation.is_native_web_search());
    assert!(!direct.is_native_web_search());

    for combined in [false, true] {
        let facts = SnapshotFacts::new(
            revision(1),
            revision(1),
            SettingsValues::new(3, 0, "smart", BTreeMap::new(), None, None),
            vec![SnapshotClientPolicyFacts::new(
                ClientApiKeyId::new("key_search").unwrap(),
                PlaintextClientApiKey::new("sk_search").unwrap(),
                vec![first.clone(), second.clone(), disabled.clone()],
                RateLimits::unlimited(),
            )],
            vec![
                SnapshotAccountGroupFacts::new(first.clone(), "Variant".into(), true)
                    .with_model_access(allow(if combined {
                        &["physical", "search"]
                    } else {
                        &["physical"]
                    }))
                    .with_fast_mode(FastMode::Ultrafast),
                SnapshotAccountGroupFacts::new(second.clone(), "Target".into(), true)
                    .with_model_access(allow(&["search"]))
                    .with_fast_mode(FastMode::Enabled),
                SnapshotAccountGroupFacts::new(disabled.clone(), "Disabled group".into(), false)
                    .with_model_access(allow(&["physical", "search"]))
                    .with_fast_mode(FastMode::Disabled)
                    .with_image_generation(false)
                    .with_subagents(false),
            ],
            vec![
                SnapshotProviderAccountFacts::new(account.clone(), "alpha"),
                SnapshotProviderAccountFacts::new(generation_account.clone(), "alpha"),
            ],
            [&first, &second, &disabled]
                .into_iter()
                .map(|group| SnapshotAccountGroupMemberFacts::new(group.clone(), account.clone()))
                .collect(),
        );
        let store = Arc::new(TestSnapshotStore::new(Ok(facts)));
        let snapshot = Arc::new(
            block_on(RuntimeSnapshotCompiler::new(store, providers.clone()).compile()).unwrap(),
        );
        let policy = snapshot.client_policies().next().unwrap();
        let scope = policy.account_scope();
        assert_eq!(scope.fast_mode(), FastMode::Enabled);
        // 停用分组不参与账号级解析，也不会覆盖启用分组的档位
        assert_eq!(
            scope.fast_mode_for_account(&account, "physical"),
            Some(FastMode::Ultrafast)
        );
        let settings = gateway_core::routing::RequestSettings::new(snapshot.clone())
            .with_execution(policy, None);
        for (request_fast, expected) in [
            (FastMode::Default, FastMode::Ultrafast),
            (FastMode::Disabled, FastMode::Disabled),
        ] {
            use gateway_core::engine::{
                AccountAttemptContext, ModelRequestId, RequestAttemptContext,
            };
            let mut values = settings.execution_values().unwrap();
            values.fast_mode = request_fast;
            let context = AttemptContext::new(
                RequestAttemptContext::new(
                    ModelRequestId::new("req_fast").unwrap(),
                    policy.key_id().clone(),
                )
                .with_request_settings(Some(settings.replace_execution(&values, "test").unwrap()))
                .with_fast_mode(request_fast.merge(scope.fast_mode())),
                std::num::NonZeroU32::MIN,
                gateway_core::lifecycle::Deadline::default(),
                gateway_core::account::AccountSelectionPolicy::new(
                    gateway_core::account::RotationStrategy::Smart,
                    std::num::NonZeroU32::MIN,
                    std::time::Duration::from_secs(1),
                ),
                AccountAttemptContext::new(BTreeSet::new(), None, None)
                    .with_account_scope(scope.clone()),
                None,
                gateway_core::lifecycle::CancellationToken::new(),
            );
            assert_eq!(
                context.fast_mode_for_account(&account, "physical"),
                (expected, true)
            );
        }
        assert!(!scope.allows_image_generation());
        assert!(!scope.allows_subagents());
        let scope = Arc::new(scope.execution_target(Some(&kind), Some(&account), &BTreeSet::new()));
        assert!(scope.allows_model(&account, "physical"));
        assert!(scope.allows_model(&account, "search"));
        assert_eq!(
            scope.allows_models(&account, &["physical", "search"]),
            combined
        );
        let plan = |model: &str, operation: &Operation| {
            snapshot.plan(
                &PublicModelId::new(model).unwrap(),
                operation,
                scope.clone(),
                &RoutingContext::default(),
            )
        };

        let helper = plan("helper", &operation).unwrap();
        assert!(helper.candidates()[0].uses_dedicated_web_search());
        assert_eq!(helper.candidates()[0].upstream_model(), Some(&search));
        assert_eq!(
            helper.candidates()[0].account_scope().account_ids(&kind),
            std::slice::from_ref(&account)
        );
        let physical_plan = plan("physical", &operation).unwrap();
        assert!(!physical_plan.candidates()[0].uses_dedicated_web_search());
        assert_eq!(
            physical_plan.candidates()[0].upstream_model(),
            Some(&physical)
        );
        let explicit = plan("group", &direct).unwrap();
        assert_eq!(explicit.candidates()[0].upstream_model(), Some(&physical));
        if combined {
            let grouped = plan("group", &operation).unwrap();
            assert!(grouped.candidates()[0].uses_dedicated_web_search());
            assert_eq!(grouped.candidates()[0].upstream_model(), Some(&search));
            // Only the group covering both physical models can keep this route
            // eligible at lease time or supply its Fast tier.
            let routed = grouped.candidates()[0].account_scope();
            assert_eq!(
                routed.directory().account(&account).unwrap().group_ids(),
                &BTreeSet::from([first.clone()])
            );
            assert_eq!(
                routed.fast_mode_for_account(&account, "search"),
                Some(FastMode::Ultrafast)
            );
        } else {
            assert_eq!(
                plan("group", &operation).unwrap_err(),
                RoutingError::GroupModelDenied
            );
        }
        assert_eq!(
            snapshot
                .public_models_for_scope(&scope)
                .iter()
                .map(PublicModelId::as_str)
                .collect::<Vec<_>>(),
            ["group", "physical"]
        );
    }
}
