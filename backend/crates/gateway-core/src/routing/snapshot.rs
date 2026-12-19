//! RuntimeSnapshot 事实、编译、原子发布与版本收敛规则。

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::Arc;

use futures::future::BoxFuture;

use super::{ProviderCatalogGeneration, ProviderCatalogPort};
use crate::account::{
    AccountModelAccess, AccountModelAccessMode, AccountSelectionPolicy, FastMode, ProviderAccountId,
};
use crate::operation::{Operation, OperationKind};
use crate::policy::{
    ClientApiKeyId, ClientPolicy, CodexClientMinVersions, PlaintextClientApiKey, RateLimits,
};
use crate::settings::{InvalidSettings, SettingsValues};
use crate::validation::RoutingError;

use super::{
    AccountGroupId, ClientRoutingScope, ConfigRevision, FrozenAccountScope, ModelCapabilities,
    ProviderCandidate, ProviderKind, ProviderModel, PublicModelId, RoutingContext,
    RoutingGroupSnapshot, RoutingPlan, RuntimeAccount, RuntimeAccountDirectory, UpstreamModelId,
};

fn supports_operation(
    capabilities: &ModelCapabilities,
    provider: &ProviderKind,
    operation: &Operation,
) -> bool {
    match operation {
        Operation::Generate(request) => capabilities
            .supports_generation_protocol(provider, request.protocol_payload().protocol()),
        Operation::CountTokens(request) => supports_native_operation(
            capabilities,
            request.payload().protocol(),
            OperationKind::CountTokens,
        ),
        _ => true,
    }
}

fn supports_native_operation(
    capabilities: &ModelCapabilities,
    protocol: &str,
    operation: OperationKind,
) -> bool {
    if operation == OperationKind::CountTokens
        && !matches!(
            protocol,
            gateway_protocol::genai::GENAI_PROTOCOL
                | gateway_protocol::anthropic::ANTHROPIC_PROTOCOL
        )
    {
        return false;
    }
    capabilities.operations.contains(&operation)
        && capabilities.native_generation_protocols.contains(protocol)
}

fn scoped_model_accounts(
    scope: &FrozenAccountScope,
    provider: &ProviderKind,
    model: &UpstreamModelId,
    owners: &BTreeSet<ProviderAccountId>,
) -> Arc<FrozenAccountScope> {
    let excluded = scope
        .account_ids(provider)
        .into_iter()
        .filter(|account| !owners.contains(account) || !scope.allows_model(account, model.as_str()))
        .collect();
    Arc::new(scope.execution_target(Some(provider), None, &excluded))
}

const MAXIMUM_SNAPSHOT_STABILITY_ATTEMPTS: usize = 4;

type ModelCatalogAccounts = BTreeMap<ProviderKind, BTreeMap<String, BTreeSet<ProviderAccountId>>>;
type ImageModelAccounts = BTreeMap<PublicModelId, Arc<[ProviderAccountId]>>;

/// Store 读取到的一个启用 Client API Key 策略事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotClientPolicyFacts {
    user_admission: Option<(ClientApiKeyId, RateLimits)>,
    key_id: ClientApiKeyId,
    plaintext_key: PlaintextClientApiKey,
    group_ids: Vec<AccountGroupId>,
    limits: RateLimits,
}

impl SnapshotClientPolicyFacts {
    #[must_use]
    pub fn with_user_admission(mut self, scope: Option<(ClientApiKeyId, RateLimits)>) -> Self {
        self.user_admission = scope;
        self
    }
    #[must_use]
    pub fn new(
        key_id: ClientApiKeyId,
        plaintext_key: PlaintextClientApiKey,
        group_ids: Vec<AccountGroupId>,
        limits: RateLimits,
    ) -> Self {
        Self {
            key_id,
            plaintext_key,
            group_ids,
            limits,
            user_admission: None,
        }
    }
}

/// Store 读取到的账号分组事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotAccountGroupFacts {
    dispatch_hours: crate::account::AccountDispatchHours,
    model_access: AccountModelAccess,
    fast_mode: FastMode,
    allow_image_generation: bool,
    allow_subagents: bool,
    id: AccountGroupId,
    name: String,
    enabled: bool,
}

impl SnapshotAccountGroupFacts {
    #[must_use]
    pub fn new(id: AccountGroupId, name: String, enabled: bool) -> Self {
        Self {
            id,
            name,
            enabled,
            dispatch_hours: Default::default(),
            model_access: AccountModelAccess::all(),
            fast_mode: FastMode::Default,
            allow_image_generation: true,
            allow_subagents: true,
        }
    }

    #[must_use]
    pub fn with_dispatch_hours(mut self, hours: crate::account::AccountDispatchHours) -> Self {
        self.dispatch_hours = hours;
        self
    }

    #[must_use]
    pub fn with_model_access(mut self, model_access: AccountModelAccess) -> Self {
        self.model_access = model_access;
        self
    }

    #[must_use]
    pub const fn with_fast_mode(mut self, fast_mode: FastMode) -> Self {
        self.fast_mode = fast_mode;
        self
    }

    #[must_use]
    pub const fn with_image_generation(mut self, allowed: bool) -> Self {
        self.allow_image_generation = allowed;
        self
    }

    #[must_use]
    pub const fn with_subagents(mut self, allowed: bool) -> Self {
        self.allow_subagents = allowed;
        self
    }
}

/// Store 读取到的账号及其固有 Provider 事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotProviderAccountFacts {
    account_id: ProviderAccountId,
    provider_kind: String,
    enabled_authentication_kind: Option<String>,
    model_access: crate::account::AccountModelAccess,
}

impl SnapshotProviderAccountFacts {
    #[must_use]
    pub fn new(account_id: ProviderAccountId, provider_kind: impl Into<String>) -> Self {
        Self {
            account_id,
            provider_kind: provider_kind.into(),
            enabled_authentication_kind: None,
            model_access: crate::account::AccountModelAccess::all(),
        }
    }
}

impl SnapshotProviderAccountFacts {
    #[must_use]
    pub fn with_enabled_authentication(mut self, kind: Option<String>) -> Self {
        self.enabled_authentication_kind = kind;
        self
    }

    #[must_use]
    pub fn with_model_access(mut self, model_access: crate::account::AccountModelAccess) -> Self {
        self.model_access = model_access;
        self
    }
}

/// Store 读取到的一条分组成员关系。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotAccountGroupMemberFacts {
    group_id: AccountGroupId,
    account_id: ProviderAccountId,
}

impl SnapshotAccountGroupMemberFacts {
    #[must_use]
    pub const fn new(group_id: AccountGroupId, account_id: ProviderAccountId) -> Self {
        Self {
            group_id,
            account_id,
        }
    }
}

/// 一次一致性读取产生的全部 RuntimeSnapshot 持久事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotFacts {
    config_revision: ConfigRevision,
    observed_current_revision: ConfigRevision,
    settings: SettingsValues,
    client_policies: Vec<SnapshotClientPolicyFacts>,
    account_groups: Vec<SnapshotAccountGroupFacts>,
    provider_accounts: Vec<SnapshotProviderAccountFacts>,
    group_memberships: Vec<SnapshotAccountGroupMemberFacts>,
}

impl SnapshotFacts {
    #[must_use]
    pub fn new(
        config_revision: ConfigRevision,
        observed_current_revision: ConfigRevision,
        settings: SettingsValues,
        client_policies: Vec<SnapshotClientPolicyFacts>,
        account_groups: Vec<SnapshotAccountGroupFacts>,
        provider_accounts: Vec<SnapshotProviderAccountFacts>,
        group_memberships: Vec<SnapshotAccountGroupMemberFacts>,
    ) -> Self {
        Self {
            config_revision,
            observed_current_revision,
            settings,
            client_policies,
            account_groups,
            provider_accounts,
            group_memberships,
        }
    }

    #[must_use]
    pub const fn config_revision(&self) -> ConfigRevision {
        self.config_revision
    }

    #[must_use]
    pub const fn observed_current_revision(&self) -> ConfigRevision {
        self.observed_current_revision
    }
}

/// 不泄漏持久化实现细节的 Snapshot store 错误。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("runtime snapshot store is unavailable")]
pub struct SnapshotStoreError;

impl SnapshotStoreError {
    #[must_use]
    pub const fn unavailable() -> Self {
        Self
    }
}

/// RuntimeSnapshot 持久事实的数据库中立端口。
pub trait SnapshotStorePort: Send + Sync {
    fn load_snapshot_facts(&self) -> BoxFuture<'_, Result<SnapshotFacts, SnapshotStoreError>>;

    fn current_config_revision(&self) -> BoxFuture<'_, Result<ConfigRevision, SnapshotStoreError>>;
}

/// 快照未发布时可安全记录的稳定错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeSnapshotCompileError {
    #[error("runtime snapshot store is unavailable")]
    StoreUnavailable,
    #[error("runtime configuration changed while the snapshot was loading")]
    RevisionChanged,
    #[error("runtime snapshot contains invalid frozen data")]
    InvalidData,
    #[error("extension model aliases conflict with the provider catalog or settings mappings")]
    InvalidExtensionModels,
    #[error("provider model catalog changed while the snapshot was compiling")]
    CatalogChanged,
}

/// Store 一致性事实与 Provider 实时目录的唯一快照编译器。
#[derive(Clone)]
pub struct RuntimeSnapshotCompiler {
    store: Arc<dyn SnapshotStorePort>,
    providers: Arc<dyn ProviderCatalogPort>,
}

impl RuntimeSnapshotCompiler {
    #[must_use]
    pub const fn new(
        store: Arc<dyn SnapshotStorePort>,
        providers: Arc<dyn ProviderCatalogPort>,
    ) -> Self {
        Self { store, providers }
    }

    pub(crate) fn store(&self) -> Arc<dyn SnapshotStorePort> {
        Arc::clone(&self.store)
    }

    pub(crate) fn provider_catalog_generations(
        &self,
    ) -> BTreeMap<ProviderKind, ProviderCatalogGeneration> {
        self.providers.catalog_generations()
    }

    /// 读取一个 revision，并为已注册 Provider 查询实时模型目录。
    pub async fn compile(&self) -> Result<RuntimeSnapshot, RuntimeSnapshotCompileError> {
        self.compile_inner(None).await
    }

    pub(crate) async fn compile_with_cached_catalog(
        &self,
        previous: &RuntimeSnapshot,
    ) -> Result<RuntimeSnapshot, RuntimeSnapshotCompileError> {
        self.compile_inner(Some(previous)).await
    }

    async fn compile_inner(
        &self,
        previous: Option<&RuntimeSnapshot>,
    ) -> Result<RuntimeSnapshot, RuntimeSnapshotCompileError> {
        let mut instability = RuntimeSnapshotCompileError::CatalogChanged;
        for _ in 0..MAXIMUM_SNAPSHOT_STABILITY_ATTEMPTS {
            let catalog_generations = self.providers.catalog_generations();
            let facts = self
                .store
                .load_snapshot_facts()
                .await
                .map_err(|_| RuntimeSnapshotCompileError::StoreUnavailable)?;
            if facts.config_revision != facts.observed_current_revision {
                instability = RuntimeSnapshotCompileError::RevisionChanged;
                continue;
            }
            let revision = facts.config_revision;
            let snapshot =
                compile_runtime_snapshot(facts, self.providers.as_ref(), previous).await?;
            if self
                .store
                .current_config_revision()
                .await
                .map_err(|_| RuntimeSnapshotCompileError::StoreUnavailable)?
                != revision
            {
                instability = RuntimeSnapshotCompileError::RevisionChanged;
                continue;
            }
            let observed_generations = self.providers.catalog_generations();
            if catalog_generations == observed_generations {
                return Ok(
                    snapshot.with_provider_catalog_generations(if previous.is_some() {
                        BTreeMap::new()
                    } else {
                        observed_generations
                    }),
                );
            }
            instability = RuntimeSnapshotCompileError::CatalogChanged;
        }
        Err(instability)
    }
}

async fn compile_runtime_snapshot(
    facts: SnapshotFacts,
    providers: &dyn ProviderCatalogPort,
    previous: Option<&RuntimeSnapshot>,
) -> Result<RuntimeSnapshot, RuntimeSnapshotCompileError> {
    let provider_kinds = providers
        .catalog_generations()
        .into_keys()
        .collect::<Vec<_>>();
    let registered_providers = provider_kinds.iter().cloned().collect::<BTreeSet<_>>();

    // 目录查询失败表示未知；查询成功后，即使为空，也必须与“已知缺少模型”区分。
    let mut provider_models = Vec::new();
    let mut catalog_accounts: ModelCatalogAccounts = BTreeMap::new();
    let mut image_accounts = ImageModelAccounts::new();
    let mut known_provider_catalogs = BTreeSet::new();
    for provider in &provider_kinds {
        // 即使复用文本目录，也要按本次配置重新选择启用且认证方式匹配的账号。
        if let Some(catalog) = providers.image_catalog(provider) {
            let accounts: Arc<[_]> = facts
                .provider_accounts
                .iter()
                .filter(|account| {
                    account.provider_kind == provider.as_str()
                        && account.enabled_authentication_kind.as_deref()
                            == Some(catalog.authentication_kind)
                })
                .map(|account| account.account_id.clone())
                .collect();
            for &name in catalog.models {
                let id = PublicModelId::new(name)
                    .map_err(|_| RuntimeSnapshotCompileError::InvalidData)?;
                if image_accounts.insert(id, Arc::clone(&accounts)).is_some() {
                    return Err(RuntimeSnapshotCompileError::InvalidData);
                }
            }
        }
        if let Some(previous) = previous {
            if let Some(accounts) = previous.model_catalog_accounts.get(provider) {
                catalog_accounts.insert(provider.clone(), accounts.clone());
            }
            if previous.known_provider_catalogs.contains(provider) {
                known_provider_catalogs.insert(provider.clone());
            }
            if let Some(models) = previous.provider_models.get(provider) {
                provider_models.extend(models.iter().map(|(model, capabilities)| {
                    let compiled =
                        ProviderModel::new(provider.clone(), model.clone(), capabilities.clone());
                    match previous
                        .provider_model_presentations
                        .get(provider)
                        .and_then(|presentations| presentations.get(model))
                    {
                        Some(presentation) => compiled.with_presentation(presentation.clone()),
                        None => compiled,
                    }
                }));
            }
            continue;
        }

        let Ok(models) = providers.query_model_capabilities(provider).await else {
            continue;
        };
        known_provider_catalogs.insert(provider.clone());
        provider_models.extend(models.into_iter().map(|model| {
            if let Some(accounts) = model.catalog_accounts() {
                catalog_accounts
                    .entry(provider.clone())
                    .or_default()
                    .insert(model.upstream_model().as_str().to_owned(), accounts.clone());
            }
            let compiled = ProviderModel::new(
                provider.clone(),
                model.upstream_model().clone(),
                model.capabilities().clone(),
            );
            match model.presentation().cloned() {
                Some(presentation) => compiled.with_presentation(presentation),
                None => compiled,
            }
        }));
    }

    let mut groups = BTreeMap::new();
    for group in facts.account_groups {
        if group.name.trim() != group.name
            || group.name.is_empty()
            || group.name.chars().count() > 100
            || group.name.chars().any(char::is_control)
            || groups.insert(group.id.clone(), group).is_some()
        {
            return Err(RuntimeSnapshotCompileError::InvalidData);
        }
    }

    let mut account_groups = BTreeMap::<ProviderAccountId, BTreeSet<AccountGroupId>>::new();
    let mut accounts = BTreeMap::new();
    for account in facts.provider_accounts {
        let provider_kind = ProviderKind::new(account.provider_kind)
            .map_err(|_| RuntimeSnapshotCompileError::InvalidData)?;
        if !registered_providers.contains(&provider_kind)
            || accounts
                .insert(
                    account.account_id.clone(),
                    RuntimeAccount::new(provider_kind, BTreeSet::new())
                        .with_model_access(account.model_access),
                )
                .is_some()
        {
            return Err(RuntimeSnapshotCompileError::InvalidData);
        }
        account_groups.insert(account.account_id, BTreeSet::new());
    }
    let mut memberships = BTreeSet::new();
    for membership in facts.group_memberships {
        if !groups.contains_key(&membership.group_id)
            || !accounts.contains_key(&membership.account_id)
            || !memberships.insert((membership.group_id.clone(), membership.account_id.clone()))
        {
            return Err(RuntimeSnapshotCompileError::InvalidData);
        }
        account_groups
            .get_mut(&membership.account_id)
            .ok_or(RuntimeSnapshotCompileError::InvalidData)?
            .insert(membership.group_id);
    }
    for (account_id, group_ids) in account_groups {
        let account = accounts
            .get_mut(&account_id)
            .ok_or(RuntimeSnapshotCompileError::InvalidData)?;
        *account = RuntimeAccount::new(account.provider_kind().clone(), group_ids)
            .with_model_access(account.model_access().clone());
    }
    let group_model_access = groups
        .values_mut()
        .filter(|group| group.enabled && group.model_access.mode() != AccountModelAccessMode::All)
        .map(|group| (group.id.clone(), std::mem::take(&mut group.model_access)))
        .collect();
    let group_dispatch_hours = groups
        .values_mut()
        .filter(|group| group.enabled && group.dispatch_hours.enabled())
        .map(|group| (group.id.clone(), std::mem::take(&mut group.dispatch_hours)))
        .collect();
    let group_fast_modes = groups
        .values()
        .filter(|group| group.enabled)
        .map(|group| (group.id.clone(), group.fast_mode))
        .collect();
    let account_directory = Arc::new(
        RuntimeAccountDirectory::new(accounts)
            .with_group_model_access(group_model_access)
            .with_group_fast_modes(group_fast_modes)
            .with_group_dispatch_hours(group_dispatch_hours),
    );

    let compiled = facts
        .settings
        .compile()
        .map_err(|_| RuntimeSnapshotCompileError::InvalidData)?;
    let mut client_policies = Vec::with_capacity(facts.client_policies.len());
    for policy in facts.client_policies {
        let account_scope = if policy.group_ids.is_empty() {
            FrozenAccountScope::new(
                Arc::clone(&account_directory),
                ClientRoutingScope::all_accounts(),
            )
        } else {
            let mut seen = BTreeSet::new();
            let mut bound_groups = Vec::with_capacity(policy.group_ids.len());
            let mut enabled_group_ids = BTreeSet::new();
            let mut fast_mode = FastMode::Default;
            let mut allow_image_generation = true;
            let mut allow_subagents = true;
            for group_id in policy.group_ids {
                if !seen.insert(group_id.clone()) {
                    return Err(RuntimeSnapshotCompileError::InvalidData);
                }
                let group = groups
                    .get(&group_id)
                    .ok_or(RuntimeSnapshotCompileError::InvalidData)?;
                // Disabled groups still contribute feature policy while bound to the key.
                if group.enabled {
                    fast_mode = fast_mode.merge(group.fast_mode);
                }
                allow_image_generation &= group.allow_image_generation;
                allow_subagents &= group.allow_subagents;
                bound_groups.push(RoutingGroupSnapshot::new(
                    group.id.clone(),
                    group.name.clone(),
                ));
                if group.enabled {
                    enabled_group_ids.insert(group_id);
                }
            }
            bound_groups.sort_by(|left, right| left.id().cmp(right.id()));
            let provider_kinds = account_directory.providers_for_groups(&enabled_group_ids);
            FrozenAccountScope::new(
                Arc::clone(&account_directory),
                ClientRoutingScope::restricted(bound_groups, enabled_group_ids, provider_kinds)
                    .map_err(|_| RuntimeSnapshotCompileError::InvalidData)?,
            )
            .with_group_features(fast_mode, allow_image_generation, allow_subagents)
        };
        client_policies.push(
            ClientPolicy::new(
                policy.key_id,
                policy.plaintext_key,
                Arc::new(account_scope),
                true,
                policy.limits,
            )
            .with_user_admission(policy.user_admission),
        );
    }

    RuntimeSnapshot::new(
        facts.config_revision,
        compiled.selection,
        provider_kinds,
        provider_models,
        client_policies,
    )
    .map_err(|_| RuntimeSnapshotCompileError::InvalidData)
    .map(|mut snapshot| {
        snapshot.image_model_accounts = Arc::new(image_accounts);
        snapshot
            .with_values(facts.settings, compiled)
            .with_account_directory(account_directory)
            .with_known_provider_catalogs(known_provider_catalogs)
            .with_model_catalog_accounts(catalog_accounts)
    })
}

/// 数据面使用的不可变配置快照。
#[derive(Debug, Clone)]
pub struct RuntimeSnapshot {
    values: Arc<SettingsValues>,
    model_aliases: Arc<BTreeMap<String, super::ContributedModelAlias>>,
    revision: ConfigRevision,
    account_selection_policy: AccountSelectionPolicy,
    providers: Arc<BTreeSet<ProviderKind>>,
    provider_models: Arc<BTreeMap<ProviderKind, BTreeMap<UpstreamModelId, ModelCapabilities>>>,
    provider_model_presentations:
        Arc<BTreeMap<ProviderKind, BTreeMap<UpstreamModelId, super::ModelPresentation>>>,
    provider_catalog_generations: Arc<BTreeMap<ProviderKind, ProviderCatalogGeneration>>,
    known_provider_catalogs: Arc<BTreeSet<ProviderKind>>,
    model_catalog_accounts: Arc<ModelCatalogAccounts>,
    image_model_accounts: Arc<ImageModelAccounts>,
    account_directory: Arc<RuntimeAccountDirectory>,
    client_policies: Arc<BTreeMap<ClientApiKeyId, ClientPolicy>>,
    min_codex_client_versions: CodexClientMinVersions,
}

impl RuntimeSnapshot {
    pub fn settings(&self) -> &SettingsValues {
        &self.values
    }

    /// Derive settings without refreshing catalogs, identities, permissions or the host revision.
    pub fn resolve_settings(&self, values: SettingsValues) -> Result<Arc<Self>, InvalidSettings> {
        let compiled = values.compile()?;
        let derived = self.clone().with_values(values, compiled);
        derived
            .validate_model_aliases()
            .map_err(|_| InvalidSettings)?;
        Ok(Arc::new(derived))
    }

    fn with_values(
        mut self,
        values: SettingsValues,
        compiled: crate::settings::CompiledSettings,
    ) -> Self {
        self.values = Arc::new(values);
        self.account_selection_policy = compiled.selection;
        self.min_codex_client_versions = compiled.min_versions;
        self
    }

    #[must_use]
    pub fn with_pricing(mut self, pricing: Arc<crate::metering::PricingOverrides>) -> Self {
        Arc::make_mut(&mut self.values).pricing = pricing;
        self
    }

    /// 校验 Provider、实时模型目录和 Client API Key，并构建快照。
    pub fn new(
        revision: ConfigRevision,
        account_selection_policy: AccountSelectionPolicy,
        providers: Vec<ProviderKind>,
        provider_models: Vec<ProviderModel>,
        client_policies: Vec<ClientPolicy>,
    ) -> Result<Self, RoutingError> {
        let interval = account_selection_policy.request_interval();
        let interval_ms =
            u64::try_from(interval.as_millis()).map_err(|_| RoutingError::InvalidSettings)?;
        if std::time::Duration::from_millis(interval_ms) != interval {
            return Err(RoutingError::InvalidSettings);
        }
        let mut provider_set = BTreeSet::new();
        for provider in providers {
            if !provider_set.insert(provider.clone()) {
                return Err(RoutingError::DuplicateEntity {
                    entity: "provider",
                    id: provider.to_string(),
                });
            }
        }

        let mut known_provider_catalogs = BTreeSet::new();
        let mut model_map =
            BTreeMap::<ProviderKind, BTreeMap<UpstreamModelId, ModelCapabilities>>::new();
        let mut presentation_map =
            BTreeMap::<ProviderKind, BTreeMap<UpstreamModelId, super::ModelPresentation>>::new();
        for model in provider_models {
            let ProviderModel {
                provider,
                upstream_model,
                capabilities,
                presentation,
            } = model;
            known_provider_catalogs.insert(provider.clone());
            if !provider_set.contains(&provider) {
                return Err(RoutingError::NotFound {
                    entity: "provider",
                    id: provider.to_string(),
                });
            }
            let models = model_map.entry(provider.clone()).or_default();
            if models
                .insert(upstream_model.clone(), capabilities)
                .is_some()
            {
                return Err(RoutingError::DuplicateEntity {
                    entity: "provider model",
                    id: upstream_model.to_string(),
                });
            }
            if let Some(presentation) = presentation {
                presentation_map
                    .entry(provider)
                    .or_default()
                    .insert(upstream_model, presentation);
            }
        }

        let mut client_policy_map = BTreeMap::new();
        for policy in client_policies {
            let id = policy.key_id().clone();
            if client_policy_map.insert(id.clone(), policy).is_some() {
                return Err(RoutingError::DuplicateEntity {
                    entity: "client API key",
                    id: id.to_string(),
                });
            }
        }
        client_policy_map.retain(|_, policy| policy.enabled());

        Ok(Self {
            model_aliases: Arc::default(),
            values: Arc::new(SettingsValues::new(
                account_selection_policy.max_concurrent_per_account().get(),
                interval_ms,
                account_selection_policy.strategy().as_str(),
                BTreeMap::new(),
                None,
                None,
            )),
            revision,
            account_selection_policy,
            providers: Arc::new(provider_set),
            provider_models: Arc::new(model_map),
            provider_model_presentations: Arc::new(presentation_map),
            provider_catalog_generations: Arc::new(BTreeMap::new()),
            known_provider_catalogs: Arc::new(known_provider_catalogs),
            model_catalog_accounts: Arc::default(),
            image_model_accounts: Arc::default(),
            account_directory: Arc::new(RuntimeAccountDirectory::default()),
            client_policies: Arc::new(client_policy_map),
            min_codex_client_versions: CodexClientMinVersions::default(),
        })
    }

    /// Compile a complete frozen contribution set against this exact provider
    /// catalog and settings view. Failure leaves the caller's old snapshot intact.
    pub fn with_model_aliases(
        mut self,
        aliases: Vec<super::ContributedModelAlias>,
    ) -> Result<Self, RuntimeSnapshotCompileError> {
        let mut compiled = BTreeMap::new();
        for alias in aliases {
            if compiled
                .insert(alias.id.as_str().to_owned(), alias)
                .is_some()
            {
                return Err(RuntimeSnapshotCompileError::InvalidExtensionModels);
            }
        }
        self.model_aliases = Arc::new(compiled);
        self.validate_model_aliases()?;
        Ok(self)
    }
    fn model_alias(&self, model: &str) -> Option<&super::ContributedModelAlias> {
        self.model_aliases.get(model)
    }
    fn validate_model_aliases(&self) -> Result<(), RuntimeSnapshotCompileError> {
        for alias in self.model_aliases.values() {
            if alias.owner.is_empty()
                || !self.providers.contains(&alias.provider)
                || self.values.model_mappings.contains_key(alias.id.as_str())
                || self
                    .values
                    .model_mappings
                    .contains_key(alias.target.as_str())
                || self
                    .values
                    .model_mappings
                    .values()
                    .any(|target| target == alias.id.as_str())
                || self.model_alias(alias.target.as_str()).is_some()
                || self.provider_models.values().any(|models| {
                    models
                        .keys()
                        .any(|model| model.as_str() == alias.id.as_str())
                })
                || !self
                    .provider_models
                    .get(&alias.provider)
                    .is_some_and(|models| models.contains_key(&alias.target))
            {
                return Err(RuntimeSnapshotCompileError::InvalidExtensionModels);
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn with_model_mappings(mut self, mappings: BTreeMap<String, String>) -> Self {
        Arc::make_mut(&mut self.values).model_mappings = mappings;
        self
    }

    #[must_use]
    pub fn with_account_directory(mut self, directory: Arc<RuntimeAccountDirectory>) -> Self {
        self.account_directory = directory;
        self
    }

    #[must_use]
    pub fn with_min_codex_client_versions(mut self, versions: CodexClientMinVersions) -> Self {
        let values = Arc::make_mut(&mut self.values);
        values.min_codex_desktop_version = versions.desktop().map(ToString::to_string);
        values.min_codex_cli_version = versions.cli().map(ToString::to_string);
        self.min_codex_client_versions = versions;
        self
    }

    #[must_use]
    fn with_known_provider_catalogs(mut self, providers: BTreeSet<ProviderKind>) -> Self {
        self.known_provider_catalogs = Arc::new(providers);
        self
    }

    fn with_model_catalog_accounts(mut self, accounts: ModelCatalogAccounts) -> Self {
        self.model_catalog_accounts = Arc::new(accounts);
        self
    }

    #[must_use]
    pub fn all_account_scope(&self) -> Arc<FrozenAccountScope> {
        Arc::new(FrozenAccountScope::new(
            Arc::clone(&self.account_directory),
            ClientRoutingScope::all_accounts(),
        ))
    }

    #[must_use]
    fn with_provider_catalog_generations(
        mut self,
        generations: BTreeMap<ProviderKind, ProviderCatalogGeneration>,
    ) -> Self {
        self.provider_catalog_generations = Arc::new(generations);
        self
    }

    #[must_use]
    pub fn provider_catalog_generations(
        &self,
    ) -> &BTreeMap<ProviderKind, ProviderCatalogGeneration> {
        &self.provider_catalog_generations
    }

    #[must_use]
    pub const fn revision(&self) -> ConfigRevision {
        self.revision
    }

    /// 映射只为当前 Provider 已发现的目标增加公开名称，不能凭配置创建模型。
    #[must_use]
    pub fn public_models_for_provider(&self, provider: &ProviderKind) -> Vec<PublicModelId> {
        self.public_catalog_entries(provider, self.provider_models.get(provider))
            .into_keys()
            .collect()
    }

    /// 返回 Provider 已明确声明画像的公开模型；没有画像时不猜测 Provider 语义。
    #[must_use]
    pub fn public_model_profiles_for_provider(
        &self,
        provider: &ProviderKind,
    ) -> Vec<super::PublicModelProfile> {
        self.public_catalog_entries(provider, self.provider_model_presentations.get(provider))
            .into_iter()
            .map(|(model, presentation)| {
                super::PublicModelProfile::new(model, presentation.clone())
            })
            .collect()
    }

    fn public_catalog_entries<'a, T>(
        &self,
        provider: &ProviderKind,
        catalog: Option<&'a BTreeMap<UpstreamModelId, T>>,
    ) -> BTreeMap<PublicModelId, &'a T> {
        let mut entries = BTreeMap::new();
        let Some(catalog) = catalog else {
            return entries;
        };
        for (model, entry) in catalog {
            // 同名映射会覆盖原模型，目标缺失时不能退回原模型或借用它的画像。
            if !self.values.model_mappings.contains_key(model.as_str())
                && let Ok(id) = PublicModelId::new(model.as_str())
            {
                entries.insert(id, entry);
            }
        }
        for alias in self.values.model_mappings.keys() {
            let target = self.mapped_model(alias);
            if let Some(entry) = catalog.get(target.as_str())
                && let Ok(id) = PublicModelId::new(alias)
            {
                entries.insert(id, entry);
            }
        }
        for alias in self
            .model_aliases
            .values()
            .filter(|alias| &alias.provider == provider)
        {
            if let Some(entry) = catalog.get(&alias.target) {
                entries.insert(alias.id.clone(), entry);
            }
        }
        entries
    }

    #[must_use]
    pub fn public_models(&self) -> Vec<PublicModelId> {
        self.providers
            .iter()
            .flat_map(|provider| self.public_models_for_provider(provider))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// 合并冻结账号范围内实际存在 Provider 的公开模型。
    #[must_use]
    pub fn public_models_for_scope(&self, scope: &FrozenAccountScope) -> Vec<PublicModelId> {
        let mut models = scope
            .provider_kinds()
            .iter()
            .flat_map(|provider| {
                self.public_models_for_provider(provider)
                    .into_iter()
                    .filter(|model| self.catalog_model_allowed_for_scope(provider, model, scope))
            })
            .collect::<BTreeSet<_>>();
        for model in self.image_model_accounts.keys() {
            if self.contains_public_model_for_scope(model, scope) {
                models.insert(model.clone());
            } else {
                models.remove(model);
            }
        }
        models.into_iter().collect()
    }

    /// Publish only models with an explicit native wire contract for this endpoint.
    #[must_use]
    pub fn public_native_model_profiles(
        &self,
        scope: &FrozenAccountScope,
        protocol: &str,
    ) -> Vec<super::PublicModelProfile> {
        let mut profiles = BTreeMap::new();
        for provider in scope.provider_kinds() {
            let mut available = self
                .public_model_profiles_for_provider(provider)
                .into_iter()
                .map(|profile| (profile.model().clone(), profile))
                .collect::<BTreeMap<_, _>>();
            for model in self.public_models_for_provider(provider) {
                if self.native_model_protocol(provider, &model, protocol)
                    && self.catalog_model_allowed_for_scope(provider, &model, scope)
                {
                    profiles.entry(model.clone()).or_insert_with(|| {
                        available.remove(&model).unwrap_or_else(|| {
                            super::PublicModelProfile::new(model, Default::default())
                        })
                    });
                }
            }
        }
        profiles.into_values().collect()
    }

    pub(crate) fn native_model_protocol(
        &self,
        provider: &ProviderKind,
        model: &PublicModelId,
        protocol: &str,
    ) -> bool {
        let legacy = protocol == "openai" && super::legacy_generation_protocol(provider, protocol);
        let Ok(upstream) = UpstreamModelId::from_client_wire(self.mapped_model(model.as_str()))
        else {
            return false;
        };
        self.provider_models
            .get(provider)
            .and_then(|models| models.get(&upstream))
            .map_or(legacy, |capabilities| {
                if capabilities.native_generation_protocols.is_empty() {
                    legacy
                } else {
                    capabilities.native_generation_protocols.contains(protocol)
                }
            })
    }

    /// Whether a native endpoint action is advertised for a model visible to this key.
    pub fn supports_public_native_operation(
        &self,
        model: &PublicModelId,
        scope: &FrozenAccountScope,
        protocol: &str,
        operation: OperationKind,
    ) -> bool {
        let target = self.mapped_model(model.as_str());
        scope.provider_kinds().iter().any(|provider| {
            let Some(capabilities) = self.model_capabilities(provider, &target) else {
                return false;
            };
            if !supports_native_operation(capabilities, protocol, operation)
                || !self.catalog_model_allowed_for_scope(provider, model, scope)
            {
                return false;
            }
            capabilities.reasoning_variants.is_empty()
                || capabilities.reasoning_variants.values().any(|variant| {
                    self.model_capabilities(provider, variant.model.as_str())
                        .is_some_and(|capabilities| {
                            supports_native_operation(capabilities, protocol, operation)
                        })
                        && variant.accounts.iter().any(|account| {
                            scope
                                .directory()
                                .account(account)
                                .is_some_and(|info| info.provider_kind() == provider)
                                && scope.allows_model(account, variant.model.as_str())
                        })
                })
        })
    }

    fn model_capabilities(
        &self,
        provider: &ProviderKind,
        model: &str,
    ) -> Option<&ModelCapabilities> {
        self.provider_models.get(provider)?.get(model)
    }

    /// 合并冻结账号范围内实际存在 Provider 的公开模型画像。
    #[must_use]
    pub fn public_model_profiles_for_scope(
        &self,
        scope: &FrozenAccountScope,
    ) -> Vec<super::PublicModelProfile> {
        let mut profiles = BTreeMap::new();
        for provider in scope.provider_kinds() {
            for profile in self.public_model_profiles_for_provider(provider) {
                if !self.catalog_model_allowed_for_scope(provider, profile.model(), scope) {
                    continue;
                }
                profiles
                    .entry(profile.model().clone())
                    .or_insert_with(|| profile.presentation().clone());
            }
        }
        profiles
            .into_iter()
            .map(|(model, presentation)| super::PublicModelProfile::new(model, presentation))
            .collect()
    }

    /// 已取得目录时以映射后的上游模型为准；目录不可用时由 Provider 在发送前判定。
    #[must_use]
    pub fn contains_public_model_for_provider(
        &self,
        public_model: &PublicModelId,
        provider: &ProviderKind,
    ) -> bool {
        if !self.providers.contains(provider)
            || self
                .model_alias(public_model.as_str())
                .is_some_and(|alias| &alias.provider != provider)
        {
            return false;
        }
        let upstream_model = self.mapped_model(public_model.as_str());
        match self.provider_models.get(provider) {
            Some(models) => models.contains_key(upstream_model.as_str()),
            None => !self.known_provider_catalogs.contains(provider),
        }
    }

    #[must_use]
    pub fn contains_public_model_for_scope(
        &self,
        public_model: &PublicModelId,
        scope: &FrozenAccountScope,
    ) -> bool {
        // Images 按原始型号选账号。即使文本目录或别名同名，也不能绕过生图权限。
        if let Some(accounts) = self.image_model_accounts.get(public_model) {
            return scope.allows_image_generation()
                && accounts
                    .iter()
                    .any(|id| scope.allows_model(id, public_model.as_str()));
        }
        scope
            .provider_kinds()
            .iter()
            .any(|provider| self.catalog_model_allowed_for_scope(provider, public_model, scope))
    }

    pub(crate) fn catalog_model_allowed_for_scope(
        &self,
        provider: &ProviderKind,
        public_model: &PublicModelId,
        scope: &FrozenAccountScope,
    ) -> bool {
        if self
            .model_alias(public_model.as_str())
            .is_some_and(|alias| &alias.provider != provider)
        {
            return false;
        }
        let upstream_model = self.mapped_model(public_model.as_str());
        // 未知目录可在执行时透传，但不能证明列表或详情中的模型可用。
        let Some(group) = self.model_capabilities(provider, &upstream_model) else {
            return false;
        };
        if !group.reasoning_variants.is_empty() {
            return group.reasoning_variants.values().any(|variant| {
                variant.accounts.iter().any(|account| {
                    scope
                        .directory()
                        .account(account)
                        .is_some_and(|info| info.provider_kind() == provider)
                        && scope.allows_model(account, variant.model.as_str())
                })
            });
        }
        match self
            .model_catalog_accounts
            .get(provider)
            .and_then(|models| models.get(&upstream_model))
        {
            Some(accounts) => accounts.iter().any(|account| {
                scope
                    .directory()
                    .account(account)
                    .is_some_and(|entry| entry.provider_kind() == provider)
                    && scope.allows_model(account, &upstream_model)
            }),
            None => scope.allows_provider_model(provider, &upstream_model),
        }
    }

    #[must_use]
    pub fn mapped_model(&self, requested: &str) -> String {
        if let Some(alias) = self.model_alias(requested) {
            return alias.target.as_str().to_owned();
        }
        let original = requested;
        let mut current = original.to_owned();
        let mut seen = BTreeSet::new();
        for _ in 0..20 {
            let Some(target) = self.values.model_mappings.get(&current).map(String::as_str) else {
                return current;
            };
            if !seen.insert(current.clone()) || seen.contains(target) {
                return original.to_owned();
            }
            current = target.to_owned();
        }
        original.to_owned()
    }

    pub fn client_policies(&self) -> impl Iterator<Item = &ClientPolicy> {
        self.client_policies.values()
    }

    /// Match the key, limits and all its grants, excluding unrelated directory entries.
    pub fn contains_client_policy(&self, policy: &ClientPolicy) -> bool {
        self.client_policies
            .get(policy.key_id())
            .is_some_and(|current| {
                let changes = current
                    .account_scope()
                    .directory()
                    .grant_changes(policy.account_scope().directory());
                current.same_access(policy, &changes)
            })
    }

    /// Compare the two published directories at most once across all live connections.
    pub(crate) fn retained_access<'a>(
        &'a self,
        previous: &'a Self,
    ) -> impl Fn(&ClientApiKeyId) -> bool + 'a {
        let changes = std::cell::OnceCell::new();
        move |key| {
            let (Some(current), Some(old)) = (
                self.client_policies.get(key),
                previous.client_policies.get(key),
            ) else {
                return false;
            };
            // Manually assembled snapshots may use per-key directories.
            if !Arc::ptr_eq(current.account_scope().directory(), &self.account_directory)
                || !Arc::ptr_eq(old.account_scope().directory(), &previous.account_directory)
            {
                return self.contains_client_policy(old);
            }
            current.same_access(
                old,
                changes.get_or_init(|| {
                    self.account_directory
                        .grant_changes(&previous.account_directory)
                }),
            )
        }
    }

    pub fn providers_for_scope(&self, scope: &FrozenAccountScope) -> BTreeSet<ProviderKind> {
        self.providers
            .intersection(scope.provider_kinds())
            .cloned()
            .collect()
    }

    #[must_use]
    pub const fn min_codex_client_versions(&self) -> &CodexClientMinVersions {
        &self.min_codex_client_versions
    }

    pub fn plan(
        &self,
        public_model: &PublicModelId,
        operation: &Operation,
        account_scope: Arc<FrozenAccountScope>,
        context: &RoutingContext,
    ) -> Result<RoutingPlan, RoutingError> {
        self.plan_model(public_model, operation, account_scope, context, None, false)
    }

    pub(crate) fn plan_model(
        &self,
        public_model: &PublicModelId,
        operation: &Operation,
        account_scope: Arc<FrozenAccountScope>,
        context: &RoutingContext,
        original_model: Option<&PublicModelId>,
        diagnostic_selects_generation_protocol: bool,
    ) -> Result<RoutingPlan, RoutingError> {
        let original_model = original_model.filter(|original| *original != public_model);
        let diagnostic_selects_generation_protocol =
            diagnostic_selects_generation_protocol && matches!(operation, Operation::Generate(_));
        let requirements = operation.capability_requirements();
        let mut candidates = Vec::new();
        let mut invalid_variant = false;
        let mut group_denied = false;
        let native_search = operation.is_native_web_search();
        let forced_search = operation.requires_web_search();

        if context.required_provider.is_none() && account_scope.provider_kinds().is_empty() {
            return Err(RoutingError::EmptyAccountScope);
        }

        let providers = context.required_provider.as_ref().map_or_else(
            || account_scope.provider_kinds().clone(),
            |provider| BTreeSet::from([provider.clone()]),
        );
        for provider in &providers {
            if self
                .model_alias(public_model.as_str())
                .is_some_and(|alias| &alias.provider != provider)
            {
                continue;
            }
            if !self.providers.contains(provider) {
                continue;
            }
            if context
                .required_provider
                .as_ref()
                .is_some_and(|expected| expected != provider)
                || context.blocked_providers.contains(provider)
            {
                continue;
            }
            let requested_model = public_model.as_str();
            let mapped_model = self.mapped_model(requested_model);
            let explicitly_mapped = self.values.model_mappings.contains_key(requested_model)
                || self.model_alias(requested_model).is_some();
            let mut upstream_model = if explicitly_mapped {
                UpstreamModelId::new(mapped_model)
            } else {
                UpstreamModelId::from_client_wire(mapped_model)
            }
            .map_err(|_| RoutingError::InvalidIdentifier)?;
            let catalog = self.provider_models.get(provider);
            let capabilities = catalog.and_then(|models| models.get(&upstream_model));
            let group = capabilities.filter(|caps| !caps.reasoning_variants.is_empty());
            let original_search_model = if native_search {
                if original_model.is_some_and(|original| {
                    self.model_alias(original.as_str())
                        .is_some_and(|alias| &alias.provider != provider)
                }) {
                    continue;
                }
                original_model.map(|model| self.mapped_model(model.as_str()))
            } else {
                None
            };
            let original_search_group = original_search_model
                .as_deref()
                .and_then(|model| self.model_capabilities(provider, model))
                .filter(|caps| !caps.reasoning_variants.is_empty());

            // A known native model keeps its own dispatch path. The helper is a
            // routing signal only when there is no explicit mapping or native model.
            let native_targets = if native_search {
                if let Some(group) = group {
                    group.dedicated_web_search.as_ref()
                } else if !explicitly_mapped
                    && capabilities
                        .is_none_or(|caps| !supports_operation(caps, provider, operation))
                {
                    catalog
                        .into_iter()
                        .flat_map(|models| models.values())
                        .find_map(|caps| {
                            caps.dedicated_web_search.as_ref().filter(|_| {
                                caps.native_web_search_helper == Some(upstream_model.as_str())
                                    && supports_operation(caps, provider, operation)
                            })
                        })
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(targets) = native_targets {
                if group.is_some_and(|caps| {
                    !supports_operation(caps, provider, operation)
                        || caps.match_requirements(&requirements).is_none()
                }) {
                    continue;
                }
                Self::collect_search_candidates(
                    provider,
                    &account_scope,
                    targets,
                    &BTreeSet::new(),
                    None,
                    |account, target, groups| {
                        let routed = self.search_source_models(provider, account, None, group);
                        let original = self.search_source_models(
                            provider,
                            account,
                            original_search_model.as_deref(),
                            original_search_group,
                        );
                        let mut matched = false;
                        for routed in &routed {
                            for original in &original {
                                let models = [Some(target.as_str()), *routed, *original]
                                    .into_iter()
                                    .flatten()
                                    .collect::<Vec<_>>();
                                group_denied |= account_scope.groups_deny_models(&models);
                                matched |= account_scope.authorize_route(account, &models, groups);
                            }
                        }
                        matched
                    },
                    &mut candidates,
                );
                continue;
            }

            let mut candidate_scope = Arc::clone(&account_scope);
            let mut frozen_reasoning_effort = None;
            if let Some(group) = group {
                if !supports_operation(group, provider, operation) {
                    continue;
                }
                let effort = operation.requested_reasoning_effort();
                let Some(variant) = effort
                    .as_ref()
                    .and_then(|level| group.reasoning_variants.get(level))
                else {
                    invalid_variant = true;
                    continue;
                };
                if account_scope.groups_deny_models(&[variant.model.as_str()]) {
                    group_denied = true;
                    continue;
                }
                candidate_scope = scoped_model_accounts(
                    &account_scope,
                    provider,
                    &variant.model,
                    &variant.accounts,
                );
                if candidate_scope.account_ids(provider).is_empty() {
                    continue;
                }
                frozen_reasoning_effort = effort;
                upstream_model = variant.model.clone();
            }
            let emulated_features = match self
                .provider_models
                .get(provider)
                .and_then(|models| models.get(&upstream_model))
            {
                Some(capabilities) => {
                    if !diagnostic_selects_generation_protocol
                        && !supports_operation(capabilities, provider, operation)
                    {
                        continue;
                    }
                    let Some(emulated) = capabilities.match_requirements(&requirements) else {
                        continue;
                    };
                    emulated
                }
                None if self.known_provider_catalogs.contains(provider) => continue,
                None if matches!(operation, Operation::CountTokens(_)) => continue,
                None if matches!(operation, Operation::Generate(generate)
                    if !super::legacy_generation_protocol(provider, generate.protocol_payload().protocol())) =>
                {
                    continue;
                }
                None => BTreeSet::new(),
            };
            if forced_search
                && let Some(search_models) = self
                    .model_capabilities(provider, upstream_model.as_str())
                    .and_then(|capabilities| capabilities.dedicated_web_search.as_ref())
            {
                if original_model.is_some_and(|original| {
                    self.model_alias(original.as_str())
                        .is_some_and(|alias| &alias.provider != provider)
                }) {
                    continue;
                }
                let original = original_model.map(|model| self.mapped_model(model.as_str()));
                let original_variant = if let Some(group) = original
                    .as_deref()
                    .and_then(|model| self.model_capabilities(provider, model))
                    .filter(|capabilities| !capabilities.reasoning_variants.is_empty())
                {
                    let effort = operation.requested_reasoning_effort();
                    let Some(variant) = effort
                        .as_ref()
                        .and_then(|effort| group.reasoning_variants.get(effort))
                    else {
                        invalid_variant = true;
                        continue;
                    };
                    frozen_reasoning_effort = effort;
                    Some(variant)
                } else {
                    None
                };
                let original_source = original_variant
                    .map(|variant| variant.model.as_str())
                    .or(original.as_deref());
                Self::collect_search_candidates(
                    provider,
                    &candidate_scope,
                    search_models,
                    &emulated_features,
                    frozen_reasoning_effort,
                    |account, target, groups| {
                        if !self.catalog_account_allows(provider, account, upstream_model.as_str())
                            || original_variant
                                .is_some_and(|variant| !variant.accounts.contains(account))
                            || original_source.is_some_and(|model| {
                                !self.catalog_account_allows(provider, account, model)
                            })
                        {
                            return false;
                        }
                        let models = [
                            Some(upstream_model.as_str()),
                            Some(target.as_str()),
                            original_source,
                        ]
                        .into_iter()
                        .flatten()
                        .collect::<Vec<_>>();
                        group_denied |= candidate_scope.groups_deny_models(&models);
                        candidate_scope.authorize_route(account, &models, groups)
                    },
                    &mut candidates,
                );
                continue;
            }
            if account_scope.groups_deny_models(&[upstream_model.as_str()]) {
                group_denied = true;
                continue;
            }
            if !diagnostic_selects_generation_protocol
                && (account_scope.is_group_bound() || original_search_model.is_some())
            {
                let mut eligible_groups = BTreeMap::new();
                let excluded = candidate_scope
                    .account_ids(provider)
                    .into_iter()
                    .filter(|account| {
                        if !self.catalog_account_allows(provider, account, upstream_model.as_str())
                        {
                            return true;
                        }
                        let groups = eligible_groups.entry(account.clone()).or_default();
                        if original_search_model.is_none() {
                            return !candidate_scope.authorize_route(
                                account,
                                &[upstream_model.as_str()],
                                groups,
                            );
                        }
                        let mut matched = false;
                        for original in self.search_source_models(
                            provider,
                            account,
                            original_search_model.as_deref(),
                            original_search_group,
                        ) {
                            let target = upstream_model.as_str();
                            let models = [target, original.unwrap_or(target)];
                            group_denied |= candidate_scope.groups_deny_models(&models);
                            matched |= candidate_scope.authorize_route(account, &models, groups);
                        }
                        !matched
                    })
                    .collect();
                candidate_scope = Arc::new(candidate_scope.execution_target_with_groups(
                    Some(provider),
                    None,
                    &excluded,
                    Some(&eligible_groups),
                ));
                if candidate_scope.account_ids(provider).is_empty() {
                    continue;
                }
            }
            candidates.push(ProviderCandidate {
                dedicated_web_search: false,
                presentation: self
                    .provider_model_presentations
                    .get(provider)
                    .and_then(|models| models.get(&upstream_model))
                    .cloned()
                    .map(Arc::new),
                provider: provider.clone(),
                upstream_model: Some(upstream_model),
                emulated_features,
                account_scope: candidate_scope,
                frozen_reasoning_effort,
            });
        }

        if candidates.is_empty() {
            if group_denied {
                return Err(RoutingError::GroupModelDenied);
            }
            if invalid_variant {
                return Err(RoutingError::InvalidReasoningVariant);
            }
            // 模型存在性必须包含被请求路由限制排除的 Provider；目录未知时不能断言模型不存在。
            let mut scoped_providers = providers.intersection(&self.providers).peekable();
            if scoped_providers.peek().is_some()
                && scoped_providers.all(|provider| {
                    self.known_provider_catalogs.contains(provider)
                        && !self.contains_public_model_for_provider(public_model, provider)
                })
            {
                return Err(RoutingError::ModelNotFound {
                    model: public_model.as_str().to_owned(),
                    mapped_model: self.mapped_model(public_model.as_str()),
                });
            }
            return Err(RoutingError::NoCapableProvider {
                model: public_model.as_str().to_owned(),
            });
        }

        Ok(RoutingPlan {
            max_retry_after_seconds: self.values.max_retry_after_seconds,
            fast_mode: crate::account::FastMode::Default,
            config_revision: self.revision,
            pricing: Arc::clone(&self.values.pricing),
            account_selection_policy: self.account_selection_policy,
            operation: operation.kind(),
            max_attempts: NonZeroU32::new(super::MAX_REQUEST_ATTEMPTS)
                .expect("constant request attempt limit is non-zero"),
            account_scope,
            candidates: Arc::from(candidates),
        })
    }

    fn catalog_account_allows(
        &self,
        provider: &ProviderKind,
        account: &ProviderAccountId,
        model: &str,
    ) -> bool {
        if let Some(owners) = self
            .model_catalog_accounts
            .get(provider)
            .and_then(|models| models.get(model))
        {
            owners.contains(account)
        } else {
            self.model_capabilities(provider, model).is_some()
                || !self
                    .model_catalog_accounts
                    .iter()
                    .any(|(kind, models)| kind != provider && models.contains_key(model))
        }
    }

    fn search_source_models<'a>(
        &self,
        provider: &ProviderKind,
        account: &ProviderAccountId,
        model: Option<&'a str>,
        group: Option<&'a ModelCapabilities>,
    ) -> Vec<Option<&'a str>> {
        let catalog_allows = |model| self.catalog_account_allows(provider, account, model);
        if let Some(group) = group {
            group
                .reasoning_variants
                .values()
                .filter(|variant| {
                    variant.accounts.contains(account) && catalog_allows(variant.model.as_str())
                })
                .map(|variant| Some(variant.model.as_str()))
                .collect()
        } else {
            model
                .is_none_or(catalog_allows)
                .then_some(model)
                .into_iter()
                .collect()
        }
    }

    fn collect_search_candidates(
        provider: &ProviderKind,
        scope: &FrozenAccountScope,
        targets: &BTreeMap<ProviderAccountId, UpstreamModelId>,
        emulated_features: &BTreeSet<crate::operation::Feature>,
        frozen_reasoning_effort: Option<String>,
        mut allows_route: impl FnMut(
            &ProviderAccountId,
            &UpstreamModelId,
            &mut BTreeSet<AccountGroupId>,
        ) -> bool,
        candidates: &mut Vec<ProviderCandidate>,
    ) {
        // The dedicated search declaration is scoped to this account. A same-name
        // generation model in another account's catalog adds no search conditions.
        let mut by_target = BTreeMap::<_, BTreeSet<_>>::new();
        let mut eligible_groups = BTreeMap::new();
        for (account, target) in targets {
            if scope
                .directory()
                .account(account)
                .is_some_and(|info| info.provider_kind() == provider)
                && scope.allows(account)
                && allows_route(
                    account,
                    target,
                    eligible_groups.entry(account.clone()).or_default(),
                )
            {
                by_target
                    .entry(target.clone())
                    .or_default()
                    .insert(account.clone());
            }
        }
        for (target, accounts) in by_target {
            let excluded = scope
                .account_ids(provider)
                .into_iter()
                .filter(|id| !accounts.contains(id))
                .collect();
            let account_scope = Arc::new(scope.execution_target_with_groups(
                Some(provider),
                None,
                &excluded,
                Some(&eligible_groups),
            ));
            if account_scope.account_ids(provider).is_empty() {
                continue;
            }
            candidates.push(ProviderCandidate {
                dedicated_web_search: true,
                presentation: None,
                provider: provider.clone(),
                account_scope,
                upstream_model: Some(target),
                emulated_features: emulated_features.clone(),
                frozen_reasoning_effort: frozen_reasoning_effort.clone(),
            });
        }
    }

    /// Plan a probe of a literal upstream model from the pinned account's catalog.
    pub(crate) fn plan_diagnostic_model(
        &self,
        provider: &ProviderKind,
        account: &ProviderAccountId,
        model: &UpstreamModelId,
        operation: &Operation,
        catalog: &[super::ProviderModelCapabilities],
    ) -> Result<RoutingPlan, RoutingError> {
        let no_capable_provider = || RoutingError::NoCapableProvider {
            model: model.as_str().to_owned(),
        };
        if !self.providers.contains(provider) {
            return Err(no_capable_provider());
        }
        let entry = catalog
            .iter()
            .find(|entry| {
                entry.upstream_model() == model
                    && entry
                        .catalog_accounts()
                        .is_some_and(|owners| owners.contains(account))
            })
            .ok_or_else(|| RoutingError::ModelNotFound {
                model: model.as_str().to_owned(),
                mapped_model: model.as_str().to_owned(),
            })?;
        let capabilities = entry.capabilities();
        if let Operation::Generate(generate) = operation
            && !capabilities
                .supports_generation_protocol(provider, generate.protocol_payload().protocol())
        {
            return Err(no_capable_provider());
        }
        let emulated_features = capabilities
            .match_requirements(&operation.capability_requirements())
            .ok_or_else(no_capable_provider)?;
        let account_scope = self.all_account_scope();
        let candidate = ProviderCandidate {
            dedicated_web_search: false,
            presentation: entry.presentation().cloned().map(Arc::new),
            provider: provider.clone(),
            upstream_model: Some(model.clone()),
            emulated_features,
            account_scope: Arc::clone(&account_scope),
            frozen_reasoning_effort: None,
        };
        Ok(RoutingPlan {
            max_retry_after_seconds: self.values.max_retry_after_seconds,
            fast_mode: crate::account::FastMode::Default,
            config_revision: self.revision,
            pricing: Arc::clone(&self.values.pricing),
            account_selection_policy: self.account_selection_policy,
            operation: operation.kind(),
            max_attempts: NonZeroU32::MIN,
            account_scope,
            candidates: Arc::from([candidate]),
        })
    }

    /// 为 Provider 自有、且不属于文本模型目录的端点冻结请求计划。
    ///
    /// 端点 adapter 已经确定 Provider，因此这里只执行账号范围、circuit 和注册
    /// 状态检查；不会读取业务正文、构造模型或查询 Provider 文本模型目录。
    pub fn plan_provider_endpoint(
        &self,
        provider: &ProviderKind,
        operation: &Operation,
        account_scope: Arc<FrozenAccountScope>,
        context: &RoutingContext,
    ) -> Result<RoutingPlan, RoutingError> {
        let allowed = !account_scope.provider_kinds().is_empty()
            && account_scope.provider_kinds().contains(provider)
            && self.providers.contains(provider)
            && context
                .required_provider
                .as_ref()
                .is_none_or(|required| required == provider)
            && !context.blocked_providers.contains(provider);
        if !allowed {
            return Err(RoutingError::NoCapableProviderEndpoint {
                provider: provider.as_str().to_owned(),
            });
        }
        let candidate = ProviderCandidate {
            dedicated_web_search: false,
            presentation: None,
            provider: provider.clone(),
            upstream_model: None,
            emulated_features: BTreeSet::new(),
            account_scope: Arc::clone(&account_scope),
            frozen_reasoning_effort: None,
        };
        Ok(RoutingPlan {
            max_retry_after_seconds: self.values.max_retry_after_seconds,
            fast_mode: crate::account::FastMode::Default,
            config_revision: self.revision,
            pricing: Arc::clone(&self.values.pricing),
            account_selection_policy: self.account_selection_policy,
            operation: operation.kind(),
            max_attempts: NonZeroU32::new(super::MAX_REQUEST_ATTEMPTS)
                .expect("constant request attempt limit is non-zero"),
            account_scope,
            candidates: Arc::from([candidate]),
        })
    }
}
