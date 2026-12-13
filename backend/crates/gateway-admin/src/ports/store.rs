//! 管理控制面所需的持久化能力。
//!
//! 端口按业务资源拆分，方法使用领域模型，不暴露连接池、事务或 Redis client。

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;

use super::backup::BackupStorePorts;
use crate::model::{
    MutationContext, Revision,
    account_groups::{
        AccountGroupListQuery, AccountGroupMemberFact, AccountGroupMutation, AccountGroupPage,
        DeleteAccountGroup, NewAccountGroup, SetAccountGroupEnabled, UpdateAccountGroup,
    },
    accounts::{
        AccountListQuery, AccountPage, AccountPageItem, AccountRuntimeSnapshot,
        AccountUpdateResult, AccountUsage, AccountUsageWindowQuery, AccountUsageWindowResult,
        AccountsUpdateResult, BatchUpdateAccounts, CodexUsageAccountSummary, DeleteAccounts,
        UpdateAccount,
    },
    auth::{AdminAuditEvent, AdminSession},
    client_keys::{
        BatchUpdateClientKeys, ClientKeyListQuery, ClientKeyPage, ClientKeyRecord, ClientKeySecret,
        DeleteClientKey, NewClientKey, SetClientKeyEnabled, UpdateClientKey,
    },
    observability::{
        DashboardObservation, DashboardRuntimeSlots, DiagnosticDimension, DiagnosticObservation,
        OpsErrorPage, OpsErrorQuery, RequestMetricPoint, TimeRange, UsageCalculatedBillingFact,
        UsageDetail, UsageFilter, UsageOverview, UsagePage, UsageQuery,
    },
    provider_credentials::{
        AuthorizationCommit, CredentialDetails, CredentialImportCommit, CredentialImportResult,
        CredentialListQuery, CredentialMutationResult, CredentialPage, CredentialRotationCommit,
        ProviderExportCredentialInput,
    },
    settings::{AdminApiKey, AdminApiKeyMutation, ReplaceRuntimeSettings, RuntimeSettings},
};

/// 管理端可判定的持久化失败类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminStoreErrorKind {
    Invalid,
    NotFound,
    StaleRevision,
    Conflict,
    Unavailable,
}

/// 隐藏数据库实现细节的持久化错误。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{resource} store operation failed: {message}")]
pub struct AdminStoreError {
    kind: AdminStoreErrorKind,
    resource: &'static str,
    message: String,
}

impl AdminStoreError {
    #[must_use]
    pub fn new(
        kind: AdminStoreErrorKind,
        resource: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            resource,
            message: message.into(),
        }
    }

    #[must_use]
    pub const fn kind(&self) -> AdminStoreErrorKind {
        self.kind
    }

    #[must_use]
    pub const fn resource(&self) -> &'static str {
        self.resource
    }
}

pub type AdminStoreResult<T> = Result<T, AdminStoreError>;

/// 账号目录与公共账号写操作。
#[async_trait]
pub trait AccountStore:
    super::reset_credit_automation::ResetCreditAutomationStore + Send + Sync
{
    async fn plugin_credential_accounts(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _query: crate::model::plugins::PluginCredentialQuery,
    ) -> AdminStoreResult<crate::model::plugins::PluginCredentialPage> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin credentials",
            "not configured",
        ))
    }
    async fn plugin_credential(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _account: gateway_core::account::ProviderAccountId,
    ) -> AdminStoreResult<ProviderExportCredentialInput> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin credentials",
            "not configured",
        ))
    }
    async fn plugin_account_facts(
        &self,
        _query: crate::model::plugins::PluginAccountQuery,
    ) -> AdminStoreResult<crate::model::plugins::PluginAccountPage> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin account facts",
            "not configured",
        ))
    }
    async fn quota_documents(
        &self,
        account: &gateway_core::account::ProviderAccountId,
        provider: &gateway_core::routing::ProviderKind,
        created_at: chrono::DateTime<chrono::Utc>,
        range: crate::model::observability::TimeRange,
        before: Option<&crate::model::quota_history::QuotaHistoryCursor>,
    ) -> AdminStoreResult<crate::model::quota_history::QuotaDocumentPage>;
    async fn load_quota_forecast_history(
        &self,
        _window: &crate::model::accounts::AccountUsageWindowQuery,
    ) -> AdminStoreResult<crate::model::quota_forecast_sampling::QuotaForecastHistory> {
        Ok(Default::default())
    }
    async fn observe_subscription_quota(
        &self,
        account_id: &str,
        quota: &crate::model::provider_credentials::ProviderQuota,
    ) -> AdminStoreResult<()> {
        let _ = (account_id, quota);
        Ok(())
    }
    async fn reset_account_subscriptions(
        &self,
        account_id: &str,
        event_id: &str,
    ) -> AdminStoreResult<()> {
        let _ = (account_id, event_id);
        Ok(())
    }
    async fn list_accounts(
        &self,
        query: AccountListQuery,
        runtime: AccountRuntimeSnapshot,
    ) -> AdminStoreResult<AccountPage>;

    async fn load_account(
        &self,
        account_id: &str,
        runtime: AccountRuntimeSnapshot,
    ) -> AdminStoreResult<Option<AccountPageItem>>;

    async fn codex_usage_accounts(
        &self,
        _account_ids: &[String],
    ) -> AdminStoreResult<Vec<CodexUsageAccountSummary>> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "Codex usage accounts",
            "not configured",
        ))
    }

    async fn load_account_usage(
        &self,
        range: TimeRange,
        account_ids: &[String],
    ) -> AdminStoreResult<Vec<AccountUsage>>;

    async fn load_account_usage_by_windows(
        &self,
        windows: &[AccountUsageWindowQuery],
    ) -> AdminStoreResult<Vec<AccountUsageWindowResult>>;

    async fn list_credentials(
        &self,
        provider_kind: &gateway_core::routing::ProviderKind,
        query: CredentialListQuery,
    ) -> AdminStoreResult<CredentialPage>;

    async fn credential_details(
        &self,
        provider_kind: &gateway_core::routing::ProviderKind,
        account_id: &gateway_core::account::ProviderAccountId,
    ) -> AdminStoreResult<Option<CredentialDetails>>;

    /// Only fetch public scope facts before the administrator's full selection passes validation.
    async fn credential_export_scopes(
        &self,
        account_ids: &[gateway_core::account::ProviderAccountId],
    ) -> AdminStoreResult<
        std::collections::BTreeMap<
            String,
            crate::model::provider_credentials::CredentialExportScope,
        >,
    >;

    /// Read in selection order and recheck the approved provider and authentication method in SQL.
    async fn load_credentials_for_export(
        &self,
        provider_kind: &gateway_core::routing::ProviderKind,
        accounts: &[(gateway_core::account::ProviderAccountId, String)],
    ) -> AdminStoreResult<Vec<ProviderExportCredentialInput>>;

    async fn commit_credential_import(
        &self,
        command: CredentialImportCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialImportResult>;

    async fn commit_authorization(
        &self,
        command: AuthorizationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult>;

    async fn commit_credential_rotation(
        &self,
        command: CredentialRotationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult>;

    async fn commit_credential_refresh(
        &self,
        command: CredentialRotationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult>;

    async fn update_account(
        &self,
        command: UpdateAccount,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult>;

    async fn recover_account(
        &self,
        account_id: &gateway_core::account::ProviderAccountId,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult>;

    async fn batch_update_accounts(
        &self,
        command: BatchUpdateAccounts,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountsUpdateResult>;

    async fn delete_accounts(
        &self,
        command: DeleteAccounts,
        context: &MutationContext,
    ) -> AdminStoreResult<Revision>;

    async fn record_credential_export(
        &self,
        account_ids: &[gateway_core::account::ProviderAccountId],
        context: &MutationContext,
    ) -> AdminStoreResult<()>;
}

/// 可丢失账号运行态的管理读端口；跨存储编排由 Admin application service 拥有。
#[async_trait]
pub trait AccountRuntimeStore: Send + Sync {
    async fn active_rate_limits(&self) -> AdminStoreResult<AccountRuntimeSnapshot>;

    async fn account_runtime(
        &self,
        account_ids: &[String],
    ) -> AdminStoreResult<AccountRuntimeSnapshot>;
}

/// 管理员密码、会话和安全审计。
#[async_trait]
pub trait AuthStore: Send + Sync {
    async fn plugin_shared_budget(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _target: crate::model::users::SubscriptionTarget,
    ) -> AdminStoreResult<crate::model::plugins::PluginSharedBudget> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin quota",
            "not configured",
        ))
    }
    async fn reset_plugin_shared_budget(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _command: crate::model::plugins::PluginBudgetReset,
    ) -> AdminStoreResult<crate::model::plugins::PluginResourceMutation<u64>> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin quota",
            "not configured",
        ))
    }

    async fn record_operation(
        &self,
        _event: crate::model::operations::OperationLog,
    ) -> AdminStoreResult<()> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "operation log",
            "store not configured",
        ))
    }
    async fn operation_logs(
        &self,
        _query: crate::model::operations::OperationLogQuery,
    ) -> AdminStoreResult<crate::model::operations::OperationLogPage> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "operation log",
            "store not configured",
        ))
    }
    async fn usage_catalog_options(
        &self,
        kind: crate::model::operations::UsageCatalogKind,
        owner: Option<&str>,
    ) -> AdminStoreResult<Vec<crate::model::operations::UsageCatalogOption>>;

    async fn usage_key_options(
        &self,
        _owner: Option<&str>,
    ) -> AdminStoreResult<Vec<crate::model::operations::UsageKeyOption>> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "operation log",
            "store not configured",
        ))
    }
    async fn subscriptions(&self) -> AdminStoreResult<Vec<crate::model::users::UserSubscription>> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "subscriptions",
            "unavailable",
        ))
    }
    async fn reset_subscriptions(
        &self,
        event_id: &str,
        targets: &[crate::model::users::SubscriptionTarget],
        context: &MutationContext,
    ) -> AdminStoreResult<u64> {
        let _ = (event_id, targets, context);
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "subscriptions",
            "unavailable",
        ))
    }
    async fn user_groups(&self, id: &str) -> AdminStoreResult<Vec<crate::model::users::UserGroup>>;
    async fn find_user(
        &self,
        username: &str,
    ) -> AdminStoreResult<Option<crate::model::users::UserRecord>>;
    async fn load_user(
        &self,
        id: &str,
    ) -> AdminStoreResult<Option<crate::model::users::UserRecord>>;
    async fn list_users(&self) -> AdminStoreResult<Vec<crate::model::users::UserRecord>>;
    async fn create_user(
        &self,
        id: &str,
        identity: crate::model::users::UserIdentity<'_>,
        password_hash: &str,
        group_ids: &[String],
        limits: gateway_core::policy::RateLimits,
        context: &MutationContext,
    ) -> AdminStoreResult<crate::model::users::UserRecord>;
    async fn update_user(
        &self,
        command: crate::model::users::UpdateUser,
        context: &MutationContext,
    ) -> AdminStoreResult<(Revision, crate::model::users::UserRecord)>;
    async fn delete_user(
        &self,
        _id: &str,
        _context: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "user",
            "user deletion unavailable",
        ))
    }
    async fn set_user_enabled(
        &self,
        _id: &str,
        _enabled: bool,
        _context: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "user",
            "user state changes unavailable",
        ))
    }
    async fn set_user_password(
        &self,
        _id: &str,
        _hash: &str,
        _generated: bool,
        _context: &MutationContext,
    ) -> AdminStoreResult<()> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "user",
            "password administration unavailable",
        ))
    }
    async fn change_password(
        &self,
        id: &str,
        expected_version: i64,
        password_hash: &str,
        context: &MutationContext,
    ) -> AdminStoreResult<()>;

    async fn load_password_hash(&self, admin_user_id: &str) -> AdminStoreResult<Option<String>>;

    async fn create_password_hash_if_absent(
        &self,
        admin_user_id: &str,
        password_hash: &str,
    ) -> AdminStoreResult<bool>;

    async fn load_admin_api_key(&self) -> AdminStoreResult<Option<AdminApiKey>>;

    async fn load_session(&self, session_id: &str) -> AdminStoreResult<Option<AdminSession>>;

    async fn store_session(&self, session_id: &str, session: &AdminSession)
    -> AdminStoreResult<()>;

    async fn delete_session(&self, session_id: &str) -> AdminStoreResult<Option<AdminSession>>;

    async fn append_audit_event(&self, event: AdminAuditEvent) -> AdminStoreResult<()>;
}

/// Client API Key 管理写入。
#[async_trait]
pub trait ClientKeyStore: Send + Sync {
    async fn ensure_plugin_key(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _command: crate::model::plugins::PluginKeyCreate,
    ) -> AdminStoreResult<
        crate::model::plugins::PluginResourceMutation<crate::model::plugins::PluginManagedResource>,
    > {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin key",
            "not configured",
        ))
    }
    async fn plugin_keys(
        &self,
        _query: crate::model::plugins::PluginKeyQuery,
    ) -> AdminStoreResult<crate::model::plugins::PluginKeyPage> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin key listing",
            "not configured",
        ))
    }
    async fn plugin_key_facts(
        &self,
        _id: &gateway_core::policy::ClientApiKeyId,
    ) -> AdminStoreResult<Option<crate::model::plugins::PluginKeyFacts>> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin key facts",
            "not configured",
        ))
    }
    async fn list_client_keys(
        &self,
        owner: &str,
        query: ClientKeyListQuery,
    ) -> AdminStoreResult<ClientKeyPage>;

    async fn reveal_client_key(
        &self,
        owner: &str,
        id: &gateway_core::policy::ClientApiKeyId,
    ) -> AdminStoreResult<Option<ClientKeySecret>>;

    async fn create_client_key(
        &self,
        command: NewClientKey,
        context: &MutationContext,
    ) -> AdminStoreResult<(Revision, ClientKeyRecord)>;

    async fn update_client_key(
        &self,
        command: UpdateClientKey,
        context: &MutationContext,
    ) -> AdminStoreResult<(Revision, ClientKeyRecord)>;

    async fn batch_update_client_keys(
        &self,
        _command: BatchUpdateClientKeys,
        _context: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "client API key",
            "batch update is unavailable",
        ))
    }

    async fn set_client_key_enabled(
        &self,
        command: SetClientKeyEnabled,
        context: &MutationContext,
    ) -> AdminStoreResult<(Revision, ClientKeyRecord)>;

    async fn delete_client_key(
        &self,
        command: DeleteClientKey,
        context: &MutationContext,
    ) -> AdminStoreResult<Revision>;
}

/// Provider-neutral account group management transactions.
#[async_trait]
pub trait AccountGroupStore: Send + Sync {
    async fn account_group_catalog(
        &self,
        query: AccountGroupListQuery,
    ) -> AdminStoreResult<Vec<crate::model::account_groups::AccountGroupRef>>;
    async fn update_plugin_group_budget(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _command: crate::model::plugins::PluginGroupBudgetUpdate,
    ) -> AdminStoreResult<
        crate::model::plugins::PluginResourceMutation<crate::model::plugins::PluginGroupBudget>,
    > {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin quota",
            "not configured",
        ))
    }

    async fn ensure_plugin_group(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _resource_key: String,
        _command: NewAccountGroup,
    ) -> AdminStoreResult<
        crate::model::plugins::PluginResourceMutation<crate::model::plugins::PluginManagedResource>,
    > {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin resources",
            "not configured",
        ))
    }
    async fn change_plugin_group_members(
        &self,
        _scope: crate::model::plugins::PluginMutationScope,
        _command: crate::model::plugins::PluginGroupMembers,
    ) -> AdminStoreResult<
        crate::model::plugins::PluginResourceMutation<crate::model::plugins::PluginMembersChanged>,
    > {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "plugin resources",
            "not configured",
        ))
    }
    async fn list_account_groups(
        &self,
        query: AccountGroupListQuery,
    ) -> AdminStoreResult<AccountGroupPage>;

    async fn load_account_group_members(
        &self,
        group_ids: &[gateway_core::routing::AccountGroupId],
    ) -> AdminStoreResult<Vec<AccountGroupMemberFact>>;

    async fn create_account_group(
        &self,
        command: NewAccountGroup,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation>;

    async fn update_account_group(
        &self,
        command: UpdateAccountGroup,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation>;

    async fn set_account_group_enabled(
        &self,
        command: SetAccountGroupEnabled,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation>;

    async fn delete_account_group(
        &self,
        command: DeleteAccountGroup,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation>;
}

/// 逐条读取的已计算费用事实；消费结束或丢弃时释放查询资源。
pub type UsageCalculatedBillingStream<'a> =
    BoxStream<'a, AdminStoreResult<UsageCalculatedBillingFact>>;

/// 用量、趋势、诊断与运维错误的只读能力。
#[async_trait]
pub trait ObservabilityStore: Send + Sync {
    /// 返回历史统计区间和指定观测时刻下的实时账号状态。
    async fn dashboard_summary(
        &self,
        range: TimeRange,
        observed_at: DateTime<Utc>,
    ) -> AdminStoreResult<DashboardObservation>;

    /// 返回 Dashboard 可选的实时槽位事实。
    ///
    /// 该状态来自可丢失的运行时存储；无实现或运行时存储不可用时返回 `None`，不影响
    /// 持久观测数据的读取。
    async fn dashboard_runtime_slots(
        &self,
        _observed_at: DateTime<Utc>,
    ) -> AdminStoreResult<Option<DashboardRuntimeSlots>> {
        Ok(None)
    }

    async fn dashboard_trend(&self, range: TimeRange) -> AdminStoreResult<Vec<RequestMetricPoint>>;

    async fn dashboard_period_totals(
        &self,
        range: TimeRange,
    ) -> AdminStoreResult<crate::model::observability::DashboardTotals>;

    async fn usage_insight_data(
        &self,
        range: TimeRange,
        filter: UsageFilter,
        selection: crate::model::observability::UsageInsightSelection,
    ) -> AdminStoreResult<crate::model::observability::UsageInsightData>;

    /// 流式返回可由 Provider 重新校验的已计算费用事实，不保证顺序。
    /// 查询及解码错误由流返回；调用方应逐条聚合，避免收集整个区间。
    fn usage_calculated_billing_facts(
        &self,
        range: TimeRange,
        filter: UsageFilter,
    ) -> UsageCalculatedBillingStream<'_>;

    async fn list_usage_records(&self, query: UsageQuery) -> AdminStoreResult<UsagePage>;

    async fn usage_record_detail(
        &self,
        request_id: &str,
        owner: Option<&str>,
    ) -> AdminStoreResult<UsageDetail>;

    async fn usage_card_summary(
        &self,
        range: TimeRange,
        filter: UsageFilter,
    ) -> AdminStoreResult<crate::model::observability::UsageSummary>;

    async fn usage_summary(
        &self,
        range: TimeRange,
        filter: UsageFilter,
        selection: crate::model::observability::UsageInsightSelection,
    ) -> AdminStoreResult<UsageOverview>;

    async fn usage_diagnostics(
        &self,
        range: TimeRange,
        filter: UsageFilter,
        dimension: DiagnosticDimension,
    ) -> AdminStoreResult<Vec<DiagnosticObservation>>;

    async fn list_ops_errors(&self, query: OpsErrorQuery) -> AdminStoreResult<OpsErrorPage>;
}

/// Runtime settings 与管理员 API Key 写入。
#[async_trait]
pub trait SettingsStore: Send + Sync {
    async fn load_pricing(&self) -> AdminStoreResult<crate::model::pricing::StoredPricing>;
    async fn sync_pricing(
        &self,
        command: crate::model::pricing::SyncPricing,
        context: &MutationContext,
    ) -> AdminStoreResult<Option<crate::model::Revision>>;
    async fn update_pricing_sync_policy(
        &self,
        policy: crate::model::pricing::PricingSyncPolicy,
        context: &MutationContext,
    ) -> AdminStoreResult<crate::model::Revision>;
    async fn update_pricing(
        &self,
        command: crate::model::pricing::UpdatePricing,
        context: &MutationContext,
    ) -> AdminStoreResult<crate::model::Revision>;

    async fn load_runtime_settings(&self) -> AdminStoreResult<RuntimeSettings>;

    async fn replace_client_profile(
        &self,
        _provider: &gateway_core::routing::ProviderKind,
        _configuration: gateway_core::account::OpaqueProviderData,
        _context: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        Err(AdminStoreError::new(
            AdminStoreErrorKind::Unavailable,
            "provider client profile",
            "not configured",
        ))
    }

    async fn admin_api_key_exists(&self) -> AdminStoreResult<bool>;

    async fn replace_runtime_settings(
        &self,
        command: ReplaceRuntimeSettings,
        context: &MutationContext,
    ) -> AdminStoreResult<RuntimeSettings>;

    async fn replace_admin_api_key(
        &self,
        key: AdminApiKey,
        context: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation>;

    async fn delete_admin_api_key(
        &self,
        context: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation>;
}

/// 账号目录、运行态与分组所需的 Store 能力集合。
#[derive(Clone)]
pub struct AdminAccountStorePorts {
    accounts: Arc<dyn AccountStore>,
    runtime: Arc<dyn AccountRuntimeStore>,
    groups: Arc<dyn AccountGroupStore>,
    proxies: Arc<dyn super::proxy::ProxyStore>,
}

impl AdminAccountStorePorts {
    #[must_use]
    pub fn new(
        accounts: Arc<dyn AccountStore>,
        runtime: Arc<dyn AccountRuntimeStore>,
        groups: Arc<dyn AccountGroupStore>,
        proxies: Arc<dyn super::proxy::ProxyStore>,
    ) -> Self {
        Self {
            accounts,
            runtime,
            groups,
            proxies,
        }
    }
}

/// 管理用例所需能力的封闭集合。
///
/// 字段保持私有，每个 getter 只交出一种明确能力。该类型不提供通用拆包入口。
#[derive(Clone)]
pub struct AdminStorePorts {
    accounts: AdminAccountStorePorts,
    auth: Arc<dyn AuthStore>,
    client_keys: Arc<dyn ClientKeyStore>,
    observability: Arc<dyn ObservabilityStore>,
    settings: Arc<dyn SettingsStore>,
    backup: BackupStorePorts,
}

impl AdminStorePorts {
    #[must_use]
    pub fn new(
        accounts: AdminAccountStorePorts,
        auth: Arc<dyn AuthStore>,
        client_keys: Arc<dyn ClientKeyStore>,
        observability: Arc<dyn ObservabilityStore>,
        settings: Arc<dyn SettingsStore>,
        backup: BackupStorePorts,
    ) -> Self {
        Self {
            accounts,
            auth,
            client_keys,
            observability,
            settings,
            backup,
        }
    }

    #[must_use]
    pub fn accounts(&self) -> Arc<dyn AccountStore> {
        self.accounts.accounts.clone()
    }

    #[must_use]
    pub fn account_runtime(&self) -> Arc<dyn AccountRuntimeStore> {
        self.accounts.runtime.clone()
    }

    #[must_use]
    pub fn account_groups(&self) -> Arc<dyn AccountGroupStore> {
        self.accounts.groups.clone()
    }

    #[must_use]
    pub fn proxies(&self) -> Arc<dyn super::proxy::ProxyStore> {
        self.accounts.proxies.clone()
    }

    #[must_use]
    pub fn auth(&self) -> Arc<dyn AuthStore> {
        self.auth.clone()
    }

    #[must_use]
    pub fn client_keys(&self) -> Arc<dyn ClientKeyStore> {
        self.client_keys.clone()
    }

    #[must_use]
    pub fn observability(&self) -> Arc<dyn ObservabilityStore> {
        self.observability.clone()
    }

    #[must_use]
    pub fn settings(&self) -> Arc<dyn SettingsStore> {
        self.settings.clone()
    }

    #[must_use]
    pub fn backup(&self) -> BackupStorePorts {
        self.backup.clone()
    }
}
