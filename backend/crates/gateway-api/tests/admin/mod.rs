use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Duration, Utc};
use futures::future::BoxFuture;
use gateway_admin::{
    AdminConfig, AdminServices, InitialAdminPassword,
    model::{
        MutationContext, Revision,
        account_groups::{
            AccountGroupAccountSummary, AccountGroupCapacity, AccountGroupColor,
            AccountGroupListQuery, AccountGroupMemberFact, AccountGroupMutation, AccountGroupPage,
            AccountGroupRecord, AccountGroupUsage, DeleteAccountGroup, NewAccountGroup,
            SetAccountGroupEnabled, UpdateAccountGroup,
        },
        accounts::{
            AccountListQuery, AccountPage, AccountPageItem, AccountRuntimeSnapshot,
            AccountUpdateResult, AccountUsage, AccountUsageWindowQuery, AccountUsageWindowResult,
            AccountsUpdateResult, BatchUpdateAccounts, CodexUsageAccountSummary, DeleteAccounts,
            UpdateAccount,
        },
        auth::{AdminAuditEvent, AdminSession},
        client_distribution::{
            ClientArchitecture, ClientDownloadPackage, ClientDownloadSource,
            CodexDesktopWindowsDownloads,
        },
        client_keys::{
            BatchUpdateClientKeys, ClientKeyListQuery, ClientKeyPage, ClientKeyRecord,
            ClientKeySecret, DeleteClientKey, NewClientKey, SetClientKeyEnabled, UpdateClientKey,
        },
        observability::{
            DashboardObservation, DecimalAmount, DiagnosticDimension, DiagnosticObservation,
            OpsError, OpsErrorPage, OpsErrorQuery, RequestMetricPoint, TimeRange, UsageDetail,
            UsageFilter, UsageListRecord, UsageOverview, UsagePage, UsageQuery,
        },
        provider_credentials::{
            AuthorizationCommit, AuthorizationStarted, CompleteAuthorization, CredentialDetails,
            CredentialImportCommit, CredentialImportResult, CredentialListQuery,
            CredentialMutationResult, CredentialPage, CredentialRotationCommit,
            PendingAuthorizationMutation, PrepareCredentialImport, PrepareCredentialRefresh,
            PrepareCredentialRotation, PreparedAuthorizationCommit, PreparedCredentialImport,
            PreparedCredentialRotation, ProviderExport, ProviderExportCredentialInput,
            ProviderModels, ProviderQuota,
        },
        settings::{
            AdminApiKey, AdminApiKeyMutation, ModelMappings, ReplaceRuntimeSettings,
            RotationStrategy, RuntimeSettings,
        },
        system::{SystemOperationAccepted, SystemUpdateDetail, SystemUpdateStatus, SystemVersion},
    },
    ports::{
        client_distribution::ClientDistributionResolver,
        provider::{ProviderAdmin, ProviderAdminError, ProviderAdminErrorKind},
        store::{
            AccountGroupStore, AccountRuntimeStore, AccountStore, AdminAccountStorePorts,
            AdminStoreError, AdminStoreErrorKind, AdminStorePorts, AdminStoreResult, AuthStore,
            ClientKeyStore, ObservabilityStore, SettingsStore,
        },
        system::{
            SystemOperationError, SystemOperationErrorKind, SystemOperations,
            SystemUpdateEventStream,
        },
    },
};
use gateway_api::admin::AdminSessionState;
use gateway_core::{
    account::{AccountStatusFacts, CredentialState, ProviderAccountId, QuotaState},
    engine::probe::{AccountProbe, AccountProbeError, AccountProbeRequest, AccountProbeResult},
    policy::{ClientApiKeyId, RateLimits},
    routing::{ConfigRevision, ProviderKind, PublicModelId, UpstreamModelId},
    runtime::SnapshotControl,
};

mod account_groups;
mod accounts;
mod auth;
mod client_keys;
mod errors;
mod observability;
mod operations;
pub(crate) mod plugin_models;
mod plugins;
mod proxies;
mod settings;
mod system;
mod turn_state;
mod wire;

pub(super) struct AdminTestFixture {
    pub services: AdminServices,
    pub client_keys: Arc<MemoryClientKeyStore>,
    pub auth: Arc<MemoryAuthStore>,
    pub settings: Arc<MemorySettingsStore>,
    pub usage_records: Arc<Mutex<Vec<UsageListRecord>>>,
    pub usage_detail: Arc<Mutex<Option<UsageDetail>>>,
    pub diagnostics: Arc<Mutex<Vec<DiagnosticObservation>>>,
    pub ops_errors: Arc<Mutex<Vec<OpsError>>>,
    pub dashboard_observation: Arc<Mutex<Option<DashboardObservation>>>,
    pub dashboard_summary_range: Arc<Mutex<Option<TimeRange>>>,
    pub provider_error: Arc<Mutex<Option<ProviderAdminError>>>,
    pub account: Arc<Mutex<Option<AccountPageItem>>>,
    pub stored_quota: Arc<Mutex<Option<ProviderQuota>>>,
}

impl AdminTestFixture {
    pub async fn new() -> Self {
        Self::with_system(Arc::new(UnusedSystem)).await
    }

    pub async fn with_system(system: Arc<dyn SystemOperations>) -> Self {
        let api_key = Arc::new(Mutex::new(None));
        let auth = Arc::new(MemoryAuthStore::new(api_key.clone()));
        let settings = Arc::new(MemorySettingsStore::new(api_key));
        let client_keys = Arc::new(MemoryClientKeyStore::default());
        let account_groups = Arc::new(MemoryAccountGroupStore::new());
        let usage_records = Arc::new(Mutex::new(Vec::new()));
        let usage_detail = Arc::new(Mutex::new(None));
        let diagnostics = Arc::new(Mutex::new(Vec::new()));
        let ops_errors = Arc::new(Mutex::new(Vec::new()));
        let dashboard_observation = Arc::new(Mutex::new(None));
        let dashboard_summary_range = Arc::new(Mutex::new(None));
        let provider_error = Arc::new(Mutex::new(None));
        let account = Arc::new(Mutex::new(None));
        let stored_quota = Arc::new(Mutex::new(None));
        let unused = Arc::new(UnusedStore {
            usage_records: Arc::clone(&usage_records),
            usage_detail: Arc::clone(&usage_detail),
            diagnostics: Arc::clone(&diagnostics),
            ops_errors: Arc::clone(&ops_errors),
            dashboard_observation: Arc::clone(&dashboard_observation),
            dashboard_summary_range: Arc::clone(&dashboard_summary_range),
            account: Arc::clone(&account),
        });
        let stores = AdminStorePorts::new(
            AdminAccountStorePorts::new(
                unused.clone(),
                unused.clone(),
                account_groups.clone(),
                Arc::new(proxies::MemoryProxies::default()),
            ),
            auth.clone(),
            client_keys.clone(),
            unused,
            settings.clone(),
            gateway_admin::ports::backup::BackupStorePorts::disabled(),
        );
        let providers: Vec<Arc<dyn ProviderAdmin>> = vec![
            Arc::new(UnusedProvider::new(
                "openai",
                Arc::clone(&provider_error),
                Arc::clone(&stored_quota),
            )),
            Arc::new(UnusedProvider::new(
                "xai",
                Arc::clone(&provider_error),
                Arc::clone(&stored_quota),
            )),
            Arc::new(UnusedProvider::new(
                "antigravity",
                Arc::clone(&provider_error),
                Arc::clone(&stored_quota),
            )),
        ];
        let bundle = gateway_admin::initialize(
            AdminConfig {
                session_ttl_minutes: 60,
                default_username: "admin_1".to_owned(),
                default_password: InitialAdminPassword::new("strong-admin-password"),
            },
            stores,
            gateway_admin::AdminRuntimePorts {
                providers,
                snapshot: Arc::new(NoopSnapshot),
                probes: (Arc::new(NoopProbe), Arc::new(proxies::SuccessfulProbe)),
                client_distribution: Arc::new(StaticClientDistribution),
                system,
                pricing_source: Arc::new(StaticPricingSource),
            },
        )
        .await
        .expect("initialize test admin services");
        Self {
            services: bundle.services(),
            client_keys,
            auth,
            settings,
            usage_records,
            usage_detail,
            diagnostics,
            ops_errors,
            dashboard_observation,
            dashboard_summary_range,
            provider_error,
            account,
            stored_quota,
        }
    }

    pub fn state(&self) -> AdminTestState {
        AdminTestState(self.services.clone())
    }
}

struct StaticClientDistribution;

#[async_trait]
impl ClientDistributionResolver for StaticClientDistribution {
    async fn resolve_codex_desktop_windows(&self, _: bool) -> CodexDesktopWindowsDownloads {
        CodexDesktopWindowsDownloads {
            resolved_at: Utc::now(),
            cached: false,
            warning: None,
            packages: vec![ClientDownloadPackage {
                architecture: ClientArchitecture::X64,
                source: ClientDownloadSource::MicrosoftStore,
                version: Some("26.825.6671.0".to_owned()),
                file_name: "OpenAI.Codex_26.825.6671.0_x64__2p2nqsd0c76g0.msix".to_owned(),
                size_bytes: Some(744_250_000),
                download_url:
                    "https://dl.delivery.mp.microsoft.com/filestreamingservice/files/test"
                        .to_owned(),
                expires_at: Some(Utc::now() + Duration::hours(1)),
            }],
        }
    }
}

#[derive(Clone)]
pub(super) struct AdminTestState(AdminServices);

impl AdminSessionState for AdminTestState {
    fn admin_services(&self) -> &AdminServices {
        &self.0
    }
}

pub(super) struct MemoryAuthStore {
    catalog_owners: Mutex<Vec<Option<String>>>,
    operations: Mutex<Vec<gateway_admin::model::operations::OperationLog>>,
    password_hash: Mutex<Option<String>>,
    sessions: Mutex<BTreeMap<String, AdminSession>>,
    audits: Mutex<Vec<AdminAuditEvent>>,
    api_key: Arc<Mutex<Option<AdminApiKey>>>,
    fail_audit: AtomicBool,
}

impl MemoryAuthStore {
    fn new(api_key: Arc<Mutex<Option<AdminApiKey>>>) -> Self {
        Self {
            catalog_owners: Mutex::new(Vec::new()),
            operations: Mutex::new(Vec::new()),
            password_hash: Mutex::new(None),
            sessions: Mutex::new(BTreeMap::new()),
            audits: Mutex::new(Vec::new()),
            api_key,
            fail_audit: AtomicBool::new(false),
        }
    }

    pub fn insert_session(&self, session_id: &str) {
        self.insert_user_session(session_id, "admin_1");
    }

    pub fn insert_user_session(&self, session_id: &str, user_id: &str) {
        self.sessions.lock().expect("sessions").insert(
            session_id.to_owned(),
            AdminSession {
                auth_version: 1,
                admin_user_id: user_id.to_owned(),
                expires_at: Utc::now() + Duration::hours(1),
            },
        );
    }

    pub fn set_api_key(&self, value: &str) {
        *self.api_key.lock().expect("API key") = Some(AdminApiKey::new(value));
    }

    pub fn fail_audit(&self, fail: bool) {
        self.fail_audit.store(fail, Ordering::SeqCst);
    }

    pub fn session_count(&self) -> usize {
        self.sessions.lock().expect("sessions").len()
    }

    pub fn audit_count(&self) -> usize {
        self.audits.lock().expect("audits").len()
    }
}

#[async_trait]
impl AuthStore for MemoryAuthStore {
    async fn usage_catalog_options(
        &self,
        _kind: gateway_admin::model::operations::UsageCatalogKind,
        _owner: Option<&str>,
    ) -> gateway_admin::ports::store::AdminStoreResult<
        Vec<gateway_admin::model::operations::UsageCatalogOption>,
    > {
        self.catalog_owners
            .lock()
            .unwrap()
            .push(_owner.map(str::to_owned));
        Ok(Vec::new())
    }

    async fn record_operation(
        &self,
        event: gateway_admin::model::operations::OperationLog,
    ) -> AdminStoreResult<()> {
        self.operations.lock().unwrap().push(event);
        Ok(())
    }
    async fn find_user(
        &self,
        username: &str,
    ) -> AdminStoreResult<Option<gateway_admin::model::users::UserRecord>> {
        if username.eq_ignore_ascii_case("admin@example.com") {
            self.load_user("admin_1").await
        } else {
            Ok(None)
        }
    }
    async fn load_user(
        &self,
        id: &str,
    ) -> AdminStoreResult<Option<gateway_admin::model::users::UserRecord>> {
        Ok((["admin_1", "ordinary"].contains(&id)).then(|| {
            gateway_admin::model::users::UserRecord {
                display_name: String::new(),
                quota_multipliers: Default::default(),
                limits: gateway_core::policy::RateLimits::unlimited(),
                id: id.to_owned(),
                username: id.to_owned(),
                role: if id == "ordinary" {
                    gateway_admin::model::users::UserRole::User
                } else {
                    gateway_admin::model::users::UserRole::Admin
                },
                enabled: true,
                auth_version: 1,
                group_ids: vec![],
                created_at: chrono::Utc::now(),
                updated_at: chrono::Utc::now(),
            }
        }))
    }
    async fn user_groups(
        &self,
        _: &str,
    ) -> AdminStoreResult<Vec<gateway_admin::model::users::UserGroup>> {
        Ok(vec![])
    }
    async fn list_users(&self) -> AdminStoreResult<Vec<gateway_admin::model::users::UserRecord>> {
        Ok(vec![])
    }
    async fn create_user(
        &self,
        _: &str,
        _: gateway_admin::model::users::UserIdentity<'_>,
        _: &str,
        _: &[String],
        _: gateway_core::policy::RateLimits,
        _: &gateway_admin::model::MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::users::UserRecord> {
        panic!("unexpected user creation in this fixture")
    }
    async fn update_user(
        &self,
        _: gateway_admin::model::users::UpdateUser,
        _: &gateway_admin::model::MutationContext,
    ) -> AdminStoreResult<(
        gateway_admin::model::Revision,
        gateway_admin::model::users::UserRecord,
    )> {
        panic!("unexpected user mutation in this fixture")
    }
    async fn change_password(
        &self,
        _: &str,
        _: i64,
        _: &str,
        _: &gateway_admin::model::MutationContext,
    ) -> AdminStoreResult<()> {
        panic!("unexpected password mutation in this fixture")
    }

    async fn load_password_hash(&self, _: &str) -> AdminStoreResult<Option<String>> {
        Ok(self.password_hash.lock().expect("password hash").clone())
    }

    async fn create_password_hash_if_absent(
        &self,
        _: &str,
        password_hash: &str,
    ) -> AdminStoreResult<bool> {
        let mut stored = self.password_hash.lock().expect("password hash");
        if stored.is_some() {
            return Ok(false);
        }
        *stored = Some(password_hash.to_owned());
        Ok(true)
    }

    async fn load_admin_api_key(&self) -> AdminStoreResult<Option<AdminApiKey>> {
        Ok(self.api_key.lock().expect("API key").clone())
    }

    async fn load_session(&self, session_id: &str) -> AdminStoreResult<Option<AdminSession>> {
        Ok(self
            .sessions
            .lock()
            .expect("sessions")
            .get(session_id)
            .cloned())
    }

    async fn store_session(
        &self,
        session_id: &str,
        session: &AdminSession,
    ) -> AdminStoreResult<()> {
        self.sessions
            .lock()
            .expect("sessions")
            .insert(session_id.to_owned(), session.clone());
        Ok(())
    }

    async fn delete_session(&self, session_id: &str) -> AdminStoreResult<Option<AdminSession>> {
        Ok(self.sessions.lock().expect("sessions").remove(session_id))
    }

    async fn append_audit_event(&self, event: AdminAuditEvent) -> AdminStoreResult<()> {
        if self.fail_audit.load(Ordering::SeqCst) {
            return Err(unavailable("auth audit"));
        }
        self.audits.lock().expect("audits").push(event);
        Ok(())
    }
}

pub(super) struct MemorySettingsStore {
    pub(crate) key_mutations: Mutex<Vec<MutationContext>>,
    pub(crate) service_mutations: Mutex<Vec<MutationContext>>,
    pub(crate) service_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    pub(crate) key_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    pub(crate) key_failure: Mutex<Option<gateway_admin::ports::store::AdminStoreError>>,
    pricing: Mutex<gateway_admin::model::pricing::StoredPricing>,
    settings: Mutex<RuntimeSettings>,
    api_key: Arc<Mutex<Option<AdminApiKey>>>,
}

struct StaticPricingSource;
#[async_trait]
impl gateway_admin::ports::pricing::PricingSource for StaticPricingSource {
    async fn fetch(
        &self,
    ) -> Result<gateway_admin::model::pricing::PricingSyncPreview, gateway_admin::model::AdminError>
    {
        Ok(gateway_admin::model::pricing::PricingSyncPreview {
            prices: serde_json::from_value(serde_json::json!({"openai":{"gpt-5.4":{
                "multiplierBps":10000,"bands":{"standard":{"input":"2.5","output":"15","cacheRead":"0.25","cacheWrite":"0"}}
            }}})).expect("prices"), skipped: vec![], source_hash: "a".repeat(64),
        })
    }
}

impl MemorySettingsStore {
    fn new(api_key: Arc<Mutex<Option<AdminApiKey>>>) -> Self {
        Self {
            settings: Mutex::new(test_runtime_settings()),
            key_mutations: Mutex::default(),
            service_mutations: Mutex::default(),
            service_gate: Mutex::default(),
            key_gate: Mutex::default(),
            key_failure: Mutex::default(),
            pricing: Mutex::default(),
            api_key,
        }
    }

    async fn service_write(&self, context: &MutationContext) {
        self.service_mutations.lock().unwrap().push(context.clone());
        let gate = self.service_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
    }
    pub fn set_api_key(&self, value: &str) {
        *self.api_key.lock().expect("API key") = Some(AdminApiKey::new(value));
    }
}

#[async_trait]
impl SettingsStore for MemorySettingsStore {
    async fn load_pricing(&self) -> AdminStoreResult<gateway_admin::model::pricing::StoredPricing> {
        Ok(self.pricing.lock().expect("pricing").clone())
    }
    async fn sync_pricing(
        &self,
        command: gateway_admin::model::pricing::SyncPricing,
        context: &MutationContext,
    ) -> AdminStoreResult<Option<gateway_admin::model::Revision>> {
        self.service_write(context).await;
        let mut pricing = self.pricing.lock().expect("pricing");
        pricing.synced = command.preview.prices;
        pricing.source_hash = Some(command.preview.source_hash);
        pricing.synced_at = Some(Utc::now());
        let mut settings = self.settings.lock().expect("settings");
        settings.config_revision = next_revision(settings.config_revision);
        Ok(Some(settings.config_revision))
    }
    async fn update_pricing_sync_policy(
        &self,
        policy: gateway_admin::model::pricing::PricingSyncPolicy,
        context: &MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::Revision> {
        self.service_write(context).await;
        self.pricing.lock().unwrap().sync_policy = policy;
        let mut settings = self.settings.lock().unwrap();
        settings.config_revision = next_revision(settings.config_revision);
        Ok(settings.config_revision)
    }
    async fn update_pricing(
        &self,
        command: gateway_admin::model::pricing::UpdatePricing,
        context: &MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::Revision> {
        use gateway_admin::model::pricing::PricingChange;
        self.service_write(context).await;
        let mut pricing = self.pricing.lock().expect("pricing");
        let models = pricing.overrides.entry(command.provider).or_default();
        for model in command.models {
            match &command.change {
                PricingChange::Reset => {
                    models.remove(&model);
                }
                PricingChange::Replace(p) => {
                    models.insert(model, p.clone());
                }
                PricingChange::Multiplier(bps, scope) => {
                    let entry = models.entry(model).or_insert_with(|| {
                        gateway_core::metering::ModelPriceOverride {
                            multiplier_bps: 10_000,
                            multiplier_scope: Default::default(),
                            bands: Default::default(),
                        }
                    });
                    entry.multiplier_bps = *bps;
                    entry.multiplier_scope = scope.clone();
                }
            }
        }
        let mut settings = self.settings.lock().expect("settings");
        settings.config_revision = next_revision(settings.config_revision);
        Ok(settings.config_revision)
    }
    async fn load_runtime_settings(&self) -> AdminStoreResult<RuntimeSettings> {
        Ok(self.settings.lock().expect("settings").clone())
    }

    async fn admin_api_key_exists(&self) -> AdminStoreResult<bool> {
        Ok(self.api_key.lock().expect("API key").is_some())
    }

    async fn replace_runtime_settings(
        &self,
        command: ReplaceRuntimeSettings,
        context: &MutationContext,
    ) -> AdminStoreResult<RuntimeSettings> {
        self.service_write(context).await;
        let mut settings = self.settings.lock().expect("settings");
        let updated = RuntimeSettings {
            max_retry_after_seconds: command
                .max_retry_after_seconds
                .unwrap_or(settings.max_retry_after_seconds),
            reset_credit_lead_minutes: command
                .reset_credit_lead_minutes
                .unwrap_or(settings.reset_credit_lead_minutes),
            reset_credit_max_weekly_remaining_percent: command
                .reset_credit_max_weekly_remaining_percent
                .unwrap_or(settings.reset_credit_max_weekly_remaining_percent),
            config_revision: next_revision(settings.config_revision),
            model_mappings: command.model_mappings,
            refresh_margin_seconds: command.refresh_margin_seconds,
            refresh_concurrency: command.refresh_concurrency,
            max_concurrent_per_account: command.max_concurrent_per_account,
            request_interval_ms: command.request_interval_ms,
            rotation_strategy: command.rotation_strategy,
            min_codex_desktop_version: command.min_codex_desktop_version,
            min_codex_cli_version: command.min_codex_cli_version,
            usage_retention_days: command.usage_retention_days,
            ops_event_retention_days: command.ops_event_retention_days,
            subscription_auto_reset_enabled: command
                .subscription_auto_reset_enabled
                .unwrap_or(settings.subscription_auto_reset_enabled),
            audit_retention_days: command.audit_retention_days,
            updated_at: Utc::now(),
        };
        *settings = updated.clone();
        Ok(updated)
    }

    async fn replace_admin_api_key(
        &self,
        key: AdminApiKey,
        context: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation> {
        self.key_mutations.lock().unwrap().push(context.clone());
        let gate = self.key_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if let Some(error) = self.key_failure.lock().unwrap().take() {
            return Err(error);
        }
        *self.api_key.lock().expect("API key") = Some(key);
        let revision = self.settings.lock().expect("settings").config_revision;
        Ok(AdminApiKeyMutation {
            config_revision: next_revision(revision),
            exists: true,
        })
    }

    async fn delete_admin_api_key(
        &self,
        context: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation> {
        self.key_mutations.lock().unwrap().push(context.clone());
        *self.api_key.lock().expect("API key") = None;
        let revision = self.settings.lock().expect("settings").config_revision;
        Ok(AdminApiKeyMutation {
            config_revision: next_revision(revision),
            exists: false,
        })
    }
}

#[derive(Default)]
pub(super) struct MemoryClientKeyStore {
    batch_updates: Mutex<Vec<(MutationContext, BatchUpdateClientKeys)>>,
    owners: Mutex<BTreeMap<String, String>>,
    reveals: Mutex<Vec<(String, String)>>,
}

pub(super) const PRIMARY_GROUP_ID: &str = "grp_11111111111111111111111111111111";
pub(super) const SECONDARY_GROUP_ID: &str = "grp_22222222222222222222222222222222";

struct MemoryAccountGroupState {
    revision: Revision,
    groups: BTreeMap<gateway_core::routing::AccountGroupId, AccountGroupRecord>,
}

pub(super) struct MemoryAccountGroupStore {
    state: Mutex<MemoryAccountGroupState>,
}

impl MemoryAccountGroupStore {
    fn new() -> Self {
        let now = Utc::now();
        let primary_id = group_id(PRIMARY_GROUP_ID);
        let secondary_id = group_id(SECONDARY_GROUP_ID);
        let groups = BTreeMap::from([
            (
                primary_id.clone(),
                AccountGroupRecord {
                    policy: Default::default(),
                    model_multipliers: Default::default(),
                    budget: Default::default(),
                    id: primary_id,
                    name: "Alpha routing".to_owned(),
                    description: Some("Primary traffic".to_owned()),
                    color: group_color("#2563ebff"),
                    enabled: true,
                    member_count: 2,
                    user_count: 3,
                    provider_counts: BTreeMap::from([
                        ("openai".to_owned(), 1),
                        ("xai".to_owned(), 1),
                    ]),
                    client_key_count: 2,
                    account_summary: account_summary(1, 1, 2),
                    capacity: capacity(Some(0), 1),
                    usage: usage("1.25", "5.5"),
                    created_at: now,
                    updated_at: now,
                },
            ),
            (
                secondary_id.clone(),
                AccountGroupRecord {
                    policy: Default::default(),
                    model_multipliers: Default::default(),
                    budget: Default::default(),
                    id: secondary_id,
                    name: "Beta routing".to_owned(),
                    description: None,
                    color: group_color("#64748B80"),
                    enabled: false,
                    member_count: 0,
                    user_count: 0,
                    provider_counts: BTreeMap::new(),
                    client_key_count: 0,
                    account_summary: account_summary(0, 0, 0),
                    capacity: capacity(Some(0), 0),
                    usage: usage("0", "0"),
                    created_at: now,
                    updated_at: now,
                },
            ),
        ]);
        Self {
            state: Mutex::new(MemoryAccountGroupState {
                revision: Revision::new(7).expect("revision"),
                groups,
            }),
        }
    }
}

#[async_trait]
impl AccountGroupStore for MemoryAccountGroupStore {
    async fn account_group_catalog(
        &self,
        query: AccountGroupListQuery,
    ) -> AdminStoreResult<Vec<gateway_admin::model::account_groups::AccountGroupRef>> {
        Ok(self
            .list_account_groups(query)
            .await?
            .items
            .into_iter()
            .map(|g| gateway_admin::model::account_groups::AccountGroupRef {
                id: g.id,
                name: g.name,
                color: g.color,
                enabled: g.enabled,
            })
            .collect())
    }
    async fn list_account_groups(
        &self,
        query: AccountGroupListQuery,
    ) -> AdminStoreResult<AccountGroupPage> {
        let state = self.state.lock().expect("account groups");
        let search = query.search.as_ref().map(|value| value.to_lowercase());
        let mut matching = state
            .groups
            .values()
            .filter(|record| {
                query
                    .enabled
                    .is_none_or(|enabled| record.enabled == enabled)
            })
            .filter(|record| {
                search.as_ref().is_none_or(|search| {
                    record.name.to_lowercase().contains(search)
                        || record
                            .description
                            .as_ref()
                            .is_some_and(|description| description.to_lowercase().contains(search))
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        matching.sort_by(|left, right| left.name.cmp(&right.name));
        let total = matching.len() as u64;
        let page_size = usize::from(query.page_size.get());
        let offset = usize::try_from(query.page.saturating_sub(1))
            .unwrap_or(usize::MAX)
            .saturating_mul(page_size);
        let items = matching.into_iter().skip(offset).take(page_size).collect();
        Ok(AccountGroupPage {
            config_revision: state.revision,
            items,
            total,
            page: query.page,
            page_size: query.page_size.get(),
        })
    }

    async fn load_account_group_members(
        &self,
        group_ids: &[gateway_core::routing::AccountGroupId],
    ) -> AdminStoreResult<Vec<AccountGroupMemberFact>> {
        if !group_ids.iter().any(|id| id.as_str() == PRIMARY_GROUP_ID) {
            return Ok(Vec::new());
        }
        Ok(vec![
            AccountGroupMemberFact {
                group_id: group_id(PRIMARY_GROUP_ID),
                account_id: "acct_group_ready".to_owned(),
                status: AccountStatusFacts {
                    enabled: true,
                    credential_state: CredentialState::Ready,
                    access_token_expires_at: None,
                    quota: QuotaState::default(),
                    rate_limited_until: None,
                    last_error_reason: None,
                    last_error_message: None,
                },
                total_slots: 1,
            },
            AccountGroupMemberFact {
                group_id: group_id(PRIMARY_GROUP_ID),
                account_id: "acct_group_disabled".to_owned(),
                status: AccountStatusFacts {
                    enabled: false,
                    credential_state: CredentialState::Ready,
                    access_token_expires_at: None,
                    quota: QuotaState::default(),
                    rate_limited_until: None,
                    last_error_reason: None,
                    last_error_message: None,
                },
                total_slots: 1,
            },
        ])
    }

    async fn create_account_group(
        &self,
        command: NewAccountGroup,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation> {
        let mut state = self.state.lock().expect("account groups");
        let now = Utc::now();
        let record = AccountGroupRecord {
            policy: command.policy,
            model_multipliers: Default::default(),
            budget: command.budget,
            id: command.id.clone(),
            name: command.name,
            description: command.description,
            color: command.color,
            enabled: true,
            member_count: 0,
            user_count: 0,
            provider_counts: BTreeMap::new(),
            client_key_count: 0,
            account_summary: account_summary(0, 0, 0),
            capacity: capacity(Some(0), 0),
            usage: usage("0", "0"),
            created_at: now,
            updated_at: now,
        };
        state.groups.insert(command.id.clone(), record);
        mutation(&mut state, command.id, true)
    }

    async fn update_account_group(
        &self,
        command: UpdateAccountGroup,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation> {
        let mut state = self.state.lock().expect("account groups");
        let record = state
            .groups
            .get_mut(&command.id)
            .ok_or_else(|| not_found("account group"))?;
        if let Some(model_access) = command.policy.model_access {
            record.policy.model_access = model_access;
        }
        if let Some(fast_mode) = command.policy.fast_mode {
            record.policy.fast_mode = fast_mode;
        }
        if let Some(allowed) = command.policy.allow_image_generation {
            record.policy.allow_image_generation = allowed;
        }
        if let Some(allowed) = command.policy.allow_subagents {
            record.policy.allow_subagents = allowed;
        }
        record.budget = command.budget;
        record.name = command.name;
        record.description = command.description;
        record.color = command.color;
        record.updated_at = Utc::now();
        mutation(&mut state, command.id, true)
    }

    async fn set_account_group_enabled(
        &self,
        command: SetAccountGroupEnabled,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation> {
        let mut state = self.state.lock().expect("account groups");
        let record = state
            .groups
            .get_mut(&command.id)
            .ok_or_else(|| not_found("account group"))?;
        record.enabled = command.enabled;
        record.updated_at = Utc::now();
        mutation(&mut state, command.id, true)
    }

    async fn delete_account_group(
        &self,
        command: DeleteAccountGroup,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountGroupMutation> {
        let mut state = self.state.lock().expect("account groups");
        if state.groups.remove(&command.id).is_none() {
            return Err(not_found("account group"));
        }
        mutation(&mut state, command.id, false)
    }
}

fn group_id(value: &str) -> gateway_core::routing::AccountGroupId {
    gateway_core::routing::AccountGroupId::new(value).expect("account group ID")
}

fn mutation(
    state: &mut MemoryAccountGroupState,
    id: gateway_core::routing::AccountGroupId,
    include_record: bool,
) -> AdminStoreResult<AccountGroupMutation> {
    state.revision = next_revision(state.revision);
    Ok(AccountGroupMutation {
        config_revision: state.revision,
        record: include_record.then(|| state.groups.get(&id).expect("group record").clone()),
        id,
    })
}

#[async_trait]
impl ClientKeyStore for MemoryClientKeyStore {
    async fn batch_update_client_keys(
        &self,
        command: BatchUpdateClientKeys,
        context: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        self.batch_updates
            .lock()
            .unwrap()
            .push((context.clone(), command));
        Ok(Revision::new(2).unwrap())
    }

    async fn list_client_keys(
        &self,
        _owner: &str,
        _: ClientKeyListQuery,
    ) -> AdminStoreResult<ClientKeyPage> {
        Ok(ClientKeyPage {
            config_revision: Revision::new(1).expect("revision"),
            items: Vec::new(),
            total: 0,
            next_cursor: None,
        })
    }

    async fn reveal_client_key(
        &self,
        owner: &str,
        id: &ClientApiKeyId,
    ) -> AdminStoreResult<Option<ClientKeySecret>> {
        self.reveals
            .lock()
            .unwrap()
            .push((owner.to_owned(), id.as_str().to_owned()));
        if self
            .owners
            .lock()
            .unwrap()
            .get(id.as_str())
            .is_some_and(|actual| actual != owner)
        {
            return Ok(None);
        }
        let now = Utc::now();
        Ok(Some(ClientKeySecret::new(
            ClientKeyRecord {
                active_concurrency: None,
                budget: Default::default(),
                id: id.clone(),
                name: "revealed".to_owned(),
                label: None,
                groups: Vec::new(),
                provider_kinds: vec![ProviderKind::new("openai").expect("provider kind")],
                prefix: "sk_aaaaaaaaa".to_owned(),
                enabled: true,
                limits: RateLimits::unlimited(),
                last_used_at: None,
                created_at: now,
                updated_at: now,
            },
            format!("sk_{}", "a".repeat(43)),
        )))
    }

    async fn create_client_key(
        &self,
        _: NewClientKey,
        _: &MutationContext,
    ) -> AdminStoreResult<(Revision, ClientKeyRecord)> {
        Err(unavailable("client key create"))
    }

    async fn update_client_key(
        &self,
        _: UpdateClientKey,
        _: &MutationContext,
    ) -> AdminStoreResult<(Revision, ClientKeyRecord)> {
        Err(unavailable("client key update"))
    }

    async fn set_client_key_enabled(
        &self,
        _: SetClientKeyEnabled,
        _: &MutationContext,
    ) -> AdminStoreResult<(Revision, ClientKeyRecord)> {
        Err(unavailable("client key enabled"))
    }

    async fn delete_client_key(
        &self,
        _: DeleteClientKey,
        _: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        Err(unavailable("client key delete"))
    }
}

struct UnusedStore {
    usage_records: Arc<Mutex<Vec<UsageListRecord>>>,
    usage_detail: Arc<Mutex<Option<UsageDetail>>>,
    diagnostics: Arc<Mutex<Vec<DiagnosticObservation>>>,
    ops_errors: Arc<Mutex<Vec<OpsError>>>,
    dashboard_observation: Arc<Mutex<Option<DashboardObservation>>>,
    dashboard_summary_range: Arc<Mutex<Option<TimeRange>>>,
    account: Arc<Mutex<Option<AccountPageItem>>>,
}

#[async_trait]
impl AccountStore for UnusedStore {
    async fn quota_documents(
        &self,
        _account: &gateway_core::account::ProviderAccountId,
        _provider: &gateway_core::routing::ProviderKind,
        _created_at: chrono::DateTime<chrono::Utc>,
        _range: gateway_admin::model::observability::TimeRange,
        _before: Option<&gateway_admin::model::quota_history::QuotaHistoryCursor>,
    ) -> AdminStoreResult<gateway_admin::model::quota_history::QuotaDocumentPage> {
        Ok(gateway_admin::model::quota_history::QuotaDocumentPage {
            documents: vec![],
            next_cursor: None,
        })
    }

    async fn list_accounts(
        &self,
        _: AccountListQuery,
        _: AccountRuntimeSnapshot,
    ) -> AdminStoreResult<AccountPage> {
        Err(unavailable("account list"))
    }

    async fn load_account(
        &self,
        id: &str,
        _: AccountRuntimeSnapshot,
    ) -> AdminStoreResult<Option<AccountPageItem>> {
        if let Some(account) = self.account.lock().expect("account").as_ref() {
            return Ok((account.account.id == id).then(|| account.clone()));
        }
        Err(unavailable("account"))
    }

    async fn codex_usage_accounts(
        &self,
        candidates: &[String],
    ) -> AdminStoreResult<Vec<CodexUsageAccountSummary>> {
        Ok(self
            .account
            .lock()
            .expect("account")
            .iter()
            .map(|item| &item.account)
            .filter(|account| {
                account.enabled
                    && account.provider_kind.as_str() == "openai"
                    && account.authentication_kind == "oauth"
                    && candidates.contains(&account.id)
            })
            .map(|account| CodexUsageAccountSummary {
                id: account.id.clone(),
                name: account.name.clone(),
                email: account.email.clone(),
            })
            .collect())
    }

    async fn load_account_usage(
        &self,
        _: TimeRange,
        _: &[String],
    ) -> AdminStoreResult<Vec<AccountUsage>> {
        if self.account.lock().expect("account").is_some() {
            return Ok(Vec::new());
        }
        Err(unavailable("account usage"))
    }

    async fn load_account_usage_by_windows(
        &self,
        _: &[AccountUsageWindowQuery],
    ) -> AdminStoreResult<Vec<AccountUsageWindowResult>> {
        Err(unavailable("account quota window usage"))
    }

    async fn list_credentials(
        &self,
        _: &ProviderKind,
        _: CredentialListQuery,
    ) -> AdminStoreResult<CredentialPage> {
        Err(unavailable("credential list"))
    }

    async fn credential_details(
        &self,
        _: &ProviderKind,
        _: &ProviderAccountId,
    ) -> AdminStoreResult<Option<CredentialDetails>> {
        Err(unavailable("credential"))
    }

    async fn credential_export_scopes(
        &self,
        _: &[ProviderAccountId],
    ) -> AdminStoreResult<
        std::collections::BTreeMap<
            String,
            gateway_admin::model::provider_credentials::CredentialExportScope,
        >,
    > {
        Err(unavailable("credential export"))
    }

    async fn load_credentials_for_export(
        &self,
        _: &ProviderKind,
        _: &[(ProviderAccountId, String)],
    ) -> AdminStoreResult<Vec<ProviderExportCredentialInput>> {
        Err(unavailable("credential export"))
    }

    async fn commit_credential_import(
        &self,
        _: CredentialImportCommit,
        _: &MutationContext,
    ) -> AdminStoreResult<CredentialImportResult> {
        Err(unavailable("credential import"))
    }

    async fn commit_authorization(
        &self,
        _: AuthorizationCommit,
        _: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        Err(unavailable("authorization"))
    }

    async fn commit_credential_rotation(
        &self,
        _: CredentialRotationCommit,
        _: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        Err(unavailable("credential rotation"))
    }

    async fn commit_credential_refresh(
        &self,
        _: CredentialRotationCommit,
        _: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        Err(unavailable("credential refresh"))
    }

    async fn update_account(
        &self,
        _: UpdateAccount,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult> {
        Err(unavailable("account enabled"))
    }

    async fn recover_account(
        &self,
        _: &ProviderAccountId,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult> {
        Err(unavailable("account recovery"))
    }

    async fn batch_update_accounts(
        &self,
        _: BatchUpdateAccounts,
        _: &MutationContext,
    ) -> AdminStoreResult<AccountsUpdateResult> {
        Err(unavailable("account batch update"))
    }

    async fn delete_accounts(
        &self,
        _: DeleteAccounts,
        _: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        Err(unavailable("account delete"))
    }

    async fn record_credential_export(
        &self,
        _: &[ProviderAccountId],
        _: &MutationContext,
    ) -> AdminStoreResult<()> {
        Err(unavailable("credential export audit"))
    }
}

#[async_trait]
impl AccountRuntimeStore for UnusedStore {
    async fn active_rate_limits(&self) -> AdminStoreResult<AccountRuntimeSnapshot> {
        Ok(AccountRuntimeSnapshot {
            model_cooldowns: Default::default(),
            rate_limited_until: BTreeMap::new(),
            in_flight: Some(BTreeMap::new()),
        })
    }

    async fn account_runtime(&self, _: &[String]) -> AdminStoreResult<AccountRuntimeSnapshot> {
        Ok(AccountRuntimeSnapshot {
            model_cooldowns: Default::default(),
            rate_limited_until: BTreeMap::new(),
            in_flight: Some(BTreeMap::new()),
        })
    }
}

#[async_trait]
impl ObservabilityStore for UnusedStore {
    async fn dashboard_summary(
        &self,
        range: TimeRange,
        _: DateTime<Utc>,
    ) -> AdminStoreResult<DashboardObservation> {
        *self
            .dashboard_summary_range
            .lock()
            .expect("dashboard summary range") = Some(range);
        self.dashboard_observation
            .lock()
            .expect("dashboard observation")
            .clone()
            .ok_or_else(|| unavailable("dashboard"))
    }

    async fn dashboard_trend(&self, _: TimeRange) -> AdminStoreResult<Vec<RequestMetricPoint>> {
        Err(unavailable("dashboard trend"))
    }

    async fn dashboard_period_totals(
        &self,
        _range: TimeRange,
    ) -> AdminStoreResult<gateway_admin::model::observability::DashboardTotals> {
        Ok(Default::default())
    }

    async fn usage_insight_data(
        &self,
        _: TimeRange,
        _: UsageFilter,
        _: gateway_admin::model::observability::UsageInsightSelection,
    ) -> AdminStoreResult<gateway_admin::model::observability::UsageInsightData> {
        Err(unavailable("usage insights"))
    }

    fn usage_calculated_billing_facts(
        &self,
        _: TimeRange,
        _: UsageFilter,
    ) -> gateway_admin::ports::store::UsageCalculatedBillingStream<'_> {
        Box::pin(futures::stream::once(async {
            Err(unavailable("usage billing facts"))
        }))
    }

    async fn list_usage_records(&self, query: UsageQuery) -> AdminStoreResult<UsagePage> {
        let items = self.usage_records.lock().expect("usage records").clone();
        Ok(UsagePage {
            current_page: query.current_page,
            page_size: query.page_size.get(),
            total: items.len() as u64,
            items,
        })
    }

    async fn usage_record_detail(
        &self,
        _: &str,
        _owner: Option<&str>,
    ) -> AdminStoreResult<UsageDetail> {
        self.usage_detail
            .lock()
            .expect("usage detail")
            .clone()
            .ok_or_else(|| unavailable("usage detail"))
    }

    async fn usage_card_summary(
        &self,
        _: TimeRange,
        _: UsageFilter,
    ) -> AdminStoreResult<gateway_admin::model::observability::UsageSummary> {
        Err(unavailable("usage cards"))
    }

    async fn usage_summary(
        &self,
        range: TimeRange,
        _: UsageFilter,
        _selection: gateway_admin::model::observability::UsageInsightSelection,
    ) -> AdminStoreResult<UsageOverview> {
        if self.dashboard_observation.lock().unwrap().is_none() {
            return Err(unavailable("usage summary"));
        }
        Ok(UsageOverview {
            range,
            total_cost_usd: "0".parse().unwrap(),
            requests: Default::default(),
            attempts: Default::default(),
            providers: Vec::new(),
        })
    }

    async fn usage_diagnostics(
        &self,
        _: TimeRange,
        _: UsageFilter,
        _: DiagnosticDimension,
    ) -> AdminStoreResult<Vec<DiagnosticObservation>> {
        Ok(self.diagnostics.lock().expect("diagnostics").clone())
    }

    async fn list_ops_errors(&self, query: OpsErrorQuery) -> AdminStoreResult<OpsErrorPage> {
        let items = self.ops_errors.lock().expect("ops errors").clone();
        Ok(OpsErrorPage {
            current_page: query.current_page,
            page_size: query.page_size.get(),
            total: items.len() as u64,
            items,
        })
    }
}

struct UnusedProvider {
    kind: ProviderKind,
    error: Arc<Mutex<Option<ProviderAdminError>>>,
    stored_quota: Arc<Mutex<Option<ProviderQuota>>>,
}

impl UnusedProvider {
    fn new(
        kind: &str,
        error: Arc<Mutex<Option<ProviderAdminError>>>,
        stored_quota: Arc<Mutex<Option<ProviderQuota>>>,
    ) -> Self {
        Self {
            kind: ProviderKind::new(kind).expect("provider kind"),
            error,
            stored_quota,
        }
    }
}

#[async_trait]
impl ProviderAdmin for UnusedProvider {
    fn provider_kind(&self) -> &ProviderKind {
        &self.kind
    }

    async fn account_unavailable(&self, _: &ProviderAccountId) {}

    fn connection_test_operation(
        &self,
        _: &gateway_core::routing::UpstreamModelId,
        _: &str,
    ) -> Result<gateway_core::operation::Operation, ProviderAdminError> {
        Err(unsupported_provider())
    }

    fn dashboard_wire_profile(
        &self,
    ) -> Option<gateway_admin::model::observability::DashboardWireProfile> {
        None
    }

    async fn refresh_client_release(
        &self,
    ) -> Result<gateway_admin::model::observability::DashboardWireProfile, ProviderAdminError> {
        use gateway_admin::model::observability::{
            DashboardDesktopRelease, DashboardWireProfile, DashboardWireTarget,
            DesktopReleaseStatus,
        };

        if let Some(error) = self.error.lock().expect("provider error").clone() {
            return Err(error);
        }
        Ok(DashboardWireProfile {
            provider: self.kind.as_str().to_owned(),
            product: self.kind.as_str().to_owned(),
            version: "2.40.0".to_owned(),
            build: None,
            target: DashboardWireTarget {
                os_type: "macOS".to_owned(),
                os_version: String::new(),
                arch: "arm64".to_owned(),
                terminal: String::new(),
            },
            user_agent: format!("{}/2.40.0", self.kind),
            attributes: Vec::new(),
            verified_at: None,
            release: Some(DashboardDesktopRelease {
                status: DesktopReleaseStatus::Current,
                checked_at: Some(Utc::now()),
                latest_version: Some("2.40.0".to_owned()),
                latest_build: Some("123".to_owned()),
                download_url: None,
                published_at: None,
                minimum_system_version: None,
                hardware_requirements: None,
                download_size: None,
                signature_present: None,
                error: None,
            }),
        })
    }

    fn calculated_billing(
        &self,
        _: &gateway_admin::model::observability::ProviderBillingInput,
    ) -> Result<
        Option<gateway_admin::model::observability::CalculatedBillingBreakdown>,
        ProviderAdminError,
    > {
        Ok(None)
    }

    async fn prepare_import(
        &self,
        _: PrepareCredentialImport,
    ) -> Result<PreparedCredentialImport, ProviderAdminError> {
        Err(self
            .error
            .lock()
            .expect("provider error")
            .clone()
            .unwrap_or_else(unsupported_provider))
    }

    async fn start_authorization(
        &self,
        pending: PendingAuthorizationMutation,
    ) -> Result<AuthorizationStarted, ProviderAdminError> {
        if self.kind.as_str() == "antigravity" {
            assert_eq!(pending.provider_kind(), &self.kind);
            return Ok(AuthorizationStarted {
                flow_id: URL_SAFE_NO_PAD.encode([7_u8; 32]),
                authorization_url: "https://oauth.example.test/authorize".to_owned(),
                expires_at: Utc::now() + Duration::minutes(5),
            });
        }
        Err(unsupported_provider())
    }

    async fn complete_authorization(
        &self,
        command: CompleteAuthorization,
    ) -> Result<PreparedAuthorizationCommit, ProviderAdminError> {
        if self.kind.as_str() == "antigravity" {
            assert_eq!(command.flow_id, URL_SAFE_NO_PAD.encode([7_u8; 32]));
            return Err(ProviderAdminError::new(ProviderAdminErrorKind::Invalid)
                .with_public_message("Antigravity fixture rejected the callback"));
        }
        Err(unsupported_provider())
    }

    async fn prepare_rotation(
        &self,
        _: PrepareCredentialRotation,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        Err(unsupported_provider())
    }

    async fn prepare_refresh(
        &self,
        _: PrepareCredentialRefresh,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        Err(self
            .error
            .lock()
            .expect("provider error")
            .clone()
            .unwrap_or_else(unsupported_provider))
    }

    async fn quota(
        &self,
        request: gateway_admin::model::provider_credentials::ProviderQuotaRequest,
    ) -> Result<ProviderQuota, ProviderAdminError> {
        if let Some(quota) = self.stored_quota.lock().expect("stored quota").clone() {
            assert!(!request.refresh);
            assert!(request.rolling_usage.is_none());
            return Ok(quota);
        }
        Err(self
            .error
            .lock()
            .expect("provider error")
            .clone()
            .unwrap_or_else(unsupported_provider))
    }

    async fn models(
        &self,
        _: &ProviderAccountId,
        _: bool,
    ) -> Result<ProviderModels, ProviderAdminError> {
        Err(unsupported_provider())
    }

    async fn export_credentials(
        &self,
        _: Vec<ProviderExportCredentialInput>,
    ) -> Result<ProviderExport, ProviderAdminError> {
        Err(unsupported_provider())
    }
}

struct NoopSnapshot;

impl SnapshotControl for NoopSnapshot {
    fn publish_committed(&self, _: ConfigRevision) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

struct NoopProbe;

impl AccountProbe for NoopProbe {
    fn probe(
        &self,
        _: AccountProbeRequest,
    ) -> BoxFuture<'_, Result<AccountProbeResult, AccountProbeError>> {
        Box::pin(async { panic!("unused account probe") })
    }
}

struct UnusedSystem;

#[async_trait]
impl SystemOperations for UnusedSystem {
    async fn version(&self) -> Result<SystemVersion, SystemOperationError> {
        Err(unavailable_system())
    }

    async fn update_detail(&self, _: bool) -> Result<SystemUpdateDetail, SystemOperationError> {
        Err(unavailable_system())
    }

    fn update_events(&self) -> SystemUpdateEventStream {
        Box::pin(futures::stream::empty())
    }

    async fn perform_update(
        &self,
        _: Option<String>,
    ) -> Result<SystemOperationAccepted, SystemOperationError> {
        Err(unavailable_system())
    }

    async fn update_status(&self) -> Result<SystemUpdateStatus, SystemOperationError> {
        Err(unavailable_system())
    }

    async fn rollback(&self) -> Result<SystemOperationAccepted, SystemOperationError> {
        Err(unavailable_system())
    }

    async fn restart(&self) -> Result<SystemOperationAccepted, SystemOperationError> {
        Err(unavailable_system())
    }
}

fn test_runtime_settings() -> RuntimeSettings {
    let mappings: ModelMappings = BTreeMap::from([
        (
            PublicModelId::new("coding-default").expect("public model"),
            UpstreamModelId::new("gpt-5.4").expect("upstream model"),
        ),
        (
            PublicModelId::new("grok-latest").expect("public model"),
            UpstreamModelId::new("grok-4.5").expect("upstream model"),
        ),
    ]);
    RuntimeSettings {
        config_revision: Revision::new(7).expect("revision"),
        model_mappings: mappings,
        refresh_margin_seconds: 3_600,
        refresh_concurrency: 2,
        max_concurrent_per_account: 3,
        request_interval_ms: 50,
        rotation_strategy: RotationStrategy::Smart,
        min_codex_desktop_version: None,
        min_codex_cli_version: None,
        usage_retention_days: 31,
        ops_event_retention_days: 30,
        max_retry_after_seconds: 240,
        reset_credit_lead_minutes: 10,
        reset_credit_max_weekly_remaining_percent: None,
        subscription_auto_reset_enabled: true,
        audit_retention_days: 90,
        updated_at: Utc::now(),
    }
}

fn next_revision(revision: Revision) -> Revision {
    Revision::new(revision.get().saturating_add(1)).expect("next revision")
}

fn account_summary(available: u64, limited: u64, total: u64) -> AccountGroupAccountSummary {
    AccountGroupAccountSummary {
        available,
        limited,
        total,
    }
}

fn group_color(value: &str) -> AccountGroupColor {
    AccountGroupColor::parse(value).expect("group color")
}

fn capacity(used_slots: Option<u64>, total_slots: u64) -> AccountGroupCapacity {
    AccountGroupCapacity {
        used_slots,
        total_slots,
    }
}

fn usage(today_usd: &str, retained_total_usd: &str) -> AccountGroupUsage {
    AccountGroupUsage {
        today_usd: today_usd.parse::<DecimalAmount>().expect("today cost"),
        retained_total_usd: retained_total_usd
            .parse::<DecimalAmount>()
            .expect("retained total cost"),
    }
}

fn unavailable(resource: &'static str) -> AdminStoreError {
    AdminStoreError::new(
        AdminStoreErrorKind::Unavailable,
        resource,
        "unused test port",
    )
}

fn not_found(resource: &'static str) -> AdminStoreError {
    AdminStoreError::new(AdminStoreErrorKind::NotFound, resource, "not found")
}

fn unsupported_provider() -> ProviderAdminError {
    ProviderAdminError::new(ProviderAdminErrorKind::Unsupported)
}

fn unavailable_system() -> SystemOperationError {
    SystemOperationError::new(SystemOperationErrorKind::Internal, "unused test operation")
}

#[async_trait]
impl gateway_admin::ports::reset_credit_automation::ResetCreditAutomationStore for UnusedStore {
    async fn reset_credit_automation(
        &self,
        _: &str,
    ) -> AdminStoreResult<
        Option<gateway_admin::model::reset_credit_automation::ResetCreditAutomation>,
    > {
        Ok(None)
    }
    async fn due_reset_credit_automations(
        &self,
        _: chrono::DateTime<chrono::Utc>,
        _: u32,
    ) -> AdminStoreResult<Vec<String>> {
        Ok(Vec::new())
    }
    async fn save_reset_credit_automation(
        &self,
        _: &gateway_admin::model::reset_credit_automation::ResetCreditAutomation,
        _: Option<&gateway_admin::model::MutationContext>,
    ) -> AdminStoreResult<u64> {
        Err(unavailable("reset-credit automation"))
    }
}
