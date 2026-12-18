mod reset_credit_automation;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use futures::{StreamExt as _, future::BoxFuture};
use gateway_core::{
    account::{
        AccountStatusFacts, CredentialState, OpaqueProviderData, ProviderAccountId, QuotaEvidence,
        QuotaState, resolve_account_status,
    },
    engine::probe::{
        AccountProbe, AccountProbeError, AccountProbeErrorSource, AccountProbeRequest,
        AccountProbeResult,
    },
    error::{ClientVisibleUpstreamError, GatewayError, GatewayErrorKind},
    operation::{GenerateRequest, Operation, ProtocolPayload},
    routing::ProviderKind,
    upstream::UpstreamSendState,
};

use gateway_admin::{
    AdminServices,
    model::{
        AdminError, MutationContext, Revision,
        accounts::{
            AccountConnectionTestEvent, AccountListQuery, AccountListView, AccountPage,
            AccountPageItem, AccountRecord, AccountRuntimeSnapshot, AccountSummary,
            AccountUpdateResult, AccountUsage, AccountUsageWindowQuery, AccountUsageWindowResult,
            AccountsUpdateResult, BatchUpdateAccounts, DeleteAccounts, UpdateAccount,
        },
        observability::TimeRange,
        provider_credentials::{
            AuthorizationCommit, AuthorizationCommitGuard, AuthorizationCredentialCommit,
            AuthorizationMutationTarget, AuthorizationStarted, CompleteAuthorization,
            ConsumeProviderResetCredit, CredentialCommitGuard, CredentialDetails,
            CredentialImportCommit, CredentialImportReceipt, CredentialImportResult,
            CredentialListQuery, CredentialMutationResult, CredentialPage,
            CredentialRotationCommit, PendingAuthorizationMutation, PrepareCredentialImport,
            PrepareCredentialRefresh, PrepareCredentialRotation, PreparedAuthorizationCommit,
            PreparedAuthorizationCredential, PreparedCredentialCreate, PreparedCredentialImport,
            PreparedCredentialRotation, PreparedCredentialRotationFacts, ProviderDocument,
            ProviderExport, ProviderExportCredentialInput, ProviderModels, ProviderQuota,
            ProviderQuotaRequest, ProviderQuotaWindow, ProviderResetCreditResult,
            QuotaLocalUsageAttribution,
        },
        settings::{
            AdminApiKey, AdminApiKeyMutation, ReplaceRuntimeSettings, RotationStrategy,
            RuntimeSettings,
        },
    },
    ports::{
        provider::{
            ProviderAdmin, ProviderAdminError, ProviderAdminErrorKind, ProviderAdminRegistry,
        },
        store::{
            AccountStore, AdminStoreError, AdminStoreErrorKind, AdminStoreResult, SettingsStore,
        },
    },
};
use serde_json::{Map, json};

use std::collections::BTreeMap;
pub(super) type EventLog = Arc<Mutex<Vec<&'static str>>>;

pub(super) struct FakeProviderAdmin {
    reset_credits: Mutex<Vec<gateway_admin::model::provider_credentials::ProviderResetCredit>>,
    reset_credit_query_failure: Mutex<Option<ProviderAdminErrorKind>>,
    reset_credit_query_gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    reset_credit_query_started: tokio::sync::Notify,
    reset_credit_failure: Mutex<Option<ProviderAdminErrorKind>>,
    reset_credit_result: Mutex<String>,
    kind: ProviderKind,
    events: EventLog,
    failure: Mutex<Option<ProviderAdminError>>,
    quota_failure: Mutex<Option<ProviderAdminErrorKind>>,
    pending: Arc<Mutex<Option<PendingAuthorizationMutation>>>,
    retry_authorization_after_abort: Mutex<bool>,
    export_inputs: Mutex<Vec<ProviderExportCredentialInput>>,
    import_account_ids: Mutex<Vec<String>>,
    quota_requests: Mutex<Vec<ProviderQuotaRequest>>,
    quota: Mutex<ProviderQuota>,
    quota_refresh_account: Mutex<Option<(Arc<FakeAccountStore>, AccountRecord)>>,
    current_credential_revision: Mutex<Revision>,
    reset_credit_commands: Mutex<Vec<ConsumeProviderResetCredit>>,
}

impl FakeProviderAdmin {
    pub(super) fn new(kind: &str, events: EventLog) -> Arc<Self> {
        Arc::new(Self {
            reset_credits: Mutex::default(),
            reset_credit_query_failure: Mutex::default(),
            reset_credit_query_gate: Mutex::default(),
            reset_credit_query_started: tokio::sync::Notify::new(),
            reset_credit_failure: Mutex::default(),
            reset_credit_result: Mutex::new("reset".into()),
            kind: ProviderKind::new(kind).expect("provider kind"),
            events,
            failure: Mutex::new(None),
            quota_failure: Mutex::new(None),
            pending: Arc::new(Mutex::new(None)),
            retry_authorization_after_abort: Mutex::new(false),
            export_inputs: Mutex::new(Vec::new()),
            import_account_ids: Mutex::new(vec!["acct_prepared".to_owned()]),
            quota_requests: Mutex::new(Vec::new()),
            quota: Mutex::new(empty_quota()),
            quota_refresh_account: Mutex::new(None),
            current_credential_revision: Mutex::new(revision(1)),
            reset_credit_commands: Mutex::new(Vec::new()),
        })
    }

    pub(super) fn fail_next(&self, kind: ProviderAdminErrorKind) {
        *self.failure.lock().expect("provider failure") = Some(ProviderAdminError::new(kind));
    }

    fn fail_next_with_message(&self, kind: ProviderAdminErrorKind, message: &str) {
        *self.failure.lock().expect("provider failure") =
            Some(ProviderAdminError::new(kind).with_message(message));
    }

    pub(super) fn fail_next_with_public_message(
        &self,
        kind: ProviderAdminErrorKind,
        message: &'static str,
    ) {
        *self.failure.lock().expect("provider failure") = Some(
            ProviderAdminError::new(kind)
                .with_message("upstream body containing a secret token")
                .with_public_message(message),
        );
    }

    pub(super) fn fail_next_quota(&self, kind: ProviderAdminErrorKind) {
        *self.quota_failure.lock().expect("provider quota failure") = Some(kind);
    }

    pub(super) fn set_import_account_ids(&self, account_ids: &[&str]) {
        *self
            .import_account_ids
            .lock()
            .expect("provider import account IDs") = account_ids
            .iter()
            .map(|account_id| (*account_id).to_owned())
            .collect();
    }

    pub(super) fn quota_requests(&self) -> Vec<ProviderQuotaRequest> {
        self.quota_requests
            .lock()
            .expect("provider quota requests")
            .clone()
    }

    fn reset_credit_commands(&self) -> Vec<ConsumeProviderResetCredit> {
        self.reset_credit_commands
            .lock()
            .expect("provider reset-credit commands")
            .clone()
    }

    pub(super) fn set_quota(&self, quota: ProviderQuota) {
        *self.quota.lock().expect("provider quota") = quota;
    }

    pub(super) fn pending(&self) -> Option<PendingAuthorizationMutation> {
        self.pending.lock().expect("pending authorization").clone()
    }

    pub(super) fn retry_authorization_after_abort(&self) {
        *self
            .retry_authorization_after_abort
            .lock()
            .expect("authorization retry") = true;
    }

    pub(super) fn set_current_credential_revision(&self, revision: Revision) {
        *self
            .current_credential_revision
            .lock()
            .expect("current credential revision") = revision;
    }

    fn export_inputs(&self) -> Vec<ProviderExportCredentialInput> {
        self.export_inputs.lock().expect("export inputs").clone()
    }

    fn record(&self, event: &'static str) {
        self.events.lock().expect("provider events").push(event);
    }

    fn require_available(&self) -> Result<(), ProviderAdminError> {
        match self.failure.lock().expect("provider failure").take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn prepared_rotation(&self, account: &AccountRecord) -> PreparedCredentialRotation {
        PreparedCredentialRotation::new(
            PreparedCredentialRotationFacts {
                account_id: ProviderAccountId::new(account.id.clone()).expect("account ID"),
                provider_kind: account.provider_kind.clone(),
                expected_credential_revision: *self
                    .current_credential_revision
                    .lock()
                    .expect("current credential revision"),
                replacement_identity: None,
                name: account.name.clone(),
                email: account.email.clone(),
                plan_type: account.plan_type.clone(),
                preserve_profile: false,
                preserve_credential_state: false,
                preserve_access_token_expiry: false,
                provider_material: document(),
                has_refresh_token: account.has_refresh_token,
                access_token_expires_at: account
                    .access_token_expires_at
                    .map(|expires_at| expires_at + TimeDelta::hours(1)),
                next_refresh_at: account.next_refresh_at,
            },
            Box::new(RecordingGuard::new(self.events.clone())),
        )
    }
}

#[async_trait]
impl ProviderAdmin for FakeProviderAdmin {
    fn needs_rolling_quota_usage(&self) -> bool {
        self.kind.as_str() == "xai"
    }

    fn quota_forecast_observation(
        &self,
        document: &ProviderDocument,
        _: &ProviderQuotaWindow,
    ) -> Option<gateway_admin::model::quota_forecast_sampling::QuotaForecastObservation> {
        let fields = document.expose_to_provider().expose_to_provider();
        Some(
            gateway_admin::model::quota_forecast_sampling::QuotaForecastObservation {
                used_percent: fields.get("percent")?.as_f64()?,
                reset_at: serde_json::from_value(fields.get("resetAt")?.clone()).ok()?,
                plan_type: fields
                    .get("plan")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            },
        )
    }
    fn provider_kind(&self) -> &ProviderKind {
        &self.kind
    }

    fn plan_type_display(&self, plan_type: &str) -> String {
        format!("{} display: {plan_type}", self.kind)
    }

    async fn account_unavailable(&self, _: &ProviderAccountId) {
        self.record("provider.account_unavailable");
    }

    async fn account_facts_changed(&self, _: &[ProviderAccountId]) {
        self.record("provider.account_facts_changed");
    }

    fn connection_test_operation(
        &self,
        model: &gateway_core::routing::UpstreamModelId,
        input: &str,
    ) -> Result<gateway_core::operation::Operation, ProviderAdminError> {
        let payload = ProtocolPayload::json_object(
            "openai",
            Map::from_iter([
                ("model".to_owned(), json!(model.as_str())),
                ("input".to_owned(), json!(input)),
                ("stream".to_owned(), json!(true)),
                ("store".to_owned(), json!(false)),
            ]),
        )
        .map_err(|_| ProviderAdminError::new(ProviderAdminErrorKind::Invalid))?;
        Ok(Operation::Generate(GenerateRequest::from_protocol_payload(
            payload,
        )))
    }

    fn dashboard_wire_profile(
        &self,
    ) -> Option<gateway_admin::model::observability::DashboardWireProfile> {
        None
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
        _command: PrepareCredentialImport,
    ) -> Result<PreparedCredentialImport, ProviderAdminError> {
        self.record("provider.prepare_import");
        self.require_available()?;
        let account_ids = self
            .import_account_ids
            .lock()
            .expect("provider import account IDs")
            .clone();
        Ok(PreparedCredentialImport {
            provider_kind: self.kind.clone(),
            credentials: account_ids
                .into_iter()
                .map(|account_id| {
                    prepared_create_with_id(self.kind.clone(), &account_id, "prepared-import")
                })
                .collect(),
        })
    }

    async fn start_authorization(
        &self,
        pending: PendingAuthorizationMutation,
    ) -> Result<AuthorizationStarted, ProviderAdminError> {
        self.record("provider.start_authorization");
        self.require_available()?;
        *self.pending.lock().expect("pending authorization") = Some(pending);
        Ok(AuthorizationStarted {
            flow_id: "flow-test".to_owned(),
            authorization_url: "https://example.invalid/oauth".to_owned(),
            expires_at: Utc::now() + TimeDelta::minutes(10),
        })
    }

    async fn complete_authorization(
        &self,
        command: CompleteAuthorization,
    ) -> Result<PreparedAuthorizationCommit, ProviderAdminError> {
        self.record("provider.complete_authorization");
        self.require_available()?;
        let pending = self
            .pending
            .lock()
            .expect("pending authorization")
            .take()
            .ok_or_else(unsupported)?;
        if !pending.owner_binding().matches_context(&command.context) {
            return Err(ProviderAdminError::new(ProviderAdminErrorKind::NotFound));
        }
        let retry_pending = (*self
            .retry_authorization_after_abort
            .lock()
            .expect("authorization retry"))
        .then(|| pending.clone());
        let credential = match pending.target() {
            AuthorizationMutationTarget::Create { name } => {
                PreparedAuthorizationCredential::Create(prepared_create(self.kind.clone(), name))
            }
            AuthorizationMutationTarget::Reauthorize { account_id } => {
                let mut account = account_record(self.kind.as_str());
                account.id = account_id.as_str().to_owned();
                PreparedAuthorizationCredential::Reauthorize(self.prepared_rotation(&account))
            }
        };
        let prepared = PreparedAuthorizationCommit::new(pending, credential);
        Ok(match retry_pending {
            Some(pending) => {
                prepared.with_authorization_guard(Box::new(RetryableAuthorizationGuard::new(
                    self.events.clone(),
                    Arc::clone(&self.pending),
                    pending,
                )))
            }
            None => prepared,
        })
    }

    async fn prepare_rotation(
        &self,
        command: PrepareCredentialRotation,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        self.record("provider.prepare_rotation");
        self.require_available()?;
        Ok(self.prepared_rotation(&command.account))
    }

    async fn prepare_file_reauthorization(
        &self,
        command: PrepareCredentialRotation,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        self.record("provider.prepare_file_reauthorization");
        self.require_available()?;
        Ok(self.prepared_rotation(&command.account))
    }

    async fn prepare_refresh(
        &self,
        command: PrepareCredentialRefresh,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        self.record("provider.prepare_refresh");
        self.require_available()?;
        Ok(self.prepared_rotation(&command.account))
    }

    async fn quota(
        &self,
        request: ProviderQuotaRequest,
    ) -> Result<ProviderQuota, ProviderAdminError> {
        if request.refresh {
            self.record("provider.quota");
            if let Some((store, account)) = self
                .quota_refresh_account
                .lock()
                .expect("quota refresh account")
                .take()
            {
                store.set_accounts(vec![account]);
            }
        }
        self.quota_requests
            .lock()
            .expect("provider quota requests")
            .push(request);
        if let Some(kind) = self
            .quota_failure
            .lock()
            .expect("provider quota failure")
            .take()
        {
            return Err(ProviderAdminError::new(kind));
        }
        Ok(self.quota.lock().expect("provider quota").clone())
    }

    fn supports_reset_credit_automation(&self, authentication_kind: &str) -> bool {
        authentication_kind == "oauth"
    }
    async fn reset_credits(
        &self,
        _: &ProviderAccountId,
    ) -> Result<gateway_admin::model::provider_credentials::ProviderResetCredits, ProviderAdminError>
    {
        self.record("provider.reset_credits");
        if let Some(kind) = self.reset_credit_query_failure.lock().unwrap().take() {
            return Err(ProviderAdminError::new(kind));
        }
        self.require_available()?;
        self.reset_credit_query_started.notify_one();
        let gate = self.reset_credit_query_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }

        let credits = self.reset_credits.lock().unwrap().clone();
        Ok(
            gateway_admin::model::provider_credentials::ProviderResetCredits {
                available_count: credits.len() as u64,
                credits,
            },
        )
    }

    async fn consume_reset_credit(
        &self,
        command: ConsumeProviderResetCredit,
    ) -> Result<ProviderResetCreditResult, ProviderAdminError> {
        self.record("provider.consume_reset_credit");
        self.reset_credit_commands
            .lock()
            .expect("provider reset-credit commands")
            .push(command);
        self.require_available()?;
        if let Some(kind) = self.reset_credit_failure.lock().unwrap().take() {
            return Err(ProviderAdminError::new(kind));
        }
        Ok(ProviderResetCreditResult {
            code: self.reset_credit_result.lock().unwrap().clone(),
            credit: None,
        })
    }

    async fn models(
        &self,
        _: &ProviderAccountId,
        _: bool,
    ) -> Result<ProviderModels, ProviderAdminError> {
        Ok(ProviderModels {
            models: Vec::new(),
            observed_at: None,
        })
    }

    fn supports_credential_export(&self, authentication_kind: &str) -> bool {
        authentication_kind == "oauth"
    }

    async fn export_credentials(
        &self,
        credentials: Vec<ProviderExportCredentialInput>,
    ) -> Result<ProviderExport, ProviderAdminError> {
        self.record("provider.export");
        self.require_available()?;
        *self.export_inputs.lock().expect("export inputs") = credentials.clone();
        Ok(ProviderExport {
            provider_kind: self.kind.clone(),
            account_ids: credentials
                .into_iter()
                .map(|credential| {
                    ProviderAccountId::new(credential.account.id).expect("stored account ID")
                })
                .collect(),
            document: document(),
        })
    }
}

pub(super) struct FakeAccountStore {
    reset_events: Mutex<Vec<(String, String)>>,
    automations: Mutex<
        BTreeMap<String, gateway_admin::model::reset_credit_automation::ResetCreditAutomation>,
    >,
    estimate_observations: Mutex<Vec<String>>,
    rolling_queries: Mutex<Vec<Vec<String>>>,
    window_calls: Mutex<usize>,
    subscription_observations: Mutex<Vec<String>>,
    quota_notify: tokio::sync::Notify,
    fail_estimate_for: Mutex<Option<String>>,
    fail_subscription_for: Mutex<Option<String>>,
    events: EventLog,
    accounts: Mutex<Vec<AccountRecord>>,
    account_after_probe: Mutex<Option<AccountRecord>>,
    fail_commit: Mutex<bool>,
    audit_requests: Mutex<Vec<String>>,
    import_settings: Mutex<Vec<Option<gateway_admin::model::accounts::AccountImportSettings>>>,
    quota_window_usage: Mutex<Vec<AccountUsageWindowResult>>,
    quota_window_queries: Mutex<Vec<AccountUsageWindowQuery>>,
    forecast_history: Mutex<gateway_admin::model::quota_forecast_sampling::QuotaForecastHistory>,
    forecast_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

impl FakeAccountStore {
    pub(super) fn new(kind: &str, events: EventLog) -> Arc<Self> {
        Self::with_account(account_record(kind), events)
    }

    fn with_account(account: AccountRecord, events: EventLog) -> Arc<Self> {
        Arc::new(Self {
            events,
            automations: Mutex::default(),
            reset_events: Mutex::default(),
            accounts: Mutex::new(vec![account]),
            estimate_observations: Mutex::new(Vec::new()),
            rolling_queries: Mutex::default(),
            window_calls: Mutex::default(),
            subscription_observations: Mutex::new(Vec::new()),
            quota_notify: tokio::sync::Notify::new(),
            fail_estimate_for: Mutex::new(None),
            fail_subscription_for: Mutex::new(None),
            account_after_probe: Mutex::new(None),
            fail_commit: Mutex::new(false),
            audit_requests: Mutex::new(Vec::new()),
            import_settings: Mutex::new(Vec::new()),
            quota_window_usage: Mutex::new(Vec::new()),
            quota_window_queries: Mutex::new(Vec::new()),
            forecast_history: Mutex::new(Default::default()),
            forecast_gate: Mutex::new(None),
        })
    }

    pub(super) fn fail_next_commit(&self) {
        *self.fail_commit.lock().expect("store failure") = true;
    }

    pub(super) fn import_settings(
        &self,
    ) -> Vec<Option<gateway_admin::model::accounts::AccountImportSettings>> {
        self.import_settings
            .lock()
            .expect("import settings")
            .clone()
    }

    pub(super) fn audit_requests(&self) -> Vec<String> {
        self.audit_requests.lock().expect("audit requests").clone()
    }

    pub(super) fn set_quota_window_usage(&self, usage: Vec<AccountUsageWindowResult>) {
        *self.quota_window_usage.lock().expect("quota window usage") = usage;
    }

    fn quota_window_queries(&self) -> Vec<AccountUsageWindowQuery> {
        self.quota_window_queries
            .lock()
            .expect("quota window queries")
            .clone()
    }

    pub(super) fn set_accounts(&self, accounts: Vec<AccountRecord>) {
        *self.accounts.lock().expect("accounts") = accounts;
    }

    fn set_account_after_probe(&self, account: AccountRecord) {
        *self
            .account_after_probe
            .lock()
            .expect("account after probe") = Some(account);
    }

    fn record(&self, event: &'static str) {
        self.events.lock().expect("store events").push(event);
    }

    fn require_commit(&self) -> AdminStoreResult<()> {
        let mut failure = self.fail_commit.lock().expect("store failure");
        if std::mem::take(&mut *failure) {
            Err(store_unavailable())
        } else {
            Ok(())
        }
    }

    fn record_context(&self, context: &MutationContext) {
        self.audit_requests
            .lock()
            .expect("audit requests")
            .push(context.request_id.clone());
    }

    fn page_item(account: AccountRecord) -> AccountPageItem {
        let facts = AccountStatusFacts {
            enabled: account.enabled,
            credential_state: account.credential_state,
            access_token_expires_at: account.access_token_expires_at.map(Into::into),
            quota: account.quota,
            rate_limited_until: None,
            last_error_reason: account.last_error_reason,
            last_error_message: account.last_error_message.clone(),
        };
        AccountPageItem {
            model_cooldowns: Default::default(),
            account,
            projection: resolve_account_status(&facts, std::time::SystemTime::now()),
        }
    }
}

#[async_trait]
impl AccountStore for FakeAccountStore {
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

    async fn reset_account_subscriptions(
        &self,
        account_id: &str,
        event_id: &str,
    ) -> AdminStoreResult<()> {
        self.reset_events
            .lock()
            .unwrap()
            .push((account_id.into(), event_id.into()));
        Ok(())
    }

    async fn load_quota_forecast_history(
        &self,
        window: &AccountUsageWindowQuery,
    ) -> AdminStoreResult<gateway_admin::model::quota_forecast_sampling::QuotaForecastHistory> {
        let account_id = window.account_id.as_str();
        self.estimate_observations
            .lock()
            .unwrap()
            .push(account_id.to_owned());
        self.quota_notify.notify_one();
        let gate = self.forecast_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if self.fail_estimate_for.lock().unwrap().as_deref() == Some(account_id) {
            return Err(store_unavailable());
        }
        Ok(self.forecast_history.lock().unwrap().clone())
    }

    async fn observe_subscription_quota(
        &self,
        account_id: &str,
        _: &ProviderQuota,
    ) -> AdminStoreResult<()> {
        self.subscription_observations
            .lock()
            .unwrap()
            .push(account_id.to_owned());
        self.quota_notify.notify_one();
        if self.fail_subscription_for.lock().unwrap().as_deref() == Some(account_id) {
            return Err(store_unavailable());
        }
        Ok(())
    }

    async fn list_accounts(
        &self,
        _: AccountListQuery,
        _: AccountRuntimeSnapshot,
    ) -> AdminStoreResult<AccountPage> {
        self.record("store.list_accounts");
        let accounts = self.accounts.lock().expect("accounts").clone();
        let total = accounts.len() as u64;
        Ok(AccountPage {
            config_revision: revision(1),
            items: accounts.into_iter().map(Self::page_item).collect(),
            total,
            summary: AccountSummary {
                total,
                normal: 1,
                quota_exhausted: 0,
                rate_limited: 0,
                disabled: 0,
                error: 0,
            },
        })
    }

    async fn load_account(
        &self,
        account_id: &str,
        _: AccountRuntimeSnapshot,
    ) -> AdminStoreResult<Option<AccountPageItem>> {
        self.record("store.load_account");
        // probe 后的账号状态覆盖只对同一 id 生效；其余按账号列表查询。
        let account = self
            .account_after_probe
            .lock()
            .expect("account after probe")
            .clone()
            .filter(|account| account.id == account_id)
            .or_else(|| {
                self.accounts
                    .lock()
                    .expect("accounts")
                    .iter()
                    .find(|account| account.id == account_id)
                    .cloned()
            });
        Ok(account.map(Self::page_item))
    }

    async fn load_account_usage(
        &self,
        _: TimeRange,
        ids: &[String],
    ) -> AdminStoreResult<Vec<AccountUsage>> {
        self.rolling_queries.lock().unwrap().push(ids.to_owned());
        Ok(Vec::new())
    }

    async fn load_account_usage_by_windows(
        &self,
        windows: &[AccountUsageWindowQuery],
    ) -> AdminStoreResult<Vec<AccountUsageWindowResult>> {
        *self.window_calls.lock().unwrap() += 1;
        *self
            .quota_window_queries
            .lock()
            .expect("quota window queries") = windows.to_vec();
        Ok(self
            .quota_window_usage
            .lock()
            .expect("quota window usage")
            .clone())
    }

    async fn list_credentials(
        &self,
        provider_kind: &ProviderKind,
        _: CredentialListQuery,
    ) -> AdminStoreResult<CredentialPage> {
        self.record("store.list_credentials");
        let accounts = self.accounts.lock().expect("accounts").clone();
        Ok(CredentialPage {
            config_revision: revision(1),
            items: accounts
                .into_iter()
                .filter(|account| &account.provider_kind == provider_kind)
                .collect(),
            next_cursor: None,
        })
    }

    async fn credential_details(
        &self,
        provider_kind: &ProviderKind,
        account_id: &ProviderAccountId,
    ) -> AdminStoreResult<Option<CredentialDetails>> {
        self.record("store.credential_details");
        let account = self
            .accounts
            .lock()
            .expect("accounts")
            .iter()
            .find(|account| {
                &account.provider_kind == provider_kind && account.id == account_id.as_str()
            })
            .cloned();
        Ok(account.map(|credential| CredentialDetails {
            config_revision: revision(1),
            credential,
        }))
    }

    async fn credential_export_scopes(
        &self,
        account_ids: &[ProviderAccountId],
    ) -> AdminStoreResult<
        std::collections::BTreeMap<
            String,
            gateway_admin::model::provider_credentials::CredentialExportScope,
        >,
    > {
        use gateway_admin::model::provider_credentials::CredentialExportScope;
        self.record("store.credential_export_scopes");
        Ok(self
            .accounts
            .lock()
            .expect("accounts")
            .iter()
            .filter(|a| account_ids.iter().any(|id| id.as_str() == a.id))
            .map(|account| {
                (
                    account.id.clone(),
                    CredentialExportScope {
                        provider_kind: account.provider_kind.clone(),
                        authentication_kind: account.authentication_kind.clone(),
                    },
                )
            })
            .collect())
    }

    async fn load_credentials_for_export(
        &self,
        provider_kind: &ProviderKind,
        ids: &[(ProviderAccountId, String)],
    ) -> AdminStoreResult<Vec<ProviderExportCredentialInput>> {
        self.record("store.load_credentials_for_export");
        let accounts = self.accounts.lock().expect("accounts");
        ids.iter()
            .map(|(id, auth)| {
                let account = accounts
                    .iter()
                    .find(|a| {
                        a.id == id.as_str()
                            && &a.provider_kind == provider_kind
                            && &a.authentication_kind == auth
                    })
                    .ok_or_else(|| {
                        AdminStoreError::new(
                            AdminStoreErrorKind::NotFound,
                            "test account",
                            "credential not found",
                        )
                    })?;
                Ok(ProviderExportCredentialInput {
                    account: account.clone(),
                    provider_material: document(),
                })
            })
            .collect()
    }

    async fn commit_credential_import(
        &self,
        command: CredentialImportCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialImportResult> {
        self.import_settings
            .lock()
            .expect("import settings")
            .push(command.settings);
        self.record("store.commit_import");
        self.record_context(context);
        self.require_commit()?;
        Ok(CredentialImportResult {
            config_revision: revision(2),
            credentials: command
                .prepared
                .credentials
                .into_iter()
                .map(|credential| CredentialImportReceipt {
                    account_id: credential.account_id,
                    credential_revision: Some(revision(1)),
                })
                .collect(),
        })
    }

    async fn commit_authorization(
        &self,
        command: AuthorizationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        self.import_settings
            .lock()
            .expect("import settings")
            .push(command.settings);
        self.record("store.commit_authorization");
        self.record_context(context);
        self.require_commit()?;
        let (account_id, credential_revision) = match command.credential {
            AuthorizationCredentialCommit::Create(credential) => (credential.account_id, None),
            AuthorizationCredentialCommit::Reauthorize(credential) => (
                credential.account_id,
                Some(revision(credential.expected_credential_revision.get() + 1)),
            ),
        };
        Ok(CredentialMutationResult {
            config_revision: revision(2),
            account_id,
            credential_revision,
        })
    }

    async fn commit_credential_rotation(
        &self,
        command: CredentialRotationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        self.record("store.commit_rotation");
        self.record_context(context);
        self.require_commit()?;
        Ok(rotation_result(command))
    }

    async fn commit_credential_refresh(
        &self,
        command: CredentialRotationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        self.record("store.commit_refresh");
        self.record_context(context);
        self.require_commit()?;
        Ok(rotation_result(command))
    }

    async fn update_account(
        &self,
        command: UpdateAccount,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult> {
        self.record("store.update_account");
        self.record_context(context);
        self.require_commit()?;
        Ok(AccountUpdateResult {
            config_revision: revision(2),
            account_id: ProviderAccountId::new(command.account_id).expect("account ID"),
        })
    }

    async fn recover_account(
        &self,
        account_id: &ProviderAccountId,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult> {
        self.record("store.recover_account");
        self.record_context(context);
        self.require_commit()?;
        let mut accounts = self.accounts.lock().expect("accounts");
        if let Some(account) = accounts
            .iter_mut()
            .find(|account| account.id == account_id.as_str())
        {
            account.enabled = true;
            account.credential_state = CredentialState::Ready;
            account.quota = QuotaState::allowed(std::time::SystemTime::now());
            account.last_error_reason = None;
            account.last_error_message = None;
        }
        Ok(AccountUpdateResult {
            config_revision: revision(2),
            account_id: account_id.clone(),
        })
    }

    async fn batch_update_accounts(
        &self,
        command: BatchUpdateAccounts,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountsUpdateResult> {
        self.record("store.batch_update_accounts");
        self.record_context(context);
        self.require_commit()?;
        if let Some(enabled) = command.enabled {
            for account in self.accounts.lock().expect("accounts").iter_mut() {
                if command.account_ids.contains(&account.id) {
                    account.enabled = enabled;
                }
            }
        }
        Ok(AccountsUpdateResult {
            config_revision: revision(2),
            account_ids: command
                .account_ids
                .into_iter()
                .map(|id| ProviderAccountId::new(id).expect("account ID"))
                .collect(),
        })
    }

    async fn delete_accounts(
        &self,
        _: DeleteAccounts,
        context: &MutationContext,
    ) -> AdminStoreResult<Revision> {
        self.record("store.delete");
        self.record_context(context);
        self.require_commit()?;
        Ok(revision(2))
    }

    async fn record_credential_export(
        &self,
        _: &[ProviderAccountId],
        context: &MutationContext,
    ) -> AdminStoreResult<()> {
        self.record("store.audit_export");
        self.record_context(context);
        Ok(())
    }
}

#[derive(Default)]
struct StaticSettingsStore {
    reset_credit_max_weekly_remaining_percent: Option<u32>,
}

#[async_trait]
impl SettingsStore for StaticSettingsStore {
    async fn load_pricing(&self) -> AdminStoreResult<gateway_admin::model::pricing::StoredPricing> {
        Ok(Default::default())
    }
    async fn sync_pricing(
        &self,
        _: gateway_admin::model::pricing::SyncPricing,
        _: &MutationContext,
    ) -> AdminStoreResult<Option<gateway_admin::model::Revision>> {
        panic!("unexpected pricing sync")
    }
    async fn update_pricing_sync_policy(
        &self,
        _: gateway_admin::model::pricing::PricingSyncPolicy,
        _: &MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::Revision> {
        panic!("unexpected pricing sync policy")
    }
    async fn update_pricing(
        &self,
        _: gateway_admin::model::pricing::UpdatePricing,
        _: &MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::Revision> {
        panic!("unexpected pricing update")
    }
    async fn load_runtime_settings(&self) -> AdminStoreResult<RuntimeSettings> {
        Ok(RuntimeSettings {
            config_revision: revision(1),
            model_mappings: Default::default(),
            refresh_margin_seconds: 300,
            refresh_concurrency: 2,
            max_concurrent_per_account: 1,
            request_interval_ms: 0,
            rotation_strategy: RotationStrategy::Smart,
            min_codex_desktop_version: None,
            min_codex_cli_version: None,
            usage_retention_days: 30,
            ops_event_retention_days: 30,
            max_retry_after_seconds: 240,
            reset_credit_lead_minutes: 10,
            reset_credit_max_weekly_remaining_percent: self
                .reset_credit_max_weekly_remaining_percent,
            subscription_auto_reset_enabled: true,
            audit_retention_days: 30,
            updated_at: Utc::now(),
        })
    }

    async fn admin_api_key_exists(&self) -> AdminStoreResult<bool> {
        Err(store_unavailable())
    }

    async fn replace_runtime_settings(
        &self,
        _: ReplaceRuntimeSettings,
        _: &MutationContext,
    ) -> AdminStoreResult<RuntimeSettings> {
        Err(store_unavailable())
    }

    async fn replace_admin_api_key(
        &self,
        _: AdminApiKey,
        _: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation> {
        Err(store_unavailable())
    }

    async fn delete_admin_api_key(
        &self,
        _: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation> {
        Err(store_unavailable())
    }
}

struct RecordingGuard {
    events: EventLog,
    finished: bool,
}

impl RecordingGuard {
    fn new(events: EventLog) -> Self {
        Self {
            events,
            finished: false,
        }
    }
}

impl CredentialCommitGuard for RecordingGuard {
    fn finish(mut self: Box<Self>) {
        self.events
            .lock()
            .expect("guard events")
            .push("guard.finish");
        self.finished = true;
    }
}

impl Drop for RecordingGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.events.lock().expect("guard events").push("guard.drop");
        }
    }
}

struct RetryableAuthorizationGuard {
    events: EventLog,
    pending: Arc<Mutex<Option<PendingAuthorizationMutation>>>,
    authorization: PendingAuthorizationMutation,
}

impl RetryableAuthorizationGuard {
    fn new(
        events: EventLog,
        pending: Arc<Mutex<Option<PendingAuthorizationMutation>>>,
        authorization: PendingAuthorizationMutation,
    ) -> Self {
        Self {
            events,
            pending,
            authorization,
        }
    }
}

#[async_trait]
impl AuthorizationCommitGuard for RetryableAuthorizationGuard {
    async fn commit(self: Box<Self>) -> Result<(), AdminError> {
        self.events
            .lock()
            .expect("authorization guard events")
            .push("authorization_guard.commit");
        Ok(())
    }

    async fn abort(self: Box<Self>) -> Result<(), AdminError> {
        let Self {
            events,
            pending,
            authorization,
        } = *self;
        *pending.lock().expect("pending authorization") = Some(authorization);
        events
            .lock()
            .expect("authorization guard events")
            .push("authorization_guard.abort");
        Ok(())
    }
}

#[test]
fn provider_registry_should_resolve_custom_kind_without_central_match() {
    let provider = FakeProviderAdmin::new("custom-provider", events());
    let registry = ProviderAdminRegistry::new([provider as Arc<dyn ProviderAdmin>])
        .expect("provider registry");
    let resolved = registry
        .require(&ProviderKind::new("custom-provider").expect("provider kind"))
        .expect("registered provider");
    assert_eq!(resolved.provider_kind().as_str(), "custom-provider");
}

#[test]
fn provider_registry_should_reject_duplicate_kind() {
    let first = FakeProviderAdmin::new("duplicate", events());
    let second = FakeProviderAdmin::new("duplicate", events());
    let result = ProviderAdminRegistry::new([
        first as Arc<dyn ProviderAdmin>,
        second as Arc<dyn ProviderAdmin>,
    ]);
    assert!(matches!(
        result,
        Err(error) if error.kind() == ProviderAdminErrorKind::Conflict
    ));
}

#[tokio::test]
async fn connection_test_should_probe_unavailable_account() {
    let provider = FakeProviderAdmin::new("xai", events());
    let mut account = account_record("xai");
    account.quota = QuotaState::exhausted(
        QuotaEvidence::UsageLimitReached,
        std::time::SystemTime::now(),
        None,
    );
    let store = FakeAccountStore::with_account(account, events());
    let services =
        accounts_service_with_probe(provider, store, Arc::new(FailingAccountProbe)).await;

    let events = services
        .accounts()
        .test_connection(
            ProviderAccountId::new("acct_test").expect("account ID"),
            gateway_core::routing::UpstreamModelId::new("grok-4.5").expect("model"),
        )
        .await
        .expect("connection test stream")
        .collect::<Vec<_>>()
        .await;

    assert!(matches!(
        events.last(),
        Some(AccountConnectionTestEvent::Failed {
            source: AccountProbeErrorSource::Upstream,
            gateway_error_code: GatewayErrorKind::RateLimited,
            send_state: Some(UpstreamSendState::NotSent),
            message,
            provider_error_code: Some(code),
            provider_error_type: Some(error_type),
            ..
        }) if message == "included usage exhausted"
            && code == "usage_exhausted"
            && error_type == "invalid_request_error"
    ));
}

#[tokio::test]
async fn connection_test_rate_limited_probe_returns_provider_failure() {
    let events = events();
    let provider = FakeProviderAdmin::new("xai", events.clone());
    let store = FakeAccountStore::new("xai", events);
    let probe = Arc::new(FreeModelQuotaProbe {
        store: Arc::clone(&store),
    });
    let services = accounts_service_with_probe(provider, store, probe).await;

    let events = services
        .accounts()
        .test_connection(
            ProviderAccountId::new("acct_test").expect("account ID"),
            gateway_core::routing::UpstreamModelId::new("grok-4.5").expect("model"),
        )
        .await
        .expect("connection test stream")
        .collect::<Vec<_>>()
        .await;

    assert!(matches!(
        events.last(),
        Some(AccountConnectionTestEvent::Failed {
            source: AccountProbeErrorSource::Provider,
            gateway_error_code: GatewayErrorKind::RateLimited,
            send_state: Some(UpstreamSendState::NotSent),
            message,
            ..
        })
        if message == "xAI free model quota is exhausted"
    ));
}

#[tokio::test]
async fn connection_test_should_preserve_disabled_account_status() {
    let provider = FakeProviderAdmin::new("xai", events());
    let mut account = account_record("xai");
    account.enabled = false;
    let store = FakeAccountStore::with_account(account, events());
    let services =
        accounts_service_with_probe(provider, store, Arc::new(FailingAccountProbe)).await;

    let events = services
        .accounts()
        .test_connection(
            ProviderAccountId::new("acct_test").expect("account ID"),
            gateway_core::routing::UpstreamModelId::new("grok-4.5").expect("model"),
        )
        .await
        .expect("connection test stream")
        .collect::<Vec<_>>()
        .await;

    assert!(matches!(
        events.last(),
        Some(AccountConnectionTestEvent::Failed { .. })
    ));
}

#[tokio::test]
async fn export_validates_every_public_scope_before_loading_any_credential() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events.clone());
    let first = store.accounts.lock().unwrap()[0].clone();
    let mut unsupported = first.clone();
    unsupported.id = "acct_unsupported".into();
    unsupported.authentication_kind = "unavailable".into();
    store.accounts.lock().unwrap().push(unsupported.clone());
    let service = accounts_service(provider.clone(), store).await;
    let first = ProviderAccountId::new(first.id).unwrap();
    for second in [
        ProviderAccountId::new(unsupported.id).unwrap(),
        ProviderAccountId::new("acct_missing").unwrap(),
        first.clone(),
    ] {
        assert!(
            service
                .accounts()
                .export(&context("public-export-check"), vec![first.clone(), second])
                .await
                .is_err()
        );
    }
    let events = events.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| **e == "store.credential_export_scopes")
            .count(),
        2
    );
    assert!(!events.contains(&"store.load_credentials_for_export"));
    assert!(provider.export_inputs().is_empty());
}

#[tokio::test]
async fn accounts_export_should_pass_store_loaded_timestamps_and_material_to_provider() {
    let provider = FakeProviderAdmin::new("openai", events());
    let store = FakeAccountStore::new("openai", events());
    let expected = store.accounts.lock().expect("accounts")[0].clone();
    accounts_service(provider.clone(), store)
        .await
        .accounts()
        .export(
            &context("export-complete-input"),
            vec![ProviderAccountId::new(expected.id.clone()).expect("account ID")],
        )
        .await
        .expect("export credentials");

    let inputs = provider.export_inputs();
    let input = inputs.first().expect("provider export input");
    assert_eq!(
        (
            input.account.created_at,
            input.account.updated_at,
            &input.provider_material,
        ),
        (expected.created_at, expected.updated_at, &document()),
    );
}

#[tokio::test]
async fn accounts_refresh_should_keep_guard_through_store_commit() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events.clone());
    let services = accounts_service(provider, store.clone()).await;

    let result = services
        .accounts()
        .refresh(
            &context("refresh-request"),
            ProviderAccountId::new("acct_test").expect("account ID"),
        )
        .await
        .expect("refresh credential");
    assert_eq!(result.config_revision, revision(2));
    assert_eq!(result.account.account.provider_kind.as_str(), "openai");
    assert_eq!(
        result.account.projection.status,
        gateway_admin::model::accounts::AccountStatus::Normal
    );

    assert_eq!(
        recorded(&events),
        [
            "store.load_account",
            "provider.prepare_refresh",
            "store.commit_refresh",
            "guard.finish",
            "provider.account_facts_changed",
            "store.load_account",
        ]
    );
    assert_eq!(store.audit_requests(), ["refresh-request"]);
}

#[tokio::test]
async fn accounts_quota_refresh_should_return_the_updated_account_status() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let mut account = account_record("openai");
    account.quota = QuotaState::exhausted(
        QuotaEvidence::UsageLimitReached,
        std::time::SystemTime::now(),
        None,
    );
    let store = FakeAccountStore::with_account(account.clone(), events.clone());
    account.quota = QuotaState::allowed(std::time::SystemTime::now());
    *provider
        .quota_refresh_account
        .lock()
        .expect("quota refresh account") = Some((store.clone(), account));

    let result = accounts_service(provider, store)
        .await
        .accounts()
        .quota(
            &ProviderAccountId::new("acct_test").expect("account ID"),
            true,
        )
        .await
        .expect("refresh quota");

    assert_eq!(
        result.account.quota.access(),
        gateway_core::account::QuotaAccessState::Allowed
    );
    assert_eq!(
        result.projection.status,
        gateway_admin::model::accounts::AccountStatus::Normal
    );
    assert_eq!(
        recorded(&events),
        ["store.load_account", "provider.quota", "store.load_account"]
    );
}

#[tokio::test]
async fn accounts_recover_should_commit_facts_then_return_normal_account() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let mut account = account_record("openai");
    account.credential_state = CredentialState::Invalid;
    account.quota = QuotaState::exhausted(
        QuotaEvidence::UsageLimitReached,
        std::time::SystemTime::now(),
        None,
    );
    account.last_error_reason = Some(gateway_core::account::AccountErrorReason::CredentialInvalid);
    account.last_error_message = Some("invalid credential".to_owned());
    let store = FakeAccountStore::with_account(account, events.clone());
    let services = accounts_service(provider, store.clone()).await;

    let result = services
        .accounts()
        .recover(
            &context("recover-request"),
            ProviderAccountId::new("acct_test").expect("account ID"),
        )
        .await
        .expect("recover account");

    assert_eq!(result.config_revision, revision(2));
    assert!(result.account.account.enabled);
    assert_eq!(
        result.account.account.credential_state,
        CredentialState::Ready
    );
    assert_eq!(
        result.account.account.quota.access(),
        gateway_core::account::QuotaAccessState::Allowed
    );
    assert_eq!(
        result.account.projection.status,
        gateway_admin::model::accounts::AccountStatus::Normal
    );
    assert_eq!(
        recorded(&events),
        [
            "store.load_account",
            "store.recover_account",
            "provider.account_facts_changed",
            "store.load_account",
        ]
    );
    assert_eq!(store.audit_requests(), ["recover-request"]);
}

#[tokio::test]
async fn accounts_recover_disabled_should_only_enable_scheduling_and_preserve_quota() {
    for has_error in [false, true] {
        let events = events();
        let provider = FakeProviderAdmin::new("openai", events.clone());
        let mut account = account_record("openai");
        account.enabled = false;
        if has_error {
            account.credential_state = CredentialState::Invalid;
            account.last_error_reason =
                Some(gateway_core::account::AccountErrorReason::CredentialInvalid);
            account.last_error_message = Some("invalid credential".to_owned());
            account.quota = QuotaState::exhausted(
                QuotaEvidence::UsageLimitReached,
                std::time::SystemTime::now(),
                None,
            );
        }
        let quota = ProviderQuota {
            observed_at: Some(Utc::now()),
            windows: vec![ProviderQuotaWindow {
                key: "primary".to_owned(),
                group: "shortTerm".to_owned(),
                label: "5小时限额".to_owned(),
                limit_id: None,
                limit_name: None,
                role: None,
                local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
                window_seconds: Some(5 * 60 * 60),
                estimated_quota: None,
                estimate_hint: None,
                used_percent: Some(92.0),
                reset_at: Some(Utc::now() + TimeDelta::hours(1)),
                limit_reached: false,
                local_usage: None,
                provider_data: None,
            }],
            ..empty_quota()
        };
        provider.set_quota(quota.clone());
        let store = FakeAccountStore::with_account(account.clone(), events.clone());
        let services = accounts_service(provider.clone(), store.clone()).await;

        let result = services
            .accounts()
            .recover(
                &context("enable-request"),
                ProviderAccountId::new("acct_test").expect("account ID"),
            )
            .await
            .expect("enable disabled account");

        account.enabled = true;
        assert_eq!(result.config_revision, revision(2));
        assert_eq!(result.account.account, account);
        let mut observed_quota = result.account.quota.clone();
        observed_quota.windows[0].estimate_hint = None;
        assert_eq!(observed_quota, quota);
        assert_eq!(
            result.account.projection.status,
            if has_error {
                gateway_admin::model::accounts::AccountStatus::Error
            } else {
                gateway_admin::model::accounts::AccountStatus::Normal
            }
        );
        assert_eq!(
            recorded(&events),
            [
                "store.load_account",
                "store.batch_update_accounts",
                "provider.account_facts_changed",
                "store.load_account",
            ]
        );
        assert_eq!(store.audit_requests(), ["enable-request"]);
        let requests = provider.quota_requests();
        assert_eq!(requests.len(), 1);
        assert!(!requests[0].refresh);
    }
}

#[tokio::test]
async fn accounts_recover_disabled_should_not_publish_when_enabling_fails() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let mut account = account_record("openai");
    account.enabled = false;
    let store = FakeAccountStore::with_account(account.clone(), events.clone());
    store.fail_next_commit();
    let services = accounts_service(provider, store.clone()).await;

    let result = services
        .accounts()
        .recover(
            &context("enable-failed"),
            ProviderAccountId::new("acct_test").expect("account ID"),
        )
        .await;

    assert!(result.is_err());
    assert_eq!(*store.accounts.lock().expect("accounts"), [account]);
    assert_eq!(
        recorded(&events),
        ["store.load_account", "store.batch_update_accounts"]
    );
}

#[tokio::test]
async fn accounts_update_should_commit_then_release_disabled_account_and_publish_facts() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events.clone());
    let services = accounts_service(provider, store.clone()).await;

    let result = services
        .accounts()
        .update(
            &context("update-request"),
            UpdateAccount {
                dispatch_hours: None,
                model_access: Default::default(),
                outbound_proxy: None,
                account_id: "acct_test".to_owned(),
                enabled: false,
                concurrency_limit: None,
                weight: gateway_core::account::AccountWeight::DEFAULT,
                group_ids: Vec::new(),
            },
        )
        .await
        .expect("update account");

    assert_eq!(result.config_revision, revision(2));
    assert_eq!(
        recorded(&events),
        [
            "store.load_account",
            "store.update_account",
            "provider.account_unavailable",
            "provider.account_facts_changed",
        ]
    );
    assert_eq!(store.audit_requests(), ["update-request"]);
}

#[tokio::test]
async fn accounts_update_should_not_notify_provider_when_store_commit_fails() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events.clone());
    store.fail_next_commit();
    let services = accounts_service(provider, store).await;

    services
        .accounts()
        .update(
            &context("update-failure"),
            UpdateAccount {
                dispatch_hours: None,
                model_access: Default::default(),
                outbound_proxy: None,
                account_id: "acct_test".to_owned(),
                enabled: false,
                concurrency_limit: None,
                weight: gateway_core::account::AccountWeight::DEFAULT,
                group_ids: Vec::new(),
            },
        )
        .await
        .expect_err("failed account update");

    assert_eq!(
        recorded(&events),
        ["store.load_account", "store.update_account"]
    );
}

#[tokio::test]
async fn accounts_batch_update_should_commit_once_and_notify_each_provider() {
    let events = events();
    let openai = FakeProviderAdmin::new("openai", events.clone());
    let xai = FakeProviderAdmin::new("xai", events.clone());
    let store = FakeAccountStore::new("openai", events.clone());
    let mut openai_account = account_record("openai");
    openai_account.id = "acct_openai".to_owned();
    let mut xai_account = account_record("xai");
    xai_account.id = "acct_xai".to_owned();
    store.set_accounts(vec![openai_account, xai_account]);
    let services = super::AdminHarness::new()
        .accounts(store.clone())
        .settings(Arc::new(StaticSettingsStore::default()))
        .provider(openai)
        .provider(xai)
        .probe(Arc::new(SuccessfulAccountProbe))
        .build()
        .await;

    let result = services
        .accounts()
        .batch_update(
            &context("batch-update-request"),
            BatchUpdateAccounts {
                dispatch_hours: None,
                quota_usage_limits: None,
                auto_use_quota_credits: None,
                model_access: Default::default(),
                outbound_proxy: None,
                account_ids: vec!["acct_openai".to_owned(), "acct_xai".to_owned()],
                enabled: Some(false),
                concurrency_limit: Some(None),
                weight: Some(gateway_core::account::AccountWeight::DEFAULT),
                group_ids: Some(Vec::new()),
            },
        )
        .await
        .expect("batch update accounts");

    assert_eq!(result.config_revision, revision(2));
    assert_eq!(result.account_ids.len(), 2);
    assert_eq!(store.audit_requests(), ["batch-update-request"]);
    assert_eq!(
        recorded(&events),
        [
            "store.load_account",
            "store.load_account",
            "store.batch_update_accounts",
            "provider.account_unavailable",
            "provider.account_facts_changed",
            "provider.account_unavailable",
            "provider.account_facts_changed",
        ]
    );
}

#[tokio::test]
async fn quota_policy_is_available_to_antigravity_oauth_accounts() {
    for (provider, authentication, allowed) in [
        ("antigravity", "oauth", true),
        ("antigravity", "api_key", false),
        ("xai", "oauth", false),
    ] {
        let events = events();
        let mut account = account_record(provider);
        account.authentication_kind = authentication.to_owned();
        let store = FakeAccountStore::with_account(account, events.clone());
        let services =
            accounts_service(FakeProviderAdmin::new(provider, events.clone()), store).await;
        let result = services
            .accounts()
            .batch_update(
                &context("quota-policy"),
                BatchUpdateAccounts {
                    dispatch_hours: None,
                    quota_usage_limits: Some(
                        gateway_core::account::AccountQuotaUsageLimits::new(75, 90).unwrap(),
                    ),
                    auto_use_quota_credits: Some(true),
                    model_access: Default::default(),
                    outbound_proxy: None,
                    account_ids: vec!["acct_test".to_owned()],
                    enabled: None,
                    concurrency_limit: None,
                    weight: None,
                    group_ids: None,
                },
            )
            .await;
        assert_eq!(result.is_ok(), allowed, "{provider} {authentication}");
        assert_eq!(
            recorded(&events).contains(&"store.batch_update_accounts"),
            allowed
        );
    }
}

#[tokio::test]
async fn accounts_list_should_return_complete_directory_semantics() {
    let provider = FakeProviderAdmin::new("openai", events());
    let mut stored = account_record("openai");
    stored.plan_type = Some("  self_serve_business_prolite  ".to_owned());
    let store = FakeAccountStore::with_account(stored, events());
    let services = accounts_service(provider, store).await;
    let page = services
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("complete account directory");

    assert_eq!(page.summary.total, 1);
    assert_eq!(page.summary.normal, 1);
    let account = page.items.first().expect("account item");
    assert_eq!(account.account.provider_kind.as_str(), "openai");
    assert_eq!(
        account.projection.status,
        gateway_admin::model::accounts::AccountStatus::Normal
    );
    assert_eq!(
        (
            account.account.plan_type.as_deref(),
            account.plan_type_display.as_deref(),
        ),
        (
            Some("  self_serve_business_prolite  "),
            Some("OpenaiDisplaySelfServeBusinessProlite"),
        )
    );

    let detail = services
        .accounts()
        .quota(
            &ProviderAccountId::new("acct_test").expect("account ID"),
            false,
        )
        .await
        .expect("account detail");
    assert_eq!(detail.plan_type_display, account.plan_type_display);
    assert_eq!(detail.account.plan_type, account.account.plan_type);
}

#[tokio::test]
async fn accounts_should_fill_missing_plan_from_quota_without_overriding_known_subtypes() {
    for (stored_plan, quota_plan, expected, expected_display) in [
        (None, Some("free"), Some("free"), Some("OpenaiDisplayFree")),
        (
            Some("  "),
            Some("free"),
            Some("free"),
            Some("OpenaiDisplayFree"),
        ),
        (
            Some("unknown"),
            Some("free"),
            Some("free"),
            Some("OpenaiDisplayFree"),
        ),
        (
            Some("self_serve_business_prolite"),
            Some("team"),
            Some("self_serve_business_prolite"),
            Some("OpenaiDisplaySelfServeBusinessProlite"),
        ),
        (None, None, None, None),
    ] {
        let provider = FakeProviderAdmin::new("openai", events());
        provider.set_quota(ProviderQuota {
            credits: None,
            plan_type: quota_plan.map(str::to_owned),
            ..empty_quota()
        });
        let mut stored = account_record("openai");
        stored.plan_type = stored_plan.map(str::to_owned);
        let store = FakeAccountStore::with_account(stored, events());
        let services = accounts_service(provider, store).await;
        let page = services
            .accounts()
            .list(AccountListQuery {
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: None,
            })
            .await
            .expect("account list");
        let account = page.items.first().expect("account item");
        assert_eq!(account.account.plan_type.as_deref(), expected);
        assert_eq!(account.plan_type_display.as_deref(), expected_display);
        for refresh in [false, true] {
            let detail = services
                .accounts()
                .quota(
                    &ProviderAccountId::new("acct_test").expect("account ID"),
                    refresh,
                )
                .await
                .expect("account quota detail");
            assert_eq!(detail.account.plan_type.as_deref(), expected);
            assert_eq!(detail.plan_type_display, account.plan_type_display);
        }
    }
}

#[tokio::test]
async fn accounts_list_should_degrade_quota_failure_to_empty_window_without_dropping_page() {
    let events = events();
    let openai = FakeProviderAdmin::new("openai", events.clone());
    openai.set_quota(ProviderQuota {
        credits: None,
        plan_type: None,
        observed_at: Some(Utc::now()),
        refresh_token_expires_at: None,
        windows: vec![ProviderQuotaWindow {
            key: "primary".to_owned(),
            group: "shortTerm".to_owned(),
            label: "5小时限额".to_owned(),
            limit_id: None,
            limit_name: None,
            role: None,
            estimated_quota: None,
            estimate_hint: None,
            local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
            window_seconds: Some(5 * 60 * 60),
            used_percent: Some(97.0),
            reset_at: Some(Utc::now() + TimeDelta::hours(1)),
            limit_reached: false,
            local_usage: None,
            provider_data: None,
        }],
        limit_reached: false,
        provider_data: None,
    });
    let failing = FakeProviderAdmin::new("xai", events.clone());
    failing.fail_next_quota(ProviderAdminErrorKind::Invalid);
    let store = FakeAccountStore::new("openai", events.clone());
    let mut xai_account = account_record("xai");
    xai_account.id = "acct_bad_xai".to_owned();
    store.set_accounts(vec![account_record("openai"), xai_account]);
    let services = super::AdminHarness::new()
        .accounts(store.clone())
        .settings(Arc::new(StaticSettingsStore::default()))
        .provider(openai)
        .provider(failing)
        .probe(Arc::new(SuccessfulAccountProbe))
        .build()
        .await;

    let page = services
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("one failing quota must not fail the directory page");

    assert_eq!(page.items.len(), 2);
    let by_id = page
        .items
        .iter()
        .map(|item| (item.account.id.as_str(), item))
        .collect::<std::collections::HashMap<_, _>>();
    let healthy = by_id.get("acct_test").expect("healthy account item");
    assert_eq!(healthy.quota.windows.len(), 1);
    assert_eq!(healthy.quota.windows[0].key, "primary");
    let degraded = by_id.get("acct_bad_xai").expect("degraded account item");
    assert!(degraded.quota.windows.is_empty());
    assert!(degraded.quota.observed_at.is_none());
    assert!(degraded.quota.provider_data.is_none());
    assert_eq!(page.summary.total, 2);
}

#[tokio::test]
async fn accounts_list_should_prefer_credential_error_over_quota_exhaustion() {
    let provider = FakeProviderAdmin::new("openai", events());
    let mut account = account_record("openai");
    account.quota = QuotaState::exhausted(
        QuotaEvidence::ProviderDenied,
        std::time::SystemTime::now(),
        None,
    );
    account.access_token_expires_at = Some(Utc::now() - TimeDelta::minutes(5));
    let store = FakeAccountStore::with_account(account, events());

    let page = accounts_service(provider, store)
        .await
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("usage-limited account directory");

    assert_eq!(
        page.items.first().expect("account item").projection.status,
        gateway_admin::model::accounts::AccountStatus::Error,
    );
}

#[tokio::test]
async fn accounts_list_should_map_unknown_credential_to_error_not_normal() {
    // Unknown 不可调度，Admin 不得显示为 normal。
    let provider = FakeProviderAdmin::new("openai", events());
    let mut account = account_record("openai");
    account.credential_state = CredentialState::Unknown;
    let store = FakeAccountStore::with_account(account, events());

    let page = accounts_service(provider, store)
        .await
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("unknown account directory");

    assert_eq!(
        page.items.first().expect("account item").projection.status,
        gateway_admin::model::accounts::AccountStatus::Error,
    );
}

#[tokio::test]
async fn accounts_list_should_not_derive_rate_limited_from_provider_quota_view() {
    let provider = FakeProviderAdmin::new("openai", events());
    provider.set_quota(ProviderQuota {
        credits: None,
        plan_type: None,
        observed_at: Some(Utc::now()),
        refresh_token_expires_at: None,
        windows: vec![ProviderQuotaWindow {
            key: "primary".to_owned(),
            group: "shortTerm".to_owned(),
            label: "5小时限额".to_owned(),
            limit_id: None,
            limit_name: None,
            role: None,
            estimated_quota: None,
            estimate_hint: None,
            local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
            window_seconds: Some(5 * 60 * 60),
            used_percent: Some(100.0),
            reset_at: Some(Utc::now() + TimeDelta::hours(1)),
            limit_reached: true,
            local_usage: None,
            provider_data: None,
        }],
        limit_reached: true,
        provider_data: None,
    });
    let store = FakeAccountStore::new("openai", events());

    let page = accounts_service(provider, store)
        .await
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("account directory with display quota cooldown");

    assert_eq!(
        page.items.first().expect("account item").projection.status,
        gateway_admin::model::accounts::AccountStatus::Normal,
    );
}

#[tokio::test]
async fn accounts_list_should_not_derive_exhaustion_from_provider_quota_view() {
    let provider = FakeProviderAdmin::new("openai", events());
    provider.set_quota(ProviderQuota {
        credits: None,
        plan_type: None,
        observed_at: Some(Utc::now()),
        refresh_token_expires_at: None,
        windows: vec![ProviderQuotaWindow {
            key: "primary".to_owned(),
            group: "shortTerm".to_owned(),
            label: "5小时限额".to_owned(),
            limit_id: None,
            limit_name: None,
            role: None,
            estimated_quota: None,
            estimate_hint: None,
            local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
            window_seconds: Some(5 * 60 * 60),
            used_percent: Some(100.0),
            reset_at: Some(Utc::now() + TimeDelta::hours(1)),
            limit_reached: true,
            local_usage: None,
            provider_data: None,
        }],
        limit_reached: true,
        provider_data: None,
    });
    let store = FakeAccountStore::new("openai", events());

    let page = accounts_service(provider, store)
        .await
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("account directory with display quota limit");

    assert_eq!(
        page.items.first().expect("account item").projection.status,
        gateway_admin::model::accounts::AccountStatus::Normal,
    );
}

#[tokio::test]
async fn api_key_list_and_detail_should_accumulate_local_usage_without_subscription_windows() {
    let provider = FakeProviderAdmin::new("openai", events());
    let mut account = account_record("openai");
    account.authentication_kind = "api_key".to_owned();
    account.created_at = Utc::now() - TimeDelta::days(60);
    let added_at = account.created_at;
    let store = FakeAccountStore::with_account(account, events());
    store.set_quota_window_usage(vec![AccountUsageWindowResult {
        account_id: "acct_test".to_owned(),
        key: "account-lifetime".to_owned(),
        usage: quota_local_usage("acct_test", 4_330_000),
    }]);
    let services = accounts_service(provider, store.clone()).await;
    let page = services
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).unwrap(),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .unwrap();
    assert!(page.items[0].quota.windows.is_empty());
    assert_eq!(
        page.items[0].usage.as_ref().unwrap().total_tokens,
        Some(4_330_000)
    );
    let queries = store.quota_window_queries();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].range.start, added_at);
    assert!(queries[0].range.end > added_at + TimeDelta::days(59));
    let detail = services
        .accounts()
        .quota(&ProviderAccountId::new("acct_test").unwrap(), false)
        .await
        .unwrap();
    assert_eq!(detail.usage, page.items[0].usage);
    assert!(detail.quota.windows.is_empty());
    assert_eq!(store.quota_window_queries()[0].range.start, added_at);
}

#[tokio::test]
async fn accounts_list_should_attach_local_usage_to_quota_windows() {
    let provider = FakeProviderAdmin::new("openai", events());
    let reset_at = Utc::now() + TimeDelta::hours(1);
    provider.set_quota(ProviderQuota {
        credits: None,
        plan_type: None,
        observed_at: Some(Utc::now()),
        refresh_token_expires_at: None,
        windows: vec![ProviderQuotaWindow {
            key: "primary".to_owned(),
            group: "shortTerm".to_owned(),
            label: "5小时限额".to_owned(),
            limit_id: None,
            limit_name: None,
            role: None,
            estimated_quota: None,
            estimate_hint: None,
            local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
            window_seconds: Some(5 * 60 * 60),
            used_percent: Some(97.0),
            reset_at: Some(reset_at),
            limit_reached: false,
            local_usage: None,
            provider_data: None,
        }],
        limit_reached: false,
        provider_data: None,
    });
    let store = FakeAccountStore::new("openai", events());
    store.set_quota_window_usage(vec![AccountUsageWindowResult {
        account_id: "acct_test".to_owned(),
        key: "primary".to_owned(),
        usage: quota_local_usage("acct_test", 4_330_000),
    }]);

    let page = accounts_service(provider, store.clone())
        .await
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("quota window usage");

    let item = &page.items[0];
    let usage = item.quota.windows[0]
        .local_usage
        .as_ref()
        .expect("quota window local usage");
    assert_eq!(usage.total_tokens, Some(4_330_000));
    // 短期额度条保留自己的本地用量，但不作为周/月统计面板的回退。
    assert!(item.usage.is_none());

    let queries = store.quota_window_queries();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].account_id, "acct_test");
    assert_eq!(queries[0].key, "primary");
    assert_eq!(queries[0].range.start, reset_at - TimeDelta::hours(5));
    assert_eq!(queries[0].range.end, reset_at);
}

#[tokio::test]
async fn accounts_list_and_quota_refresh_should_select_the_same_weekly_or_monthly_usage() {
    let provider = FakeProviderAdmin::new("openai", events());
    let store = FakeAccountStore::new("openai", events());
    let services = accounts_service(provider.clone(), store.clone()).await;
    let account_id = ProviderAccountId::new("acct_test").expect("account id");
    let reset_at = Utc::now() + TimeDelta::days(1);
    let short = ProviderQuotaWindow {
        key: "short".to_owned(),
        group: "shortTerm".to_owned(),
        label: "5小时限额".to_owned(),
        limit_id: None,
        limit_name: None,
        role: None,
        estimated_quota: None,
        estimate_hint: None,
        local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
        window_seconds: Some(18_000),
        used_percent: Some(50.0),
        reset_at: Some(reset_at),
        limit_reached: false,
        local_usage: None,
        provider_data: None,
    };
    let week = ProviderQuotaWindow {
        key: "week".to_owned(),
        label: "周额度".to_owned(),
        window_seconds: Some(7 * 86_400),
        ..short.clone()
    };
    let month = ProviderQuotaWindow {
        key: "month".to_owned(),
        group: "monthly".to_owned(),
        label: "月额度".to_owned(),
        window_seconds: Some(30 * 86_400),
        ..short.clone()
    };
    for (windows, selected_key, tokens, duration) in [
        (vec![short.clone(), month.clone(), week], "week", 700, 7),
        (vec![short, month], "month", 3000, 30),
    ] {
        provider.set_quota(ProviderQuota {
            windows,
            ..empty_quota()
        });
        store.set_quota_window_usage(
            [("short", 50), ("week", 700), ("month", 3000)]
                .into_iter()
                .map(|(key, total)| AccountUsageWindowResult {
                    account_id: account_id.to_string(),
                    key: key.to_owned(),
                    usage: quota_local_usage(account_id.as_str(), total),
                })
                .collect(),
        );
        let page = services
            .accounts()
            .list(AccountListQuery {
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: None,
            })
            .await
            .expect("list accounts");
        let refreshed = services
            .accounts()
            .quota(&account_id, true)
            .await
            .expect("refresh quota");
        let expected = quota_local_usage(account_id.as_str(), tokens);
        for item in [&page.items[0], &refreshed] {
            let usage = item.usage.as_ref().expect("selected window usage");
            assert_eq!(usage.total_tokens, expected.total_tokens);
            assert_eq!(
                item.quota
                    .usage_window()
                    .map(|(window, _)| window.key.as_str()),
                Some(selected_key)
            );
        }
        let queries = store.quota_window_queries();
        let selected = queries
            .iter()
            .find(|query| query.key == selected_key)
            .expect("selected query");
        assert_eq!(selected.range.start, reset_at - TimeDelta::days(duration));
        assert_eq!(selected.range.end, reset_at);
    }
}

#[tokio::test]
async fn accounts_list_should_not_attach_account_usage_to_model_specific_quota_windows() {
    let provider = FakeProviderAdmin::new("openai", events());
    let reset_at = Utc::now() + TimeDelta::days(7);
    provider.set_quota(ProviderQuota {
        credits: None,
        plan_type: None,
        observed_at: Some(Utc::now()),
        refresh_token_expires_at: None,
        windows: vec![
            ProviderQuotaWindow {
                key: "core-primary".to_owned(),
                group: "weekly".to_owned(),
                label: "周额度".to_owned(),
                limit_id: Some("codex".to_owned()),
                limit_name: None,
                role: None,
                estimated_quota: None,
                estimate_hint: None,
                local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
                window_seconds: Some(7 * 24 * 60 * 60),
                used_percent: Some(1.0),
                reset_at: Some(reset_at),
                limit_reached: false,
                local_usage: None,
                provider_data: None,
            },
            ProviderQuotaWindow {
                key: "codex-bengalfox-primary".to_owned(),
                group: "weekly".to_owned(),
                label: "周额度".to_owned(),
                limit_id: Some("codex_bengalfox".to_owned()),
                limit_name: Some("GPT-5.3-Codex-Spark".to_owned()),
                role: None,
                estimated_quota: None,
                estimate_hint: None,
                local_usage_attribution: QuotaLocalUsageAttribution::Unavailable,
                window_seconds: Some(7 * 24 * 60 * 60),
                used_percent: Some(0.0),
                reset_at: Some(reset_at),
                limit_reached: false,
                local_usage: None,
                provider_data: None,
            },
        ],
        limit_reached: false,
        provider_data: None,
    });
    let store = FakeAccountStore::new("openai", events());
    store.set_quota_window_usage(vec![
        AccountUsageWindowResult {
            account_id: "acct_test".to_owned(),
            key: "core-primary".to_owned(),
            usage: quota_local_usage("acct_test", 12_818_806),
        },
        AccountUsageWindowResult {
            account_id: "acct_test".to_owned(),
            key: "codex-bengalfox-primary".to_owned(),
            usage: quota_local_usage("acct_test", 127_926),
        },
    ]);

    let page = accounts_service(provider, store)
        .await
        .accounts()
        .list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).expect("page size"),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
        .await
        .expect("quota window usage");

    let local_tokens = page.items[0]
        .quota
        .windows
        .iter()
        .map(|window| {
            (
                window.key.as_str(),
                window
                    .local_usage
                    .as_ref()
                    .and_then(|usage| usage.total_tokens),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        local_tokens,
        [
            ("core-primary", Some(12_818_806)),
            ("codex-bengalfox-primary", None),
        ],
    );
    assert_eq!(
        page.items[0]
            .usage
            .as_ref()
            .and_then(|usage| usage.total_tokens),
        Some(12_818_806),
    );
}

#[tokio::test]
async fn accounts_refresh_provider_failure_should_not_call_store_commit() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    provider.fail_next(ProviderAdminErrorKind::Unavailable);
    let store = FakeAccountStore::new("openai", events.clone());
    let services = accounts_service(provider, store).await;

    services
        .accounts()
        .refresh(
            &context("refresh-provider-error"),
            ProviderAccountId::new("acct_test").expect("account ID"),
        )
        .await
        .expect_err("Provider preparation must fail");

    assert_eq!(
        recorded(&events),
        ["store.load_account", "provider.prepare_refresh"]
    );
}

#[tokio::test]
async fn reset_credit_oauth_refresh_should_reuse_the_exact_consume_command() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    provider.fail_next(ProviderAdminErrorKind::CredentialRefreshRequired);
    let store = FakeAccountStore::new("openai", events.clone());
    let services = accounts_service(provider.clone(), store).await;
    let redeem_request_id =
        uuid::Uuid::parse_str("8fbf302d-11df-4bd5-82e4-08e4b3df7874").expect("UUID v4");
    let command = ConsumeProviderResetCredit {
        account_id: ProviderAccountId::new("acct_test").expect("account ID"),
        credit_id: Some("credit_1".to_owned()),
        redeem_request_id,
    };

    let result = services
        .accounts()
        .consume_reset_credit(&context("reset-credit-refresh"), command.clone())
        .await
        .expect("consume after OAuth refresh");

    assert_eq!(result.code, "reset");
    assert_eq!(provider.reset_credit_commands(), [command.clone(), command]);
    assert!(recorded(&events).contains(&"provider.prepare_refresh"));
    assert!(recorded(&events).contains(&"store.commit_refresh"));
}

#[tokio::test]
async fn reset_credit_unknown_result_should_keep_a_stable_admin_kind() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    provider.fail_next(ProviderAdminErrorKind::Ambiguous);
    let store = FakeAccountStore::new("openai", events);
    let services = accounts_service(provider, store).await;
    let command = ConsumeProviderResetCredit {
        account_id: ProviderAccountId::new("acct_test").expect("account ID"),
        credit_id: Some("credit_1".to_owned()),
        redeem_request_id: uuid::Uuid::parse_str("244e790c-42a3-4ec9-a45d-a32b218bc8ac")
            .expect("UUID v4"),
    };

    let error = services
        .accounts()
        .consume_reset_credit(&context("reset-credit-ambiguous"), command)
        .await
        .expect_err("ambiguous consume result must remain classified");

    assert_eq!(
        error.kind(),
        gateway_admin::model::AdminErrorKind::UpstreamResultUnknown
    );
    assert_eq!(
        error.to_string(),
        "上游执行结果未知，请刷新状态后再决定是否重试"
    );
}

#[tokio::test]
async fn accounts_refresh_should_not_expose_the_provider_failure_message() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let upstream_message = "Your refresh token has already been used.";
    provider.fail_next_with_message(ProviderAdminErrorKind::Conflict, upstream_message);
    let store = FakeAccountStore::new("openai", events.clone());
    let services = accounts_service(provider, store).await;

    let error = services
        .accounts()
        .refresh(
            &context("refresh-provider-message"),
            ProviderAccountId::new("acct_test").expect("account ID"),
        )
        .await
        .expect_err("Provider preparation must fail");

    assert_eq!(error.kind(), gateway_admin::model::AdminErrorKind::Conflict);
    assert_eq!(error.to_string(), "Provider 资源状态冲突，请刷新后重试");
    assert!(!error.to_string().contains(upstream_message));
    assert_eq!(
        recorded(&events),
        ["store.load_account", "provider.prepare_refresh"]
    );
}

#[tokio::test]
async fn accounts_refresh_store_failure_should_drop_guard_after_commit_attempt() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events.clone());
    store.fail_next_commit();
    let services = accounts_service(provider, store).await;

    services
        .accounts()
        .refresh(
            &context("refresh-store-error"),
            ProviderAccountId::new("acct_test").expect("account ID"),
        )
        .await
        .expect_err("Store commit must fail");

    assert_eq!(
        recorded(&events),
        [
            "store.load_account",
            "provider.prepare_refresh",
            "store.commit_refresh",
            "guard.drop",
        ]
    );
}

pub(super) fn events() -> EventLog {
    Arc::new(Mutex::new(Vec::new()))
}

pub(super) fn recorded(events: &EventLog) -> Vec<&'static str> {
    events.lock().expect("recorded events").clone()
}

pub(super) fn context(request_id: &str) -> MutationContext {
    MutationContext {
        actor: gateway_admin::model::MutationActor::AdminSession {
            admin_user_id: "admin-test".to_owned(),
        },
        request_id: request_id.to_owned(),
    }
}

pub(super) fn document() -> ProviderDocument {
    ProviderDocument::new(OpaqueProviderData::new(Default::default()))
}

fn empty_quota() -> ProviderQuota {
    ProviderQuota {
        credits: None,
        plan_type: None,
        observed_at: None,
        refresh_token_expires_at: None,
        windows: Vec::new(),
        limit_reached: false,
        provider_data: None,
    }
}

fn quota_local_usage(account_id: &str, total_tokens: u64) -> AccountUsage {
    AccountUsage {
        account_id: account_id.to_owned(),
        request_count: 1,
        success_count: 1,
        input_tokens: Some(total_tokens),
        output_tokens: Some(0),
        cached_tokens: Some(0),
        cache_write_tokens: Some(0),
        reasoning_tokens: Some(0),
        image_input_tokens: Some(0),
        image_output_tokens: Some(0),
        image_request_count: 0,
        image_request_failed_count: 0,
        total_tokens: Some(total_tokens),
        cost_coverage: Default::default(),
        costs: Vec::new(),
        last_used_at: Some(Utc::now()),
        request_buckets: Vec::new(),
        models: Vec::new(),
    }
}

pub(super) fn account_record(kind: &str) -> AccountRecord {
    let now = Utc::now();
    AccountRecord {
        outbound_proxy_summary: None,
        dispatch_hours: Default::default(),
        quota_usage_limits: Default::default(),
        auto_use_quota_credits: false,
        model_access: Default::default(),
        outbound_proxy: None,
        id: "acct_test".to_owned(),
        provider_kind: ProviderKind::new(kind).expect("provider kind"),
        groups: Vec::new(),
        name: "test account".to_owned(),
        email: Some("test@example.invalid".to_owned()),
        upstream_user_id: Some("upstream-user".to_owned()),
        upstream_account_id: None,
        plan_type: Some("test".to_owned()),
        authentication_kind: "oauth".to_owned(),
        credential_revision: revision(1),
        has_refresh_token: true,
        access_token_expires_at: Some(now + TimeDelta::hours(1)),
        next_refresh_at: Some(now + TimeDelta::minutes(30)),
        enabled: true,
        concurrency_limit: None,
        weight: gateway_core::account::AccountWeight::DEFAULT,
        credential_state: CredentialState::Ready,
        credential_observed_at: now,
        quota: QuotaState::allowed(now.into()),
        last_error_reason: None,
        last_error_message: None,
        created_at: now,
        updated_at: now,
    }
}

pub(super) fn revision(value: u64) -> Revision {
    Revision::new(value).expect("positive revision")
}

fn prepared_create(provider_kind: ProviderKind, name: &str) -> PreparedCredentialCreate {
    prepared_create_with_id(provider_kind, "acct_prepared", name)
}

fn prepared_create_with_id(
    provider_kind: ProviderKind,
    account_id: &str,
    name: &str,
) -> PreparedCredentialCreate {
    let now = Utc::now();
    PreparedCredentialCreate {
        model_access: Default::default(),
        outbound_proxy: None,
        account_id: ProviderAccountId::new(account_id).expect("prepared account ID"),
        provider_kind,
        name: name.to_owned(),
        email: Some("prepared@example.invalid".to_owned()),
        upstream_user_id: Some("prepared-user".to_owned()),
        upstream_account_id: None,
        plan_type: Some("test".to_owned()),
        authentication_kind: "oauth".to_owned(),
        provider_material: document(),
        has_refresh_token: true,
        access_token_expires_at: Some(now + TimeDelta::hours(1)),
        next_refresh_at: Some(now + TimeDelta::minutes(30)),
        enabled: true,
        credential_state: CredentialState::Ready,
        credential_observed_at: now,
    }
}

fn rotation_result(command: CredentialRotationCommit) -> CredentialMutationResult {
    CredentialMutationResult {
        config_revision: revision(2),
        account_id: command.prepared.account_id,
        credential_revision: Some(revision(
            command.prepared.expected_credential_revision.get() + 1,
        )),
    }
}

async fn accounts_service(
    provider: Arc<FakeProviderAdmin>,
    store: Arc<FakeAccountStore>,
) -> AdminServices {
    accounts_service_with_probe(provider, store, Arc::new(SuccessfulAccountProbe)).await
}

async fn accounts_service_with_probe(
    provider: Arc<FakeProviderAdmin>,
    store: Arc<FakeAccountStore>,
    probe: Arc<dyn AccountProbe>,
) -> AdminServices {
    super::AdminHarness::new()
        .accounts(store)
        .settings(Arc::new(StaticSettingsStore::default()))
        .provider(provider)
        .probe(probe)
        .build()
        .await
}

struct SuccessfulAccountProbe;

impl AccountProbe for SuccessfulAccountProbe {
    fn probe(
        &self,
        _: AccountProbeRequest,
    ) -> BoxFuture<'_, Result<AccountProbeResult, AccountProbeError>> {
        Box::pin(async {
            Ok(AccountProbeResult {
                text: vec!["OK".to_owned()],
                complete: true,
            })
        })
    }
}

struct FailingAccountProbe;

impl AccountProbe for FailingAccountProbe {
    fn probe(
        &self,
        _: AccountProbeRequest,
    ) -> BoxFuture<'_, Result<AccountProbeResult, AccountProbeError>> {
        Box::pin(async {
            let detail = ClientVisibleUpstreamError::new(
                "included usage exhausted",
                Some("usage_exhausted".to_owned()),
                Some("invalid_request_error".to_owned()),
            );
            Err(AccountProbeError::new(
                GatewayError::new(
                    GatewayErrorKind::RateLimited,
                    "upstream capacity is temporarily unavailable",
                )
                .with_client_visible_upstream_error(detail),
                AccountProbeErrorSource::Upstream,
                Some(UpstreamSendState::NotSent),
                None,
            ))
        })
    }
}

struct FreeModelQuotaProbe {
    store: Arc<FakeAccountStore>,
}

impl AccountProbe for FreeModelQuotaProbe {
    fn probe(
        &self,
        _: AccountProbeRequest,
    ) -> BoxFuture<'_, Result<AccountProbeResult, AccountProbeError>> {
        Box::pin(async move {
            self.store.set_account_after_probe(account_record("xai"));
            Err(AccountProbeError::new(
                GatewayError::new(
                    GatewayErrorKind::RateLimited,
                    "xAI free model quota is exhausted",
                ),
                AccountProbeErrorSource::Provider,
                Some(UpstreamSendState::NotSent),
                None,
            ))
        })
    }
}

fn store_unavailable() -> AdminStoreError {
    AdminStoreError::new(
        AdminStoreErrorKind::Unavailable,
        "test account",
        "unavailable",
    )
}

fn unsupported() -> ProviderAdminError {
    ProviderAdminError::new(ProviderAdminErrorKind::Unsupported)
}

pub(super) fn import_settings() -> gateway_admin::model::accounts::AccountImportSettings {
    gateway_admin::model::accounts::AccountImportSettings {
        model_access: Default::default(),
        enabled: false,
        concurrency_limit: Some(
            gateway_core::account::AccountConcurrencyLimit::new(3).expect("concurrency"),
        ),
        weight: gateway_core::account::AccountWeight::new(7).expect("weight"),
        group_ids: vec![
            gateway_core::routing::AccountGroupId::new("grp_00000000000000000000000000000091")
                .expect("group ID"),
        ],
    }
}

#[tokio::test]
async fn background_worker_checks_grouped_subscriptions_without_wasted_forecasts() {
    use gateway_admin::model::account_groups::{AccountGroupColor, AccountGroupRef};
    use gateway_core::{
        lifecycle::CancellationToken,
        routing::AccountGroupId,
        task::{WorkerContribution, WorkerRunnable},
    };
    let events = Arc::new(Mutex::new(Vec::new()));
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events);
    let mut first = account_record("openai");
    provider.set_quota(forecast_quota(Utc::now() - TimeDelta::minutes(1), 25.0));
    first.created_at -= TimeDelta::days(10);
    first.id = "acct_subscription_failure".to_owned();
    let mut second = account_record("openai");
    second.created_at -= TimeDelta::days(10);
    second.id = "acct_subscription_ok".to_owned();
    second.groups.push(AccountGroupRef {
        id: AccountGroupId::new("grp_00000000000000000000000000000088").unwrap(),
        name: "background".to_owned(),
        color: AccountGroupColor::parse("#112233FF").unwrap(),
        enabled: true,
    });
    first.groups.clone_from(&second.groups);
    let mut third = account_record("openai");
    third.created_at -= TimeDelta::days(10);
    third.id = "acct_ungrouped".to_owned();
    store.set_accounts(vec![first, second, third]);
    *store.fail_subscription_for.lock().unwrap() = Some("acct_subscription_failure".to_owned());
    let mut bundle = super::AdminHarness::new()
        .accounts(store.clone())
        .settings(Arc::new(StaticSettingsStore::default()))
        .provider(provider.clone())
        .build_bundle()
        .await;
    let task = bundle
        .take_worker_contributions()
        .into_iter()
        .find_map(|contribution| {
            if let WorkerContribution::Registration(registration) = contribution
                && registration.id.owner() == "subscriptions"
                && let WorkerRunnable::Daemon { task, .. } = registration.runnable
            {
                Some(task)
            } else {
                None
            }
        })
        .expect("background quota daemon registered");
    let cancellation = CancellationToken::new();
    let worker_cancellation = cancellation.clone();
    let worker = tokio::spawn(async move { task.run(worker_cancellation).await });
    let observed = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if store.subscription_observations.lock().unwrap().len() == 2 {
                break;
            }
            store.quota_notify.notified().await;
        }
    })
    .await;
    cancellation.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(1), worker)
        .await
        .expect("worker cancellation")
        .expect("join worker")
        .expect("worker result");
    observed.expect("grouped accounts checked despite failures");
    assert!(store.estimate_observations.lock().unwrap().is_empty());
    assert_eq!(
        *store.subscription_observations.lock().unwrap(),
        ["acct_subscription_failure", "acct_subscription_ok"]
    );
    let requests = provider.quota_requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests
            .iter()
            .all(|request| !request.refresh && request.rolling_usage.is_none())
    );
}

fn forecast_quota(observed: chrono::DateTime<Utc>, percent: f64) -> ProviderQuota {
    ProviderQuota {
        credits: None,
        plan_type: Some("pro".to_owned()),
        observed_at: Some(observed),
        windows: vec![ProviderQuotaWindow {
            key: "week".to_owned(),
            group: "weekly".to_owned(),
            label: "周额度".to_owned(),
            limit_id: None,
            limit_name: None,
            role: None,
            estimated_quota: None,
            estimate_hint: None,
            local_usage_attribution: QuotaLocalUsageAttribution::AccountWide,
            window_seconds: Some(7 * 86_400),
            used_percent: Some(percent),
            reset_at: Some(observed + TimeDelta::days(3)),
            limit_reached: false,
            local_usage: None,
            provider_data: None,
        }],
        ..empty_quota()
    }
}

#[tokio::test(start_paused = true)]
async fn quota_forecast_uses_paired_blocks_and_preserves_independent_cost_coverage() {
    use gateway_admin::model::quota_forecast_sampling::{
        QuotaForecastHistory, QuotaForecastHistoryPoint, QuotaForecastUsage,
    };
    let observed = Utc::now() - TimeDelta::minutes(1);
    let provider = FakeProviderAdmin::new("openai", events());
    let store = FakeAccountStore::new("openai", events());
    let quota = forecast_quota(observed, 46.0);
    provider.set_quota(quota.clone());
    // Production returns local usage before estimation; an empty fake response hid
    // the bug where the shared window helper then skipped every populated window.
    store.set_quota_window_usage(vec![AccountUsageWindowResult {
        account_id: "acct_test".to_owned(),
        key: quota.windows[0].key.clone(),
        usage: quota_local_usage("acct_test", 120_000),
    }]);
    // Mid-cycle imports can forecast from paired points, never from an assumed 0% baseline.
    let mut account = account_record("openai");
    account.created_at = observed - TimeDelta::days(1);
    store.set_accounts(vec![account]);
    let usage = QuotaForecastUsage {
        request_count: 100,
        tokens: 100_000,
        known_cost_count: 100,
        usd: 100.0,
        billed_usd: 200.0,
        ..Default::default()
    };
    let point = QuotaForecastHistoryPoint {
        started_at: observed - TimeDelta::hours(2),
        completed_at: observed - TimeDelta::hours(2),
        usage: usage.clone(),
        provider_observation: ProviderDocument::new(OpaqueProviderData::new(
            json!({"percent": 36.0, "resetAt": quota.windows[0].reset_at, "plan": "pro"})
                .as_object()
                .unwrap()
                .clone(),
        )),
    };
    let mut history = QuotaForecastHistory {
        points: vec![point],
        usage: QuotaForecastUsage {
            request_count: 120,
            tokens: 120_000,
            known_cost_count: 120,
            usd: 120.0,
            billed_usd: 240.0,
            ..Default::default()
        },
        pending_request_count: 0,
    };
    let services = accounts_service(provider.clone(), store.clone()).await;
    // Each fixture changes historical rows without changing the Provider snapshot.
    // Advance beyond the display cache to test each revision independently.
    for missing in [false, true] {
        history.usage.unavailable_cost_count = u64::from(missing);
        history.usage.missing_billed_count = u64::from(missing);
        *store.forecast_history.lock().unwrap() = history.clone();
        tokio::time::advance(std::time::Duration::from_secs(11)).await;
        let page = services
            .accounts()
            .list(AccountListQuery {
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).unwrap(),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: None,
            })
            .await
            .unwrap();
        let estimate = page.items[0].quota.windows[0]
            .estimated_quota
            .as_ref()
            .expect("populated local usage must not suppress quota estimation");
        assert_eq!(
            page.items[0].quota.windows[0]
                .local_usage
                .as_ref()
                .unwrap()
                .total_tokens,
            Some(120_000)
        );
        assert!(!estimate.cycle_based);
        assert_eq!(estimate.percent_delta, 10.0);
        assert_eq!(estimate.estimated_tokens, Some(228_000));
        assert_eq!(estimate.remaining_tokens, Some(108_000));
        assert_eq!(estimate.cost_incomplete, missing);
        assert_eq!(estimate.billed_cost_incomplete, missing);
        assert_eq!(estimate.cycle_missing_cost_count, u64::from(missing));
        assert_eq!(estimate.total_usd.as_deref(), Some("228.00"));
        assert_eq!(estimate.billed_total_usd.as_deref(), Some("456.00"));
        assert_eq!(estimate.remaining_billed_usd.as_deref(), Some("216.00"));
        assert_eq!(estimate.sample_usd.as_deref(), Some("20.00"));
        assert_eq!(estimate.used_usd.as_deref(), Some("120.00"));
    }
    // Old holes outside the current sample remain visible; raw/billed coverage
    // and absence of all sample prices must be handled independently.
    let clean = history.clone();
    for scenario in [
        "old-hole",
        "missing-multiplier",
        "all-unpriced",
        "known-zero",
    ] {
        let mut case = clean.clone();
        case.usage.unavailable_cost_count = 0;
        case.usage.missing_billed_count = 0;
        match scenario {
            "old-hole" => {
                case.points[0].usage.unavailable_cost_count = 1;
                case.points[0].usage.missing_billed_count = 1;
                case.usage.unavailable_cost_count = 1;
                case.usage.missing_billed_count = 1;
            }
            "missing-multiplier" => case.usage.missing_billed_count = 20,
            "all-unpriced" => {
                case.usage.known_cost_count = 100;
                case.usage.unavailable_cost_count = 20;
                case.usage.missing_billed_count = 20;
                case.usage.usd = 100.0;
                case.usage.billed_usd = 200.0;
            }
            "known-zero" => {
                case.usage.usd = 0.0;
                case.usage.billed_usd = 0.0;
                case.points[0].usage.usd = 0.0;
                case.points[0].usage.billed_usd = 0.0;
            }
            _ => unreachable!(),
        }
        *store.forecast_history.lock().unwrap() = case;
        tokio::time::advance(std::time::Duration::from_secs(11)).await;
        let page = services
            .accounts()
            .list(AccountListQuery {
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).unwrap(),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: None,
            })
            .await
            .unwrap();
        let estimate = page.items[0].quota.windows[0]
            .estimated_quota
            .as_ref()
            .unwrap();
        match scenario {
            "old-hole" => {
                assert_eq!(estimate.missing_cost_count, 0);
                assert_eq!(estimate.cycle_missing_cost_count, 1);
                assert!(estimate.cost_incomplete);
                assert_eq!(estimate.total_usd.as_deref(), Some("228.00"));
            }
            "missing-multiplier" => {
                assert!(!estimate.cost_incomplete);
                assert!(estimate.billed_cost_incomplete);
                assert_eq!(estimate.total_usd.as_deref(), Some("228.00"));
                assert_eq!(estimate.billed_total_usd, None);
                assert_eq!(estimate.sample_billed_usd, None);
            }
            "all-unpriced" => {
                assert_eq!(estimate.total_usd, None);
                assert_eq!(estimate.remaining_usd, None);
                assert_eq!(estimate.billed_total_usd, None);
                assert_eq!(estimate.used_usd.as_deref(), Some("100.00"));
                assert_eq!(estimate.estimated_tokens, Some(228_000));
            }
            "known-zero" => {
                assert_eq!(estimate.total_usd.as_deref(), Some("0.00"));
                assert_eq!(estimate.billed_total_usd.as_deref(), Some("0.00"));
                assert!(!estimate.cost_incomplete);
            }
            _ => unreachable!(),
        }
    }
    // Optional plan headers must not discard paired samples, for either 5h or weekly quotas.
    for (seconds, percent, prefilled) in [
        (18_000, 46.0, false),
        (18_000, 100.0, true),
        (604_800, 46.0, true),
    ] {
        for (current_plan, historical_plan, estimated) in [
            (Some("business"), None, true),
            (None, Some("business"), true),
            (None, None, true),
            (Some("business"), Some("BUSINESS"), true),
            (Some("business"), Some("pro"), false),
        ] {
            let mut current = quota.clone();
            current.plan_type = current_plan.map(str::to_owned);
            current.windows[0].window_seconds = Some(seconds);
            current.windows[0].used_percent = Some(percent);
            current.windows[0].limit_reached = percent >= 100.0;
            if prefilled {
                current.windows[0].local_usage = Some(quota_local_usage("acct_test", 120_000));
            }
            current.windows[0].reset_at = Some(observed + TimeDelta::seconds((seconds / 2) as i64));
            provider.set_quota(current.clone());
            history.points[0].provider_observation = ProviderDocument::new(OpaqueProviderData::new(
                json!({"percent": 36.0, "resetAt": current.windows[0].reset_at, "plan": historical_plan})
                    .as_object().unwrap().clone(),
            ));
            *store.forecast_history.lock().unwrap() = history.clone();
            tokio::time::advance(std::time::Duration::from_secs(11)).await;
            let page = services
                .accounts()
                .list(AccountListQuery {
                    page: 1,
                    page_size: gateway_admin::model::PageSize::new(20).unwrap(),
                    provider_kind: None,
                    group_filter: None,
                    search: None,
                    status: None,
                    sort: None,
                })
                .await
                .unwrap();
            assert_eq!(
                page.items[0].quota.windows[0].estimated_quota.is_some(),
                estimated,
                "seconds={seconds}, percent={percent}, current={current_plan:?}, history={historical_plan:?}"
            );
        }
    }
    provider.set_quota(quota.clone());
    // A different unexpired reset time can still provide a paired sample.
    // An expired observation cannot anchor an estimate for a mid-cycle import.
    for (offset, expected_tokens) in [
        (TimeDelta::days(4), Some(228_000)),
        (TimeDelta::hours(-1), None),
    ] {
        history.points[0].provider_observation = ProviderDocument::new(OpaqueProviderData::new(
            json!({"percent": 36.0, "resetAt": observed + offset, "plan": "pro"})
                .as_object()
                .unwrap()
                .clone(),
        ));
        *store.forecast_history.lock().unwrap() = history.clone();
        tokio::time::advance(std::time::Duration::from_secs(11)).await;
        let page = services
            .accounts()
            .list(AccountListQuery {
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).unwrap(),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: None,
            })
            .await
            .unwrap();
        let estimated_tokens = page.items[0].quota.windows[0]
            .estimated_quota
            .as_ref()
            .and_then(|estimate| estimate.estimated_tokens);
        assert_eq!(estimated_tokens, expected_tokens);
    }
}

#[tokio::test(start_paused = true)]
async fn quota_display_coalesces_matching_queries_and_refreshes_on_observation_change() {
    let observed = Utc::now() - TimeDelta::minutes(1);
    let provider = FakeProviderAdmin::new("openai", events());
    let mut quota = forecast_quota(observed, 46.0);
    provider.set_quota(quota.clone());
    let store = FakeAccountStore::new("openai", events());
    let mut account = account_record("openai");
    account.created_at = observed - TimeDelta::days(10);
    let id = ProviderAccountId::new(account.id.clone()).unwrap();
    store.set_accounts(vec![account.clone()]);
    let services = accounts_service(provider.clone(), store.clone()).await;
    let load = || {
        services.accounts().list(AccountListQuery {
            page: 1,
            page_size: gateway_admin::model::PageSize::new(20).unwrap(),
            provider_kind: None,
            group_filter: None,
            search: None,
            status: None,
            sort: None,
        })
    };
    let counts = || {
        (
            *store.window_calls.lock().unwrap(),
            store.estimate_observations.lock().unwrap().len(),
        )
    };
    let (a, b) = tokio::join!(load(), load());
    assert_eq!(a.unwrap().items[0].quota, b.unwrap().items[0].quota);
    assert_eq!(counts(), (1, 1));
    services.accounts().quota(&id, false).await.unwrap();
    assert_eq!(counts(), (1, 1));
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    load().await.unwrap();
    assert_eq!(counts(), (2, 1));
    quota.observed_at = Some(observed + TimeDelta::seconds(1));
    provider.set_quota(quota.clone());
    load().await.unwrap();
    assert_eq!(counts(), (3, 2));
    quota.windows[0].used_percent = Some(50.0);
    provider.set_quota(quota.clone());
    load().await.unwrap();
    assert_eq!(counts(), (3, 3));
    account.credential_revision = revision(account.credential_revision.get() + 1);
    store.set_accounts(vec![account]);
    load().await.unwrap();
    assert_eq!(counts(), (4, 4));
    services.accounts().quota(&id, true).await.unwrap();
    assert_eq!(counts(), (5, 5));
    assert!(store.rolling_queries.lock().unwrap().is_empty());
    tokio::time::advance(std::time::Duration::from_secs(11)).await;
    *store.fail_estimate_for.lock().unwrap() = Some(id.as_str().to_owned());
    let partial = load().await.unwrap();
    assert!(
        partial.items[0].quota.windows[0]
            .estimate_hint
            .as_deref()
            .unwrap()
            .contains("暂时无法读取")
    );
    *store.fail_estimate_for.lock().unwrap() = None;
    load().await.unwrap();
    assert_eq!(counts(), (6, 7), "failed calculations must be retryable");
}

#[tokio::test]
async fn concurrent_forecast_waiter_can_take_over_after_first_page_is_cancelled() {
    let observed = Utc::now() - TimeDelta::minutes(1);
    let provider = FakeProviderAdmin::new("openai", events());
    provider.set_quota(forecast_quota(observed, 46.0));
    let store = FakeAccountStore::new("openai", events());
    let mut account = account_record("openai");
    account.created_at = observed - TimeDelta::days(10);
    let id = ProviderAccountId::new(account.id.clone()).unwrap();
    store.set_accounts(vec![account]);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *store.forecast_gate.lock().unwrap() = Some(gate.clone());
    let services = accounts_service(provider, store.clone()).await;
    let mut first = Box::pin(services.accounts().quota(&id, false));
    let mut second = Box::pin(services.accounts().quota(&id, false));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(store.estimate_observations.lock().unwrap().len(), 1);
    drop(first);
    gate.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(1), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.estimate_observations.lock().unwrap().len(), 2);
    assert_eq!(*store.window_calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn account_directory_defers_usage_and_only_expanded_accounts_read_forecasts() {
    let observed = Utc::now() - TimeDelta::minutes(1);
    let provider = FakeProviderAdmin::new("openai", events());
    provider.set_quota(forecast_quota(observed, 46.0));
    let store = FakeAccountStore::new("openai", events());
    let accounts = (0..8)
        .map(|i| {
            let mut account = account_record("openai");
            account.id = format!("acct_{i}");
            account.created_at = observed - TimeDelta::days(10);
            account
        })
        .collect();
    store.set_accounts(accounts);
    store.set_quota_window_usage(vec![AccountUsageWindowResult {
        account_id: "acct_0".to_owned(),
        key: "week".to_owned(),
        usage: quota_local_usage("acct_0", 123_456),
    }]);
    let services = accounts_service(provider, store.clone()).await;
    let query = AccountListQuery {
        page: 1,
        page_size: gateway_admin::model::PageSize::new(20).unwrap(),
        provider_kind: None,
        group_filter: None,
        search: None,
        status: None,
        sort: None,
    };
    let directory = services
        .accounts()
        .list_with_view(query.clone(), AccountListView::Directory)
        .await
        .unwrap();
    assert_eq!(directory.items.len(), 8);
    assert_eq!(directory.items[0].quota.windows[0].used_percent, Some(46.0));
    assert!(directory.items.iter().all(|row| row.usage.is_none()));
    assert!(store.subscription_observations.lock().unwrap().is_empty());
    assert_eq!(*store.window_calls.lock().unwrap(), 0);
    assert!(store.estimate_observations.lock().unwrap().is_empty());

    let usage = services
        .accounts()
        .list_with_view(query.clone(), AccountListView::Usage)
        .await
        .unwrap();
    assert_eq!(usage.summary, directory.summary);
    assert_eq!(
        usage.items[0].usage.as_ref().unwrap().total_tokens,
        Some(123_456)
    );
    assert_eq!(
        usage.items[0].quota.windows[0].local_usage,
        usage.items[0].usage
    );
    assert_eq!(store.subscription_observations.lock().unwrap().len(), 8);
    assert_eq!(*store.window_calls.lock().unwrap(), 1);
    assert_eq!(store.quota_window_queries().len(), 8);
    assert!(store.estimate_observations.lock().unwrap().is_empty());

    let id = ProviderAccountId::new("acct_0".to_owned()).unwrap();
    let details = services.accounts().quota(&id, false).await.unwrap();
    assert_eq!(details.usage, usage.items[0].usage);
    assert_eq!(store.estimate_observations.lock().unwrap().len(), 1);

    let full = services.accounts().list(query).await.unwrap();
    assert_eq!(full.items[0].quota, details.quota);
    assert_eq!(store.estimate_observations.lock().unwrap().len(), 8);
}

#[tokio::test]
async fn rolling_usage_is_loaded_only_for_providers_that_consume_it() {
    let store = FakeAccountStore::new("openai", events());
    let mut xai = account_record("xai");
    xai.id = "acct_rolling".into();
    let mut api_key = account_record("openai");
    api_key.authentication_kind = "api_key".into();
    store.set_accounts(vec![api_key, xai]);
    let services = super::AdminHarness::new()
        .accounts(store.clone())
        .settings(Arc::new(StaticSettingsStore::default()))
        .provider(FakeProviderAdmin::new("openai", events()))
        .provider(FakeProviderAdmin::new("xai", events()))
        .build()
        .await;
    let query = AccountListQuery {
        page: 1,
        page_size: gateway_admin::model::PageSize::new(20).unwrap(),
        provider_kind: None,
        group_filter: None,
        search: None,
        status: None,
        sort: None,
    };
    services
        .accounts()
        .list_with_view(query.clone(), AccountListView::Directory)
        .await
        .unwrap();
    assert!(store.rolling_queries.lock().unwrap().is_empty());
    assert_eq!(*store.window_calls.lock().unwrap(), 0);
    services
        .accounts()
        .list_with_view(query, AccountListView::Usage)
        .await
        .unwrap();
    assert_eq!(store.quota_window_queries()[0].key, "account-lifetime");
    assert_eq!(
        *store.rolling_queries.lock().unwrap(),
        vec![vec!["acct_rolling".to_owned()]]
    );
}

#[tokio::test]
async fn account_list_forecasts_run_concurrently_but_are_bounded_and_fail_independently() {
    let observed = Utc::now() - TimeDelta::minutes(1);
    let provider = FakeProviderAdmin::new("openai", events());
    provider.set_quota(forecast_quota(observed, 46.0));
    let store = FakeAccountStore::new("openai", events());
    store.set_accounts(
        (0..9)
            .map(|i| {
                let mut account = account_record("openai");
                account.id = format!("acct_parallel_{i}");
                account.created_at = observed - TimeDelta::days(1);
                account
            })
            .collect(),
    );
    *store.fail_estimate_for.lock().unwrap() = Some("acct_parallel_2".into());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *store.forecast_gate.lock().unwrap() = Some(gate.clone());
    let services = accounts_service(provider, store.clone()).await;
    let listing = tokio::spawn(async move {
        services
            .accounts()
            .list(AccountListQuery {
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).unwrap(),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: None,
            })
            .await
            .unwrap()
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if store.estimate_observations.lock().unwrap().len() >= 4 {
                break;
            }
            store.quota_notify.notified().await;
        }
    })
    .await
    .expect("four independent estimates should start without serial waiting");
    tokio::task::yield_now().await;
    assert_eq!(store.estimate_observations.lock().unwrap().len(), 4);
    assert!(!listing.is_finished());
    gate.add_permits(9);
    let page = tokio::time::timeout(std::time::Duration::from_secs(2), listing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.items.len(), 9);
    assert_eq!(store.estimate_observations.lock().unwrap().len(), 9);
    assert!(page.items.iter().all(|item| item.quota.windows.len() == 1));
}

#[tokio::test]
async fn plugin_facts_read_cached_quota_without_forecast_or_subscription_mutation() {
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events);
    let mut quota = empty_quota();
    quota.observed_at = Some(Utc::now());
    provider.set_quota(quota.clone());
    let services = accounts_service(provider.clone(), store.clone()).await;
    assert_eq!(
        services.plugin_data().quota("acct_test").await.unwrap(),
        quota
    );
    let requests = provider.quota_requests();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].refresh);
    assert!(requests[0].rolling_usage.is_none());
    assert!(store.estimate_observations.lock().unwrap().is_empty());
    assert!(store.subscription_observations.lock().unwrap().is_empty());
    assert!(store.quota_window_queries().is_empty());
}

#[tokio::test]
async fn plugin_facts_validate_inputs_before_querying_stores() {
    use gateway_admin::model::{
        AdminErrorKind,
        plugins::{PluginAccountQuery, PluginKeyQuery},
    };
    let events = events();
    let provider = FakeProviderAdmin::new("openai", events.clone());
    let store = FakeAccountStore::new("openai", events);
    let services = accounts_service(provider.clone(), store).await;
    let data = services.plugin_data();
    for query in [
        PluginKeyQuery {
            cursor: None,
            limit: 0,
        },
        PluginKeyQuery {
            cursor: None,
            limit: 201,
        },
        PluginKeyQuery {
            cursor: Some("".into()),
            limit: 1,
        },
    ] {
        assert_eq!(
            data.keys(query).await.unwrap_err().kind(),
            AdminErrorKind::Invalid
        );
    }
    for query in [
        PluginAccountQuery {
            provider: None,
            cursor: None,
            limit: 0,
        },
        PluginAccountQuery {
            provider: None,
            cursor: None,
            limit: 101,
        },
        PluginAccountQuery {
            provider: Some("unknown".into()),
            cursor: None,
            limit: 1,
        },
        PluginAccountQuery {
            provider: None,
            cursor: Some("".into()),
            limit: 1,
        },
    ] {
        assert_eq!(
            data.accounts(query).await.unwrap_err().kind(),
            AdminErrorKind::Invalid
        );
    }
    assert_eq!(
        data.key("").await.unwrap_err().kind(),
        AdminErrorKind::Invalid
    );
    assert_eq!(
        data.quota("").await.unwrap_err().kind(),
        AdminErrorKind::Invalid
    );
    assert!(provider.quota_requests().is_empty());
}

#[async_trait]
impl gateway_admin::ports::reset_credit_automation::ResetCreditAutomationStore
    for FakeAccountStore
{
    async fn reset_credit_automation(
        &self,
        account_id: &str,
    ) -> AdminStoreResult<
        Option<gateway_admin::model::reset_credit_automation::ResetCreditAutomation>,
    > {
        Ok(self.automations.lock().unwrap().get(account_id).cloned())
    }
    async fn due_reset_credit_automations(
        &self,
        now: chrono::DateTime<Utc>,
        limit: u32,
    ) -> AdminStoreResult<Vec<String>> {
        let records = self.automations.lock().unwrap();
        let mut due = records
            .values()
            .filter(|r| r.enabled && r.next_run_at <= now)
            .collect::<Vec<_>>();
        due.sort_by_key(|r| r.next_run_at);
        Ok(due
            .into_iter()
            .take(limit as usize)
            .map(|r| r.account_id.clone())
            .collect())
    }
    async fn save_reset_credit_automation(
        &self,
        record: &gateway_admin::model::reset_credit_automation::ResetCreditAutomation,
        _: Option<&MutationContext>,
    ) -> AdminStoreResult<u64> {
        let mut records = self.automations.lock().unwrap();
        if records.get(&record.account_id).map_or(0, |r| r.revision) != record.revision {
            return Err(AdminStoreError::new(
                AdminStoreErrorKind::Conflict,
                "automation",
                "stale revision",
            ));
        }
        let mut next = record.clone();
        next.revision += 1;
        let revision = next.revision;
        records.insert(next.account_id.clone(), next);
        Ok(revision)
    }
}
