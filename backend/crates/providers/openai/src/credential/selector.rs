//! AttemptContext 驱动的 Codex 账号选择与 Redis lease port。

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use gateway_core::account::{
    AccountCandidate, AccountCapacitySnapshot, AccountEligibilityPolicy, AccountErrorReason,
    AccountFeedbackStats, AccountRuntimeSignals, AccountSchedulingBlocker, AccountSelectionContext,
    AccountSelector, AccountStatus, CredentialRevision, CredentialState, PreferredAccountSelection,
    ProviderAccount, ProviderAccountId, QuotaEvidence, QuotaState,
};
use gateway_core::engine::{AttemptContext, ContinuationAttempt};
use gateway_core::provider_ports::{
    ProviderCooldownScope, ProviderLeaseAcquisition, ProviderLeaseGuard, ProviderLeasePort,
    ProviderLeaseRequest, ProviderSchedulingLeaseRequest, ProviderSessionAffinityKey,
    ProviderSessionAffinityPort, ProviderSessionExclusionPort, ProviderSessionExclusions,
    ProviderStoreError,
};
use gateway_core::routing::{ProviderKind, UpstreamModelId};
use secrecy::ExposeSecret;
use thiserror::Error;
use url::Url;

use super::ApiKeyProtocol;
use super::affinity::{CODEX_ROOT_SESSION_TTL, CodexSessionAffinity};
use super::catalog::CodexCredentialCatalogService;
use super::cookie::CodexCookiePolicy;
use super::quota::{CodexCredentialQuotaService, IMAGE_RATE_LIMIT_SCOPE};
use super::refresh::refresh_recovery_deadline;
use super::repository::{CodexCredentialRepository, CredentialRepositoryError};
use super::security::CodexRuntimeAuthentication;
use super::types::{
    CODEX_AUTHENTICATION_KIND_OAUTH, CodexCookie, CodexCookieCaptureOutcome, RuntimeCodexCookie,
};

const CLOUDFLARE_RECOVERY_STALE_AFTER: Duration = Duration::from_secs(60 * 60);
const CLOUDFLARE_CHALLENGE_BACKOFF: [Duration; 4] = [
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(90),
    Duration::from_secs(120),
];
const CLOUDFLARE_PATH_BLOCK_THRESHOLD: u32 = 3;
// 绑定失败会阻止发送，预算容纳短暂调度抖动；可丢失的策略排除记录保持独立预算
const SESSION_AFFINITY_TIMEOUT: Duration = Duration::from_millis(500);
const CYBER_POLICY_TIMEOUT: Duration = Duration::from_millis(100);
const CYBER_POLICY_SESSION_TTL: Duration = Duration::from_secs(60 * 60);
// Absorb short interval/lease races, without introducing an unbounded queue.
const SELECTION_WAIT_LIMIT: Duration = Duration::from_secs(1);
const MAX_SELECTION_RECHECKS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexAccountFailure {
    /// Access token 已被上游明确判定为过期或失效。
    CredentialExpired,
    /// 账号需要完成身份验证后才能继续使用。
    IdentityVerificationRequired,
    /// 账号、workspace 或 organization 已被封禁或停用。
    Banned,
    /// 账号信用额度已耗尽。
    QuotaExhausted,
    SpendLimitExceeded,
    /// 当前用量窗口已耗尽；到重置时间后可自动恢复。
    UsageLimitExhausted {
        /// 上游返回的窗口绝对重置时刻。
        reset_at: Option<SystemTime>,
        limit_window_minutes: Option<u16>,
    },
    /// 账号触发临时用量限制。
    RateLimited {
        /// 上游明确返回的最短冷却时长。
        retry_after: Option<Duration>,
    },
    /// Cloudflare challenge 要求账号进入递增冷却。
    CloudflareChallenge {
        /// 上游明确返回的最短冷却时长。
        retry_after: Option<Duration>,
    },
    /// Cloudflare 对当前上游路径返回空 404。
    CloudflarePathBlocked,
}

#[derive(Debug, Clone, Copy)]
struct RiskRecoveryState {
    challenge_count: u32,
    path_block_count: u32,
    /// 已因访问令牌被拒而交给 OAuth 续期的凭据版本
    rejected_revision: Option<CredentialRevision>,
    observed_at: SystemTime,
}

#[derive(Debug, Clone, Copy)]
enum CookieRecovery {
    ExpireAt(SystemTime),
    Clear,
}

pub struct SelectCodexCredential<'a> {
    pub upstream_model: &'a str,
    pub request_url: &'a Url,
    pub attempt: &'a AttemptContext,
    pub session_affinity_key: Option<&'a ProviderSessionAffinityKey>,
}

pub(crate) struct SelectCodexProviderEndpointCredential<'a> {
    pub model: Option<&'a str>,
    pub image: bool,
    pub request_url: &'a Url,
    pub attempt: &'a AttemptContext,
    pub session_affinity: Option<&'a CodexSessionAffinity>,
}

struct CredentialSelectionInput<'a> {
    protocol: CredentialProtocol,
    requires_websocket: bool,
    oauth_only: bool,
    request_url: &'a Url,
    attempt: &'a AttemptContext,
    session_affinity_key: Option<&'a ProviderSessionAffinityKey>,
    session_affinity_observation: Option<&'a CodexSessionAffinity>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CredentialProtocol {
    Responses,
    Messages,
    MessagesCount,
    Diagnostic,
}

impl CredentialProtocol {
    fn matches(self, authentication: &CodexRuntimeAuthentication) -> bool {
        match authentication {
            CodexRuntimeAuthentication::ApiKey(auth) => match self {
                Self::Responses => auth.configuration.protocol == ApiKeyProtocol::Responses,
                Self::Messages => auth.configuration.protocol == ApiKeyProtocol::Messages,
                Self::MessagesCount => auth.configuration.supports_native_count(),
                Self::Diagnostic => true,
            },
            _ => matches!(self, Self::Responses | Self::Diagnostic),
        }
    }
}

#[derive(Clone)]
pub(crate) struct CodexCyberPolicyScope {
    key: ProviderSessionAffinityKey,
    state: Option<ProviderSessionExclusions>,
}

pub struct CodexCredentialSelector {
    provider_kind: ProviderKind,
    repository: CodexCredentialRepository,
    leases: Arc<dyn ProviderLeasePort>,
    session_affinity: Arc<dyn ProviderSessionAffinityPort>,
    session_exclusions: Arc<dyn ProviderSessionExclusionPort>,
    catalog: Arc<CodexCredentialCatalogService>,
    quota: Arc<CodexCredentialQuotaService>,
    cookie_policy: CodexCookiePolicy,
    risk_recovery: Mutex<HashMap<String, RiskRecoveryState>>,
    account_feedback: Arc<AccountFeedbackStats>,
}

enum SessionAffinityLookup {
    Missing,
    Bound(ProviderAccountId),
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AffinityEscapeReason {
    HardUnavailable,
    QuotaExhausted,
    Cooldown,
    LeaseSaturated,
    HigherPriority,
    PinnedAccount,
    SelectionInvariant,
    SchedulingPolicy,
}

impl AffinityEscapeReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::HardUnavailable => "hard_unavailable",
            Self::QuotaExhausted => "quota_exhausted",
            Self::Cooldown => "cooldown",
            Self::LeaseSaturated => "lease_saturated",
            Self::HigherPriority => "higher_priority",
            Self::PinnedAccount => "pinned_account",
            Self::SelectionInvariant => "selection_invariant",
            Self::SchedulingPolicy => "scheduling_policy",
        }
    }
}

#[derive(Debug, Default)]
struct AffinitySelection {
    bound_account: Option<ProviderAccountId>,
    preferred_account: Option<ProviderAccountId>,
    escape_reason: Option<AffinityEscapeReason>,
    inherited: bool,
}

impl AffinitySelection {
    fn preferred(account_id: ProviderAccountId) -> Self {
        Self {
            bound_account: Some(account_id.clone()),
            preferred_account: Some(account_id),
            escape_reason: None,
            inherited: false,
        }
    }

    fn escaped(account_id: ProviderAccountId, reason: AffinityEscapeReason) -> Self {
        Self {
            bound_account: Some(account_id),
            preferred_account: None,
            escape_reason: Some(reason),
            inherited: false,
        }
    }

    fn bound_account(&self) -> Option<&ProviderAccountId> {
        self.bound_account.as_ref()
    }

    fn preferred_account(&self) -> Option<&ProviderAccountId> {
        self.preferred_account.as_ref()
    }

    fn escape(&mut self, reason: AffinityEscapeReason) {
        if self.bound_account.is_some() && self.escape_reason.is_none() {
            self.escape_reason = Some(reason);
            self.preferred_account = None;
        }
    }

    fn observe_preferred_selection(&mut self, selection: PreferredAccountSelection) {
        if self.bound_account.is_none() || self.escape_reason.is_some() {
            return;
        }
        match selection {
            PreferredAccountSelection::Hit => {}
            PreferredAccountSelection::OverriddenByPolicy => {
                self.escape(AffinityEscapeReason::SchedulingPolicy)
            }
            PreferredAccountSelection::Blocked(AccountSchedulingBlocker::ConcurrencyLimit) => {
                self.escape(AffinityEscapeReason::LeaseSaturated);
            }
            PreferredAccountSelection::Blocked(AccountSchedulingBlocker::RequestInterval) => {
                self.escape(AffinityEscapeReason::Cooldown);
            }
            PreferredAccountSelection::Blocked(AccountSchedulingBlocker::LowerWeight) => {
                self.escape(AffinityEscapeReason::HigherPriority);
            }
            PreferredAccountSelection::Blocked(
                AccountSchedulingBlocker::LocalAvailability
                | AccountSchedulingBlocker::Excluded
                | AccountSchedulingBlocker::OutsideClientScope,
            )
            | PreferredAccountSelection::Missing => {
                self.escape(AffinityEscapeReason::HardUnavailable);
            }
            PreferredAccountSelection::NotRequested => {
                self.escape(AffinityEscapeReason::SelectionInvariant);
            }
        }
    }

    fn observe_lease_busy(&mut self, account_id: &ProviderAccountId) {
        if self.bound_account.as_ref() == Some(account_id) {
            self.escape(AffinityEscapeReason::LeaseSaturated);
        }
    }

    fn telemetry(&self, selected_account: &ProviderAccountId) -> AffinityTelemetry {
        AffinityTelemetry {
            affinity_hit: !self.inherited
                && self.bound_account.as_ref() == Some(selected_account)
                && self.escape_reason.is_none(),
            escape_reason: self.escape_reason,
            account_switch: self
                .bound_account
                .as_ref()
                .is_some_and(|bound| bound != selected_account),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct AffinityTelemetry {
    affinity_hit: bool,
    escape_reason: Option<AffinityEscapeReason>,
    account_switch: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelCatalogEligibility<'a> {
    Required(&'a str),
    Endpoint { model: Option<&'a str>, image: bool },
}

impl ModelCatalogEligibility<'_> {
    fn in_scope(self, attempt: &AttemptContext, account: &ProviderAccountId) -> bool {
        attempt.account_scope().is_some_and(|scope| match self {
            Self::Required(model)
            | Self::Endpoint {
                model: Some(model), ..
            } => scope.allows_model(account, model),
            Self::Endpoint { model: None, .. } => scope.allows_unidentified_model(account),
        })
    }
}

impl CodexCredentialSelector {
    #[must_use]
    // 选择器显式持有各能力边界，避免把 Provider 私有服务重新包装成通用容器。
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        provider_kind: ProviderKind,
        repository: CodexCredentialRepository,
        leases: Arc<dyn ProviderLeasePort>,
        session_affinity: Arc<dyn ProviderSessionAffinityPort>,
        session_exclusions: Arc<dyn ProviderSessionExclusionPort>,
        catalog: Arc<CodexCredentialCatalogService>,
        quota: Arc<CodexCredentialQuotaService>,
        account_feedback: Arc<AccountFeedbackStats>,
        cookie_policy: CodexCookiePolicy,
    ) -> Self {
        Self {
            provider_kind,
            repository,
            leases,
            session_affinity,
            session_exclusions,
            catalog,
            quota,
            cookie_policy,
            risk_recovery: Mutex::new(HashMap::new()),
            account_feedback,
        }
    }

    pub async fn select(
        &self,
        request: &SelectCodexCredential<'_>,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        self.select_for_protocol(request, CredentialProtocol::Responses)
            .await
    }

    pub(crate) async fn select_for_protocol(
        &self,
        request: &SelectCodexCredential<'_>,
        protocol: CredentialProtocol,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        let input = CredentialSelectionInput {
            protocol,
            requires_websocket: false,
            oauth_only: false,
            request_url: request.request_url,
            attempt: request.attempt,
            session_affinity_key: request.session_affinity_key,
            session_affinity_observation: None,
        };
        self.select_inner(
            &input,
            None,
            ModelCatalogEligibility::Required(request.upstream_model),
        )
        .await
    }

    pub(crate) async fn select_with_cyber_policy(
        &self,
        request: &SelectCodexCredential<'_>,
        cyber_policy_session_key: Option<&ProviderSessionAffinityKey>,
        session_affinity_observation: Option<&CodexSessionAffinity>,
        requires_websocket: bool,
        oauth_only: bool,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        let protocol = if request.attempt.is_diagnostic_required_account()
            && !requires_websocket
            && !oauth_only
        {
            CredentialProtocol::Diagnostic
        } else {
            CredentialProtocol::Responses
        };
        let input = CredentialSelectionInput {
            protocol,
            requires_websocket,
            oauth_only,
            request_url: request.request_url,
            attempt: request.attempt,
            session_affinity_key: request.session_affinity_key,
            session_affinity_observation,
        };
        self.select_inner(
            &input,
            cyber_policy_session_key,
            ModelCatalogEligibility::Required(request.upstream_model),
        )
        .await
    }

    /// 为不属于 Responses 文本模型目录的 Provider 原生端点选择账号。
    ///
    /// 账号范围、健康度、配额、并发租约、cookie 与认证准备仍走同一套选择链路；
    /// 唯一差异是不能用文本模型目录成员关系淘汰账号。
    pub(crate) async fn select_for_provider_endpoint(
        &self,
        request: &SelectCodexProviderEndpointCredential<'_>,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        let input = CredentialSelectionInput {
            protocol: CredentialProtocol::Responses,
            requires_websocket: false,
            oauth_only: true,
            request_url: request.request_url,
            attempt: request.attempt,
            session_affinity_key: request.session_affinity.map(CodexSessionAffinity::key),
            session_affinity_observation: request.session_affinity,
        };
        self.select_inner(
            &input,
            None,
            ModelCatalogEligibility::Endpoint {
                model: request.model,
                image: request.image,
            },
        )
        .await
    }

    async fn select_inner(
        &self,
        request: &CredentialSelectionInput<'_>,
        cyber_policy_session_key: Option<&ProviderSessionAffinityKey>,
        model_catalog_eligibility: ModelCatalogEligibility<'_>,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        let wait_deadline = request
            .attempt
            .deadline()
            .cap(SystemTime::now() + SELECTION_WAIT_LIMIT);
        let mut snapshot_retries = 0;
        let mut capacity_retries = 0;
        loop {
            match self
                .select_snapshot(request, cyber_policy_session_key, model_catalog_eligibility)
                .await
            {
                Err(CredentialSelectionError::AccountSnapshotChanged) if snapshot_retries < 3 => {
                    snapshot_retries += 1;
                    request.attempt.trace().record(
                        "account.snapshot_conflict",
                        serde_json::json!({"retryCount": snapshot_retries, "maxRetries": 3}),
                    );
                }
                Err(
                    error @ CredentialSelectionError::CapacityUnavailable {
                        retry_after: Some(delay),
                    },
                ) if capacity_retries < MAX_SELECTION_RECHECKS => {
                    let delay = delay.max(Duration::from_millis(1));
                    if request.attempt.cancellation().is_cancelled()
                        || wait_deadline.remaining().is_some_and(|left| delay >= left)
                    {
                        return Err(error);
                    }
                    capacity_retries += 1;
                    request.attempt.trace().record(
                        "account.selection_wait",
                        serde_json::json!({"retryCount": capacity_retries, "delayMs": delay.as_millis()}),
                    );
                    let wake = gateway_core::lifecycle::Deadline::from(SystemTime::now() + delay);
                    tokio::select! {
                        biased;
                        () = request.attempt.cancellation().cancelled() => return Err(error),
                        () = wait_deadline.wait() => return Err(error),
                        () = wake.wait() => {}
                    }
                    // Reload facts and lease signals; never reuse a pre-wait snapshot.
                }
                result => return result,
            }
        }
    }

    async fn select_snapshot(
        &self,
        request: &CredentialSelectionInput<'_>,
        cyber_policy_session_key: Option<&ProviderSessionAffinityKey>,
        model_catalog_eligibility: ModelCatalogEligibility<'_>,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        let diagnostic = request.attempt.is_diagnostic_required_account();
        let mut accounts = if let Some(required) = request.attempt.required_account() {
            self.repository
                .store()
                .get_account(required)
                .await
                .map_err(|_| CredentialSelectionError::Store)?
                .into_iter()
                .collect()
        } else if let Some(scope) = request.attempt.account_scope() {
            self.repository
                .list_for_accounts(&scope.account_ids(&self.provider_kind))
                .await?
        } else {
            Vec::new()
        };
        // 正常调度列表不含停用账号；仅管理端固定账号诊断允许补回。
        if diagnostic
            && let Some(required) = request.attempt.required_account()
            && !accounts.iter().any(|account| account.id() == required)
            && let Some(account) = self
                .repository
                .store()
                .get_account(required)
                .await
                .map_err(|_| CredentialSelectionError::Store)?
        {
            accounts.push(account);
        }
        self.catalog
            .wait_for_cookies(&accounts)
            .await
            .map_err(|_| CredentialSelectionError::Store)?;
        let listed_count = accounts.len();
        let mut image_only_exclusions = BTreeSet::new();
        let image_request = matches!(
            model_catalog_eligibility,
            ModelCatalogEligibility::Endpoint { image: true, .. }
        );
        let mut exclusions = std::collections::BTreeMap::<&str, usize>::new();
        let accounts = accounts
            .into_iter()
            .filter(|account| {
                let scope = request.attempt.account_scope();
                let within_scope = scope.is_some_and(|scope| scope.allows(account.id()));
                let reason = if account.provider() != &self.provider_kind {
                    Some("provider_mismatch")
                } else if request.oauth_only
                    && account.authentication_kind() != CODEX_AUTHENTICATION_KIND_OAUTH
                {
                    Some("oauth_required")
                } else if matches!(
                    request.protocol,
                    CredentialProtocol::Messages | CredentialProtocol::MessagesCount
                ) && account.authentication_kind()
                    != super::CODEX_AUTHENTICATION_KIND_API_KEY
                {
                    Some("api_key_required")
                } else if diagnostic {
                    None
                } else if !within_scope {
                    Some("outside_scope")
                } else {
                    match model_catalog_eligibility {
                        ModelCatalogEligibility::Endpoint { .. } => (!model_catalog_eligibility
                            .in_scope(request.attempt, account.id()))
                        .then_some("model_policy"),
                        ModelCatalogEligibility::Required(model) => {
                            if !model_catalog_eligibility.in_scope(request.attempt, account.id()) {
                                Some("model_policy")
                            } else {
                                match self.catalog.observed_model_support_for_protocol(
                                    account,
                                    model,
                                    request.protocol,
                                ) {
                                    Ok(Some(true)) => None,
                                    Ok(Some(false)) => Some("model_not_supported"),
                                    Ok(None)
                                        if account.authentication_kind()
                                            == super::CODEX_AUTHENTICATION_KIND_API_KEY =>
                                    {
                                        Some("catalog_unobserved")
                                    }
                                    Ok(None) => None,
                                    Err(_) => Some("catalog_unavailable"),
                                }
                            }
                        }
                    }
                };
                if let Some(reason) = reason {
                    *exclusions.entry(reason).or_default() += 1;
                    if image_request
                        && within_scope
                        && matches!(reason, "model_policy" | "oauth_required")
                    {
                        image_only_exclusions.insert(account.id().clone());
                    }
                }
                reason.is_none()
            })
            .collect::<Vec<_>>();
        let mut eligible = Vec::with_capacity(accounts.len());
        for account in accounts {
            // Fixed-account diagnostics can check the format on the revision-checked load below.
            if request.requires_websocket
                && account.authentication_kind() == super::CODEX_AUTHENTICATION_KIND_API_KEY
            {
                let runtime = self.repository.load_runtime_credential(&account).await?;
                if !request.protocol.matches(&runtime.authentication) {
                    *exclusions.entry("protocol_mismatch").or_default() += 1;
                    continue;
                }
                if request.requires_websocket
                    && !matches!(runtime.authentication, CodexRuntimeAuthentication::ApiKey(ref auth)
                    if auth.configuration.transport == super::ApiKeyTransport::PreferWebsocket)
                {
                    *exclusions.entry("websocket_unsupported").or_default() += 1;
                    continue;
                }
            }
            eligible.push(account);
        }
        let mut accounts = eligible;
        // Bounded reason counts expose preselection failures without leaking
        // identities or credentials from accounts outside the frozen scope.
        request.attempt.trace().record(
            "account.eligibility",
            serde_json::json!({
                "listedCount": listed_count,
                "eligibleCount": accounts.len(),
                "exclusions": exclusions,
            }),
        );
        if !diagnostic {
            self.quota.prepare_scheduling(&accounts).await;
            let before = accounts.len();
            accounts.retain(|account| !self.quota.usage_limit_reached(account));
            let capped = before - accounts.len();
            if capped > 0 {
                request.attempt.trace().record(
                    "account.quota_usage_limit",
                    serde_json::json!({"excludedCount": capped}),
                );
                if accounts.is_empty() {
                    return Err(CredentialSelectionError::QuotaUsageLimitReached);
                }
            }
        }
        let (rate_limits, scoped_limits) = if diagnostic {
            Default::default()
        } else {
            let scope = match model_catalog_eligibility {
                ModelCatalogEligibility::Endpoint { image: true, .. } => {
                    Some(IMAGE_RATE_LIMIT_SCOPE)
                }
                ModelCatalogEligibility::Required(model)
                    if request.protocol == CredentialProtocol::Responses =>
                {
                    UpstreamModelId::new(model)
                        .ok()
                        .map(ProviderCooldownScope::upstream_model)
                }
                _ => None,
            };
            tokio::join!(
                self.quota.rate_limits(&accounts),
                self.quota.scoped_limits(&accounts, scope.as_ref())
            )
        };
        let account_ids = accounts
            .iter()
            .map(|account| account.id().clone())
            .collect::<Vec<_>>();
        let scheduling = self
            .leases
            .load_state(
                request.attempt.client_api_key_ref(),
                &self.provider_kind,
                &account_ids,
            )
            .await?;
        let round_robin_cursor = scheduling.round_robin_cursor();
        let now = SystemTime::now();
        let candidates = accounts
            .into_iter()
            .map(|account| {
                let account_limit = rate_limits.get(account.id()).copied().flatten();
                let scoped_limit = scoped_limits.get(account.id()).copied();
                // 即使图片冷却已到期或上游指定零等待，本次重试仍会排除刚拒绝的账号。
                // 仅在该账号对文本仍健康时保留原绑定。
                if image_request
                    && (scoped_limit.is_some()
                        || request.attempt.excluded_accounts().contains(account.id()))
                    && account.status_projection(now, account_limit).status == AccountStatus::Normal
                {
                    image_only_exclusions.insert(account.id().clone());
                }
                let health = self
                    .account_feedback
                    .scheduling_signals(&self.provider_kind, account.id());
                let signals = scheduling
                    .signals()
                    .get(account.id())
                    .cloned()
                    .unwrap_or(AccountRuntimeSignals {
                        recent_requests: 0,
                        in_flight: 0,
                        last_started_at: None,
                        quota_reset_at: None,
                        quota_remaining_rank: None,
                        rate_limited_until: None,
                        failure_rate_basis_points: None,
                        first_output_latency_ms: None,
                    })
                    .with_provider_quota(self.quota.scheduling_signals(&account))
                    .with_rate_limit(account_limit.max(scoped_limit))
                    .with_recent_requests(self.account_feedback.recent_requests(
                        &self.provider_kind,
                        account.id(),
                        match model_catalog_eligibility {
                            ModelCatalogEligibility::Required(model) => Some(model),
                            ModelCatalogEligibility::Endpoint { model, .. } => model,
                        },
                    ))
                    .with_runtime_health(health.0, health.1);
                AccountCandidate { account, signals }
            })
            .collect::<Vec<_>>();
        let continuation_account = match request.attempt.continuation_attempt() {
            ContinuationAttempt::Native => request
                .attempt
                .continuation()
                .and_then(gateway_core::engine::continuation::ContinuationBinding::pinned)
                .map(|continuation| continuation.account().clone()),
            ContinuationAttempt::ReplayOwner => request
                .attempt
                .account_state_owner()
                .filter(|owner| owner.provider() == &self.provider_kind)
                .map(|owner| owner.account().clone()),
            ContinuationAttempt::None | ContinuationAttempt::ReplayAny => None,
        };
        let required_account = request.attempt.required_account().cloned();
        if required_account
            .as_ref()
            .zip(continuation_account.as_ref())
            .is_some_and(|(required, continuation)| required != continuation)
        {
            return Err(CredentialSelectionError::NoEligibleCredential);
        }
        let pinned_account = required_account.or_else(|| continuation_account.clone());
        let mut affinity = if diagnostic {
            AffinitySelection::default()
        } else {
            self.resolve_session_affinity(
                request.session_affinity_key,
                request
                    .session_affinity_observation
                    .and_then(CodexSessionAffinity::root_key),
                &candidates,
                SystemTime::now(),
            )
            .await
        };
        let cyber_policy_scope = self
            .prepare_cyber_policy_scope(cyber_policy_session_key)
            .await;
        let mut excluded = request.attempt.excluded_accounts().clone();
        if !diagnostic {
            for candidate in &candidates {
                if request
                    .attempt
                    .excludes_proxy(candidate.account.outbound_proxy())
                {
                    excluded.insert(candidate.account.id().clone());
                }
            }
        }
        if let Some(state) = cyber_policy_scope
            .as_ref()
            .and_then(|scope| scope.state.as_ref())
        {
            excluded.extend(state.excluded_accounts().iter().cloned());
        }
        if let Some(required) = pinned_account.as_ref() {
            for candidate in &candidates {
                if candidate.account.id() != required {
                    excluded.insert(candidate.account.id().clone());
                }
            }
        }
        if pinned_account
            .as_ref()
            .zip(affinity.bound_account())
            .is_some_and(|(pinned, bound)| pinned != bound)
        {
            affinity.escape(AffinityEscapeReason::PinnedAccount);
        }
        // 根绑定只提供默认偏好，不能作为子线程 CAS 的旧值，也不能跳过子线程首绑。
        let mut observed_affinity_account = if affinity.inherited {
            None
        } else {
            affinity.bound_account().cloned()
        };
        let mut base_excluded = excluded.clone();
        let mut shortest_retry = None;
        let policy = request.attempt.account_selection_policy();

        loop {
            let preferred = pinned_account
                .clone()
                .or_else(|| affinity.preferred_account().cloned());
            let mut context = AccountSelectionContext {
                policy,
                now: SystemTime::now(),
                excluded_accounts: excluded.clone(),
                preferred_account: preferred.clone(),
                preferred_account_overrides_weight: true,
                round_robin_cursor,
                eligibility: if diagnostic {
                    AccountEligibilityPolicy::BypassForDiagnostic
                } else {
                    AccountEligibilityPolicy::Enforce
                },
                account_scope: request.attempt.account_scope().cloned(),
            };
            let selection = match request
                .attempt
                .select_account(
                    &self.provider_kind,
                    match model_catalog_eligibility {
                        ModelCatalogEligibility::Required(model) => Some(model),
                        ModelCatalogEligibility::Endpoint { model, .. } => model,
                    },
                    &candidates,
                    &mut context,
                    gateway_core::engine::account_scheduling::AccountScheduleOwnership {
                        bound_account: affinity.bound_account().filter(|_| !affinity.inherited),
                        follow_only: false,
                        pinned_account: pinned_account.as_ref(),
                    },
                )
                .await
            {
                Ok(selection) => selection,
                Err(
                    gateway_core::engine::account_scheduling::AccountPolicyError::StaleCandidate,
                ) => return Err(CredentialSelectionError::AccountSnapshotChanged),
                Err(error) => return Err(CredentialSelectionError::Policy(error)),
            };
            // Policy exclusions persist across lease rechecks, unlike contention exclusions.
            base_excluded.extend(context.excluded_accounts.difference(&excluded).cloned());
            excluded = context.excluded_accounts.clone();
            let capacity = AccountSelector.capacity_snapshot(&candidates, &context);
            request
                .attempt
                .trace()
                .account_selection(&candidates, &context, selection.as_ref());
            let Some(selection) = selection else {
                let mut statuses = candidates
                    .iter()
                    .filter(|candidate| !base_excluded.contains(candidate.account.id()))
                    .map(|candidate| {
                        candidate
                            .account
                            .status_projection(context.now, candidate.signals.rate_limited_until)
                            .status
                    });
                let quota_exhausted = !diagnostic
                    && statuses.next() == Some(AccountStatus::QuotaExhausted)
                    && statuses.all(|status| status == AccountStatus::QuotaExhausted);
                // 用原始排除集区分暂时容量不足与真正无资格账号；租约争用不能伪装成目录缺项。
                let eligible_capacity = AccountSelector
                    .capacity_snapshot(
                        &candidates,
                        &AccountSelectionContext {
                            excluded_accounts: base_excluded.clone(),
                            ..context.clone()
                        },
                    )
                    .is_some();
                let scoped_retry = candidates
                    .iter()
                    .filter(|candidate| scoped_limits.contains_key(candidate.account.id()))
                    .filter(|candidate| !context.excluded_accounts.contains(candidate.account.id()))
                    .filter(|candidate| {
                        context.account_scope.as_ref().is_none_or(|scope| {
                            scope.allows_at(candidate.account.id(), context.now)
                        }) && candidate.account.dispatch_hours().allows_at(context.now)
                    })
                    .filter(|candidate| {
                        candidate
                            .account
                            .status_projection(context.now, candidate.signals.rate_limited_until)
                            .status
                            == AccountStatus::RateLimited
                    })
                    .filter_map(|candidate| {
                        candidate
                            .signals
                            .rate_limited_until?
                            .duration_since(context.now)
                            .ok()
                    })
                    .min();
                shortest_retry = minimum_duration(shortest_retry, scoped_retry);
                return if eligible_capacity || shortest_retry.is_some() {
                    Err(CredentialSelectionError::CapacityUnavailable {
                        retry_after: minimum_duration(
                            shortest_retry,
                            AccountSelector.request_interval_retry_after(&candidates, &context),
                        ),
                    })
                } else if quota_exhausted {
                    Err(CredentialSelectionError::QuotaExhausted)
                } else if cyber_policy_scope
                    .as_ref()
                    .and_then(|scope| scope.state.as_ref())
                    .is_some_and(|state| {
                        let mut effective = candidates.iter().filter(|candidate| {
                            pinned_account
                                .as_ref()
                                .is_none_or(|id| candidate.account.id() == id)
                        });
                        effective.next().is_some_and(|first| {
                            state.excluded_accounts().contains(first.account.id())
                                && effective.all(|candidate| {
                                    state.excluded_accounts().contains(candidate.account.id())
                                })
                        })
                    })
                {
                    // 仅明确的会话策略排除使用此分类，空池、传输和容量失败保持原分类
                    Err(CredentialSelectionError::SessionPolicyRestricted)
                } else {
                    Err(CredentialSelectionError::NoEligibleCredential)
                };
            };
            affinity.observe_preferred_selection(selection.preferred());
            let selected = selection.candidate();
            let account = candidates
                .iter()
                .find(|candidate| candidate.account.id() == selected.account.id())
                .map(|candidate| candidate.account.clone())
                .ok_or(CredentialSelectionError::InvalidCredential)?;
            // Only observation timestamps may advance without invalidating selection.
            // Revalidate all other facts before reserving capacity or request intervals.
            let (account, runtime) = self.repository.reload_selected_credential(&account).await?;
            if !request.protocol.matches(&runtime.authentication) {
                excluded.insert(account.id().clone());
                continue;
            }
            if !account.dispatch_hours().allows_at(SystemTime::now())
                || (!diagnostic
                    && !model_catalog_eligibility.in_scope(request.attempt, account.id()))
            {
                excluded.insert(account.id().clone());
                continue;
            }
            let allows_account_state_mutation = !diagnostic || account.enabled();
            match self
                .leases
                .try_acquire(ProviderLeaseRequest::Scheduling(
                    ProviderSchedulingLeaseRequest::new(
                        self.provider_kind.clone(),
                        account.id().clone(),
                        account.revision(),
                        account.effective_concurrency(policy.max_concurrent_per_account()),
                        policy.request_interval(),
                        request.attempt.deadline(),
                        request.attempt.cancellation().clone(),
                    ),
                ))
                .await?
            {
                ProviderLeaseAcquisition::Busy { retry_after } => {
                    affinity.observe_lease_busy(account.id());
                    shortest_retry = minimum_duration(shortest_retry, retry_after);
                    excluded.insert(account.id().clone());
                }
                ProviderLeaseAcquisition::Acquired(guard) => {
                    if !account.dispatch_hours().allows_at(SystemTime::now())
                        || (!diagnostic
                            && !model_catalog_eligibility.in_scope(request.attempt, account.id()))
                    {
                        excluded.insert(account.id().clone());
                        continue;
                    }
                    // 并发首绑可能改变当前亲和账号，在租约成功后判断图片是否仅借号。
                    let preserves_session_binding = pinned_account.is_none()
                        && affinity.bound_account().is_some_and(|id| {
                            id != account.id() && image_only_exclusions.contains(id)
                        });
                    let initial_affinity_claim = if !diagnostic
                        && !preserves_session_binding
                        && observed_affinity_account.is_none()
                        && let Some(key) = request.session_affinity_key
                    {
                        self.claim_initial_session_affinity(key, account.id()).await
                    } else {
                        None
                    };
                    // 原生 continuation/required account 比亲和绑定更严格；它可以
                    // 使用 owner 账号，但不能把已经迁移的会话拉回旧号。
                    if pinned_account.is_none()
                        && !selection.policy_choice()
                        && let Some(effective_account) = initial_affinity_claim
                        && &effective_account != account.id()
                    {
                        drop(guard);
                        observed_affinity_account = Some(effective_account.clone());
                        affinity = affinity_selection_for_bound_account(
                            effective_account,
                            &candidates,
                            SystemTime::now(),
                        );
                        continue;
                    }
                    let affinity_expected_account_id = if pinned_account
                        .as_ref()
                        .zip(observed_affinity_account.as_ref())
                        .is_some_and(|(pinned, bound)| pinned != bound)
                    {
                        account.id().clone()
                    } else {
                        observed_affinity_account
                            .clone()
                            .unwrap_or_else(|| account.id().clone())
                    };
                    let affinity_telemetry = affinity.telemetry(account.id());
                    let affinity_observation = request.session_affinity_observation;
                    tracing::info!(
                        request_id = %request.attempt.request_id(),
                        attempt_index = request.attempt.attempt_index().get(),
                        rotation_strategy = policy.strategy().as_str(),
                        account_id = %account.id(),
                        affinity_hit = affinity_telemetry.affinity_hit,
                        affinity_inherited = affinity.inherited,
                        escape_reason = affinity_telemetry
                            .escape_reason
                            .map_or("", AffinityEscapeReason::as_str),
                        account_switch = affinity_telemetry.account_switch,
                        affinity_key_hash = affinity_observation
                            .map_or("", CodexSessionAffinity::key_hash),
                        affinity_anchor_source = affinity_observation
                            .map_or("", CodexSessionAffinity::anchor_source),
                        affinity_anchor = affinity_observation
                            .map_or("", CodexSessionAffinity::anchor),
                        session_id = affinity_observation
                            .and_then(CodexSessionAffinity::session_id)
                            .unwrap_or(""),
                        session_id_present = affinity_observation
                            .is_some_and(CodexSessionAffinity::session_id_present),
                        "OpenAI account selected"
                    );
                    let cookies = runtime
                        .cookies
                        .into_iter()
                        .filter(|cookie| {
                            cookie
                                .expires_at
                                .is_none_or(|expires| expires > chrono::Utc::now())
                                && self.cookie_policy.may_replay(
                                    request.request_url,
                                    &cookie.domain,
                                    &cookie.path,
                                    cookie.host_only,
                                    cookie.secure,
                                )
                        })
                        .collect();
                    if !diagnostic
                        && observed_affinity_account.as_ref() == Some(account.id())
                        && let Some(key) = request.session_affinity_key
                    {
                        // 命中即续期，避免长请求或客户端取消导致活跃会话提前过期。
                        // CAS 防止并行请求把已经迁移的绑定改回旧账号。
                        self.update_session_affinity(key, account.id(), account.id())
                            .await;
                    }
                    return Ok(CodexCredentialLease {
                        installation_id: runtime.installation_id,
                        account,
                        authentication: runtime.authentication,
                        principal: runtime.principal,
                        cookies,
                        cyber_policy_scope,
                        allows_account_state_mutation,
                        affinity_telemetry,
                        affinity_expected_account_id,
                        preserves_session_binding,
                        capacity: capacity.map(AccountCapacitySnapshot::with_acquired_request),
                        _guard: Arc::from(guard),
                    });
                }
            }
        }
    }

    pub(crate) async fn reload_credential(
        &self,
        lease: &CodexCredentialLease,
        revision: gateway_core::account::CredentialRevision,
        request_url: &Url,
    ) -> Result<CodexCredentialLease, CredentialSelectionError> {
        if revision <= lease.account().revision() || !lease.allows_account_state_mutation {
            return Err(CredentialSelectionError::AccountSnapshotChanged);
        }
        let (account, runtime) = self
            .repository
            .load_runtime_revision(lease.account_id(), revision)
            .await?;
        if !account.enabled()
            || account.credential_state() != CredentialState::Ready
            || account.authentication_kind() != lease.account.authentication_kind()
            || account.upstream_user_id() != lease.account.upstream_user_id()
            || account.upstream_account_id() != lease.account.upstream_account_id()
            || account.outbound_proxy() != lease.account.outbound_proxy()
            || runtime.principal != lease.principal
            || !CredentialProtocol::Responses.matches(&runtime.authentication)
            || account
                .access_token_expires_at()
                .is_some_and(|expires| expires <= SystemTime::now())
        {
            return Err(CredentialSelectionError::AccountSnapshotChanged);
        }
        runtime
            .authentication
            .authorization_header()
            .map_err(|_| CredentialSelectionError::InvalidCredential)?;
        let cookies = runtime
            .cookies
            .into_iter()
            .filter(|cookie| {
                cookie
                    .expires_at
                    .is_none_or(|expires| expires > chrono::Utc::now())
                    && self.cookie_policy.may_replay(
                        request_url,
                        &cookie.domain,
                        &cookie.path,
                        cookie.host_only,
                        cookie.secure,
                    )
            })
            .collect();
        Ok(CodexCredentialLease {
            account,
            authentication: runtime.authentication,
            principal: runtime.principal,
            cookies,
            installation_id: runtime.installation_id,
            cyber_policy_scope: lease.cyber_policy_scope.clone(),
            allows_account_state_mutation: lease.allows_account_state_mutation,
            affinity_telemetry: lease.affinity_telemetry,
            affinity_expected_account_id: lease.affinity_expected_account_id.clone(),
            preserves_session_binding: lease.preserves_session_binding,
            capacity: lease.capacity,
            _guard: lease._guard.clone(),
        })
    }

    async fn resolve_session_affinity(
        &self,
        key: Option<&ProviderSessionAffinityKey>,
        root_key: Option<&ProviderSessionAffinityKey>,
        candidates: &[AccountCandidate],
        now: SystemTime,
    ) -> AffinitySelection {
        let Some(key) = key else {
            return AffinitySelection::default();
        };
        match self.lookup_session_affinity(key).await {
            SessionAffinityLookup::Bound(account_id) => {
                affinity_selection_for_bound_account(account_id, candidates, now)
            }
            SessionAffinityLookup::Missing => {
                if let Some(root_key) = root_key
                    && let SessionAffinityLookup::Bound(account_id) =
                        self.lookup_session_affinity(root_key).await
                {
                    let mut inherited =
                        affinity_selection_for_bound_account(account_id, candidates, now);
                    inherited.inherited = true;
                    inherited
                } else {
                    AffinitySelection::default()
                }
            }
            SessionAffinityLookup::Unavailable => AffinitySelection::default(),
        }
    }

    async fn lookup_session_affinity(
        &self,
        key: &ProviderSessionAffinityKey,
    ) -> SessionAffinityLookup {
        match tokio::time::timeout(
            SESSION_AFFINITY_TIMEOUT,
            self.session_affinity.load(&self.provider_kind, key),
        )
        .await
        {
            Ok(Ok(Some(account_id))) => SessionAffinityLookup::Bound(account_id),
            Ok(Ok(None)) => SessionAffinityLookup::Missing,
            Ok(Err(error)) => {
                tracing::warn!(error = %error, "OpenAI session affinity read failed open");
                SessionAffinityLookup::Unavailable
            }
            Err(_) => {
                tracing::warn!(
                    timeout_ms = SESSION_AFFINITY_TIMEOUT.as_millis(),
                    "OpenAI session affinity read timed out"
                );
                SessionAffinityLookup::Unavailable
            }
        }
    }

    async fn claim_initial_session_affinity(
        &self,
        key: &ProviderSessionAffinityKey,
        selected_account_id: &ProviderAccountId,
    ) -> Option<ProviderAccountId> {
        match tokio::time::timeout(
            SESSION_AFFINITY_TIMEOUT,
            self.session_affinity.claim_or_load(
                &self.provider_kind,
                key,
                selected_account_id,
                CODEX_ROOT_SESSION_TTL,
            ),
        )
        .await
        {
            Ok(Ok(account_id)) => Some(account_id),
            Ok(Err(error)) => {
                tracing::warn!(
                    account_id = %selected_account_id,
                    error = %error,
                    "OpenAI initial session affinity claim failed open"
                );
                None
            }
            Err(_) => {
                tracing::warn!(
                    account_id = %selected_account_id,
                    timeout_ms = SESSION_AFFINITY_TIMEOUT.as_millis(),
                    "OpenAI initial session affinity claim timed out"
                );
                None
            }
        }
    }

    async fn prepare_cyber_policy_scope(
        &self,
        key: Option<&ProviderSessionAffinityKey>,
    ) -> Option<CodexCyberPolicyScope> {
        let key = key?.clone();
        let state = match tokio::time::timeout(
            CYBER_POLICY_TIMEOUT,
            self.session_exclusions.load(&self.provider_kind, &key),
        )
        .await
        {
            Ok(Ok(state)) => state,
            Ok(Err(error)) => {
                tracing::warn!(error = %error, "OpenAI cyber policy state read failed open");
                None
            }
            Err(_) => {
                tracing::warn!(
                    timeout_ms = CYBER_POLICY_TIMEOUT.as_millis(),
                    "OpenAI cyber policy state read timed out"
                );
                None
            }
        };
        Some(CodexCyberPolicyScope { key, state })
    }

    pub(crate) async fn record_cyber_policy_failure(
        &self,
        scope: Option<&CodexCyberPolicyScope>,
        account: &ProviderAccount,
    ) {
        let Some(scope) = scope else {
            return;
        };
        match tokio::time::timeout(
            CYBER_POLICY_TIMEOUT,
            self.session_exclusions.record_failure(
                &self.provider_kind,
                &scope.key,
                account.id(),
                CYBER_POLICY_SESSION_TTL,
            ),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(
                    account_id = %account.id(),
                    error = %error,
                    "OpenAI cyber policy exclusion write failed open"
                );
            }
            Err(_) => {
                tracing::warn!(
                    account_id = %account.id(),
                    timeout_ms = CYBER_POLICY_TIMEOUT.as_millis(),
                    "OpenAI cyber policy exclusion write timed out"
                );
            }
        }
    }

    pub(crate) async fn observe_cyber_policy_success(&self, scope: Option<&CodexCyberPolicyScope>) {
        let Some(scope) = scope.filter(|scope| scope.state.is_some()) else {
            return;
        };
        let Some(state) = scope.state.as_ref() else {
            return;
        };
        match tokio::time::timeout(
            CYBER_POLICY_TIMEOUT,
            self.session_exclusions
                .clear(&self.provider_kind, &scope.key, state.revision()),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(error = %error, "OpenAI cyber policy exclusion clear failed open");
            }
            Err(_) => {
                tracing::warn!(
                    timeout_ms = CYBER_POLICY_TIMEOUT.as_millis(),
                    "OpenAI cyber policy exclusion clear timed out"
                );
            }
        }
    }

    pub async fn record_failure(
        &self,
        account: &ProviderAccount,
        failure: CodexAccountFailure,
        message: Option<String>,
    ) -> Result<(), CredentialSelectionError> {
        let now = SystemTime::now();
        let message = message.filter(|value| !value.trim().is_empty());
        match failure {
            CodexAccountFailure::CredentialExpired => {
                let rejected_revision = self
                    .risk_recovery
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(account.id().as_str())
                    .and_then(|state| state.rejected_revision);
                // 续期后的新令牌再次被拒才标记 Expired；同一令牌只缩短到期时间
                let refreshed_rejected =
                    rejected_revision.is_some_and(|revision| revision != account.revision());
                if account.authentication_kind() == CODEX_AUTHENTICATION_KIND_OAUTH
                    && account.has_refresh_token()
                    && !refreshed_rejected
                    && let Some(expires_at) = account.access_token_expires_at()
                {
                    if expires_at > now {
                        // 资源服务拒绝未到期的访问令牌不能证明 refresh token 失效
                        let expired = self
                            .repository
                            .store()
                            .expire_access_token(account, now)
                            .await
                            .map_err(|_| CredentialSelectionError::Store)?;
                        if expired {
                            self.mark_rejected_access_token(account, now);
                            tracing::info!(
                                account_id = %account.id(),
                                "OpenAI access token rejected before expiry; deferring to OAuth refresh"
                            );
                        }
                        return Ok(());
                    }
                    if refresh_recovery_deadline(account.access_token_expires_at())
                        .is_some_and(|deadline| deadline > now)
                    {
                        tracing::info!(
                            account_id = %account.id(),
                            access_token_expires_at = ?account.access_token_expires_at()
                                .map(chrono::DateTime::<chrono::Utc>::from),
                            recovery_deadline = ?refresh_recovery_deadline(account.access_token_expires_at())
                                .map(chrono::DateTime::<chrono::Utc>::from),
                            "OpenAI access token expired; retaining account for bounded OAuth refresh recovery"
                        );
                        self.mark_rejected_access_token(account, now);
                        return self
                            .apply_credential_state(
                                account,
                                CredentialState::Ready,
                                AccountErrorReason::AccessTokenExpired,
                                now,
                                message,
                            )
                            .await;
                    }
                }
                self.apply_credential_state(
                    account,
                    CredentialState::Expired,
                    AccountErrorReason::AccessTokenExpired,
                    now,
                    message,
                )
                .await
            }
            CodexAccountFailure::IdentityVerificationRequired => {
                self.apply_credential_state(
                    account,
                    CredentialState::Invalid,
                    AccountErrorReason::AccountUnverified,
                    now,
                    message,
                )
                .await
            }
            CodexAccountFailure::Banned => {
                self.apply_credential_state(
                    account,
                    CredentialState::Banned,
                    AccountErrorReason::AccountBanned,
                    now,
                    message,
                )
                .await
            }
            CodexAccountFailure::QuotaExhausted => self
                .quota
                .record_confirmed_exhaustion(
                    account,
                    QuotaState::exhausted(QuotaEvidence::PaymentRequired, now, None),
                )
                .await
                .map_err(|_| CredentialSelectionError::Store),
            CodexAccountFailure::SpendLimitExceeded => self
                .quota
                .record_confirmed_exhaustion(
                    account,
                    QuotaState::exhausted(QuotaEvidence::ProviderDenied, now, None),
                )
                .await
                .map_err(|_| CredentialSelectionError::Store),
            CodexAccountFailure::UsageLimitExhausted {
                reset_at,
                limit_window_minutes,
            } => self
                .quota
                .record_confirmed_exhaustion(
                    account,
                    QuotaState::exhausted(QuotaEvidence::UsageLimitReached, now, reset_at)
                        .with_limit_window_minutes(limit_window_minutes),
                )
                .await
                .map_err(|_| CredentialSelectionError::Store),
            // 429：临时限流只写运行时冷却，不改变凭据或额度事实。
            CodexAccountFailure::RateLimited { retry_after } => {
                self.quota
                    .apply_rate_limit_429(account, retry_after, now)
                    .await
                    .map_err(|_| CredentialSelectionError::Store)?;
                Ok(())
            }
            // Cloudflare 挑战：内存退避表（记录风险计数），不写账号事实。
            CodexAccountFailure::CloudflareChallenge { retry_after } => {
                let delay = self.cloudflare_challenge_delay(account.id(), now, retry_after);
                let recovery = now
                    .checked_add(delay)
                    .map_or(CookieRecovery::Clear, CookieRecovery::ExpireAt);
                self.apply_cookie_recovery(account, recovery).await?;
                Ok(())
            }
            // Cloudflare 路径被封：连续超阈值才置 Invalid；否则内存退避。
            CodexAccountFailure::CloudflarePathBlocked => {
                let blocked = self.record_cloudflare_path_block(account.id(), now);
                if blocked >= CLOUDFLARE_PATH_BLOCK_THRESHOLD {
                    self.apply_credential_state(
                        account,
                        CredentialState::Invalid,
                        AccountErrorReason::CredentialInvalid,
                        now,
                        message,
                    )
                    .await?;
                }
                self.apply_cookie_recovery(account, CookieRecovery::Clear)
                    .await?;
                Ok(())
            }
        }
    }

    fn mark_rejected_access_token(&self, account: &ProviderAccount, now: SystemTime) {
        let mut recovery = self
            .risk_recovery
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = active_risk_recovery(&mut recovery, account.id().as_str(), now);
        if state
            .rejected_revision
            .is_none_or(|revision| revision <= account.revision())
        {
            state.rejected_revision = Some(account.revision());
            state.observed_at = state.observed_at.max(now);
        }
    }

    async fn apply_credential_state(
        &self,
        account: &ProviderAccount,
        credential_state: CredentialState,
        error_reason: AccountErrorReason,
        observed_at: SystemTime,
        message: Option<String>,
    ) -> Result<(), CredentialSelectionError> {
        self.repository
            .apply_state_with_reason(
                account,
                credential_state,
                observed_at,
                Some(error_reason),
                message,
            )
            .await?;
        Ok(())
    }

    pub async fn record_success(
        &self,
        account: &ProviderAccount,
        session_affinity_key: Option<&ProviderSessionAffinityKey>,
        expected_affinity_account_id: &ProviderAccountId,
    ) {
        let observed_at = SystemTime::now();
        if self
            .restore_recoverable_account_state(account, observed_at)
            .await
        {
            let mut recovery = self
                .risk_recovery
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if recovery.get(account.id().as_str()).is_some_and(|state| {
                state.observed_at <= observed_at
                    && state
                        .rejected_revision
                        .is_none_or(|revision| revision <= account.revision())
            }) {
                recovery.remove(account.id().as_str());
            }
        }
        let Some(key) = session_affinity_key else {
            return;
        };
        self.update_session_affinity(key, expected_affinity_account_id, account.id())
            .await;
    }

    pub(crate) async fn update_session_affinity(
        &self,
        key: &ProviderSessionAffinityKey,
        expected_account_id: &ProviderAccountId,
        selected_account_id: &ProviderAccountId,
    ) {
        match tokio::time::timeout(
            SESSION_AFFINITY_TIMEOUT,
            self.session_affinity.compare_and_bind(
                &self.provider_kind,
                key,
                expected_account_id,
                selected_account_id,
                CODEX_ROOT_SESSION_TTL,
            ),
        )
        .await
        {
            Ok(Ok(effective_account)) if &effective_account == selected_account_id => {}
            Ok(Ok(effective_account)) => {
                tracing::debug!(
                    account_id = %selected_account_id,
                    effective_account_id = %effective_account,
                    "OpenAI session affinity update left the newer binding unchanged"
                );
            }
            Ok(Err(error)) => {
                tracing::warn!(
                    account_id = %selected_account_id,
                    error = %error,
                    "OpenAI session affinity write failed open"
                );
            }
            Err(_) => {
                tracing::warn!(
                    account_id = %selected_account_id,
                    timeout_ms = SESSION_AFFINITY_TIMEOUT.as_millis(),
                    "OpenAI session affinity write timed out"
                );
            }
        }
    }

    async fn restore_recoverable_account_state(
        &self,
        account: &ProviderAccount,
        observed_at: SystemTime,
    ) -> bool {
        let Ok(current) = self.current_account(account.id()).await else {
            return false;
        };
        if current.provider() != &self.provider_kind
            || current.revision() != account.revision()
            || !current.enabled()
        {
            return false;
        }
        if current.credential_state() != CredentialState::Ready
            && let Err(error) = self
                .repository
                .apply_state(&current, CredentialState::Ready, observed_at)
                .await
        {
            tracing::warn!(
                account_id = %account.id(),
                error = %error,
                "OpenAI credential recovery after successful upstream response failed"
            );
        }
        if let Err(error) = self
            .quota
            .record_successful_inference(&current, observed_at)
            .await
        {
            tracing::warn!(
                account_id = %account.id(),
                error = %error,
                "OpenAI quota recovery after successful upstream response failed"
            );
        }
        true
    }

    pub async fn current_account(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<ProviderAccount, CredentialSelectionError> {
        self.repository
            .store()
            .get_account(account_id)
            .await
            .map_err(|_| CredentialSelectionError::Store)?
            .ok_or(CredentialSelectionError::InvalidCredential)
    }

    pub async fn capture_response_cookies(
        &self,
        account: &ProviderAccount,
        response_origin: &Url,
        headers: &[String],
    ) -> Result<CodexCookieCaptureOutcome, CredentialSelectionError> {
        if account.authentication_kind() != CODEX_AUTHENTICATION_KIND_OAUTH {
            return Ok(CodexCookieCaptureOutcome {
                credential_revision: None,
                rejected: headers.len(),
            });
        }
        let parsed = self.cookie_policy.parse_response_headers(
            account.id().as_str(),
            account.revision().get(),
            response_origin,
            headers,
            chrono::Utc::now(),
        );
        if parsed.inputs.is_empty() {
            return Ok(CodexCookieCaptureOutcome {
                credential_revision: None,
                rejected: parsed.rejected,
            });
        }
        let mut data = self.repository.load_complete_data(account).await?;
        let Some(cookies) = data.cookies_mut() else {
            return Ok(CodexCookieCaptureOutcome {
                credential_revision: None,
                rejected: headers.len(),
            });
        };
        for input in parsed.inputs {
            let scope = self.cookie_policy.validate_capture(
                &input.response_origin,
                input.domain_attribute.as_deref(),
                &input.name,
                &input.path,
            )?;
            cookies.retain(|cookie| {
                !(cookie.name == input.name
                    && cookie.domain == scope.domain
                    && cookie.path == input.path)
            });
            if !input.delete {
                cookies.push(CodexCookie {
                    name: input.name,
                    value: input.value.expose_secret().to_owned(),
                    domain: scope.domain,
                    path: input.path,
                    host_only: scope.host_only,
                    secure: input.secure,
                    expires_at: input.expires_at,
                });
            }
        }
        let revision = self.catalog.save_cookies(account, data).await?;
        Ok(CodexCookieCaptureOutcome {
            credential_revision: Some(revision.get()),
            rejected: parsed.rejected,
        })
    }

    fn cloudflare_challenge_delay(
        &self,
        account_id: &ProviderAccountId,
        now: SystemTime,
        retry_after: Option<Duration>,
    ) -> Duration {
        let mut recovery = self
            .risk_recovery
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = active_risk_recovery(&mut recovery, account_id.as_str(), now);
        state.challenge_count = state.challenge_count.saturating_add(1);
        state.observed_at = now;
        let index = usize::try_from(state.challenge_count.saturating_sub(1))
            .unwrap_or(usize::MAX)
            .min(CLOUDFLARE_CHALLENGE_BACKOFF.len() - 1);
        retry_after
            .unwrap_or_default()
            .max(CLOUDFLARE_CHALLENGE_BACKOFF[index])
    }

    fn record_cloudflare_path_block(&self, account_id: &ProviderAccountId, now: SystemTime) -> u32 {
        let mut recovery = self
            .risk_recovery
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = active_risk_recovery(&mut recovery, account_id.as_str(), now);
        state.path_block_count = state.path_block_count.saturating_add(1);
        state.observed_at = now;
        state.path_block_count
    }

    async fn apply_cookie_recovery(
        &self,
        account: &ProviderAccount,
        recovery: CookieRecovery,
    ) -> Result<(), CredentialSelectionError> {
        let mut data = self.repository.load_complete_data(account).await?;
        if data.cookies().is_empty() {
            return Ok(());
        }
        let Some(cookies) = data.cookies_mut() else {
            return Ok(());
        };
        match recovery {
            CookieRecovery::ExpireAt(expires_at) => {
                let expires_at = chrono::DateTime::<chrono::Utc>::from(expires_at);
                for cookie in cookies {
                    cookie.expires_at = Some(
                        cookie
                            .expires_at
                            .map_or(expires_at, |current| current.min(expires_at)),
                    );
                }
            }
            CookieRecovery::Clear => cookies.clear(),
        }
        self.catalog.save_cookies(account, data).await?;
        Ok(())
    }
}

fn affinity_selection_for_bound_account(
    account_id: ProviderAccountId,
    candidates: &[AccountCandidate],
    now: SystemTime,
) -> AffinitySelection {
    let Some(candidate) = candidates
        .iter()
        .find(|candidate| candidate.account.id() == &account_id)
    else {
        return AffinitySelection::escaped(account_id, AffinityEscapeReason::HardUnavailable);
    };
    match candidate
        .account
        .status_projection(now, candidate.signals.rate_limited_until)
        .status
    {
        AccountStatus::Normal => AffinitySelection::preferred(account_id),
        AccountStatus::QuotaExhausted
        | AccountStatus::RateLimited
        | AccountStatus::Disabled
        | AccountStatus::Error => {
            AffinitySelection::escaped(account_id, affinity_unavailable_reason(candidate, now))
        }
    }
}

fn affinity_unavailable_reason(
    candidate: &AccountCandidate,
    now: SystemTime,
) -> AffinityEscapeReason {
    match candidate
        .account
        .status_projection(now, candidate.signals.rate_limited_until)
        .status
    {
        AccountStatus::QuotaExhausted => AffinityEscapeReason::QuotaExhausted,
        AccountStatus::RateLimited => AffinityEscapeReason::Cooldown,
        AccountStatus::Normal => AffinityEscapeReason::SelectionInvariant,
        AccountStatus::Disabled | AccountStatus::Error => AffinityEscapeReason::HardUnavailable,
    }
}

fn active_risk_recovery<'a>(
    recovery: &'a mut HashMap<String, RiskRecoveryState>,
    account_id: &str,
    now: SystemTime,
) -> &'a mut RiskRecoveryState {
    recovery.retain(|_, state| match now.duration_since(state.observed_at) {
        Ok(elapsed) => elapsed <= CLOUDFLARE_RECOVERY_STALE_AFTER,
        Err(_) => true,
    });
    recovery
        .entry(account_id.to_owned())
        .or_insert(RiskRecoveryState {
            challenge_count: 0,
            path_block_count: 0,
            rejected_revision: None,
            observed_at: now,
        })
}

impl fmt::Debug for CodexCredentialSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CodexCredentialSelector")
            .field("repository", &"ProviderAccountStore")
            .field("leases", &"ProviderLeasePort")
            .field("catalog", &"CodexCredentialCatalogService")
            .field("quota", &"CodexCredentialQuotaService")
            .field("cookie_policy", &self.cookie_policy)
            .finish()
    }
}

pub struct CodexCredentialLease {
    account: ProviderAccount,
    authentication: CodexRuntimeAuthentication,
    principal: Option<super::types::CodexCredentialPrincipal>,
    cookies: Vec<RuntimeCodexCookie>,
    installation_id: String,
    cyber_policy_scope: Option<CodexCyberPolicyScope>,
    allows_account_state_mutation: bool,
    affinity_telemetry: AffinityTelemetry,
    affinity_expected_account_id: ProviderAccountId,
    preserves_session_binding: bool,
    capacity: Option<AccountCapacitySnapshot>,
    _guard: Arc<dyn ProviderLeaseGuard>,
}

impl CodexCredentialLease {
    #[must_use]
    pub const fn account(&self) -> &ProviderAccount {
        &self.account
    }

    #[must_use]
    pub const fn account_id(&self) -> &ProviderAccountId {
        self.account.id()
    }

    #[must_use]
    pub const fn authentication(&self) -> &CodexRuntimeAuthentication {
        &self.authentication
    }

    #[must_use]
    pub fn cookies(&self) -> &[RuntimeCodexCookie] {
        &self.cookies
    }

    #[must_use]
    pub fn installation_id(&self) -> &str {
        &self.installation_id
    }

    #[must_use]
    pub(crate) const fn cyber_policy_scope(&self) -> Option<&CodexCyberPolicyScope> {
        self.cyber_policy_scope.as_ref()
    }

    /// 禁用账号的管理端诊断必须只返回真实上游结果，不能回写账号侧状态。
    #[must_use]
    pub(crate) const fn allows_account_state_mutation(&self) -> bool {
        self.allows_account_state_mutation
    }

    #[must_use]
    pub const fn affinity_hit(&self) -> bool {
        self.affinity_telemetry.affinity_hit
    }

    #[must_use]
    pub const fn escape_reason(&self) -> Option<&'static str> {
        match self.affinity_telemetry.escape_reason {
            Some(reason) => Some(reason.as_str()),
            None => None,
        }
    }

    #[must_use]
    pub const fn account_switch(&self) -> bool {
        self.affinity_telemetry.account_switch
    }

    #[must_use]
    pub const fn capacity_snapshot(&self) -> Option<AccountCapacitySnapshot> {
        self.capacity
    }

    /// 成功反馈只能从选择时观察到的绑定迁移，避免迟到请求覆盖较新 winner。
    #[must_use]
    pub(crate) const fn affinity_expected_account_id(&self) -> &ProviderAccountId {
        &self.affinity_expected_account_id
    }

    pub(crate) const fn preserves_session_binding(&self) -> bool {
        self.preserves_session_binding
    }
}

impl fmt::Debug for CodexCredentialLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CodexCredentialLease")
            .field("account", &self.account)
            .field("authentication", &"<redacted>")
            .field("cookies", &self.cookies)
            .field("installation_id", &"<pseudonymous>")
            .finish()
    }
}

#[derive(Debug, Error)]
pub enum CredentialSelectionError {
    #[error(transparent)]
    Policy(gateway_core::engine::account_scheduling::AccountPolicyError),
    #[error("no eligible Codex account")]
    NoEligibleCredential,
    #[error("upstream safety policy temporarily excludes accounts for this session")]
    SessionPolicyRestricted,
    #[error("account snapshot changed during selection")]
    AccountSnapshotChanged,
    #[error("all eligible accounts have exhausted quota")]
    QuotaExhausted,
    #[error("all eligible accounts reached configured quota usage limits")]
    QuotaUsageLimitReached,
    #[error("Codex account capacity is unavailable")]
    CapacityUnavailable { retry_after: Option<Duration> },
    #[error("Codex account data is invalid")]
    InvalidCredential,
    #[error("Codex account store is unavailable")]
    Store,
    #[error("Codex account lease runtime is unavailable")]
    Coordinator,
    #[error("Codex Cookie policy rejected the value")]
    CookiePolicy,
}

impl From<CredentialRepositoryError> for CredentialSelectionError {
    fn from(error: CredentialRepositoryError) -> Self {
        match error {
            CredentialRepositoryError::InvalidCredentialData => Self::InvalidCredential,
            CredentialRepositoryError::RevisionConflict => Self::AccountSnapshotChanged,
            CredentialRepositoryError::Store => Self::Store,
        }
    }
}

impl From<ProviderStoreError> for CredentialSelectionError {
    fn from(_: ProviderStoreError) -> Self {
        Self::Coordinator
    }
}

impl From<super::cookie::CookiePolicyError> for CredentialSelectionError {
    fn from(_: super::cookie::CookiePolicyError) -> Self {
        Self::CookiePolicy
    }
}

fn minimum_duration(current: Option<Duration>, candidate: Option<Duration>) -> Option<Duration> {
    match (current, candidate) {
        (Some(current), Some(candidate)) => Some(current.min(candidate)),
        (Some(current), None) => Some(current),
        (None, candidate) => candidate,
    }
}
