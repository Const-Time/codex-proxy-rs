//! Codex 账号 entitlement 的进程内快照，以及账号级 Redis 模型目录 cache。

mod cookies;
use cookies::CatalogPublication;

use std::collections::{BTreeMap, BTreeSet, HashMap, btree_map::Entry};
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

use super::selector::CredentialProtocol;
use gateway_protocol::anthropic::ANTHROPIC_PROTOCOL;

use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use gateway_core::account::{
    AccountCatalogObservation, CredentialState, OpaqueProviderData, ProviderAccount,
    ProviderAccountId,
};
use gateway_core::engine::provider::ProviderCatalogGeneration;
use gateway_core::provider_ports::{
    ProviderCatalogCacheKey, ProviderCatalogCachePort, ProviderCatalogScope,
};
use gateway_core::routing::{
    FrozenAccountScope, ProviderKind, ProviderModelDescriptor, UpstreamModelId,
};
use secrecy::ExposeSecret;
use thiserror::Error;
use tokio::sync::{Notify, OnceCell};
use uuid::Uuid;

use super::repository::{CodexCredentialRepository, CredentialRepositoryError};
use crate::transport::profile::CodexWireProfileState;
use crate::transport::{CodexBackendClient, CodexCatalogModel, CodexRequestContext};

const MAX_RESPONSE_ETAG_BYTES: usize = 256;
const ACCOUNT_CATALOG_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const MAX_ACCOUNT_CATALOG_MODELS: usize = 2_048;
const MODEL_CATALOG_TIMEOUT: Duration = Duration::from_secs(15);
/// 账号重试与手动刷新等待完整响应，避免慢目录被 15 秒总预算截断
const MANUAL_CATALOG_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONCURRENT_CATALOGS: usize = 4;
const CATALOG_REFRESH_INTERVAL: Duration = Duration::from_secs(15 * 60);
const SCHEDULING_CATALOG_MAX_AGE: Duration = Duration::from_secs(30 * 60);
const CATALOG_BACKOFF_BASE: Duration = Duration::from_secs(60);
const CATALOG_BACKOFF_MAX: Duration = Duration::from_secs(30 * 60);

#[derive(Default, Clone, Copy)]
struct CatalogRefreshBackoff {
    failures: u32,
    retry_at: Option<SystemTime>,
}

/// OpenAI 按账号、凭据版本与套餐隔离的模型目录作用域。
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CodexCatalogScope(ProviderCatalogScope);

impl CodexCatalogScope {
    /// 从账号已验证的套餐事实构造目录作用域。
    pub fn for_account(account: &ProviderAccount) -> Result<Self, CodexCredentialCatalogError> {
        Self::at_revision(account, account.revision())
    }

    fn at_revision(
        account: &ProviderAccount,
        revision: gateway_core::account::CredentialRevision,
    ) -> Result<Self, CodexCredentialCatalogError> {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(account.id().as_str());
        digest.update([0]);
        digest.update(
            account
                .plan_type()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase(),
        );
        ProviderCatalogScope::new(format!(
            "account:{}:{}",
            hex::encode(digest.finalize()),
            revision.get()
        ))
        .map(Self)
        .map_err(|_| CodexCredentialCatalogError::InvalidCredentialData)
    }

    /// 返回稳定的 Provider-owned 作用域。
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

/// Redis TTL cache 中一条可重建的账号模型目录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexAccountCatalog {
    scope: CodexCatalogScope,
    observed_at: DateTime<Utc>,
    models: Vec<String>,
}

impl CodexAccountCatalog {
    #[must_use]
    pub const fn new(
        scope: CodexCatalogScope,
        observed_at: DateTime<Utc>,
        models: Vec<String>,
    ) -> Self {
        Self {
            scope,
            observed_at,
            models,
        }
    }

    #[must_use]
    pub const fn scope(&self) -> &CodexCatalogScope {
        &self.scope
    }

    #[must_use]
    pub const fn observed_at(&self) -> DateTime<Utc> {
        self.observed_at
    }

    #[must_use]
    pub fn models(&self) -> &[String] {
        &self.models
    }
}

#[derive(Clone)]
pub struct CodexCredentialCatalogSnapshot {
    observed_at: SystemTime,
    models: Vec<CodexCatalogModel>,
    scope_catalogs: BTreeMap<CodexCatalogScope, CatalogScopeSnapshot>,
}

#[derive(Clone, PartialEq, Eq)]
struct CatalogScopeSnapshot {
    etag: Option<String>,
    // A successful refresh can acknowledge the Responses hint even when the
    // catalog endpoint omits its own ETag or reports it in another format.
    response_etag: Option<String>,
    models: Vec<String>,
    accounts: BTreeSet<ProviderAccountId>,
    observed_at: SystemTime,
    content: Arc<Vec<CodexCatalogModel>>,
}

impl CatalogScopeSnapshot {
    fn recognizes_etag(&self, etag: &str) -> bool {
        self.etag.as_deref() == Some(etag) || self.response_etag.as_deref() == Some(etag)
    }
}

impl CodexCredentialCatalogSnapshot {
    pub(crate) fn model_protocols(&self) -> BTreeMap<&str, ModelProtocols> {
        let mut protocols = BTreeMap::<_, ModelProtocols>::new();
        for entry in self.scope_catalogs.values() {
            for model in entry.content.iter() {
                let facts = protocols.entry(model.request_model().as_str()).or_default();
                if model.document().protocol() == ANTHROPIC_PROTOCOL {
                    facts.messages = true;
                    facts.messages_count |= model.supports_native_count();
                } else {
                    facts.responses = true;
                }
            }
        }
        protocols
    }
    #[must_use]
    pub const fn observed_at(&self) -> SystemTime {
        self.observed_at
    }

    #[must_use]
    pub fn models(&self) -> &[CodexCatalogModel] {
        &self.models
    }

    pub fn account_models(
        &self,
        account: &ProviderAccount,
    ) -> Result<Option<&[String]>, CodexCredentialCatalogError> {
        let scope = CodexCatalogScope::for_account(account)?;
        Ok(self
            .scope_catalogs
            .get(&scope)
            .map(|catalog| catalog.models.as_slice()))
    }

    /// 将 Provider 私有目录作用域投影为模型来源账号，供 Core 结合冻结政策过滤。
    #[must_use]
    pub fn model_catalog_accounts(&self) -> BTreeMap<&str, BTreeSet<ProviderAccountId>> {
        let mut accounts = BTreeMap::<&str, BTreeSet<ProviderAccountId>>::new();
        for catalog in self.scope_catalogs.values() {
            for model in &catalog.models {
                accounts
                    .entry(model.as_str())
                    .or_default()
                    .extend(catalog.accounts.iter().cloned());
            }
        }
        accounts
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ModelProtocols {
    pub responses: bool,
    pub messages: bool,
    pub messages_count: bool,
}

impl fmt::Debug for CodexCredentialCatalogSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CodexCredentialCatalogSnapshot")
            .field("observed_at", &self.observed_at)
            .field("model_count", &self.models.len())
            .field("scope_count", &self.scope_catalogs.len())
            .finish()
    }
}

#[derive(Debug, Clone, Error)]
pub enum CodexCredentialCatalogError {
    #[error("Codex model catalog has no eligible account")]
    NoEligibleCredential,
    #[error("Codex model catalog account data is invalid")]
    InvalidCredentialData,
    #[error("Codex model catalog upstream query failed: {detail}")]
    Upstream { detail: String },
    #[error("Codex model catalog cache is unavailable")]
    Cache,
    #[error("Codex model catalog ETag is invalid")]
    InvalidEtag,
    #[error("Codex model catalog changed during refresh")]
    ConcurrentUpdate,
}

#[derive(Default)]
struct CatalogCacheState {
    pending_etags: BTreeMap<CodexCatalogScope, String>,
    inflight_etags: BTreeMap<CodexCatalogScope, String>,
    revision: u64,
    generation: u64,
    cookie_updates: BTreeMap<CodexCatalogScope, tokio::sync::watch::Receiver<()>>,
    active_publications: usize,
    cookie_moves: Vec<(CodexCatalogScope, CodexCatalogScope)>,
    snapshot: Option<CodexCredentialCatalogSnapshot>,
}

impl CatalogCacheState {
    fn recognizes_etag(&self, scope: &CodexCatalogScope, etag: &str) -> bool {
        self.snapshot
            .as_ref()
            .and_then(|s| s.scope_catalogs.get(scope))
            .is_some_and(|entry| entry.recognizes_etag(etag))
            || self.pending_etags.get(scope).is_some_and(|tag| tag == etag)
            || self
                .inflight_etags
                .get(scope)
                .is_some_and(|tag| tag == etag)
    }
}

type ClientCatalogResult = Result<Vec<ProviderModelDescriptor>, CodexCredentialCatalogError>;

struct FetchedAccountModels {
    observed_at: SystemTime,
    models: Vec<CodexCatalogModel>,
    etag: Option<String>,
}

struct FetchedCatalog {
    snapshot: CodexCredentialCatalogSnapshot,
    refresh_error: Option<CodexCredentialCatalogError>,
}

impl From<CredentialRepositoryError> for CodexCredentialCatalogError {
    fn from(_: CredentialRepositoryError) -> Self {
        Self::InvalidCredentialData
    }
}

#[derive(Clone)]
pub struct CodexCredentialCatalogService {
    repository: CodexCredentialRepository,
    profile: CodexWireProfileState,
    http: reqwest::Client,
    base_url: String,
    account_catalog_cache: Arc<dyn ProviderCatalogCachePort>,
    cache: Arc<RwLock<CatalogCacheState>>,
    restored: Arc<OnceCell<()>>,
    refresh_lock: Arc<tokio::sync::Mutex<()>>,
    etag_notification: Arc<Notify>,
    refresh_backoff: Arc<Mutex<HashMap<String, CatalogRefreshBackoff>>>,
}

impl CodexCredentialCatalogService {
    pub fn new(
        repository: CodexCredentialRepository,
        profile: CodexWireProfileState,
        http: reqwest::Client,
        base_url: String,
        account_catalog_cache: Arc<dyn ProviderCatalogCachePort>,
    ) -> Self {
        Self {
            repository,
            profile,
            http,
            base_url,
            account_catalog_cache,
            cache: Arc::new(RwLock::new(CatalogCacheState::default())),
            restored: Arc::new(OnceCell::new()),
            refresh_lock: Arc::new(tokio::sync::Mutex::new(())),
            etag_notification: Arc::new(Notify::new()),
            refresh_backoff: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// 只读取当前账号目录证据；模型请求不等待上游目录网络调用。
    pub async fn client_model_catalog(
        &self,
        scope: &FrozenAccountScope,
        _client_version: &str,
    ) -> ClientCatalogResult {
        self.restored_snapshot().await?;
        let mut accounts = self.repository.list_for_provider().await?;
        self.wait_for_cookies(&accounts).await?;
        let snapshot = self
            .cached()?
            .ok_or(CodexCredentialCatalogError::NoEligibleCredential)?;
        accounts.retain(|a| scope.allows(a.id()) && eligible_catalog_account(a, SystemTime::now()));
        accounts.sort_by(|a, b| a.id().cmp(b.id()));
        let mut selected = BTreeMap::new();
        let mut available = false;
        for (account_index, account) in accounts.into_iter().enumerate() {
            let key = CodexCatalogScope::for_account(&account)?;
            let Some(catalog) = snapshot.scope_catalogs.get(&key) else {
                self.schedule_refresh();
                continue;
            };
            available = true;
            for (model_index, model) in catalog.content.iter().enumerate() {
                if model.document().protocol() == ANTHROPIC_PROTOCOL {
                    continue;
                }
                let id = model.request_model();
                if !account.model_access().allows(id.as_str())
                    || !scope.allows_model(account.id(), id.as_str())
                {
                    continue;
                }
                let native = model.document().protocol() == "codex";
                let descriptor = ProviderModelDescriptor {
                    model: id.clone(),
                    content: if native {
                        gateway_core::routing::ProviderModelContent::Native(
                            model.document().clone(),
                        )
                    } else {
                        gateway_core::routing::ProviderModelContent::Adapted(
                            gateway_core::routing::ModelPresentation::new(
                                Some(model.display_name().to_owned()),
                                None,
                            )
                            .with_agent_tools(true, false),
                        )
                    },
                };
                match selected.entry(id.clone()) {
                    Entry::Vacant(entry) => {
                        entry.insert((native, account_index, model_index, descriptor));
                    }
                    Entry::Occupied(mut entry) if native && !entry.get().0 => {
                        entry.insert((native, account_index, model_index, descriptor));
                    }
                    Entry::Occupied(_) => {}
                }
            }
        }
        if !available {
            return Err(CodexCredentialCatalogError::NoEligibleCredential);
        }
        let mut selected: Vec<_> = selected.into_values().collect();
        selected.sort_by_key(|(native, account, model, _)| (!native, *account, *model));
        Ok(selected.into_iter().map(|(_, _, _, model)| model).collect())
    }

    fn schedule_refresh(&self) {
        self.etag_notification.notify_one();
    }

    #[must_use]
    pub fn catalog_generation(&self) -> ProviderCatalogGeneration {
        let cache = self
            .cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ProviderCatalogGeneration::new(cache.generation)
    }

    pub fn cached(
        &self,
    ) -> Result<Option<CodexCredentialCatalogSnapshot>, CodexCredentialCatalogError> {
        Ok(self
            .cache
            .read()
            .map_err(|_| CodexCredentialCatalogError::Cache)?
            .snapshot
            .as_ref()
            .cloned())
    }

    /// 读取账号当前凭据的模型 entitlement；不触发网络。
    pub fn cached_account_models(
        &self,
        account: &ProviderAccount,
    ) -> Result<Option<Vec<String>>, CodexCredentialCatalogError> {
        let Some(snapshot) = self.cached()? else {
            return Ok(None);
        };
        snapshot
            .account_models(account)
            .map(|models| models.map(<[String]>::to_vec))
    }

    pub(crate) fn account_advertises_tier(
        &self,
        account: &ProviderAccount,
        model: &str,
        tier: &str,
    ) -> bool {
        self.observed_model_support_matching(account, model, |candidate| {
            candidate.document().protocol() != ANTHROPIC_PROTOCOL
                && candidate
                    .capabilities()
                    .service_tiers()
                    .iter()
                    .any(|entry| entry.id() == tier)
        })
        .ok()
        .flatten()
            == Some(true)
    }

    /// 账号当前目录是否接受 `low` 推理强度但不再接受 `none`。
    pub(crate) fn should_replace_none_with_low(
        &self,
        account: &ProviderAccount,
        model: &str,
    ) -> bool {
        self.observed_model_support_matching(account, model, |candidate| {
            let levels = candidate.capabilities().reasoning_efforts();
            levels.iter().any(|level| level == "low") && !levels.iter().any(|level| level == "none")
        })
        .ok()
        .flatten()
            == Some(true)
    }

    pub fn observed_model_support(
        &self,
        account: &ProviderAccount,
        model: &str,
    ) -> Result<Option<bool>, CodexCredentialCatalogError> {
        self.observed_model_support_matching(account, model, |_| true)
    }

    pub(crate) fn observed_model_support_for_protocol(
        &self,
        account: &ProviderAccount,
        model: &str,
        protocol: CredentialProtocol,
    ) -> Result<Option<bool>, CodexCredentialCatalogError> {
        self.observed_model_support_matching(account, model, |entry| match protocol {
            CredentialProtocol::Responses => entry.document().protocol() != ANTHROPIC_PROTOCOL,
            CredentialProtocol::Messages => entry.document().protocol() == ANTHROPIC_PROTOCOL,
            CredentialProtocol::MessagesCount => entry.supports_native_count(),
            CredentialProtocol::Diagnostic => true,
        })
    }

    fn observed_model_support_matching(
        &self,
        account: &ProviderAccount,
        model: &str,
        matches: impl Fn(&CodexCatalogModel) -> bool,
    ) -> Result<Option<bool>, CodexCredentialCatalogError> {
        let Some(snapshot) = self.cached()? else {
            return Ok(None);
        };
        // A missing scope is unobserved, not an authoritative empty model list.
        let scope = CodexCatalogScope::for_account(account)?;
        Ok(snapshot
            .scope_catalogs
            .get(&scope)
            .filter(|entry| {
                entry
                    .observed_at
                    .elapsed()
                    .is_ok_and(|age| age < SCHEDULING_CATALOG_MAX_AGE)
            })
            .map(|entry| {
                entry.content.iter().any(|candidate| {
                    candidate.request_model().as_str() == model && matches(candidate)
                })
            }))
    }

    /// 优先读取账号目录 cache；缺失时才用当前账号自身实时填充。
    pub async fn cached_or_refresh_account_catalog(
        &self,
        account: &ProviderAccount,
    ) -> Result<CodexAccountCatalog, CodexCredentialCatalogError> {
        if let Some(catalog) = self.read_account_catalog(account).await? {
            return Ok(catalog);
        }
        self.fetch_and_cache_account_catalog(account).await
    }

    /// 实时刷新指定账号本身的模型集合，并覆盖可重建 Redis cache。
    pub async fn refresh_account_catalog(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<CodexAccountCatalog, CodexCredentialCatalogError> {
        let account = self
            .repository
            .store()
            .get_account(account_id)
            .await
            .map_err(|_| CodexCredentialCatalogError::InvalidCredentialData)?
            .filter(|account| account.provider().as_str() == "openai")
            .ok_or(CodexCredentialCatalogError::NoEligibleCredential)?;
        self.fetch_and_cache_account_catalog(&account).await
    }

    async fn fetch_and_cache_account_catalog(
        &self,
        account: &ProviderAccount,
    ) -> Result<CodexAccountCatalog, CodexCredentialCatalogError> {
        // Apply the same budget while waiting for the shared catalog refresh lock.
        tokio::time::timeout(
            MANUAL_CATALOG_TIMEOUT,
            self.fetch_and_publish_account_catalog(account),
        )
        .await
        .map_err(|_| CodexCredentialCatalogError::Upstream {
            detail: "model catalog timed out".to_owned(),
        })?
    }

    async fn fetch_and_publish_account_catalog(
        &self,
        account: &ProviderAccount,
    ) -> Result<CodexAccountCatalog, CodexCredentialCatalogError> {
        let _refresh = self.refresh_lock.lock().await;
        match self.restored_snapshot().await {
            Ok(_) | Err(CodexCredentialCatalogError::NoEligibleCredential) => {}
            Err(error) => return Err(error),
        }
        let revision = self.cache_revision()?;
        let mut snapshot = self
            .cached()?
            .unwrap_or_else(|| snapshot_from_scopes(BTreeMap::new()));
        let scope = CodexCatalogScope::for_account(account)?;
        let client = CodexBackendClient::new(
            self.http.clone(),
            self.base_url.clone(),
            CodexWireProfileState::new(self.profile.snapshot()),
        );
        let fetched = self
            .fetch_account_models(&client, account, None, MANUAL_CATALOG_TIMEOUT)
            .await?;
        let catalog = CodexAccountCatalog::new(
            scope.clone(),
            fetched.observed_at.into(),
            model_ids(&fetched.models),
        );
        self.replace_account_catalog(&catalog).await?;
        snapshot
            .scope_catalogs
            .retain(|_, entry| !entry.accounts.contains(account.id()));
        snapshot.scope_catalogs.insert(
            scope,
            CatalogScopeSnapshot {
                etag: fetched.etag,
                response_etag: None,
                models: catalog.models.clone(),
                accounts: BTreeSet::from([account.id().clone()]),
                observed_at: fetched.observed_at,
                content: Arc::new(fetched.models),
            },
        );
        self.commit_catalog(
            revision,
            FetchedCatalog {
                snapshot: snapshot_from_scopes(snapshot.scope_catalogs),
                refresh_error: None,
            },
        )?;
        Ok(catalog)
    }

    /// 读取当前账号自身的目录 cache，不触发上游请求。
    pub async fn read_account_catalog(
        &self,
        account: &ProviderAccount,
    ) -> Result<Option<CodexAccountCatalog>, CodexCredentialCatalogError> {
        let scope = CodexCatalogScope::for_account(account)?;
        self.wait_for_cookies(std::slice::from_ref(account)).await?;
        if let Ok(Some(catalog)) = self.read_cached_catalog(&scope).await {
            return Ok(Some(catalog));
        }
        let snapshot = match self.restored_snapshot().await {
            Ok(snapshot) => snapshot,
            Err(CodexCredentialCatalogError::NoEligibleCredential) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(snapshot.scope_catalogs.get(&scope).map(|entry| {
            CodexAccountCatalog::new(
                scope.clone(),
                entry.observed_at.into(),
                entry.models.clone(),
            )
        }))
    }

    pub async fn restored_snapshot(
        &self,
    ) -> Result<CodexCredentialCatalogSnapshot, CodexCredentialCatalogError> {
        if let Some(cached) = self.cached()? {
            return Ok(cached);
        }
        self.restored
            .get_or_try_init(|| async {
                if self.cached()?.is_none() {
                    self.restore_catalogs().await?;
                }
                Ok::<(), CodexCredentialCatalogError>(())
            })
            .await?;
        self.schedule_refresh();
        self.cached()?
            .ok_or(CodexCredentialCatalogError::NoEligibleCredential)
    }

    /// 显式目录同步；普通模型能力与 picker 请求仅使用 restored_snapshot。
    pub async fn synchronize(
        &self,
    ) -> Result<CodexCredentialCatalogSnapshot, CodexCredentialCatalogError> {
        if let Some(snapshot) = self.cached()? {
            return Ok(snapshot);
        }
        let _refresh = self.refresh_lock.lock().await;
        let revision = self.cache_revision()?;
        let fetched = self.fetch_catalog(true).await?;
        self.commit_catalog(revision, fetched)
    }

    async fn restore_catalogs(&self) -> Result<(), CodexCredentialCatalogError> {
        let revision = self.cache_revision()?;
        let provider =
            ProviderKind::new("openai").map_err(|_| CodexCredentialCatalogError::Cache)?;
        let accounts = self.repository.list_for_provider().await?;
        let accounts: BTreeMap<_, _> = accounts
            .into_iter()
            .filter(|a| eligible_catalog_account(a, SystemTime::now()))
            .map(|a| (a.id().clone(), a))
            .collect();
        let stored = self
            .repository
            .store()
            .load_account_catalogs(&provider)
            .await
            .map_err(|_| CodexCredentialCatalogError::Cache)?;
        let mut scopes = BTreeMap::new();
        for group in stored {
            let Ok(decoded) = crate::transport::CodexModelCatalogSnapshot::restore(&group.document)
            else {
                continue;
            };
            let content = Arc::new(decoded.models().to_vec());
            for observation in group.accounts {
                let Some(account) = accounts.get(&observation.account_id).filter(|a| {
                    a.revision() == observation.revision
                        && a.plan_type() == observation.plan.as_deref()
                }) else {
                    continue;
                };
                scopes.insert(
                    CodexCatalogScope::for_account(account)?,
                    CatalogScopeSnapshot {
                        etag: observation.etag,
                        response_etag: None,
                        models: model_ids(&content),
                        accounts: BTreeSet::from([account.id().clone()]),
                        observed_at: observation.observed_at,
                        content: Arc::clone(&content),
                    },
                );
            }
        }
        // No observation is different from an observed empty catalog. Let Core
        // retain its existing cold-start catalog until a background fetch succeeds.
        if scopes.is_empty() {
            return Ok(());
        }
        let mut union = BTreeMap::new();
        for entry in scopes.values() {
            for model in entry.content.iter() {
                match union.entry(model.request_model().as_str().to_owned()) {
                    Entry::Vacant(entry) => {
                        entry.insert(model.clone());
                    }
                    Entry::Occupied(mut entry)
                        if catalog_protocol_precedence(model)
                            > catalog_protocol_precedence(entry.get()) =>
                    {
                        entry.insert(model.clone());
                    }
                    Entry::Occupied(_) => {}
                }
            }
        }
        self.commit_catalog(
            revision,
            FetchedCatalog {
                snapshot: CodexCredentialCatalogSnapshot {
                    observed_at: SystemTime::now(),
                    models: union.into_values().collect(),
                    scope_catalogs: scopes,
                },
                refresh_error: None,
            },
        )?;
        Ok(())
    }

    fn catalog_refresh_deferred(&self, scope: &CodexCatalogScope) -> bool {
        let now = SystemTime::now();
        self.refresh_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope.as_str())
            .and_then(|state| state.retry_at)
            .is_some_and(|retry_at| retry_at > now)
    }

    fn record_catalog_failure(&self, scope: &CodexCatalogScope) {
        let now = SystemTime::now();
        let mut backoff = self
            .refresh_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = backoff.entry(scope.as_str().to_owned()).or_default();
        state.failures = state.failures.saturating_add(1);
        let exponent = state.failures.saturating_sub(1).min(5);
        let delay = CATALOG_BACKOFF_BASE
            .saturating_mul(1_u32 << exponent)
            .min(CATALOG_BACKOFF_MAX);
        state.retry_at = now.checked_add(delay);
    }

    fn clear_catalog_failure(&self, scope: &CodexCatalogScope) {
        self.refresh_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(scope.as_str());
    }

    async fn fetch_catalog(
        &self,
        force: bool,
    ) -> Result<FetchedCatalog, CodexCredentialCatalogError> {
        let accounts = self.repository.list_for_provider().await?;
        self.wait_for_cookies(&accounts).await?;
        // Read the catalog and the claimed versions under the same lock, so a
        // confirmed cookie move cannot split these two views across revisions.
        let (previous, claims) = {
            let cache = self
                .cache
                .read()
                .map_err(|_| CodexCredentialCatalogError::Cache)?;
            let claims = if force {
                cache.inflight_etags.clone()
            } else {
                BTreeMap::new()
            };
            (cache.snapshot.clone(), claims)
        };
        let mut groups: Vec<_> = catalog_candidates_by_scope(accounts)?.into_iter().collect();
        groups.sort_by(|(_, left), (_, right)| left.id().cmp(right.id()));
        let client = CodexBackendClient::new(
            self.http.clone(),
            self.base_url.clone(),
            CodexWireProfileState::new(self.profile.snapshot()),
        );
        let mut union = BTreeMap::<String, CodexCatalogModel>::new();
        let mut union_order = Vec::new();
        let mut scope_catalogs = BTreeMap::new();
        let mut last_error = None;
        let mut fresh_scopes = 0;
        let client = &client;
        let previous_ref = previous.as_ref();
        let catalogs = stream::iter(groups)
            .then(|(scope, account)| {
                let cached = previous_ref.and_then(|s| s.scope_catalogs.get(&scope));
                let claim = claims.get(&scope);
                let requested = force
                    && (claims.is_empty()
                        || claim.is_some_and(|tag| {
                            !cached.is_some_and(|entry| entry.recognizes_etag(tag))
                        }));
                let deferred = !requested && self.catalog_refresh_deferred(&scope);
                let reuse = !requested
                    && cached.is_some_and(|entry| {
                        entry
                            .observed_at
                            .elapsed()
                            .is_ok_and(|age| age < CATALOG_REFRESH_INTERVAL)
                    });
                async move {
                    // Only throttle real network calls, not accounts with fresh evidence.
                    if !deferred && !reuse {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    (scope, account, deferred, reuse)
                }
            })
            .map(|(scope, account, deferred, reuse)| async move {
                let result = if deferred || reuse {
                    None
                } else {
                    Some(
                        self.fetch_account_models(client, &account, None, MODEL_CATALOG_TIMEOUT)
                            .await,
                    )
                };
                (scope, account, result, deferred)
            })
            .buffered(MAX_CONCURRENT_CATALOGS);
        futures::pin_mut!(catalogs);
        while let Some((scope, account, result, deferred)) = catalogs.next().await {
            let cached = previous_ref.and_then(|s| s.scope_catalogs.get(&scope));
            let entry = match result {
                Some(Ok(fetched)) => {
                    fresh_scopes += 1;
                    self.clear_catalog_failure(&scope);
                    let models = model_ids(&fetched.models);
                    self.replace_account_catalog(&CodexAccountCatalog::new(
                        scope.clone(),
                        fetched.observed_at.into(),
                        models.clone(),
                    ))
                    .await?;
                    CatalogScopeSnapshot {
                        etag: fetched.etag,
                        response_etag: claims.get(&scope).cloned(),
                        models,
                        accounts: BTreeSet::from([account.id().clone()]),
                        observed_at: fetched.observed_at,
                        content: Arc::new(fetched.models),
                    }
                }
                Some(Err(error)) => {
                    self.record_catalog_failure(&scope);
                    // Log only scope and classification: upstream text can contain secrets.
                    tracing::warn!(
                        scope = scope.as_str(),
                        retained = cached.is_some(),
                        "OpenAI model catalog scope refresh failed; preserving prior evidence or unknown support"
                    );
                    last_error = Some(error);
                    let Some(entry) = cached else { continue };
                    entry.clone()
                }
                None => {
                    if !deferred {
                        fresh_scopes += 1;
                    }
                    // Do not extend Redis TTL, touch Postgres, or clone the model document.
                    let Some(entry) = cached else { continue };
                    entry.clone()
                }
            };
            for model in entry.content.iter() {
                let id = model.request_model().as_str().to_owned();
                match union.entry(id) {
                    Entry::Vacant(entry) => {
                        union_order.push(entry.key().clone());
                        entry.insert(model.clone());
                    }
                    Entry::Occupied(mut entry) => {
                        // 原生目录含完整能力证据，同名 API ID 不能覆盖它，也不能跨来源拼字段。
                        if catalog_protocol_precedence(model)
                            > catalog_protocol_precedence(entry.get())
                        {
                            entry.insert(model.clone());
                        }
                    }
                }
            }
            scope_catalogs.insert(scope, entry);
        }
        // A failed targeted refresh must be retried even if every other account
        // is in backoff. A completely deferred cold start has no valid catalog.
        if fresh_scopes == 0 {
            if let Some(error) = last_error.as_ref() {
                return Err(error.clone());
            }
            if scope_catalogs.is_empty() {
                return Err(CodexCredentialCatalogError::Upstream {
                    detail: "model catalog refresh deferred".to_owned(),
                });
            }
        }
        let observed_at = SystemTime::now();
        let snapshot = CodexCredentialCatalogSnapshot {
            observed_at,
            models: union_order
                .into_iter()
                .filter_map(|id| union.remove(&id))
                .collect(),
            scope_catalogs,
        };
        Ok(FetchedCatalog {
            snapshot,
            refresh_error: last_error,
        })
    }

    async fn replace_account_catalog(
        &self,
        catalog: &CodexAccountCatalog,
    ) -> Result<(), CodexCredentialCatalogError> {
        let key = self.account_catalog_key(catalog.scope())?;
        let document = encode_account_catalog(catalog);
        self.account_catalog_cache
            .replace(&key, &document, ACCOUNT_CATALOG_CACHE_TTL)
            .await
            .map_err(|_| CodexCredentialCatalogError::Cache)
    }

    async fn read_cached_catalog(
        &self,
        scope: &CodexCatalogScope,
    ) -> Result<Option<CodexAccountCatalog>, CodexCredentialCatalogError> {
        let key = self.account_catalog_key(scope)?;
        self.account_catalog_cache
            .read(&key)
            .await
            .map_err(|_| CodexCredentialCatalogError::Cache)?
            .map(|document| decode_account_catalog(scope, document))
            .transpose()
    }

    fn account_catalog_key(
        &self,
        scope: &CodexCatalogScope,
    ) -> Result<ProviderCatalogCacheKey, CodexCredentialCatalogError> {
        let provider_kind =
            ProviderKind::new("openai").map_err(|_| CodexCredentialCatalogError::Cache)?;
        Ok(ProviderCatalogCacheKey::new(provider_kind, scope.0.clone()))
    }

    async fn fetch_account_models(
        &self,
        client: &CodexBackendClient,
        account: &ProviderAccount,
        client_version: Option<&str>,
        timeout: Duration,
    ) -> Result<FetchedAccountModels, CodexCredentialCatalogError> {
        tokio::time::timeout(timeout, async {
            let credential = self
                .repository
                .load_runtime_credential(account)
                .await
                .map_err(|_| CodexCredentialCatalogError::InvalidCredentialData)?;
            let request_id = format!("catalog_{}", Uuid::now_v7().simple());
            let authorization = credential
                .authentication
                .authorization_header()
                .map_err(|_| CodexCredentialCatalogError::InvalidCredentialData)?;
            let client = if matches!(&credential.authentication, super::CodexRuntimeAuthentication::ApiKey(auth)
                if auth.configuration.protocol == super::ApiKeyProtocol::Messages) {
                client.for_messages_account(account, &credential.authentication)
            } else {
                client.for_account(account).map(|client| client.with_authentication(&credential.authentication))
            }
                .map_err(|error| CodexCredentialCatalogError::Upstream {
                    detail: error.to_string(),
                })?;
            let result = client
                .fetch_models_with_context(
                    CodexRequestContext::auxiliary(
                        authorization.expose_secret(),
                        account.upstream_account_id(),
                        &request_id,
                        None,
                    ),
                    client_version,
                )
                .await;
            let snapshot = result.map_err(|error| CodexCredentialCatalogError::Upstream {
                detail: error.to_string(),
            })?;
            let observed_at = SystemTime::now();
            let observation = AccountCatalogObservation {
                account_id: account.id().clone(),
                revision: account.revision(),
                plan: account.plan_type().map(str::to_owned),
                etag: snapshot.etag().map(str::to_owned),
                observed_at,
            };
            let saved = self
                .repository
                .store()
                .save_account_catalog(&observation, snapshot.document())
                .await
                .map_err(|_| CodexCredentialCatalogError::Cache)?;
            if !saved {
                return Err(CodexCredentialCatalogError::ConcurrentUpdate);
            }
            Ok(FetchedAccountModels {
                models: snapshot.models().to_vec(),
                etag: observation.etag,
                observed_at,
            })
        })
        .await
        .map_err(|_| CodexCredentialCatalogError::Upstream {
            detail: "model catalog timed out".to_owned(),
        })?
    }

    pub fn invalidate(&self) -> Result<(), CodexCredentialCatalogError> {
        let mut cache = self
            .cache
            .write()
            .map_err(|_| CodexCredentialCatalogError::Cache)?;
        // Keep unchanged accounts' negative entitlement evidence while refreshing.
        // Current account revision and plan still fence every lookup.
        cache.revision = cache.revision.saturating_add(1);
        drop(cache);
        self.schedule_refresh();
        Ok(())
    }

    /// 版本只在本账号、凭据版本和套餐内比较。请求路径只发通知，不访问上游。
    pub fn observe_response_etag(
        &self,
        account: &ProviderAccount,
        etag: &str,
    ) -> Result<bool, CodexCredentialCatalogError> {
        validate_response_etag(etag)?;
        let scope = CodexCatalogScope::for_account(account)?;
        // Matching versions are the hot path and only require shared access.
        if self
            .cache
            .read()
            .map_err(|_| CodexCredentialCatalogError::Cache)?
            .recognizes_etag(&scope, etag)
        {
            return Ok(false);
        }
        let mut cache = self
            .cache
            .write()
            .map_err(|_| CodexCredentialCatalogError::Cache)?;
        if cache.recognizes_etag(&scope, etag) {
            return Ok(false);
        }
        cache.pending_etags.insert(scope, etag.to_owned());
        drop(cache);
        self.schedule_refresh();
        Ok(true)
    }

    /// 等待并认领一次需要强制刷新的 Provider 目录。
    pub async fn wait_for_etag_refresh(&self) -> bool {
        self.etag_notification.notified().await;
        self.begin_pending_etag_refresh()
    }

    /// 刷新缺失或过期的账号目录，但不接管 ETag daemon 已认领的刷新状态。
    ///
    /// 周期 worker 与 ETag daemon 可以同时请求目录；只有后者可以完成
    /// `inflight` ETag 的状态转换，避免周期刷新错误地确认另一个请求的版本。
    pub async fn refresh_catalogs(
        &self,
    ) -> Result<CodexCredentialCatalogSnapshot, CodexCredentialCatalogError> {
        self.refresh_inner(false).await
    }

    /// 已认领通知时只强制刷新对应账号。手工刷新仍可强制更新全部账号。
    pub async fn refresh(
        &self,
    ) -> Result<CodexCredentialCatalogSnapshot, CodexCredentialCatalogError> {
        let result = self.refresh_inner(true).await;
        self.finish_etag_refresh(
            result.is_err()
                && !matches!(
                    result,
                    Err(CodexCredentialCatalogError::NoEligibleCredential)
                ),
        )?;
        result
    }

    async fn refresh_inner(
        &self,
        force: bool,
    ) -> Result<CodexCredentialCatalogSnapshot, CodexCredentialCatalogError> {
        let _refresh = self.refresh_lock.lock().await;
        self.restored
            .get_or_try_init(|| async {
                if self.cached()?.is_none() {
                    self.restore_catalogs().await?;
                }
                Ok::<(), CodexCredentialCatalogError>(())
            })
            .await?;
        let cache_revision = self.cache_revision()?;
        let fetched = self.fetch_catalog(force).await?;
        let error = fetched.refresh_error.clone();
        let snapshot = self.commit_catalog(cache_revision, fetched)?;
        // Healthy scopes acknowledge their own hints. Return any error so the
        // daemon applies backoff before retrying the remaining scopes.
        match error {
            Some(error) => Err(error),
            None => Ok(snapshot),
        }
    }

    fn begin_pending_etag_refresh(&self) -> bool {
        let Ok(mut cache) = self.cache.write() else {
            return false;
        };
        if cache.pending_etags.is_empty() || !cache.inflight_etags.is_empty() {
            return false;
        }
        cache.inflight_etags = std::mem::take(&mut cache.pending_etags);
        true
    }

    fn finish_etag_refresh(&self, retry: bool) -> Result<(), CodexCredentialCatalogError> {
        let mut cache = self
            .cache
            .write()
            .map_err(|_| CodexCredentialCatalogError::Cache)?;
        let claims = std::mem::take(&mut cache.inflight_etags);
        if retry {
            for (scope, tag) in claims {
                // A partial publication can already have advanced healthy accounts.
                if !cache
                    .snapshot
                    .as_ref()
                    .and_then(|s| s.scope_catalogs.get(&scope))
                    .is_some_and(|entry| entry.recognizes_etag(&tag))
                {
                    cache.pending_etags.entry(scope).or_insert(tag);
                }
            }
        }
        if !cache.pending_etags.is_empty() {
            self.schedule_refresh();
        }
        Ok(())
    }

    fn commit_catalog(
        &self,
        publication: CatalogPublication<'_>,
        fetched: FetchedCatalog,
    ) -> Result<CodexCredentialCatalogSnapshot, CodexCredentialCatalogError> {
        let mut snapshot = fetched.snapshot;
        let mut cache = self
            .cache
            .write()
            .map_err(|_| CodexCredentialCatalogError::Cache)?;
        if cache.revision != publication.revision {
            return Err(CodexCredentialCatalogError::ConcurrentUpdate);
        }
        for (old, next) in &cache.cookie_moves[publication.start..] {
            snapshot.transfer_cookies(old, next);
        }
        let changed = cache
            .snapshot
            .as_ref()
            .is_none_or(|existing| !same_catalog(existing, &snapshot));
        cache.snapshot = Some(snapshot.clone());
        cache.revision = cache.revision.saturating_add(1);
        if changed {
            cache.generation = cache.generation.saturating_add(1);
        }
        drop(cache);
        Ok(snapshot)
    }
}

fn model_ids(models: &[CodexCatalogModel]) -> Vec<String> {
    models
        .iter()
        .map(|model| model.request_model().as_str().to_owned())
        .collect()
}

fn catalog_candidates_by_scope(
    accounts: Vec<ProviderAccount>,
) -> Result<BTreeMap<CodexCatalogScope, ProviderAccount>, CodexCredentialCatalogError> {
    let now = SystemTime::now();
    let mut groups = BTreeMap::<CodexCatalogScope, ProviderAccount>::new();
    for account in accounts
        .into_iter()
        .filter(|account| eligible_catalog_account(account, now))
    {
        let scope = CodexCatalogScope::for_account(&account)?;
        groups.insert(scope, account);
    }
    if groups.is_empty() {
        return Err(CodexCredentialCatalogError::NoEligibleCredential);
    }
    Ok(groups)
}

fn encode_account_catalog(catalog: &CodexAccountCatalog) -> OpaqueProviderData {
    let mut document = serde_json::Map::new();
    document.insert("version".to_owned(), serde_json::Value::from(1));
    document.insert(
        "scope".to_owned(),
        serde_json::Value::String(catalog.scope().as_str().to_owned()),
    );
    document.insert(
        "observedAt".to_owned(),
        serde_json::Value::String(catalog.observed_at().to_rfc3339()),
    );
    document.insert(
        "models".to_owned(),
        serde_json::Value::Array(
            catalog
                .models()
                .iter()
                .cloned()
                .map(serde_json::Value::String)
                .collect(),
        ),
    );
    OpaqueProviderData::new(document)
}

fn decode_account_catalog(
    scope: &CodexCatalogScope,
    document: OpaqueProviderData,
) -> Result<CodexAccountCatalog, CodexCredentialCatalogError> {
    let mut fields = document.into_inner();
    if fields.remove("version").and_then(|value| value.as_u64()) != Some(1) {
        return Err(CodexCredentialCatalogError::Cache);
    }
    if fields
        .remove("scope")
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .as_deref()
        != Some(scope.as_str())
    {
        return Err(CodexCredentialCatalogError::Cache);
    }
    let observed_at = fields
        .remove("observedAt")
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .and_then(|value| DateTime::parse_from_rfc3339(&value).ok())
        .map(|value| value.with_timezone(&Utc))
        .ok_or(CodexCredentialCatalogError::Cache)?;
    let values = fields
        .remove("models")
        .and_then(|value| value.as_array().cloned())
        .filter(|models| !models.is_empty() && models.len() <= MAX_ACCOUNT_CATALOG_MODELS)
        .ok_or(CodexCredentialCatalogError::Cache)?;
    if !fields.is_empty() {
        return Err(CodexCredentialCatalogError::Cache);
    }
    let mut seen = BTreeSet::new();
    let mut models = Vec::with_capacity(values.len());
    for value in values {
        let value = value
            .as_str()
            .map(ToOwned::to_owned)
            .ok_or(CodexCredentialCatalogError::Cache)?;
        let model = UpstreamModelId::new(value).map_err(|_| CodexCredentialCatalogError::Cache)?;
        if !seen.insert(model.as_str().to_owned()) {
            return Err(CodexCredentialCatalogError::Cache);
        }
        models.push(model.as_str().to_owned());
    }
    Ok(CodexAccountCatalog::new(scope.clone(), observed_at, models))
}

fn same_catalog(
    left: &CodexCredentialCatalogSnapshot,
    right: &CodexCredentialCatalogSnapshot,
) -> bool {
    left.models == right.models
        && left.scope_catalogs.len() == right.scope_catalogs.len()
        && left.scope_catalogs.iter().all(|(scope, a)| {
            right.scope_catalogs.get(scope).is_some_and(|b| {
                a.models == b.models && a.accounts == b.accounts && a.content == b.content
            })
        })
}

fn validate_response_etag(etag: &str) -> Result<(), CodexCredentialCatalogError> {
    if etag.is_empty() || etag.len() > MAX_RESPONSE_ETAG_BYTES || etag.chars().any(char::is_control)
    {
        return Err(CodexCredentialCatalogError::InvalidEtag);
    }
    Ok(())
}

fn eligible_catalog_account(account: &ProviderAccount, now: SystemTime) -> bool {
    account.enabled()
        && account
            .access_token_expires_at()
            .is_none_or(|expires_at| expires_at > now)
        && matches!(
            account.credential_state(),
            CredentialState::Unknown | CredentialState::Ready
        )
}

fn snapshot_from_scopes(
    scope_catalogs: BTreeMap<CodexCatalogScope, CatalogScopeSnapshot>,
) -> CodexCredentialCatalogSnapshot {
    let mut models: Vec<CodexCatalogModel> = Vec::new();
    let mut indices = BTreeMap::<String, usize>::new();
    for entry in scope_catalogs.values() {
        for model in entry.content.iter() {
            if let Some(index) = indices.get(model.request_model().as_str()).copied() {
                if catalog_protocol_precedence(model) > catalog_protocol_precedence(&models[index])
                {
                    models[index] = model.clone();
                }
            } else {
                indices.insert(model.request_model().as_str().to_owned(), models.len());
                models.push(model.clone());
            }
        }
    }
    CodexCredentialCatalogSnapshot {
        observed_at: SystemTime::now(),
        models,
        scope_catalogs,
    }
}

fn catalog_protocol_precedence(model: &CodexCatalogModel) -> u8 {
    match model.document().protocol() {
        "codex" => 2,
        ANTHROPIC_PROTOCOL => 0,
        _ => 1,
    }
}
