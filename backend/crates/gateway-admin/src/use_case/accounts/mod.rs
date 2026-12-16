//! 统一账号目录与跨 Provider 动态分派。
use crate::model::provider_credentials::ProviderQuotaReadRequest;

use std::{collections::BTreeMap, sync::Arc, time::Duration as StdDuration};

mod forecast;
mod reset_credit_automation;

use async_trait::async_trait;
use chrono::{Duration, Utc};
use futures::StreamExt as _;
use gateway_core::{
    account::ProviderAccountId,
    engine::probe::{AccountProbe, AccountProbeRequest},
    routing::{ProviderKind, UpstreamModelId},
    runtime::SnapshotControl,
};

use crate::{
    model::{
        AdminError, MutationContext,
        accounts::{
            AccountConnectionTestEvent, AccountConnectionTestEventStream, AccountListQuery,
            AccountListView, AccountPageItem, AccountUpdateResult, AccountUsage,
            AccountUsageWindowQuery, AccountUsageWindowResult, AccountsUpdateResult,
            BatchUpdateAccounts, CodexUsageAccount, CodexUsageAccountSummary, UpdateAccount,
        },
        observability::TimeRange,
        provider_credentials::{
            AccountDirectoryItem, AccountDirectoryPage, AccountExportBundle, AccountRefreshResult,
            ConsumeProviderResetCredit, PrepareCredentialRefresh, ProviderModels,
            ProviderProfileAvatar, ProviderProfileStatistics, ProviderQuota, ProviderQuotaRequest,
            ProviderQuotaWindow, ProviderResetCreditResult, ProviderResetCredits,
            QuotaLocalUsageAttribution,
        },
    },
    ports::{
        provider::ProviderAdminRegistry,
        store::{AccountRuntimeStore, AccountStore, SettingsStore},
    },
};

use super::{
    commit_credential_refresh, map_provider_error, map_store_error, publish_committed,
    recent_queries::RecentQueries, validate_prepared_rotation,
};

const CONNECTION_TEST_INPUT: &str = "Reply with exactly OK.";

/// 统一账号页消费的服务。
#[async_trait]
pub trait AccountsService: Send + Sync {
    async fn list(&self, query: AccountListQuery) -> Result<AccountDirectoryPage, AdminError> {
        self.list_with_view(query, AccountListView::Full).await
    }

    async fn list_with_view(
        &self,
        query: AccountListQuery,
        view: AccountListView,
    ) -> Result<AccountDirectoryPage, AdminError>;

    async fn export(
        &self,
        context: &MutationContext,
        account_ids: Vec<ProviderAccountId>,
    ) -> Result<AccountExportBundle, AdminError>;

    async fn refresh(
        &self,
        context: &MutationContext,
        account_id: ProviderAccountId,
    ) -> Result<AccountRefreshResult, AdminError>;

    async fn recover(
        &self,
        context: &MutationContext,
        account_id: ProviderAccountId,
    ) -> Result<AccountRefreshResult, AdminError>;

    async fn update(
        &self,
        context: &MutationContext,
        command: UpdateAccount,
    ) -> Result<AccountUpdateResult, AdminError>;

    async fn batch_update(
        &self,
        context: &MutationContext,
        command: BatchUpdateAccounts,
    ) -> Result<AccountsUpdateResult, AdminError>;

    async fn account_configuration(
        &self,
        _account_id: &ProviderAccountId,
    ) -> Result<Option<crate::model::provider_credentials::ProviderDocument>, AdminError> {
        Ok(None)
    }

    async fn quota(
        &self,
        account_id: &ProviderAccountId,
        refresh: bool,
    ) -> Result<AccountDirectoryItem, AdminError>;

    /// Select enabled Codex OAuth accounts from the caller's authorized candidates.
    async fn codex_usage_accounts(
        &self,
        account_ids: &[ProviderAccountId],
    ) -> Result<Vec<CodexUsageAccountSummary>, AdminError>;

    /// Read a stored quota for an enabled Codex OAuth account.
    async fn codex_usage_account(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<Option<CodexUsageAccount>, AdminError>;

    async fn profile_statistics(
        &self,
        _account_id: &ProviderAccountId,
    ) -> Result<ProviderProfileStatistics, AdminError> {
        Err(AdminError::invalid("当前 Provider 不支持账号统计"))
    }

    async fn profile_avatar(
        &self,
        _account_id: &ProviderAccountId,
    ) -> Result<ProviderProfileAvatar, AdminError> {
        Err(AdminError::invalid("当前 Provider 不支持账号头像"))
    }

    async fn reset_credit_automation_status(
        &self,
        _account_id: ProviderAccountId,
    ) -> Result<crate::model::reset_credit_automation::ResetCreditAutomationStatus, AdminError>
    {
        Err(AdminError::invalid("账号不支持自动重置卡"))
    }
    async fn set_reset_credit_automation(
        &self,
        _context: &MutationContext,
        _account_id: ProviderAccountId,
        _enabled: bool,
    ) -> Result<crate::model::reset_credit_automation::ResetCreditAutomationStatus, AdminError>
    {
        Err(AdminError::invalid("账号不支持自动重置卡"))
    }
    async fn reconcile_reset_credit_automation(
        &self,
        _account_id: ProviderAccountId,
    ) -> Result<(), AdminError> {
        Err(AdminError::invalid("账号不支持自动重置卡"))
    }

    async fn reset_credits(
        &self,
        _context: &MutationContext,
        _account_id: ProviderAccountId,
    ) -> Result<ProviderResetCredits, AdminError> {
        Err(AdminError::invalid("当前 Provider 不支持重置额度"))
    }

    async fn consume_reset_credit(
        &self,
        _context: &MutationContext,
        _command: ConsumeProviderResetCredit,
    ) -> Result<ProviderResetCreditResult, AdminError> {
        Err(AdminError::invalid("当前 Provider 不支持重置额度"))
    }

    async fn models(
        &self,
        account_id: &ProviderAccountId,
        refresh: bool,
    ) -> Result<ProviderModels, AdminError>;

    async fn test_connection(
        &self,
        account_id: ProviderAccountId,
        upstream_model: UpstreamModelId,
    ) -> Result<AccountConnectionTestEventStream, AdminError>;
}

#[derive(Clone, PartialEq, Eq)]
struct QuotaSnapshotKey {
    account_id: String,
    created_at: chrono::DateTime<Utc>,
    provider: ProviderKind,
    revision: u64,
    plan: Option<String>,
    observed_at: Option<chrono::DateTime<Utc>>,
}

impl QuotaSnapshotKey {
    fn new(item: &AccountPageItem, quota: &ProviderQuota) -> Self {
        Self {
            account_id: item.account.id.clone(),
            created_at: item.account.created_at,
            provider: item.account.provider_kind.clone(),
            revision: item.account.credential_revision.get(),
            plan: quota.plan_type.clone(),
            observed_at: quota.observed_at,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
struct WindowBatch {
    snapshots: Vec<QuotaSnapshotKey>,
    windows: Vec<AccountUsageWindowQuery>,
}

pub(crate) struct DefaultAccountsService {
    window_usage: RecentQueries<WindowBatch, Vec<AccountUsageWindowResult>>,
    forecasts: RecentQueries<forecast::ForecastKey, forecast::ForecastResult>,
    accounts: Arc<dyn AccountStore>,
    account_runtime: Arc<dyn AccountRuntimeStore>,
    settings: Arc<dyn SettingsStore>,
    providers: ProviderAdminRegistry,
    snapshot: Arc<dyn SnapshotControl>,
    probe: Arc<dyn AccountProbe>,
    reset_credit_locks:
        Arc<futures::lock::Mutex<BTreeMap<ProviderAccountId, Arc<futures::lock::Mutex<()>>>>>,
}

impl DefaultAccountsService {
    async fn read_quotas(
        providers: &ProviderAdminRegistry,
        items: &[AccountPageItem],
        rolling_usage: &BTreeMap<String, AccountUsage>,
    ) -> Vec<ProviderQuota> {
        let mut groups = BTreeMap::<_, Vec<usize>>::new();
        for (index, item) in items.iter().enumerate() {
            groups
                .entry(&item.account.provider_kind)
                .or_default()
                .push(index);
        }
        let batches = groups.into_iter().map(|(kind, indices)| async move {
            let provider = match providers.require(kind) {
                Ok(provider) => provider,
                Err(error) => {
                    tracing::warn!(
                        provider = %kind,
                        error = %error,
                        "account directory provider is not registered; showing empty quota"
                    );
                    return Vec::new();
                }
            };
            let requests = indices
                .iter()
                .map(|&index| {
                    let account = &items[index].account;
                    ProviderQuotaReadRequest {
                        account,
                        rolling_usage: rolling_usage.get(&account.id),
                    }
                })
                .collect::<Vec<_>>();
            let results = provider.read_quotas(&requests).await;
            if results.len() != indices.len() {
                tracing::warn!(
                    provider = %kind,
                    expected = indices.len(),
                    actual = results.len(),
                    "account directory quota batch has invalid length; showing empty quota"
                );
                return Vec::new();
            }
            indices
                .into_iter()
                .zip(results)
                .map(|(index, result)| {
                    let quota = result.unwrap_or_else(|error| {
                        tracing::warn!(
                            account_id = %items[index].account.id,
                            error = %error,
                            "account directory quota projection failed; showing empty quota"
                        );
                        empty_quota()
                    });
                    (index, quota)
                })
                .collect::<Vec<_>>()
        });
        // Provider 可独立完成，回填原页顺序并保留未注册或失败账号的位置
        let mut quotas = vec![empty_quota(); items.len()];
        for (index, quota) in futures::future::join_all(batches)
            .await
            .into_iter()
            .flatten()
        {
            quotas[index] = quota;
        }
        quotas
    }

    #[must_use]
    pub(crate) fn new(
        accounts: Arc<dyn AccountStore>,
        account_runtime: Arc<dyn AccountRuntimeStore>,
        settings: Arc<dyn SettingsStore>,
        providers: ProviderAdminRegistry,
        snapshot: Arc<dyn SnapshotControl>,
        probe: Arc<dyn AccountProbe>,
    ) -> Self {
        Self {
            accounts,
            account_runtime,
            settings,
            providers,
            snapshot,
            probe,
            reset_credit_locks: Arc::new(futures::lock::Mutex::new(BTreeMap::new())),
            window_usage: RecentQueries::new(16, StdDuration::from_secs(2)),
            forecasts: RecentQueries::new(512, StdDuration::from_secs(10)),
        }
    }

    pub(crate) async fn sync_quota_observations(&self) -> Result<(), AdminError> {
        let mut page = 1;
        loop {
            let mut batch = self
                .accounts
                .list_accounts(
                    AccountListQuery {
                        page,
                        page_size: crate::model::PageSize::new(100)
                            .map_err(|_| AdminError::internal("invalid quota page size"))?,
                        provider_kind: None,
                        group_filter: None,
                        search: None,
                        status: None,
                        sort: None,
                    },
                    Default::default(),
                )
                .await
                .map_err(|e| map_store_error(e, "subscription accounts"))?;
            let last_page = batch.items.is_empty() || u64::from(page) * 100 >= batch.total;
            // Subscription resets only consume persisted weekly boundaries. Forecasts
            // are read-only projections of request history, not samples to persist.
            batch.items.retain(|item| !item.account.groups.is_empty());
            let quotas = Self::read_quotas(&self.providers, &batch.items, &BTreeMap::new()).await;
            for (item, quota) in batch.items.iter().zip(&quotas) {
                if quota.observed_at.is_some()
                    && let Err(error) = self
                        .accounts
                        .observe_subscription_quota(&item.account.id, quota)
                        .await
                {
                    tracing::warn!(account_id = %item.account.id, %error, "subscription quota synchronization failed; will retry");
                }
            }
            if last_page {
                break;
            }
            page += 1;
        }
        Ok(())
    }

    async fn reset_credit_lock(
        &self,
        account_id: &ProviderAccountId,
    ) -> Arc<futures::lock::Mutex<()>> {
        let mut locks = self.reset_credit_locks.lock().await;
        Arc::clone(
            locks
                .entry(account_id.clone())
                .or_insert_with(|| Arc::new(futures::lock::Mutex::new(()))),
        )
    }

    async fn load_account(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<AccountPageItem, AdminError> {
        let runtime = self
            .account_runtime
            .account_runtime(&[account_id.as_str().to_owned()])
            .await
            .map_err(|error| map_store_error(error, "account runtime"))?;
        self.accounts
            .load_account(account_id.as_str(), runtime)
            .await
            .map_err(|error| map_store_error(error, "provider account"))?
            .ok_or_else(|| AdminError::not_found("Provider 账号不存在"))
    }

    async fn provider_for_account(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<
        (
            AccountPageItem,
            Arc<dyn crate::ports::provider::ProviderAdmin>,
        ),
        AdminError,
    > {
        let item = self.load_account(account_id).await?;
        let provider = self
            .providers
            .require(&item.account.provider_kind)
            .map_err(|error| map_provider_error(error, "provider account"))?;
        Ok((item, provider))
    }

    async fn attach_quota_local_usage(
        &self,
        accounts: &[AccountPageItem],
        quotas: &mut [ProviderQuota],
    ) -> Result<(), AdminError> {
        let windows = accounts
            .iter()
            .zip(quotas.iter())
            .flat_map(|(item, quota)| {
                quota
                    .windows
                    .iter()
                    .filter(|window| window.local_usage.is_none())
                    .filter_map(|window| quota_usage_window(&item.account.id, window))
            })
            .collect::<Vec<_>>();
        let usage = if windows.is_empty() {
            Vec::new()
        } else {
            let key = WindowBatch {
                snapshots: accounts
                    .iter()
                    .zip(quotas.iter())
                    .map(|(item, quota)| QuotaSnapshotKey::new(item, quota))
                    .collect(),
                windows,
            };
            self.window_usage
                .get_or_try_init(&key, || {
                    self.accounts.load_account_usage_by_windows(&key.windows)
                })
                .await
                .map_err(|error| map_store_error(error, "quota window usage"))?
        };
        let usage_by_window = usage
            .into_iter()
            .map(|result| ((result.account_id, result.key), result.usage))
            .collect::<BTreeMap<_, _>>();
        for (item, quota) in accounts.iter().zip(quotas.iter_mut()) {
            for window in &mut quota.windows {
                if window.local_usage.is_none()
                    && window.local_usage_attribution == QuotaLocalUsageAttribution::AccountWide
                {
                    let key = (item.account.id.clone(), window.key.clone());
                    if let Some(usage) = usage_by_window.get(&key) {
                        window.local_usage = Some(usage.clone());
                    }
                }
            }
        }
        Ok(())
    }

    async fn attach_quota_forecasts(
        &self,
        accounts: &[AccountPageItem],
        quotas: &mut [ProviderQuota],
    ) {
        // Independent read-only forecasts must not serialize the entire page.
        // Keep admission bounded; the Store still owns the global query budget.
        futures::stream::iter(accounts.iter().zip(quotas.iter_mut())).for_each_concurrent(4, |(item, quota)| async move {
            // Estimation must never make the account directory unavailable.
            if let Err(error) = self.attach_quota_estimates(item, quota).await {
                tracing::warn!(account_id = %item.account.id, %error, "quota estimate unavailable");
                for window in &mut quota.windows {
                    if window.local_usage_attribution == QuotaLocalUsageAttribution::AccountWide {
                        window.estimate_hint =
                            Some("暂时无法读取额度采样，请稍后刷新重试".to_owned());
                    }
                }
            }
        }).await;
    }

    async fn load_api_key_usage(
        &self,
        accounts: &[AccountPageItem],
    ) -> Result<BTreeMap<String, AccountUsage>, AdminError> {
        let now = Utc::now();
        // API Key 没有套餐周期；本地累计直接查询账号创建后仍保留的请求记录。
        let windows = accounts
            .iter()
            .filter(|item| item.account.authentication_kind == "api_key")
            .map(|item| AccountUsageWindowQuery {
                account_id: item.account.id.clone(),
                key: "account-lifetime".to_owned(),
                range: TimeRange {
                    start: item.account.created_at,
                    end: now,
                },
            })
            .collect::<Vec<_>>();
        if windows.is_empty() {
            return Ok(BTreeMap::new());
        }
        Ok(self
            .accounts
            .load_account_usage_by_windows(&windows)
            .await
            .map_err(|error| map_store_error(error, "API Key account usage"))?
            .into_iter()
            .map(|result| (result.account_id, result.usage))
            .collect())
    }

    async fn load_directory_item(
        &self,
        account_id: &ProviderAccountId,
        refresh_quota: bool,
    ) -> Result<AccountDirectoryItem, AdminError> {
        let (stored, provider) = self.provider_for_account(account_id).await?;
        let account = &stored.account;
        let now = Utc::now();
        let rolling_range = TimeRange {
            start: now - Duration::hours(24),
            end: now,
        };
        let ids = vec![account.id.clone()];
        let runtime = self
            .account_runtime
            .account_runtime(&ids)
            .await
            .unwrap_or_default();
        let settings = self
            .settings
            .load_runtime_settings()
            .await
            .map_err(|error| map_store_error(error, "account capacity settings"))?;
        let used_slots = runtime
            .in_flight
            .as_ref()
            .map(|slots| slots.get(&account.id).copied().unwrap_or(0));
        let total_slots = account
            .concurrency_limit
            .map_or(settings.max_concurrent_per_account, |limit| limit.get());
        let rolling_usage = if provider.needs_rolling_quota_usage() {
            self.accounts
                .load_account_usage(rolling_range, &ids)
                .await
                .map_err(|error| map_store_error(error, "rolling account usage"))?
                .into_iter()
                .next()
        } else {
            None
        };
        let mut quota = provider
            .quota(ProviderQuotaRequest {
                account_id: account_id.clone(),
                refresh: refresh_quota,
                rolling_usage,
            })
            .await
            .map_err(|error| map_provider_error(error, "provider quota"))?;
        self.accounts
            .observe_subscription_quota(account_id.as_str(), &quota)
            .await
            .map_err(|e| map_store_error(e, "subscription quota"))?;
        let mut stored = if refresh_quota {
            self.window_usage
                .invalidate(|batch| {
                    batch
                        .snapshots
                        .iter()
                        .any(|snapshot| snapshot.account_id == account_id.as_str())
                })
                .await;
            self.forecasts
                .invalidate(|key| key.snapshot.account_id == account_id.as_str())
                .await;
            self.load_account(account_id).await?
        } else {
            stored
        };
        self.attach_quota_local_usage(
            std::slice::from_ref(&stored),
            std::slice::from_mut(&mut quota),
        )
        .await?;
        self.attach_quota_forecasts(
            std::slice::from_ref(&stored),
            std::slice::from_mut(&mut quota),
        )
        .await;
        let usage = self
            .load_api_key_usage(std::slice::from_ref(&stored))
            .await?
            .remove(&stored.account.id)
            .or_else(|| {
                quota
                    .usage_window()
                    .and_then(|(window, _)| window.local_usage.clone())
            });
        Ok(AccountDirectoryItem {
            used_slots,
            total_slots,
            plan_type_display: self.providers.resolve_account_plan(
                stored.account.provider_kind.as_str(),
                &mut stored.account.plan_type,
                Some(&quota),
            ),
            projection: stored.projection,
            model_cooldowns: stored.model_cooldowns,
            usage,
            account: stored.account,
            quota,
        })
    }
}

#[async_trait]
impl AccountsService for DefaultAccountsService {
    async fn list_with_view(
        &self,
        query: AccountListQuery,
        view: AccountListView,
    ) -> Result<AccountDirectoryPage, AdminError> {
        let runtime = self
            .account_runtime
            .active_rate_limits()
            .await
            .map_err(|error| map_store_error(error, "account runtime"))?;
        let page = self
            .accounts
            .list_accounts(query, runtime)
            .await
            .map_err(|error| map_store_error(error, "account directory"))?;
        let now = Utc::now();
        let rolling_range = TimeRange {
            start: now - Duration::hours(24),
            end: now,
        };
        let ids = page
            .items
            .iter()
            .map(|item| item.account.id.clone())
            .collect::<Vec<_>>();
        let rolling_ids: Vec<_> = page
            .items
            .iter()
            .filter(|item| {
                view != AccountListView::Directory
                    && self
                        .providers
                        .require(&item.account.provider_kind)
                        .is_ok_and(|provider| provider.needs_rolling_quota_usage())
            })
            .map(|item| item.account.id.clone())
            .collect();
        let rolling_usage = if rolling_ids.is_empty() {
            Vec::new()
        } else {
            self.accounts
                .load_account_usage(rolling_range, &rolling_ids)
                .await
                .map_err(|error| map_store_error(error, "rolling account usage"))?
        };
        let rolling_usage = rolling_usage
            .into_iter()
            .map(|usage| (usage.account_id.clone(), usage))
            .collect::<BTreeMap<_, _>>();
        let mut quotas = Self::read_quotas(&self.providers, &page.items, &rolling_usage).await;
        // A directory read must not duplicate the usage pass's subscription writes.
        if view != AccountListView::Directory {
            for result in
                futures::future::join_all(page.items.iter().zip(&quotas).map(|(item, quota)| {
                    self.accounts
                        .observe_subscription_quota(&item.account.id, quota)
                }))
                .await
            {
                result.map_err(|e| map_store_error(e, "subscription quota"))?;
            }
            self.attach_quota_local_usage(&page.items, &mut quotas)
                .await?;
        }
        if view == AccountListView::Full {
            self.attach_quota_forecasts(&page.items, &mut quotas).await;
        }
        let runtime = self
            .account_runtime
            .account_runtime(&ids)
            .await
            .unwrap_or_default();
        let settings = self
            .settings
            .load_runtime_settings()
            .await
            .map_err(|error| map_store_error(error, "account capacity settings"))?;
        let mut api_key_usage = if view == AccountListView::Directory {
            BTreeMap::new()
        } else {
            self.load_api_key_usage(&page.items).await?
        };
        let items = page
            .items
            .into_iter()
            .zip(quotas)
            .map(|(mut item, quota)| {
                let usage = api_key_usage.remove(&item.account.id).or_else(|| {
                    quota
                        .usage_window()
                        .and_then(|(window, _)| window.local_usage.clone())
                });
                AccountDirectoryItem {
                    used_slots: runtime
                        .in_flight
                        .as_ref()
                        .map(|slots| slots.get(&item.account.id).copied().unwrap_or(0)),
                    total_slots: item
                        .account
                        .concurrency_limit
                        .map_or(settings.max_concurrent_per_account, |limit| limit.get()),
                    plan_type_display: self.providers.resolve_account_plan(
                        item.account.provider_kind.as_str(),
                        &mut item.account.plan_type,
                        Some(&quota),
                    ),
                    usage,
                    account: item.account,
                    projection: item.projection,
                    model_cooldowns: item.model_cooldowns,
                    quota,
                }
            })
            .collect();
        Ok(AccountDirectoryPage {
            config_revision: page.config_revision,
            items,
            total: page.total,
            summary: page.summary,
        })
    }

    async fn export(
        &self,
        context: &MutationContext,
        account_ids: Vec<ProviderAccountId>,
    ) -> Result<AccountExportBundle, AdminError> {
        if account_ids.is_empty() || account_ids.len() > 200 {
            return Err(AdminError::invalid("账号导出数量必须在 1 到 200 之间"));
        }
        if account_ids
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != account_ids.len()
        {
            return Err(AdminError::invalid("账号导出列表包含重复 ID"));
        }
        let mut scopes = self
            .accounts
            .credential_export_scopes(&account_ids)
            .await
            .map_err(|error| map_store_error(error, "provider account export"))?;
        let mut grouped = BTreeMap::new();
        for id in &account_ids {
            let scope = scopes
                .remove(id.as_str())
                .ok_or_else(|| AdminError::not_found("服务商账号不存在"))?;
            let provider = self
                .providers
                .require(&scope.provider_kind)
                .map_err(|error| map_provider_error(error, "provider account export"))?;
            if !provider.supports_credential_export(&scope.authentication_kind) {
                return Err(AdminError::invalid("所选账号的认证方式不支持导出"));
            }
            let (_, accounts) = grouped
                .entry(scope.provider_kind)
                .or_insert_with(|| (provider, Vec::new()));
            accounts.push((id.clone(), scope.authentication_kind));
        }
        let mut documents = Vec::with_capacity(grouped.len());
        for (provider_kind, (provider, ids)) in grouped {
            let credentials = self
                .accounts
                .load_credentials_for_export(&provider_kind, &ids)
                .await
                .map_err(|error| map_store_error(error, "provider account export"))?;
            documents.push(
                provider
                    .export_credentials(credentials)
                    .await
                    .map_err(|error| map_provider_error(error, "provider account export"))?,
            );
        }
        self.accounts
            .record_credential_export(&account_ids, context)
            .await
            .map_err(|error| map_store_error(error, "provider account export audit"))?;
        Ok(AccountExportBundle {
            exported_at: Utc::now(),
            documents,
        })
    }

    async fn refresh(
        &self,
        context: &MutationContext,
        account_id: ProviderAccountId,
    ) -> Result<AccountRefreshResult, AdminError> {
        let (stored, provider) = self.provider_for_account(&account_id).await?;
        let account = stored.account;
        let prepared = provider
            .prepare_refresh(PrepareCredentialRefresh {
                account: account.clone(),
            })
            .await
            .map_err(|error| map_provider_error(error, "provider credential refresh"))?;
        validate_prepared_rotation(&account, &prepared, "provider credential refresh")?;
        let result = commit_credential_refresh(
            self.accounts.as_ref(),
            prepared,
            context,
            "provider credential refresh",
        )
        .await?;
        provider
            .account_facts_changed(std::slice::from_ref(&result.account_id))
            .await;
        publish_committed(self.snapshot.as_ref(), result.config_revision).await?;
        let account = self.load_directory_item(&result.account_id, false).await?;
        Ok(AccountRefreshResult {
            config_revision: result.config_revision,
            account,
        })
    }

    async fn recover(
        &self,
        context: &MutationContext,
        account_id: ProviderAccountId,
    ) -> Result<AccountRefreshResult, AdminError> {
        let (stored, provider) = self.provider_for_account(&account_id).await?;
        let config_revision = if stored.account.enabled {
            self.accounts
                .recover_account(&account_id, context)
                .await
                .map_err(|error| map_store_error(error, "provider account recovery"))?
                .config_revision
        } else {
            // 停用只表示不参与调度，重新启用不能抹除已观测的额度、凭据或冷却事实。
            self.accounts
                .batch_update_accounts(
                    BatchUpdateAccounts {
                        dispatch_hours: None,
                        quota_usage_limits: None,
                        auto_use_quota_credits: None,
                        account_ids: vec![account_id.to_string()],
                        enabled: Some(true),
                        concurrency_limit: None,
                        weight: None,
                        model_access: None,
                        group_ids: None,
                        outbound_proxy: None,
                    },
                    context,
                )
                .await
                .map_err(|error| map_store_error(error, "enable provider account"))?
                .config_revision
        };
        provider
            .account_facts_changed(std::slice::from_ref(&account_id))
            .await;
        publish_committed(self.snapshot.as_ref(), config_revision).await?;
        let account = self.load_directory_item(&account_id, false).await?;
        Ok(AccountRefreshResult {
            config_revision,
            account,
        })
    }

    async fn update(
        &self,
        context: &MutationContext,
        command: UpdateAccount,
    ) -> Result<AccountUpdateResult, AdminError> {
        let account_id = ProviderAccountId::new(command.account_id.clone())
            .map_err(|_| AdminError::invalid("Provider 账号 ID 不合法"))?;
        let (_, provider) = self.provider_for_account(&account_id).await?;
        let enabled = command.enabled;
        let result = self
            .accounts
            .update_account(command, context)
            .await
            .map_err(|error| map_store_error(error, "provider account"))?;
        if !enabled {
            provider.account_unavailable(&account_id).await;
        }
        provider
            .account_facts_changed(std::slice::from_ref(&account_id))
            .await;
        publish_committed(self.snapshot.as_ref(), result.config_revision).await?;
        Ok(result)
    }

    async fn batch_update(
        &self,
        context: &MutationContext,
        command: BatchUpdateAccounts,
    ) -> Result<AccountsUpdateResult, AdminError> {
        let account_ids = command
            .account_ids
            .iter()
            .map(|id| {
                ProviderAccountId::new(id.clone())
                    .map_err(|_| AdminError::invalid("Provider 账号 ID 不合法"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut providers = BTreeMap::<
            ProviderKind,
            (
                Arc<dyn crate::ports::provider::ProviderAdmin>,
                Vec<ProviderAccountId>,
            ),
        >::new();
        let mut credit_refreshes = Vec::new();
        for account_id in &account_ids {
            let (item, provider) = self.provider_for_account(account_id).await?;
            let supports_quota_policy = item.account.authentication_kind == "oauth"
                && matches!(
                    item.account.provider_kind.as_str(),
                    "openai" | "antigravity"
                );
            if command.quota_usage_limits.is_some() && !supports_quota_policy {
                return Err(AdminError::invalid(
                    "仅 OpenAI 和 Antigravity 的 OAuth 账号支持额度使用率上限",
                ));
            }
            if command.auto_use_quota_credits.is_some() && !supports_quota_policy {
                return Err(AdminError::invalid("该账号不支持使用额度点数"));
            }
            if command.auto_use_quota_credits == Some(true)
                && !item.account.auto_use_quota_credits
                && item.account.quota.is_exhausted()
            {
                credit_refreshes.push((provider.clone(), account_id.clone()));
            }
            providers
                .entry(item.account.provider_kind)
                .or_insert_with(|| (provider, Vec::new()))
                .1
                .push(account_id.clone());
        }
        let enabled = command.enabled;
        let result = self
            .accounts
            .batch_update_accounts(command, context)
            .await
            .map_err(|error| map_store_error(error, "provider accounts"))?;
        for (provider, provider_ids) in providers.values() {
            if enabled == Some(false) {
                for account_id in provider_ids {
                    provider.account_unavailable(account_id).await;
                }
            }
            provider.account_facts_changed(provider_ids).await;
        }
        publish_committed(self.snapshot.as_ref(), result.config_revision).await?;
        if !credit_refreshes.is_empty() {
            tokio::spawn(async move {
                for (provider, account_id) in credit_refreshes {
                    if let Err(error) = provider
                        .quota(ProviderQuotaRequest {
                            account_id,
                            refresh: true,
                            rolling_usage: None,
                        })
                        .await
                    {
                        tracing::warn!(quota_error = ?error.kind(), "credit policy quota observation failed");
                    }
                }
            });
        }
        Ok(result)
    }

    async fn account_configuration(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<Option<crate::model::provider_credentials::ProviderDocument>, AdminError> {
        let (_, provider) = self.provider_for_account(account_id).await?;
        provider
            .account_configuration(account_id)
            .await
            .map_err(|error| map_provider_error(error, "provider account configuration"))
    }

    async fn quota(
        &self,
        account_id: &ProviderAccountId,
        refresh: bool,
    ) -> Result<AccountDirectoryItem, AdminError> {
        self.load_directory_item(account_id, refresh).await
    }

    async fn codex_usage_accounts(
        &self,
        account_ids: &[ProviderAccountId],
    ) -> Result<Vec<CodexUsageAccountSummary>, AdminError> {
        if account_ids.is_empty() {
            return Ok(Vec::new());
        }
        let account_ids = account_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        self.accounts
            .codex_usage_accounts(&account_ids)
            .await
            .map_err(|error| map_store_error(error, "Codex usage accounts"))
    }

    async fn codex_usage_account(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<Option<CodexUsageAccount>, AdminError> {
        let Some(item) = self
            .accounts
            .load_account(account_id.as_str(), Default::default())
            .await
            .map_err(|error| map_store_error(error, "Codex usage account"))?
        else {
            return Ok(None);
        };
        let account = item.account;
        if !account.enabled
            || account.provider_kind.as_str() != "openai"
            || account.authentication_kind != "oauth"
        {
            return Ok(None);
        }
        let provider = self
            .providers
            .require(&account.provider_kind)
            .map_err(|error| map_provider_error(error, "Codex usage provider"))?;
        let quota = provider
            .read_quotas(&[ProviderQuotaReadRequest {
                account: &account,
                rolling_usage: None,
            }])
            .await
            .into_iter()
            .next()
            .ok_or_else(|| AdminError::internal("Codex quota read returned no result"))?
            .map_err(|error| map_provider_error(error, "Codex usage snapshot"))?;
        Ok(Some(CodexUsageAccount {
            plan_type: account.plan_type,
            quota,
        }))
    }

    async fn profile_statistics(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<ProviderProfileStatistics, AdminError> {
        let (_, provider) = self.provider_for_account(account_id).await?;
        provider
            .profile_statistics(account_id)
            .await
            .map_err(|error| map_provider_error(error, "provider profile statistics"))
    }

    async fn profile_avatar(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<ProviderProfileAvatar, AdminError> {
        let (_, provider) = self.provider_for_account(account_id).await?;
        provider
            .profile_avatar(account_id)
            .await
            .map_err(|error| map_provider_error(error, "provider profile avatar"))
    }

    async fn reset_credit_automation_status(
        &self,
        account_id: ProviderAccountId,
    ) -> Result<crate::model::reset_credit_automation::ResetCreditAutomationStatus, AdminError>
    {
        self.automation_status(&account_id).await
    }
    async fn set_reset_credit_automation(
        &self,
        context: &MutationContext,
        account_id: ProviderAccountId,
        enabled: bool,
    ) -> Result<crate::model::reset_credit_automation::ResetCreditAutomationStatus, AdminError>
    {
        self.configure_automation(context, &account_id, enabled)
            .await
    }
    async fn reconcile_reset_credit_automation(
        &self,
        account_id: ProviderAccountId,
    ) -> Result<(), AdminError> {
        self.reconcile_automation(&account_id).await
    }

    async fn reset_credits(
        &self,
        context: &MutationContext,
        account_id: ProviderAccountId,
    ) -> Result<ProviderResetCredits, AdminError> {
        let lock = self.reset_credit_lock(&account_id).await;
        let _guard = lock.lock().await;
        let credits = self
            .reset_credits_upstream(context, account_id.clone())
            .await?;
        if let Err(error) = self.remember_reset_credits(&account_id, &credits).await {
            tracing::warn!(
                account_id = account_id.as_str(),
                error_kind = ?error.kind(),
                "保存重置卡计划失败"
            );
        }
        Ok(credits)
    }

    async fn consume_reset_credit(
        &self,
        context: &MutationContext,
        command: ConsumeProviderResetCredit,
    ) -> Result<ProviderResetCreditResult, AdminError> {
        let account_id = command.account_id.clone();
        // 覆盖 credential refresh + 同键重试的完整账号级临界区，避免 401 两次调用
        // 之间插入另一笔不可逆消费。
        let lock = self.reset_credit_lock(&account_id).await;
        let _guard = lock.lock().await;
        if self
            .accounts
            .reset_credit_automation(command.account_id.as_str())
            .await
            .map_err(|e| map_store_error(e, "reset-credit automation"))?
            .is_some_and(|record| {
                record
                    .state
                    .pending
                    .is_some_and(|pending| pending.credit.expires_at > Utc::now())
            })
        {
            return Err(AdminError::new(
                crate::model::AdminErrorKind::Conflict,
                "自动重置结果待确认，请稍后刷新",
            ));
        }
        self.consume_reset_credit_upstream(context, command).await
    }

    async fn models(
        &self,
        account_id: &ProviderAccountId,
        refresh: bool,
    ) -> Result<ProviderModels, AdminError> {
        let (_, provider) = self.provider_for_account(account_id).await?;
        provider
            .models(account_id, refresh)
            .await
            .map_err(|error| map_provider_error(error, "provider model catalog"))
    }

    async fn test_connection(
        &self,
        account_id: ProviderAccountId,
        upstream_model: UpstreamModelId,
    ) -> Result<AccountConnectionTestEventStream, AdminError> {
        let (stored, provider) = self.provider_for_account(&account_id).await?;
        let account = stored.account;
        let model = upstream_model.as_str().to_owned();
        let operation = provider
            .connection_test_operation(&upstream_model, CONNECTION_TEST_INPUT)
            .map_err(|error| map_provider_error(error, "provider connection test"))?;
        let initial = vec![
            AccountConnectionTestEvent::Started {
                model: model.clone(),
            },
            AccountConnectionTestEvent::Request {
                model,
                input_text: CONNECTION_TEST_INPUT.to_owned(),
                stream: true,
                store: false,
            },
        ];
        let probe = Arc::clone(&self.probe);
        let terminal = futures::stream::once(async move {
            let result = probe
                .probe(AccountProbeRequest {
                    account_id,
                    provider_kind: account.provider_kind,
                    upstream_model,
                    operation,
                })
                .await;
            match result {
                Ok(result) => result
                    .text
                    .into_iter()
                    .map(|text| AccountConnectionTestEvent::Content { text })
                    .chain(std::iter::once(AccountConnectionTestEvent::Completed))
                    .collect(),
                Err(error) => {
                    let upstream_status = error.upstream_status();
                    let upstream_content_type = error
                        .upstream_response()
                        .and_then(|response| response.content_type())
                        .and_then(|value| std::str::from_utf8(value).ok())
                        .map(ToOwned::to_owned);
                    let upstream_body = error
                        .upstream_response()
                        .map(|response| String::from_utf8_lossy(response.body()).into_owned());
                    let message = error.client_message().to_owned();
                    vec![AccountConnectionTestEvent::Failed {
                        source: error.source(),
                        gateway_error_code: error.kind(),
                        send_state: error.send_state(),
                        message,
                        provider_error_code: error.client_error_code().map(ToOwned::to_owned),
                        provider_error_type: error.client_error_type().map(ToOwned::to_owned),
                        upstream_status,
                        upstream_content_type,
                        upstream_body,
                    }]
                }
            }
        })
        .flat_map(futures::stream::iter);
        Ok(Box::pin(futures::stream::iter(initial).chain(terminal)))
    }
}

fn map_reset_credits_error_after_refresh(
    error: crate::ports::provider::ProviderAdminError,
) -> AdminError {
    if error.kind() == crate::ports::provider::ProviderAdminErrorKind::CredentialRefreshRequired {
        return AdminError::bad_gateway("上游服务拒绝了刷新后的凭据");
    }
    map_provider_error(error, "provider reset credits")
}

/// 账号目录中单个账号 quota 读取失败时使用的空额度投影。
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

fn quota_usage_window(
    account_id: &str,
    window: &ProviderQuotaWindow,
) -> Option<AccountUsageWindowQuery> {
    // Window boundaries are shared by usage display and forecast sampling.
    // Already attached display usage must not disable the independent forecast.
    if window.local_usage_attribution != QuotaLocalUsageAttribution::AccountWide {
        return None;
    }
    let reset_at = window.reset_at?;
    let seconds = i64::try_from(window.window_seconds?).ok()?;
    let start = reset_at.checked_sub_signed(Duration::seconds(seconds))?;
    let range = TimeRange::new(start, reset_at).ok()?;
    // 上游百分比以该 reset 边界定义；以当前时间回推会让本地 Token 属于另一窗口。
    Some(AccountUsageWindowQuery {
        account_id: account_id.to_owned(),
        key: window.key.clone(),
        range,
    })
}
