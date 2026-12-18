//! `gateway-admin` 账号端口的 PostgreSQL adapter。

use std::collections::BTreeMap;
use std::sync::Arc;

use gateway_core::provider_ports::ProviderCooldownPort;

use super::*;
use crate::postgres::ObservabilityQueryBudget;

/// Admin 账号用例所需的公共账号、留存观测与 revision 事务能力。
///
/// 三个 PostgreSQL adapter 都保持私有，调用方只能取得 [`AccountStore`] 暴露的领域能力。
#[derive(Clone)]
pub struct PgAdminAccountStore {
    pub(super) pool: PgPool,
    accounts: PgProviderAccountRepository,
    observability: PgObservabilityRepository,
    control_plane: PgControlPlaneRepository,
    cooldowns: Option<Arc<dyn ProviderCooldownPort>>,
    query_budget: ObservabilityQueryBudget,
}

impl PgAdminAccountStore {
    #[must_use]
    pub fn new(
        pool: PgPool,
        cooldowns: Option<Arc<dyn ProviderCooldownPort>>,
        query_budget: ObservabilityQueryBudget,
    ) -> Self {
        Self {
            pool: pool.clone(),
            accounts: PgProviderAccountRepository::new(pool.clone()),
            observability: PgObservabilityRepository::new(pool.clone(), None, query_budget.clone()),
            control_plane: PgControlPlaneRepository::new(pool),
            cooldowns,
            query_budget,
        }
    }

    async fn usage_observations(
        &self,
        range: ObservabilityRange,
        account_ids: &[String],
    ) -> AdminStoreResult<Vec<ProviderAccountUsageObservation>> {
        if account_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut observations = Vec::with_capacity(account_ids.len());
        for account_ids in account_ids.chunks(ADMIN_USAGE_CHUNK_SIZE) {
            let query = ProviderAccountUsageQuery::for_accounts(range, account_ids.to_vec())
                .and_then(|query| {
                    if range.end.signed_duration_since(range.start) <= TimeDelta::hours(24) {
                        query.with_hourly_request_buckets()
                    } else {
                        Ok(query)
                    }
                })
                .map_err(|error| admin_store_error(ENTITY, error))?;
            observations.extend(
                self.observability
                    .provider_account_usage(query)
                    .await
                    .map_err(|error| admin_store_error(ENTITY, error))?,
            );
        }
        Ok(observations)
    }

    pub(super) async fn usage_by_windows(
        &self,
        windows: &[AccountUsageWindowQuery],
    ) -> AdminStoreResult<Vec<AccountUsageWindowResult>> {
        if windows.is_empty() {
            return Ok(Vec::new());
        }
        let account_ids = windows
            .iter()
            .map(|window| window.account_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        validate_admin_account_ids(&account_ids)
            .map_err(|error| admin_store_error(ENTITY, error))?;
        for window in windows {
            require_nonempty(ENTITY, "quota window key", &window.key)
                .map_err(|error| admin_store_error(ENTITY, error))?;
            ObservabilityRange::new(window.range.start, window.range.end)
                .map_err(|error| admin_store_error(ENTITY, error))?;
        }
        let keys = windows
            .iter()
            .map(|window| window.key.clone())
            .collect::<Vec<_>>();
        let starts = windows
            .iter()
            .map(|window| window.range.start)
            .collect::<Vec<_>>();
        let ends = windows
            .iter()
            .map(|window| window.range.end)
            .collect::<Vec<_>>();
        let account_ids = windows
            .iter()
            .map(|window| window.account_id.clone())
            .collect::<Vec<_>>();
        let rows = self
            .query_budget
            .run("load account usage windows", async {
                sqlx::query(sqlx::AssertSqlSafe(account_usage_by_windows_sql()))
                    .bind(account_ids)
                    .bind(keys)
                    .bind(starts)
                    .bind(ends)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|_| postgres_unavailable("load provider account quota window usage"))
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))?;
        let mut usage_rows = Vec::with_capacity(windows.len());
        let mut costs_by_window = BTreeMap::<(String, String), Vec<AccountCost>>::new();
        let mut model_costs = BTreeMap::<(String, String, String), Vec<AccountCost>>::new();
        let mut models_by_window = BTreeMap::<(String, String), Vec<AccountModelUsage>>::new();
        for row in &rows {
            let model_grouping = window_usage_value::<i32>(row, "model_grouping")?;
            let currency_grouping = window_usage_value::<i32>(row, "currency_grouping")?;
            match (model_grouping, currency_grouping) {
                (1, 1) => usage_rows.push(row),
                (1, 0) if window_usage_value::<Option<String>>(row, "cost_currency")?.is_some() => {
                    let (key, cost) = admin_account_usage_window_cost(row)?;
                    costs_by_window.entry(key).or_default().push(cost);
                }
                (0, 1) if window_usage_value::<Option<String>>(row, "model")?.is_some() => {
                    let ((account_id, window_key, _), usage) =
                        admin_account_usage_window_model(row)?;
                    models_by_window
                        .entry((account_id, window_key))
                        .or_default()
                        .push(usage);
                }
                (0, 0)
                    if window_usage_value::<Option<String>>(row, "model")?.is_some()
                        && window_usage_value::<Option<String>>(row, "cost_currency")?
                            .is_some() =>
                {
                    let (key, cost) = admin_account_usage_window_model_cost(row)?;
                    model_costs.entry(key).or_default().push(cost);
                }
                (0 | 1, 0 | 1) => {}
                _ => {
                    return Err(AdminStoreError::new(
                        AdminStoreErrorKind::Unavailable,
                        ENTITY,
                        "account usage window query returned an invalid grouping marker",
                    ));
                }
            }
        }
        let mut results = usage_rows
            .into_iter()
            .map(admin_account_usage_window)
            .collect::<AdminStoreResult<Vec<_>>>()?;
        for result in &mut results {
            result.usage.costs = costs_by_window
                .remove(&(result.account_id.clone(), result.key.clone()))
                .unwrap_or_default();
            result.usage.models = models_by_window
                .remove(&(result.account_id.clone(), result.key.clone()))
                .unwrap_or_default();
            for model in &mut result.usage.models {
                model.costs = model_costs
                    .remove(&(
                        result.account_id.clone(),
                        result.key.clone(),
                        model.model.clone(),
                    ))
                    .unwrap_or_default();
            }
            result.usage.models.sort_by(|left, right| {
                right
                    .request_count
                    .cmp(&left.request_count)
                    .then_with(|| left.model.cmp(&right.model))
            });
        }
        Ok(results)
    }

    async fn required_scope(
        &self,
        account_id: &str,
    ) -> AdminStoreResult<ProviderAccountAdminScope> {
        let record = self
            .accounts
            .load_provider_account(account_id)
            .await
            .map_err(|error| admin_store_error(ENTITY, error))?
            .ok_or_else(|| {
                admin_store_error(
                    ENTITY,
                    StoreError::NotFound {
                        entity: ENTITY,
                        id: account_id.to_owned(),
                    },
                )
            })?;
        Ok(ProviderAccountAdminScope {
            provider_kind: record.summary.provider_kind,
        })
    }

    async fn commit_prepared_import(
        &self,
        prepared: PreparedCredentialImport,
        settings: Option<AccountImportSettings>,
        context: &MutationContext,
        action: &str,
        outbound_proxy: Option<gateway_admin::model::proxies::ImportProxyBinding>,
    ) -> AdminStoreResult<CredentialImportResult> {
        let provider_kind = prepared.provider_kind.as_str().to_owned();
        let accounts = prepared
            .credentials
            .into_iter()
            .map(prepared_account)
            .collect::<StoreResult<Vec<_>>>()
            .map_err(|error| admin_store_error(ENTITY, error))?;
        let mut changed_fields = vec!["credentials".to_owned()];
        if settings.as_ref().is_some_and(|s| s.model_access.is_some())
            || accounts.iter().any(|a| a.model_access.is_some())
        {
            changed_fields.push("model_access".to_owned());
        }
        if settings.is_some() {
            changed_fields
                .extend(["enabled", "concurrency_limit", "weight", "group_ids"].map(str::to_owned));
        }
        let imported = self
            .accounts
            .import_provider_accounts(ImportProviderAccounts {
                settings,
                outbound_proxy,
                scope: ProviderAccountAdminScope {
                    provider_kind: provider_kind.clone(),
                },
                accounts,
                audit: mutation_audit(
                    context,
                    action,
                    "provider_account",
                    &provider_kind,
                    changed_fields,
                ),
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))?;
        Ok(CredentialImportResult {
            config_revision: admin_revision(imported.config_revision)?,
            credentials: imported
                .accounts
                .into_iter()
                .map(|receipt| {
                    Ok(CredentialImportReceipt {
                        account_id: CoreProviderAccountId::new(receipt.account_id).map_err(
                            |_| {
                                AdminStoreError::new(
                                    AdminStoreErrorKind::Unavailable,
                                    ENTITY,
                                    "provider account import returned an invalid account ID",
                                )
                            },
                        )?,
                        credential_revision: Some(admin_revision(receipt.credential_revision)?),
                    })
                })
                .collect::<AdminStoreResult<Vec<_>>>()?,
        })
    }

    async fn commit_prepared_rotation(
        &self,
        prepared: PreparedCredentialRotationFacts,
        settings: Option<UpdateAccount>,
        context: &MutationContext,
        action: &str,
    ) -> AdminStoreResult<CredentialMutationResult> {
        let account_id = prepared.account_id.clone();
        let scope = ProviderAccountAdminScope {
            provider_kind: prepared.provider_kind.as_str().to_owned(),
        };
        let mut changed_fields = vec!["credentials".to_owned()];
        if let Some(settings) = &settings {
            changed_fields
                .extend(["enabled", "concurrency_limit", "weight", "groups"].map(str::to_owned));
            if settings.dispatch_hours.is_some() {
                changed_fields.push("dispatch_hours".to_owned());
            }
            if settings.model_access.is_some() {
                changed_fields.push("model_access".to_owned());
            }
            if settings.outbound_proxy.is_some() {
                changed_fields.push("outbound_proxy".to_owned());
            }
        }
        let rotation = self
            .accounts
            .rotate_provider_account(RotateProviderAccount {
                settings,
                scope,
                profile: UpdateProviderAccount {
                    id: account_id.as_str().to_owned(),
                    name: prepared.name,
                    email: prepared.email,
                    plan_type: prepared.plan_type,
                },
                replacement_identity: prepared.replacement_identity,
                credential: ProviderCredentialUpdate {
                    account_id: account_id.as_str().to_owned(),
                    expected_revision: store_revision(prepared.expected_credential_revision)?,
                    provider_credentials_json: provider_document_json(prepared.provider_material)
                        .map_err(|error| admin_store_error(ENTITY, error))?,
                    has_refresh_token: prepared.has_refresh_token,
                    access_token_expires_at: prepared.access_token_expires_at,
                    next_refresh_at: prepared.next_refresh_at,
                    preserve_profile: prepared.preserve_profile,
                    preserve_access_token_expiry: prepared.preserve_access_token_expiry,
                    preserve_credential_state: prepared.preserve_credential_state,
                },
                audit: mutation_audit(
                    context,
                    action,
                    "provider_account",
                    account_id.as_str(),
                    changed_fields,
                ),
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))?;
        Ok(CredentialMutationResult {
            config_revision: admin_revision(rotation.config_revision)?,
            account_id,
            credential_revision: Some(admin_revision(rotation.credential_revision)?),
        })
    }

    async fn account_groups_by_account(
        &self,
        account_ids: &[String],
    ) -> AdminStoreResult<BTreeMap<String, Vec<AccountGroupRef>>> {
        if account_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let rows = sqlx::query_as::<_, (String, String, String, String, bool)>(
            "select m.provider_account_id, g.id, g.name, g.color, g.enabled
             from account_group_accounts m
             join account_groups g on g.id = m.account_group_id
             where m.provider_account_id = any($1::text[])
             order by m.provider_account_id, g.id",
        )
        .bind(account_ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|_| {
            admin_store_error(
                ENTITY,
                postgres_unavailable("load account group references"),
            )
        })?;
        let mut groups = BTreeMap::<String, Vec<AccountGroupRef>>::new();
        for (account_id, group_id, name, color, enabled) in rows {
            let id = AccountGroupId::new(group_id).map_err(|_| {
                AdminStoreError::new(
                    AdminStoreErrorKind::Invalid,
                    ENTITY,
                    "persisted account group ID is invalid",
                )
            })?;
            groups.entry(account_id).or_default().push(AccountGroupRef {
                id,
                name,
                color: gateway_admin::model::account_groups::AccountGroupColor::parse(&color)
                    .ok_or_else(|| {
                        AdminStoreError::new(
                            AdminStoreErrorKind::Invalid,
                            ENTITY,
                            "persisted account group color is invalid",
                        )
                    })?,
                enabled,
            });
        }
        Ok(groups)
    }
}

#[async_trait]
impl AccountStore for PgAdminAccountStore {
    async fn plugin_credential_accounts(
        &self,
        scope: gateway_admin::model::plugins::PluginMutationScope,
        query: gateway_admin::model::plugins::PluginCredentialQuery,
    ) -> AdminStoreResult<gateway_admin::model::plugins::PluginCredentialPage> {
        use gateway_admin::model::plugins::PluginCredentialPage;
        let failure = || {
            admin_store_error(
                "plugin credentials",
                postgres_unavailable("read scoped plugin accounts"),
            )
        };
        let mut tx = self.pool.begin().await.map_err(|_| failure())?;
        super::super::plugins::lock_plugin_resource(&mut tx, &scope).await?;
        // The native summary decoder owns these fields. This projection never
        // selects credential or quota documents and uses stable IDs, not offsets.
        let rows = sqlx::query("select outbound_proxy_request_context(a.outbound_proxy_id) as request_context, coalesce((select max_websocket_connections from outbound_proxies where id = a.outbound_proxy_id), 0) as proxy_ws_capacity, a.outbound_proxy_url, a.id,a.provider_kind,a.name,a.email,a.upstream_user_id,a.upstream_account_id,a.plan_type,a.authentication_kind,a.credential_revision,a.has_refresh_token,a.access_token_expires_at,a.next_refresh_at,a.enabled,a.auto_use_quota_credits,a.dispatch_hours,a.quota_short_term_percent,a.quota_weekly_percent,a.concurrency_limit,a.weight,a.model_access_json,a.credential_state,a.quota_access_state,a.quota_evidence,a.quota_access_observed_at,a.quota_reset_at,a.quota_limit_window_minutes,a.last_error_reason,a.last_error_message,a.credential_observed_at,a.created_at,a.updated_at from provider_accounts a where ($1::text is null or a.provider_kind=$1) and ($2::text is null or a.id>$2) and ($3::text is null or a.id=$3) order by a.id limit $4")
            .bind(query.provider.as_ref().map(ProviderKind::as_str)).bind(query.cursor.as_ref().map(CoreProviderAccountId::as_str)).bind(query.account_id.as_ref().map(CoreProviderAccountId::as_str)).bind(i64::from(query.limit.get())+1)
            .fetch_all(&mut *tx).await.map_err(|_| failure())?;
        let more = rows.len() > usize::from(query.limit.get());
        let accounts = rows
            .into_iter()
            .take(usize::from(query.limit.get()))
            .map(|row| {
                let summary = account_summary_from_row(row)
                    .map_err(|e| admin_store_error("plugin credentials", e))?;
                admin_account_record(summary)
            })
            .collect::<AdminStoreResult<Vec<_>>>()?;
        let next_cursor = if more {
            accounts
                .last()
                .map(|account| {
                    CoreProviderAccountId::new(account.id.clone()).map_err(|_| failure())
                })
                .transpose()?
        } else {
            None
        };
        tx.commit().await.map_err(|_| failure())?;
        Ok(PluginCredentialPage {
            accounts,
            next_cursor,
        })
    }
    async fn plugin_credential(
        &self,
        scope: gateway_admin::model::plugins::PluginMutationScope,
        account: CoreProviderAccountId,
    ) -> AdminStoreResult<ProviderExportCredentialInput> {
        let failure = || {
            admin_store_error(
                "plugin credentials",
                postgres_unavailable("read scoped plugin credential"),
            )
        };
        let mut tx = self.pool.begin().await.map_err(|_| failure())?;
        super::super::plugins::lock_plugin_resource(&mut tx, &scope).await?;
        let row = sqlx::query(ACCOUNT_SELECT)
            .bind(account.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| failure())?
            .ok_or_else(|| {
                AdminStoreError::new(
                    AdminStoreErrorKind::NotFound,
                    "plugin credentials",
                    "account not found",
                )
            })?;
        let record =
            account_record_from_row(row).map_err(|e| admin_store_error("plugin credentials", e))?;
        let result = ProviderExportCredentialInput {
            account: admin_account_record(record.summary)?,
            provider_material: ProviderDocument::new(OpaqueProviderData::new(
                record.provider_credentials_json.fields().clone(),
            )),
        };
        tx.commit().await.map_err(|_| failure())?;
        Ok(result)
    }
    async fn plugin_account_facts(
        &self,
        query: gateway_admin::model::plugins::PluginAccountQuery,
    ) -> AdminStoreResult<gateway_admin::model::plugins::PluginAccountPage> {
        use gateway_admin::model::plugins::{PluginAccountFacts, PluginAccountPage};
        if !(1..=100).contains(&query.limit) {
            return Err(AdminStoreError::new(
                AdminStoreErrorKind::Invalid,
                "plugin account facts",
                "invalid limit",
            ));
        }
        let failure = || {
            admin_store_error(
                "plugin account facts",
                postgres_unavailable("read plugin account facts"),
            )
        };
        let rows=sqlx::query("select a.id,a.provider_kind,a.name,a.email,a.enabled,a.updated_at,array(select g.account_group_id from account_group_accounts g where g.provider_account_id=a.id order by g.account_group_id) as group_ids from provider_accounts a where ($1::text is null or a.provider_kind=$1) and ($2::text is null or a.id>$2) order by a.id limit $3")
            .bind(query.provider).bind(query.cursor).bind(i64::from(query.limit)+1).fetch_all(&self.pool).await.map_err(|_|failure())?;
        let more = rows.len() > usize::from(query.limit);
        let accounts = rows
            .into_iter()
            .take(usize::from(query.limit))
            .map(|r| {
                Ok(PluginAccountFacts {
                    id: r.try_get("id").map_err(|_| failure())?,
                    provider: r.try_get("provider_kind").map_err(|_| failure())?,
                    name: r.try_get("name").map_err(|_| failure())?,
                    email: r.try_get("email").map_err(|_| failure())?,
                    enabled: r.try_get("enabled").map_err(|_| failure())?,
                    group_ids: r.try_get("group_ids").map_err(|_| failure())?,
                    updated_at: r.try_get("updated_at").map_err(|_| failure())?,
                })
            })
            .collect::<AdminStoreResult<Vec<_>>>()?;
        let next_cursor = more.then(|| accounts.last().unwrap().id.clone());
        Ok(PluginAccountPage {
            accounts,
            next_cursor,
        })
    }
    async fn quota_documents(
        &self,
        account: &gateway_core::account::ProviderAccountId,
        provider: &gateway_core::routing::ProviderKind,
        created_at: chrono::DateTime<chrono::Utc>,
        range: gateway_admin::model::observability::TimeRange,
        before: Option<&gateway_admin::model::quota_history::QuotaHistoryCursor>,
    ) -> AdminStoreResult<gateway_admin::model::quota_history::QuotaDocumentPage> {
        super::quota_history::documents(
            &self.pool,
            &self.query_budget,
            account,
            provider,
            created_at,
            range,
            before,
        )
        .await
    }
    async fn load_quota_forecast_history(
        &self,
        window: &AccountUsageWindowQuery,
    ) -> AdminStoreResult<gateway_admin::model::quota_forecast_sampling::QuotaForecastHistory> {
        super::quota_forecast::load_history(&self.pool, &self.query_budget, window).await
    }
    async fn observe_subscription_quota(
        &self,
        account_id: &str,
        quota: &gateway_admin::model::provider_credentials::ProviderQuota,
    ) -> AdminStoreResult<()> {
        crate::subscription_quota::observe(&self.pool, account_id, quota).await
    }
    async fn reset_account_subscriptions(
        &self,
        account_id: &str,
        event_id: &str,
    ) -> AdminStoreResult<()> {
        crate::subscription_quota::reset_account(&self.pool, account_id, event_id).await
    }
    async fn list_accounts(
        &self,
        query: AdminAccountListQuery,
        runtime: gateway_admin::model::accounts::AccountRuntimeSnapshot,
    ) -> AdminStoreResult<AccountPage> {
        if query.page == 0 {
            return Err(AdminStoreError::new(
                AdminStoreErrorKind::Invalid,
                ENTITY,
                "page number must be positive",
            ));
        }
        let now = Utc::now();
        let now_system_time = std::time::SystemTime::from(now);
        let active_rate_limited_ids = runtime
            .rate_limited_until
            .iter()
            .filter(|(_, until)| **until > now)
            .map(|(id, _)| id.clone())
            .collect();
        let active_model_revisions = runtime
            .model_cooldowns
            .iter()
            .flat_map(|(account, models)| {
                models
                    .iter()
                    .filter(|model| model.until() > now_system_time)
                    .filter_map(|model| {
                        i64::try_from(model.credential_revision().get())
                            .ok()
                            .map(|revision| (account.clone(), revision))
                    })
            })
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let page = load_admin_account_page(
            &self.pool,
            &query,
            now,
            active_rate_limited_ids,
            active_model_revisions,
        )
        .await?;
        let item_ids = page
            .accounts
            .iter()
            .map(|account| account.summary.id.clone())
            .collect::<Vec<_>>();
        let mut groups_by_account = self.account_groups_by_account(&item_ids).await?;
        let items = page
            .accounts
            .into_iter()
            .map(|row| {
                let summary = row.summary;
                let account_id = summary.id.clone();
                let (projection, model_cooldowns) =
                    super::runtime::account_directory_projection(&summary, now.into(), &runtime);
                let mut account = admin_account_record(summary)?;
                account.outbound_proxy_summary = row.outbound_proxy_summary;
                account.groups = groups_by_account.remove(&account_id).unwrap_or_default();
                Ok(AccountPageItem {
                    model_cooldowns,
                    account,
                    projection,
                })
            })
            .collect::<AdminStoreResult<Vec<_>>>()?;
        Ok(AccountPage {
            config_revision: page.config_revision,
            items,
            total: page.total,
            summary: page.summary,
        })
    }

    async fn load_account(
        &self,
        account_id: &str,
        runtime: gateway_admin::model::accounts::AccountRuntimeSnapshot,
    ) -> AdminStoreResult<Option<AccountPageItem>> {
        let record = self
            .accounts
            .load_provider_account(account_id)
            .await
            .map_err(|error| admin_store_error(ENTITY, error))?;
        let Some(record) = record else {
            return Ok(None);
        };
        let now = Utc::now();
        let (projection, model_cooldowns) =
            super::runtime::account_directory_projection(&record.summary, now.into(), &runtime);
        let account_id = record.summary.id.clone();
        let mut groups = self
            .account_groups_by_account(std::slice::from_ref(&account_id))
            .await?;
        let mut account = admin_account_record(record.summary)?;
        account.groups = groups.remove(&account_id).unwrap_or_default();
        Ok(Some(AccountPageItem {
            model_cooldowns,
            account,
            projection,
        }))
    }

    async fn codex_usage_accounts(
        &self,
        account_ids: &[String],
    ) -> AdminStoreResult<Vec<CodexUsageAccountSummary>> {
        sqlx::query_as::<_, (String, String, Option<String>)>(
            "select id, name, email from provider_accounts
             where id = any($1) and enabled and provider_kind = 'openai'
               and authentication_kind = 'oauth'
             order by id",
        )
        .bind(account_ids)
        .fetch_all(&self.pool)
        .await
        .map(|rows| {
            rows.into_iter()
                .map(|(id, name, email)| CodexUsageAccountSummary { id, name, email })
                .collect()
        })
        .map_err(|_| admin_store_error(ENTITY, postgres_unavailable("list Codex usage accounts")))
    }

    async fn load_account_usage(
        &self,
        range: TimeRange,
        account_ids: &[String],
    ) -> AdminStoreResult<Vec<AccountUsage>> {
        let range = ObservabilityRange::new(range.start, range.end)
            .map_err(|error| admin_store_error(ENTITY, error))?;
        self.usage_observations(range, account_ids)
            .await?
            .into_iter()
            .map(admin_account_usage)
            .collect()
    }

    async fn load_account_usage_by_windows(
        &self,
        windows: &[AccountUsageWindowQuery],
    ) -> AdminStoreResult<Vec<AccountUsageWindowResult>> {
        self.usage_by_windows(windows).await
    }

    async fn list_credentials(
        &self,
        provider_kind: &ProviderKind,
        query: CredentialListQuery,
    ) -> AdminStoreResult<CredentialPage> {
        let (control_plane, accounts) = futures::try_join!(
            self.control_plane.load_control_plane(),
            self.accounts
                .list_provider_accounts(Some(provider_kind.as_str()), true),
        )
        .map_err(|error| admin_store_error(ENTITY, error))?;
        let mut accounts = accounts
            .into_iter()
            .filter(|account| account.provider_kind == provider_kind.as_str())
            .filter(|account| {
                query
                    .credential_state
                    .as_ref()
                    .is_none_or(|expected| expected.matches(account.credential_state))
            })
            .filter(|account| {
                query
                    .enabled
                    .is_none_or(|enabled| account.enabled == enabled)
            })
            .filter(|account| {
                let CredentialListWindow::Page {
                    cursor: Some(cursor),
                    ..
                } = &query.window
                else {
                    return true;
                };
                account.created_at > cursor.created_at
                    || (account.created_at == cursor.created_at
                        && account.id.as_str() > cursor.account_id.as_str())
            })
            .collect::<Vec<_>>();
        if matches!(&query.window, CredentialListWindow::Page { .. }) {
            accounts.sort_by(|left, right| {
                left.created_at
                    .cmp(&right.created_at)
                    .then_with(|| left.id.cmp(&right.id))
            });
        }
        let next_cursor = match query.window {
            CredentialListWindow::All => None,
            CredentialListWindow::Page { page_size, .. } => {
                let page_size = usize::from(page_size.get());
                let has_more = accounts.len() > page_size;
                accounts.truncate(page_size);
                has_more
                    .then(|| accounts.last())
                    .flatten()
                    .map(|account| {
                        Ok(CredentialCursor {
                            created_at: account.created_at,
                            account_id: CoreProviderAccountId::new(account.id.clone()).map_err(
                                |_| {
                                    AdminStoreError::new(
                                        AdminStoreErrorKind::Invalid,
                                        ENTITY,
                                        "persisted Provider account ID is invalid",
                                    )
                                },
                            )?,
                        })
                    })
                    .transpose()?
            }
        };
        Ok(CredentialPage {
            config_revision: admin_revision(control_plane.settings.config_revision)?,
            items: accounts
                .into_iter()
                .map(admin_account_record)
                .collect::<AdminStoreResult<Vec<_>>>()?,
            next_cursor,
        })
    }

    async fn credential_details(
        &self,
        provider_kind: &ProviderKind,
        account_id: &CoreProviderAccountId,
    ) -> AdminStoreResult<Option<CredentialDetails>> {
        let (control_plane, account) = futures::try_join!(
            self.control_plane.load_control_plane(),
            self.accounts.load_provider_account(account_id.as_str()),
        )
        .map_err(|error| admin_store_error(ENTITY, error))?;
        account
            .filter(|record| record.summary.provider_kind == provider_kind.as_str())
            .map(|record| {
                Ok(CredentialDetails {
                    config_revision: admin_revision(control_plane.settings.config_revision)?,
                    credential: admin_account_record(record.summary)?,
                })
            })
            .transpose()
    }

    async fn credential_export_scopes(
        &self,
        account_ids: &[CoreProviderAccountId],
    ) -> AdminStoreResult<BTreeMap<String, CredentialExportScope>> {
        let ids = account_ids
            .iter()
            .map(|id| id.as_str().to_owned())
            .collect::<Vec<_>>();
        validate_admin_account_ids(&ids).map_err(|error| admin_store_error(ENTITY, error))?;
        let rows = sqlx::query_as::<_, (String,String,String)>(
            "select id,provider_kind,authentication_kind from provider_accounts where id=any($1::text[])",
        ).bind(&ids).fetch_all(&self.pool).await
          .map_err(|_| admin_store_error(ENTITY, postgres_unavailable("read export account scopes")))?;
        rows.into_iter()
            .map(|(id, provider, authentication_kind)| {
                let provider_kind = ProviderKind::new(provider).map_err(|_| {
                    admin_store_error(ENTITY, invalid("invalid export provider kind"))
                })?;
                Ok((
                    id,
                    CredentialExportScope {
                        provider_kind,
                        authentication_kind,
                    },
                ))
            })
            .collect()
    }

    async fn load_credentials_for_export(
        &self,
        provider_kind: &ProviderKind,
        accounts: &[(CoreProviderAccountId, String)],
    ) -> AdminStoreResult<Vec<ProviderExportCredentialInput>> {
        let (ids, auth): (Vec<_>, Vec<_>) = accounts
            .iter()
            .map(|(id, auth)| (id.as_str().to_owned(), auth.as_str()))
            .unzip();
        validate_admin_account_ids(&ids).map_err(|error| admin_store_error(ENTITY, error))?;
        let records = self
            .accounts
            .load_export_records(provider_kind.as_str(), &ids, Some(&auth))
            .await
            .map_err(|error| admin_store_error(ENTITY, error))?;
        if records.len() != ids.len() {
            return Err(AdminStoreError::new(
                AdminStoreErrorKind::NotFound,
                ENTITY,
                "one or more exported credentials do not exist or changed scope",
            ));
        }
        records
            .into_iter()
            .map(|record| {
                Ok(ProviderExportCredentialInput {
                    account: admin_account_record(record.summary)?,
                    provider_material: ProviderDocument::new(OpaqueProviderData::new(
                        record.provider_credentials_json.fields().clone(),
                    )),
                })
            })
            .collect()
    }

    async fn commit_credential_import(
        &self,
        command: CredentialImportCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialImportResult> {
        self.commit_prepared_import(
            command.prepared,
            command.settings,
            context,
            "import_document",
            command.outbound_proxy,
        )
        .await
    }

    async fn commit_authorization(
        &self,
        command: AuthorizationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        match command.credential {
            AuthorizationCredentialCommit::Create(credential) => {
                let CredentialImportResult {
                    config_revision,
                    credentials,
                } = self
                    .commit_prepared_import(
                        PreparedCredentialImport {
                            provider_kind: credential.provider_kind.clone(),
                            credentials: vec![credential],
                        },
                        command.settings,
                        context,
                        "authorize",
                        command
                            .pending
                            .outbound_proxy_id()
                            .zip(command.pending.outbound_proxy())
                            .map(
                                |(id, proxy)| gateway_admin::model::proxies::ImportProxyBinding {
                                    id: id.to_owned(),
                                    proxy: proxy.clone(),
                                },
                            ),
                    )
                    .await?;
                let [receipt]: [CredentialImportReceipt; 1] =
                    credentials.try_into().map_err(|_| {
                        AdminStoreError::new(
                            AdminStoreErrorKind::Unavailable,
                            ENTITY,
                            "authorization import returned an unexpected account count",
                        )
                    })?;
                Ok(CredentialMutationResult {
                    config_revision,
                    account_id: receipt.account_id,
                    credential_revision: receipt.credential_revision,
                })
            }
            AuthorizationCredentialCommit::Reauthorize(prepared) => {
                if command.settings.is_some() {
                    return Err(AdminStoreError::new(
                        AdminStoreErrorKind::Invalid,
                        ENTITY,
                        "reauthorization cannot change account settings",
                    ));
                }
                self.commit_prepared_rotation(prepared, None, context, "reauthorize")
                    .await
            }
        }
    }

    async fn commit_credential_rotation(
        &self,
        command: CredentialRotationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        self.commit_prepared_rotation(
            command.prepared,
            command.settings,
            context,
            "rotate_credential",
        )
        .await
    }

    async fn commit_credential_refresh(
        &self,
        command: CredentialRotationCommit,
        context: &MutationContext,
    ) -> AdminStoreResult<CredentialMutationResult> {
        if command.settings.is_some() {
            return Err(AdminStoreError::new(
                AdminStoreErrorKind::Invalid,
                ENTITY,
                "credential refresh cannot change account settings",
            ));
        }
        self.commit_prepared_rotation(command.prepared, None, context, "refresh_credential")
            .await
    }

    async fn update_account(
        &self,
        command: UpdateAccount,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult> {
        let account_id = CoreProviderAccountId::new(command.account_id.clone()).map_err(|_| {
            AdminStoreError::new(
                AdminStoreErrorKind::Invalid,
                ENTITY,
                "invalid provider account ID",
            )
        })?;
        let mut changed_fields = vec![
            "enabled".to_owned(),
            "concurrency_limit".to_owned(),
            "weight".to_owned(),
            "groups".to_owned(),
        ];
        if command.dispatch_hours.is_some() {
            changed_fields.push("dispatch_hours".to_owned());
        }
        if command.model_access.is_some() {
            changed_fields.push("model_access".to_owned());
        }
        if command.outbound_proxy.is_some() {
            changed_fields.push("outbound_proxy".to_owned());
        }
        let config_revision = self
            .accounts
            .batch_update_provider_accounts_admin(BatchUpdateProviderAccountsAdmin {
                dispatch_hours: command.dispatch_hours,
                quota_usage_limits: None,
                auto_use_quota_credits: None,
                account_ids: vec![command.account_id.clone()],
                enabled: Some(command.enabled),
                concurrency_limit: Some(command.concurrency_limit),
                weight: Some(command.weight),
                model_access: command.model_access,
                group_ids: Some(command.group_ids),
                outbound_proxy: command.outbound_proxy,
                audit: mutation_audit(
                    context,
                    "update",
                    "provider_account",
                    &command.account_id,
                    changed_fields,
                ),
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))
            .and_then(admin_revision)?;
        Ok(AccountUpdateResult {
            config_revision,
            account_id,
        })
    }

    async fn recover_account(
        &self,
        account_id: &CoreProviderAccountId,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountUpdateResult> {
        if let Some(cooldowns) = self.cooldowns.as_deref() {
            cooldowns.clear_all(account_id).await.map_err(|_| {
                AdminStoreError::new(
                    AdminStoreErrorKind::Unavailable,
                    ENTITY,
                    "provider account cooldown cleanup failed",
                )
            })?;
        }
        let config_revision = self
            .accounts
            .recover_provider_account_admin(RecoverProviderAccount {
                account_id: account_id.as_str().to_owned(),
                audit: mutation_audit(
                    context,
                    "recover",
                    "provider_account",
                    account_id.as_str(),
                    vec!["status".to_owned(), "quota".to_owned()],
                ),
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))
            .and_then(admin_revision)?;
        Ok(AccountUpdateResult {
            config_revision,
            account_id: account_id.clone(),
        })
    }

    async fn batch_update_accounts(
        &self,
        command: BatchUpdateAccounts,
        context: &MutationContext,
    ) -> AdminStoreResult<AccountsUpdateResult> {
        let account_ids = command
            .account_ids
            .iter()
            .map(|id| {
                CoreProviderAccountId::new(id.clone()).map_err(|_| {
                    AdminStoreError::new(
                        AdminStoreErrorKind::Invalid,
                        ENTITY,
                        "invalid provider account ID",
                    )
                })
            })
            .collect::<AdminStoreResult<Vec<_>>>()?;
        let audit_target = if command.account_ids.len() == 1 {
            command.account_ids[0].clone()
        } else {
            "provider_accounts".to_owned()
        };
        let mut changed_fields = Vec::new();
        for (changed, field) in [
            (command.dispatch_hours.is_some(), "dispatch_hours"),
            (command.quota_usage_limits.is_some(), "quota_usage_limits"),
            (
                command.auto_use_quota_credits.is_some(),
                "auto_use_quota_credits",
            ),
            (command.enabled.is_some(), "enabled"),
            (command.concurrency_limit.is_some(), "concurrency_limit"),
            (command.weight.is_some(), "weight"),
            (command.group_ids.is_some(), "groups"),
        ] {
            if changed {
                changed_fields.push(field.to_owned());
            }
        }
        if command.model_access.is_some() {
            changed_fields.push("model_access".to_owned());
        }
        if command.outbound_proxy.is_some() {
            changed_fields.push("outbound_proxy".to_owned());
        }
        let config_revision = self
            .accounts
            .batch_update_provider_accounts_admin(BatchUpdateProviderAccountsAdmin {
                dispatch_hours: command.dispatch_hours,
                quota_usage_limits: command.quota_usage_limits,
                auto_use_quota_credits: command.auto_use_quota_credits,
                account_ids: command.account_ids,
                enabled: command.enabled,
                concurrency_limit: command.concurrency_limit,
                weight: command.weight,
                model_access: command.model_access,
                group_ids: command.group_ids,
                outbound_proxy: command.outbound_proxy,
                audit: mutation_audit(
                    context,
                    "batch_update",
                    "provider_account",
                    &audit_target,
                    changed_fields,
                ),
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))
            .and_then(admin_revision)?;
        Ok(AccountsUpdateResult {
            config_revision,
            account_ids,
        })
    }

    async fn delete_accounts(
        &self,
        command: DeleteAccounts,
        context: &MutationContext,
    ) -> AdminStoreResult<AdminRevision> {
        let first_account_id = command.account_ids.first().ok_or_else(|| {
            AdminStoreError::new(
                AdminStoreErrorKind::Invalid,
                ENTITY,
                "account deletion requires at least one account ID",
            )
        })?;
        let scope = self.required_scope(first_account_id).await?;
        let audit_target = if command.account_ids.len() == 1 {
            first_account_id.clone()
        } else {
            "provider_accounts".to_owned()
        };
        self.accounts
            .delete_provider_accounts_admin(DeleteProviderAccounts {
                scope,
                account_ids: command.account_ids,
                audit: mutation_audit(
                    context,
                    "delete",
                    "provider_account",
                    &audit_target,
                    Vec::new(),
                ),
            })
            .await
            .map_err(|error| admin_store_error(ENTITY, error))
            .and_then(admin_revision)
    }

    async fn record_credential_export(
        &self,
        account_ids: &[CoreProviderAccountId],
        context: &MutationContext,
    ) -> AdminStoreResult<()> {
        let ids = account_ids
            .iter()
            .map(|id| id.as_str().to_owned())
            .collect::<Vec<_>>();
        validate_admin_account_ids(&ids).map_err(|error| admin_store_error(ENTITY, error))?;
        let mut transaction = self.accounts.pool.begin().await.map_err(|_| {
            admin_store_error(
                ENTITY,
                postgres_unavailable("begin credential export audit"),
            )
        })?;
        let result = async {
            let present: Vec<String> = sqlx::query_scalar(
                "select id from provider_accounts where id=any($1::text[]) order by id for key share",
            ).bind(&ids).fetch_all(&mut *transaction).await
              .map_err(|_|postgres_unavailable("check export account existence"))?;
            if present.len() != ids.len() {
                return Err(StoreError::NotFound {entity: ENTITY, id: "exported account".to_owned()});
            }
            let revision: i64 = sqlx::query_scalar("select config_revision from runtime_settings where id=1")
                .fetch_one(&mut *transaction).await.map_err(|_|postgres_unavailable("read credential export revision"))?;
            let revision = Revision::new(u64::try_from(revision).map_err(|_|invalid("invalid config revision"))?)?;
            let events = ids.iter().map(|id| mutation_audit(
                context, "export_credentials", "provider_account", id, Vec::new(),
            )).collect();
            super::super::append_admin_audit_events_in_transaction(&mut transaction, events, revision).await
        }
        .await;
        finish_admin_transaction(transaction, result, "credential export audit")
            .await
            .map_err(|error| admin_store_error(ENTITY, error))
    }
}
