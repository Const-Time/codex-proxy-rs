//! Account group HTTP wire and fixed routes.

use std::collections::BTreeMap;

use axum::{
    Router,
    extract::State,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use gateway_admin::model::{
    PageSize,
    account_groups::{
        AccountGroupAccountSummary, AccountGroupCapacity, AccountGroupColor, AccountGroupListQuery,
        AccountGroupMutation, AccountGroupPage, AccountGroupPolicy, AccountGroupPolicyPatch,
        AccountGroupRecord, AccountGroupUsage, CreateAccountGroup, DeleteAccountGroup,
        SetAccountGroupEnabled, UpdateAccountGroup,
    },
};
use gateway_core::{
    account::{AccountModelAccess, FastMode},
    routing::AccountGroupId,
};
use serde::{Deserialize, Serialize};

use super::{
    AdminAuth, AdminEnvelope, AdminError, AdminJson, AdminQuery, AdminResponse, AdminSessionState,
    PageMeta, WireValidationError, wire::map_admin_service_error,
};

const DEFAULT_PAGE_SIZE: u32 = 50;
const MAX_PAGE_SIZE: u32 = 200;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListAccountGroupsQuery {
    page: Option<u32>,
    page_size: Option<u32>,
    search: Option<String>,
    enabled: Option<bool>,
}

impl ListAccountGroupsQuery {
    fn into_command(self) -> Result<AccountGroupListQuery, WireValidationError> {
        let page = self.page.unwrap_or(1);
        let page_size = self.page_size.unwrap_or(DEFAULT_PAGE_SIZE);
        if page == 0 || page_size == 0 || page_size > MAX_PAGE_SIZE {
            return Err(WireValidationError::new("page"));
        }
        let search = self
            .search
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if search
            .as_deref()
            .is_some_and(|value| value.len() > 256 || value.chars().any(char::is_control))
        {
            return Err(WireValidationError::new("search"));
        }
        Ok(AccountGroupListQuery {
            page,
            page_size: PageSize::new(
                u16::try_from(page_size).map_err(|_| WireValidationError::new("pageSize"))?,
            )
            .map_err(|_| WireValidationError::new("pageSize"))?,
            search,
            enabled: self.enabled,
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateAccountGroupRequest {
    #[serde(default)]
    dispatch_hours: gateway_core::account::AccountDispatchHours,
    #[serde(default)]
    model_access: AccountModelAccess,
    #[serde(default)]
    fast_mode: FastMode,
    allow_image_generation: Option<bool>,
    allow_subagents: Option<bool>,
    #[serde(default)]
    model_multipliers: BTreeMap<String, gateway_admin::model::account_groups::GroupModelMultiplier>,
    daily_limit_usd: Option<String>,
    weekly_limit_usd: Option<String>,
    name: String,
    description: Option<String>,
    color: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateAccountGroupRequest {
    dispatch_hours: Option<gateway_core::account::AccountDispatchHours>,
    model_access: Option<AccountModelAccess>,
    fast_mode: Option<FastMode>,
    allow_image_generation: Option<bool>,
    allow_subagents: Option<bool>,
    #[serde(default)]
    model_multipliers: BTreeMap<String, gateway_admin::model::account_groups::GroupModelMultiplier>,
    daily_limit_usd: String,
    weekly_limit_usd: String,
    id: String,
    name: String,
    description: Option<String>,
    color: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AccountGroupIdRequest {
    id: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountGroupView {
    dispatch_hours: gateway_core::account::AccountDispatchHours,
    model_access: AccountModelAccess,
    fast_mode: FastMode,
    allow_image_generation: bool,
    allow_subagents: bool,
    model_multipliers: BTreeMap<String, gateway_admin::model::account_groups::GroupModelMultiplier>,
    daily_limit_usd: String,
    weekly_limit_usd: String,
    id: String,
    name: String,
    description: Option<String>,
    color: String,
    enabled: bool,
    member_count: u64,
    user_count: u64,
    provider_counts: BTreeMap<String, u64>,
    client_key_count: u64,
    account_summary: AccountGroupAccountSummaryView,
    capacity: AccountGroupCapacityView,
    usage: AccountGroupUsageView,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountGroupAccountSummaryView {
    available: u64,
    limited: u64,
    total: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountGroupCapacityView {
    used_slots: Option<u64>,
    total_slots: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountGroupUsageView {
    today_usd: String,
    retained_total_usd: String,
}

impl From<AccountGroupRecord> for AccountGroupView {
    fn from(record: AccountGroupRecord) -> Self {
        Self {
            dispatch_hours: record.policy.dispatch_hours,
            model_access: record.policy.model_access,
            fast_mode: record.policy.fast_mode,
            allow_image_generation: record.policy.allow_image_generation,
            allow_subagents: record.policy.allow_subagents,
            model_multipliers: record.model_multipliers,
            daily_limit_usd: record.budget.daily_usd.canonical(),
            weekly_limit_usd: record.budget.weekly_usd.canonical(),
            id: record.id.to_string(),
            name: record.name,
            description: record.description,
            color: record.color.as_str().to_owned(),
            enabled: record.enabled,
            member_count: record.member_count,
            user_count: record.user_count,
            provider_counts: record.provider_counts,
            client_key_count: record.client_key_count,
            account_summary: account_summary_view(record.account_summary),
            capacity: capacity_view(record.capacity),
            usage: usage_view(record.usage),
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

fn account_summary_view(summary: AccountGroupAccountSummary) -> AccountGroupAccountSummaryView {
    AccountGroupAccountSummaryView {
        available: summary.available,
        limited: summary.limited,
        total: summary.total,
    }
}

fn capacity_view(capacity: AccountGroupCapacity) -> AccountGroupCapacityView {
    AccountGroupCapacityView {
        used_slots: capacity.used_slots,
        total_slots: capacity.total_slots,
    }
}

fn usage_view(usage: AccountGroupUsage) -> AccountGroupUsageView {
    AccountGroupUsageView {
        today_usd: usage.today_usd.to_string(),
        retained_total_usd: usage.retained_total_usd.to_string(),
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountGroupPageData {
    items: Vec<AccountGroupView>,
    page: PageMeta,
    config_revision: u64,
}

impl From<AccountGroupPage> for AccountGroupPageData {
    fn from(page: AccountGroupPage) -> Self {
        let total_pages = if page.total == 0 {
            0
        } else {
            page.total.div_ceil(u64::from(page.page_size))
        };
        Self {
            items: page.items.into_iter().map(Into::into).collect(),
            page: PageMeta::new(
                page.page,
                u32::from(page.page_size),
                page.total,
                u32::try_from(total_pages).unwrap_or(u32::MAX),
            ),
            config_revision: page.config_revision.get(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountGroupMutationData {
    id: String,
    record: Option<AccountGroupView>,
    config_revision: u64,
}

impl From<AccountGroupMutation> for AccountGroupMutationData {
    fn from(mutation: AccountGroupMutation) -> Self {
        Self {
            id: mutation.id.to_string(),
            record: mutation.record.map(Into::into),
            config_revision: mutation.config_revision.get(),
        }
    }
}

/// Construct all fixed account-group management routes.
pub fn router<S>() -> Router<S>
where
    S: AdminSessionState + Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/api/admin/account-groups", get(list::<S>))
        .route("/api/admin/account-groups/catalog", get(catalog::<S>))
        .route("/api/admin/account-groups/create", post(create::<S>))
        .route("/api/admin/account-groups/update", post(update::<S>))
        .route("/api/admin/account-groups/enable", post(enable::<S>))
        .route("/api/admin/account-groups/disable", post(disable::<S>))
        .route("/api/admin/account-groups/delete", post(delete::<S>))
}

#[derive(Serialize)]
struct CatalogEntry {
    id: String,
    name: String,
    color: String,
    enabled: bool,
}

async fn catalog<S: AdminSessionState + Send + Sync>(
    _auth: AdminAuth,
    State(state): State<S>,
    AdminQuery(query): AdminQuery<ListAccountGroupsQuery>,
) -> Result<impl IntoResponse, AdminError> {
    let items = state
        .admin_services()
        .account_groups()
        .catalog(query.into_command().map_err(map_wire_error)?)
        .await
        .map_err(map_service_error)?;
    Ok(AdminResponse::new(
        StatusCode::OK,
        AdminEnvelope::ok(
            items
                .into_iter()
                .map(|g| CatalogEntry {
                    id: g.id.as_str().into(),
                    name: g.name,
                    color: g.color.as_str().into(),
                    enabled: g.enabled,
                })
                .collect::<Vec<_>>(),
        ),
    ))
}

async fn list<S>(
    _auth: AdminAuth,
    State(state): State<S>,
    AdminQuery(query): AdminQuery<ListAccountGroupsQuery>,
) -> Result<impl IntoResponse, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    let result = state
        .admin_services()
        .account_groups()
        .list(query.into_command().map_err(map_wire_error)?)
        .await
        .map_err(map_service_error)?;
    Ok(AdminResponse::new(
        StatusCode::OK,
        AdminEnvelope::ok(AccountGroupPageData::from(result)),
    ))
}

async fn create<S>(
    auth: AdminAuth,
    State(state): State<S>,
    AdminJson(request): AdminJson<CreateAccountGroupRequest>,
) -> Result<impl IntoResponse, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    validate_group_fields(&request.name, request.description.as_deref())?;
    mutation_response(
        StatusCode::CREATED,
        state
            .admin_services()
            .account_groups()
            .create(
                &auth.context().mutation_context(),
                CreateAccountGroup {
                    policy: AccountGroupPolicy {
                        dispatch_hours: request.dispatch_hours,
                        model_access: request.model_access,
                        fast_mode: request.fast_mode,
                        allow_image_generation: request.allow_image_generation.unwrap_or(true),
                        allow_subagents: request.allow_subagents.unwrap_or(true),
                    },
                    model_multipliers: request.model_multipliers,
                    budget: parse_group_budget(
                        request.daily_limit_usd.as_deref().unwrap_or("0"),
                        request.weekly_limit_usd.as_deref().unwrap_or("0"),
                    )?,
                    name: request.name,
                    description: request.description,
                    color: group_color(&request.color)?,
                },
            )
            .await,
    )
}

async fn update<S>(
    auth: AdminAuth,
    State(state): State<S>,
    AdminJson(request): AdminJson<UpdateAccountGroupRequest>,
) -> Result<impl IntoResponse, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    validate_group_fields(&request.name, request.description.as_deref())?;
    mutation_response(
        StatusCode::OK,
        state
            .admin_services()
            .account_groups()
            .update(
                &auth.context().mutation_context(),
                UpdateAccountGroup {
                    policy: AccountGroupPolicyPatch {
                        dispatch_hours: request.dispatch_hours,
                        model_access: request.model_access,
                        fast_mode: request.fast_mode,
                        allow_image_generation: request.allow_image_generation,
                        allow_subagents: request.allow_subagents,
                    },
                    model_multipliers: request.model_multipliers,
                    budget: parse_group_budget(
                        &request.daily_limit_usd,
                        &request.weekly_limit_usd,
                    )?,
                    id: group_id(request.id)?,
                    name: request.name,
                    description: request.description,
                    color: group_color(&request.color)?,
                },
            )
            .await,
    )
}

async fn enable<S>(
    auth: AdminAuth,
    State(state): State<S>,
    AdminJson(request): AdminJson<AccountGroupIdRequest>,
) -> Result<impl IntoResponse, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    set_enabled(auth, state, request, true).await
}

async fn disable<S>(
    auth: AdminAuth,
    State(state): State<S>,
    AdminJson(request): AdminJson<AccountGroupIdRequest>,
) -> Result<impl IntoResponse, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    set_enabled(auth, state, request, false).await
}

async fn set_enabled<S>(
    auth: AdminAuth,
    state: S,
    request: AccountGroupIdRequest,
    enabled: bool,
) -> Result<AdminResponse<AdminEnvelope<AccountGroupMutationData>>, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    mutation_response(
        StatusCode::OK,
        state
            .admin_services()
            .account_groups()
            .set_enabled(
                &auth.context().mutation_context(),
                SetAccountGroupEnabled {
                    id: group_id(request.id)?,
                    enabled,
                },
            )
            .await,
    )
}

async fn delete<S>(
    auth: AdminAuth,
    State(state): State<S>,
    AdminJson(request): AdminJson<AccountGroupIdRequest>,
) -> Result<impl IntoResponse, AdminError>
where
    S: AdminSessionState + Send + Sync,
{
    mutation_response(
        StatusCode::OK,
        state
            .admin_services()
            .account_groups()
            .delete(
                &auth.context().mutation_context(),
                DeleteAccountGroup {
                    id: group_id(request.id)?,
                },
            )
            .await,
    )
}

fn mutation_response(
    status: StatusCode,
    result: Result<AccountGroupMutation, gateway_admin::model::AdminError>,
) -> Result<AdminResponse<AdminEnvelope<AccountGroupMutationData>>, AdminError> {
    let result = result.map_err(map_service_error)?;
    Ok(AdminResponse::new(
        status,
        AdminEnvelope::ok(AccountGroupMutationData::from(result)),
    ))
}

fn group_id(value: String) -> Result<AccountGroupId, AdminError> {
    AccountGroupId::new(value).map_err(|_| AdminError::bad_request("账号组 ID 不合法"))
}

fn group_color(value: &str) -> Result<AccountGroupColor, AdminError> {
    AccountGroupColor::parse(value).ok_or_else(|| AdminError::bad_request("账号组颜色不合法"))
}

fn validate_group_fields(name: &str, description: Option<&str>) -> Result<(), AdminError> {
    if name.trim() != name
        || name.is_empty()
        || name.chars().count() > 100
        || name.chars().any(char::is_control)
        || description
            .is_some_and(|value| value.len() > 4096 || value.chars().any(char::is_control))
    {
        return Err(AdminError::bad_request("账号组请求不合法"));
    }
    Ok(())
}

fn map_wire_error(_: WireValidationError) -> AdminError {
    AdminError::bad_request("账号组查询参数不合法")
}

fn map_service_error(error: gateway_admin::model::AdminError) -> AdminError {
    map_admin_service_error(error)
}

fn parse_group_budget(
    daily: &str,
    weekly: &str,
) -> Result<gateway_core::engine::budget::ClientBudgetLimits, AdminError> {
    Ok(gateway_core::engine::budget::ClientBudgetLimits {
        daily_usd: daily
            .parse()
            .map_err(|_| AdminError::bad_request("日限额须为非负 USD 金额"))?,
        weekly_usd: weekly
            .parse()
            .map_err(|_| AdminError::bad_request("周限额须为非负 USD 金额"))?,
    })
}
