//! 账号管理请求、响应与查询 wire contract。

use super::*;
use gateway_admin::model::accounts::AccountListView;

#[derive(Debug, Clone)]
pub struct AccountProxyUpdate(pub Option<gateway_core::account::OutboundProxy>);

impl<'de> Deserialize<'de> for AccountProxyUpdate {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.is_empty() {
            return Ok(Self(None));
        }
        gateway_core::account::OutboundProxy::parse(&value)
            .map(|proxy| Self(Some(proxy)))
            .map_err(serde::de::Error::custom)
    }
}

pub(super) fn proxy_selection(
    id: Option<String>,
    url: Option<AccountProxyUpdate>,
) -> Result<Option<gateway_admin::model::proxies::AccountProxySelection>, WireValidationError> {
    use gateway_admin::model::proxies::AccountProxySelection;
    match (id, url) {
        (Some(_), Some(_)) => Err(WireValidationError::new("outboundProxyId")),
        (Some(id), None) if id.is_empty() => Ok(Some(AccountProxySelection::Direct)),
        (Some(id), None) => {
            if id.len() > 128
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            {
                return Err(WireValidationError::new("outboundProxyId"));
            }
            Ok(Some(AccountProxySelection::Saved(id)))
        }
        (None, Some(value)) => Ok(Some(
            value
                .0
                .map_or(AccountProxySelection::Direct, AccountProxySelection::Url),
        )),
        (None, None) => Ok(None),
    }
}

/// 账号列表查询参数。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ListQuery {
    #[serde(default, deserialize_with = "deserialize_account_list_view")]
    pub view: AccountListView,
    pub page: Option<u32>,
    pub page_size: Option<u32>,
    pub provider: Option<String>,
    pub group_id: Option<String>,
    pub search: Option<String>,
    pub status: Option<String>,
    pub sort_by: Option<String>,
    pub sort_direction: Option<String>,
}

fn deserialize_account_list_view<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<AccountListView, D::Error> {
    match String::deserialize(deserializer)?.as_str() {
        "directory" => Ok(AccountListView::Directory),
        "usage" => Ok(AccountListView::Usage),
        "full" => Ok(AccountListView::Full),
        other => Err(serde::de::Error::unknown_variant(
            other,
            &["directory", "usage", "full"],
        )),
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BatchUpdateAccountsRequest {
    pub dispatch_hours: Option<gateway_core::account::AccountDispatchHours>,
    pub quota_usage_limits: Option<gateway_core::account::AccountQuotaUsageLimits>,
    pub auto_use_quota_credits: Option<bool>,
    pub outbound_proxy_id: Option<String>,
    pub outbound_proxy_url: Option<AccountProxyUpdate>,
    pub account_ids: Vec<String>,
    pub enabled: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable_limit")]
    pub concurrency_limit: Option<Option<u64>>,
    pub weight: Option<u64>,
    pub model_access: Option<gateway_core::account::AccountModelAccess>,
    pub group_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BatchUpdatedAccountsData {
    account_ids: Vec<String>,
    config_revision: u64,
}

impl From<AccountsUpdateResult> for BatchUpdatedAccountsData {
    fn from(result: AccountsUpdateResult) -> Self {
        Self {
            account_ids: result
                .account_ids
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            config_revision: result.config_revision.get(),
        }
    }
}

fn deserialize_optional_nullable_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<u64>>, D::Error> {
    Option::<u64>::deserialize(deserializer).map(Some)
}

impl BatchUpdateAccountsRequest {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        if self.account_ids.is_empty()
            || self.account_ids.len() > MAX_ACCOUNT_GROUP_BATCH
            || self
                .account_ids
                .iter()
                .any(|id| require_account_id(id, "accountIds").is_err())
            || self.account_ids.iter().collect::<BTreeSet<_>>().len() != self.account_ids.len()
        {
            return Err(WireValidationError::new("accountIds"));
        }
        if let Some(group_ids) = &self.group_ids {
            validate_wire_group_ids(group_ids)?;
        }
        self.concurrency_limit
            .map(parse_concurrency_limit)
            .transpose()?;
        self.weight.map(parse_account_weight).transpose()?;
        if self.dispatch_hours.is_none()
            && self.quota_usage_limits.is_none()
            && self.auto_use_quota_credits.is_none()
            && self.enabled.is_none()
            && self.concurrency_limit.is_none()
            && self.weight.is_none()
            && self.group_ids.is_none()
            && self.model_access.is_none()
            && self.outbound_proxy_id.is_none()
            && self.outbound_proxy_url.is_none()
        {
            return Err(WireValidationError::new("accountSettings"));
        }
        Ok(())
    }

    pub(super) fn into_command(self) -> Result<BatchUpdateAccounts, WireValidationError> {
        self.validate()?;
        Ok(BatchUpdateAccounts {
            dispatch_hours: self.dispatch_hours,
            quota_usage_limits: self.quota_usage_limits,
            auto_use_quota_credits: self.auto_use_quota_credits,
            outbound_proxy: proxy_selection(self.outbound_proxy_id, self.outbound_proxy_url)?,
            account_ids: self.account_ids,
            enabled: self.enabled,
            concurrency_limit: self
                .concurrency_limit
                .map(parse_concurrency_limit)
                .transpose()?,
            weight: self.weight.map(parse_account_weight).transpose()?,
            model_access: self.model_access,
            group_ids: self
                .group_ids
                .as_deref()
                .map(validate_wire_group_ids)
                .transpose()?,
        })
    }
}

impl ListQuery {
    /// 解析并校验全部 wire 字段，生成 Admin 查询命令。
    pub fn validate(self) -> Result<AccountListQuery, WireValidationError> {
        let page = self.page.unwrap_or(1);
        if page == 0 {
            return Err(WireValidationError::new("page"));
        }
        let page_size = self.page_size.unwrap_or(DEFAULT_PAGE_SIZE);
        if page_size == 0 || page_size > MAX_PAGE_SIZE {
            return Err(WireValidationError::new("pageSize"));
        }
        let provider_kind = parse_provider(self.provider.as_deref().unwrap_or("all"))?;
        let group_filter = match self.group_id.as_deref().map(str::trim) {
            None | Some("") => None,
            Some("ungrouped") => Some(AccountGroupFilter::Ungrouped),
            Some(value) => Some(AccountGroupFilter::Group(
                AccountGroupId::new(value.to_owned())
                    .map_err(|_| WireValidationError::new("groupId"))?,
            )),
        };
        let search = self
            .search
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if search.as_deref().is_some_and(|value| {
            value.len() > MAX_SEARCH_BYTES || value.chars().any(char::is_control)
        }) {
            return Err(WireValidationError::new("search"));
        }
        let status = match self.status.as_deref().map(str::trim) {
            None | Some("") => None,
            Some(value) => Some(
                DomainAccountStatus::parse(&value.to_ascii_lowercase())
                    .ok_or_else(|| WireValidationError::new("status"))?,
            ),
        };
        let sort = match (self.sort_by.as_deref(), self.sort_direction.as_deref()) {
            (None, None) => None,
            (Some(field), Some(direction)) => Some(AccountSort {
                field: parse_sort_field(field).ok_or_else(|| WireValidationError::new("sortBy"))?,
                direction: parse_sort_direction(direction)
                    .ok_or_else(|| WireValidationError::new("sortDirection"))?,
            }),
            _ => return Err(WireValidationError::new("sort")),
        };
        Ok(AccountListQuery {
            page,
            page_size: PageSize::new(
                u16::try_from(page_size).map_err(|_| WireValidationError::new("pageSize"))?,
            )
            .map_err(|_| WireValidationError::new("pageSize"))?,
            provider_kind,
            group_filter,
            search,
            status,
            sort,
        })
    }
}

fn parse_provider(value: &str) -> Result<Option<ProviderKind>, WireValidationError> {
    let value = value.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("all") {
        return Ok(None);
    }
    ProviderKind::new(value.to_owned())
        .map(Some)
        .map_err(|_| WireValidationError::new("provider"))
}

fn parse_sort_field(value: &str) -> Option<AccountSortField> {
    match value.trim() {
        "name" => Some(AccountSortField::Name),
        "email" => Some(AccountSortField::Email),
        "status" => Some(AccountSortField::Status),
        "planType" => Some(AccountSortField::PlanType),
        "usage" => Some(AccountSortField::Usage),
        "groups" => Some(AccountSortField::Groups),
        "lastUsedAt" => Some(AccountSortField::LastUsedAt),
        "expiresAt" => Some(AccountSortField::ExpiresAt),
        _ => None,
    }
}

fn parse_sort_direction(value: &str) -> Option<SortDirection> {
    match value.trim().to_ascii_lowercase().as_str() {
        "asc" => Some(SortDirection::Asc),
        "desc" => Some(SortDirection::Desc),
        _ => None,
    }
}

/// 账号列表响应数据。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPageData {
    pub items: Vec<AccountView>,
    pub page: PageMeta,
    pub summary: AccountSummaryView,
}

/// 账号概览计数。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSummaryView {
    pub total: u64,
    pub normal: u64,
    pub quota_exhausted: u64,
    pub rate_limited: u64,
    pub disabled: u64,
    pub error: u64,
}

/// 一条安全账号视图。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountView {
    pub dispatch_hours: gateway_core::account::AccountDispatchHours,
    pub quota_usage_limits: gateway_core::account::AccountQuotaUsageLimits,
    pub auto_use_quota_credits: bool,
    pub outbound_proxy_id: Option<String>,
    pub outbound_proxy_endpoint: Option<String>,
    pub outbound_proxy_summary: Option<gateway_admin::model::proxies::AccountProxySummary>,
    pub id: String,
    pub name: String,
    pub provider: String,
    pub groups: Vec<AccountGroupRefView>,
    pub resource_ref: String,
    pub email: Option<String>,
    pub account_id: Option<String>,
    pub user_id: Option<String>,
    pub label: Option<String>,
    pub plan_type: Option<String>,
    /// 后端生成的套餐展示名称；缺失套餐时为“未知套餐”。
    pub plan_type_display: String,
    pub authentication_kind: String,
    pub has_refresh_token: bool,
    pub status: String,
    /// `status == "error"` 时的具体原因；其余状态为 `null`。
    pub error_reason: Option<String>,
    /// 最近一次失败的上游错误描述；仅错误状态存在。
    pub error_message: Option<String>,
    pub enabled: bool,
    pub concurrency_limit: Option<u32>,
    pub used_slots: Option<u64>,
    pub total_slots: u32,
    pub weight: u16,
    pub model_access: gateway_core::account::AccountModelAccess,
    pub access_token_expires_at: Option<String>,
    pub access_token_expires_at_display: Option<String>,
    pub refresh_token_expires_at: Option<String>,
    pub next_refresh_at: Option<String>,
    pub added_at: String,
    pub added_at_display: String,
    pub updated_at: String,
    pub updated_at_display: String,
    pub quota: AccountQuotaView,
    pub usage: AccountUsageView,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountGroupRefView {
    pub id: String,
    pub name: String,
    pub color: String,
    pub enabled: bool,
}

/// Provider quota 安全视图。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountQuotaView {
    pub model_rate_limits: Vec<AccountModelRateLimitView>,
    pub refreshed_at_display: String,
    pub limit_reached: bool,
    /// 429 临时限流（Redis 冷却）到期时间展示；非限流中为 `null`。
    pub rate_limited_until: Option<String>,
    pub windows: Vec<AccountQuotaWindowView>,
    pub credits: Option<AccountQuotaCreditsView>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountQuotaCreditsView {
    pub has_credits: bool,
    pub unlimited: bool,
    pub balance: Option<String>,
}

/// 一个 quota 时间窗口。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountQuotaWindowView {
    pub key: String,
    pub group: String,
    pub limit_id: Option<String>,
    pub limit_name: Option<String>,
    pub role: Option<String>,
    pub window_seconds: Option<u64>,
    pub label_display: String,
    pub window_label_display: String,
    pub used_percent: Option<f64>,
    pub used_percent_display: String,
    pub limit_reached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_usage: Option<serde_json::Value>,
    pub estimated_quota: Option<AccountQuotaEstimateView>,
    pub estimate_hint: Option<String>,
    pub reset_at: Option<String>,
    pub reset_at_display: String,
}

/// Informational extrapolation of local USD usage, never a billing limit.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountQuotaEstimateView {
    pub cycle_missing_cost_count: u64,
    pub cycle_missing_billed_count: u64,
    pub cost_incomplete: bool,
    pub billed_cost_incomplete: bool,
    pub sample_usd: Option<String>,
    pub sample_billed_usd: Option<String>,
    pub cycle_based: bool,
    pub missing_cost_count: u64,
    pub request_count: u64,
    pub billed_used_usd: Option<String>,
    pub billed_total_usd: Option<String>,
    pub used_usd: Option<String>,
    pub total_usd: Option<String>,
    pub estimated_tokens: Option<u64>,
    pub remaining_tokens: Option<u64>,
    pub remaining_usd: Option<String>,
    pub remaining_billed_usd: Option<String>,
    pub block_count: usize,
    pub low_sample: bool,
    pub incomplete_tokens: bool,
    pub percent_delta: f64,
    pub sample_start: String,
    pub sample_end: String,
}

/// 账号观测用量。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountUsageView {
    pub window_label_display: String,
    pub request_count: Option<u64>,
    pub request_count_display: String,
    pub input_tokens: Option<u64>,
    pub input_tokens_display: String,
    pub output_tokens: Option<u64>,
    pub output_tokens_display: String,
    pub cached_tokens: Option<u64>,
    pub cached_tokens_display: String,
    pub reasoning_tokens: Option<u64>,
    pub reasoning_tokens_display: String,
    pub image_input_tokens: Option<u64>,
    pub image_input_tokens_display: String,
    pub image_output_tokens: Option<u64>,
    pub image_output_tokens_display: String,
    pub image_request_count: Option<u64>,
    pub image_request_count_display: String,
    pub image_request_failed_count: Option<u64>,
    pub image_request_failed_count_display: String,
    pub total_tokens: Option<u64>,
    pub total_tokens_display: String,
    pub created_tokens: Option<u64>,
    pub created_tokens_display: String,
    pub read_tokens: Option<u64>,
    pub read_tokens_display: String,
    pub last_used_at: Option<String>,
    pub last_used_at_display: String,
    pub cost_estimate_status: String,
    pub known_cost_count: Option<u64>,
    pub partial_cost_count: Option<u64>,
    pub unknown_cost_count: Option<u64>,
    pub costs: Vec<CurrencyCostView>,
    pub models: Vec<ModelUsageView>,
}

/// 凭据在单个上游模型上的观测用量。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUsageView {
    pub model: String,
    pub request_count: u64,
    pub request_count_display: String,
    pub success_rate: Option<f64>,
    pub success_rate_display: String,
    pub input_tokens: Option<u64>,
    pub input_tokens_display: String,
    pub output_tokens: Option<u64>,
    pub output_tokens_display: String,
    pub cached_tokens: Option<u64>,
    pub cached_tokens_display: String,
    pub image_input_tokens: Option<u64>,
    pub image_input_tokens_display: String,
    pub image_output_tokens: Option<u64>,
    pub image_output_tokens_display: String,
    pub image_request_count: u64,
    pub image_request_count_display: String,
    pub image_request_failed_count: u64,
    pub image_request_failed_count_display: String,
    pub total_tokens: Option<u64>,
    pub total_tokens_display: String,
    pub billed_amount_usd: Option<String>,
    pub billed_amount_usd_display: String,
    pub billing_amount_usd: Option<String>,
    pub billing_amount_usd_display: String,
    pub cost_estimate_status: String,
    pub known_cost_count: u64,
    pub partial_cost_count: u64,
    pub unknown_cost_count: u64,
    pub costs: Vec<CurrencyCostView>,
    pub last_used_at: Option<String>,
    pub last_used_at_display: String,
}

/// 单一货币的可查询成本。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrencyCostView {
    pub billed_amount: Option<String>,
    pub billed_amount_display: String,
    pub currency: String,
    pub estimated_amount: String,
    pub estimated_amount_display: String,
}

/// 账号详情类 GET 的固定 ID query。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountIdQuery {
    pub account_id: String,
}

impl AccountIdQuery {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        require_account_id(&self.account_id, "accountId")
    }

    pub(super) fn into_id(self) -> Result<ProviderAccountId, WireValidationError> {
        self.validate()?;
        ProviderAccountId::new(self.account_id).map_err(|_| WireValidationError::new("accountId"))
    }
}

/// 头像 GET 的固定 query；`version` 只参与浏览器缓存键，不进入上游请求。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountProfileAvatarQuery {
    pub account_id: String,
    pub version: Option<String>,
}

impl AccountProfileAvatarQuery {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        require_account_id(&self.account_id, "accountId")?;
        if self.version.as_deref().is_some_and(|version| {
            version.is_empty()
                || version.len() > MAX_AVATAR_VERSION_BYTES
                || !version.bytes().all(|byte| byte.is_ascii_alphanumeric())
        }) {
            return Err(WireValidationError::new("version"));
        }
        Ok(())
    }

    pub(super) fn into_id(self) -> Result<ProviderAccountId, WireValidationError> {
        self.validate()?;
        ProviderAccountId::new(self.account_id).map_err(|_| WireValidationError::new("accountId"))
    }
}

/// 敏感导出的固定 query；IDs 使用逗号分隔，禁止隐式导出全部账号。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountExportQuery {
    pub account_ids: String,
    pub confirm: String,
}

impl AccountExportQuery {
    pub fn into_ids(self) -> Result<Vec<ProviderAccountId>, WireValidationError> {
        if self.confirm != "export_sensitive_accounts" {
            return Err(WireValidationError::new("confirm"));
        }
        let ids = self
            .account_ids
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        if ids.is_empty()
            || ids.len() > 200
            || ids
                .iter()
                .any(|id| require_account_id(id, "accountIds").is_err())
        {
            return Err(WireValidationError::new("accountIds"));
        }
        let unique = ids.iter().collect::<BTreeSet<_>>();
        if unique.len() != ids.len() {
            return Err(WireValidationError::new("accountIds"));
        }
        ids.into_iter()
            .map(|id| {
                ProviderAccountId::new(id).map_err(|_| WireValidationError::new("accountIds"))
            })
            .collect()
    }
}

/// 账号运行期动作。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountActionRequest {
    pub account_id: String,
}

impl AccountActionRequest {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        require_account_id(&self.account_id, "accountId")
    }

    pub(super) fn into_id(self) -> Result<ProviderAccountId, WireValidationError> {
        self.validate()?;
        ProviderAccountId::new(self.account_id).map_err(|_| WireValidationError::new("accountId"))
    }
}

/// 主动额度重置卡消费请求。幂等键由 UI 生成并在不确定重试时复用，与官方一致。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountResetCreditConsumeRequest {
    pub account_id: String,
    #[serde(default)]
    pub credit_id: Option<String>,
    pub redeem_request_id: String,
}

impl AccountResetCreditConsumeRequest {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        require_account_id(&self.account_id, "accountId")?;
        if self.credit_id.as_deref().is_some_and(|value| {
            let value = value.trim();
            value.is_empty() || value.len() > 512 || value.chars().any(char::is_control)
        }) {
            return Err(WireValidationError::new("creditId"));
        }
        let value = self.redeem_request_id.trim();
        let redeem_request_id =
            Uuid::parse_str(value).map_err(|_| WireValidationError::new("redeemRequestId"))?;
        if redeem_request_id.get_version() != Some(Version::Random)
            || redeem_request_id.hyphenated().to_string() != value
        {
            return Err(WireValidationError::new("redeemRequestId"));
        }
        Ok(())
    }

    pub(super) fn into_command(self) -> Result<ConsumeProviderResetCredit, WireValidationError> {
        self.validate()?;
        Ok(ConsumeProviderResetCredit {
            account_id: ProviderAccountId::new(self.account_id)
                .map_err(|_| WireValidationError::new("accountId"))?,
            credit_id: self.credit_id.map(|value| value.trim().to_owned()),
            redeem_request_id: Uuid::parse_str(&self.redeem_request_id)
                .map_err(|_| WireValidationError::new("redeemRequestId"))?,
        })
    }
}

/// 手工 OAuth 刷新会变更持久 credential。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountRefreshRequest {
    pub account_id: String,
}

impl AccountRefreshRequest {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        require_account_id(&self.account_id, "accountId")
    }

    pub(super) fn into_command(self) -> Result<ProviderAccountId, WireValidationError> {
        self.validate()?;
        ProviderAccountId::new(self.account_id).map_err(|_| WireValidationError::new("accountId"))
    }
}

/// 连接测试 query；测试仍经唯一 Core/Provider 模型请求路径执行。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountTestQuery {
    pub account_id: String,
    pub model_id: String,
}

impl AccountTestQuery {
    pub fn validate(&self) -> Result<(), WireValidationError> {
        require_account_id(&self.account_id, "accountId")?;
        if self.model_id.trim().is_empty() || self.model_id.chars().any(char::is_control) {
            return Err(WireValidationError::new("modelId"));
        }
        Ok(())
    }

    pub(super) fn into_command(
        self,
    ) -> Result<(ProviderAccountId, UpstreamModelId), WireValidationError> {
        self.validate()?;
        Ok((
            ProviderAccountId::new(self.account_id)
                .map_err(|_| WireValidationError::new("accountId"))?,
            UpstreamModelId::new(self.model_id).map_err(|_| WireValidationError::new("modelId"))?,
        ))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountModelView {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountModelsData {
    pub models: Vec<AccountModelView>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountRefreshData {
    pub account: AccountView,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountQuotaData {
    pub account: AccountView,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountDetailData {
    pub account: AccountView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential_configuration: Option<serde_json::Value>,
}

/// Provider 官方个人资料统计响应。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfileStatisticsData {
    pub display_name: Option<String>,
    pub username: Option<String>,
    pub image_url: Option<String>,
    pub has_stats_error: bool,
    pub summary: AccountProfileStatisticsSummaryView,
    pub daily_usage: Option<Vec<AccountProfileDailyUsageView>>,
    pub activity_insights: AccountProfileActivityInsightsView,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfileStatisticsSummaryView {
    pub total_text_tokens: Option<u64>,
    pub peak_tokens: Option<u64>,
    pub longest_task_duration_ms: Option<u64>,
    pub current_streak_days: Option<u64>,
    pub longest_streak_days: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfileDailyUsageView {
    pub date: String,
    pub tokens: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfileActivityInsightsView {
    pub fast_mode_percent: Option<f64>,
    pub reasoning_effort: Option<String>,
    pub reasoning_effort_percent: Option<f64>,
    pub skills_explored: Option<u64>,
    pub total_skills_used: Option<u64>,
    pub total_threads: Option<u64>,
    pub invocations: Option<Vec<AccountProfileInvocationView>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfileInvocationView {
    #[serde(rename = "type")]
    pub invocation_type: String,
    pub plugin_id: Option<String>,
    pub plugin_name: Option<String>,
    pub skill_id: Option<String>,
    pub skill_name: Option<String>,
    pub usage_count: Option<u64>,
}

impl From<ProviderProfileStatistics> for AccountProfileStatisticsData {
    fn from(statistics: ProviderProfileStatistics) -> Self {
        Self {
            display_name: statistics.display_name,
            username: statistics.username,
            image_url: statistics.image_url,
            has_stats_error: statistics.has_stats_error,
            summary: profile_statistics_summary_view(statistics.summary),
            daily_usage: statistics
                .daily_usage
                .map(|daily| daily.into_iter().map(profile_daily_usage_view).collect()),
            activity_insights: profile_activity_insights_view(statistics.activity_insights),
        }
    }
}

const fn profile_statistics_summary_view(
    summary: ProviderProfileStatisticsSummary,
) -> AccountProfileStatisticsSummaryView {
    AccountProfileStatisticsSummaryView {
        total_text_tokens: summary.total_text_tokens,
        peak_tokens: summary.peak_tokens,
        longest_task_duration_ms: summary.longest_task_duration_ms,
        current_streak_days: summary.current_streak_days,
        longest_streak_days: summary.longest_streak_days,
    }
}

fn profile_daily_usage_view(daily: ProviderProfileDailyUsage) -> AccountProfileDailyUsageView {
    AccountProfileDailyUsageView {
        date: daily.date.to_string(),
        tokens: daily.tokens,
    }
}

fn profile_activity_insights_view(
    insights: ProviderProfileActivityInsights,
) -> AccountProfileActivityInsightsView {
    AccountProfileActivityInsightsView {
        fast_mode_percent: insights.fast_mode_percent,
        reasoning_effort: insights.reasoning_effort,
        reasoning_effort_percent: insights.reasoning_effort_percent,
        skills_explored: insights.skills_explored,
        total_skills_used: insights.total_skills_used,
        total_threads: insights.total_threads,
        invocations: insights.invocations.map(|invocations| {
            invocations
                .into_iter()
                .map(profile_invocation_view)
                .collect()
        }),
    }
}

fn profile_invocation_view(invocation: ProviderProfileInvocation) -> AccountProfileInvocationView {
    AccountProfileInvocationView {
        invocation_type: invocation.invocation_type,
        plugin_id: invocation.plugin_id,
        plugin_name: invocation.plugin_name,
        skill_id: invocation.skill_id,
        skill_name: invocation.skill_name,
        usage_count: invocation.usage_count,
    }
}

/// 主动额度重置卡列表响应。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountResetCreditsData {
    pub available_count: u64,
    pub credits: Vec<AccountResetCreditView>,
}

/// 一张安全主动额度重置卡视图。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountResetCreditView {
    pub id: String,
    pub status: Option<String>,
    pub title: Option<String>,
    pub expires_at: Option<String>,
    pub reset_type: Option<String>,
}

/// 主动额度重置卡消费响应。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountResetCreditResultData {
    pub code: String,
    pub credit: Option<AccountResetCreditView>,
}

impl From<ProviderResetCredit> for AccountResetCreditView {
    fn from(credit: ProviderResetCredit) -> Self {
        Self {
            id: credit.id,
            status: credit.status,
            title: credit.title,
            expires_at: credit.expires_at.map(|value| value.to_rfc3339()),
            reset_type: credit.reset_type,
        }
    }
}

impl From<ProviderResetCredits> for AccountResetCreditsData {
    fn from(credits: ProviderResetCredits) -> Self {
        Self {
            available_count: credits.available_count,
            credits: credits
                .credits
                .into_iter()
                .map(AccountResetCreditView::from)
                .collect(),
        }
    }
}

impl From<ProviderResetCreditResult> for AccountResetCreditResultData {
    fn from(result: ProviderResetCreditResult) -> Self {
        Self {
            code: result.code,
            credit: result.credit.map(AccountResetCreditView::from),
        }
    }
}

/// Provider-owned 明文导出文档；Debug 永远不输出内部 JSON。
#[derive(Serialize)]
#[serde(transparent)]
pub struct AccountExportData(Value);

impl AccountExportData {
    #[must_use]
    pub const fn new(value: Value) -> Self {
        Self(value)
    }

    pub(super) fn from_result(bundle: AccountExportBundle) -> Self {
        let documents = bundle
            .documents
            .into_iter()
            .map(|document| {
                serde_json::json!({
                    "provider": document.provider_kind.to_string(),
                    "document": provider_document_value(document.document),
                })
            })
            .collect::<Vec<_>>();
        Self::new(serde_json::json!({
            "exportedAt": bundle.exported_at.to_rfc3339(),
            "documents": documents,
        }))
    }
}

impl fmt::Debug for AccountExportData {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AccountExportData(<redacted>)")
    }
}

pub struct AccountConnectionTestEvent {
    pub data: Value,
}

impl From<DomainConnectionTestEvent> for AccountConnectionTestEvent {
    fn from(event: DomainConnectionTestEvent) -> Self {
        let data = match event {
            DomainConnectionTestEvent::Started { model } => serde_json::json!({
                "type": "test_start",
                "model": model,
                "text": "正在连接上游 Responses"
            }),
            DomainConnectionTestEvent::Request {
                model,
                input_text,
                stream,
                store,
            } => serde_json::json!({
                "type": "request",
                "payload": {
                    "model": model,
                    "input": [{
                        "role": "user",
                        "content": [{ "type": "input_text", "text": input_text }]
                    }],
                    "stream": stream,
                    "store": store
                }
            }),
            DomainConnectionTestEvent::Content { text } => {
                serde_json::json!({ "type": "content", "text": text })
            }
            DomainConnectionTestEvent::Completed => serde_json::json!({
                "type": "test_complete",
                "success": true
            }),
            DomainConnectionTestEvent::Failed {
                source,
                gateway_error_code,
                send_state,
                message,
                provider_error_code,
                provider_error_type,
                upstream_status,
                upstream_content_type,
                upstream_body,
            } => serde_json::json!({
                "type": "error",
                "source": source.as_str(),
                "gatewayErrorCode": gateway_error_code.as_str(),
                "sendState": send_state.map(gateway_core::upstream::UpstreamSendState::as_str),
                "error": message,
                "providerErrorCode": provider_error_code,
                "providerErrorType": provider_error_type,
                "upstreamStatus": upstream_status,
                "upstreamContentType": upstream_content_type,
                "upstreamBody": upstream_body
            }),
        };
        Self { data }
    }
}

/// 账号自动使用临期重置卡开关
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountResetCreditAutomationRequest {
    pub account_id: String,
    pub enabled: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountResetCreditAutomationData {
    pub enabled: bool,
    pub lead_minutes: u32,
    pub next_discovery_at_display: Option<String>,
    pub next_consume_at_display: Option<String>,
    pub last_result: Option<String>,
}

impl From<gateway_admin::model::reset_credit_automation::ResetCreditAutomationStatus>
    for AccountResetCreditAutomationData
{
    fn from(
        status: gateway_admin::model::reset_credit_automation::ResetCreditAutomationStatus,
    ) -> Self {
        Self {
            enabled: status.enabled,
            lead_minutes: status.lead_minutes,
            next_discovery_at_display: status.next_discovery_at.map(|v| v.to_rfc3339()),
            next_consume_at_display: status.next_consume_at.map(|v| v.to_rfc3339()),
            last_result: status.last_result,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountModelRateLimitView {
    pub model: String,
    pub until: String,
    pub until_display: String,
}
