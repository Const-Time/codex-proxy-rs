//! Provider-neutral account group commands and projections.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use gateway_core::{
    account::{AccountModelAccess, AccountStatusFacts, FastMode},
    routing::AccountGroupId,
};

use super::{PageSize, Revision, observability::DecimalAmount};

/// Legacy scalar rules mean all fees. Scoped rules retain the same decimal rate.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum GroupModelMultiplier {
    All(String),
    Scoped {
        multiplier: String,
        scope: gateway_core::metering::MultiplierScope,
    },
}

impl GroupModelMultiplier {
    pub fn multiplier(&self) -> &str {
        match self {
            Self::All(value) => value,
            Self::Scoped { multiplier, .. } => multiplier,
        }
    }
    pub fn valid_scope(&self) -> bool {
        match self {
            Self::All(_) => true,
            Self::Scoped { scope, .. } => scope.validate().is_ok(),
        }
    }
}

/// Exact public model names mapped to nonnegative decimal billing rates.
pub fn valid_model_multipliers(rates: &BTreeMap<String, GroupModelMultiplier>) -> bool {
    rates.len() <= 200
        && rates.iter().all(|(model, value)| {
            !model.is_empty()
                && model.len() <= 256
                && model.trim() == model
                && !model.chars().any(char::is_control)
                && value.valid_scope()
                && value
                    .multiplier()
                    .parse::<gateway_core::metering::Decimal>()
                    .is_ok_and(|rate| rate.scaled() <= 10_000_000_000_000)
        })
}

/// Canonical `#RRGGBBAA` color persisted with an account group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupColor(String);

impl AccountGroupColor {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        (value.len() == 9
            && value.starts_with('#')
            && value[1..].bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| Self(value.to_ascii_uppercase()))
    }
}

/// Group member availability at the current observation time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountGroupAccountSummary {
    pub available: u64,
    pub limited: u64,
    pub total: u64,
}

/// Group scheduling slots derived from available accounts and runtime leases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountGroupCapacity {
    pub used_slots: Option<u64>,
    pub total_slots: u64,
}

/// Successful, downstream-committed USD request costs for group accounts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupUsage {
    pub today_usd: DecimalAmount,
    /// 当前 usage retention 窗口内、按请求发生时 routing group 快照归属的累计成本。
    pub retained_total_usd: DecimalAmount,
}

/// 当前页账号组 membership 对应的持久账号事实；运行态在 Admin query service 合并。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupMemberFact {
    pub group_id: AccountGroupId,
    pub account_id: String,
    pub status: AccountStatusFacts,
    pub total_slots: u64,
}

/// Lightweight group reference embedded in account and client-key views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupRef {
    pub id: AccountGroupId,
    pub name: String,
    pub color: AccountGroupColor,
    pub enabled: bool,
}

/// Account group list query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupListQuery {
    pub page: u32,
    pub page_size: PageSize,
    pub search: Option<String>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupPolicy {
    pub dispatch_hours: gateway_core::account::AccountDispatchHours,
    pub model_access: AccountModelAccess,
    pub fast_mode: FastMode,
    pub allow_image_generation: bool,
    pub allow_subagents: bool,
}

impl Default for AccountGroupPolicy {
    fn default() -> Self {
        Self {
            dispatch_hours: Default::default(),
            model_access: AccountModelAccess::default(),
            fast_mode: FastMode::Default,
            allow_image_generation: true,
            allow_subagents: true,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountGroupPolicyPatch {
    pub dispatch_hours: Option<gateway_core::account::AccountDispatchHours>,
    pub model_access: Option<AccountModelAccess>,
    pub fast_mode: Option<FastMode>,
    pub allow_image_generation: Option<bool>,
    pub allow_subagents: Option<bool>,
}

/// Complete account group summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupRecord {
    pub policy: AccountGroupPolicy,
    pub budget: gateway_core::engine::budget::ClientBudgetLimits,
    pub model_multipliers: BTreeMap<String, GroupModelMultiplier>,
    pub id: AccountGroupId,
    pub name: String,
    pub description: Option<String>,
    pub color: AccountGroupColor,
    pub enabled: bool,
    pub member_count: u64,
    pub user_count: u64,
    pub provider_counts: BTreeMap<String, u64>,
    pub client_key_count: u64,
    pub account_summary: AccountGroupAccountSummary,
    pub capacity: AccountGroupCapacity,
    pub usage: AccountGroupUsage,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Paginated account groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupPage {
    pub config_revision: Revision,
    pub items: Vec<AccountGroupRecord>,
    pub total: u64,
    pub page: u32,
    pub page_size: u16,
}

/// Create an account group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAccountGroup {
    pub policy: AccountGroupPolicy,
    pub budget: gateway_core::engine::budget::ClientBudgetLimits,
    pub model_multipliers: BTreeMap<String, GroupModelMultiplier>,
    pub name: String,
    pub description: Option<String>,
    pub color: AccountGroupColor,
}

/// Store-ready create command with a generated stable ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAccountGroup {
    pub policy: AccountGroupPolicy,
    pub budget: gateway_core::engine::budget::ClientBudgetLimits,
    pub model_multipliers: BTreeMap<String, GroupModelMultiplier>,
    pub id: AccountGroupId,
    pub name: String,
    pub description: Option<String>,
    pub color: AccountGroupColor,
}

/// Update an account group's descriptive fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateAccountGroup {
    pub policy: AccountGroupPolicyPatch,
    pub budget: gateway_core::engine::budget::ClientBudgetLimits,
    pub model_multipliers: BTreeMap<String, GroupModelMultiplier>,
    pub id: AccountGroupId,
    pub name: String,
    pub description: Option<String>,
    pub color: AccountGroupColor,
}

/// Enable or disable an account group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetAccountGroupEnabled {
    pub id: AccountGroupId,
    pub enabled: bool,
}

/// Delete an account group that is not referenced by a client key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteAccountGroup {
    pub id: AccountGroupId,
}

/// Result of any account-group mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountGroupMutation {
    pub config_revision: Revision,
    pub id: AccountGroupId,
    pub record: Option<AccountGroupRecord>,
}
