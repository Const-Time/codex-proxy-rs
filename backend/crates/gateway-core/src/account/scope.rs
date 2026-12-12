//! 请求认证时冻结的账号范围与目录，不依赖路由选择器。

use super::{AccountModelAccess, AccountModelAccessMode, FastMode, ProviderAccountId};
use crate::identity::ProviderKind;
use crate::validation::{IdentifierError, RoutingError};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
    time::SystemTime,
};

/// `account_groups.id` 的核心值对象。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AccountGroupId(String);

impl AccountGroupId {
    /// 校验并创建账号分组 ID。
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let value = value.into();
        let Some(suffix) = value.strip_prefix("grp_") else {
            return Err(IdentifierError::MissingPrefix { expected: "grp_" });
        };
        if suffix.len() != 32
            || !suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(IdentifierError::InvalidFormat);
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AccountGroupId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// 快照中一个账号的 Provider 与分组归属。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeAccount {
    provider_kind: ProviderKind,
    group_ids: Arc<BTreeSet<AccountGroupId>>,
    model_access: super::AccountModelAccess,
}

impl RuntimeAccount {
    #[must_use]
    pub fn new(provider_kind: ProviderKind, group_ids: BTreeSet<AccountGroupId>) -> Self {
        Self {
            provider_kind,
            group_ids: Arc::new(group_ids),
            model_access: super::AccountModelAccess::all(),
        }
    }

    #[must_use]
    pub fn with_model_access(mut self, model_access: super::AccountModelAccess) -> Self {
        self.model_access = model_access;
        self
    }

    #[must_use]
    pub const fn model_access(&self) -> &super::AccountModelAccess {
        &self.model_access
    }

    #[must_use]
    pub const fn provider_kind(&self) -> &ProviderKind {
        &self.provider_kind
    }

    #[must_use]
    pub fn group_ids(&self) -> &BTreeSet<AccountGroupId> {
        &self.group_ids
    }
}

/// 全快照共享的账号、Provider 与分组反向索引。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeAccountDirectory {
    accounts: BTreeMap<ProviderAccountId, RuntimeAccount>,
    providers_with_accounts: BTreeSet<ProviderKind>,
    providers_by_group: BTreeMap<AccountGroupId, BTreeSet<ProviderKind>>,
    group_model_access: Arc<BTreeMap<AccountGroupId, AccountModelAccess>>,
    group_fast_modes: Arc<BTreeMap<AccountGroupId, FastMode>>,
    group_dispatch_hours: Arc<BTreeMap<AccountGroupId, super::AccountDispatchHours>>,
}

/// Account grants affected by one directory publication. Group membership alone
/// does not affect keys that can use all accounts.
#[derive(Default)]
pub(crate) struct AccountGrantChanges {
    all_accounts: bool,
    groups: BTreeSet<AccountGroupId>,
}

impl RuntimeAccountDirectory {
    #[must_use]
    pub fn new(accounts: BTreeMap<ProviderAccountId, RuntimeAccount>) -> Self {
        let mut providers_with_accounts = BTreeSet::new();
        let mut providers_by_group = BTreeMap::<AccountGroupId, BTreeSet<ProviderKind>>::new();
        for account in accounts.values() {
            providers_with_accounts.insert(account.provider_kind.clone());
            for group_id in account.group_ids.iter() {
                providers_by_group
                    .entry(group_id.clone())
                    .or_default()
                    .insert(account.provider_kind.clone());
            }
        }
        Self {
            accounts,
            providers_with_accounts,
            providers_by_group,
            group_model_access: Arc::default(),
            group_fast_modes: Arc::default(),
            group_dispatch_hours: Arc::default(),
        }
    }

    #[must_use]
    pub(crate) fn with_group_model_access(
        mut self,
        policies: BTreeMap<AccountGroupId, AccountModelAccess>,
    ) -> Self {
        self.group_model_access = Arc::new(policies);
        self
    }

    #[must_use]
    pub fn with_group_fast_modes(mut self, policies: BTreeMap<AccountGroupId, FastMode>) -> Self {
        self.group_fast_modes = Arc::new(policies);
        self
    }

    #[must_use]
    pub fn with_group_dispatch_hours(
        mut self,
        hours: BTreeMap<AccountGroupId, super::AccountDispatchHours>,
    ) -> Self {
        self.group_dispatch_hours = Arc::new(hours);
        self
    }

    fn group_open_at(&self, id: &AccountGroupId, now: SystemTime) -> bool {
        self.group_dispatch_hours
            .get(id)
            .is_none_or(|hours| hours.allows_at(now))
    }

    #[must_use]
    pub fn group_fast_mode(&self, group_id: &AccountGroupId) -> Option<FastMode> {
        self.group_fast_modes.get(group_id).copied()
    }

    #[must_use]
    pub fn group_model_access(&self, group_id: &AccountGroupId) -> Option<&AccountModelAccess> {
        self.group_model_access.get(group_id)
    }

    #[must_use]
    pub fn account(&self, account_id: &ProviderAccountId) -> Option<&RuntimeAccount> {
        self.accounts.get(account_id)
    }

    #[must_use]
    pub fn providers_with_accounts(&self) -> &BTreeSet<ProviderKind> {
        &self.providers_with_accounts
    }

    #[must_use]
    pub fn providers_for_groups<'a>(
        &self,
        group_ids: impl IntoIterator<Item = &'a AccountGroupId>,
    ) -> BTreeSet<ProviderKind> {
        group_ids
            .into_iter()
            .filter_map(|group_id| self.providers_by_group.get(group_id))
            .flatten()
            .cloned()
            .collect()
    }

    pub(crate) fn grant_changes(&self, previous: &Self) -> AccountGrantChanges {
        let mut changes = AccountGrantChanges::default();
        if std::ptr::eq(self, previous) {
            return changes;
        }
        for (id, account) in &self.accounts {
            let Some(old) = previous.accounts.get(id) else {
                changes.all_accounts = true;
                changes.groups.extend(account.group_ids().iter().cloned());
                continue;
            };
            if old.provider_kind() != account.provider_kind()
                || old.model_access() != account.model_access()
            {
                changes.all_accounts = true;
                changes
                    .groups
                    .extend(old.group_ids().union(account.group_ids()).cloned());
            } else if old.group_ids() != account.group_ids() {
                changes.groups.extend(
                    old.group_ids()
                        .symmetric_difference(account.group_ids())
                        .cloned(),
                );
            }
        }
        for (id, removed) in &previous.accounts {
            if !self.accounts.contains_key(id) {
                changes.all_accounts = true;
                changes.groups.extend(removed.group_ids().iter().cloned());
            }
        }
        changes
    }
}

/// 历史请求保存的账号范围种类。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountRoutingScopeKind {
    All,
    Groups,
}

impl AccountRoutingScopeKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Groups => "groups",
        }
    }
}

/// 请求开始时冻结的分组 ID 与名称。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingGroupSnapshot {
    id: AccountGroupId,
    name: String,
}

impl RoutingGroupSnapshot {
    #[must_use]
    pub fn new(id: AccountGroupId, name: String) -> Self {
        Self { id, name }
    }

    #[must_use]
    pub const fn id(&self) -> &AccountGroupId {
        &self.id
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// 请求历史所需的完整、稳定账号范围快照。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRoutingSnapshot {
    kind: AccountRoutingScopeKind,
    groups: Arc<[RoutingGroupSnapshot]>,
}

impl AccountRoutingSnapshot {
    #[must_use]
    pub fn all() -> Self {
        Self {
            kind: AccountRoutingScopeKind::All,
            groups: Arc::from([]),
        }
    }

    #[must_use]
    pub fn groups(groups: Vec<RoutingGroupSnapshot>) -> Self {
        Self {
            kind: AccountRoutingScopeKind::Groups,
            groups: Arc::from(groups),
        }
    }

    #[must_use]
    pub const fn kind(&self) -> AccountRoutingScopeKind {
        self.kind
    }

    #[must_use]
    pub fn groups_snapshot(&self) -> &[RoutingGroupSnapshot] {
        &self.groups
    }
}

/// Key 持久 binding 编译出的账号权限。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientRoutingScope {
    AllAccounts,
    Restricted {
        bound_groups: Arc<[RoutingGroupSnapshot]>,
        enabled_group_ids: Arc<BTreeSet<AccountGroupId>>,
        provider_kinds: Arc<BTreeSet<ProviderKind>>,
    },
}

impl ClientRoutingScope {
    #[must_use]
    pub fn all_accounts() -> Self {
        Self::AllAccounts
    }

    pub fn restricted(
        bound_groups: Vec<RoutingGroupSnapshot>,
        enabled_group_ids: BTreeSet<AccountGroupId>,
        provider_kinds: BTreeSet<ProviderKind>,
    ) -> Result<Self, RoutingError> {
        if bound_groups.is_empty() {
            return Err(RoutingError::InvalidAccountScope);
        }
        Ok(Self::Restricted {
            bound_groups: Arc::from(bound_groups),
            enabled_group_ids: Arc::new(enabled_group_ids),
            provider_kinds: Arc::new(provider_kinds),
        })
    }
}

/// 一次认证随 RuntimeSnapshot 冻结的账号目录与 Key 权限。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenAccountScope {
    directory: Arc<RuntimeAccountDirectory>,
    client_scope: ClientRoutingScope,
    fast_mode: FastMode,
    fast_mode_override: Option<FastMode>,
    allow_image_generation: bool,
    allow_subagents: bool,
}

impl FrozenAccountScope {
    /// The directory is shared by every key. Only the grants used by this key
    /// determine whether an existing authorization can survive a publication.
    pub(crate) fn same_access(&self, other: &Self, changes: &AccountGrantChanges) -> bool {
        if self.client_scope != other.client_scope
            || self.fast_mode != other.fast_mode
            || self.fast_mode_override != other.fast_mode_override
            || self.allow_image_generation != other.allow_image_generation
            || self.allow_subagents != other.allow_subagents
        {
            return false;
        }
        let (left, right) = (&self.directory, &other.directory);
        if Arc::ptr_eq(left, right) {
            return true;
        }
        match &self.client_scope {
            ClientRoutingScope::AllAccounts => !changes.all_accounts,
            ClientRoutingScope::Restricted {
                enabled_group_ids, ..
            } => {
                // Compare configured policies even for groups outside their dispatch hours.
                changes.groups.is_disjoint(enabled_group_ids)
                    && enabled_group_ids.iter().all(|id| {
                        left.group_model_access(id) == right.group_model_access(id)
                            && left.group_fast_mode(id) == right.group_fast_mode(id)
                            && left.group_dispatch_hours.get(id)
                                == right.group_dispatch_hours.get(id)
                    })
            }
        }
    }

    #[must_use]
    pub const fn new(
        directory: Arc<RuntimeAccountDirectory>,
        client_scope: ClientRoutingScope,
    ) -> Self {
        Self {
            directory,
            client_scope,
            fast_mode: FastMode::Default,
            fast_mode_override: None,
            allow_image_generation: true,
            allow_subagents: true,
        }
    }

    #[must_use]
    pub(crate) const fn with_group_features(
        mut self,
        fast_mode: FastMode,
        allow_image_generation: bool,
        allow_subagents: bool,
    ) -> Self {
        self.fast_mode = fast_mode;
        self.allow_image_generation = allow_image_generation;
        self.allow_subagents = allow_subagents;
        self
    }

    #[must_use]
    pub fn fast_mode(&self) -> FastMode {
        if !self.directory.group_dispatch_hours.is_empty()
            && let ClientRoutingScope::Restricted {
                enabled_group_ids, ..
            } = &self.client_scope
        {
            let now = SystemTime::now();
            return enabled_group_ids
                .iter()
                .filter(|id| self.directory.group_open_at(id, now))
                .filter_map(|id| self.directory.group_fast_mode(id))
                .fold(FastMode::Default, FastMode::merge);
        }
        self.fast_mode
    }

    /// 显式请求覆盖独立于分组策略；None 表示按选中账号的有效分组计算
    #[must_use]
    pub const fn with_fast_mode_override(mut self, fast_mode: Option<FastMode>) -> Self {
        self.fast_mode_override = fast_mode;
        self
    }

    #[must_use]
    pub const fn fast_mode_override(&self) -> Option<FastMode> {
        self.fast_mode_override
    }

    /// 只合并当前 Key 授权的启用分组中允许该模型的 Fast 策略。
    ///
    /// 返回 `None` 表示账号没有命中任何启用分组，调用方回退到 Key 级值；
    /// `Some(Default)` 表示命中了显式跟随客户端的分组策略，不能再用 Key 级值覆盖。
    #[must_use]
    pub fn fast_mode_for_account(
        &self,
        account_id: &ProviderAccountId,
        upstream_model: &str,
    ) -> Option<FastMode> {
        if let Some(mode) = self.fast_mode_override {
            return Some(mode);
        }
        let account = self.directory.account(account_id)?;
        let enabled = match &self.client_scope {
            ClientRoutingScope::AllAccounts => return None,
            ClientRoutingScope::Restricted {
                enabled_group_ids, ..
            } => enabled_group_ids,
        };
        let now = SystemTime::now();
        let mut matched = false;
        let mut mode = FastMode::Default;
        for group_id in account.group_ids() {
            if !enabled.contains(group_id) || !self.directory.group_open_at(group_id, now) {
                continue;
            }
            if self
                .directory
                .group_model_access(group_id)
                .is_some_and(|access| !access.allows(upstream_model))
            {
                continue;
            }
            if let Some(policy) = self.directory.group_fast_mode(group_id) {
                matched = true;
                mode = mode.merge(policy);
            }
        }
        matched.then_some(mode)
    }

    #[must_use]
    pub const fn allows_image_generation(&self) -> bool {
        self.allow_image_generation
    }

    #[must_use]
    pub const fn allows_subagents(&self) -> bool {
        self.allow_subagents
    }

    #[must_use]
    pub fn allows(&self, account_id: &ProviderAccountId) -> bool {
        self.allows_at(account_id, SystemTime::now())
    }

    #[must_use]
    pub fn allows_at(&self, account_id: &ProviderAccountId, now: SystemTime) -> bool {
        self.allows_with_model_access(account_id, now, |_| true, None)
    }

    fn allows_with_model_access(
        &self,
        account_id: &ProviderAccountId,
        now: SystemTime,
        permits: impl Fn(&AccountModelAccess) -> bool,
        mut eligible: Option<&mut BTreeSet<AccountGroupId>>,
    ) -> bool {
        let Some(account) = self.directory.account(account_id) else {
            return false;
        };
        if !permits(account.model_access()) {
            return false;
        }
        match &self.client_scope {
            ClientRoutingScope::AllAccounts => true,
            ClientRoutingScope::Restricted {
                enabled_group_ids, ..
            } => {
                let mut matched = false;
                for id in account.group_ids().intersection(enabled_group_ids) {
                    if self.directory.group_open_at(id, now)
                        && self.directory.group_model_access(id).is_none_or(&permits)
                    {
                        let Some(groups) = eligible.as_deref_mut() else {
                            return true;
                        };
                        groups.insert(id.clone());
                        matched = true;
                    }
                }
                matched
            }
        }
    }

    #[must_use]
    pub fn allows_model(&self, account_id: &ProviderAccountId, upstream_model: &str) -> bool {
        self.allows_models(account_id, &[upstream_model])
    }

    /// Every model in a single route must be permitted by the same eligible group.
    #[must_use]
    pub fn allows_models(&self, account_id: &ProviderAccountId, models: &[&str]) -> bool {
        self.allows_models_at(account_id, models, SystemTime::now())
    }

    #[must_use]
    pub fn allows_models_at(
        &self,
        account_id: &ProviderAccountId,
        models: &[&str],
        now: SystemTime,
    ) -> bool {
        self.allows_with_model_access(
            account_id,
            now,
            |access| models.iter().all(|model| access.allows(model)),
            None,
        )
    }

    /// Keep only groups which can authorize the entire route. An unrelated group
    /// must not take over when the original group's shift ends before leasing.
    pub(crate) fn authorize_route(
        &self,
        account_id: &ProviderAccountId,
        models: &[&str],
        groups: &mut BTreeSet<AccountGroupId>,
    ) -> bool {
        self.allows_with_model_access(
            account_id,
            SystemTime::now(),
            |access| models.iter().all(|model| access.allows(model)),
            Some(groups),
        )
    }

    /// Model-less upstream requests require an unrestricted account and group.
    #[must_use]
    pub fn allows_unidentified_model(&self, account_id: &ProviderAccountId) -> bool {
        self.allows_with_model_access(
            account_id,
            SystemTime::now(),
            |access| access.mode() == AccountModelAccessMode::All,
            None,
        )
    }

    pub(crate) fn is_group_bound(&self) -> bool {
        matches!(&self.client_scope, ClientRoutingScope::Restricted { .. })
    }

    pub(crate) fn groups_deny_models(&self, models: &[&str]) -> bool {
        let ClientRoutingScope::Restricted {
            enabled_group_ids, ..
        } = &self.client_scope
        else {
            return false;
        };
        !enabled_group_ids.is_empty()
            && enabled_group_ids.iter().all(|id| {
                self.directory
                    .group_model_access
                    .get(id)
                    .is_some_and(|access| models.iter().any(|model| !access.allows(model)))
            })
    }

    #[must_use]
    pub fn account_ids(&self, provider: &ProviderKind) -> Vec<ProviderAccountId> {
        self.directory
            .accounts
            .iter()
            .filter(|(id, account)| account.provider_kind() == provider && self.allows(id))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// 目录按整个授权账号池过滤，不能只看用于获取元数据的账号政策。
    #[must_use]
    pub fn allows_provider_model(&self, provider: &ProviderKind, upstream_model: &str) -> bool {
        self.directory.accounts.iter().any(|(id, account)| {
            account.provider_kind() == provider && self.allows_model(id, upstream_model)
        })
    }

    #[must_use]
    pub fn provider_kinds(&self) -> &BTreeSet<ProviderKind> {
        match &self.client_scope {
            ClientRoutingScope::AllAccounts => self.directory.providers_with_accounts(),
            ClientRoutingScope::Restricted { provider_kinds, .. } => provider_kinds,
        }
    }

    #[must_use]
    pub fn routing_snapshot(&self) -> AccountRoutingSnapshot {
        match &self.client_scope {
            ClientRoutingScope::AllAccounts => AccountRoutingSnapshot::all(),
            ClientRoutingScope::Restricted { bound_groups, .. } => {
                AccountRoutingSnapshot::groups(bound_groups.to_vec())
            }
        }
    }

    #[must_use]
    pub const fn directory(&self) -> &Arc<RuntimeAccountDirectory> {
        &self.directory
    }

    /// Retain only authorized target accounts, preserving group and model policies.
    #[must_use]
    pub fn execution_target(
        &self,
        provider: Option<&ProviderKind>,
        account: Option<&ProviderAccountId>,
        excluded: &BTreeSet<ProviderAccountId>,
    ) -> Self {
        self.execution_target_with_groups(provider, account, excluded, None)
    }

    pub(crate) fn execution_target_with_groups(
        &self,
        provider: Option<&ProviderKind>,
        account: Option<&ProviderAccountId>,
        excluded: &BTreeSet<ProviderAccountId>,
        groups: Option<&BTreeMap<ProviderAccountId, BTreeSet<AccountGroupId>>>,
    ) -> Self {
        let selected = self
            .directory
            .accounts
            .iter()
            .filter(|(id, facts)| {
                self.allows(id)
                    && account.is_none_or(|required| required == *id)
                    && provider.is_none_or(|required| facts.provider_kind() == required)
                    && !excluded.contains(*id)
            })
            .filter_map(|(id, facts)| {
                let mut facts = facts.clone();
                if self.is_group_bound()
                    && let Some(groups) = groups
                {
                    let allowed = groups.get(id)?;
                    if allowed.is_empty() {
                        return None;
                    }
                    // The intersection keeps this operation monotone even for an
                    // already narrowed scope.
                    Arc::make_mut(&mut facts.group_ids).retain(|id| allowed.contains(id));
                }
                Some((id.clone(), facts))
            })
            .collect();
        let mut directory = RuntimeAccountDirectory::new(selected);
        directory.group_model_access = Arc::clone(&self.directory.group_model_access);
        directory.group_fast_modes = Arc::clone(&self.directory.group_fast_modes);
        directory.group_dispatch_hours = Arc::clone(&self.directory.group_dispatch_hours);
        Self {
            directory: Arc::new(directory),
            ..self.clone()
        }
    }
}
