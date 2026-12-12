//! 下游 Client API Key 的准入策略。
//!
//! Client API Key 冻结账号分组权限；模型名称不参与权限判断。

mod client_version;

pub use client_version::{
    ClientVersionRejection, CodexClientKind, CodexClientMinVersions, CodexClientVersion,
};

use std::fmt;
use std::sync::Arc;

use crate::account::scope::{AccountGrantChanges, FrozenAccountScope};
use crate::validation::{IdentifierError, PolicyError, validate_text};

/// `client_api_keys.id` 的核心值对象。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientApiKeyId(String);

impl ClientApiKeyId {
    /// Internal admission bucket shared by all of a user's keys. Never used for authentication.
    #[must_use]
    pub fn user_admission(user_id: &str) -> Self {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        use sha2::{Digest as _, Sha256};
        Self(format!(
            "user-admission:{}",
            URL_SAFE_NO_PAD.encode(Sha256::digest(user_id.as_bytes()))
        ))
    }
    /// 校验并创建 Key ID。
    ///
    /// # Errors
    ///
    /// ID 为空、过长或包含控制字符时返回错误。
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let value = value.into();
        validate_text(&value, 128, false, None)?;
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ClientApiKeyId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// RuntimeSnapshot 中用于同步认证的明文 Client API Key。
///
/// 数据库按产品约束明文保存；该值对象只负责阻止 `Debug`/日志意外输出。
#[derive(Clone, PartialEq, Eq)]
pub struct PlaintextClientApiKey(String);

impl PlaintextClientApiKey {
    /// 校验并创建明文 Key。
    ///
    /// # Errors
    ///
    /// Key 为空、过长或包含控制字符时返回错误。
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let value = value.into();
        validate_text(&value, 512, false, None)?;
        Ok(Self(value))
    }

    /// 仅借给同步认证器做常量时间比较。
    #[must_use]
    pub fn expose_for_auth(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for PlaintextClientApiKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PlaintextClientApiKey(<redacted>)")
    }
}

/// 零表示对应维度不额外限制。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimits {
    pub max_concurrency: u64,
    pub requests_per_minute: u64,
}

impl RateLimits {
    #[must_use]
    pub const fn unlimited() -> Self {
        Self {
            max_concurrency: 0,
            requests_per_minute: 0,
        }
    }
}

/// 从 `client_api_keys` 冻结的公开准入事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientPolicy {
    user_admission: Option<(ClientApiKeyId, RateLimits)>,
    key_id: ClientApiKeyId,
    plaintext_key: PlaintextClientApiKey,
    account_scope: Arc<FrozenAccountScope>,
    enabled: bool,
    limits: RateLimits,
}

impl ClientPolicy {
    pub(crate) fn same_access(&self, other: &Self, changes: &AccountGrantChanges) -> bool {
        self.key_id == other.key_id
            && self.enabled == other.enabled
            && self.plaintext_key == other.plaintext_key
            && self.limits == other.limits
            && self.user_admission == other.user_admission
            && (Arc::ptr_eq(&self.account_scope, &other.account_scope)
                || self
                    .account_scope
                    .same_access(&other.account_scope, changes))
    }

    #[must_use]
    pub const fn new(
        key_id: ClientApiKeyId,
        plaintext_key: PlaintextClientApiKey,
        account_scope: Arc<FrozenAccountScope>,
        enabled: bool,
        limits: RateLimits,
    ) -> Self {
        Self {
            key_id,
            plaintext_key,
            account_scope,
            enabled,
            limits,
            user_admission: None,
        }
    }

    #[must_use]
    pub const fn key_id(&self) -> &ClientApiKeyId {
        &self.key_id
    }

    #[must_use]
    pub fn with_user_admission(mut self, scope: Option<(ClientApiKeyId, RateLimits)>) -> Self {
        self.user_admission = scope;
        self
    }

    #[must_use]
    pub const fn user_admission(&self) -> Option<&(ClientApiKeyId, RateLimits)> {
        self.user_admission.as_ref()
    }

    #[must_use]
    pub const fn plaintext_key(&self) -> &PlaintextClientApiKey {
        &self.plaintext_key
    }

    #[must_use]
    pub const fn account_scope(&self) -> &Arc<FrozenAccountScope> {
        &self.account_scope
    }

    #[must_use]
    pub const fn enabled(&self) -> bool {
        self.enabled
    }

    #[must_use]
    pub const fn limits(&self) -> RateLimits {
        self.limits
    }

    /// 禁用的 Key 不接受新请求。
    ///
    /// # Errors
    ///
    /// Key 已禁用时返回稳定拒绝原因。
    pub fn authorize(&self) -> Result<(), PolicyError> {
        if self.enabled {
            Ok(())
        } else {
            Err(PolicyError::Denied {
                reason: "client API key is disabled",
            })
        }
    }
}
