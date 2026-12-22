//! 请求调度用的可丢失 Provider 级 cooldown Redis 存储。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use gateway_admin::model::accounts::AccountRuntimeSnapshot;
use gateway_core::{
    account::{CredentialRevision, ProviderAccountId},
    provider_ports::{
        ProviderCooldown, ProviderCooldownPort, ProviderCooldownScope, ProviderScopedCooldown,
        ProviderStoreError, ProviderStoreErrorKind,
    },
};
use redis::{Script, aio::ConnectionManager};
use std::time::SystemTime;

use crate::{Revision, StoreError, StoreResult, redis_unavailable, require_nonempty};

use super::{namespace, resource_fingerprint};

const WRITE_SCOPED: &str = r#"
local current = tonumber(redis.call('HGET', KEYS[1], 'revision') or '0')
local incoming = tonumber(ARGV[1])
local until_ms = tonumber(ARGV[2])
local limited_ms = tonumber(ARGV[4])
local clock = redis.call('TIME')
local now_ms = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
if current > incoming or until_ms <= now_ms then return 0 end
-- Operation limits survive credential rotation. Advance the write fence without
-- shortening the active window. Model limits remain revision-specific.
if current == incoming or #KEYS == 1 then
  local previous = tonumber(redis.call('HGET', KEYS[1], 'until_ms') or '0')
  local limited = tonumber(redis.call('HGET', KEYS[1], 'rate_limited_until_ms') or '0')
  if current == incoming and previous >= until_ms and limited >= limited_ms then return 0 end
  until_ms = math.max(previous, until_ms)
  limited_ms = math.max(limited, limited_ms)
end
redis.call('HSET', KEYS[1], 'revision', ARGV[1], 'until_ms', until_ms, 'rate_limited_until_ms', limited_ms)
redis.call('PEXPIREAT', KEYS[1], until_ms + 60000)
if #KEYS == 1 then return 1 end
if limited_ms > now_ms then
  redis.call('ZADD', KEYS[2], limited_ms, ARGV[3])
  local latest = redis.call('ZRANGE', KEYS[2], -1, -1, 'WITHSCORES')
  redis.call('PEXPIREAT', KEYS[2], tonumber(latest[2]) + 60000)
  redis.call('ZADD', KEYS[3], 'GT', latest[2], ARGV[5])
else
  redis.call('ZREM', KEYS[2], ARGV[3])
end
return 1
"#;

const ACTIVE_SCOPES: &str = r#"
local clock = redis.call('TIME')
local now_ms = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now_ms)
return redis.call('ZRANGE', KEYS[1], 0, -1)
"#;

const READ_SCOPED: &str = r#"
local revision = redis.call('HGET', KEYS[1], 'revision')
local until_ms = redis.call('HGET', KEYS[1], 'until_ms')
local clock = redis.call('TIME')
local now_ms = (tonumber(clock[1]) * 1000) + math.floor(tonumber(clock[2]) / 1000)
if not revision or not until_ms or tonumber(until_ms) <= now_ms then
  redis.call('DEL', KEYS[1])
  return {0, '0', '0', '0'}
end
return {1, revision, until_ms, redis.call('HGET', KEYS[1], 'rate_limited_until_ms') or '0'}
"#;

const READ_SCOPED_BATCH: &str = r#"
local clock=redis.call('TIME')
local now_ms=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
local result={}
for i,key in ipairs(KEYS) do
  local value=redis.call('HMGET',key,'revision','until_ms','rate_limited_until_ms')
  if value[1] and value[2] and tonumber(value[2])>now_ms then
    result[i]={1,value[1],value[2],value[3] or '0'}
  else
    result[i]={0,'0','0','0'}
  end
end
return result
"#;

const WRITE_SCRIPT: &str = r#"
local current = tonumber(redis.call('HGET', KEYS[1], 'revision') or '0')
local incoming = tonumber(ARGV[1])
local incoming_until = tonumber(ARGV[2])
if current > incoming then return 0 end
local current_until = tonumber(redis.call('HGET', KEYS[1], 'until_ms') or '0')
if current == incoming and current_until >= incoming_until then return 0 end
local clock = redis.call('TIME')
local now_ms = (tonumber(clock[1]) * 1000) + math.floor(tonumber(clock[2]) / 1000)
if incoming_until <= now_ms then
  redis.call('DEL', KEYS[1])
  if #KEYS > 1 then redis.call('ZREM', KEYS[2], ARGV[3]) end
  return 0
end
redis.call('HSET', KEYS[1], 'revision', ARGV[1], 'until_ms', ARGV[2])
local ttl = incoming_until - now_ms + 60000
redis.call('PEXPIRE', KEYS[1], ttl)
if #KEYS > 1 then redis.call('ZADD', KEYS[2], incoming_until, ARGV[3]) end
return 1
"#;

const READ_SCRIPT: &str = r#"
local revision = redis.call('HGET', KEYS[1], 'revision')
local until_ms = redis.call('HGET', KEYS[1], 'until_ms')
if revision == false or until_ms == false then
  redis.call('DEL', KEYS[1])
  if #KEYS > 1 then redis.call('ZREM', KEYS[2], ARGV[1]) end
  return {0, '0', '0'}
end
local clock = redis.call('TIME')
local now_ms = (tonumber(clock[1]) * 1000) + math.floor(tonumber(clock[2]) / 1000)
if tonumber(until_ms) <= now_ms then
  redis.call('DEL', KEYS[1])
  if #KEYS > 1 then redis.call('ZREM', KEYS[2], ARGV[1]) end
  return {0, '0', '0'}
end
return {1, revision, until_ms}
"#;

const INVALIDATE_SCRIPT: &str = r#"
local current = tonumber(redis.call('HGET', KEYS[1], 'revision') or '0')
if current > tonumber(ARGV[1]) then return 0 end
redis.call('DEL', KEYS[1])
if #KEYS > 1 then redis.call('ZREM', KEYS[2], ARGV[2]) end
return 1
"#;

const ACTIVE_COOLDOWNS_SCRIPT: &str = r#"
local clock = redis.call('TIME')
local now_ms = (tonumber(clock[1]) * 1000) + math.floor(tonumber(clock[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now_ms)
return redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. now_ms, '+inf', 'WITHSCORES')
"#;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialCooldown {
    pub provider_account_id: String,
    pub credential_revision: Revision,
    pub cooldown_until: DateTime<Utc>,
}

#[async_trait]
pub trait CredentialCooldownRepository: Send + Sync {
    async fn cache_credential_cooldown(&self, cooldown: &CredentialCooldown) -> StoreResult<bool>;
    async fn read_credential_cooldown(
        &self,
        provider_account_id: &str,
    ) -> StoreResult<Option<CredentialCooldown>>;
    async fn invalidate_credential_cooldown(
        &self,
        provider_account_id: &str,
        through_revision: Revision,
    ) -> StoreResult<bool>;
    /// 删除账号时清除该账号全部 account/model scope cooldown key。
    async fn delete_account_cooldowns(&self, provider_account_id: &str) -> StoreResult<bool>;
}

#[derive(Clone)]
pub struct RedisCredentialCooldownRepository {
    connection: ConnectionManager,
    namespace: String,
}

impl RedisCredentialCooldownRepository {
    pub fn new(connection: ConnectionManager, key_namespace: &str) -> StoreResult<Self> {
        Ok(Self {
            connection,
            namespace: namespace(key_namespace)?,
        })
    }

    fn key(&self, provider_account_id: &str) -> StoreResult<String> {
        let fingerprint = resource_fingerprint("credential cooldown", provider_account_id)?;
        Ok(format!("{}:account:{fingerprint}:cooldown", self.namespace))
    }

    fn active_index_key(&self) -> String {
        format!("{}:account:active-cooldowns", self.namespace)
    }

    fn scoped_key(
        &self,
        provider_account_id: &str,
        scope: &ProviderCooldownScope,
    ) -> StoreResult<String> {
        let account_fingerprint = resource_fingerprint("credential cooldown", provider_account_id)?;
        let scope_fingerprint = resource_fingerprint("credential cooldown scope", scope.value())?;
        Ok(format!(
            "{}:account:{account_fingerprint}:cooldown:{}:{scope_fingerprint}",
            self.namespace,
            scope.kind(),
        ))
    }

    fn model_index_key(&self, account: &str) -> StoreResult<String> {
        Ok(format!("{}:models", self.key(account)?))
    }
    fn active_model_index_key(&self) -> String {
        format!("{}:account:active-model-cooldowns", self.namespace)
    }

    async fn read_scoped_batch(&self, keys: &[String]) -> StoreResult<Vec<ScopedCooldownReply>> {
        let script = Script::new(READ_SCOPED_BATCH);
        let mut cmd = script.prepare_invoke();
        for key in keys {
            cmd.key(key);
        }
        cmd.invoke_async(&mut self.connection.clone())
            .await
            .map_err(|_| redis_unavailable("read scoped cooldown batch"))
    }

    pub(super) async fn read_model_cooldowns(
        &self,
        id: &str,
    ) -> StoreResult<Vec<ProviderScopedCooldown>> {
        let models: Vec<String> = Script::new(ACTIVE_SCOPES)
            .key(self.model_index_key(id)?)
            .invoke_async(&mut self.connection.clone())
            .await
            .map_err(|_| redis_unavailable("list model cooldowns"))?;
        let account =
            ProviderAccountId::new(id).map_err(|_| invalid("invalid cooldown account"))?;
        let mut results = Vec::new();
        for chunk in models.chunks(128) {
            let scopes = chunk
                .iter()
                .map(|model| {
                    gateway_core::routing::UpstreamModelId::new(model.as_str())
                        .map(ProviderCooldownScope::upstream_model)
                        .map_err(|_| invalid("invalid cooldown model"))
                })
                .collect::<StoreResult<Vec<_>>>()?;
            let keys = scopes
                .iter()
                .map(|scope| self.scoped_key(id, scope))
                .collect::<StoreResult<Vec<_>>>()?;
            for (value, scope) in self.read_scoped_batch(&keys).await?.into_iter().zip(scopes) {
                if let Some(entry) = parse_scoped_cooldown(value, &account, &scope)?
                    && let Some(until) = entry
                        .rate_limited_until()
                        .filter(|until| *until > SystemTime::now())
                {
                    results.push(
                        ProviderScopedCooldown::new(
                            account.clone(),
                            entry.credential_revision(),
                            scope,
                            until,
                        )
                        .with_rate_limited_until(Some(until)),
                    );
                }
            }
        }
        Ok(results)
    }

    async fn cache_at_key(
        &self,
        key: String,
        credential_revision: Revision,
        cooldown_until: DateTime<Utc>,
        index_member: Option<&str>,
    ) -> StoreResult<bool> {
        let until_ms = cooldown_until.timestamp_millis();
        if until_ms <= 0 {
            return Err(invalid("cooldown expiry must be positive"));
        }
        let mut connection = self.connection.clone();
        let written = if let Some(index_member) = index_member {
            Script::new(WRITE_SCRIPT)
                .key(key)
                .key(self.active_index_key())
                .arg(credential_revision.get())
                .arg(until_ms)
                .arg(index_member)
                .invoke_async::<i64>(&mut connection)
                .await
        } else {
            Script::new(WRITE_SCRIPT)
                .key(key)
                .arg(credential_revision.get())
                .arg(until_ms)
                .arg("")
                .invoke_async::<i64>(&mut connection)
                .await
        }
        .map_err(|_| redis_unavailable("cache credential cooldown"))?;
        Ok(written == 1)
    }

    async fn read_at_key(
        &self,
        key: String,
        index_member: Option<&str>,
    ) -> StoreResult<Option<(Revision, DateTime<Utc>)>> {
        let mut connection = self.connection.clone();
        let result = if let Some(index_member) = index_member {
            Script::new(READ_SCRIPT)
                .key(key)
                .key(self.active_index_key())
                .arg(index_member)
                .invoke_async(&mut connection)
                .await
        } else {
            Script::new(READ_SCRIPT)
                .key(key)
                .arg("")
                .invoke_async(&mut connection)
                .await
        };
        let (present, revision, until_ms): (i64, String, String) =
            result.map_err(|_| redis_unavailable("read credential cooldown"))?;
        if present == 0 {
            return Ok(None);
        }
        let revision = revision
            .parse::<u64>()
            .map_err(|_| invalid("cached cooldown revision is invalid"))?;
        let until_ms = until_ms
            .parse::<i64>()
            .map_err(|_| invalid("cached cooldown expiry is invalid"))?;
        let cooldown_until = DateTime::from_timestamp_millis(until_ms)
            .ok_or_else(|| invalid("cached cooldown expiry is invalid"))?;
        Ok(Some((Revision::new(revision)?, cooldown_until)))
    }

    async fn invalidate_at_key(
        &self,
        key: String,
        through_revision: Revision,
        index_member: Option<&str>,
    ) -> StoreResult<bool> {
        let mut connection = self.connection.clone();
        let removed = if let Some(index_member) = index_member {
            Script::new(INVALIDATE_SCRIPT)
                .key(key)
                .key(self.active_index_key())
                .arg(through_revision.get())
                .arg(index_member)
                .invoke_async::<i64>(&mut connection)
                .await
        } else {
            Script::new(INVALIDATE_SCRIPT)
                .key(key)
                .arg(through_revision.get())
                .arg("")
                .invoke_async::<i64>(&mut connection)
                .await
        }
        .map_err(|_| redis_unavailable("invalidate credential cooldown"))?;
        Ok(removed == 1)
    }

    pub(crate) async fn active_cooldowns(&self) -> StoreResult<AccountRuntimeSnapshot> {
        let mut connection = self.connection.clone();
        let values = Script::new(ACTIVE_COOLDOWNS_SCRIPT)
            .key(self.active_index_key())
            .invoke_async::<Vec<String>>(&mut connection)
            .await
            .map_err(|_| redis_unavailable("list active credential cooldowns"))?;
        if values.len() % 2 != 0 {
            return Err(invalid("active cooldown index is invalid"));
        }
        let mut rate_limited_until = std::collections::BTreeMap::new();
        for pair in values.chunks_exact(2) {
            let until_ms = pair[1]
                .parse::<i64>()
                .map_err(|_| invalid("active cooldown expiry is invalid"))?;
            let until = DateTime::from_timestamp_millis(until_ms)
                .ok_or_else(|| invalid("active cooldown expiry is invalid"))?;
            rate_limited_until.insert(pair[0].clone(), until);
        }
        let accounts: Vec<String> = Script::new(ACTIVE_SCOPES)
            .key(self.active_model_index_key())
            .invoke_async(&mut connection)
            .await
            .map_err(|_| redis_unavailable("list active model cooldowns"))?;
        let mut model_cooldowns = std::collections::BTreeMap::new();
        for chunk in accounts.chunks(32) {
            let reads =
                futures::future::join_all(chunk.iter().map(|id| self.read_model_cooldowns(id)))
                    .await;
            for (id, models) in chunk.iter().zip(reads) {
                let models = models?;
                if !models.is_empty() {
                    model_cooldowns.insert(id.clone(), models);
                }
            }
        }
        Ok(AccountRuntimeSnapshot {
            model_cooldowns,
            rate_limited_until,
            in_flight: None,
        })
    }
}

#[async_trait]
impl CredentialCooldownRepository for RedisCredentialCooldownRepository {
    async fn cache_credential_cooldown(&self, cooldown: &CredentialCooldown) -> StoreResult<bool> {
        require_nonempty(
            "credential cooldown",
            "provider_account_id",
            &cooldown.provider_account_id,
        )?;
        self.cache_at_key(
            self.key(&cooldown.provider_account_id)?,
            cooldown.credential_revision,
            cooldown.cooldown_until,
            Some(&cooldown.provider_account_id),
        )
        .await
    }

    async fn read_credential_cooldown(
        &self,
        provider_account_id: &str,
    ) -> StoreResult<Option<CredentialCooldown>> {
        require_nonempty(
            "credential cooldown",
            "provider_account_id",
            provider_account_id,
        )?;
        self.read_at_key(self.key(provider_account_id)?, Some(provider_account_id))
            .await
            .map(|value| {
                value.map(|(credential_revision, cooldown_until)| CredentialCooldown {
                    provider_account_id: provider_account_id.to_owned(),
                    credential_revision,
                    cooldown_until,
                })
            })
    }

    async fn invalidate_credential_cooldown(
        &self,
        provider_account_id: &str,
        through_revision: Revision,
    ) -> StoreResult<bool> {
        require_nonempty(
            "credential cooldown",
            "provider_account_id",
            provider_account_id,
        )?;
        self.invalidate_at_key(
            self.key(provider_account_id)?,
            through_revision,
            Some(provider_account_id),
        )
        .await
    }

    async fn delete_account_cooldowns(&self, provider_account_id: &str) -> StoreResult<bool> {
        require_nonempty(
            "credential cooldown",
            "provider_account_id",
            provider_account_id,
        )?;
        // 账号删除：清除该账号及其全部作用域的冷却。
        // 用 SCAN 精确匹配命名空间内该账号前缀，避免 KEYS 阻塞。
        let mut connection = self.connection.clone();
        let account_key = self.key(provider_account_id)?;
        let mut keys = vec![account_key.clone()];
        let pattern = format!(
            "{}:account:{}:cooldown:*",
            self.namespace,
            resource_fingerprint("credential cooldown", provider_account_id)?
        );
        let mut cursor = 0_i64;
        loop {
            let (next, found): (i64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(100)
                .query_async(&mut connection)
                .await
                .map_err(|_| redis_unavailable("scan account cooldown keys"))?;
            keys.extend(found);
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        if keys.is_empty() {
            return Ok(false);
        }
        let removed: i64 = redis::cmd("DEL")
            .arg(keys)
            .query_async(&mut connection)
            .await
            .map_err(|_| redis_unavailable("delete account cooldown keys"))?;
        let index_removed: i64 = redis::cmd("ZREM")
            .arg(self.active_index_key())
            .arg(provider_account_id)
            .query_async(&mut connection)
            .await
            .map_err(|_| redis_unavailable("remove active account cooldown"))?;
        let model_removed: i64 = redis::cmd("ZREM")
            .arg(self.active_model_index_key())
            .arg(provider_account_id)
            .query_async(&mut connection)
            .await
            .map_err(|_| redis_unavailable("remove active model cooldown"))?;
        Ok(removed > 0 || index_removed > 0 || model_removed > 0)
    }
}

impl ProviderCooldownPort for RedisCredentialCooldownRepository {
    fn put_if_later(
        &self,
        cooldown: ProviderCooldown,
    ) -> futures::future::BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async move {
            let record = CredentialCooldown {
                provider_account_id: cooldown.account_id().as_str().to_owned(),
                credential_revision: Revision::new(cooldown.credential_revision().get())
                    .map_err(|_| provider_invalid("encode credential cooldown"))?,
                cooldown_until: cooldown.until().into(),
            };
            CredentialCooldownRepository::cache_credential_cooldown(self, &record)
                .await
                .map_err(|_| provider_unavailable("cache credential cooldown"))
        })
    }

    fn read<'a>(
        &'a self,
        account_id: &'a ProviderAccountId,
    ) -> futures::future::BoxFuture<'a, Result<Option<ProviderCooldown>, ProviderStoreError>> {
        Box::pin(async move {
            CredentialCooldownRepository::read_credential_cooldown(self, account_id.as_str())
                .await
                .map_err(|_| provider_unavailable("read credential cooldown"))?
                .map(|record| {
                    let account_id = ProviderAccountId::new(record.provider_account_id)
                        .map_err(|_| provider_invalid("decode credential cooldown"))?;
                    let revision = CredentialRevision::new(record.credential_revision.get())
                        .map_err(|_| provider_invalid("decode credential cooldown"))?;
                    Ok(ProviderCooldown::new(
                        account_id,
                        revision,
                        record.cooldown_until.into(),
                    ))
                })
                .transpose()
        })
    }

    fn read_many<'a>(
        &'a self,
        accounts: &'a [ProviderAccountId],
    ) -> futures::future::BoxFuture<'a, Vec<Result<Option<ProviderCooldown>, ProviderStoreError>>>
    {
        Box::pin(async move {
            let mut results = Vec::with_capacity(accounts.len());
            for batch in accounts.chunks(128) {
                let mut pipeline = redis::pipe();
                pipeline.ignore_errors();
                for account in batch {
                    let key = match self.key(account.as_str()) {
                        Ok(key) => key,
                        Err(_) => {
                            return accounts
                                .iter()
                                .map(|_| Err(provider_invalid("encode cooldown account")))
                                .collect();
                        }
                    };
                    pipeline
                        .cmd("EVAL")
                        .arg(READ_SCRIPT)
                        .arg(2)
                        .arg(key)
                        .arg(self.active_index_key())
                        .arg(account.as_str());
                }
                let mut connection = self.connection.clone();
                match pipeline
                    .query_async::<Vec<redis::RedisResult<redis::Value>>>(&mut connection)
                    .await
                {
                    Ok(values) => {
                        let mut values = values.into_iter();
                        for account in batch {
                            let result = (|| {
                                let value = values
                                    .next()
                                    .ok_or_else(|| provider_invalid("missing cooldown response"))?
                                    .map_err(|_| provider_unavailable("read cooldown batch"))?;
                                let (present, revision, until): (i64, String, String) =
                                    redis::from_redis_value(value)
                                        .map_err(|_| provider_invalid("decode cooldown batch"))?;
                                if present == 0 {
                                    return Ok(None);
                                }
                                let revision =
                                    CredentialRevision::new(revision.parse().map_err(|_| {
                                        provider_invalid("decode cooldown revision")
                                    })?)
                                    .map_err(|_| provider_invalid("decode cooldown revision"))?;
                                let until = DateTime::from_timestamp_millis(
                                    until
                                        .parse()
                                        .map_err(|_| provider_invalid("decode cooldown expiry"))?,
                                )
                                .ok_or_else(|| provider_invalid("decode cooldown expiry"))?;
                                Ok(Some(ProviderCooldown::new(
                                    account.clone(),
                                    revision,
                                    until.into(),
                                )))
                            })();
                            results.push(result);
                        }
                    }
                    Err(_) => results.extend(
                        batch
                            .iter()
                            .map(|_| Err(provider_unavailable("read cooldown batch"))),
                    ),
                }
            }
            results
        })
    }

    fn clear<'a>(
        &'a self,
        account_id: &'a ProviderAccountId,
        through_revision: CredentialRevision,
    ) -> futures::future::BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async move {
            let revision = Revision::new(through_revision.get())
                .map_err(|_| provider_invalid("encode credential cooldown revision"))?;
            CredentialCooldownRepository::invalidate_credential_cooldown(
                self,
                account_id.as_str(),
                revision,
            )
            .await
            .map_err(|_| provider_unavailable("clear credential cooldown"))
        })
    }

    fn put_scoped_if_later(
        &self,
        cooldown: ProviderScopedCooldown,
    ) -> futures::future::BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async move {
            let revision = Revision::new(cooldown.credential_revision().get())
                .map_err(|_| provider_invalid("encode scoped credential cooldown"))?;
            let account = cooldown.account_id().as_str();
            let key = self
                .scoped_key(account, cooldown.scope())
                .map_err(|_| provider_invalid("scoped cooldown key"))?;
            let script = Script::new(WRITE_SCOPED);
            let mut write = script.prepare_invoke();
            write.key(key);
            // 只有模型作用域进入管理端模型索引，操作名可能与真实模型同名。
            if matches!(cooldown.scope(), ProviderCooldownScope::UpstreamModel(_)) {
                write
                    .key(
                        self.model_index_key(account)
                            .map_err(|_| provider_invalid("model index key"))?,
                    )
                    .key(self.active_model_index_key());
            }
            let written: i64 = write
                .arg(revision.get())
                .arg(DateTime::<Utc>::from(cooldown.until()).timestamp_millis())
                .arg(cooldown.scope().value())
                .arg(
                    cooldown
                        .rate_limited_until()
                        .map(DateTime::<Utc>::from)
                        .map_or(0, |time| time.timestamp_millis()),
                )
                .arg(account)
                .invoke_async(&mut self.connection.clone())
                .await
                .map_err(|_| provider_unavailable("cache scoped credential cooldown"))?;
            Ok(written == 1)
        })
    }

    fn read_scoped_many<'a>(
        &'a self,
        accounts: &'a [ProviderAccountId],
        scope: &'a ProviderCooldownScope,
    ) -> futures::future::BoxFuture<
        'a,
        Vec<Result<Option<ProviderScopedCooldown>, ProviderStoreError>>,
    > {
        Box::pin(async move {
            let mut results = Vec::with_capacity(accounts.len());
            for chunk in accounts.chunks(128) {
                let keys = chunk
                    .iter()
                    .map(|account| self.scoped_key(account.as_str(), scope))
                    .collect::<StoreResult<Vec<_>>>();
                if let Ok(keys) = keys
                    && let Ok(values) = self.read_scoped_batch(&keys).await
                    && values.len() == chunk.len()
                {
                    results.extend(chunk.iter().zip(values).map(|(account, value)| {
                        parse_scoped_cooldown(value, account, scope)
                            .map_err(|_| provider_invalid("scoped cooldown"))
                    }));
                } else {
                    results.extend(
                        chunk
                            .iter()
                            .map(|_| Err(provider_unavailable("read scoped cooldown batch"))),
                    );
                }
            }
            results
        })
    }

    fn read_scoped<'a>(
        &'a self,
        account_id: &'a ProviderAccountId,
        scope: &'a ProviderCooldownScope,
    ) -> futures::future::BoxFuture<'a, Result<Option<ProviderScopedCooldown>, ProviderStoreError>>
    {
        Box::pin(async move {
            let key = self
                .scoped_key(account_id.as_str(), scope)
                .map_err(|_| provider_invalid("scoped cooldown key"))?;
            let value = Script::new(READ_SCOPED)
                .key(key)
                .invoke_async(&mut self.connection.clone())
                .await
                .map_err(|_| provider_unavailable("read scoped cooldown"))?;
            parse_scoped_cooldown(value, account_id, scope)
                .map_err(|_| provider_invalid("decode scoped cooldown"))
        })
    }

    fn clear_scoped<'a>(
        &'a self,
        account_id: &'a ProviderAccountId,
        scope: &'a ProviderCooldownScope,
        through_revision: CredentialRevision,
    ) -> futures::future::BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async move {
            let revision = Revision::new(through_revision.get())
                .map_err(|_| provider_invalid("encode scoped cooldown revision"))?;
            let key = self
                .scoped_key(account_id.as_str(), scope)
                .map_err(|_| provider_invalid("scoped cooldown key"))?;
            let script = Script::new(INVALIDATE_SCRIPT);
            let mut clear = script.prepare_invoke();
            clear.key(key);
            if matches!(scope, ProviderCooldownScope::UpstreamModel(_)) {
                clear.key(
                    self.model_index_key(account_id.as_str())
                        .map_err(|_| provider_invalid("model index key"))?,
                );
            }
            let removed: i64 = clear
                .arg(revision.get())
                .arg(scope.value())
                .invoke_async(&mut self.connection.clone())
                .await
                .map_err(|_| provider_unavailable("clear scoped credential cooldown"))?;
            Ok(removed == 1)
        })
    }

    fn clear_all<'a>(
        &'a self,
        account_id: &'a ProviderAccountId,
    ) -> futures::future::BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async move {
            self.delete_account_cooldowns(account_id.as_str())
                .await
                .map_err(|_| provider_unavailable("clear all credential cooldowns"))
        })
    }
}

type ScopedCooldownReply = (i64, String, i64, i64);

fn parse_scoped_cooldown(
    (present, revision, until_ms, limited_ms): ScopedCooldownReply,
    account: &ProviderAccountId,
    scope: &ProviderCooldownScope,
) -> StoreResult<Option<ProviderScopedCooldown>> {
    if present == 0 {
        return Ok(None);
    }
    let revision = revision
        .parse::<u64>()
        .map_err(|_| invalid("cached cooldown revision is invalid"))?;
    let revision =
        CredentialRevision::new(revision).map_err(|_| invalid("invalid cooldown revision"))?;
    let deadline = |ms| {
        DateTime::from_timestamp_millis(ms)
            .map(SystemTime::from)
            .ok_or_else(|| invalid("cached cooldown expiry is invalid"))
    };
    Ok(Some(
        ProviderScopedCooldown::new(
            account.clone(),
            revision,
            scope.clone(),
            deadline(until_ms)?,
        )
        .with_rate_limited_until((limited_ms > 0).then(|| deadline(limited_ms)).transpose()?),
    ))
}

fn invalid(message: &str) -> StoreError {
    StoreError::InvalidData {
        entity: "credential cooldown",
        message: message.to_owned(),
    }
}

fn provider_unavailable(operation: &'static str) -> ProviderStoreError {
    ProviderStoreError::new(ProviderStoreErrorKind::Unavailable, operation)
}

fn provider_invalid(operation: &'static str) -> ProviderStoreError {
    ProviderStoreError::new(ProviderStoreErrorKind::InvalidData, operation)
}
