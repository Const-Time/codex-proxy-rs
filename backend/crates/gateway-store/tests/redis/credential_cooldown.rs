use std::time::{Duration as StdDuration, SystemTime};

use chrono::{DateTime, Duration, Utc};
use gateway_core::{
    account::{CredentialRevision, ProviderAccountId},
    provider_ports::{ProviderCooldownPort, ProviderCooldownScope, ProviderScopedCooldown},
};
use gateway_store::{
    Revision,
    redis::{CredentialCooldown, CredentialCooldownRepository, RedisCredentialCooldownRepository},
};
use redis::aio::ConnectionManager;
use uuid::Uuid;

#[test]
fn credential_cooldown_is_revision_fenced() {
    let cooldown = CredentialCooldown {
        provider_account_id: "account-1".to_owned(),
        credential_revision: Revision::new(2).expect("positive revision"),
        cooldown_until: Utc::now() + Duration::seconds(30),
    };
    assert_eq!(cooldown.credential_revision.get(), 2);
}

#[tokio::test]
async fn credential_cooldown_round_trips_and_indexes_active_account_without_raw_id_in_keys() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let cooldown = cooldown("acct_cooldown_round_trip", 1, 30);

    assert!(
        repository
            .cache_credential_cooldown(&cooldown)
            .await
            .expect("cache cooldown")
    );
    assert_eq!(
        repository
            .read_credential_cooldown(&cooldown.provider_account_id)
            .await
            .expect("read cooldown"),
        Some(cooldown.clone())
    );
    let mut keys = namespace_keys(&mut connection, &namespace).await;
    keys.sort();
    assert_eq!(keys.len(), 2);
    assert!(
        keys.iter()
            .all(|key| !key.contains(&cooldown.provider_account_id))
    );

    let index_key = keys
        .iter()
        .find(|key| key.ends_with(":account:active-cooldowns"))
        .expect("active cooldown index key");
    let indexed_accounts: Vec<String> = redis::cmd("ZRANGE")
        .arg(index_key)
        .arg(0)
        .arg(-1)
        .query_async(&mut connection)
        .await
        .expect("read active cooldown index");
    assert_eq!(indexed_accounts, [cooldown.provider_account_id]);
}

#[tokio::test]
async fn credential_cooldown_rejects_older_revision_and_fences_invalidation() {
    let Some((repository, _connection, _namespace)) = repository().await else {
        return;
    };
    let current = cooldown("acct_cooldown_revision", 2, 30);
    let stale = cooldown("acct_cooldown_revision", 1, 60);
    repository
        .cache_credential_cooldown(&current)
        .await
        .expect("cache current cooldown");

    assert!(
        !repository
            .cache_credential_cooldown(&stale)
            .await
            .expect("reject stale cooldown")
    );
    assert!(
        !repository
            .invalidate_credential_cooldown(
                &current.provider_account_id,
                Revision::new(1).expect("positive revision"),
            )
            .await
            .expect("fence stale invalidation")
    );
    assert!(
        repository
            .invalidate_credential_cooldown(
                &current.provider_account_id,
                current.credential_revision,
            )
            .await
            .expect("invalidate current cooldown")
    );
    assert_eq!(
        repository
            .read_credential_cooldown(&current.provider_account_id)
            .await
            .expect("read invalidated cooldown"),
        None
    );
}

#[tokio::test]
async fn credential_cooldown_same_revision_only_extends_deadline() {
    let Some((repository, _connection, _namespace)) = repository().await else {
        return;
    };
    let initial = cooldown("acct_cooldown_extend", 3, 30);
    let shorter = CredentialCooldown {
        cooldown_until: initial.cooldown_until - Duration::seconds(5),
        ..initial.clone()
    };
    let longer = CredentialCooldown {
        cooldown_until: initial.cooldown_until + Duration::seconds(5),
        ..initial.clone()
    };
    repository
        .cache_credential_cooldown(&initial)
        .await
        .expect("cache initial cooldown");

    assert!(
        !repository
            .cache_credential_cooldown(&shorter)
            .await
            .expect("reject shorter cooldown")
    );
    assert!(
        repository
            .cache_credential_cooldown(&longer)
            .await
            .expect("extend cooldown")
    );
    assert_eq!(
        repository
            .read_credential_cooldown(&initial.provider_account_id)
            .await
            .expect("read extended cooldown"),
        Some(longer)
    );
}

#[tokio::test]
async fn credential_cooldown_read_removes_expired_grace_key() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let cooldown_until = Utc::now() + Duration::milliseconds(40);
    let cooldown = CredentialCooldown {
        provider_account_id: "acct_cooldown_expiry".to_owned(),
        credential_revision: Revision::new(1).expect("positive revision"),
        cooldown_until: millisecond_precision(cooldown_until),
    };
    repository
        .cache_credential_cooldown(&cooldown)
        .await
        .expect("cache short cooldown");
    tokio::time::sleep(StdDuration::from_millis(80)).await;

    assert_eq!(
        repository
            .read_credential_cooldown(&cooldown.provider_account_id)
            .await
            .expect("read expired cooldown"),
        None
    );
    assert!(namespace_keys(&mut connection, &namespace).await.is_empty());
}

#[tokio::test]
async fn scoped_cooldown_isolated_by_model_and_revision_fenced() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let account_id = ProviderAccountId::new("acct_scoped_cooldown").expect("valid account ID");
    let revision = CredentialRevision::new(2).expect("positive revision");
    let model_a = ProviderCooldownScope::upstream_model(
        gateway_core::routing::UpstreamModelId::new("grok-4.5").expect("model"),
    );
    let model_b = ProviderCooldownScope::upstream_model(
        gateway_core::routing::UpstreamModelId::new("grok-4.6").expect("model"),
    );
    let until_a: SystemTime = millisecond_precision(Utc::now() + Duration::seconds(30)).into();
    let until_b: SystemTime = millisecond_precision(Utc::now() + Duration::seconds(60)).into();

    assert!(
        repository
            .put_scoped_if_later(ProviderScopedCooldown::new(
                account_id.clone(),
                revision,
                model_a.clone(),
                until_a,
            ))
            .await
            .expect("cache model A cooldown")
    );
    assert!(
        !repository
            .put_scoped_if_later(ProviderScopedCooldown::new(
                account_id.clone(),
                CredentialRevision::new(1).expect("stale revision"),
                model_a.clone(),
                until_b,
            ))
            .await
            .expect("reject stale model A cooldown")
    );
    assert!(
        repository
            .put_scoped_if_later(ProviderScopedCooldown::new(
                account_id.clone(),
                revision,
                model_b.clone(),
                until_b,
            ))
            .await
            .expect("cache model B cooldown")
    );
    assert_eq!(
        repository
            .read_scoped(&account_id, &model_a)
            .await
            .expect("read model A cooldown")
            .expect("model A cooldown")
            .until(),
        until_a
    );
    assert_eq!(
        repository
            .read_scoped(&account_id, &model_b)
            .await
            .expect("read model B cooldown")
            .expect("model B cooldown")
            .until(),
        until_b
    );
    assert!(
        !repository
            .clear_scoped(
                &account_id,
                &model_a,
                CredentialRevision::new(1).expect("stale revision"),
            )
            .await
            .expect("fence stale model A invalidation")
    );
    assert!(
        repository
            .clear_scoped(&account_id, &model_a, revision)
            .await
            .expect("clear model A cooldown")
    );
    assert!(
        repository
            .read_scoped(&account_id, &model_a)
            .await
            .expect("read cleared model A cooldown")
            .is_none()
    );
    assert!(
        repository
            .read_scoped(&account_id, &model_b)
            .await
            .expect("read retained model B cooldown")
            .is_some()
    );
    let keys = namespace_keys(&mut connection, &namespace).await;
    assert_eq!(keys.len(), 1);
    assert!(!keys[0].contains(account_id.as_str()));
    assert!(!keys[0].contains(model_b.value()));
}

fn cooldown(account_id: &str, revision: u64, seconds: i64) -> CredentialCooldown {
    CredentialCooldown {
        provider_account_id: account_id.to_owned(),
        credential_revision: Revision::new(revision).expect("positive revision"),
        cooldown_until: millisecond_precision(Utc::now() + Duration::seconds(seconds)),
    }
}

fn millisecond_precision(value: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(value.timestamp_millis()).expect("valid timestamp")
}

async fn repository() -> Option<(RedisCredentialCooldownRepository, ConnectionManager, String)> {
    let redis_url = crate::support::test_env("CPR_TEST_REDIS_URL")?;
    let client = redis::Client::open(redis_url).expect("valid CPR_TEST_REDIS_URL");
    let connection = client
        .get_connection_manager()
        .await
        .expect("connect test Redis");
    let namespace = format!("gateway-store-cooldown-test-{}", Uuid::new_v4());
    let repository = RedisCredentialCooldownRepository::new(connection.clone(), &namespace)
        .expect("valid cooldown namespace");
    Some((repository, connection, namespace))
}

async fn namespace_keys(connection: &mut ConnectionManager, namespace: &str) -> Vec<String> {
    redis::cmd("KEYS")
        .arg(format!("{namespace}:*"))
        .query_async(connection)
        .await
        .expect("list isolated cooldown keys")
}

#[tokio::test]
async fn cooldown_batch_preserves_order_across_batch_boundaries() {
    let Some((repository, _, _)) = repository().await else {
        return;
    };
    let ids = (0..260)
        .map(|i| ProviderAccountId::new(format!("acct_batch_{i}")).unwrap())
        .collect::<Vec<_>>();
    for i in [0, 127, 128, 259] {
        repository
            .cache_credential_cooldown(&cooldown(ids[i].as_str(), 2, 120))
            .await
            .unwrap();
    }
    let batch = repository.read_many(&ids).await;
    assert_eq!(batch.len(), ids.len());
    for (i, result) in batch.into_iter().enumerate() {
        let value = result.unwrap();
        assert_eq!(value.is_some(), [0, 127, 128, 259].contains(&i));
        if let Some(value) = value {
            assert_eq!(value.account_id(), &ids[i]);
        }
    }
    assert!(repository.read_many(&[]).await.is_empty());
}

fn runtime_store(
    repository: &RedisCredentialCooldownRepository,
    connection: ConnectionManager,
    namespace: &str,
) -> gateway_store::redis::RedisAdminAccountRuntimeStore {
    gateway_store::redis::RedisAdminAccountRuntimeStore::new(
        repository.clone(),
        gateway_store::redis::RedisCredentialLeaseRepository::new(connection, namespace).unwrap(),
    )
}

#[tokio::test]
async fn a_newer_credential_cannot_shorten_an_active_operation_limit() {
    use gateway_core::operation::OperationKind;

    let Some((repository, _, _)) = repository().await else {
        return;
    };
    let id = ProviderAccountId::new("acct_operation_rotation").unwrap();
    let scope = ProviderCooldownScope::Operation(OperationKind::GenerateImage);
    let first = CredentialRevision::new(1).unwrap();
    let next = first.next().unwrap();
    let until: SystemTime = millisecond_precision(Utc::now() + Duration::seconds(90)).into();
    let entry = |revision, until| {
        ProviderScopedCooldown::new(id.clone(), revision, scope.clone(), until)
            .with_rate_limited_until(Some(until))
    };
    assert!(
        repository
            .put_scoped_if_later(entry(first, until))
            .await
            .unwrap()
    );
    assert!(
        repository
            .put_scoped_if_later(entry(next, until - StdDuration::from_secs(30)))
            .await
            .unwrap()
    );
    assert!(!repository.clear_scoped(&id, &scope, first).await.unwrap());
    assert_eq!(
        repository.read_scoped(&id, &scope).await.unwrap(),
        Some(entry(next, until))
    );
}

#[tokio::test]
async fn operation_cooldown_is_revision_fenced_and_never_indexes_or_clears_a_same_named_model() {
    use gateway_admin::ports::store::AccountRuntimeStore as _;
    use gateway_core::operation::OperationKind;

    let Some((repository, connection, namespace)) = repository().await else {
        return;
    };
    let runtime = runtime_store(&repository, connection, &namespace);
    let id = ProviderAccountId::new("acct_operation_limit").unwrap();
    let revision = CredentialRevision::new(2).unwrap();
    let images = ProviderCooldownScope::Operation(OperationKind::GenerateImage);
    let model = ProviderCooldownScope::upstream_model(
        gateway_core::routing::UpstreamModelId::new(images.value()).unwrap(),
    );
    let until: SystemTime = millisecond_precision(Utc::now() + Duration::seconds(90)).into();
    let entry = |scope, revision, until| {
        ProviderScopedCooldown::new(id.clone(), revision, scope, until)
            .with_rate_limited_until(Some(until))
    };
    let limit = entry(images.clone(), revision, until);
    assert!(repository.put_scoped_if_later(limit.clone()).await.unwrap());
    assert!(
        !repository
            .put_scoped_if_later(entry(
                images.clone(),
                CredentialRevision::new(1).unwrap(),
                until + StdDuration::from_secs(30)
            ))
            .await
            .unwrap()
    );
    assert!(repository.read(&id).await.unwrap().is_none());
    assert!(repository.read_scoped(&id, &model).await.unwrap().is_none());
    assert!(
        runtime
            .active_rate_limits()
            .await
            .unwrap()
            .model_cooldowns
            .is_empty()
    );
    let model_limit = entry(model, revision, until + StdDuration::from_secs(10));
    assert!(
        repository
            .put_scoped_if_later(model_limit.clone())
            .await
            .unwrap()
    );
    repository.clear(&id, revision).await.unwrap();
    let mut batch = repository
        .read_scoped_many(std::slice::from_ref(&id), &images)
        .await;
    assert_eq!(batch.pop().unwrap().unwrap(), Some(limit.clone()));
    assert!(
        repository
            .clear_scoped(&id, &images, revision)
            .await
            .unwrap()
    );
    assert_eq!(
        runtime.active_rate_limits().await.unwrap().model_cooldowns[id.as_str()],
        [model_limit]
    );
    assert!(repository.put_scoped_if_later(limit).await.unwrap());
    assert!(repository.clear_all(&id).await.unwrap());
    assert!(
        repository
            .read_scoped(&id, &images)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn model_cooldowns_are_visible_in_runtime_without_blocking_the_entire_account() {
    use gateway_admin::ports::store::AccountRuntimeStore as _;
    let Some((repository, connection, namespace)) = repository().await else {
        return;
    };
    let runtime = runtime_store(&repository, connection, &namespace);
    let id = ProviderAccountId::new("acct_model_limit").unwrap();
    let revision = CredentialRevision::new(1).unwrap();
    let models = ["gpt-5.4", "gpt-5.5"].map(|model| {
        ProviderCooldownScope::upstream_model(
            gateway_core::routing::UpstreamModelId::new(model).unwrap(),
        )
    });
    let until: SystemTime = millisecond_precision(Utc::now() + Duration::seconds(60)).into();
    // 不支持的模型仍影响选号，但不能让目录误报限流；两种期限可重叠
    let unsupported_until = until + std::time::Duration::from_secs(1800);
    repository
        .put_scoped_if_later(ProviderScopedCooldown::new(
            id.clone(),
            revision,
            models[0].clone(),
            unsupported_until,
        ))
        .await
        .unwrap();
    assert!(
        runtime
            .active_rate_limits()
            .await
            .unwrap()
            .model_cooldowns
            .is_empty()
    );
    for scope in &models {
        repository
            .put_scoped_if_later(
                ProviderScopedCooldown::new(id.clone(), revision, scope.clone(), until)
                    .with_rate_limited_until(Some(until)),
            )
            .await
            .unwrap();
    }
    repository.clear(&id, revision).await.unwrap();
    let snapshot = runtime.active_rate_limits().await.unwrap();
    assert!(snapshot.rate_limited_until.is_empty());
    assert_eq!(snapshot.model_cooldowns[id.as_str()].len(), 2);
    assert!(
        snapshot.model_cooldowns[id.as_str()]
            .iter()
            .all(|model| model.until() == until)
    );
    assert_eq!(
        repository
            .read_scoped(&id, &models[0])
            .await
            .unwrap()
            .unwrap()
            .until(),
        unsupported_until
    );
    let scoped = runtime.account_runtime(&[id.to_string()]).await.unwrap();
    assert_eq!(scoped.model_cooldowns, snapshot.model_cooldowns);
    repository
        .clear_scoped(&id, &models[0], revision)
        .await
        .unwrap();
    let snapshot = runtime.active_rate_limits().await.unwrap();
    assert_eq!(snapshot.model_cooldowns[id.as_str()].len(), 1);
    assert_eq!(snapshot.model_cooldowns[id.as_str()][0].scope(), &models[1]);
    repository
        .delete_account_cooldowns(id.as_str())
        .await
        .unwrap();
    assert!(
        runtime
            .active_rate_limits()
            .await
            .unwrap()
            .model_cooldowns
            .is_empty()
    );
}

#[tokio::test]
async fn expired_model_cooldown_disappears_from_the_directory_even_during_redis_grace() {
    use gateway_admin::ports::store::AccountRuntimeStore as _;
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let runtime = runtime_store(&repository, connection.clone(), &namespace);
    let id = ProviderAccountId::new("acct_model_expired").unwrap();
    let until = (Utc::now() + Duration::minutes(1)).into();
    repository
        .put_scoped_if_later(
            ProviderScopedCooldown::new(
                id.clone(),
                CredentialRevision::new(1).unwrap(),
                ProviderCooldownScope::upstream_model(
                    gateway_core::routing::UpstreamModelId::new("gpt-5.4").unwrap(),
                ),
                until,
            )
            .with_rate_limited_until(Some(until)),
        )
        .await
        .unwrap();
    let key = namespace_keys(&mut connection, &namespace)
        .await
        .into_iter()
        .find(|key| key.contains(":cooldown:model:"))
        .unwrap();
    redis::cmd("HSET")
        .arg(key)
        .arg("until_ms")
        .arg(Utc::now().timestamp_millis() - 1000)
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert!(
        runtime
            .active_rate_limits()
            .await
            .unwrap()
            .model_cooldowns
            .is_empty()
    );
    repository
        .delete_account_cooldowns(id.as_str())
        .await
        .unwrap();
}
