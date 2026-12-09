use std::time::Duration;

use chrono::{DateTime, Utc};
use gateway_store::redis::{
    ClientAdmissionDecision, ClientAdmissionLimits, ClientAdmissionRecentRequest,
    ClientAdmissionRejection, ClientAdmissionRepository, ClientAdmissionRequest,
    ClientAdmissionRestore, ClientAdmissionRestoreResult, ClientAdmissionRunningRequest,
    RedisClientAdmissionRepository,
};
use redis::aio::ConnectionManager;
use uuid::Uuid;

#[test]
fn client_admission_rejects_zero_ttl() {
    let request = admission_request("request-1", "key-1", Duration::ZERO);
    assert!(request.validate().is_err());
}

#[tokio::test]
async fn active_count_is_key_scoped_and_excludes_expired_leases() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    assert_eq!(repository.active_count("counter-a").await.unwrap(), 0);
    for (key, request) in [("counter-a", "active-a"), ("counter-b", "active-b")] {
        repository
            .admit_client_request(&admission_request(request, key, Duration::from_secs(30)))
            .await
            .unwrap();
        assert_eq!(repository.active_count(key).await.unwrap(), 1);
    }
    let keys = namespace_keys(&mut connection, &namespace).await;
    for key in keys.iter().filter(|k| k.ends_with(":active")) {
        redis::cmd("ZADD")
            .arg(key)
            .arg(0)
            .arg("expired-request")
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
    }
    assert_eq!(repository.active_count("counter-a").await.unwrap(), 1);
    repository
        .release_client_request("counter-a", "active-a")
        .await
        .unwrap();
    assert_eq!(repository.active_count("counter-a").await.unwrap(), 0);
    assert_eq!(repository.active_count("counter-b").await.unwrap(), 1);
    delete_namespace_keys(&mut connection, &namespace).await;
}

#[tokio::test]
async fn configured_limits_above_lua_integer_precision_allow_requests() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    // 限额只与 ZCARD 比较，超出 Lua 精确整数范围也始终放行
    let mut request = admission_request("req_large_limits", "key-1", Duration::from_secs(30));
    request.limits.max_concurrency = 1_u64 << 53;
    request.limits.requests_per_minute = i64::MAX as u64;
    assert_eq!(
        repository.admit_client_request(&request).await.unwrap(),
        ClientAdmissionDecision::Granted
    );
    delete_namespace_keys(&mut connection, &namespace).await;
}

#[test]
fn client_admission_restore_rejects_duplicate_request_ids() {
    let started_at = Utc::now();
    let recovery = ClientAdmissionRestore {
        client_api_key_ref: "key-1".to_owned(),
        recent_requests: vec![
            recent_request("request-1", started_at),
            recent_request("request-1", started_at),
        ],
        running_requests: Vec::new(),
    };
    assert!(recovery.validate().is_err());
}

#[tokio::test]
async fn restore_rebuilds_lost_cache_without_overwriting_new_admission() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let key_ref = "key-cache-recovery";
    let old = admission_request("request-before-crash", key_ref, Duration::from_secs(30));
    assert_eq!(
        repository
            .admit_client_request(&old)
            .await
            .expect("admit request before cache loss"),
        ClientAdmissionDecision::Granted
    );
    delete_namespace_keys(&mut connection, &namespace).await;

    let live = admission_request("request-after-crash", key_ref, Duration::from_secs(30));
    assert_eq!(
        repository
            .admit_client_request(&live)
            .await
            .expect("admit concurrent request after cache loss"),
        ClientAdmissionDecision::Granted
    );
    let redis_now = redis_now(&mut connection).await;
    let recovery = ClientAdmissionRestore {
        client_api_key_ref: key_ref.to_owned(),
        recent_requests: vec![
            recent_request(
                "request-before-crash",
                redis_now - chrono::Duration::seconds(2),
            ),
            recent_request(
                "request-after-crash",
                redis_now - chrono::Duration::seconds(1),
            ),
        ],
        running_requests: vec![
            running_request(
                "request-before-crash",
                redis_now + chrono::Duration::seconds(180),
            ),
            running_request(
                "request-after-crash",
                redis_now + chrono::Duration::seconds(30),
            ),
        ],
    };

    let restored = repository
        .restore_client_admission(&recovery)
        .await
        .expect("merge durable facts into live admission state");
    assert_eq!(
        restored,
        ClientAdmissionRestoreResult {
            restored_recent_requests: 1,
            restored_running_requests: 1,
        }
    );
    assert_eq!(
        repository
            .restore_client_admission(&recovery)
            .await
            .expect("repeat idempotent recovery"),
        ClientAdmissionRestoreResult {
            restored_recent_requests: 0,
            restored_running_requests: 0,
        }
    );

    let keys = namespace_keys(&mut connection, &namespace).await;
    assert_eq!(
        zcard(&mut connection, key_with_suffix(&keys, ":active")).await,
        2
    );
    assert_eq!(
        zcard(&mut connection, key_with_suffix(&keys, ":requests")).await,
        2
    );
    let active_ttl = pttl(&mut connection, key_with_suffix(&keys, ":active")).await;
    assert!((230_000..=245_000).contains(&active_ttl));

    let mut probe = admission_request("request-probe", key_ref, Duration::from_secs(30));
    probe.limits.requests_per_minute = 3;
    assert_eq!(
        repository
            .admit_client_request(&probe)
            .await
            .expect("enforce restored concurrency"),
        ClientAdmissionDecision::Rejected(ClientAdmissionRejection::ConcurrencyLimited)
    );
    assert!(
        repository
            .release_client_request(key_ref, "request-before-crash")
            .await
            .expect("release restored request by durable ID")
    );
    assert_eq!(
        repository
            .admit_client_request(&probe)
            .await
            .expect("reuse released restored slot within RPM limit"),
        ClientAdmissionDecision::Granted
    );
    assert!(
        repository
            .release_client_request(key_ref, "request-after-crash")
            .await
            .expect("release admission created during recovery")
    );
    let mut rate_probe = admission_request("request-rate-probe", key_ref, Duration::from_secs(30));
    rate_probe.limits.requests_per_minute = 3;
    assert_eq!(
        repository
            .admit_client_request(&rate_probe)
            .await
            .expect("enforce restored RPM without duplicate request facts"),
        ClientAdmissionDecision::Rejected(ClientAdmissionRejection::RateLimited)
    );

    repository
        .clear_client_admission(key_ref)
        .await
        .expect("clean client admission state");
}

#[tokio::test]
async fn restore_uses_redis_time_for_window_and_running_expiry_boundaries() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let key_ref = "key-time-boundary";
    let redis_now = redis_now(&mut connection).await;
    let recovery = ClientAdmissionRestore {
        client_api_key_ref: key_ref.to_owned(),
        recent_requests: vec![
            recent_request(
                "request-at-cutoff",
                redis_now - chrono::Duration::seconds(60),
            ),
            recent_request(
                "request-inside-window",
                redis_now - chrono::Duration::seconds(59),
            ),
        ],
        running_requests: vec![
            running_request(
                "request-expired",
                redis_now - chrono::Duration::milliseconds(1),
            ),
            running_request("request-live", redis_now + chrono::Duration::seconds(180)),
        ],
    };

    assert_eq!(
        repository
            .restore_client_admission(&recovery)
            .await
            .expect("restore time-boundary facts"),
        ClientAdmissionRestoreResult {
            restored_recent_requests: 1,
            restored_running_requests: 1,
        }
    );
    let keys = namespace_keys(&mut connection, &namespace).await;
    let request_members = zmembers(&mut connection, key_with_suffix(&keys, ":requests")).await;
    assert_eq!(request_members, vec!["request-inside-window"]);
    let active_members = zmembers(&mut connection, key_with_suffix(&keys, ":active")).await;
    assert_eq!(active_members, vec!["request-live"]);
    let active_ttl = pttl(&mut connection, key_with_suffix(&keys, ":active")).await;
    assert!((230_000..=245_000).contains(&active_ttl));
    assert!(
        repository
            .release_client_request(key_ref, "request-live")
            .await
            .expect("release live recovered request")
    );

    repository
        .clear_client_admission(key_ref)
        .await
        .expect("clean time-boundary state");
}

#[tokio::test]
async fn restore_rejects_future_window_fact_without_partial_write() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let redis_now = redis_now(&mut connection).await;
    let recovery = ClientAdmissionRestore {
        client_api_key_ref: "key-future-fact".to_owned(),
        recent_requests: vec![
            recent_request("request-valid", redis_now - chrono::Duration::seconds(1)),
            recent_request("request-future", redis_now + chrono::Duration::seconds(10)),
        ],
        running_requests: Vec::new(),
    };

    assert!(
        repository
            .restore_client_admission(&recovery)
            .await
            .is_err()
    );
    assert!(namespace_keys(&mut connection, &namespace).await.is_empty());
}

fn admission_request(
    model_request_id: &str,
    client_api_key_ref: &str,
    lease_ttl: Duration,
) -> ClientAdmissionRequest {
    ClientAdmissionRequest {
        model_request_id: model_request_id.to_owned(),
        client_api_key_ref: client_api_key_ref.to_owned(),
        lease_ttl,
        limits: ClientAdmissionLimits {
            max_concurrency: 2,
            requests_per_minute: 0,
        },
    }
}

fn recent_request(
    model_request_id: &str,
    started_at: DateTime<Utc>,
) -> ClientAdmissionRecentRequest {
    ClientAdmissionRecentRequest {
        model_request_id: model_request_id.to_owned(),
        started_at,
    }
}

fn running_request(
    model_request_id: &str,
    expires_at: DateTime<Utc>,
) -> ClientAdmissionRunningRequest {
    ClientAdmissionRunningRequest {
        model_request_id: model_request_id.to_owned(),
        expires_at,
    }
}

async fn repository() -> Option<(RedisClientAdmissionRepository, ConnectionManager, String)> {
    let redis_url = crate::support::test_env("CPR_TEST_REDIS_URL")?;
    let client = redis::Client::open(redis_url).expect("valid CPR_TEST_REDIS_URL");
    let connection = client
        .get_connection_manager()
        .await
        .expect("connect test Redis");
    let namespace = format!("gateway-store-admission-test-{}", Uuid::new_v4());
    let repository = RedisClientAdmissionRepository::new(connection.clone(), &namespace)
        .expect("valid test namespace");
    Some((repository, connection, namespace))
}

async fn redis_now(connection: &mut ConnectionManager) -> DateTime<Utc> {
    let (seconds, microseconds) = redis::cmd("TIME")
        .query_async::<(i64, i64)>(connection)
        .await
        .expect("read Redis server time");
    DateTime::from_timestamp(
        seconds,
        u32::try_from(microseconds).expect("valid microseconds") * 1_000,
    )
    .expect("Redis time is representable")
}

async fn namespace_keys(connection: &mut ConnectionManager, namespace: &str) -> Vec<String> {
    redis::cmd("KEYS")
        .arg(format!("{namespace}:*"))
        .query_async(connection)
        .await
        .expect("list isolated admission keys")
}

async fn delete_namespace_keys(connection: &mut ConnectionManager, namespace: &str) {
    let keys = namespace_keys(connection, namespace).await;
    if !keys.is_empty() {
        redis::cmd("DEL")
            .arg(keys)
            .query_async::<i64>(connection)
            .await
            .expect("delete isolated admission keys");
    }
}

fn key_with_suffix<'a>(keys: &'a [String], suffix: &str) -> &'a str {
    keys.iter()
        .find(|key| key.ends_with(suffix))
        .expect("admission key with expected suffix")
}

async fn zcard(connection: &mut ConnectionManager, key: &str) -> u64 {
    redis::cmd("ZCARD")
        .arg(key)
        .query_async(connection)
        .await
        .expect("read admission cardinality")
}

async fn zmembers(connection: &mut ConnectionManager, key: &str) -> Vec<String> {
    redis::cmd("ZRANGE")
        .arg(key)
        .arg(0)
        .arg(-1)
        .query_async(connection)
        .await
        .expect("read admission members")
}

async fn pttl(connection: &mut ConnectionManager, key: &str) -> i64 {
    redis::cmd("PTTL")
        .arg(key)
        .query_async(connection)
        .await
        .expect("read admission TTL")
}

#[test]
fn lease_ttl_requires_positive_whole_milliseconds() {
    for ttl in [
        Duration::from_nanos(1),
        Duration::from_micros(1500),
        Duration::MAX,
    ] {
        assert!(admission_request("request", "key", ttl).validate().is_err());
    }
}

#[tokio::test]
async fn renewal_preserves_rpm_and_longer_leases_and_never_revives_lost_slots() {
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let key = "renew-key";
    let request = "renew-request";
    assert!(
        !repository
            .renew_client_request(key, request, Duration::from_secs(60))
            .await
            .unwrap()
    );
    repository
        .admit_client_request(&admission_request(request, key, Duration::from_secs(30)))
        .await
        .unwrap();
    let keys = namespace_keys(&mut connection, &namespace).await;
    let active = key_with_suffix(&keys, ":active");
    let recent = key_with_suffix(&keys, ":requests");
    let rpm: Vec<(String, f64)> = redis::cmd("ZRANGE")
        .arg(recent)
        .arg(0)
        .arg(-1)
        .arg("WITHSCORES")
        .query_async(&mut connection)
        .await
        .unwrap();
    let previous: f64 = redis::cmd("ZSCORE")
        .arg(active)
        .arg(request)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(
        repository
            .renew_client_request(key, request, Duration::from_secs(120))
            .await
            .unwrap()
    );
    let extended: f64 = redis::cmd("ZSCORE")
        .arg(active)
        .arg(request)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(extended > previous + 80_000.0);
    assert!(
        repository
            .renew_client_request(key, request, Duration::from_secs(1))
            .await
            .unwrap()
    );
    let retained: f64 = redis::cmd("ZSCORE")
        .arg(active)
        .arg(request)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(retained, extended);
    let after: Vec<(String, f64)> = redis::cmd("ZRANGE")
        .arg(recent)
        .arg(0)
        .arg(-1)
        .arg("WITHSCORES")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(after, rpm);
    assert!(pttl(&mut connection, active).await >= 170_000);
    assert!(
        !repository
            .renew_client_request("different-key", request, Duration::from_secs(120))
            .await
            .unwrap()
    );
    redis::cmd("ZADD")
        .arg(active)
        .arg(0)
        .arg(request)
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert!(
        !repository
            .renew_client_request(key, request, Duration::from_secs(120))
            .await
            .unwrap()
    );
    repository
        .release_client_request(key, request)
        .await
        .unwrap();
    assert!(
        !repository
            .renew_client_request(key, request, Duration::from_secs(120))
            .await
            .unwrap()
    );
    assert_eq!(repository.active_count(key).await.unwrap(), 0);
    delete_namespace_keys(&mut connection, &namespace).await;
}

#[tokio::test]
async fn maintained_slot_survives_original_ttl_and_cancellation_until_guard_drops() {
    use gateway_core::{
        engine::{ModelRequestId, admission::ClientAdmissionPort},
        lifecycle::CancellationToken,
        policy::ClientApiKeyId,
    };
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    let ttl = Duration::from_millis(1200);
    repository
        .admit_client_request(&admission_request("req_renewal", "key", ttl))
        .await
        .unwrap();
    let cancellation = CancellationToken::new();
    let guard = repository.maintain(
        &ClientApiKeyId::new("key").unwrap(),
        &ModelRequestId::new("req_renewal").unwrap(),
        ttl,
        cancellation.clone(),
    );
    cancellation.cancel(); // cancellation still needs asynchronous settlement, which owns this guard
    tokio::time::sleep(Duration::from_millis(1800)).await;
    assert_eq!(repository.active_count("key").await.unwrap(), 1);
    let keys = namespace_keys(&mut connection, &namespace).await;
    assert_eq!(
        zcard(&mut connection, key_with_suffix(&keys, ":requests")).await,
        1
    );
    drop(guard);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(repository.active_count("key").await.unwrap(), 0);
    delete_namespace_keys(&mut connection, &namespace).await;
}

#[tokio::test]
async fn renewal_cancels_execution_on_missing_slot_or_redis_error() {
    use gateway_core::{
        engine::{ModelRequestId, admission::ClientAdmissionPort},
        lifecycle::CancellationToken,
        policy::ClientApiKeyId,
    };
    let Some((repository, mut connection, namespace)) = repository().await else {
        return;
    };
    for wrong_type in [false, true] {
        repository
            .admit_client_request(&admission_request(
                "req_renewal",
                "key",
                Duration::from_secs(30),
            ))
            .await
            .unwrap();
        let keys = namespace_keys(&mut connection, &namespace).await;
        repository
            .release_client_request("key", "req_renewal")
            .await
            .unwrap();
        if wrong_type {
            redis::cmd("SET")
                .arg(key_with_suffix(&keys, ":active"))
                .arg("invalid type")
                .query_async::<()>(&mut connection)
                .await
                .unwrap();
        }
        let cancellation = CancellationToken::new();
        let guard = repository.maintain(
            &ClientApiKeyId::new("key").unwrap(),
            &ModelRequestId::new("req_renewal").unwrap(),
            Duration::from_millis(300),
            cancellation.clone(),
        );
        tokio::time::timeout(Duration::from_secs(3), cancellation.cancelled())
            .await
            .expect("lost slot must cancel execution");
        drop(guard);
        delete_namespace_keys(&mut connection, &namespace).await;
    }
}
