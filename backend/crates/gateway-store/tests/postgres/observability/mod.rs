use futures::TryStreamExt;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime},
};

use chrono::{TimeDelta, Utc};
use futures::future::BoxFuture;
use gateway_admin::{
    model::{PageSize, observability as admin_observability},
    ports::store::ObservabilityStore as AdminObservabilityStore,
};
use gateway_core::{
    account::{CredentialRevision, ProviderAccountId},
    provider_ports::{
        ProviderCooldown, ProviderCooldownPort, ProviderCooldownScope, ProviderScopedCooldown,
        ProviderStoreError,
    },
};
use gateway_store::postgres::{
    DiagnosticDimension, ObservabilityPageSize, ObservabilityRange, ObservabilityRepository,
    OpsErrorFilter, OpsErrorQuery, PgAdminObservabilityStore, PgObservabilityRepository,
    ProviderAccountUsageQuery, UsageRecordFilter, UsageRecordQuery,
};
use sqlx::PgPool;

use super::{
    TestDatabase, admin_observability_store, observability_query_budget, observability_repository,
};

#[test]
fn observability_range_rejects_empty_window() {
    let now = Utc::now();
    assert!(ObservabilityRange::new(now, now).is_err());
}

#[test]
fn observability_range_accepts_full_configured_retention_window() {
    let now = Utc::now();
    let range = ObservabilityRange::new(now - TimeDelta::days(730), now)
        .expect("store range must not truncate configured retention");

    assert_eq!(range.start, now - TimeDelta::days(730));
    assert_eq!(range.end, now);
}

#[test]
fn usage_outcome_filter_should_accept_bounded_unknown_values() {
    assert!(
        UsageRecordFilter {
            outcome: Some("provider_future_state".to_owned()),
            ..UsageRecordFilter::default()
        }
        .validate()
        .is_ok()
    );
    assert!(
        UsageRecordFilter {
            outcome: Some("a".repeat(257)),
            ..UsageRecordFilter::default()
        }
        .validate()
        .is_err()
    );
}

#[test]
fn postgres_observability_adapter_implements_query_port() {
    fn assert_port<T: ObservabilityRepository>() {}
    assert_port::<PgObservabilityRepository>();
}

#[test]
fn postgres_admin_observability_adapter_implements_terminal_port() {
    fn assert_port<T: AdminObservabilityStore>() {}
    assert_port::<PgAdminObservabilityStore>();
}

#[tokio::test]
async fn usage_turn_state_round_trips_response_metadata_and_preserves_missing_values() {
    let Some(database) = TestDatabase::create("usage_turn_state").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now).await.unwrap();
    let repository = observability_repository(&database.pool);
    let query = || UsageRecordQuery {
        range: ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
            .unwrap(),
        filter: UsageRecordFilter {
            request_id: Some("req_observe_success".to_owned()),
            ..UsageRecordFilter::default()
        },
        current_page: 1,
        page_size: ObservabilityPageSize::new(10).unwrap(),
    };
    let token = format!("gAAAA{}", "b".repeat(307));
    for (expected, source) in [
        (None, None),
        (Some(token.as_str()), None),
        (Some(token.as_str()), Some("response")),
        (Some(token.as_str()), Some("request")),
    ] {
        sqlx::query(
            "update model_requests set provider_observation_json = $1
             where id = 'req_observe_success'",
        )
        .bind(sqlx::types::Json(
            serde_json::json!({ "turnState": expected, "turnStateSource": source }),
        ))
        .execute(&database.pool)
        .await
        .unwrap();
        let records = repository.list_usage_records(query()).await.unwrap();
        assert_eq!(records.items.len(), 1);
        assert_eq!(records.items[0].turn_state.as_deref(), expected);
        assert_eq!(records.items[0].turn_state_source.as_deref(), source);
        let detail = repository
            .usage_record_detail("req_observe_success", None)
            .await
            .unwrap();
        let metadata: serde_json::Value =
            serde_json::from_str(detail.request.provider_metadata_json.as_deref().unwrap())
                .unwrap();
        assert_eq!(metadata["turnState"].as_str(), expected);
        assert_eq!(metadata["turnStateSource"].as_str(), source);
    }
    database.close().await;
}

#[tokio::test]
async fn observability_preserves_and_filters_opaque_response_ids() {
    let Some(database) = TestDatabase::create("observability_opaque_response_id").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let response_id = format!("resp_{}\0opaque", "x".repeat(4_096));
    sqlx::query(
        "update model_requests
         set client_response_id = $1, upstream_response_id = $1
         where id = 'req_observe_success'",
    )
    .bind(response_id.as_bytes().to_vec())
    .execute(&database.pool)
    .await
    .expect("persist opaque response IDs");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");
    let repository = observability_repository(&database.pool);

    let records = repository
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter {
                response_id: Some(response_id.clone()),
                ..UsageRecordFilter::default()
            },
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("filter opaque response ID");
    assert_eq!(records.total, 1);
    assert_eq!(records.items[0].id, "req_observe_success");
    let detail = repository
        .usage_record_detail("req_observe_success", None)
        .await
        .expect("usage detail with opaque response IDs");
    assert_eq!(
        detail.request.client_response_id.as_deref(),
        Some(response_id.as_str())
    );
    assert_eq!(
        detail.request.upstream_response_id.as_deref(),
        Some(response_id.as_str())
    );

    database.close().await;
}

#[tokio::test]
async fn user_ranking_selects_top_token_users_before_limit() {
    let Some(database) = TestDatabase::create("user_ranking_tokens").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now).await.unwrap();
    sqlx::query(
        "insert into users
         select (jsonb_populate_record(null::users, to_jsonb(u) ||
           jsonb_build_object('id', 'rank_' || n, 'username', 'rank_' || n))).*
         from users u cross join generate_series(1, 101) n where u.id = 'test-owner'",
    )
    .execute(&database.pool)
    .await
    .unwrap();
    sqlx::query(
        "insert into model_requests (
           id, user_id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id, provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, attempt_count,
           upstream_send_state, downstream_committed_at, outcome, client_status_code,
           input_tokens, output_tokens, total_tokens, cost_source, latency_ms,
           started_at, deadline_at, completed_at, routing_scope,
           routing_group_refs, routing_group_names_snapshot
         )
         select 'rank_req_' || n || '_' || r, 'rank_' || n,
           client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id, provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, attempt_count,
           upstream_send_state, downstream_committed_at, outcome, client_status_code,
           case when n = 101 then 1000000 else n end, 0,
           case when n = 101 then 1000000 else n end, 'unavailable', latency_ms,
           started_at, deadline_at, completed_at, routing_scope,
           routing_group_refs, routing_group_names_snapshot
         from model_requests mr cross join generate_series(1, 101) n
           cross join generate_series(1, 2) r
         where mr.id = 'req_observe_success' and (n < 101 or r = 1)",
    )
    .execute(&database.pool)
    .await
    .unwrap();
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    let ranking = observability_repository(&database.pool)
        .usage_diagnostics(
            range,
            UsageRecordFilter::default(),
            DiagnosticDimension::User,
        )
        .await
        .unwrap();
    assert_eq!(ranking.len(), 100);
    assert_eq!(ranking[0].key, "rank_101");
    assert_eq!(ranking[0].request_count, 1);
    assert_eq!(ranking[0].total_tokens, 1_000_000);
    assert!(!ranking.iter().any(|item| item.key == "rank_1"));
    assert!(
        ranking
            .windows(2)
            .all(|pair| pair[0].total_tokens >= pair[1].total_tokens)
    );
    database.close().await;
}

#[tokio::test]
async fn usage_user_identity_survives_key_and_user_deletion() {
    let Some(database) = TestDatabase::create("usage_user_identity").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now).await.unwrap();
    sqlx::query("update users set username = 'history@example.invalid', display_name = 'History' where id = 'test-owner'")
        .execute(&database.pool).await.unwrap();
    sqlx::query(
        "update model_requests set user_id = 'test-owner' where id = 'req_observe_success'",
    )
    .execute(&database.pool)
    .await
    .unwrap();
    let store = admin_observability_store(&database.pool);
    let query = || admin_observability::UsageQuery {
        range: admin_observability::TimeRange {
            start: now - TimeDelta::hours(1),
            end: now + TimeDelta::hours(1),
        },
        filter: admin_observability::UsageFilter::default(),
        current_page: 1,
        page_size: PageSize::new(10).unwrap(),
    };
    // Ownership comes from the retained request fact, never from a live key lookup.
    sqlx::query("delete from client_api_keys where owner_user_id = 'test-owner'")
        .execute(&database.pool)
        .await
        .unwrap();
    sqlx::query("update users set enabled = false, deleted_at = now() where id = 'test-owner'")
        .execute(&database.pool)
        .await
        .unwrap();
    let page = store.list_usage_records(query()).await.unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].user_id.as_deref(), Some("test-owner"));
    assert_eq!(
        page.items[0].user_email.as_deref(),
        Some("history@example.invalid")
    );
    assert_eq!(page.items[0].username.as_deref(), Some("History"));
    sqlx::query("update users set display_name = '' where id = 'test-owner'")
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(
        store.list_usage_records(query()).await.unwrap().items[0]
            .username
            .is_none()
    );
    sqlx::query("update model_requests set user_id = null where id = 'req_observe_success'")
        .execute(&database.pool)
        .await
        .unwrap();
    let page = store.list_usage_records(query()).await.unwrap();
    assert_eq!(
        page.total, 1,
        "unassociated historical requests must not disappear"
    );
    assert!(page.items[0].user_id.is_none());
    assert!(page.items[0].user_email.is_none());
    database.close().await;
}

#[tokio::test]
async fn usage_page_should_always_return_total() {
    let Some(database) = TestDatabase::create("usage_page_with_total").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    let page = observability_repository(&database.pool)
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter::default(),
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("usage page with total");

    assert_eq!(page.total, 1);
    assert_eq!(page.current_page, 1);
    assert_eq!(page.page_size, 10);
    database.close().await;
}

#[tokio::test]
async fn usage_search_should_match_literal_prefix_instead_of_substring() {
    let Some(database) = TestDatabase::create("usage_literal_prefix_search").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    let page = observability_repository(&database.pool)
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter {
                search: Some("observe_success".to_owned()),
                ..UsageRecordFilter::default()
            },
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("usage substring search");

    assert_eq!(page.total, 0);
    database.close().await;
}

#[tokio::test]
async fn usage_search_should_match_account_email_and_name_prefixes() {
    let Some(database) = TestDatabase::create("usage_account_prefix").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    for search in ["account@example.invalid", "account@", "primary", "pri"] {
        assert_usage_search_ids(&database.pool, range, search, &["req_observe_success"]).await;
    }
    for search in ["count@example.invalid", "rimary", "missing@example.invalid"] {
        assert_usage_search_ids(&database.pool, range, search, &[]).await;
    }

    sqlx::query("update model_requests set provider_account_email_snapshot = null")
        .execute(&database.pool)
        .await
        .expect("clear account email snapshots");
    assert_usage_search_ids(&database.pool, range, "primary", &["req_observe_success"]).await;
    assert_usage_search_ids(&database.pool, range, "account@", &[]).await;

    sqlx::query("update model_requests set provider_account_name_snapshot = null")
        .execute(&database.pool)
        .await
        .expect("clear account name snapshots");
    assert_usage_search_ids(
        &database.pool,
        range,
        "acct_observe",
        &["req_observe_success"],
    )
    .await;
    database.close().await;
}

#[tokio::test]
async fn usage_search_should_preserve_account_snapshots_after_account_changes() {
    let Some(database) = TestDatabase::create("usage_account_history").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    // 搜索与列表都使用请求发生时的快照，不能随当前账号资料变化或删除而改变。
    for mutation in [
        "update provider_accounts set name = 'renamed', email = 'renamed@example.invalid'
         where id = 'acct_observe'",
        "delete from provider_accounts where id = 'acct_observe'",
    ] {
        sqlx::query(mutation)
            .execute(&database.pool)
            .await
            .expect("change current account");
        for search in ["account@example.invalid", "primary"] {
            assert_usage_search_ids(&database.pool, range, search, &["req_observe_success"]).await;
        }
        for search in ["renamed@example.invalid", "renamed"] {
            assert_usage_search_ids(&database.pool, range, search, &[]).await;
        }
    }
    database.close().await;
}

#[tokio::test]
async fn usage_search_should_treat_account_snapshot_wildcards_as_literals() {
    let Some(database) = TestDatabase::create("usage_account_literals").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    sqlx::query(
        "update model_requests
         set provider_account_email_snapshot = $1, provider_account_name_snapshot = $2",
    )
    .bind("account_team%tag@example.invalid")
    .bind(r"primary\ops_100%")
    .execute(&database.pool)
    .await
    .expect("set account snapshots with literal wildcard characters");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    for search in [
        "account_team%tag@example.invalid",
        "account_",
        "account_team%",
        r"primary\",
        r"primary\ops_",
        r"primary\ops_100%",
    ] {
        assert_usage_search_ids(&database.pool, range, search, &["req_observe_success"]).await;
    }
    for search in ["account%", "account_team_", "primary_", r"primary\ops%"] {
        assert_usage_search_ids(&database.pool, range, search, &[]).await;
    }
    database.close().await;
}

async fn assert_usage_search_ids(
    pool: &PgPool,
    range: ObservabilityRange,
    search: &str,
    expected_ids: &[&str],
) {
    let page = observability_repository(pool)
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter {
                search: Some(search.to_owned()),
                ..UsageRecordFilter::default()
            },
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("search usage by account snapshot");

    assert_eq!(
        page.total,
        u64::try_from(expected_ids.len()).expect("expected total"),
        "search: {search}"
    );
    assert_eq!(
        page.items
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        expected_ids,
        "search: {search}"
    );
}

#[tokio::test]
async fn usage_search_must_not_reveal_client_api_key_through_prefix_matching() {
    let Some(database) = TestDatabase::create("usage_client_api_key_search").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let plaintext_key = format!("sk_{}", "K".repeat(43));
    sqlx::query(
        "with fixture_group as (
           insert into account_groups(id, name, color, created_at, updated_at) values ('grp_ffffffffffffffffffffffffffffffff','Fixture group','#64748BFF',now(),now()) on conflict do nothing
         ), fixture_key as (
           insert into client_api_keys (owner_user_id, id, name, key, enabled, created_at, updated_at) values ('test-owner', 'key_observe', 'usage search', $1, true, $2, $2) returning id
         ) insert into client_api_key_groups(client_api_key_id, account_group_id, created_at)
           select id, 'grp_ffffffffffffffffffffffffffffffff', now() from fixture_key",
    )
    .bind(&plaintext_key)
    .bind(now)
    .execute(&database.pool)
    .await
    .expect("seed searchable client API key");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    for search in [plaintext_key.as_str(), &plaintext_key[..10]] {
        let page = observability_repository(&database.pool)
            .list_usage_records(UsageRecordQuery {
                range,
                filter: UsageRecordFilter {
                    search: Some(search.to_owned()),
                    ..UsageRecordFilter::default()
                },
                current_page: 1,
                page_size: ObservabilityPageSize::new(10).expect("page size"),
            })
            .await
            .expect("search usage by client API key");

        assert_eq!(page.total, 0);
        assert!(page.items.is_empty());
    }
    database.close().await;
}

#[tokio::test]
async fn ops_search_should_treat_sql_wildcards_as_literals() {
    let Some(database) = TestDatabase::create("ops_literal_wildcard_search").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");

    let page = observability_repository(&database.pool)
        .list_ops_errors(OpsErrorQuery {
            range,
            filter: OpsErrorFilter {
                search: Some("req%".to_owned()),
                ..OpsErrorFilter::default()
            },
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("ops literal wildcard search");

    assert_eq!(page.total, 0);
    database.close().await;
}

#[tokio::test]
async fn ops_should_include_incomplete_upstream_errors() {
    let Some(database) = TestDatabase::create("ops_incomplete_error").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now).await.unwrap();
    let raw_error = r#"{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"Invalid `previous_response_id`."}}"#;
    sqlx::query(
        "update model_requests
            set outcome = 'incomplete', error_kind = 'invalid_request',
                client_transport = 'websocket', upstream_transport = 'websocket',
                downstream_committed_at = completed_at,
                client_status_code = null, upstream_status_code = 400,
                provider_error_code = null, raw_upstream_error = $1
          where id = 'req_observe_failed'",
    )
    .bind(raw_error)
    .execute(&database.pool)
    .await
    .unwrap();
    let page = admin_observability_store(&database.pool)
        .list_ops_errors(admin_observability::OpsErrorQuery {
            range: admin_observability::TimeRange::new(
                now - TimeDelta::hours(1),
                now + TimeDelta::hours(1),
            )
            .unwrap(),
            filter: admin_observability::OpsErrorFilter {
                request_id: Some("req_observe_failed".to_owned()),
                status_code: Some(400),
                ..admin_observability::OpsErrorFilter::default()
            },
            current_page: 1,
            page_size: PageSize::new(10).unwrap(),
        })
        .await
        .expect("incomplete request must be available in admin error troubleshooting");
    let detail = admin_observability_store(&database.pool)
        .usage_record_detail("req_observe_failed", None)
        .await
        .unwrap();
    assert_eq!(
        detail.request.error_origin(),
        admin_observability::UsageErrorOrigin::Upstream
    );
    assert!(detail.request.error_evidence.has_upstream_error);
    assert_eq!(
        detail.attempts.last().unwrap().downstream_committed,
        Some(true)
    );
    database.close().await;

    assert_eq!(page.total, 1);
    assert_eq!(page.items.len(), 1);
    let error = &page.items[0];
    assert_eq!(error.source, "model_request");
    assert_eq!(error.failure_kind, "invalid_request");
    assert_eq!(error.upstream_status_code, Some(400));
    assert_eq!(error.client_status_code, None);
    assert_eq!(error.raw_upstream_error.as_deref(), Some(raw_error));
    assert_eq!(
        error.error_origin(),
        admin_observability::UsageErrorOrigin::Upstream
    );
}

#[tokio::test]
async fn ops_should_select_errors_independently_of_request_outcome() {
    let Some(database) = TestDatabase::create("ops_error_outcomes").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now).await.unwrap();
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    let repository = observability_repository(&database.pool);
    let mut results = Vec::new();
    for (outcome, error_kind, expected_count) in [
        ("incomplete", Some("upstream_unavailable"), 1),
        ("succeeded", Some("upstream_unavailable"), 1),
        ("failed", Some("upstream_unavailable"), 1),
        ("failed", None, 0),
        ("incomplete", None, 0),
        ("cancelled", Some("cancelled"), 0),
        ("incomplete", Some("cancelled"), 0),
        ("failed", Some("cancelled"), 0),
        ("succeeded", None, 0),
    ] {
        sqlx::query(
            "update model_requests set outcome = $1, error_kind = $2
              where id = 'req_observe_success'",
        )
        .bind(outcome)
        .bind(error_kind)
        .execute(&database.pool)
        .await
        .unwrap();
        let page = repository
            .list_ops_errors(OpsErrorQuery {
                range,
                filter: OpsErrorFilter {
                    request_id: Some("req_observe_success".to_owned()),
                    ..OpsErrorFilter::default()
                },
                current_page: 1,
                page_size: ObservabilityPageSize::new(10).unwrap(),
            })
            .await
            .unwrap();
        results.push((outcome, error_kind, expected_count, page));
    }
    database.close().await;

    for (outcome, error_kind, expected_count, page) in results {
        assert_eq!(
            page.total, expected_count,
            "total for outcome={outcome}, error_kind={error_kind:?}"
        );
        assert_eq!(
            page.items.len() as u64,
            expected_count,
            "items for outcome={outcome}, error_kind={error_kind:?}"
        );
        if let Some(error) = page.items.first() {
            assert_eq!(Some(error.failure_kind.as_str()), error_kind);
        }
    }
}

#[tokio::test]
async fn recovered_continuation_failure_should_be_visible_in_ops_but_hidden_from_business_metrics()
{
    let Some(database) = TestDatabase::create("observability_recovered_continuation").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    sqlx::query(
        "update model_requests
            set error_kind = 'continuation_recovery_required',
                continuation_affinity_hash = $2,
                continuation_previous_response_id_hash = $3,
                continuation_requested = true,
                continuation_unavailable_reason = 'reused_connection_lost',
                recovery_request_id = 'req_observe_success', recovered_at = $1,
                recovery_attempt_count = 1, recovery_retry_delay_ms = 4000,
                recovery_total_latency_ms = 8000
          where id = 'req_observe_failed'",
    )
    .bind(now)
    .bind("a".repeat(64))
    .bind("b".repeat(64))
    .execute(&database.pool)
    .await
    .expect("mark continuation failure recovered");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");
    let repository = observability_repository(&database.pool);

    let overview = repository
        .usage_summary(range, UsageRecordFilter::default(), Default::default())
        .await
        .expect("usage summary without recovered intermediates");
    assert_eq!(overview.requests.request_count, 2);
    assert_eq!(overview.requests.failure_count, 0);
    assert_eq!(overview.attempts.attempt_count, 2);
    assert_eq!(overview.attempts.failure_count, 0);
    assert_eq!(overview.providers[0].request_count, 2);
    assert_eq!(overview.providers[0].failure_count, 0);

    let diagnostics = repository
        .usage_diagnostics(
            range,
            UsageRecordFilter::default(),
            DiagnosticDimension::Account,
        )
        .await
        .expect("diagnostics without recovered intermediates");
    assert_eq!(diagnostics[0].request_count, 2);
    assert_eq!(diagnostics[0].failure_count, 0);

    let errors = repository
        .list_ops_errors(OpsErrorQuery {
            range,
            filter: OpsErrorFilter::default(),
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("ops errors retain recovered failures");
    assert_eq!(errors.total, 2);
    assert!(errors.items.iter().all(|error| {
        error.recovery_request_id.as_deref() == Some("req_observe_success")
            && error.recovered_at.is_some()
            && error.recovery_attempt_count == 1
    }));

    let retained: (String, Option<String>) = sqlx::query_as(
        "select outcome, recovery_request_id
           from model_requests where id = 'req_observe_failed'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load retained recovery audit row");
    assert_eq!(
        retained,
        ("failed".to_owned(), Some("req_observe_success".to_owned()))
    );
    database.close().await;
}

#[tokio::test]
async fn dashboard_account_metrics_should_partition_account_statuses() {
    let Some(database) = TestDatabase::create("dashboard_account_metrics").await else {
        return;
    };
    let now = Utc::now();
    sqlx::query(
        "insert into provider_accounts (
           id, provider_kind, name, upstream_user_id, authentication_kind,
           provider_credentials_json, credential_revision, has_refresh_token,
           access_token_expires_at, enabled, credential_state,
           quota_access_state, quota_evidence, quota_access_observed_at,
           credential_observed_at, created_at, updated_at
         ) values
           ('acct_available', 'openai', 'available', 'user-available', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'ready', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_expired', 'openai', 'expired', 'user-expired', 'oauth',
            '{}'::jsonb, 1, false, $1 - interval '1 day', true, 'ready', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_rate_cooldown', 'openai', 'rate-cooldown', 'user-rate-cooldown', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'ready', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_usage_limit', 'xai', 'usage-limit', 'user-usage-limit', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'ready', 'exhausted', 'usage_limit_reached', $1,
            $1, $1, $1),
           ('acct_banned', 'xai', 'banned', 'user-banned', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'banned', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_disabled', 'xai', 'disabled', 'user-disabled', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', false, 'ready', 'allowed', null, $1,
            $1, $1, $1)",
    )
    .bind(now)
    .execute(&database.pool)
    .await
    .expect("seed account metric states");
    let repository = observability_repository(&database.pool);
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("dashboard range");

    let metrics = repository
        .dashboard_summary(range, now)
        .await
        .expect("dashboard summary")
        .provider_accounts;

    assert_eq!(
        (
            metrics.total,
            metrics.normal,
            metrics.quota_exhausted,
            metrics.rate_limited,
            metrics.disabled,
            metrics.error,
        ),
        (6, 2, 1, 0, 1, 2),
    );
    assert_eq!(
        metrics.total,
        metrics.normal
            + metrics.quota_exhausted
            + metrics.rate_limited
            + metrics.disabled
            + metrics.error
    );
    database.close().await;
}

#[tokio::test]
async fn dashboard_account_metrics_with_cooldowns_should_only_reclassify_eligible_accounts() {
    let Some(database) = TestDatabase::create("dashboard_account_metrics_cooldowns").await else {
        return;
    };
    let now = Utc::now();
    sqlx::query(
        "insert into provider_accounts (
           id, provider_kind, name, upstream_user_id, authentication_kind,
           provider_credentials_json, credential_revision, has_refresh_token,
           access_token_expires_at, enabled, credential_state,
           quota_access_state, quota_evidence, quota_access_observed_at,
           credential_observed_at, created_at, updated_at
         ) values
           ('acct_metrics_active', 'openai', 'active', 'user-active', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'ready', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_metrics_active_cooling', 'openai', 'active-cooling', 'user-active-cooling', 'oauth',
            '{}'::jsonb, 2, false, $1 + interval '1 day', true, 'ready', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_metrics_ready_quota', 'openai', 'ready-quota', 'user-ready-quota', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'ready', 'exhausted', 'provider_denied', $1,
            $1, $1, $1),
           ('acct_metrics_cooling', 'openai', 'cooling', 'user-cooling', 'oauth',
            '{}'::jsonb, 3, false, $1 + interval '1 day', true, 'ready', 'exhausted', 'provider_denied', $1,
            $1, $1, $1),
           ('acct_metrics_stale_cooldown', 'openai', 'stale-cooldown', 'user-stale-cooldown', 'oauth',
            '{}'::jsonb, 4, false, $1 + interval '1 day', true, 'ready', 'allowed', null, $1,
            $1, $1, $1),
           ('acct_metrics_persistent_quota', 'openai', 'persistent-quota', 'user-persistent-quota', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', true, 'ready', 'exhausted', 'provider_denied', $1,
            $1, $1, $1),
           ('acct_metrics_expired', 'openai', 'expired', 'user-expired', 'oauth',
            '{}'::jsonb, 5, false, $1 - interval '1 second', true, 'ready', 'exhausted', 'provider_denied', $1,
            $1, $1, $1),
           ('acct_metrics_unknown', 'openai', 'unknown', 'user-unknown', 'oauth',
            '{}'::jsonb, 6, false, $1 + interval '1 day', true, 'unknown', 'unknown', null, null,
            $1, $1, $1),
           ('acct_metrics_disabled', 'openai', 'disabled', 'user-disabled', 'oauth',
            '{}'::jsonb, 1, false, $1 + interval '1 day', false, 'ready', 'allowed', null, $1,
            $1, $1, $1)",
    )
    .bind(now)
    .execute(&database.pool)
    .await
    .expect("seed cooldown account metric states");
    let cooldowns = StaticCooldowns::new([
        test_cooldown("acct_metrics_active_cooling", 2),
        test_cooldown("acct_metrics_cooling", 3),
        test_cooldown("acct_metrics_expired", 5),
        test_cooldown("acct_metrics_unknown", 6),
        test_cooldown("acct_metrics_stale_cooldown", 3),
    ]);
    let repository = PgObservabilityRepository::new(
        database.pool.clone(),
        Some(Arc::new(cooldowns)),
        observability_query_budget(),
    );
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("dashboard range");

    let metrics = repository
        .dashboard_summary(range, now)
        .await
        .expect("dashboard summary")
        .provider_accounts;

    assert_eq!(
        (
            metrics.total,
            metrics.normal,
            metrics.rate_limited,
            metrics.quota_exhausted,
            metrics.disabled,
            metrics.error,
        ),
        (9, 1, 2, 3, 1, 2),
    );
    assert_eq!(
        metrics.total,
        metrics.normal
            + metrics.rate_limited
            + metrics.quota_exhausted
            + metrics.disabled
            + metrics.error
    );
    database.close().await;
}

struct StaticCooldowns {
    cooldowns: BTreeMap<ProviderAccountId, ProviderCooldown>,
}

impl StaticCooldowns {
    fn new(cooldowns: impl IntoIterator<Item = ProviderCooldown>) -> Self {
        Self {
            cooldowns: cooldowns
                .into_iter()
                .map(|cooldown| (cooldown.account_id().clone(), cooldown))
                .collect(),
        }
    }
}

impl ProviderCooldownPort for StaticCooldowns {
    fn put_if_later(
        &self,
        _cooldown: ProviderCooldown,
    ) -> BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn read<'a>(
        &'a self,
        account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<Option<ProviderCooldown>, ProviderStoreError>> {
        Box::pin(async move { Ok(self.cooldowns.get(account_id).cloned()) })
    }

    fn read_many<'a>(
        &'a self,
        accounts: &'a [ProviderAccountId],
    ) -> futures::future::BoxFuture<'a, Vec<Result<Option<ProviderCooldown>, ProviderStoreError>>>
    {
        Box::pin(async move {
            let mut results = Vec::new();
            for account in accounts {
                results.push(self.read(account).await);
            }
            results
        })
    }

    fn clear<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _through_revision: CredentialRevision,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn put_scoped_if_later(
        &self,
        _cooldown: ProviderScopedCooldown,
    ) -> BoxFuture<'_, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn read_scoped<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _scope: &'a ProviderCooldownScope,
    ) -> BoxFuture<'a, Result<Option<ProviderScopedCooldown>, ProviderStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn clear_scoped<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
        _scope: &'a ProviderCooldownScope,
        _through_revision: CredentialRevision,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn clear_all<'a>(
        &'a self,
        _account_id: &'a ProviderAccountId,
    ) -> BoxFuture<'a, Result<bool, ProviderStoreError>> {
        Box::pin(async { Ok(false) })
    }
}

fn test_cooldown(account_id: &str, revision: u64) -> ProviderCooldown {
    ProviderCooldown::new(
        ProviderAccountId::new(account_id).expect("test account ID"),
        CredentialRevision::new(revision).expect("test revision"),
        SystemTime::now() + Duration::from_secs(60),
    )
}

#[tokio::test]
async fn calculated_usage_billing_facts_keep_only_completed_calculated_costs() {
    let Some(database) = TestDatabase::create("calculated_usage_billing_facts").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    seed_calculated_billing_facts(&database.pool, now)
        .await
        .expect("seed calculated billing facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");
    let repository = observability_repository(&database.pool);

    let facts = repository
        .usage_calculated_billing_facts(range, UsageRecordFilter::default())
        .try_collect::<Vec<_>>()
        .await
        .expect("calculated usage billing facts");
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].provider_kind, "openai");
    assert_eq!(facts[0].upstream_model_id, "gpt-5.5");
    assert_eq!(facts[0].input_tokens, Some(800));
    assert_eq!(facts[0].output_tokens, Some(200));
    assert_eq!(facts[0].service_tier.as_deref(), Some("priority"));
    assert_eq!(facts[0].total.amount.as_str(), "1.25");

    let store = admin_observability_store(&database.pool);
    let facts = store
        .usage_calculated_billing_facts(
            admin_observability::TimeRange::new(range.start, range.end)
                .expect("admin observability range"),
            admin_observability::UsageFilter::default(),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("admin calculated usage billing facts");
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].service_tier.as_deref(), Some("priority"));
    assert_eq!(facts[0].total.amount.as_str(), "1.25");

    database.close().await;
}

#[tokio::test]
async fn admin_observability_adapter_preserves_utc_queries_metrics_costs_and_details() {
    let Some(database) = TestDatabase::create("admin_observability").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range =
        admin_observability::TimeRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
            .expect("admin observability range");
    let store = admin_observability_store(&database.pool);

    let dashboard = store
        .dashboard_summary(range, now)
        .await
        .expect("admin dashboard summary");
    assert_eq!(dashboard.range, range);
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.request_count)
            .sum::<u64>(),
        3
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.first_token_latency_sum_ms)
            .sum::<u64>(),
        120
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.latency_sum_ms)
            .sum::<u64>(),
        900
    );
    assert_eq!(dashboard.provider_accounts.total, 1);
    assert_eq!(dashboard.account_usage[0].request_count, 1);
    assert_eq!(dashboard.account_usage[0].request_buckets.len(), 2);
    assert_eq!(
        dashboard.account_usage[0]
            .request_buckets
            .iter()
            .map(|bucket| bucket.request_count)
            .sum::<u64>(),
        1,
    );
    assert_eq!(dashboard.recent_requests.len(), 1);
    assert_eq!(
        dashboard.recent_requests[0].service_tier.as_deref(),
        Some("priority")
    );
    assert_eq!(dashboard.recent_requests[0].id, "req_observe_success");
    assert_eq!(
        dashboard.recent_requests[0]
            .cost_amount
            .as_ref()
            .expect("dashboard request cost")
            .as_str(),
        "1.25",
    );

    let dashboard_trend = store
        .dashboard_trend(range)
        .await
        .expect("admin dashboard trend");
    assert_eq!(
        dashboard_trend
            .iter()
            .map(|point| point.metrics.request_count)
            .sum::<u64>(),
        3,
    );
    assert_eq!(
        dashboard_trend
            .iter()
            .map(|point| point.metrics.failure_count)
            .sum::<u64>(),
        1,
    );
    assert!(
        dashboard
            .trend
            .iter()
            .chain(&dashboard_trend)
            .all(|point| point.costs.is_empty()),
        "Dashboard 趋势不应触发未展示的成本聚合",
    );

    let trend = store
        .usage_insight_data(
            range,
            admin_observability::UsageFilter {
                outcome: Some(admin_observability::RequestOutcome::Succeeded),
                ..admin_observability::UsageFilter::default()
            },
            Default::default(),
        )
        .await
        .expect("admin usage trend")
        .trend;
    assert_eq!(
        trend
            .iter()
            .map(|point| point.metrics.request_count)
            .sum::<u64>(),
        2,
    );
    assert_eq!(
        trend
            .iter()
            .flat_map(|point| &point.costs)
            .next()
            .expect("trend cost")
            .amount
            .as_str(),
        "1.25",
    );

    let first_page = store
        .list_usage_records(admin_observability::UsageQuery {
            range,
            filter: admin_observability::UsageFilter::default(),
            current_page: 1,
            page_size: PageSize::new(1).expect("page size"),
        })
        .await
        .expect("first usage page");
    assert_eq!(first_page.total, 1);
    assert_eq!(first_page.items.len(), 1);
    assert_eq!(first_page.current_page, 1);
    assert_eq!(first_page.page_size, 1);
    assert_eq!(
        first_page.items[0].service_tier.as_deref(),
        Some("priority")
    );

    let deep_page = store
        .list_usage_records(admin_observability::UsageQuery {
            range,
            filter: admin_observability::UsageFilter::default(),
            current_page: 129,
            page_size: PageSize::new(1).expect("page size"),
        })
        .await
        .expect("direct deep usage page");
    assert_eq!(deep_page.current_page, 129);
    assert_eq!(deep_page.page_size, 1);
    assert_eq!(deep_page.total, 1);
    assert!(deep_page.items.is_empty());

    let filtered = store
        .list_usage_records(admin_observability::UsageQuery {
            range,
            filter: admin_observability::UsageFilter {
                include_failures: false,
                account_search: None,
                user_id: None,
                group_id: Some("grp_history".into()),
                client_transport: Some("http_sse".into()),
                owner_user_id: None,

                client_api_key_ref: Some("key_observe".to_owned()),
                request_id: Some("req_observe_success".to_owned()),
                provider_account_ref: Some("acct_observe".to_owned()),
                operation: Some("responses".to_owned()),
                provider_kind: Some("openai".to_owned()),
                model: Some("upstream-model".to_owned()),
                outcome: Some(admin_observability::RequestOutcome::Succeeded),
                status_code: Some(200),
                transport: Some("http_sse".to_owned()),
                attempt_index: Some(1),
                response_id: Some("resp_observe_success".to_owned()),
                upstream_request_id: Some("upstream_req_success".to_owned()),
                search: Some("req_observe_success".to_owned()),
            },
            current_page: 1,
            page_size: PageSize::new(10).expect("page size"),
        })
        .await
        .expect("fully filtered usage page");
    assert_eq!(filtered.total, 1);
    assert_eq!(filtered.items[0].id, "req_observe_success");
    assert_eq!(filtered.items[0].service_tier.as_deref(), Some("priority"));

    let other_outcome = store
        .list_usage_records(admin_observability::UsageQuery {
            range,
            filter: admin_observability::UsageFilter {
                outcome: Some(
                    admin_observability::RequestOutcome::new("provider_future_state")
                        .expect("bounded other outcome"),
                ),
                ..admin_observability::UsageFilter::default()
            },
            current_page: 1,
            page_size: PageSize::new(10).expect("page size"),
        })
        .await
        .expect("other outcome filter should reach PostgreSQL");
    assert_eq!(other_outcome.total, 0);
    assert!(other_outcome.items.is_empty());

    let detail = store
        .usage_record_detail("req_observe_success", None)
        .await
        .expect("admin usage detail");
    assert_eq!(
        detail.request.outcome,
        admin_observability::RequestOutcome::Succeeded
    );
    assert_eq!(detail.request.service_tier.as_deref(), Some("priority"));
    assert_eq!(detail.request.routing_scope, "groups");
    assert_eq!(detail.request.routing_group_refs, ["grp_history"]);
    assert_eq!(
        detail.request.routing_group_names_snapshot,
        ["Historical group"]
    );
    assert_eq!(
        detail.request.upstream_request_id.as_deref(),
        Some("upstream_req_success")
    );
    assert_eq!(detail.attempts.len(), 1);
    assert_eq!(
        detail.attempts[0].outcome,
        admin_observability::RequestOutcome::Succeeded
    );
    assert!(
        store
            .usage_record_detail("req_observe_failed", None)
            .await
            .is_ok()
    );
    assert!(
        store
            .usage_record_detail("req_observe_uncommitted", None)
            .await
            .is_ok()
    );

    let overview = store
        .usage_summary(
            range,
            admin_observability::UsageFilter::default(),
            Default::default(),
        )
        .await
        .expect("admin usage overview");
    assert_eq!(overview.range, range);
    assert_eq!(overview.providers[0].provider_kind, "openai");
    assert_eq!(overview.attempts.costs[0].amount.as_str(), "1.25");

    let diagnostics = store
        .usage_diagnostics(
            range,
            admin_observability::UsageFilter::default(),
            admin_observability::DiagnosticDimension::Account,
        )
        .await
        .expect("admin diagnostics");
    assert_eq!(diagnostics[0].key, "acct_observe");
    assert_eq!(diagnostics[0].name, "primary");
    assert_eq!(diagnostics[0].cost_coverage.provider_reported_count, 1);
    assert_eq!(diagnostics[0].costs[0].amount.as_str(), "1.25");

    let errors = store
        .list_ops_errors(admin_observability::OpsErrorQuery {
            range,
            filter: admin_observability::OpsErrorFilter {
                request_id: Some("req_observe_failed".to_owned()),
                provider_kind: Some("openai".to_owned()),
                provider_account_ref: Some("acct_observe".to_owned()),
                operation: Some("responses".to_owned()),
                model: Some("upstream-model".to_owned()),
                status_code: Some(429),
                search: Some("req_observe_failed".to_owned()),
                ..admin_observability::OpsErrorFilter::default()
            },
            current_page: 1,
            page_size: PageSize::new(10).expect("page size"),
        })
        .await
        .expect("admin ops errors");
    assert_eq!(errors.total, 2);
    assert!(errors.items.iter().all(|item| item.occurred_at <= now));

    let deep_errors = store
        .list_ops_errors(admin_observability::OpsErrorQuery {
            range,
            filter: admin_observability::OpsErrorFilter::default(),
            current_page: 129,
            page_size: PageSize::new(1).expect("page size"),
        })
        .await
        .expect("direct deep ops page");
    assert_eq!(deep_errors.current_page, 129);
    assert_eq!(deep_errors.page_size, 1);
    assert_eq!(deep_errors.total, 2);
    assert!(deep_errors.items.is_empty());

    for filter in [
        admin_observability::OpsErrorFilter {
            client_api_key_ref: Some("missing-key".to_owned()),
            ..admin_observability::OpsErrorFilter::default()
        },
        admin_observability::OpsErrorFilter {
            operation: Some("missing-operation".to_owned()),
            ..admin_observability::OpsErrorFilter::default()
        },
        admin_observability::OpsErrorFilter {
            transport: Some("missing-transport".to_owned()),
            ..admin_observability::OpsErrorFilter::default()
        },
        admin_observability::OpsErrorFilter {
            attempt_index: Some(99),
            ..admin_observability::OpsErrorFilter::default()
        },
        admin_observability::OpsErrorFilter {
            response_id: Some("missing-response".to_owned()),
            ..admin_observability::OpsErrorFilter::default()
        },
        admin_observability::OpsErrorFilter {
            upstream_request_id: Some("missing-upstream-request".to_owned()),
            ..admin_observability::OpsErrorFilter::default()
        },
    ] {
        let page = store
            .list_ops_errors(admin_observability::OpsErrorQuery {
                range,
                filter,
                current_page: 1,
                page_size: PageSize::new(10).expect("page size"),
            })
            .await
            .expect("fully forwarded ops filter");
        assert_eq!(page.total, 0);
    }

    database.close().await;
}

#[tokio::test]
async fn dashboard_summary_totals_include_history_outside_selected_range() {
    let Some(database) = TestDatabase::create("observability_dashboard_totals").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    sqlx::query(
        "update model_requests
         set started_at = $1 - interval '2 hours'
         where id = 'req_observe_success'",
    )
    .bind(now)
    .execute(&database.pool)
    .await
    .expect("move historical request outside selected range");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");
    let repository = observability_repository(&database.pool);

    let dashboard = repository
        .dashboard_summary(range, now)
        .await
        .expect("dashboard summary");
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.request_count)
            .sum::<u64>(),
        2
    );
    assert!(dashboard.account_usage.is_empty());

    let explicit_account_usage = repository
        .provider_account_usage(
            ProviderAccountUsageQuery::for_accounts(range, vec!["acct_observe".to_owned()])
                .expect("account usage query"),
        )
        .await
        .expect("provider account usage");
    assert_eq!(explicit_account_usage.len(), 1);
    assert_eq!(explicit_account_usage[0].request_count, 0);

    assert_eq!(
        (
            dashboard.totals.request_count,
            dashboard.totals.input_tokens,
            dashboard.totals.cached_tokens,
            dashboard.totals.total_tokens,
        ),
        (3, 100, 40, 120),
    );
    assert_eq!(
        dashboard
            .totals
            .billing_usd
            .as_ref()
            .map(|amount| amount.as_str()),
        Some("1.25"),
    );

    database.close().await;
}

#[tokio::test]
async fn observability_queries_preserve_request_account_cost_and_diagnostic_facts() {
    let Some(database) = TestDatabase::create("observability").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&database.pool, now)
        .await
        .expect("seed observability facts");
    let range = ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1))
        .expect("observability range");
    let repository = observability_repository(&database.pool);

    let dashboard = repository
        .dashboard_summary(range, now)
        .await
        .expect("dashboard summary");
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.request_count)
            .sum::<u64>(),
        3
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.success_count)
            .sum::<u64>(),
        2
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.failure_count)
            .sum::<u64>(),
        1
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.caller_error_count)
            .sum::<u64>(),
        0
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.cache_eligible_request_count)
            .sum::<u64>(),
        1
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.cache_hit_request_count)
            .sum::<u64>(),
        1
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .find_map(|point| point.metrics.latency_percentiles.p50_ms)
            .expect("latency p50")
            .as_f64(),
        900.0
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .find_map(|point| point.metrics.latency_percentiles.p95_ms)
            .expect("latency p95")
            .as_f64(),
        900.0
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .find_map(|point| point.metrics.latency_percentiles.p99_ms)
            .expect("latency p99")
            .as_f64(),
        900.0
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .find_map(|point| point.metrics.first_token_latency_percentiles.p50_ms)
            .expect("first token p50")
            .as_f64(),
        120.0
    );
    assert_eq!(dashboard.provider_accounts.total, 1);
    assert_eq!(dashboard.account_usage[0].request_count, 1);
    assert_eq!(dashboard.account_usage[0].request_buckets.len(), 2);
    assert_eq!(
        dashboard.account_usage[0]
            .request_buckets
            .iter()
            .map(|bucket| bucket.request_count)
            .sum::<u64>(),
        1,
    );
    assert_eq!(dashboard.recent_requests.len(), 1);
    assert_eq!(dashboard.recent_requests[0].id, "req_observe_success");
    assert_eq!(
        dashboard.recent_requests[0].service_tier.as_deref(),
        Some("priority")
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.request_count)
            .sum::<u64>(),
        3
    );
    assert_eq!(
        dashboard
            .trend
            .iter()
            .map(|point| point.metrics.failure_count)
            .sum::<u64>(),
        1
    );

    let account_usage = repository
        .provider_account_usage(
            ProviderAccountUsageQuery::for_accounts(range, vec!["acct_observe".to_owned()])
                .expect("account usage query")
                .with_hourly_request_buckets()
                .expect("account request timeline"),
        )
        .await
        .expect("provider account usage");
    assert_eq!(account_usage[0].request_count, 1);
    assert_eq!(account_usage[0].authentication_kind, "oauth");
    assert_eq!(account_usage[0].models[0].request_count, 1);
    assert_eq!(account_usage[0].cost_coverage.provider_reported_count, 1);
    assert_eq!(account_usage[0].cost_coverage.unavailable_count, 0);
    assert_eq!(account_usage[0].costs[0].amount.as_str(), "1.25");
    assert_eq!(
        account_usage[0]
            .request_buckets
            .iter()
            .map(|bucket| bucket.request_count)
            .collect::<Vec<_>>(),
        vec![1, 0],
    );
    assert_eq!(
        (
            account_usage[0].image_input_tokens,
            account_usage[0].image_output_tokens,
            account_usage[0].image_request_count,
            account_usage[0].image_request_failed_count,
            account_usage[0].models[0].image_request_count,
            account_usage[0].models[0].image_request_failed_count,
        ),
        (Some(31), Some(9), 1, 0, 1, 0)
    );

    let usage_page = repository
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter {
                provider_account_ref: Some("acct_observe".to_owned()),
                ..UsageRecordFilter::default()
            },
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("usage records");
    assert_eq!(usage_page.total, 1);
    let successful_image = usage_page
        .items
        .iter()
        .find(|record| record.id == "req_observe_success")
        .expect("successful image usage record");
    assert_eq!(
        (
            successful_image.service_tier.as_deref(),
            successful_image
                .provider_account_authentication_kind
                .as_deref(),
            successful_image.image_input_tokens,
            successful_image.image_output_tokens,
        ),
        (Some("priority"), Some("oauth"), Some(31), Some(9))
    );

    let successful_detail = repository
        .usage_record_detail("req_observe_success", None)
        .await
        .expect("successful usage detail");
    assert_eq!(
        (
            successful_detail.request.websocket_pool.as_deref(),
            successful_detail.request.image_generation_requested,
            successful_detail.request.image_generation_succeeded,
        ),
        (Some("reuse"), true, Some(true))
    );

    assert!(
        repository
            .usage_record_detail("req_observe_failed", None)
            .await
            .is_ok()
    );

    let overview = repository
        .usage_summary(range, UsageRecordFilter::default(), Default::default())
        .await
        .expect("usage summary");
    assert_eq!(overview.attempts.attempt_count, 4);
    assert_eq!(overview.attempts.failure_count, 2);
    assert_eq!(overview.requests.request_count, 3);
    assert_eq!(overview.requests.failure_count, 1);
    assert_eq!(
        (
            overview.providers[0].request_count,
            overview.providers[0].attempt_count,
            overview.providers[0].failure_count,
            overview.providers[0].total_tokens,
        ),
        (3, 4, 1, 120),
    );

    let succeeded = repository
        .usage_summary(
            range,
            UsageRecordFilter {
                outcome: Some("succeeded".to_owned()),
                ..UsageRecordFilter::default()
            },
            Default::default(),
        )
        .await
        .expect("filtered usage summary");
    assert_eq!(succeeded.requests.cache_eligible_request_count, 1);
    assert_eq!(succeeded.requests.cache_hit_request_count, 1);
    assert_eq!(succeeded.requests.cache_hit_request_rate(), Some(1.0));
    assert_eq!(
        succeeded
            .requests
            .latency_percentiles
            .p50_ms
            .expect("filtered p50")
            .as_f64(),
        900.0
    );

    let diagnostics = repository
        .usage_diagnostics(
            range,
            UsageRecordFilter::default(),
            DiagnosticDimension::Account,
        )
        .await
        .expect("usage diagnostics");
    assert_eq!(diagnostics[0].key, "acct_observe");
    assert_eq!(diagnostics[0].name, "primary");
    assert_eq!(diagnostics[0].request_count, 3);
    assert_eq!(diagnostics[0].success_count, 2);
    assert_eq!(diagnostics[0].failure_count, 1);
    assert_eq!(diagnostics[0].retry_count, 1);
    assert_eq!(diagnostics[0].costs[0].amount.as_str(), "1.25");

    let errors = repository
        .list_ops_errors(OpsErrorQuery {
            range,
            filter: OpsErrorFilter::default(),
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).expect("page size"),
        })
        .await
        .expect("ops errors");
    assert_eq!(errors.total, 2);
    let request_error = errors
        .items
        .iter()
        .find(|error| error.source == "model_request")
        .expect("request error");
    assert_eq!(request_error.client_status_code, Some(502));
    assert_eq!(request_error.upstream_status_code, Some(429));
    assert_eq!(request_error.client_ip.as_deref(), Some("203.0.113.9"));
    assert_eq!(
        request_error.user_agent.as_deref(),
        Some("codex-cli/0.144.0")
    );
    assert_eq!(
        request_error.requested_model_id.as_deref(),
        Some("public-model")
    );
    let attempt_error = errors
        .items
        .iter()
        .find(|error| error.source == "ops_event")
        .expect("attempt error");
    assert_eq!(attempt_error.client_status_code, None);
    assert_eq!(attempt_error.upstream_status_code, Some(429));
    assert_eq!(attempt_error.endpoint.as_deref(), Some("/v1/responses"));
    assert_eq!(attempt_error.client_ip.as_deref(), Some("203.0.113.9"));
    assert_eq!(
        attempt_error.user_agent.as_deref(),
        Some("codex-cli/0.144.0")
    );

    database.close().await;
}

async fn seed_observability_facts(
    pool: &PgPool,
    now: chrono::DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into provider_accounts (
           id, provider_kind, name, email, upstream_user_id,
           upstream_account_id, plan_type, authentication_kind,
           provider_credentials_json, credential_revision,
           has_refresh_token, access_token_expires_at, enabled, credential_state,
           credential_observed_at, created_at, updated_at
         ) values (
           'acct_observe', 'openai', 'primary', 'account@example.invalid',
           'user-observe', null, 'pro', 'oauth', '{}'::jsonb, 1, false, $1 + interval '1 day',
           true, 'ready', $1, $1, $1
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    sqlx::query(
        "insert into model_requests (
           id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id,
           provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport,
           provider_account_name_snapshot, provider_account_email_snapshot,
           provider_account_authentication_kind_snapshot,
           attempt_count, upstream_send_state, outcome, client_status_code,
           input_tokens, output_tokens, total_tokens, cost_source, latency_ms,
           started_at, deadline_at, completed_at,
           routing_scope, routing_group_refs, routing_group_names_snapshot
         ) values (
           'req_observe_uncommitted', 'key_observe', 1, 'openai', 'responses', '/v1/responses',
           'http_sse', 'public-model', 'openai', 'acct_observe',
           'acct_observe', 'upstream-model', 'http_sse',
           'primary', 'account@example.invalid', 'oauth',
           1, 'sent', 'succeeded', 200,
           900, 900, 1800, 'unavailable', 650,
           $1 - interval '15 minutes', $1 + interval '10 minutes', $1 - interval '14 minutes',
           'all', '{}'::text[], '[]'::jsonb
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    sqlx::query(
        "insert into model_requests (
           id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id,
           provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, websocket_pool,
           service_tier,
           provider_account_name_snapshot, provider_account_email_snapshot,
           provider_account_authentication_kind_snapshot,
           attempt_count,
           upstream_send_state, downstream_committed_at, outcome, client_status_code,
           upstream_status_code, client_response_id, upstream_request_id, upstream_response_id,
           input_tokens, output_tokens, cached_tokens, cache_write_tokens, reasoning_tokens,
           image_input_tokens, image_output_tokens, total_tokens,
           image_generation_requested, image_generation_succeeded,
           cost_source, cost_amount, cost_currency, first_token_ms, latency_ms,
           started_at, deadline_at, completed_at,
           routing_scope, routing_group_refs, routing_group_names_snapshot
         ) values (
           'req_observe_success', 'key_observe', 1, 'openai', 'responses', '/v1/responses',
           'http_sse', 'public-model', 'openai', 'acct_observe',
           'acct_observe', 'upstream-model',
           'http_sse', 'reuse', 'priority',
           'primary', 'account@example.invalid', 'oauth',
           1, 'sent', $1 - interval '19 minutes', 'succeeded', 200, 200,
           'resp_observe_success', 'upstream_req_success', 'upstream_resp_success',
           100, 20, 40, 3, 5, 31, 9, 120, true, true,
           'provider_reported', 1.25, 'USD', 120, 900,
           $1 - interval '20 minutes', $1 + interval '10 minutes', $1 - interval '19 minutes',
           'groups', array['grp_history'], jsonb_build_array('Historical group')
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    sqlx::query(
        "insert into model_requests (
           id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id, service_tier,
           provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, attempt_count,
           provider_account_name_snapshot, provider_account_email_snapshot,
           provider_account_authentication_kind_snapshot,
           upstream_send_state, outcome, client_status_code, upstream_status_code,
           error_kind, provider_error_code, error_message, retry_after_ms,
           input_tokens, cached_tokens, image_generation_requested,
           image_generation_succeeded, cost_source, latency_ms,
           client_ip, user_agent, reasoning_effort, reasoning_preset,
           request_kind, subagent_kind, compact,
           started_at, deadline_at, completed_at,
           routing_scope, routing_group_refs, routing_group_names_snapshot
         ) values (
           'req_observe_failed', 'key_observe', 1, 'openai', 'responses', '/v1/responses',
           'http_sse', 'public-model', 'priority', 'openai', 'acct_observe',
           'acct_observe', 'upstream-model',
           'http_sse', 2,
           'primary', 'account@example.invalid', 'oauth',
           'sent', 'failed', 502, 429, 'rate_limited', 'rate_limit',
           'upstream limited', 1000, 0, 0, true, false, 'unavailable', 700,
           '203.0.113.9', 'codex-cli/0.144.0', 'medium', null,
           'root', null, false,
           $1 - interval '10 minutes', $1 + interval '20 minutes', $1 - interval '9 minutes',
           'all', '{}'::text[], '[]'::jsonb
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    sqlx::query(
        "insert into ops_events (
           id, model_request_id, attempt_index, level, component, operation,
           provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, failure_kind, status_code,
           provider_account_name_snapshot, provider_account_email_snapshot,
           provider_account_authentication_kind_snapshot,
           provider_error_code, retry_after_ms, latency_ms, message, created_at
         ) values (
           'ops_observe_retry', 'req_observe_failed', 1, 'warning', 'routing', 'responses',
           'openai', 'acct_observe', 'acct_observe',
           'upstream-model', 'rate_limited', 429,
           'primary', 'account@example.invalid', 'oauth',
           'rate_limit', 1000, 300,
           'first account was limited', $1 - interval '9 minutes 30 seconds'
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_calculated_billing_facts(
    pool: &PgPool,
    now: chrono::DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into model_requests (
           id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id, provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, attempt_count,
           provider_account_name_snapshot, provider_account_email_snapshot,
           provider_account_authentication_kind_snapshot,
           upstream_send_state, downstream_committed_at, outcome, client_status_code,
           input_tokens, output_tokens, cached_tokens, cache_write_tokens, total_tokens, service_tier,
           cost_source, cost_amount, cost_currency, started_at, deadline_at, completed_at,
           routing_scope, routing_group_refs, routing_group_names_snapshot
         ) values (
           'req_observe_calculated', 'key_observe', 1, 'openai', 'responses', '/v1/responses',
           'http_sse', 'public-model', 'openai', 'acct_observe', 'acct_observe', 'gpt-5.5',
           'http_sse', 1,
           'primary', 'account@example.invalid', 'oauth',
           'sent', $1 - interval '29 minutes', 'succeeded', 200,
           800, 200, 0, 0, 1000, 'priority', 'calculated', 1.25, 'USD',
           $1 - interval '30 minutes', $1 + interval '10 minutes', $1 - interval '29 minutes',
           'all', '{}'::text[], '[]'::jsonb
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    sqlx::query(
        "insert into model_requests (
           id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id, provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, attempt_count,
           provider_account_name_snapshot, provider_account_email_snapshot,
           provider_account_authentication_kind_snapshot,
           upstream_send_state, outcome, client_status_code, input_tokens, output_tokens,
           total_tokens, cost_source, cost_amount, cost_currency, started_at, deadline_at,
           completed_at, routing_scope, routing_group_refs, routing_group_names_snapshot
         ) values (
           'req_observe_calculated_uncommitted', 'key_observe', 1, 'openai', 'responses',
           '/v1/responses', 'http_sse', 'public-model', 'openai', 'acct_observe',
           'acct_observe', 'gpt-5.5', 'http_sse', 1,
           'primary', 'account@example.invalid', 'oauth',
           'sent', 'succeeded', 200, 800, 200,
           1000, 'calculated', 1.25, 'USD',
           $1 - interval '40 minutes', $1 + interval '10 minutes', $1 - interval '39 minutes',
           'all', '{}'::text[], '[]'::jsonb
         )",
    )
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn personal_usage_is_scoped_for_lists_details_totals_and_trends() {
    let Some(db) = TestDatabase::create("personal_usage").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    seed_calculated_billing_facts(&db.pool, now).await.unwrap();
    sqlx::raw_sql("insert into users(id, username, password_hash, created_at, updated_at) values ('alice','alice','hash',now(),now()), ('bob','bob','hash',now(),now());
        update model_requests set user_id = 'alice' where id = 'req_observe_success';
        update model_requests set user_id = 'bob' where id = 'req_observe_calculated';")
        .execute(&db.pool).await.unwrap();
    let repo = observability_repository(&db.pool);
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    for (owner, expected) in [
        ("alice", "req_observe_success"),
        ("bob", "req_observe_calculated"),
        ("test-owner", ""),
    ] {
        let filter = UsageRecordFilter {
            owner_user_id: Some(owner.into()),
            ..Default::default()
        };
        let count = u64::from(!expected.is_empty());
        let page = repo
            .list_usage_records(UsageRecordQuery {
                range,
                filter: filter.clone(),
                current_page: 1,
                page_size: ObservabilityPageSize::new(10).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(page.total, count);
        if count == 1 {
            assert_eq!(page.items[0].id, expected);
        }
        let totals = repo
            .usage_summary(range, filter.clone(), Default::default())
            .await
            .unwrap();
        assert_eq!(totals.requests.request_count, count);
        let grouped = repo
            .usage_diagnostics(range, filter.clone(), DiagnosticDimension::KeyModel)
            .await
            .unwrap();
        assert_eq!(
            grouped.iter().map(|item| item.request_count).sum::<u64>(),
            count
        );
        for search in ["primary", "account@example.invalid"] {
            let private_search = repo
                .list_usage_records(UsageRecordQuery {
                    range,
                    filter: UsageRecordFilter {
                        search: Some(search.to_owned()),
                        ..filter.clone()
                    },
                    current_page: 1,
                    page_size: ObservabilityPageSize::new(10).unwrap(),
                })
                .await
                .unwrap();
            assert_eq!(
                private_search.total, 0,
                "personal scope must not expose upstream identities by searching"
            );
        }
        let trend = repo
            .usage_insight_data(range, filter, Default::default())
            .await
            .unwrap()
            .trend;
        assert_eq!(
            trend.iter().map(|p| p.metrics.request_count).sum::<u64>(),
            count
        );
    }
    assert!(
        repo.usage_record_detail("req_observe_success", Some("alice"))
            .await
            .is_ok()
    );
    assert!(
        repo.usage_record_detail("req_observe_success", Some("bob"))
            .await
            .is_err()
    );
    assert!(
        repo.usage_record_detail("req_observe_success", None)
            .await
            .is_ok()
    );
    let forged = repo
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter {
                owner_user_id: Some("bob".into()),
                request_id: Some("req_observe_success".into()),
                ..Default::default()
            },
            current_page: 1,
            page_size: ObservabilityPageSize::new(10).unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(forged.total, 0);
    db.close().await;
}

#[tokio::test]
async fn usage_and_ops_search_historical_accounts_and_filter_error_origin_across_pages() {
    use gateway_admin::model::observability::UsageErrorOrigin::{
        Connection, Proxy, Unknown, Upstream,
    };

    let Some(db) = TestDatabase::create("account_search_origin").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    sqlx::query("update model_requests set provider_account_name_snapshot = null, provider_account_email_snapshot = 'archive%_@example.invalid', upstream_status_code = 200, provider_error_code = null, error_kind = 'transport', raw_upstream_error = '{\"error\":{\"type\":\"capacity\"}}' where id = 'req_observe_failed'")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("update ops_events set provider_account_name_snapshot = 'archive%_ agent', provider_account_email_snapshot = null, status_code = null, provider_error_code = null, failure_kind = 'concurrency_queue_timeout', raw_upstream_error = 'legacy non-JSON error' where id = 'ops_observe_retry'")
        .execute(&db.pool)
        .await
        .unwrap();
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    let repo = observability_repository(&db.pool);
    let page_size = ObservabilityPageSize::new(1).unwrap();
    let usage = repo
        .list_usage_records(UsageRecordQuery {
            range,
            filter: UsageRecordFilter {
                include_failures: true,
                account_search: Some("archive%_".into()),
                ..Default::default()
            },
            current_page: 1,
            page_size,
        })
        .await
        .unwrap();
    assert_eq!(usage.total, 1);
    assert_eq!(usage.items[0].id, "req_observe_failed");
    assert_eq!(usage.items[0].outcome, "failed");

    for (origin, current_page, expected_id, expected_total) in [
        (None, 1, Some("req_observe_failed"), 2),
        (None, 2, Some("ops_observe_retry"), 2),
        (Some(Upstream), 1, Some("req_observe_failed"), 1),
        (Some(Upstream), 2, None, 1),
        (Some(Proxy), 1, Some("ops_observe_retry"), 1),
        (Some(Connection), 1, None, 0),
        (Some(Unknown), 1, None, 0),
    ] {
        let response = repo
            .list_ops_errors(OpsErrorQuery {
                range,
                filter: OpsErrorFilter {
                    account_search: Some("archive%_".into()),
                    error_origin: origin,
                    ..Default::default()
                },
                current_page,
                page_size,
            })
            .await
            .unwrap();
        assert_eq!(
            response.total, expected_total,
            "{origin:?}, page {current_page}"
        );
        assert_eq!(
            response
                .items
                .first()
                .map(|record| record.event_id.as_str()),
            expected_id
        );
    }
    db.close().await;
}

#[tokio::test]
async fn request_detail_filters_combine_snapshots_owners_and_client_transport() {
    let Some(db) = TestDatabase::create("request_detail_filters").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    sqlx::raw_sql("insert into users(id,username,password_hash,created_at,updated_at) values ('alice','alice','hash',now(),now()),('bob','bob','hash',now(),now());
        update model_requests set user_id = 'alice', upstream_transport = 'websocket' where id in ('req_observe_success','req_observe_failed');
        update model_requests set routing_scope = 'groups', routing_group_refs = array['grp_history'], routing_group_names_snapshot = jsonb_build_array('Historical group') where id = 'req_observe_failed';")
        .execute(&db.pool).await.unwrap();
    let repo = observability_repository(&db.pool);
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    let base = UsageRecordFilter {
        user_id: Some("alice".into()),
        group_id: Some("grp_history".into()),
        provider_account_ref: Some("acct_observe".into()),
        model: Some("public-model".into()),
        client_transport: Some("http_sse".into()),
        ..Default::default()
    };
    let page = repo
        .list_usage_records(UsageRecordQuery {
            range,
            filter: base.clone(),
            current_page: 1,
            page_size: ObservabilityPageSize::new(1).unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].id, "req_observe_success");
    for filter in [
        UsageRecordFilter {
            group_id: Some("grp_current".into()),
            ..base.clone()
        },
        UsageRecordFilter {
            user_id: Some("bob".into()),
            ..base.clone()
        },
        UsageRecordFilter {
            client_transport: Some("websocket".into()),
            ..base.clone()
        },
        UsageRecordFilter {
            owner_user_id: Some("bob".into()),
            ..base.clone()
        },
    ] {
        let page = repo
            .list_usage_records(UsageRecordQuery {
                range,
                filter,
                current_page: 1,
                page_size: ObservabilityPageSize::new(10).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(page.total, 0);
        assert!(page.items.is_empty());
    }
    let base = OpsErrorFilter {
        user_id: Some("alice".into()),
        group_id: Some("grp_history".into()),
        provider_account_ref: Some("acct_observe".into()),
        model: Some("public-model".into()),
        client_transport: Some("http_sse".into()),
        ..Default::default()
    };
    for (filter, expected) in [
        (base.clone(), 2),
        (
            OpsErrorFilter {
                group_id: Some("grp_current".into()),
                ..base.clone()
            },
            0,
        ),
        (
            OpsErrorFilter {
                user_id: Some("bob".into()),
                ..base.clone()
            },
            0,
        ),
        (
            OpsErrorFilter {
                client_transport: Some("websocket".into()),
                ..base.clone()
            },
            0,
        ),
    ] {
        let page = repo
            .list_ops_errors(OpsErrorQuery {
                range,
                filter,
                current_page: 1,
                page_size: ObservabilityPageSize::new(1).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(page.total, expected);
        assert_eq!(page.items.len(), usize::from(expected > 0));
    }
}

#[tokio::test]
async fn deep_usage_pages_preserve_exact_order_ties_tail_and_owner_group_filters() {
    let Some(db) = TestDatabase::create("deep_usage_pages").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    sqlx::raw_sql(
        "insert into users(id, username, password_hash, created_at, updated_at) values
        ('alice','alice','hash',now(),now()),('bob','bob','hash',now(),now());",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    clone_request_facts(
        &db.pool,
        "req_observe_success",
        1207,
        now,
        "jsonb_build_object('id','page_' || lpad(n::text,5,'0'),
       'user_id',case when n%3=0 then 'bob' else 'alice' end,
       'routing_group_refs',jsonb_build_array(case when n%5=0 then 'other' else 'wanted' end),
       'started_at',$3::timestamptz - (n/11)*interval '1 minute' - interval '1 second',
       'downstream_committed_at',$3::timestamptz - (n/11)*interval '1 minute' - interval '500 milliseconds',
       'completed_at',$3::timestamptz - (n/11)*interval '1 minute',
       'deadline_at',$3::timestamptz - (n/11)*interval '1 minute' + interval '5 minutes')",
    )
    .await;
    let expected: Vec<String> = sqlx::query_scalar(
        "select id from model_requests where user_id='alice'
       and routing_group_refs @> array['wanted'] order by started_at desc,id desc",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let repo = observability_repository(&db.pool);
    let range =
        ObservabilityRange::new(now - TimeDelta::days(1), now + TimeDelta::seconds(1)).unwrap();
    for page in [1, 2, 7, 16, 33, 1000] {
        let result = repo
            .list_usage_records(UsageRecordQuery {
                range,
                filter: UsageRecordFilter {
                    owner_user_id: Some("alice".into()),
                    group_id: Some("wanted".into()),
                    ..Default::default()
                },
                current_page: page,
                page_size: ObservabilityPageSize::new(23).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(result.total, expected.len() as u64);
        let offset = (page as usize - 1) * 23;
        let expected_page =
            &expected[offset.min(expected.len())..(offset + 23).min(expected.len())];
        assert_eq!(
            result
                .items
                .iter()
                .map(|item| item.id.clone())
                .collect::<Vec<_>>(),
            expected_page
        );
        assert!(
            result
                .items
                .iter()
                .all(|item| item.user_id.as_deref() == Some("alice"))
        );
    }
    db.close().await;
}

#[tokio::test]
async fn billing_facts_group_identical_rows_without_merging_price_scope_or_owner() {
    let Some(db) = TestDatabase::create("billing_fact_groups").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    seed_calculated_billing_facts(&db.pool, now).await.unwrap();
    sqlx::raw_sql(
        "insert into users(id, username, password_hash, created_at, updated_at) values
        ('alice','alice','hash',now(),now()),('bob','bob','hash',now(),now());",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    clone_request_facts(
        &db.pool,
        "req_observe_calculated",
        1000,
        now,
        "jsonb_build_object('id','cost_' || n::text,
       'user_id',case when n%2=0 then 'alice' else 'bob' end,
       'billing_multiplier',case when n%4=0 then 2 else 1 end)",
    )
    .await;
    let repo = observability_repository(&db.pool);
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    let facts = repo
        .usage_calculated_billing_facts(
            range,
            UsageRecordFilter {
                owner_user_id: Some("alice".into()),
                ..Default::default()
            },
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(facts.len(), 2);
    assert!(
        facts
            .iter()
            .all(|fact| fact.request_count == 250 && fact.total.amount.as_str() == "1.25")
    );
    let multipliers = facts
        .iter()
        .map(|fact| fact.billing_multiplier.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(multipliers, std::collections::BTreeSet::from(["1", "2"]));
    db.close().await;
}

#[tokio::test]
async fn deep_ops_pages_merge_sources_with_stable_ties_and_user_filter() {
    let Some(db) = TestDatabase::create("deep_ops_pages").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    sqlx::raw_sql(
        "insert into users(id, username, password_hash, created_at, updated_at) values
        ('alice','alice','hash',now(),now()),('bob','bob','hash',now(),now());",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    clone_request_facts(
        &db.pool,
        "req_observe_failed",
        303,
        now,
        "jsonb_build_object('id','err_' || lpad(n::text,5,'0'),
       'user_id',case when n%3=0 then 'bob' else 'alice' end,
       'started_at',$3::timestamptz - (n/9)*interval '1 minute' - interval '1 second',
       'completed_at',$3::timestamptz - (n/9)*interval '1 minute',
       'deadline_at',$3::timestamptz - (n/9)*interval '1 minute' + interval '5 minutes')",
    )
    .await;
    sqlx::query(
        "insert into ops_events select (jsonb_populate_record(null::ops_events,
       to_jsonb(oe) || jsonb_build_object('id','event_' || lpad(n::text,5,'0'),
       'model_request_id','err_' || lpad(n::text,5,'0'),
       'created_at',$1::timestamptz - (n/9)*interval '1 minute'))).*
       from ops_events oe cross join generate_series(1,303) n where oe.id='ops_observe_retry'",
    )
    .bind(now)
    .execute(&db.pool)
    .await
    .unwrap();
    let expected: Vec<String> = sqlx::query_scalar("select stable_id from (
       select 'model_request:'||id as stable_id,completed_at as occurred_at from model_requests where user_id='alice'
       union all select 'ops_event:'||oe.id,oe.created_at from ops_events oe join model_requests mr on mr.id=oe.model_request_id where mr.user_id='alice'
       ) all_errors order by occurred_at desc,stable_id desc").fetch_all(&db.pool).await.unwrap();
    let repo = observability_repository(&db.pool);
    let range =
        ObservabilityRange::new(now - TimeDelta::days(1), now + TimeDelta::seconds(1)).unwrap();
    for page in [1, 2, 9, 24, 25, 1000] {
        let result = repo
            .list_ops_errors(OpsErrorQuery {
                range,
                filter: OpsErrorFilter {
                    user_id: Some("alice".into()),
                    ..Default::default()
                },
                current_page: page,
                page_size: ObservabilityPageSize::new(17).unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(result.total, expected.len() as u64);
        let offset = (page as usize - 1) * 17;
        let actual: Vec<_> = result
            .items
            .iter()
            .map(|item| format!("{}:{}", item.source, item.event_id))
            .collect();
        assert_eq!(
            actual,
            expected[offset.min(expected.len())..(offset + 17).min(expected.len())]
        );
    }
    db.close().await;
}

async fn clone_request_facts(
    pool: &PgPool,
    source: &str,
    count: i32,
    now: chrono::DateTime<Utc>,
    patch: &'static str,
) {
    let columns: Vec<String> = sqlx::query_scalar("select quote_ident(attname) from pg_attribute
        where attrelid='model_requests'::regclass and attnum>0 and not attisdropped and attgenerated=''
        order by attnum").fetch_all(pool).await.unwrap();
    let selected = columns
        .iter()
        .map(|column| format!("(copied).{column}"))
        .collect::<Vec<_>>()
        .join(",");
    let statement = format!("with copies as materialized (
        select jsonb_populate_record(null::model_requests,to_jsonb(mr)||({patch})) as copied
        from model_requests mr cross join generate_series(1,$1) n where mr.id=$2 and $3::timestamptz is not null)
        insert into model_requests ({}) select {selected} from copies",columns.join(","));
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(count)
        .bind(source)
        .bind(now)
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn lightweight_cards_match_full_summary_scopes_and_empty_results() {
    let Some(db) = TestDatabase::create("usage_cards").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    sqlx::query("update model_requests set user_id = 'test-owner'")
        .execute(&db.pool)
        .await
        .unwrap();
    let store = admin_observability_store(&db.pool);
    let range = admin_observability::TimeRange {
        start: now - TimeDelta::hours(1),
        end: now,
    };
    for recovered in [false, true] {
        if recovered {
            sqlx::query("update model_requests set recovered_at = $1, recovery_request_id = 'req_observe_uncommitted', recovery_attempt_count = 1, recovery_retry_delay_ms = 0, recovery_total_latency_ms = 900 where id = 'req_observe_success'")
                .bind(now).execute(&db.pool).await.unwrap();
        }
        for filter in [
            admin_observability::UsageFilter::default(),
            admin_observability::UsageFilter {
                owner_user_id: Some("test-owner".into()),
                ..Default::default()
            },
            admin_observability::UsageFilter {
                owner_user_id: Some("other-owner".into()),
                ..Default::default()
            },
            admin_observability::UsageFilter {
                group_id: Some("grp_history".into()),
                ..Default::default()
            },
            admin_observability::UsageFilter {
                client_api_key_ref: Some("key_observe".into()),
                ..Default::default()
            },
            admin_observability::UsageFilter {
                provider_account_ref: Some("acct_observe".into()),
                model: Some("public-model".into()),
                client_transport: Some("http_sse".into()),
                ..Default::default()
            },
        ] {
            let full = store
                .usage_summary(range, filter.clone(), Default::default())
                .await
                .unwrap();
            let cards = store.usage_card_summary(range, filter).await.unwrap();
            assert_eq!(cards.total_cost_usd, full.total_cost_usd);
            assert_eq!(cards.success_count, full.requests.success_count);
            assert_eq!(cards.input_tokens, full.requests.input_tokens);
            assert_eq!(cards.output_tokens, full.requests.output_tokens);
            assert_eq!(cards.cached_tokens, full.requests.cached_tokens);
            assert_eq!(cards.cache_write_tokens, full.requests.cache_write_tokens);
            assert_eq!(cards.total_tokens, full.requests.total_tokens);
            assert_eq!(
                cards.average_latency_ms,
                (full.requests.latency_count > 0)
                    .then(|| full.requests.latency_sum_ms / full.requests.latency_count)
            );
        }
    }
    db.close().await;
}

mod account_deletion;
mod rollup;

#[tokio::test]
async fn request_concurrency_weights_overlap_and_preserves_filters() {
    let Some(db) = TestDatabase::create("concurrency_timeline").await else {
        return;
    };
    let start = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    seed_observability_facts(&db.pool, start).await.unwrap();
    sqlx::query("update model_requests set requested_model_id='concurrency',started_at=$1-interval '5 minutes',completed_at=$1+interval '20 minutes' where id='req_observe_success'")
        .bind(start).execute(&db.pool).await.unwrap();
    clone_request_facts(&db.pool,"req_observe_success",1,start,
        "jsonb_build_object('id','concurrency-2','started_at',$3+interval '10 minutes','completed_at',$3+interval '25 minutes')").await;
    let range = ObservabilityRange::new(start, start + TimeDelta::minutes(30)).unwrap();
    let repo = observability_repository(&db.pool);
    let filter = UsageRecordFilter {
        model: Some("concurrency".into()),
        ..Default::default()
    };
    let points = repo
        .usage_insight_data(range, filter, Default::default())
        .await
        .unwrap()
        .trend;
    assert_eq!(points.len(), 2);
    assert_eq!(
        (
            points[0].metrics.concurrency_avg_milli,
            points[0].metrics.concurrency_peak
        ),
        (1333, 2)
    );
    assert_eq!(
        (
            points[1].metrics.concurrency_avg_milli,
            points[1].metrics.concurrency_peak
        ),
        (1000, 2)
    );
    // Simultaneous end/start must not create a zero-duration peak of two.
    sqlx::query("update model_requests set started_at=$1,completed_at=$1+interval '15 minutes' where id='req_observe_success'").bind(start).execute(&db.pool).await.unwrap();
    sqlx::query("update model_requests set started_at=$1+interval '15 minutes',deadline_at=$1+interval '30 minutes',completed_at=$1+interval '30 minutes' where id='concurrency-2'").bind(start).execute(&db.pool).await.unwrap();
    let contiguous = repo
        .usage_insight_data(
            range,
            UsageRecordFilter {
                model: Some("concurrency".into()),
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap()
        .trend;
    assert!(
        contiguous
            .iter()
            .all(|p| p.metrics.concurrency_avg_milli == 1000 && p.metrics.concurrency_peak == 1)
    );
    let partial = repo
        .usage_insight_data(
            ObservabilityRange::new(
                start + TimeDelta::minutes(12),
                start + TimeDelta::minutes(22),
            )
            .unwrap(),
            UsageRecordFilter {
                model: Some("concurrency".into()),
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap()
        .trend;
    assert!(
        partial
            .iter()
            .all(|p| p.metrics.concurrency_avg_milli == 1000 && p.metrics.concurrency_peak == 1)
    );
    let empty = repo
        .usage_insight_data(
            range,
            UsageRecordFilter {
                model: Some("missing-model".into()),
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap()
        .trend;
    assert!(
        empty
            .iter()
            .all(|p| p.metrics.concurrency_peak == 0 && p.metrics.concurrency_avg_milli == 0)
    );
}

#[tokio::test]
async fn insight_totals_compute_exact_percentiles_across_uneven_buckets() {
    use gateway_admin::model::observability::{
        UsageInsightSelection as S, UsagePerformanceMetric as M,
    };
    let Some(db) = TestDatabase::create("uneven_metric_buckets").await else {
        return;
    };
    let start = "2026-12-01T00:00:00Z"
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
    seed_observability_facts(&db.pool, start - TimeDelta::hours(1))
        .await
        .unwrap();
    clone_request_facts(&db.pool, "req_observe_success", 100, start,
        "jsonb_build_object('id', 'percentile_'||n, 'started_at',$3+case when n=100 then interval '30 minutes' else interval '0' end,
        'deadline_at',$3+interval '1 hour', 'completed_at',$3+interval '31 minutes',
        'latency_ms',case when n=100 then 10000 else 1000 end)").await;
    let repo = observability_repository(&db.pool);
    let range = ObservabilityRange::new(start, start + TimeDelta::minutes(45)).unwrap();
    let data = repo
        .usage_insight_data(range, Default::default(), S::Performance(M::Total))
        .await
        .unwrap();
    assert_eq!(data.trend.len(), 3);
    assert_eq!(data.requests.request_count, 100);
    assert_eq!(
        data.requests.latency_percentiles.p95_ms.unwrap().as_f64(),
        1000.0
    );
    assert_eq!(data.trend[0].metrics.request_count, 99);
    assert_eq!(data.trend[1].metrics.request_count, 0);
    assert_eq!(data.trend[1].metrics.latency_percentiles.p95_ms, None);
    assert_eq!(
        data.trend[2]
            .metrics
            .latency_percentiles
            .p95_ms
            .unwrap()
            .as_f64(),
        10000.0
    );
    db.close().await;
}

#[tokio::test]
async fn selected_insight_metrics_match_full_results_without_unselected_costs_or_percentiles() {
    use gateway_admin::model::observability::{
        UsageInsightSelection as S, UsagePerformanceMetric as M,
    };
    let Some(db) = TestDatabase::create("selected_insight_metrics").await else {
        return;
    };
    let start = Utc::now() - TimeDelta::hours(1);
    seed_observability_facts(&db.pool, start).await.unwrap();
    let repo = observability_repository(&db.pool);
    let range = ObservabilityRange::new(
        start - TimeDelta::minutes(1),
        start + TimeDelta::minutes(30),
    )
    .unwrap();
    for filter in [
        UsageRecordFilter::default(),
        UsageRecordFilter {
            model: Some("public-model".into()),
            ..Default::default()
        },
        UsageRecordFilter {
            model: Some("absent".into()),
            ..Default::default()
        },
    ] {
        let full = repo
            .usage_summary(range, filter.clone(), S::All)
            .await
            .unwrap();
        let insights = repo
            .usage_insight_data(range, filter.clone(), S::All)
            .await
            .unwrap();
        assert_eq!(insights.requests, full.requests);
        assert_eq!(insights.attempts, full.attempts);
        assert_eq!(insights.providers, full.providers);
        let all_points = insights.trend;
        for selection in [
            S::Health,
            S::Cost,
            S::Performance(M::Total),
            S::Performance(M::FirstToken),
            S::Performance(M::Throughput),
            S::Performance(M::Scheduling),
            S::Performance(M::Concurrency),
        ] {
            let card = repo
                .usage_summary(range, filter.clone(), selection)
                .await
                .unwrap();
            assert_eq!(card.requests.request_count, full.requests.request_count);
            assert_eq!(card.requests.success_count, full.requests.success_count);
            if selection == S::Cost {
                assert_eq!(card.attempts, full.attempts);
                assert_eq!(card.total_cost_usd, full.total_cost_usd);
            } else {
                assert!(card.attempts.costs.is_empty());
            }
            if selection == S::Performance(M::Total) {
                assert_eq!(
                    card.requests.latency_percentiles,
                    full.requests.latency_percentiles
                );
            } else {
                assert_eq!(card.requests.latency_percentiles, Default::default());
            }
            if selection == S::Performance(M::FirstToken) {
                assert_eq!(
                    card.requests.first_token_latency_percentiles,
                    full.requests.first_token_latency_percentiles
                );
            } else {
                assert_eq!(
                    card.requests.first_token_latency_percentiles,
                    Default::default()
                );
            }
            let insights = repo
                .usage_insight_data(range, filter.clone(), selection)
                .await
                .unwrap();
            assert_eq!(insights.requests, card.requests);
            assert_eq!(insights.attempts, card.attempts);
            assert_eq!(insights.providers, card.providers);
            let points = insights.trend;
            assert_eq!(points.len(), all_points.len());
            for (point, full) in points.iter().zip(&all_points) {
                assert_eq!(point.bucket_start, full.bucket_start);
                assert_eq!(point.metrics.total_tokens, full.metrics.total_tokens);
                if selection == S::Cost {
                    assert_eq!(point.costs, full.costs);
                } else {
                    assert!(point.costs.is_empty());
                }
                match selection {
                    S::Performance(M::Throughput) => assert_eq!(
                        point.metrics.output_throughput_p50,
                        full.metrics.output_throughput_p50
                    ),
                    S::Performance(M::Scheduling) => assert_eq!(
                        point.metrics.admission_decision_percentiles,
                        full.metrics.admission_decision_percentiles
                    ),
                    S::Performance(M::Concurrency) => assert_eq!(
                        point.metrics.concurrency_peak,
                        full.metrics.concurrency_peak
                    ),
                    _ => assert_eq!(point.metrics.concurrency_peak, 0),
                }
            }
        }
    }
    db.close().await;
}

#[tokio::test]
async fn account_model_health_counts_failures_without_changing_usage() {
    let Some(db) = TestDatabase::create("model_health").await else {
        return;
    };
    let now = Utc::now();
    seed_observability_facts(&db.pool, now).await.unwrap();
    let repository = observability_repository(&db.pool);
    let range =
        ObservabilityRange::new(now - TimeDelta::hours(1), now + TimeDelta::hours(1)).unwrap();
    for (outcome, status, recovered, expected) in [
        ("failed", 502, false, 3),
        ("incomplete", 502, false, 3),
        ("failed", 400, false, 2),
        ("cancelled", 499, false, 2),
        ("failed", 502, true, 2),
    ] {
        sqlx::query("update model_requests set outcome=$1, client_status_code=$2, recovered_at=case when $3 then now() else null end, recovery_request_id=case when $3 then 'req_observe_success' else null end, recovery_attempt_count=case when $3 then 1 else 0 end, recovery_retry_delay_ms=case when $3 then 0 else null end, recovery_total_latency_ms=case when $3 then 1 else null end where id='req_observe_failed'")
            .bind(outcome).bind(status).bind(recovered).execute(&db.pool).await.unwrap();
        let usage = repository
            .provider_account_usage(
                ProviderAccountUsageQuery::for_accounts(range, vec!["acct_observe".to_owned()])
                    .unwrap(),
            )
            .await
            .unwrap();
        let model = &usage[0].models[0];
        assert_eq!(model.health_request_count, expected);
        assert_eq!(model.success_count, 2);
        assert_eq!(model.request_count, 1);
        assert_eq!(model.total_tokens, Some(120));
        assert_eq!(usage[0].costs[0].amount.as_str(), "1.25");
    }
    sqlx::query("update model_requests set outcome='failed', client_status_code=502, recovered_at=null, recovery_request_id=null, recovery_attempt_count=0, recovery_retry_delay_ms=null, recovery_total_latency_ms=null where id='req_observe_failed';").execute(&db.pool).await.unwrap();
    sqlx::query("delete from model_requests where outcome='succeeded'")
        .execute(&db.pool)
        .await
        .unwrap();
    let usage = repository
        .provider_account_usage(
            ProviderAccountUsageQuery::for_accounts(range, vec!["acct_observe".to_owned()])
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(usage[0].models[0].health_request_count, 1);
    assert_eq!(usage[0].models[0].success_count, 0);
    assert!(usage[0].models[0].last_used_at.is_none());
    db.close().await;
}
