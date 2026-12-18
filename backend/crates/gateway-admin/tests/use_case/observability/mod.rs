mod errors;

use std::{
    str::FromStr as _,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration as StdDuration,
};

use async_trait::async_trait;
use chrono::{DateTime, Duration, Timelike as _, Utc};

use gateway_admin::{
    AdminServices,
    model::{
        MutationContext, PageSize, Revision,
        observability::{
            AccountPoolMetrics, AttemptMetrics, CostCoverage, CurrencyCost, DashboardObservation,
            DashboardRuntimeSlots, DiagnosticDimension, DiagnosticObservation, Granularity,
            HealthStatus, LatencyPercentiles, OpsErrorPage, OpsErrorQuery, PercentileMilliseconds,
            RequestMetricPoint, RequestMetrics, TimeRange, TrendKind, UsageBilling,
            UsageCalculatedBillingFact, UsageDetail, UsageFilter, UsageListRecord, UsageOverview,
            UsagePage, UsageQuery, china_day_start,
        },
        settings::{
            AdminApiKey, AdminApiKeyMutation, ReplaceRuntimeSettings, RotationStrategy,
            RuntimeSettings,
        },
    },
    ports::store::{AdminStoreResult, ObservabilityStore, SettingsStore},
};

#[test]
fn external_observability_range_accepts_exactly_366_days() {
    let end = Utc::now();
    let range = TimeRange::new(end - Duration::days(366), end)
        .expect("366-day external range should be accepted");
    assert_eq!(range.end, end);
}

#[tokio::test]
async fn concurrent_insights_share_work_only_for_the_same_authorized_filter() {
    let range = observation_range(Utc::now());
    let store = Arc::new(FixtureObservabilityStore::new(range));
    let services = observability_services(store.clone()).await;
    let filter = UsageFilter {
        owner_user_id: Some("alice".into()),
        ..Default::default()
    };
    let (summary, insights) = tokio::join!(
        services
            .observability()
            .usage_insights(range, filter.clone(), Default::default()),
        services
            .observability()
            .usage_insights(range, filter.clone(), Default::default())
    );
    summary.unwrap();
    insights.unwrap();
    assert_eq!(store.usage_summary_calls.load(Ordering::Relaxed), 1);
    for filter in [
        UsageFilter {
            owner_user_id: Some("bob".into()),
            ..Default::default()
        },
        UsageFilter {
            client_api_key_ref: Some("other-key".into()),
            ..filter.clone()
        },
    ] {
        services
            .observability()
            .usage_insights(range, filter, Default::default())
            .await
            .unwrap();
    }
    assert_eq!(store.usage_summary_calls.load(Ordering::Relaxed), 3);
    for _ in 0..2 {
        services
            .observability()
            .usage_insights(
                range,
                filter.clone(),
                gateway_admin::model::observability::UsageInsightSelection::Health,
            )
            .await
            .unwrap();
    }
    assert_eq!(store.usage_summary_calls.load(Ordering::Relaxed), 4);
    tokio::time::sleep(StdDuration::from_millis(2100)).await;
    services
        .observability()
        .usage_insights(range, filter, Default::default())
        .await
        .unwrap();
    assert_eq!(store.usage_summary_calls.load(Ordering::Relaxed), 5);
}

#[test]
fn external_observability_range_rejects_over_366_days_and_reversed_range() {
    let end = Utc::now();
    assert!(TimeRange::new(end - Duration::days(367), end).is_err());
    assert!(TimeRange::new(end, end).is_err());
    assert!(TimeRange::new(end + Duration::seconds(1), end).is_err());
}

#[tokio::test]
async fn today_dashboard_loads_yesterday_independently_of_chart_range() {
    let now = Utc::now();
    let start = china_day_start(now);
    let range = TimeRange::new(start, now).unwrap();
    let store = Arc::new(FixtureObservabilityStore::new(range));
    store.replace_trend(vec![health_metric_point(
        start,
        RequestMetrics {
            request_count: 3,
            input_tokens: 100,
            cached_tokens: 20,
            ..Default::default()
        },
    )]);
    store.overview.lock().unwrap().requests = RequestMetrics {
        request_count: 7,
        input_tokens: 200,
        cached_tokens: 100,
        ..Default::default()
    };
    let services = observability_services(store.clone()).await;
    let summary = services
        .observability()
        .dashboard_summary(range, TrendKind::Usage)
        .await
        .unwrap();
    assert_eq!(summary.today.request_count, 3);
    assert_eq!(summary.yesterday.request_count, 7);
    assert_eq!(summary.yesterday.cached_token_rate, 0.5);
    assert_eq!(
        *store.summary_ranges.lock().unwrap(),
        vec![TimeRange {
            start: start - Duration::days(1),
            end: start,
        }]
    );
}

#[tokio::test]
async fn health_timeline_should_keep_exactly_china_day_quarter_hour_slots() {
    let now = Utc::now();
    let day_start = china_day_start(now);
    let current_slot = quarter_hour_start(now);
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    store.replace_trend(vec![
        health_metric_point(
            day_start - Duration::minutes(15),
            RequestMetrics {
                success_count: 100,
                ..RequestMetrics::default()
            },
        ),
        health_metric_point(
            current_slot,
            RequestMetrics {
                success_count: 2,
                ..RequestMetrics::default()
            },
        ),
        health_metric_point(
            current_slot + Duration::minutes(15),
            RequestMetrics {
                success_count: 100,
                ..RequestMetrics::default()
            },
        ),
    ]);
    let services = observability_services(store).await;

    let timeline = services
        .observability()
        .dashboard_summary(observation_range(now), TrendKind::Usage)
        .await
        .expect("dashboard summary")
        .health_timeline;

    assert_eq!(timeline.points.len(), 96);
    assert_eq!(
        timeline.points.first().map(|point| point.bucket_start),
        Some(day_start)
    );
    assert_eq!(
        timeline.points.last().map(|point| point.bucket_start),
        Some(day_start + Duration::minutes(95 * 15))
    );
    assert_eq!(timeline.success_requests, 2);
    assert_eq!(
        timeline
            .points
            .iter()
            .find(|point| point.bucket_start == current_slot)
            .map(|point| point.status),
        Some(HealthStatus::LowSample)
    );
    assert!(timeline.points.iter().all(|point| {
        point.bucket_start <= quarter_hour_start(Utc::now())
            || (point.status == HealthStatus::Future && point.success_requests == 0)
    }));
}

#[tokio::test]
async fn dashboard_summary_should_derive_first_token_average_from_trend() {
    let now = Utc::now();
    let current_slot = quarter_hour_start(now);
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    store.replace_trend(vec![
        health_metric_point(
            current_slot - Duration::minutes(15),
            RequestMetrics {
                first_token_latency_sum_ms: 120,
                first_token_latency_count: 2,
                ..RequestMetrics::default()
            },
        ),
        health_metric_point(
            current_slot,
            RequestMetrics {
                first_token_latency_sum_ms: 180,
                first_token_latency_count: 1,
                ..RequestMetrics::default()
            },
        ),
    ]);
    let services = observability_services(store).await;

    let summary = services
        .observability()
        .dashboard_summary(observation_range(now), TrendKind::Usage)
        .await
        .expect("dashboard summary");

    assert_eq!(summary.average_first_token_latency_ms, Some(100));
}

#[tokio::test]
async fn health_timeline_should_match_legacy_status_precedence_and_thresholds() {
    let now = Utc::now();
    let current_slot = quarter_hour_start(now);
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    let services = observability_services(store.clone()).await;
    let fixtures = [
        (
            RequestMetrics {
                failure_count: 1,
                cancelled_count: 1,
                incomplete_count: 1,
                caller_error_count: 1,
                ..RequestMetrics::default()
            },
            HealthStatus::NoData,
            None,
        ),
        (
            RequestMetrics {
                failure_count: 3,
                ..RequestMetrics::default()
            },
            HealthStatus::Unavailable,
            Some(0.0),
        ),
        (
            RequestMetrics {
                success_count: 1,
                failure_count: 1,
                ..RequestMetrics::default()
            },
            HealthStatus::LowSample,
            Some(50.0),
        ),
        (
            RequestMetrics {
                success_count: 98,
                failure_count: 2,
                ..RequestMetrics::default()
            },
            HealthStatus::Unstable,
            Some(98.0),
        ),
        (
            RequestMetrics {
                success_count: 99,
                failure_count: 1,
                ..RequestMetrics::default()
            },
            HealthStatus::Stable,
            Some(99.0),
        ),
    ];

    for (index, (metrics, expected_status, expected_reliability)) in
        fixtures.into_iter().enumerate()
    {
        store.replace_trend(vec![health_metric_point(current_slot, metrics)]);
        let range_end =
            now + Duration::seconds(i64::try_from(index).expect("fixture index fits i64") * 2);
        let timeline = services
            .observability()
            .dashboard_summary(observation_range(range_end), TrendKind::Usage)
            .await
            .expect("dashboard summary")
            .health_timeline;
        let point = timeline
            .points
            .iter()
            .find(|point| point.bucket_start == current_slot)
            .expect("current health slot");
        assert_eq!(point.status, expected_status);
        assert_eq!(point.reliability_percent, expected_reliability);
    }
}

#[tokio::test]
async fn dashboard_summary_should_project_rebuildable_runtime_slots() {
    let now = Utc::now();
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    store.replace_runtime_slots(Some(DashboardRuntimeSlots {
        inherited_accounts: 2,
        overridden_slots: 5,
        used_slots: Some(2),
    }));
    let services = observability_services(store).await;

    let capacity = services
        .observability()
        .dashboard_summary(observation_range(now), TrendKind::Usage)
        .await
        .expect("dashboard summary")
        .capacity;

    assert_eq!(capacity.total_slots, 7);
    assert_eq!(capacity.used_slots, Some(2));
    assert_eq!(capacity.available_slots, Some(5));
}

#[tokio::test]
async fn dashboard_summary_should_share_one_current_observation_time_across_runtime_facts() {
    let historical_end = Utc::now() - Duration::hours(1);
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(
        historical_end,
    )));
    let services = observability_services(store.clone()).await;

    services
        .observability()
        .dashboard_summary(observation_range(historical_end), TrendKind::Usage)
        .await
        .expect("dashboard summary");

    let (summary_observed_at, slots_observed_at) = store.observed_times();
    assert_eq!(summary_observed_at, slots_observed_at);
    assert!(summary_observed_at.is_some_and(|value| value > historical_end));
}

#[tokio::test]
async fn dashboard_summary_should_coalesce_concurrent_requests_in_one_short_window() {
    let end_bucket = Utc::now().timestamp().div_euclid(2) * 2;
    let first_end = DateTime::from_timestamp(end_bucket, 100_000_000).expect("first end");
    let second_end = DateTime::from_timestamp(end_bucket, 900_000_000).expect("second end");
    let first_range = TimeRange::new(china_day_start(first_end), first_end).expect("first range");
    let second_range =
        TimeRange::new(china_day_start(second_end), second_end).expect("second range");
    let store = Arc::new(FixtureObservabilityStore::new(first_range));
    store.set_dashboard_delay(StdDuration::from_millis(20));
    let services = observability_services(store.clone()).await;
    let observability = services.observability();

    let (first, second) = tokio::join!(
        observability.dashboard_summary(first_range, TrendKind::Usage),
        observability.dashboard_summary(second_range, TrendKind::Errors),
    );

    first.expect("first dashboard summary");
    second.expect("second dashboard summary");
    assert_eq!(store.dashboard_summary_calls(), 1);
}

#[tokio::test]
async fn dashboard_summary_should_reload_after_the_short_window_changes() {
    let end_bucket = Utc::now().timestamp().div_euclid(2) * 2;
    let first_end = DateTime::from_timestamp(end_bucket, 100_000_000).expect("first end");
    let second_end = first_end + Duration::seconds(2);
    let first_range = TimeRange::new(china_day_start(first_end), first_end).expect("first range");
    let second_range =
        TimeRange::new(china_day_start(second_end), second_end).expect("second range");
    let store = Arc::new(FixtureObservabilityStore::new(first_range));
    let services = observability_services(store.clone()).await;
    let observability = services.observability();

    observability
        .dashboard_summary(first_range, TrendKind::Usage)
        .await
        .expect("first dashboard summary");
    observability
        .dashboard_summary(second_range, TrendKind::Usage)
        .await
        .expect("second dashboard summary");

    assert_eq!(store.dashboard_summary_calls(), 2);
}

#[tokio::test]
async fn observability_services_should_calculate_usage_insights_and_diagnostic_shares() {
    let now = Utc::now();
    let range = observation_range(now);
    let store = Arc::new(FixtureObservabilityStore::new(range));
    let metrics = RequestMetrics {
        request_count: 10,
        success_count: 6,
        failure_count: 4,
        caller_error_count: 2,
        input_tokens: 800,
        output_tokens: 200,
        cached_tokens: 400,
        cache_write_tokens: 120,
        total_tokens: 1_000,
        latency_count: 5,
        admission_decision_count: 10,
        admission_decision_percentiles: LatencyPercentiles {
            p50_ms: Some(PercentileMilliseconds::new(2.0).expect("admission P50")),
            p95_ms: Some(PercentileMilliseconds::new(5.0).expect("admission P95")),
            p99_ms: Some(PercentileMilliseconds::new(8.0).expect("admission P99")),
        },
        account_selection_wait_count: 8,
        account_selection_wait_percentiles: LatencyPercentiles {
            p50_ms: Some(PercentileMilliseconds::new(10.0).expect("selection P50")),
            p95_ms: Some(PercentileMilliseconds::new(40.0).expect("selection P95")),
            p99_ms: Some(PercentileMilliseconds::new(70.0).expect("selection P99")),
        },
        output_throughput_p10: Some(40),
        output_throughput_p50: Some(50),
        output_throughput_p90: Some(60),
        capacity_sample_count: 8,
        capacity_utilization_avg_basis_points: Some(6_500),
        capacity_utilization_p95_basis_points: Some(8_000),
        ..RequestMetrics::default()
    };
    store.replace_overview(UsageOverview {
        total_cost_usd: "0".parse().unwrap(),
        range,
        requests: metrics.clone(),
        attempts: AttemptMetrics {
            attempt_count: 12,
            cost_coverage: CostCoverage {
                calculated_count: 10,
                ..CostCoverage::default()
            },
            costs: vec![CurrencyCost {
                currency: "USD".to_owned(),
                amount: gateway_admin::model::observability::DecimalAmount::from_str("1.25")
                    .expect("USD cost"),
            }],
            ..AttemptMetrics::default()
        },
        providers: Vec::new(),
    });
    store.replace_trend(vec![RequestMetricPoint {
        bucket_start: quarter_hour_start(now),
        granularity: Granularity::FifteenMinutes,
        metrics,
        cost_coverage: CostCoverage::default(),
        costs: vec![CurrencyCost {
            currency: "USD".to_owned(),
            amount: gateway_admin::model::observability::DecimalAmount::from_str("0.25")
                .expect("bucket USD cost"),
        }],
    }]);
    store.replace_calculated_billing_facts(vec![UsageCalculatedBillingFact {
        request_count: 1,
        billing_multiplier: "1".parse().unwrap(),
        billing_multiplier_scope: Default::default(),
        breakdown: None,
        bucket_start: quarter_hour_start(now),
        provider_kind: "openai".to_owned(),
        upstream_model_id: "gpt-5.5".to_owned(),
        service_tier: None,
        input_tokens: Some(800),
        output_tokens: Some(200),
        cached_tokens: Some(0),
        cache_write_tokens: Some(0),
        total: CurrencyCost {
            currency: "USD".to_owned(),
            amount: gateway_admin::model::observability::DecimalAmount::from_str("1.25")
                .expect("calculated total"),
        },
    }]);
    store.replace_diagnostics(vec![diagnostic("openai", 3), diagnostic("xai", 1)]);
    let services = observability_services_with_calculated_billing(store).await;

    let insights = services
        .observability()
        .usage_insights(range, UsageFilter::default(), Default::default())
        .await
        .expect("usage insights");
    let diagnostics = services
        .observability()
        .diagnostics(range, UsageFilter::default(), DiagnosticDimension::Provider)
        .await
        .expect("usage diagnostics");

    assert_eq!(insights.health.total_requests, 10);
    assert_eq!(insights.health.failed_requests, 2);
    assert_eq!(insights.health.success_rate, 0.75);
    assert_eq!(insights.health.completion_rate, 1.0);
    assert_eq!(insights.granularity, Granularity::FifteenMinutes);
    assert_eq!(insights.performance.latency_coverage, 0.5);
    assert_eq!(insights.performance.admission_decision_coverage, 1.0);
    assert_eq!(insights.performance.account_selection_wait_coverage, 0.8);
    assert_eq!(insights.performance.capacity_coverage, 0.8);
    assert_eq!(insights.performance.output_throughput_p50, Some(50));
    assert_eq!(insights.cost.tokens_per_request, 100.0);
    assert_eq!(insights.cost.cached_tokens, 400);
    assert_eq!(insights.cost.cache_write_tokens, 120);
    assert_eq!(insights.cost.cached_token_rate, 0.5);
    assert_eq!(insights.cost.points[0].cache_write_tokens, 120);
    assert_eq!(insights.cost.points[0].cached_tokens, 400);
    assert_eq!(insights.cost.points[0].cached_token_rate, 0.5);
    assert_eq!(
        insights
            .cost
            .estimated_cost
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("1.25")
    );
    assert_eq!(
        insights
            .cost
            .cost_per_request
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("0.125")
    );
    assert_eq!(
        insights.cost.points[0]
            .estimated_cost
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("0.25")
    );
    assert_eq!(
        insights
            .cost
            .standard_cost
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("1")
    );
    assert_eq!(
        insights.cost.points[0]
            .standard_cost
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("1")
    );
    assert_eq!(
        insights
            .cost
            .no_cache_cost
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("1.25")
    );
    assert_eq!(
        insights
            .cost
            .tier_premium
            .as_ref()
            .map(gateway_admin::model::observability::DecimalAmount::as_str),
        Some("0.25")
    );
    assert_eq!(diagnostics.items[0].request_share, 0.75);
    assert_eq!(diagnostics.items[1].request_share, 0.25);
    assert!((diagnostics.items[0].impact_score - 0.075).abs() < 1e-9);
}

#[tokio::test]
async fn user_ranking_orders_by_total_tokens_not_requests_or_diagnostic_risk() {
    let now = Utc::now();
    let range = observation_range(now);
    let store = Arc::new(FixtureObservabilityStore::new(range));
    let mut risky = diagnostic("user_risky", 104);
    risky.failure_count = 104;
    risky.non_completion_count = 104;
    risky.retry_count = 104;
    risky.first_token_p95_ms = Some(60_000);
    risky.total_tokens = 10;
    let mut high_tokens = diagnostic("user_high", 1);
    high_tokens.total_tokens = 1_000_000;
    let mut tie_a = diagnostic("user_tie_a", 2);
    tie_a.total_tokens = 42_300;
    store.replace_diagnostics(vec![
        risky,
        diagnostic("user_tie_b", 423),
        high_tokens,
        tie_a,
        diagnostic("user_low", 125),
    ]);
    let services = observability_services_with_calculated_billing(store).await;
    let ranking = services
        .observability()
        .diagnostics(range, UsageFilter::default(), DiagnosticDimension::User)
        .await
        .unwrap();
    assert_eq!(
        ranking
            .items
            .iter()
            .map(|item| item.key.as_str())
            .collect::<Vec<_>>(),
        [
            "user_high",
            "user_tie_a",
            "user_tie_b",
            "user_low",
            "user_risky"
        ]
    );
    let diagnostic = services
        .observability()
        .diagnostics(range, UsageFilter::default(), DiagnosticDimension::Model)
        .await
        .unwrap();
    assert_eq!(
        diagnostic.items[0].key, "user_risky",
        "hotspot diagnostics retain their risk ordering"
    );
}

#[tokio::test]
async fn usage_records_should_tolerate_records_that_fail_billing_enrichment() {
    let now = Utc::now();
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    let invalid_kind = "x".repeat(65);
    store.replace_usage_records(vec![
        total_record(
            "request_invalid_kind",
            Some(&invalid_kind),
            "calculated",
            now,
        ),
        total_record(
            "request_unregistered_kind",
            Some("anthropic"),
            "calculated",
            now,
        ),
        total_record("request_enriched", Some("openai"), "calculated", now),
    ]);
    let services = observability_services_with_calculated_billing(store).await;

    let page = services
        .observability()
        .usage_records(usage_query(now))
        .await
        .expect("one bad record must not fail the whole usage list");

    assert_eq!(page.items.len(), 3);
    assert!(
        matches!(page.items[0].billing, Some(UsageBilling::Total { .. })),
        "invalid Provider kind keeps the stored total"
    );
    assert!(
        matches!(page.items[1].billing, Some(UsageBilling::Total { .. })),
        "unregistered Provider kind keeps the stored total"
    );
    assert!(
        matches!(page.items[2].billing, Some(UsageBilling::Calculated(_))),
        "healthy record is still enriched"
    );
}

#[tokio::test]
async fn usage_records_should_enrich_provider_reported_totals_when_pricing_matches() {
    let now = Utc::now();
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    store.replace_usage_records(vec![total_record(
        "request_provider_reported",
        Some("openai"),
        "provider_reported",
        now,
    )]);
    let services = observability_services_with_calculated_billing(store).await;

    let page = services
        .observability()
        .usage_records(usage_query(now))
        .await
        .expect("usage records");

    assert!(matches!(
        page.items[0].billing,
        Some(UsageBilling::Calculated(_))
    ));
}

#[tokio::test]
async fn group_billing_enriches_original_cost_and_preserves_frozen_charge() {
    let now = Utc::now();
    let store = Arc::new(FixtureObservabilityStore::new(observation_range(now)));
    let mut record = total_record("group-bill", Some("openai"), "calculated", now);
    record.billing = Some(UsageBilling::GroupAdjusted {
        scope: Default::default(),
        original: Box::new(record.billing.take().unwrap()),
        multiplier: "2".parse().unwrap(),
        total: CurrencyCost {
            currency: "USD".into(),
            amount: "2.5".parse().unwrap(),
        },
    });
    store.replace_usage_records(vec![record]);
    let services = observability_services_with_calculated_billing(store).await;
    let page = services
        .observability()
        .usage_records(usage_query(now))
        .await
        .unwrap();
    let Some(UsageBilling::GroupAdjusted {
        original,
        multiplier,
        total,
        ..
    }) = &page.items[0].billing
    else {
        panic!("missing group bill");
    };
    assert_eq!(multiplier.as_str(), "2");
    assert_eq!(total.amount.as_str(), "2.5");
    let UsageBilling::Calculated(value) = original.as_ref() else {
        panic!("original bill was not enriched");
    };
    assert_eq!(value.total_amount.amount.as_str(), "1.25");
    assert_eq!(value.multiplier_percent, 125);
}

#[tokio::test]
async fn usage_insights_should_reject_partial_costs_when_billing_stream_fails() {
    let now = Utc::now();
    let range = observation_range(now);
    let store = Arc::new(FixtureObservabilityStore::new(range));
    store.replace_calculated_billing_facts(vec![UsageCalculatedBillingFact {
        request_count: 1,
        billing_multiplier: "1".parse().unwrap(),
        billing_multiplier_scope: Default::default(),
        breakdown: None,
        bucket_start: quarter_hour_start(now),
        provider_kind: "openai".to_owned(),
        upstream_model_id: "gpt-5.5".to_owned(),
        service_tier: None,
        input_tokens: Some(800),
        output_tokens: Some(200),
        cached_tokens: Some(0),
        cache_write_tokens: Some(0),
        total: CurrencyCost {
            currency: "USD".to_owned(),
            amount: "1.25".parse().expect("cost"),
        },
    }]);
    store.billing_stream_fails.store(true, Ordering::SeqCst);
    let services = observability_services_with_calculated_billing(store.clone()).await;
    assert!(
        services
            .observability()
            .usage_insights(range, UsageFilter::default(), Default::default())
            .await
            .is_err()
    );
    store.billing_stream_fails.store(false, Ordering::SeqCst);
    services
        .observability()
        .usage_insights(range, UsageFilter::default(), Default::default())
        .await
        .expect("a transient billing failure must not poison the shared result");
}

struct FixtureObservabilityStore {
    summary_ranges: Mutex<Vec<TimeRange>>,
    usage_summary_calls: AtomicUsize,
    trend: Mutex<Vec<RequestMetricPoint>>,
    overview: Mutex<UsageOverview>,
    calculated_billing_facts: Mutex<Vec<UsageCalculatedBillingFact>>,
    billing_stream_fails: AtomicBool,
    diagnostics: Mutex<Vec<DiagnosticObservation>>,
    runtime_slots: Mutex<Option<DashboardRuntimeSlots>>,
    summary_observed_at: Mutex<Option<DateTime<Utc>>>,
    slots_observed_at: Mutex<Option<DateTime<Utc>>>,
    usage_records: Mutex<Vec<UsageListRecord>>,
    dashboard_delay: Mutex<StdDuration>,
    dashboard_summary_calls: AtomicUsize,
}

impl FixtureObservabilityStore {
    fn new(range: TimeRange) -> Self {
        Self {
            summary_ranges: Mutex::new(Vec::new()),
            usage_summary_calls: AtomicUsize::new(0),
            trend: Mutex::new(Vec::new()),
            overview: Mutex::new(UsageOverview {
                total_cost_usd: "0".parse().unwrap(),
                range,
                requests: RequestMetrics::default(),
                attempts: AttemptMetrics::default(),
                providers: Vec::new(),
            }),
            calculated_billing_facts: Mutex::new(Vec::new()),
            billing_stream_fails: AtomicBool::new(false),
            diagnostics: Mutex::new(Vec::new()),
            runtime_slots: Mutex::new(None),
            summary_observed_at: Mutex::new(None),
            slots_observed_at: Mutex::new(None),
            usage_records: Mutex::new(Vec::new()),
            dashboard_delay: Mutex::new(StdDuration::ZERO),
            dashboard_summary_calls: AtomicUsize::new(0),
        }
    }

    fn set_dashboard_delay(&self, delay: StdDuration) {
        *self.dashboard_delay.lock().expect("dashboard delay") = delay;
    }

    fn dashboard_summary_calls(&self) -> usize {
        self.dashboard_summary_calls.load(Ordering::Relaxed)
    }

    fn replace_trend(&self, trend: Vec<RequestMetricPoint>) {
        *self.trend.lock().expect("trend") = trend;
    }

    fn replace_overview(&self, overview: UsageOverview) {
        *self.overview.lock().expect("overview") = overview;
    }

    fn replace_calculated_billing_facts(&self, facts: Vec<UsageCalculatedBillingFact>) {
        *self
            .calculated_billing_facts
            .lock()
            .expect("calculated billing facts") = facts;
    }

    fn replace_diagnostics(&self, diagnostics: Vec<DiagnosticObservation>) {
        *self.diagnostics.lock().expect("diagnostics") = diagnostics;
    }

    fn replace_runtime_slots(&self, runtime_slots: Option<DashboardRuntimeSlots>) {
        *self.runtime_slots.lock().expect("runtime slots") = runtime_slots;
    }

    fn observed_times(&self) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
        (
            *self
                .summary_observed_at
                .lock()
                .expect("summary observed at"),
            *self.slots_observed_at.lock().expect("slots observed at"),
        )
    }

    fn replace_usage_records(&self, records: Vec<UsageListRecord>) {
        *self.usage_records.lock().expect("usage records") = records;
    }
}

#[async_trait]
impl ObservabilityStore for FixtureObservabilityStore {
    async fn dashboard_summary(
        &self,
        range: TimeRange,
        observed_at: DateTime<Utc>,
    ) -> AdminStoreResult<DashboardObservation> {
        self.dashboard_summary_calls.fetch_add(1, Ordering::Relaxed);
        *self
            .summary_observed_at
            .lock()
            .expect("summary observed at") = Some(observed_at);
        let dashboard_delay = *self.dashboard_delay.lock().expect("dashboard delay");
        if !dashboard_delay.is_zero() {
            tokio::time::sleep(dashboard_delay).await;
        }
        Ok(DashboardObservation {
            range,
            totals: Default::default(),
            provider_accounts: AccountPoolMetrics::default(),
            trend: self.trend.lock().expect("trend").clone(),
            account_usage: Vec::new(),
            recent_requests: Vec::new(),
        })
    }

    async fn dashboard_runtime_slots(
        &self,
        observed_at: DateTime<Utc>,
    ) -> AdminStoreResult<Option<DashboardRuntimeSlots>> {
        *self.slots_observed_at.lock().expect("slots observed at") = Some(observed_at);
        Ok(*self.runtime_slots.lock().expect("runtime slots"))
    }

    async fn dashboard_trend(&self, _: TimeRange) -> AdminStoreResult<Vec<RequestMetricPoint>> {
        Ok(self.trend.lock().expect("trend").clone())
    }

    async fn dashboard_period_totals(
        &self,
        range: TimeRange,
    ) -> AdminStoreResult<gateway_admin::model::observability::DashboardTotals> {
        self.summary_ranges.lock().unwrap().push(range);
        let overview = self.overview.lock().unwrap();
        let r = &overview.requests;
        Ok(gateway_admin::model::observability::DashboardTotals {
            request_count: r.request_count,
            input_tokens: r.input_tokens,
            output_tokens: r.output_tokens,
            cached_tokens: r.cached_tokens,
            total_tokens: r.total_tokens,
            billing_usd: None,
        })
    }

    async fn usage_insight_data(
        &self,
        range: TimeRange,
        filter: UsageFilter,
        selection: gateway_admin::model::observability::UsageInsightSelection,
    ) -> AdminStoreResult<gateway_admin::model::observability::UsageInsightData> {
        let overview = self.usage_summary(range, filter, selection).await?;
        Ok(gateway_admin::model::observability::UsageInsightData {
            requests: overview.requests,
            attempts: overview.attempts,
            providers: overview.providers,
            trend: self.trend.lock().expect("trend").clone(),
        })
    }

    fn usage_calculated_billing_facts(
        &self,
        _: TimeRange,
        _: UsageFilter,
    ) -> gateway_admin::ports::store::UsageCalculatedBillingStream<'_> {
        let facts = self
            .calculated_billing_facts
            .lock()
            .expect("calculated billing facts")
            .clone();
        let error = self
            .billing_stream_fails
            .load(Ordering::SeqCst)
            .then(|| Err(super::unavailable("billing stream failed")));
        Box::pin(futures::stream::iter(
            facts.into_iter().map(Ok).chain(error),
        ))
    }

    async fn list_usage_records(&self, query: UsageQuery) -> AdminStoreResult<UsagePage> {
        let items = self.usage_records.lock().expect("usage records").clone();
        let total = u64::try_from(items.len()).unwrap_or(u64::MAX);
        Ok(UsagePage {
            items,
            current_page: query.current_page,
            page_size: query.page_size.get(),
            total,
        })
    }

    async fn usage_record_detail(
        &self,
        _: &str,
        _owner: Option<&str>,
    ) -> AdminStoreResult<UsageDetail> {
        Err(super::unavailable("usage detail"))
    }

    async fn usage_card_summary(
        &self,
        _: TimeRange,
        _: UsageFilter,
    ) -> AdminStoreResult<gateway_admin::model::observability::UsageSummary> {
        let overview = self.overview.lock().expect("overview");
        let r = &overview.requests;
        Ok(gateway_admin::model::observability::UsageSummary {
            total_cost_usd: overview.total_cost_usd.clone(),
            success_count: r.success_count,
            input_tokens: r.input_tokens,
            output_tokens: r.output_tokens,
            cached_tokens: r.cached_tokens,
            cache_write_tokens: r.cache_write_tokens,
            total_tokens: r.total_tokens,
            average_latency_ms: (r.latency_count > 0).then(|| r.latency_sum_ms / r.latency_count),
        })
    }

    async fn usage_summary(
        &self,
        range: TimeRange,
        _: UsageFilter,
        _selection: gateway_admin::model::observability::UsageInsightSelection,
    ) -> AdminStoreResult<UsageOverview> {
        self.summary_ranges.lock().unwrap().push(range);
        self.usage_summary_calls.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        Ok(self.overview.lock().expect("overview").clone())
    }

    async fn usage_diagnostics(
        &self,
        _: TimeRange,
        _: UsageFilter,
        _: DiagnosticDimension,
    ) -> AdminStoreResult<Vec<DiagnosticObservation>> {
        Ok(self.diagnostics.lock().expect("diagnostics").clone())
    }

    async fn list_ops_errors(&self, _: OpsErrorQuery) -> AdminStoreResult<OpsErrorPage> {
        Err(super::unavailable("ops errors"))
    }
}

struct FixtureSettingsStore;

#[async_trait]
impl SettingsStore for FixtureSettingsStore {
    async fn load_pricing(&self) -> AdminStoreResult<gateway_admin::model::pricing::StoredPricing> {
        Ok(Default::default())
    }
    async fn sync_pricing(
        &self,
        _: gateway_admin::model::pricing::SyncPricing,
        _: &MutationContext,
    ) -> AdminStoreResult<Option<gateway_admin::model::Revision>> {
        panic!("unexpected pricing sync")
    }
    async fn update_pricing_sync_policy(
        &self,
        _: gateway_admin::model::pricing::PricingSyncPolicy,
        _: &MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::Revision> {
        panic!("unexpected pricing sync policy")
    }
    async fn update_pricing(
        &self,
        _: gateway_admin::model::pricing::UpdatePricing,
        _: &MutationContext,
    ) -> AdminStoreResult<gateway_admin::model::Revision> {
        panic!("unexpected pricing update")
    }
    async fn load_runtime_settings(&self) -> AdminStoreResult<RuntimeSettings> {
        Ok(RuntimeSettings {
            config_revision: Revision::new(1).expect("revision"),
            model_mappings: Default::default(),
            refresh_margin_seconds: 300,
            refresh_concurrency: 2,
            max_concurrent_per_account: 1,
            request_interval_ms: 0,
            rotation_strategy: RotationStrategy::Smart,
            min_codex_desktop_version: None,
            min_codex_cli_version: None,
            usage_retention_days: 31,
            ops_event_retention_days: 30,
            max_retry_after_seconds: 240,
            reset_credit_lead_minutes: 10,
            reset_credit_max_weekly_remaining_percent: None,
            subscription_auto_reset_enabled: true,
            audit_retention_days: 30,
            updated_at: Utc::now(),
        })
    }

    async fn admin_api_key_exists(&self) -> AdminStoreResult<bool> {
        Err(super::unavailable("admin API key"))
    }

    async fn replace_runtime_settings(
        &self,
        _: ReplaceRuntimeSettings,
        _: &MutationContext,
    ) -> AdminStoreResult<RuntimeSettings> {
        Err(super::unavailable("settings"))
    }

    async fn replace_admin_api_key(
        &self,
        _: AdminApiKey,
        _: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation> {
        Err(super::unavailable("admin API key"))
    }

    async fn delete_admin_api_key(
        &self,
        _: &MutationContext,
    ) -> AdminStoreResult<AdminApiKeyMutation> {
        Err(super::unavailable("admin API key"))
    }
}

async fn observability_services(store: Arc<FixtureObservabilityStore>) -> AdminServices {
    super::AdminHarness::new()
        .observability(store)
        .settings(Arc::new(FixtureSettingsStore))
        .provider(super::dashboard_profile_provider())
        .build()
        .await
}

async fn observability_services_with_calculated_billing(
    store: Arc<FixtureObservabilityStore>,
) -> AdminServices {
    super::AdminHarness::new()
        .observability(store)
        .settings(Arc::new(FixtureSettingsStore))
        .provider(super::calculated_billing_provider())
        .build()
        .await
}

fn observation_range(end: DateTime<Utc>) -> TimeRange {
    TimeRange::new(end - Duration::hours(24), end).expect("observation range")
}

fn usage_query(now: DateTime<Utc>) -> UsageQuery {
    UsageQuery {
        range: observation_range(now),
        filter: UsageFilter::default(),
        current_page: 1,
        page_size: PageSize::new(50).expect("page size"),
    }
}

fn total_record(
    id: &str,
    provider_kind: Option<&str>,
    source: &str,
    now: DateTime<Utc>,
) -> UsageListRecord {
    UsageListRecord {
        outcome: gateway_admin::model::observability::RequestOutcome::Succeeded,
        requested_service_tier: None,
        upstream_service_tier: None,
        turn_state: None,
        turn_state_source: None,
        user_id: None,
        user_email: None,
        username: None,
        id: id.to_owned(),
        endpoint: "/v1/responses".to_owned(),
        client_transport: "http_sse".to_owned(),
        requested_model_id: Some("gpt-5.5".to_owned()),
        provider_kind: provider_kind.map(str::to_owned),
        provider_account_ref: None,
        provider_account_name: None,
        provider_account_email: None,
        provider_account_authentication_kind: None,
        upstream_model_id: Some("gpt-5.5".to_owned()),
        upstream_transport: None,
        upstream_response_model: None,
        service_tier: None,
        input_tokens: Some(800),
        output_tokens: Some(200),
        cached_tokens: Some(0),
        cache_write_tokens: Some(0),
        reasoning_tokens: Some(0),
        image_input_tokens: None,
        image_output_tokens: None,
        total_tokens: Some(1_000),
        cost_source: source.to_owned(),
        cost_amount: None,
        cost_currency: None,
        billing: Some(UsageBilling::Total {
            source: source.to_owned(),
            total: CurrencyCost {
                currency: "USD".to_owned(),
                amount: gateway_admin::model::observability::DecimalAmount::from_str("1.25")
                    .expect("billing total"),
            },
        }),
        transport_decision_wait_ms: None,
        connect_ms: None,
        headers_ms: None,
        first_event_ms: None,
        first_reasoning_ms: None,
        first_text_ms: None,
        first_token_ms: None,
        provider_processing_ms: None,
        upstream_timings: Default::default(),
        latency_ms: Some(100),
        admission_decision_ms: None,
        account_selection_wait_ms: None,
        capacity_used_slots: None,
        capacity_total_slots: None,
        client_ip: None,
        user_agent: None,
        reasoning_effort: None,
        reasoning_preset: None,
        subagent_kind: None,
        compact: false,
        started_at: now,
    }
}

fn health_metric_point(bucket_start: DateTime<Utc>, metrics: RequestMetrics) -> RequestMetricPoint {
    RequestMetricPoint {
        bucket_start,
        granularity: Granularity::FifteenMinutes,
        metrics,
        cost_coverage: CostCoverage::default(),
        costs: Vec::new(),
    }
}

fn diagnostic(name: &str, request_count: u64) -> DiagnosticObservation {
    DiagnosticObservation {
        first_token_p95_ms: None,
        non_completion_count: 0,
        retry_count: 0,
        key: name.to_owned(),
        name: name.to_owned(),
        request_count,
        success_count: request_count,
        failure_count: 0,
        attempt_count: request_count,
        total_tokens: request_count.saturating_mul(100),
        average_latency_ms: Some(100),
        latency_p95_ms: Some(200),
        cost_coverage: CostCoverage::default(),
        costs: Vec::new(),
    }
}

fn quarter_hour_start(value: DateTime<Utc>) -> DateTime<Utc> {
    let elapsed = value.timestamp().rem_euclid(15 * 60);
    value - Duration::seconds(elapsed) - Duration::nanoseconds(i64::from(value.nanosecond()))
}

#[tokio::test]
async fn grouped_billing_scenarios_match_repeated_per_request_rounding() {
    let now = Utc::now();
    let range = observation_range(now);
    let fact = UsageCalculatedBillingFact {
        request_count: 1,
        billing_multiplier: "1.123456789".parse().unwrap(),
        billing_multiplier_scope: Default::default(),
        breakdown: None,
        bucket_start: quarter_hour_start(now),
        provider_kind: "openai".into(),
        upstream_model_id: "gpt-5.5".into(),
        service_tier: None,
        input_tokens: Some(800),
        output_tokens: Some(200),
        cached_tokens: Some(0),
        cache_write_tokens: Some(0),
        total: CurrencyCost {
            currency: "USD".into(),
            amount: "1.25".parse().unwrap(),
        },
    };
    let mut results = Vec::new();
    for grouped in [false, true] {
        let store = Arc::new(FixtureObservabilityStore::new(range));
        let facts = if grouped {
            vec![UsageCalculatedBillingFact {
                request_count: 137,
                ..fact.clone()
            }]
        } else {
            vec![fact.clone(); 137]
        };
        store.replace_calculated_billing_facts(facts);
        let services = observability_services_with_calculated_billing(store).await;
        let insights = services
            .observability()
            .usage_insights(range, UsageFilter::default(), Default::default())
            .await
            .unwrap();
        results.push(format!("{:?}", insights.cost));
    }
    assert_eq!(results[0], results[1]);
}

#[tokio::test]
async fn cards_do_not_load_expensive_insights_aggregates() {
    let range = observation_range(Utc::now());
    let store = Arc::new(FixtureObservabilityStore::new(range));
    let services = observability_services(store.clone()).await;
    let cards = services
        .observability()
        .usage_summary(range, UsageFilter::default())
        .await
        .unwrap();
    assert_eq!(store.usage_summary_calls.load(Ordering::Relaxed), 0);
    let overview = store.overview.lock().unwrap();
    assert_eq!(cards.success_count, overview.requests.success_count);
    assert_eq!(cards.total_cost_usd, overview.total_cost_usd);
}
