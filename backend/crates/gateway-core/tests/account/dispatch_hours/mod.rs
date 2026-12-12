use super::*;
use gateway_core::account::AccountDispatchHours;
use serde_json::json;

fn instant(text: &str) -> SystemTime {
    chrono::DateTime::parse_from_rfc3339(text).unwrap().into()
}

#[test]
fn dispatch_hours_exclude_even_preferred_and_diagnostic_requests_at_end() {
    let hours: AccountDispatchHours = serde_json::from_value(json!({"enabled":true,"timeZone":"Asia/Shanghai","windows":[{"start":"09:00","end":"10:00"},{"start":"22:00","end":"02:00"}]})).unwrap();
    let mut candidate = candidate("acct_hours", 0, None);
    candidate.account = candidate.account.with_dispatch_hours(hours);
    let mut context = context(RotationStrategy::Sticky);
    context.preferred_account = Some(candidate.account.id().clone());
    for eligibility in [
        AccountEligibilityPolicy::Enforce,
        AccountEligibilityPolicy::BypassForDiagnostic,
    ] {
        context.eligibility = eligibility;
        for (time, allowed) in [
            ("2020-11-18T01:00:00Z", true),
            ("2020-11-18T02:00:00Z", false),
            ("2020-11-18T14:00:00Z", true),
            ("2020-11-18T17:59:59Z", true),
            ("2020-11-18T18:00:00Z", false),
        ] {
            context.now = instant(time);
            assert_eq!(
                AccountSelector
                    .select(std::slice::from_ref(&candidate), &context)
                    .is_some(),
                allowed
            );
        }
    }
}

#[test]
fn dispatch_hours_validate_input_and_follow_local_clock_across_dst() {
    let config = json!({"enabled":true,"timeZone":"America/New_York","windows":[{"start":"01:00","end":"02:00"}]});
    let hours: AccountDispatchHours = serde_json::from_value(config.clone()).unwrap();
    for time in ["2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z"] {
        assert!(hours.allows_at(instant(time)));
    }
    assert!(!hours.allows_at(instant("2026-11-01T07:00:00Z")));
    for (field, value) in [
        ("timeZone", json!("Unknown/City")),
        ("windows", json!([])),
        ("windows", json!([{"start":"8:00","end":"10:00"}])),
        ("windows", json!([{"start":"10:00","end":"10:00"}])),
    ] {
        let mut invalid = config.clone();
        invalid[field] = value;
        assert!(serde_json::from_value::<AccountDispatchHours>(invalid).is_err());
    }
    assert!(AccountDispatchHours::default().allows_at(instant("2026-11-01T07:00:00Z")));
}

#[test]
fn account_and_authorized_group_hours_intersect_even_for_sticky_sessions() {
    use gateway_core::routing::{AccountGroupId, RoutingGroupSnapshot};

    let hours = |start: &str, end: &str| -> AccountDispatchHours {
        serde_json::from_value(json!({
            "enabled":true,"timeZone":"Asia/Shanghai","windows":[{"start":start,"end":end}]
        }))
        .unwrap()
    };
    let mut candidate = candidate("acct_group_hours", 0, None);
    candidate.account = candidate
        .account
        .with_dispatch_hours(hours("21:00", "01:30"));
    let id = candidate.account.id().clone();
    let provider = candidate.account.provider().clone();
    let first = AccountGroupId::new(format!("grp_{:032x}", 1)).unwrap();
    let second = AccountGroupId::new(format!("grp_{:032x}", 2)).unwrap();
    let other = AccountGroupId::new(format!("grp_{:032x}", 3)).unwrap();
    let directory = Arc::new(
        RuntimeAccountDirectory::new(BTreeMap::from([(
            id.clone(),
            RuntimeAccount::new(
                provider.clone(),
                [first.clone(), second.clone(), other].into(),
            ),
        )]))
        .with_group_dispatch_hours(BTreeMap::from([
            (first.clone(), hours("20:00", "22:00")),
            (second.clone(), hours("23:00", "02:00")),
        ])),
    );
    let scope = Arc::new(FrozenAccountScope::new(
        directory.clone(),
        ClientRoutingScope::restricted(
            vec![
                RoutingGroupSnapshot::new(first.clone(), "Early".into()),
                RoutingGroupSnapshot::new(second.clone(), "Late".into()),
            ],
            [first, second].into(),
            [provider].into(),
        )
        .unwrap(),
    ));
    let unbound = FrozenAccountScope::new(directory, ClientRoutingScope::all_accounts());
    let mut context = context(RotationStrategy::Sticky);
    context.preferred_account = Some(id.clone());
    context.account_scope = Some(scope.clone());
    for (time, group_allowed, selected) in [
        ("2020-11-18T12:00:00Z", true, false),
        ("2020-11-18T13:00:00Z", true, true),
        ("2020-11-18T14:00:00Z", false, false),
        ("2020-11-18T15:00:00Z", true, true),
        ("2020-11-18T17:29:59Z", true, true),
        ("2020-11-18T17:30:00Z", true, false),
        ("2020-11-18T18:00:00Z", false, false),
    ] {
        context.now = instant(time);
        assert_eq!(
            scope.allows_models_at(&id, &["model"], context.now),
            group_allowed,
            "{time}"
        );
        assert!(unbound.allows_at(&id, context.now));
        assert_eq!(
            AccountSelector
                .select(std::slice::from_ref(&candidate), &context)
                .is_some(),
            selected,
            "{time}"
        );
    }
}
