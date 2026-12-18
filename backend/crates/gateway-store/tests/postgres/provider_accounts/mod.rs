mod model_catalogs;
mod quota_history;
mod reset_credit_automation;
use std::{
    collections::BTreeMap,
    num::NonZeroU32,
    time::{Duration, SystemTime},
};

use chrono::{TimeDelta, Utc};
use gateway_admin::{
    model::{
        MutationActor, MutationContext, PageSize,
        accounts::{
            AccountListQuery, AccountRuntimeSnapshot, AccountSort, AccountSortField, AccountStatus,
            AccountUsageWindowQuery, BatchUpdateAccounts, CodexUsageAccountSummary, DeleteAccounts,
            SortDirection, UpdateAccount,
        },
        observability::TimeRange,
        provider_credentials::{
            AuthorizationCommit, AuthorizationCredentialCommit, AuthorizationMutationTarget,
            AuthorizationOwnerBinding, CredentialListQuery, CredentialListWindow,
            CredentialStateFilter, PendingAuthorizationMutation, PreparedCredentialCreate,
            ProviderDocument,
        },
    },
    ports::store::AccountStore,
};
use gateway_core::account::{
    AccountErrorReason, AccountStateChange, CredentialCasOutcome, CredentialCasUpdate,
    CredentialRevision, CredentialState, OpaqueProviderData, PlaintextCredential,
    ProviderAccountId, ProviderAccountIdentity, ProviderAccountStore, ProviderAccountUpdate,
    ProviderRefreshQuery, QuotaAccessChange, QuotaAccessState, QuotaEvidence, QuotaObservation,
    QuotaObservationTouch, QuotaState, QuotaWriteOutcome,
};
use gateway_core::routing::{AccountGroupId, ProviderKind};
use gateway_store::{
    ConflictKind, JsonObject, Revision, StoreError,
    postgres::{
        AdminAuditActorKind, AdminAuditEvent, BatchUpdateProviderAccountsAdmin,
        DeleteProviderAccounts, ImportProviderAccounts, NewProviderAccount, PgAdminAccountStore,
        PgProviderAccountRepository, ProviderAccountAdminRepository, ProviderAccountAdminScope,
        ProviderAccountRepository, ProviderCredentialUpdate, RotateProviderAccount,
        UpdateProviderAccount,
    },
};
use serde_json::json;

use super::{TestDatabase, admin_account_store};

mod quota_forecast;

#[derive(sqlx::FromRow)]
struct RecoveredAccountRow {
    enabled: bool,
    credential_state: String,
    quota_access_state: String,
    quota_evidence: Option<String>,
    last_error_message: Option<String>,
    provider_quota_json: Option<serde_json::Value>,
    concurrency_limit: Option<i64>,
    weight: i16,
    provider_credentials_json: serde_json::Value,
    credential_revision: i64,
    access_token_expires_at: Option<chrono::DateTime<Utc>>,
}

#[derive(sqlx::FromRow)]
struct CoreRefreshRow {
    name: String,
    email: Option<String>,
    plan_type: Option<String>,
    provider_credentials_json: serde_json::Value,
    credential_revision: i64,
    credential_state: String,
    last_error_reason: Option<String>,
    last_error_message: Option<String>,
    quota_access_state: String,
    quota_evidence: Option<String>,
    quota_access_observed_at: Option<chrono::DateTime<Utc>>,
    quota_reset_at: Option<chrono::DateTime<Utc>>,
}

#[test]
fn postgres_provider_account_adapter_implements_core_port() {
    fn assert_port<T: ProviderAccountStore>() {}
    assert_port::<PgProviderAccountRepository>();

    fn assert_admin_port<T: ProviderAccountAdminRepository>() {}
    assert_admin_port::<PgProviderAccountRepository>();

    fn assert_terminal_admin_port<T: AccountStore>() {}
    assert_terminal_admin_port::<PgAdminAccountStore>();
}

#[tokio::test]
async fn account_export_rechecks_scope_returns_selected_order_and_audits_once_per_id() {
    let Some(database) = TestDatabase::create("export_scopes").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let store = admin_account_store(&database.pool);
    let provider = ProviderKind::new("openai").unwrap();
    let ids = ["acct_export_b", "acct_export_a"].map(|s| ProviderAccountId::new(s).unwrap());
    for id in &ids {
        repository
            .insert_provider_account(account(id.as_str(), id.as_str()))
            .await
            .unwrap();
    }
    let scopes = store.credential_export_scopes(&ids).await.unwrap();
    assert_eq!(scopes.len(), 2);
    let approved = ids
        .iter()
        .map(|id| {
            let info = &scopes[id.as_str()];
            assert_eq!(info.provider_kind, provider);
            (id.clone(), info.authentication_kind.clone())
        })
        .collect::<Vec<_>>();
    let records = store
        .load_credentials_for_export(&provider, &approved)
        .await
        .unwrap();
    assert_eq!(
        records
            .iter()
            .map(|row| row.account.id.as_str())
            .collect::<Vec<_>>(),
        ["acct_export_b", "acct_export_a"]
    );
    assert!(
        store
            .load_credentials_for_export(&ProviderKind::new("xai").unwrap(), &approved)
            .await
            .is_err()
    );
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "test-export-scope".into(),
    };
    store
        .record_credential_export(&ids, &context)
        .await
        .unwrap();
    let audited: Vec<String> = sqlx::query_scalar(
        "select entity_ref from admin_audit_events where action='export_credentials' and config_revision is not null order by entity_ref")
        .fetch_all(&database.pool).await.unwrap();
    assert_eq!(audited, ["acct_export_a", "acct_export_b"]);
    sqlx::query("update provider_accounts set authentication_kind='api_key' where id=$1")
        .bind(ids[1].as_str())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(
        store
            .load_credentials_for_export(&provider, &approved)
            .await
            .is_err()
    );
    sqlx::query("delete from provider_accounts where id=$1")
        .bind(ids[1].as_str())
        .execute(&database.pool)
        .await
        .unwrap();
    assert!(
        store
            .record_credential_export(&ids, &context)
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "select count(*) from admin_audit_events where action='export_credentials'"
        )
        .fetch_one(&database.pool)
        .await
        .unwrap(),
        2
    );
    database.close().await;
}

#[tokio::test]
async fn codex_usage_catalog_filters_authorized_enabled_oauth_accounts() {
    let Some(database) = TestDatabase::create("codex_usage_catalog").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let mut disabled = account("acct_disabled", "user-disabled");
    disabled.enabled = false;
    let mut xai = account("acct_xai", "user-xai");
    xai.provider_kind = "xai".to_owned();
    let mut api_key = account("acct_api_key", "user-api-key");
    api_key.authentication_kind = "api_key".to_owned();
    let mut codex = account("acct_codex", "user-codex");
    codex.name = "Work Account".to_owned();
    codex.email = Some("work@example.invalid".to_owned());
    let mut unnamed = account("acct_codex_unnamed", "user-codex-unnamed");
    unnamed.name = "OpenAI OAuth".to_owned();
    unnamed.email = None;
    let mut authorized = Vec::new();
    for candidate in [codex, unnamed, disabled, xai, api_key] {
        authorized.push(candidate.id.clone());
        repository.insert_provider_account(candidate).await.unwrap();
    }
    repository
        .insert_provider_account(account("acct_other_group", "user-other-group"))
        .await
        .unwrap();
    let store = admin_account_store(&database.pool);
    assert_eq!(
        store.codex_usage_accounts(&authorized).await.unwrap(),
        [
            CodexUsageAccountSummary {
                id: "acct_codex".to_owned(),
                name: "Work Account".to_owned(),
                email: Some("work@example.invalid".to_owned()),
            },
            CodexUsageAccountSummary {
                id: "acct_codex_unnamed".to_owned(),
                name: "OpenAI OAuth".to_owned(),
                email: None,
            },
        ]
    );
    database.close().await;
}

#[tokio::test]
async fn refresh_candidates_should_filter_order_and_bound_in_one_query() {
    let Some(database) = TestDatabase::create("provider_refresh_candidates").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let now = Utc::now();
    let mut forced = account("acct_refresh_forced", "user-forced");
    forced.has_refresh_token = true;
    forced.access_token_expires_at = Some(now - TimeDelta::hours(3));
    forced.next_refresh_at = Some(now + TimeDelta::hours(1));
    let mut due = account("acct_refresh_due", "user-due");
    due.has_refresh_token = true;
    due.access_token_expires_at = Some(now);
    let mut retry_later = account("acct_refresh_retry_later", "user-retry-later");
    retry_later.has_refresh_token = true;
    retry_later.access_token_expires_at = Some(now);
    retry_later.next_refresh_at = Some(now + TimeDelta::hours(1));
    let mut disabled = account("acct_refresh_disabled", "user-disabled");
    disabled.has_refresh_token = true;
    disabled.access_token_expires_at = Some(now);
    disabled.enabled = false;
    let mut expired = account("acct_refresh_expired", "user-expired");
    expired.enabled = false;
    expired.has_refresh_token = true;
    expired.access_token_expires_at = Some(now - TimeDelta::hours(4));
    expired.credential_state = CredentialState::Expired;
    let mut other_provider = account("acct_refresh_other", "user-other");
    other_provider.provider_kind = "xai".to_owned();
    other_provider.has_refresh_token = true;
    other_provider.access_token_expires_at = Some(now);
    for candidate in [forced, due, retry_later, disabled, expired, other_provider] {
        repository
            .insert_provider_account(candidate)
            .await
            .expect("insert refresh candidate fixture");
    }

    let observed_at = SystemTime::from(now);
    let query = ProviderRefreshQuery::new(
        ProviderKind::new("openai").expect("Provider kind"),
        observed_at
            .checked_add(Duration::from_secs(5 * 60))
            .expect("refresh boundary"),
        observed_at
            .checked_sub(Duration::from_secs(2 * 60 * 60))
            .expect("force boundary"),
        observed_at,
        Vec::new(),
        NonZeroU32::new(2).expect("positive limit"),
    );
    let candidates = repository
        .list_refresh_candidates(query)
        .await
        .expect("load bounded refresh candidates");

    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.account.id().as_str())
            .collect::<Vec<_>>(),
        vec!["acct_refresh_forced", "acct_refresh_disabled"]
    );
    assert!(candidates.iter().all(|candidate| {
        candidate.credential.expose_to_provider()["access_token"] == "initial-secret"
    }));

    database.close().await;
}

#[tokio::test]
async fn provider_account_should_allow_missing_upstream_user_id() {
    let Some(database) = TestDatabase::create("provider_account_missing_upstream_identity").await
    else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let mut pending = account("acct_pending_identity", "unused");
    pending.upstream_user_id = None;
    pending.email = None;
    pending.authentication_kind = "api_key".to_owned();
    pending.credential_state = CredentialState::Ready;
    repository
        .insert_provider_account(pending)
        .await
        .expect("insert account without upstream identity");

    let stored = repository
        .load_provider_account("acct_pending_identity")
        .await
        .expect("load account")
        .expect("stored account");
    assert_eq!(
        (
            stored.summary.upstream_user_id,
            stored.summary.credential_state,
        ),
        (None, CredentialState::Ready)
    );

    database.close().await;
}

#[tokio::test]
async fn core_quota_batch_reads_only_observed_accounts_in_one_contract_call() {
    let Some(database) = TestDatabase::create("provider_account_quota_batch").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    for id in ["acct_quota_a", "acct_quota_b", "acct_quota_empty"] {
        repository
            .insert_provider_account(account(id, &format!("user-{id}")))
            .await
            .expect("insert quota fixture");
    }
    let revision = CredentialRevision::new(1).expect("revision");
    for (id, remaining) in [("acct_quota_a", 20), ("acct_quota_b", 80)] {
        let observed_at = SystemTime::now();
        let outcome = repository
            .compare_and_swap_quota(QuotaObservation {
                plan_type: None,
                account_id: ProviderAccountId::new(id).expect("account id"),
                expected_revision: revision,
                quota: OpaqueProviderData::new(
                    json!({"remaining": remaining})
                        .as_object()
                        .expect("quota object")
                        .clone(),
                ),
                observed_at,
                state: QuotaState::allowed(observed_at),
            })
            .await
            .expect("persist quota");
        assert_eq!(outcome, QuotaWriteOutcome::Updated);
    }

    let mut observations = repository
        .get_quotas(&[
            ProviderAccountId::new("acct_quota_b").expect("account id"),
            ProviderAccountId::new("acct_quota_empty").expect("account id"),
            ProviderAccountId::new("acct_quota_a").expect("account id"),
        ])
        .await
        .expect("read quota batch");
    observations.sort_by(|left, right| left.account_id.cmp(&right.account_id));

    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0].account_id.as_str(), "acct_quota_a");
    assert_eq!(observations[0].expected_revision, revision);
    assert_eq!(observations[0].quota.expose_to_provider()["remaining"], 20);
    assert!(
        observations
            .iter()
            .all(|value| value.state.access() == QuotaAccessState::Allowed)
    );
    assert_eq!(
        current_revision(&database.pool).await,
        1,
        "quota observation is runtime state, not a global configuration mutation"
    );

    database.close().await;
}

#[tokio::test]
async fn quota_observation_touch_preserves_quota_state_and_advances_account_update_time() {
    let Some(database) = TestDatabase::create("provider_account_quota_touch").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let account_id = ProviderAccountId::new("acct_quota_touch").expect("account id");
    repository
        .insert_provider_account(account(account_id.as_str(), "user-quota-touch"))
        .await
        .expect("insert quota fixture");
    let revision = CredentialRevision::new(1).expect("revision");
    let versions = || repository.get_quota_versions(std::slice::from_ref(&account_id));
    assert!(versions().await.unwrap().is_empty());
    let observed_at = SystemTime::now()
        .checked_sub(Duration::from_secs(60))
        .expect("old observation time");
    let touched_at = observed_at
        .checked_add(Duration::from_secs(90))
        .expect("new observation time");
    let reset_at = observed_at
        .checked_add(Duration::from_secs(3_600))
        .expect("quota reset time");
    let quota_json = json!({
        "rate_limit": {
            "allowed": false,
            "limit_reached": true,
            "primary_window": {"used_percent": 100, "reset_at": 1_900_000_000}
        }
    });
    assert_eq!(
        repository
            .compare_and_swap_quota(QuotaObservation {
                plan_type: None,
                account_id: account_id.clone(),
                expected_revision: revision,
                quota: OpaqueProviderData::new(
                    quota_json.as_object().expect("quota object").clone(),
                ),
                observed_at,
                state: QuotaState::exhausted(
                    QuotaEvidence::UsageLimitReached,
                    observed_at,
                    Some(reset_at),
                ),
            })
            .await
            .expect("persist exhausted quota"),
        QuotaWriteOutcome::Updated
    );
    let before = versions().await.unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].account_id, account_id);
    assert_eq!(before[0].credential_revision, revision);
    let account_updated_at: chrono::DateTime<Utc> = sqlx::query_scalar(
        "select updated_at from provider_accounts where id = 'acct_quota_touch'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load account update time before quota touch");

    assert_eq!(
        repository
            .touch_quota_observation(QuotaObservationTouch {
                account_id: account_id.clone(),
                expected_revision: revision,
                observed_at: touched_at,
            })
            .await
            .expect("touch quota refresh time"),
        QuotaWriteOutcome::Updated
    );

    let stored = sqlx::query_as::<
        _,
        (
            serde_json::Value,
            chrono::DateTime<Utc>,
            String,
            Option<String>,
            chrono::DateTime<Utc>,
            Option<chrono::DateTime<Utc>>,
            chrono::DateTime<Utc>,
        ),
    >(
        "select provider_quota_json, quota_observed_at, quota_access_state,
                quota_evidence, quota_access_observed_at, quota_reset_at, updated_at
         from provider_accounts where id = 'acct_quota_touch'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load touched quota row");
    let after = versions().await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].account_id, account_id);
    assert_eq!(after[0].credential_revision, revision);
    assert_eq!(after[0].observed_at, SystemTime::from(stored.1));
    assert!(after[0].observed_at > before[0].observed_at);
    assert_eq!(stored.0, quota_json);
    assert_eq!(
        stored.1.timestamp_micros(),
        chrono::DateTime::<Utc>::from(touched_at).timestamp_micros()
    );
    assert_eq!(stored.2, "exhausted");
    assert_eq!(stored.3.as_deref(), Some("usage_limit_reached"));
    assert_eq!(
        stored.4.timestamp_micros(),
        chrono::DateTime::<Utc>::from(observed_at).timestamp_micros()
    );
    assert_eq!(
        stored.5.map(|value| value.timestamp_micros()),
        Some(chrono::DateTime::<Utc>::from(reset_at).timestamp_micros())
    );
    assert_eq!(
        stored.6.timestamp_micros(),
        chrono::DateTime::<Utc>::from(touched_at).timestamp_micros()
    );
    assert!(stored.6 > account_updated_at);

    database.close().await;
}

#[tokio::test]
async fn delayed_provider_observations_cannot_overwrite_newer_state_or_quota() {
    let Some(database) = TestDatabase::create("provider_account_observation_fence").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let account_id = ProviderAccountId::new("acct_observation_fence").expect("account id");
    repository
        .insert_provider_account(account(account_id.as_str(), "user-observation-fence"))
        .await
        .expect("insert observation fence fixture");
    let revision = CredentialRevision::new(1).expect("revision");
    let newer = SystemTime::now()
        .checked_add(Duration::from_secs(60))
        .expect("newer observation time");
    let older = newer
        .checked_sub(Duration::from_secs(30))
        .expect("older observation time");

    let quota = |marker: &str, observed_at| QuotaObservation {
        plan_type: Some(if marker == "newer" { "pro" } else { "plus" }.to_owned()),
        account_id: account_id.clone(),
        expected_revision: revision,
        quota: OpaqueProviderData::new(
            json!({"marker": marker})
                .as_object()
                .expect("quota object")
                .clone(),
        ),
        observed_at,
        state: QuotaState::allowed(observed_at),
    };
    assert_eq!(
        repository
            .compare_and_swap_quota(quota("newer", newer))
            .await
            .expect("persist newer quota"),
        QuotaWriteOutcome::Updated
    );
    assert_eq!(
        repository
            .compare_and_swap_quota(quota("older", older))
            .await
            .expect("reject older quota"),
        QuotaWriteOutcome::Conflict
    );

    repository
        .apply_state_change(AccountStateChange {
            message: None,
            account_id: account_id.clone(),
            expected_revision: revision,
            credential_state: CredentialState::Invalid,
            observed_at: newer,
            error_reason: Some(AccountErrorReason::CredentialInvalid),
        })
        .await
        .expect("persist newer account state");
    assert!(
        repository
            .apply_state_change(AccountStateChange {
                message: None,
                account_id: account_id.clone(),
                expected_revision: revision,
                credential_state: CredentialState::Ready,
                observed_at: older,
                error_reason: None,
            })
            .await
            .is_err(),
        "a delayed state observation must conflict"
    );

    let current = repository
        .get_account(&account_id)
        .await
        .expect("load fenced account")
        .expect("fenced account");
    assert_eq!(current.credential_state(), CredentialState::Invalid);
    assert_eq!(current.plan_type(), Some("pro"));
    let observed = repository
        .get_quotas(std::slice::from_ref(&account_id))
        .await
        .expect("load fenced quota")
        .pop()
        .expect("fenced quota");
    assert_eq!(observed.quota.expose_to_provider()["marker"], "newer");

    database.close().await;
}

#[tokio::test]
async fn quota_plan_changes_survive_inflight_background_and_manual_token_refresh() {
    let Some(database) = TestDatabase::create("quota_plan_refresh").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let id = ProviderAccountId::new("acct_plan_refresh").unwrap();
    let mut seed = account(id.as_str(), "user-plan-refresh");
    seed.plan_type = Some("plus".to_owned());
    repository.insert_provider_account(seed).await.unwrap();
    let original = repository.get_account(&id).await.unwrap().unwrap();
    let config_revision = current_revision(&database.pool).await;
    let observed_at = SystemTime::now();
    let observation = QuotaObservation {
        account_id: id.clone(),
        expected_revision: original.revision(),
        plan_type: Some("pro".to_owned()),
        quota: OpaqueProviderData::new(json!({"plan_type": "pro"}).as_object().unwrap().clone()),
        observed_at,
        state: QuotaState::allowed(observed_at),
    };
    assert_eq!(
        repository
            .compare_and_swap_quota(observation.clone())
            .await
            .unwrap(),
        QuotaWriteOutcome::Updated
    );
    let upgraded = repository.get_account(&id).await.unwrap().unwrap();
    assert_eq!(upgraded.plan_type(), Some("pro"));
    assert_eq!(upgraded.revision(), original.revision());
    assert_eq!(current_revision(&database.pool).await, config_revision);

    // 刷新在额度更新前已准备好旧资料，CAS 提交仍须保留数据库中的新套餐。
    let refresh = CredentialCasUpdate::new(
        id.clone(),
        original.revision(),
        ProviderAccountUpdate {
            account_id: id.clone(),
            name: original.name().to_owned(),
            email: original.email().map(str::to_owned),
            plan_type: Some("plus".to_owned()),
        },
        PlaintextCredential::new(
            json!({"access_token": "background-refreshed"})
                .as_object()
                .unwrap()
                .clone(),
        ),
        false,
        original.access_token_expires_at(),
        None,
    )
    .unwrap()
    .preserving_profile();
    assert!(matches!(
        repository
            .compare_and_swap_credential(refresh)
            .await
            .unwrap(),
        CredentialCasOutcome::Updated(_)
    ));
    let current = repository.get_account(&id).await.unwrap().unwrap();
    assert_eq!(current.plan_type(), Some("pro"));
    let stale = QuotaObservation {
        plan_type: Some("free".to_owned()),
        ..observation
    };
    assert_eq!(
        repository.compare_and_swap_quota(stale).await.unwrap(),
        QuotaWriteOutcome::Conflict
    );

    let mut credential =
        credential_update(id.as_str(), current.revision().get(), "manual-refreshed");
    credential.preserve_profile = true;
    repository
        .rotate_provider_account(RotateProviderAccount {
            scope: ProviderAccountAdminScope {
                provider_kind: "openai".to_owned(),
            },
            profile: profile(id.as_str(), "stale profile"),
            replacement_identity: None,
            credential,
            audit: audit("audit_plan_refresh", "refresh", id.as_str()),
            settings: None,
        })
        .await
        .unwrap();
    let refreshed = repository.get_account(&id).await.unwrap().unwrap();
    assert_eq!(refreshed.plan_type(), Some("pro"));
    assert_eq!(refreshed.name(), original.name());
    assert_eq!(refreshed.email(), original.email());
    let observed_at = SystemTime::now();
    repository
        .compare_and_swap_quota(QuotaObservation {
            account_id: id.clone(),
            expected_revision: refreshed.revision(),
            plan_type: None,
            quota: OpaqueProviderData::new(
                json!({"rate_limit": {"allowed": true}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
            observed_at,
            state: QuotaState::allowed(observed_at),
        })
        .await
        .unwrap();
    assert_eq!(
        repository
            .get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .plan_type(),
        Some("pro")
    );
    database.close().await;
}

#[tokio::test]
async fn credential_error_message_is_persisted_and_cleared_on_recovery() {
    let Some(database) = TestDatabase::create("provider_account_state_message").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let account_id = ProviderAccountId::new("acct_state_message").expect("account ID");
    repository
        .insert_provider_account(account(account_id.as_str(), "user-state-message"))
        .await
        .expect("insert state message fixture");
    let revision = CredentialRevision::new(1).expect("revision");

    repository
        .apply_state_change(AccountStateChange {
            message: Some("upstream returned 402 payment required".to_owned()),
            account_id: account_id.clone(),
            expected_revision: revision,
            credential_state: CredentialState::Invalid,
            observed_at: SystemTime::now(),
            error_reason: Some(AccountErrorReason::CredentialInvalid),
        })
        .await
        .expect("persist error message");
    let stored: Option<String> =
        sqlx::query_scalar("select last_error_message from provider_accounts where id = $1")
            .bind(account_id.as_str())
            .fetch_one(&database.pool)
            .await
            .expect("read error message");
    assert_eq!(
        stored.as_deref(),
        Some("upstream returned 402 payment required")
    );

    repository
        .apply_state_change(AccountStateChange {
            message: Some("Invalid refresh token.".to_owned()),
            account_id: account_id.clone(),
            expected_revision: revision,
            credential_state: CredentialState::Ready,
            observed_at: SystemTime::now(),
            error_reason: Some(AccountErrorReason::AccessTokenExpired),
        })
        .await
        .expect("persist recoverable refresh failure");
    let recoverable: (Option<String>, Option<String>) = sqlx::query_as(
        "select last_error_reason, last_error_message from provider_accounts where id = $1",
    )
    .bind(account_id.as_str())
    .fetch_one(&database.pool)
    .await
    .expect("read recoverable refresh failure");
    assert_eq!(recoverable.0.as_deref(), Some("access_token_expired"));
    assert_eq!(recoverable.1.as_deref(), Some("Invalid refresh token."));

    repository
        .apply_state_change(AccountStateChange {
            message: None,
            account_id: account_id.clone(),
            expected_revision: revision,
            credential_state: CredentialState::Ready,
            observed_at: SystemTime::now(),
            error_reason: None,
        })
        .await
        .expect("recover account");
    let cleared: Option<String> =
        sqlx::query_scalar("select last_error_message from provider_accounts where id = $1")
            .bind(account_id.as_str())
            .fetch_one(&database.pool)
            .await
            .expect("read cleared error message");
    assert_eq!(cleared, None);

    database.close().await;
}

#[tokio::test]
async fn terminal_admin_list_filters_and_sorts_before_pagination_with_retained_usage() {
    let Some(database) = TestDatabase::create("provider_account_terminal_list").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let now = Utc::now();

    let mut alpha = account("acct_alpha", "user-alpha");
    alpha.name = " zeta ".to_owned();
    alpha.email = Some("alpha@example.invalid".to_owned());
    let mut beta = account("acct_beta", "user-beta");
    beta.name = "ALPHA".to_owned();
    beta.provider_kind = "xai".to_owned();
    beta.email = Some("beta@example.invalid".to_owned());
    beta.credential_state = CredentialState::Banned;
    let mut charlie = account("acct_charlie", "user-charlie");
    charlie.name = "Beta".to_owned();
    charlie.email = Some("charlie@example.invalid".to_owned());
    let mut invalid = account("acct_invalid", "user-invalid");
    invalid.name = " openai OAuth ".to_owned();
    invalid.email = Some("aardvark@example.invalid".to_owned());
    invalid.credential_state = CredentialState::Invalid;
    let mut disabled = account("acct_disabled", "user-disabled");
    disabled.name = "disabled".to_owned();
    disabled.email = Some("disabled@example.invalid".to_owned());
    disabled.enabled = false;
    let mut quota_exhausted = account("acct_quota_exhausted", "user-quota-exhausted");
    quota_exhausted.name = "quota exhausted".to_owned();
    quota_exhausted.email = Some("quota-exhausted@example.invalid".to_owned());
    for account in [alpha, beta, charlie, invalid, disabled, quota_exhausted] {
        repository
            .insert_provider_account(account)
            .await
            .expect("insert account list fixture");
    }
    for account_id in ["acct_charlie", "acct_quota_exhausted"] {
        let observed_at = SystemTime::now();
        repository
            .apply_quota_access(QuotaAccessChange {
                account_id: ProviderAccountId::new(account_id).expect("account id"),
                expected_revision: CredentialRevision::new(1).expect("credential revision"),
                state: QuotaState::exhausted(QuotaEvidence::ProviderDenied, observed_at, None),
            })
            .await
            .expect("seed exhausted account");
    }

    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_alpha_recent",
            account_id: "acct_alpha",
            provider_kind: "openai",
            model: "gpt-list",
            total_tokens: 10,
            cost_amount: "0.10",
            started_at: now - TimeDelta::minutes(20),
        },
    )
    .await
    .expect("seed alpha usage");
    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_beta_recent",
            account_id: "acct_beta",
            provider_kind: "xai",
            model: "grok-list",
            total_tokens: 50,
            cost_amount: "0.50",
            started_at: now - TimeDelta::minutes(5),
        },
    )
    .await
    .expect("seed beta usage");
    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_beta_expired_retention",
            account_id: "acct_beta",
            provider_kind: "xai",
            model: "grok-list",
            total_tokens: 500,
            cost_amount: "5.00",
            started_at: now - TimeDelta::days(40),
        },
    )
    .await
    .expect("seed expired beta usage");
    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_charlie_recent",
            account_id: "acct_charlie",
            provider_kind: "openai",
            model: "gpt-list",
            total_tokens: 60,
            cost_amount: "0.60",
            started_at: now - TimeDelta::minutes(10),
        },
    )
    .await
    .expect("seed charlie usage");

    let store = admin_account_store(&database.pool);
    let name_page = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(2).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: Some(AccountSort {
                    field: AccountSortField::Name,
                    direction: SortDirection::Asc,
                }),
            },
            Default::default(),
        )
        .await
        .expect("sort accounts by display name");
    assert_eq!(
        name_page
            .items
            .iter()
            .map(|item| item.account.id.as_str())
            .collect::<Vec<_>>(),
        ["acct_invalid", "acct_beta"]
    );
    assert_eq!(name_page.items[0].account.name, " openai OAuth ");

    sqlx::raw_sql(
        "insert into account_groups (id, name, color, created_at, updated_at) values
        ('grp_00000000000000000000000000000071', 'a-group', '#2563EBFF', now(), now()),
        ('grp_00000000000000000000000000000072', 'B-group', '#2563EBFF', now(), now());
        insert into account_group_accounts (account_group_id, provider_account_id, created_at) values
        ('grp_00000000000000000000000000000071','acct_alpha',now()),
        ('grp_00000000000000000000000000000072','acct_alpha',now()),
        ('grp_00000000000000000000000000000071','acct_beta',now()),
        ('grp_00000000000000000000000000000072','acct_charlie',now())"
    ).execute(&database.pool).await.unwrap();
    for (page, expected) in [(1, "acct_charlie"), (2, "acct_alpha"), (3, "acct_beta")] {
        let group_page = store
            .list_accounts(
                AccountListQuery {
                    page,
                    page_size: PageSize::new(1).unwrap(),
                    provider_kind: None,
                    group_filter: None,
                    search: None,
                    status: None,
                    sort: Some(AccountSort {
                        field: AccountSortField::Groups,
                        direction: SortDirection::Desc,
                    }),
                },
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(group_page.items[0].account.id, expected);
    }
    sqlx::query("delete from account_group_accounts where provider_account_id in ('acct_alpha','acct_beta','acct_charlie')")
        .execute(&database.pool).await.unwrap();

    let usage_page = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(2).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: Some(AccountSort {
                    field: AccountSortField::Usage,
                    direction: SortDirection::Desc,
                }),
            },
            Default::default(),
        )
        .await
        .expect("sort accounts by retained usage");
    assert_eq!(usage_page.config_revision.get(), 1);
    assert_eq!(usage_page.total, 6);
    assert_eq!(usage_page.summary.total, 6);
    assert_eq!(usage_page.summary.normal, 1);
    assert_eq!(usage_page.summary.quota_exhausted, 2);
    assert_eq!(usage_page.summary.rate_limited, 0);
    assert_eq!(usage_page.summary.disabled, 1);
    assert_eq!(usage_page.summary.error, 2);
    assert_eq!(
        usage_page.summary.total,
        usage_page.summary.normal
            + usage_page.summary.quota_exhausted
            + usage_page.summary.rate_limited
            + usage_page.summary.disabled
            + usage_page.summary.error
    );
    assert_eq!(
        usage_page
            .items
            .iter()
            .map(|item| item.account.id.as_str())
            .collect::<Vec<_>>(),
        ["acct_charlie", "acct_beta"]
    );

    let last_used_page = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(2).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: None,
                sort: Some(AccountSort {
                    field: AccountSortField::LastUsedAt,
                    direction: SortDirection::Desc,
                }),
            },
            Default::default(),
        )
        .await
        .expect("sort accounts by retained last use");
    assert_eq!(
        last_used_page
            .items
            .iter()
            .map(|item| item.account.id.as_str())
            .collect::<Vec<_>>(),
        ["acct_beta", "acct_charlie"]
    );

    let filtered = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(10).expect("page size"),
                provider_kind: Some(ProviderKind::new("openai").expect("Provider kind")),
                group_filter: None,
                search: Some("ALPHA@EXAMPLE".to_owned()),
                status: Some(AccountStatus::Normal),
                sort: None,
            },
            Default::default(),
        )
        .await
        .expect("filter account directory");
    assert_eq!(filtered.total, 1);
    assert_eq!(filtered.summary, usage_page.summary);
    assert_eq!(filtered.items[0].account.id, "acct_alpha");
    assert_eq!(filtered.items[0].account.provider_kind.as_str(), "openai");

    let rate_limited = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(10).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: Some(AccountStatus::RateLimited),
                sort: None,
            },
            AccountRuntimeSnapshot {
                model_cooldowns: Default::default(),
                rate_limited_until: BTreeMap::from([(
                    "acct_alpha".to_owned(),
                    now + TimeDelta::minutes(5),
                )]),
                in_flight: None,
            },
        )
        .await
        .expect("filter active runtime status in PostgreSQL page query");
    assert_eq!(rate_limited.total, 1);
    assert_eq!(rate_limited.items[0].account.id, "acct_alpha");
    assert_eq!(rate_limited.summary.rate_limited, 1);
    assert_eq!(rate_limited.summary.normal, 0);

    // A revision-scoped cooldown is included in the administrator's filter,
    // without inventing a global reset time or trusting another revision.
    let id = ProviderAccountId::new("acct_alpha").unwrap();
    let revision = repository
        .get_account(&id)
        .await
        .unwrap()
        .unwrap()
        .revision();
    for (active, rev) in [(true, revision), (false, revision.next().unwrap())] {
        let until: SystemTime = (now + TimeDelta::minutes(3)).into();
        let limit = gateway_core::provider_ports::ProviderScopedCooldown::new(
            id.clone(),
            rev,
            gateway_core::provider_ports::ProviderCooldownScope::upstream_model(
                gateway_core::routing::UpstreamModelId::new("gpt-6.3-astra").unwrap(),
            ),
            until,
        )
        .with_rate_limited_until(Some(until));
        let runtime = AccountRuntimeSnapshot {
            model_cooldowns: BTreeMap::from([("acct_alpha".to_owned(), vec![limit])]),
            ..Default::default()
        };
        let page = store
            .list_accounts(
                AccountListQuery {
                    page: 1,
                    page_size: PageSize::new(10).unwrap(),
                    provider_kind: None,
                    group_filter: None,
                    search: None,
                    status: Some(AccountStatus::RateLimited),
                    sort: None,
                },
                runtime.clone(),
            )
            .await
            .unwrap();
        assert_eq!(page.total, u64::from(active));
        assert_eq!(page.summary.rate_limited, u64::from(active));
        let item = store
            .load_account("acct_alpha", runtime)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.projection.rate_limited_until, None);
        assert_eq!(item.model_cooldowns.len(), usize::from(active));
        if active {
            assert_eq!(page.items[0].model_cooldowns, item.model_cooldowns);
        }
    }

    let no_contains_compatibility = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(10).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: Some("example.invalid".to_owned()),
                status: None,
                sort: None,
            },
            Default::default(),
        )
        .await
        .expect("use structured account prefix search");
    assert_eq!(no_contains_compatibility.total, 0);

    let error_accounts = store
        .list_accounts(
            AccountListQuery {
                page: 1,
                page_size: PageSize::new(10).expect("page size"),
                provider_kind: None,
                group_filter: None,
                search: None,
                status: Some(AccountStatus::Error),
                sort: None,
            },
            Default::default(),
        )
        .await
        .expect("filter error accounts");
    assert_eq!(error_accounts.items.len(), 2);
    assert_eq!(error_accounts.items[0].account.id, "acct_beta");
    assert_eq!(error_accounts.items[1].account.id, "acct_invalid");
    database.close().await;
}

#[tokio::test]
async fn terminal_credential_list_preserves_grouped_filters_and_unpaged_collections() {
    let Some(database) = TestDatabase::create("provider_credential_terminal_windows").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    for index in 0..205_u16 {
        let mut credential = account(
            &format!("acct_xai_{index:03}"),
            &format!("user-xai-{index:03}"),
        );
        credential.provider_kind = "xai".to_owned();
        credential.credential_state = match index {
            0 => CredentialState::Expired,
            1 => CredentialState::Banned,
            2 => CredentialState::Invalid,
            _ => CredentialState::Ready,
        };
        repository
            .insert_provider_account(credential)
            .await
            .expect("insert xAI credential fixture");
    }

    let store = admin_account_store(&database.pool);
    let provider = ProviderKind::new("xai").expect("xAI Provider kind");
    let complete = store
        .list_credentials(
            &provider,
            CredentialListQuery {
                credential_state: None,
                enabled: None,
                window: CredentialListWindow::All,
            },
        )
        .await
        .expect("unpaged credential collection");
    assert_eq!(complete.items.len(), 205);
    assert!(complete.next_cursor.is_none());

    let page = store
        .list_credentials(
            &provider,
            CredentialListQuery {
                credential_state: None,
                enabled: None,
                window: CredentialListWindow::Page {
                    cursor: None,
                    page_size: PageSize::new(200).expect("page size"),
                },
            },
        )
        .await
        .expect("paged credential collection");
    assert_eq!(page.items.len(), 200);
    assert!(page.next_cursor.is_some());

    let invalid_group = store
        .list_credentials(
            &provider,
            CredentialListQuery {
                credential_state: Some(CredentialStateFilter::AnyOf(vec![
                    CredentialState::Expired,
                    CredentialState::Banned,
                    CredentialState::Invalid,
                ])),
                enabled: None,
                window: CredentialListWindow::All,
            },
        )
        .await
        .expect("grouped invalid credential filter");
    assert_eq!(invalid_group.items.len(), 3);

    database.close().await;
}

#[tokio::test]
async fn terminal_admin_usage_chunks_large_selections_and_preserves_exact_costs() {
    let Some(database) = TestDatabase::create("provider_account_terminal_usage").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    repository
        .insert_provider_account(account("acct_usage_exact", "user-usage-exact"))
        .await
        .expect("insert exact usage account");
    let now = Utc::now();
    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_usage_exact",
            account_id: "acct_usage_exact",
            provider_kind: "openai",
            model: "gpt-exact",
            total_tokens: 18,
            cost_amount: "1.2345678901",
            started_at: now - TimeDelta::minutes(1),
        },
    )
    .await
    .expect("seed exact usage request");
    sqlx::query("update model_requests set billing_multiplier = 2 where id = 'req_usage_exact'")
        .execute(&database.pool)
        .await
        .unwrap();
    let mut account_ids = vec!["acct_usage_exact".to_owned()];
    account_ids.extend((0..200).map(|index| format!("missing_account_{index}")));

    let usage = admin_account_store(&database.pool)
        .load_account_usage(
            TimeRange {
                start: now - TimeDelta::hours(1),
                end: now + TimeDelta::hours(1),
            },
            &account_ids,
        )
        .await
        .expect("load account usage in bounded chunks");
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].account_id, "acct_usage_exact");
    assert_eq!(usage[0].request_count, 1);
    assert_eq!(usage[0].success_count, 1);
    assert_eq!(usage[0].total_tokens, Some(18));
    assert_eq!(usage[0].costs[0].currency, "USD");
    assert_eq!(usage[0].costs[0].amount.as_str(), "1.2345678901");
    assert_eq!(
        usage[0].costs[0].billed_amount.as_ref().unwrap().as_str(),
        "2.4691357802"
    );
    assert_eq!(usage[0].request_buckets.len(), 2);
    assert_eq!(
        usage[0]
            .request_buckets
            .iter()
            .map(|bucket| bucket.request_count)
            .sum::<u64>(),
        1,
    );
    assert_eq!(usage[0].models.len(), 1);
    assert_eq!(usage[0].models[0].model, "gpt-exact");
    assert_eq!(usage[0].models[0].costs[0].amount.as_str(), "1.2345678901");
    assert_eq!(
        usage[0].models[0].costs[0]
            .billed_amount
            .as_ref()
            .unwrap()
            .as_str(),
        "2.4691357802"
    );

    database.close().await;
}

#[tokio::test]
async fn terminal_admin_quota_window_usage_prefers_provider_total_and_falls_back_to_components() {
    let Some(database) = TestDatabase::create("provider_account_quota_window_usage").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    repository
        .insert_provider_account(account("acct_quota_window", "user-quota-window"))
        .await
        .expect("insert quota window account");
    let now = Utc::now();
    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_quota_window_recent",
            account_id: "acct_quota_window",
            provider_kind: "openai",
            model: "gpt-window-recent",
            total_tokens: 10,
            cost_amount: "1.25",
            started_at: now - TimeDelta::minutes(30),
        },
    )
    .await
    .expect("seed recent quota window request");
    seed_model_request(
        &database.pool,
        ModelRequestSeed {
            request_id: "req_quota_window_older",
            account_id: "acct_quota_window",
            provider_kind: "openai",
            model: "gpt-window-older",
            total_tokens: 20,
            cost_amount: "2.50",
            started_at: now - TimeDelta::hours(6),
        },
    )
    .await
    .expect("seed older quota window request");
    sqlx::query(
        "update model_requests
         set input_tokens = case id
             when 'req_quota_window_recent' then 7
             when 'req_quota_window_older' then 11
           end,
             output_tokens = case id
             when 'req_quota_window_recent' then 3
             when 'req_quota_window_older' then 9
           end,
             total_tokens = case id
             when 'req_quota_window_recent' then 700
             when 'req_quota_window_older' then null
           end
         where id in ('req_quota_window_recent', 'req_quota_window_older')",
    )
    .execute(&database.pool)
    .await
    .expect("separate provider total from fallback components");

    let mut usage = admin_account_store(&database.pool)
        .load_account_usage_by_windows(&[
            AccountUsageWindowQuery {
                account_id: "acct_quota_window".to_owned(),
                key: "short".to_owned(),
                range: TimeRange {
                    start: now - TimeDelta::hours(1),
                    end: now + TimeDelta::minutes(1),
                },
            },
            AccountUsageWindowQuery {
                account_id: "acct_quota_window".to_owned(),
                key: "long".to_owned(),
                range: TimeRange {
                    start: now - TimeDelta::hours(7),
                    end: now + TimeDelta::minutes(1),
                },
            },
        ])
        .await
        .expect("load quota window usage");
    usage.sort_by(|left, right| left.key.cmp(&right.key));

    assert_eq!(usage[0].key, "long");
    assert_eq!(usage[0].usage.total_tokens, Some(720));
    assert_eq!(usage[0].usage.models.len(), 2);
    assert_eq!(
        usage[0]
            .usage
            .models
            .iter()
            .map(|model| (model.model.as_str(), model.total_tokens))
            .collect::<Vec<_>>(),
        [
            ("gpt-window-older", Some(20)),
            ("gpt-window-recent", Some(700)),
        ],
    );
    assert_eq!(usage[0].usage.costs.len(), 1);
    assert_eq!(usage[0].usage.costs[0].currency, "USD");
    assert_eq!(usage[0].usage.costs[0].amount.as_str(), "3.75");
    assert_eq!(usage[0].usage.models[0].costs[0].amount.as_str(), "2.5");
    assert_eq!(usage[0].usage.models[1].costs[0].amount.as_str(), "1.25");
    assert_eq!(usage[1].key, "short");
    assert_eq!(usage[1].usage.total_tokens, Some(700));
    assert_eq!(usage[1].usage.costs.len(), 1);
    assert_eq!(usage[1].usage.costs[0].currency, "USD");
    assert_eq!(usage[1].usage.costs[0].amount.as_str(), "1.25");
    assert_eq!(usage[1].usage.models.len(), 1);
    assert_eq!(usage[1].usage.models[0].model, "gpt-window-recent");
    assert_eq!(usage[1].usage.models[0].total_tokens, Some(700));

    database.close().await;
}

#[tokio::test]
async fn terminal_admin_quota_window_usage_should_include_only_statusless_websocket() {
    let Some(database) = TestDatabase::create("provider_account_quota_window_websocket").await
    else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    repository
        .insert_provider_account(account(
            "acct_quota_window_websocket",
            "user-quota-window-websocket",
        ))
        .await
        .expect("insert WebSocket quota window account");
    let now = Utc::now();
    for seed in [
        ModelRequestSeed {
            request_id: "req_quota_window_websocket",
            account_id: "acct_quota_window_websocket",
            provider_kind: "openai",
            model: "gpt-window-websocket",
            total_tokens: 13,
            cost_amount: "1.50",
            started_at: now - TimeDelta::minutes(2),
        },
        ModelRequestSeed {
            request_id: "req_quota_window_statusless_http",
            account_id: "acct_quota_window_websocket",
            provider_kind: "openai",
            model: "gpt-window-statusless-http",
            total_tokens: 29,
            cost_amount: "2.50",
            started_at: now - TimeDelta::minutes(1),
        },
    ] {
        seed_model_request(&database.pool, seed)
            .await
            .expect("seed statusless quota window request");
    }
    sqlx::query(
        "update model_requests
         set client_transport = case id
               when 'req_quota_window_websocket' then 'websocket'
               else 'http_sse'
             end,
             client_status_code = null
         where id in ('req_quota_window_websocket', 'req_quota_window_statusless_http')",
    )
    .execute(&database.pool)
    .await
    .expect("make quota window requests statusless");

    let usage = admin_account_store(&database.pool)
        .load_account_usage_by_windows(&[AccountUsageWindowQuery {
            account_id: "acct_quota_window_websocket".to_owned(),
            key: "statusless".to_owned(),
            range: TimeRange {
                start: now - TimeDelta::hours(1),
                end: now + TimeDelta::minutes(1),
            },
        }])
        .await
        .expect("load statusless quota window usage");

    assert_eq!(
        (
            usage[0].usage.request_count,
            usage[0].usage.success_count,
            usage[0].usage.total_tokens,
            usage[0].usage.costs[0].amount.as_str(),
            usage[0].usage.models[0].model.as_str(),
        ),
        (1, 1, Some(13), "1.5", "gpt-window-websocket"),
    );

    database.close().await;
}

#[tokio::test]
async fn terminal_admin_mutations_keep_revision_account_and_audit_atomic() {
    let Some(database) = TestDatabase::create("provider_account_terminal_mutation").await else {
        return;
    };
    PgProviderAccountRepository::new(database.pool.clone())
        .insert_provider_account(account("acct_terminal_mutation", "user-terminal-mutation"))
        .await
        .expect("insert mutation account");
    let store = admin_account_store(&database.pool);
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "request_terminal_mutation".to_owned(),
    };

    let result = store
        .update_account(
            UpdateAccount {
                dispatch_hours: None,
                model_access: Default::default(),
                outbound_proxy: None,
                account_id: "acct_terminal_mutation".to_owned(),
                enabled: false,
                concurrency_limit: None,
                weight: gateway_core::account::AccountWeight::DEFAULT,
                group_ids: Vec::new(),
            },
            &context,
        )
        .await
        .expect("disable account atomically");
    assert_eq!(result.config_revision.get(), 2);
    let enabled: bool = sqlx::query_scalar(
        "select enabled from provider_accounts where id = 'acct_terminal_mutation'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("read disabled state");
    assert!(!enabled);

    let revision = store
        .delete_accounts(
            DeleteAccounts {
                account_ids: vec!["acct_terminal_mutation".to_owned()],
            },
            &context,
        )
        .await
        .expect("delete disabled account atomically");
    assert_eq!(revision.get(), 3);
    assert_eq!(
        account_count(&database.pool, "acct_terminal_mutation").await,
        0
    );
    let audit_rows: Vec<(String, i64, Vec<String>)> = sqlx::query_as(
        "select action, config_revision, changed_fields
         from admin_audit_events order by config_revision",
    )
    .fetch_all(&database.pool)
    .await
    .expect("load terminal account audits");
    assert_eq!(
        audit_rows,
        vec![
            (
                "update".to_owned(),
                2,
                vec![
                    "enabled".to_owned(),
                    "concurrency_limit".to_owned(),
                    "weight".to_owned(),
                    "groups".to_owned(),
                ],
            ),
            ("delete".to_owned(), 3, Vec::new()),
        ]
    );

    database.close().await;
}

#[tokio::test]
async fn account_proxy_edits_preserve_credentials_and_clear_egress_without_audit_secrets() {
    let Some(database) = TestDatabase::create("account_proxy").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let mut seed = account("acct_proxy", "proxy-user");
    seed.outbound_proxy = Some(
        gateway_core::account::OutboundProxy::parse("http://initial:secret@127.0.0.1:18080")
            .unwrap(),
    );
    repository.insert_provider_account(seed).await.unwrap();
    let store = admin_account_store(&database.pool);
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "proxy-edit".to_owned(),
    };
    let command = UpdateAccount {
        dispatch_hours: None,
        account_id: "acct_proxy".to_owned(),
        enabled: true,
        concurrency_limit: None,
        weight: gateway_core::account::AccountWeight::DEFAULT,
        group_ids: vec![],
        outbound_proxy: None,
        model_access: None,
    };
    store
        .update_account(command.clone(), &context)
        .await
        .unwrap();
    let read = || async {
        sqlx::query_as::<_, (Option<String>, i64)>("select outbound_proxy_url, credential_revision from provider_accounts where id = 'acct_proxy'").fetch_one(&database.pool).await.unwrap()
    };
    assert_eq!(
        read().await,
        (Some("http://initial:secret@127.0.0.1:18080/".to_owned()), 1)
    );
    store
        .update_account(
            UpdateAccount {
                outbound_proxy: Some(gateway_admin::model::proxies::AccountProxySelection::Url(
                    gateway_core::account::OutboundProxy::parse(
                        "socks5h://next:new-secret@127.0.0.1:1080",
                    )
                    .unwrap(),
                )),
                ..command.clone()
            },
            &context,
        )
        .await
        .unwrap();
    assert_eq!(read().await.1, 1);
    store
        .update_account(
            UpdateAccount {
                outbound_proxy: Some(gateway_admin::model::proxies::AccountProxySelection::Direct),
                ..command
            },
            &context,
        )
        .await
        .unwrap();
    assert_eq!(read().await, (None, 1));
    let audits: Vec<serde_json::Value> =
        sqlx::query_scalar("select to_jsonb(a) from admin_audit_events a")
            .fetch_all(&database.pool)
            .await
            .unwrap();
    assert!(!serde_json::to_string(&audits).unwrap().contains("secret"));
    database.close().await;
}

#[tokio::test]
async fn account_recovery_resets_status_facts_without_changing_credentials_or_scheduling() {
    const GROUP_ID: &str = "grp_00000000000000000000000000000070";
    let Some(database) = TestDatabase::create("provider_account_recovery").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let mut seeded = account("acct_recovery", "user-recovery");
    seeded.enabled = false;
    seeded.concurrency_limit = gateway_core::account::AccountConcurrencyLimit::new(7);
    seeded.weight = gateway_core::account::AccountWeight::new(25).expect("weight");
    seeded.credential_state = CredentialState::Invalid;
    repository
        .insert_provider_account(seeded)
        .await
        .expect("insert recoverable account");
    let observed_at = SystemTime::now();
    repository
        .compare_and_swap_quota(QuotaObservation {
            plan_type: None,
            account_id: ProviderAccountId::new("acct_recovery").expect("account ID"),
            expected_revision: CredentialRevision::new(1).expect("credential revision"),
            quota: OpaqueProviderData::new(
                json!({
                    "rate_limit": {
                        "allowed": false,
                        "primary_window": {"used_percent": 100, "reset_at": 1_900_000_000}
                    }
                })
                .as_object()
                .expect("quota object")
                .clone(),
            ),
            observed_at,
            state: QuotaState::exhausted(
                QuotaEvidence::UsageLimitReached,
                observed_at,
                Some(observed_at + Duration::from_secs(60)),
            ),
        })
        .await
        .expect("persist exhausted quota");
    sqlx::query(
        "update provider_accounts
         set last_error_reason = 'credential_invalid',
             last_error_message = 'invalid credential',
             access_token_expires_at = now() - interval '1 hour'
         where id = 'acct_recovery'",
    )
    .execute(&database.pool)
    .await
    .expect("seed account error");
    sqlx::query(
        "insert into account_groups (id, name, description, color, enabled, created_at, updated_at)
         values ($1, 'Recovery group', null, '#2563EBFF', true, now(), now())",
    )
    .bind(GROUP_ID)
    .execute(&database.pool)
    .await
    .expect("insert recovery group");
    sqlx::query(
        "insert into account_group_accounts (account_group_id, provider_account_id, created_at)
         values ($1, 'acct_recovery', now())",
    )
    .bind(GROUP_ID)
    .execute(&database.pool)
    .await
    .expect("assign recovery group");
    let before: (serde_json::Value, i64) = sqlx::query_as(
        "select provider_credentials_json, credential_revision
         from provider_accounts where id = 'acct_recovery'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load account before recovery");
    let store = admin_account_store(&database.pool);

    let result = store
        .recover_account(
            &ProviderAccountId::new("acct_recovery").expect("account ID"),
            &MutationContext {
                actor: MutationActor::System,
                request_id: "request_account_recovery".to_owned(),
            },
        )
        .await
        .expect("recover account");

    assert_eq!(result.config_revision.get(), 2);
    let current = sqlx::query_as::<_, RecoveredAccountRow>(
        "select enabled, credential_state, quota_access_state, quota_evidence,
                last_error_message, provider_quota_json, concurrency_limit, weight,
                provider_credentials_json, credential_revision, access_token_expires_at
         from provider_accounts where id = 'acct_recovery'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load recovered account");
    assert!(current.enabled);
    assert_eq!(current.credential_state, "ready");
    assert_eq!(current.quota_access_state, "allowed");
    assert!(current.quota_evidence.is_none());
    assert!(current.last_error_message.is_none());
    assert!(current.provider_quota_json.is_none());
    assert_eq!((current.concurrency_limit, current.weight), (Some(7), 25));
    assert_eq!(
        (
            current.provider_credentials_json,
            current.credential_revision,
        ),
        before
    );
    assert!(current.access_token_expires_at.is_none());
    assert_eq!(
        account_group_ids(&database.pool, "acct_recovery").await,
        [GROUP_ID]
    );
    assert_eq!(
        audit_count(&database.pool, "request_account_recovery").await,
        1
    );

    database.close().await;
}

#[tokio::test]
async fn terminal_batch_update_replaces_state_and_groups_once_or_rolls_back_everything() {
    const GROUP_ID: &str = "grp_00000000000000000000000000000071";
    let Some(database) = TestDatabase::create("provider_account_batch_update").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    for (account_id, upstream_user_id) in [
        ("acct_batch_a", "user-batch-a"),
        ("acct_batch_b", "user-batch-b"),
    ] {
        repository
            .insert_provider_account(account(account_id, upstream_user_id))
            .await
            .expect("insert batch account");
    }
    sqlx::query(
        "insert into account_groups (id, name, description, color, enabled, created_at, updated_at)
         values ($1, 'Batch group', null, '#2563EBFF', true, now(), now())",
    )
    .bind(GROUP_ID)
    .execute(&database.pool)
    .await
    .expect("insert batch account group");
    let store = admin_account_store(&database.pool);
    let account_ids = vec!["acct_batch_a".to_owned(), "acct_batch_b".to_owned()];
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "request_batch_update".to_owned(),
    };

    let result = store
        .batch_update_accounts(
            BatchUpdateAccounts {
                dispatch_hours: None,
                quota_usage_limits: None,
                auto_use_quota_credits: None,
                model_access: Default::default(),
                outbound_proxy: None,
                account_ids: account_ids.clone(),
                enabled: Some(false),
                concurrency_limit: Some(gateway_core::account::AccountConcurrencyLimit::new(7)),
                weight: Some(gateway_core::account::AccountWeight::new(25).expect("weight")),
                group_ids: Some(vec![AccountGroupId::new(GROUP_ID).expect("group ID")]),
            },
            &context,
        )
        .await
        .expect("batch update accounts");

    assert_eq!(result.config_revision.get(), 2);
    assert_eq!(result.account_ids.len(), 2);
    let scheduling: Vec<(bool, Option<i64>, i16)> = sqlx::query_as(
        "select enabled, concurrency_limit, weight
         from provider_accounts where id = any($1::text[]) order by id",
    )
    .bind(&account_ids)
    .fetch_all(&database.pool)
    .await
    .expect("load batch account state");
    assert_eq!(scheduling, [(false, Some(7), 25), (false, Some(7), 25)]);
    for account_id in &account_ids {
        assert_eq!(
            account_group_ids(&database.pool, account_id).await,
            [GROUP_ID]
        );
    }
    assert_eq!(audit_count(&database.pool, &context.request_id).await, 1);

    let revision_before_failure = current_revision(&database.pool).await;
    let audit_before_failure = audit_count(&database.pool, &context.request_id).await;
    store
        .batch_update_accounts(
            BatchUpdateAccounts {
                dispatch_hours: None,
                quota_usage_limits: None,
                auto_use_quota_credits: None,
                model_access: Default::default(),
                outbound_proxy: None,
                account_ids: account_ids.clone(),
                enabled: Some(true),
                concurrency_limit: Some(None),
                weight: Some(gateway_core::account::AccountWeight::DEFAULT),
                group_ids: Some(vec![
                    AccountGroupId::new("grp_00000000000000000000000000000072")
                        .expect("missing group ID"),
                ]),
            },
            &context,
        )
        .await
        .expect_err("missing group must roll back the batch");

    assert_eq!(
        current_revision(&database.pool).await,
        revision_before_failure
    );
    assert_eq!(
        audit_count(&database.pool, &context.request_id).await,
        audit_before_failure
    );
    let scheduling: Vec<(bool, Option<i64>, i16)> = sqlx::query_as(
        "select enabled, concurrency_limit, weight
         from provider_accounts where id = any($1::text[]) order by id",
    )
    .bind(&account_ids)
    .fetch_all(&database.pool)
    .await
    .expect("load rolled back account state");
    assert_eq!(scheduling, [(false, Some(7), 25), (false, Some(7), 25)]);
    for account_id in &account_ids {
        assert_eq!(
            account_group_ids(&database.pool, account_id).await,
            [GROUP_ID]
        );
    }

    database.close().await;
}

#[tokio::test]
async fn terminal_admin_delete_removes_enabled_accounts_in_one_transaction() {
    let Some(database) = TestDatabase::create("provider_account_enabled_delete").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    for (account_id, upstream_user_id) in [
        ("acct_enabled_delete_a", "user-enabled-delete-a"),
        ("acct_enabled_delete_b", "user-enabled-delete-b"),
    ] {
        repository
            .insert_provider_account(account(account_id, upstream_user_id))
            .await
            .expect("insert enabled account");
    }

    let revision = admin_account_store(&database.pool)
        .delete_accounts(
            DeleteAccounts {
                account_ids: vec![
                    "acct_enabled_delete_a".to_owned(),
                    "acct_enabled_delete_b".to_owned(),
                ],
            },
            &MutationContext {
                actor: MutationActor::System,
                request_id: "request_enabled_delete".to_owned(),
            },
        )
        .await
        .expect("delete enabled account atomically");

    assert_eq!(revision.get(), 2);
    assert_eq!(
        account_count(&database.pool, "acct_enabled_delete_a").await
            + account_count(&database.pool, "acct_enabled_delete_b").await,
        0
    );
    database.close().await;
}

#[tokio::test]
async fn admin_import_updates_the_same_verified_identity_without_rebinding_it() {
    let Some(database) = TestDatabase::create("provider_account_admin_upsert").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let scope = ProviderAccountAdminScope {
        provider_kind: "openai".to_owned(),
    };
    let imported = repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![account("acct_admin_upsert", "user-admin-upsert")],
            audit: audit("audit_admin_upsert_create", "import", "acct_admin_upsert"),
        })
        .await
        .expect("create imported account");
    assert_eq!(imported.account_ids(), ["acct_admin_upsert"]);
    assert_eq!(imported.accounts[0].credential_revision.get(), 1);
    sqlx::query(
        "update provider_accounts
         set provider_quota_json = '{}'::jsonb, quota_observed_at = now(), updated_at = now()
         where id = 'acct_admin_upsert'",
    )
    .execute(&database.pool)
    .await
    .expect("seed stale quota");

    let mut updated = account("acct_admin_reimport", "user-admin-upsert");
    updated.name = "updated import".to_owned();
    updated.provider_credentials_json = credential_json("updated-import-secret");
    updated.credential_state = CredentialState::Banned;
    let imported = repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![updated],
            audit: audit("audit_admin_upsert_update", "import", "acct_admin_upsert"),
        })
        .await
        .expect("update the same imported identity");
    assert_eq!(imported.account_ids(), ["acct_admin_upsert"]);
    assert_eq!(imported.accounts[0].credential_revision.get(), 2);
    let revision = imported.config_revision;
    assert_eq!(revision.get(), 3);
    let row: (
        String,
        serde_json::Value,
        i64,
        Option<serde_json::Value>,
        String,
    ) = sqlx::query_as(
        "select name, provider_credentials_json, credential_revision, provider_quota_json,
                credential_state
         from provider_accounts where id = 'acct_admin_upsert'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load updated import");
    assert_eq!(row.0, "updated import");
    assert_eq!(row.1["access_token"], "updated-import-secret");
    assert_eq!(row.2, 2);
    assert!(
        row.3.is_none(),
        "credential replacement must clear stale quota"
    );
    assert_eq!(row.4, "banned");

    repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope,
            accounts: vec![account("acct_admin_upsert", "another-user")],
            audit: audit("audit_admin_upsert_rebind", "import", "acct_admin_upsert"),
        })
        .await
        .expect_err("an existing account ID must not be rebound");
    assert_eq!(current_revision(&database.pool).await, 3);

    database.close().await;
}

#[tokio::test]
async fn authorization_create_returns_existing_account_id_when_identity_is_upserted() {
    let Some(database) = TestDatabase::create("provider_account_authorization_upsert").await else {
        return;
    };
    PgProviderAccountRepository::new(database.pool.clone())
        .insert_provider_account(account(
            "acct_authorization_existing",
            "user-authorization-upsert",
        ))
        .await
        .expect("seed existing authorized identity");
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "request_authorization_upsert".to_owned(),
    };
    let provider_kind = ProviderKind::new("openai").expect("OpenAI Provider kind");
    let serde_json::Value::Object(provider_material) =
        json!({ "access_token": "authorized-secret" })
    else {
        unreachable!("credential fixture must be an object");
    };

    let result = admin_account_store(&database.pool)
        .commit_authorization(
            AuthorizationCommit {
                settings: Some(gateway_admin::model::accounts::AccountImportSettings {
                    model_access: Default::default(),
                    enabled: false,
                    concurrency_limit: None,
                    weight: gateway_core::account::AccountWeight::new(9).expect("weight"),
                    group_ids: Vec::new(),
                }),
                pending: PendingAuthorizationMutation::new(
                    provider_kind.clone(),
                    AuthorizationMutationTarget::Create {
                        name: "authorized account".to_owned(),
                    },
                    AuthorizationOwnerBinding::from_context(&context),
                ),
                credential: AuthorizationCredentialCommit::Create(PreparedCredentialCreate {
                    model_access: Default::default(),
                    outbound_proxy: None,
                    account_id: ProviderAccountId::new("acct_authorization_candidate")
                        .expect("candidate account ID"),
                    provider_kind,
                    name: "authorized account".to_owned(),
                    email: Some("authorized@example.invalid".to_owned()),
                    upstream_user_id: Some("user-authorization-upsert".to_owned()),
                    upstream_account_id: None,
                    plan_type: Some("free".to_owned()),
                    authentication_kind: "oauth".to_owned(),
                    provider_material: ProviderDocument::new(OpaqueProviderData::new(
                        provider_material,
                    )),
                    has_refresh_token: true,
                    access_token_expires_at: Some(Utc::now() + TimeDelta::hours(1)),
                    next_refresh_at: None,
                    enabled: true,
                    credential_state: CredentialState::Ready,
                    credential_observed_at: Utc::now(),
                }),
            },
            &context,
        )
        .await
        .expect("authorize existing identity");

    assert_eq!(
        (
            result.account_id.as_str(),
            result.credential_revision.map(|revision| revision.get()),
        ),
        ("acct_authorization_existing", Some(2)),
    );
    let settings: (bool, Option<i64>, i16) = sqlx::query_as("select enabled, concurrency_limit, weight from provider_accounts where id = 'acct_authorization_existing'").fetch_one(&database.pool).await.expect("OAuth settings");
    assert_eq!(settings, (false, None, 9));
    database.close().await;
}

#[tokio::test]
async fn authorization_import_rejects_a_saved_proxy_changed_during_oauth() {
    use gateway_admin::{
        model::proxies::{NewProxy, ProxyTestResult, UpdateProxy},
        ports::proxy::ProxyStore,
    };
    let Some(database) = TestDatabase::create("oauth_proxy_guard").await else {
        return;
    };
    let proxies = gateway_store::postgres::PgProxyRepository::new(database.pool.clone());
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "oauth-proxy".to_owned(),
    };
    let original = gateway_core::account::OutboundProxy::parse("http://127.0.0.1:8080").unwrap();
    let saved = proxies
        .create(
            NewProxy {
                location_policy: Default::default(),
                name: "OAuth".to_owned(),
                proxy: original.clone(),
            },
            &context,
        )
        .await
        .unwrap()
        .record;
    let success = ProxyTestResult {
        location: None,
        success: true,
        latency_ms: 1,
        exit_ip: Some("203.0.113.5".parse().unwrap()),
        message: "Connected".to_owned(),
    };
    proxies
        .record_test(&saved.id, saved.revision, success.clone(), &context)
        .await
        .unwrap();
    let replacement = gateway_core::account::OutboundProxy::parse("http://127.0.0.1:9090").unwrap();
    let edited = proxies
        .update(
            UpdateProxy {
                max_websocket_connections: None,
                location_policy: None,
                id: saved.id.clone(),
                revision: saved.revision,
                name: saved.name,
                proxy: Some(replacement.clone()),
            },
            &context,
        )
        .await
        .unwrap()
        .record;
    proxies
        .record_test(&edited.id, edited.revision, success, &context)
        .await
        .unwrap();
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let mut candidate = account("acct_oauth_proxy", "oauth-user");
    candidate.outbound_proxy = Some(original);
    let command = |candidate: NewProviderAccount| ImportProviderAccounts {
        settings: None,
        outbound_proxy: Some(gateway_admin::model::proxies::ImportProxyBinding {
            id: saved.id.clone(),
            proxy: candidate.outbound_proxy.clone().unwrap(),
        }),
        scope: ProviderAccountAdminScope {
            provider_kind: "openai".to_owned(),
        },
        accounts: vec![candidate],
        audit: audit("audit_oauth_proxy", "authorize", "acct_oauth_proxy"),
    };
    assert!(
        repository
            .import_provider_accounts(command(candidate.clone()))
            .await
            .is_err()
    );
    assert_eq!(account_count(&database.pool, "acct_oauth_proxy").await, 0);
    candidate.outbound_proxy = Some(replacement);
    repository
        .import_provider_accounts(command(candidate))
        .await
        .unwrap();
    assert_eq!(
        proxies
            .list_accounts(gateway_admin::model::proxies::ProxyAccountListQuery {
                proxy_id: saved.id.clone(),
                page: 1,
                page_size: gateway_admin::model::PageSize::new(20).unwrap(),
                search: String::new(),
            })
            .await
            .unwrap()
            .items[0]
            .id,
        "acct_oauth_proxy"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from outbound_proxies")
            .fetch_one(&database.pool)
            .await
            .unwrap(),
        1
    );
    database.close().await;
}

#[tokio::test]
async fn core_refresh_cas_updates_profile_and_credential_under_one_revision() {
    let Some(database) = TestDatabase::create("provider_account_core_refresh").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    repository
        .insert_provider_account(NewProviderAccount {
            model_access: Default::default(),
            outbound_proxy: None,
            id: "acct_core_refresh".to_owned(),
            provider_kind: "xai".to_owned(),
            name: "before refresh".to_owned(),
            email: Some("before@example.invalid".to_owned()),
            upstream_user_id: Some("upstream-core-refresh".to_owned()),
            upstream_account_id: None,
            plan_type: Some("free".to_owned()),
            authentication_kind: "oauth".to_owned(),
            provider_credentials_json: credential_json("before-secret"),
            has_refresh_token: false,
            access_token_expires_at: Some(Utc::now() + TimeDelta::minutes(5)),
            next_refresh_at: None,
            enabled: true,
            concurrency_limit: None,
            weight: gateway_core::account::AccountWeight::DEFAULT,
            credential_state: CredentialState::Ready,
            credential_observed_at: Utc::now(),
        })
        .await
        .expect("seed provider account");
    sqlx::query(
        "update provider_accounts
         set last_error_reason = 'access_token_expired',
             last_error_message = 'stale refresh failure'
         where id = 'acct_core_refresh'",
    )
    .execute(&database.pool)
    .await
    .expect("seed refresh failure details");

    let account_id = ProviderAccountId::new("acct_core_refresh").expect("account ID");
    let quota_observed_at = SystemTime::now();
    let quota_reset_at = quota_observed_at
        .checked_add(Duration::from_secs(3_600))
        .expect("quota reset time");
    assert_eq!(
        repository
            .apply_quota_access(QuotaAccessChange {
                account_id: account_id.clone(),
                expected_revision: CredentialRevision::new(1).expect("credential revision"),
                state: QuotaState::exhausted(
                    QuotaEvidence::UsageLimitReached,
                    quota_observed_at,
                    Some(quota_reset_at),
                ),
            })
            .await
            .expect("seed quota exhaustion"),
        QuotaWriteOutcome::Updated
    );
    let state_observed_at = SystemTime::now();
    let refreshed = CredentialCasUpdate::new(
        account_id.clone(),
        CredentialRevision::new(1).expect("credential revision"),
        ProviderAccountUpdate {
            account_id: account_id.clone(),
            name: "after refresh".to_owned(),
            email: Some("after@example.invalid".to_owned()),
            plan_type: Some("premium".to_owned()),
        },
        plaintext_credential("after-secret"),
        true,
        Some(SystemTime::now() + Duration::from_secs(3_600)),
        Some(SystemTime::now() + Duration::from_secs(1_800)),
    )
    .expect("valid refresh update")
    .with_account_state(CredentialState::Ready, state_observed_at, None, None);
    assert_eq!(
        repository
            .compare_and_swap_credential(refreshed)
            .await
            .expect("refresh credential"),
        CredentialCasOutcome::Updated(
            CredentialRevision::new(2).expect("updated credential revision")
        )
    );

    let row = sqlx::query_as::<_, CoreRefreshRow>(
        "select name, email, plan_type, provider_credentials_json, credential_revision,
                credential_state, last_error_reason, last_error_message,
                quota_access_state, quota_evidence, quota_access_observed_at, quota_reset_at
         from provider_accounts where id = 'acct_core_refresh'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load refreshed account");
    assert_eq!(row.name, "after refresh");
    assert_eq!(row.email.as_deref(), Some("after@example.invalid"));
    assert_eq!(row.plan_type.as_deref(), Some("premium"));
    assert_eq!(
        row.provider_credentials_json["access_token"],
        "after-secret"
    );
    assert_eq!(row.credential_revision, 2);
    assert_eq!(row.credential_state, "ready");
    assert_eq!(row.last_error_reason, None);
    assert_eq!(row.last_error_message, None);
    assert_eq!(row.quota_access_state, "exhausted");
    assert_eq!(row.quota_evidence.as_deref(), Some("usage_limit_reached"));
    assert_eq!(
        row.quota_access_observed_at
            .map(|value| value.timestamp_micros()),
        Some(chrono::DateTime::<Utc>::from(quota_observed_at).timestamp_micros())
    );
    assert_eq!(
        row.quota_reset_at.map(|value| value.timestamp_micros()),
        Some(chrono::DateTime::<Utc>::from(quota_reset_at).timestamp_micros())
    );

    assert!(
        repository
            .load_credential(
                &account_id,
                CredentialRevision::new(1).expect("stale credential revision"),
            )
            .await
            .is_err()
    );
    let current = repository
        .load_current_credential(&account_id)
        .await
        .expect("load current credential without a caller revision");
    assert_eq!(current.account.revision().get(), 2);
    assert_eq!(
        current.credential.expose_to_provider()["access_token"],
        "after-secret"
    );

    let stale = CredentialCasUpdate::new(
        account_id.clone(),
        CredentialRevision::new(1).expect("stale credential revision"),
        ProviderAccountUpdate {
            account_id,
            name: "must not persist".to_owned(),
            email: None,
            plan_type: None,
        },
        plaintext_credential("must-not-persist"),
        false,
        Some(SystemTime::now() + Duration::from_secs(3_600)),
        None,
    )
    .expect("valid stale update");
    assert_eq!(
        repository
            .compare_and_swap_credential(stale)
            .await
            .expect("stale CAS is an outcome"),
        CredentialCasOutcome::Conflict
    );
    let unchanged: (String, serde_json::Value, i64) = sqlx::query_as(
        "select name, provider_credentials_json, credential_revision
         from provider_accounts where id = 'acct_core_refresh'",
    )
    .fetch_one(&database.pool)
    .await
    .expect("load account after stale CAS");
    assert_eq!(unchanged.0, "after refresh");
    assert_eq!(unchanged.1["access_token"], "after-secret");
    assert_eq!(unchanged.2, 2);
    assert_eq!(
        current_revision(&database.pool).await,
        1,
        "credential refresh advances only credential_revision"
    );

    database.close().await;
}

#[tokio::test]
async fn provider_account_admin_mutations_are_scoped_audited_and_atomic() {
    let Some(database) = TestDatabase::create("provider_account_admin").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let scope = ProviderAccountAdminScope {
        provider_kind: "openai".to_owned(),
    };

    let imported = repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![
                account("acct_admin_a", "user-admin-a"),
                account("acct_admin_b", "user-admin-b"),
            ],
            audit: audit("audit_account_batch", "import_batch", "provider_accounts"),
        })
        .await
        .expect("import provider accounts");
    assert_eq!(imported.config_revision.get(), 2);
    let ready: (bool, String) =
        sqlx::query_as("select enabled, credential_state from provider_accounts where id = $1")
            .bind("acct_admin_a")
            .fetch_one(&database.pool)
            .await
            .expect("load ready imported account");
    assert_eq!(ready, (true, "ready".to_owned()));
    let second: (bool, String) =
        sqlx::query_as("select enabled, credential_state from provider_accounts where id = $1")
            .bind("acct_admin_b")
            .fetch_one(&database.pool)
            .await
            .expect("load cooldown imported account");
    assert_eq!(second, (true, "ready".to_owned()));

    repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![
                account("acct_admin_transient", "user-admin-transient"),
                account("acct_admin_a", "user-admin-duplicate"),
            ],
            audit: audit(
                "audit_account_failed_batch",
                "import_batch",
                "provider_accounts",
            ),
        })
        .await
        .expect_err("duplicate batch row must roll back the entire import");
    assert_eq!(current_revision(&database.pool).await, 2);
    assert_eq!(
        account_count(&database.pool, "acct_admin_transient").await,
        0
    );

    let wrong_scope = ProviderAccountAdminScope {
        provider_kind: "xai".to_owned(),
    };
    let wrong_scope_error = repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope: wrong_scope,
            profile: profile("acct_admin_a", "wrong scope"),
            replacement_identity: None,
            credential: credential_update("acct_admin_a", 1, "wrong-scope-secret"),
            audit: audit("audit_wrong_scope", "rotate", "acct_admin_a"),
        })
        .await
        .expect_err("Provider endpoint must not rotate another Provider account");
    assert!(matches!(
        wrong_scope_error,
        StoreError::Conflict {
            kind: ConflictKind::StaleRevision,
            ..
        }
    ));
    assert_eq!(current_revision(&database.pool).await, 2);

    sqlx::query(
        "update provider_accounts
         set credential_state = 'expired'
         where id = $1",
    )
    .bind("acct_admin_a")
    .execute(&database.pool)
    .await
    .expect("seed stale credential state");

    let rotation = repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope: scope.clone(),
            profile: profile("acct_admin_a", "rotated account"),
            replacement_identity: Some(ProviderAccountIdentity::new(
                "user-admin-rebound".to_owned(),
                Some("workspace-admin-rebound".to_owned()),
            )),
            credential: credential_update("acct_admin_a", 1, "rotated-secret"),
            audit: audit("audit_account_rotate", "rotate", "acct_admin_a"),
        })
        .await
        .expect("rotate provider account");
    assert_eq!(rotation.config_revision.get(), 3);
    assert_eq!(rotation.credential_revision.get(), 2);
    let restored: (String, String, Option<String>) = sqlx::query_as(
        "select credential_state, upstream_user_id, upstream_account_id
         from provider_accounts where id = $1",
    )
    .bind("acct_admin_a")
    .fetch_one(&database.pool)
    .await
    .expect("load restored account state");
    assert_eq!(
        restored,
        (
            "ready".to_owned(),
            "user-admin-rebound".to_owned(),
            Some("workspace-admin-rebound".to_owned()),
        )
    );

    let identity_conflict = repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope: scope.clone(),
            profile: profile("acct_admin_a", "must roll back"),
            replacement_identity: Some(ProviderAccountIdentity::new(
                "user-admin-b".to_owned(),
                None,
            )),
            credential: credential_update("acct_admin_a", 2, "must-not-persist"),
            audit: audit(
                "audit_account_identity_conflict",
                "reauthorize",
                "acct_admin_a",
            ),
        })
        .await
        .expect_err("upstream identity collision must roll back rotation");
    assert!(matches!(
        identity_conflict,
        StoreError::Conflict {
            kind: ConflictKind::InvalidTransition,
            ..
        }
    ));
    assert_eq!(current_revision(&database.pool).await, 3);
    let unchanged: (String, serde_json::Value, i64, String, Option<String>) = sqlx::query_as(
        "select name, provider_credentials_json, credential_revision,
                upstream_user_id, upstream_account_id
         from provider_accounts where id = $1",
    )
    .bind("acct_admin_a")
    .fetch_one(&database.pool)
    .await
    .expect("load account after identity collision");
    assert_eq!(unchanged.0, "rotated account");
    assert_eq!(unchanged.1["access_token"], "rotated-secret");
    assert_eq!(unchanged.2, 2);
    assert_eq!(unchanged.3, "user-admin-rebound");
    assert_eq!(unchanged.4.as_deref(), Some("workspace-admin-rebound"));

    let revision = repository
        .batch_update_provider_accounts_admin(BatchUpdateProviderAccountsAdmin {
            dispatch_hours: None,
            quota_usage_limits: None,
            auto_use_quota_credits: None,
            model_access: Default::default(),
            outbound_proxy: None,
            account_ids: vec!["acct_admin_a".to_owned()],
            enabled: Some(false),
            concurrency_limit: Some(None),
            weight: Some(gateway_core::account::AccountWeight::DEFAULT),
            group_ids: Some(Vec::new()),
            audit: audit("audit_account_disable", "disable", "acct_admin_a"),
        })
        .await
        .expect("disable provider account");
    assert_eq!(revision.get(), 4);
    let exports = repository
        .export_provider_accounts(
            scope.clone(),
            vec!["acct_admin_b".to_owned(), "acct_admin_a".to_owned()],
        )
        .await
        .expect("export selected provider accounts");
    assert_eq!(exports[0].summary.id, "acct_admin_b");
    assert_eq!(exports[1].summary.id, "acct_admin_a");
    assert!(!format!("{exports:?}").contains("rotated-secret"));

    let revision = repository
        .delete_provider_accounts_admin(DeleteProviderAccounts {
            scope,
            account_ids: vec!["acct_admin_a".to_owned(), "acct_admin_b".to_owned()],
            audit: audit("audit_account_delete", "delete", "provider_accounts"),
        })
        .await
        .expect("delete selected accounts regardless of enabled state");
    assert_eq!(revision.get(), 5);
    assert_eq!(account_count(&database.pool, "acct_admin_a").await, 0);
    assert_eq!(account_count(&database.pool, "acct_admin_b").await, 0);
    let audit_count: i64 = sqlx::query_scalar("select count(*) from admin_audit_events")
        .fetch_one(&database.pool)
        .await
        .expect("count provider account audits");
    assert_eq!(audit_count, 4);

    database.close().await;
}

#[tokio::test]
async fn credential_rotation_and_settings_share_one_transaction() {
    use gateway_admin::model::proxies::AccountProxySelection;
    use gateway_core::account::{AccountConcurrencyLimit, AccountWeight};

    const ACCOUNT_ID: &str = "acct_combined_save";
    const GROUP_ID: &str = "grp_00000000000000000000000000000091";
    let Some(database) = TestDatabase::create("combined_account_save").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    repository
        .insert_provider_account(account(ACCOUNT_ID, "combined-save-user"))
        .await
        .expect("seed account");
    sqlx::query(
        "insert into account_groups (id, name, color, created_at, updated_at)
         values ($1, 'Combined save', '#2563EBFF', now(), now())",
    )
    .bind(GROUP_ID)
    .execute(&database.pool)
    .await
    .expect("seed group");
    let settings = UpdateAccount {
        dispatch_hours: None,
        account_id: ACCOUNT_ID.to_owned(),
        enabled: false,
        concurrency_limit: Some(AccountConcurrencyLimit::new(3).unwrap()),
        weight: AccountWeight::new(7).unwrap(),
        group_ids: vec![AccountGroupId::new(GROUP_ID).unwrap()],
        model_access: None,
        outbound_proxy: Some(AccountProxySelection::Direct),
    };
    let scope = ProviderAccountAdminScope {
        provider_kind: "openai".to_owned(),
    };
    let result = repository
        .rotate_provider_account(RotateProviderAccount {
            scope: scope.clone(),
            profile: profile(ACCOUNT_ID, "combined save"),
            replacement_identity: None,
            credential: credential_update(ACCOUNT_ID, 1, "combined-secret"),
            settings: Some(settings.clone()),
            audit: audit("audit_combined_save", "rotate", ACCOUNT_ID),
        })
        .await
        .expect("save credentials and settings");
    assert_eq!(result.config_revision.get(), 2);
    assert_eq!(result.credential_revision.get(), 2);
    let before: serde_json::Value =
        sqlx::query_scalar("select to_jsonb(account) from provider_accounts account where id = $1")
            .bind(ACCOUNT_ID)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(
        before["provider_credentials_json"]["access_token"],
        "combined-secret"
    );
    assert_eq!(before["enabled"], false);
    assert_eq!(before["concurrency_limit"], 3);
    assert_eq!(before["weight"], 7);
    assert_eq!(
        account_group_ids(&database.pool, ACCOUNT_ID).await,
        [GROUP_ID]
    );

    for (case, expected_revision, invalid_settings) in [
        (
            "missing_group",
            2,
            UpdateAccount {
                enabled: true,
                group_ids: vec![
                    AccountGroupId::new("grp_00000000000000000000000000000092").unwrap(),
                ],
                ..settings.clone()
            },
        ),
        (
            "missing_proxy",
            2,
            UpdateAccount {
                outbound_proxy: Some(AccountProxySelection::Saved("missing_proxy".to_owned())),
                ..settings.clone()
            },
        ),
        (
            "stale_credential",
            1,
            UpdateAccount {
                enabled: true,
                ..settings.clone()
            },
        ),
    ] {
        repository
            .rotate_provider_account(RotateProviderAccount {
                scope: scope.clone(),
                profile: profile(ACCOUNT_ID, "must not persist"),
                replacement_identity: None,
                credential: credential_update(ACCOUNT_ID, expected_revision, "must-not-persist"),
                settings: Some(invalid_settings),
                audit: audit(&format!("audit_{case}"), "rotate", ACCOUNT_ID),
            })
            .await
            .expect_err("failed combined save must roll back all mutations");
        let after: serde_json::Value = sqlx::query_scalar(
            "select to_jsonb(account) from provider_accounts account where id = $1",
        )
        .bind(ACCOUNT_ID)
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert_eq!(after, before, "{case}");
        assert_eq!(
            account_group_ids(&database.pool, ACCOUNT_ID).await,
            [GROUP_ID]
        );
        assert_eq!(current_revision(&database.pool).await, 2);
        let audit_count: i64 = sqlx::query_scalar("select count(*) from admin_audit_events")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert_eq!(audit_count, 1, "{case}");
    }
    database.close().await;
}

#[tokio::test]
async fn provider_account_import_and_reauthorization_preserve_existing_memberships() {
    const GROUP_ID: &str = "grp_00000000000000000000000000000091";
    let Some(database) = TestDatabase::create("provider_account_group_assignment").await else {
        return;
    };
    sqlx::query(
        "insert into account_groups
         (id, name, description, color, enabled, created_at, updated_at)
         values ($1, 'Credential group', null, '#2563EBFF', true, now(), now())",
    )
    .bind(GROUP_ID)
    .execute(&database.pool)
    .await
    .expect("seed account group");
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let scope = ProviderAccountAdminScope {
        provider_kind: "openai".to_owned(),
    };
    let imported = repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![account("acct_grouped_import", "user-grouped-import")],
            audit: audit("audit_grouped_import", "import", "acct_grouped_import"),
        })
        .await
        .expect("import account without a group");
    assert_eq!(imported.config_revision.get(), 2);
    assert!(
        account_group_ids(&database.pool, "acct_grouped_import")
            .await
            .is_empty()
    );
    assert_eq!(
        audit_count(&database.pool, "request:audit_grouped_import").await,
        1
    );

    sqlx::query(
        "insert into account_group_accounts (account_group_id, provider_account_id, created_at)
         values ($1, $2, now())",
    )
    .bind(GROUP_ID)
    .bind("acct_grouped_import")
    .execute(&database.pool)
    .await
    .expect("assign existing account group");
    sqlx::query("update provider_accounts set concurrency_limit = 9, weight = 40 where id = $1")
        .bind("acct_grouped_import")
        .execute(&database.pool)
        .await
        .expect("set account scheduling before reimport");
    repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![account("acct_reimport_candidate", "user-grouped-import")],
            audit: audit("audit_grouped_reimport", "import", "acct_grouped_import"),
        })
        .await
        .expect("reimport existing identity");
    let scheduling: (Option<i64>, i16) =
        sqlx::query_as("select concurrency_limit, weight from provider_accounts where id = $1")
            .bind("acct_grouped_import")
            .fetch_one(&database.pool)
            .await
            .expect("load preserved scheduling");
    assert_eq!(scheduling, (Some(9), 40));
    assert_eq!(
        account_group_ids(&database.pool, "acct_grouped_import").await,
        [GROUP_ID]
    );

    let revision_before_reauthorization = current_revision(&database.pool).await;
    let reauthorized = repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope,
            profile: profile("acct_grouped_import", "reauthorized"),
            replacement_identity: None,
            credential: credential_update("acct_grouped_import", 2, "reauthorized-secret"),
            audit: audit(
                "audit_clear_groups_reauthorize",
                "reauthorize",
                "acct_grouped_import",
            ),
        })
        .await
        .expect("reauthorization preserves groups atomically");
    assert_eq!(
        reauthorized.config_revision.get(),
        u64::try_from(revision_before_reauthorization + 1).expect("revision")
    );
    assert_eq!(
        account_group_ids(&database.pool, "acct_grouped_import").await,
        [GROUP_ID]
    );
    assert_eq!(
        audit_count(&database.pool, "request:audit_clear_groups_reauthorize").await,
        1
    );
    let scheduling: (Option<i64>, i16) =
        sqlx::query_as("select concurrency_limit, weight from provider_accounts where id = $1")
            .bind("acct_grouped_import")
            .fetch_one(&database.pool)
            .await
            .expect("load scheduling after reauthorization");
    assert_eq!(scheduling, (Some(9), 40));

    database.close().await;
}

#[tokio::test]
async fn verified_credential_rotation_preserves_quota_exhaustion() {
    let Some(database) = TestDatabase::create("provider_account_rotation_quota").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let scope = ProviderAccountAdminScope {
        provider_kind: "openai".to_owned(),
    };
    repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![account("acct_rotation_quota", "user-rotation-quota")],
            audit: audit(
                "audit_rotation_quota_import",
                "import",
                "acct_rotation_quota",
            ),
        })
        .await
        .expect("import exhausted account");
    // 模拟应用与数据库的微小时钟偏差，轮换不能把更新时间倒退到已有额度观测之前。
    let observed_at = SystemTime::now() + Duration::from_secs(3);
    assert_eq!(
        repository
            .compare_and_swap_quota(QuotaObservation {
                account_id: ProviderAccountId::new("acct_rotation_quota").expect("account ID"),
                expected_revision: CredentialRevision::new(1).expect("credential revision"),
                plan_type: None,
                observed_at,
                quota: OpaqueProviderData::new(
                    json!({"remaining": 0}).as_object().unwrap().clone(),
                ),
                state: QuotaState::exhausted(QuotaEvidence::ProviderDenied, observed_at, None),
            })
            .await
            .expect("persist quota exhaustion"),
        QuotaWriteOutcome::Updated
    );

    repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope: scope.clone(),
            profile: profile("acct_rotation_quota", "reauthorized account"),
            replacement_identity: None,
            credential: credential_update("acct_rotation_quota", 1, "reauthorized-secret"),
            audit: audit(
                "audit_rotation_quota_rotate",
                "reauthorize",
                "acct_rotation_quota",
            ),
        })
        .await
        .expect("rotate exhausted account credential");

    let read_quota = || {
        sqlx::query_as::<_, (String, Option<String>, Option<serde_json::Value>, bool)>(
            "select quota_access_state, quota_evidence, provider_quota_json,
                    quota_observed_at is not null and quota_access_observed_at is not null
             from provider_accounts where id = $1",
        )
        .bind("acct_rotation_quota")
        .fetch_one(&database.pool)
    };
    assert_eq!(
        read_quota().await.unwrap(),
        (
            "exhausted".to_owned(),
            Some("provider_denied".to_owned()),
            Some(json!({"remaining": 0})),
            true,
        ),
    );

    repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope,
            profile: profile("acct_rotation_quota", "replacement account"),
            replacement_identity: Some(ProviderAccountIdentity::new(
                "different-upstream-user".to_owned(),
                None,
            )),
            credential: credential_update("acct_rotation_quota", 2, "replacement-secret"),
            audit: audit(
                "audit_rotation_quota_rebind",
                "rotate",
                "acct_rotation_quota",
            ),
        })
        .await
        .expect("rotate credential to another upstream identity");

    assert_eq!(
        read_quota().await.unwrap(),
        ("unknown".to_owned(), None, None, false),
    );

    database.close().await;
}

#[tokio::test]
async fn quota_window_migration_preserves_existing_exhaustion_and_tracks_new_hints() {
    let Some(database) = TestDatabase::create_at_version("quota_hint_upgrade", 55).await else {
        return;
    };
    let id = ProviderAccountId::new("acct_quota_hint_upgrade").unwrap();
    sqlx::query(
        "insert into provider_accounts (id, provider_kind, name, authentication_kind,
             provider_credentials_json, has_refresh_token, credential_observed_at,
             quota_access_state, quota_evidence, quota_access_observed_at, quota_reset_at,
             provider_quota_json, quota_observed_at, created_at, updated_at)
         values ($1, 'openai', 'Existing account', 'oauth', '{}'::jsonb, false, now(),
             'exhausted', 'usage_limit_reached', now(), now() + interval '1 hour',
             '{}'::jsonb, now(), now(), now())",
    )
    .bind(id.as_str())
    .execute(&database.pool)
    .await
    .unwrap();
    super::TEST_MIGRATOR.run(&database.pool).await.unwrap();

    let store = PgProviderAccountRepository::new(database.pool.clone());
    let account = store.get_account(&id).await.unwrap().unwrap();
    assert!(account.quota().is_exhausted());
    assert!(account.quota().reset_at().is_some());
    assert_eq!(account.quota().limit_window_minutes(), None);
    let observed_at = SystemTime::now() + Duration::from_secs(1);
    let exhausted = QuotaState::exhausted(
        QuotaEvidence::UsageLimitReached,
        observed_at,
        account.quota().reset_at(),
    )
    .with_limit_window_minutes(Some(10080));
    let apply = |state| QuotaAccessChange {
        account_id: id.clone(),
        expected_revision: account.revision(),
        state,
    };
    assert_eq!(
        store.apply_quota_access(apply(exhausted)).await.unwrap(),
        QuotaWriteOutcome::Updated
    );
    let read_quota = || store.get_quotas(std::slice::from_ref(&id));
    assert_eq!(
        read_quota().await.unwrap()[0].state.limit_window_minutes(),
        Some(10080)
    );
    assert_eq!(
        store
            .get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .quota()
            .limit_window_minutes(),
        Some(10080)
    );

    let mut fresh = read_quota().await.unwrap().pop().unwrap();
    fresh.observed_at = observed_at + Duration::from_secs(1);
    fresh.state = QuotaState::allowed(fresh.observed_at);
    assert_eq!(
        store.compare_and_swap_quota(fresh).await.unwrap(),
        QuotaWriteOutcome::Updated
    );
    assert_eq!(
        store.apply_quota_access(apply(exhausted)).await.unwrap(),
        QuotaWriteOutcome::Conflict
    );
    let quota = read_quota().await.unwrap()[0].state;
    assert_eq!(quota.access(), QuotaAccessState::Allowed);
    assert_eq!(quota.limit_window_minutes(), None);

    database.close().await;
}

#[tokio::test]
async fn xai_free_quota_exhaustion_state_is_persisted() {
    let Some(database) = TestDatabase::create("provider_account_xai_free_quota").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let account_id = ProviderAccountId::new("acct_xai_free_quota").expect("account ID");
    let mut imported = account(account_id.as_str(), "user-xai-free-quota");
    imported.provider_kind = "xai".to_owned();
    repository
        .insert_provider_account(imported)
        .await
        .expect("insert xAI account");

    let observed_at = SystemTime::now();
    repository
        .apply_quota_access(QuotaAccessChange {
            account_id: account_id.clone(),
            expected_revision: CredentialRevision::new(1).expect("credential revision"),
            state: QuotaState::exhausted(QuotaEvidence::AccountLimitReached, observed_at, None),
        })
        .await
        .expect("persist xAI free quota exhaustion");

    let current: (String, String) = sqlx::query_as(
        "select provider_kind, quota_access_state
         from provider_accounts where id = $1",
    )
    .bind(account_id.as_str())
    .fetch_one(&database.pool)
    .await
    .expect("load persisted xAI quota state");
    assert_eq!(current, ("xai".to_owned(), "exhausted".to_owned()),);

    database.close().await;
}

#[tokio::test]
async fn xai_resettable_usage_limit_state_is_persisted() {
    let Some(database) = TestDatabase::create("provider_account_xai_usage_limit").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let account_id = ProviderAccountId::new("acct_xai_usage_limit").expect("account ID");
    let mut imported = account(account_id.as_str(), "user-xai-usage-limit");
    imported.provider_kind = "xai".to_owned();
    repository
        .insert_provider_account(imported)
        .await
        .expect("insert xAI account");

    let observed_at = SystemTime::now();
    repository
        .apply_quota_access(QuotaAccessChange {
            account_id: account_id.clone(),
            expected_revision: CredentialRevision::new(1).expect("credential revision"),
            state: QuotaState::exhausted(
                QuotaEvidence::UsageLimitReached,
                observed_at,
                Some(observed_at + Duration::from_secs(60)),
            ),
        })
        .await
        .expect("persist xAI resettable usage limit");

    let current: (String, String, Option<chrono::DateTime<Utc>>) = sqlx::query_as(
        "select provider_kind, quota_access_state, quota_reset_at
         from provider_accounts where id = $1",
    )
    .bind(account_id.as_str())
    .fetch_one(&database.pool)
    .await
    .expect("load persisted xAI usage limit state");
    assert_eq!(current.0, "xai");
    assert_eq!(current.1, "exhausted");
    assert!(current.2.is_some());

    database.close().await;
}

#[tokio::test]
async fn core_refresh_cas_updates_credentials_after_scheduling_is_disabled() {
    let Some(database) = TestDatabase::create("disabled_core_refresh").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let account_id = ProviderAccountId::new("acct_disabled_core_refresh").unwrap();
    repository
        .insert_provider_account(account(account_id.as_str(), "user-disabled-core-refresh"))
        .await
        .unwrap();
    let revision = CredentialRevision::new(1).unwrap();
    repository
        .apply_state_change(AccountStateChange {
            account_id: account_id.clone(),
            expected_revision: revision,
            credential_state: CredentialState::Ready,
            observed_at: SystemTime::now(),
            error_reason: Some(AccountErrorReason::AccessTokenExpired),
            message: Some("previous refresh failure".to_owned()),
        })
        .await
        .unwrap();
    let quota = QuotaState::exhausted(QuotaEvidence::UsageLimitReached, SystemTime::now(), None);
    repository
        .apply_quota_access(QuotaAccessChange {
            account_id: account_id.clone(),
            expected_revision: revision,
            state: quota,
        })
        .await
        .unwrap();
    let refreshed = CredentialCasUpdate::new(
        account_id.clone(),
        revision,
        ProviderAccountUpdate {
            account_id: account_id.clone(),
            name: "unused profile".to_owned(),
            email: None,
            plan_type: None,
        },
        plaintext_credential("refreshed-secret"),
        true,
        Some(SystemTime::now() + Duration::from_secs(3_600)),
        None,
    )
    .unwrap()
    .preserving_profile()
    .with_account_state(CredentialState::Ready, SystemTime::now(), None, None);
    // 模拟刷新在途时停用调度；提交新凭据不能重新启用账号，也不能丢弃刷新结果。
    repository.set_enabled(&account_id, false).await.unwrap();
    assert!(matches!(
        repository
            .compare_and_swap_credential(refreshed)
            .await
            .unwrap(),
        CredentialCasOutcome::Updated(_)
    ));
    let current = repository
        .load_current_credential(&account_id)
        .await
        .unwrap();
    assert!(!current.account.enabled());
    assert_eq!(current.account.name(), account_id.as_str());
    assert_eq!(current.account.credential_state(), CredentialState::Ready);
    assert_eq!(current.account.last_error_reason(), None);
    assert_eq!(current.account.last_error_message(), None);
    assert!(current.account.quota().is_exhausted());
    assert_eq!(
        current.credential.expose_to_provider()["access_token"],
        "refreshed-secret"
    );
    assert_eq!(current.account.revision().get(), 2);
    database.close().await;
}

#[tokio::test]
async fn disabled_account_updates_credentials_without_enabling_scheduling() {
    let Some(database) = TestDatabase::create("provider_account_disabled_refresh").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let scope = ProviderAccountAdminScope {
        provider_kind: "openai".to_owned(),
    };
    let account_id = ProviderAccountId::new("acct_disabled_refresh").expect("account ID");
    let mut disabled = account(account_id.as_str(), "user-disabled-refresh");
    disabled.enabled = false;
    disabled.credential_state = CredentialState::Ready;
    repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: scope.clone(),
            accounts: vec![disabled],
            audit: audit(
                "audit_disabled_refresh_import",
                "import",
                account_id.as_str(),
            ),
        })
        .await
        .expect("import disabled account");

    repository
        .apply_state_change(AccountStateChange {
            message: Some("refresh token expired".to_owned()),
            account_id: account_id.clone(),
            expected_revision: CredentialRevision::new(1).expect("credential revision"),
            credential_state: CredentialState::Expired,
            observed_at: SystemTime::now(),
            error_reason: Some(AccountErrorReason::CredentialExpired),
        })
        .await
        .expect("record rejected credential while scheduling is disabled");
    let rejected = repository
        .load_current_credential(&account_id)
        .await
        .unwrap();
    assert!(!rejected.account.enabled());
    assert_eq!(
        rejected.account.credential_state(),
        CredentialState::Expired
    );
    assert_eq!(
        rejected.account.last_error_message(),
        Some("refresh token expired")
    );
    repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope,
            profile: profile(account_id.as_str(), "refreshed disabled account"),
            replacement_identity: None,
            credential: credential_update(account_id.as_str(), 1, "disabled-refreshed-secret"),
            audit: audit(
                "audit_disabled_refresh_rotate",
                "refresh",
                account_id.as_str(),
            ),
        })
        .await
        .expect("refresh disabled account credential");

    let current: (bool, String, serde_json::Value, i64) = sqlx::query_as(
        "select enabled, credential_state, provider_credentials_json, credential_revision
         from provider_accounts where id = $1",
    )
    .bind(account_id.as_str())
    .fetch_one(&database.pool)
    .await
    .expect("load disabled account after refresh writes");
    assert!(!current.0);
    assert_eq!(current.1, "ready");
    assert_eq!(current.2["access_token"], "disabled-refreshed-secret");
    assert_eq!(current.3, 2);

    database.close().await;
}

pub(super) fn account(id: &str, upstream_user_id: &str) -> NewProviderAccount {
    NewProviderAccount {
        model_access: Default::default(),
        outbound_proxy: None,
        id: id.to_owned(),
        provider_kind: "openai".to_owned(),
        name: id.to_owned(),
        email: Some(format!("{id}@example.invalid")),
        upstream_user_id: Some(upstream_user_id.to_owned()),
        upstream_account_id: None,
        plan_type: Some("pro".to_owned()),
        authentication_kind: "oauth".to_owned(),
        provider_credentials_json: credential_json("initial-secret"),
        has_refresh_token: false,
        access_token_expires_at: Some(Utc::now() + TimeDelta::hours(1)),
        next_refresh_at: None,
        enabled: true,
        concurrency_limit: None,
        weight: gateway_core::account::AccountWeight::DEFAULT,
        credential_state: CredentialState::Ready,
        credential_observed_at: Utc::now(),
    }
}

fn credential_update(account_id: &str, revision: u64, marker: &str) -> ProviderCredentialUpdate {
    ProviderCredentialUpdate {
        preserve_profile: false,
        preserve_credential_state: false,
        preserve_access_token_expiry: false,
        account_id: account_id.to_owned(),
        expected_revision: Revision::new(revision).expect("credential revision"),
        provider_credentials_json: credential_json(marker),
        has_refresh_token: false,
        access_token_expires_at: Some(Utc::now() + TimeDelta::hours(2)),
        next_refresh_at: None,
    }
}

fn profile(account_id: &str, name: &str) -> UpdateProviderAccount {
    UpdateProviderAccount {
        id: account_id.to_owned(),
        name: name.to_owned(),
        email: Some(format!("{account_id}@rotated.example.invalid")),
        plan_type: Some("team".to_owned()),
    }
}

fn credential_json(marker: &str) -> JsonObject {
    JsonObject::try_from_value(
        "provider_credentials_json",
        json!({ "access_token": marker }),
        256 * 1024,
    )
    .expect("credential JSON")
}

fn plaintext_credential(marker: &str) -> PlaintextCredential {
    PlaintextCredential::new(
        [("access_token".to_owned(), json!(marker))]
            .into_iter()
            .collect(),
    )
}

pub(super) fn audit(id: &str, action: &str, entity_ref: &str) -> AdminAuditEvent {
    AdminAuditEvent {
        id: id.to_owned(),
        actor_kind: AdminAuditActorKind::System,
        actor_admin_user_id: None,
        actor_ref: "system:provider-test".to_owned(),
        admin_request_id: Some(format!("request:{id}")),
        action: action.to_owned(),
        entity_kind: "provider_account".to_owned(),
        entity_ref: entity_ref.to_owned(),
        config_revision: None,
        changed_fields: vec!["provider_account".to_owned()],
        created_at: Utc::now(),
    }
}

struct ModelRequestSeed<'a> {
    request_id: &'a str,
    account_id: &'a str,
    provider_kind: &'a str,
    model: &'a str,
    total_tokens: i64,
    cost_amount: &'a str,
    started_at: chrono::DateTime<Utc>,
}

async fn seed_model_request(
    pool: &sqlx::PgPool,
    seed: ModelRequestSeed<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into model_requests (
           id, client_api_key_ref, config_revision, protocol, operation, endpoint,
           client_transport, requested_model_id,
           provider_kind, provider_account_id,
           provider_account_ref, upstream_model_id, upstream_transport, attempt_count,
           upstream_send_state, downstream_committed_at, outcome, client_status_code,
           upstream_status_code,
           input_tokens, output_tokens, cached_tokens, cache_write_tokens, reasoning_tokens,
           total_tokens, cost_source, cost_amount, cost_currency,
           started_at, deadline_at, completed_at,
           routing_scope, routing_group_refs, routing_group_names_snapshot
         ) values (
           $1, 'key-provider-account-test', 1, 'openai', 'responses', '/v1/responses',
           'http_sse', $4, $3, $2, $2, $4, 'http_sse', 1,
           'sent', $7 + interval '1 second', 'succeeded', 200, 200, $5, 0, 0, 0, 0,
           $5, 'provider_reported', $6::numeric, 'USD', $7,
           $7 + interval '5 minutes', $7 + interval '1 second',
           'all', '{}'::text[], '[]'::jsonb
         )",
    )
    .bind(seed.request_id)
    .bind(seed.account_id)
    .bind(seed.provider_kind)
    .bind(seed.model)
    .bind(seed.total_tokens)
    .bind(seed.cost_amount)
    .bind(seed.started_at)
    .execute(pool)
    .await?;
    Ok(())
}

async fn current_revision(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar("select config_revision from runtime_settings where id = 1")
        .fetch_one(pool)
        .await
        .expect("load config revision")
}

async fn account_count(pool: &sqlx::PgPool, account_id: &str) -> i64 {
    sqlx::query_scalar("select count(*) from provider_accounts where id = $1")
        .bind(account_id)
        .fetch_one(pool)
        .await
        .expect("count provider account")
}

async fn account_group_ids(pool: &sqlx::PgPool, account_id: &str) -> Vec<String> {
    sqlx::query_scalar(
        "select account_group_id from account_group_accounts
         where provider_account_id = $1 order by account_group_id",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
    .expect("load account groups")
}

async fn audit_count(pool: &sqlx::PgPool, request_id: &str) -> i64 {
    sqlx::query_scalar("select count(*) from admin_audit_events where admin_request_id = $1")
        .bind(request_id)
        .fetch_one(pool)
        .await
        .expect("count audit events")
}

#[test]
fn provider_credentials_are_redacted_from_debug() {
    let secret = "secret-access-token";
    let object =
        JsonObject::try_from_value("credentials", json!({ "access_token": secret }), 256 * 1024)
            .expect("object is valid");
    assert!(!format!("{object:?}").contains(secret));
}

#[test]
fn imported_ready_account_passes_validation() {
    let imported = account("acct_ready_import", "user-ready-import");
    assert!(imported.validate().is_ok());
}

#[tokio::test]
async fn proxy_edit_preserves_an_inflight_token_refresh() {
    let Some(database) = TestDatabase::create("review_proxy_refresh").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let id = ProviderAccountId::new("acct_review_proxy").unwrap();
    let mut seed = account(id.as_str(), "review-proxy-user");
    seed.has_refresh_token = true;
    repository.insert_provider_account(seed).await.unwrap();
    let loaded = repository.load_current_credential(&id).await.unwrap();
    let refreshed = CredentialCasUpdate::new(
        id.clone(),
        loaded.account.revision(),
        ProviderAccountUpdate {
            account_id: id.clone(),
            name: loaded.account.name().to_owned(),
            email: loaded.account.email().map(str::to_owned),
            plan_type: loaded.account.plan_type().map(str::to_owned),
        },
        plaintext_credential("refreshed-marker"),
        true,
        Some(SystemTime::now() + Duration::from_secs(3600)),
        None,
    )
    .unwrap();
    admin_account_store(&database.pool)
        .update_account(
            UpdateAccount {
                dispatch_hours: None,
                model_access: Default::default(),
                account_id: id.as_str().to_owned(),
                enabled: true,
                concurrency_limit: None,
                weight: gateway_core::account::AccountWeight::DEFAULT,
                group_ids: vec![],
                outbound_proxy: Some(gateway_admin::model::proxies::AccountProxySelection::Url(
                    gateway_core::account::OutboundProxy::parse("http://127.0.0.1:18080").unwrap(),
                )),
            },
            &MutationContext {
                actor: MutationActor::System,
                request_id: "review-proxy-change".to_owned(),
            },
        )
        .await
        .unwrap();
    let result = repository
        .compare_and_swap_credential(refreshed)
        .await
        .unwrap();
    let saved = repository.load_current_credential(&id).await.unwrap();
    let saved_new_token =
        saved.credential.expose_to_provider()["access_token"] == "refreshed-marker";
    database.close().await;
    assert!(
        matches!(result, CredentialCasOutcome::Updated(_)),
        "Changing only egress must preserve a refresh of unchanged OAuth credentials"
    );
    assert!(saved_new_token);
    assert_eq!(
        saved.account.outbound_proxy().unwrap().expose_url(),
        "http://127.0.0.1:18080/"
    );
}

#[tokio::test]
async fn account_import_settings_apply_atomically_to_new_and_existing_identities() {
    use gateway_admin::model::accounts::AccountImportSettings;
    use gateway_core::account::{AccountConcurrencyLimit, AccountWeight};
    const GROUP_ID: &str = "grp_00000000000000000000000000000091";
    let Some(database) = TestDatabase::create("import_settings").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    repository
        .insert_provider_account(account("acct_existing_settings", "existing-settings-user"))
        .await
        .expect("seed account");
    sqlx::query(
        "insert into account_groups (id, name, color, created_at, updated_at) values ($1, 'Import settings', '#2563EBFF', now(), now())",
    )
    .bind(GROUP_ID)
    .execute(&database.pool)
    .await
    .expect("seed group");
    let settings = AccountImportSettings {
        model_access: Default::default(),
        enabled: false,
        concurrency_limit: Some(AccountConcurrencyLimit::new(3).expect("concurrency")),
        weight: AccountWeight::new(7).expect("weight"),
        group_ids: vec![AccountGroupId::new(GROUP_ID).expect("group ID")],
    };
    let result = repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: Some(settings.clone()),
            outbound_proxy: None,
            scope: ProviderAccountAdminScope {
                provider_kind: "openai".to_owned(),
            },
            accounts: vec![
                account("acct_new_settings", "new-settings-user"),
                account("acct_existing_candidate", "existing-settings-user"),
                account("acct_duplicate_candidate", "existing-settings-user"),
            ],
            audit: audit("audit_import_settings", "import", "provider_accounts"),
        })
        .await
        .expect("import with settings");
    assert_eq!(result.config_revision.get(), 2);
    for id in ["acct_new_settings", "acct_existing_settings"] {
        let row: (bool, Option<i64>, i16) = sqlx::query_as(
            "select enabled, concurrency_limit, weight from provider_accounts where id = $1",
        )
        .bind(id)
        .fetch_one(&database.pool)
        .await
        .expect("saved settings");
        assert_eq!(row, (false, Some(3), 7));
        assert_eq!(account_group_ids(&database.pool, id).await, [GROUP_ID]);
    }
    let before = repository
        .load_provider_account("acct_existing_settings")
        .await
        .expect("existing account");
    let failed = repository
        .import_provider_accounts(ImportProviderAccounts {
            outbound_proxy: None,
            settings: Some(AccountImportSettings {
                group_ids: vec![
                    AccountGroupId::new("grp_00000000000000000000000000000092")
                        .expect("missing group"),
                ],
                ..settings
            }),
            scope: ProviderAccountAdminScope {
                provider_kind: "openai".to_owned(),
            },
            accounts: vec![
                account("acct_rollback_settings", "rollback-settings-user"),
                account("acct_rollback_candidate", "existing-settings-user"),
            ],
            audit: audit(
                "audit_import_settings_failed",
                "import",
                "provider_accounts",
            ),
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(current_revision(&database.pool).await, 2);
    assert_eq!(
        account_count(&database.pool, "acct_rollback_settings").await,
        0
    );
    assert_eq!(
        repository
            .load_provider_account("acct_existing_settings")
            .await
            .expect("unchanged account"),
        before
    );
    assert_eq!(
        account_group_ids(&database.pool, "acct_existing_settings").await,
        [GROUP_ID]
    );
    database.close().await;
}

#[tokio::test]
async fn model_access_only_batch_update_preserves_other_settings_and_survives_reimport() {
    use gateway_core::account::{AccountModelAccess, AccountModelAccessMode};
    let Some(database) = TestDatabase::create("account_model_access").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let mut input = account("acct_model_access", "user-model-access");
    input.weight = gateway_core::account::AccountWeight::new(23).expect("weight");
    input.concurrency_limit = gateway_core::account::AccountConcurrencyLimit::new(7);
    repository
        .insert_provider_account(input.clone())
        .await
        .expect("insert");
    let policy = AccountModelAccess::new(
        AccountModelAccessMode::Allowlist,
        vec!["test-luna".to_owned()],
    )
    .expect("policy");
    let store = admin_account_store(&database.pool);
    let command = BatchUpdateAccounts {
        dispatch_hours: None,
        quota_usage_limits: None,
        auto_use_quota_credits: None,
        account_ids: vec![input.id.clone()],
        enabled: None,
        concurrency_limit: None,
        weight: None,
        group_ids: None,
        outbound_proxy: None,
        model_access: Some(policy.clone()),
    };
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "request_model_access".to_owned(),
    };
    store
        .batch_update_accounts(command.clone(), &context)
        .await
        .expect("update policy only");
    let loaded = repository
        .load_provider_account(&input.id)
        .await
        .expect("load")
        .expect("account");
    assert_eq!(loaded.summary.model_access, policy);
    assert_eq!(loaded.summary.credential_revision.get(), 1);
    assert_eq!(loaded.summary.weight, input.weight);
    assert_eq!(loaded.summary.concurrency_limit, input.concurrency_limit);
    assert_eq!(loaded.summary.enabled, input.enabled);
    input.name = "reimported".to_owned();
    repository
        .import_provider_accounts(ImportProviderAccounts {
            settings: None,
            outbound_proxy: None,
            scope: ProviderAccountAdminScope {
                provider_kind: "openai".to_owned(),
            },
            accounts: vec![input.clone()],
            audit: audit("audit_model_access", "import", &input.id),
        })
        .await
        .expect("reimport without policy");
    let loaded = repository
        .load_provider_account(&input.id)
        .await
        .expect("load")
        .expect("account");
    assert_eq!(loaded.summary.model_access, policy);
    store
        .batch_update_accounts(
            BatchUpdateAccounts {
                dispatch_hours: None,
                quota_usage_limits: None,
                auto_use_quota_credits: None,
                model_access: Some(AccountModelAccess::all()),
                ..command
            },
            &context,
        )
        .await
        .expect("explicit reset");
    let loaded = repository
        .load_provider_account(&input.id)
        .await
        .expect("load")
        .expect("account");
    assert_eq!(loaded.summary.model_access, AccountModelAccess::all());
    database.close().await;
}

mod timestamps;

#[tokio::test]
async fn scoped_scheduling_reads_only_enabled_matching_provider_accounts() {
    let Some(db) = TestDatabase::create("scoped_selection").await else {
        return;
    };
    let repo = PgProviderAccountRepository::new(db.pool.clone());
    for id in ["acct_allowed", "acct_other", "acct_disabled"] {
        repo.insert_provider_account(account(id, id)).await.unwrap();
    }
    repo.set_provider_account_enabled("acct_disabled", false)
        .await
        .unwrap();
    let provider = ProviderKind::new("openai").unwrap();
    let ids = ["acct_allowed", "acct_disabled", "acct_missing"]
        .map(|id| ProviderAccountId::new(id).unwrap());
    let accounts = repo
        .list_for_provider_accounts(&provider, &ids)
        .await
        .unwrap();
    assert_eq!(accounts.len(), 1);
    assert_eq!(accounts[0].id().as_str(), "acct_allowed");
    assert!(
        repo.list_for_provider_accounts(&provider, &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        repo.list_for_provider_accounts(&ProviderKind::new("xai").unwrap(), &ids)
            .await
            .unwrap()
            .is_empty()
    );
    db.close().await;
}

#[tokio::test]
async fn quota_credit_policy_is_opt_in_and_fences_late_observations() {
    let Some(db) = TestDatabase::create("credit_policy").await else {
        return;
    };
    let repo = PgProviderAccountRepository::new(db.pool.clone());
    repo.insert_provider_account(account("acct_credit", "credit"))
        .await
        .unwrap();
    let id = ProviderAccountId::new("acct_credit").unwrap();
    let initial = repo.get_account(&id).await.unwrap().unwrap();
    assert!(!initial.auto_use_quota_credits());
    let admin = admin_account_store(&db.pool);
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "credits".into(),
    };
    let mut command = BatchUpdateAccounts {
        dispatch_hours: None,
        quota_usage_limits: None,
        auto_use_quota_credits: Some(true),
        account_ids: vec![id.to_string()],
        enabled: None,
        concurrency_limit: None,
        weight: None,
        model_access: None,
        group_ids: None,
        outbound_proxy: None,
    };
    admin
        .batch_update_accounts(command.clone(), &context)
        .await
        .unwrap();
    let enabled = repo.get_account(&id).await.unwrap().unwrap();
    assert!(enabled.auto_use_quota_credits());
    assert_eq!(enabled.revision(), initial.revision());
    let now = SystemTime::now();
    let reset = now + Duration::from_secs(1800);
    let observation = QuotaObservation {
        account_id: id.clone(),
        expected_revision: enabled.revision(),
        plan_type: None,
        quota: OpaqueProviderData::new(serde_json::Map::new()),
        observed_at: now,
        state: QuotaState::credits_only(now, Some(reset)),
    };
    repo.compare_and_swap_quota(observation.clone())
        .await
        .unwrap();
    assert_eq!(
        repo.get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .quota()
            .evidence(),
        Some(QuotaEvidence::CreditsAvailable)
    );
    command.auto_use_quota_credits = Some(false);
    admin
        .batch_update_accounts(command.clone(), &context)
        .await
        .unwrap();
    assert!(
        repo.get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .quota()
            .is_exhausted()
    );
    // A query started before the opt-out cannot resurrect paid access.
    repo.compare_and_swap_quota(QuotaObservation {
        observed_at: now + Duration::from_secs(1),
        ..observation
    })
    .await
    .unwrap();
    let current = repo.get_account(&id).await.unwrap().unwrap();
    assert!(current.quota().is_exhausted());
    assert!(current.quota().reset_at().is_some());
    command.auto_use_quota_credits = Some(true);
    admin
        .batch_update_accounts(command, &context)
        .await
        .unwrap();
    assert!(
        repo.get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .quota()
            .is_exhausted(),
        "re-enabling requires new upstream evidence"
    );
    db.close().await;
}

#[tokio::test]
async fn quota_usage_limits_persist_without_changing_upstream_quota() {
    use gateway_core::account::AccountQuotaUsageLimits as Limits;
    let Some(db) = TestDatabase::create("quota_caps").await else {
        return;
    };
    let repo = PgProviderAccountRepository::new(db.pool.clone());
    repo.insert_provider_account(account("acct_caps", "caps"))
        .await
        .unwrap();
    let id = ProviderAccountId::new("acct_caps").unwrap();
    let initial = repo.get_account(&id).await.unwrap().unwrap();
    assert_eq!(initial.quota_usage_limits(), Limits::default());
    let admin = admin_account_store(&db.pool);
    let context = MutationContext {
        actor: MutationActor::System,
        request_id: "quota_caps".into(),
    };
    let hours: gateway_core::account::AccountDispatchHours = serde_json::from_value(serde_json::json!({"enabled":true,"timeZone":"UTC","windows":[{"start":"21:00","end":"03:00"}]})).unwrap();
    let command = BatchUpdateAccounts {
        dispatch_hours: Some(hours.clone()),
        quota_usage_limits: Some(Limits::new(90, 80).unwrap()),
        auto_use_quota_credits: None,
        account_ids: vec![id.to_string()],
        enabled: None,
        concurrency_limit: None,
        weight: None,
        model_access: None,
        group_ids: None,
        outbound_proxy: None,
    };
    admin
        .batch_update_accounts(command.clone(), &context)
        .await
        .unwrap();
    let updated = repo.get_account(&id).await.unwrap().unwrap();
    assert_eq!(updated.dispatch_hours(), &hours);
    assert_eq!(updated.quota_usage_limits(), Limits::new(90, 80).unwrap());
    assert_eq!(updated.quota(), initial.quota());
    assert_eq!(updated.revision(), initial.revision());
    admin
        .batch_update_accounts(
            BatchUpdateAccounts {
                dispatch_hours: None,
                quota_usage_limits: None,
                enabled: Some(false),
                ..command.clone()
            },
            &context,
        )
        .await
        .unwrap();
    assert_eq!(
        repo.get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .dispatch_hours(),
        &hours
    );
    assert_eq!(
        repo.get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .quota_usage_limits(),
        Limits::new(90, 80).unwrap()
    );
    admin
        .batch_update_accounts(
            BatchUpdateAccounts {
                dispatch_hours: None,
                quota_usage_limits: Some(Limits::default()),
                ..command
            },
            &context,
        )
        .await
        .unwrap();
    assert_eq!(
        repo.get_account(&id)
            .await
            .unwrap()
            .unwrap()
            .quota_usage_limits(),
        Limits::default()
    );
    for sql in [
        "update provider_accounts set quota_short_term_percent = 0",
        "update provider_accounts set quota_weekly_percent = 101",
    ] {
        assert!(
            sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
                .execute(&db.pool)
                .await
                .is_err()
        );
    }
    db.close().await;
}

#[tokio::test]
async fn revoked_access_token_moves_exhausted_account_into_error_list_until_rotation() {
    let Some(database) = TestDatabase::create("revoked_access_token").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let id = ProviderAccountId::new("acct_quota_revoked").unwrap();
    let mut seed = account(id.as_str(), "quota-revoked-user");
    seed.access_token_expires_at = None;
    seed.has_refresh_token = true;
    repository.insert_provider_account(seed).await.unwrap();
    let before = repository.load_current_credential(&id).await.unwrap();
    let observed_at = SystemTime::now();
    repository
        .apply_quota_access(QuotaAccessChange {
            account_id: id.clone(),
            expected_revision: before.account.revision(),
            state: QuotaState::exhausted(QuotaEvidence::UsageLimitReached, observed_at, None),
        })
        .await
        .unwrap();
    assert!(
        repository
            .expire_access_token(&before.account, observed_at)
            .await
            .unwrap()
    );
    let revoked = repository.get_account(&id).await.unwrap().unwrap();
    assert_eq!(revoked.revision(), before.account.revision());
    assert!(revoked.quota().is_exhausted());
    assert!(revoked.access_token_expires_at().unwrap() <= SystemTime::now());
    let page = admin_account_store(&database.pool)
        .list_accounts(
            AccountListQuery {
                status: Some(AccountStatus::Error),
                page: 1,
                page_size: PageSize::new(10).unwrap(),
                provider_kind: None,
                group_filter: None,
                search: None,
                sort: None,
            },
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].account.id, id.as_str());
    let retry = CredentialCasUpdate::new(
        id.clone(),
        before.account.revision(),
        ProviderAccountUpdate {
            account_id: id.clone(),
            name: before.account.name().to_owned(),
            email: None,
            plan_type: None,
        },
        before.credential,
        true,
        before.account.access_token_expires_at(),
        Some(SystemTime::now() + Duration::from_secs(60)),
    )
    .unwrap()
    .preserving_profile()
    .preserving_access_token_expiry();
    assert!(matches!(
        repository.compare_and_swap_credential(retry).await.unwrap(),
        CredentialCasOutcome::Updated(_)
    ));
    let deferred = repository.get_account(&id).await.unwrap().unwrap();
    assert_eq!(
        deferred.access_token_expires_at(),
        revoked.access_token_expires_at()
    );
    let rotation = credential_update(id.as_str(), deferred.revision().get(), "rotated-test-token");
    repository
        .compare_and_swap_credentials(rotation)
        .await
        .unwrap();
    assert!(
        !repository
            .expire_access_token(&before.account, SystemTime::now())
            .await
            .unwrap()
    );
    let current = repository.get_account(&id).await.unwrap().unwrap();
    assert!(current.access_token_expires_at().unwrap() > SystemTime::now());
    assert!(current.quota().is_exhausted());
    database.close().await;
}

#[tokio::test]
async fn credential_rotation_keeps_verified_access_state_when_requested() {
    let Some(database) = TestDatabase::create("credential_state_rotation").await else {
        return;
    };
    let repository = PgProviderAccountRepository::new(database.pool.clone());
    let id = ProviderAccountId::new("acct_state_rotation").unwrap();
    repository
        .insert_provider_account(account(id.as_str(), "user-state-rotation"))
        .await
        .unwrap();
    sqlx::query(
        "update provider_accounts
         set credential_state = 'invalid',
             last_error_reason = 'account_unverified',
             last_error_message = 'verify the account'
         where id = $1",
    )
    .bind(id.as_str())
    .execute(&database.pool)
    .await
    .expect("seed verified denial state");

    let current = repository.get_account(&id).await.unwrap().unwrap();
    let mut preserved =
        credential_update(id.as_str(), current.revision().get(), "preserved-secret");
    preserved.preserve_credential_state = true;
    repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope: ProviderAccountAdminScope {
                provider_kind: "openai".to_owned(),
            },
            profile: profile(id.as_str(), "preserved rotation"),
            replacement_identity: None,
            credential: preserved,
            audit: audit("audit_preserve_state", "refresh", id.as_str()),
        })
        .await
        .unwrap();
    let state: (String, Option<String>, Option<String>) = sqlx::query_as(
        "select credential_state, last_error_reason, last_error_message
         from provider_accounts where id = $1",
    )
    .bind(id.as_str())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(state.0, "invalid");
    assert_eq!(state.1.as_deref(), Some("account_unverified"));
    assert_eq!(state.2.as_deref(), Some("verify the account"));

    let current = repository.get_account(&id).await.unwrap().unwrap();
    repository
        .rotate_provider_account(RotateProviderAccount {
            settings: None,
            scope: ProviderAccountAdminScope {
                provider_kind: "openai".to_owned(),
            },
            profile: profile(id.as_str(), "recovered rotation"),
            replacement_identity: None,
            credential: credential_update(id.as_str(), current.revision().get(), "recovered"),
            audit: audit("audit_reset_state", "rotate", id.as_str()),
        })
        .await
        .unwrap();
    let state: (String, Option<String>, Option<String>) = sqlx::query_as(
        "select credential_state, last_error_reason, last_error_message
         from provider_accounts where id = $1",
    )
    .bind(id.as_str())
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(state.0, "ready");
    assert_eq!(state.1, None);
    assert_eq!(state.2, None);
    database.close().await;
}
