use super::*;
use gateway_core::account::AccountCatalogObservation;

#[tokio::test]
async fn identical_catalog_keeps_toasted_document_but_refreshes_metadata() {
    let Some(db) = TestDatabase::create("catalog_reuse_document").await else {
        return;
    };
    let repo = PgProviderAccountRepository::new(db.pool.clone());
    let id = ProviderAccountId::new("acct_reuse").unwrap();
    repo.insert_provider_account(account(id.as_str(), "catalog-reuse"))
        .await
        .unwrap();
    let a = repo.get_account(&id).await.unwrap().unwrap();
    let mut observation = AccountCatalogObservation {
        account_id: id,
        revision: a.revision(),
        plan: a.plan_type().map(str::to_owned),
        etag: Some("\"v1\"".into()),
        observed_at: SystemTime::now(),
    };
    // Incompressible data forces an external TOAST value, as in large native catalogs.
    let mut document: Vec<u8> = sqlx::query_scalar(
        "select decode(string_agg(md5(i::text), '' order by i), 'hex') from generate_series(1,8192) i"
    ).fetch_one(&db.pool).await.unwrap();
    assert!(
        repo.save_account_catalog(&observation, &document)
            .await
            .unwrap()
    );
    let toast_id = || {
        sqlx::query_scalar::<_, Option<i64>>(
        "select pg_column_toast_chunk_id(document)::bigint from provider_account_model_catalogs where account_id='acct_reuse'"
    ).fetch_one(&db.pool)
    };
    let supported: bool = sqlx::query_scalar(
        "select exists(select from pg_proc where proname='pg_column_toast_chunk_id')",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let first = if supported {
        Some(toast_id().await.unwrap().unwrap())
    } else {
        None
    };
    observation.observed_at += std::time::Duration::from_secs(1);
    observation.etag = Some("\"v2\"".to_owned());
    assert!(
        repo.save_account_catalog(&observation, &document)
            .await
            .unwrap()
    );
    if supported {
        assert_eq!(toast_id().await.unwrap(), first);
    }
    let restored = repo.load_account_catalogs(a.provider()).await.unwrap();
    assert_eq!(restored[0].accounts[0].etag, observation.etag);
    assert_eq!(restored[0].document.as_ref(), document.as_slice());
    document[0] ^= 1;
    observation.observed_at += std::time::Duration::from_secs(1);
    assert!(
        repo.save_account_catalog(&observation, &document)
            .await
            .unwrap()
    );
    if supported {
        assert_ne!(toast_id().await.unwrap(), first);
    }
    assert_eq!(
        repo.load_account_catalogs(a.provider()).await.unwrap()[0]
            .document
            .as_ref(),
        document.as_slice()
    );
    db.close().await;
}

#[tokio::test]
async fn model_catalogs_restore_grouped_documents_with_revision_plan_and_delete_fences() {
    let Some(db) = TestDatabase::create("model_catalog_fences").await else {
        return;
    };
    let repo = PgProviderAccountRepository::new(db.pool.clone());
    let provider = ProviderKind::new("openai").unwrap();
    for (id, user) in [
        ("acct_catalog_a", "catalog-a"),
        ("acct_catalog_b", "catalog-b"),
    ] {
        repo.insert_provider_account(account(id, user))
            .await
            .unwrap();
    }
    let mut observations = Vec::new();
    for id in ["acct_catalog_a", "acct_catalog_b"] {
        let id = ProviderAccountId::new(id).unwrap();
        let a = repo.get_account(&id).await.unwrap().unwrap();
        let observation = AccountCatalogObservation {
            account_id: id,
            revision: a.revision(),
            plan: a.plan_type().map(str::to_owned),
            etag: Some("\"catalog-v1\"".into()),
            observed_at: SystemTime::now(),
        };
        assert!(
            repo.save_account_catalog(&observation, b"validated-provider-document")
                .await
                .unwrap()
        );
        observations.push(observation);
    }
    let restored = repo.load_account_catalogs(&provider).await.unwrap();
    assert_eq!(restored.len(), 1, "identical payloads are transferred once");
    assert_eq!(restored[0].accounts.len(), 2);

    let paused = &observations[0].account_id;
    repo.set_provider_account_enabled(paused.as_str(), false)
        .await
        .unwrap();
    let public = repo.load_account_catalogs(&provider).await.unwrap();
    assert_eq!(public[0].accounts.len(), 1);
    assert_eq!(public[0].accounts[0].account_id, observations[1].account_id);
    let (observed, document) = repo
        .load_diagnostic_account_catalog(&provider, paused)
        .await
        .unwrap()
        .expect("paused account's current catalog");
    assert_eq!(&observed.account_id, paused);
    assert_eq!(observed.revision, observations[0].revision);
    assert_eq!(observed.etag, observations[0].etag);
    assert_eq!(&document[..], b"validated-provider-document");
    assert!(
        repo.load_diagnostic_account_catalog(&ProviderKind::new("xai").unwrap(), paused)
            .await
            .unwrap()
            .is_none()
    );

    let mut stale = observations[0].clone();
    stale.observed_at -= Duration::from_secs(60);
    assert!(!repo.save_account_catalog(&stale, b"older").await.unwrap());
    sqlx::query("update provider_accounts set credential_revision=credential_revision+1 where id='acct_catalog_a'").execute(&db.pool).await.unwrap();
    assert!(
        repo.load_diagnostic_account_catalog(&provider, paused)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !repo
            .save_account_catalog(&observations[0], b"late")
            .await
            .unwrap()
    );
    assert_eq!(
        repo.load_account_catalogs(&provider).await.unwrap()[0]
            .accounts
            .len(),
        1
    );
    sqlx::query("update provider_accounts set plan_type='changed-plan' where id='acct_catalog_b'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        repo.load_diagnostic_account_catalog(&provider, &observations[1].account_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.load_account_catalogs(&provider)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !repo
            .save_account_catalog(&observations[1], b"wrong-plan")
            .await
            .unwrap()
    );
    sqlx::query("delete from provider_accounts where id='acct_catalog_b'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !repo
            .save_account_catalog(&observations[1], b"deleted")
            .await
            .unwrap()
    );
    let count: i64 = sqlx::query_scalar(
        "select count(*) from provider_account_model_catalogs where account_id='acct_catalog_b'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
    db.close().await;
}

#[tokio::test]
async fn cookie_cas_carries_confirmed_catalog_only_for_the_same_account_revision_and_plan() {
    let Some(db) = TestDatabase::create("cookie_catalog").await else {
        return;
    };
    let repo = PgProviderAccountRepository::new(db.pool.clone());
    let id = ProviderAccountId::new("acct_cookie").unwrap();
    repo.insert_provider_account(account(id.as_str(), "fixture"))
        .await
        .unwrap();
    let old = repo.load_current_credential(&id).await.unwrap();
    let obs = AccountCatalogObservation {
        account_id: id.clone(),
        revision: old.account.revision(),
        plan: old.account.plan_type().map(str::to_owned),
        etag: None,
        observed_at: SystemTime::now(),
    };
    assert!(repo.save_account_catalog(&obs, b"first").await.unwrap());
    let update = || repo.compare_and_swap_session_data(&old.account, old.credential.clone());
    let (a, b) = tokio::join!(update(), update());
    let mut revisions = [a.unwrap(), b.unwrap()].into_iter().flatten();
    let carried = revisions.next().unwrap();
    assert!(revisions.next().is_none());
    assert!(carried.same_plan);
    assert_eq!(carried.revision, old.account.revision().next().unwrap());
    let restored = repo
        .load_account_catalogs(old.account.provider())
        .await
        .unwrap();
    assert_eq!(restored[0].document.as_ref(), b"first");
    assert_eq!(restored[0].accounts[0].revision, carried.revision);
    assert!(!repo.save_account_catalog(&obs, b"late").await.unwrap());
    let confirmed = AccountCatalogObservation {
        revision: carried.revision,
        ..obs.clone()
    };
    assert!(
        repo.save_account_catalog(&confirmed, b"newer")
            .await
            .unwrap()
    );
    assert!(update().await.unwrap().is_none());
    assert_eq!(
        repo.load_account_catalogs(old.account.provider())
            .await
            .unwrap()[0]
            .document
            .as_ref(),
        b"newer"
    );
    let before_plan = repo.load_current_credential(&id).await.unwrap();
    repo.update_account(ProviderAccountUpdate {
        account_id: id.clone(),
        name: "fixture".into(),
        email: None,
        plan_type: Some("other".into()),
    })
    .await
    .unwrap();
    let changed = repo
        .compare_and_swap_session_data(&before_plan.account, before_plan.credential)
        .await
        .unwrap()
        .unwrap();
    assert!(!changed.same_plan);
    assert!(
        repo.load_account_catalogs(old.account.provider())
            .await
            .unwrap()
            .is_empty()
    );
    let new_plan = AccountCatalogObservation {
        revision: changed.revision,
        plan: Some("other".into()),
        ..obs
    };
    assert!(
        repo.save_account_catalog(&new_plan, b"new plan")
            .await
            .unwrap()
    );
    repo.compare_and_swap_credentials(credential_update(
        id.as_str(),
        changed.revision.get(),
        "new access",
    ))
    .await
    .unwrap();
    assert!(
        repo.load_account_catalogs(old.account.provider())
            .await
            .unwrap()
            .is_empty()
    );
    db.close().await;
}
