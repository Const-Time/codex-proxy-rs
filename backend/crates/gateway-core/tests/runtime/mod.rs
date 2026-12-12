use gateway_core::settings::SettingsValues;
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::channel::{mpsc, oneshot};
use futures::executor::block_on;
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};

use gateway_core::account::{AccountSelectionPolicy, ProviderAccountId, RotationStrategy};
use gateway_core::lifecycle::CancellationToken;
use gateway_core::policy::{ClientApiKeyId, PlaintextClientApiKey, RateLimits};
use gateway_core::routing::snapshot::{
    RuntimeSnapshotCompiler, SnapshotAccountGroupFacts, SnapshotAccountGroupMemberFacts,
    SnapshotClientPolicyFacts, SnapshotFacts, SnapshotProviderAccountFacts, SnapshotStoreError,
    SnapshotStorePort,
};
use gateway_core::routing::{
    AccountGroupId, ConfigRevision, ProviderCatalogGeneration, ProviderCatalogPort,
    ProviderCatalogUnavailable, ProviderKind, ProviderModelCapabilities, RuntimeSnapshot,
};
use gateway_core::runtime::{
    RuntimeSnapshotHandle, RuntimeSnapshotPublisher, SnapshotControl, SnapshotRevisionStream,
    SnapshotSubscriptionError, SnapshotSubscriptionPort, runtime_revision_needs_refresh,
};
use gateway_core::task::{
    ScheduledTask, WorkerContribution, WorkerCycleContext, WorkerKind, WorkerRunnable,
};

type ReadGate<T> = Arc<Mutex<Option<oneshot::Receiver<Result<T, SnapshotStoreError>>>>>;

#[derive(Clone)]
struct TestSnapshotStore {
    facts: Arc<Mutex<Result<SnapshotFacts, SnapshotStoreError>>>,
    current_revision: Arc<Mutex<Result<ConfigRevision, SnapshotStoreError>>>,
    next_load: ReadGate<SnapshotFacts>,
    next_revision: ReadGate<ConfigRevision>,
    loads: Arc<AtomicUsize>,
}

impl TestSnapshotStore {
    fn new(facts: Result<SnapshotFacts, SnapshotStoreError>) -> Self {
        let current_revision = facts
            .as_ref()
            .map(SnapshotFacts::config_revision)
            .map_err(Clone::clone);
        Self {
            facts: Arc::new(Mutex::new(facts)),
            current_revision: Arc::new(Mutex::new(current_revision)),
            next_load: Arc::default(),
            next_revision: Arc::default(),
            loads: Arc::default(),
        }
    }
}

impl SnapshotStorePort for TestSnapshotStore {
    fn load_snapshot_facts(&self) -> BoxFuture<'_, Result<SnapshotFacts, SnapshotStoreError>> {
        Box::pin(async move {
            self.loads.fetch_add(1, Ordering::SeqCst);
            let gate = self.next_load.lock().expect("load gate lock").take();
            if let Some(gate) = gate {
                return gate.await.expect("release load");
            }
            self.facts.lock().expect("facts lock").clone()
        })
    }

    fn current_config_revision(&self) -> BoxFuture<'_, Result<ConfigRevision, SnapshotStoreError>> {
        Box::pin(async move {
            let gate = self
                .next_revision
                .lock()
                .expect("revision gate lock")
                .take();
            if let Some(gate) = gate {
                return gate.await.expect("release revision read");
            }
            self.current_revision.lock().expect("revision lock").clone()
        })
    }
}

#[derive(Default)]
struct TestSnapshotSubscriptions {
    published: Mutex<Vec<ConfigRevision>>,
    stream: Mutex<Option<SnapshotRevisionStream>>,
    next_publish: Mutex<Option<oneshot::Receiver<()>>>,
}

impl SnapshotSubscriptionPort for TestSnapshotSubscriptions {
    fn publish_snapshot_revision(
        &self,
        revision: ConfigRevision,
    ) -> BoxFuture<'_, Result<(), SnapshotSubscriptionError>> {
        Box::pin(async move {
            let gate = self.next_publish.lock().expect("publish gate lock").take();
            if let Some(gate) = gate {
                gate.await.expect("release notification");
            }
            self.published
                .lock()
                .expect("published lock")
                .push(revision);
            Ok(())
        })
    }

    fn subscribe_snapshot_revisions(
        &self,
    ) -> BoxFuture<'_, Result<SnapshotRevisionStream, SnapshotSubscriptionError>> {
        Box::pin(async move {
            Ok(self
                .stream
                .lock()
                .expect("subscription stream lock")
                .take()
                .unwrap_or_else(|| Box::pin(futures::stream::pending())))
        })
    }
}

#[test]
fn runtime_revision_reconciliation_should_refresh_missing_or_stale_snapshot() {
    assert!(!runtime_revision_needs_refresh(Some(7), 7));
    assert!(runtime_revision_needs_refresh(Some(6), 7));
    assert!(runtime_revision_needs_refresh(Some(8), 7));
    assert!(runtime_revision_needs_refresh(None, 7));
}

#[test]
fn handle_should_keep_request_snapshot_frozen_across_publish() {
    let handle = RuntimeSnapshotHandle::new(empty_snapshot(1));
    let frozen = handle.acquire().expect("initial snapshot");

    handle.publish(empty_snapshot(2));

    assert_eq!(frozen.revision().get(), 1);
    assert_eq!(handle.revision().map(ConfigRevision::get), Some(2));
}

#[test]
fn publications_follow_core_and_coalesce_without_resurrecting_suspended_lease() {
    block_on(async {
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(1));
        let source = handle.publications();
        let mut a = source.subscribe();
        let mut b = source.subscribe();
        let initial = a.next().await.unwrap();
        assert_eq!(initial.revision(), Some(revision(1)));
        assert!(!initial.cancellation().is_cancelled());
        let consumer = initial.cancellation();
        consumer.cancel();
        assert!(consumer.is_cancelled());
        assert!(!initial.cancellation().is_cancelled());
        assert_eq!(b.next().await.unwrap().revision(), Some(revision(1)));
        assert!(a.next().now_or_never().is_none());
        handle.publish(empty_snapshot(2));
        handle.publish(empty_snapshot(3));
        assert_eq!(a.next().await.unwrap().revision(), Some(revision(3)));
        assert_eq!(b.next().await.unwrap().revision(), Some(revision(3)));
        handle.suspend();
        assert!(initial.cancellation().is_cancelled());
        assert!(a.next().await.unwrap().revision().is_none());
        handle.publish(empty_snapshot(3));
        let recovered = b.next().await.unwrap();
        assert_eq!(recovered.revision(), Some(revision(3)));
        assert!(!recovered.cancellation().is_cancelled());
        assert!(initial.cancellation().is_cancelled());
        assert_eq!(a.next().await.unwrap().revision(), recovered.revision());
        assert_eq!(
            source.subscribe().next().await.unwrap().revision(),
            recovered.revision()
        );
    });
}

#[test]
fn waiting_publication_reader_is_woken_and_missing_snapshot_stays_unavailable() {
    block_on(async {
        let handle = RuntimeSnapshotHandle::default();
        let mut stream = handle.publications().subscribe();
        let initial = stream.next().await.unwrap();
        assert!(initial.revision().is_none());
        assert!(initial.cancellation().is_cancelled());
        let mut waiting = Box::pin(stream.next());
        assert!(futures::poll!(&mut waiting).is_pending());
        handle.publish(empty_snapshot(1));
        assert_eq!(waiting.await.unwrap().revision(), Some(revision(1)));
        handle.publish(empty_snapshot(1));
        assert_eq!(stream.next().await.unwrap().revision(), Some(revision(1)));
        handle.suspend();
        let suspended = stream.next().await.unwrap();
        assert!(suspended.revision().is_none());
        assert!(suspended.cancellation().is_cancelled());
    });
}

#[test]
fn publisher_should_refresh_locally_and_notify_committed_revision() {
    let store = Arc::new(TestSnapshotStore::new(Ok(facts(2, 2))));
    let compiler = Arc::new(compiler(store));
    let handle = RuntimeSnapshotHandle::new(empty_snapshot(1));
    let subscriptions = Arc::new(TestSnapshotSubscriptions::default());
    let publisher = RuntimeSnapshotPublisher::new(compiler, handle.clone(), subscriptions.clone());

    block_on(publisher.publish_committed(revision(2)));

    assert_eq!(handle.revision().map(ConfigRevision::get), Some(2));
    assert_eq!(
        subscriptions
            .published
            .lock()
            .expect("published lock")
            .as_slice(),
        &[revision(2)],
    );
}

#[test]
fn publisher_should_suspend_but_still_notify_after_committed_refresh_failure() {
    let store = Arc::new(TestSnapshotStore::new(Err(
        SnapshotStoreError::unavailable(),
    )));
    let handle = RuntimeSnapshotHandle::new(empty_snapshot(1));
    let subscriptions = Arc::new(TestSnapshotSubscriptions::default());
    let publisher = RuntimeSnapshotPublisher::new(
        Arc::new(compiler(store)),
        handle.clone(),
        subscriptions.clone(),
    );

    block_on(publisher.publish_committed(revision(2)));

    assert!(handle.acquire().is_err());
    assert_eq!(
        subscriptions
            .published
            .lock()
            .expect("published lock")
            .as_slice(),
        &[revision(2)],
    );
}

#[test]
fn snapshot_ports_and_control_should_remain_object_safe() {
    fn accept_store(_: &dyn SnapshotStorePort) {}
    fn accept_subscriptions(_: &dyn SnapshotSubscriptionPort) {}
    fn accept_control(_: &dyn SnapshotControl) {}

    let store = Arc::new(TestSnapshotStore::new(Ok(facts(1, 1))));
    let subscriptions = Arc::new(TestSnapshotSubscriptions::default());
    let publisher = RuntimeSnapshotPublisher::new(
        Arc::new(compiler(store.clone())),
        RuntimeSnapshotHandle::new(empty_snapshot(1)),
        subscriptions.clone(),
    );

    accept_store(store.as_ref());
    accept_subscriptions(subscriptions.as_ref());
    accept_control(&publisher);
}

#[test]
fn publisher_should_contribute_reconciliation_and_subscription_workers() {
    let store = Arc::new(TestSnapshotStore::new(Ok(facts(1, 1))));
    let publisher = RuntimeSnapshotPublisher::new(
        Arc::new(compiler(store)),
        RuntimeSnapshotHandle::new(empty_snapshot(1)),
        Arc::new(TestSnapshotSubscriptions::default()),
    );

    let contributions = publisher
        .worker_contributions()
        .expect("valid frozen worker definitions");
    let kinds = contributions
        .iter()
        .map(gateway_core::task::WorkerContribution::kind)
        .collect::<Vec<_>>();

    assert_eq!(
        kinds,
        vec![
            WorkerKind::RuntimeSnapshotReconciliation,
            WorkerKind::RuntimeChangeSubscription,
        ],
    );
}

#[test]
fn overlapping_refreshes_should_not_restore_revoked_account_scope() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let catalog = Arc::new(TestCatalog::default());
        *catalog.next_query.lock().expect("catalog gate lock") = Some(gate);
        let store = Arc::new(TestSnapshotStore::new(Ok(scoped_facts(10, true))));
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(9));
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(catalog_compiler(store.clone(), catalog.clone())),
            handle.clone(),
            Arc::new(TestSnapshotSubscriptions::default()),
        );
        let other_publisher = publisher.clone();

        // 旧刷新已读完 revision 10 的完整事实，停在目录查询；不用 sleep 碰调度概率。
        let mut old = Box::pin(publisher.refresh());
        assert!(futures::poll!(old.as_mut()).is_pending());
        assert_eq!(catalog.queries.load(Ordering::SeqCst), 1);
        *store.facts.lock().expect("facts lock") = Ok(scoped_facts(11, false));
        *store.current_revision.lock().expect("revision lock") = Ok(revision(11));
        let mut new = Box::pin(other_publisher.refresh());
        assert!(futures::poll!(new.as_mut()).is_pending());
        assert_eq!(store.loads.load(Ordering::SeqCst), 1);
        assert_eq!(handle.revision(), Some(revision(9)));

        release.send(()).expect("release old catalog query");
        assert_eq!(
            old.await.expect("old refresh retries the race"),
            revision(11)
        );
        let frozen_old = handle.acquire().expect("old request snapshot");
        assert!(!removed_account_allowed(&frozen_old));
        assert_eq!(new.await.expect("new refresh"), revision(11));
        let current = handle.acquire().expect("new request snapshot");
        assert!(!removed_account_allowed(&current));
        assert_eq!(current.revision(), revision(11));
        assert!(!removed_account_allowed(&frozen_old));
        assert_eq!(frozen_old.revision(), revision(11));
    });
}

#[test]
fn failed_committed_refresh_should_suspend_before_next_publication() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let store = Arc::new(TestSnapshotStore::new(Ok(facts(11, 11))));
        *store.next_load.lock().expect("load gate lock") = Some(gate);
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(9));
        let subscriptions = Arc::new(TestSnapshotSubscriptions::default());
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(compiler(store.clone())),
            handle.clone(),
            subscriptions.clone(),
        );
        let other_publisher = publisher.clone();
        let mut old = publisher.publish_committed(revision(10));
        assert!(futures::poll!(old.as_mut()).is_pending());
        let mut new = other_publisher.publish_committed(revision(11));
        assert!(futures::poll!(new.as_mut()).is_pending());
        assert_eq!(store.loads.load(Ordering::SeqCst), 1);

        release
            .send(Err(SnapshotStoreError::unavailable()))
            .expect("release failed facts read");
        old.await;
        assert!(handle.acquire().is_err());
        new.await;
        assert_eq!(handle.revision(), Some(revision(11)));
        assert_eq!(
            *subscriptions.published.lock().expect("published lock"),
            vec![revision(10), revision(11)],
        );
    });
}

#[test]
fn reconciliation_revision_failure_should_not_suspend_later_committed_refresh() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let store = Arc::new(TestSnapshotStore::new(Ok(facts(11, 11))));
        *store.next_revision.lock().expect("revision gate lock") = Some(gate);
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(9));
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(compiler(store.clone())),
            handle.clone(),
            Arc::new(TestSnapshotSubscriptions::default()),
        );
        let (task, context) = reconciliation_task(&publisher);
        let mut reconcile = task.run_cycle(context);
        assert!(futures::poll!(reconcile.as_mut()).is_pending());
        let mut committed = publisher.publish_committed(revision(11));
        assert!(futures::poll!(committed.as_mut()).is_pending());
        assert_eq!(store.loads.load(Ordering::SeqCst), 0);

        release
            .send(Err(SnapshotStoreError::unavailable()))
            .expect("release failed revision read");
        assert!(reconcile.await.is_err());
        // 被配置提交取消的后台读取不能暂停仍有效的旧快照。
        assert_eq!(handle.revision(), Some(revision(9)));
        committed.await;
        assert_eq!(handle.revision(), Some(revision(11)));
    });
}

#[test]
fn subscription_refresh_should_wait_for_inflight_compile_and_reload_authoritative_facts() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let catalog = Arc::new(TestCatalog::default());
        *catalog.next_query.lock().expect("catalog gate lock") = Some(gate);
        let store = Arc::new(TestSnapshotStore::new(Ok(scoped_facts(10, true))));
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(9));
        let (notifications, stream) = mpsc::unbounded();
        let subscriptions = Arc::new(TestSnapshotSubscriptions {
            stream: Mutex::new(Some(Box::pin(stream))),
            ..TestSnapshotSubscriptions::default()
        });
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(catalog_compiler(store.clone(), catalog)),
            handle.clone(),
            subscriptions,
        );
        let task = publisher
            .worker_contributions()
            .expect("workers")
            .into_iter()
            .find_map(|contribution| match contribution {
                WorkerContribution::Registration(registration) => match registration.runnable {
                    WorkerRunnable::Daemon { task, .. } => Some(task),
                    WorkerRunnable::Scheduled { .. } => None,
                },
                WorkerContribution::Disabled { .. } => None,
            })
            .expect("subscription task");
        let cancellation = CancellationToken::new();
        let mut daemon = task.run(cancellation.clone());
        let mut old = Box::pin(publisher.refresh());
        assert!(futures::poll!(old.as_mut()).is_pending());
        *store.facts.lock().expect("facts lock") = Ok(scoped_facts(11, false));
        *store.current_revision.lock().expect("revision lock") = Ok(revision(11));
        // 通知只是提示，即使版本过期也要在取得发布权后重新读取 Store。
        notifications
            .unbounded_send(Ok(revision(3)))
            .expect("notify");
        assert!(futures::poll!(daemon.as_mut()).is_pending());
        assert_eq!(store.loads.load(Ordering::SeqCst), 1);
        assert_eq!(handle.revision(), Some(revision(9)));

        release.send(()).expect("release old catalog query");
        old.await.expect("old refresh");
        assert!(futures::poll!(daemon.as_mut()).is_pending());
        let current = handle.acquire().expect("subscription snapshot");
        assert_eq!(current.revision(), revision(11));
        assert!(!removed_account_allowed(&current));
        cancellation.cancel();
        daemon.await.expect("stop subscription");
    });
}

#[test]
fn reconciliation_should_fail_closed_on_persisted_revision_rollback_and_recover() {
    block_on(async {
        let store = Arc::new(TestSnapshotStore::new(Ok(facts(7, 7))));
        *store.facts.lock().expect("facts lock") = Err(SnapshotStoreError::unavailable());
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(8));
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(compiler(store.clone())),
            handle.clone(),
            Arc::new(TestSnapshotSubscriptions::default()),
        );
        let (task, context) = reconciliation_task(&publisher);

        assert!(task.run_cycle(context.clone()).await.is_err());
        assert!(handle.acquire().is_err());
        *store.facts.lock().expect("facts lock") = Ok(facts(7, 7));
        task.run_cycle(context.clone()).await.expect("recover");
        assert_eq!(handle.revision(), Some(revision(7)));

        // 有效的持久回退也必须发布，不能用 revision 数值单调性掩盖竞争。
        *store.facts.lock().expect("facts lock") = Ok(facts(6, 6));
        *store.current_revision.lock().expect("revision lock") = Ok(revision(6));
        task.run_cycle(context).await.expect("publish rollback");
        assert_eq!(handle.revision(), Some(revision(6)));
    });
}

#[test]
fn catalog_only_reconciliation_should_keep_snapshot_on_failure_and_retry_generation() {
    block_on(async {
        let catalog = Arc::new(TestCatalog::default());
        let store = Arc::new(TestSnapshotStore::new(Ok(scoped_facts(10, true))));
        let handle = RuntimeSnapshotHandle::default();
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(catalog_compiler(store.clone(), catalog.clone())),
            handle.clone(),
            Arc::new(TestSnapshotSubscriptions::default()),
        );
        publisher.refresh().await.expect("initial snapshot");
        let frozen = handle.acquire().expect("frozen snapshot");
        let (task, context) = reconciliation_task(&publisher);
        task.run_cycle(context.clone()).await.expect("unchanged");
        assert_eq!(store.loads.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(
            &frozen,
            &handle.acquire().expect("unchanged snapshot")
        ));

        catalog.generation.store(1, Ordering::SeqCst);
        *store.facts.lock().expect("facts lock") = Err(SnapshotStoreError::unavailable());
        assert!(task.run_cycle(context.clone()).await.is_err());
        assert!(Arc::ptr_eq(
            &frozen,
            &handle.acquire().expect("retained snapshot")
        ));
        *store.facts.lock().expect("facts lock") = Ok(scoped_facts(10, true));
        task.run_cycle(context)
            .await
            .expect("retry catalog refresh");
        let current = handle.acquire().expect("refreshed catalog");
        assert_eq!(current.revision(), revision(10));
        assert_eq!(
            current
                .provider_catalog_generations()
                .values()
                .copied()
                .collect::<Vec<_>>(),
            vec![ProviderCatalogGeneration::new(1)],
        );
        assert_eq!(
            frozen
                .provider_catalog_generations()
                .values()
                .copied()
                .collect::<Vec<_>>(),
            vec![ProviderCatalogGeneration::new(0)],
        );
    });
}

#[test]
fn dropping_inflight_refresh_should_release_publication_for_next_refresh() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let store = Arc::new(TestSnapshotStore::new(Ok(facts(11, 11))));
        *store.next_load.lock().expect("load gate lock") = Some(gate);
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(9));
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(compiler(store)),
            handle.clone(),
            Arc::new(TestSnapshotSubscriptions::default()),
        );
        let mut cancelled = Box::pin(publisher.refresh());
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        let mut next = Box::pin(publisher.refresh());
        assert!(futures::poll!(next.as_mut()).is_pending());
        drop(cancelled);
        assert!(release.send(Ok(facts(10, 10))).is_err());
        assert_eq!(next.await.expect("next refresh"), revision(11));
        assert_eq!(handle.revision(), Some(revision(11)));
    });
}

#[test]
fn pending_notification_should_not_block_next_local_refresh() {
    block_on(async {
        let (release, gate) = oneshot::channel();
        let store = Arc::new(TestSnapshotStore::new(Ok(facts(10, 10))));
        let handle = RuntimeSnapshotHandle::new(empty_snapshot(9));
        let subscriptions = Arc::new(TestSnapshotSubscriptions {
            next_publish: Mutex::new(Some(gate)),
            ..TestSnapshotSubscriptions::default()
        });
        let publisher = RuntimeSnapshotPublisher::new(
            Arc::new(compiler(store.clone())),
            handle.clone(),
            subscriptions,
        );
        let mut committed = publisher.publish_committed(revision(10));
        assert!(futures::poll!(committed.as_mut()).is_pending());
        assert_eq!(handle.revision(), Some(revision(10)));
        *store.facts.lock().expect("facts lock") = Ok(facts(11, 11));
        *store.current_revision.lock().expect("revision lock") = Ok(revision(11));
        let mut next = Box::pin(publisher.refresh());
        assert_eq!(
            futures::poll!(next.as_mut()),
            std::task::Poll::Ready(Ok(revision(11))),
        );
        release.send(()).expect("release notification");
        committed.await;
        assert_eq!(handle.revision(), Some(revision(11)));
    });
}

fn reconciliation_task(
    publisher: &RuntimeSnapshotPublisher,
) -> (Box<dyn ScheduledTask>, WorkerCycleContext) {
    publisher
        .worker_contributions()
        .expect("workers")
        .into_iter()
        .find_map(|contribution| match contribution {
            WorkerContribution::Registration(registration) => match registration.runnable {
                WorkerRunnable::Scheduled { task, .. } => Some((
                    task,
                    WorkerCycleContext::new(registration.id, None, CancellationToken::new()),
                )),
                WorkerRunnable::Daemon { .. } => None,
            },
            WorkerContribution::Disabled { .. } => None,
        })
        .expect("reconciliation task")
}

#[derive(Default)]
struct TestCatalog {
    generation: AtomicU64,
    queries: AtomicUsize,
    next_query: Mutex<Option<oneshot::Receiver<()>>>,
}

impl ProviderCatalogPort for TestCatalog {
    fn catalog_generations(&self) -> BTreeMap<ProviderKind, ProviderCatalogGeneration> {
        BTreeMap::from([(
            ProviderKind::new("audit").expect("provider"),
            ProviderCatalogGeneration::new(self.generation.load(Ordering::SeqCst)),
        )])
    }

    fn query_model_capabilities(
        &self,
        _: &ProviderKind,
    ) -> BoxFuture<'_, Result<Vec<ProviderModelCapabilities>, ProviderCatalogUnavailable>> {
        Box::pin(async move {
            self.queries.fetch_add(1, Ordering::SeqCst);
            let gate = self.next_query.lock().expect("catalog gate lock").take();
            if let Some(gate) = gate {
                gate.await.expect("release catalog query");
            }
            Ok(Vec::new())
        })
    }
}

fn catalog_compiler(
    store: Arc<dyn SnapshotStorePort>,
    catalog: Arc<TestCatalog>,
) -> RuntimeSnapshotCompiler {
    RuntimeSnapshotCompiler::new(store, catalog)
}

fn scoped_facts(value: u64, allow_removed: bool) -> SnapshotFacts {
    let group = AccountGroupId::new(format!("grp_{:032x}", 1)).expect("group");
    let keep = ProviderAccountId::new("acct_audit_keep").expect("kept account");
    let removed = ProviderAccountId::new("acct_audit_removed").expect("removed account");
    let mut memberships = vec![SnapshotAccountGroupMemberFacts::new(
        group.clone(),
        keep.clone(),
    )];
    if allow_removed {
        memberships.push(SnapshotAccountGroupMemberFacts::new(
            group.clone(),
            removed.clone(),
        ));
    }
    SnapshotFacts::new(
        revision(value),
        revision(value),
        SettingsValues::new(3, 0, "smart", BTreeMap::new(), None, None),
        vec![SnapshotClientPolicyFacts::new(
            ClientApiKeyId::new("key_audit_synthetic").expect("key ID"),
            PlaintextClientApiKey::new("sk_audit_synthetic_not_a_real_key").expect("synthetic key"),
            vec![group.clone()],
            RateLimits::unlimited(),
        )],
        vec![SnapshotAccountGroupFacts::new(
            group,
            "Synthetic group".to_owned(),
            true,
        )],
        vec![
            SnapshotProviderAccountFacts::new(keep, "audit"),
            SnapshotProviderAccountFacts::new(removed, "audit"),
        ],
        memberships,
    )
}

fn removed_account_allowed(snapshot: &RuntimeSnapshot) -> bool {
    snapshot
        .client_policies()
        .next()
        .expect("client policy")
        .account_scope()
        .allows(&ProviderAccountId::new("acct_audit_removed").expect("removed account"))
}

fn facts(config_revision: u64, observed_current_revision: u64) -> SnapshotFacts {
    SnapshotFacts::new(
        revision(config_revision),
        revision(observed_current_revision),
        SettingsValues::new(
            3,
            50,
            "smart",
            BTreeMap::from([("public-model".to_owned(), "upstream-model".to_owned())]),
            None,
            None,
        ),
        vec![SnapshotClientPolicyFacts::new(
            ClientApiKeyId::new("key_one").expect("key ID"),
            PlaintextClientApiKey::new("sk_test").expect("plaintext key"),
            Vec::new(),
            RateLimits::unlimited(),
        )],
        Vec::<SnapshotAccountGroupFacts>::new(),
        Vec::<SnapshotProviderAccountFacts>::new(),
        Vec::<SnapshotAccountGroupMemberFacts>::new(),
    )
}

fn compiler(store: Arc<dyn SnapshotStorePort>) -> RuntimeSnapshotCompiler {
    catalog_compiler(store, Arc::new(TestCatalog::default()))
}

fn empty_snapshot(value: u64) -> RuntimeSnapshot {
    RuntimeSnapshot::new(
        revision(value),
        AccountSelectionPolicy::new(
            RotationStrategy::Smart,
            NonZeroU32::new(1).expect("positive concurrency"),
            Duration::ZERO,
        ),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    )
    .expect("empty snapshot")
}

fn revision(value: u64) -> ConfigRevision {
    ConfigRevision::new(value).expect("positive revision")
}

#[test]
fn committed_scope_change_preempts_slow_catalog_and_reconciles_later() {
    block_on(async {
        let catalog = Arc::new(TestCatalog::default());
        let store = Arc::new(TestSnapshotStore::new(Ok(scoped_facts(10, true))));
        let compiler = Arc::new(catalog_compiler(store.clone(), catalog.clone()));
        let handle = RuntimeSnapshotHandle::new(compiler.compile().await.unwrap());
        let frozen = handle.acquire().unwrap();
        let delegated = handle
            .client_access(frozen.client_policies().next().unwrap())
            .unwrap();
        let publisher = RuntimeSnapshotPublisher::new(
            compiler,
            handle.clone(),
            Arc::new(TestSnapshotSubscriptions::default()),
        );
        let (release, gate) = oneshot::channel();
        *catalog.next_query.lock().unwrap() = Some(gate);
        let mut background = Box::pin(publisher.refresh());
        assert!(futures::poll!(background.as_mut()).is_pending());
        *store.facts.lock().unwrap() = Ok(scoped_facts(11, false));
        *store.current_revision.lock().unwrap() = Ok(revision(11));
        let mut committed = publisher.publish_committed(revision(11));
        assert!(futures::poll!(committed.as_mut()).is_pending());
        assert!(background.await.is_err());
        assert!(
            release.send(()).is_err(),
            "slow catalog future was cancelled"
        );
        committed.await;
        assert_eq!(
            catalog.queries.load(Ordering::SeqCst),
            2,
            "committed refresh reuses catalog"
        );
        assert_eq!(handle.revision(), Some(revision(11)));
        assert!(!removed_account_allowed(&handle.acquire().unwrap()));
        assert!(
            delegated.cancellation().is_cancelled(),
            "delegated plugin calls lose the removed scope immediately"
        );
        assert!(
            removed_account_allowed(&frozen),
            "in-flight requests retain frozen scope"
        );
        let (task, context) = reconciliation_task(&publisher);
        task.run_cycle(context).await.unwrap();
        assert_eq!(
            catalog.queries.load(Ordering::SeqCst),
            3,
            "background reconciles cached catalog"
        );
        assert!(!removed_account_allowed(&handle.acquire().unwrap()));
    });
}

#[test]
fn account_membership_edits_only_revoke_keys_whose_grants_change() {
    let group = |i: u32| AccountGroupId::new(format!("grp_{i:032x}")).unwrap();
    let account = |name: &str| ProviderAccountId::new(name).unwrap();
    let compile = |version, moved_to| {
        let policies = [
            ("key_all", vec![]),
            ("key_one", vec![group(1)]),
            ("key_two", vec![group(2)]),
            ("key_three", vec![group(3)]),
        ]
        .into_iter()
        .map(|(id, groups)| {
            SnapshotClientPolicyFacts::new(
                ClientApiKeyId::new(id).unwrap(),
                PlaintextClientApiKey::new(format!("sk_{id}")).unwrap(),
                groups,
                RateLimits::unlimited(),
            )
        })
        .collect();
        let facts = SnapshotFacts::new(
            revision(version),
            revision(version),
            SettingsValues::new(3, 0, "smart", BTreeMap::new(), None, None),
            policies,
            (1..=3)
                .map(|i| SnapshotAccountGroupFacts::new(group(i), format!("Group {i}"), true))
                .collect(),
            ["acct_1", "acct_2", "acct_3", "acct_moving"]
                .map(|id| SnapshotProviderAccountFacts::new(account(id), "audit"))
                .into(),
            vec![
                SnapshotAccountGroupMemberFacts::new(group(1), account("acct_1")),
                SnapshotAccountGroupMemberFacts::new(group(2), account("acct_2")),
                SnapshotAccountGroupMemberFacts::new(group(3), account("acct_3")),
                // This account remains accessible to group 3 throughout the edit.
                SnapshotAccountGroupMemberFacts::new(group(3), account("acct_moving")),
                SnapshotAccountGroupMemberFacts::new(group(moved_to), account("acct_moving")),
            ],
        );
        block_on(compiler(Arc::new(TestSnapshotStore::new(Ok(facts)))).compile()).unwrap()
    };
    let before = compile(1, 1);
    let snapshots = RuntimeSnapshotHandle::new(before.clone());
    let clients = before
        .client_policies()
        .map(|policy| (policy, snapshots.client_access(policy).unwrap()))
        .collect::<Vec<_>>();
    snapshots.publish(compile(2, 2));
    for (policy, access) in &clients {
        let id = policy.key_id().as_str();
        let unchanged = matches!(id, "key_all" | "key_three");
        assert_eq!(!access.cancellation().is_cancelled(), unchanged, "{id}");
        assert_eq!(snapshots.client_access(policy).is_ok(), unchanged, "{id}");
    }
    snapshots.publish(compile(3, 1));
    for (policy, access) in clients {
        let id = policy.key_id().as_str();
        assert_eq!(
            access.cancellation().is_cancelled(),
            matches!(id, "key_one" | "key_two"),
            "{id}"
        );
    }
}

#[test]
fn account_and_group_policy_changes_still_revoke_the_affected_grants() {
    use gateway_core::account::{AccountModelAccess, AccountModelAccessMode, FastMode};

    let group_id = AccountGroupId::new(format!("grp_{:032x}", 1)).unwrap();
    let account_id = ProviderAccountId::new("acct_audit").unwrap();
    let group = SnapshotAccountGroupFacts::new(group_id.clone(), "Team".to_owned(), true);
    let account = SnapshotProviderAccountFacts::new(account_id.clone(), "audit");
    let compile = |version, group, account| {
        let facts = SnapshotFacts::new(
            revision(version),
            revision(version),
            SettingsValues::new(3, 0, "smart", BTreeMap::new(), None, None),
            [("all", vec![]), ("team", vec![group_id.clone()])]
                .map(|(id, groups)| {
                    SnapshotClientPolicyFacts::new(
                        ClientApiKeyId::new(id).unwrap(),
                        PlaintextClientApiKey::new(format!("sk_{id}")).unwrap(),
                        groups,
                        RateLimits::unlimited(),
                    )
                })
                .into(),
            vec![group],
            vec![account],
            vec![SnapshotAccountGroupMemberFacts::new(
                group_id.clone(),
                account_id.clone(),
            )],
        );
        block_on(compiler(Arc::new(TestSnapshotStore::new(Ok(facts)))).compile()).unwrap()
    };
    let before = compile(1, group.clone(), account.clone());
    let check = |changed, affects_all| {
        let snapshots = RuntimeSnapshotHandle::new(before.clone());
        let guards = before
            .client_policies()
            .map(|policy| (policy, snapshots.client_access(policy).unwrap()))
            .collect::<Vec<_>>();
        snapshots.publish(changed);
        for (policy, guard) in guards {
            let revoked = affects_all || policy.key_id().as_str() == "team";
            assert_eq!(guard.cancellation().is_cancelled(), revoked);
            assert_eq!(snapshots.client_access(policy).is_err(), revoked);
        }
    };
    let denied =
        AccountModelAccess::new(AccountModelAccessMode::Denylist, vec!["private".to_owned()])
            .unwrap();
    let hours = serde_json::from_value(serde_json::json!({
        "enabled": true, "timeZone": "Asia/Shanghai", "windows": [{"start":"08:00","end":"18:00"}]
    }))
    .unwrap();
    for changed in [
        group.clone().with_model_access(denied.clone()),
        group.clone().with_dispatch_hours(hours),
        group.clone().with_image_generation(false),
        group.clone().with_subagents(false),
        group.clone().with_fast_mode(FastMode::Disabled),
        SnapshotAccountGroupFacts::new(group_id.clone(), "Team".to_owned(), false),
    ] {
        check(compile(2, changed, account.clone()), false);
    }
    check(compile(2, group, account.with_model_access(denied)), true);
}

#[test]
fn delegated_access_is_revoked_at_publication_without_waiting_for_the_consumer() {
    let store = Arc::new(TestSnapshotStore::new(Ok(facts(1, 1))));
    let original = block_on(compiler(store).compile()).unwrap();
    let policy = original.client_policies().next().unwrap().clone();
    let snapshots = RuntimeSnapshotHandle::new(original.clone());
    let access = snapshots.client_access(&policy).unwrap();
    snapshots.publish(original.clone());
    assert!(
        !access.cancellation().is_cancelled(),
        "unrelated publication preserves authorization"
    );
    snapshots.publish(empty_snapshot(2));
    assert!(access.cancellation().is_cancelled());
    snapshots.publish(original);
    assert!(
        access.cancellation().is_cancelled(),
        "re-enable cannot revive an old call"
    );
    let next = snapshots.client_access(&policy).unwrap();
    snapshots.suspend();
    assert!(next.cancellation().is_cancelled());
    assert!(snapshots.client_access(&policy).is_err());
}
