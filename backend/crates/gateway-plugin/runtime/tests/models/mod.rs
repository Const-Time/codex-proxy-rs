mod affinity;
mod compatibility;
pub(crate) mod fixture;
pub(crate) mod http;
mod workbench;
use fixture::*;
use gateway_admin::ports::plugins::PluginService;
use gateway_core::engine::{execution::ExecutionService, middleware::*};
use serde_json::json;
use std::{sync::atomic::Ordering, time::Duration};

#[tokio::test]
async fn account_probe_enforces_advertised_limit_and_releases_per_account_guards() {
    use gateway_core::lifecycle::CancellationToken;
    let accounts: Vec<_> = (0..=16).map(|i| format!("acct_{i}")).collect();
    let ids: Vec<_> = accounts.iter().map(String::as_str).collect();
    let fixture = Fixture::with_accounts(&ids).await;
    let capabilities = fixture
        .call(json!({"mode":"raw","method":"host.account.probe.capabilities","params":{}}))
        .await;
    let maximum = capabilities["result"]["maximum_concurrent_accounts"]
        .as_u64()
        .unwrap() as usize;
    assert_eq!(maximum, 16);
    let make_request = |account: &str, cancellation: CancellationToken, stall: bool| {
        let mut request = crate::support::request("models");
        request.actor.actor = gateway_admin::model::MutationActor::AdminSession {
            admin_user_id: "alice".into(),
        };
        request.body=serde_json::to_vec(&json!({"operation":"models","mode":"raw","method":"host.account.probe","params":{"account_id":account,"model":"gpt-native"},"body":{"model":"gpt-native","input":"OK","mode":if stall {"stall"} else {""}}})).unwrap();
        request.invocation = Some(gateway_admin::model::plugins::PluginInvocationContext {
            context: gateway_core::engine::middleware::http::Context {
                request_id: format!("probe-{account}"),
                call_id: format!("root-{account}"),
                parent_call_id: None,
                call_scope: Default::default(),
                model_parent: None,
                cancellation,
                deadline_at: Default::default(),
            },
            http: None,
            services: None,
        });
        request
    };
    let stop = CancellationToken::new();
    let probes = futures::future::join_all(ids[..maximum].iter().map(|id| {
        fixture
            .manager
            .handle(&fixture.id, 1, make_request(id, stop.clone(), true))
    }));
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(probes, async {
            while fixture.core.starts.load(Ordering::SeqCst) < maximum {
                tokio::task::yield_now().await;
            }
            for id in [ids[0], ids[maximum]] {
                let reply = fixture
                    .manager
                    .handle(&fixture.id, 1, make_request(id, Default::default(), false))
                    .await
                    .unwrap();
                let value: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(value["error"]["code"], "capacity", "{value}");
            }
            assert_eq!(fixture.core.starts.load(Ordering::SeqCst), maximum);
            stop.cancel();
        });
    })
    .await
    .unwrap();
    let reply = fixture
        .manager
        .handle(
            &fixture.id,
            1,
            make_request(ids[0], Default::default(), false),
        )
        .await
        .unwrap();
    let value: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(value["result"]["status"], "ok", "{value}");
    assert!(fixture.core.charges.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
    assert!(fixture.core.leases.lock().unwrap().is_empty());
}

#[tokio::test]
async fn account_probe_requires_admin_and_bounds_native_diagnostics_without_key_billing() {
    use gateway_admin::model::MutationActor;
    let fixture = Fixture::new().await;
    let input = json!({"mode":"raw","method":"host.account.probe","params":{"account_id":"acct_allowed","model":"gpt-native"},"body":{"model":"gpt-native","input":"diagnostic","max_output_tokens":90000}});
    let capabilities = json!({"mode":"raw","method":"host.account.probe.capabilities","params":{}});
    let supported = fixture.call(capabilities.clone()).await;
    assert_eq!(supported["result"]["maximum_concurrent_accounts"], 16);
    assert_eq!(
        supported["result"]["scheduled_detection"], true,
        "{supported}"
    );
    for actor in [
        MutationActor::System,
        MutationActor::AdminApiKey,
        MutationActor::Plugin {
            instance_id: fixture.id.clone(),
            revision: std::num::NonZeroU64::new(1).unwrap(),
        },
    ] {
        let denied = fixture.call_as(capabilities.clone(), actor.clone()).await;
        assert_eq!(denied["error"]["code"], "permission_denied", "{denied}");
        let output = fixture.call_as(input.clone(), actor).await;
        assert_eq!(output["error"]["code"], "permission_denied", "{output}");
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    for extra in [
        json!({"tools":[]}),
        json!({"previous_response_id":"response-parent"}),
        json!({"model":"other-model"}),
    ] {
        let mut bad = input.clone();
        bad["body"]
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let output = fixture.call(bad).await;
        assert_eq!(output["error"]["code"], "invalid_input", "{output}");
    }
    let output = tokio::time::timeout(Duration::from_secs(5), fixture.call(input))
        .await
        .unwrap();
    assert!(output.get("error").is_none(), "{output}");
    assert_eq!(output["result"]["status"], "ok");
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.key_data.reads.load(Ordering::SeqCst), 0);
    assert!(fixture.core.charges.lock().unwrap().is_empty());
    assert_eq!(
        fixture.core.bodies.lock().unwrap()[0]["max_output_tokens"],
        4096
    );
    assert_eq!(fixture.core.bodies.lock().unwrap()[0]["stream"], true);
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn account_probe_accepts_browser_root_rejects_descendants_and_releases_cancelled_work() {
    let fixture = Fixture::new().await;
    let make_request = |parent: Option<&str>,
                        cancellation: gateway_core::lifecycle::CancellationToken,
                        stall: bool| {
        let mut request = crate::support::request("models");
        request.actor.actor = gateway_admin::model::MutationActor::AdminSession {
            admin_user_id: "alice".into(),
        };
        request.body = serde_json::to_vec(&json!({"operation":"models","mode":"raw","method":"host.account.probe","params":{"account_id":"acct_allowed","model":"gpt-native"},"body":{"model":"gpt-native","input":"OK","mode":if stall {"stall"} else {""}}})).unwrap();
        request.invocation = Some(gateway_admin::model::plugins::PluginInvocationContext {
            context: gateway_core::engine::middleware::http::Context {
                request_id: "probe-browser".into(),
                call_id: "root".into(),
                parent_call_id: parent.map(str::to_owned),
                call_scope: Default::default(),
                model_parent: None,
                cancellation,
                deadline_at: Default::default(),
            },
            http: None,
            services: None,
        });
        request
    };
    let response = fixture
        .manager
        .handle(
            &fixture.id,
            1,
            make_request(Some("parent"), Default::default(), false),
        )
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["error"]["code"], "permission_denied");
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.manager.handle(
            &fixture.id,
            1,
            make_request(None, Default::default(), false),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["result"]["status"], "ok", "{body}");
    let cancellation = gateway_core::lifecycle::CancellationToken::new();
    let request = make_request(None, cancellation.clone(), true);
    let call = fixture.manager.handle(&fixture.id, 1, request);
    let (response, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(call, async {
            while fixture.core.starts.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
            let duplicate = fixture
                .manager
                .handle(
                    &fixture.id,
                    1,
                    make_request(None, Default::default(), false),
                )
                .await
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&duplicate.body).unwrap();
            assert_eq!(
                value["error"]["code"], "capacity",
                "same account must remain exclusive with free global slots: {value}"
            );
            assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 2);
            cancellation.cancel();
        })
    })
    .await
    .unwrap();
    if let Ok(response) = response {
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert!(
            body.get("error").is_some(),
            "cancelled probe returned success: {body}"
        );
    }
    assert!(fixture.core.charges.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
    assert!(fixture.core.leases.lock().unwrap().is_empty());
}

#[tokio::test]
async fn model_callbacks_inherit_host_bound_request_origin() {
    use gateway_core::engine::nested::{ExtensionCallScope, RequestContext};
    use std::sync::Arc;
    let fixture = Fixture::new().await;
    let origin = RequestContext {
        method: "POST".into(),
        uri: "/plugins/model".into(),
        http_version: "HTTP/1.1".into(),
        headers: vec![MiddlewareHeader::new(
            "User-Agent",
            bytes::Bytes::from_static(b"origin-test/1"),
        )],
        peer_addr: None,
        client_ip: Some("192.0.2.42".parse().unwrap()),
    };
    let mut request = crate::support::request("models");
    request.actor.actor = gateway_admin::model::MutationActor::AdminSession {
        admin_user_id: "alice".into(),
    };
    request.body =
        serde_json::to_vec(&json!({"operation":"models","mode":"unary","key":"key_alice"}))
            .unwrap();
    request.invocation = Some(gateway_admin::model::plugins::PluginInvocationContext {
        context: gateway_core::engine::middleware::http::Context {
            request_id: "origin-request".into(),
            call_id: "origin-call".into(),
            parent_call_id: None,
            call_scope: ExtensionCallScope::default().with_request(Arc::new(origin)),
            model_parent: None,
            cancellation: Default::default(),
            deadline_at: Default::default(),
        },
        http: None,
        services: None,
    });
    let response = fixture
        .manager
        .handle(&fixture.id, 1, request)
        .await
        .unwrap();
    let response: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert!(response.get("error").is_none(), "{response}");
    fixture.clean(1).await;
    {
        let requests = fixture.core.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].client_ip, Some("192.0.2.42".parse().unwrap()));
        assert_eq!(requests[0].user_agent.as_deref(), Some("origin-test/1"));
    }
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn management_system_api_key_and_plugin_actors_do_not_obtain_system_command_key_authority() {
    use gateway_admin::model::MutationActor;
    let fixture = Fixture::new().await;
    for actor in [
        MutationActor::System,
        MutationActor::AdminApiKey,
        MutationActor::Plugin {
            instance_id: fixture.id.clone(),
            revision: std::num::NonZeroU64::new(1).unwrap(),
        },
    ] {
        for input in [
            json!({"mode":"raw","method":"host.keys.list","params":{"limit":1}}),
            json!({"mode":"unary","key":"key_system"}),
        ] {
            let output = fixture.call_as(input, actor.clone()).await;
            assert_eq!(output["error"]["code"], "permission_denied");
        }
    }
    assert_eq!(fixture.key_data.reads.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    fixture.manager.shutdown().await;
}

fn native_context(
    parent: &gateway_core::engine::execution::PreparedRootExecution,
) -> MiddlewareContext {
    MiddlewareContext {
        excluded_plugin_instances: parent.nested_context().scope().excluded_instances().clone(),
        request_id: parent.request_id().clone(),
        client_key_id: parent.client().policy().key_id().clone(),
        account_group_ids: vec![],
        mount: MiddlewareMount::Request,
        attempt_index: None,
        operation: gateway_core::operation::OperationKind::Generate,
        endpoint: "/v1/responses".into(),
        transport: gateway_core::engine::execution::ClientTransport::HttpJson,
        provider: None,
        model: Some("gpt-native".into()),
        account_id: None,
        cancellation: parent.cancellation(),
        deadline_at: parent.deadline_at(),
    }
}

#[tokio::test]
async fn native_children_run_request_and_attempt_rewrites_with_one_original_charge() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    for (index, mode) in ["unary", "stream", "small"].into_iter().enumerate() {
        let result = fixture
            .call(json!({"mode":mode,"key":"key_alice","provider_mode":"native-transform"}))
            .await;
        assert!(result.get("error").is_none(), "{mode}: {result}");
        fixture.clean(index + 1).await;
        {
            let bodies = fixture.core.bodies.lock().unwrap();
            assert_eq!(bodies[index]["plugin_request"], true);
            assert_eq!(bodies[index]["plugin_attempt"], true);
        }
        let snapshots = result["batch"].as_array().unwrap();
        let costs = snapshots
            .iter()
            .map(|e| {
                e.pointer("/host/costs")
                    .and_then(|c| c.as_array())
                    .map_or(0, Vec::len)
            })
            .sum::<usize>();
        assert_eq!(
            costs, 1,
            "rewritten facts remain the original read-only receipt: {result}"
        );
        assert!(
            snapshots.iter().any(|e| {
                let data = &e["wire"]["payload"]["data"];
                let projected = if mode == "unary" {
                    &data["response"]
                } else {
                    data
                };
                projected["plugin_request"] == true && projected["plugin_attempt"] == true
            }),
            "{result}"
        );
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 3);
    assert!(
        fixture
            .core
            .charges
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.amount_usd.scaled() == 123)
    );
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_request_short_circuit_returns_wire_without_admission_or_charge() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    let result = fixture
        .call(json!({"key":"key_alice","provider_mode":"native-short"}))
        .await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["events"], 1);
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.core.active.load(Ordering::SeqCst), 0);
    assert!(fixture.core.requests.lock().unwrap().is_empty());
    assert!(fixture.core.charges.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_attempt_calls_after_next_use_the_actual_parent_account_without_wire_ids() {
    for (accounts, target, expected) in [
        (vec!["acct_allowed"], None, None),
        (
            vec!["acct_allowed", "acct_alternative"],
            Some("acct_allowed"),
            None,
        ),
        (
            vec!["acct_allowed", "acct_alternative"],
            None,
            Some("acct_alternative"),
        ),
        (
            vec!["acct_allowed", "acct_alternative"],
            Some("acct_alternative"),
            Some("acct_alternative"),
        ),
    ] {
        let fixture = Fixture::with_accounts(&accounts).await;
        fixture.install_layers().await;
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            fixture.call(json!({
                "key":"key_alice", "provider_mode":"native-transform",
                "after_next":{"account":target},
            })),
        )
        .await
        .expect("child cannot wait on its parent's account lease");
        assert!(result.get("error").is_none(), "{result}");
        let nested = result["batch"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|event| event.pointer("/wire/payload/data/response/nested"))
            .unwrap();
        let count = if let Some(expected) = expected {
            assert!(nested.get("error").is_none(), "{nested}");
            assert_eq!(fixture.core.selected.lock().unwrap()[1].as_str(), expected);
            2
        } else {
            assert_eq!(nested["error"]["code"], "upstream", "{nested}");
            1
        };
        fixture.clean(count).await;
        assert_eq!(fixture.core.starts.load(Ordering::SeqCst), count);
        assert!(fixture.core.leases.lock().unwrap().is_empty());
        assert!(
            fixture
                .core
                .charges
                .lock()
                .unwrap()
                .iter()
                .all(|c| c.amount_usd.scaled() == 123)
        );
        fixture.manager.shutdown().await;
    }
}

#[tokio::test]
async fn native_grandchildren_exclude_all_live_ancestors_and_refresh_after_late_selection() {
    let fixture = Fixture::with_accounts(&["acct_allowed", "acct_alternative", "acct_third"]).await;
    let parent = fixture
        .execution
        .prepare_execution(fixture.execution.authenticate("sk_native_fixture").unwrap())
        .unwrap();
    let child = fixture
        .execution
        .prepare_nested(parent.nested_context(), "parent-plugin".into(), None)
        .unwrap();
    let context = native_context(&child);
    let authority = child.nested_context();
    let settings = child.settings().clone();
    // Both routes freeze before either Provider selects an account.
    let mut parent = fixture.start(parent).await;
    let mut child = fixture.start(child).await;
    parent.session.collect_uncommitted().await.unwrap();
    child.session.collect_uncommitted().await.unwrap();
    assert_eq!(
        fixture
            .core
            .selected
            .lock()
            .unwrap()
            .iter()
            .map(|id| id.as_str())
            .collect::<Vec<_>>(),
        ["acct_allowed", "acct_alternative"]
    );
    // Upstream streams have ended. The live executions still exclude the
    // ancestor accounts while their responses await downstream commit.
    assert!(fixture.core.leases.lock().unwrap().is_empty());
    for account in [Some("acct_allowed"), Some("acct_alternative"), None] {
        let request = MiddlewareRequest::new(
            "openai",
            vec![],
            bytes::Bytes::from(
                serde_json::to_vec(&json!({"mode":"native-model","native":{"account":account}}))
                    .unwrap(),
            ),
        )
        .with_execution_context(authority.clone())
        .with_settings(settings.clone());
        let response = fixture
            .manager
            .freeze_middleware(context.clone())
            .unwrap()
            .run(
                request,
                gateway_core::middleware::compose(vec![], |_| {
                    Box::pin(async { panic!("native fixture short circuits") })
                }),
            )
            .await
            .unwrap();
        let mut body = response.into_parts().3;
        let frame = body.next_frame().await.unwrap().unwrap();
        let result: serde_json::Value = serde_json::from_slice(frame.bytes()).unwrap();
        if account.is_some() {
            assert_eq!(result["error"]["code"], "upstream", "{result}");
            assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 2);
        } else {
            assert!(result.get("error").is_none(), "{result}");
            assert_eq!(
                fixture.core.selected.lock().unwrap()[2].as_str(),
                "acct_third"
            );
        }
        body.close().await;
    }
    for mut started in [child, parent] {
        started.session.commit_downstream(Some(200)).await.unwrap();
        started.session.detach_finalize().await;
    }
    fixture.clean(3).await;
    assert!(fixture.core.leases.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn a_fixed_child_target_selected_before_its_parent_fails_before_provider_entry() {
    let fixture = Fixture::with_accounts(&["acct_allowed", "acct_alternative"]).await;
    let parent = fixture
        .execution
        .prepare_execution(fixture.execution.authenticate("sk_native_fixture").unwrap())
        .unwrap();
    let child = fixture
        .execution
        .prepare_nested(parent.nested_context(), "parent-plugin".into(), None)
        .unwrap()
        .with_model_target(gateway_core::engine::nested::ModelExecutionTarget {
            account: Some(gateway_core::account::ProviderAccountId::new("acct_allowed").unwrap()),
            ..Default::default()
        })
        .unwrap();
    let mut parent = fixture.start(parent).await;
    let mut child = fixture.start(child).await;
    parent.session.collect_uncommitted().await.unwrap();
    let error = child.session.collect_uncommitted().await.unwrap_err();
    match error {
        gateway_core::engine::EngineError::Provider(error) => {
            assert_eq!(
                error.kind(),
                gateway_core::error::ProviderErrorKind::NoEligibleAccount
            );
            assert_eq!(
                error.send_state(),
                gateway_core::upstream::UpstreamSendState::NotSent
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.core.charges.lock().unwrap()[0].amount_usd.scaled(),
        0
    );
    child.session.detach_finalize().await;
    parent.session.commit_downstream(Some(200)).await.unwrap();
    parent.session.detach_finalize().await;
    fixture.clean(2).await;
    assert!(fixture.core.leases.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn acquiring_an_ancestor_account_interrupts_a_child_already_waiting_for_selection() {
    let fixture = Fixture::with_accounts(&["acct_allowed", "acct_alternative"]).await;
    let parent = fixture
        .execution
        .prepare_execution(fixture.execution.authenticate("sk_native_fixture").unwrap())
        .unwrap();
    let child = fixture
        .execution
        .prepare_nested(parent.nested_context(), "parent-plugin".into(), None)
        .unwrap()
        .with_model_target(gateway_core::engine::nested::ModelExecutionTarget {
            account: Some(gateway_core::account::ProviderAccountId::new("acct_allowed").unwrap()),
            ..Default::default()
        })
        .unwrap();
    let mut parent = fixture.start(parent).await;
    let mut child = fixture.start(child).await;
    let (release, gate) = tokio::sync::oneshot::channel();
    *fixture.core.selection_gate.lock().unwrap() = Some(gate);
    let mut waiting = tokio::spawn(async move {
        let error = child.session.collect_uncommitted().await.unwrap_err();
        child.session.detach_finalize().await;
        error
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.core.selection_waiters.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    parent.session.collect_uncommitted().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), &mut waiting).await;
    let _ = release.send(());
    if result.is_err() {
        let _ = waiting.await;
        panic!("a child's pending selection must stop when its ancestor acquires an account");
    }
    match result.unwrap().unwrap() {
        gateway_core::engine::EngineError::Provider(error) => {
            assert_eq!(
                error.kind(),
                gateway_core::error::ProviderErrorKind::NoEligibleAccount
            );
            assert_eq!(
                error.send_state(),
                gateway_core::upstream::UpstreamSendState::NotSent
            );
        }
        error => panic!("unexpected error: {error:?}"),
    }
    assert_eq!(fixture.core.selection_waiters.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.core.selected.lock().unwrap().len(), 1);
    parent.session.commit_downstream(Some(200)).await.unwrap();
    parent.session.detach_finalize().await;
    fixture.clean(2).await;
    assert!(fixture.core.leases.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn an_unrelated_ancestor_account_keeps_a_valid_child_selection_waiting() {
    let fixture = Fixture::with_accounts(&["acct_allowed", "acct_alternative"]).await;
    let parent = fixture
        .execution
        .prepare_execution(fixture.execution.authenticate("sk_native_fixture").unwrap())
        .unwrap();
    let child = fixture
        .execution
        .prepare_nested(parent.nested_context(), "parent-plugin".into(), None)
        .unwrap()
        .with_model_target(gateway_core::engine::nested::ModelExecutionTarget {
            account: Some(
                gateway_core::account::ProviderAccountId::new("acct_alternative").unwrap(),
            ),
            ..Default::default()
        })
        .unwrap();
    let mut parent = fixture.start(parent).await;
    let mut child = fixture.start(child).await;
    let (release, gate) = tokio::sync::oneshot::channel();
    *fixture.core.selection_gate.lock().unwrap() = Some(gate);
    let mut waiting = tokio::spawn(async move {
        child.session.collect_uncommitted().await.unwrap();
        child.session.commit_downstream(Some(200)).await.unwrap();
        child.session.detach_finalize().await;
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.core.selection_waiters.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    parent.session.collect_uncommitted().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err()
    );
    assert_eq!(fixture.core.selection_waiters.load(Ordering::SeqCst), 1);
    release.send(()).unwrap();
    waiting.await.unwrap();
    parent.session.commit_downstream(Some(200)).await.unwrap();
    parent.session.detach_finalize().await;
    fixture.clean(2).await;
    assert_eq!(
        fixture.core.selected.lock().unwrap()[1].as_str(),
        "acct_alternative"
    );
    assert!(fixture.core.leases.lock().unwrap().is_empty());
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_chain_errors_keep_provider_send_state_and_http_status() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    for (index, state) in ["not-sent", "sent", "ambiguous"].into_iter().enumerate() {
        let result = fixture.call(json!({"key":"key_alice","provider_mode":"native-transform","failure":format!("fail-{state}")})).await;
        assert_eq!(result["error"]["code"], "invalid_input", "{result}");
        assert_eq!(
            result["error"]["send_state"],
            state.replace('-', "_"),
            "{result}"
        );
        assert_eq!(result["error"]["http_status"], 400, "{result}");
        fixture.clean(index + 1).await;
    }
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn child_send_facts_gate_provider_fallback_and_native_continuation_replay() {
    for native in [false, true] {
        for child in ["success", "fail-ambiguous", "fail-not-sent"] {
            let fixture = Fixture::with_accounts(if native {
                &["acct_allowed", "acct_alternative"]
            } else {
                &["acct_allowed", "acct_fallback"]
            })
            .await;
            fixture.install_layers().await;
            if native {
                *fixture.core.continuation.lock().unwrap() = Some(
                    gateway_core::engine::continuation::NativeContinuationPin::new(
                        gateway_core::engine::continuation::PreviousResponseId::new(
                            "previous-native",
                        ),
                        gateway_core::engine::continuation::PreviousResponseId::new(
                            "upstream-native",
                        ),
                        gateway_core::policy::ClientApiKeyId::new("key_alice").unwrap(),
                        gateway_core::identity::ProviderKind::new("openai").unwrap(),
                        gateway_core::account::ProviderAccountId::new("acct_allowed").unwrap(),
                    )
                    .with_session_state(
                        gateway_core::operation::ProviderSessionState::new(
                            "openai",
                            serde_json::Map::new(),
                        )
                        .unwrap(),
                    ),
                );
            }
            let result = fixture
                .call(json!({
                    "key":"key_alice", "provider_mode":"native-transform", "retry_child":child,
                    "failure": if native { "fail-native-selection" } else { "fail-no-account" },
                    "previous": if native { Some("previous-native") } else { None },
                }))
                .await;
            let safe = child == "fail-not-sent";
            let calls = if safe { 3 } else { 2 };
            fixture.clean(calls).await;
            fixture.manager.shutdown().await;
            if safe {
                assert!(result.get("error").is_none(), "{native}/{child}: {result}");
            } else {
                assert_eq!(
                    result["error"]["code"], "upstream",
                    "{native}/{child}: {result}"
                );
            }
            assert_eq!(
                fixture.core.requests.lock().unwrap().len(),
                if child == "fail-ambiguous" { 1 } else { calls },
                "{native}/{child}: ambiguous selection does not invent a request row"
            );
            assert_eq!(
                fixture.core.starts.load(Ordering::SeqCst),
                if safe { 4 } else { 2 }
            );
            let charges = fixture.core.charges.lock().unwrap();
            assert_eq!(
                charges
                    .iter()
                    .map(|c| c.request_id.clone())
                    .collect::<std::collections::BTreeSet<_>>()
                    .len(),
                calls,
                "each re-entered attempt creates another native child"
            );
            assert_eq!(
                charges.iter().map(|c| c.amount_usd.scaled()).sum::<u128>(),
                if safe || child == "success" { 123 } else { 0 }
            );
            assert!(fixture.core.leases.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn a_sent_native_child_blocks_every_presend_selection_fallback_category() {
    for failure in [
        "fail-no-account",
        "fail-capacity",
        "fail-quota",
        "fail-infrastructure",
    ] {
        let fixture = Fixture::with_accounts(&["acct_allowed", "acct_fallback"]).await;
        fixture.install_layers().await;
        let result = fixture.call(json!({"key":"key_alice", "provider_mode":"native-transform", "retry_child":"success", "failure":failure})).await;
        let rows = fixture.core.requests.lock().unwrap().len();
        fixture.clean(rows).await;
        fixture.manager.shutdown().await;
        assert!(result.get("error").is_some(), "{failure}: {result}");
        assert_eq!(rows, 2, "{failure} must not run the attempt plugin again");
        assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 2);
        let charges = fixture.core.charges.lock().unwrap();
        assert_eq!(
            charges.iter().map(|c| c.amount_usd.scaled()).sum::<u128>(),
            123
        );
        assert!(fixture.core.leases.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn native_grandchild_skips_every_initiating_ancestor_and_charges_each_call_once() {
    let fixture = Fixture::with_middleware().await;
    let other = fixture.install_layers().await;
    let result = fixture
        .call(json!({"key":"key_alice","provider_mode":"native-transform","nested_model":true}))
        .await;
    assert!(result.get("error").is_none(), "{result}");
    fixture.clean(2).await;
    {
        let rows = fixture.core.requests.lock().unwrap();
        assert_eq!(rows.len(), 2);
        let child = rows.iter().find(|r| r.parent_request_id.is_none()).unwrap();
        let grandchild = rows.iter().find(|r| r.parent_request_id.is_some()).unwrap();
        assert_eq!(grandchild.parent_request_id.as_ref(), Some(&child.id));
        assert_eq!(
            grandchild.initiating_plugin_instance_id.as_deref(),
            Some(other.as_str())
        );
        assert_eq!(grandchild.client_api_key_ref.as_str(), "key_alice");
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 2);
    assert!(
        fixture
            .core
            .charges
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.amount_usd.scaled() == 123)
    );
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_raw_endpoints_run_both_mounts_and_preserve_original_fees() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    for (index, operation) in ["generate_image", "edit_image", "search"]
        .into_iter()
        .enumerate()
    {
        let result = fixture.call(json!({"mode":"raw","method":"host.model.execute","params":{"client_key_id":"key_alice","model":"gpt-native","protocol":"openai","operation":operation},"body":{"mode":"native-transform"}})).await;
        assert!(result.get("error").is_none(), "{result}");
        fixture.clean(index + 1).await;
        let wire = result["batch"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|event| event.pointer("/wire/payload/body"))
            .unwrap();
        let bytes = wire
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b.as_u64().unwrap() as u8)
            .collect::<Vec<_>>();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["plugin_request"], true);
        assert_eq!(body["plugin_attempt"], true);
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 3);
    assert!(
        fixture
            .core
            .charges
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.amount_usd.scaled() == 123)
    );
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_chain_retains_a_commit_when_its_rpc_receiver_is_cancelled() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.core.commit_gate.lock().unwrap() = Some(receiver);
    let mut call = Box::pin(
        fixture.call(json!({"mode":"stream","key":"key_alice","provider_mode":"native-transform"})),
    );
    tokio::select! { _=&mut call=>panic!("commit should wait"), _=async {while fixture.core.commits.load(Ordering::SeqCst)==0 {tokio::task::yield_now().await;}}=>{} }
    drop(call);
    sender.send(()).unwrap();
    fixture.clean(1).await;
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.core.finalizations.lock().unwrap().len(), 1);
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn cancelling_native_chain_during_admission_retains_the_granted_slot_cleanup() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.core.admit_gate.lock().unwrap() = Some(receiver);
    let mut call =
        Box::pin(fixture.call(json!({"key":"key_alice","provider_mode":"native-transform"})));
    tokio::select! { _=&mut call=>panic!("admission should wait"), _=async {while fixture.core.active.load(Ordering::SeqCst)==0 {tokio::task::yield_now().await;}}=>{} }
    drop(call);
    sender.send(()).unwrap();
    fixture.clean(1).await;
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.core.charges.lock().unwrap()[0].amount_usd.scaled(),
        0
    );
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn revoking_key_while_native_chain_waits_keeps_observed_cost_and_releases() {
    let fixture = Fixture::with_middleware().await;
    fixture.install_layers().await;
    let mut call = Box::pin(fixture.call(json!({"mode":"stream","key":"key_alice","provider_mode":"native-transform","failure":"stall"})));
    tokio::select! { _=&mut call=>panic!("provider should wait"), _=async {while fixture.core.polled.load(Ordering::SeqCst)<2 {tokio::task::yield_now().await;}}=>{} }
    fixture.snapshot.publish(snapshot(2, false));
    let result = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .unwrap();
    assert!(result.get("error").is_some(), "{result}");
    fixture.clean(1).await;
    assert_eq!(
        fixture.core.charges.lock().unwrap()[0].amount_usd.scaled(),
        123
    );
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_protocol_and_metadata_mismatches_fail_before_admission() {
    let fixture = Fixture::new().await;
    let base = json!({"client_key_id":"key_alice","model":"gpt-native","protocol":"openai","operation":"generate"});
    for (field, value, code) in [
        ("protocol", json!("unsupported"), "unsupported"),
        ("operation", json!("unknown"), "invalid_input"),
        ("model", json!("other-model"), "invalid_input"),
        (
            "previous_response_id",
            json!("resp_missing_body"),
            "invalid_input",
        ),
    ] {
        let mut params = base.clone();
        params[field] = value;
        let result=fixture.call(json!({"mode":"raw","method":"host.model.execute","params":params,"body":{"model":"gpt-native"}})).await;
        assert_eq!(result["error"]["code"], code, "{result}");
    }
    assert_eq!(fixture.core.active.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn native_request_callback_inherits_opaque_parent_authority_and_records_ancestry() {
    let fixture = Fixture::with_middleware().await;
    let parent = fixture
        .execution
        .prepare_execution(fixture.execution.authenticate("sk_native_fixture").unwrap())
        .unwrap();
    let request = MiddlewareRequest::new(
        "openai",
        vec![],
        bytes::Bytes::from(
            serde_json::to_vec(&json!({"mode":"native-model","native":{"mode":"stream"}})).unwrap(),
        ),
    )
    .with_execution_context(parent.nested_context())
    .with_settings(parent.settings().clone());
    let response = fixture
        .manager
        .freeze_middleware(native_context(&parent))
        .unwrap()
        .run(
            request,
            gateway_core::middleware::compose(vec![], |_| {
                Box::pin(async { panic!("fixture short circuits only after real child execution") })
            }),
        )
        .await
        .unwrap();
    let mut body = response.into_parts().3;
    let frame = body.next_frame().await.unwrap().unwrap();
    let result: serde_json::Value = serde_json::from_slice(frame.bytes()).unwrap();
    assert_eq!(result["events"], 3);
    assert_eq!(result["ended"], true);
    body.close().await;
    fixture.clean(1).await;
    {
        let rows = fixture.core.requests.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].parent_request_id.as_ref(),
            Some(parent.request_id())
        );
        assert_eq!(
            rows[0].initiating_plugin_instance_id.as_deref(),
            Some(fixture.id.as_str())
        );
    }
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn nested_native_execution_rejects_the_account_already_held_by_its_parent() {
    let fixture = Fixture::with_middleware().await;
    let parent = fixture
        .execution
        .prepare_execution(fixture.execution.authenticate("sk_native_fixture").unwrap())
        .unwrap();
    let mut context = native_context(&parent);
    context.account_id =
        Some(gateway_core::account::ProviderAccountId::new("acct_allowed").unwrap());
    let request = MiddlewareRequest::new(
        "openai",
        vec![],
        bytes::Bytes::from_static(
            br#"{"mode":"native-model","native":{"account":"acct_allowed"}}"#,
        ),
    )
    .with_execution_context(parent.nested_context());
    let response = fixture
        .manager
        .freeze_middleware(context)
        .unwrap()
        .run(
            request,
            gateway_core::middleware::compose(vec![], |_| {
                Box::pin(async { panic!("short circuit") })
            }),
        )
        .await
        .unwrap();
    let mut body = response.into_parts().3;
    let frame = body.next_frame().await.unwrap().unwrap();
    let result: serde_json::Value = serde_json::from_slice(frame.bytes()).unwrap();
    assert_eq!(result["error"]["code"], "upstream");
    body.close().await;
    assert_eq!(fixture.core.active.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn native_unary_stream_and_small_reads_commit_and_settle_each_real_execution_once() {
    let fixture = Fixture::new().await;
    for (index, mode) in ["unary", "stream", "small"].into_iter().enumerate() {
        let result = fixture
            .call(
                json!({"mode":mode,"key":"key_alice","provider":"openai","account":"acct_allowed"}),
            )
            .await;
        assert!(result.get("error").is_none(), "{result}");
        assert_eq!(result["events"], 3);
        if mode != "unary" {
            assert_eq!(result["ended"], true);
        }
        fixture.clean(index + 1).await;
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 3);
    {
        let requests = fixture.core.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(
        requests
            .iter()
            .all(|r| r.parent_request_id.is_none() && r.initiating_plugin_instance_id.is_none())
    );
        let charges = fixture.core.charges.lock().unwrap();
        for charge in charges.iter() {
            assert_eq!(charge.amount_usd.scaled(), 123);
            assert_eq!(charge.key_id.as_str(), "key_alice");
            assert_eq!(charge.scope.as_ref().unwrap().user_id, "alice");
        }
        assert_eq!(
            charges
                .iter()
                .map(|c| c.request_id.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            3
        );
    }
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn sdk_unary_and_stream_model_events_preserve_raw_body_chunk_identity_and_native_settlement()
{
    let fixture = Fixture::new().await;
    for (index, mode) in ["unary", "stream"].into_iter().enumerate() {
        let result = fixture
            .call(json!({"mode":mode,"key":"key_alice","provider_mode":"raw-body"}))
            .await;
        assert!(result.get("error").is_none(), "{result}");
        let mut body = vec![];
        let mut chunks = 0;
        for event in result["batch"].as_array().unwrap() {
            if event["wire"].is_null() {
                continue;
            }
            assert_eq!(event["wire"]["payload"]["kind"], "raw_body");
            chunks += 1;
            body.extend(
                event["wire"]["payload"]["body"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|byte| u8::try_from(byte.as_u64().unwrap()).unwrap()),
            );
        }
        assert_eq!(chunks, 2);
        assert_eq!(
            body,
            "{\"text\":\"雪\",\"future\":9007199254740993}\n".as_bytes()
        );
        fixture.clean(index + 1).await;
        assert_eq!(
            fixture.core.charges.lock().unwrap()[index]
                .amount_usd
                .scaled(),
            123
        );
    }
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 2);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn native_key_listing_catalog_and_model_selection_preserve_personal_ownership() {
    let fixture = Fixture::new().await;
    let first = fixture
        .call(json!({"mode":"raw","method":"host.keys.list","params":{"cursor":null,"limit":1}}))
        .await;
    assert_eq!(first["result"]["keys"][0]["id"], "key_alice");
    let second=fixture.call(json!({"mode":"raw","method":"host.keys.list","params":{"cursor":first["result"]["next_cursor"],"limit":1}})).await;
    assert_eq!(second["result"]["keys"][0]["id"], "key_disabled");
    assert_eq!(second["result"]["keys"][0]["enabled"], false);
    let catalog=fixture.call(json!({"mode":"raw","method":"host.models.list","params":{"client_key_id":"key_alice","protocol":"openai","client_version":"fixture"}})).await;
    assert_eq!(catalog["result"]["models"], json!(["gpt-native"]));
    for key in ["key_bob", "key_disabled"] {
        let result = fixture.call(json!({"key":key})).await;
        assert_eq!(result["error"]["code"], "permission_denied");
    }
    let denied = fixture
        .call_as(
            json!({"key":"key_alice"}),
            gateway_admin::model::MutationActor::AdminApiKey,
        )
        .await;
    assert_eq!(denied["error"]["code"], "permission_denied");
    for body in [
        json!({}),
        json!({"key":"key_alice","account":"acct_other"}),
        json!({"key":"key_alice","provider":"xai"}),
    ] {
        assert!(fixture.call(body).await.get("error").is_some());
    }
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.core.active.load(Ordering::SeqCst), 0);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn native_handles_close_on_parent_return_and_cannot_be_reused_in_another_call() {
    let fixture = Fixture::new().await;
    let result = fixture.call(json!({"mode":"leak","key":"key_alice"})).await;
    assert!(result["stream"].is_string());
    fixture.clean(1).await;
    let rejected=fixture.call(json!({"mode":"raw","method":"host.model.stream_read","params":{"stream":result["stream"],"maximum_bytes":8388608}})).await;
    assert_eq!(rejected["error"]["code"], "invalid_input");
    let result = fixture
        .call(json!({"mode":"close","key":"key_alice","provider_mode":"stall"}))
        .await;
    assert_eq!(result["closed"], true);
    fixture.clean(2).await;
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 1);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn cancelling_native_start_during_admission_does_not_leak_the_granted_slot() {
    let fixture = Fixture::new().await;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.core.admit_gate.lock().unwrap() = Some(receiver);
    let mut call = Box::pin(fixture.call(json!({"key":"key_alice"})));
    tokio::select! { _=&mut call=>panic!("admission should wait"), _=async {while fixture.core.active.load(Ordering::SeqCst)==0 {tokio::task::yield_now().await;}}=>{} }
    // Dropping the external management request drops RpcSession's parent-call guard.
    drop(call);
    sender.send(()).unwrap();
    fixture.manager.shutdown().await;
    fixture.clean(1).await;
    assert_eq!(
        fixture.core.charges.lock().unwrap()[0].amount_usd.scaled(),
        0
    );
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn revoking_key_while_native_stream_waits_settles_observed_cost_and_releases() {
    let fixture = Fixture::new().await;
    let call = fixture.call(json!({"mode":"stream","key":"key_alice","provider_mode":"stall"}));
    tokio::pin!(call);
    tokio::select! { result=&mut call=>panic!("provider should wait: {result}"), _=async {while fixture.core.polled.load(Ordering::SeqCst)<2 {tokio::task::yield_now().await;}}=>{} }
    fixture.snapshot.publish(snapshot(2, false));
    let result = tokio::time::timeout(Duration::from_secs(5), &mut call)
        .await
        .unwrap();
    assert!(result.get("error").is_some(), "{result}");
    fixture.clean(1).await;
    assert_eq!(result["error"]["send_state"], "sent");
    assert_eq!(
        fixture.core.charges.lock().unwrap()[0].amount_usd.scaled(),
        123
    );
    fixture.manager.shutdown().await;
}

#[tokio::test]
async fn revoking_a_key_during_native_catalog_lookup_rejects_the_frozen_result() {
    let fixture = Fixture::new().await;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.core.catalog_gate.lock().unwrap() = Some(receiver);
    let call=fixture.call(json!({"mode":"raw","method":"host.models.list","params":{"client_key_id":"key_alice","protocol":"openai","client_version":"fixture"}}));
    tokio::pin!(call);
    tokio::select! {_=&mut call=>panic!("catalog should wait"),_=async {while fixture.core.catalogs.load(Ordering::SeqCst)==0 {tokio::task::yield_now().await;}}=>{}}
    fixture.snapshot.publish(snapshot(2, false));
    sender.send(()).unwrap();
    assert_eq!(call.await["error"]["code"], "permission_denied");
    assert_eq!(fixture.core.active.load(Ordering::SeqCst), 0);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn unary_settlement_finishes_after_its_rpc_receiver_is_cancelled() {
    let fixture = Fixture::new().await;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.core.settle_gate.lock().unwrap() = Some(receiver);
    let mut call = Box::pin(fixture.call(json!({"key":"key_alice"})));
    tokio::select! { _=&mut call=>panic!("settlement should wait"), _=async {while fixture.core.finalizations.lock().unwrap().is_empty() {tokio::task::yield_now().await;}}=>{} }
    drop(call);
    sender.send(()).unwrap();
    fixture.clean(1).await;
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.core.finalizations.lock().unwrap().len(), 1);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn native_failures_preserve_monotonic_send_state_and_upstream_status() {
    let fixture = Fixture::new().await;
    for (index, mode) in ["not-sent", "sent", "ambiguous"].into_iter().enumerate() {
        let result = fixture
            .call(json!({"key":"key_alice","provider_mode":format!("fail-{mode}")}))
            .await;
        assert_eq!(result["error"]["code"], "invalid_input");
        assert_eq!(result["error"]["send_state"], mode.replace('-', "_"));
        assert_eq!(result["error"]["http_status"], 400);
        fixture.clean(index + 1).await;
    }
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn native_stable_image_and_search_operations_use_the_existing_openai_endpoint_path() {
    let fixture = Fixture::new().await;
    for (index, (operation, endpoint)) in [
        ("generate_image", "/v1/images/generations"),
        ("edit_image", "/v1/images/edits"),
        ("search", "/v1/alpha/search"),
    ]
    .into_iter()
    .enumerate()
    {
        let result=fixture.call(json!({"mode":"raw","method":"host.model.execute","params":{"client_key_id":"key_alice","model":"gpt-native","protocol":"openai","operation":operation},"body":{"model":"gpt-native","prompt":"fixture"}})).await;
        assert!(result.get("error").is_none(), "{result}");
        fixture.clean(index + 1).await;
        assert_eq!(
            fixture.core.requests.lock().unwrap()[index].endpoint,
            endpoint
        );
        assert!(
            fixture.core.requests.lock().unwrap()[index]
                .requested_model
                .is_none()
        );
    }
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn native_stream_capacity_is_bounded_and_all_closed_sessions_release() {
    let fixture = Fixture::new().await;
    assert_eq!(
        fixture
            .call(json!({"mode":"capacity","key":"key_alice"}))
            .await["capacity"],
        true
    );
    fixture.clean(16).await;
    assert_eq!(fixture.core.starts.load(Ordering::SeqCst), 0);
    fixture.manager.shutdown().await;
}
#[tokio::test]
async fn cancelling_a_stream_read_during_commit_finishes_that_commit_and_cleanup_once() {
    let fixture = Fixture::new().await;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.core.commit_gate.lock().unwrap() = Some(receiver);
    let mut call =
        Box::pin(fixture.call(json!({"mode":"stream","key":"key_alice","provider_mode":"stall"})));
    tokio::select! { _=&mut call=>panic!("commit should wait"), _=async {while fixture.core.commits.load(Ordering::SeqCst)==0 {tokio::task::yield_now().await;}}=>{} }
    drop(call);
    sender.send(()).unwrap();
    fixture.clean(1).await;
    assert_eq!(fixture.core.commits.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.core.finalizations.lock().unwrap().len(), 1);
    fixture.manager.shutdown().await;
}
