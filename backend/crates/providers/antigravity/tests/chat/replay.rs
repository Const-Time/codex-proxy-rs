use super::*;
use gateway_core::{
    account::{CredentialRevision, ProviderAccount, ProviderAccountId},
    provider_ports::ProviderSessionAffinityKey,
    routing::ProviderKind,
};
use provider_antigravity::ReplayCache;
use std::sync::Arc;

fn prepare(
    cache: &Arc<ReplayCache>,
    session: &str,
    rev: u64,
    project: &str,
    messages: Value,
    stream: bool,
) -> (serde_json::Map<String, Value>, ChatProjection) {
    let account = ProviderAccount::new(
        ProviderAccountId::new("acct_test").unwrap(),
        ProviderKind::new("antigravity").unwrap(),
        "test".into(),
        None,
        "oauth".into(),
        CredentialRevision::new(rev).unwrap(),
        None,
    );
    let chat = json!({"model":"gemini-pro","messages":messages,"stream":stream});
    let (mut body, mut projection) =
        ChatProjection::prepare(chat.as_object().unwrap(), &attempt()).unwrap();
    let session = ProviderSessionAffinityKey::try_new(session.to_owned()).unwrap();
    projection.restore_signed_history(&mut body, cache.clone(), &session, &account, project);
    (body, projection)
}

fn feed(projection: &mut ChatProjection, parts: &Value, stream: bool) -> Vec<ProtocolWireEvent> {
    let data =
        json!({"candidates":[{"content":{"role":"model","parts":parts},"finishReason":"STOP"}]});
    let event = if stream {
        ProtocolWireEvent::json(GENAI_PROTOCOL, None, data).unwrap()
    } else {
        ProtocolWireEvent::raw_json(GENAI_PROTOCOL, serde_json::to_vec(&data).unwrap().into())
            .unwrap()
    };
    projection.translate(&event).unwrap()
}

#[test]
fn completed_signed_history_is_scoped_and_conflicts_disable_replay() {
    for stream in [true, false] {
        let cache = Arc::new(ReplayCache::default());
        let user = json!({"role":"user","content":"Hello"});
        let history = json!([user,{"role":"assistant","content":"你好"},{"role":"user","content":"Continue"}]);
        let parts = json!([{"thought":true,"text":"private"},{"text":"你"},{"text":"好","thoughtSignature":"signed-text"}]);
        let read = |session, rev, project, history| {
            prepare(&cache, session, rev, project, history, stream).0["contents"][1]["parts"]
                .clone()
        };
        let plain = json!([{"text":"你好"}]);
        let (_, mut turn) = prepare(&cache, "source", 1, "p", json!([user]), stream);
        let wire = feed(&mut turn, &parts, stream);
        for event in wire {
            let data = event.raw_json_body().map_or_else(
                || event.data().clone(),
                |bytes| serde_json::from_slice(bytes).unwrap(),
            );
            assert!(!data.to_string().contains("signed-text"));
        }
        assert_eq!(read("source", 1, "p", history.clone()), plain);
        turn.finish().unwrap();
        assert_eq!(read("source", 1, "p", history.clone()), parts);
        for (session, rev, project) in [
            ("other", 1, "p"),
            ("source", 2, "p"),
            ("source", 1, "other"),
        ] {
            assert_eq!(read(session, rev, project, history.clone()), plain);
        }
        let mut edited = history.clone();
        edited[0]["content"] = json!("edited");
        assert_eq!(read("source", 1, "p", edited), plain);
        let (_, mut retry) = prepare(&cache, "source", 1, "p", json!([user]), stream);
        feed(
            &mut retry,
            &json!([{"text":"你好","thoughtSignature":"different"}]),
            stream,
        );
        retry.finish().unwrap();
        assert_eq!(read("source", 1, "p", history), plain);
    }
}

#[test]
fn replay_restores_tools_and_removes_synthetic_ids_only_for_matching_arguments() {
    let cache = Arc::new(ReplayCache::default());
    let user = json!({"role":"user","content":"Use tools"});
    let (_, mut turn) = prepare(&cache, "source", 1, "p", json!([user]), false);
    let parts =
        json!([{"functionCall":{"name":"lookup","args":{"n":2}},"thoughtSignature":"signed-call"}]);
    let output = feed(&mut turn, &parts, false);
    turn.finish().unwrap();
    let answer: Value = serde_json::from_slice(output[0].raw_json_body().unwrap()).unwrap();
    let message = &answer["choices"][0]["message"];
    let mut history = json!([user,message,{"role":"tool","tool_call_id":message["tool_calls"][0]["id"],"content":"ok"}]);
    let (body, _) = prepare(&cache, "source", 1, "p", history.clone(), false);
    assert_eq!(body["contents"][1]["parts"], parts);
    assert!(
        body["contents"][2]["parts"][0]["functionResponse"]
            .get("id")
            .is_none()
    );
    history[1]["tool_calls"][0]["function"]["arguments"] = json!(r#"{"n":3}"#);
    let (body, _) = prepare(&cache, "source", 1, "p", history, false);
    assert_ne!(body["contents"][1]["parts"], parts);
    assert!(
        body["contents"][2]["parts"][0]["functionResponse"]
            .get("id")
            .is_some()
    );
}
