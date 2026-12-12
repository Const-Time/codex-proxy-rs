use gateway_protocol::openai::{
    codex_responses_request_semantics, codex_responses_request_semantics_with_turn_metadata,
    codex_session_id, codex_thread_id,
};
use serde_json::{Map, Value, json};

#[test]
fn reasoning_effort_should_observe_unsigned_numbers_without_changing_the_body() {
    for (effort, expected) in [
        (json!(0), Some("0")),
        (json!(64), Some("64")),
        (json!(u64::MAX), Some("18446744073709551615")),
        (json!(" high "), Some("high")),
        (json!(-1), None),
        (json!(1.5), None),
        (json!(true), None),
        (json!(null), None),
    ] {
        let body = object(json!({"reasoning":{"effort":effort}}));
        let semantics = codex_responses_request_semantics(&body, &Map::new());
        assert_eq!(semantics.reasoning_effort.as_deref(), expected);
        assert_eq!(body["reasoning"]["effort"], effort);
    }
}

#[test]
fn reasoning_effort_should_follow_the_latest_configuration_update() {
    for (input, previous_id, inherited, expected) in [
        (json!([]), None, None, "medium"),
        (json!([]), Some("resp_previous"), Some("high"), "high"),
        (json!([]), None, Some("high"), "medium"),
        (
            json!([
                {"type":"configuration_update","reasoning":{"effort":"high"}},
                {"type":"message","role":"user","content":"first turn"},
                {"type":"configuration_update","reasoning":{"effort":"low"}},
                {"type":"message","role":"user","content":"next turn"}
            ]),
            Some("resp_previous"),
            Some("max"),
            "low",
        ),
        (
            json!([{"type":"configuration_update","reasoning":{"effort":64}}]),
            None,
            None,
            "64",
        ),
        (
            json!([{"type":"configuration_update","reasoning":{"effort":" future-value "}}]),
            None,
            None,
            "future-value",
        ),
        (
            json!([{"type":"message","role":"user","reasoning":{"effort":"high"},
                "content":"configuration_update: high"}]),
            None,
            None,
            "medium",
        ),
    ] {
        let body = object(json!({
            "reasoning":{"effort":"medium"},
            "input":input,
            "previous_response_id":previous_id,
        }));
        let original = body.clone();
        let semantics =
            codex_responses_request_semantics_with_turn_metadata(&body, None, inherited);
        assert_eq!(semantics.reasoning_effort.as_deref(), Some(expected));
        assert_eq!(body, original);
    }
}

#[test]
fn codex_session_should_prefer_the_connection_identity_over_body_metadata() {
    let body = object(
        json!({"session_id":"body-session", "client_metadata":{"session_id":"metadata-session"}}),
    );
    let context = object(
        json!({"session_id":" root-session ", "turn_metadata":"{\"session_id\":\"turn-session\"}"}),
    );
    assert_eq!(
        codex_session_id(&body, &context).as_deref(),
        Some("root-session")
    );
}

#[test]
fn codex_session_should_accept_explicit_metadata_and_ignore_unrelated_ids() {
    for (body, context) in [
        (json!({"session_id":"root"}), json!({})),
        (json!({"client_metadata":{"session_id":"root"}}), json!({})),
        (
            json!({"client_metadata":{"x-codex-turn-metadata":"{\"session_id\":\"root\"}"}}),
            json!({}),
        ),
        (
            json!({}),
            json!({"turn_metadata":"{\"session_id\":\"root\"}"}),
        ),
        (json!({"context":{"session_id":"root"}}), json!({})),
    ] {
        assert_eq!(
            codex_session_id(&object(body), &object(context)).as_deref(),
            Some("root")
        );
    }
    for body in [
        json!({"session_id":" ", "thread_id":"child", "turn_id":"turn", "id":"request"}),
        json!({"client_metadata":{"x-codex-turn-metadata":"invalid JSON"}}),
    ] {
        assert!(codex_session_id(&object(body), &Map::new()).is_none());
    }
}

#[test]
fn codex_thread_should_use_explicit_identity_and_never_guess_from_other_ids() {
    for (body, context, expected) in [
        (
            json!({"thread_id":"body", "client_metadata":{"thread_id":"metadata"}}),
            json!({"thread_id":" child "}),
            Some("child"),
        ),
        (
            json!({"thread_id":"body", "client_metadata":{"thread_id":"metadata"}}),
            json!({}),
            Some("body"),
        ),
        (
            json!({"client_metadata":{"thread_id":"metadata"}}),
            json!({}),
            Some("metadata"),
        ),
        (
            json!({"client_metadata":{"x-codex-turn-metadata":"{\"thread_id\":\"metadata-thread\"}"}}),
            json!({}),
            Some("metadata-thread"),
        ),
        (
            json!({"turnMetadata":"{\"thread_id\":\"body-turn\"}"}),
            json!({"turn_metadata":"{\"thread_id\":\"header-turn\"}"}),
            Some("header-turn"),
        ),
        (
            json!({"context":{"thread_id":"context-thread"}}),
            json!({}),
            Some("context-thread"),
        ),
        (
            json!({"thread_id":" ", "session_id":"root", "turn_id":"turn", "agent_name":"agent"}),
            json!({}),
            None,
        ),
        (
            json!({"client_metadata":{"x-codex-turn-metadata":"invalid JSON"}}),
            json!({}),
            None,
        ),
    ] {
        assert_eq!(
            codex_thread_id(&object(body), &object(context)).as_deref(),
            expected
        );
    }
}

#[test]
fn codex_semantics_should_use_protocol_context_before_body_metadata() {
    let body = json!({
        "model": "grok-4.5",
        "reasoning": {"effort": " xhigh "},
        "client_metadata": {
            "x-codex-turn-metadata": "{\"request_kind\":\"review\"}"
        },
        "input": [
            {"type": "message", "role": "user", "content": "history"},
            {"type": "compaction_trigger"}
        ]
    });
    let body = object(body);
    let context = Map::from_iter([(
        "turn_metadata".to_owned(),
        json!(
            r#"{"request_kind":"compaction","subagent_kind":"compact","reasoning_effort":"persistent"}"#
        ),
    )]);

    let semantics = codex_responses_request_semantics(&body, &context);

    assert_eq!(semantics.reasoning_effort.as_deref(), Some("xhigh"));
    assert_eq!(semantics.request_kind.as_deref(), Some("compaction"));
    assert_eq!(semantics.subagent_kind.as_deref(), Some("compact"));
    assert_eq!(semantics.reasoning_preset, None);
    assert!(semantics.compact);
}

#[test]
fn codex_preset_is_independent_of_the_wire_effort_and_previous_turn() {
    for (selected, update, expected_effort, preset) in [
        (
            "persistent",
            Some("disabled"),
            "disabled",
            Some("persistent"),
        ),
        ("ultra", Some("xhigh"), "xhigh", Some("ultra")),
        ("ultra", None, "max", Some("ultra")),
        ("high", Some("high"), "high", None),
        ("future", None, "max", None),
    ] {
        let input = update
            .map(|effort| json!({"type":"configuration_update","reasoning":{"effort":effort}}));
        let body = object(json!({
            "previous_response_id": "resp_previous",
            "reasoning": {"effort": "medium"},
            "input": input.as_slice(),
            "client_metadata": {
                "x-codex-turn-metadata": json!({"reasoning_effort": selected}).to_string()
            }
        }));
        let semantics =
            codex_responses_request_semantics_with_turn_metadata(&body, None, Some("max"));
        assert_eq!(semantics.reasoning_effort.as_deref(), Some(expected_effort));
        assert_eq!(semantics.reasoning_preset, preset, "{selected}");
    }
}

#[test]
fn wire_effort_and_old_instructions_do_not_imply_a_preset() {
    for effort in ["disabled", "xhigh", "max"] {
        let body = object(json!({
            "reasoning": {"effort": effort},
            "input": [{
                "role": "developer",
                "content": [{
                    "type": "input_text",
                    "text": "<multi_agent_mode>Proactive multi-agent delegation is active.</multi_agent_mode>"
                }]
            }]
        }));
        let semantics = codex_responses_request_semantics(&body, &Map::new());
        assert_eq!(semantics.reasoning_effort.as_deref(), Some(effort));
        assert_eq!(semantics.reasoning_preset, None);
    }
}

fn object(value: Value) -> Map<String, Value> {
    let Value::Object(object) = value else {
        panic!("test value must be an object");
    };
    object
}
