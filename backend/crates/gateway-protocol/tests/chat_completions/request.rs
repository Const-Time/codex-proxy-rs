//! Chat 原文解析与选路事实不依赖任何目标转换

use gateway_protocol::chat_completions::{genai, messages, responses};
use gateway_protocol::{
    chat_completions::{CHAT_PROTOCOL, ChatError, parse_request},
    request::{request_facts, request_observation},
};
use serde_json::{Value, json};

#[test]
fn parsing_retains_original_protocol_and_usage_preference() {
    let value = json!({"model":"m","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true},"future":{"store":true}});
    let parsed = parse_request(&serde_json::to_vec(&value).unwrap()).unwrap();
    assert_eq!(parsed.body, value.as_object().unwrap().clone());
    assert!(parsed.include_usage);
    assert!(!parsed.body.contains_key("input"));
}

#[test]
fn facts_are_extracted_from_chat_fields_directly() {
    let value = json!({"model":"m","max_tokens":12,"max_completion_tokens":34,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}}]}],"tools":[{"type":"function","function":{"name":"f"}}],"reasoning_effort":"high","response_format":{"type":"json_schema"}});
    let facts = request_facts(CHAT_PROTOCOL, value.as_object().unwrap());
    assert_eq!(facts.max_output_tokens, Some(34));
    assert!(facts.vision && facts.tools && facts.reasoning && facts.json_schema);
    assert!(!facts.native_continuation);
    assert_eq!(
        request_observation(
            CHAT_PROTOCOL,
            value.as_object().unwrap(),
            &Default::default(),
            None
        )
        .reasoning_effort
        .as_deref(),
        Some("high")
    );
}

#[test]
fn null_search_options_do_not_require_tools_before_or_after_conversion() {
    let mut request = super::request();
    request.insert("web_search_options".into(), json!(null));
    assert!(!request_facts(CHAT_PROTOCOL, &request).tools);
    let responses =
        gateway_protocol::chat_completions::responses::convert_request(&request).unwrap();
    assert!(!request_facts("openai", &responses).tools);

    request.insert("web_search_options".into(), json!({}));
    assert!(request_facts(CHAT_PROTOCOL, &request).tools);
}

#[test]
fn invalid_envelopes_and_stream_options_keep_safe_field_errors() {
    assert_eq!(parse_request(b"[").err(), Some(ChatError::MalformedJson));
    assert_eq!(parse_request(b"[]").err(), Some(ChatError::ExpectedObject));
    let mut request = super::request();
    request.insert("n".into(), json!(2));
    let error = parse_request(&serde_json::to_vec(&request).unwrap())
        .err()
        .unwrap();
    assert_eq!(error.parameter(), Some("n"));
    // stream_options 只约束自身结构；非流式请求可携带，交付端按真实流式状态决定是否使用
    let mut request = super::request();
    request.insert("stream_options".into(), json!({"include_usage":true}));
    assert!(
        parse_request(&serde_json::to_vec(&request).unwrap())
            .unwrap()
            .include_usage
    );
}

#[test]
fn anonymous_tool_history_is_accepted_and_named_outputs_keep_identity() {
    let anonymous = json!({"model":"m","messages":[{"role":"tool","content":"ok"}]});
    assert_eq!(
        parse_request(&serde_json::to_vec(&anonymous).unwrap())
            .err()
            .unwrap()
            .parameter(),
        Some("messages[0].tool_call_id")
    );
    let named = json!({"model":"m","messages":[{"role":"tool","name":"lookup","content":"ok"}]});
    assert!(parse_request(&serde_json::to_vec(&named).unwrap()).is_ok());

    let converted =
        gateway_protocol::chat_completions::responses::convert_request(named.as_object().unwrap())
            .unwrap();
    assert_eq!(converted["input"][0]["type"], "function_call_output");
    assert_eq!(converted["input"][0]["name"], "lookup");
    assert!(converted["input"][0].get("call_id").is_none());
}

#[test]
fn anonymous_tool_results_pair_with_pending_calls_in_order() {
    let request = json!({
        "model":"m",
        "messages":[
            {"role":"assistant","content":null,"tool_calls":[
                {"id":"call_a","type":"function","function":{"name":"first","arguments":"{}"}},
                {"id":"call_b","type":"function","function":{"name":"second","arguments":"{}"}}
            ]},
            {"role":"assistant","content":null},
            {"role":"tool","content":"result-a"},
            {"role":"tool","tool_call_id":"call_b","content":"result-b"}
        ]
    });
    assert!(parse_request(&serde_json::to_vec(&request).unwrap()).is_ok());
    let converted = gateway_protocol::chat_completions::responses::convert_request(
        request.as_object().unwrap(),
    )
    .unwrap();
    let input = converted["input"].as_array().unwrap();
    assert_eq!(input[0]["type"], "function_call");
    assert_eq!(input[1]["type"], "function_call");
    assert_eq!(input[2]["type"], "function_call_output");
    assert_eq!(input[2]["call_id"], "call_a");
    assert_eq!(input[2]["output"], "result-a");
    assert_eq!(input[3]["type"], "function_call_output");
    assert_eq!(input[3]["call_id"], "call_b");
    assert_eq!(input[3]["output"], "result-b");
}

#[test]
fn responses_preserves_explicit_tool_results_and_ignores_empty_foreign_fields() {
    let request = json!({
        "model":"m",
        "messages":[
            {"role":"tool","tool_call_id":"existing-call","content":"result"},
            {"role":"user","content":"continue","tool_calls":[],"refusal":"","tool_call_id":""}
        ]
    });
    let parsed = parse_request(&serde_json::to_vec(&request).unwrap()).unwrap();
    let converted =
        gateway_protocol::chat_completions::responses::convert_request(&parsed.body).unwrap();
    assert_eq!(
        converted["input"][0],
        json!({
            "type":"function_call_output","call_id":"existing-call","output":"result"
        })
    );
    assert_eq!(converted["input"][1]["content"][0]["text"], "continue");
}

#[test]
fn null_instruction_content_and_text_blocks_are_empty_not_sent() {
    let request = json!({
        "model":"m",
        "messages":[
            {"role":"system","content":null},
            {"role":"developer","content":""},
            {"role":"assistant","content":[{"type":"text","text":null}]},
            {"role":"user","content":[{"type":"text","text":null}]}
        ]
    });
    let body = request.as_object().unwrap();
    assert!(parse_request(&serde_json::to_vec(&request).unwrap()).is_ok());
    let responses = gateway_protocol::chat_completions::responses::convert_request(body).unwrap();
    assert_eq!(responses["input"].as_array().unwrap().len(), 1);
    assert_eq!(responses["input"][0]["role"], "user");
    assert_eq!(responses["input"][0]["content"][0]["text"], "");
}

#[test]
fn unsupported_content_is_rejected_before_any_target_is_selected() {
    for (role, part) in [
        ("user", json!({"type":"SENSITIVE_CONTENT"})),
        (
            "assistant",
            json!({"type":"image_url","image_url":{"url":"https://example.invalid/private"}}),
        ),
    ] {
        let request = json!({"model":"m","messages":[{"role":role,"content":[part]}]});
        let error = parse_request(&serde_json::to_vec(&request).unwrap())
            .err()
            .unwrap();
        assert_eq!(error.parameter(), Some("messages[0].content[0].type"));
        assert!(!error.to_string().contains("SENSITIVE_CONTENT"));
    }
}

#[test]
fn serialized_inline_tool_images_match_typed_parts_in_routing_and_conversion() {
    let target_requests = |body: &serde_json::Map<String, Value>| {
        [
            responses::convert_request(body),
            genai::convert_request(body),
            messages::convert_request(body, &Default::default()),
        ]
    };
    let request = |content: Value| {
        json!({"model":"m","messages":[
            {"role":"assistant","tool_calls":[{"type":"function","id":"call_a","function":{"name":"capture","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"call_a","content":content}
        ]})
    };
    let url = "data:image/png;base64,AA==";
    for image in [
        json!({"type":"image_url","image_url":{"url":url,"detail":"high"}}),
        json!({"type":"input_image","image_url":url,"detail":"original"}),
    ] {
        let parts = json!([{"type":"text","text":"capture"},image]);
        let encoded = request(parts.to_string().into());
        let typed = request(parts);
        let body = encoded.as_object().unwrap();
        assert!(request_facts(CHAT_PROTOCOL, body).vision);
        for (actual, expected) in target_requests(body)
            .into_iter()
            .zip(target_requests(typed.as_object().unwrap()))
        {
            assert_eq!(actual.unwrap(), expected.unwrap());
        }
    }
    for text in [
        "[broken",
        r#"[{"type":"text","text":"example"}]"#,
        r#"[{"type":"input_image","image_url":"https://example.com/img.png"}]"#,
        r#"[{"type":"input_image","image_url":"data:image/png;base64,AA==","status":"example"}]"#,
        r#"[{"type":"input_image","image_url":"data:image/png;base64,AA=="},{"type":"other"}]"#,
    ] {
        let encoded = request(text.into());
        let body = encoded.as_object().unwrap();
        assert!(!request_facts(CHAT_PROTOCOL, body).vision);
        assert_eq!(
            responses::convert_request(body).unwrap()["input"][1]["output"],
            text
        );
    }
}
