use serde_json::{Map, Value};

/// 各 Codex 端点共用的显式根会话身份。连接边界的 session_id 优先，
/// 正文及官方 metadata 只做回退；不从 turn、window 或请求内容猜测归属。
#[must_use]
pub fn codex_session_id(body: &Map<String, Value>, context: &Map<String, Value>) -> Option<String> {
    codex_identity_field(body, context, "session_id")
}

/// 各 Codex 端点共用的显式线程身份，与根会话采用相同的来源优先级。
#[must_use]
pub fn codex_thread_id(body: &Map<String, Value>, context: &Map<String, Value>) -> Option<String> {
    codex_identity_field(body, context, "thread_id")
}

fn codex_identity_field(
    body: &Map<String, Value>,
    context: &Map<String, Value>,
    field: &str,
) -> Option<String> {
    non_empty_string(context.get(field))
        .or_else(|| non_empty_string(body.get(field)))
        .or_else(|| client_metadata_string(body, field))
        .map(str::to_owned)
        .or_else(|| {
            let metadata = non_empty_string(context.get("turn_metadata"))
                .or_else(|| request_turn_metadata(body))?;
            let metadata: Value = serde_json::from_str(metadata).ok()?;
            non_empty_string(metadata.get(field)).map(str::to_owned)
        })
        .or_else(|| {
            body.get("context")
                .and_then(|context| non_empty_string(context.get(field)))
                .map(str::to_owned)
        })
}

/// 从 OpenAI Responses 请求中提取的稳定 Codex 请求语义。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CodexResponsesRequestSemantics {
    /// 按最新配置更新与请求基线解析的推理强度
    pub reasoning_effort: Option<String>,
    /// 对话内持续生效的推理强度更新，供原生续接继承
    pub reasoning_effort_override: Option<String>,
    /// Codex turn metadata 中的请求类型
    pub request_kind: Option<String>,
    /// Codex turn metadata 中的子代理类型。
    pub subagent_kind: Option<String>,
    /// Codex 主线程本轮选择的推理预设，独立于实际请求强度。
    pub reasoning_preset: Option<&'static str>,
    /// 请求是否为 Codex 压缩请求。
    pub compact: bool,
}

/// 从 Responses body 与非 wire 协议上下文中提取 Codex 语义。
#[must_use]
pub fn codex_responses_request_semantics(
    body: &Map<String, Value>,
    context: &Map<String, Value>,
) -> CodexResponsesRequestSemantics {
    codex_responses_request_semantics_with_turn_metadata(
        body,
        non_empty_string(context.get("turn_metadata")),
        None,
    )
}

/// 结合权威 turn metadata 与原生续接配置，从 Responses body 中提取 Codex 语义
#[must_use]
pub fn codex_responses_request_semantics_with_turn_metadata(
    body: &Map<String, Value>,
    turn_metadata: Option<&str>,
    previous_reasoning_effort_override: Option<&str>,
) -> CodexResponsesRequestSemantics {
    // 配置更新不改变顶层基线，只有 previous_response_id 续接才继承上一响应的更新
    let reasoning_effort_override = input_items(body)
        .iter()
        .rev()
        .find(|item| item.get("type").and_then(Value::as_str) == Some("configuration_update"))
        .map(|item| reasoning_effort(item.get("reasoning")))
        .unwrap_or_else(|| {
            previous_reasoning_effort_override
                .filter(|_| non_empty_string(body.get("previous_response_id")).is_some())
                .map(ToOwned::to_owned)
        });
    let reasoning_effort = reasoning_effort_override
        .clone()
        .or_else(|| reasoning_effort(body.get("reasoning")));
    let parsed_turn_metadata = parsed_turn_metadata(body, turn_metadata);
    let turn_field = |key: &str| non_empty_string(parsed_turn_metadata.as_ref()?.get(key));
    let request_kind = turn_field("request_kind").map(ToOwned::to_owned);
    let subagent_kind = turn_field("subagent_kind").map(ToOwned::to_owned);
    // Codex 的 persistent 可发送 disabled，ultra 可发送 xhigh 或 max。只认本轮明确选择的预设。
    let reasoning_preset = match (
        subagent_kind
            .as_deref()
            .or_else(|| client_metadata_string(body, "x-openai-subagent")),
        turn_field("reasoning_effort"),
    ) {
        (None, Some("persistent")) => Some("persistent"),
        (None, Some("ultra")) => Some("ultra"),
        _ => None,
    };
    let compact_trigger = input_items(body)
        .iter()
        .any(|item| non_empty_string(item.get("type")) == Some("compaction_trigger"));
    let compact = request_kind.as_deref() == Some("compaction") || compact_trigger;

    CodexResponsesRequestSemantics {
        reasoning_effort,
        reasoning_effort_override,
        request_kind,
        subagent_kind,
        reasoning_preset,
        compact,
    }
}

fn reasoning_effort(reasoning: Option<&Value>) -> Option<String> {
    let effort = reasoning?.get("effort")?;
    non_empty_string(Some(effort))
        .map(ToOwned::to_owned)
        .or_else(|| effort.as_u64().map(|value| value.to_string()))
}

/// Recognize the child generation request for a collaborative spawn.
#[must_use]
pub fn collaboration_subagent_requested(
    body: &Map<String, Value>,
    context: &Map<String, Value>,
) -> bool {
    let is_spawn = |kind: &str| matches!(kind.trim(), "thread_spawn" | "collab_spawn");
    non_empty_string(context.get("subagent")).is_some_and(is_spawn)
        || client_metadata_string(body, "x-openai-subagent").is_some_and(is_spawn)
        || parsed_turn_metadata(body, context.get("turn_metadata").and_then(Value::as_str))
            .as_ref()
            .and_then(|metadata| non_empty_string(metadata.get("subagent_kind")))
            .is_some_and(is_spawn)
}

fn parsed_turn_metadata(body: &Map<String, Value>, turn_metadata: Option<&str>) -> Option<Value> {
    turn_metadata
        .or_else(|| request_turn_metadata(body))
        .and_then(|value| serde_json::from_str(value).ok())
}

fn request_turn_metadata(body: &Map<String, Value>) -> Option<&str> {
    non_empty_string(body.get("turnMetadata"))
        .or_else(|| non_empty_string(body.get("turn_metadata")))
        .or_else(|| non_empty_string(body.get("x-codex-turn-metadata")))
        .or_else(|| client_metadata_string(body, "x-codex-turn-metadata"))
        .or_else(|| client_metadata_string(body, "turnMetadata"))
        .or_else(|| client_metadata_string(body, "turn_metadata"))
}

fn client_metadata_string<'a>(body: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    body.get("client_metadata")
        .and_then(Value::as_object)
        .and_then(|metadata| non_empty_string(metadata.get(key)))
}

fn input_items(body: &Map<String, Value>) -> &[Value] {
    body.get("input")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn non_empty_string(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}
