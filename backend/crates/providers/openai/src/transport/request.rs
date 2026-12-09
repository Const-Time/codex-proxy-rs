//! 核心 Generate operation 到 Codex Responses wire request 的严格编码。

use std::io;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use gateway_core::operation::GenerateRequest;
use gateway_protocol::openai::{
    WS_REQUEST_HEADER_RESPONSES_LITE_CLIENT_METADATA_KEY, is_transport_managed_request_header,
};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Serialize as _;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::transport::protocol::responses::{
    CodexResponsesRequest, X_CODEX_TURN_STATE_CLIENT_METADATA_KEY,
};

const PASSTHROUGH_HEADERS_CONTEXT_KEY: &str = "opaque_request_headers";
const TURN_ID_CLIENT_METADATA_KEY: &str = "turn_id";
const THREAD_SPAWN_SUBAGENT_KIND: &str = "thread_spawn";
const THREAD_SPAWN_CONVERSATION_PREFIX: &str = "thread-spawn:";

const CROSS_ACCOUNT_IDENTITY_KEYS: &[&str] = &[
    "authorization",
    "Authorization",
    "cookie",
    "Cookie",
    "chatgpt-account-id",
    "chatgpt_account_id",
    "chatgptAccountId",
    "account_id",
    "accountId",
    "user_id",
    "userId",
    "chatgpt_user_id",
    "chatgptUserId",
    "access_token",
    "accessToken",
    "session_token",
    "sessionToken",
    "refresh_token",
    "refreshToken",
    "id_token",
    "idToken",
    "token",
    "cookies",
    "cookie_header",
    "cookieHeader",
    "cf_clearance",
];

const ACCOUNT_BOUND_STATE_KEYS: &[&str] = &[
    "turnState",
    "turn_state",
    "x-codex-turn-state",
    "previous_response_id",
    "previousResponseId",
    "response_id",
    "responseId",
    "conversation",
];

const TURN_METADATA_KEYS: &[&str] = &["turnMetadata", "turn_metadata", "x-codex-turn-metadata"];

const INSTALLATION_ID_KEYS: &[&str] = &[
    "installation_id",
    "installationId",
    "x-codex-installation-id",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestAccountScope {
    Same,
    Different,
    Unknown,
}

impl RequestAccountScope {
    pub(crate) const fn can_reuse_account_state(self) -> bool {
        matches!(self, Self::Same)
    }
}

/// Provider 专属编码错误；不保存 prompt、schema 或 option 值。
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CodexRequestEncodeError {
    #[error("Codex request is missing its OpenAI protocol payload")]
    InvalidProtocolPayload,
}

pub fn encode_generate_request(
    request: &GenerateRequest,
    upstream_model: &str,
) -> Result<CodexResponsesRequest, CodexRequestEncodeError> {
    let payload = request.protocol_payload();
    if payload.protocol() != "openai" {
        return Err(CodexRequestEncodeError::InvalidProtocolPayload);
    }
    let mut body = payload.body().clone();
    adapt_codex_responses_body(&mut body, upstream_model);

    let mut encoded = CodexResponsesRequest::from_body(body);
    encoded.explicit_prompt_cache_key = encoded.prompt_cache_key().is_some();
    extract_request_context(&mut encoded);
    apply_protocol_context(&mut encoded, payload.context());
    Ok(encoded)
}

fn adapt_codex_responses_body(body: &mut Map<String, Value>, upstream_model: &str) {
    body.insert("model".to_owned(), Value::String(upstream_model.to_owned()));
    normalize_codex_request_body(body);
    normalize_non_codex_request_body(body);
    normalize_codex_oauth_options(body);
}

/// 非官方客户端及跨客户端历史回填的兼容入口；调用方必须已选定 Codex/OAuth 上游。
/// 只处理已验证被拒绝的字段，不根据客户端品牌推断整份历史是否合法。
fn normalize_non_codex_request_body(body: &mut Map<String, Value>) {
    let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    for item in input {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        if item.get("type").and_then(Value::as_str) != Some("reasoning") {
            continue;
        }
        // SDK 输出项的 status 不属于 Codex reasoning 输入合同；其他项的 status 可能合法。
        item.shift_remove("status");
        // Codex 只接受空 content 数组；仅在加密历史仍可回填时去掉冗余明文，
        // 没有加密内容的历史不自动丢弃，保留给上游明确拒绝。
        if item
            .get("encrypted_content")
            .and_then(Value::as_str)
            .is_some_and(|content| !content.trim().is_empty())
            && item
                .get("content")
                .and_then(Value::as_array)
                .is_some_and(|content| !content.is_empty())
        {
            item.shift_remove("content");
        }
    }
}

fn normalize_codex_oauth_options(body: &mut Map<String, Value>) {
    // Codex OAuth 拒绝这些客户端选项，即使采样参数取默认值
    for field in [
        "top_p",
        "frequency_penalty",
        "presence_penalty",
        "chat_template_kwargs",
        "user",
        "metadata",
        "safety_identifier",
    ] {
        body.shift_remove(field);
    }
    // Responses 自带用量；保留官方流式推理摘要等其他选项
    if let Some(options) = body
        .get_mut("stream_options")
        .and_then(Value::as_object_mut)
    {
        options.shift_remove("include_usage");
    }
    // 只省略没有实际效果的配置，不静默取消客户端要求的截断、停止条件或缓存策略
    if body.get("truncation").and_then(Value::as_str) == Some("disabled") {
        body.shift_remove("truncation");
    }
    if body
        .get("stop_sequences")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
    {
        body.shift_remove("stop_sequences");
    }
    if body
        .get("prompt_cache_options")
        .and_then(Value::as_object)
        .is_some_and(Map::is_empty)
    {
        body.shift_remove("prompt_cache_options");
    }
    // 原生上限优先，Chat 别名只补缺，非法值仍交给上游校验
    for alias in ["max_completion_tokens", "max_tokens"] {
        if let Some(limit) = body.shift_remove(alias)
            && !limit.is_null()
            && body.get("max_output_tokens").is_none_or(Value::is_null)
        {
            body.insert("max_output_tokens".to_owned(), limit);
        }
    }
}

/// 补齐 Codex 请求缺省字段并适配已确认不兼容的请求形状，不递归清洗业务正文。
///
/// 兼容基准是 Codex Core/Desktop 的模型请求，不是公开 OpenAI Responses API。
/// 未知字段继续透传，不能因官方请求结构中没有某个字段就将其列入过滤规则。
fn normalize_codex_request_body(body: &mut Map<String, Value>) {
    // 官方 Core/Desktop 显式发送 store=false；仅为缺字段的下游请求补齐，保留显式值。
    body.entry("store").or_insert(Value::Bool(false));

    // 公开 Responses API 允许 `input` 为字符串（等价于一条 user 文本消息），
    // 而 Codex 后端只接受条目数组，否则返回 400 "Input must be a list"。
    // 这里按官方 ResponseItem::Message 的形状展开；其他非数组类型不猜测语义，交给上游判定。
    if let Some(Value::String(text)) = body.get_mut("input") {
        let text = std::mem::take(text);
        body.insert(
            "input".to_owned(),
            json!([{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": text}],
            }]),
        );
    }

    // Codex 上游拒绝显式 message 的 system role；沿用官方客户端的 developer
    // role 承载指令，只转换已确认的消息形状，保留内容与其他字段。
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            let Some(item) = item.as_object_mut() else {
                continue;
            };
            if item.get("type").and_then(Value::as_str) == Some("message")
                && item.get("role").and_then(Value::as_str) == Some("system")
            {
                item.insert("role".to_owned(), Value::String("developer".to_owned()));
            }
        }
    }

    for field in [
        // Codex OAuth rejects sampling temperature.
        "temperature",
        // Pi 开启长缓存时发送 24h；保留有效的 prompt_cache_key，
        // 只剥离 Codex Responses 明确拒绝的缓存保留时长参数。
        "prompt_cache_retention",
    ] {
        body.remove(field);
    }
}

/// 目标账号模型目录支持 `low` 而不支持 `none` 时，把显式 `none` 推理强度改为 `low`。
///
/// 只处理顶层 `reasoning.effort` 与 `input` 中 `configuration_update` 的同名字段；
/// 其他位置、其他取值及未知条目保持原样。
pub(crate) fn map_none_reasoning_effort_to_low(body: &mut Map<String, Value>) {
    fn normalize(fields: &mut Map<String, Value>) {
        if let Some(effort) = fields
            .get_mut("reasoning")
            .and_then(Value::as_object_mut)
            .and_then(|reasoning| reasoning.get_mut("effort"))
            && effort.as_str() == Some("none")
        {
            *effort = Value::from("low");
        }
    }
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            let Some(item) = item.as_object_mut() else {
                continue;
            };
            if item.get("type").and_then(Value::as_str) == Some("configuration_update") {
                normalize(item);
            }
        }
    }
    normalize(body);
}

fn extract_request_context(request: &mut CodexResponsesRequest) {
    let context = ExtractedRequestContext::from_body(request.body());
    request.turn_state = context.turn_state;
    request.turn_metadata = context.turn_metadata;
    request.beta_features = context.beta_features;
    request.version = context.version;
    request.include_timing_metrics = context.include_timing_metrics;
    request.codex_window_id = context.codex_window_id;
    request.parent_thread_id = context.parent_thread_id;
    request.client_conversation_id = context.conversation_id;
    request.client_request_id = context.client_request_id;
    request.client_turn_id = context.turn_id;
    request.responses_lite = context.responses_lite;
    request.memgen_request = context.memgen_request;
}

struct ExtractedRequestContext {
    turn_state: Option<String>,
    turn_metadata: Option<String>,
    beta_features: Option<String>,
    version: Option<String>,
    include_timing_metrics: Option<String>,
    codex_window_id: Option<String>,
    parent_thread_id: Option<String>,
    conversation_id: Option<String>,
    client_request_id: Option<String>,
    turn_id: Option<String>,
    responses_lite: Option<String>,
    memgen_request: Option<String>,
}

impl ExtractedRequestContext {
    fn from_body(body: &Map<String, Value>) -> Self {
        let client_metadata = body.get("client_metadata").and_then(Value::as_object);
        Self {
            // 官方 downstream WebSocket 无法逐帧更新 HTTP header，因此把
            // response.metadata 返回的 turn state 放回下一帧 client_metadata。
            // Provider 仍会在账号/turn 归属确定后决定是否允许复用该状态。
            turn_state: body_string(body, "turnState").or_else(|| {
                client_metadata.and_then(|metadata| {
                    string_value(metadata.get(X_CODEX_TURN_STATE_CLIENT_METADATA_KEY))
                })
            }),
            turn_metadata: body_string(body, "turnMetadata"),
            beta_features: body_string(body, "betaFeatures"),
            version: body_string(body, "version"),
            include_timing_metrics: body_string(body, "includeTimingMetrics"),
            codex_window_id: body_string(body, "codexWindowId"),
            parent_thread_id: body_string(body, "parentThreadId"),
            conversation_id: body_string(body, "conversation_id"),
            client_request_id: body_string(body, "x-client-request-id"),
            turn_id: body_string(body, "turn_id").or_else(|| {
                client_metadata
                    .and_then(|metadata| string_value(metadata.get(TURN_ID_CLIENT_METADATA_KEY)))
            }),
            // Responses Lite 在 WebSocket body 中的这个键是官方 header 投影，
            // 不是普通上下文字段的 metadata 回退。
            responses_lite: client_metadata.and_then(|metadata| {
                string_value(metadata.get(WS_REQUEST_HEADER_RESPONSES_LITE_CLIENT_METADATA_KEY))
            }),
            // Memory consolidation 只由官方请求头提供；body 中同名字段不参与
            // transport 事实提取。
            memgen_request: None,
        }
    }
}

fn body_string(body: &Map<String, Value>, key: &str) -> Option<String> {
    string_value(body.get(key))
}

fn string_value(value: Option<&Value>) -> Option<String> {
    value.and_then(Value::as_str).map(ToOwned::to_owned)
}

pub(crate) fn derive_conversation_anchor(
    request: &CodexResponsesRequest,
) -> Option<(&'static str, String)> {
    thread_spawn_conversation_anchor(request).or_else(|| {
        request
            .client_session_id
            .as_deref()
            .map(|value| ("session", value.to_owned()))
            .or_else(|| {
                request
                    .client_conversation_id
                    .as_deref()
                    .map(|value| ("conversation", value.to_owned()))
            })
            .or_else(|| {
                request
                    .client_thread_id
                    .as_deref()
                    .map(|value| ("thread", value.to_owned()))
            })
            .or_else(|| {
                request
                    .prompt_cache_key()
                    .map(|value| ("prompt-cache", value.to_owned()))
            })
            .or_else(|| derive_stable_conversation_key(request).map(|value| ("request", value)))
    })
}

/// `thread_spawn` 与父任务共享根会话，但它本身是独立的子任务执行。
/// 因此子线程必须拥有独立的 continuation/WebSocket 传输身份；账号亲和另行派生。
fn thread_spawn_conversation_anchor(
    request: &CodexResponsesRequest,
) -> Option<(&'static str, String)> {
    if request.subagent_kind().as_deref() != Some(THREAD_SPAWN_SUBAGENT_KIND) {
        return None;
    }

    request
        .client_thread_id
        .as_deref()
        .map(str::trim)
        .filter(|thread_id| !thread_id.is_empty())
        .map(|thread_id| {
            (
                "subagent-thread",
                format!("{THREAD_SPAWN_CONVERSATION_PREFIX}{thread_id}"),
            )
        })
}

const LEADING_SYSTEM_REMINDER_OPEN: &str = "<system-reminder>";
const LEADING_SYSTEM_REMINDER_CLOSE: &str = "</system-reminder>";

fn derive_stable_conversation_key(request: &CodexResponsesRequest) -> Option<String> {
    let instructions = request
        .instructions()
        .chars()
        .take(2_000)
        .collect::<String>();
    let first_user_text = first_user_text(request.input());
    let normalized = normalize_conversation_anchor_text(&first_user_text);
    let first_user_text = if normalized.is_empty() {
        first_user_text
    } else {
        normalized
    };
    if instructions.is_empty() && first_user_text.is_empty() {
        return None;
    }

    let mut hasher = Sha256::new();
    hasher.update(request.model().as_bytes());
    hasher.update(b"\0");
    hasher.update(instructions.as_bytes());
    hasher.update(b"\0");
    hasher.update(first_user_text.as_bytes());
    let digest = hex::encode(hasher.finalize());
    Some(format!(
        "{}-{}-{}-{}-{}",
        &digest[0..8],
        &digest[8..12],
        &digest[12..16],
        &digest[16..20],
        &digest[20..32]
    ))
}

fn first_user_text(input: &[Value]) -> String {
    for item in input {
        if item.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        let Some(content) = item.get("content") else {
            return String::new();
        };
        if let Some(text) = content.as_str() {
            return text.to_owned();
        }
        if let Some(parts) = content.as_array() {
            return parts
                .iter()
                .filter(|part| part.get("type").and_then(Value::as_str) == Some("input_text"))
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .collect();
        }
        return String::new();
    }
    String::new()
}

fn normalize_conversation_anchor_text(text: &str) -> String {
    let mut rest = text.trim_start();
    loop {
        let lower = rest.to_ascii_lowercase();
        if !lower.starts_with(LEADING_SYSTEM_REMINDER_OPEN) {
            break;
        }
        let Some(close_start) = lower.find(LEADING_SYSTEM_REMINDER_CLOSE) else {
            break;
        };
        rest = rest[close_start + LEADING_SYSTEM_REMINDER_CLOSE.len()..].trim_start();
    }
    rest.to_owned()
}

/// 把客户端正文收敛到当前 lease 的账号身份边界。
///
/// 真实 account ID 由随后构造的 `CodexRequestContext` 注入请求头；installation ID
/// 统一写入 Core client_metadata，并替换原有兼容字段，绝不接受客户端
/// 提供的 token、cookie 或账号身份。`input` 是 Responses 的可回放会话正文，
/// item ID、encrypted content 和 compaction 都必须原样保留。
pub(crate) fn scope_request_to_account(
    request: &mut CodexResponsesRequest,
    installation_id: &str,
    account_scope: RequestAccountScope,
) {
    let reset_account_state = !account_scope.can_reuse_account_state();
    let client_metadata_turn_state = metadata_string(request, "x-codex-turn-state");
    let preserve_turn_state = !reset_account_state
        && (request.turn_state.is_some() || client_metadata_turn_state.is_some());
    let turn_state = preserve_turn_state
        .then(|| request.turn_state.clone())
        .flatten();
    let client_metadata_turn_state = if preserve_turn_state {
        client_metadata_turn_state
    } else {
        None
    };
    let turn_metadata = request
        .turn_metadata
        .as_deref()
        .and_then(|metadata| scope_turn_metadata(metadata, installation_id, reset_account_state));
    let client_metadata_turn_metadata = metadata_string(request, "x-codex-turn-metadata")
        .and_then(|metadata| scope_turn_metadata(&metadata, installation_id, reset_account_state));

    if reset_account_state {
        request.passthrough_headers.remove("x-codex-turn-state");
        request.passthrough_headers.remove("x-codex-turn-metadata");
        for key in CROSS_ACCOUNT_IDENTITY_KEYS
            .iter()
            .chain(ACCOUNT_BOUND_STATE_KEYS)
        {
            request.body_mut().remove(*key);
        }
    } else {
        // 同账号的透传 turn metadata 也会覆盖重建的请求头，安装身份须同步改写。
        for (name, value) in &mut request.passthrough_headers {
            if name == "x-codex-turn-metadata"
                && let Ok(raw) = value.to_str()
                && let Some(scoped) = scope_turn_metadata(raw, installation_id, false)
                && let Ok(scoped) = HeaderValue::from_str(&scoped)
            {
                *value = scoped;
            }
        }
    }

    for key in INSTALLATION_ID_KEYS {
        request.replace_existing_identity_field(key, Some(installation_id));
    }
    for key in TURN_METADATA_KEYS {
        let scoped = request
            .body()
            .get(*key)
            .and_then(Value::as_str)
            .and_then(|value| scope_turn_metadata(value, installation_id, reset_account_state));
        replace_existing_body_string(request, key, scoped.as_deref());
    }

    let client_metadata = request
        .client_metadata()
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let scoped = match client_metadata {
        Value::Object(mut metadata) => {
            let scoped_turn_metadata = ["turnMetadata", "turn_metadata", "x-codex-turn-metadata"]
                .map(|key| {
                    (
                        key,
                        metadata.get(key).and_then(Value::as_str).and_then(|value| {
                            scope_turn_metadata(value, installation_id, reset_account_state)
                        }),
                    )
                });
            if reset_account_state {
                for key in CROSS_ACCOUNT_IDENTITY_KEYS
                    .iter()
                    .chain(ACCOUNT_BOUND_STATE_KEYS)
                {
                    metadata.remove(*key);
                }
                // 父响应属于原账号，仅同账号可信续接可保留。
                metadata.remove("parent_response_id");
            }
            metadata.insert(
                "installation_id".to_owned(),
                Value::String(installation_id.to_owned()),
            );
            replace_existing_metadata_field(
                &mut metadata,
                "x-codex-installation-id",
                Some(installation_id),
            );
            replace_existing_metadata_field(&mut metadata, "installationId", Some(installation_id));
            replace_metadata_field(
                &mut metadata,
                "x-codex-turn-state",
                client_metadata_turn_state.as_deref(),
            );
            replace_metadata_field(
                &mut metadata,
                "x-codex-turn-metadata",
                client_metadata_turn_metadata.as_deref(),
            );
            for (key, value) in scoped_turn_metadata {
                replace_existing_metadata_field(&mut metadata, key, value.as_deref());
            }
            (!metadata.is_empty()).then_some(Value::Object(metadata))
        }
        value => Some(value),
    };
    request.set_client_metadata(scoped);

    request.turn_state = turn_state;
    request.turn_metadata = turn_metadata;
}

fn metadata_string(request: &CodexResponsesRequest, key: &str) -> Option<String> {
    request
        .client_metadata()?
        .as_object()?
        .get(key)?
        .as_str()
        .map(ToOwned::to_owned)
}

pub(crate) fn scope_turn_metadata(
    raw: &str,
    installation_id: &str,
    cross_account: bool,
) -> Option<String> {
    let Ok(Value::Object(mut metadata)) = serde_json::from_str::<Value>(raw) else {
        return (!cross_account).then(|| raw.to_owned());
    };
    let mut changed = false;
    if cross_account {
        for key in CROSS_ACCOUNT_IDENTITY_KEYS
            .iter()
            .chain(ACCOUNT_BOUND_STATE_KEYS)
            .chain(TURN_METADATA_KEYS)
        {
            changed |= metadata.remove(*key).is_some();
        }
    }
    if raw.is_ascii()
        && !cross_account
        && !changed
        && !INSTALLATION_ID_KEYS
            .iter()
            .any(|key| metadata.contains_key(*key))
    {
        return Some(raw.to_owned());
    }
    for key in INSTALLATION_ID_KEYS {
        if metadata.contains_key(*key) {
            metadata.insert((*key).to_owned(), Value::String(installation_id.to_owned()));
        }
    }
    // Codex 的 turn metadata 同时承载于 HTTP header 与 WS client_metadata。
    // 改写安装 ID 后仍须保持官方 to_ascii_json_string 的编码合同；普通
    // to_string 会把中文工作区路径还原成 UTF-8，触发上游 WS metadata 后 Close 1000。
    encode_turn_metadata(&metadata)
}

pub(super) fn encode_turn_metadata(metadata: &Map<String, Value>) -> Option<String> {
    let mut bytes = Vec::new();
    metadata
        .serialize(&mut serde_json::Serializer::with_formatter(
            &mut bytes,
            AsciiTurnMetadataFormatter,
        ))
        .ok()?;
    String::from_utf8(bytes).ok()
}

struct AsciiTurnMetadataFormatter;

impl serde_json::ser::Formatter for AsciiTurnMetadataFormatter {
    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut start = 0;
        for (index, ch) in fragment.char_indices() {
            if ch.is_ascii() {
                continue;
            }
            writer.write_all(&fragment.as_bytes()[start..index])?;
            for unit in ch.encode_utf16(&mut [0; 2]) {
                write!(writer, "\\u{unit:04x}")?;
            }
            start = index + ch.len_utf8();
        }
        writer.write_all(&fragment.as_bytes()[start..])
    }
}

fn replace_existing_body_string(
    request: &mut CodexResponsesRequest,
    key: &str,
    value: Option<&str>,
) {
    if request.body().get(key).is_some_and(Value::is_string)
        && let Some(value) = value
    {
        request
            .body_mut()
            .insert(key.to_owned(), Value::String(value.to_owned()));
    }
}

fn replace_existing_metadata_field(
    metadata: &mut Map<String, Value>,
    key: &str,
    value: Option<&str>,
) {
    if metadata.contains_key(key)
        && let Some(value) = value
    {
        metadata.insert(key.to_owned(), Value::String(value.to_owned()));
    }
}

fn replace_metadata_field(metadata: &mut Map<String, Value>, key: &str, value: Option<&str>) {
    if let Some(value) = value
        && metadata.get(key).is_none_or(Value::is_string)
    {
        metadata.insert(key.to_owned(), Value::String(value.to_owned()));
    }
}

// 迁移契约是 header-authoritative:连接边界解析出的协议上下文(官方请求头)
// 优先;body 顶层别名只在 header 缺失时兜底(例如 WebSocket 帧无法逐轮携带
// 请求头的场景)。
fn apply_protocol_context(request: &mut CodexResponsesRequest, context: &Map<String, Value>) {
    request.passthrough_headers = decode_passthrough_headers(context);
    request.turn_state =
        context_string(context, "turn_state").or_else(|| request.turn_state.take());
    request.turn_metadata =
        context_string(context, "turn_metadata").or_else(|| request.turn_metadata.take());
    request.beta_features =
        context_string(context, "beta_features").or_else(|| request.beta_features.take());
    request.version = context_string(context, "version").or_else(|| request.version.take());
    request.include_timing_metrics = context_string(context, "include_timing_metrics")
        .or_else(|| request.include_timing_metrics.take());
    request.codex_window_id =
        context_string(context, "codex_window_id").or_else(|| request.codex_window_id.take());
    request.downstream_websocket_connection_id =
        context_string(context, "downstream_websocket_connection_id")
            .or_else(|| request.downstream_websocket_connection_id.take());
    request.parent_thread_id =
        context_string(context, "parent_thread_id").or_else(|| request.parent_thread_id.take());
    let prompt_cache_key = request.prompt_cache_key().map(ToOwned::to_owned);
    request.client_conversation_id = context_string(context, "conversation_id")
        .or_else(|| request.client_conversation_id.take())
        .or(prompt_cache_key);
    request.client_session_id = gateway_protocol::openai::codex_session_id(request.body(), context);
    request.client_thread_id = gateway_protocol::openai::codex_thread_id(request.body(), context);
    request.client_request_id =
        context_string(context, "client_request_id").or_else(|| request.client_request_id.take());
    request.client_turn_id =
        context_string(context, "turn_id").or_else(|| request.client_turn_id.take());
    request.responses_lite =
        context_string(context, "responses_lite").or_else(|| request.responses_lite.take());
    request.memgen_request =
        context_string(context, "memgen_request").or_else(|| request.memgen_request.take());
    match context.get("use_websocket").and_then(Value::as_bool) {
        Some(true) => {
            request.use_websocket = true;
            request.force_http_sse = false;
        }
        Some(false) => {
            request.use_websocket = false;
            request.force_http_sse = true;
        }
        None => {}
    }
}

pub(crate) fn decode_passthrough_headers(context: &Map<String, Value>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let Some(entries) = context
        .get(PASSTHROUGH_HEADERS_CONTEXT_KEY)
        .and_then(Value::as_array)
    else {
        return headers;
    };

    for entry in entries {
        let Some(entry) = entry.as_array().filter(|entry| entry.len() == 2) else {
            continue;
        };
        let Some(name) = entry.first().and_then(Value::as_str) else {
            continue;
        };
        let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
            continue;
        };
        if provider_managed_header(name.as_str()) {
            continue;
        }
        let Some(encoded) = entry.get(1).and_then(Value::as_str) else {
            continue;
        };
        let Ok(bytes) = STANDARD.decode(encoded) else {
            continue;
        };
        let Ok(value) = HeaderValue::from_bytes(&bytes) else {
            continue;
        };
        headers.append(name, value);
    }
    headers
}

fn provider_managed_header(name: &str) -> bool {
    is_transport_managed_request_header(name)
        || name.starts_with("x-grok-")
        || name.starts_with("x-xai-")
        || matches!(
            name,
            "authorization"
                | "x-api-key"
                | "x-goog-api-key"
                | "x-openai-actor-authorization"
                | "cookie"
                | "cookie2"
                | "chatgpt-account-id"
                | "chatgpt-organization-id"
                | "chatgpt-org-id"
                | "chatgpt-project-id"
                | "openai-organization"
                | "openai-project"
                | "x-openai-organization"
                | "x-openai-project"
                | "x-codex-installation-id"
        )
}

fn context_string(context: &Map<String, Value>, field: &str) -> Option<String> {
    context
        .get(field)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
}

/// Host account affinity only; do not adapt the plugin-owned request body.
pub(crate) fn adapter_request_identity(request: &GenerateRequest) -> Option<CodexResponsesRequest> {
    let payload = request.protocol_payload();
    if payload.protocol() != "openai" {
        return None;
    }
    let mut identity = CodexResponsesRequest::from_body(payload.body().clone());
    identity.explicit_prompt_cache_key = identity.prompt_cache_key().is_some();
    extract_request_context(&mut identity);
    apply_protocol_context(&mut identity, payload.context());
    Some(identity)
}
