//! OpenAI wire contract。

/// Codex Responses Lite 的 HTTP 请求头。
pub const X_OPENAI_INTERNAL_CODEX_RESPONSES_LITE_HEADER: &str =
    "x-openai-internal-codex-responses-lite";
/// Codex Responses Lite 在 WebSocket `client_metadata` 中的投影键。
pub const WS_REQUEST_HEADER_RESPONSES_LITE_CLIENT_METADATA_KEY: &str =
    "ws_request_header_x_openai_internal_codex_responses_lite";
/// Codex memory consolidation 请求标记。
pub const X_OPENAI_MEMGEN_REQUEST_HEADER: &str = "x-openai-memgen-request";

/// OpenAI Responses 请求中携带的 Codex 专属语义。
pub mod codex;
/// OpenAI/Codex 事件语义、用量与限流字段编解码。
pub mod events;
mod headers;
/// Server-Sent Events 帧的解析与编码。
pub mod sse;

pub use codex::{
    CodexResponsesRequestSemantics, codex_responses_request_semantics,
    codex_responses_request_semantics_with_turn_metadata, codex_session_id, codex_thread_id,
};
pub use headers::{is_transport_managed_request_header, parse_retry_after_seconds};
/// Public identifier used by the native Responses gateway.
pub const OPENAI_PROTOCOL: &str = "openai";

/// 只读取原生图像生成的流式开关，其他字段和校验仍交给上游
#[must_use]
pub fn image_generation_stream(body: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Options {
        stream: bool,
    }
    serde_json::from_slice::<Options>(body).is_ok_and(|options| options.stream)
}
