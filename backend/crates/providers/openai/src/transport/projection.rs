//! Borrow the body for WS encoding. Only the projected fields are backed up.
//! Dropping this guard restores the HTTP/retry request, even on cancellation.
use super::protocol::responses::CodexResponsesRequest;
use serde_json::Value;

pub(super) struct WebSocketProjection<'a> {
    pub(super) frame: &'a mut CodexResponsesRequest,
    original_items: Vec<(usize, Value)>,
    stream: Option<Value>,
    metadata: Option<Value>,
}

impl<'a> WebSocketProjection<'a> {
    pub(super) fn new(request: &'a mut CodexResponsesRequest, codex: bool) -> Self {
        let mut guard = Self {
            original_items: Vec::new(),
            stream: request.body().get("stream").cloned(),
            metadata: request.body().get("client_metadata").cloned(),
            frame: request,
        };
        super::client::project_websocket_request(guard.frame);
        if codex {
            normalize_codex_outbound_input(guard.frame.body_mut(), Some(&mut guard.original_items));
        }
        guard
    }
}

impl Drop for WebSocketProjection<'_> {
    fn drop(&mut self) {
        let body = self.frame.body_mut();
        for (key, old) in [
            ("stream", self.stream.take()),
            ("client_metadata", self.metadata.take()),
        ] {
            if let Some(value) = old {
                body.insert(key.into(), value);
            } else {
                body.shift_remove(key);
            }
        }
        if let Some(Value::Array(items)) = body.get_mut("input") {
            for (index, item) in self.original_items.drain(..) {
                items[index] = item;
            }
        }
    }
}

/// Copilot 等客户端的缓存断点会触发 Codex invalid_parameter
/// 只清理输入项和内容块的直属字段，待上游支持断点后移除此兼容
pub(crate) fn normalize_codex_outbound_input(
    body: &mut serde_json::Map<String, Value>,
    mut originals: Option<&mut Vec<(usize, Value)>>,
) {
    const FIELD: &str = "prompt_cache_breakpoint";
    const PARTS: [&str; 2] = ["content", "output"];
    let Some(Value::Array(input)) = body.get_mut("input") else {
        return;
    };
    for (index, item) in input.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        // 借用输入时仅为发生改写的项保留原值，独立副本可以直接修改
        if let Some(originals) = &mut originals {
            let mut parts = PARTS
                .into_iter()
                .filter_map(|key| item.get(key)?.as_array())
                .flatten();
            if !item.contains_key(FIELD) && !parts.any(|part| part.get(FIELD).is_some()) {
                continue;
            }
            originals.push((index, Value::Object(item.clone())));
        }
        item.shift_remove(FIELD);
        for key in PARTS {
            if let Some(Value::Array(parts)) = item.get_mut(key) {
                for part in parts.iter_mut().filter_map(Value::as_object_mut) {
                    part.shift_remove(FIELD);
                }
            }
        }
    }
}
