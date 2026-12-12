//! 只处理 Chat 转换后的调用 ID，工具名称和原生 Responses 请求保持原样。
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};
use std::collections::{HashMap, HashSet};

/// Chat 转换已为调用和结果配对，出站时只替换条目上的关联 ID
pub(crate) fn shorten_translated_call_ids(body: &mut Map<String, Value>) {
    let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    let over_limit = |id: &str| id.len() > 64 && id.chars().count() > 64;
    let call_ids = input
        .iter()
        .filter_map(|item| item.get("call_id").and_then(Value::as_str));
    if !call_ids.clone().any(over_limit) {
        return;
    }
    // 预留历史中所有合法 ID，包括出现在长 ID 之后的调用
    let mut used = call_ids
        .filter(|id| !over_limit(id))
        .map(str::to_owned)
        .collect();
    let mut aliases = HashMap::new();
    for field in input.iter_mut().filter_map(|item| item.get_mut("call_id")) {
        if let Some(id) = field.as_str().filter(|id| over_limit(id)) {
            let alias = aliases.entry(id.to_owned()).or_insert_with(|| {
                let digest = hex::encode(Sha256::digest(id.as_bytes()));
                unique_tool_alias(&format!("call_{digest}"), &mut used)
            });
            *field = Value::String(alias.clone());
        }
    }
}

fn unique_tool_alias(base: &str, used: &mut HashSet<String>) -> String {
    // 调用方只传入 ASCII 名称或十六进制摘要，可按字节截取 Codex 标识上限
    let mut candidate = base[..base.len().min(64)].to_owned();
    let mut index = 0;
    while !used.insert(candidate.clone()) {
        index += 1;
        let suffix = format!("_{index}");
        candidate = format!("{}{suffix}", &base[..base.len().min(64 - suffix.len())]);
    }
    candidate
}
