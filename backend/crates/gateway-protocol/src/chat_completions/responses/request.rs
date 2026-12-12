//! Chat 请求到 Responses 的直接字段与内容映射

use std::{collections::HashMap, ops::Range};

use serde_json::{Map, Value, json};

use crate::chat_completions::{
    ChatError as RequestDecodeError,
    request::{block_text, empty_history_content, empty_history_part, serialized_tool_images},
};

/// 将已验证的 Chat 正文直接转换为 Responses 请求
pub fn convert_request(
    request: &Map<String, Value>,
) -> Result<Map<String, Value>, RequestDecodeError> {
    let mut chat = request.clone();
    validate_options(&chat)?;
    let model = required_string(&mut chat, "model", "model", false)?;
    let stream = optional_bool(&mut chat, "stream", "stream")?.unwrap_or(false);
    stream_options(optional(&mut chat, "stream_options"), stream)?;
    let input = messages(required(&mut chat, "messages", "messages")?)?;
    let mut body = Map::from_iter([
        ("model".into(), model.into()),
        ("input".into(), input.into()),
        ("stream".into(), stream.into()),
        ("store".into(), false.into()),
    ]);
    if let Some(options) = optional(&mut chat, "web_search_options") {
        let tool = web_search_tool(options)?;
        // Chat 搜索要求先检索，不能用强制搜索覆盖调用方的函数工具或选择
        if let Some(tools) = optional(&mut chat, "tools")
            && !array(tools, "tools")?.is_empty()
        {
            return Err(RequestDecodeError::UnsupportedCombination {
                field: "tools",
                other: "web_search_options",
            });
        }
        if let Some(choice) = optional(&mut chat, "tool_choice")
            && choice != "auto"
        {
            return Err(RequestDecodeError::UnsupportedCombination {
                field: "tool_choice",
                other: "web_search_options",
            });
        }
        body.insert("tools".into(), Value::Array(vec![tool]));
        body.insert("tool_choice".into(), json!({"type": "web_search"}));
    } else {
        if let Some(value) = optional(&mut chat, "tools") {
            body.insert("tools".into(), tools(value)?.into());
        }
        if let Some(value) = optional(&mut chat, "tool_choice") {
            let choice = tool_choice(value, "tool_choice")?;
            body.insert("tool_choice".into(), choice);
        }
    }
    if let Some(value) = optional_bool(&mut chat, "parallel_tool_calls", "parallel_tool_calls")? {
        body.insert("parallel_tool_calls".into(), value.into());
    }

    let mut text = optional(&mut chat, "text")
        .map(|value| object(value, "text"))
        .transpose()?
        .unwrap_or_default();
    if let Some(value) = optional(&mut chat, "response_format") {
        text.insert("format".into(), response_format(value)?);
    }
    if let Some(value) = optional(&mut chat, "verbosity") {
        string(&value, "verbosity", false)?;
        text.insert("verbosity".into(), value);
    }
    if !text.is_empty() {
        body.insert("text".into(), text.into());
    }
    let mut reasoning = optional(&mut chat, "reasoning")
        .map(|value| object(value, "reasoning"))
        .transpose()?
        .unwrap_or_default();
    if let Some(value) = optional(&mut chat, "reasoning_effort") {
        string(&value, "reasoning_effort", false)?;
        reasoning.insert("effort".into(), value);
    }
    if !reasoning.is_empty() {
        body.insert("reasoning".into(), reasoning.into());
    }
    for field in ["max_output_tokens", "max_tokens", "max_completion_tokens"] {
        if let Some(value) = optional(&mut chat, field) {
            // 新字段优先，具体上游是否接受长度控制仍由现有 Provider 决定
            body.insert("max_output_tokens".into(), value);
        }
    }
    // 同语义字段不在入口预判模型支持范围，交由既有 Provider 与上游校验
    for field in [
        "temperature",
        "top_p",
        "user",
        "safety_identifier",
        "service_tier",
        "prompt_cache_key",
        "prompt_cache_retention",
        "metadata",
        "prompt_cache_options",
        "moderation",
        "instructions",
        "include",
        "max_tool_calls",
        "truncation",
        "context_management",
    ] {
        if let Some(value) = optional(&mut chat, field) {
            body.insert(field.into(), value);
        }
    }
    if optional_bool(&mut chat, "logprobs", "logprobs")? == Some(true) {
        let mut include = body
            .remove("include")
            .map(|value| array(value, "include"))
            .transpose()?
            .unwrap_or_default();
        let logprobs = json!("message.output_text.logprobs");
        if !include.contains(&logprobs) {
            include.push(logprobs);
        }
        body.insert("include".into(), include.into());
        if let Some(value) = optional(&mut chat, "top_logprobs") {
            body.insert("top_logprobs".into(), value);
        }
    }
    Ok(body)
}

fn validate_options(chat: &Map<String, Value>) -> Result<(), RequestDecodeError> {
    for (field, value) in chat.iter().filter(|(_, value)| !value.is_null()) {
        let supported = match field.as_str() {
            "n" => value.as_u64() == Some(1),
            "store" | "background" => value == false,
            "functions" => value.as_array().is_some_and(Vec::is_empty),
            "stop" => value.as_array().is_some_and(Vec::is_empty),
            "frequency_penalty" | "presence_penalty" => value.as_f64() == Some(0.0),
            "logit_bias" => value.as_object().is_some_and(Map::is_empty),
            "modalities" => value == &json!(["text"]),
            "audio"
            | "function_call"
            | "input"
            | "previous_response_id"
            | "conversation"
            | "seed"
            | "prediction" => false,
            _ => true,
        };
        if !supported {
            return Err(unsupported(field));
        }
    }
    Ok(())
}

fn web_search_tool(value: Value) -> Result<Value, RequestDecodeError> {
    let mut options = object(value, "web_search_options")?;
    let mut tool = json!({"type": "web_search"});
    if let Some(size) = optional(&mut options, "search_context_size") {
        string(&size, "web_search_options.search_context_size", false)?;
        tool["search_context_size"] = size;
    }
    if let Some(location) = optional(&mut options, "user_location") {
        let mut location = object(location, "web_search_options.user_location")?;
        let path = "web_search_options.user_location.type";
        if required_string(&mut location, "type", path, false)? != "approximate" {
            return Err(unsupported(path));
        }
        let path = "web_search_options.user_location.approximate";
        let mut approximate = object(required(&mut location, "approximate", path)?, path)?;
        let mut flat = json!({"type": "approximate"});
        for field in ["city", "country", "region", "timezone"] {
            if let Some(value) = optional(&mut approximate, field) {
                string(&value, &format!("{path}.{field}"), true)?;
                flat[field] = value;
            }
        }
        tool["user_location"] = flat;
    }
    Ok(tool)
}

fn stream_options(value: Option<Value>, stream: bool) -> Result<bool, RequestDecodeError> {
    let Some(value) = value else {
        return Ok(false);
    };
    if !stream {
        return Err(invalid("stream_options"));
    }
    let mut options = object(value, "stream_options")?;
    let include_usage = optional_bool(
        &mut options,
        "include_usage",
        "stream_options.include_usage",
    )?
    .unwrap_or(false);
    if optional_bool(
        &mut options,
        "include_obfuscation",
        "stream_options.include_obfuscation",
    )? == Some(true)
    {
        // Chat 重编码会改变帧长度，不能声称继承上游流的长度混淆保证
        return Err(unsupported("stream_options.include_obfuscation"));
    }
    Ok(include_usage)
}

fn messages(value: Value) -> Result<Vec<Value>, RequestDecodeError> {
    let messages = array(value, "messages")?;
    if messages.is_empty() {
        return Err(RequestDecodeError::EmptyField {
            field: "messages".into(),
        });
    }
    let mut input = Vec::with_capacity(messages.len());
    let mut pending_calls = HashMap::new();
    let mut completed_calls = std::collections::HashSet::new();
    let mut current_batch = 0..0;
    for (index, value) in messages.into_iter().enumerate() {
        let path = format!("messages[{index}]");
        let mut message = object(value, &path)?;
        let role = required_string(&mut message, "role", &format!("{path}.role"), false)?;
        if !matches!(
            role.as_str(),
            "system" | "developer" | "user" | "assistant" | "tool"
        ) {
            return Err(unsupported(&format!("{path}.role")));
        }
        // Chat 的显示名称和明文推理历史没有对应的 Responses 输入语义
        for field in ["function_call", "audio"] {
            if optional(&mut message, field).is_some() {
                return Err(unsupported(&format!("{path}.{field}")));
            }
        }
        for (field, allowed_role, empty) in [
            ("tool_calls", "assistant", json!([])),
            ("refusal", "assistant", json!("")),
            ("tool_call_id", "tool", json!("")),
        ] {
            if role != allowed_role
                && message
                    .get(field)
                    .is_some_and(|value| !value.is_null() && value != &empty)
            {
                return Err(invalid(&format!("{path}.{field}")));
            }
        }
        if role == "tool" {
            let Some(mut item) = tool_output_identity(
                &message,
                &mut pending_calls,
                &mut current_batch,
                &input,
                &mut completed_calls,
            ) else {
                continue;
            };
            let content_path = format!("{path}.content");
            let content = required(&mut message, "content", &content_path)?;
            let content = serialized_tool_images(&content).unwrap_or(content);
            item["output"] = if content.is_string() {
                content
            } else {
                content_parts(content, &role, &content_path, false)?.into()
            };
            if let Some(name) = optional(&mut message, "name").filter(|name| name != "") {
                string(&name, &format!("{path}.name"), true)?;
                item["name"] = name;
            }
            input.push(item);
            continue;
        }

        let calls = optional(&mut message, "tool_calls")
            .map(|value| tool_calls(value, &format!("{path}.tool_calls")))
            .transpose()?
            .unwrap_or_default();
        let refusal = optional(&mut message, "refusal").filter(|v| v != "");
        let content =
            optional(&mut message, "content").filter(|v| !empty_history_content(&role, v));
        if content.is_none() && refusal.is_none() && calls.is_empty() {
            // 空占位不结束当前匿名结果批次。
            continue;
        }
        let is_assistant = role == "assistant";
        let mut parts = content
            .map(|value| content_parts(value, &role, &format!("{path}.content"), is_assistant))
            .transpose()?;
        if let Some(refusal) = refusal {
            parts
                .get_or_insert_with(Vec::new)
                .push(json!({"type": "refusal", "refusal": refusal}));
        }
        if let Some(parts) = parts {
            let mut item = json!({"type": "message", "role": role, "content": parts});
            if is_assistant {
                // assistant 历史采用输出消息合同，普通文本和 refusal 都不能编码成 input_text
                item["id"] = format!("msg_chat_{index}").into();
                item["status"] = "completed".into();
            }
            input.push(item);
        }
        current_batch = input.len()..input.len() + calls.len();
        for call in calls {
            if let Some(id) = call["call_id"].as_str() {
                completed_calls.remove(id);
                // 同一个 ID 同时有多个未完成调用时，结果无法安全归属
                pending_calls
                    .entry(id.to_owned())
                    .and_modify(|index| *index = None)
                    .or_insert(Some(input.len()));
            }
            input.push(call);
        }
    }
    if input.is_empty() {
        return Err(RequestDecodeError::EmptyField {
            field: "messages".into(),
        });
    }
    Ok(input)
}

fn tool_output_identity(
    message: &Map<String, Value>,
    pending_calls: &mut HashMap<String, Option<usize>>,
    current_batch: &mut Range<usize>,
    input: &[Value],
    completed_calls: &mut std::collections::HashSet<String>,
) -> Option<Value> {
    let call_id = message.get("tool_call_id").and_then(Value::as_str);
    // 具名独立输出有自己的身份，不占用当前批次的调用
    if call_id.is_none() && message.get("name").is_some_and(Value::is_string) {
        return Some(json!({"type": "function_call_output"}));
    }
    // 显式 ID 可以跨消息配对，匿名结果只消费紧邻批次中尚未配对的调用
    let id = call_id.or_else(|| {
        current_batch.find_map(|index| {
            let id = input[index]["call_id"].as_str()?;
            (pending_calls.get(id) == Some(&Some(index))).then_some(id)
        })
    })?;
    // 本地支持只携带显式结果的续接历史。已消费或重复的调用不能再配对。
    if !completed_calls.insert(id.to_owned()) {
        return None;
    }
    let Some(pending) = pending_calls.remove(id) else {
        return Some(json!({"type":"function_call_output","call_id":id}));
    };
    let index = pending?;
    let call = &input[index];
    let kind = if call["type"] == "custom_tool_call" {
        "custom_tool_call_output"
    } else {
        "function_call_output"
    };
    Some(json!({"type": kind, "call_id": call["call_id"]}))
}

fn content_parts(
    value: Value,
    role: &str,
    path: &str,
    is_assistant: bool,
) -> Result<Vec<Value>, RequestDecodeError> {
    let parts = match value {
        Value::String(text) => return Ok(vec![text_part(&text, is_assistant)]),
        Value::Array(parts) => parts,
        _ => return Err(invalid_type(path, "a string or an array")),
    };
    let mut result = Vec::with_capacity(parts.len());
    for (index, value) in parts
        .into_iter()
        .enumerate()
        .filter(|(_, part)| !empty_history_part(role, part))
    {
        let path = format!("{path}[{index}]");
        let mut part = object(value, &path)?;
        let kind = required_string(&mut part, "type", &format!("{path}.type"), false)?;
        let mut converted = match kind.as_str() {
            "text" | "input_text" | "output_text" => {
                text_part(block_text(part.get("text"), &path)?, is_assistant)
            }
            "image_url" if matches!(role, "user" | "tool") => image_part(
                required(&mut part, "image_url", &format!("{path}.image_url"))?,
                &format!("{path}.image_url"),
            )?,
            "file" if matches!(role, "user" | "tool") => {
                let file_path = format!("{path}.file");
                file_part(required(&mut part, "file", &file_path)?, &file_path)?
            }
            "input_audio" if matches!(role, "user" | "tool") => audio_part(&mut part, &path)?,
            "input_image" | "input_file" if matches!(role, "user" | "tool") => {
                part.insert("type".into(), kind.into());
                Value::Object(std::mem::take(&mut part))
            }
            "refusal" if role == "assistant" => json!({
                "type": "refusal",
                "refusal": required_string(&mut part, "refusal", &format!("{path}.refusal"), true)?,
            }),
            _ => return Err(unsupported(&format!("{path}.type"))),
        };
        if let Some(value) = optional(&mut part, "prompt_cache_breakpoint") {
            if is_assistant {
                return Err(unsupported(&format!("{path}.prompt_cache_breakpoint")));
            }
            converted["prompt_cache_breakpoint"] =
                object(value, &format!("{path}.prompt_cache_breakpoint"))?.into();
        }
        result.push(converted);
    }
    Ok(result)
}

fn text_part(text: &str, is_assistant: bool) -> Value {
    if is_assistant {
        json!({"type": "output_text", "text": text, "annotations": []})
    } else {
        json!({"type": "input_text", "text": text})
    }
}

fn file_part(value: Value, path: &str) -> Result<Value, RequestDecodeError> {
    let mut file = object(value, path)?;
    if !["file_id", "file_url", "file_data"]
        .iter()
        .any(|field| file.get(*field).is_some_and(|value| !value.is_null()))
    {
        return Err(invalid(path));
    }
    // 文件可用性、格式和组合由接收文件的上游判断，网关不下载或重编码
    file.insert("type".into(), "input_file".into());
    Ok(file.into())
}

fn audio_part(part: &mut Map<String, Value>, path: &str) -> Result<Value, RequestDecodeError> {
    if let Some(value) = optional(part, "input_audio") {
        let path = format!("{path}.input_audio");
        let mut audio = object(value, &path)?;
        let data = required_string(&mut audio, "data", &format!("{path}.data"), false)?;
        let format = required_string(&mut audio, "format", &format!("{path}.format"), false)?;
        let mime = if format == "mp3" { "mpeg" } else { &format };
        Ok(json!({"type":"input_audio", "audio_url":format!("data:audio/{mime};base64,{data}")}))
    } else {
        // Codex 使用 audio_url/file_id 引用，原生扩展保持其结构
        part.insert("type".into(), "input_audio".into());
        Ok(Value::Object(std::mem::take(part)))
    }
}

fn image_part(value: Value, path: &str) -> Result<Value, RequestDecodeError> {
    let mut image = object(value, path)?;
    let url = required_string(&mut image, "url", &format!("{path}.url"), false)?;
    let valid = url::Url::parse(&url).is_ok_and(|parsed| {
        matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some()
            || parsed.scheme() == "data"
                && url.starts_with("data:image/")
                && url
                    .split_once(";base64,")
                    .is_some_and(|(_, data)| !data.trim().is_empty())
    });
    if !valid {
        return Err(invalid(&format!("{path}.url")));
    }
    let mut converted = json!({"type": "input_image", "image_url": url});
    if let Some(detail) = optional(&mut image, "detail") {
        string(&detail, &format!("{path}.detail"), false)?;
        converted["detail"] = detail;
    }
    Ok(converted)
}

fn tool_calls(value: Value, path: &str) -> Result<Vec<Value>, RequestDecodeError> {
    array(value, path)?
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let path = format!("{path}[{index}]");
            let mut call = object(value, &path)?;
            let id = required_string(&mut call, "id", &format!("{path}.id"), false)?;
            let kind = required_string(&mut call, "type", &format!("{path}.type"), false)?;
            let (output_type, data_field) = match kind.as_str() {
                "function" => ("function_call", "arguments"),
                "custom" => ("custom_tool_call", "input"),
                _ => return Err(unsupported(&format!("{path}.type"))),
            };
            let nested_path = format!("{path}.{kind}");
            let mut nested = object(required(&mut call, &kind, &nested_path)?, &nested_path)?;
            let name = required_string(&mut nested, "name", &format!("{nested_path}.name"), false)?;
            let data = required_string(
                &mut nested,
                data_field,
                &format!("{nested_path}.{data_field}"),
                true,
            )?;
            Ok(json!({"type":output_type, "call_id":id, "name":name, data_field:data}))
        })
        .collect()
}

fn tools(value: Value) -> Result<Vec<Value>, RequestDecodeError> {
    array(value, "tools")?
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let path = format!("tools[{index}]");
            let mut tool = object(value, &path)?;
            let kind = required_string(&mut tool, "type", &format!("{path}.type"), false)?;
            if matches!(kind.as_str(), "function" | "custom") {
                if let Some(nested) = optional(&mut tool, &kind) {
                    tool = object(nested, &format!("{path}.{kind}"))?;
                }
                if kind == "function" && tool.get("strict").is_none_or(Value::is_null) {
                    // Chat 的缺省是宽松 schema，不能让 Responses 收紧参数合同
                    tool.insert("strict".into(), false.into());
                }
            }
            // hosted 工具采用原生 Responses 结构，支持范围由选中的 Provider 决定
            tool.insert("type".into(), kind.into());
            Ok(tool.into())
        })
        .collect()
}

fn tool_choice(value: Value, path: &str) -> Result<Value, RequestDecodeError> {
    if value.is_string() {
        return Ok(value);
    }
    let mut choice = object(value, path)?;
    let kind = required_string(&mut choice, "type", &format!("{path}.type"), false)?;
    if matches!(kind.as_str(), "function" | "custom") {
        if let Some(nested) = optional(&mut choice, &kind) {
            choice = object(nested, &format!("{path}.{kind}"))?;
        }
    } else if kind == "allowed_tools" {
        if let Some(nested) = optional(&mut choice, "allowed_tools") {
            choice = object(nested, &format!("{path}.allowed_tools"))?;
        }
        if let Some(value) = optional(&mut choice, "tools") {
            let mapped = array(value, &format!("{path}.tools"))?
                .into_iter()
                .enumerate()
                .map(|(index, value)| tool_choice(value, &format!("{path}.tools[{index}]")))
                .collect::<Result<Vec<_>, _>>()?;
            choice.insert("tools".into(), mapped.into());
        }
    }
    choice.insert("type".into(), kind.into());
    Ok(choice.into())
}

fn response_format(value: Value) -> Result<Value, RequestDecodeError> {
    let mut format = object(value, "response_format")?;
    let kind = required_string(&mut format, "type", "response_format.type", false)?;
    match kind.as_str() {
        "text" | "json_object" => Ok(json!({"type": kind})),
        "json_schema" => {
            let mut schema = object(
                required(&mut format, "json_schema", "response_format.json_schema")?,
                "response_format.json_schema",
            )?;
            let name = required_string(
                &mut schema,
                "name",
                "response_format.json_schema.name",
                false,
            )?;
            let definition = required(&mut schema, "schema", "response_format.json_schema.schema")?;
            if definition.is_null() {
                return Err(invalid("response_format.json_schema.schema"));
            }
            let mut converted = json!({"type": "json_schema", "name": name, "schema": definition});
            if let Some(strict) =
                optional_bool(&mut schema, "strict", "response_format.json_schema.strict")?
            {
                converted["strict"] = strict.into();
            }
            if let Some(description) = optional(&mut schema, "description") {
                string(
                    &description,
                    "response_format.json_schema.description",
                    true,
                )?;
                converted["description"] = description;
            }
            Ok(converted)
        }
        _ => {
            format.insert("type".into(), kind.into());
            Ok(format.into())
        }
    }
}

fn optional(object: &mut Map<String, Value>, key: &str) -> Option<Value> {
    object.remove(key).filter(|value| !value.is_null())
}

fn required(
    object: &mut Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Value, RequestDecodeError> {
    object
        .remove(key)
        .ok_or_else(|| RequestDecodeError::MissingField { field: path.into() })
}

fn object(value: Value, path: &str) -> Result<Map<String, Value>, RequestDecodeError> {
    match value {
        Value::Object(object) => Ok(object),
        _ => Err(invalid_type(path, "an object")),
    }
}

fn array(value: Value, path: &str) -> Result<Vec<Value>, RequestDecodeError> {
    match value {
        Value::Array(array) => Ok(array),
        _ => Err(invalid_type(path, "an array")),
    }
}

fn string<'a>(
    value: &'a Value,
    path: &str,
    allow_empty: bool,
) -> Result<&'a str, RequestDecodeError> {
    let value = value
        .as_str()
        .ok_or_else(|| invalid_type(path, "a string"))?;
    if !allow_empty && value.trim().is_empty() {
        return Err(RequestDecodeError::EmptyField { field: path.into() });
    }
    Ok(value)
}

fn required_string(
    object: &mut Map<String, Value>,
    key: &str,
    path: &str,
    allow_empty: bool,
) -> Result<String, RequestDecodeError> {
    let value = required(object, key, path)?;
    string(&value, path, allow_empty)?;
    match value {
        Value::String(value) => Ok(value),
        _ => Err(invalid_type(path, "a string")),
    }
}

fn optional_bool(
    object: &mut Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<bool>, RequestDecodeError> {
    optional(object, key)
        .map(|value| {
            value
                .as_bool()
                .ok_or_else(|| invalid_type(path, "a boolean"))
        })
        .transpose()
}

fn invalid_type(path: &str, expected: &'static str) -> RequestDecodeError {
    RequestDecodeError::InvalidType {
        field: path.into(),
        expected,
    }
}

fn invalid(path: &str) -> RequestDecodeError {
    RequestDecodeError::InvalidValue { field: path.into() }
}

fn unsupported(path: &str) -> RequestDecodeError {
    RequestDecodeError::UnsupportedField { field: path.into() }
}
