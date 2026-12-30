use super::decode_budget::{DecodeBudget, DecodeError, index};
use super::model::*;
use serde_json::{Map, Value, json};

// Outbound-only codec: converts the shared ChatRequest/ChatResponse model to and
// from the OpenAI Responses wire format. Inbound Responses requests are handled
// by `crate::responses`, which normalizes them into OpenAI chat JSON first.

fn input_part(block: &ContentBlock) -> Result<Value, String> {
    match block {
        ContentBlock::Text(text) => Ok(json!({"type":"input_text","text":text})),
        ContentBlock::Image {
            url,
            data,
            media_type,
            file_id,
        } => {
            let mut part = json!({"type":"input_image"});
            let map = part.as_object_mut().unwrap();
            if let Some(file_id) = file_id {
                map.insert("file_id".into(), json!(file_id));
            } else {
                map.insert(
                    "image_url".into(),
                    json!(media_url(url.clone(), data.clone(), media_type)),
                );
            }
            Ok(part)
        }
        ContentBlock::Audio { data, media_type } => Ok(json!({
            "type":"input_audio",
            "input_audio":{"data":data,"format":media_type.strip_prefix("audio/").unwrap_or(media_type)}
        })),
        ContentBlock::File {
            url,
            data,
            media_type,
            filename,
            file_id,
        } => {
            let mut part = json!({"type":"input_file"});
            let map = part.as_object_mut().unwrap();
            if let Some(file_id) = file_id {
                map.insert("file_id".into(), json!(file_id));
            }
            if let Some(url) = url {
                map.insert("file_url".into(), json!(url));
            }
            if let Some(data) = data {
                let encoded = match media_type {
                    Some(media_type) => format!("data:{media_type};base64,{data}"),
                    None => data.clone(),
                };
                map.insert("file_data".into(), json!(encoded));
            }
            if let Some(filename) = filename {
                map.insert("filename".into(), json!(filename));
            }
            Ok(part)
        }
        ContentBlock::ToolCall { .. } | ContentBlock::ToolResult { .. } => {
            Err("tool items are encoded as standalone input items".into())
        }
        ContentBlock::AnthropicThinking(_) | ContentBlock::OpenAIReasoning(_) => {
            Err("reasoning must be encoded separately from Responses message content".into())
        }
    }
}

fn output_part(block: &ContentBlock) -> Result<Value, String> {
    match block {
        ContentBlock::Text(text) => Ok(json!({"type":"output_text","text":text})),
        _ => Err("unsupported_feature: assistant media output".into()),
    }
}

fn message_item(role: Role, parts: Vec<Value>) -> Value {
    json!({"type":"message","role":openai_role(role),"content":parts})
}

pub fn encode_request(request: &ChatRequest, model: &str) -> Result<Value, String> {
    if model.is_empty() {
        return Err("upstream model is required".into());
    }
    if !request.stop.is_empty() {
        return Err("unsupported_feature: stop sequences".into());
    }
    let mut input: Vec<Value> = Vec::new();
    let mut pending_text: Option<(Role, Vec<Value>)> = None;
    let flush = |pending: &mut Option<(Role, Vec<Value>)>, input: &mut Vec<Value>| {
        if let Some((role, parts)) = pending.take()
            && !parts.is_empty()
        {
            input.push(message_item(role, parts));
        }
    };
    for message in &request.messages {
        if let Some(item) = &message.responses_reasoning {
            flush(&mut pending_text, &mut input);
            input.push(item.clone());
            continue;
        }
        for block in &message.content {
            match block {
                ContentBlock::AnthropicThinking(_) => continue,
                ContentBlock::OpenAIReasoning(text) => {
                    flush(&mut pending_text, &mut input);
                    input.push(crate::responses::reasoning_item(None, text));
                }
                ContentBlock::ToolCall {
                    id,
                    name,
                    arguments,
                } => {
                    flush(&mut pending_text, &mut input);
                    input.push(json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments}));
                }
                ContentBlock::ToolResult {
                    call_id, content, ..
                } => {
                    flush(&mut pending_text, &mut input);
                    input.push(
                        json!({"type":"function_call_output","call_id":call_id,"output":content}),
                    );
                }
                _ => {
                    let role = if message.role == Role::Tool {
                        Role::User
                    } else {
                        message.role
                    };
                    let part = if role == Role::Assistant {
                        output_part(block)?
                    } else {
                        input_part(block)?
                    };
                    match &mut pending_text {
                        Some((pending_role, pending_parts)) if *pending_role == role => {
                            pending_parts.push(part);
                        }
                        _ => {
                            flush(&mut pending_text, &mut input);
                            pending_text = Some((role, vec![part]));
                        }
                    }
                }
            }
        }
    }
    flush(&mut pending_text, &mut input);
    let mut value = json!({"model":model,"input":input,"stream":request.stream,"store":false});
    let map = value.as_object_mut().unwrap();
    if let Some(system) = &request.system {
        map.insert("instructions".into(), json!(system));
    }
    if let Some(n) = request.max_tokens {
        map.insert("max_output_tokens".into(), n.into());
    }
    if let Some(n) = request.temperature {
        map.insert("temperature".into(), n.into());
    }
    if let Some(n) = request.top_p {
        map.insert("top_p".into(), n.into());
    }
    let tools = request.non_gemini_tools()
        .map(|tool| json!({"type":"function","name":tool.name,"description":tool.description,"parameters":tool.parameters}))
        .collect::<Vec<_>>();
    if !tools.is_empty() {
        map.insert("tools".into(), Value::Array(tools));
    }
    if let Some(mode) = request.non_gemini_tool_mode("required") {
        let choice = if request.allowed_tools.len() == 1 {
            json!({"type":"function","name":request.allowed_tools[0]})
        } else {
            json!(mode)
        };
        map.insert("tool_choice".into(), choice);
    }
    if let Some(effort) = request
        .passthrough
        .get("reasoning_effort")
        .filter(|value| !value.is_null())
    {
        map.insert("reasoning".into(), json!({"effort":effort}));
    }
    if let Some(summary) = request
        .passthrough
        .get("reasoning_summary")
        .filter(|value| !value.is_null())
    {
        map.entry("reasoning")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .unwrap()
            .insert("summary".into(), summary.clone());
    }
    for (key, value) in &request.passthrough {
        if matches!(
            key.as_str(),
            "messages"
                | "max_tokens"
                | "reasoning"
                | "reasoning_effort"
                | "reasoning_summary"
                | "stream_options"
                | "store"
        ) {
            continue;
        }
        map.insert(key.clone(), value.clone());
    }
    Ok(value)
}

fn output_items(root: &Map<String, Value>, persistent: bool) -> Result<Vec<ContentBlock>, String> {
    let mut content = Vec::new();
    for value in root
        .get("output")
        .and_then(Value::as_array)
        .ok_or("missing response output")?
    {
        let item = object(value)?;
        match item.get("type").and_then(Value::as_str) {
            Some("message") => {
                for part in item
                    .get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let part = object(part)?;
                    match part.get("type").and_then(Value::as_str) {
                        Some("output_text") => {
                            content.push(ContentBlock::Text(text(part.get("text"))?));
                        }
                        Some("refusal") => {
                            content.push(ContentBlock::Text(text(part.get("refusal"))?));
                        }
                        kind => {
                            return Err(format!(
                                "unsupported_feature: output content {}",
                                kind.unwrap_or("unknown")
                            ));
                        }
                    }
                }
            }
            Some("function_call") => {
                content.push(ContentBlock::ToolCall {
                    id: text(item.get("call_id"))?,
                    name: text(item.get("name"))?,
                    arguments: item
                        .get("arguments")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .into(),
                });
            }
            Some("reasoning") => {
                if let Some(text) = super::openai::reasoning_item_text(value) {
                    content.push(ContentBlock::OpenAIReasoning(text));
                }
            }
            _ if persistent => {} // Native output is kept verbatim for Responses clients.
            kind => {
                return Err(format!(
                    "unsupported_feature: output item {}",
                    kind.unwrap_or("unknown")
                ));
            }
        }
    }
    Ok(content)
}

fn response_finish(root: &Map<String, Value>, has_tool_call: bool) -> FinishReason {
    match root.get("status").and_then(Value::as_str) {
        Some("incomplete") => match root
            .get("incomplete_details")
            .and_then(|details| details.get("reason"))
            .and_then(Value::as_str)
        {
            Some("max_output_tokens" | "reasoning_deadline_exceeded") => FinishReason::Length,
            Some("content_filter") => FinishReason::ContentFilter,
            _ => FinishReason::Other,
        },
        Some("failed") | Some("cancelled") => FinishReason::Other,
        _ if has_tool_call => FinishReason::ToolUse,
        _ => FinishReason::Stop,
    }
}

pub fn decode_response(value: Value) -> Result<ChatResponse, String> {
    decode(value, false)
}

pub(crate) fn decode_persistent_response(value: Value) -> Result<ChatResponse, String> {
    decode(value, true)
}

fn decode(mut value: Value, persistent: bool) -> Result<ChatResponse, String> {
    let root = object(&value)?;
    if matches!(
        root.get("status").and_then(Value::as_str),
        Some("queued") | Some("in_progress")
    ) {
        return Err("upstream response is not complete".into());
    }
    let content = output_items(root, persistent)?;
    let has_tool_call = content
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolCall { .. }));
    let (input_tokens, output_tokens) = usage(root, "input_tokens", "output_tokens")?;
    let mut response = ChatResponse::from_content(
        root.get("id").and_then(Value::as_str).unwrap_or("").into(),
        root.get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .into(),
        content,
        response_finish(root, has_tool_call),
        input_tokens,
        output_tokens,
    );
    if let Some(usage) = root.get("usage") {
        (
            response.cached_tokens,
            response.cache_write_tokens,
            response.reasoning_tokens,
        ) = usage_details(usage)?;
    }
    validate_usage(
        response.input_tokens,
        response.output_tokens,
        response.cached_tokens,
        response.cache_write_tokens,
        response.reasoning_tokens,
    )?;
    if persistent {
        response.native_incomplete_reason = value
            .pointer("/incomplete_details/reason")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Value::Array(items) = value["output"].take() {
            response.native_responses_output = Some(items);
        }
    }
    Ok(response)
}

#[derive(Default)]
pub(super) struct FunctionCallState {
    index: Option<usize>,
    // Buffered until the start, then the emitted prefix until a snapshot arrives.
    arguments: String,
    arguments_complete: bool,
    ended: bool,
}

fn call_at<'a>(
    state: &'a mut super::ResponsesState,
    output_index: usize,
    budget: &mut DecodeBudget,
) -> Result<&'a mut FunctionCallState, DecodeError> {
    use std::collections::btree_map::Entry;
    Ok(match state.calls.entry(output_index) {
        Entry::Occupied(call) => call.into_mut(),
        Entry::Vacant(slot) => {
            budget.replace(None, Some(0))?;
            slot.insert(FunctionCallState::default())
        }
    })
}

fn mark_seen<T: Ord>(
    seen: &mut std::collections::BTreeSet<T>,
    index: T,
    budget: &mut DecodeBudget,
) -> Result<bool, DecodeError> {
    if seen.contains(&index) {
        return Ok(false);
    }
    budget.replace(None, Some(0))?;
    Ok(seen.insert(index))
}

impl FunctionCallState {
    fn take_arguments(&mut self, budget: &mut DecodeBudget) -> Result<String, DecodeError> {
        budget.resize(self.arguments.capacity(), 0)?;
        Ok(std::mem::take(&mut self.arguments))
    }

    fn finish_arguments(
        &mut self,
        source: &Map<String, Value>,
        output: &mut Vec<StreamEvent>,
        budget: &mut DecodeBudget,
    ) -> Result<(), DecodeError> {
        let Some(snapshot) = source.get("arguments").and_then(Value::as_str) else {
            return Ok(());
        };
        if self.arguments_complete || snapshot.is_empty() {
            return Ok(());
        }
        budget.item(snapshot.len())?;
        self.arguments_complete = true;
        let Some(index) = self.index else {
            // Nothing was emitted yet, so the snapshot replaces all buffered deltas.
            budget.resize(self.arguments.capacity(), snapshot.len())?;
            self.arguments = snapshot.into();
            return Ok(());
        };
        let prefix = self.take_arguments(budget)?;
        if let Some(suffix) = snapshot.strip_prefix(&prefix)
            && !suffix.is_empty()
        {
            output.push(StreamEvent::ToolCallDelta {
                index,
                arguments: suffix.into(),
            });
        }
        Ok(())
    }
}

fn terminal(
    state: &mut super::ResponsesState,
    response: &Value,
    reason: FinishReason,
) -> Result<Vec<StreamEvent>, String> {
    let mut output = Vec::new();
    if !state.usage_seen
        && let Some(usage) = response.get("usage").filter(|usage| !usage.is_null())
    {
        state.usage_seen = true;
        if !usage.is_object() {
            return Err("usage must be a JSON object".into());
        }
        let (cached_tokens, cache_write_tokens, reasoning_tokens) = usage_details(usage)?;
        let input_tokens = usage_token(usage, "input_tokens")?;
        let output_tokens = usage_token(usage, "output_tokens")?;
        validate_usage(
            input_tokens,
            output_tokens,
            cached_tokens,
            cache_write_tokens,
            reasoning_tokens,
        )?;
        output.push(StreamEvent::Usage {
            input_tokens,
            output_tokens,
            cached_tokens,
            cache_write_tokens,
            reasoning_tokens,
        });
    }
    if !state.finished {
        state.finished = true;
        state.calls = Default::default();
        state.text = TextState::default();
        state.text_segments_seen = Default::default();
        state.reasoning_seen = Default::default();
        output.push(StreamEvent::Stop(reason));
    }
    Ok(output)
}

// Part indices are local to a Responses output item. Retain only unfinished
// prefixes, but keep a bounded tombstone for each completed part until the terminal event.
const MAX_TEXT_PARTS: usize = 4096;
type PartIndex = (usize, usize);

#[derive(Default)]
pub(super) struct TextState {
    parts: std::collections::BTreeMap<PartIndex, TextPart>,
    prefix_bytes: usize,
}

enum TextPart {
    Streaming(String),
    Done,
}

impl TextState {
    fn part(&mut self, index: PartIndex) -> Result<&mut TextPart, String> {
        if self.parts.len() >= MAX_TEXT_PARTS && !self.parts.contains_key(&index) {
            return Err("upstream Responses text part count exceeds limit".into());
        }
        Ok(self
            .parts
            .entry(index)
            .or_insert_with(|| TextPart::Streaming(String::new())))
    }

    fn delta(
        &mut self,
        index: PartIndex,
        delta: String,
        output: &mut Vec<StreamEvent>,
    ) -> Result<(), String> {
        if delta.is_empty() {
            return Ok(());
        }
        let available = crate::stream_capture::RESPONSE_LIMIT - self.prefix_bytes;
        if let TextPart::Streaming(prefix) = self.part(index)? {
            if delta.len() > available {
                return Err("upstream Responses text prefixes exceed 16 MiB limit".into());
            }
            prefix.push_str(&delta);
            self.prefix_bytes += delta.len();
            output.push(StreamEvent::Delta(delta));
        }
        Ok(())
    }

    fn finish(
        &mut self,
        index: PartIndex,
        text: Option<&Value>,
        output: &mut Vec<StreamEvent>,
    ) -> Result<(), String> {
        let part = self.part(index)?;
        let TextPart::Streaming(prefix) = part else {
            return Ok(());
        };
        let full = text
            .and_then(Value::as_str)
            .ok_or("Responses output_text snapshot must be a string")?;
        let suffix = full
            .strip_prefix(prefix.as_str())
            .ok_or("conflicting Responses output_text snapshot")?;
        if !suffix.is_empty() {
            output.push(StreamEvent::Delta(suffix.to_owned()));
        }
        let bytes = prefix.len();
        *part = TextPart::Done;
        self.prefix_bytes -= bytes;
        Ok(())
    }
}

fn event_index(root: &Map<String, Value>, key: &str) -> Result<usize, String> {
    usize::try_from(optional_u64(root, key)?.unwrap_or(0))
        .map_err(|_| format!("invalid Responses {key}"))
}

pub(super) fn decode_sse(
    root: &Map<String, Value>,
    state: &mut super::ResponsesState,
    budget: &mut DecodeBudget,
) -> Result<Vec<StreamEvent>, DecodeError> {
    let mut output = Vec::new();
    let kind = root.get("type").and_then(Value::as_str);
    if state.finished && !matches!(kind, Some("response.completed" | "response.incomplete")) {
        return Ok(output);
    }
    let output_index = index(root.get("output_index"))?;
    match kind {
        Some("response.created") | Some("response.in_progress") => {
            let response = root.get("response").ok_or("missing response")?;
            output.push(StreamEvent::Start {
                id: response
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .into(),
                model: response
                    .get("model")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .into(),
            });
        }
        Some("response.output_item.added") | Some("response.output_item.done") => {
            let value = root.get("item");
            let is_message = value.is_some_and(|item| item["type"] == "message");
            if is_message && state.finished {
                return Ok(output);
            }
            let output_index = event_index(root, "output_index")?;
            let value = value.ok_or("missing output item")?;
            let item = object(value)?;
            let done = root["type"] == "response.output_item.done";
            if is_message
                && done
                && let Some(content) = item.get("content")
            {
                let parts = content
                    .as_array()
                    .ok_or("Responses message content must be an array")?;
                for (content_index, part) in parts.iter().enumerate() {
                    if part.get("type").and_then(Value::as_str) == Some("output_text") {
                        state.text.finish(
                            (output_index, content_index),
                            part.get("text"),
                            &mut output,
                        )?;
                    }
                }
            }
            if done
                && !state.reasoning_seen.contains(&output_index)
                && let Some(text) = super::openai::reasoning_item_text(value)
            {
                mark_seen(&mut state.reasoning_seen, output_index, budget)?;
                output.push(StreamEvent::Content(ContentBlock::OpenAIReasoning(text)));
            }
            if item.get("type").and_then(Value::as_str) == Some("function_call") {
                let next = state.next_call;
                let call = call_at(state, output_index, budget)?;
                if call.ended {
                    return Ok(output);
                }
                if done {
                    call.finish_arguments(item, &mut output, budget)?;
                }
                // A final item can also be the first frame identifying the call.
                let started = call.index.is_none();
                let index = *call.index.get_or_insert(next);
                if started {
                    output.push(StreamEvent::ToolCallStart {
                        index,
                        id: item
                            .get("call_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .into(),
                        name: item
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .into(),
                    });
                    if !call.arguments.is_empty() {
                        let arguments = if call.arguments_complete {
                            call.take_arguments(budget)?
                        } else {
                            call.arguments.clone()
                        };
                        output.push(StreamEvent::ToolCallDelta { index, arguments });
                    }
                }
                if done {
                    if !call.arguments_complete {
                        call.take_arguments(budget)?;
                    }
                    call.arguments_complete = true;
                    call.ended = true;
                    output.push(StreamEvent::ToolCallEnd { index });
                }
                if started {
                    state.next_call = next.checked_add(1).ok_or(DecodeError::Limit)?;
                }
            }
        }
        Some("response.output_text.delta") => {
            let segment = (output_index, index(root.get("content_index"))?);
            let delta = text(root.get("delta"))?;
            if !delta.is_empty() {
                mark_seen(&mut state.text_segments_seen, segment, budget)?;
            }
            state.text.delta(segment, delta, &mut output)?;
        }
        Some("response.output_text.done") => {
            let segment = (output_index, index(root.get("content_index"))?);
            mark_seen(&mut state.text_segments_seen, segment, budget)?;
            state.text.finish(segment, root.get("text"), &mut output)?;
        }
        Some("response.reasoning_text.delta") => {
            let output_index = event_index(root, "output_index")?;
            let delta = text(root.get("delta"))?;
            if !delta.is_empty() {
                mark_seen(&mut state.reasoning_seen, output_index, budget)?;
                output.push(StreamEvent::Content(ContentBlock::OpenAIReasoning(delta)));
            }
        }
        Some("response.reasoning_text.done") => {
            let output_index = event_index(root, "output_index")?;
            if !state.reasoning_seen.contains(&output_index)
                && let Some(full) = root.get("text").and_then(Value::as_str)
                && !full.is_empty()
            {
                mark_seen(&mut state.reasoning_seen, output_index, budget)?;
                output.push(StreamEvent::Content(ContentBlock::OpenAIReasoning(
                    full.into(),
                )));
            }
        }
        Some("response.function_call_arguments.delta") => {
            let arguments = root
                .get("delta")
                .and_then(Value::as_str)
                .ok_or("text content is required")?;
            if !arguments.is_empty() {
                let call = call_at(state, output_index, budget)?;
                if !call.arguments_complete {
                    budget.append(&mut call.arguments, arguments, 0)?;
                    if let Some(index) = call.index {
                        output.push(StreamEvent::ToolCallDelta {
                            index,
                            arguments: arguments.into(),
                        });
                    }
                }
            }
        }
        Some("response.function_call_arguments.done") => {
            call_at(state, output_index, budget)?.finish_arguments(root, &mut output, budget)?;
        }
        Some("response.completed") => {
            let response = root.get("response").ok_or("missing response")?;
            let has_tool_call = state.next_call > 0
                || response
                    .get("output")
                    .and_then(Value::as_array)
                    .is_some_and(|items| {
                        items.iter().any(|item| {
                            item.get("type").and_then(Value::as_str) == Some("function_call")
                        })
                    });
            let reason = response_finish(object(response)?, has_tool_call);
            output.extend(terminal(state, response, reason)?);
        }
        Some("response.incomplete") => {
            let response = root.get("response").ok_or("missing response")?;
            let reason = response_finish(object(response)?, false);
            output.extend(terminal(state, response, reason)?);
        }
        Some("response.failed") | Some("error") => return Err("upstream stream error".into()),
        _ => {}
    }
    if state.finished {
        budget.clear_active();
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn responses_terminal_releases_unfinished_text_and_ignores_late_frames() {
        for (status, reason) in [
            ("completed", FinishReason::Stop),
            ("incomplete", FinishReason::Length),
        ] {
            let mut state = crate::protocol::ResponsesState::default();
            let mut budget = DecodeBudget::default();
            let chunk = "甲".repeat(128 * 1024);
            for index in 0..3 {
                let event = json!({"type":"response.output_text.delta",
                    "output_index":index,"delta":chunk});
                assert_eq!(
                    decode_sse(event.as_object().unwrap(), &mut state, &mut budget).unwrap(),
                    [StreamEvent::Delta(chunk.clone())]
                );
            }
            assert_eq!(state.text.prefix_bytes, 3 * chunk.len());
            assert_eq!(state.text.parts.len(), 3);

            let mut terminal = json!({"type":format!("response.{status}"),"response":{
                "status":status,"usage":{"input_tokens":7,"output_tokens":4}
            }});
            if status == "incomplete" {
                terminal["response"]["incomplete_details"] = json!({"reason":"max_output_tokens"});
            }
            assert_eq!(
                decode_sse(terminal.as_object().unwrap(), &mut state, &mut budget).unwrap(),
                [
                    StreamEvent::Usage {
                        input_tokens: 7,
                        output_tokens: 4,
                        cached_tokens: 0,
                        cache_write_tokens: 0,
                        reasoning_tokens: 0,
                    },
                    StreamEvent::Stop(reason),
                ]
            );
            assert_eq!(state.text.prefix_bytes, 0);
            assert!(state.text.parts.is_empty());
            for late in [
                json!({"type":"response.output_text.delta","delta":"late"}),
                json!({"type":"response.output_text.done","text":"late"}),
                json!({"type":"response.output_item.done","item":{"type":"message",
                    "content":[{"type":"output_text","text":"late"}]}}),
                terminal,
            ] {
                assert!(
                    decode_sse(late.as_object().unwrap(), &mut state, &mut budget)
                        .unwrap()
                        .is_empty()
                );
            }
        }
    }

    #[test]
    fn encodes_inbound_chat_reasoning_effort_as_responses_reasoning() {
        let request = crate::protocol::decode_request(
            Protocol::OpenAI,
            json!({
                "model":"chat",
                "messages":[{"role":"user","content":"Think"}],
                "reasoning_effort":"high"
            }),
            None,
        )
        .unwrap();

        let body = encode_request(&request, "upstream-model").unwrap();

        assert_eq!(body["reasoning"]["effort"], "high");
        assert_eq!(
            body.get("reasoning_effort"),
            None,
            "chat-only effort must not leak into the Responses upstream body"
        );
    }
}
