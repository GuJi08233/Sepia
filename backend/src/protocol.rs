mod anthropic;
mod decode_budget;
mod gemini;
mod model;
mod openai;
mod openai_responses;

use decode_budget::DecodeBudget;
pub(crate) use decode_budget::{DecodeError, LIMIT_MESSAGE, STREAM_INPUT_LIMIT};
use serde_json::Value;

pub use model::*;
pub(crate) use openai_responses::decode_persistent_response;

#[derive(Default)]
struct OpenAIState {
    calls: std::collections::BTreeMap<usize, openai::StreamCall>,
    retained_bytes: usize,
    finished: bool,
}

#[derive(Default)]
pub struct AnthropicState {
    blocks: std::collections::HashMap<usize, anthropic::Block>,
    input_tokens: u64,
    output_tokens: u64,
    cached_tokens: u64,
    cache_write_tokens: u64,
    finished: bool,
}

#[derive(Default)]
pub struct ResponsesState {
    calls: std::collections::BTreeMap<usize, openai_responses::FunctionCallState>,
    next_call: usize,
    // The upstream TextState validates per-segment snapshots. The set keeps
    // the decode budget bounded for each segment observed during the stream.
    text: openai_responses::TextState,
    text_segments_seen: std::collections::BTreeSet<(usize, usize)>,
    reasoning_seen: std::collections::BTreeSet<usize>,
    finished: bool,
    usage_seen: bool,
}

pub fn openai_tool_choice_for_anthropic(value: &str) -> Result<(ToolChoice, Vec<String>), String> {
    match value {
        "auto" => Ok((ToolChoice::Auto, Vec::new())),
        "none" => Ok((ToolChoice::None, Vec::new())),
        "required" | "any" => Ok((ToolChoice::Required, Vec::new())),
        _ => Err("invalid tool_choice".into()),
    }
}

pub fn decode_request(
    protocol: Protocol,
    value: Value,
    path_model: Option<&str>,
) -> Result<ChatRequest, String> {
    match protocol {
        Protocol::OpenAI => openai::decode_request(value, path_model),
        Protocol::Anthropic => anthropic::decode_request(value, path_model),
        Protocol::Gemini => gemini::decode_request(value, path_model),
        Protocol::OpenAIResponses => {
            Err("openai-responses is an outbound-only provider protocol".into())
        }
    }
}
pub fn encode_request(
    protocol: Protocol,
    request: &ChatRequest,
    model: &str,
) -> Result<Value, String> {
    match protocol {
        Protocol::OpenAI => openai::encode_request(request, model),
        Protocol::Anthropic => anthropic::encode_request(request, model),
        Protocol::Gemini => gemini::encode_request(request, model),
        Protocol::OpenAIResponses => openai_responses::encode_request(request, model),
    }
}
pub fn decode_response(protocol: Protocol, value: Value) -> Result<ChatResponse, String> {
    match protocol {
        Protocol::OpenAI => openai::decode_response(value),
        Protocol::Anthropic => anthropic::decode_response(value),
        Protocol::Gemini => gemini::decode_response(value),
        Protocol::OpenAIResponses => openai_responses::decode_response(value),
    }
}
pub fn encode_response(protocol: Protocol, response: &ChatResponse) -> Value {
    match protocol {
        Protocol::OpenAI => openai::encode_response(response),
        Protocol::Anthropic => anthropic::encode_response(response),
        Protocol::Gemini => gemini::encode_response(response),
        Protocol::OpenAIResponses => crate::responses::encode_response(response),
    }
}
/// Encodes a complete event sequence. Incremental callers must retain `SseEncoder`.
pub fn encode_sse(protocol: Protocol, events: &[StreamEvent]) -> String {
    SseEncoder::new(protocol).encode(events)
}

pub struct SseEncoder {
    protocol: Protocol,
    openai: openai::Encoder,
    gemini: gemini::Encoder,
    anthropic: anthropic::Encoder,
}

impl SseEncoder {
    pub fn new(protocol: Protocol) -> Self {
        Self {
            protocol,
            openai: openai::Encoder::default(),
            gemini: gemini::Encoder::default(),
            anthropic: anthropic::Encoder::default(),
        }
    }

    pub fn encode(&mut self, events: &[StreamEvent]) -> String {
        let protocol = self.protocol;
        let mapped = match protocol {
            Protocol::OpenAI => self.openai.encode(events),
            Protocol::Anthropic => self.anthropic.encode(events),
            Protocol::Gemini => self.gemini.encode(events),
            Protocol::OpenAIResponses => {
                return crate::responses::StreamEncoder::new(String::new(), String::new())
                    .encode(events);
            }
        };
        let mut output = mapped
            .into_iter()
            .map(|(name, value)| {
                format!(
                    "{}data: {}\n\n",
                    name.map(|name| format!("event: {name}\n"))
                        .unwrap_or_default(),
                    value
                )
            })
            .collect::<String>();
        if protocol == Protocol::OpenAI
            && events
                .iter()
                .any(|event| matches!(event, StreamEvent::Stop(_)))
        {
            output.push_str("data: [DONE]\n\n");
        }
        output
    }
}
pub fn decode_sse(protocol: Protocol, input: &str) -> Result<Vec<StreamEvent>, String> {
    SseDecoder::new(protocol).decode(input)
}

/// Streaming decoder whose state persists across individual upstream frames.
/// `decode_sse` resets its state per call and is only correct for whole inputs;
/// the relay reads one frame at a time and must keep this decoder alive for the
/// lifetime of the upstream stream.
#[derive(Default)]
pub struct SseDecoder {
    protocol: Protocol,
    budget: DecodeBudget,
    openai: OpenAIState,
    anthropic: AnthropicState,
    responses: ResponsesState,
    gemini_started: bool,
    gemini_had_tool_call: bool,
    gemini_next_tool_index: usize,
}

impl SseDecoder {
    pub fn new(protocol: Protocol) -> Self {
        Self {
            protocol,
            ..Self::default()
        }
    }
    pub fn decode(&mut self, frame: &str) -> Result<Vec<StreamEvent>, String> {
        self.decode_typed(frame).map_err(|error| match error {
            DecodeError::Limit => LIMIT_MESSAGE.to_owned(),
            DecodeError::Other(message) => message,
        })
    }

    pub(crate) fn bounded(&self) -> bool {
        matches!(
            self.protocol,
            Protocol::Anthropic | Protocol::OpenAIResponses
        )
    }

    pub(crate) fn decode_typed(&mut self, frame: &str) -> Result<Vec<StreamEvent>, DecodeError> {
        if self.budget.failed {
            return Err("upstream SSE decoder already failed".into());
        }
        let result = self.decode_blocks(frame);
        if result.is_err() && self.bounded() {
            self.budget.failed = true;
            self.budget.clear_active();
            self.anthropic = AnthropicState::default();
            self.responses = ResponsesState::default();
        }
        result
    }

    fn decode_blocks(&mut self, frame: &str) -> Result<Vec<StreamEvent>, DecodeError> {
        let bounded = self.bounded();
        if bounded {
            self.budget.input(frame.len())?;
            if frame.is_empty() {
                // FrameBuffer removes the separator even for an empty block.
                self.budget.frame()?;
                return Ok(Vec::new());
            }
        }
        let mut output = Vec::new();
        for block in frame.replace("\r\n", "\n").split_terminator("\n\n") {
            if bounded {
                self.budget.frame()?;
            }
            let data = block
                .lines()
                .filter_map(|line| {
                    if line == "data" {
                        Some("")
                    } else {
                        line.strip_prefix("data:")
                            .map(|value| value.strip_prefix(' ').unwrap_or(value))
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            let value: Value =
                serde_json::from_str(&data).map_err(|_| "invalid upstream SSE JSON".to_string())?;
            let root = object(&value)?;
            output.extend(match self.protocol {
                Protocol::OpenAI => openai::decode_sse(root, &mut self.openai)?,
                Protocol::Anthropic => {
                    anthropic::decode_sse(root, &mut self.anthropic, &mut self.budget)?
                }
                Protocol::Gemini => gemini::decode_sse(
                    value,
                    &mut self.gemini_started,
                    &mut self.gemini_had_tool_call,
                    &mut self.gemini_next_tool_index,
                )?,
                Protocol::OpenAIResponses => {
                    openai_responses::decode_sse(root, &mut self.responses, &mut self.budget)?
                }
            });
        }
        Ok(output)
    }
}
