//! Accounting for one stateful upstream SSE decoder, independent of replay.
use serde_json::Value;

pub(crate) const STREAM_INPUT_LIMIT: usize = 64 * 1024 * 1024;
pub(super) const ENTRY_BYTES: usize = 128;
pub(crate) const LIMIT_MESSAGE: &str = "upstream stream decode budget exceeded";

#[derive(Debug)]
pub(crate) enum DecodeError {
    Limit,
    Other(String),
}

impl From<String> for DecodeError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for DecodeError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

pub(super) struct Limits {
    pub item: usize,
    pub retained: usize,
    pub entries: usize,
    pub frames: usize,
    pub input: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            item: 2 * 1024 * 1024,
            retained: 16 * 1024 * 1024,
            entries: 4096,
            frames: 100_000,
            input: STREAM_INPUT_LIMIT,
        }
    }
}

#[derive(Default)]
pub(super) struct DecodeBudget {
    pub limits: Limits,
    pub retained: usize,
    pub entries: usize,
    frames: usize,
    input: usize,
    pub failed: bool,
}

pub(super) fn index(value: Option<&Value>) -> Result<usize, DecodeError> {
    let Some(value) = value else { return Ok(0) };
    let n = value.as_u64().ok_or(DecodeError::Limit)?;
    usize::try_from(n).map_err(|_| DecodeError::Limit)
}

fn add(current: usize, n: usize, limit: usize) -> Result<usize, DecodeError> {
    current
        .checked_add(n)
        .filter(|&sum| sum <= limit)
        .ok_or(DecodeError::Limit)
}

impl DecodeBudget {
    pub fn input(&mut self, n: usize) -> Result<(), DecodeError> {
        self.input = add(self.input, n, self.limits.input)?;
        Ok(())
    }

    pub fn frame(&mut self) -> Result<(), DecodeError> {
        self.frames = add(self.frames, 1, self.limits.frames)?;
        Ok(())
    }

    pub fn item(&self, n: usize) -> Result<(), DecodeError> {
        if n > self.limits.item {
            return Err(DecodeError::Limit);
        }
        Ok(())
    }

    // An empty entry still occupies a map or set node. Check both counters
    // before changing either, including replacement at the same index.
    pub fn replace(&mut self, old: Option<usize>, new: Option<usize>) -> Result<(), DecodeError> {
        let count = self
            .entries
            .checked_sub(usize::from(old.is_some()))
            .ok_or(DecodeError::Limit)?;
        let count = add(count, usize::from(new.is_some()), self.limits.entries)?;
        let cost = |size: Option<usize>| match size {
            Some(bytes) => add(bytes, ENTRY_BYTES, self.limits.retained),
            None => Ok(0),
        };
        self.resize(cost(old)?, cost(new)?)?;
        self.entries = count;
        Ok(())
    }

    pub fn resize(&mut self, old: usize, new: usize) -> Result<(), DecodeError> {
        let base = self.retained.checked_sub(old).ok_or(DecodeError::Limit)?;
        self.retained = add(base, new, self.limits.retained)?;
        Ok(())
    }

    // Reserve geometrically where possible, charging capacity, not just length.
    // Near either boundary use only the space remaining for this string.
    pub fn append(
        &mut self,
        text: &mut String,
        delta: &str,
        other: usize,
    ) -> Result<(), DecodeError> {
        let required = add(text.len(), delta.len(), self.limits.item)?;
        let cap = self
            .limits
            .item
            .checked_sub(other)
            .ok_or(DecodeError::Limit)?;
        let old = text.capacity();
        let available = self
            .limits
            .retained
            .checked_sub(self.retained)
            .ok_or(DecodeError::Limit)?;
        let max = cap.min(old.checked_add(available).ok_or(DecodeError::Limit)?);
        if required > max {
            return Err(DecodeError::Limit);
        }
        if required > old {
            let target = required.max(old.saturating_mul(2).min(max));
            self.resize(old, target)?;
            text.reserve_exact(target - text.len());
            self.resize(target, text.capacity())?;
        }
        text.push_str(delta);
        Ok(())
    }

    pub fn clear_active(&mut self) {
        self.entries = 0;
        self.retained = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Protocol, SseDecoder, StreamEvent};

    const DELTA: &str = r#"data: {"type":"response.function_call_arguments.delta","delta":"ab"}"#;
    const DONE: &str =
        r#"data: {"type":"response.function_call_arguments.done","arguments":"abc"}"#;
    const START: &str = r#"data: {"type":"content_block_start","content_block":{"type":"thinking","extra":{"items":[null,1]}}}"#;
    const ARGUMENT_DELTA: &str = r#"data: {"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"x"}}"#;
    const BLOCK_STOP: &str = r#"data: {"type":"content_block_stop"}"#;

    fn expect_limit(decoder: &mut SseDecoder, frame: &str) {
        assert!(matches!(
            decoder.decode_typed(frame),
            Err(DecodeError::Limit)
        ));
        assert!(decoder.budget.failed);
        assert_eq!((decoder.budget.entries, decoder.budget.retained), (0, 0));
        assert!(decoder.responses.calls.is_empty());
        assert!(decoder.responses.text_segments_seen.is_empty());
        assert!(decoder.anthropic.blocks.is_empty());
        assert!(decoder.decode(": closed").is_err());
    }

    #[test]
    fn counts_sse_blocks_and_input_even_without_output() {
        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        decoder.budget.limits.frames = 3;
        decoder.decode(": a\r\n\r\n: b\r\n\r\n").unwrap();
        decoder.decode("").unwrap();
        expect_limit(&mut decoder, ": c");

        let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
        decoder.budget.limits.input = 4;
        decoder.decode(":a").unwrap();
        decoder.decode(":b").unwrap();
        expect_limit(&mut decoder, ":");
    }

    #[test]
    fn decoder_limits_each_resource() {
        let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
        decoder.budget.limits.item = 2;
        decoder.decode(DELTA).unwrap();
        expect_limit(&mut decoder, DONE);

        let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
        decoder.budget.limits.retained = 2 * ENTRY_BYTES + 4;
        decoder.decode(DELTA).unwrap();
        decoder.decode(r#"data: {"type":"response.function_call_arguments.delta","output_index":1,"delta":"ab"}"#).unwrap();
        expect_limit(
            &mut decoder,
            r#"data: {"type":"response.function_call_arguments.delta","delta":"x"}"#,
        );

        let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
        decoder.budget.limits.entries = 2;
        for _ in 0..2 {
            decoder
                .decode(r#"data: {"type":"response.output_text.delta","delta":"x"}"#)
                .unwrap();
            decoder
                .decode(r#"data: {"type":"response.reasoning_text.delta","delta":"x"}"#)
                .unwrap();
        }
        expect_limit(
            &mut decoder,
            r#"data: {"type":"response.function_call_arguments.done","arguments":""}"#,
        );
        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        expect_limit(
            &mut decoder,
            r#"data: {"type":"content_block_stop","index":-1}"#,
        );
        assert_eq!(
            index(Some(&Value::from(u64::MAX))).is_ok(),
            usize::BITS == 64
        );
    }

    #[test]
    fn responses_text_is_deduplicated_and_charged_per_segment() {
        let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
        decoder.budget.limits.entries = 3;
        let delta = r#"data: {"type":"response.output_text.delta","output_index":3,"delta":"a"}"#;
        let first = r#"data: {"type":"response.output_text.done","output_index":3,"content_index":0,"text":"a"}"#;
        let second = r#"data: {"type":"response.output_text.done","output_index":3,"content_index":1,"text":"b"}"#;
        assert_eq!(
            decoder.decode(delta).unwrap(),
            vec![StreamEvent::Delta("a".into())]
        );
        assert!(decoder.decode(first).unwrap().is_empty());
        assert_eq!(
            decoder.decode(second).unwrap(),
            vec![StreamEvent::Delta("b".into())]
        );
        assert!(decoder.decode(second).unwrap().is_empty());
        let next = r#"data: {"type":"response.output_text.done","output_index":4,"content_index":0,"text":"c"}"#;
        assert_eq!(
            decoder.decode(next).unwrap(),
            vec![StreamEvent::Delta("c".into())]
        );
        assert_eq!(
            (decoder.budget.entries, decoder.budget.retained),
            (3, 3 * ENTRY_BYTES)
        );
        expect_limit(
            &mut decoder,
            r#"data: {"type":"response.output_text.delta","output_index":4,"content_index":1,"delta":"d"}"#,
        );
    }

    #[test]
    fn responses_text_checks_content_indices() {
        for frame in [
            r#"data: {"type":"response.output_text.delta","content_index":-1,"delta":"a"}"#,
            r#"data: {"type":"response.output_text.done","content_index":"1","text":"b"}"#,
        ] {
            expect_limit(&mut SseDecoder::new(Protocol::OpenAIResponses), frame);
        }
    }

    #[test]
    fn snapshot_and_block_replacement_release_active_storage() {
        let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
        decoder.budget.limits.retained = ENTRY_BYTES + 3;
        decoder.decode(DELTA).unwrap();
        decoder.decode(DONE).unwrap();
        decoder.decode(DONE).unwrap();
        assert_eq!(decoder.budget.retained, ENTRY_BYTES + 3);
        decoder
            .decode(r#"data: {"type":"response.output_item.done","item":{"type":"function_call"}}"#)
            .unwrap();
        assert_eq!(decoder.budget.retained, ENTRY_BYTES);
        decoder
            .decode(r#"data: {"type":"response.completed","response":{}}"#)
            .unwrap();
        assert!(decoder.decode(DELTA).unwrap().is_empty());
        assert_eq!((decoder.budget.entries, decoder.budget.retained), (0, 0));

        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        decoder.budget.limits.entries = 1;
        decoder.decode(START).unwrap();
        let total = decoder.budget.retained;
        assert!(total > ENTRY_BYTES + 64 * 4);
        decoder.budget.limits.retained = total;
        decoder.decode(START).unwrap();
        decoder
            .decode(r#"data: {"type":"content_block_start","content_block":{"type":"text"}}"#)
            .unwrap();
        assert_eq!(decoder.budget.retained, ENTRY_BYTES);
        decoder.decode(START).unwrap();
        for _ in 0..2 {
            decoder.decode(BLOCK_STOP).unwrap();
        }
        assert_eq!((decoder.budget.entries, decoder.budget.retained), (0, 0));
        decoder.decode(START).unwrap();
        decoder.decode(r#"data: {"type":"message_stop"}"#).unwrap();
        assert_eq!((decoder.budget.entries, decoder.budget.retained), (0, 0));
    }

    #[test]
    fn orphan_tool_arguments_stay_charged_until_message_end() {
        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        assert_eq!(
            decoder.decode(ARGUMENT_DELTA).unwrap(),
            vec![StreamEvent::ToolCallDelta {
                index: 0,
                arguments: "x".into()
            }]
        );
        assert_eq!(
            (decoder.budget.entries, decoder.budget.retained),
            (1, ENTRY_BYTES)
        );
        assert!(decoder.decode(BLOCK_STOP).unwrap().is_empty());
        assert_eq!(
            (decoder.budget.entries, decoder.budget.retained),
            (1, ENTRY_BYTES)
        );
        decoder.decode(r#"data: {"type":"message_stop"}"#).unwrap();
        assert!(decoder.anthropic.blocks.is_empty());
        assert_eq!((decoder.budget.entries, decoder.budget.retained), (0, 0));
    }

    #[test]
    fn tool_arguments_share_one_limit_across_block_stops() {
        let start = r#"data: {"type":"content_block_start","content_block":{"type":"tool_use","id":"call","name":"lookup"}}"#;
        // Split two bytes across the first stop in every possible way.
        for before_stop in 0..=2 {
            let mut decoder = SseDecoder::new(Protocol::Anthropic);
            decoder.budget.limits.item = 2;
            decoder.budget.limits.entries = 1;
            decoder.decode(start).unwrap();
            for _ in 0..before_stop {
                decoder.decode(ARGUMENT_DELTA).unwrap();
            }
            assert_eq!(
                decoder.decode(BLOCK_STOP).unwrap(),
                vec![StreamEvent::ToolCallEnd { index: 0 }]
            );
            for _ in before_stop..2 {
                decoder.decode(ARGUMENT_DELTA).unwrap();
            }
            assert!(decoder.decode(BLOCK_STOP).unwrap().is_empty());
            expect_limit(&mut decoder, ARGUMENT_DELTA);
        }
    }

    #[test]
    fn replacing_a_block_keeps_its_argument_count() {
        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        decoder.budget.limits.entries = 1;
        decoder.decode(ARGUMENT_DELTA).unwrap();
        decoder.decode(START).unwrap();
        decoder.decode(BLOCK_STOP).unwrap();
        assert_eq!(
            (decoder.budget.entries, decoder.budget.retained),
            (1, ENTRY_BYTES)
        );
        decoder.budget.limits.item = 1;
        expect_limit(&mut decoder, ARGUMENT_DELTA);
    }

    #[test]
    fn orphan_tool_arguments_check_first_delta_and_each_new_index() {
        let part = r#"data: {"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"{}"}}"#;
        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        decoder.budget.limits.item = 1;
        expect_limit(&mut decoder, part);

        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        decoder.budget.limits.entries = 1;
        decoder
            .decode(r#"data: {"type":"content_block_start","content_block":{"type":"text"}}"#)
            .unwrap();
        decoder.decode(part).unwrap();
        expect_limit(
            &mut decoder,
            r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"x"}}"#,
        );
    }

    #[test]
    fn thinking_and_signature_share_one_item_limit() {
        let mut decoder = SseDecoder::new(Protocol::Anthropic);
        decoder.decode(START).unwrap();
        decoder.budget.limits.item = decoder.budget.retained - ENTRY_BYTES + 2;
        decoder.decode(r#"data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"x"}}"#).unwrap();
        let signature = r#"data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"s"}}"#;
        decoder.decode(signature).unwrap();
        expect_limit(&mut decoder, signature);
    }
}
