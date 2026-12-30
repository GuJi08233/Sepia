use sepia_gateway::protocol::{ContentBlock, Protocol, SseDecoder, StreamEvent};
use serde_json::json;

#[test]
fn parallel_tools_emit_only_missing_suffix_and_end_once() {
    let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
    let item = |index, phase: &str| {
        format!(
            "data: {}",
            json!({
                "type":format!("response.output_item.{phase}"),"output_index":index,
                "item":{"type":"function_call","arguments":"abc"}
            })
        )
    };
    let snapshot = r#"data: {"type":"response.function_call_arguments.done","output_index":3,"arguments":"abc"}"#;
    assert!(decoder.decode(snapshot).unwrap().is_empty());
    decoder.decode(&item(4, "added")).unwrap();
    decoder.decode(r#"data: {"type":"response.function_call_arguments.delta","output_index":4,"delta":"a"}"#).unwrap();
    let events = decoder.decode(&item(3, "done")).unwrap();
    assert_eq!(
        events[1],
        StreamEvent::ToolCallDelta {
            index: 1,
            arguments: "abc".into()
        }
    );
    assert!(decoder.decode(&item(3, "done")).unwrap().is_empty());
    assert_eq!(
        decoder.decode(&item(4, "done")).unwrap(),
        vec![
            StreamEvent::ToolCallDelta {
                index: 0,
                arguments: "bc".into()
            },
            StreamEvent::ToolCallEnd { index: 0 },
        ]
    );
}

#[test]
fn thinking_finishes_once_and_late_usage_survives() {
    let mut decoder = SseDecoder::new(Protocol::Anthropic);
    let start = r#"data: {"type":"content_block_start","content_block":{"type":"thinking","thinking":"a","extra":[1]}}"#;
    decoder.decode(start).unwrap();
    decoder.decode(r#"data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"s"}}"#).unwrap();
    decoder.decode(r#"data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"b"}}"#).unwrap();
    let stop = r#"data: {"type":"content_block_stop"}"#;
    assert_eq!(
        decoder.decode(stop).unwrap(),
        vec![StreamEvent::Content(ContentBlock::AnthropicThinking(
            json!({"type":"thinking","thinking":"ab","extra":[1],"signature":"s"})
        ))]
    );
    assert!(decoder.decode(stop).unwrap().is_empty());
    decoder.decode(r#"data: {"type":"message_stop"}"#).unwrap();
    assert!(decoder.decode(start).unwrap().is_empty());
    let usage = decoder.decode(r#"data: {"type":"message_delta","usage":{"output_tokens":7},"delta":{"stop_reason":"end_turn"}}"#).unwrap();
    assert!(matches!(
        usage.as_slice(),
        [StreamEvent::Usage {
            output_tokens: 7,
            ..
        }]
    ));

    let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
    decoder
        .decode(r#"data: {"type":"response.completed","response":{}}"#)
        .unwrap();
    let late = r#"data: {"type":"response.completed","response":{"usage":{"output_tokens":7}}}"#;
    assert!(matches!(
        decoder.decode(late).unwrap().as_slice(),
        [StreamEvent::Usage {
            output_tokens: 7,
            ..
        }]
    ));
    assert!(decoder.decode(late).unwrap().is_empty());
}

#[test]
fn valid_long_stream_and_failed_decoder_lifecycle() {
    let mut decoder = SseDecoder::new(Protocol::OpenAIResponses);
    let delta = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\r\n\r\n";
    assert_eq!(decoder.decode(&delta.repeat(5000)).unwrap().len(), 5000);
    assert!(decoder.decode("data: {").is_err());
    assert!(decoder.decode(delta).is_err());
}
