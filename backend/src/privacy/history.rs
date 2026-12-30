//! Responses history is inspected separately from the forwarded request.
//! The same snapshot and allocator keep stable placeholders across retries.
use super::{Action, Decision, Inspection, Kind, Redaction, Value, detect};
use crate::{snapshot::ConfigSnapshot, stream_capture::ResponseBudget};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) struct HistoryPrivacy {
    snapshot: Arc<ConfigSnapshot>,
    key: [u8; 32],
}

impl HistoryPrivacy {
    pub(crate) fn new(snapshot: Arc<ConfigSnapshot>, key: [u8; 32]) -> Self {
        Self { snapshot, key }
    }

    fn inspection<'a>(&'a self, restored: &'a [Redaction]) -> Inspection<'a> {
        let mut inspection = Inspection::new(self.snapshot.privacy.as_ref().unwrap(), &self.key);
        inspection.history = Some(restored);
        inspection
    }

    pub(crate) fn protect(&self, value: &mut Value) -> Result<(), String> {
        let mut inspection = self.inspection(&[]);
        inspection.native_request(value);
        let outcome = inspection.finish();
        if outcome.decision == Decision::Block {
            return Err(outcome.block_message());
        }
        Ok(())
    }

    // Work on the bounded replay, never a second stream encoder. A delta is
    // only meaningful in the context of its entire text or JSON document.
    pub(crate) fn protect_events(
        &self,
        events: &mut [Value],
        budget: &ResponseBudget,
        restored: &[Redaction],
    ) -> Result<(), ()> {
        let mut groups = BTreeMap::new();
        let mut inspection = self.inspection(restored);
        inspection.history_budget = Some(budget);
        for (index, event) in events.iter_mut().enumerate() {
            let kind = event["type"].as_str().ok_or(())?;
            if kind.ends_with(".delta") {
                let delta = event["delta"].as_str().ok_or(())?;
                if !budget.charge(128 + delta.len().saturating_mul(2)) {
                    return Err(());
                }
                let group = (
                    kind.to_owned(),
                    event["output_index"].as_u64().ok_or(())?,
                    event["item_id"].as_str().ok_or(())?.to_owned(),
                    event["content_index"].as_u64(),
                );
                groups.entry(group).or_insert_with(Vec::new).push(index);
            } else {
                inspection.native_with_text(event, super::NativeContext::StreamEnvelope);
            }
        }
        for ((kind, _, _, _), indices) in groups {
            let mut joined = indices
                .iter()
                .map(|&i| events[i]["delta"].as_str().unwrap())
                .collect::<String>();
            if kind == "response.function_call_arguments.delta" {
                // Never divide a rewritten JSON escape between frames.
                inspection.arguments(&mut joined);
                if !indices
                    .iter()
                    .flat_map(|&i| events[i]["delta"].as_str().unwrap().bytes())
                    .eq(joined.bytes())
                {
                    if !budget.charge(joined.len()) {
                        return Err(());
                    }
                    for &index in &indices {
                        events[index]["delta"] = "".into();
                    }
                    events[indices[0]]["delta"] = joined.into();
                }
            } else if inspection.policy.action == Action::Redact {
                let spans = inspection.text_spans(&joined, Vec::new());
                if spans.is_empty() {
                    continue;
                }
                // Emit each replacement in the first overlapping frame. The
                // original offsets and frame boundaries are UTF-8 boundaries.
                let mut offset = 0;
                let mut spans = spans.iter().peekable();
                for index in indices {
                    let end = offset + events[index]["delta"].as_str().unwrap().len();
                    let mut cursor = offset;
                    let mut text = String::new();
                    while let Some(span) = spans.peek() {
                        if span.start >= end {
                            break;
                        }
                        if span.start >= offset {
                            text.push_str(&joined[cursor..span.start]);
                            text.push_str(&span.replacement);
                        }
                        cursor = end.min(span.end);
                        if span.end > end {
                            break;
                        }
                        spans.next();
                    }
                    text.push_str(&joined[cursor..end]);
                    events[index]["delta"] = text.into();
                    offset = end;
                }
            } else {
                inspection.protected(&joined);
            }
        }
        if inspection.finish().decision == Decision::Block {
            Err(())
        } else {
            Ok(())
        }
    }
}

pub(super) struct Span {
    pub start: usize,
    pub end: usize,
    pub replacement: String,
    pub kind: Option<Kind>,
}

impl Inspection<'_> {
    pub(super) fn unmappable(&mut self, span: &Span) {
        if let Some(kind) = span.kind {
            self.cannot_rewrite(kind);
        } else {
            self.outcome.decision = Decision::Block;
        }
    }

    // Project captures, not their surrounding labels. A capture must fit in
    // one original string, without touching a synthetic separator.
    pub(super) fn project_spans<T: Ord>(
        &mut self,
        joined: &str,
        sources: impl IntoIterator<Item = (T, std::ops::Range<usize>)>,
    ) -> BTreeMap<T, Vec<Span>> {
        let mut result = BTreeMap::new();
        let mut spans = self.text_spans(joined, Vec::new()).into_iter().peekable();
        for (source, range) in sources {
            let mut local = Vec::new();
            while let Some(mut span) = spans.next_if(|span| span.start < range.end) {
                if span.start < range.start || span.end > range.end {
                    self.unmappable(&span);
                    continue;
                }
                span.start -= range.start;
                span.end -= range.start;
                local.push(span);
            }
            if !local.is_empty() {
                result.insert(source, local);
            }
        }
        for span in spans {
            self.unmappable(&span);
        }
        result
    }

    // A restored value may no longer match a contextual rule (for example,
    // when echoed without its label). Protect those exact spans as well.
    pub(super) fn text_spans(&mut self, text: &str, mut spans: Vec<Span>) -> Vec<Span> {
        // Charge the temporary span and placeholder before growing retained
        // text. A short custom match may expand many times its original size.
        let budget = self.history_budget;
        let admit = || budget.is_none_or(|budget| budget.charge(128));
        for finding in detect(self.policy, text) {
            if !admit() {
                self.outcome.decision = Decision::Block;
                return Vec::new();
            }
            spans.push(Span {
                start: finding.start,
                end: finding.end,
                replacement: if self.policy.action == Action::Redact {
                    self.allocator.placeholder(finding.kind, finding.value)
                } else {
                    String::new()
                },
                kind: Some(finding.kind),
            });
        }
        for redaction in self.history.unwrap_or_default() {
            if !redaction.value.is_empty() {
                for (start, _) in text.match_indices(redaction.value.as_str()) {
                    if !admit() {
                        self.outcome.decision = Decision::Block;
                        return Vec::new();
                    }
                    spans.push(Span {
                        start,
                        end: start + redaction.value.len(),
                        replacement: redaction.placeholder.clone(),
                        kind: None,
                    });
                }
            }
        }
        spans.sort_by_key(|span| (span.start, std::cmp::Reverse(span.end)));
        let mut covered = 0;
        spans.retain(|span| {
            if span.start < covered {
                if span.end > covered {
                    self.unmappable(span);
                }
                return false;
            }
            covered = span.end;
            true
        });
        spans
    }
}
