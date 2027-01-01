use super::request::ToolNames;
use super::stream::{canonical_name, declared_title, finish_tool};
use super::{AttemptEvent, AttemptFailure};
use anywhere_engine_core::{AssistantMessage, Usage};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};
use tokio::time::Instant;

/// Below this the first and last delta are the same instant for M-05's purposes:
/// a one-delta answer has no generation duration to divide by, so nothing is recorded.
pub(super) const MIN_GENERATION: Duration = Duration::from_millis(1);

#[derive(Clone, Copy)]
pub(super) enum Segment {
    Text = 0,
    Thinking = 1,
    Tool = 2,
}

#[derive(Default)]
struct PendingTool {
    id: String,
    name: String,
    initial: Option<String>,
    arguments: String,
}

/// Tracks only the protocol-independent parts of the AssistantMessage. Parsers
/// decide which wire events supply these parts and what ends the turn.
pub(super) struct Output {
    start: Instant,
    first: Option<Instant>,
    spans: [Option<(Instant, Instant)>; 3],
    text: BTreeMap<u64, String>,
    reasoning: BTreeMap<u64, String>,
    tools: BTreeMap<u64, PendingTool>,
}

impl Output {
    pub fn new(start: Instant) -> Self {
        Self {
            start,
            first: None,
            spans: [None; 3],
            text: BTreeMap::new(),
            reasoning: BTreeMap::new(),
            tools: BTreeMap::new(),
        }
    }

    pub fn has_progress(&self) -> bool {
        self.first.is_some()
    }

    pub fn has_tools(&self) -> bool {
        !self.tools.is_empty()
    }

    pub fn block_text(&self, index: u64, segment: Segment) -> &str {
        match segment {
            Segment::Text => self.text.get(&index),
            Segment::Thinking => self.reasoning.get(&index),
            Segment::Tool => None,
        }
        .map_or("", String::as_str)
    }

    pub fn text(
        &mut self,
        index: u64,
        text: &str,
        segment: Segment,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> bool {
        if text.is_empty() {
            return false;
        }
        match segment {
            Segment::Text => {
                self.text.entry(index).or_default().push_str(text);
                emit(AttemptEvent::TextDelta(text));
            }
            Segment::Thinking => {
                self.reasoning.entry(index).or_default().push_str(text);
                emit(AttemptEvent::ReasoningDelta(text));
            }
            Segment::Tool => unreachable!("text is not a tool event"),
        }
        self.mark(segment, now);
        true
    }

    pub fn initial_arguments(&mut self, index: u64, arguments: String) {
        self.tools.entry(index).or_default().initial = Some(arguments);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn tool(
        &mut self,
        index: u64,
        id: Option<&str>,
        name: Option<&str>,
        delta: &str,
        names: &ToolNames<'_>,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> Result<bool, AttemptFailure> {
        if id.is_none_or(str::is_empty) && name.is_none_or(str::is_empty) && delta.is_empty() {
            return Ok(false);
        }
        let tool = self.tools.entry(index).or_default();
        let id = install(&mut tool.id, id)?;
        let name = install(&mut tool.name, name)?;
        tool.arguments.push_str(delta);
        if id.is_none() && name.is_none() && delta.is_empty() {
            return Ok(false);
        }
        // The declared display title travels with the first identity of this call,
        // read from the active declaration only. Providers cannot supply it.
        let title = name.and_then(|name| declared_title(names, name));
        emit(AttemptEvent::ToolCallDelta {
            output_index: index,
            call_id: id,
            name: name.map(|name| canonical_name(names, name)),
            arguments_delta: delta,
            title,
        });
        self.mark(Segment::Tool, now);
        Ok(true)
    }

    fn mark(&mut self, segment: Segment, now: Instant) {
        self.first.get_or_insert(now);
        let span = &mut self.spans[segment as usize];
        *span = Some((span.map_or(now, |(first, _)| first), now));
    }

    pub fn finish(
        self,
        model: &str,
        names: &ToolNames<'_>,
        reason: &str,
        usage: Option<Usage>,
        now: Instant,
    ) -> Result<AssistantMessage, AttemptFailure> {
        let elapsed = now.duration_since(self.start);
        // M-05: generation duration excludes the wait for the first token. When
        // the first delta is also the last, the duration is ~0 and nothing is recorded.
        let throughput_tps = self.throughput_tps(now, usage);
        let [content_ms, reasoning_ms, tool_ms] = self.spans.map(|span| {
            span.map_or(0.0, |(first, last)| {
                last.duration_since(first).as_secs_f64() * 1000.0
            })
        });
        let tool_calls = self
            .tools
            .into_values()
            .map(|tool| {
                let arguments = if tool.arguments.is_empty() {
                    tool.initial.as_deref().unwrap_or_default()
                } else {
                    &tool.arguments
                };
                finish_tool(tool.id, &tool.name, arguments, names)
            })
            .collect::<Result<_, _>>()?;
        Ok(AssistantMessage {
            content: self.text.into_values().collect(),
            reasoning: self.reasoning.into_values().collect(),
            tool_calls,
            usage,
            model: model.into(),
            finished_reason: reason.into(),
            timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_secs_f64()),
            latency_ms: elapsed.as_secs_f64() * 1000.0,
            throughput_tps,
            ttft_ms: self.first.map_or(0.0, |first| {
                first.duration_since(self.start).as_secs_f64() * 1000.0
            }),
            content_ms,
            reasoning_ms,
            tool_ms,
            ..Default::default()
        })
    }

    fn throughput_tps(&self, now: Instant, usage: Option<Usage>) -> f64 {
        self.first
            .map(|first| now.duration_since(first))
            .filter(|generation| *generation >= MIN_GENERATION)
            .map_or(0.0, |generation| {
                usage
                    .and_then(|usage| usage.completion_tokens)
                    .map_or(0.0, |tokens| tokens as f64 / generation.as_secs_f64())
            })
    }
}

fn install<'a>(
    current: &mut String,
    next: Option<&'a str>,
) -> Result<Option<&'a str>, AttemptFailure> {
    let Some(next) = next.filter(|next| !next.is_empty()) else {
        return Ok(None);
    };
    if current.is_empty() {
        current.push_str(next);
        Ok(Some(next))
    } else if current == next {
        Ok(None)
    } else {
        Err(AttemptFailure::invalid_stream())
    }
}
