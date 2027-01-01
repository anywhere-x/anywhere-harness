use super::native::{AttemptReply, NativeReply};
use super::output::MIN_GENERATION;
use super::request::ToolNames;
use super::sse::Frame;
use super::{AttemptEvent, AttemptFailure, FailureKind, provider_error};
use anywhere_engine_core::{AssistantMessage, ToolCall, Usage, Value as CoreValue};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::SystemTime;
use tokio::time::Instant;

type Parts = BTreeMap<(u64, u64), String>;

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    arguments: String,
    completed: Option<bool>,
    custom: Option<bool>,
}

pub(super) enum FrameOutcome<T> {
    Ignored,
    Progress,
    Terminal(T),
}

pub(super) struct Terminal {
    response: Value,
    length: bool,
}

#[derive(PartialEq, Eq)]
enum OutputItemState {
    Unconfirmed,
    Message,
    Reasoning,
    Tool,
}

pub(super) struct ResponseStream {
    text: Parts,
    reasoning: Parts,
    calls: BTreeMap<u64, Call>,
    item_index: HashMap<String, u64>,
    output_items: HashMap<Option<u64>, OutputItemState>,
    last_item_done: bool,
    done_items: Option<BTreeMap<u64, Value>>,
    start: Instant,
    first: Option<Instant>,
    spans: [Span; 3],
}

#[derive(Default)]
struct Span(Option<(Instant, Instant)>);

impl Span {
    fn mark(&mut self, now: Instant) {
        self.0 = Some((self.0.map_or(now, |(first, _)| first), now));
    }

    fn millis(&self) -> f64 {
        self.0
            .map_or(0.0, |(first, last)| ms(last.duration_since(first)))
    }
}

impl ResponseStream {
    pub fn new(start: Instant, collect_native: bool) -> Self {
        Self {
            text: Parts::new(),
            reasoning: Parts::new(),
            calls: BTreeMap::new(),
            item_index: HashMap::new(),
            output_items: HashMap::new(),
            last_item_done: false,
            done_items: collect_native.then(BTreeMap::new),
            start,
            first: None,
            spans: Default::default(),
        }
    }

    pub fn accept(
        &mut self,
        frame: Frame,
        names: &ToolNames<'_>,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> Result<FrameOutcome<Terminal>, AttemptFailure> {
        let named =
            std::str::from_utf8(&frame.name).map_err(|_| AttemptFailure::invalid_stream())?;
        if frame.data.is_empty()
            || (frame.data == b"[DONE]" && matches!(named, "" | "message"))
            || matches!(named, "ping" | "heartbeat")
        {
            return Ok(FrameOutcome::Ignored);
        }
        let mut event: Value =
            serde_json::from_slice(&frame.data).map_err(|_| AttemptFailure::invalid_stream())?;
        if !event.is_object() {
            return Err(AttemptFailure::invalid_stream());
        }
        let kind = event.get("type").and_then(Value::as_str).unwrap_or(named);
        if !matches!(named, "" | "message") && named != kind {
            return Err(AttemptFailure::invalid_stream());
        }
        self.last_item_done = kind == "response.output_item.done";
        let segment = match kind {
            "error" => return Err(stream_error(&event)),
            "response.failed" => return Err(stream_error(event.get("response").unwrap_or(&event))),
            "response.completed" | "response.incomplete" => {
                let length = kind == "response.incomplete";
                let response = event
                    .get_mut("response")
                    .filter(|value| value.is_object())
                    .ok_or_else(AttemptFailure::invalid_stream)?
                    .take();
                if string(&response, "status") == Some("failed")
                    || response.get("error").is_some_and(|value| !value.is_null())
                {
                    return Err(stream_error(&response));
                }
                let expected = if length { "incomplete" } else { "completed" };
                if response
                    .get("status")
                    .is_some_and(|value| value.as_str() != Some(expected))
                    || (length
                        && response
                            .pointer("/incomplete_details/reason")
                            .and_then(Value::as_str)
                            != Some("max_output_tokens"))
                {
                    return Err(AttemptFailure::invalid_stream());
                }
                return Ok(FrameOutcome::Terminal(Terminal { response, length }));
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_summary_text.delta"
            | "response.reasoning_text.delta" => {
                let delta = string(&event, "delta").ok_or_else(AttemptFailure::invalid_stream)?;
                if delta.is_empty() {
                    return Ok(FrameOutcome::Ignored);
                }
                let index = self.index(&event, string(&event, "item_id"))?;
                self.output_items.insert(index, OutputItemState::Unconfirmed);
                let (part_field, parts, notice, segment) = match kind {
                    "response.reasoning_summary_text.delta" => (
                        "summary_index",
                        &mut self.reasoning,
                        AttemptEvent::ReasoningDelta(delta),
                        1,
                    ),
                    "response.reasoning_text.delta" => (
                        "content_index",
                        &mut self.reasoning,
                        AttemptEvent::ReasoningDelta(delta),
                        1,
                    ),
                    _ => (
                        "content_index",
                        &mut self.text,
                        AttemptEvent::TextDelta(delta),
                        0,
                    ),
                };
                let part = event.get(part_field).and_then(Value::as_u64).unwrap_or(0);
                parts.entry((index.unwrap_or(0), part)).or_default().push_str(delta);
                emit(notice);
                Some(segment)
            }
            "response.output_item.added" | "response.output_item.done" => {
                let item = event
                    .get("item")
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                let index = self.index(&event, string(item, "id"))?;
                let state = if self.last_item_done && index.is_some() {
                    completed_item(item)
                } else {
                    OutputItemState::Unconfirmed
                };
                self.output_items.insert(index, state);
                if kind == "response.output_item.done"
                    && let Some(index) = index
                    && let Some(done_items) = &mut self.done_items
                {
                    done_items.insert(index, item.clone());
                }
                if matches!(string(item, "type"), Some("function_call" | "custom_tool_call")) {
                    let index = index.ok_or_else(AttemptFailure::invalid_stream)?;
                    let call = self.calls.entry(index).or_default();
                    let first_identity = call.id.is_empty() || call.name.is_empty();
                    call.update_identity(item)?;
                    let arguments_delta = call.take_arguments(item);
                    if kind == "response.output_item.done" {
                        call.completed = Some(call_completed(item));
                    }
                    if first_identity || !arguments_delta.is_empty() {
                        emit(AttemptEvent::ToolCallDelta {
                            output_index: index,
                            call_id: first_identity.then_some(call.id.as_str()),
                            name: first_identity.then(|| canonical_name(names, &call.name)),
                            arguments_delta,
                            title: first_identity
                                .then(|| declared_title(names, &call.name))
                                .flatten(),
                        });
                        Some(2)
                    } else {
                        None
                    }
                } else if kind == "response.output_item.done" {
                    self.take_full_text(index.unwrap_or(0), item, emit)
                } else {
                    None
                }
            }
            "response.function_call_arguments.delta" | "response.function_call_arguments.done"
            | "response.custom_tool_call_input.delta" | "response.custom_tool_call_input.done" => {
                let index = self
                    .index(&event, string(&event, "item_id"))?
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                self.output_items.insert(Some(index), OutputItemState::Unconfirmed);
                let call = self.calls.entry(index).or_default();
                call.set_kind(kind.starts_with("response.custom_tool_call_input."))?;
                let delta = if kind.ends_with(".delta") {
                    let delta =
                        string(&event, "delta").ok_or_else(AttemptFailure::invalid_stream)?;
                    call.arguments.push_str(delta);
                    delta
                } else {
                    call.take_arguments(&event)
                };
                if delta.is_empty() {
                    None
                } else {
                    emit(AttemptEvent::ToolCallDelta {
                        output_index: index,
                        call_id: None,
                        name: None,
                        arguments_delta: delta,
                        title: None,
                    });
                    Some(2)
                }
            }
            _ => None,
        };
        if let Some(segment) = segment {
            self.first.get_or_insert(now);
            self.spans[segment].mark(now);
            Ok(FrameOutcome::Progress)
        } else {
            Ok(FrameOutcome::Ignored)
        }
    }

    fn index(&mut self, event: &Value, id: Option<&str>) -> Result<Option<u64>, AttemptFailure> {
        let declared = event
            .get("output_index")
            .map(|value| value.as_u64().ok_or_else(AttemptFailure::invalid_stream))
            .transpose()?;
        let known = id.and_then(|id| self.item_index.get(id).copied());
        if let (Some(declared), Some(known)) = (declared, known)
            && declared != known
        {
            return Err(AttemptFailure::invalid_stream());
        }
        let result = declared.or(known);
        if let (Some(id), Some(index), None) = (id, result, known) {
            self.item_index.insert(id.to_owned(), index);
        }
        Ok(result)
    }

    fn take_full_text(
        &mut self,
        index: u64,
        item: &Value,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> Option<usize> {
        let (parts, values, segment) = match string(item, "type") {
            Some("message") => (&mut self.text, item.get("content"), 0),
            Some("reasoning") => {
                let summary = item
                    .get("summary")
                    .filter(|parts| parts.as_array().is_some_and(|parts| !parts.is_empty()));
                (
                    &mut self.reasoning,
                    summary.or_else(|| item.get("content")),
                    1,
                )
            }
            _ => return None,
        };
        let values = values?.as_array()?;
        let mut changed = false;
        let known = |value: &Value| match (segment, string(value, "type")) {
            (0, Some("output_text")) | (1, Some("summary_text" | "reasoning_text")) => Some("text"),
            (0, Some("refusal")) => Some("refusal"),
            _ => None,
        };
        for (part, value) in values.iter().enumerate() {
            if let Some(new) = known(value).and_then(|field| string(value, field)) {
                let current = parts.entry((index, part as u64)).or_default();
                if let Some(delta) = new
                    .strip_prefix(current.as_str())
                    .filter(|delta| !delta.is_empty())
                {
                    emit(if segment == 0 {
                        AttemptEvent::TextDelta(delta)
                    } else {
                        AttemptEvent::ReasoningDelta(delta)
                    });
                    changed = true;
                }
                new.clone_into(current);
            }
        }
        parts.retain(|&(owner, part), _| {
            owner != index
                || values
                    .get(part as usize)
                    .is_some_and(|value| known(value).is_some())
        });
        changed.then_some(segment)
    }

    pub fn finish(
        mut self,
        terminal: Terminal,
        model: &str,
        names: &ToolNames<'_>,
        now: Instant,
    ) -> Result<AttemptReply, AttemptFailure> {
        // Set only when the terminal's `output` filter discarded accumulated
        // content: the stream had text or calls, and the authoritative output
        // retains none of them. A model that answered nothing from the start is
        // a legitimate empty answer, not a lost terminal, and is left alone.
        let mut discarded_by_output = false;
        if let Some(output) = terminal.response.get("output") {
            let mut known_text = HashSet::new();
            let mut known_reasoning = HashSet::new();
            let mut known_calls = HashSet::new();
            let had_content = self.text.values().any(|part| !part.is_empty())
                || !self.calls.is_empty();
            for (index, item) in output
                .as_array()
                .ok_or_else(AttemptFailure::invalid_stream)?
                .iter()
                .enumerate()
            {
                let index = index as u64;
                if let Some(id) = string(item, "id")
                    && self.item_index.get(id).is_some_and(|known| *known != index)
                {
                    return Err(AttemptFailure::invalid_stream());
                }
                match string(item, "type") {
                    Some("message") => {
                        known_text.insert(index);
                    }
                    Some("reasoning") => {
                        known_reasoning.insert(index);
                    }
                    Some("function_call" | "custom_tool_call") if call_completed(item) => {
                        known_calls.insert(index);
                        let call = self.calls.entry(index).or_default();
                        call.update_identity(item)?;
                        call.take_arguments(item);
                        call.completed = Some(true);
                    }
                    Some("function_call" | "custom_tool_call") if !terminal.length => {
                        return Err(AttemptFailure::invalid_stream());
                    }
                    _ => {}
                }
                self.take_full_text(index, item, &mut |_| {});
            }
            self.text.retain(|(index, _), _| known_text.contains(index));
            self.reasoning
                .retain(|(index, _), _| known_reasoning.contains(index));
            self.calls.retain(|index, _| known_calls.contains(index));
            let has_content = self.text.values().any(|part| !part.is_empty())
                || !self.calls.is_empty();
            discarded_by_output = had_content && !has_content;
        }
        if terminal.length {
            self.calls.retain(|_, call| call.completed == Some(true));
        } else if self
            .calls
            .values()
            .any(|call| call.completed == Some(false))
        {
            return Err(AttemptFailure::invalid_stream());
        }
        let tool_calls: Vec<_> = self
            .calls
            .into_values()
            .map(|call| call.finish(names))
            .collect::<Result<_, _>>()?;
        let reason = if terminal.length {
            "length"
        } else if !tool_calls.is_empty() {
            "tool_calls"
        } else {
            "stop"
        };
        let content: String = self.text.into_values().collect();
        // The terminal's `output` dropped everything the stream had accumulated:
        // returning it would end the turn as a silent empty success. Hand it to
        // R-02 as a retryable missing terminal (same gate as finish_at_eof).
        if discarded_by_output {
            return Err(AttemptFailure::missing_terminal());
        }
        let usage = terminal
            .response
            .get("usage")
            .filter(|value| value.is_object())
            .map(usage);
        let elapsed = now.duration_since(self.start);
        // M-05: generation duration excludes the wait for the first token. When
        // the first delta is also the last, the duration is ~0 and nothing is recorded.
        let throughput_tps = self
            .first
            .map(|first| now.duration_since(first))
            .filter(|generation| *generation >= MIN_GENERATION)
            .map_or(0.0, |generation| {
                usage
                    .and_then(|value| value.completion_tokens)
                    .map_or(0.0, |tokens| tokens as f64 / generation.as_secs_f64())
            });
        let message = AssistantMessage {
            content,
            reasoning: self
                .reasoning
                .into_values()
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join(" "),
            tool_calls,
            usage,
            model: model.into(),
            finished_reason: reason.into(),
            timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0.0, |time| time.as_secs_f64()),
            latency_ms: ms(elapsed),
            ttft_ms: self
                .first
                .map_or(0.0, |first| ms(first.duration_since(self.start))),
            throughput_tps,
            content_ms: self.spans[0].millis(),
            reasoning_ms: self.spans[1].millis(),
            tool_ms: self.spans[2].millis(),
            ..Default::default()
        };
        let continuation = self
            .done_items
            .filter(|_| !terminal.length)
            .and_then(
                |items| match terminal.response.get("output").and_then(Value::as_array) {
                    Some(output) => NativeReply::responses(output, &message),
                    None => NativeReply::responses(items.values(), &message),
                },
            );
        Ok(AttemptReply {
            message,
            continuation,
        })
    }

    pub fn finish_at_eof(
        self,
        model: &str,
        names: &ToolNames<'_>,
        now: Instant,
    ) -> Result<AttemptReply, AttemptFailure> {
        if !self.last_item_done
            || self.output_items.values().any(|state| *state == OutputItemState::Unconfirmed)
            || self.text.keys().any(|&(index, _)| {
                self.output_items.get(&Some(index)) != Some(&OutputItemState::Message)
            })
            || self.reasoning.keys().any(|&(index, _)| {
                self.output_items.get(&Some(index)) != Some(&OutputItemState::Reasoning)
            })
            || self.calls.keys().any(|&index| {
                self.output_items.get(&Some(index)) != Some(&OutputItemState::Tool)
            })
            || (self.calls.is_empty() && !self.text.values().any(|part| !part.is_empty()))
        {
            return Err(AttemptFailure::missing_terminal());
        }
        self.finish(
            Terminal { response: Value::Null, length: false },
            model,
            names,
            now,
        )
    }
}

fn completed_item(item: &Value) -> OutputItemState {
    if string(item, "status") != Some("completed") {
        return OutputItemState::Unconfirmed;
    }
    match string(item, "type") {
        Some("message") if item.get("content").is_some_and(Value::is_array) => OutputItemState::Message,
        Some("reasoning")
            if item.get("summary").is_some_and(Value::is_array)
                || item.get("content").is_some_and(Value::is_array) =>
        {
            OutputItemState::Reasoning
        }
        Some("function_call") if string(item, "arguments").is_some() => OutputItemState::Tool,
        Some("custom_tool_call") if string(item, "input").is_some() => OutputItemState::Tool,
        _ => OutputItemState::Unconfirmed,
    }
}

impl Call {
    fn set_kind(&mut self, custom: bool) -> Result<(), AttemptFailure> {
        if self.custom.replace(custom).is_some_and(|prior| prior != custom) {
            return Err(AttemptFailure::invalid_stream());
        }
        Ok(())
    }

    fn update_identity(&mut self, item: &Value) -> Result<(), AttemptFailure> {
        self.set_kind(string(item, "type") == Some("custom_tool_call"))?;
        for (key, current) in [("call_id", &mut self.id), ("name", &mut self.name)] {
            let value = string(item, key)
                .filter(|value| !value.is_empty())
                .ok_or_else(AttemptFailure::invalid_stream)?;
            if !current.is_empty() && current != value {
                return Err(AttemptFailure::invalid_stream());
            }
            value.clone_into(current);
        }
        Ok(())
    }

    fn take_arguments<'a>(&mut self, item: &'a Value) -> &'a str {
        let Some(raw) = item.get(if self.custom == Some(true) { "input" } else { "arguments" }) else {
            return "";
        };
        let next = raw.as_str().unwrap_or("");
        let suffix = next.strip_prefix(self.arguments.as_str()).unwrap_or("");
        next.clone_into(&mut self.arguments);
        suffix
    }

    fn finish(self, names: &ToolNames<'_>) -> Result<ToolCall, AttemptFailure> {
        let custom = self.custom == Some(true);
        let declared = names.get(&self.name).is_some_and(|tool| tool.custom_grammar.is_some());
        if custom != declared || (custom && self.completed != Some(true)) {
            return Err(AttemptFailure::invalid_stream());
        }
        if custom {
            let mut call = finish_tool(self.id, &self.name, "{}", names)?;
            call.custom = true;
            call.arguments.insert("input".into(), CoreValue::String(self.arguments));
            return Ok(call);
        }
        finish_tool(self.id, &self.name, &self.arguments, names)
    }
}

pub(super) fn finish_tool(
    id: String,
    wire_name: &str,
    arguments: &str,
    names: &ToolNames<'_>,
) -> Result<ToolCall, AttemptFailure> {
    if id.is_empty() || wire_name.is_empty() {
        return Err(AttemptFailure::invalid_stream());
    }
    let name = canonical_name(names, wire_name).to_owned();
    let side_effect = names.get(wire_name).is_none_or(|tool| tool.side_effect);
    let inbox_wait_only = names.get(wire_name).is_some_and(|tool| tool.inbox_wait_only);
    // Display-only, copied from the active declaration for this wire name. The
    // provider's payload is never consulted for the title.
    let title = declared_title(names, wire_name).map(str::to_owned);
    let mut call = ToolCall {
        id,
        name,
        side_effect,
        inbox_wait_only,
        title,
        ..Default::default()
    };
    match serde_json::from_str::<Value>(arguments) {
        Ok(Value::Object(arguments)) => match argument_fields(arguments) {
            Some(arguments) => call.arguments = arguments,
            None => {
                call.argument_error =
                    "Tool arguments contain a number outside the supported range".into();
            }
        },
        _ => call.argument_error = "Expected tool arguments to be a JSON object".into(),
    }
    Ok(call)
}

fn argument_fields(values: serde_json::Map<String, Value>) -> Option<anywhere_engine_core::Fields> {
    values
        .into_iter()
        .map(|(key, value)| Some((key, argument(value)?)))
        .collect()
}

fn argument(value: Value) -> Option<CoreValue> {
    Some(match value {
        Value::Null => CoreValue::Null,
        Value::Bool(value) => CoreValue::Bool(value),
        Value::Number(value) => {
            if let Some(integer) = value.as_i64() {
                CoreValue::Integer(integer)
            } else if let Some(integer) = value.as_u64() {
                CoreValue::Unsigned(integer)
            } else {
                CoreValue::Float(value.as_f64().filter(|number| number.is_finite())?)
            }
        }
        Value::String(value) => CoreValue::String(value),
        Value::Array(values) => {
            CoreValue::Array(values.into_iter().map(argument).collect::<Option<_>>()?)
        }
        Value::Object(values) => CoreValue::Object(argument_fields(values)?),
    })
}

pub(super) fn canonical_name<'a>(names: &'a ToolNames<'_>, name: &'a str) -> &'a str {
    names.get(name).map_or(name, |tool| &tool.name)
}

/// The display title declared for this wire name by the active tool catalogue.
/// A name without a matching declaration has no title; nothing is inferred.
pub(super) fn declared_title<'a>(names: &'a ToolNames<'_>, name: &'a str) -> Option<&'a str> {
    names.get(name).and_then(|tool| tool.title.as_deref())
}

fn call_completed(item: &Value) -> bool {
    item.get("status")
        .is_none_or(|value| value.as_str() == Some("completed"))
}

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn stream_error(value: &Value) -> AttemptFailure {
    AttemptFailure::new(provider_error(value), FailureKind::ProviderError)
}

fn usage(value: &Value) -> Usage {
    let prompt_tokens = value.get("input_tokens").and_then(Value::as_u64);
    let completion_tokens = value.get("output_tokens").and_then(Value::as_u64);
    Usage {
        prompt_tokens,
        completion_tokens,
        total_tokens: value
            .get("total_tokens")
            .and_then(Value::as_u64)
            .or_else(|| prompt_tokens?.checked_add(completion_tokens?)),
        cached_tokens: value
            .pointer("/input_tokens_details/cached_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_creation_tokens: 0,
    }
}

fn ms(elapsed: std::time::Duration) -> f64 {
    elapsed.as_secs_f64() * 1000.0
}
