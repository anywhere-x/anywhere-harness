use super::output::{Output, Segment};
use super::request::ToolNames;
use super::sse::Frame;
use super::stream::FrameOutcome;
use super::{
    AttemptEvent, AttemptFailure, FailureCategory, FailureKind, error_object, provider_error,
};
use anywhere_engine_core::{AssistantMessage, Usage};
use serde_json::Value;
use std::borrow::Cow;
use std::time::Duration;
use tokio::time::Instant;

pub(super) struct ChatStream {
    output: Output,
    usage: Option<Usage>,
    finish: Option<&'static str>,
}

impl ChatStream {
    pub fn new(start: Instant) -> Self {
        Self {
            output: Output::new(start),
            usage: None,
            finish: None,
        }
    }

    pub fn accept(
        &mut self,
        frame: Frame,
        names: &ToolNames<'_>,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> Result<FrameOutcome<()>, AttemptFailure> {
        let event =
            std::str::from_utf8(&frame.name).map_err(|_| AttemptFailure::invalid_stream())?;
        if matches!(event, "ping" | "heartbeat") {
            return Ok(FrameOutcome::Ignored);
        }
        let data = std::str::from_utf8(&frame.data)
            .map_err(|_| AttemptFailure::invalid_stream())?
            .trim();
        if data == "[DONE]" && matches!(event, "" | "message") {
            return Ok(FrameOutcome::Terminal(()));
        }
        if data.is_empty() && event != "error" {
            return Ok(FrameOutcome::Ignored);
        }
        let payload: Value = serde_json::from_str(data).map_err(|_| {
            if event == "error" {
                chat_error(&Value::Null)
            } else {
                AttemptFailure::invalid_stream()
            }
        })?;
        if event == "error" || is_error(&payload) {
            return Err(chat_error(&payload));
        }
        if !payload.is_object() {
            return Err(AttemptFailure::invalid_stream());
        }
        self.usage = usage(&payload).or(self.usage);
        let Some(choice) = first_choice(&payload) else {
            return Ok(FrameOutcome::Ignored);
        };
        if let Some(reason) = string(choice, "finish_reason").filter(|reason| !reason.is_empty()) {
            self.finish = Some(finish_reason(reason));
        }
        let progress = if let Some(delta) = choice.get("delta").filter(|value| !value.is_null()) {
            self.consume(delta, names, now, emit, true)?
        } else {
            false
        };
        Ok(if progress {
            FrameOutcome::Progress
        } else {
            FrameOutcome::Ignored
        })
    }

    pub fn completion(
        mut self,
        payload: &Value,
        model: &str,
        names: &ToolNames<'_>,
        now: Instant,
    ) -> Result<AssistantMessage, AttemptFailure> {
        if is_error(payload) {
            return Err(chat_error(payload));
        }
        let choice = first_choice(payload).ok_or_else(missing_terminal)?;
        let message = choice.get("message").ok_or_else(missing_terminal)?;
        self.usage = usage(payload);
        self.finish = string(choice, "finish_reason").map(finish_reason);
        self.consume(message, names, now, &mut |_| {}, false)?;
        self.finish(model, names, now)
    }

    fn consume(
        &mut self,
        value: &Value,
        names: &ToolNames<'_>,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
        incremental: bool,
    ) -> Result<bool, AttemptFailure> {
        if !value.is_object() {
            return Err(AttemptFailure::invalid_stream());
        }
        let mut progress = false;
        for (field, segment) in [
            ("reasoning_content", Segment::Thinking),
            ("content", Segment::Text),
            ("refusal", Segment::Text),
        ] {
            if let Some(text) = string(value, field) {
                progress |= self.output.text(0, text, segment, now, emit);
            }
        }
        if let Some(calls) = value.get("tool_calls").filter(|calls| !calls.is_null()) {
            let calls = calls
                .as_array()
                .ok_or_else(AttemptFailure::invalid_stream)?;
            for (position, call) in calls.iter().enumerate() {
                let index = if incremental {
                    call.get("index")
                        .map(|index| index.as_u64().ok_or_else(AttemptFailure::invalid_stream))
                        .transpose()?
                        .unwrap_or(position as u64)
                } else {
                    position as u64
                };
                if let Some(kind) = string(call, "type")
                    && kind != "function"
                {
                    return Err(AttemptFailure::invalid_stream());
                }
                let function = call.get("function").unwrap_or(&Value::Null);
                let arguments = match function.get("arguments") {
                    None | Some(Value::Null) => Cow::Borrowed(""),
                    Some(Value::String(arguments)) => Cow::Borrowed(arguments.as_str()),
                    Some(arguments) => Cow::Owned(arguments.to_string()),
                };
                progress |= self.output.tool(
                    index,
                    string(call, "id"),
                    string(function, "name"),
                    &arguments,
                    names,
                    now,
                    emit,
                )?;
            }
        }
        Ok(progress)
    }

    pub fn finish(
        self,
        model: &str,
        names: &ToolNames<'_>,
        now: Instant,
    ) -> Result<AssistantMessage, AttemptFailure> {
        if self.finish.is_none() && !self.output.has_progress() {
            return Err(missing_terminal());
        }
        let fallback = if self.output.has_tools() {
            "tool_calls"
        } else {
            "stop"
        };
        self.output.finish(
            model,
            names,
            self.finish.unwrap_or(fallback),
            self.usage,
            now,
        )
    }
}

fn first_choice(value: &Value) -> Option<&Value> {
    value
        .get("choices")?
        .as_array()?
        .iter()
        .enumerate()
        .find_map(|(position, choice)| {
            let first = choice
                .get("index")
                .map_or(position == 0, |index| index.as_u64() == Some(0));
            first.then_some(choice)
        })
}

fn finish_reason(reason: &str) -> &'static str {
    match reason {
        "length" => "length",
        "tool_calls" | "function_call" => "tool_calls",
        "content_filter" => "content_filter",
        _ => "stop",
    }
}

fn usage(value: &Value) -> Option<Usage> {
    let usage = value.get("usage")?.as_object()?;
    if usage.is_empty() {
        return None;
    }
    Some(Usage {
        prompt_tokens: usage.get("prompt_tokens").and_then(Value::as_u64),
        completion_tokens: usage.get("completion_tokens").and_then(Value::as_u64),
        total_tokens: usage.get("total_tokens").and_then(Value::as_u64),
        cached_tokens: usage
            .get("prompt_tokens_details")
            .and_then(|value| value.get("cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_creation_tokens: 0,
    })
}

fn missing_terminal() -> AttemptFailure {
    AttemptFailure::new(FailureCategory::Retryable, FailureKind::MissingTerminal)
}

fn is_error(value: &Value) -> bool {
    value.get("error").is_some_and(|error| !error.is_null())
        || string(value, "type") == Some("error")
}

fn chat_error(value: &Value) -> AttemptFailure {
    let category = provider_error(value);
    let mut failure = AttemptFailure::new(category, FailureKind::ProviderError);
    if category == FailureCategory::Retryable {
        failure.retry_after = error_object(value).get("retry_after_s").and_then(|retry| {
            retry
                .as_f64()
                .or_else(|| retry.as_str()?.parse().ok())
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
        });
    }
    failure
}

pub(super) fn http_context_overflow(value: &Value) -> bool {
    if provider_error(value) == FailureCategory::ContextOverflow {
        return true;
    }
    // Older compatible endpoints put this documented diagnostic in error.message.
    value
        .get("error")
        .and_then(|error| string(error, "message"))
        .is_some_and(|message| {
            let message = message.to_ascii_lowercase();
            message.starts_with("this model's maximum context length")
                || message.starts_with("maximum context length exceeded")
        })
}

fn string<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value.get(field).and_then(Value::as_str)
}
