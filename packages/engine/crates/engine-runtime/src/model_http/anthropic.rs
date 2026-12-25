use super::native::{AttemptReply, NativeEntry, NativeReply};
use super::output::{Output, Segment};
use super::request::ToolNames;
use super::sse::Frame;
use super::stream::FrameOutcome;
use super::{AttemptEvent, AttemptFailure, FailureCategory, FailureKind, error_object};
use anywhere_engine_core::Usage;
use serde_json::{Value, json};
use std::collections::{BTreeMap, btree_map::Entry};
use tokio::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq)]
enum BlockKind {
    Text,
    Thinking,
    Tool,
    Other,
}

struct Block {
    kind: BlockKind,
    closed: bool,
    signature: String,
}

pub(super) struct AnthropicStream {
    output: Output,
    blocks: BTreeMap<u64, Block>,
    usage: UsageFields,
    finish: Option<&'static str>,
    started: bool,
    collect_native: bool,
}

impl AnthropicStream {
    pub fn new(start: Instant, collect_native: bool) -> Self {
        Self {
            output: Output::new(start),
            blocks: BTreeMap::new(),
            usage: UsageFields::default(),
            finish: None,
            started: false,
            collect_native,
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
        let payload: Value = serde_json::from_slice(&frame.data).map_err(|_| {
            if event == "error" {
                stream_error(&Value::Null)
            } else {
                AttemptFailure::invalid_stream()
            }
        })?;
        if event == "error" || string(&payload, "type") == Some("error") {
            return Err(stream_error(&payload));
        }
        if !payload.is_object() {
            return Err(AttemptFailure::invalid_stream());
        }
        let kind = string(&payload, "type").unwrap_or(event);
        if !matches!(event, "" | "message") && kind != event {
            return Err(AttemptFailure::invalid_stream());
        }
        let progress = match kind {
            "message_start" => {
                self.started = true;
                self.usage.update(payload.pointer("/message/usage"));
                false
            }
            "content_block_start" => {
                let index = block_index(&payload)?;
                let block = payload
                    .get("content_block")
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                self.start_block(index, block, names, now, emit)?
            }
            "content_block_delta" => {
                let index = block_index(&payload)?;
                let delta = payload
                    .get("delta")
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                self.delta(index, delta, names, now, emit)?
            }
            "content_block_stop" => {
                let index = block_index(&payload)?;
                let block = self
                    .blocks
                    .get_mut(&index)
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                block.closed = true;
                false
            }
            "message_delta" => {
                if let Some(reason) = payload
                    .pointer("/delta/stop_reason")
                    .and_then(Value::as_str)
                {
                    self.finish = Some(match reason {
                        "max_tokens" => "length",
                        "tool_use" => "tool_calls",
                        "refusal" => "content_filter",
                        _ => "stop",
                    });
                }
                self.usage.update(payload.get("usage"));
                false
            }
            "message_stop" => return Ok(FrameOutcome::Terminal(())),
            _ => false,
        };
        Ok(if progress {
            FrameOutcome::Progress
        } else {
            FrameOutcome::Ignored
        })
    }

    fn start_block(
        &mut self,
        index: u64,
        value: &Value,
        names: &ToolNames<'_>,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> Result<bool, AttemptFailure> {
        let kind = match string(value, "type") {
            Some("text") => BlockKind::Text,
            Some("thinking") => BlockKind::Thinking,
            Some("tool_use") => BlockKind::Tool,
            Some(_) => BlockKind::Other,
            None => return Err(AttemptFailure::invalid_stream()),
        };
        let Entry::Vacant(entry) = self.blocks.entry(index) else {
            return Err(AttemptFailure::invalid_stream());
        };
        let signature = if self.collect_native && kind == BlockKind::Thinking {
            string(value, "signature").unwrap_or_default().to_owned()
        } else {
            String::new()
        };
        entry.insert(Block {
            kind,
            closed: false,
            signature,
        });
        match kind {
            BlockKind::Text => Ok(self.output.text(
                index,
                string(value, "text").unwrap_or_default(),
                Segment::Text,
                now,
                emit,
            )),
            BlockKind::Thinking => Ok(self.output.text(
                index,
                string(value, "thinking").unwrap_or_default(),
                Segment::Thinking,
                now,
                emit,
            )),
            BlockKind::Tool => {
                let id = string(value, "id")
                    .filter(|id| !id.is_empty())
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                let name = string(value, "name")
                    .filter(|name| !name.is_empty())
                    .ok_or_else(AttemptFailure::invalid_stream)?;
                if let Some(input) = value.get("input") {
                    self.output.initial_arguments(index, input.to_string());
                }
                self.output
                    .tool(index, Some(id), Some(name), "", names, now, emit)
            }
            BlockKind::Other => Ok(false),
        }
    }

    fn delta(
        &mut self,
        index: u64,
        value: &Value,
        names: &ToolNames<'_>,
        now: Instant,
        emit: &mut impl FnMut(AttemptEvent<'_>),
    ) -> Result<bool, AttemptFailure> {
        let (kind, field, segment) = match string(value, "type") {
            Some("text_delta") => (BlockKind::Text, "text", Segment::Text),
            Some("thinking_delta") => (BlockKind::Thinking, "thinking", Segment::Thinking),
            Some("input_json_delta") => (BlockKind::Tool, "partial_json", Segment::Tool),
            Some("signature_delta") => {
                if self.collect_native
                    && let Some(block) = self.blocks.get_mut(&index)
                    && block.kind == BlockKind::Thinking
                    && !block.closed
                    && let Some(signature) = string(value, "signature")
                {
                    block.signature.push_str(signature);
                }
                return Ok(false);
            }
            _ => return Ok(false),
        };
        // Text/thinking type is declared by the delta itself as well. Tool deltas
        // require an initial block carrying the actual call ID and name.
        let block = self.blocks.get(&index);
        if block.is_some_and(|block| block.closed || block.kind != kind)
            || (kind == BlockKind::Tool && block.is_none())
        {
            return Err(AttemptFailure::invalid_stream());
        }
        let fragment = string(value, field).ok_or_else(AttemptFailure::invalid_stream)?;
        if kind == BlockKind::Tool {
            self.output
                .tool(index, None, None, fragment, names, now, emit)
        } else {
            Ok(self.output.text(index, fragment, segment, now, emit))
        }
    }

    pub fn finish(
        self,
        model: &str,
        names: &ToolNames<'_>,
        now: Instant,
    ) -> Result<AttemptReply, AttemptFailure> {
        if self
            .blocks
            .values()
            .any(|block| block.kind == BlockKind::Tool && !block.closed)
        {
            return Err(AttemptFailure::invalid_stream());
        }
        if !self.started && self.finish.is_none() && !self.output.has_progress() {
            return Err(AttemptFailure::new(
                FailureCategory::Retryable,
                FailureKind::MissingTerminal,
            ));
        }
        let fallback = if self.output.has_tools() {
            "tool_calls"
        } else {
            "stop"
        };
        let reason = self.finish.unwrap_or(fallback);
        let native = if self.collect_native && reason != "length" {
            self.native_blocks()
        } else {
            None
        };
        let message = self
            .output
            .finish(model, names, reason, self.usage.finish(), now)?;
        let continuation = native
            .and_then(|(entries, visible)| NativeReply::anthropic(entries, &visible, &message));
        Ok(AttemptReply {
            message,
            continuation,
        })
    }

    fn native_blocks(&self) -> Option<(Vec<NativeEntry>, String)> {
        if !self
            .blocks
            .values()
            .any(|block| block.kind == BlockKind::Thinking && !block.signature.is_empty())
        {
            return None;
        }
        let mut visible = String::new();
        let mut entries = Vec::with_capacity(self.blocks.len());
        for (&index, block) in &self.blocks {
            if !block.closed {
                return None;
            }
            entries.push(match block.kind {
                BlockKind::Text => {
                    let text = self.output.block_text(index, Segment::Text);
                    visible.push_str(text);
                    NativeEntry::Text(json!({"type":"text","text":text}))
                }
                BlockKind::Thinking if !block.signature.is_empty() => NativeEntry::Reasoning(json!({
                    "type":"thinking", "thinking":self.output.block_text(index, Segment::Thinking),
                    "signature":block.signature,
                })),
                BlockKind::Tool => NativeEntry::Tool { original_call_id: None, item_id: None },
                _ => return None,
            });
        }
        Some((entries, visible))
    }
}

#[derive(Default)]
struct UsageFields {
    seen: bool,
    uncached: Option<u64>,
    output: Option<u64>,
    cache_read: u64,
    cache_write: u64,
}

impl UsageFields {
    fn update(&mut self, value: Option<&Value>) {
        let Some(usage) = value
            .and_then(Value::as_object)
            .filter(|usage| !usage.is_empty())
        else {
            return;
        };
        self.seen = true;
        let value = |key| usage.get(key).and_then(Value::as_u64);
        self.uncached = value("input_tokens").or(self.uncached);
        self.output = value("output_tokens").or(self.output);
        self.cache_read = value("cache_read_input_tokens").unwrap_or(self.cache_read);
        self.cache_write = value("cache_creation_input_tokens").unwrap_or(self.cache_write);
    }

    fn finish(self) -> Option<Usage> {
        let prompt = self.uncached.and_then(|uncached| {
            uncached
                .checked_add(self.cache_read)?
                .checked_add(self.cache_write)
        });
        self.seen.then_some(Usage {
            prompt_tokens: prompt,
            completion_tokens: self.output,
            total_tokens: prompt
                .zip(self.output)
                .and_then(|(prompt, output)| prompt.checked_add(output)),
            cached_tokens: self.cache_read,
            cache_creation_tokens: self.cache_write,
        })
    }
}

fn block_index(value: &Value) -> Result<u64, AttemptFailure> {
    value.get("index").map_or(Ok(0), |index| {
        index.as_u64().ok_or_else(AttemptFailure::invalid_stream)
    })
}

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn stream_error(value: &Value) -> AttemptFailure {
    let category = match string(error_object(value), "type") {
        Some("overloaded_error" | "api_error" | "rate_limit_error") => FailureCategory::Retryable,
        _ if http_context_overflow(value) => FailureCategory::ContextOverflow,
        _ => FailureCategory::Fatal,
    };
    AttemptFailure::new(category, FailureKind::ProviderError)
}

pub(super) fn http_context_overflow(value: &Value) -> bool {
    let error = error_object(value);
    string(error, "type") == Some("invalid_request_error")
        && string(error, "message").is_some_and(|message| {
            let message = message.to_ascii_lowercase();
            message.starts_with("prompt is too long")
                || message.starts_with("input is too long for requested model")
        })
}
