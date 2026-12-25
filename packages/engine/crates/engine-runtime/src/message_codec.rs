//! Internal journal and context message format (M-01, M-02, M-05 through M-10).
//! Field names and optional output follow anywhere 3cf781d2's `message_to_dict`.
//! Persisted records must supply producer declarations such as `origin`,
//! `side_effect`, and `outcome`. The Python reader's coercions and constructor
//! defaults for those declarations are outside this format.

use std::{error::Error, fmt};

use anywhere_engine_core::{
    AgentMessageKind, AssistantMessage, Attachment, Fields, Message, ReminderSender, SummaryInfo,
    SystemMessage, SystemReminder, ToolCall, ToolMessage, ToolStatus, Usage, UserMessage,
    UserOrigin, Value as CoreValue,
};
use serde_json::{Map, Number, Value as Json};

type Object = Map<String, Json>;
type Result<T> = std::result::Result<T, MessageCodecError>;

/// A protocol error identifies a schema field or record without echoing input data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageCodecError {
    field: &'static str,
    problem: &'static str,
}

impl fmt::Display for MessageCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid persisted message at {}: {}",
            self.field, self.problem
        )
    }
}

impl Error for MessageCodecError {}

fn invalid(field: &'static str, problem: &'static str) -> MessageCodecError {
    MessageCodecError { field, problem }
}

/// Serialize one internal message for the journal or a recovered context.
pub fn encode_message(message: &Message) -> Result<Json> {
    let object = match message {
        Message::System(message) => message_object(
            "system",
            &message.content,
            message.timestamp,
            &message.metadata,
            [("source", message.source.as_str().into())],
        )?,
        Message::User(message) => encode_user(message)?,
        Message::SystemReminder(message) => encode_reminder(message)?,
        Message::SummaryInfo(message) => message_object(
            "summary-info",
            &message.content,
            message.timestamp,
            &message.metadata,
            [(
                "covered_until",
                message.covered_until.map_or(Json::Null, Json::from),
            )],
        )?,
        Message::Assistant(message) => encode_assistant(message)?,
        Message::Tool(message) => encode_tool(message)?,
    };
    Ok(Json::Object(object))
}

/// Deserialize one internal message. The caller owns the outer journal record
/// and any execution-local identity; neither is part of the message format.
pub fn decode_message(value: Json) -> Result<Message> {
    let mut record = Record::new(value, "message")?;
    let role = record.required("role", text)?;
    record.name = match role.as_str() {
        "system" => "system",
        "user" => "user",
        "system-reminder" => "system-reminder",
        "summary-info" => "summary-info",
        "assistant" => "assistant",
        "tool" => "tool",
        _ => return Err(invalid("role", "unknown role")),
    };
    let Common {
        content,
        timestamp,
        metadata,
    } = record.common()?;
    let message = match record.name {
        "system" => Message::System(SystemMessage {
            content,
            timestamp,
            metadata,
            source: record.required("source", text)?,
        }),
        "user" => Message::User(UserMessage {
            content,
            timestamp,
            metadata,
            origin: decode_user_origin(&mut record)?,
            attachments: record.required("attachments", attachments)?,
            mid_run: record.optional("mid_run", boolean)?.unwrap_or(false),
        }),
        "system-reminder" => Message::SystemReminder(decode_reminder(
            &mut record,
            Common {
                content,
                timestamp,
                metadata,
            },
        )?),
        "summary-info" => Message::SummaryInfo(SummaryInfo {
            content,
            timestamp,
            metadata,
            covered_until: record.nullable("covered_until", unsigned)?,
        }),
        "assistant" => Message::Assistant(AssistantMessage {
            content,
            timestamp,
            metadata,
            tool_calls: record.required("tool_calls", |value, field| {
                array(value, field, decode_call)
            })?,
            reasoning: record.required("reasoning", text)?,
            usage: record.nullable("usage", decode_usage)?,
            model: record.required("model", text)?,
            finished_reason: record.required("finished_reason", text)?,
            latency_ms: record.required("latency_ms", nonnegative)?,
            ttft_ms: record.required("ttft_ms", nonnegative)?,
            throughput_tps: record.required("throughput_tps", nonnegative)?,
            reasoning_ms: record.required("reasoning_ms", nonnegative)?,
            content_ms: record.required("content_ms", nonnegative)?,
            tool_ms: record.required("tool_ms", nonnegative)?,
            system_reminders: decode_appended_reminders(&mut record)?,
        }),
        "tool" => Message::Tool(ToolMessage {
            content,
            timestamp,
            metadata,
            tool_call_id: record.required("tool_call_id", text)?,
            tool_name: record.required("tool_name", text)?,
            is_error: record.required("is_error", boolean)?,
            execution_time_ms: record.required("execution_time_ms", nonnegative)?,
            duration_ms: record.nullable("duration_ms", nonnegative)?,
            attachments: record.required("attachments", attachments)?,
            outcome: record.required("outcome", tool_status)?,
            system_reminders: decode_appended_reminders(&mut record)?,
        }),
        _ => unreachable!("checked message role"),
    };
    record.finish()?;
    Ok(message)
}

fn message_object(
    role: &'static str,
    content: &str,
    timestamp: f64,
    metadata: &Fields,
    fields: impl IntoIterator<Item = (&'static str, Json)>,
) -> Result<Object> {
    Ok(object(
        [
            ("role", role.into()),
            ("content", content.into()),
            ("timestamp", encode_nonnegative("timestamp", timestamp)?),
            (
                "metadata",
                Json::Object(encode_object("metadata", metadata)?),
            ),
        ]
        .into_iter()
        .chain(fields),
    ))
}

fn object(fields: impl IntoIterator<Item = (&'static str, Json)>) -> Object {
    fields
        .into_iter()
        .map(|(name, value)| (name.into(), value))
        .collect()
}

fn encode_user(message: &UserMessage) -> Result<Object> {
    let origin = match &message.origin {
        UserOrigin::User => "user",
        UserOrigin::Product => "product",
        UserOrigin::Api => "api",
        UserOrigin::Agent { .. } => "agent",
    };
    let mut data = message_object(
        "user",
        &message.content,
        message.timestamp,
        &message.metadata,
        [
            ("origin", origin.into()),
            ("attachments", encode_attachments(&message.attachments)),
        ],
    )?;
    if let UserOrigin::Agent { agent_id, kind } = &message.origin {
        if agent_id.is_empty() {
            return Err(invalid("agent_id", "agent origin requires an identity"));
        }
        let kind = match kind {
            AgentMessageKind::Round => "round",
            AgentMessageKind::Result => "result",
            AgentMessageKind::Followup => "followup",
            AgentMessageKind::Notice => "notice",
        };
        data.insert("agent_id".into(), agent_id.as_str().into());
        data.insert("kind".into(), kind.into());
    }
    // M-11. Only step-boundary intake sets the flag; the run-opening batch and
    // legacy records omit it so their persisted shape stays unchanged.
    if message.mid_run {
        data.insert("mid_run".into(), true.into());
    }
    Ok(data)
}

fn decode_user_origin(record: &mut Record) -> Result<UserOrigin> {
    match record.required("origin", text)?.as_str() {
        "user" => Ok(UserOrigin::User),
        "product" => Ok(UserOrigin::Product),
        "api" => Ok(UserOrigin::Api),
        "agent" => {
            let agent_id = record.required("agent_id", text)?;
            if agent_id.is_empty() {
                return Err(invalid("agent_id", "agent origin requires an identity"));
            }
            let kind = match record.required("kind", text)?.as_str() {
                "round" => AgentMessageKind::Round,
                "result" => AgentMessageKind::Result,
                "followup" => AgentMessageKind::Followup,
                "notice" => AgentMessageKind::Notice,
                _ => return Err(invalid("kind", "unknown agent message kind")),
            };
            Ok(UserOrigin::Agent { agent_id, kind })
        }
        _ => Err(invalid("origin", "unknown user origin")),
    }
}

fn encode_reminder(note: &SystemReminder) -> Result<Object> {
    validate_delivery_origin(&note.kind, &note.payload)?;
    let mut data = message_object(
        "system-reminder",
        &note.content,
        note.timestamp,
        &note.metadata,
        [
            ("title", note.title.as_str().into()),
            ("kind", note.kind.as_str().into()),
            (
                "payload",
                Json::Object(encode_object("payload", &note.payload)?),
            ),
        ],
    )?;
    if let Some(sender) = note.by {
        let sender = match sender {
            ReminderSender::User => "user",
            ReminderSender::Parent => "parent",
        };
        data.insert("by".into(), sender.into());
    }
    Ok(data)
}

fn decode_reminder(record: &mut Record, common: Common) -> Result<SystemReminder> {
    let kind = record.required("kind", text)?;
    let payload = record.required("payload", decode_fields)?;
    validate_delivery_origin(&kind, &payload)?;
    let by = match record.optional("by", text)?.as_deref() {
        None | Some("") => None,
        Some("user") => Some(ReminderSender::User),
        Some("parent") => Some(ReminderSender::Parent),
        _ => return Err(invalid("by", "unknown reminder sender")),
    };
    Ok(SystemReminder {
        compaction_archive_directory: false,
        content: common.content,
        timestamp: common.timestamp,
        metadata: common.metadata,
        title: record.required("title", text)?,
        kind,
        payload,
        by,
    })
}

fn append_reminders(data: &mut Object, notes: &[SystemReminder]) -> Result<()> {
    if !notes.is_empty() {
        let notes = notes
            .iter()
            .map(|note| encode_reminder(note).map(Json::Object))
            .collect::<Result<Vec<_>>>()?;
        data.insert("system_reminders".into(), Json::Array(notes));
    }
    Ok(())
}

fn decode_appended_reminders(record: &mut Record) -> Result<Vec<SystemReminder>> {
    Ok(record
        .optional("system_reminders", |value, field| {
            array(value, field, |entry| {
                let mut note = Record::new(entry, "system-reminder")?;
                if note.required("role", text)? != "system-reminder" {
                    return Err(invalid(field, "appended message must be a system reminder"));
                }
                let common = note.common()?;
                let decoded = decode_reminder(&mut note, common)?;
                note.finish()?;
                Ok(decoded)
            })
        })?
        .unwrap_or_default())
}

fn encode_assistant(message: &AssistantMessage) -> Result<Object> {
    let calls = message
        .tool_calls
        .iter()
        .map(encode_call)
        .collect::<Result<_>>()?;
    let mut data = message_object(
        "assistant",
        &message.content,
        message.timestamp,
        &message.metadata,
        [
            ("tool_calls", Json::Array(calls)),
            ("reasoning", message.reasoning.as_str().into()),
            ("usage", message.usage.map_or(Json::Null, encode_usage)),
            ("model", message.model.as_str().into()),
            ("finished_reason", message.finished_reason.as_str().into()),
            (
                "latency_ms",
                encode_nonnegative("latency_ms", message.latency_ms)?,
            ),
            ("ttft_ms", encode_nonnegative("ttft_ms", message.ttft_ms)?),
            (
                "throughput_tps",
                encode_nonnegative("throughput_tps", message.throughput_tps)?,
            ),
            (
                "reasoning_ms",
                encode_nonnegative("reasoning_ms", message.reasoning_ms)?,
            ),
            (
                "content_ms",
                encode_nonnegative("content_ms", message.content_ms)?,
            ),
            ("tool_ms", encode_nonnegative("tool_ms", message.tool_ms)?),
        ],
    )?;
    append_reminders(&mut data, &message.system_reminders)?;
    Ok(data)
}

pub(crate) fn encode_usage(usage: Usage) -> Json {
    Json::Object(object([
        (
            "prompt_tokens",
            usage.prompt_tokens.map_or(Json::Null, Json::from),
        ),
        (
            "completion_tokens",
            usage.completion_tokens.map_or(Json::Null, Json::from),
        ),
        (
            "total_tokens",
            usage.total_tokens.map_or(Json::Null, Json::from),
        ),
        ("cached_tokens", usage.cached_tokens.into()),
        ("cache_creation_tokens", usage.cache_creation_tokens.into()),
    ]))
}

fn decode_usage(value: Json, field: &'static str) -> Result<Usage> {
    let mut record = Record::new(value, field)?;
    let usage = Usage {
        prompt_tokens: record.nullable("prompt_tokens", unsigned)?,
        completion_tokens: record.nullable("completion_tokens", unsigned)?,
        total_tokens: record.nullable("total_tokens", unsigned)?,
        cached_tokens: record.required("cached_tokens", unsigned)?,
        cache_creation_tokens: record.required("cache_creation_tokens", unsigned)?,
    };
    record.finish()?;
    Ok(usage)
}

fn encode_call(call: &ToolCall) -> Result<Json> {
    let mut data = object([
        ("id", call.id.as_str().into()),
        ("name", call.name.as_str().into()),
        ("arguments", Json::Object(encode_fields(&call.arguments)?)),
        ("side_effect", call.side_effect.into()),
    ]);
    if call.custom { data.insert("custom".into(), true.into()); }
    if !call.argument_error.is_empty() {
        data.insert("argument_error".into(), call.argument_error.as_str().into());
    }
    // Display-only. Omitted when absent so records without a title keep their shape.
    if let Some(title) = call.title.as_deref().filter(|title| !title.is_empty()) {
        data.insert("title".into(), title.into());
    }
    Ok(Json::Object(data))
}

fn decode_call(value: Json) -> Result<ToolCall> {
    let mut record = Record::new(value, "tool call")?;
    let call = ToolCall {
        custom: record.optional("custom", boolean)?.unwrap_or(false),
        id: record.required("id", text)?,
        name: record.required("name", text)?,
        arguments: record.required("arguments", decode_fields)?,
        side_effect: record.required("side_effect", boolean)?,
        inbox_wait_only: false,
        title: record
            .optional("title", text)?
            .filter(|title| !title.is_empty()),
        argument_error: record.optional("argument_error", text)?.unwrap_or_default(),
    };
    record.finish()?;
    Ok(call)
}

fn encode_tool(message: &ToolMessage) -> Result<Object> {
    let outcome = message.outcome.as_str();
    let mut data = message_object(
        "tool",
        &message.content,
        message.timestamp,
        &message.metadata,
        [
            ("tool_call_id", message.tool_call_id.as_str().into()),
            ("tool_name", message.tool_name.as_str().into()),
            ("is_error", message.is_error.into()),
            (
                "execution_time_ms",
                encode_nonnegative("execution_time_ms", message.execution_time_ms)?,
            ),
            ("attachments", encode_attachments(&message.attachments)),
            ("outcome", outcome.into()),
        ],
    )?;
    if let Some(duration) = message.duration_ms {
        data.insert(
            "duration_ms".into(),
            encode_nonnegative("duration_ms", duration)?,
        );
    }
    append_reminders(&mut data, &message.system_reminders)?;
    Ok(data)
}

fn tool_status(value: Json, field: &'static str) -> Result<ToolStatus> {
    match value.as_str() {
        Some("completed") => Ok(ToolStatus::Completed),
        Some("failed") => Ok(ToolStatus::Failed),
        Some("denied") => Ok(ToolStatus::Denied),
        Some("interrupted") => Ok(ToolStatus::Interrupted),
        Some("invalid_params") => Ok(ToolStatus::InvalidParams),
        Some("unknown") => Ok(ToolStatus::Unknown),
        _ => Err(invalid(field, "unknown tool outcome")),
    }
}

fn encode_attachments(attachments: &[Attachment]) -> Json {
    Json::Array(
        attachments
            .iter()
            .map(|attachment| {
                let mut data = object([
                    ("device_id", attachment.device_id.as_str().into()),
                    ("path", attachment.path.as_str().into()),
                    ("mime_type", attachment.mime_type.as_str().into()),
                    ("filename", attachment.filename.as_str().into()),
                    ("size", attachment.size.into()),
                ]);
                if let Some(uri) = &attachment.uri {
                    data.insert("uri".into(), uri.as_str().into());
                }
                if let Some(tokens) = attachment.tokens_estimated {
                    data.insert("tokens_estimated".into(), tokens.into());
                }
                Json::Object(data)
            })
            .collect(),
    )
}

fn attachments(value: Json, field: &'static str) -> Result<Vec<Attachment>> {
    array(value, field, |value| {
        let mut record = Record::new(value, "attachment")?;
        let attachment = Attachment {
            uri: record.nullable("uri", text)?,
            device_id: record.required("device_id", text)?,
            path: record.required("path", text)?,
            mime_type: record.required("mime_type", text)?,
            filename: record.required("filename", text)?,
            size: record.required("size", unsigned)?,
            tokens_estimated: record.nullable("tokens_estimated", unsigned)?,
        };
        if attachment.uri.is_some()
            && attachment.uri != anywhere_engine_store::resource_locator::device_file_uri(&attachment.device_id, &attachment.path)
        {
            return Err(invalid("attachment.uri", "does not match the Device file location"));
        }
        record.finish()?;
        Ok(attachment)
    })
}

// D-02, M-07. Only the producer's reserved origin envelope has an internal
// schema. All other payload fields remain opaque JSON values.
fn validate_delivery_origin(kind: &str, payload: &Fields) -> Result<()> {
    const FIELD: &str = "payload.origin";
    let origin = match payload.get("origin") {
        None | Some(CoreValue::Null) => return Ok(()),
        Some(CoreValue::Object(origin)) => origin,
        _ => return Err(invalid(FIELD, "expected an origin object or null")),
    };
    let identity =
        |key| matches!(origin.get(key), Some(CoreValue::String(text)) if !text.is_empty());
    if matches!(
        kind,
        "user_message" | "subagent_message" | "subagent_result"
    ) {
        if origin.len() == 1 && identity("agent_id") {
            return Ok(());
        }
        return Err(invalid(FIELD, "expected a nonempty agent identity"));
    }
    if kind != "background_process" {
        return Err(invalid(
            FIELD,
            "origin does not belong to this reminder kind",
        ));
    }

    const REQUIRED: &[&str] = &["process_id", "device_id", "call_id", "outcome"];
    const LIFECYCLE: &[&str] = &["reason", "stable_device_id", "runtime_instance_id"];
    const TIMING: &[&str] = &["started_at", "finished_at", "duration_ms"];
    let lifecycle = origin.contains_key("reason");
    if origin.keys().any(|key| {
        let key = key.as_str();
        !(REQUIRED.contains(&key) || TIMING.contains(&key) || lifecycle && LIFECYCLE.contains(&key))
    }) || !identity("process_id")
        || !identity("call_id")
        || !matches!(origin.get("device_id"), Some(CoreValue::String(_)))
    {
        return Err(invalid(FIELD, "invalid background origin fields"));
    }
    let outcome = match origin.get("outcome") {
        Some(CoreValue::String(outcome))
            if matches!(
                outcome.as_str(),
                "completed" | "failed" | "stopped" | "lost"
            ) =>
        {
            outcome
        }
        _ => return Err(invalid(FIELD, "unknown background outcome")),
    };
    if lifecycle
        && (outcome != "lost"
            || !identity("stable_device_id")
            || !identity("runtime_instance_id")
            || !matches!(origin.get("reason"), Some(CoreValue::String(value)) if value == "runtime_ended"))
    {
        return Err(invalid(FIELD, "invalid background lifecycle declaration"));
    }
    for &key in TIMING {
        match origin.get(key) {
            None | Some(CoreValue::Null | CoreValue::Unsigned(_)) => (),
            Some(CoreValue::Integer(value)) if *value >= 0 => (),
            Some(CoreValue::Float(value)) if value.is_finite() && *value >= 0.0 => (),
            _ => return Err(invalid(FIELD, "invalid background timing value")),
        }
    }
    let known = |key| !matches!(origin.get(key), None | Some(CoreValue::Null));
    if (known("finished_at") || known("duration_ms")) && !TIMING.iter().all(|&key| known(key)) {
        return Err(invalid(FIELD, "incomplete background exit timing"));
    }
    Ok(())
}

struct Common {
    content: String,
    timestamp: f64,
    metadata: Fields,
}

/// Every field read consumes its key. Any remaining key is outside the record's schema.
struct Record {
    name: &'static str,
    fields: Object,
}

impl Record {
    fn new(value: Json, name: &'static str) -> Result<Self> {
        let Json::Object(fields) = value else {
            return Err(invalid(name, "expected an object"));
        };
        Ok(Self { name, fields })
    }

    fn common(&mut self) -> Result<Common> {
        Ok(Common {
            content: self.required("content", text)?,
            // M-10: a historical timestamp may be absent, which denotes unknown.
            timestamp: self.optional("timestamp", nonnegative)?.unwrap_or_default(),
            metadata: self.required("metadata", decode_fields)?,
        })
    }

    fn required<T>(
        &mut self,
        key: &'static str,
        parse: impl FnOnce(Json, &'static str) -> Result<T>,
    ) -> Result<T> {
        self.optional(key, parse)?
            .ok_or(invalid(key, "missing required field"))
    }

    fn optional<T>(
        &mut self,
        key: &'static str,
        parse: impl FnOnce(Json, &'static str) -> Result<T>,
    ) -> Result<Option<T>> {
        self.fields
            .remove(key)
            .map(|value| parse(value, key))
            .transpose()
    }

    fn nullable<T>(
        &mut self,
        key: &'static str,
        parse: impl FnOnce(Json, &'static str) -> Result<T>,
    ) -> Result<Option<T>> {
        match self.fields.remove(key) {
            None | Some(Json::Null) => Ok(None),
            Some(value) => parse(value, key).map(Some),
        }
    }

    fn finish(self) -> Result<()> {
        if self.fields.is_empty() {
            Ok(())
        } else {
            Err(invalid(self.name, "unknown field"))
        }
    }
}

fn text(value: Json, field: &'static str) -> Result<String> {
    match value {
        Json::String(text) => Ok(text),
        _ => Err(invalid(field, "expected a string")),
    }
}

fn boolean(value: Json, field: &'static str) -> Result<bool> {
    value.as_bool().ok_or(invalid(field, "expected a boolean"))
}

fn unsigned(value: Json, field: &'static str) -> Result<u64> {
    value
        .as_u64()
        .ok_or(invalid(field, "expected a nonnegative integer"))
}

fn nonnegative(value: Json, field: &'static str) -> Result<f64> {
    value
        .as_f64()
        .filter(|number| {
            number.is_finite()
                && *number >= 0.0
                && value
                    .as_u64()
                    .is_none_or(|integer| *number as u128 == u128::from(integer))
        })
        .ok_or(invalid(
            field,
            "expected a finite nonnegative number representable as f64",
        ))
}

fn encode_nonnegative(field: &'static str, value: f64) -> Result<Json> {
    if value < 0.0 {
        return Err(invalid(field, "expected a nonnegative number"));
    }
    encode_float(field, value)
}

fn encode_float(field: &'static str, value: f64) -> Result<Json> {
    Number::from_f64(value)
        .map(Json::Number)
        .ok_or(invalid(field, "expected a finite number"))
}

fn array<T>(
    value: Json,
    field: &'static str,
    element: impl FnMut(Json) -> Result<T>,
) -> Result<Vec<T>> {
    match value {
        Json::Array(values) => values.into_iter().map(element).collect(),
        _ => Err(invalid(field, "expected an array")),
    }
}

/// Serialize tool arguments for both a message's call declaration and `tool.dispatched`.
pub fn encode_fields(fields: &Fields) -> Result<Object> {
    encode_object("arguments", fields)
}

fn encode_object(field: &'static str, fields: &Fields) -> Result<Object> {
    fields
        .iter()
        .map(|(key, value)| Ok((key.clone(), encode_value(field, value)?)))
        .collect()
}

fn encode_value(field: &'static str, value: &CoreValue) -> Result<Json> {
    Ok(match value {
        CoreValue::Null => Json::Null,
        CoreValue::Bool(value) => (*value).into(),
        CoreValue::Integer(value) => (*value).into(),
        CoreValue::Unsigned(value) => (*value).into(),
        CoreValue::Float(value) => encode_float(field, *value)?,
        CoreValue::String(value) => value.as_str().into(),
        CoreValue::Array(values) => Json::Array(
            values
                .iter()
                .map(|value| encode_value(field, value))
                .collect::<Result<_>>()?,
        ),
        CoreValue::Object(fields) => Json::Object(encode_object(field, fields)?),
    })
}

pub(crate) fn decode_fields(value: Json, field: &'static str) -> Result<Fields> {
    let Json::Object(values) = value else {
        return Err(invalid(field, "expected an object"));
    };
    values
        .into_iter()
        .map(|(key, value)| Ok((key, decode_value(field, value)?)))
        .collect()
}

fn decode_value(field: &'static str, value: Json) -> Result<CoreValue> {
    Ok(match value {
        Json::Null => CoreValue::Null,
        Json::Bool(value) => CoreValue::Bool(value),
        Json::Number(value) => {
            // Native JSON has one integer representation for the i64/u64 overlap.
            // Use the same signed-first canonical form as the model port.
            if let Some(number) = value.as_i64() {
                CoreValue::Integer(number)
            } else if let Some(number) = value.as_u64() {
                CoreValue::Unsigned(number)
            } else if let Some(number) = value.as_f64().filter(|number| number.is_finite()) {
                CoreValue::Float(number)
            } else {
                return Err(invalid(field, "unsupported JSON number"));
            }
        }
        Json::String(value) => CoreValue::String(value),
        Json::Array(values) => CoreValue::Array(
            values
                .into_iter()
                .map(|value| decode_value(field, value))
                .collect::<Result<_>>()?,
        ),
        object @ Json::Object(_) => CoreValue::Object(decode_fields(object, field)?),
    })
}
