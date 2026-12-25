//! Portable creation messages (F-09). Defaults match the persisted kernel message format.

use std::collections::{HashMap, HashSet};

use serde_json::{
    Map, Value, json,
    value::{RawValue, to_raw_value},
};

use crate::store::StoreError;

type Fields = Map<String, Value>;
type Result<T> = std::result::Result<T, StoreError>;
const INVALID: StoreError = StoreError::InvalidIdentity;
const COMMON: &[&str] = &["role", "content", "timestamp", "metadata"];
const ASSISTANT_TIMES: &[&str] = &[
    "latency_ms",
    "ttft_ms",
    "throughput_tps",
    "reasoning_ms",
    "content_ms",
    "tool_ms",
];

/// Validated and canonicalized background in the caller's original message order.
#[derive(Default)]
pub struct CreationBackground(Vec<Box<RawValue>>);

impl CreationBackground {
    pub fn new(messages: Vec<Value>) -> Result<Self> {
        Self::new_located(messages).map_err(|_| INVALID)
    }

    /// Reports the original message index for an invalid background entry.
    pub fn new_located(mut messages: Vec<Value>) -> std::result::Result<Self, usize> {
        for (index, message) in messages.iter_mut().enumerate() {
            normalize_message(message, false).map_err(|_| index)?;
            message.sort_all_objects();
        }
        complete_tool_batches(&messages)?;
        messages
            .iter()
            .enumerate()
            .map(|(index, message)| to_raw_value(message).map_err(|_| index))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(Self)
    }

    pub(crate) fn messages(&self) -> &[Box<RawValue>] {
        &self.0
    }

    pub(crate) fn matches_stored(&self, raw: Option<&RawValue>) -> Result<bool> {
        let original: Option<Vec<&RawValue>> = raw
            .map(|raw| serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState))
            .transpose()?
            .flatten();
        let original = original.as_deref().unwrap_or_default();
        if original
            .iter()
            .any(|message| !message.get().starts_with('{'))
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(self.0.len() == original.len()
            && self
                .0
                .iter()
                .zip(original)
                .all(|(left, right)| left.get() == right.get()))
    }
}

fn normalize_message(message: &mut Value, reminder_only: bool) -> Result<()> {
    let fields = message.as_object_mut().ok_or(INVALID)?;
    let role = text(fields, "role").ok_or(INVALID)?;
    if reminder_only && role != "system-reminder" {
        return Err(INVALID);
    }
    let (role, extras): (_, &[&str]) = match role {
        "user" => ("user", &["origin", "agent_id", "kind", "attachments"]),
        "assistant" => (
            "assistant",
            &[
                "tool_calls",
                "reasoning",
                "continuation",
                "usage",
                "model",
                "finished_reason",
                "latency_ms",
                "ttft_ms",
                "throughput_tps",
                "reasoning_ms",
                "content_ms",
                "tool_ms",
                "system_reminders",
            ],
        ),
        "tool" => (
            "tool",
            &[
                "tool_call_id",
                "tool_name",
                "is_error",
                "execution_time_ms",
                "duration_ms",
                "outcome",
                "attachments",
                "system_reminders",
            ],
        ),
        "system-reminder" => ("system-reminder", &["title", "kind", "by", "payload"]),
        "summary-info" => ("summary-info", &["covered_until"]),
        _ => return Err(INVALID),
    };
    if fields
        .keys()
        .any(|key| !COMMON.contains(&key.as_str()) && !extras.contains(&key.as_str()))
        || text(fields, "content").is_none()
    {
        return Err(INVALID);
    }
    float(fields, "timestamp")?;
    extension(fields, "metadata")?;
    match role {
        "user" => {
            if !matches!(
                default_text(fields, "origin", "user")?,
                "user" | "product" | "api" | "agent"
            ) {
                return Err(INVALID);
            }
            let from_agent = text(fields, "origin") == Some("agent");
            let agent = default_text(fields, "agent_id", "")?.is_empty();
            let kind = default_text(fields, "kind", "")?;
            if from_agent {
                if agent || !matches!(kind, "round" | "result" | "followup" | "notice") {
                    return Err(INVALID);
                }
            } else {
                if !agent || !kind.is_empty() {
                    return Err(INVALID);
                }
                fields.remove("agent_id");
                fields.remove("kind");
            }
            attachments(fields)?;
        }
        "assistant" => {
            if !default_text(fields, "reasoning", "")?.is_empty()
                || fields
                    .remove("continuation")
                    .is_some_and(|value| !value.as_object().is_some_and(Map::is_empty))
            {
                return Err(INVALID);
            }
            for call in array(fields, "tool_calls")? {
                let call = record(call, &["id", "name", "arguments", "side_effect"])?;
                required_nonempty(call, "id")?;
                required_nonempty(call, "name")?;
                extension(call, "arguments")?;
                flag(call, "side_effect", true)?;
            }
            default_text(fields, "model", "")?;
            default_text(fields, "finished_reason", "")?;
            for &key in ASSISTANT_TIMES {
                float(fields, key)?;
            }
            normalize_usage(fields)?;
            reminders(fields)?;
        }
        "tool" => {
            required_nonempty(fields, "tool_call_id")?;
            required_nonempty(fields, "tool_name")?;
            flag(fields, "is_error", false)?;
            float(fields, "execution_time_ms")?;
            if fields
                .get("duration_ms")
                .is_some_and(|value| !value.is_null())
            {
                float(fields, "duration_ms")?;
            } else {
                fields.remove("duration_ms");
            }
            let outcome = default_text(fields, "outcome", "completed")?;
            if !matches!(
                outcome,
                "completed" | "failed" | "denied" | "interrupted" | "invalid_params" | "unknown"
            ) {
                return Err(INVALID);
            }
            attachments(fields)?;
            reminders(fields)?;
        }
        "system-reminder" => {
            default_text(fields, "title", "")?;
            default_text(fields, "kind", "")?;
            match default_text(fields, "by", "")? {
                "" => {
                    fields.remove("by");
                }
                "user" | "parent" => {}
                _ => return Err(INVALID),
            }
            extension(fields, "payload")?;
            validate_reminder_origin(fields)?;
        }
        "summary-info" => {
            if !fields
                .entry("covered_until")
                .or_insert(Value::Null)
                .is_null()
            {
                return Err(INVALID);
            }
        }
        _ => unreachable!("validated role"),
    }
    Ok(())
}

fn complete_tool_batches(messages: &[Value]) -> std::result::Result<(), usize> {
    let mut declared = HashSet::new();
    let mut expected = HashMap::new();
    let mut assistant_index = 0;
    for (index, message) in messages.iter().enumerate() {
        match message["role"].as_str() {
            Some("tool") => {
                let id = message["tool_call_id"].as_str().ok_or(index)?;
                if expected.remove(id) != message["tool_name"].as_str() {
                    return Err(index);
                }
            }
            role => {
                if !expected.is_empty() {
                    return Err(assistant_index);
                }
                if role == Some("assistant") {
                    assistant_index = index;
                    for call in message["tool_calls"].as_array().ok_or(index)? {
                        let id = call["id"].as_str().ok_or(index)?;
                        if !declared.insert(id) {
                            return Err(index);
                        }
                        expected.insert(id, call["name"].as_str().ok_or(index)?);
                    }
                }
            }
        }
    }
    if !expected.is_empty() {
        return Err(assistant_index);
    }
    Ok(())
}

fn attachments(fields: &mut Fields) -> Result<()> {
    for item in array(fields, "attachments")? {
        let item = record(
            item,
            &[
                "device_id",
                "path",
                "uri",
                "mime_type",
                "filename",
                "size",
                "tokens_estimated",
            ],
        )?;
        let device = text(item, "device_id").ok_or(INVALID)?;
        let path = text(item, "path").ok_or(INVALID)?;
        let uri = crate::resource_locator::device_file_uri(device, path);
        if item.contains_key("uri") && text(item, "uri") != uri.as_deref() {
            return Err(INVALID);
        }
        default_text(item, "mime_type", "")?;
        default_text(item, "filename", "")?;
        unsigned(item, "size", false)?;
        if item
            .get("tokens_estimated")
            .is_some_and(|value| !value.is_null())
        {
            unsigned(item, "tokens_estimated", false)?;
        } else {
            item.remove("tokens_estimated");
        }
    }
    Ok(())
}

fn normalize_usage(fields: &mut Fields) -> Result<()> {
    let usage = fields.entry("usage").or_insert(Value::Null);
    if usage.is_null() || usage.as_object().is_some_and(Map::is_empty) {
        *usage = Value::Null;
        return Ok(());
    }
    let nullable = ["prompt_tokens", "completion_tokens", "total_tokens"];
    let required = ["cached_tokens", "cache_creation_tokens"];
    let usage = usage.as_object_mut().ok_or(INVALID)?;
    if usage
        .keys()
        .any(|key| !nullable.contains(&key.as_str()) && !required.contains(&key.as_str()))
    {
        return Err(INVALID);
    }
    for key in nullable {
        unsigned(usage, key, true)?;
    }
    for key in required {
        unsigned(usage, key, false)?;
    }
    Ok(())
}

fn reminders(fields: &mut Fields) -> Result<()> {
    if let Some(notes) = fields.get_mut("system_reminders") {
        let notes = notes.as_array_mut().ok_or(INVALID)?;
        if notes.is_empty() {
            fields.remove("system_reminders");
        } else {
            for note in notes {
                normalize_message(note, true)?;
            }
        }
    }
    Ok(())
}

// The reminder payload is opaque except for the producer-declared delivery origin (D-02).
fn validate_reminder_origin(fields: &Fields) -> Result<()> {
    let Some(origin) = fields["payload"]
        .get("origin")
        .filter(|value| !value.is_null())
    else {
        return Ok(());
    };
    let origin = origin.as_object().ok_or(INVALID)?;
    let kind = text(fields, "kind").ok_or(INVALID)?;
    if matches!(
        kind,
        "user_message" | "subagent_message" | "subagent_result"
    ) {
        return if origin.len() == 1 {
            required_nonempty(origin, "agent_id")
        } else {
            Err(INVALID)
        };
    }
    if kind != "background_process" {
        return Err(INVALID);
    }
    let outcome = text(origin, "outcome")
        .filter(|s| matches!(*s, "completed" | "failed" | "stopped" | "lost"))
        .ok_or(INVALID)?;
    text(origin, "device_id").ok_or(INVALID)?;
    required_nonempty(origin, "process_id")?;
    required_nonempty(origin, "call_id")?;
    let lifecycle = origin.contains_key("reason");
    if lifecycle {
        if outcome != "lost" || text(origin, "reason") != Some("runtime_ended") {
            return Err(INVALID);
        }
        required_nonempty(origin, "stable_device_id")?;
        required_nonempty(origin, "runtime_instance_id")?;
    }
    let timing = ["started_at", "finished_at", "duration_ms"];
    for (key, value) in origin {
        match key.as_str() {
            "process_id" | "device_id" | "call_id" | "outcome" => {}
            "reason" | "stable_device_id" | "runtime_instance_id" if lifecycle => {}
            key if timing.contains(&key) && (value.is_null() || nonnegative(value).is_some()) => {}
            _ => return Err(INVALID),
        }
    }
    let known = |key| origin.get(key).is_some_and(|value| !value.is_null());
    if (known("finished_at") || known("duration_ms")) && !timing.into_iter().all(known) {
        return Err(INVALID);
    }
    Ok(())
}

fn record<'a>(value: &'a mut Value, keys: &[&str]) -> Result<&'a mut Fields> {
    let fields = value.as_object_mut().ok_or(INVALID)?;
    if fields.keys().any(|key| !keys.contains(&key.as_str())) {
        return Err(INVALID);
    }
    Ok(fields)
}

fn text<'a>(fields: &'a Fields, key: &str) -> Option<&'a str> {
    fields.get(key)?.as_str()
}

fn required_nonempty(fields: &Fields, key: &str) -> Result<()> {
    text(fields, key)
        .filter(|text| !text.is_empty())
        .map(|_| ())
        .ok_or(INVALID)
}

fn default_text<'a>(fields: &'a mut Fields, key: &str, default: &str) -> Result<&'a str> {
    fields
        .entry(key)
        .or_insert_with(|| Value::from(default))
        .as_str()
        .ok_or(INVALID)
}

fn flag(fields: &mut Fields, key: &str, default: bool) -> Result<()> {
    fields
        .entry(key)
        .or_insert(Value::Bool(default))
        .as_bool()
        .map(|_| ())
        .ok_or(INVALID)
}

fn nonnegative(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .filter(|number| number.is_finite() && *number >= 0.0)
}

fn float(fields: &mut Fields, key: &str) -> Result<()> {
    let value = fields.entry(key).or_insert_with(|| json!(0.0));
    *value = json!(nonnegative(value).ok_or(INVALID)?);
    Ok(())
}

fn unsigned(fields: &mut Fields, key: &str, nullable: bool) -> Result<()> {
    let value = fields.entry(key).or_insert_with(|| json!(0));
    if !(nullable && value.is_null()) {
        *value = Value::from(exact_nonnegative_integer(value).ok_or(INVALID)?);
    }
    Ok(())
}

fn exact_nonnegative_integer(value: &Value) -> Option<u64> {
    let Value::Number(number) = value else {
        return None;
    };
    if let Some(number) = number.as_u64() {
        return Some(number);
    }
    // JSON Schema integers also accept exact forms such as 1.0 and 1e2.
    let repr = number.as_str();
    let boundary = repr.find(['e', 'E']).unwrap_or(repr.len());
    let (mantissa, exponent) = repr.split_at(boundary);
    let negative = mantissa.starts_with('-');
    let mantissa = mantissa.trim_start_matches('-');
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let mut digits = String::with_capacity(whole.len() + fraction.len());
    digits.push_str(whole);
    digits.push_str(fraction);
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    if negative {
        return None;
    }
    let exponent = exponent
        .get(1..)
        .map_or(Some(0), |value| value.parse::<i64>().ok())?;
    let shift = exponent.checked_sub(i64::try_from(fraction.len()).ok()?)?;
    if shift < 0 {
        let end = digits
            .len()
            .checked_sub(usize::try_from(shift.unsigned_abs()).ok()?)?;
        if digits.as_bytes()[end..].iter().any(|byte| *byte != b'0') {
            return None;
        }
        digits[..end].parse().ok()
    } else {
        let multiplier = 10_u64.checked_pow(u32::try_from(shift).ok()?)?;
        digits.parse::<u64>().ok()?.checked_mul(multiplier)
    }
}

fn array<'a>(fields: &'a mut Fields, key: &str) -> Result<&'a mut Vec<Value>> {
    fields
        .entry(key)
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or(INVALID)
}

fn extension(fields: &mut Fields, key: &str) -> Result<()> {
    let value = fields
        .entry(key)
        .or_insert_with(|| Value::Object(Map::new()));
    if !value.is_object() {
        return Err(INVALID);
    }
    validate_json([&*value], true)
}

/// Keep V-25 session metadata opaque while enforcing its finite-number contract.
pub(super) fn validate_session_metadata(fields: &Fields) -> Result<()> {
    validate_json(fields.values(), false)
}

fn validate_json<'a>(
    values: impl IntoIterator<Item = &'a Value>,
    reject_credential_envelopes: bool,
) -> Result<()> {
    let mut values: Vec<_> = values.into_iter().collect();
    while let Some(value) = values.pop() {
        match value {
            Value::Object(object) => {
                // These are reserved engine markers. Other keys in extension data
                // belong to the product and are filtered only at the public boundary.
                if reject_credential_envelopes
                    && ["$enc", "$secret", "$encrypted"]
                        .iter()
                        .any(|key| object.contains_key(*key))
                {
                    return Err(INVALID);
                }
                values.extend(object.values());
            }
            Value::Array(items) => values.extend(items),
            Value::Number(number) if !number.as_f64().is_some_and(f64::is_finite) => {
                return Err(INVALID);
            }
            _ => {}
        }
    }
    Ok(())
}
