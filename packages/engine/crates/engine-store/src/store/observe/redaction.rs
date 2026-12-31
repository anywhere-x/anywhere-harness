use std::collections::BTreeMap;

use serde_json::{Map, Value, json, value::RawValue};

use crate::store::StoreError;

use super::projection_fields::{compact_instruction, secret_field};
use super::session::TimelineKind;

type Fields = Map<String, Value>;
pub(crate) type RawFields<'a> = BTreeMap<String, &'a RawValue>;
const WORK_CARD_FORMAT_VERSION: i64 = 1;

pub(crate) fn raw_fields(raw: &str) -> Result<RawFields<'_>, StoreError> {
    serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)
}

pub(crate) fn decode_timeline_card(
    kind: TimelineKind,
    run_id: Option<&str>,
    key: &str,
    payload: &str,
) -> Result<Fields, StoreError> {
    let mut raw = raw_fields(payload)?;
    let digest = raw.remove("result_digest");
    if let Some(version) = raw.get("work_format_version") {
        let version = serde_json::from_str::<i64>(version.get())
            .map_err(|_| StoreError::InconsistentState)?;
        if version != WORK_CARD_FORMAT_VERSION {
            return Err(StoreError::UnsupportedJournalFormat);
        }
    }
    if raw.contains_key("work_format_version") || raw.contains_key("result_seq") || digest.is_some()
    {
        let digest = digest
            .and_then(|value| serde_json::from_str::<&str>(value.get()).ok())
            .ok_or(StoreError::InconsistentState)?;
        let verified = digest == tool_card_digest(run_id, key, &raw)?;
        if !verified {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(stored_card_source(kind, &raw))
}

pub(crate) fn tool_card_digest(
    run_id: Option<&str>,
    key: &str,
    fields: &BTreeMap<String, impl serde::Serialize>,
) -> Result<String, StoreError> {
    let content =
        serde_json::to_string(&(run_id, key, fields)).map_err(|_| StoreError::InconsistentState)?;
    Ok(crate::store::journal::content_digest(&content))
}

/// Derive the Runtime configuration from a committed catalogue declaration.
/// Legacy rows already store the Runtime shape.
pub(crate) fn catalog_observation_config(
    config: &RawFields<'_>,
) -> Result<Option<Fields>, StoreError> {
    use crate::store::admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT};

    let Some(format) = config.get(CONFIG_INPUT_FORMAT) else {
        return Ok(None);
    };
    if format.get().parse::<i64>().ok() != Some(PENDING_INPUT_FORMAT) {
        return Err(StoreError::InconsistentState);
    }
    let declaration = config
        .iter()
        .map(|(name, value)| {
            let field =
                serde_json::from_str(value.get()).map_err(|_| StoreError::InconsistentState)?;
            Ok((name.clone(), field))
        })
        .collect::<Result<Fields, StoreError>>()?;
    crate::store::catalog_config::resolve(&declaration)
        .map(Some)
        .map_err(|_| StoreError::InconsistentState)
}

pub(crate) fn selected_fields(raw: &RawFields<'_>, keys: &[&str]) -> Fields {
    keys.iter()
        .filter_map(|&key| {
            let value = raw.get(key)?;
            let decoded = match key {
                "metadata" | "arguments" | "payload" => raw_extension(value, 0),
                "failed_sources" => raw_array(value, |item| raw_scalars(item, &["name", "reason"])),
                "message" => decode_message_field(value.get()).map(Value::Object),
                "messages" => raw_array(value, |item| {
                    decode_message_field(item.get()).map(Value::Object)
                }),
                "system_reminders" => raw_array(value, |item| {
                    raw_record(
                        item,
                        &[
                            "role",
                            "content",
                            "timestamp",
                            "metadata",
                            "title",
                            "kind",
                            "payload",
                            "by",
                        ],
                    )
                    .filter(|reminder| {
                        reminder.get("role").and_then(Value::as_str) == Some("system-reminder")
                    })
                }),
                "tool_calls" => raw_array(value, |item| {
                    raw_record(item, &["id", "name", "title", "arguments", "side_effect"])
                }),
                "attachments" => raw_array(value, |item| {
                    raw_record(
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
                    )
                }),
                "sources" => raw_array(value, |item| {
                    raw_record(item, &["name", "kind", "status", "reason", "tool_count"])
                }),
                "replaces" => raw_array(value, raw_scalar),
                "trigger" if value.get().starts_with('{') => {
                    raw_record(value, &["kind", "request_id"])
                }
                "stop_reason" => raw_record(value, &["kind", "text"]),
                "reason" if value.get().starts_with('{') => raw_record(value, REASON_KEYS),
                "file_changes" => raw_array(value, |item| {
                    raw_record(
                        item,
                        &[
                            "path",
                            "from_path",
                            "device_id",
                            "uri",
                            "change",
                            "outcome",
                            "edit_outcome",
                            "added",
                            "removed",
                            "patch",
                            "patch_truncated",
                        ],
                    )
                }),
                "file_change" => raw_record(
                    value,
                    &[
                        "path",
                        "device_id",
                        "uri",
                        "change",
                        "added",
                        "removed",
                        "patch",
                        "patch_truncated",
                    ],
                ),
                "background_process" => raw_record(
                    value,
                    &[
                        "process_id",
                        "workspace",
                        "note",
                        "device_id",
                        "log_uri",
                        "registered_at",
                    ],
                ),
                "action" => raw_record(value, &["name", "title", "arguments"]),
                "archive" => raw_record(value, &["uri", "name"]),
                "block" => raw_record(value, &["kind", "payload"]),
                "approval_request" | "approval_result" | "wait_request" | "wait_result" => {
                    raw_record(value, BLOCK_KEYS)
                }
                "timing" => raw_record(value, &["first_token_ms", "text_first_ms", "duration_ms"]),
                "usage" => raw_record(
                    value,
                    &[
                        "prompt_tokens",
                        "completion_tokens",
                        "total_tokens",
                        "cached_tokens",
                        "cache_creation_tokens",
                        "cache_hit_rate",
                    ],
                ),
                "origin" if value.get().starts_with('{') => raw_record(value, ORIGIN_KEYS),
                _ => raw_scalar(value),
            }?;
            Some((key.to_owned(), decoded))
        })
        .collect()
}

fn raw_scalar(value: &RawValue) -> Option<Value> {
    if value.get().starts_with(['{', '[']) {
        return None;
    }
    serde_json::from_str(value.get()).ok()
}

fn raw_record(value: &RawValue, keys: &[&str]) -> Option<Value> {
    if value.get() == "null" {
        return Some(Value::Null);
    }
    Some(Value::Object(selected_fields(
        &raw_fields(value.get()).ok()?,
        keys,
    )))
}

pub(crate) fn raw_array(
    value: &RawValue,
    item: impl Fn(&RawValue) -> Option<Value>,
) -> Option<Value> {
    let items = serde_json::from_str::<Vec<&RawValue>>(value.get()).ok()?;
    Some(Value::Array(items.into_iter().filter_map(item).collect()))
}

/// A flat object of which only the named scalar members travel (`code`, `message`, …). Unlike
/// `raw_record` this never re-enters `selected_fields`, so a member named like a kernel-message
/// field (`message`) is read as the plain scalar it is here.
fn raw_scalars(value: &RawValue, keys: &[&str]) -> Option<Value> {
    let fields = raw_fields(value.get()).ok()?;
    Some(Value::Object(
        keys.iter()
            .filter_map(|key| Some(((*key).to_owned(), raw_scalar(fields.get(*key)?)?)))
            .collect(),
    ))
}

pub(crate) fn raw_extension(raw: &RawValue, depth: usize) -> Option<Value> {
    raw_public_tree(raw, depth, secret_field)
}

fn raw_public_tree(raw: &RawValue, depth: usize, private_field: fn(&str) -> bool) -> Option<Value> {
    // Walk JSON without deserializing credential envelopes or recursing unboundedly.
    match raw.get().as_bytes().first().copied()? {
        b'{' if depth == 192 => Some(json!({})),
        b'[' if depth == 192 => Some(json!([])),
        b'{' => {
            let fields = raw_fields(raw.get()).ok()?;
            if ["$secret", "$encrypted", "$enc"]
                .iter()
                .any(|key| fields.contains_key(*key))
            {
                return Some(json!({}));
            }
            Some(Value::Object(
                fields
                    .into_iter()
                    .filter_map(|(key, value)| {
                        if private_field(&key) {
                            return None;
                        }
                        Some((key, raw_public_tree(value, depth + 1, private_field)?))
                    })
                    .collect(),
            ))
        }
        b'[' => raw_array(raw, |value| {
            raw_public_tree(value, depth + 1, private_field)
        }),
        _ => raw_scalar(raw),
    }
}

fn private_config_field(key: &str) -> bool {
    secret_field(key) || matches!(key, "headers" | "env" | "auth_secret" | "meta")
}

fn redact_config_endpoints(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if let ("url" | "base_url" | "source_uri" | "download_url", Value::String(text)) =
                    (key.as_str(), &mut *value)
                {
                    if let Some((scheme, address)) = text.split_once("://") {
                        let address = address.split(['?', '#']).next().unwrap_or_default();
                        let (authority, path) = address.split_once('/').unwrap_or((address, ""));
                        let host = authority.rsplit('@').next().unwrap_or_default();
                        let path = if address.contains('/') {
                            format!("/{path}")
                        } else {
                            String::new()
                        };
                        *text = format!("{scheme}://{host}{path}");
                    }
                } else {
                    redact_config_endpoints(value);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_config_endpoints),
        _ => {}
    }
}

pub(crate) fn decode_public_metadata(raw: &str) -> Result<Option<Fields>, StoreError> {
    let raw: &RawValue = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    match raw_extension(raw, 0) {
        Some(Value::Object(fields)) => Ok(Some(fields)),
        Some(Value::Null) => Ok(None),
        _ => Err(StoreError::InconsistentState),
    }
}

pub(crate) fn decode_message_field(raw: &str) -> Option<Fields> {
    let fields = raw_fields(raw).ok()?;
    let role = serde_json::from_str::<String>(fields.get("role")?.get()).ok()?;
    let mut out = selected_fields(&fields, &["role", "content", "timestamp", "metadata"]);
    let specific: &[&str] = match role.as_str() {
        "user" => &["origin", "agent_id", "kind", "mid_run", "attachments"],
        "assistant" => &[
            "tool_calls",
            "usage",
            "reasoning",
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
        "tool" => &[
            "tool_call_id",
            "tool_name",
            "outcome",
            "execution_time_ms",
            "duration_ms",
            "is_error",
            "attachments",
            "system_reminders",
        ],
        "system-reminder" => &["payload", "title", "kind", "by"],
        "summary-info" => &["covered_until"],
        "system" => &["source"],
        _ => return None,
    };
    out.extend(selected_fields(&fields, specific));
    Some(out)
}

const BLOCK_KEYS: &[&str] = &[
    "block_id", "call_id", "reviewer", "awaiting", "outcome", "reason", "result", "deadline",
    "block",
];
const ORIGIN_KEYS: &[&str] = &[
    "kind",
    "session_id",
    "agent_id",
    "run_id",
    "call_id",
    "request_id",
    "delivery_id",
    "process_id",
    "device_id",
    "outcome",
    "reason",
    "stable_device_id",
    "runtime_instance_id",
    "started_at",
    "finished_at",
    "duration_ms",
    "source_agent_id",
    "source_run_id",
    "source_call_id",
];
const TOOL_KEYS: &[&str] = &[
    "call_id",
    "name",
    "title",
    "outcome",
    "stopped_by",
    "child_agent_id",
    "text_result_policy",
    "interruption",
    "error",
    "arguments",
    "file_change",
    "file_changes",
    "background_process",
    "message",
    "approval_request",
    "approval_result",
    "wait_request",
    "wait_result",
];
const INPUT_KEYS: &[&str] = &[
    "inbox_arrival",
    "kind",
    "source",
    "request_id",
    "title",
    "messages",
    "origin",
    "metadata",
    "compaction_intent",
    "wake",
    // M-11: the producer-declared intake timing on the input fact.
    "mid_run",
];

/// Fields shared by public projections of persisted facts.
pub(crate) fn public_fact_source(kind: &str, raw: &RawFields<'_>) -> Fields {
    // `input.rejected` is decoded here rather than through `selected_fields`: its `error` is a
    // flat object whose `message` is a plain string, while `selected_fields` reserves the
    // top-level `message` arm for kernel messages (and drops an object-valued `error` entirely).
    // Only the code and the safe message travel; a non-object `error` yields no `error` field.
    if kind == "input.rejected" {
        let mut fields = selected_fields(raw, &["request_id", "received_at", "kind"]);
        if let Some(error) = raw
            .get("error")
            .and_then(|value| raw_scalars(value, &["code", "message"]))
        {
            fields.insert("error".into(), error);
        }
        return fields;
    }
    let keys: &[&str] = match kind {
        "session.created" => &[
            "parent_agent_id",
            "parent_call_id",
            "name",
            "metadata",
            "messages",
        ],
        "session.forked" => &["source_session_id", "checkpoint_id", "copied_through_seq"],
        "session.rewound" => &["checkpoint_id", "to_seq"],
        "session.archived" => &["cleanup_after"],
        "session.restored" => &["archived_seq"],
        "run.started" => &["purpose", "title", "trigger", "trigger_input_seq"],
        "run.ended" => &["outcome", "stop_reason", "message", "usage"],
        "input.received" => INPUT_KEYS,
        "model.call" => &[
            "outcome",
            "reason",
            "stopped_by",
            "failure_kind",
            "retries",
            "message",
            "timing",
            "usage",
            "partial_source",
        ],
        "step.ended" => &["outcome", "reason"],
        "tool.dispatched" | "tool.ended" => TOOL_KEYS,
        "hook.applied" => &["call_id", "arguments"],
        "approval.started" | "approval.ended" | "wait.started" | "wait.ended" => BLOCK_KEYS,
        "context.compaction" => &[
            "outcome",
            "trigger",
            "request_id",
            "summary",
            "archive",
            "reason",
            "model",
            "operation_id",
            "intent_through",
            "message",
            "usage",
        ],
        "tools.resolved" => &[],
        _ => &[],
    };
    selected_fields(raw, keys)
}

/// Debug follows the committed event declaration, including fields that have no ordinary view.
/// Opaque adapter records and credential-bearing fields have narrower public shapes.
pub(crate) fn journal_source(kind: &str, raw: &RawFields<'_>) -> Fields {
    let keys: &[&str] = match kind {
        "session.created" => &[
            "parent_agent_id",
            "parent_call_id",
            "name",
            "task_title",
            "workspaces",
            "messages",
            "metadata",
        ],
        "session.forked" => &[
            "source_session_id",
            "checkpoint_id",
            "copied_through_seq",
            "request_id",
            "message",
        ],
        "session.rewound" => &["checkpoint_id", "to_seq", "request_id"],
        "session.archived" => &["request_id", "cleanup_after"],
        "session.restored" => &["request_id", "archived_seq"],
        "run.started" => &["title", "purpose", "trigger", "trigger_input_seq"],
        "run.ended" => &["outcome", "stop_reason", "message", "usage"],
        "input.received" => &[
            "kind",
            "source",
            "title",
            "messages",
            "wake",
            "config",
            "compaction_intent",
            "request_id",
            "metadata",
            "origin",
            "hook_run_id",
            "tool_state_update",
            "mid_run",
        ],
        "input.rejected" => &["request_id", "received_at", "kind", "error"],
        "tools.resolved" => &["mode", "sources"],
        "model.call" => &[
            "attempts",
            "outcome",
            "message",
            "usage",
            "timing",
            "failure_kind",
            "reason",
            "retries",
            "stopped_by",
            "transport",
        ],
        "step.ended" => &["outcome", "reason"],
        "hook.applied" => &["hook_id", "hook_event", "event_id", "call_id", "action"],
        "tool.dispatched" => &[
            "call_id",
            "block_id",
            "name",
            "title",
            "arguments",
            "arguments_source",
            "allow_basis",
            "child_agent_id",
            "mcp_execution",
        ],
        "tool.ended" => &[
            "call_id",
            "name",
            "title",
            "outcome",
            "interruption",
            "message",
            "deny_basis",
            "child_agent_id",
            "text_result_policy",
            "tool_state_update",
            "error",
            "background_process",
            "workspaces",
            "file_change",
            "file_changes",
            "stopped_by",
        ],
        "wait.started" => &["block_id", "call_id", "awaiting", "deadline", "block"],
        "wait.ended" => &["block_id", "call_id", "outcome", "result"],
        "approval.started" => &[
            "block_id", "call_id", "reason", "reviewer", "deadline", "action",
        ],
        "approval.ended" => &["block_id", "call_id", "outcome", "reason", "review"],
        "context.compaction" => &[
            "outcome",
            "trigger",
            "cut",
            "summary",
            "message",
            "reason",
            "intent_through",
            "model",
            "usage",
            "hook_notes",
            "operation_id",
            "request_id",
        ],
        _ => &[],
    };
    keys.iter()
        .filter_map(|&key| {
            let value = raw.get(key)?;
            let value = match key {
                "message" => debug_message(value)?,
                "messages" => raw_array(value, debug_message)?,
                "config" | "action" | "mcp_execution" => {
                    let mut config = raw_public_tree(value, 0, private_config_field)?;
                    redact_config_endpoints(&mut config);
                    config
                }
                "sources" => serde_json::from_str(value.get()).ok()?,
                "transport" => json!({"present":true}),
                "retries" => raw_array(value, |item| {
                    let fields = raw_fields(item.get()).ok()?;
                    let mut retry = raw_public_tree(item, 0, private_config_field)?;
                    if fields.contains_key("transport") {
                        retry
                            .as_object_mut()?
                            .insert("transport".into(), json!({"present":true}));
                    }
                    Some(retry)
                })?,
                _ => raw_public_tree(value, 0, private_config_field)?,
            };
            Some((key.to_owned(), value))
        })
        .collect()
}

fn debug_message(raw: &RawValue) -> Option<Value> {
    let mut message = decode_message_field(raw.get())?;
    if let Some(continuation) = raw_fields(raw.get()).ok()?.get("continuation") {
        message.insert(
            "continuation".into(),
            json!({"present": continuation.get() != "null"}),
        );
    }
    Some(Value::Object(message))
}

/// The V-13 ownership check shared by timeline and model observation readers.
pub(crate) struct ToolEndFact<'a> {
    pub kind: &'a str,
    pub run: Option<&'a str>,
    pub call: Option<&'a str>,
    pub version: i64,
    pub raw: &'a str,
    pub digest: &'a str,
    pub occurred_at: f64,
}

pub(crate) fn verified_tool_end(
    run: Option<&str>,
    entry_key: &str,
    call: &str,
    fact: ToolEndFact<'_>,
) -> Result<Fields, StoreError> {
    let raw = crate::store::journal::checked_fields(fact.raw, fact.digest, fact.version)?;
    let mut fields = public_fact_source(fact.kind, &raw);
    if fact.kind != "tool.ended" || fact.run != run || fact.call != Some(call) {
        return Err(StoreError::InconsistentState);
    }
    require_tool_result(&fields, entry_key, call)?;
    if let Some(message) = fields.get_mut("message") {
        crate::store::commit::projection::stamp_context_message(message, fact.occurred_at);
    }
    Ok(fields)
}

pub(crate) fn require_tool_result(
    fields: &Fields,
    entry_key: &str,
    call: &str,
) -> Result<(), StoreError> {
    let message = fields
        .get("message")
        .and_then(Value::as_object)
        .ok_or(StoreError::InconsistentState)?;
    if fields.get("call_id").and_then(Value::as_str) != Some(call)
        || entry_key.strip_prefix("tool:") != Some(call)
        || message.get("role").and_then(Value::as_str) != Some("tool")
        || message.get("tool_call_id").and_then(Value::as_str) != Some(call)
        || fields.get("outcome").and_then(Value::as_str).is_none()
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

pub(crate) fn validate_tool_card(
    kind: TimelineKind,
    run_id: Option<&str>,
    key: &str,
    last_seq: i64,
    fields: &mut Fields,
) -> Result<(), StoreError> {
    // Keep source coordinates inside the store.
    let result = fields.remove("result_seq");
    if kind == TimelineKind::ToolEnd || result.is_some() {
        if run_id.is_none()
            || !result
                .and_then(|seq| seq.as_i64())
                .is_some_and(|seq| (1..=last_seq).contains(&seq))
        {
            return Err(StoreError::InconsistentState);
        }
        let call = fields
            .get("call_id")
            .and_then(Value::as_str)
            .ok_or(StoreError::InconsistentState)?;
        require_tool_result(fields, key, call)?;
    }
    Ok(())
}

/// The verdict layer's basis, as the approval tools write it on a block row: a flat object whose values
/// are all scalars (`source`, `decision`, `disposition`, `reason`, for a rule hit `rule_index`, and for
/// a command the policy `code` with `in_sandbox`, plus `escalated` for a sandbox escape).
pub(crate) const APPROVAL_BASIS_KEYS: &[&str] = &[
    "source",
    "decision",
    "disposition",
    "reason",
    "rule_index",
    "verdict",
    "in_sandbox",
    "code",
    "escalated",
];

/// A `{`-shaped `reason` is one of two closed shapes: a run's stop reason (`kind`/`text`/`why`) or an
/// approval's verdict basis. Their names do not overlap, so one allowlist reads both and nothing else
/// of either object travels (SV-12: the pending snapshot's `reason` is the verdict basis).
const REASON_KEYS: &[&str] = &[
    "kind",
    "text",
    "why",
    "source",
    "decision",
    "disposition",
    "reason",
    "rule_index",
    "verdict",
    "in_sandbox",
    "code",
    "escalated",
];

fn mcp_source_failures(raw: &RawFields<'_>) -> Fields {
    let Some(sources) = raw.get("sources").and_then(|value| {
        raw_array(value, |item| {
            let mut source = raw_scalars(item, &["kind", "status", "name", "reason"])?;
            let fields = source.as_object_mut()?;
            if fields.remove("kind")?.as_str()? != "mcp"
                || fields.remove("status")?.as_str()? != "failed"
            {
                return None;
            }
            Some(source)
        })
    }) else {
        return Fields::new();
    };
    if sources.as_array().is_some_and(|items| !items.is_empty()) {
        Fields::from_iter([("failed_sources".into(), sources)])
    } else {
        Fields::new()
    }
}

pub(crate) fn timeline_fact_source(kind: &str, raw: &RawFields<'_>) -> Fields {
    match kind {
        "run.ended" => selected_fields(raw, &["outcome", "stop_reason", "usage"]),
        "input.received" => {
            let mut fields = public_fact_source(kind, raw);
            if fields.get("kind").and_then(Value::as_str) == Some("user_message")
                && fields.get("compaction_intent").and_then(Value::as_bool) == Some(true)
                && let Some(instruction) = raw
                    .get("input")
                    .and_then(|input| compact_instruction(input.get()))
            {
                // The structured request has no model message. Use the user message shape only
                // for its timeline card, retaining the instruction and original intake time.
                let mut message = json!({"role": "user", "content": instruction});
                if let Some(received_at) = raw
                    .get("received_at")
                    .and_then(|value| raw_scalar(value))
                    .filter(Value::is_number)
                {
                    message["timestamp"] = received_at;
                }
                fields.insert("messages".into(), json!([message]));
            }
            fields
        }
        "tools.resolved" => mcp_source_failures(raw),
        "approval.started" | "approval.ended" | "wait.started" | "wait.ended" => {
            let mut fields = selected_fields(raw, BLOCK_KEYS);
            if kind == "approval.started" {
                fields.extend(selected_fields(raw, &["action"]));
            }
            fields
        }
        _ => public_fact_source(kind, raw),
    }
}

pub(crate) fn stored_card_source(kind: TimelineKind, raw: &RawFields<'_>) -> Fields {
    use TimelineKind::*;
    // The stored `input.rejected` card already has the public shape: the commit stores what
    // `timeline_fields` produced, so `kind` is stored as `input_kind`. The flat `error` object
    // takes the dedicated scalar decode (`selected_fields` would drop it).
    if kind == InputRejected {
        let mut fields = selected_fields(raw, &["request_id", "received_at", "input_kind"]);
        if let Some(error) = raw
            .get("error")
            .and_then(|value| raw_scalars(value, &["code", "message"]))
        {
            fields.insert("error".into(), error);
        }
        return fields;
    }
    let keys: &[&str] = match kind {
        Run => &[
            "title",
            "trigger",
            "trigger_input_seq",
            "started_at",
            "outcome",
            "ended_at",
            "rewind_to_seq",
            "fork_to_seq",
            "stop_reason", "usage",
        ],
        UserInput => INPUT_KEYS,
        InboxMessage => &[
            "kind",
            "source",
            "request_id",
            "title",
            "content",
            "origin",
            "metadata",
        ],
        // Reached only by the dedicated decode above; listed so the match stays exhaustive.
        InputRejected => &[],
        ModelContent | ModelReasoning => &["content", "reasoning", "timing", "stopped_by", "usage", "ttft_ms", "throughput_tps"],
        ToolProposal | ToolDispatch | ToolEnd | ApprovalStart | ApprovalEnd | WaitStart
        | WaitEnd => TOOL_KEYS,
        Compaction => &[
            "outcome",
            "trigger",
            "summary",
            "request_id",
            "reason",
            "archive_uri",
        ],
        McpSourceWarning => &["failed_sources"],
        SessionFork => &["source_session_id", "checkpoint_id", "copied_through_seq"],
    };
    let mut fields = selected_fields(raw, keys);
    fields.extend(selected_fields(
        raw,
        &[
            "replaces",
            "result_seq",
            "occurred_at",
            "work_format_version",
        ],
    ));
    fields
}
