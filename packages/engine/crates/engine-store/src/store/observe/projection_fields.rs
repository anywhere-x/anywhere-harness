use serde_json::{Map, Value, json};

use crate::store::StoreError;

use super::redaction::{APPROVAL_BASIS_KEYS, raw_fields};
use super::session::TimelineKind;
use super::tool_source_manifest;
use super::{
    COMPACTION_PREVIEW_BYTES, MAX_DEBUG_JOURNAL_ROW_BYTES, PREVIEW_BYTES, PREVIEW_MEMBERS,
};
type Fields = Map<String, Value>;

pub(crate) struct PublicFields(pub(super) Fields);

/// CF-30. The public payload of a committed card as every reader-facing output
/// serves it.
pub(crate) fn public_payload(payload: PublicFields) -> Fields {
    payload.0
}

#[derive(Clone, Copy)]
pub(crate) enum TextMode {
    Preview,
    Detail,
}

pub(crate) fn compact_instruction(input: &str) -> Option<String> {
    let fields = raw_fields(input).ok()?;
    if fields
        .get("kind")
        .and_then(|kind| serde_json::from_str::<&str>(kind.get()).ok())
        != Some("compact")
    {
        return None;
    }
    Some(
        fields
            .get("instruction")
            .and_then(|instruction| serde_json::from_str(instruction.get()).ok())
            .unwrap_or_default(),
    )
}

/// The public `content` preview of one queued inbox item (SV-07/SV-08 `inbox_snapshot`,
/// `docs.inbox`). The kind decides how far the body is published:
///
/// - a pending compaction publishes its instruction only;
/// - a user message and a background-process notice publish their body;
/// - a subagent's message (`subagent_message`) and a subagent's result
///   (`subagent_result`) publish their body too (SA-13, SA-04): both are
///   deliveries the child **handed to its parent**, not model output on the
///   parent's timeline. Each agent masks model output on its own timeline; a
///   delivered message is shown as delivered, which is the text the parent
///   model reads. The child's own timeline still masks its answer under the
///   child's step configuration, and the subagent directory's `result_preview`
///   is still read from that masked answer card.
///
/// `kind` is the stored inbox kind as the provider read it, before a pending
/// compaction is relabelled `compact`.
pub(crate) fn inbox_content_preview(body: &str, _kind: &str, compact: bool) -> String {
    if compact {
        preview(&compact_instruction(body).unwrap_or_default())
    } else {
        preview(body)
    }
}

/// The public `title` of one queued inbox item. Every kind keeps the title it
/// was written with: a subagent's progress message the title it was sent with
/// (SA-13, see `inbox_content_preview`), a subagent *result* the title the
/// parent's dispatch gave it, and a user message, system notice or process
/// notice its own. `_kind` is the stored kind `inbox_content_preview` decides
/// on; the title does not depend on it.
pub(crate) fn inbox_title_preview(_kind: &str, title: &str) -> String {
    preview(title)
}

pub(crate) fn preview(text: &str) -> String {
    preview_with_limit(text, PREVIEW_BYTES)
}

/// The same bounded preview with a caller-declared byte limit. Only the compaction card uses a
/// larger allowance (`COMPACTION_PREVIEW_BYTES`) so a multi-section handoff summary survives the
/// projection; every other card keeps `PREVIEW_BYTES`. The limit still clips at a UTF-8 character
/// boundary and appends the ellipsis, so the field is never unbounded.
pub(crate) fn preview_with_limit(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    let mut end = limit - '…'.len_utf8();
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut clipped = String::with_capacity(limit);
    clipped.push_str(&text[..end]);
    clipped.push('…');
    clipped
}

pub(crate) fn secret_field(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "$secret"
            | "$encrypted"
            | "api_key"
            | "apikey"
            | "api-key"
            | "x-api-key"
            | "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "token"
            | "jwt"
            | "access_token"
            | "refresh_token"
            | "password"
            | "secret"
            | "client_secret"
            | "private_key"
            | "private_key_pem"
            | "encrypted_content"
            | "signature"
            | "continuation"
            | "extra_headers"
            | "extra_body"
            | "source_principal"
            | "creation_principal"
            | "device_directories"
            | "resolved_file"
            | "resolved_paths"
            | "bash_execution"
            | "config"
    )
}

/// Explicit extension slots contain product/tool data. Keep their JSON structure and withhold
/// credential-shaped fields inside those slots too. Engine-defined records use named fields below.
fn extension(value: &Value, mode: TextMode, depth: usize) -> Value {
    let bounded = matches!(mode, TextMode::Preview);
    if let Value::Object(fields) = value
        && (fields.contains_key("$secret") || fields.contains_key("$encrypted"))
    {
        return json!({});
    }
    match value {
        Value::Object(_) if bounded && depth >= 8 => json!({}),
        Value::Array(_) if bounded && depth >= 8 => json!([]),
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(key, _)| !secret_field(key) && (!bounded || key.len() <= 256))
                .take(if bounded { PREVIEW_MEMBERS } else { usize::MAX })
                .map(|(key, value)| (key.clone(), extension(value, mode, depth + 1)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .take(if bounded { PREVIEW_MEMBERS } else { usize::MAX })
                .map(|value| extension(value, mode, depth + 1))
                .collect(),
        ),
        Value::String(text) if bounded => json!(preview(text)),
        _ => value.clone(),
    }
}

/// Select only typed scalar fields from engine-owned objects.
fn scalars(
    source: &Fields,
    strings: &[&str],
    numbers: &[&str],
    flags: &[&str],
    mode: TextMode,
) -> Fields {
    let mut output = Fields::new();
    for &key in strings {
        if let Some(value) = source.get(key).filter(|v| v.is_string() || v.is_null()) {
            output.insert(key.into(), extension(value, mode, 0));
        }
    }
    for &key in numbers {
        if let Some(value) = source.get(key).filter(|v| v.is_number() || v.is_null()) {
            output.insert(key.into(), value.clone());
        }
    }
    for &key in flags {
        if let Some(value) = source.get(key).filter(|v| v.is_boolean() || v.is_null()) {
            output.insert(key.into(), value.clone());
        }
    }
    output
}

fn object(out: &mut Fields, source: &Fields, key: &str, project: impl FnOnce(&Fields) -> Fields) {
    match source.get(key) {
        Some(Value::Object(fields)) => {
            out.insert(key.into(), Value::Object(project(fields)));
        }
        Some(Value::Null) => {
            out.insert(key.into(), Value::Null);
        }
        _ => {}
    }
}

fn array(
    out: &mut Fields,
    source: &Fields,
    key: &str,
    mode: TextMode,
    project: impl Fn(&Value) -> Option<Fields>,
) {
    if let Some(items) = source.get(key).and_then(Value::as_array) {
        let limit = if matches!(mode, TextMode::Preview) {
            PREVIEW_MEMBERS
        } else {
            usize::MAX
        };
        out.insert(
            key.into(),
            Value::Array(
                items
                    .iter()
                    .take(limit)
                    .filter_map(|item| project(item).map(Value::Object))
                    .collect(),
            ),
        );
    }
}

fn slot(out: &mut Fields, source: &Fields, key: &str, mode: TextMode) {
    if let Some(value) = source
        .get(key)
        .filter(|value| value.is_object() || value.is_null())
    {
        out.insert(key.into(), extension(value, mode, 0));
    }
}

fn usage(fields: &Fields) -> Fields {
    scalars(
        fields,
        &[],
        &[
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "cached_tokens",
            "cache_creation_tokens",
        ],
        &[],
        TextMode::Preview,
    )
}

fn timing(fields: &Fields) -> Fields {
    scalars(
        fields,
        &[],
        &["first_token_ms", "text_first_ms", "duration_ms"],
        &[],
        TextMode::Preview,
    )
}

fn trigger(fields: &Fields) -> Fields {
    scalars(fields, &["kind", "request_id"], &[], &[], TextMode::Detail)
}

fn origin(fields: &Fields) -> Fields {
    scalars(
        fields,
        &[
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
            "source_agent_id",
            "source_run_id",
            "source_call_id",
        ],
        &["started_at", "finished_at", "duration_ms"],
        &[],
        TextMode::Detail,
    )
}

pub(crate) fn public_message(value: &Value, mode: TextMode) -> Option<Fields> {
    let source = value.as_object()?;
    let role = source.get("role")?.as_str()?;
    let mut message = scalars(source, &["role", "content"], &["timestamp"], &[], mode);
    slot(&mut message, source, "metadata", mode);
    let details = match role {
        // M-11. `mid_run` is the producer-declared intake timing: step-boundary
        // reads of an already-started Run carry it; the run-opening batch omits.
        "user" => scalars(
            source,
            &["origin", "agent_id", "kind"],
            &[],
            &["mid_run"],
            mode,
        ),
        "assistant" => {
            array(&mut message, source, "tool_calls", mode, |value| {
                let call = value.as_object()?;
                let mut result = scalars(
                    call,
                    &["id", "name"],
                    &[],
                    &["side_effect"],
                    TextMode::Detail,
                );
                slot(&mut result, call, "arguments", mode);
                Some(result)
            });
            object(&mut message, source, "usage", usage);
            scalars(
                source,
                &["reasoning", "model", "finished_reason"],
                &[
                    "latency_ms",
                    "ttft_ms",
                    "throughput_tps",
                    "reasoning_ms",
                    "content_ms",
                    "tool_ms",
                ],
                &[],
                mode,
            )
        }
        "tool" => scalars(
            source,
            &["tool_call_id", "tool_name", "outcome"],
            &["execution_time_ms", "duration_ms"],
            &["is_error"],
            mode,
        ),
        "system-reminder" => {
            slot(&mut message, source, "payload", mode);
            scalars(source, &["title", "kind", "by"], &[], &[], mode)
        }
        "summary-info" => scalars(source, &[], &["covered_until"], &[], mode),
        "system" => scalars(source, &["source"], &[], &[], mode),
        _ => return None,
    };
    message.extend(details);
    if matches!(role, "tool" | "user") {
        array(&mut message, source, "attachments", mode, |value| {
            Some(scalars(
                value.as_object()?,
                &["device_id", "path", "uri", "mime_type", "filename"],
                &["size", "tokens_estimated"],
                &[],
                mode,
            ))
        });
    }
    if matches!(role, "tool" | "assistant") {
        array(&mut message, source, "system_reminders", mode, |value| {
            (value.get("role")?.as_str()? == "system-reminder")
                .then(|| public_message(value, mode))
                .flatten()
        });
    }
    Some(message)
}

fn input_fields(source: &Fields, kind: TimelineKind) -> Fields {
    let mut fields = scalars(source, &["title", "content"], &[], &[], TextMode::Preview);
    fields.extend(scalars(
        source,
        &["kind", "source", "request_id"],
        &[],
        &[],
        TextMode::Detail,
    ));
    if kind == TimelineKind::UserInput {
        if let Some(arrival) = source
            .get("inbox_arrival")
            .and_then(Value::as_u64)
            .filter(|arrival| (1..=9_007_199_254_740_991).contains(arrival))
        {
            fields.insert("inbox_arrival".into(), json!(arrival));
        }
        // M-11: the producer-declared intake timing travels on the message list
        // (`messages[].mid_run` via public_message) and as a card-level flag.
        fields.extend(scalars(source, &[], &[], &["mid_run"], TextMode::Detail));
        array(
            &mut fields,
            source,
            "messages",
            TextMode::Preview,
            |value| public_message(value, TextMode::Preview),
        );
        // CP-11: the producer declares compaction intent as a boolean on the input fact.
        fields.extend(scalars(
            source,
            &[],
            &[],
            &["compaction_intent", "wake"],
            TextMode::Preview,
        ));
    }
    object(&mut fields, source, "origin", origin);
    slot(&mut fields, source, "metadata", TextMode::Detail);
    fields
}

/// The public shape of a rejected input (`views.md` § `view_timeline`, kind `input.rejected`):
/// `request_id`, `input_kind` (the fact's `kind`, or the `input_kind` of an already-stored
/// card), `received_at`, and `error` reduced to its fixed code and safe message. The same
/// function serves the commit (fact → stored card) and every reader (stored card → public
/// payload), so the two agree by construction; the types are narrowed here so a malformed
/// stored value cannot widen the public payload.
fn rejected_input_fields(source: &Fields) -> Fields {
    let mut fields = scalars(
        source,
        &["request_id"],
        &["received_at"],
        &[],
        TextMode::Detail,
    );
    if let Some(kind) = source
        .get("input_kind")
        .or_else(|| source.get("kind"))
        .and_then(Value::as_str)
    {
        fields.insert("input_kind".into(), json!(kind));
    }
    let mut error = Fields::new();
    if let Some(Value::Object(inner)) = source.get("error") {
        error = scalars(inner, &["code", "message"], &[], &[], TextMode::Detail);
    }
    fields.insert("error".into(), Value::Object(error));
    fields
}

fn tool_fields(source: &Fields) -> Fields {
    let mode = TextMode::Preview;
    let mut fields = scalars(source, &["title", "error"], &[], &[], mode);
    fields.extend(scalars(
        source,
        &[
            "call_id",
            "name",
            "outcome",
            "stopped_by",
            "child_agent_id",
            "text_result_policy",
            "interruption",
        ],
        &[],
        &[],
        TextMode::Detail,
    ));
    slot(&mut fields, source, "arguments", mode);
    if let Some(message) = source.get("message").and_then(|v| public_message(v, mode)) {
        fields.insert("message".into(), Value::Object(message));
    }
    array(&mut fields, source, "file_changes", mode, |item| {
        Some(scalars(
            item.as_object()?,
            &[
                "path",
                "from_path",
                "device_id",
                "uri",
                "change",
                "outcome",
                "edit_outcome",
                "patch",
            ],
            &["added", "removed"],
            &["patch_truncated"],
            mode,
        ))
    });
    object(&mut fields, source, "file_change", |fields| {
        scalars(
            fields,
            &["path", "device_id", "uri", "change", "patch"],
            &["added", "removed"],
            &["patch_truncated"],
            mode,
        )
    });
    object(&mut fields, source, "background_process", |fields| {
        scalars(
            fields,
            &["process_id", "workspace", "note", "device_id", "log_uri"],
            &["registered_at"],
            &[],
            mode,
        )
    });
    for key in [
        "approval_request",
        "approval_result",
        "wait_request",
        "wait_result",
    ] {
        object(&mut fields, source, key, block_fields);
    }
    fields
}

fn block_fields(source: &Fields) -> Fields {
    let mode = TextMode::Preview;
    let mut fields = scalars(
        source,
        &[
            "block_id", "call_id", "reviewer", "awaiting", "outcome", "reason", "result",
        ],
        &["deadline"],
        &[],
        mode,
    );
    object(&mut fields, source, "block", |block| {
        let mut fields = scalars(block, &["kind"], &[], &[], mode);
        slot(&mut fields, block, "payload", mode);
        fields
    });
    // An approval's `reason` is the verdict basis (a flat object of scalars, see `APPROVAL_BASIS_KEYS`);
    // the `kind`/`text`/`why` shape is a run's stop reason and does not apply to a block row. A string
    // `reason` (an approval answer's free text) already went through `scalars` above, unchanged.
    if let Some(Value::Object(basis)) = source.get("reason") {
        fields.insert("reason".into(), approval_basis(basis));
    }
    fields
}

/// The public shape of a verdict basis: only the allowlisted names, only scalars (see `APPROVAL_BASIS_KEYS`).
fn approval_basis(basis: &Fields) -> Value {
    Value::Object(
        basis
            .iter()
            .filter(|(key, value)| {
                APPROVAL_BASIS_KEYS.contains(&key.as_str())
                    && !matches!(value, Value::Object(_) | Value::Array(_))
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    )
}

fn run_fields(source: &Fields) -> Fields {
    let mode = TextMode::Preview;
    let mut fields = scalars(
        source,
        &["title", "outcome"],
        &["started_at", "ended_at", "rewind_to_seq", "fork_to_seq"],
        &[],
        mode,
    );
    for (coordinate, target) in [
        ("rewind_to_seq", "rewind_checkpoint_id"),
        ("fork_to_seq", "fork_checkpoint_id"),
    ] {
        if let Some(seq) = fields.get(coordinate).and_then(Value::as_u64) {
            fields.insert(
                target.into(),
                json!(crate::store::rewind_fork::checkpoint_id(seq)),
            );
        }
    }
    object(&mut fields, source, "trigger", trigger);
    // The same projection also validates the public payload of a committed docs batch.
    let trigger_seq = source
        .get("trigger_input_seq")
        .and_then(Value::as_u64)
        .or_else(|| {
            source
                .get("trigger_entry_key")?
                .as_str()?
                .strip_prefix("card:")?
                .parse::<u64>()
                .ok()
        });
    if let Some(seq) = trigger_seq.filter(|seq| *seq > 0 && i64::try_from(*seq).is_ok()) {
        fields.insert(
            "trigger_entry_key".into(),
            json!(super::projection::input_card_key(seq)),
        );
    }
    object(&mut fields, source, "stop_reason", |reason| {
        scalars(reason, &["kind", "text"], &[], &[], mode)
    });
    fields
}

pub(crate) fn timeline_fields(kind: TimelineKind, source: &Fields) -> PublicFields {
    use TimelineKind::*;
    let mode = TextMode::Preview;
    let projected = match kind {
        Run => run_fields(source),
        UserInput | InboxMessage => input_fields(source, kind),
        // views.md § view_timeline: `request_id`, `input_kind` (from `content.kind`), `received_at`
        // and the safe `error`. Nothing else of the rejected input is public, and nothing of it
        // reaches the model context (the event/view table gives `input.rejected` no context row).
        InputRejected => rejected_input_fields(source),
        ModelContent | ModelReasoning => {
            let mut fields = scalars(
                source,
                &["content", "reasoning", "stopped_by"],
                &[],
                &[],
                TextMode::Detail,
            );
            object(&mut fields, source, "timing", timing);
            fields
        }
        ToolProposal | ToolDispatch | ToolEnd | ApprovalStart | ApprovalEnd | WaitStart
        | WaitEnd => tool_fields(source),
        Compaction => {
            // The handoff summary and the failure/skip reason are model-written prose that can
            // exceed a tool preview; they use the larger compaction allowance (still clipped with
            // an ellipsis, never unbounded). `outcome`/`trigger` are short enums and keep `mode`.
            let mut fields = scalars(source, &["outcome", "trigger"], &[], &[], mode);
            if let Some(uri) = source
                .get("archive_uri")
                .or_else(|| source.get("archive").and_then(|archive| archive.get("uri")))
                .filter(|value| value.as_str().is_some_and(|uri| uri.starts_with("file://")))
            {
                fields.insert("archive_uri".into(), uri.clone());
            }
            if let Some(summary) = source
                .get("summary")
                .filter(|v| v.is_string() || v.is_null())
            {
                fields.insert(
                    "summary".into(),
                    match summary {
                        Value::String(text) => {
                            json!(preview_with_limit(text, COMPACTION_PREVIEW_BYTES))
                        }
                        _ => summary.clone(),
                    },
                );
            }
            if source.get("outcome").and_then(Value::as_str) == Some("skipped")
                && let Some(reason) = source.get("reason").and_then(Value::as_str)
            {
                fields.insert(
                    "reason".into(),
                    json!(preview_with_limit(reason, COMPACTION_PREVIEW_BYTES)),
                );
            }
            if let Some(request_id) = source.get("request_id").filter(|value| value.is_string()) {
                fields.insert("request_id".into(), request_id.clone());
            }
            fields
        }
        McpSourceWarning => {
            let mut fields = Fields::new();
            array(
                &mut fields,
                source,
                "failed_sources",
                TextMode::Detail,
                |item| {
                    let name = item.get("name")?.as_str()?;
                    let reason = item.get("reason")?.as_str()?;
                    Some(Fields::from_iter([
                        ("name".into(), json!(name)),
                        ("reason".into(), json!(reason)),
                    ]))
                },
            );
            fields
        }
        SessionFork => scalars(
            source,
            &["source_session_id", "checkpoint_id"],
            &["copied_through_seq"],
            &[],
            TextMode::Detail,
        ),
    };
    PublicFields(projected)
}

impl PublicFields {
    pub(crate) fn into_fields(self) -> Fields {
        self.0
    }
}

/// Debug keeps the committed shape of each public field, without card previews or defaults.
pub(crate) fn journal_fields(
    kind: &str,
    source: Fields,
) -> Result<(&'static str, PublicFields), StoreError> {
    let kind = journal_kind(kind)?;
    let fields = if kind == "tools.resolved" {
        tool_source_manifest::journal_payload(&source)?
    } else {
        source
    };
    Ok((kind, PublicFields(fields)))
}

fn journal_kind(kind: &str) -> Result<&'static str, StoreError> {
    Ok(match kind {
        "session.created" => "session.created",
        "session.forked" => "session.forked",
        "session.rewound" => "session.rewound",
        "session.archived" => "session.archived",
        "session.restored" => "session.restored",
        "run.started" => "run.started",
        "run.ended" => "run.ended",
        "input.received" => "input.received",
        "input.rejected" => "input.rejected",
        "model.call" => "model.call",
        "step.started" => "step.started",
        "step.ended" => "step.ended",
        "hook.applied" => "hook.applied",
        "tool.dispatched" => "tool.dispatched",
        "tool.ended" => "tool.ended",
        "wait.started" => "wait.started",
        "wait.ended" => "wait.ended",
        "approval.started" => "approval.started",
        "approval.ended" => "approval.ended",
        "context.compaction" => "context.compaction",
        "tools.resolved" => "tools.resolved",
        _ => return Err(StoreError::InconsistentState),
    })
}

pub(crate) fn oversized_journal_fields(
    kind: &str,
) -> Result<(&'static str, PublicFields), StoreError> {
    Ok((
        journal_kind(kind)?,
        PublicFields(Map::from_iter([("status".into(), json!("too_large"))])),
    ))
}

/// A compact tools.resolved row consumes its expanded size on the read side.
/// All other rows keep the original allowance measured in SQL.
pub(crate) fn expanded_journal_fields(
    kind: &str,
    source: Value,
) -> Result<(usize, (&'static str, PublicFields)), StoreError> {
    let expanded_bytes = serde_json::to_vec(&source)
        .map_err(StoreError::backend)?
        .len();
    if expanded_bytes > MAX_DEBUG_JOURNAL_ROW_BYTES {
        return Ok((0, oversized_journal_fields(kind)?));
    }
    let Value::Object(source) = source else {
        return Err(StoreError::InconsistentState);
    };
    Ok((expanded_bytes, journal_fields(kind, source)?))
}
