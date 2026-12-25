//! V-19. Fold the confirmed model meter and subsequent context additions.

use serde_json::{Map, Value, json};

use crate::store::{RunRowKind, StoreError, commit::projection::FoldedRow};

type Config = Map<String, Value>;

/// A complete original `model.call` supplies the next baseline. A summary
/// call's usage never enters here and missing input/output stays unknown.
pub(crate) fn model_usage(content: &Value) -> Option<u64> {
    if content["outcome"] != "completed" {
        return None;
    }
    let usage = &content["usage"];
    let input = usage["prompt_tokens"].as_u64()?;
    let output = usage["completion_tokens"].as_u64()?;
    sql_count(input.checked_add(output))
}

pub(crate) fn append_usage(current: Option<u64>, model: &Value, message: &Value) -> Option<u64> {
    let current = current?;
    let added = entry_estimate(model, message)?;
    sql_count(current.checked_add(added))
}

/// A complete model sample already includes its own answer and supersedes all
/// earlier estimates. Only the messages after it need the model's input shape.
/// A provider can reuse its locked config or supply a narrow projection on a miss.
pub(crate) enum RunUsage<'a> {
    Ready(Option<u64>),
    NeedsModel(UsageTail<'a>),
}

pub(crate) struct UsageTail<'a> {
    baseline: u64,
    rows: &'a [FoldedRow<'a>],
}

impl<'a> RunUsage<'a> {
    pub(crate) fn plan(
        previous: Option<u64>,
        rows: &'a [FoldedRow<'a>],
        locked_config: Option<&str>,
    ) -> Result<Self, StoreError> {
        let latest = rows.iter().enumerate().rev().find_map(|(index, row)| {
            (row.draft.kind == RunRowKind::ModelCall)
                .then(|| model_usage(&row.draft.content))
                .flatten()
                .map(|used| (index + 1, Some(used)))
        });
        let (first, used) = latest.unwrap_or((0, previous));
        let Some(baseline) = used else {
            return Ok(Self::Ready(None));
        };
        let rows = &rows[first..];
        if rows.iter().all(|row| row.messages.is_empty()) {
            return Ok(Self::Ready(used));
        }
        let tail = UsageTail { baseline, rows };
        match locked_config {
            Some(config) => tail.with_config(config).map(Self::Ready),
            None => Ok(Self::NeedsModel(tail)),
        }
    }
}

/// Whether [`RunUsage::plan`] must read the model's input shape for these rows
/// when the caller holds no configuration for the agent.
///
/// This is the same fold asked with no locked configuration, never a second
/// copy of its rule. A caller that settles several agents in one transaction
/// (a commit group) asks it per member first, so it reads the configuration of
/// exactly the members that need it, together, instead of meeting them one at
/// a time. It answers for one agent and decides nothing about how or whether
/// a read is batched: that belongs to the provider. A caller that already
/// holds the configuration does not need it: `plan` then folds without a read.
pub(crate) fn needs_usage_config(
    previous: Option<u64>,
    rows: &[FoldedRow<'_>],
) -> Result<bool, StoreError> {
    Ok(matches!(
        RunUsage::plan(previous, rows, None)?,
        RunUsage::NeedsModel(_)
    ))
}

impl UsageTail<'_> {
    pub(crate) fn with_config(&self, raw: &str) -> Result<Option<u64>, StoreError> {
        // Skip unrelated configuration fields instead of materializing them.
        #[derive(serde::Deserialize)]
        struct Shape {
            #[serde(default)]
            model: Value,
        }
        let shape: Shape = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        Ok(self.estimate(&shape.model))
    }

    pub(crate) fn with_model(&self, raw: &str) -> Result<Option<u64>, StoreError> {
        let model = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        Ok(self.estimate(&model))
    }

    fn estimate(&self, model: &Value) -> Option<u64> {
        self.rows
            .iter()
            .flat_map(|row| row.messages)
            .fold(Some(self.baseline), |used, message| {
                append_usage(used, model, message)
            })
    }
}

/// `previous` and `effective` are the Runtime views in force before and after
/// the input, never the declarations themselves: a declaration keeps the model
/// and the system prompt under `agent`/`models`, and [`same_request_basis`]
/// reads them at the top level.
pub(crate) fn intake_usage(
    current: Option<u64>,
    previous: Option<&Config>,
    effective: &Config,
    message: Option<&Value>,
) -> Option<u64> {
    let baseline = current?;
    if previous.is_none_or(|config| !same_request_basis(config, effective)) {
        return None;
    }
    match message {
        Some(message) => append_usage(Some(baseline), model_of(effective), message),
        None => Some(baseline),
    }
}

fn sql_count(value: Option<u64>) -> Option<u64> {
    // All three providers declare this meter as a signed SQL integer.
    value.filter(|count| i64::try_from(*count).is_ok())
}

fn model_of(config: &Config) -> &Value {
    config.get("model").unwrap_or(&Value::Null)
}

fn messages_overridden(model: &Value) -> bool {
    let transport_slot = match model["provider"].as_str() {
        Some("openai-chat" | "anthropic-messages") => "messages",
        Some("openai-responses") => "input",
        _ => return false,
    };
    model["extra_body"].get(transport_slot).is_some()
}

fn same_request_basis(previous: &Config, effective: &Config) -> bool {
    fn basis(config: &Config) -> Value {
        let model = model_of(config);
        let extra = &model["extra_body"];
        let overridden = messages_overridden(model);
        let mut basis = json!({
            "provider": model["provider"],
            "model": extra.get("model").unwrap_or(&model["name"]),
            "extra_body": extra.as_object().cloned().unwrap_or_default(),
        });
        if !overridden {
            basis["input_types"] = model["input_types"].clone();
            basis["compaction_archive_limit"] = json!(super::archive_limit(config));
        }
        let system_overridden = if model["provider"] == "anthropic-messages" {
            extra.get("system").is_some()
        } else {
            overridden
        };
        if !system_overridden {
            basis["system_prompt"] = config.get("system_prompt").cloned().unwrap_or(Value::Null);
            basis["skills"] = declared_fields(config.get("skills"), &["name", "description"]);
            basis["subagents"] =
                declared_fields(config.get("subagents"), &["name", "label", "description"]);
        }
        if extra.get("tools").is_none() {
            basis["tools"] = config.get("tools").cloned().unwrap_or(Value::Null);
            basis["mcp_sources"] = declared_fields(config.get("mcps"), &["name"]);
        }
        basis
    }
    basis(previous) == basis(effective)
}

fn declared_fields(section: Option<&Value>, keys: &[&str]) -> Value {
    Value::Array(
        section
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|item| {
                Value::Object(
                    keys.iter()
                        .map(|key| ((*key).into(), item[*key].clone()))
                        .collect(),
                )
            })
            .collect(),
    )
}

fn text_bytes(value: &Value) -> u64 {
    u64::try_from(value.as_str().map_or(0, str::len)).unwrap_or(u64::MAX)
}

fn entry_estimate(model: &Value, message: &Value) -> Option<u64> {
    if messages_overridden(model) {
        return Some(0);
    }
    let mut bytes = text_bytes(&message["content"]);
    if matches!(
        model["provider"].as_str(),
        Some("openai-chat" | "anthropic-messages")
    ) {
        bytes = bytes.checked_add(text_bytes(&message["reasoning"]))?;
    }
    for call in message["tool_calls"].as_array().into_iter().flatten() {
        let arguments = u64::try_from(call["arguments"].to_string().len()).ok()?;
        bytes = bytes
            .checked_add(text_bytes(&call["name"]))?
            .checked_add(arguments)?;
    }
    let reminder_bytes = |note: &Value| {
        ["content", "title", "kind", "by"]
            .into_iter()
            .try_fold(0u64, |sum, key| sum.checked_add(text_bytes(&note[key])))
    };
    if message["role"] == "system-reminder" {
        bytes = reminder_bytes(message)?;
    }
    for note in message["system_reminders"].as_array().into_iter().flatten() {
        bytes = bytes.checked_add(reminder_bytes(note)?)?;
    }
    let mut media_tokens = 0u64;
    for attachment in message["attachments"].as_array().into_iter().flatten() {
        bytes = bytes.checked_add(text_bytes(&attachment["path"]))?;
        let mime = attachment["mime_type"].as_str().unwrap_or_default();
        // Use the persisted attachment estimate when the media can be emitted.
        // An uncommon non-exact MIME pattern requires the actual request meter.
        if media_is_possible(model, mime)? {
            media_tokens = media_tokens.checked_add(attachment["tokens_estimated"].as_u64()?)?;
        }
    }
    bytes.div_ceil(4).checked_add(media_tokens)
}

fn media_is_possible(model: &Value, mime: &str) -> Option<bool> {
    let input_types = model["input_types"]
        .as_array()
        .filter(|types| !types.is_empty());
    let Some(input_types) = input_types else {
        return Some(mime == "text/plain");
    };
    let mut unknown_pattern = false;
    for pattern in input_types.iter().filter_map(Value::as_str) {
        if pattern == mime || pattern == "*" {
            return Some(true);
        }
        if let Some(prefix) = pattern.strip_suffix("/*")
            && !prefix.contains(['*', '?', '['])
        {
            if mime
                .strip_prefix(prefix)
                .is_some_and(|tail| tail.starts_with('/'))
            {
                return Some(true);
            }
            continue;
        }
        unknown_pattern |= pattern.contains(['*', '?', '[']);
    }
    (!unknown_pattern).then_some(false)
}
