use std::{collections::BTreeMap, num::NonZeroU64};

use serde_json::{Map, Value, json, value::RawValue};

use crate::store::{StoreError, tool_sources::ToolSources, valid_identifier};

use super::background::{self, IncompleteTools};
use super::projection_fields::{TextMode, public_message};
use super::redaction::{
    catalog_observation_config, raw_array, raw_extension, raw_fields, selected_fields,
};
use super::session::TimelineCoordinate;
use super::session::TimelineKind;
type Fields = Map<String, Value>;

pub struct ContextSnapshot {
    pub rev: i64,
    pub(crate) entries: Vec<ContextEntry>,
    pub(crate) wire: Option<ContextWireInput>,
    wire_unavailable: bool,
    source_anchor: Option<ContextSourceAnchor>,
}

/// Builder inputs from one authorized read snapshot. Device declaration fields
/// can carry private bindings and are used only inside the process.
pub struct ContextWireInput {
    model: Value,
    prompt_config: Fields,
    tool_config: Fields,
    config_seq: NonZeroU64,
    is_main: bool,
    /// The agent this system slot addresses (CF-22). The reading side declares
    /// it from the observed target; it is never derived from configuration.
    session_id: String,
    agent_id: String,
    usage_baseline: Option<u64>,
    resolved_tools: ToolSources,
    pub compaction_archives: crate::store::compaction::CompactionArchiveDirectory,
}

impl ContextWireInput {
    pub(crate) fn bind_resolved_tools(&mut self, raw: Option<&str>) -> Option<()> {
        use crate::store::tool_sources::{MAX_CONTEXT_CATALOGUE_BYTES, ToolSourceSummaries};

        let catalogue = ToolSourceSummaries::decode(raw).ok()?.into_catalogue();
        let sources = catalogue.into_sources();
        if sources
            .values()
            .any(|source| source.tools.as_ref().is_some_and(|tools| !tools.is_empty()))
        {
            if !self.tool_config.contains_key("mcps")
                || serde_json::to_vec(&sources).ok()?.len() > MAX_CONTEXT_CATALOGUE_BYTES
            {
                return None;
            }
        }
        // Failure-only and empty manifests also carry authoritative service state.
        self.resolved_tools = sources;
        Some(())
    }

    pub fn resolved_tools(&self) -> &ToolSources {
        &self.resolved_tools
    }
    pub(crate) fn from_effective_config(
        raw: Option<&str>,
        config_seq: i64,
        is_main: bool,
        context_used: Option<i64>,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<Self>, StoreError> {
        let Some(raw) = raw else { return Ok(None) };
        if !valid_identifier(session_id) || !valid_identifier(agent_id) {
            return Err(StoreError::InconsistentState);
        }
        let config = raw_fields(raw)?;
        let catalog = catalog_observation_config(&config)?
            .map(|effective| serde_json::to_string(&effective))
            .transpose()
            .map_err(|_| StoreError::InconsistentState)?;
        let resolved;
        let config = if let Some(catalog) = &catalog {
            resolved = raw_fields(catalog)?;
            &resolved
        } else {
            &config
        };
        let Some(model) = config.get("model").filter(|model| model.get() != "null") else {
            return Ok(None);
        };
        let model = raw_fields(model.get())?;
        let mut options = selected_fields(
            &model,
            &[
                "id",
                "name",
                "provider",
                "temperature",
                "max_tokens",
                "supports_custom_tools",
            ],
        );
        if let Some(input_types) = model.get("input_types") {
            let capabilities: Option<Vec<String>> = serde_json::from_str(input_types.get())
                .map_err(|_| StoreError::InconsistentState)?;
            options.insert("input_types".into(), json!(capabilities));
        }
        // Provider-defined body options are carried only for the builder. The public request
        // then selects known protocol fields, including their allowed nested fields.
        if let Some(body) = model
            .get("extra_body")
            .and_then(|body| raw_extension(body, 0))
        {
            options.insert("extra_body".into(), body);
        }
        let mut prompt_config = Fields::new();
        if let Some(limit) = config
            .get("context")
            .and_then(|context| raw_fields(context.get()).ok())
            .and_then(|context| {
                context
                    .get("compaction_archive_limit")
                    .and_then(|raw| serde_json::from_str::<u64>(raw.get()).ok())
            })
        {
            prompt_config.insert("context".into(), json!({"compaction_archive_limit": limit}));
        }
        if let Some(text) = config
            .get("system_prompt")
            .and_then(|value| prompt_text(value))
        {
            prompt_config.insert("system_prompt".into(), Value::String(text));
        }
        if let Some(skills) = config
            .get("skills")
            .and_then(|value| prompt_entries(value, &["description"]))
        {
            prompt_config.insert("skills".into(), skills);
        }
        if is_main
            && let Some(definitions) = config
                .get("subagents")
                .and_then(|value| prompt_entries(value, &["label", "description", "model_policy"]))
        {
            prompt_config.insert("subagents".into(), definitions);
        }
        let config_seq = u64::try_from(config_seq)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(StoreError::InconsistentState)?;
        // Read only the sections used by built-in declaration. The model connection,
        // external tool configuration, and public prompt projection are independent.
        let mut tool_config = Fields::new();
        // Project the same model capabilities used for actual tool selection, not connection secrets.
        let capabilities = selected_fields(&model, &["provider", "supports_custom_tools"]);
        if !capabilities.is_empty() {
            tool_config.insert("model".into(), Value::Object(capabilities));
        }
        // DispatchSubagent selects its declaration by the presence of the agent catalogue.
        if config.contains_key("agent") {
            tool_config.insert("agent".into(), Value::Object(Fields::new()));
        }
        for key in [
            "agent_name",
            "agent_label",
            "tools",
            "mcps",
            "devices",
            "workspaces",
            "permission",
            "hooks",
            "skills",
            "subagents",
        ] {
            if let Some(raw) = config.get(key) {
                let value =
                    serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState)?;
                tool_config.insert(key.into(), value);
            }
        }
        if let Some(mcps) = mcp_transport_fields(config.get("mcps").map(|raw| raw.get())) {
            tool_config.insert("mcps".into(), mcps);
        }
        let usage_baseline = context_used
            .map(u64::try_from)
            .transpose()
            .map_err(|_| StoreError::InconsistentState)?;
        Ok(Some(Self {
            model: Value::Object(options),
            prompt_config,
            tool_config,
            config_seq,
            is_main,
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
            usage_baseline,
            resolved_tools: Default::default(),
            compaction_archives: Default::default(),
        }))
    }

    /// The V-19 total from this snapshot's agent row, including later additions.
    /// Zero is valid. `None` is an unknown or invalidated baseline.
    pub fn usage_baseline(&self) -> Option<u64> {
        self.usage_baseline
            .filter(|_| self.compaction_archives.baseline_matches())
    }

    /// Private configuration for the in-process built-in declaration consumer.
    pub fn tool_declaration_input(&self) -> (NonZeroU64, &Map<String, Value>) {
        (self.config_seq, &self.tool_config)
    }

    pub fn model_options(&self) -> &Value {
        &self.model
    }

    pub fn prompt_config(&self) -> &Map<String, Value> {
        &self.prompt_config
    }

    pub fn is_main(&self) -> bool {
        self.is_main
    }

    /// The agent the system slot addresses, as declared by the observed target.
    pub fn identity(&self) -> (&str, &str) {
        (&self.session_id, &self.agent_id)
    }

    pub fn system_prompt(&self) -> Option<&str> {
        self.prompt_config
            .get("system_prompt")
            .and_then(Value::as_str)
    }
}

fn mcp_transport_fields(raw: Option<&str>) -> Option<Value> {
    let Some(raw) = raw else {
        return Some(Value::Array(Vec::new()));
    };
    let value: Value = serde_json::from_str(raw).ok()?;
    let mut sources = Vec::new();
    for item in value.as_array()? {
        if item.get("$secret").is_some() {
            return None;
        }
        let mut source = Map::new();
        for key in ["name", "transport", "device"] {
            if let Some(field) = item.get(key) {
                if field.get("$secret").is_some() {
                    return None;
                }
                if let Some(text) = field.as_str() {
                    source.insert(key.into(), Value::String(text.into()));
                }
            }
        }
        sources.push(Value::Object(source));
    }
    Some(Value::Array(sources))
}

fn prompt_text(value: &RawValue) -> Option<String> {
    serde_json::from_str(value.get()).ok()
}

fn prompt_entries(value: &RawValue, optional_keys: &[&str]) -> Option<Value> {
    raw_array(value, |item| {
        let fields = raw_fields(item.get()).ok()?;
        let name = prompt_text(fields.get("name")?).filter(|name| !name.is_empty())?;
        let mut entry = Fields::from_iter([("name".into(), Value::String(name))]);
        for &key in optional_keys {
            let value = fields.get(key).and_then(|value| match key {
                "model_policy" => prompt_model_policy(value),
                _ => prompt_text(value).map(Value::String),
            });
            if let Some(value) = value {
                entry.insert(key.into(), value);
            }
        }
        Some(Value::Object(entry))
    })
}

fn prompt_model_policy(value: &RawValue) -> Option<Value> {
    if let Some(selection) = prompt_text(value) {
        return matches!(selection.as_str(), "automatic" | "inheritFixed")
            .then_some(Value::String(selection));
    }
    let policy = raw_fields(value.get()).ok()?;
    let model_id = prompt_text(policy.get("model_id")?)?;
    let mut fields = Fields::from_iter([("model_id".into(), Value::String(model_id))]);
    if let Some(level) = policy
        .get("thinking_level")
        .and_then(|value| prompt_text(value))
    {
        fields.insert("thinking_level".into(), Value::String(level));
    }
    Some(Value::Object(fields))
}

pub(crate) struct ContextEntry {
    pub(crate) key: String,
    pub(crate) seq: i64,
    /// Original committed message (Detail-projected for decode_message / private wire / metering).
    pub(crate) message: Fields,
}

impl ContextEntry {
    /// Decode one active `view_context` row into the original committed message
    /// projected at `TextMode::Detail`. The public whitelist and field filtering
    /// are kept; no `public_output` mirror is overlaid and no read-time masking
    /// runs. Returns `Ok(None)` for `system` rows (omitted from context snapshots).
    pub(crate) fn from_stored(
        key: String,
        seq: i64,
        raw_message: Option<&str>,
    ) -> Result<Option<Self>, StoreError> {
        let raw = raw_message.ok_or(StoreError::InconsistentState)?;
        let fields =
            super::redaction::decode_message_field(raw).ok_or(StoreError::InconsistentState)?;
        if fields.get("role").and_then(Value::as_str) == Some("system") {
            return Ok(None);
        }
        let message = public_message(&Value::Object(fields), TextMode::Detail)
            .ok_or(StoreError::InconsistentState)?;
        Ok(Some(Self { key, seq, message }))
    }
}

#[derive(serde::Serialize)]
struct ContextSourceAnchor {
    context_entry_id: String,
    seq: i64,
    idx: i64,
    entry_key: String,
    run_id: Option<String>,
}

pub(crate) struct ContextSourceCard {
    pub(crate) coordinate: TimelineCoordinate,
    pub(crate) entry_key: String,
    pub(crate) run_id: Option<String>,
    pub(crate) last_seq: i64,
    pub(crate) kind: TimelineKind,
    pub(crate) call_id: Option<String>,
}

impl ContextSnapshot {
    pub(crate) fn new(rev: i64, entries: Vec<ContextEntry>) -> Self {
        Self {
            rev,
            entries,
            wire: None,
            wire_unavailable: false,
            source_anchor: None,
        }
    }

    /// Cards are ordered by their actual display coordinates.
    pub(crate) fn set_source_cards(&mut self, cards: Vec<ContextSourceCard>) {
        use TimelineKind::{
            InboxMessage, ModelContent, ToolDispatch, ToolEnd, ToolProposal, UserInput,
        };

        let mut inputs = BTreeMap::new();
        let mut model_content = BTreeMap::new();
        let mut calls = BTreeMap::new();
        let mut results = BTreeMap::new();
        for card in &cards {
            let seq = card.coordinate.seq;
            match card.kind {
                UserInput | InboxMessage => {
                    inputs.entry(seq).or_insert(card);
                }
                ModelContent => {
                    model_content.entry(seq).or_insert(card);
                }
                _ => {}
            }
            if let Some(call_id) = card.call_id.as_deref() {
                if matches!(card.kind, ToolProposal | ToolDispatch | ToolEnd) {
                    calls.insert((seq, call_id), card);
                }
                if card.kind == ToolEnd {
                    results.entry((card.last_seq, call_id)).or_insert(card);
                }
            }
        }
        self.source_anchor = self.entries.iter().rev().find_map(|entry| {
            let seq = entry.seq;
            let card = match entry.message.get("role")?.as_str()? {
                "user" => inputs.get(&seq).copied(),
                "assistant" => model_content.get(&seq).copied().or_else(|| {
                    entry
                        .message
                        .get("tool_calls")?
                        .as_array()?
                        .iter()
                        .filter_map(|call| calls.get(&(seq, call.get("id")?.as_str()?)).copied())
                        .max_by_key(|card| card.coordinate)
                }),
                "tool" => results
                    .get(&(seq, entry.message.get("tool_call_id")?.as_str()?))
                    .copied(),
                _ => None,
            }?;
            Some(ContextSourceAnchor {
                context_entry_id: format!("context:{}", entry.key),
                seq: card.coordinate.seq,
                idx: card.coordinate.idx,
                entry_key: card.entry_key.clone(),
                run_id: card.run_id.clone(),
            })
        });
    }

    /// Called when effective request inputs exist but catalogue recovery may have failed.
    pub(crate) fn set_wire_result(&mut self, wire: Option<ContextWireInput>) {
        self.wire_unavailable = wire.is_none();
        self.wire = wire;
    }

    pub fn wire_unavailable(&self) -> bool {
        self.wire_unavailable
    }

    pub fn wire_source(&self) -> Option<&ContextWireInput> {
        self.wire.as_ref()
    }

    /// Private wire/native/metering entries: always the original committed message.
    pub fn wire_entries(&self) -> impl ExactSizeIterator<Item = (&str, &Map<String, Value>)> {
        self.entries
            .iter()
            .map(|entry| (entry.key.as_str(), &entry.message))
    }

    /// Consume the authorized snapshot without materializing a second response or a model wire.
    pub fn into_background(self, policy: IncompleteTools, note: Option<&str>) -> (Vec<Value>, Option<Value>) {
        let anchor = self.source_anchor.map(|anchor| {
            let mut value = json!(anchor);
            value["context_rev"] = json!(self.rev);
            value
        });
        let entries = self.entries.into_iter().map(|entry| entry.message)
            .filter(portable).filter(|m| note.is_none() || m.get("kind").and_then(Value::as_str) != Some("background_note"))
            .map(Value::Object).collect();
        let mut messages = background::export(entries, policy);
        if let Some(note) = note {
            messages.push(json!({"role":"system-reminder","kind":"background_note","content":note}));
        }
        (background::finish(messages), anchor)
    }

    pub fn into_json(self, session_id: &str, agent_id: &str, entries_only: bool) -> Value {
        self.into_json_with_policy(session_id,agent_id,entries_only,IncompleteTools::Complete)
    }

    pub fn into_json_with_policy(self, session_id: &str, agent_id: &str, entries_only: bool, policy: IncompleteTools) -> Value {
        let mut entries = Vec::with_capacity(self.entries.len());
        let mut background = Vec::new();
        for entry in self.entries {
            let key = entry.key.clone();
            let mut public = entry.message;
            if public.get("role").and_then(Value::as_str) == Some("summary-info") {
                public.insert("covered_until".into(), Value::Null);
            }
            if !entries_only && portable(&public) {
                background.push(Value::Object(public.clone()));
            }
            let mut message = if entries_only {
                public
            } else {
                // Both surfaces publish the whole text (V-13); the projection only drops
                // non-whitelisted fields and withholds credentials.
                public_message(&Value::Object(public), TextMode::Preview)
                    .expect("context messages have already passed role validation")
            };
            message.insert("id".into(), json!(format!("context:{key}")));
            entries.push(message);
        }
        let mut response = json!({
            "session_id": session_id, "agent_id": agent_id, "rev": self.rev, "entries": entries,
        });
        if entries_only && let Some(anchor) = self.source_anchor {
            response["source_anchor"] = json!(anchor);
        }
        if !entries_only {
            response["background_messages"] = Value::Array(background::finish(background::export(background,policy)));
            response["system_messages"] = json!([]);
        }
        response
    }
}

fn portable(message: &Fields) -> bool {
    match message.get("role").and_then(Value::as_str) {
        Some("system") => false,
        Some("system-reminder") => !matches!(
            message.get("kind").and_then(Value::as_str),
            Some(
                "model_init"
                    | "model_switch"
                    | "permission_init"
                    | "permission_switch"
                    | "workspace_init"
                    | "workspace_switch"
                    | "workspace_list_change"
                    | "tool_unavailable"
                    | "tool_recovered"
                    | "injection_footer"
            )
        ),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assistant_json(content: &str, reasoning: &str, tool_calls: Value) -> String {
        json!({
            "role": "assistant",
            "content": content,
            "reasoning": reasoning,
            "timestamp": 1.0,
            "metadata": {},
            "tool_calls": tool_calls,
            "usage": null,
            "model": "fixture-model",
            "finished_reason": "tool_calls",
            "latency_ms": 0.0,
            "ttft_ms": 0.0,
            "throughput_tps": 0.0,
            "reasoning_ms": 0.0,
            "content_ms": 0.0,
            "tool_ms": 0.0,
            "system_reminders": [],
        })
        .to_string()
    }

    // @proves CF-30 V-13
    // @scenario context-detail-matches-request@1b373fc7e43be7d7
    #[test]
    fn context_snapshot_ignores_a_declared_mask_and_keeps_existing_field_filters() {
        // Both rows are legacy (no durable mirror): a context read no longer
        // re-masks them with any configuration. What remains is the field
        // whitelist: `tool_calls[].title` (not whitelisted) is dropped, and a long
        // `content` is published whole on every surface (V-13) — the former preview
        // clip is gone.
        let mut long_content = "a".repeat(6000);
        long_content.push_str("SEKRIT_STEP1 and KEEP_STEP2 tail");

        let raw_step1 = assistant_json(
            &long_content,
            "think SEKRIT_STEP1 and KEEP_STEP2",
            json!([{
                "id": "call-1",
                "name": "Read",
                "title": "Read SEKRIT_STEP1",
                "arguments": {"path": "/tmp/SEKRIT_STEP1", "note": "KEEP_STEP2"},
                "side_effect": false,
            }]),
        );
        let raw_legacy = assistant_json(
            "legacy KEEP_STEP2 reply",
            "legacy KEEP_STEP2 think",
            json!([{
                "id": "call-2",
                "name": "Read",
                "arguments": {"path": "/tmp/KEEP_STEP2"},
                "side_effect": false,
            }]),
        );

        let e1 = ContextEntry::from_stored("ctx:2".into(), 2, Some(&raw_step1))
            .unwrap()
            .unwrap();
        let e2 = ContextEntry::from_stored("ctx:4".into(), 4, Some(&raw_legacy))
            .unwrap()
            .unwrap();
        let snapshot = ContextSnapshot::new(4, vec![e1, e2]);

        // The only wire iterator is the original committed message.
        let raw_entries: Vec<_> = snapshot.wire_entries().collect();
        assert_eq!(raw_entries[0].1["content"], json!(long_content));
        assert_eq!(
            raw_entries[0].1["reasoning"],
            json!("think SEKRIT_STEP1 and KEEP_STEP2")
        );
        assert_eq!(
            raw_entries[0].1["tool_calls"][0]["arguments"]["path"],
            json!("/tmp/SEKRIT_STEP1")
        );
        assert_eq!(
            raw_entries[1].1["content"],
            json!("legacy KEEP_STEP2 reply")
        );

        // The field filters are unchanged: `title` never reached the projection, and the
        // background copy clears `reasoning` on assistant messages. The long `content`
        // reaches the debug surface whole — past the former 4096-byte clip, no ellipsis.
        let json = snapshot.into_json("s", "m", false);
        let entries = json["entries"].as_array().unwrap();
        assert!(entries[0]["tool_calls"][0].get("title").is_none());
        let step1_preview = entries[0]["content"].as_str().unwrap();
        assert_eq!(step1_preview, long_content.as_str());
        assert!(!step1_preview.ends_with('…'), "the over-long field is no longer clipped");
        assert_eq!(entries[1]["content"], json!("legacy KEEP_STEP2 reply"));
        assert_eq!(
            json["background_messages"][0]["content"],
            json!(long_content)
        );
        assert_eq!(json["background_messages"][0]["reasoning"], json!(""));
    }

    // @proves CF-30
    #[test]
    fn from_stored_fails_closed_on_malformed_messages_and_skips_system_rows() {
        // Invalid JSON.
        assert!(matches!(
            ContextEntry::from_stored("ctx:2".into(), 2, Some("{broken")),
            Err(StoreError::InconsistentState)
        ));
        // A missing message field is inconsistent state.
        assert!(matches!(
            ContextEntry::from_stored("ctx:2".into(), 2, None),
            Err(StoreError::InconsistentState)
        ));
        // An unknown role has no projection and is refused.
        assert!(matches!(
            ContextEntry::from_stored("ctx:2".into(), 2, Some(r#"{"role":"mystery"}"#)),
            Err(StoreError::InconsistentState)
        ));
        // A system row is omitted from the snapshot, whatever it carries.
        let system = json!({"role": "system", "source": "engine", "content": "p", "timestamp": 1.0, "metadata": {}}).to_string();
        assert!(
            ContextEntry::from_stored("ctx:0".into(), 1, Some(&system))
                .unwrap()
                .is_none()
        );
    }
}
