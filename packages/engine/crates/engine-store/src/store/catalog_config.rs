//! Next-generation model catalogue (`config.models[]`) and model policy
//! (`config.agent.model_policy`) for the P0 first-message chain.
//!
//! The public configuration keeps the declared catalogue and policy. Runtime
//! consumers (`EffectiveModel`, the context window, the system prompt, the
//! tool whitelist) read the legacy flat top-level keys, so the effective
//! configuration handed to Runtime is the declared object plus derived
//! top-level keys. The derivation never replaces the declaration: the
//! catalogue and policy remain the merge and comparison basis for the next
//! `config_patch`, the journal delta and the public read faces.
//!
//! Two entry points, by the stage that owns each check:
//!
//! * [`validate_shapes`] runs before inbox persistence. It inspects only what
//!   the request itself declares and what the existing readers would refuse
//!   later: field types, the closed field set, protocol names. It deliberately
//!   decides nothing that relates two declarations — neither whether
//!   `agent.model_policy.model_id` names a catalogue entry nor whether two
//!   catalogue entries share an `id`. A `config_patch` cannot be judged
//!   without the effective baseline, so those belong to intake.
//! * [`resolve`] runs at intake, on the composed sealed candidate. It checks
//!   the references (policy → catalogue, level → model, default level →
//!   levels, catalogue id uniqueness) and derives the Runtime-facing keys. A
//!   refusal here is an `input.rejected` fact, not a synchronous HTTP 400.
//!
//! Everything here is pure JSON. Sealed `$secret` envelopes are copied as
//! opaque values and never opened. This crate cannot depend on Runtime
//! (Runtime depends on Store), so the protocol names and the model field set
//! mirror Runtime's `EffectiveModel` reader and must be kept aligned with it.

use std::{collections::HashSet, fmt};

use serde_json::{Map, Value, json};

const MODELS: &str = "models";
pub(crate) const SUBAGENT_MODEL_IDS: &str = "subagent_model_ids";
const AGENT: &str = "agent";
const SUBAGENTS: &str = "subagents";
const MODEL_POLICY: &str = "model_policy";
/// Internal key in a child instance's initial effective configuration.
pub const SUBAGENT_MODEL_SELECTION: &str = "model_selection";

/// A child's declared policy. A missing declaration preserves legacy dispatch behavior.
#[derive(Clone, Copy)]
pub enum SubagentModelPolicy<'a> {
    Automatic,
    InheritFixed,
    Fixed(&'a Map<String, Value>),
}

impl<'a> SubagentModelPolicy<'a> {
    pub fn read(policy: Option<&'a Value>) -> Result<Option<Self>, ShapeError> {
        let policy = match policy {
            None => return Ok(None),
            Some(Value::String(value)) if value == "automatic" => Self::Automatic,
            Some(Value::String(value)) if value == "inheritFixed" => Self::InheritFixed,
            Some(value) => {
                let policy = readable(value).ok_or(
                    "subagents[].model_policy: expected automatic, inheritFixed, or a fixed model object",
                )?;
                non_blank(policy.get(MODEL_ID))
                    .ok_or("subagents[].model_policy.model_id: expected a non-blank string")?;
                validate_policy_shape(policy)?;
                Self::Fixed(policy)
            }
        };
        Ok(Some(policy))
    }

    pub fn selection(self) -> SubagentModelSelection {
        match self {
            Self::Automatic => SubagentModelSelection::Automatic,
            Self::InheritFixed => SubagentModelSelection::InheritFixed,
            Self::Fixed(_) => SubagentModelSelection::Fixed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SubagentModelSelection {
    Automatic,
    Fixed,
    InheritFixed,
}

impl SubagentModelSelection {
    /// Absence denotes legacy behavior. An invalid persisted value must not fall back to it.
    pub fn read(config: &Map<String, Value>) -> Result<Option<Self>, &'static str> {
        config
            .get(SUBAGENT_MODEL_SELECTION)
            .map(|value| {
                serde::Deserialize::deserialize(value)
                    .map_err(|_| "model_selection: expected automatic, fixed, or inheritFixed")
            })
            .transpose()
    }
}

/// A catalogue entry's own key (`models[].id`).
const ID: &str = "id";
/// The policy's reference to a catalogue entry (`model_policy.model_id`).
const MODEL_ID: &str = "model_id";
const THINKING_LEVEL: &str = "thinking_level";
const THINKING_LEVELS: &str = "thinking_levels";
const DEFAULT_THINKING_LEVEL: &str = "default_thinking_level";
const CONTEXT_WINDOW_TOKENS: &str = "context_window_tokens";
const DEVICES: &str = "devices";
const LIST: &str = "list";
const EXTRA_BODY: &str = "extra_body";
const TEMPERATURE: &str = "temperature";
const WINDOW: &str = "window";

/// Runtime `ModelProtocol::as_str`. Membership is engine validation here too.
const PROTOCOLS: [&str; 3] = ["openai-responses", "openai-chat", "anthropic-messages"];

/// `models.md` field tables. Closed: an undeclared field is refused.
const MODEL_FIELDS: [&str; 20] = [
    ID,
    "label",
    "description",
    "provider",
    "name",
    "base_url",
    "api_key",
    CONTEXT_WINDOW_TOKENS,
    "max_tokens",
    TEMPERATURE,
    "input_types",
    "supports_custom_tools",
    "max_retries",
    "timeout_s",
    "output_idle_timeout_s",
    EXTRA_BODY,
    "extra_headers",
    "response_header_forwarding",
    DEFAULT_THINKING_LEVEL,
    THINKING_LEVELS,
];
const LEVEL_FIELDS: [&str; 3] = [ID, EXTRA_BODY, TEMPERATURE];
const POLICY_FIELDS: [&str; 2] = [MODEL_ID, THINKING_LEVEL];

/// Static field names, so a refusal can only ever echo a contract field.
type ShapeError = &'static str;

// ---------------------------------------------------------------------------
// Shapes (before the inbox)
// ---------------------------------------------------------------------------

/// Request-local shape check for the model catalogue and the model policies.
///
/// `Err` is the public `INVALID_CONFIG` reason and names the field. The HTTP
/// entry point calls this on the wire configuration before sealing;
/// [`resolve`] calls it again on the composed candidate, so both stages
/// refuse identical shapes and neither stage invents its own.
pub fn validate_shapes(config: &Map<String, Value>) -> Result<(), ShapeError> {
    if let Some(scope) = config.get(SUBAGENT_MODEL_IDS) {
        let ids = scope
            .as_array()
            .ok_or("subagent_model_ids: expected an array of model IDs")?;
        let mut seen = HashSet::new();
        for id in ids {
            let id =
                non_blank(Some(id)).ok_or("subagent_model_ids: expected non-blank model IDs")?;
            if !seen.insert(id) {
                return Err("subagent_model_ids: duplicate model ID");
            }
        }
    }
    if let Some(models) = declared(config, MODELS) {
        let models = models
            .as_array()
            .ok_or("models: expected an array of working models")?;
        for model in models {
            let model = readable(model).ok_or("models[]: expected an object")?;
            validate_model_shape(model)?;
        }
    }
    if let Some(agent) = declared(config, AGENT) {
        let agent = readable(agent).ok_or("agent: expected an object")?;
        if let Some(policy) = declared(agent, MODEL_POLICY) {
            validate_policy_shape(
                readable(policy).ok_or("agent.model_policy: expected an object")?,
            )?;
        }
    }
    if let Some(subagents) = declared(config, SUBAGENTS) {
        let subagents = subagents
            .as_array()
            .ok_or("subagents: expected an array of agent definitions")?;
        for definition in subagents {
            let definition = readable(definition).ok_or("subagents[]: expected an object")?;
            if definition.contains_key(SUBAGENT_MODEL_SELECTION) {
                return Err("subagents[].model_selection: use model_policy instead");
            }
            SubagentModelPolicy::read(definition.get(MODEL_POLICY))?;
        }
    }
    if let Some(devices) = declared(config, DEVICES) {
        validate_device_shapes(readable(devices).ok_or("devices: expected an object")?)?;
    }
    Ok(())
}

/// DV-35 shape at the store's own admission boundary: `http` and `ws`
/// devices carry their authorization only as a sealed envelope, `local`
/// carries no endpoint, and each network transport rejects the other's
/// addressing field. The store never opens the envelope; refusing plaintext
/// (Q-0073) means a durable configuration cannot hold an unsealed device
/// credential even when a caller bypasses the HTTP layer.
fn validate_device_shapes(devices: &Map<String, Value>) -> Result<(), ShapeError> {
    let list = devices
        .get(LIST)
        .and_then(Value::as_array)
        .ok_or("devices.list: expected an array of device declarations")?;
    for device in list {
        let device = readable(device).ok_or("devices.list[]: expected an object")?;
        non_blank(device.get(ID))
            .ok_or("devices.list[].id: expected a non-blank device reference")?;
        let transport = device
            .get("type")
            .and_then(Value::as_str)
            .ok_or("devices.list[].type: expected http, ws, or local")?;
        match transport {
            "local" => {
                if device.contains_key("endpoint") {
                    return Err("devices.list[]: local must not carry an endpoint");
                }
            }
            "ws" => {
                if device.contains_key("base_url") {
                    return Err("devices.list[]: ws must not carry base_url");
                }
                non_blank(device.get("endpoint"))
                    .ok_or("devices.list[]: ws requires an endpoint")?;
                sealed_device_token(device)?;
            }
            "http" => {
                if device.contains_key("endpoint") {
                    return Err("devices.list[]: http must not carry an endpoint");
                }
                non_blank(device.get("base_url"))
                    .ok_or("devices.list[]: http requires a base_url")?;
                sealed_device_token(device)?;
            }
            _ => return Err("devices.list[]: unknown device type"),
        }
    }
    Ok(())
}

/// A network device's authorization travels only as a sealed envelope.
fn sealed_device_token(device: &Map<String, Value>) -> Result<(), ShapeError> {
    let token = device
        .get("token")
        .ok_or("devices.list[]: network device requires a token")?;
    let sealed = token
        .as_object()
        .is_some_and(|fields| fields.len() == 1 && fields.contains_key("$secret"));
    if !sealed {
        return Err("devices.list[].token: must be a sealed envelope; plaintext is refused");
    }
    Ok(())
}

fn validate_model_shape(model: &Map<String, Value>) -> Result<(), ShapeError> {
    non_blank(model.get(ID)).ok_or("models[].id: expected a non-blank string")?;
    non_blank(model.get("name")).ok_or("models[].name: expected a non-blank string")?;
    non_blank(model.get("base_url")).ok_or("models[].base_url: expected a non-blank string")?;
    if let Some(provider) = declared(model, "provider") {
        provider
            .as_str()
            .filter(|provider| PROTOCOLS.contains(provider))
            .ok_or("models[].provider: unknown model protocol")?;
    }
    if let Some(tokens) = declared(model, CONTEXT_WINDOW_TOKENS) {
        if !tokens.as_u64().is_some_and(|tokens| tokens > 0) {
            return Err("models[].context_window_tokens: expected a positive integer");
        }
    }
    for field in ["max_tokens", "max_retries"] {
        if let Some(count) = declared(model, field) {
            if count.as_u64().is_none() {
                return Err("models[]: retry and token limits must be non-negative integers");
            }
        }
    }
    if declared(model, TEMPERATURE).is_some_and(|value| !value.as_f64().is_some_and(f64::is_finite))
    {
        return Err("models[].temperature: expected a finite number or null");
    }
    if model
        .get("supports_custom_tools")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err("models[].supports_custom_tools: expected a boolean");
    }
    if let Some(types) = declared(model, "input_types") {
        if !types
            .as_array()
            .is_some_and(|types| types.iter().all(|value| value.as_str().is_some()))
        {
            return Err("models[].input_types: expected an array of strings");
        }
    }
    for field in ["timeout_s", "output_idle_timeout_s"] {
        if let Some(seconds) = declared(model, field) {
            if !seconds
                .as_f64()
                .is_some_and(|seconds| seconds.is_finite() && seconds > 0.0)
            {
                return Err("models[]: timeout fields must be positive seconds");
            }
        }
    }
    for field in [EXTRA_BODY, "extra_headers", "response_header_forwarding"] {
        if let Some(value) = declared(model, field) {
            if !readable(value).is_some() {
                return Err("models[]: request parameters must be readable objects");
            }
        }
    }
    if declared(model, "api_key").is_some_and(|key| key.as_str().is_some_and(|key| key.is_empty()))
    {
        return Err("models[].api_key: expected a sealed value");
    }
    if let Some(levels) = declared(model, THINKING_LEVELS) {
        let levels = levels
            .as_array()
            .ok_or("models[].thinking_levels: expected an array")?;
        for level in levels {
            let level = readable(level).ok_or("models[].thinking_levels[]: expected an object")?;
            non_blank(level.get(ID))
                .ok_or("models[].thinking_levels[].id: expected a non-blank string")?;
            if let Some(body) = declared(level, EXTRA_BODY) {
                if readable(body).is_none() {
                    return Err("models[].thinking_levels[].extra_body: expected an object");
                }
            }
            if declared(level, TEMPERATURE)
                .is_some_and(|value| !value.as_f64().is_some_and(f64::is_finite))
            {
                return Err(
                    "models[].thinking_levels[].temperature: expected a finite number or null",
                );
            }
            closed(level, &LEVEL_FIELDS, "models[].thinking_levels[]")?;
        }
    }
    if declared(model, DEFAULT_THINKING_LEVEL).is_some_and(|level| non_blank(Some(level)).is_none())
    {
        return Err("models[].default_thinking_level: expected a non-blank string");
    }
    closed(model, &MODEL_FIELDS, "models[]")
}

fn validate_policy_shape(policy: &Map<String, Value>) -> Result<(), ShapeError> {
    if policy.contains_key(MODEL_ID) && non_blank(policy.get(MODEL_ID)).is_none() {
        return Err("model_policy.model_id: expected a non-blank string");
    }
    if policy.contains_key(THINKING_LEVEL) && non_blank(policy.get(THINKING_LEVEL)).is_none() {
        return Err("model_policy.thinking_level: expected a non-blank string");
    }
    closed(policy, &POLICY_FIELDS, "model_policy")
}

// ---------------------------------------------------------------------------
// Resolution (at intake, on the composed sealed candidate)
// ---------------------------------------------------------------------------

/// Composed sealed candidate → the effective configuration Runtime consumes.
///
/// The input is the declaration after `config`/`config_patch` composition and
/// secret sealing. The output keeps every declared key untouched and adds the
/// Runtime-facing top-level keys derived from `models[]` and
/// `agent.model_policy`:
///
/// * `model` — the selected catalogue entry (identity, connection and request
///   parameters). The effective level's `extra_body` overrides the model's by
///   top-level key, a same-named object replacing the whole entry. `model.thinking_level`
///   records the effective level, absent when the model has none.
/// * `context.window` — the selected model's `context_window_tokens`, unless
///   `agent.context` already declares a `window`.
/// * `system_prompt`, `tools`, `skills`, `budget`, `context` — copied from
///   `agent`, so the existing Runtime readers keep working unchanged.
/// * `agent_name`, `agent_label` — the main agent's `name` and `label`.
/// * `subagents` — each definition gets the same flattening for the fields it
///   declares; its `model_policy` is checked but not resolved, because the
///   dispatch selection is frozen per child session at dispatch time.
///
/// A refusal names the field and is reported as `input.rejected`.
pub(crate) fn resolve(config: &Map<String, Value>) -> Result<Map<String, Value>, ShapeError> {
    validate_shapes(config)?;
    let agent = declared(config, AGENT)
        .and_then(readable)
        .ok_or("agent: expected an agent declaration")?;
    let models = declared(config, MODELS)
        .map(|models| {
            models
                .as_array()
                .map(Vec::as_slice)
                .ok_or("models: expected an array of working models")
        })
        .transpose()?
        .unwrap_or_default();
    check_ids(models)?;
    if let Some(ids) = config.get(SUBAGENT_MODEL_IDS).and_then(Value::as_array) {
        for id in ids {
            if !models.iter().any(|model| model.get(ID) == Some(id)) {
                return Err("subagent_model_ids: model ID not found in models");
            }
        }
    }
    let (model, level) = select_main(agent, models)?;
    for definition in declared(config, SUBAGENTS)
        .map(|list| {
            list.as_array()
                .map(Vec::as_slice)
                .ok_or("subagents: expected an array of agent definitions")
        })
        .transpose()?
        .unwrap_or_default()
    {
        let definition = readable(definition).ok_or("subagents[]: expected an object")?;
        if let Some(SubagentModelPolicy::Fixed(policy)) =
            SubagentModelPolicy::read(definition.get(MODEL_POLICY))?
        {
            select(policy, models)?;
        }
    }
    let mut effective = config.clone();
    effective.insert("model".into(), derived_model(model, level));
    let mut context = declared(agent, "context")
        .and_then(readable)
        .cloned()
        .unwrap_or_default();
    if let Some(window) = model.get(CONTEXT_WINDOW_TOKENS) {
        context.entry(WINDOW).or_insert_with(|| window.clone());
    }
    effective.insert("context".into(), Value::Object(context));
    for field in [
        "system_prompt",
        "tools",
        "mcps",
        "skills",
        "budget",
    ] {
        if let Some(value) = declared(agent, field) {
            effective.insert(field.into(), value.clone());
        }
    }
    effective.insert(
        "agent_name".into(),
        agent.get("name").cloned().unwrap_or(Value::Null),
    );
    effective.insert(
        "agent_label".into(),
        agent.get("label").cloned().unwrap_or(Value::Null),
    );
    Ok(effective)
}

/// Catalogue ids are unique inside one composed configuration.
fn check_ids(models: &[Value]) -> Result<(), ShapeError> {
    let mut ids = HashSet::new();
    for model in models {
        let model = readable(model).ok_or("models[]: expected an object")?;
        let id = non_blank(model.get(ID)).ok_or("models[].id: expected a non-blank string")?;
        if !ids.insert(id) {
            return Err("models[].id: duplicate model id in this configuration");
        }
    }
    Ok(())
}

/// Select the main model from the already committed catalogue and declaration.
pub(crate) fn select_main<'a>(
    agent: &'a Map<String, Value>,
    models: &'a [Value],
) -> Result<(&'a Map<String, Value>, Option<&'a str>), ShapeError> {
    let policy = declared(agent, MODEL_POLICY)
        .and_then(readable)
        .ok_or("agent.model_policy: expected an object declaring model_id")?;
    select(policy, models)
}

/// The Runtime-facing model and its window, frozen at dispatch acceptance.
#[derive(Debug, PartialEq)]
pub struct SelectedSubagentModel {
    pub model: Value,
    pub context_window_tokens: Option<u64>,
}

fn allows_subagent_model(config: &Map<String, Value>, id: &str) -> bool {
    match config.get(SUBAGENT_MODEL_IDS) {
        None => true,
        Some(scope) => scope
            .as_array()
            .is_some_and(|ids| ids.iter().any(|candidate| candidate.as_str() == Some(id))),
    }
}

/// The key the environment notice reads to spell each `model:level` choice:
/// the display name when no other selectable entry carries it, the catalogue
/// id otherwise (CF-19).
pub const SUBAGENT_MODEL_REFERENCE: &str = "reference";

/// Public model selection metadata for environment notices.
pub fn subagent_prompt_models(config: &Map<String, Value>) -> Vec<Value> {
    let entries: Vec<&Map<String, Value>> = selectable_models(config).collect();
    entries
        .iter()
        .filter_map(|model| {
            let id = model.get(ID)?.as_str()?;
            let mut visible = Map::from_iter([(ID.into(), json!(id))]);
            let label = display_name(model);
            if let Some(label) = label {
                visible.insert("label".into(), json!(label));
            }
            visible.insert(SUBAGENT_MODEL_REFERENCE.into(), json!(shown_reference(config, model)));
            if let Some(description) = model.get("description").and_then(Value::as_str) {
                visible.insert("description".into(), json!(description));
            }
            if let Some(window) = model.get(CONTEXT_WINDOW_TOKENS).and_then(Value::as_u64) {
                visible.insert(CONTEXT_WINDOW_TOKENS.into(), json!(window));
            }
            if let Some(types) = model.get("input_types").and_then(Value::as_array) {
                let types: Vec<_> = types.iter().filter_map(Value::as_str).collect();
                visible.insert("input_types".into(), json!(types));
            }
            if let Some(levels) = model.get(THINKING_LEVELS).and_then(Value::as_array) {
                let levels: Vec<_> = levels
                    .iter()
                    .filter_map(|level| level.get(ID)?.as_str())
                    .filter(|level| subagent_model_choice_valid(id, level))
                    .map(|id| json!({"id": id}))
                    .collect();
                visible.insert(THINKING_LEVELS.into(), json!(levels));
            }
            Some(Value::Object(visible))
        })
        .collect()
}

/// A model reference that resolved to no selectable catalogue entry. The text
/// is the model-facing reason (SA-17): it names what was given and what can be
/// used instead, so a misspelt name, a shared display name, an unknown level and
/// a missing required `model` read as four different refusals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelReferenceError(String);

impl ModelReferenceError {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ModelReferenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ModelReferenceError {}

/// The selectable catalogue entries in declaration order.
fn selectable_models(parent: &Map<String, Value>) -> impl Iterator<Item = &Map<String, Value>> {
    declared(parent, MODELS)
        .into_iter()
        .filter_map(|models| models.as_array())
        .flatten()
        .filter_map(readable)
        .filter(|model| {
            model
                .get(ID)
                .and_then(Value::as_str)
                .is_some_and(|id| allows_subagent_model(parent, id))
        })
}

/// The one spelling the model is shown for an entry (CF-19): the display name
/// when no other selectable entry carries it, otherwise the catalogue id.
fn shown_reference<'a>(parent: &Map<String, Value>, model: &'a Map<String, Value>) -> &'a str {
    let id = model.get(ID).and_then(Value::as_str).unwrap_or_default();
    match display_name(model) {
        Some(name)
            if selectable_models(parent)
                .filter(|other| display_name(other) == Some(name))
                .count()
                <= 1 =>
        {
            name
        }
        _ => id,
    }
}

fn display_name(model: &Map<String, Value>) -> Option<&str> {
    model
        .get("label")
        .and_then(Value::as_str)
        .filter(|label| !label.trim().is_empty())
        .or_else(|| model.get("name").and_then(Value::as_str))
}

fn joined<'a>(items: impl IntoIterator<Item = &'a str>) -> String {
    items.into_iter().collect::<Vec<_>>().join(", ")
}

/// The references the model can copy for the selectable scope, in the spelling
/// each entry is shown with.
fn usable_references(parent: &Map<String, Value>) -> String {
    selectable_models(parent)
        .flat_map(|model| {
            let reference = shown_reference(parent, model);
            let id = model.get(ID).and_then(Value::as_str).unwrap_or_default();
            levels(model)
                .filter_map(|level| level.get(ID).and_then(Value::as_str))
                .filter(|level| subagent_model_choice_valid(id, level))
                .map(move |level| format!("{reference}:{level}"))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Resolve an automatic choice against the current scope of usable model/level pairs.
pub fn select_automatic_subagent_model(
    parent: &Map<String, Value>,
    choice: Option<&str>,
) -> Result<SelectedSubagentModel, SubagentModelError> {
    if selectable_models(parent)
        .filter(|model| {
            let Some(id) = model.get(ID).and_then(Value::as_str) else {
                return false;
            };
            levels(model)
                .filter_map(|level| level.get(ID).and_then(Value::as_str))
                .any(|level| subagent_model_choice_valid(id, level))
        })
        .next()
        .is_none()
    {
        return Err(ModelReferenceError(
            "model: the selectable subagent model and thinking level catalogue is empty".into(),
        ).into());
    }
    let Some(choice) = choice else {
        return Err(ModelReferenceError(format!(
            "model: required for automatic subagent dispatch; choose from: {}",
            usable_references(parent)
        )).into());
    };
    let choice = resolve_model_reference(parent, choice)?;
    select_subagent_model(parent, None, Some(&choice))
}

/// SA-17: accept the three spellings of one selectable catalogue entry — the
/// display name (the declared model name when the entry has none), the
/// catalogue id, or `provider/name` — and an optional `:level`. An omitted level
/// selects the entry's declared default level. Every other input is one of the
/// distinct SA-17 refusals; an entry outside the selectable scope is no entry.
pub(crate) fn resolve_model_reference(
    parent: &Map<String, Value>,
    choice: &str,
) -> Result<String, ModelReferenceError> {
    let malformed = || {
        ModelReferenceError(
            "model: expected a model and an optional thinking level separated by a colon".into(),
        )
    };
    // A display name may legitimately contain spaces ("Turbo Runner"); only
    // the level half must be a single token.
    if choice.is_empty() {
        return Err(malformed());
    }
    // The level is the text after the last colon, but a `provider/name`
    // reference carries no colon of its own, so the last colon always separates.
    let (reference, explicit_level) = match choice.rsplit_once(':') {
        Some((reference, level)) => (reference, Some(level)),
        None => (choice, None),
    };
    if reference.is_empty()
        || explicit_level.is_some_and(|level| {
            level.is_empty() || level.chars().any(char::is_whitespace)
        })
    {
        return Err(malformed());
    }
    // Ids are unique in one configuration, so only a display name or a
    // `provider/name` can name several entries; each is refused with every candidate.
    let by_id = selectable_models(parent)
        .find(|model| model.get(ID).and_then(Value::as_str) == Some(reference));
    let candidates: Vec<&str> = match by_id {
        Some(model) => vec![model.get(ID).and_then(Value::as_str).unwrap_or_default()],
        None => selectable_models(parent)
            .filter(|model| {
                display_name(model) == Some(reference)
                    || provider_name(model).as_deref() == Some(reference)
            })
            .filter_map(|model| model.get(ID).and_then(Value::as_str))
            .collect(),
    };
    let [id] = candidates.as_slice() else {
        if candidates.len() > 1 {
            return Err(ModelReferenceError(format!(
                "model: \"{reference}\" matches {} models: {} — use a Model ID from the catalogue",
                candidates.len(),
                joined(candidates)
            )));
        }
        // List each shown reference once, in the spelling the model was shown.
        let names: Vec<&str> = selectable_models(parent)
            .map(|model| shown_reference(parent, model))
            .filter(|name| *name != reference)
            .collect();
        return Err(ModelReferenceError(if names.is_empty() {
            format!("model: no subagent model named \"{reference}\"")
        } else {
            format!("model: no subagent model named \"{reference}\"; choose from: {}", joined(names))
        }));
    };
    let model = by_id.unwrap_or_else(|| {
        selectable_models(parent)
            .find(|model| model.get(ID).and_then(Value::as_str) == Some(*id))
            .expect("a candidate is a selectable entry")
    });
    let id = *id;
    let level = match explicit_level {
        Some(level) => {
            let offered: Vec<&str> = selectable_levels(model, id).collect();
            if offered.is_empty() {
                return Err(ModelReferenceError(format!(
                    "model: \"{reference}\" has no thinking level to choose from"
                )));
            }
            if !offered.contains(&level) {
                return Err(ModelReferenceError(format!(
                    "model: \"{reference}\" has no level \"{level}\"; choose from: {}",
                    joined(offered)
                )));
            }
            level
        }
        None => default_level(model)
            .ok()
            .flatten()
            .filter(|default| selectable_levels(model, id).any(|candidate| candidate == *default))
            .ok_or_else(|| {
                ModelReferenceError(format!(
                    "model: \"{reference}\" has no default level; choose from: {}",
                    joined(selectable_levels(model, id))
                ))
            })?,
    };
    Ok(format!("{id}:{level}"))
}

/// The entry's level ids that are valid to pass as `id:level`.
fn selectable_levels<'a>(
    model: &'a Map<String, Value>,
    id: &'a str,
) -> impl Iterator<Item = &'a str> + 'a {
    levels(model)
        .filter_map(|level| level.get(ID).and_then(Value::as_str))
        .filter(move |level| subagent_model_choice_valid(id, level))
}

fn provider_name(model: &Map<String, Value>) -> Option<String> {
    let provider = non_blank(model.get("provider"))?;
    let name = non_blank(model.get("name"))?;
    Some(format!("{provider}/{name}"))
}

/// Why a dispatch or follow-up model selection failed: either the model's
/// reference resolved to no selectable entry (the SA-17 refusals), or the
/// composed configuration itself is malformed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubagentModelError {
    Reference(ModelReferenceError),
    Shape(ShapeError),
}

impl SubagentModelError {
    /// The model-facing reason.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Reference(reason) => reason.as_str(),
            Self::Shape(reason) => reason,
        }
    }
}

impl fmt::Display for SubagentModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::error::Error for SubagentModelError {}

impl From<ModelReferenceError> for SubagentModelError {
    fn from(reason: ModelReferenceError) -> Self {
        Self::Reference(reason)
    }
}

impl From<ShapeError> for SubagentModelError {
    fn from(reason: ShapeError) -> Self {
        Self::Shape(reason)
    }
}

/// Resolve the dispatch overrides against the parent's committed catalogue.
/// A missing policy and missing overrides inherit the already-effective model.
pub fn select_subagent_model(
    parent: &Map<String, Value>,
    policy: Option<&Map<String, Value>>,
    choice: Option<&str>,
) -> Result<SelectedSubagentModel, SubagentModelError> {
    if let Some(policy) = policy {
        validate_policy_shape(policy)?;
    }
    if policy.is_none() && choice.is_none() {
        let model = declared(parent, "model")
            .filter(|model| readable(model).is_some())
            .ok_or("model: the parent has no committed effective model")?;
        let context_window_tokens = declared(parent, "context")
            .and_then(readable)
            .and_then(|context| declared(context, WINDOW))
            .and_then(Value::as_u64);
        return Ok(SelectedSubagentModel {
            model: model.clone(),
            context_window_tokens,
        });
    }
    let override_policy;
    let requested = if let Some(choice) = choice {
        let resolved = resolve_model_reference(parent, choice)?;
        let (id, level) = resolved
            .rsplit_once(':')
            .expect("a resolved `id:level`");
        override_policy = Map::from_iter([
            (MODEL_ID.into(), Value::String(id.into())),
            (THINKING_LEVEL.into(), Value::String(level.into())),
        ]);
        &override_policy
    } else {
        policy.ok_or("agent.model_policy: expected a model policy")?
    };
    let models = match declared(parent, MODELS) {
        Some(models) => models
            .as_array()
            .ok_or("models: expected an array of working models")?
            .as_slice(),
        None => &[],
    };
    let (model, level) = select(requested, models)?;
    Ok(SelectedSubagentModel {
        model: derived_model(model, level),
        context_window_tokens: declared(model, CONTEXT_WINDOW_TOKENS).and_then(Value::as_u64),
    })
}

fn subagent_model_choice_valid(id: &str, level: &str) -> bool {
    !id.is_empty()
        && !level.is_empty()
        && !level.contains(':')
        && !id
            .chars()
            .chain(level.chars())
            .any(|ch| ch.is_whitespace() || ch.is_control())
}

/// Policy → catalogue entry and the effective thinking level.
fn select<'a>(
    policy: &'a Map<String, Value>,
    models: &'a [Value],
) -> Result<(&'a Map<String, Value>, Option<&'a str>), ShapeError> {
    let model_id = non_blank(policy.get(MODEL_ID))
        .ok_or("agent.model_policy.model_id: expected a non-blank string")?;
    let mut candidates = models
        .iter()
        .filter(|model| model.get(ID).and_then(Value::as_str) == Some(model_id));
    let model = readable(
        candidates
            .next()
            .ok_or("agent.model_policy.model_id: not found in the model catalogue")?,
    )
    .ok_or("models[]: expected an object")?;
    let level = match non_blank(policy.get(THINKING_LEVEL)) {
        Some(explicit) => {
            if !levels(model).any(|level| level.get(ID).and_then(Value::as_str) == Some(explicit)) {
                return Err(
                    "agent.model_policy.thinking_level: not a thinking level of the selected model",
                );
            }
            Some(explicit)
        }
        None => default_level(model)?,
    };
    Ok((model, level))
}

fn levels(model: &Map<String, Value>) -> impl Iterator<Item = &Value> {
    model
        .get(THINKING_LEVELS)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

/// The model's declared default level, which must be one of its `thinking_levels`.
fn default_level(model: &Map<String, Value>) -> Result<Option<&str>, ShapeError> {
    match non_blank(model.get(DEFAULT_THINKING_LEVEL)) {
        Some(declared) => {
            if levels(model).any(|level| level.get(ID).and_then(Value::as_str) == Some(declared)) {
                Ok(Some(declared))
            } else {
                Err("models[].default_thinking_level: must name a declared thinking level")
            }
        }
        None => Ok(None),
    }
}

/// Catalogue entry → the Runtime-facing `model` object.
fn derived_model(model: &Map<String, Value>, level: Option<&str>) -> Value {
    let mut derived = Map::new();
    for key in [
        ID,
        "provider",
        "name",
        "base_url",
        "api_key",
        "max_tokens",
        "input_types",
        "supports_custom_tools",
        "max_retries",
        "timeout_s",
        "output_idle_timeout_s",
        "extra_headers",
        "response_header_forwarding",
    ] {
        if let Some(value) = model.get(key).filter(|value| !value.is_null()) {
            derived.insert(key.into(), value.clone());
        }
    }
    let mut extra_body = model
        .get(EXTRA_BODY)
        .and_then(readable)
        .cloned()
        .unwrap_or_default();
    let selected_level = level.and_then(|level| {
        levels(model).find(|entry| entry.get(ID).and_then(Value::as_str) == Some(level))
    });
    if let Some(temperature) = selected_level
        .and_then(|level| level.get(TEMPERATURE))
        .or_else(|| model.get(TEMPERATURE))
        .filter(|value| !value.is_null())
    {
        derived.insert(TEMPERATURE.into(), temperature.clone());
    }
    if let Some(level) = level {
        let override_body = selected_level
            .and_then(|entry| entry.get(EXTRA_BODY))
            .and_then(readable);
        if let Some(override_body) = override_body {
            extra_body.extend(
                override_body
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone())),
            );
        }
        derived.insert(THINKING_LEVEL.into(), Value::String(level.into()));
    }
    if !extra_body.is_empty() {
        derived.insert(EXTRA_BODY.into(), Value::Object(extra_body));
    }
    Value::Object(derived)
}

// ---------------------------------------------------------------------------
// Readers
// ---------------------------------------------------------------------------

/// A declared member: present and not `null`.
fn declared<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    object.get(key).filter(|value| !value.is_null())
}

/// A readable object. A sealed envelope (one `$enc`/`$secret` key) is opaque
/// and never treated as a declaration.
fn readable(value: &Value) -> Option<&Map<String, Value>> {
    value.as_object().filter(|object| {
        !(object.len() == 1 && (object.contains_key("$enc") || object.contains_key("$secret")))
    })
}

fn non_blank(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
}

fn closed(
    object: &Map<String, Value>,
    allowed: &[&str],
    field: &'static str,
) -> Result<(), ShapeError> {
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(match field {
            "models[]" => "models[]: unknown model field",
            "models[].thinking_levels[]" => "models[].thinking_levels[]: unknown field",
            _ => "model_policy: unknown field",
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    // @scenario device-token-plaintext-accepted@1d85238ed10bc3f8
    #[test]
    fn a_plaintext_device_token_is_refused_at_admission() {
        let mut config = Map::new();
        config.insert("models".into(), json!([{
            "id": "m", "name": "m", "provider": "openai-responses", "base_url": "http://127.0.0.1:9/v1",
        }]));
        config.insert(
            "agent".into(),
            json!({"name": "a", "model_policy": {"model_id": "m"}}),
        );
        config.insert(
            "devices".into(),
            json!({
                "list": [{
                    "id": "d", "type": "http", "base_url": "http://127.0.0.1:9/",
                    "root": "/fixture", "token": "plain-secret",
                }],
            }),
        );
        assert!(resolve(&config).is_err_and(|reason| reason.contains("plaintext is refused")));
    }

    #[test]
    fn a_local_device_with_an_endpoint_is_refused() {
        let mut config = Map::new();
        config.insert("models".into(), json!([{
            "id": "m", "name": "m", "provider": "openai-responses", "base_url": "http://127.0.0.1:9/v1",
        }]));
        config.insert(
            "agent".into(),
            json!({"name": "a", "model_policy": {"model_id": "m"}}),
        );
        config.insert("devices".into(), json!({
            "list": [{"id": "d", "type": "local", "root": "/fixture", "endpoint": "ws://127.0.0.1:1/"}],
        }));
        assert!(resolve(&config).is_err_and(|reason| reason.contains("local must not carry")));
    }

    #[test]
    fn a_sealed_http_token_passes_the_store_shape() {
        let mut config = Map::new();
        config.insert("models".into(), json!([{
            "id": "m", "name": "m", "provider": "openai-responses", "base_url": "http://127.0.0.1:9/v1",
        }]));
        config.insert(
            "agent".into(),
            json!({"name": "a", "model_policy": {"model_id": "m"}}),
        );
        config.insert("devices".into(), json!({
            "list": [{
                "id": "d", "type": "http", "base_url": "http://127.0.0.1:9/", "root": "/fixture",
                "token": {"$secret": {"kid": "k", "nonce": "n", "ct": "c"}},
            }],
        }));
        assert!(resolve(&config).is_ok());
    }

    use super::*;

    fn sealed() -> Value {
        json!({"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}})
    }

    fn model(id: &str) -> Value {
        json!({
            "id": id, "label": "Fixture", "description": "Fixture model",
            "provider": "openai-responses", "name": "fixture-model",
            "base_url": "https://model.example.com/v1", "api_key": sealed(),
            "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
            "extra_body": {"metadata": {"source": "anywhere"}, "store": true},
        })
    }

    fn with_levels(mut model: Value, default: &str) -> Value {
        model[THINKING_LEVELS] = json!([
            {"id": "medium", "extra_body": {"reasoning": {"effort": "medium"}}},
            {"id": "high", "extra_body": {"reasoning": {"effort": "high"}}},
        ]);
        model[DEFAULT_THINKING_LEVEL] = json!(default);
        model
    }

    fn agent(policy: Value) -> Value {
        json!({
            "name": "assistant", "label": "助手", "description": "Fixture agent",
            "system_prompt": "Answer briefly.", "model_policy": policy, "tools": ["Read"],
        })
    }

    fn config(models: Value, agent: Value) -> Map<String, Value> {
        object(json!({
            "models": models, "agent": agent, "permission": {"preset": "readonly", "name": "fixture"},
        }))
    }

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().cloned().unwrap()
    }

    /// The model-facing reason of a refused model reference.
    fn reason_of(result: Result<SelectedSubagentModel, SubagentModelError>) -> String {
        result.err().expect("the reference is refused").to_string()
    }

    #[test]
    fn explicit_child_selection_uses_the_configured_scope() {
        let mut declaration = config(
            json!([
                with_levels(model("deep"), "medium"),
                with_levels(model("fast"), "medium")
            ]),
            agent(json!({"model_id":"deep"})),
        );
        declaration.insert(SUBAGENT_MODEL_IDS.into(), json!(["fast"]));
        let parent = resolve(&declaration).unwrap();
        let policy = object(json!({"model_id":"deep","thinking_level":"high"}));
        assert_eq!(
            select_subagent_model(&parent, Some(&policy), None)
                .unwrap()
                .model["id"],
            "deep"
        );
        assert_eq!(
            select_subagent_model(&parent, None, Some("fast:medium"))
                .unwrap()
                .model["id"],
            "fast"
        );
        assert!(select_subagent_model(&parent, None, Some("deep:high")).is_err());
        assert!(select_subagent_model(&parent, Some(&policy), Some("high")).is_err());
        for invalid in [
            json!(null),
            json!([""]),
            json!(["fast", "fast"]),
            json!(["missing"]),
        ] {
            declaration[SUBAGENT_MODEL_IDS] = invalid;
            assert!(resolve(&declaration).is_err());
        }
        declaration[SUBAGENT_MODEL_IDS] = json!([]);
        let parent = resolve(&declaration).unwrap();
        assert!(select_subagent_model(&parent, None, Some("fast:medium")).is_err());
        assert_eq!(
            select_subagent_model(&parent, None, None).unwrap().model["id"],
            "deep"
        );
    }

    #[test]
    fn automatic_selection_accepts_a_unique_display_name() {
        let mut declaration = config(
            json!([
                with_levels(model("deep"), "medium"),
                with_levels(
                    {
                        let mut fast = model("fast");
                        fast["label"] = json!("Turbo Runner");
                        fast
                    },
                    "medium"
                ),
                with_levels(
                    {
                        let mut other = model("other");
                        other["label"] = json!("Turbo Runner");
                        other
                    },
                    "medium"
                ),
            ]),
            agent(json!({"model_id": "deep"})),
        );
        declaration.insert(SUBAGENT_MODEL_IDS.into(), json!(["fast", "other"]));
        let parent = resolve(&declaration).unwrap();
        assert!(select_automatic_subagent_model(&parent, None).is_err());
        assert!(
            reason_of(select_automatic_subagent_model(&parent, Some("Turbo Runner:high")))
                .contains("\"Turbo Runner\" matches 2 models: fast, other — use a Model ID from the catalogue")
        );

        declaration[SUBAGENT_MODEL_IDS] = json!(["fast"]);
        let parent = resolve(&declaration).unwrap();
        let selected = select_automatic_subagent_model(&parent, Some("Turbo Runner:high")).unwrap();
        assert_eq!(selected.model["id"], "fast");
        assert_eq!(selected.model["thinking_level"].as_str(), Some("high"));
        assert!(
            reason_of(select_automatic_subagent_model(&parent, Some("Deep Thinker:high")))
                .contains("model: no subagent model named \"Deep Thinker\"")
        );
        assert!(select_automatic_subagent_model(&parent, Some("Turbo Runner:missing")).is_err());
        // SA-05: a follow-up reference uses the SA-17 spellings, so the unique
        // display name resolves there too.
        assert_eq!(
            select_subagent_model(&parent, None, Some("Turbo Runner:high")).unwrap().model["id"],
            "fast"
        );
    }

    // @scenario subagent-model-reference@45e6248c631986fb
    // @proves SA-17
    #[test]
    fn a_model_reference_accepts_three_spellings_and_uses_the_default_level() {
        let mut no_label = with_levels(model("plain"), "medium");
        no_label.as_object_mut().unwrap().remove("label");
        no_label["name"] = json!("kimi-k3");
        let mut twin_a = with_levels(model("twin-a"), "medium");
        twin_a["label"] = json!("Turbo Runner");
        twin_a["name"] = json!("turbo-a");
        twin_a["input_types"] = json!(["text/plain", "image/png"]);
        let mut twin_b = with_levels(model("twin-b"), "medium");
        twin_b["label"] = json!("Turbo Runner");
        twin_b["name"] = json!("turbo-b");
        twin_b["input_types"] = json!(["text/plain"]);
        let mut glm = model("glm");
        glm["label"] = json!("GLM-5.4");
        glm["name"] = json!("glm-5.4");
        glm[THINKING_LEVELS] = json!([{"id":"low"},{"id":"high"}]);
        glm[DEFAULT_THINKING_LEVEL] = json!("low");
        let mut declaration = config(
            json!([glm, no_label, twin_a, twin_b]),
            agent(json!({"model_id": "glm"})),
        );
        let parent = resolve(&declaration).unwrap();
        let automatic = |choice: Option<&str>| select_automatic_subagent_model(&parent, choice);

        // One entry, three spellings, plus the omitted level.
        for (choice, id, level) in [
            (Some("GLM-5.4:high"), "glm", "high"),
            (Some("glm:high"), "glm", "high"),
            (Some("openai-responses/glm-5.4:high"), "glm", "high"),
            (Some("GLM-5.4"), "glm", "low"),
            (Some("kimi-k3:medium"), "plain", "medium"),
            (Some("openai-responses/kimi-k3"), "plain", "medium"),
            (Some("twin-a:medium"), "twin-a", "medium"),
        ] {
            let selected = automatic(choice).unwrap_or_else(|reason| panic!("{choice:?}: {reason}"));
            assert_eq!((selected.model["id"].as_str().unwrap(), selected.model["thinking_level"].as_str().unwrap()), (id, level), "{choice:?}");
        }
        // SA-17's four distinct refusals.
        let missing = reason_of(automatic(None));
        assert!(missing.contains("model: required"), "{missing}");
        assert!(missing.contains("GLM-5.4:high") && missing.contains("kimi-k3:medium") && missing.contains("twin-b:medium"), "{missing}");
        let unknown = reason_of(automatic(Some("Nope:high")));
        assert!(unknown.contains("model: no subagent model named \"Nope\""), "{unknown}");
        assert!(unknown.contains("GLM-5.4, kimi-k3, twin-a, twin-b"), "{unknown}");
        let shared = reason_of(automatic(Some("Turbo Runner:low")));
        assert!(shared.contains("model: \"Turbo Runner\" matches 2 models: twin-a, twin-b"), "{shared}");
        assert!(automatic(Some("twin-a")).is_ok_and(|selected| selected.model["thinking_level"] == "medium"));
        let level = reason_of(automatic(Some("GLM-5.4:ultra")));
        assert!(level.contains("model: \"GLM-5.4\" has no level \"ultra\"; choose from: low, high"), "{level}");
        // Out of scope resolves to "no such model", never to the hidden entry.
        declaration.insert(SUBAGENT_MODEL_IDS.into(), json!(["glm"]));
        let scoped = resolve(&declaration).unwrap();
        let hidden = reason_of(select_automatic_subagent_model(&scoped, Some("twin-a:medium")));
        assert!(hidden.contains("model: no subagent model named \"twin-a\""), "{hidden}");
        // A shared display name outside the scope no longer collides.
        declaration.insert(SUBAGENT_MODEL_IDS.into(), json!(["twin-a"]));
        let scoped = resolve(&declaration).unwrap();
        let selected = select_automatic_subagent_model(&scoped, Some("Turbo Runner:medium")).unwrap();
        assert_eq!(selected.model["id"], "twin-a");
        // An entry with no default level still requires the level.
        let mut bare = model("bare");
        bare["thinking_levels"] = json!([{"id":"low"},{"id":"high"}]);
        declaration.insert(MODELS.into(), json!([bare]));
        declaration.insert(SUBAGENT_MODEL_IDS.into(), json!(["bare"]));
        declaration.insert("agent".into(), agent(json!({"model_id": "bare"})));
        let bare = resolve(&declaration).unwrap();
        let required = reason_of(select_automatic_subagent_model(&bare, Some("bare")));
        assert!(required.contains("model: \"bare\" has no default level; choose from: low, high"), "{required}");
    }

    #[test]
    fn dispatch_resolves_catalogue_selection_and_freezes_the_effective_model() {
        let parent = resolve(&config(
            json!([with_levels(model("deep"), "medium"), model("fast")]),
            agent(json!({"model_id": "deep", "thinking_level": "high"})),
        ))
        .unwrap();
        let policy = object(json!({"model_id": "deep", "thinking_level": "high"}));
        for (policy, choice, selected_id, selected_level) in [
            (None, None, "deep", Some("high")),
            (Some(&policy), None, "deep", Some("high")),
            (Some(&policy), Some("deep:medium"), "deep", Some("medium")),
            (Some(&policy), Some("deep:high"), "deep", Some("high")),
        ] {
            let selected = select_subagent_model(&parent, policy, choice).unwrap();
            assert_eq!(selected.model["id"], selected_id);
            assert_eq!(selected.model["thinking_level"].as_str(), selected_level);
            assert_eq!(
                selected.model[EXTRA_BODY]["reasoning"]["effort"].as_str(),
                selected_level
            );
            assert_eq!(selected.model["api_key"], sealed());
            assert_eq!(selected.context_window_tokens, Some(64000));
        }
        // An omitted level takes the entry's default level (SA-17).
        let defaulted = select_subagent_model(&parent, Some(&policy), Some("deep")).unwrap();
        assert_eq!(defaulted.model["thinking_level"], "medium");
        let mut undeclared = model("deep");
        undeclared[THINKING_LEVELS] = json!([{"id":"medium"},{"id":"high"}]);
        let without_default = config(
            json!([undeclared]),
            agent(json!({"model_id": "deep", "thinking_level": "high"})),
        );
        assert!(reason_of(select_subagent_model(
            &resolve(&without_default).unwrap(), Some(&policy), Some("deep"),
        )).contains("has no default level; choose from: medium, high"));
        for (invalid, expected) in [
            ("deep:", "expected a model and an optional thinking level"),
            (":high", "expected a model and an optional thinking level"),
            ("deep: high", "expected a model and an optional thinking level"),
            ("missing:high", "no subagent model named \"missing\""),
            ("fast:high", "has no thinking level to choose from"),
            ("deep:missing", "has no level \"missing\"; choose from: medium, high"),
        ] {
            let reason = select_subagent_model(&parent, Some(&policy), Some(invalid))
                .err().unwrap_or_else(|| panic!("{invalid} must be refused"));
            assert!(reason.to_string().contains(expected), "{invalid}: {reason}");
        }
    }

    #[test]
    fn custom_tools_capability_follows_the_selected_catalogue_entry() {
        let mut primary = model("primary");
        primary["supports_custom_tools"] = json!(false);
        let mut child = model("child");
        child["supports_custom_tools"] = json!(true);
        let config = config(
            json!([primary, child]),
            agent(json!({"model_id":"primary"})),
        );
        validate_shapes(&config).unwrap();
        let parent = resolve(&config).unwrap();
        assert_eq!(parent["model"]["supports_custom_tools"], false);
        let policy = object(json!({"model_id":"child"}));
        let selected = select_subagent_model(&parent, Some(&policy), None).unwrap();
        assert_eq!(selected.model["supports_custom_tools"], true);
        for invalid in [json!("false"), json!(0), Value::Null] {
            let mut bad = config.clone();
            bad.get_mut(MODELS).unwrap()[0]["supports_custom_tools"] = invalid;
            assert!(validate_shapes(&bad).is_err());
        }
    }

    // @proves CF-01 CF-23
    #[test]
    fn derives_the_runtime_model_and_keeps_every_declared_key() {
        let config = config(
            json!([with_levels(model("deep"), "medium")]),
            agent(json!({"model_id": "deep", "thinking_level": "high"})),
        );
        let effective = resolve(&config).unwrap();
        assert_eq!(effective[MODELS], config[MODELS]);
        assert_eq!(effective[AGENT], config[AGENT]);
        assert_eq!(effective["permission"], config["permission"]);
        assert_eq!(effective["model"]["id"], "deep");
        assert_eq!(effective["model"]["name"], "fixture-model");
        assert_eq!(effective["model"]["api_key"], sealed());
        assert_eq!(effective["model"]["thinking_level"], "high");
        // The level's extra_body overrides the model's by top-level key.
        assert_eq!(
            effective["model"][EXTRA_BODY],
            json!({"metadata": {"source": "anywhere"}, "store": true, "reasoning": {"effort": "high"}})
        );
        assert_eq!(effective["context"][WINDOW], 64000);
        assert_eq!(effective["system_prompt"], "Answer briefly.");
        assert_eq!(effective["tools"], json!(["Read"]));
        assert_eq!(effective["agent_name"], "assistant");
        assert_eq!(effective["agent_label"], "助手");
        // The catalogue's `label`/`description` are model-visible metadata, not
        // request parameters, and never reach the Runtime model object.
        assert!(effective["model"].get("label").is_none());
        assert!(effective["model"].get(CONTEXT_WINDOW_TOKENS).is_none());
    }

    // @proves CF-23
    #[test]
    fn an_omitted_level_takes_the_model_default_and_the_default_must_exist() {
        let config = config(
            json!([with_levels(model("deep"), "medium")]),
            agent(json!({"model_id": "deep"})),
        );
        assert_eq!(resolve(&config).unwrap()["model"][THINKING_LEVEL], "medium");

        let mut dangling = config.clone();
        dangling[MODELS][0][DEFAULT_THINKING_LEVEL] = json!("absent");
        assert_eq!(
            resolve(&dangling),
            Err("models[].default_thinking_level: must name a declared thinking level")
        );
    }

    // @proves CF-23
    #[test]
    fn a_levelless_model_resolves_without_a_level_and_refuses_an_explicit_one() {
        let plain = config(json!([model("fast")]), agent(json!({"model_id": "fast"})));
        let effective = resolve(&plain).unwrap();
        assert!(effective["model"].get(THINKING_LEVEL).is_none());
        assert_eq!(effective["model"][EXTRA_BODY]["store"], true);

        let explicit = config(
            json!([model("fast")]),
            agent(json!({"model_id": "fast", "thinking_level": "high"})),
        );
        assert_eq!(
            resolve(&explicit),
            Err("agent.model_policy.thinking_level: not a thinking level of the selected model")
        );
    }

    // Level extra_body replaces a same-named object whole, per models.md.
    #[test]
    fn a_level_object_replaces_the_model_object_whole() {
        let mut entry = model("deep");
        entry[THINKING_LEVELS] = json!([{"id": "x", "extra_body": {"metadata": {"replaced": 1}}}]);
        let config = config(
            json!([entry]),
            agent(json!({"model_id": "deep", "thinking_level": "x"})),
        );
        assert_eq!(
            resolve(&config).unwrap()["model"][EXTRA_BODY],
            json!({"metadata": {"replaced": 1}, "store": true})
        );
    }

    #[test]
    fn sampling_temperature_can_be_inherited_overridden_or_cleared() {
        let mut entry = model("fixture");
        entry[TEMPERATURE] = json!(0.2);
        entry[THINKING_LEVELS] = json!([
            {"id":"inherited"},
            {"id":"overridden","temperature":0.7},
            {"id":"cleared","temperature":null},
        ]);
        for (level, expected) in [
            ("inherited", Some(json!(0.2))),
            ("overridden", Some(json!(0.7))),
            ("cleared", None),
        ] {
            let config = config(
                json!([entry]),
                agent(json!({"model_id":"fixture","thinking_level":level})),
            );
            assert_eq!(
                resolve(&config).unwrap()["model"].get(TEMPERATURE),
                expected.as_ref()
            );
        }
        entry[THINKING_LEVELS][0][TEMPERATURE] = json!("0.2");
        let invalid = config(json!([entry]), agent(json!({"model_id":"fixture"})));
        assert_eq!(
            validate_shapes(&invalid),
            Err("models[].thinking_levels[].temperature: expected a finite number or null"),
        );
    }

    // References are intake checks: a missing model or a dangling policy is an
    // `input.rejected` reason, never a shape refusal.
    #[test]
    fn reference_failures_name_the_field() {
        let models = json!([model("deep"), model("fast")]);
        let missing = config(models.clone(), agent(json!({"model_id": "turbo"})));
        assert_eq!(
            resolve(&missing),
            Err("agent.model_policy.model_id: not found in the model catalogue")
        );
        let duplicate = config(
            json!([model("deep"), model("deep")]),
            agent(json!({"model_id": "deep"})),
        );
        assert_eq!(
            resolve(&duplicate),
            Err("models[].id: duplicate model id in this configuration")
        );
        let mut no_policy = config(models.clone(), agent(json!({})));
        no_policy[AGENT]
            .as_object_mut()
            .unwrap()
            .remove(MODEL_POLICY);
        assert_eq!(
            resolve(&no_policy),
            Err("agent.model_policy: expected an object declaring model_id")
        );
        let mut subagent = config(models, agent(json!({"model_id": "deep"})));
        subagent.insert(SUBAGENTS.into(), json!([{"name": "reviewer", "description": "Fixture", "model_policy": {"model_id": "ghost"}}]));
        assert_eq!(
            resolve(&subagent),
            Err("agent.model_policy.model_id: not found in the model catalogue")
        );
    }

    // Shapes are request-local. `validate_shapes` refuses them on the wire and
    // `resolve` refuses the same values after composition.
    #[test]
    fn shape_refusals_are_identical_at_both_stages() {
        let cases: Vec<(Map<String, Value>, ShapeError)> = vec![
            (
                object(json!({"models": {"id": "deep"}})),
                "models: expected an array of working models",
            ),
            (
                object(json!({"models": ["deep"]})),
                "models[]: expected an object",
            ),
            (
                object(
                    json!({"models": [{"id": "deep", "provider": "openai-responses", "base_url": "https://m.example.com"}]}),
                ),
                "models[].name: expected a non-blank string",
            ),
            (
                object(
                    json!({"models": [{"id": "deep", "name": "m", "base_url": "https://m.example.com", "bogus": 1}]}),
                ),
                "models[]: unknown model field",
            ),
            (
                object(
                    json!({"models": [{"id": "deep", "name": "m", "base_url": "https://m.example.com", "provider": "grpc"}]}),
                ),
                "models[].provider: unknown model protocol",
            ),
            (
                object(
                    json!({"models": [{"id": "deep", "name": "m", "base_url": "https://m.example.com", "context_window_tokens": 0}]}),
                ),
                "models[].context_window_tokens: expected a positive integer",
            ),
            (
                object(
                    json!({"models": [{"id": "deep", "name": "m", "base_url": "https://m.example.com", "timeout_s": -1}]}),
                ),
                "models[]: timeout fields must be positive seconds",
            ),
            (
                object(
                    json!({"models": [{"id": "deep", "name": "m", "base_url": "https://m.example.com", "thinking_levels": [{"id": "high", "bogus": 1}]}]}),
                ),
                "models[].thinking_levels[]: unknown field",
            ),
            (
                object(json!({"agent": {"model_policy": {"model_id": "  "}}})),
                "model_policy.model_id: expected a non-blank string",
            ),
            (
                object(json!({"agent": {"model_policy": {"modelID": "deep"}}})),
                "model_policy: unknown field",
            ),
            (
                object(json!({"agent": {"model_policy": "deep"}})),
                "agent.model_policy: expected an object",
            ),
        ];
        assert_eq!(cases.len(), 11);
        for (wire, reason) in &cases {
            assert_eq!(validate_shapes(wire), Err(*reason), "{wire:?}");
            assert_eq!(resolve(wire), Err(*reason), "{wire:?}");
        }
    }

    // Duplicate ids and dangling references are *not* shape errors: a
    // `config_patch` may legitimately declare a policy whose model is in the
    // baseline. The HTTP entry must not refuse them.
    #[test]
    fn shapes_do_not_decide_references_or_uniqueness() {
        let duplicates = object(json!({"models": [model("deep"), model("deep")]}));
        assert_eq!(validate_shapes(&duplicates), Ok(()));
        let dangling = object(json!({"agent": {"model_policy": {"model_id": "ghost"}}}));
        assert_eq!(validate_shapes(&dangling), Ok(()));
        let mut no_id = object(json!({"models": [model("deep")]}));
        no_id[MODELS][0].as_object_mut().unwrap().remove(ID);
        // A missing entry id is a request-local shape error, refused at both stages.
        assert_eq!(
            validate_shapes(&no_id),
            Err("models[].id: expected a non-blank string")
        );
        assert_eq!(
            resolve(&no_id),
            Err("models[].id: expected a non-blank string")
        );
        // A request that declares no catalogue at all is shape-valid (a patch).
        assert_eq!(
            validate_shapes(&object(json!({"permission": {"preset": "readonly"}}))),
            Ok(())
        );
    }

    // An explicit `agent.context.window` wins over the catalogue's window.
    #[test]
    fn an_explicit_context_window_is_not_overridden() {
        let mut agent = agent(json!({"model_id": "deep"}));
        agent["context"] = json!({"window": 32000, "trigger_ratio": 0.7});
        let config = config(json!([model("deep")]), agent);
        let effective = resolve(&config).unwrap();
        assert_eq!(
            effective["context"],
            json!({"window": 32000, "trigger_ratio": 0.7})
        );
    }
}
