//! Model-facing producer for the engine's durable DispatchSubagent action.

mod background;
pub(crate) mod list;
pub(crate) mod permission;
pub(crate) mod resume;
pub(crate) mod send_parent;
pub(crate) mod status;
pub(crate) mod stop;

use std::{collections::HashSet, sync::LazyLock};

use anywhere_engine_core::{Message, PortError, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::ToolAuthorization, model_http::ResponsesTool, model_port::EffectiveModel,
    run_state::{DEFAULT_TOOL_PREVIEW_PERCENT, EffectiveConfig},
};
use anywhere_engine_store::store::{
    ChildDispatch, ChildPermission, PreDefaultContext, SUBAGENT_MODEL_SELECTION, SubagentModelPolicy,
    ToolDeliveryAction, child_agent_id_for, select_automatic_subagent_model, select_subagent_model,
    valid_agent_name, AGENT_NAME_MAX_BYTES, AGENT_NAME_MAX_CHARS,
};
use serde::Deserialize;
use serde_json::{Map, Value, json, map::Entry};

type Object = Map<String, Value>;

pub(crate) const NAME: &str = "DispatchSubagent";
const TITLE: &str = "Dispatch Subagent";

static CATALOGUE_DISPATCH_SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/next-design-schemas/dispatch-subagent.schema.json"
    )))
    .expect("valid DispatchSubagent schema")
});

fn uses_catalogue(config: &Object) -> bool {
    // Only the catalogue contract declares a top-level `agent` object.
    config.contains_key("agent")
}

/// Normalize a complete configuration. Partial child definitions keep their
/// original fields so inheritance can apply each explicit override.
pub(crate) fn normalize_tool_preview_limits(
    config: &mut Object,
) -> Result<Option<PreDefaultContext>, &'static str> {
    let mut previous_shape = None;
    let context = match config.entry("context") {
        Entry::Vacant(entry) => {
            previous_shape = Some(PreDefaultContext::Missing);
            entry.insert(Value::Object(Map::new()))
        }
        Entry::Occupied(entry) => {
            let value = entry.into_mut();
            if value.is_null() {
                previous_shape = Some(PreDefaultContext::Null);
                *value = Value::Object(Map::new());
            }
            value
        }
    };
    let fields = context.as_object_mut().ok_or("context: expected an object")?;
    if fields.contains_key("$secret") {
        return Ok(None);
    }
    let added = match (
        fields.contains_key(PreDefaultContext::SINGLE_LIMIT),
        fields.contains_key(PreDefaultContext::BATCH_LIMIT),
    ) {
        (true, true) => return Ok(None),
        (true, false) => PreDefaultContext::AddedBatchLimit,
        (false, true) => PreDefaultContext::AddedSingleLimit,
        (false, false) => PreDefaultContext::AddedBothLimits,
    };
    for &field in added.added_fields() {
        fields.insert(field.into(), Value::String(format!("{DEFAULT_TOOL_PREVIEW_PERCENT}%")));
    }
    Ok(Some(previous_shape.unwrap_or(added)))
}

// @scenario subagent-context-overrides@f9be95b071a12b7b
// @proves CF-02 CF-11
#[cfg(test)]
#[test]
fn full_config_declares_preview_defaults_without_defaulting_child_overrides() {
    let mut empty = json!({"context": null});
    let added = normalize_tool_preview_limits(empty.as_object_mut().unwrap()).unwrap();
    assert!(matches!(added, Some(PreDefaultContext::Null)));
    assert_eq!(empty["context"], json!({"tool_result_limit":"10%", "tool_result_batch_limit":"10%"}));

    let mut explicit = json!({
        "context": {"tool_result_limit":"2%", "window": 64000},
        "subagents": [{"context": {"tool_result_limit": 3000}}],
    });
    let added = normalize_tool_preview_limits(explicit.as_object_mut().unwrap()).unwrap();
    assert!(matches!(added, Some(PreDefaultContext::AddedBatchLimit)));
    assert_eq!(explicit["context"], json!({"tool_result_limit":"2%", "tool_result_batch_limit":"10%", "window":64000}));
    assert_eq!(explicit["subagents"][0]["context"], json!({"tool_result_limit":3000}));

    let sealed = json!({"$secret":{"kid":"fixture", "nonce":"synthetic", "ct":"opaque"}});
    let mut opaque = json!({"context": sealed.clone()});
    assert!(normalize_tool_preview_limits(opaque.as_object_mut().unwrap()).unwrap().is_none());
    assert_eq!(opaque["context"], sealed);
}

/// Only an explicitly requested background needs the resident model context.
pub(crate) fn uses_dispatch_context(call: &ToolCall) -> bool {
    call.name == NAME && matches!(call.arguments.get("inherit_context"), Some(Arg::Bool(true)))
}

fn enabled(config: &EffectiveConfig, tool: &str) -> bool {
    crate::device_tools::tool_selected(config, tool).unwrap_or(false)
}

/// `confirmed_main` comes from a Store identity read, including for main IDs that
/// resemble child IDs. Both model declaration and execution require that fact.
pub(crate) fn declaration(config: &EffectiveConfig, confirmed_main: bool) -> Option<ResponsesTool> {
    if !confirmed_main || !enabled(config, NAME) || definitions(config).is_empty() {
        return None;
    }
    let description = String::from(
        "Dispatch a subagent to do one independent job and continue immediately. \
         Each time it finishes a run, its result is delivered to your inbox as a subagent result. \
         After dispatching, call WaitMailbox to wait for that result — do not poll status or sleep. \
         Choose the definition with template, and give this subagent a short name of its own with name. \
         Briefly describe the background it needs in task. Use inherit_context only for an intentional \
         full-context fork: copying your visible context increases the child's token use, latency, and cost.",
    );
    Some(ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        description,
        side_effect: false,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
        parameters: if uses_catalogue(&config.value) {
            CATALOGUE_DISPATCH_SCHEMA.clone()
        } else {
            json!({
                "type":"object",
                "properties":{
                    "name":{"type":"string","description":"This subagent's own short name. Optional; omit it to use the definition's display name."},
                    "template":{"type":"string","description":"Agent definition name, one of the available subagents."},
                    "task_title":{"type":"string","description":"Short title shown while the task is generated."},
                    "task":{"type":"string","description":"The task body assigned to the subagent."},
                    "inherit_context":{"type":"boolean","default":false,"description":"Copy the visible background for an intentional full-context fork."}
                },
                "required":["template","task"],
                "additionalProperties":false
            })
        },
    })
}

pub(crate) fn prepare(
    config: &EffectiveConfig,
    call: &ToolCall,
    context: &[Message],
    session_id: &str,
    confirmed_main: bool,
    committed_workspaces: Option<&Object>,
) -> Result<ToolAuthorization, PortError> {
    if !confirmed_main {
        return Ok(invalid(
            "invalid_params",
            "Only the main agent can dispatch a subagent.",
        ));
    }
    if call.name != NAME || !enabled(config, NAME) {
        return Ok(permission::deny(
            "tool_registry",
            None,
            "This tool is unavailable in the configured tool catalogue.",
        ));
    }
    let args = match Arguments::parse(call, uses_catalogue(&config.value)) {
        Ok(args) => args,
        Err(detail) => return Ok(invalid("invalid_params", &detail)),
    };
    if let Some(denied) = permission::explicit_main_denial(config, NAME) {
        return Ok(denied);
    }
    let mut candidates = definitions(config)
        .iter()
        .filter(|definition| definition["name"] == args.template);
    let Some(definition) = candidates.next() else {
        return Ok(invalid(
            "template_not_found",
            "Choose template from the effective subagent definitions.",
        ));
    };
    if candidates.next().is_some() {
        return Ok(invalid(
            "invalid_params",
            "The effective subagent definition name is ambiguous.",
        ));
    }
    let definition = match Definition::deserialize(definition) {
        Ok(definition) => definition,
        Err(_) => {
            return Ok(invalid(
                "invalid_params",
                "The effective subagent definition is invalid.",
            ));
        }
    };
    let basis = match permission::authorize(config) {
        Ok(basis) => basis,
        Err(denied) => return Ok(denied),
    };
    // BL-30: the agent name is display only. A declared name is trimmed and kept
    // verbatim; omitted, empty or blank takes the template's display name. A name
    // out of rule is refused before anything is dispatched.
    let agent_name = match args.name.map(str::trim).filter(|name| !name.is_empty()) {
        Some(name) if !valid_agent_name(name) => {
            return Ok(invalid(
                "invalid_params",
                &format!(
                    "name must be 1 to {AGENT_NAME_MAX_CHARS} characters, at most {AGENT_NAME_MAX_BYTES} bytes, \
                     with no control characters."
                ),
            ));
        }
        Some(name) => name,
        None => definition
            .label
            .as_deref()
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .unwrap_or(&definition.name),
    }
    .to_owned();
    let child_id = child_agent_id_for(session_id, &call.id)?;
    let workspaces = match freeze_workspaces(config, committed_workspaces) {
        Ok(state) => state,
        Err(detail) => return Ok(invalid("invalid_params", detail)),
    };
    let child_config = match definition.derive(config, &workspaces, args.model) {
        Ok(config) => config,
        Err(detail) => return Ok(invalid("invalid_params", &detail)),
    };
    let permission = definition
        .permission
        .map_or(ChildPermission::Inherit, ChildPermission::Custom);
    let background = if args.inherit_context {
        background::capture(context)?
    } else {
        Vec::new()
    };
    let title = args
        .title
        .filter(|title| !title.is_empty())
        .map_or_else(|| args.task.chars().take(50).collect(), str::to_owned);
    let mut result = ToolMessage::new(
        call,
        json!({"agent_id":child_id,"status":"dispatched"}).to_string(),
        ToolStatus::Completed,
    );
    result
        .metadata
        .insert("child_agent_id".into(), Arg::String(child_id));
    Ok(ToolAuthorization::Delivery {
        basis,
        action: ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: definition.name,
            agent_name: Some(agent_name),
            title: Some(title),
            task: args.task.to_owned(),
            config: child_config,
            permission,
            background,
            workspaces: Some(workspaces),
        }),
        result,
    })
}

fn invalid(code: &str, detail: &str) -> ToolAuthorization {
    ToolAuthorization::InvalidParams {
        reason: json!({"code":code,"detail":detail}).to_string(),
    }
}

fn definitions(config: &EffectiveConfig) -> &[Value] {
    config
        .value
        .get("subagents")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

struct Arguments<'a> {
    /// BL-01: the definition to dispatch (required).
    template: &'a str,
    /// BL-30: the subagent's own name (optional, display only).
    name: Option<&'a str>,
    title: Option<&'a str>,
    task: &'a str,
    inherit_context: bool,
    model: Option<&'a str>,
}

impl<'a> Arguments<'a> {
    fn parse(call: &'a ToolCall, catalogue: bool) -> Result<Self, String> {
        if !call.argument_error.is_empty() || call.id.is_empty() || call.id.contains('\0') {
            return Err("The call or its arguments are invalid.".to_owned());
        }
        // The validator names the property that failed, so the model corrects
        // the argument instead of guessing which one was wrong.
        if catalogue && let Err(violation) = crate::device_tools::tool_arguments_violation(&CATALOGUE_DISPATCH_SCHEMA, call) {
            return Err(format!(
                "The arguments do not match the DispatchSubagent schema: {violation}\nThe tool was not dispatched."
            ));
        }
        if !catalogue && call.arguments.keys().any(|key| {
            !matches!(
                key.as_str(),
                "name" | "template" | "task_title" | "task" | "inherit_context"
            )
        }) {
            return Err("Only name, template, task_title, task and inherit_context are accepted.".to_owned());
        }
        let Some(Arg::String(template)) = call.arguments.get("template") else {
            return Err("template must be a string naming a subagent definition.".to_owned());
        };
        let Some(Arg::String(task)) = call.arguments.get("task") else {
            return Err("task must be a string.".to_owned());
        };
        let name = match call.arguments.get("name") {
            Some(Arg::String(name)) => Some(name.as_str()),
            None => None,
            _ => return Err("name must be a string.".to_owned()),
        };
        let title = match call.arguments.get("task_title") {
            Some(Arg::String(title)) => Some(title.as_str()),
            None => None,
            _ => return Err("task_title must be a string.".to_owned()),
        };
        let inherit_context = match call.arguments.get("inherit_context") {
            Some(Arg::Bool(inherit)) => *inherit,
            None => false,
            _ => return Err("inherit_context must be a boolean.".to_owned()),
        };
        let model = match call.arguments.get("model") {
            Some(Arg::String(value)) => Some(value.as_str()),
            _ => None,
        };
        Ok(Self {
            template,
            name,
            title,
            task,
            inherit_context,
            model,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    name: String,
    label: Option<String>,
    description: String,
    model: Option<Object>,
    model_policy: Option<Value>,
    context: Option<Object>,
    tools: Option<Value>,
    mcps: Option<Value>,
    system_prompt: Option<String>,
    /// SW-06: an array is an exact list; "all" and omission inherit the parent's
    /// effective skills filtered by the current device list.
    skills: Option<Value>,
    permission: Option<Object>,
    budget: Option<Object>,
}

impl Definition {
    fn derive(
        &self,
        parent: &EffectiveConfig,
        workspaces: &Object,
        model: Option<&str>,
    ) -> Result<Object, String> {
        // The reason reaches the model as `invalid_params`; it names the SA-17 case.
        let mut child = self.derive_template(parent).map_err(str::to_owned)?;
        let inline = self.model.as_ref().filter(|model| !model.is_empty());
        let policy = SubagentModelPolicy::read(self.model_policy.as_ref()).map_err(str::to_owned)?;
        let selected = match policy {
            Some(policy) => {
                if inline.is_some() {
                    return Err("subagent.model cannot be combined with model_policy.".into());
                }
                let selected = match policy {
                    SubagentModelPolicy::Automatic => {
                        select_automatic_subagent_model(&parent.value, model)
                            .map_err(|reason| reason.to_string())?
                    }
                    SubagentModelPolicy::Fixed(_) | SubagentModelPolicy::InheritFixed => {
                        if model.is_some() {
                            let rule = match policy {
                                SubagentModelPolicy::InheritFixed => "inherits the main agent's model",
                                _ => "uses a fixed model",
                            };
                            return Err(format!(
                                "model: this subagent definition {rule}; omit the model argument"
                            ));
                        }
                        let fixed = match policy {
                            SubagentModelPolicy::Fixed(fixed) => Some(fixed),
                            _ => None,
                        };
                        select_subagent_model(&parent.value, fixed, None)
                            .map_err(|reason| reason.to_string())?
                    }
                };
                child.insert(SUBAGENT_MODEL_SELECTION.into(), json!(policy.selection()));
                Some(selected)
            }
            None if model.is_some() => {
                if inline.is_some() {
                    return Err("subagent.model cannot be combined with a catalogue selection.".into());
                }
                Some(select_subagent_model(&parent.value, None, model).map_err(|reason| reason.to_string())?)
            }
            None => None,
        };
        if let Some(selected) = selected {
            EffectiveModel::parse(&selected.model).map_err(|_| "The selected model is invalid.".to_owned())?;
            child.insert("model".into(), selected.model);
            let inherit_fixed = matches!(policy, Some(SubagentModelPolicy::InheritFixed));
            if inherit_fixed && child["context"].get("$secret").is_some()
                && child.get("context") != parent.value.get("context")
            {
                return Err("subagent.context: cannot freeze the parent window in a sealed child context.".into());
            }
            if let Some(context) = child.get_mut("context").and_then(Value::as_object_mut)
                .filter(|context| !context.contains_key("$secret"))
            {
                if let Some(window) = selected.context_window_tokens {
                    context.insert("window".into(), json!(window));
                } else if inherit_fixed {
                    context.remove("window");
                }
            }
        } else if let Some(model) = inline {
            let model = json!(model);
            EffectiveModel::parse(&model).map_err(|_| "subagent.model is invalid.".to_owned())?;
            child.insert("model".into(), model);
        }
        if let Some(workspace_config) = child.get_mut("workspaces").and_then(Value::as_object_mut) {
            workspace_config.insert("active".into(), workspaces["current_workspace_id"].clone());
        }
        Ok(child)
    }

    fn derive_template(&self, parent: &EffectiveConfig) -> Result<Object, &'static str> {
        if self.description.trim().is_empty() {
            return Err("subagent.description must be nonempty.");
        }
        let mut child = (*parent.value).clone();
        // Catalogue declarations are resolved by the parent before dispatch.
        // The child stores its own effective configuration and selected model.
        child.remove("agent");
        child.remove("models");
        child.remove("subagent_model_ids");
        child.remove("product_instructions");
        child.insert("agent_name".into(), json!(self.name));
        child.insert(
            "agent_label".into(),
            json!(
                self.label
                    .as_deref()
                    .filter(|label| !label.is_empty())
                    .unwrap_or(&self.name)
            ),
        );
        child.insert("subagents".into(), json!([]));
        // TL-37: omission inherits the parent's selection; the literal "all",
        // an empty array and both array forms are stored verbatim.
        match &self.tools {
            Some(Value::String(text)) if text == "all" => {
                child.insert("tools".into(), json!("all"));
            }
            Some(Value::Array(items)) => {
                if items.iter().any(|item| item.as_str().is_none_or(str::is_empty)) {
                    return Err("subagent.tools contains an invalid tool name.");
                }
                child.insert("tools".into(), json!(items));
            }
            Some(_) => return Err("subagent.tools must be \"all\" or an array."),
            None => {}
        }
        // TL-38: filter the parent's MCP services down to the selected set.
        apply_subagent_mcp_selection(&mut child, parent, &self.mcps)?;
        // SW-06: resolve the skill selection against the parent's effective list.
        apply_subagent_skills(&mut child, parent, &self.skills)?;
        if let Some(prompt) = self
            .system_prompt
            .as_ref()
            .filter(|prompt| !prompt.is_empty())
        {
            child.insert("system_prompt".into(), json!(prompt));
        }
        overlay_context(&mut child, self.context.as_ref())?;
        // An old, already-effective parent may not contain the preview defaults.
        // This child is a new complete configuration, so fill any missing limits.
        let _ = normalize_tool_preview_limits(&mut child)?;
        overlay(&mut child, "budget", self.budget.as_ref())?;
        child.insert(
            "permission".into(),
            permission::derive(parent, self.permission.as_ref())?,
        );
        Ok(child)
    }
}

/// TL-38: the child's MCP services are the parent's effective declaration
/// intersected with the definition's selection. Omission and "all" keep all of
/// them; an empty array keeps none; any other string is refused.
fn apply_subagent_mcp_selection(
    child: &mut Object,
    parent: &EffectiveConfig,
    selection: &Option<Value>,
) -> Result<(), &'static str> {
    let selected: Option<Vec<&str>> = match selection {
        None => None,
        Some(Value::Null) => None,
        Some(Value::String(text)) if text == "all" => None,
        Some(Value::String(_)) => return Err("subagent.mcps must be \"all\" or an array of service names."),
        Some(Value::Array(names)) => {
            let mut selected = Vec::with_capacity(names.len());
            for name in names {
                let name = name.as_str().ok_or("subagent.mcps must contain service names.")?;
                if name.is_empty() {
                    return Err("subagent.mcps contains an empty service name.");
                }
                selected.push(name);
            }
            Some(selected)
        }
        Some(_) => return Err("subagent.mcps must be \"all\" or an array of service names."),
    };
    let Some(selected) = selected else {
        // Inherit: copy the parent's services verbatim.
        if let Some(services) = parent.value.get("mcps").and_then(Value::as_array) {
            child.insert("mcps".into(), json!(services));
        }
        return Ok(());
    };
    let mut kept = Vec::new();
    if let Some(services) = parent.value.get("mcps").and_then(Value::as_array) {
        for service in services {
            let name = service.get("name").and_then(Value::as_str).unwrap_or_default();
            if selected.contains(&name) {
                kept.push(service.clone());
            }
        }
    }
    child.insert("mcps".into(), json!(kept));
    Ok(())
}

/// SW-06: resolve the definition's skill selection against the parent's
/// effective skill list. Omission and "all" inherit (filtered by the current
/// device list); an array is the exact list; other strings are refused.
fn apply_subagent_skills(
    child: &mut Object,
    parent: &EffectiveConfig,
    selection: &Option<Value>,
) -> Result<(), &'static str> {
    let parent_skills = parent.value.get("skills").and_then(Value::as_array).cloned();
    match selection {
        None | Some(Value::Null) => {
            let inherited = filter_skills_by_devices(parent_skills.unwrap_or_default(), parent);
            child.insert("skills".into(), json!(inherited));
        }
        Some(Value::String(text)) if text == "all" => {
            let inherited = filter_skills_by_devices(parent_skills.unwrap_or_default(), parent);
            child.insert("skills".into(), json!(inherited));
        }
        Some(Value::String(_)) => return Err("subagent.skills must be \"all\" or an array."),
        Some(Value::Array(items)) => {
            child.insert("skills".into(), json!(items));
        }
        Some(_) => return Err("subagent.skills must be \"all\" or an array."),
    }
    Ok(())
}

/// A skill is reachable when its source device is part of this configuration's
/// device list. HTTP(S) sources have no device and always pass.
fn filter_skills_by_devices(skills: Vec<Value>, parent: &EffectiveConfig) -> Vec<Value> {
    let devices: HashSet<&str> = parent
        .value
        .get("devices")
        .and_then(|devices| devices.get("list"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|device| device.get("id").and_then(Value::as_str))
        .collect();
    skills
        .into_iter()
        .filter(|skill| {
            let device = skill.get("device").and_then(Value::as_str);
            match device {
                None => true,
                Some(device) => devices.contains(device),
            }
        })
        .collect()
}

fn overlay_context(child: &mut Object, fragment: Option<&Object>) -> Result<(), &'static str> {
    let Some(fragment) = fragment.filter(|fragment| !fragment.is_empty()) else {
        return Ok(());
    };
    if fragment.contains_key("$secret") {
        child.insert("context".into(), Value::Object(fragment.clone()));
        return Ok(());
    }
    if child.get("context").is_some_and(|context| context.get("$secret").is_some()) {
        return Err("subagent.context: cannot merge explicit fields into a sealed parent context.");
    }
    overlay(child, "context", Some(fragment))
}

fn overlay(child: &mut Object, field: &str, fragment: Option<&Object>) -> Result<(), &'static str> {
    if let Some(fragment) = fragment.filter(|fragment| !fragment.is_empty()) {
        let mut effective = match child.get(field) {
            None | Some(Value::Null) => Object::new(),
            Some(Value::Object(effective)) => effective.clone(),
            _ => return Err("The inherited context or budget configuration is invalid."),
        };
        effective.extend(fragment.clone());
        child.insert(field.to_owned(), Value::Object(effective));
    }
    Ok(())
}

#[cfg(test)]
mod context_inheritance {
    use std::{num::NonZeroU64, sync::Arc};

    use super::*;

    fn config(context: Value) -> EffectiveConfig {
        EffectiveConfig {
            source_seq: NonZeroU64::MIN,
            value: Arc::new(Object::from_iter([
                ("permission".into(), json!({})),
                ("context".into(), context),
            ])),
        }
    }

    fn definition(context: Value) -> Definition {
        serde_json::from_value(json!({"name":"helper", "description":"Fixture", "context":context})).unwrap()
    }

    fn opaque(nonce: &str) -> Value {
        json!({"$secret":{"kid":"fixture", "nonce":nonce, "ct":"opaque"}})
    }

    // @proves CF-07 CF-11
    #[test]
    fn sealed_child_context_replaces_the_whole_parent_section() {
        let envelope = opaque("child");
        for parent_context in [json!({"window":64000, "tool_result_limit":"10%"}), opaque("parent")] {
            let parent = config(parent_context);
            let derived = definition(envelope.clone()).derive(&parent, &Object::new(), None).unwrap();
            assert_eq!(derived["context"], envelope);
        }
    }

    // @proves CF-07 CF-11
    #[test]
    fn sealed_parent_context_is_inherited_whole_and_cannot_merge_a_plain_fragment() {
        let envelope = opaque("parent");
        let parent = config(envelope.clone());
        for fragment in [Value::Null, json!({})] {
            let derived = definition(fragment).derive(&parent, &Object::new(), None).unwrap();
            assert_eq!(derived["context"], envelope);
        }
        let rejected = definition(json!({"window":64000})).derive(&parent, &Object::new(), None);
        assert!(rejected.is_err_and(|detail| detail.contains("context") && detail.contains("sealed")));
        assert_eq!(parent.value["context"], envelope);
    }

    // @scenario subagent-context-overrides@f9be95b071a12b7b
    // @proves CF-02 CF-11
    #[test]
    fn a_new_child_from_an_old_plain_parent_has_both_preview_limits() {
        let parent = config(json!({"window":64000}));
        let child = definition(json!({"window":32000, "tool_result_limit":"3%"}));
        let derived = child.derive(&parent, &Object::new(), None).unwrap();
        assert_eq!(derived["context"], json!({
            "window":32000, "tool_result_limit":"3%", "tool_result_batch_limit":"10%",
        }));
        assert_eq!(parent.value["context"], json!({"window":64000}));
    }
}

fn freeze_workspaces(
    config: &EffectiveConfig,
    state: Option<&Object>,
) -> Result<Object, &'static str> {
    if let Some(state) = state {
        return Ok(state.clone());
    }
    if let Ok(state) = anywhere_engine_store::store::workspace::WorkspaceState::from_config(&config.value)
        && let Some(object) = json!(state).as_object()
    {
        return Ok(object.clone());
    }
    // Before any committed directory change, the declared workspace roots are the
    // working directories. No device or host I/O is involved in the snapshot.
    let Some(section) = config
        .value
        .get("workspaces")
        .filter(|value| !value.is_null())
    else {
        return Ok(Object::from_iter([
            ("current_workspace_id".into(), json!("")),
            ("list".into(), json!([])),
        ]));
    };
    let section = section.as_object().ok_or("workspaces must be an object.")?;
    let active = match section.get("active") {
        None | Some(Value::Null) => "",
        Some(Value::String(id)) => id,
        _ => return Err("workspaces.active must identify a workspace."),
    };
    let mut directories = Vec::new();
    if let Some(items) = section.get("list").filter(|value| !value.is_null()) {
        for item in items
            .as_array()
            .ok_or("workspaces.list must be an array.")?
        {
            let id = item["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or("workspaces.list[].id is required.")?;
            let root = item["path"]
                .as_str()
                .filter(|path| !path.is_empty())
                .ok_or("workspaces.list[].path is required.")?;
            directories.push(json!({"id":id,"cwd":root}));
        }
    }
    Ok(Object::from_iter([
        ("current_workspace_id".into(), json!(active)),
        ("list".into(), json!(directories)),
    ]))
}
