//! BL-05/06 and SA-05. Produce the durable follow-up at its dispatch boundary.

use std::{sync::LazyLock, time::Duration};

use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{ApprovedToolAuthorization, ToolAuthorization},
    model_http::ResponsesTool,
    model_port::EffectiveModel,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{
    ApprovalReviewer, ApprovedAction, ChildConfigUpdate, ChildPermission, ChildResume,
    SUBAGENT_MODEL_SELECTION, SelectedSubagentModel, StoreError, SubagentModelSelection,
    ToolDeliveryAction, WorkspaceFallback, select_automatic_subagent_model, select_subagent_model,
    subagent_directory::ChildResumeSnapshot, workspace::WorkspaceState,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Definition, Object, definitions, enabled, invalid, permission};

pub(crate) const NAME: &str = "SendSubagentMessage";
const TITLE: &str = "Send Subagent Message";
/// The frozen display name (TL-04), read from the one built-in catalogue so the
/// approval card and the `tools` document can never disagree.
static CONFIG_SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/request-config.schema.json"
    )))
    .expect("valid request configuration contract")
});

static ARGUMENTS_SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/next-design-schemas/send-subagent-message.schema.json"
    )))
    .expect("valid SendSubagentMessage schema")
});

pub(crate) fn declaration(config: &EffectiveConfig, main: bool) -> Option<ResponsesTool> {
    (main && enabled(config, NAME)).then(|| ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        description: "Send a follow-up task to an existing subagent. The result is delivered to your inbox when it finishes.".into(),
        // The runtime's scheduling bit also orders read-only orchestration calls.
        side_effect: true,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
        parameters: ARGUMENTS_SCHEMA.clone(),
    })
}

pub(crate) struct Arguments<'a> {
    pub(crate) child: &'a str,
    title: &'a str,
    task: &'a str,
    model: Option<&'a str>,
}

impl<'a> Arguments<'a> {
    pub(crate) fn parse(
        config: &EffectiveConfig,
        call: &'a ToolCall,
        main: bool,
    ) -> Result<Self, ToolAuthorization> {
        if !main {
            return Err(invalid("invalid_params", "Only the main agent can send a follow-up."));
        }
        if !enabled(config, NAME) {
            return Err(permission::deny("tool_registry", None, "This tool is unavailable in the configured tool catalogue."));
        }
        if !call.argument_error.is_empty() {
            return Err(invalid("invalid_params", "The call or its arguments are invalid."));
        }
        if let Err(violation) = crate::device_tools::tool_arguments_violation(&ARGUMENTS_SCHEMA, call) {
            return Err(invalid("invalid_params", &format!(
                "The arguments do not match the SendSubagentMessage schema: {violation}\nThe tool was not dispatched."
            )));
        }
        let Some(Arg::String(child)) = call.arguments.get("agent_id") else {
            return Err(invalid("invalid_params", "agent_id must be a string."));
        };
        if child.is_empty() || child.bytes().any(|byte| byte.is_ascii_control()) {
            return Err(invalid("invalid_params", "agent_id must be a valid child identity."));
        }
        let Some(Arg::String(title)) = call.arguments.get("task_title")
            .filter(|value| matches!(value, Arg::String(title) if !title.trim().is_empty())) else {
            return Err(invalid("invalid_params", "task_title must be a non-blank string."));
        };
        let Some(Arg::String(task)) = call.arguments.get("task") else {
            return Err(invalid("invalid_params", "task must be a string."));
        };
        let model = match call.arguments.get("model") {
            Some(Arg::String(value)) => Some(value.as_str()),
            _ => None,
        };
        Ok(Self {
            child, title, task,
            model,
        })
    }

    fn values(&self) -> Object {
        let mut values = Object::from_iter([
            ("agent_id".into(), json!(self.child)),
            ("task_title".into(), json!(self.title)),
            ("task".into(), json!(self.task)),
        ]);
        if let Some(model) = self.model {
            values.insert("model".into(), json!(model));
        }
        values
    }

    fn select_model(
        &self,
        parent: &EffectiveConfig,
        selection: Option<SubagentModelSelection>,
    ) -> Result<Option<SelectedSubagentModel>, ToolAuthorization> {
        let Some(choice) = self.model else { return Ok(None) };
        let selected = match selection {
            Some(SubagentModelSelection::Fixed | SubagentModelSelection::InheritFixed) => {
                let rule = match selection {
                    Some(SubagentModelSelection::InheritFixed) => "inherits the main agent's model",
                    _ => "uses a fixed model",
                };
                return Err(invalid("invalid_params", &format!(
                    "model: this subagent {rule}; omit the model argument"
                )));
            }
            Some(SubagentModelSelection::Automatic) => {
                select_automatic_subagent_model(&parent.value, Some(choice))
            }
            None => select_subagent_model(&parent.value, None, Some(choice)),
        }.map_err(|reason| invalid("invalid_params", reason.as_str()))?;
        EffectiveModel::parse(&selected.model).map_err(|_| invalid("invalid_params", "The selected model is invalid."))?;
        Ok(Some(selected))
    }

    pub(crate) fn matches_approval(&self, action: &ApprovedAction) -> bool {
        action.name == NAME && action.title == TITLE && action.arguments == self.values()
            && action.resolved_paths.is_none() && action.resolved_file.is_none()
            && action.bash_execution.is_none() && action.device_directories.is_none()
            && action.mcp_execution.is_none()
    }
}

/// The judgement of a follow-up before the `approval` timing is asked, together
/// with the delivery it would carry when allowed. The snapshot is consumed once,
/// here: a released send reuses the same delivery (HK-05).
pub(crate) fn judged(
    parent: &EffectiveConfig,
    call: &ToolCall,
    args: &Arguments<'_>,
    child: ChildResumeSnapshot,
) -> (ToolAuthorization, Option<(ToolDeliveryAction, ToolMessage)>) {
    let delivery = match delivery(parent, call, args, child) {
        Ok(value) => Some(value),
        Err(rejected) => return (rejected, None),
    };
    let judged = match permission::read_only_with_approval(parent, NAME, |rule| {
        ask(parent, args, rule)
    }) {
        // The basis alone; the delivery is attached by the caller.
        Ok(basis) => ToolAuthorization::Allow { basis },
        Err(rejected) => rejected,
    };
    (judged, delivery)
}

/// HK-05: the follow-up delivery when the `approval` timing releases it. The
/// hook vouched for the send; its records ride on the basis the send would carry
/// with no rule tightening it. The rule that asked is still the reason the send
/// was stopped.
pub(crate) fn released(
    mut basis: Object,
    delivery: (ToolDeliveryAction, ToolMessage),
    hook: Object,
) -> ToolAuthorization {
    let (action, result) = delivery;
    for (key, value) in hook {
        basis.entry(key).or_insert(value);
    }
    ToolAuthorization::Delivery { action, result, basis }
}

pub(crate) fn approved_delivery(
    parent: &EffectiveConfig,
    call: &ToolCall,
    args: &Arguments<'_>,
    child: ChildResumeSnapshot,
) -> Result<(ToolDeliveryAction, ToolMessage), ToolAuthorization> {
    delivery(parent, call, args, child)
}

/// TL-38: keep the parent's current services whose name appears in the child's
/// frozen set. A non-array frozen value keeps everything (inherit form).
fn intersect_services(parent: &Value, frozen: &Value) -> Value {
    let Some(services) = parent.as_array() else {
        return parent.clone();
    };
    let names: Option<Vec<&str>> = frozen.as_array().map(|items| {
        items
            .iter()
            .filter_map(|item| item.get("name").and_then(Value::as_str))
            .collect()
    });
    let Some(names) = names else {
        return parent.clone();
    };
    Value::Array(
        services
            .iter()
            .filter(|service| {
                let name = service.get("name").and_then(Value::as_str).unwrap_or_default();
                names.contains(&name)
            })
            .cloned()
            .collect(),
    )
}

fn delivery(
    parent: &EffectiveConfig,
    call: &ToolCall,
    args: &Arguments<'_>,
    child: ChildResumeSnapshot,
) -> Result<(ToolDeliveryAction, ToolMessage), ToolAuthorization> {
    let config = child.config.ok_or_else(|| invalid(
        "config_required", "The child does not have a read or initial configuration.",
    ))?;
    let selection = SubagentModelSelection::read(&config)
        .map_err(|detail| invalid("config_required", detail))?;
    let selected = args.select_model(parent, selection)?;
    let mut candidates = definitions(parent).iter().filter(|definition| {
        definition["name"] == child.definition_name
    });
    let definition_present = candidates.clone().next().is_some();
    let (mut snapshot, fragment) = if let Some(definition) = candidates.next() {
        if candidates.next().is_some() {
            return Err(invalid("invalid_params", "The effective subagent definition name is ambiguous."));
        }
        let definition = Definition::deserialize(definition)
            .map_err(|_| invalid("invalid_params", "The effective subagent definition is invalid."))?;
        let snapshot = definition.derive_template(parent)
            .map_err(|detail| invalid("invalid_params", detail))?;
        (snapshot, definition.permission)
    } else {
        let mut snapshot = config;
        let fragment = prior_fragment(child.metadata.as_ref())?;
        let effective = permission::derive(parent, fragment.as_ref())
            .map_err(|detail| invalid("invalid_params", detail))?;
        snapshot.insert("permission".into(), effective);
        (snapshot, fragment)
    };
    // Only an explicit selection carries a new window. A queued send with
    // no selection will keep the window effective when it is read.
    if let Some(context) = snapshot.get_mut("context").and_then(Value::as_object_mut)
        .filter(|context| !context.contains_key("$secret"))
    {
        context.remove("window");
    }
    if let Some(selected) = &selected {
        let context = snapshot.entry("context").or_insert_with(|| json!({}));
        let context = context.as_object_mut().filter(|context| !context.contains_key("$secret"))
            .ok_or_else(|| invalid("invalid_params", "Cannot set a model window in a sealed context."))?;
        if let Some(window) = selected.context_window_tokens {
            context.insert("window".into(), json!(window));
        }
    }
    for key in ["devices", "hooks"] {
        match parent.value.get(key) {
            Some(value) => { snapshot.insert(key.into(), value.clone()); }
            None => { snapshot.remove(key); }
        }
    }
    // TL-38: services refresh to the parent's current declaration. When the
    // definition still exists, derive_template already produced the intersected
    // set for this send. When it does not, the child keeps its last-read
    // services intersected with the parent's current declaration.
    if !definition_present && snapshot.contains_key("mcps") {
        let frozen = snapshot.get("mcps").cloned().unwrap_or(Value::Array(vec![]));
        match parent.value.get("mcps") {
            Some(services) => {
                let services = intersect_services(services, &frozen);
                snapshot.insert("mcps".into(), services);
            }
            None => { snapshot.remove("mcps"); }
        }
    } else if !snapshot.contains_key("mcps") {
        // The definition inherited everything and the parent declares none now.
        if parent.value.get("mcps").is_none() {
            snapshot.remove("mcps");
        }
    }
    let properties = CONFIG_SCHEMA["$defs"]["RequestConfig"]["anyOf"][1]["properties"]
        .as_object().expect("declared request configuration fields");
    let refreshable = |key: &str| properties.contains_key(key)
        && !matches!(key, "model" | "workspaces" | SUBAGENT_MODEL_SELECTION);
    let removed = properties.keys().filter(|key| refreshable(key) && !snapshot.contains_key(*key))
        .cloned().collect();
    snapshot.retain(|key, _| refreshable(key));
    if let Some(selected) = selected {
        snapshot.insert("model".into(), selected.model);
    }

    let state = WorkspaceState::from_config(&parent.value)
        .map_err(|_| invalid("config_required", "Check the parent’s workspace before sending the follow-up."))?;
    let state = serde_json::to_value(state).expect("serializable workspace state");
    let mut workspaces = parent.value.get("workspaces").and_then(Value::as_object)
        .cloned().unwrap_or_default();
    workspaces.insert("active".into(), state["current_workspace_id"].clone());

    let permission = fragment.map_or(ChildPermission::Inherit, ChildPermission::Custom);
    let action = ToolDeliveryAction::Resume(ChildResume {
        child_agent_id: args.child.into(),
        title: args.title.into(),
        body: args.task.into(),
        update: ChildConfigUpdate { changed: snapshot, removed,
            workspace_fallback: Some(WorkspaceFallback { workspaces, state: state.as_object().expect("workspace state object").clone() }) },
        permission,
    });
    let mut result = ToolMessage::new(call, json!({"status":"sent"}).to_string(), ToolStatus::Completed);
    result.metadata.insert("child_agent_id".into(), Arg::String(args.child.into()));
    Ok((action, result))
}

fn prior_fragment(metadata: Option<&Object>) -> Result<Option<Object>, ToolAuthorization> {
    const DETAIL: &str = "The child's original permission is unknown. Restore its definition before sending.";
    let metadata = metadata.ok_or_else(|| invalid("config_required", DETAIL))?;
    match (metadata.get("permission_policy").and_then(Value::as_str), metadata.get("permission_fragment")) {
        (Some("inherit"), None | Some(Value::Null)) => Ok(None),
        (Some("custom"), Some(Value::Object(fragment))) => Ok(Some(fragment.clone())),
        _ => Err(invalid("config_required", DETAIL)),
    }
}

pub(crate) fn snapshot_error(error: StoreError) -> ToolAuthorization {
    match error {
        StoreError::AgentNotFound => invalid("agent_not_found", "Choose an existing child of this session."),
        StoreError::Forbidden => permission::deny("subagent_scope", None, "The current run is not authorized to send."),
        _ => invalid("config_required", "Could not verify the child's current configuration."),
    }
}

pub(crate) fn approved_rejection(rejection: ToolAuthorization) -> ApprovedToolAuthorization {
    match rejection {
        ToolAuthorization::InvalidParams { reason } => ApprovedToolAuthorization::InvalidParams { reason },
        ToolAuthorization::Deny { basis, reason } => ApprovedToolAuthorization::Deny { basis, reason },
        _ => unreachable!("follow-up revalidation returns a rejection or a delivery"),
    }
}

fn ask(
    config: &EffectiveConfig,
    args: &Arguments<'_>,
    rule: usize,
) -> ToolAuthorization {
    let deny = |detail| permission::deny("rule", Some(rule), detail);
    let Some(permission) = config.value.get("permission") else {
        return deny("Missing effective permission.");
    };
    let (reviewer, timeout, disposition) = match (permission["attitude"].as_str(), permission["presence"].as_str()) {
        (Some("ai_review"), _) => {
            let Some(timeout) = permission["reviewer"]["timeout_s"].as_f64()
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok()).filter(|duration| !duration.is_zero()) else {
                return deny("The AI reviewer has no valid deadline.");
            };
            (ApprovalReviewer::Ai, timeout, "ai_review")
        }
        (_, Some("attended")) => (ApprovalReviewer::User, Duration::from_secs(600), "ask"),
        _ => return deny("Human approval is required and no approver is available."),
    };
    let action = ApprovedAction {
        name: NAME.into(), title: TITLE.into(), arguments: args.values(),
        resolved_paths: None, resolved_file: None, bash_execution: None, device_directories: None, mcp_execution: None,
    };
    let reason = permission["rules"][rule]["reason"].as_str().filter(|reason| !reason.is_empty())
        .unwrap_or("A permission rule requires approval to send this follow-up.");
    let basis = Object::from_iter([
        ("source".into(), json!("rule")), ("decision".into(), json!("ask")),
        ("verdict".into(), json!("ask")), ("disposition".into(), json!(disposition)),
        ("rule_index".into(), json!(rule)), ("reason".into(), json!(reason)),
        ("in_sandbox".into(), json!(false)),
    ]);
    ToolAuthorization::Ask { action, basis, reviewer, timeout }
}
