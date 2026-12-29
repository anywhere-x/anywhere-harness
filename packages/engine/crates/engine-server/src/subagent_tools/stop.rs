//! BL-08..BL-11: the main agent's durable stop of one child, initiated by the
//! parent. The stop intent always lands in a delivery row (BL-08); the calling
//! side never reads views to pre-judge whether the target is busy — only its
//! existence is validated before dispatch (BL-11), and the case where the
//! target is already idle when the delivery takes effect is handled
//! idempotently by the effect side (O-04).

use std::time::Duration;

use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{ApprovedToolAuthorization, ToolAuthorization},
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{
    ApprovalReviewer, ApprovedAction, StoreError, ToolDeliveryAction,
    subagent_status::{StatusError, StatusRead},
};
use serde_json::{Map, json};

use super::{Object, enabled, invalid, permission};

pub(crate) const NAME: &str = "StopSubagent";
const TITLE: &str = "Stop Subagent";

pub(crate) fn declaration(config: &EffectiveConfig, main: bool) -> Option<ResponsesTool> {
    (main && enabled(config, NAME)).then(|| ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        description: "Stop a subagent you dispatched. The stop is recorded with the main agent as the initiator and takes effect on the child asynchronously; this call returns immediately.".into(),
        // Whether the stop or a follow-up send comes first decides the result:
        // within a batch, calls run one by one in declaration order (K-15).
        side_effect: true,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
        parameters: json!({
            "type":"object",
            "properties":{
                "agent_id":{"type":"string","description":"The subagent to stop."}
            },
            "required":["agent_id"],
            "additionalProperties":false
        }),
    })
}

pub(crate) struct Arguments<'a> {
    child: &'a str,
}

impl<'a> Arguments<'a> {
    pub(crate) fn parse(
        config: &EffectiveConfig,
        call: &'a ToolCall,
        main: bool,
    ) -> Result<Self, ToolAuthorization> {
        // BL-09: the role boundary is enforced again at call time; the trimmed
        // manifest (TL-03) is only the first line.
        if !main {
            return Err(invalid("invalid_params", "Only the main agent can stop a subagent."));
        }
        if !enabled(config, NAME) {
            return Err(permission::deny("tool_registry", None, "This tool is unavailable in the configured tool catalogue."));
        }
        if !call.argument_error.is_empty() {
            return Err(invalid("invalid_params", "The arguments are not a JSON object."));
        }
        let Some(Arg::String(child)) = call.arguments.get("agent_id") else {
            return Err(invalid("invalid_params", "agent_id must be a string."));
        };
        if child.is_empty() || child.bytes().any(|byte| byte.is_ascii_control()) {
            return Err(invalid("invalid_params", "agent_id must be a valid child identity."));
        }
        // TL-31: name the property, so the model knows what to remove.
        if let Some(unexpected) = call.arguments.keys().find(|key| key.as_str() != "agent_id") {
            return Err(invalid("invalid_params", &format!(
                "$[\"{unexpected}\"]: additionalProperties: not a declared property of StopSubagent; only agent_id is accepted.\nThe tool was not dispatched."
            )));
        }
        Ok(Self { child })
    }

    pub(crate) fn child(&self) -> &'a str {
        self.child
    }

    fn values(&self) -> Object {
        Object::from_iter([("agent_id".into(), json!(self.child))])
    }

    pub(crate) fn matches_approval(&self, action: &ApprovedAction) -> bool {
        action.name == NAME && action.title == TITLE && action.arguments == self.values()
            && action.resolved_paths.is_none() && action.resolved_file.is_none()
            && action.bash_execution.is_none() && action.device_directories.is_none()
            && action.mcp_execution.is_none()
    }
}

/// Existence (BL-11) and permission judged before dispatch, with the delivery
/// the stop carries when allowed. The delivery is built unconditionally once
/// the target exists: the stop intent is always recorded (BL-08), never
/// pre-judged by the target's current state.
pub(crate) fn judged(
    config: &EffectiveConfig,
    call: &ToolCall,
    args: &Arguments<'_>,
    target: Result<StatusRead, StatusError>,
) -> (ToolAuthorization, Option<(ToolDeliveryAction, ToolMessage)>) {
    if let Err(rejected) = checked(target) {
        return (rejected, None);
    }
    let judged = match permission::read_only_with_approval(config, NAME, |rule| {
        ask(config, args, rule)
    }) {
        Ok(basis) => ToolAuthorization::Allow { basis },
        Err(rejected) => rejected,
    };
    (judged, Some(delivery(call, args)))
}

fn checked(target: Result<StatusRead, StatusError>) -> Result<(), ToolAuthorization> {
    match target {
        Ok(StatusRead::Checked) => Ok(()),
        Err(StatusError::Store(StoreError::Forbidden)) => Err(permission::deny(
            "subagent_scope", None, "The current run is not authorized to stop a subagent.",
        )),
        _ => Err(invalid("agent_not_found", "Choose an existing child of this session.")),
    }
}

/// The stop delivery and the immediate `stopping` result (BL-10): the call
/// does not wait for the child's wind-down, which completes asynchronously on
/// the target agent.
fn delivery(call: &ToolCall, args: &Arguments<'_>) -> (ToolDeliveryAction, ToolMessage) {
    let action = ToolDeliveryAction::StopSubagent { child_agent_id: args.child.into() };
    let mut result = ToolMessage::new(call, json!({"status":"stopping"}).to_string(), ToolStatus::Completed);
    result.metadata.insert("child_agent_id".into(), Arg::String(args.child.into()));
    (action, result)
}

/// HK-05: the stop delivery when the `approval` timing releases it. The hook
/// vouched for the stop; its records ride on the basis the stop would carry
/// with no rule tightening it.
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
    call: &ToolCall,
    args: &Arguments<'_>,
) -> (ToolDeliveryAction, ToolMessage) {
    delivery(call, args)
}

pub(crate) fn approved_rejection(rejection: ToolAuthorization) -> ApprovedToolAuthorization {
    match rejection {
        ToolAuthorization::InvalidParams { reason } => ApprovedToolAuthorization::InvalidParams { reason },
        ToolAuthorization::Deny { basis, reason } => ApprovedToolAuthorization::Deny { basis, reason },
        _ => unreachable!("stop revalidation returns a rejection or a delivery"),
    }
}

pub(crate) fn deny_approved() -> ApprovedToolAuthorization {
    ApprovedToolAuthorization::Deny {
        basis: Map::from_iter([
            ("source".into(), json!("subagent_scope")),
            ("code".into(), json!("agent_not_found")),
        ]),
        reason: json!({"code":"agent_not_found","detail":"Choose an existing child of this session."}).to_string(),
    }
}

fn ask(config: &EffectiveConfig, args: &Arguments<'_>, rule: usize) -> ToolAuthorization {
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
        .unwrap_or("A permission rule requires approval to stop this subagent.");
    let basis = Object::from_iter([
        ("source".into(), json!("rule")), ("decision".into(), json!("ask")),
        ("verdict".into(), json!("ask")), ("disposition".into(), json!(disposition)),
        ("rule_index".into(), json!(rule)), ("reason".into(), json!(reason)),
        ("in_sandbox".into(), json!(false)),
    ]);
    ToolAuthorization::Ask { action, basis, reviewer, timeout }
}
