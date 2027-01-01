//! WaitMailbox declares an inbox wait. Runtime owns source detection, deadlines, and parking.

use std::time::Duration;

use anywhere_engine_core::{ToolCall, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{ToolAuthorization, ToolCompletion, ToolSuspension},
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use serde_json::{Map, json};

use super::{
    Failure,
    config::{Decision, Permission},
    paths, result,
};

pub(super) const NAME: &str = "WaitMailbox";
const TITLE: &str = "Wait Inbox";
const MAX_LABEL: usize = 20;
const MIN_TIMEOUT: u64 = 5_000;
const MAX_TIMEOUT: u64 = 900_000;

// CF-01. Absent/null and empty lists select all built-ins. Reject a malformed
// list and use the same selection for the declaration and for dispatch admission.
fn enabled(config: &EffectiveConfig) -> bool {
    super::config::tool_selected(config, NAME).unwrap_or(false)
}

pub(super) fn declaration(config: &EffectiveConfig) -> Option<ResponsesTool> {
    enabled(config).then(|| ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        description: "Wait for inbox mail after dispatching a subagent or while awaiting its result. \
            Unread mail returns immediately. The wait suspends only while a subagent is active, \
            a message is in transit, or a background process exists. Otherwise it returns skipped. \
            The message read in right after a resolved result is the message that ended the wait, \
            whatever its kind. Do not repeat a skipped or timed-out wait blindly.".into(),
        side_effect: false,
        inbox_wait_only: true,
        title: Some(TITLE.into()),
        parameters: json!({
            "type":"object",
            "properties":{
                "wait_for":{
                    "type":"string", "maxLength":MAX_LABEL,
                    "description":"First, in the user's language, say what task and result you are waiting for \
                        (e.g. 'Await API findings', up to 20 characters). Display only."
                },
                "timeout_ms":{
                    "type":"integer", "minimum":MIN_TIMEOUT, "maximum":MAX_TIMEOUT,
                    "x-unit":"ms", "description":"timeout, 5 seconds to 15 minutes"
                }
            },
            "required":["timeout_ms"],
            "additionalProperties":false
        }),
    })
}

pub(super) fn prepare(config: &EffectiveConfig, call: &ToolCall) -> ToolAuthorization {
    match authorize(config, call) {
        Ok((_, rule)) => {
            let mut basis = Map::from_iter([("decision".into(), json!("allowed"))]);
            if let Some(index) = rule {
                basis.insert("source".into(), json!("rule"));
                basis.insert("rule_index".into(), json!(index));
            } else {
                basis.insert("source".into(), json!("readonly"));
            }
            ToolAuthorization::Allow { basis }
        }
        Err(Rejection::Denied(error)) => error.denied(),
        Err(Rejection::RuleDenied { index, reason }) => ToolAuthorization::Deny {
            basis: Map::from_iter([
                ("source".into(), json!("rule")),
                ("decision".into(), json!("denied")),
                ("rule_index".into(), json!(index)),
                ("reason".into(), json!(reason)),
            ]),
            reason,
        },
        Err(Rejection::Invalid(reason)) => ToolAuthorization::InvalidParams { reason },
    }
}

pub(super) fn execute(config: &EffectiveConfig, call: &ToolCall) -> ToolCompletion {
    match authorize(config, call) {
        Ok((timeout, _)) => ToolCompletion::Suspended(ToolSuspension::Inbox { timeout }),
        Err(Rejection::Denied(error)) => result(call, error.reason, ToolStatus::Denied),
        Err(Rejection::RuleDenied { reason, .. }) => result(call, reason, ToolStatus::Denied),
        Err(Rejection::Invalid(reason)) => result(call, reason, ToolStatus::InvalidParams),
    }
}

enum Rejection {
    Denied(Failure),
    RuleDenied { index: usize, reason: String },
    Invalid(String),
}

fn authorize(
    config: &EffectiveConfig,
    call: &ToolCall,
) -> Result<(Duration, Option<usize>), Rejection> {
    if call.name != NAME || !enabled(config) {
        return Err(Rejection::Denied(Failure::unregistered()));
    }
    let timeout = parse(call).map_err(Rejection::Invalid)?;
    let rule = permission(config)?;
    Ok((timeout, rule))
}

fn permission(config: &EffectiveConfig) -> Result<Option<usize>, Rejection> {
    // PM-05. The read-only declaration supplies the default verdict. Explicit
    // rules may tighten it. This binding runs the main Agent. The tool has no path,
    // so the baseline path matcher receives the empty string, never the label.
    let permission = Permission::from_effective(config)
        .map_err(|_| Rejection::Denied(permission_config()))?;
    let rule = permission
        .rules
        .iter()
        .enumerate()
        .filter(|(_, rule)| {
            matches!(rule.agents.as_deref().unwrap_or("*"), "*" | "main")
                && matches!(rule.tools.as_str(), "*" | NAME)
                && rule.matches.as_ref().is_none_or(|matches| {
                    matches.iter().all(|(matcher, pattern)| {
                        matcher == "path_matches" && paths::glob("", pattern)
                    })
                })
        })
        .max_by_key(|(_, rule)| rule.decision);
    match rule {
        Some((index, rule)) if rule.decision == Decision::Deny => Err(Rejection::RuleDenied {
            index,
            reason: rule.reason.as_deref().filter(|reason| !reason.is_empty())
                .unwrap_or("A permission rule denies this operation.")
                .into(),
        }),
        Some((index, rule)) if rule.decision == Decision::Ask => Err(Rejection::Denied(Failure {
            rule_index: Some(index),
            ..Failure::new("rule", permission.disposition())
        })),
        Some((index, _)) => Ok(Some(index)),
        None => Ok(None),
    }
}

fn permission_config() -> Failure {
    Failure::new(
        "permission",
        "WaitMailbox requires a valid effective permission configuration.",
    )
}

fn parse(call: &ToolCall) -> Result<Duration, String> {
    if !call.argument_error.is_empty() || call.id.is_empty() {
        return Err("Invalid tool arguments. WaitMailbox was not dispatched.".into());
    }
    let mut diagnostics = Vec::new();
    if let Some(label) = call.arguments.get("wait_for") {
        match label {
            Arg::String(text) if text.chars().take(MAX_LABEL + 1).count() <= MAX_LABEL => {}
            Arg::String(_) => diagnostics.push(format!(
                "arguments.wait_for [maxLength] must have at most {MAX_LABEL} characters."
            )),
            _ => diagnostics.push("arguments.wait_for [type] must be a string.".into()),
        }
    }
    let timeout = timeout(call.arguments.get("timeout_ms"));
    if let Err(diagnostic) = &timeout {
        diagnostics.push(diagnostic.clone());
    }
    const MAX_EXTRA_DIAGNOSTICS: usize = 3;
    let mut extra = call
        .arguments
        .keys()
        .enumerate()
        .filter(|(_, key)| !matches!(key.as_str(), "wait_for" | "timeout_ms"));
    for (position, _) in extra.by_ref().take(MAX_EXTRA_DIAGNOSTICS) {
        diagnostics.push(format!(
            "arguments[field {}] [additionalProperties] unknown parameter.",
            position + 1
        ));
    }
    if extra.next().is_some() {
        diagnostics.push("Further unknown parameters were omitted.".into());
    }
    if diagnostics.is_empty() {
        timeout
    } else {
        diagnostics.push("WaitMailbox was not dispatched.".into());
        Err(diagnostics.join("\n"))
    }
}

fn timeout(value: Option<&Arg>) -> Result<Duration, String> {
    let integer = match value {
        Some(Arg::Integer(value)) => i128::from(*value),
        Some(Arg::Unsigned(value)) => i128::from(*value),
        None => return Err("arguments.timeout_ms [required] must be supplied.".into()),
        _ => return Err("arguments.timeout_ms [type] must be an integer in milliseconds.".into()),
    };
    if integer < i128::from(MIN_TIMEOUT) {
        return Err(format!(
            "arguments.timeout_ms [minimum] must be at least {MIN_TIMEOUT}."
        ));
    }
    if integer > i128::from(MAX_TIMEOUT) {
        return Err(format!(
            "arguments.timeout_ms [maximum] must be at most {MAX_TIMEOUT}."
        ));
    }
    Ok(Duration::from_millis(integer as u64))
}
