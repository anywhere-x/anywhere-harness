//! Main-agent model tool for committed child evidence (BL-20, BL-24..29).

mod cursor;
mod project;
mod redact;

use std::time::Duration;

use anywhere_engine_core::{SystemReminder, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{execution::{ApprovedToolAuthorization, ToolAuthorization, ToolCompletion}, model_http::ResponsesTool, run_state::EffectiveConfig};
use anywhere_engine_store::store::{ApprovalReviewer, ApprovedAction, StoreError,
    subagent_directory::{SUBAGENT_PROGRESS, subagent_budget as budget},
    subagent_status::{StatusError, StatusRead},
};
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

pub(crate) use cursor::Request;

pub(crate) const NAME: &str = "SubagentStatus";
const TITLE: &str = "Subagent Status";
/// The frozen display name (TL-04), read from the one built-in catalogue so the
/// approval card and the `tools` document can never disagree.
fn contract() -> &'static Value { &SUBAGENT_PROGRESS }

pub(crate) fn declaration(config: &EffectiveConfig, main: bool) -> Option<ResponsesTool> {
    (main && enabled(config)).then(|| ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        side_effect: false,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
        description: concat!(
            "Inspect a child: summary {\"agent_id\":\"c-example\"}, history {\"agent_id\":\"c-example\",\"view\":\"history\"}, ",
            "detail {\"agent_id\":\"c-example\",\"view\":\"item\",\"item_id\":\"card:42\"}. ",
            "Use real IDs, omit unused fields and copy next_cursor only to continue the same view."
        ).into(),
        parameters: contract()["inputs"]["status"].clone(),
    })
}

fn enabled(config: &EffectiveConfig) -> bool {
    crate::device_tools::tool_selected(config, NAME).unwrap_or(false)
}

pub(crate) fn request(
    config: &EffectiveConfig, call: &ToolCall, session: &str, parent: &str, main: bool,
) -> Result<Request, ToolAuthorization> {
    if !main {
        return Err(super::invalid("invalid_params", "Only the main agent can inspect its subagents."));
    }
    if !enabled(config) {
        return Err(super::permission::deny("tool_registry", None, "This tool is unavailable in the configured tool catalogue."));
    }
    Request::parse(call, session, parent).map_err(|view| super::invalid("invalid_params", &Error::Invalid.detail(view)))
}

pub(crate) fn permission(config: &EffectiveConfig, call: &ToolCall) -> ToolAuthorization {
    match judged(config, call) {
        Judged::Allowed(basis) => ToolAuthorization::Allow { basis },
        Judged::Pending(authorization) => authorization,
    }
}

/// The judgement of a status read before the `approval` timing is asked: either
/// the basis that allows it outright, or the authorization that is about to ask.
pub(crate) enum Judged {
    Allowed(Map<String, Value>),
    Pending(ToolAuthorization),
}

pub(crate) fn judged(config: &EffectiveConfig, call: &ToolCall) -> Judged {
    match super::permission::read_only_with_approval(config, NAME, |rule| ask(config, call, rule)) {
        Ok(basis) => Judged::Allowed(basis),
        Err(authorization) => Judged::Pending(authorization),
    }
}

/// HK-05: the allow authorization when the `approval` timing releases a status
/// read. The hook vouched for it; its records ride on the basis the read would
/// carry with no rule tightening it (the read-only declaration).
pub(crate) fn released(hook: Map<String, Value>) -> ToolAuthorization {
    let mut basis = Map::from_iter([("decision".into(), json!("allowed")), ("source".into(), json!("readonly"))]);
    for (key, value) in hook {
        basis.entry(key).or_insert(value);
    }
    ToolAuthorization::Allow { basis }
}

fn ask(config: &EffectiveConfig, call: &ToolCall, rule: usize) -> ToolAuthorization {
    let deny = |detail| super::permission::deny("rule", Some(rule), detail);
    let Some(permission) = config.value.get("permission") else { return deny("Missing effective permission."); };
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
    let Some(arguments) = argument_values(call) else { return super::invalid("invalid_params", usage("summary")); };
    let action = ApprovedAction {
        name: NAME.into(), title: TITLE.into(), arguments,
        resolved_paths: None, resolved_file: None, bash_execution: None, device_directories: None, mcp_execution: None,
    };
    let reason = permission["rules"][rule]["reason"].as_str().filter(|reason| !reason.is_empty())
        .unwrap_or("A permission rule requires approval to inspect this subagent.");
    let basis = Map::from_iter([
        ("source".into(), json!("rule")), ("decision".into(), json!("ask")),
        ("verdict".into(), json!("ask")), ("disposition".into(), json!(disposition)),
        ("rule_index".into(), json!(rule)), ("reason".into(), json!(reason)), ("in_sandbox".into(), json!(false)),
    ]);
    ToolAuthorization::Ask { action, basis, reviewer, timeout }
}

fn argument_values(call: &ToolCall) -> Option<Map<String, Value>> {
    call.arguments.iter().map(|(key, value)| match value {
        Arg::String(value) => Some((key.clone(), json!(value))),
        _ => None,
    }).collect()
}

pub(crate) fn approved(call: &ToolCall, action: &ApprovedAction) -> bool {
    action.name == NAME && action.title == TITLE && argument_values(call).as_ref() == Some(&action.arguments)
        && action.resolved_paths.is_none() && action.resolved_file.is_none()
        && action.device_directories.is_none() && action.mcp_execution.is_none()
}

pub(crate) fn deny_approved() -> ApprovedToolAuthorization {
    let message = Error::Agent.detail("summary");
    ApprovedToolAuthorization::Deny {
        basis: Map::from_iter([("source".into(), json!("subagent_scope")), ("code".into(), json!("agent_not_found"))]),
        reason: json!({"code":"agent_not_found","detail":message}).to_string(),
    }
}

pub(crate) fn preflight(result: Result<StatusRead, StatusError>, config: &EffectiveConfig, call: &ToolCall) -> ToolAuthorization {
    match result {
        Ok(StatusRead::Checked) => permission(config, call),
        Err(error) => {
            let error = Error::from(error);
            super::invalid(error.code(), &error.detail("summary"))
        }
        _ => super::invalid(Error::Storage.code(), &Error::Storage.detail("summary")),
    }
}

pub(crate) fn finish(
    config: &EffectiveConfig,
    call: &ToolCall,
    request: &Request,
    read: Result<StatusRead, StatusError>,
    batch: Option<(usize, usize)>,
    open: impl Fn(&Value) -> Option<Zeroizing<String>>,
) -> ToolCompletion {
    let limit = super::list::text_limit(config, budget("detail_json_chars"), batch);
    let result = match read {
        Ok(StatusRead::Page(page)) => project::response(&config.value, request, *page, limit, &open),
        Ok(StatusRead::Checked) => Err(Error::Storage),
        Err(StatusError::ItemNotFound) if request.segment.is_some() => Err(Error::Expired),
        Err(error) => Err(Error::from(error)),
    };
    match result {
        Ok(Some(text)) => ToolCompletion::SourceBounded(ToolMessage::new(call, text, ToolStatus::Completed)),
        Ok(None) => exhausted(call),
        Err(error) => failure(call, error, request.view, limit),
    }
}

pub(crate) fn unavailable(call: &ToolCall) -> ToolCompletion {
    failure(call, Error::Agent, "summary", budget("detail_json_chars"))
}

fn exhausted(call: &ToolCall) -> ToolCompletion {
    let mut message = ToolMessage::new(call, "", ToolStatus::Completed);
    message.system_reminders.push(SystemReminder {
        kind: "subagent_read_budget".into(),
        content: "Result budget exhausted. Retry the same arguments with fewer parallel calls. No read position advanced.".into(),
        payload: [("retry_arguments".into(), Arg::Object(call.arguments.clone()))].into(),
        ..SystemReminder::default()
    });
    ToolCompletion::SourceBounded(message)
}

fn usage(view: &str) -> &'static str {
    contract()["usage_hints"][view].as_str().expect("declared view usage")
}

#[derive(Clone, Copy)]
enum Error { Invalid, Agent, Run, Item, Expired, Storage, Format }

impl From<StatusError> for Error {
    fn from(error: StatusError) -> Self {
        match error {
            StatusError::RunNotFound => Self::Run,
            StatusError::ItemNotFound => Self::Item,
            StatusError::CursorExpired => Self::Expired,
            StatusError::Store(StoreError::Forbidden | StoreError::UnverifiedProduct | StoreError::AgentNotFound | StoreError::LeaseDenied) => Self::Agent,
            StatusError::Store(StoreError::UnsupportedJournalFormat) => Self::Format,
            StatusError::Store(_) => Self::Storage,
        }
    }
}

impl Error {
    fn code(self) -> &'static str {
        match self {
            Self::Invalid => "invalid_params", Self::Agent => "agent_not_found", Self::Run => "run_not_found",
            Self::Item => "item_not_found", Self::Expired => "cursor_expired", Self::Storage => "storage_corrupted",
            Self::Format => "history_format_unsupported",
        }
    }
    fn detail(self, view: &str) -> String {
        match self {
            Self::Invalid => format!("Invalid arguments. The tool was not dispatched. {}", usage(view)),
            Self::Agent => "Target is not an available child of the calling main agent.".into(),
            Self::Run => format!("Execution does not belong to the target. {}", usage(view)),
            Self::Item => format!("No readable record with that identity in the selected execution. {}", usage(view)),
            Self::Expired => format!("The history changed. Restart this read without the cursor. {}", usage(view)),
            Self::Storage => "The subagent’s history could not be verified. Do not rely on this result.".into(),
            Self::Format => "This version cannot read the subagent’s history.".into(),
        }
    }
}

fn failure(call: &ToolCall, error: Error, view: &str, limit: usize) -> ToolCompletion {
    let code = error.code();
    let detail = error.detail(view);
    let body = json!({"code":code,"detail":detail}).to_string();
    if body.chars().count() <= limit {
        return ToolCompletion::SourceBounded(ToolMessage::new(call, body, ToolStatus::Failed));
    }

    let compact = json!({"code":code}).to_string();
    let text = if compact.len() <= limit { compact } else { String::new() };
    let mut message = ToolMessage::new(call, text, ToolStatus::Failed);
    message.system_reminders.push(SystemReminder {
        kind: "subagent_read_error".into(),
        content: format!("{code}. {detail}"),
        payload: [
            ("code".into(), Arg::String(code.into())),
            ("detail".into(), Arg::String(detail)),
        ].into(),
        ..SystemReminder::default()
    });
    ToolCompletion::SourceBounded(message)
}

#[cfg(test)]
// @scenario subagent-observation-boundaries@9c038a97c6673171
#[test]
fn unsupported_history_has_one_model_facing_error_for_list_and_status() {
    let call = ToolCall::default();
    let ToolCompletion::Result(list) = super::list::failed(&call, StoreError::UnsupportedJournalFormat) else { panic!() };
    let error = Error::from(StatusError::Store(StoreError::UnsupportedJournalFormat));
    let ToolCompletion::SourceBounded(status) = failure(&call, error, "summary", 1024) else { panic!() };
    for result in [list, status] {
        let body: Value = serde_json::from_str(&result.content).unwrap();
        assert_eq!(body["code"], "history_format_unsupported");
        assert!(!result.content.contains("journal"));
        assert!(contract()["errors"].as_array().unwrap().contains(&body["code"]));
    }
}
