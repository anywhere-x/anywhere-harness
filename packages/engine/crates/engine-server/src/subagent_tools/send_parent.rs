//! BL-15 through BL-17. Commit progress to the caller's parent through the outbox.

use std::time::Duration;

use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{ApprovedToolAuthorization, ToolAuthorization},
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{
    ApprovalReviewer, ApprovedAction, ChildProgress, ToolDeliveryAction,
};
use serde_json::{Value, json};

use super::{Object, enabled, invalid, permission};

pub(crate) const NAME: &str = "SendParentMessage";
const TITLE: &str = "Notify Parent";

pub(crate) fn declaration(config: &EffectiveConfig, main: bool) -> Option<ResponsesTool> {
    (!main && enabled(config, NAME)).then(|| ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        description: "Send your parent an important finding while your work is in progress. Continue working after sending. Your final reply is delivered separately.".into(),
        side_effect: false,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
        parameters: json!({
            "type":"object",
            "properties":{
                "title":{"type":"string","minLength":1,"description":"Short, non-blank report title. Write it before the body."},
                "body":{"type":"string","description":"Progress report for your parent."},
                "wake":{"type":"boolean","default":false,"description":"Wake the parent so it can read the message."}
            },
            "required":["title","body"],
            "additionalProperties":false
        }),
    })
}

pub(crate) struct Arguments<'a> {
    title: &'a str,
    body: &'a str,
    wake: Option<bool>,
}

impl<'a> Arguments<'a> {
    pub(crate) fn parse(
        config: &EffectiveConfig,
        call: &'a ToolCall,
        confirmed_child: bool,
    ) -> Result<Self, ToolAuthorization> {
        if !confirmed_child {
            return Err(invalid(
                "invalid_params",
                "Only a subagent can notify its parent.",
            ));
        }
        if !enabled(config, NAME) {
            return Err(permission::deny(
                "tool_registry",
                None,
                "This tool is unavailable in the configured tool catalogue.",
            ));
        }
        if !call.argument_error.is_empty()
            || call
                .arguments
                .keys()
                .any(|key| !matches!(key.as_str(), "title" | "body" | "wake"))
        {
            return Err(invalid(
                "invalid_params",
                "Provide title, body, and optionally wake.",
            ));
        }
        let Some(Arg::String(title)) = call
            .arguments
            .get("title")
            .filter(|value| matches!(value, Arg::String(title) if !title.trim().is_empty()))
        else {
            return Err(invalid(
                "invalid_params",
                "title must be a non-blank string.",
            ));
        };
        let Some(Arg::String(body)) = call.arguments.get("body") else {
            return Err(invalid("invalid_params", "body must be a string."));
        };
        let wake = match call.arguments.get("wake") {
            Some(Arg::Bool(wake)) => Some(*wake),
            None => None,
            _ => return Err(invalid("invalid_params", "wake must be a boolean.")),
        };
        Ok(Self { title, body, wake })
    }

    pub(crate) fn approved_action(&self) -> ApprovedAction {
        let mut arguments = Object::from_iter([
            ("title".into(), json!(self.title)),
            ("body".into(), json!(self.body)),
        ]);
        if let Some(wake) = self.wake {
            arguments.insert("wake".into(), json!(wake));
        }
        ApprovedAction {
            name: NAME.into(),
            title: TITLE.into(),
            arguments,
            resolved_paths: None,
            resolved_file: None,
            bash_execution: None,
            device_directories: None,
            mcp_execution: None,
        }
    }

    pub(crate) fn delivery(&self, call: &ToolCall) -> (ToolDeliveryAction, ToolMessage) {
        let action = ToolDeliveryAction::SubagentMessage(ChildProgress {
            title: self.title.into(),
            body: self.body.into(),
            wake: self.wake.unwrap_or(false),
        });
        let result = ToolMessage::new(
            call,
            json!({"status":"sent"}).to_string(),
            ToolStatus::Completed,
        );
        (action, result)
    }

    pub(crate) fn authorize(&self, call: &ToolCall, basis: Object) -> ToolAuthorization {
        let (action, result) = self.delivery(call);
        ToolAuthorization::Delivery {
            action,
            result,
            basis,
        }
    }
}

pub(crate) fn judge(config: &EffectiveConfig, args: &Arguments<'_>) -> ToolAuthorization {
    match permission::read_only_for_role(config, NAME, "subagent", |rule| ask(config, args, rule)) {
        Ok(basis) => ToolAuthorization::Allow { basis },
        Err(rejection) => rejection,
    }
}

fn ask(config: &EffectiveConfig, args: &Arguments<'_>, rule: usize) -> ToolAuthorization {
    let deny = |detail| permission::deny("rule", Some(rule), detail);
    let permission = &config.value["permission"];
    let (reviewer, timeout, disposition) = match (
        permission["attitude"].as_str(),
        permission["presence"].as_str(),
    ) {
        (Some("ai_review"), _) => {
            let Some(timeout) = permission["reviewer"]["timeout_s"]
                .as_f64()
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                .filter(|timeout| !timeout.is_zero())
            else {
                return deny("The AI reviewer has no valid deadline.");
            };
            (ApprovalReviewer::Ai, timeout, "ai_review")
        }
        (_, Some("attended")) => (ApprovalReviewer::User, Duration::from_secs(600), "ask"),
        _ => return deny("Human approval is required and no approver is available."),
    };
    let reason = permission["rules"][rule]["reason"]
        .as_str()
        .filter(|reason| !reason.is_empty())
        .unwrap_or("A permission rule requires approval to notify the parent.");
    let basis = Object::from_iter([
        ("source".into(), json!("rule")),
        ("decision".into(), json!("ask")),
        ("verdict".into(), json!("ask")),
        ("disposition".into(), json!(disposition)),
        ("rule_index".into(), json!(rule)),
        ("reason".into(), json!(reason)),
        ("in_sandbox".into(), json!(false)),
    ]);
    ToolAuthorization::Ask {
        action: args.approved_action(),
        basis,
        reviewer,
        timeout,
    }
}

pub(crate) fn deny_approved() -> ApprovedToolAuthorization {
    let reason = "The approved report no longer matches an authorized action.";
    ApprovedToolAuthorization::Deny {
        basis: Object::from_iter([
            ("source".into(), Value::from("approval")),
            ("decision".into(), Value::from("denied")),
            ("reason".into(), Value::from(reason)),
        ]),
        reason: reason.into(),
    }
}
