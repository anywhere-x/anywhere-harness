//! HK-03 / HK-05: bind the two decision-chain timings to one bound tool set.
//!
//! `BoundDeviceTools` owns the Run's identity and the agent role, so the request
//! bodies are built here; only the HTTP round and the aggregation live in
//! `pre_compact::decision_hooks`.
//!
use anywhere_engine_core::{PortError, PortFuture, ToolCall};
use anywhere_engine_runtime::{
    execution::{HookApplied, HookStates, PreToolConsult, PreToolOutcome, PreToolRequest, ToolPreparation, hook_denial_text},
    message_codec::encode_fields,
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::store::ApprovalReviewer;
use serde_json::{Map, Value, json};
use std::cell::RefCell;
use std::sync::Arc;

use super::{BoundDeviceTools, Failure};
use crate::pre_compact::decision_hooks::{self, Approval, PreTool, Round};
use anywhere_engine_runtime::execution::ToolAuthorization;

impl BoundDeviceTools<'_> {
    fn hook_scope(&self) -> [&str; 3] {
        [self.product_id, self.session_id, self.agent_id]
    }

    /// HK-03: consult `pre_tool` for one call before it is judged.
    pub(super) async fn consult_pre_tool(
        &self,
        request: &PreToolRequest<'_>,
    ) -> Result<Option<PreToolConsult>, PortError> {
        let Some(hooks) = self.decision_hooks.as_ref() else {
            return Ok(None);
        };
        let Some(configured) = request.config.value.get("hooks").and_then(Value::as_array) else {
            return Ok(None);
        };
        let handlers = decision_hooks::flat_handlers(configured, "pre_tool")?;
        if handlers.is_empty() {
            return Ok(None);
        }
        let point = json!([request.run.run_id, request.call.id]).to_string();
        let arguments = encode_fields(&request.call.arguments)?;
        let (arguments, truncated) = decision_hooks::clip(&Value::Object(arguments));
        let mut body = crate::pre_compact::flat_callback(
            request.run, "pre_tool", &point,
            json!({"tool_name":request.call.name, "call_id":request.call.id, "arguments":arguments}),
        );
        if truncated {
            body["truncated"] = json!(true);
        }
        let round = hooks.http.pre_tool(
            self.hook_scope(), hooks.secrets, &handlers, &body, request.hook_states,
        ).await?;
        Ok(round.map(|round| pre_tool_outcome(
            round, crate::pre_compact::hook_event_id(request.run, "pre_tool", &point),
        )))
    }

    /// HK-05: consult `approval` for a call whose disposition is about to ask.
    pub(super) async fn consult_approval(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        reason: &str,
        reviewer: ApprovalReviewer,
    ) -> Result<ApprovalAnswer, PortError> {
        let Some(hooks) = self.decision_hooks.as_ref() else {
            return Ok(ApprovalAnswer::Pass(None));
        };
        let Some(configured) = config.value.get("hooks").and_then(Value::as_array) else {
            return Ok(ApprovalAnswer::Pass(None));
        };
        let handlers = decision_hooks::flat_handlers(configured, "approval")?;
        if handlers.is_empty() {
            return Ok(ApprovalAnswer::Pass(None));
        }
        let run = RunIdentity {
            product_id: self.product_id.to_owned(),
            session_id: self.session_id.to_owned(),
            agent_id: self.agent_id.to_owned(),
            run_id: (hooks.bound_run)().ok_or("approval Hook has no bound Run")?,
        };
        let arguments = encode_fields(&call.arguments)?;
        let (arguments, arguments_truncated) = decision_hooks::clip(&Value::Object(arguments));
        let requested_reviewer = match reviewer {
            ApprovalReviewer::User => "human",
            ApprovalReviewer::Ai => "ai",
        };
        let (reason, reason_truncated) = decision_hooks::clip(&json!(reason));
        let point = json!([run.run_id, call.id]).to_string();
        let mut body = crate::pre_compact::flat_callback(&run, "approval", &point, json!({
            "tool_name":call.name, "call_id":call.id, "arguments":arguments,
            "reason":reason, "requested_reviewer":requested_reviewer,
        }));
        if arguments_truncated || reason_truncated {
            body["truncated"] = json!(true);
        }
        // The round owns the state for the whole call; an approval consultation
        // reads it through the shared handle: one reference-count bump, never
        // a copy of the state itself.
        let empty = HookStates::new();
        let shared = APPROVAL_ROUND.try_with(|round| Arc::clone(&round.hook_states)).ok();
        let hook_states = shared.as_deref().unwrap_or(&empty);
        let Some(round) = hooks.http.approval(
            self.hook_scope(), hooks.secrets, &handlers, &body, &hook_states,
        ).await?
        else {
            return Ok(ApprovalAnswer::Pass(None));
        };
        let Round { records, conclusion, applied } = round;
        let event_id = crate::pre_compact::hook_event_id(&run, "approval", &point);
        let _ = APPROVAL_ROUND.try_with(|round| {
            round.applied.borrow_mut().extend(adopted(applied, &event_id));
        });
        Ok(match conclusion {
            Approval::Deny { reason, failure } => ApprovalAnswer::Deny {
                text: hook_denial_text(&reason, failure.map(|failure| failure.as_str())),
                basis: decision_hooks::hook_basis(records, "deny", &reason),
            },
            Approval::Allow { reason } => {
                ApprovalAnswer::Allow(decision_hooks::hook_basis(records, "allow", &reason))
            }
            Approval::Pass => {
                ApprovalAnswer::Pass(Some(Map::from_iter([("hooks".into(), Value::Array(records))])))
            }
        })
    }
}

// Approval consultation is shared by several preparation paths. Scope its
// snapshot and drafts to this one call future, including when a tool batch
// prepares calls concurrently or the Runtime cancels an in-flight consultation.
struct ApprovalRound {
    hook_states: Arc<HookStates>,
    applied: RefCell<Vec<HookApplied>>,
}

tokio::task_local! {
    static APPROVAL_ROUND: ApprovalRound;
}

pub(super) async fn prepare_for_run_with_hooks(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    context: Option<&[anywhere_engine_core::Message]>,
    preparation: &ToolPreparation<'_>,
    hook_states: &HookStates,
) -> Result<(ToolAuthorization, Vec<HookApplied>), PortError> {
    use anywhere_engine_runtime::execution::RunTools;
    APPROVAL_ROUND.scope(ApprovalRound {
        hook_states: Arc::new(hook_states.clone()), applied: RefCell::new(Vec::new()),
    }, async {
        let authorization = bound.prepare_for_run(config, call, context, preparation).await?;
        let mut applied = APPROVAL_ROUND.with(|round| round.applied.take());
        if !matches!(authorization, ToolAuthorization::Allow { .. } | ToolAuthorization::Delivery { .. }) {
            applied.retain(|answer| answer.action != "allow");
        }
        Ok((authorization, applied))
    }).await
}

fn adopted(applied: Vec<decision_hooks::Applied>, event_id: &str) -> Vec<HookApplied> {
    use decision_hooks::AppliedEffect;
    applied.into_iter().map(|answer| HookApplied {
        hook_id: answer.by,
        event_id: event_id.to_owned(),
        action: match answer.effect {
            AppliedEffect::Pass => "pass",
            AppliedEffect::Rewrite => "rewrite",
            AppliedEffect::Deny => "deny",
            AppliedEffect::Allow => "allow",
        },
        state: answer.state,
        text: None,
    }).collect()
}

pub(super) fn pre_tool_port<'a>(
    bound: &'a BoundDeviceTools<'a>,
    request: PreToolRequest<'a>,
) -> PortFuture<'a, Result<Option<PreToolConsult>, PortError>> {
    Box::pin(async move { bound.consult_pre_tool(&request).await })
}

/// The effective arguments, as the wire shows them. The model port has already
/// refused arguments it cannot decode, so this is the call's own set.
fn pre_tool_outcome(round: Round<PreTool>, event_id: String) -> PreToolConsult {
    let Round { records, conclusion, applied } = round;
    let applied = adopted(applied, &event_id);
    let outcome = match conclusion {
        // HK-03 / PM-11: a handler's denial quotes its reason; a denial that came
        // from a failed callback quotes the failure instead.
        PreTool::Deny { reason, failure } => PreToolOutcome::Deny {
            text: hook_denial_text(&reason, failure.map(|failure| failure.as_str())),
            basis: decision_hooks::hook_basis(records, "deny", &reason),
        },
        PreTool::Continue { rewritten: None } => PreToolOutcome::Pass {
            basis: Map::from_iter([("hooks".into(), Value::Array(records))]),
        },
        // HK-04 / HK-08: the rewriter's identity rides with the rewritten call.
        PreTool::Continue { rewritten: Some((rewritten_by, arguments)) } => PreToolOutcome::Rewrite {
            arguments,
            rewritten_by: rewritten_by.clone(),
            event_id,
            basis: Map::from_iter([
                ("hooks".into(), Value::Array(records)),
                ("rewritten_by".into(), json!(rewritten_by)),
            ]),
        },
    };
    PreToolConsult { outcome, applied }
}

/// The answer of one `approval` consultation.
pub(super) enum ApprovalAnswer {
    /// HK-05: let it through without opening an approval or producing a card.
    Allow(Map<String, Value>),
    /// HK-05: refuse; nothing is dispatched and no approval opens.
    Deny { basis: Map<String, Value>, text: String },
    /// Nobody answered: the disposition table decides. Carries the records of
    /// the handlers that were asked, when any were (HK-08).
    Pass(Option<Map<String, Value>>),
}

impl BoundDeviceTools<'_> {
    /// HK-05: consult the product before opening the proposed approval.
    /// An allow releases the call, a deny refuses it, and a pass keeps the
    /// original approval and any callback records.
    pub(super) async fn settle_approval<F>(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        judged: Result<ToolAuthorization, Failure>,
        release: F,
    ) -> Result<ToolAuthorization, Failure>
    where
        F: FnOnce(Map<String, Value>) -> Result<ToolAuthorization, Failure>,
    {
        let Ok(ToolAuthorization::Ask { basis, reviewer, .. }) = &judged else {
            return judged;
        };
        let reason = basis.get("reason").and_then(Value::as_str).unwrap_or_default();
        let answer = match self.consult_approval(config, call, reason, *reviewer).await {
            Ok(answer) => answer,
            // A transport fault of the Runtime is not the product's answer; the
            // disposition decides as if nothing had been asked.
            Err(_) => ApprovalAnswer::Pass(None),
        };
        match answer {
            ApprovalAnswer::Allow(hook) => release(hook),
            ApprovalAnswer::Deny { basis, text } => {
                Ok(ToolAuthorization::Deny { basis, reason: text })
            }
            ApprovalAnswer::Pass(records) => match (records, judged) {
                (Some(records), Ok(ToolAuthorization::Ask { action, mut basis, reviewer, timeout })) => {
                    for (key, value) in records {
                        basis.entry(key).or_insert(value);
                    }
                    Ok(ToolAuthorization::Ask { action, basis, reviewer, timeout })
                }
                (_, judged) => judged,
            },
        }
    }

    /// HK-05 for the subagent orchestration tools, which return a bare authorization.
    pub(super) async fn settle_tool_approval<F>(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        judged: ToolAuthorization,
        release: F,
    ) -> ToolAuthorization
    where
        F: FnOnce(Map<String, Value>) -> ToolAuthorization,
    {
        let ToolAuthorization::Ask { basis, reviewer, .. } = &judged else {
            return judged;
        };
        let reason = basis.get("reason").and_then(Value::as_str).unwrap_or_default();
        let answer = match self.consult_approval(config, call, reason, *reviewer).await {
            Ok(answer) => answer,
            // A transport fault of the Runtime is not the product's answer.
            Err(_) => ApprovalAnswer::Pass(None),
        };
        match answer {
            ApprovalAnswer::Allow(hook) => release(hook),
            ApprovalAnswer::Deny { basis, text } => ToolAuthorization::Deny { basis, reason: text },
            ApprovalAnswer::Pass(records) => match (records, judged) {
                (Some(records), ToolAuthorization::Ask { action, mut basis, reviewer, timeout }) => {
                    for (key, value) in records {
                        basis.entry(key).or_insert(value);
                    }
                    ToolAuthorization::Ask { action, basis, reviewer, timeout }
                }
                (_, judged) => judged,
            },
        }
    }
}
