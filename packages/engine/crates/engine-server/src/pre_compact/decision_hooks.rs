//! HK-03 / HK-05: the two decision-chain timings, `pre_tool` and `approval`.
//!
//! Both are synchronous HTTP callbacks on the critical path of one tool call.
//! Each configured handler for the timing is called once and concurrently.
//! Answers are aggregated in declaration order. A failed callback takes its
//! declared `on_failure` action (HK-06). Its verdict and any failure reason
//! are recorded in the call's basis (HK-08).
//!
//! The HTTP transport, timeout, reply bound and per-handler diagnostics are the
//! ones every synchronous timing already uses (`super::PreCompactHttp`), so a
//! broken guard hook is counted and reported like a broken `stop` hook (HK-06).
//!
//! HK-15: each handler may declare its own cross-round state. Its `state_reads`
//! select the committed fields its request carries under a top-level `state`;
//! its answer may carry a top-level `state` that replaces or clears that state
//! once validated against `state_writes`. The merge rules below decide whose
//! answer survives: a `pass` and an adopted answer keep their own state update,
//! an answer the merge supersedes keeps none.

use anywhere_engine_core::PortError;
use anywhere_engine_runtime::execution::PreCompactFailureKind as Failure;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

use super::{MAX_INJECTION_CHARS, PreCompactHttp, Timing};
use crate::secrets::SecretCodec;

/// HK-01 / HK-06: the declared failure action for a decision Hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DecisionFailure {
    Deny,
    Pass,
}

impl DecisionFailure {
    fn as_str(self) -> &'static str {
        match self {
            Self::Deny => "deny",
            Self::Pass => "pass",
        }
    }
}

/// One handler of the `pre_tool` or `approval` timing: the synchronous handler
/// shape with the decision-chain `on_failure` set.
pub(crate) struct DecisionHandler {
    id: String,
    http: super::FlatHookHttp,
    timeout_s: f64,
    on_failure: DecisionFailure,
    /// HK-15: the committed fields this handler reads back, by source id (its
    /// own), and the fields it may write.
    state_reads: Option<BTreeMap<String, Vec<String>>>,
    state_writes: Option<Vec<String>>,
}

impl DecisionHandler {
    /// The shared transport's view of this handler. `on_failure` is the neutral
    /// value because the decision timings apply their own policy; the state
    /// declaration travels as declared, since the projection and the write
    /// check are the same for every synchronous timing.
    fn as_sync(&self) -> super::Handler {
        super::Handler {
            id: self.id.clone(),
            http: self.http.clone(),
            timeout_s: self.timeout_s,
            on_failure: super::OnFailure::Pass,
            state_reads: self.state_reads.clone(),
            state_writes: self.state_writes.clone(),
        }
    }
}

pub(crate) fn flat_handlers(hooks: &[Value], event: &str) -> Result<Vec<DecisionHandler>, &'static str> {
    hooks.iter().filter(|hook| {
        hook.get("event").and_then(Value::as_str) == Some(event)
            && hook.get("mode").and_then(Value::as_str) == Some("sync")
    }).map(|hook| {
        let hook = super::FlatHook::deserialize(hook).map_err(|_| "invalid flat decision hook")?;
        let on_failure = match hook.on_failure {
            Some(super::FlatFailure::Deny) => DecisionFailure::Deny,
            Some(super::FlatFailure::Pass) => DecisionFailure::Pass,
            _ => return Err("invalid flat decision hook failure action"),
        };
        let handler = DecisionHandler {
            id: hook.id,
            http: hook.http,
            timeout_s: hook.timeout_s.ok_or("missing flat decision hook timeout")?,
            on_failure,
            state_reads: hook.state_reads,
            state_writes: hook.state_writes,
        };
        // HK-15: a handler reads only its own state. Admission already refuses
        // anything else; `as_sync` restates it at construction.
        handler.as_sync().assert_state_declaration();
        Ok(handler)
    }).collect()
}

/// Shorten every string in an outbound copy to the declared limit. Exactly the
/// limit is not shortened; structure and non-string values are kept as they are.
pub(crate) fn clip(value: &Value) -> (Value, bool) {
    match value {
        Value::String(text) => match text.char_indices().nth(MAX_INJECTION_CHARS) {
            Some((limit, _)) => (Value::String(text[..limit].to_owned()), true),
            None => (value.clone(), false),
        },
        Value::Array(items) => {
            let mut clipped = false;
            let items = items
                .iter()
                .map(|item| {
                    let (item, item_clipped) = clip(item);
                    clipped |= item_clipped;
                    item
                })
                .collect();
            (Value::Array(items), clipped)
        }
        Value::Object(fields) => {
            let mut clipped = false;
            let fields = fields
                .iter()
                .map(|(key, item)| {
                    let (item, item_clipped) = clip(item);
                    clipped |= item_clipped;
                    (key.clone(), item)
                })
                .collect();
            (Value::Object(fields), clipped)
        }
        other => (other.clone(), false),
    }
}

/// One handler's answer as the basis records it (HK-08): who, what was decided,
/// the handler's own reason, and why a failed callback failed.
fn record(handler: &DecisionHandler, decision: &str, reason: Option<&str>, failure: Option<Failure>) -> Value {
    let mut record = Map::from_iter([
        ("id".into(), json!(handler.id)),
        ("decision".into(), json!(decision)),
    ]);
    if let Some(reason) = reason.filter(|reason| !reason.is_empty()) {
        record.insert("reason".into(), json!(reason));
    }
    if let Some(failure) = failure {
        record.insert("failure".into(), json!(failure.as_str()));
    }
    Value::Object(record)
}

/// The records of one consultation, and the conclusion they resolve to.
pub(crate) struct Round<T> {
    /// `responder: hook` plus every handler's record, whatever the conclusion.
    pub(crate) records: Vec<Value>,
    pub(crate) conclusion: T,
    /// HK-15: the answers whose state update the merge adopted, in handler
    /// declaration order. Only an answer the merge kept appears here; a
    /// superseded one keeps none, and an answer with no state update produces
    /// no row and is absent. The Runtime commits each as a `hook.applied` row
    /// beside the effect it was adopted with.
    pub(crate) applied: Vec<Applied>,
}

/// HK-15: one adopted answer of a decision round that carries a state update,
/// as the aggregation decided it. `state` is the handler's whole replacement (an
/// object) or an explicit clear (`null`), already validated against the
/// handler's `state_writes`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Applied {
    pub(crate) by: String,
    pub(crate) effect: AppliedEffect,
    pub(crate) state: Value,
}

/// HK-15: the effect an adopted state update rides in with, as the Journal's
/// `hook.applied` names the action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppliedEffect {
    Pass,
    Deny,
    Rewrite,
    Allow,
}

/// The resolved `pre_tool` conclusion (HK-03).
pub(crate) enum PreTool {
    /// Any handler denied, or a failed handler declared deny.
    Deny { reason: String, failure: Option<Failure> },
    /// The agreed rewrite and its first declaring handler, if any.
    Continue { rewritten: Option<(String, Map<String, Value>)> },
}

/// The resolved `approval` conclusion (HK-05).
pub(crate) enum Approval {
    Deny { reason: String, failure: Option<Failure> },
    Allow { reason: String },
    /// Every asked handler passed: the disposition table decides.
    Pass,
}

/// One handler's answer as the aggregation sees it. `state` is the answer's
/// top-level `state` after the write check: `Some(object)` replaces, `Some(null)`
/// clears, `None` keeps the committed state.
enum Answer<T> {
    Ok(T, Option<Value>),
    Failed(Failure),
}

#[derive(Debug)]
enum PreToolAnswer {
    Deny(String),
    Rewrite(Map<String, Value>),
    Pass,
}

#[derive(Debug)]
enum ApprovalAnswer {
    Allow(String),
    Deny(String),
    Pass,
}

impl PreCompactHttp {
    /// Ask each handler once, concurrently, and fold the answers in
    /// declaration order. `aggregate` never sees which reply arrived first.
    async fn round<T, A>(
        &self,
        scope: [&str; 3],
        secrets: &SecretCodec,
        handlers: &[DecisionHandler],
        body: &Value,
        hook_states: &super::HookStates,
        timing: Timing,
        parse: fn(&[u8]) -> Result<super::HookReply<A>, Failure>,
        aggregate: fn(Vec<Answer<A>>, &[DecisionHandler]) -> (Vec<Value>, T, Vec<Applied>),
    ) -> Result<Round<T>, PortError> {
        // One owned sync view per handler: the shared transport borrows it across
        // the whole round. Aggregation still reads the decision handlers, whose
        // `on_failure` and id the basis records.
        let sync: Vec<super::Handler> = handlers.iter().map(DecisionHandler::as_sync).collect();
        // HK-15: each handler sees only the fields it declared, so the outbound
        // body is a per-handler copy of the shared one.
        let bodies: Vec<Value> = sync.iter().map(|handler| {
            super::with_hook_state(body, super::project_hook_state(handler, hook_states))
        }).collect();
        let replies = join_all(sync.iter().zip(&bodies).map(|(handler, body)| {
            // HK-15: the state write check runs inside the callback, so a refused
            // `state` is one more way this answer is invalid — counted in the
            // handler's diagnostics (HK-06) and resolved by its declared failure
            // action — and the committed state stands.
            self.consult_handler_with(
                scope, timing, secrets, handler, body, parse,
                Self::admit_hook_state(handler, hook_states),
            )
        }))
        .await
        .into_iter()
        .map(|reply| match reply {
            Ok((answer, state)) => Answer::Ok(answer, state),
            Err(failure) => Answer::Failed(failure),
        })
        .collect();
        let (records, conclusion, applied) = aggregate(replies, handlers);
        Ok(Round { records, conclusion, applied })
    }

    /// HK-03: consult `pre_tool`. `None` when the product configured no handlers for this event.
    pub(crate) async fn pre_tool(
        &self,
        scope: [&str; 3],
        secrets: &SecretCodec,
        handlers: &[DecisionHandler],
        body: &Value,
        hook_states: &super::HookStates,
    ) -> Result<Option<Round<PreTool>>, PortError> {
        if handlers.is_empty() {
            return Ok(None);
        }
        self.round(scope, secrets, handlers, body, hook_states, Timing::PreTool, parse_pre_tool, aggregate_pre_tool)
            .await
            .map(Some)
    }

    /// HK-05: consult `approval`. `None` when the product configured no handlers for this event.
    pub(crate) async fn approval(
        &self,
        scope: [&str; 3],
        secrets: &SecretCodec,
        handlers: &[DecisionHandler],
        body: &Value,
        hook_states: &super::HookStates,
    ) -> Result<Option<Round<Approval>>, PortError> {
        if handlers.is_empty() {
            return Ok(None);
        }
        self.round(scope, secrets, handlers, body, hook_states, Timing::Approval, parse_approval, aggregate_approval)
            .await
            .map(Some)
    }
}

/// The basis fields a hook conclusion adds to the call's own basis: who
/// answered, and every handler's record (HK-08). The caller's account of the
/// judgement stays in place; these only describe the hook round.
pub(crate) fn hook_basis(records: Vec<Value>, disposition: &str, reason: &str) -> Map<String, Value> {
    Map::from_iter([
        ("responder".into(), json!("hook")),
        ("source".into(), json!("hook")),
        ("disposition".into(), json!(disposition)),
        ("reason".into(), json!(reason)),
        ("hooks".into(), Value::Array(records)),
    ])
}

/// HK-15: the top-level `state` of a decision answer: omitted, `null` or an
/// object, on the same path for every action. Any other type is an invalid
/// response.
fn optional_hook_state<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    super::optional_hook_state(deserializer)
}

fn parse_pre_tool(body: &[u8]) -> Result<super::HookReply<PreToolAnswer>, Failure> {
    #[derive(Deserialize)]
    #[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
    enum Reply {
        Pass {
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Deny {
            reason: String,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Rewrite {
            arguments: Map<String, Value>,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
    }
    match serde_json::from_slice(body).map_err(|_| Failure::InvalidResponse)? {
        Reply::Pass { state } => Ok(super::HookReply { answer: PreToolAnswer::Pass, state }),
        Reply::Deny { reason, state } if !reason.trim().is_empty() => {
            Ok(super::HookReply { answer: PreToolAnswer::Deny(reason), state })
        }
        Reply::Deny { .. } => Err(Failure::InvalidResponse),
        Reply::Rewrite { arguments, state } => {
            Ok(super::HookReply { answer: PreToolAnswer::Rewrite(arguments), state })
        }
    }
}

fn parse_approval(body: &[u8]) -> Result<super::HookReply<ApprovalAnswer>, Failure> {
    #[derive(Deserialize)]
    #[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
    enum Reply {
        Pass {
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Allow {
            #[serde(default, deserialize_with = "super::provided_hook_field")]
            reason: Option<String>,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Deny {
            reason: String,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
    }
    match serde_json::from_slice(body).map_err(|_| Failure::InvalidResponse)? {
        Reply::Pass { state } => Ok(super::HookReply { answer: ApprovalAnswer::Pass, state }),
        Reply::Allow { reason, state } if reason.as_ref().is_none_or(|text| !text.trim().is_empty()) => {
            Ok(super::HookReply { answer: ApprovalAnswer::Allow(reason.unwrap_or_default()), state })
        }
        Reply::Deny { reason, state } if !reason.trim().is_empty() => {
            Ok(super::HookReply { answer: ApprovalAnswer::Deny(reason), state })
        }
        _ => Err(Failure::InvalidResponse),
    }
}

/// HK-03 / HK-15. One answer's state update is adopted exactly when the merge
/// adopts that answer's effect, with one exception the contract states outright:
/// a `pass` keeps its own state update whatever the conclusion, because nothing
/// supersedes a pass — it never claimed an effect. An answer the merge rules set
/// aside (a later `deny`, a `rewrite` that a denial or a conflict voided, a
/// second identical `rewrite`) keeps none.
fn aggregate_pre_tool(
    replies: Vec<Answer<PreToolAnswer>>,
    handlers: &[DecisionHandler],
) -> (Vec<Value>, PreTool, Vec<Applied>) {
    let mut records = Vec::with_capacity(handlers.len());
    let mut applied: Vec<Applied> = Vec::new();
    let mut deny: Option<(String, Option<Failure>)> = None;
    let mut rewritten: Option<(String, Map<String, Value>)> = None;
    let mut conflicting_rewrites = false;
    for (handler, reply) in handlers.iter().zip(replies) {
        match reply {
            Answer::Ok(PreToolAnswer::Deny(reason), state) => {
                records.push(record(handler, "deny", Some(&reason), None));
                // HK-03: the first denial in declaration order is the one quoted.
                if deny.is_none() {
                    deny = Some((reason, None));
                    // A later denial is superseded by this one and keeps no state.
                    adopt(&mut applied, handler, AppliedEffect::Deny, state);
                }
            }
            Answer::Ok(PreToolAnswer::Rewrite(arguments), state) => {
                records.push(record(handler, "rewrite", None, None));
                match &rewritten {
                    // Identical arguments are adopted once: the first rewriter's.
                    Some((_, earlier)) => conflicting_rewrites |= earlier != &arguments,
                    None => {
                        adopt(&mut applied, handler, AppliedEffect::Rewrite, state);
                        rewritten = Some((handler.id.clone(), arguments));
                    }
                }
            }
            Answer::Ok(PreToolAnswer::Pass, state) => {
                records.push(record(handler, "pass", None, None));
                // HK-15: a pass is never superseded.
                adopt(&mut applied, handler, AppliedEffect::Pass, state);
            }
            Answer::Failed(failure) => {
                records.push(record(handler, handler.on_failure.as_str(), None, Some(failure)));
                if handler.on_failure == DecisionFailure::Deny {
                    deny.get_or_insert((String::new(), Some(failure)));
                }
            }
        }
    }
    let conclusion = match deny {
        Some((reason, failure)) => PreTool::Deny { reason, failure },
        None if conflicting_rewrites => PreTool::Deny {
            reason: "The pre-tool hooks returned conflicting argument rewrites.".into(),
            failure: None,
        },
        None => PreTool::Continue { rewritten },
    };
    // HK-15: the first rewriter's state was adopted provisionally; a denial or a
    // conflict sets that rewrite aside, and its state update with it.
    if matches!(conclusion, PreTool::Deny { .. }) {
        applied.retain(|applied| applied.effect != AppliedEffect::Rewrite);
    }
    (records, conclusion, applied)
}

/// HK-05 / HK-15, under the same rule as `aggregate_pre_tool`: the first `deny`
/// — else the first `allow` — is the answer whose effect and state are adopted;
/// the later ones of that kind keep none. A `pass` always keeps its own.
fn aggregate_approval(
    replies: Vec<Answer<ApprovalAnswer>>,
    handlers: &[DecisionHandler],
) -> (Vec<Value>, Approval, Vec<Applied>) {
    let mut records = Vec::with_capacity(handlers.len());
    let mut applied: Vec<Applied> = Vec::new();
    let mut deny: Option<(String, Option<Failure>)> = None;
    let mut allow: Option<String> = None;
    for (handler, reply) in handlers.iter().zip(replies) {
        match reply {
            Answer::Ok(ApprovalAnswer::Deny(reason), state) => {
                records.push(record(handler, "deny", Some(&reason), None));
                if deny.is_none() {
                    deny = Some((reason, None));
                    // A later denial is superseded by this one and keeps no state.
                    adopt(&mut applied, handler, AppliedEffect::Deny, state);
                }
            }
            Answer::Ok(ApprovalAnswer::Allow(reason), state) => {
                records.push(record(handler, "allow", Some(&reason), None));
                if allow.is_none() {
                    allow = Some(reason);
                    adopt(&mut applied, handler, AppliedEffect::Allow, state);
                }
            }
            Answer::Ok(ApprovalAnswer::Pass, state) => {
                records.push(record(handler, "pass", None, None));
                // HK-15: a pass is never superseded.
                adopt(&mut applied, handler, AppliedEffect::Pass, state);
            }
            Answer::Failed(failure) => {
                records.push(record(handler, handler.on_failure.as_str(), None, Some(failure)));
                if handler.on_failure == DecisionFailure::Deny {
                    deny.get_or_insert((String::new(), Some(failure)));
                }
            }
        }
    }
    let conclusion = match (deny, allow) {
        // HK-05: any denial wins, including one that came from a failed call.
        (Some((reason, failure)), _) => Approval::Deny { reason, failure },
        (None, Some(reason)) => Approval::Allow { reason },
        (None, None) => Approval::Pass,
    };
    // HK-15: a denial voids the allow it beat, state update included.
    if matches!(conclusion, Approval::Deny { .. }) {
        applied.retain(|applied| applied.effect != AppliedEffect::Allow);
    }
    (records, conclusion, applied)
}

/// HK-15: one adopted answer's state update, in handler declaration order. An
/// answer with no update produces no row and is not recorded.
fn adopt(applied: &mut Vec<Applied>, handler: &DecisionHandler, effect: AppliedEffect, state: Option<Value>) {
    if let Some(state) = state {
        applied.push(Applied { by: handler.id.clone(), effect, state });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handler(id: &str, on_failure: DecisionFailure) -> DecisionHandler {
        let config = [json!({
            "id": id, "url": "http://127.0.0.1/hook", "event": "pre_tool", "mode": "sync",
            "timeout_s": 1, "on_failure": on_failure.as_str(),
        })];
        flat_handlers(&config, "pre_tool").unwrap().pop().unwrap()
    }

    /// A `pre_tool` handler that declares `state_writes` (and so may return a
    /// state update) without reading anything back.
    fn stateful(id: &str, on_failure: DecisionFailure) -> DecisionHandler {
        let config = [json!({
            "id": id, "url": "http://127.0.0.1/hook", "event": "pre_tool", "mode": "sync",
            "timeout_s": 1, "on_failure": on_failure.as_str(), "state_writes": ["count"],
        })];
        flat_handlers(&config, "pre_tool").unwrap().pop().unwrap()
    }

    fn handlers_with_state() -> Vec<DecisionHandler> {
        vec![stateful("a", DecisionFailure::Pass), stateful("b", DecisionFailure::Pass)]
    }

    fn handlers() -> Vec<DecisionHandler> {
        vec![handler("a", DecisionFailure::Pass), handler("b", DecisionFailure::Pass)]
    }

    // @proves HK-03
    #[test]
    fn a_deny_beats_a_rewrite_whatever_the_arrival_order() {
        let handlers = handlers();
        let (records, conclusion, _) = aggregate_pre_tool(
            vec![
                Answer::Ok(PreToolAnswer::Rewrite(Map::from_iter([("note".into(), json!("changed"))])), None),
                Answer::Ok(PreToolAnswer::Deny("the hook denied".into()), None),
            ],
            &handlers,
        );
        assert_eq!(records[1]["decision"], "deny");
        assert!(matches!(conclusion, PreTool::Deny { ref reason, failure: None } if reason == "the hook denied"));
    }

    // @proves HK-03 HK-08
    #[test]
    fn flat_hooks_deny_conflicting_rewrites_and_adopt_identical_arguments() {
        let handlers = handlers();
        let rewrite = |note| Answer::Ok(PreToolAnswer::Rewrite(Map::from_iter([("note".into(), json!(note))])), None);
        let (_, conclusion, _) =
            aggregate_pre_tool(vec![rewrite("from-a"), rewrite("from-b")], &handlers);
        assert!(matches!(conclusion, PreTool::Deny { failure: None, .. }));
        let (_, conclusion, _) =
            aggregate_pre_tool(vec![rewrite("same"), rewrite("same")], &handlers);
        let PreTool::Continue { rewritten: Some((by, arguments)) } = conclusion else {
            panic!("matching rewrites must be adopted");
        };
        assert_eq!(by, "a");
        assert_eq!(arguments["note"], "same");
    }

    // @proves HK-01 HK-06 HK-08
    #[test]
    fn a_failed_callback_takes_the_declared_on_failure_and_keeps_the_reason() {
        let handlers = vec![handler("declared-pass", DecisionFailure::Pass), handler("declared-deny", DecisionFailure::Deny)];
        let (records, conclusion, _) = aggregate_pre_tool(
            vec![Answer::Failed(Failure::Timeout), Answer::Failed(Failure::Unreachable)],
            &handlers,
        );
        assert_eq!(records[0], json!({"id":"declared-pass","decision":"pass","failure":"timeout"}));
        assert_eq!(records[1], json!({"id":"declared-deny","decision":"deny","failure":"unreachable"}));
        assert!(matches!(conclusion, PreTool::Deny { failure: Some(Failure::Unreachable), .. }));
    }

    // @proves HK-05
    #[test]
    fn approval_deny_beats_allow_and_all_pass_follows_the_table() {
        let handlers = handlers();
        let (_, conclusion, _) = aggregate_approval(
            vec![Answer::Ok(ApprovalAnswer::Allow("fine".into()), None), Answer::Ok(ApprovalAnswer::Deny("not allowed".into()), None)],
            &handlers,
        );
        assert!(matches!(conclusion, Approval::Deny { ref reason, .. } if reason == "not allowed"));
        let (_, conclusion, _) = aggregate_approval(
            vec![Answer::Ok(ApprovalAnswer::Allow("fine".into()), None), Answer::Ok(ApprovalAnswer::Pass, None)],
            &handlers,
        );
        assert!(matches!(conclusion, Approval::Allow { ref reason } if reason == "fine"));
        let (_, conclusion, _) = aggregate_approval(
            vec![Answer::Ok(ApprovalAnswer::Pass, None), Answer::Ok(ApprovalAnswer::Pass, None)],
            &handlers,
        );
        assert_eq!(matches!(conclusion, Approval::Pass), true);
    }

    // @proves HK-02
    #[test]
    fn outbound_text_clipping_preserves_the_argument_shape() {
        let arguments = Map::from_iter([
            ("note".into(), json!("x".repeat(8001))),
            ("nested".into(), json!({"items": ["y".repeat(8000), 2, false, Value::Null, {"body": "z".repeat(16000)}],
                "truncated": false})),
        ]);
        let (clipped, truncated) = clip(&Value::Object(arguments.clone()));
        assert_eq!(clipped["note"].as_str().unwrap().chars().count(), 8000);
        let items = clipped["nested"]["items"].as_array().unwrap();
        assert_eq!(items[0].as_str().unwrap().chars().count(), 8000);
        assert_eq!(items[1], json!(2));
        assert_eq!(items[2], json!(false));
        assert_eq!(items[3], Value::Null);
        assert_eq!(items[4]["body"].as_str().unwrap().chars().count(), 8000);
        // No marker is pushed into the application's own structure.
        assert_eq!(clipped["nested"]["truncated"], json!(false));
        assert!(truncated);
        // The fact itself is untouched.
        assert_eq!(arguments["note"].as_str().unwrap().chars().count(), 8001);
        // Exactly the limit is not shortened and adds no flag.
        let exact = Map::from_iter([("note".into(), json!("x".repeat(8000)))]);
        let (clipped, truncated) = clip(&Value::Object(exact));
        assert_eq!(clipped["note"].as_str().unwrap().chars().count(), 8000);
        assert!(!truncated);
    }

    // @proves HK-02 HK-04
    #[test]
    fn an_invalid_answer_is_a_failure_so_the_declared_policy_applies() {
        assert_eq!(parse_pre_tool(br#"{"action":"deny"}"#).unwrap_err(), Failure::InvalidResponse);
        assert_eq!(parse_pre_tool(br#"{"action":"rewrite","arguments":[]}"#).unwrap_err(), Failure::InvalidResponse);
        assert_eq!(parse_pre_tool(br#"{"action":"allow"}"#).unwrap_err(), Failure::InvalidResponse);
        assert_eq!(parse_pre_tool(b"not json").unwrap_err(), Failure::InvalidResponse);
        assert_eq!(parse_approval(br#"{"action":"rewrite","arguments":{}}"#).unwrap_err(), Failure::InvalidResponse);
        assert_eq!(parse_approval(br#"{"action":"deny","reason":""}"#).unwrap_err(), Failure::InvalidResponse);
        assert!(matches!(parse_approval(br#"{"action":"allow"}"#).unwrap().answer, ApprovalAnswer::Allow(_)));
        assert!(matches!(parse_pre_tool(br#"{"action":"pass"}"#).unwrap().answer, PreToolAnswer::Pass));
    }

    // @proves HK-15 HK-02
    #[test]
    fn every_action_parses_a_top_level_state_on_the_same_path() {
        // Omitted, `null` and an object are the three declared shapes; an
        // answer without `state` is the omitted case of the same path.
        let bare = parse_pre_tool(br#"{"action":"pass"}"#).unwrap();
        assert!(matches!(bare.answer, PreToolAnswer::Pass));
        assert_eq!(bare.state, None);
        let cleared = parse_pre_tool(br#"{"action":"pass","state":null}"#).unwrap();
        assert!(matches!(cleared.answer, PreToolAnswer::Pass));
        assert_eq!(cleared.state, Some(Value::Null));
        let rewrite = parse_pre_tool(br#"{"action":"rewrite","arguments":{"path":"a"},"state":{"count":1}}"#).unwrap();
        assert_eq!(rewrite.state, Some(json!({"count": 1})));
        assert!(matches!(rewrite.answer, PreToolAnswer::Rewrite(_)));
        let deny = parse_pre_tool(br#"{"action":"deny","reason":"no","state":{"count":2}}"#).unwrap();
        assert_eq!(deny.state, Some(json!({"count": 2})));
        assert!(matches!(deny.answer, PreToolAnswer::Deny(_)));
        for body in [
            r#"{"action":"pass","state":{"asked":1}}"#,
            r#"{"action":"allow","state":null}"#,
            r#"{"action":"allow","reason":"fine","state":{"asked":1}}"#,
            r#"{"action":"deny","reason":"no","state":{"asked":2}}"#,
        ] {
            assert!(parse_approval(body.as_bytes()).is_ok(), "{body}");
        }
        assert_eq!(parse_approval(br#"{"action":"pass","state":null}"#).unwrap().state, Some(Value::Null));
        // Any other type of `state` is an invalid response, on every action.
        for value in [r#""text""#, "7", "[1]", "true"] {
            for body in [
                format!(r#"{{"action":"pass","state":{value}}}"#),
                format!(r#"{{"action":"deny","reason":"no","state":{value}}}"#),
                format!(r#"{{"action":"rewrite","arguments":{{}},"state":{value}}}"#),
            ] {
                assert_eq!(parse_pre_tool(body.as_bytes()).unwrap_err(), Failure::InvalidResponse, "{body}");
            }
            for body in [
                format!(r#"{{"action":"pass","state":{value}}}"#),
                format!(r#"{{"action":"allow","state":{value}}}"#),
                format!(r#"{{"action":"deny","reason":"no","state":{value}}}"#),
            ] {
                assert_eq!(parse_approval(body.as_bytes()).unwrap_err(), Failure::InvalidResponse, "{body}");
            }
        }
        // A field outside the contract is still refused.
        assert_eq!(parse_pre_tool(br#"{"action":"pass","states":{}}"#).unwrap_err(), Failure::InvalidResponse);
    }

    // @proves HK-15
    #[test]
    fn the_request_projects_only_the_declared_reads_of_the_handler_itself() {
        let handlers = [
            json!({"id":"tracker", "url":"http://127.0.0.1/hook", "event":"pre_tool", "mode":"sync",
                "timeout_s":1, "on_failure":"pass",
                "state_reads":{"tracker":["project_revision"]}, "state_writes":["project_revision"]}),
        ];
        let tracker = &flat_handlers(&handlers, "pre_tool").unwrap()[0];
        let sync = tracker.as_sync();
        let states: super::super::HookStates = [
            ("tracker".to_owned(), json!({"project_revision":"rev-12", "seen_notes":1}).as_object().unwrap().clone()),
            ("other".to_owned(), json!({"project_revision":"rev-99"}).as_object().unwrap().clone()),
        ].into_iter().collect();
        // Only the declared field of the handler's own state leaves the namespace.
        assert_eq!(
            project(&sync, &states),
            Some(json!({"tracker":{"project_revision":"rev-12"}})),
        );
        // A declared read with no committed field omits the whole `state`.
        let stale: super::super::HookStates = [("tracker".to_owned(), json!({"seen_notes":1}).as_object().unwrap().clone())].into_iter().collect();
        assert_eq!(project(&sync, &stale), None);
        // Another handler's committed state never answers for this one.
        assert_eq!(project(&sync, &Default::default()), None);
        // A handler that declared no read receives no `state`, whatever is committed.
        let plain = handler("plain", DecisionFailure::Pass).as_sync();
        assert_eq!(project(&plain, &states), None);

        // The write check is against the handler's own declaration.
        assert!(super::super::check_hook_state(&sync, Some(json!({"project_revision":"rev-13"})), None).is_ok());
        assert_eq!(
            super::super::check_hook_state(&sync, Some(json!({"rogue":true})), None).unwrap_err(),
            Failure::InvalidResponse,
        );
        // Clearing would drop the undeclared `seen_notes`: refused, old state stands.
        let previous = states.get("tracker");
        assert_eq!(
            super::super::check_hook_state(&sync, Some(Value::Null), previous).unwrap_err(),
            Failure::InvalidResponse,
        );
        // No declaration at all: every update is invalid, an omitted one is fine.
        assert_eq!(
            super::super::check_hook_state(&plain, Some(Value::Null), None).unwrap_err(),
            Failure::InvalidResponse,
        );
        assert_eq!(super::super::check_hook_state(&plain, None, None).unwrap(), None);
    }

    fn project(handler: &super::super::Handler, states: &super::super::HookStates) -> Option<Value> {
        super::super::project_hook_state(handler, states)
    }

    // @proves HK-03 HK-15
    #[test]
    fn pre_tool_keeps_the_state_of_passes_and_of_the_adopted_answer_only() {
        let handlers = handlers_with_state();
        let pass = || Answer::Ok(PreToolAnswer::Pass, Some(json!({"count": 1})));
        // All pass: every pass keeps its own state update.
        let (_, conclusion, applied) = aggregate_pre_tool(vec![pass(), pass()], &handlers);
        assert!(matches!(conclusion, PreTool::Continue { rewritten: None }));
        assert_eq!(applied, vec![
            Applied { by: "a".into(), effect: AppliedEffect::Pass, state: json!({"count": 1}) },
            Applied { by: "b".into(), effect: AppliedEffect::Pass, state: json!({"count": 1}) },
        ]);
        // One rewrites, one passes: both are adopted, each with its own state.
        let (_, conclusion, applied) = aggregate_pre_tool(
            vec![
                Answer::Ok(PreToolAnswer::Rewrite(Map::from_iter([("note".into(), json!("a"))])), Some(json!({"count": 1}))),
                Answer::Ok(PreToolAnswer::Pass, Some(json!({"count": 2}))),
            ],
            &handlers,
        );
        assert!(matches!(conclusion, PreTool::Continue { rewritten: Some(_) }));
        assert_eq!(applied.iter().map(|applied| (applied.by.as_str(), applied.effect)).collect::<Vec<_>>(),
            [("a", AppliedEffect::Rewrite), ("b", AppliedEffect::Pass)]);
        // A denial voids the rewrite and any later denial; the passes stand.
        let many = vec![stateful("rewriter", DecisionFailure::Pass), stateful("denier", DecisionFailure::Pass), stateful("second", DecisionFailure::Pass), stateful("passer", DecisionFailure::Pass)];
        let (_, conclusion, applied) = aggregate_pre_tool(
            vec![
                Answer::Ok(PreToolAnswer::Rewrite(Map::from_iter([("note".into(), json!("a"))])), Some(Value::Null)),
                Answer::Ok(PreToolAnswer::Deny("first".into()), Some(json!({"count": 1}))),
                Answer::Ok(PreToolAnswer::Deny("second".into()), Some(json!({"count": 2}))),
                Answer::Ok(PreToolAnswer::Pass, Some(json!({"count": 3}))),
            ],
            &many,
        );
        assert!(matches!(conclusion, PreTool::Deny { ref reason, .. } if reason == "first"));
        assert_eq!(applied, vec![
            Applied { by: "denier".into(), effect: AppliedEffect::Deny, state: json!({"count": 1}) },
            Applied { by: "passer".into(), effect: AppliedEffect::Pass, state: json!({"count": 3}) },
        ]);
        // Identical rewrites are adopted once: the second keeps no state.
        let same = Map::from_iter([("note".into(), json!("same"))]);
        let (_, conclusion, applied) = aggregate_pre_tool(
            vec![
                Answer::Ok(PreToolAnswer::Rewrite(same.clone()), Some(json!({"count": 1}))),
                Answer::Ok(PreToolAnswer::Rewrite(same), Some(json!({"count": 2}))),
            ],
            &handlers,
        );
        assert!(matches!(conclusion, PreTool::Continue { rewritten: Some(_) }));
        assert_eq!(applied, vec![Applied { by: "a".into(), effect: AppliedEffect::Rewrite, state: json!({"count": 1}) }]);
        // Conflicting rewrites void both, state updates included.
        let (_, conclusion, applied) = aggregate_pre_tool(
            vec![
                Answer::Ok(PreToolAnswer::Rewrite(Map::from_iter([("note".into(), json!("a"))])), Some(json!({"count": 1}))),
                Answer::Ok(PreToolAnswer::Rewrite(Map::from_iter([("note".into(), json!("b"))])), Some(json!({"count": 2}))),
            ],
            &handlers,
        );
        assert!(matches!(conclusion, PreTool::Deny { .. }));
        assert!(applied.is_empty());
    }

    // @proves HK-05 HK-15
    #[test]
    fn approval_keeps_the_state_of_passes_and_of_the_winning_answer_only() {
        let handlers = handlers_with_state();
        // The first allow is adopted with its state; a second allow keeps none.
        let (_, conclusion, applied) = aggregate_approval(
            vec![
                Answer::Ok(ApprovalAnswer::Allow("fine".into()), Some(json!({"count": 1}))),
                Answer::Ok(ApprovalAnswer::Allow("also fine".into()), Some(json!({"count": 2}))),
            ],
            &handlers,
        );
        assert!(matches!(conclusion, Approval::Allow { ref reason } if reason == "fine"));
        assert_eq!(applied, vec![Applied { by: "a".into(), effect: AppliedEffect::Allow, state: json!({"count": 1}) }]);
        // A denial voids the allow it beat and any later denial; a pass stands.
        let many = vec![stateful("allow", DecisionFailure::Pass), stateful("deny", DecisionFailure::Pass), stateful("deny-again", DecisionFailure::Pass), stateful("pass", DecisionFailure::Pass)];
        let (_, conclusion, applied) = aggregate_approval(
            vec![
                Answer::Ok(ApprovalAnswer::Allow("fine".into()), Some(json!({"count": 1}))),
                Answer::Ok(ApprovalAnswer::Deny("no".into()), Some(Value::Null)),
                Answer::Ok(ApprovalAnswer::Deny("still no".into()), Some(json!({"count": 2}))),
                Answer::Ok(ApprovalAnswer::Pass, Some(json!({"count": 3}))),
            ],
            &many,
        );
        assert!(matches!(conclusion, Approval::Deny { ref reason, .. } if reason == "no"));
        assert_eq!(applied, vec![
            Applied { by: "deny".into(), effect: AppliedEffect::Deny, state: Value::Null },
            Applied { by: "pass".into(), effect: AppliedEffect::Pass, state: json!({"count": 3}) },
        ]);
        // A failed handler carries no state, whatever its declared action.
        let (_, conclusion, applied) = aggregate_approval(
            vec![Answer::Ok(ApprovalAnswer::Pass, None), Answer::Failed(Failure::Timeout)],
            &handlers,
        );
        assert_eq!(matches!(conclusion, Approval::Pass), true);
        assert!(applied.is_empty());
    }

    // @proves HK-15 HK-01
    #[test]
    fn a_decision_handler_declares_only_its_own_state() {
        let reads_other = [json!({
            "id": "guard", "url": "http://127.0.0.1/hook", "event": "pre_tool", "mode": "sync",
            "timeout_s": 1, "on_failure": "pass", "state_reads": {"other": ["count"]},
        })];
        // `flat_handlers` reads an already-admitted configuration; a declaration
        // naming another handler's state is refused before it (HK-01).
        assert_eq!(
            super::super::validate_submit_config(&json!({"hooks": reads_other})),
            Err("hooks: invalid state declaration"),
        );
        let own = [json!({
            "id": "guard", "url": "http://127.0.0.1/hook", "event": "pre_tool", "mode": "sync",
            "timeout_s": 1, "on_failure": "pass",
            "state_reads": {"guard": ["count"]}, "state_writes": ["count"],
        })];
        assert_eq!(super::super::validate_submit_config(&json!({"hooks": own})), Ok(()));
        let guard = flat_handlers(&own, "pre_tool").unwrap().pop().unwrap().as_sync();
        assert_eq!(guard.state_reads.as_ref().map(|reads| reads.keys().cloned().collect::<Vec<_>>()), Some(vec!["guard".to_owned()]));
        assert_eq!(guard.state_writes, Some(vec!["count".to_owned()]));
    }
}
