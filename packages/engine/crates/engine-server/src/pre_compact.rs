//! HK-12: one cancellable product HTTP consultation at the compaction safe point.
//!
//! The same authenticated callback carries every synchronous timing (HK-02).
//! HK-15: a handler may declare its own cross-round state. Its `state_reads`
//! select the committed fields the request carries under a top-level `state`;
//! its answer may carry a top-level `state` that replaces or clears that state
//! once it is validated against `state_writes` and adopted.

use std::{collections::{BTreeMap, HashSet}, time::Duration};

use anywhere_engine_core::{PortError, PortFuture};
use anywhere_engine_runtime::{
    execution::{PreCompactFailure, PreCompactFailureKind as Failure, PreCompactOutcome, PreCompactRequest, StopFailurePolicy, StopGateFailure, StopGateOutcome, StopGatePort, StopGateReply, StopGateRequest, StopVeto, StepBoundaryFailure, StepBoundaryOutcome, StepBoundaryRequest},
    model_http::parse_http_endpoint,
    run_state::RunIdentity,
};
use anywhere_engine_store::store::{
    BoundaryInjection, BoundaryProductInputKind, CompactionHookNote, CompactionTrigger,
    ConfigProvenanceScope, ConfigProvenanceStore, HookAppliedDraft, validate_hook_state_update,
};
use futures_util::future::join_all;
use reqwest::{Client, header::{HeaderMap, HeaderName, HeaderValue}, redirect::Policy};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::secrets::SecretCodec;

pub(crate) mod decision_hooks;
mod diagnostics;

pub(crate) use diagnostics::{HookDiagnostics, RunDiagnostic, RunDiagnosticKind, RunDiagnostics};
use diagnostics::{HookCall, Timing};

/// HK-02: one body field of a synchronous hook request is capped at this many
/// characters. Only the outbound copy is shortened; the fact is unchanged.
pub(crate) const MAX_INJECTION_CHARS: usize = 8_000;
// Allows the maximum note even when every code point is a JSON surrogate pair.
pub(crate) const MAX_REPLY_BYTES: usize = 256 * 1024;

pub(crate) use anywhere_engine_runtime::execution::{BoundaryConsult, BoundaryOutcome};

/// HK-15: the resolved consultation of one `stop` gate. `reply` is the port's
/// own answer; `applied` carries the adopted state updates of the handlers the
/// merge kept: every `pass`, plus the single `veto` whose text was adopted.
/// Later vetoes are superseded and keep no state.
pub(crate) struct StopConsult {
    pub(crate) reply: StopGateReply,
    pub(crate) applied: Vec<HookApplied>,
}

impl StopConsult {
    /// A gate that asked nobody: every handler already answered this step, or
    /// none is declared. Nothing was adopted.
    fn answered(reply: StopGateReply) -> Self {
        Self { reply, applied: Vec::new() }
    }
}

/// HK-15: the resolved consultation of one `pre_compact`. `notes` is the port's
/// own answer; `applied` carries the adopted state updates in declaration
/// order, of every `pass` and every `inject`.
#[derive(Debug, Default)]
pub(crate) struct CompactConsult {
    pub(crate) notes: Vec<CompactionHookNote>,
    pub(crate) applied: Vec<HookApplied>,
}

/// HK-15: one adopted answer of a timing the Store commits outside a read
/// boundary (`pre_compact`, `stop`), carrying the state update that makes it a
/// `hook.applied` row. An answer with no state update produces no row and so is
/// never a `HookApplied`; the constructors answer `None` for it.
///
/// `state` is the handler's whole replacement (an object) or an explicit clear
/// (`null`), already validated against the handler's `state_writes`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HookApplied {
    pub(crate) hook_id: String,
    pub(crate) event_id: String,
    pub(crate) action: &'static str,
    /// The event's own locator: the `pre_compact` operation or the `stop` step.
    pub(crate) point: String,
    /// An adopted `inject`/`veto` text; absent for `pass`.
    pub(crate) text: Option<String>,
    pub(crate) state: Value,
}

impl HookApplied {
    fn into_runtime(self) -> anywhere_engine_runtime::execution::HookApplied {
        anywhere_engine_runtime::execution::HookApplied {
            hook_id: self.hook_id, event_id: self.event_id, action: self.action,
            text: self.text, state: self.state,
        }
    }

    /// A `pass` that carries a state update. `None` for a `pass` without one:
    /// nothing of it reaches the Journal (HK-10).
    pub(crate) fn pass(
        handler: &Handler,
        event_id: &str,
        point: &str,
        state: Option<Value>,
    ) -> Option<Self> {
        Some(Self {
            hook_id: handler.id.clone(),
            event_id: event_id.into(),
            action: "pass",
            point: point.into(),
            text: None,
            state: state?,
        })
    }

    /// An `inject` or `veto` whose effect was adopted, with the state update it
    /// also carries, if any. The caller adopts the text whether or not a state
    /// rides along, so the `Option` here only speaks about the state row.
    pub(crate) fn with_text(
        handler: &Handler,
        event_id: &str,
        action: &'static str,
        point: &str,
        text: Option<&str>,
        state: Option<Value>,
    ) -> Option<Self> {
        Some(Self {
            hook_id: handler.id.clone(),
            event_id: event_id.into(),
            action,
            point: point.into(),
            text: text.map(str::to_owned),
            state: state?,
        })
    }
}

/// The committed hook states one agent has, by handler id (`hook:{id}` keys of
/// the tool-state view with the prefix removed).
pub(crate) type HookStates = BTreeMap<String, Map<String, Value>>;

pub(crate) trait PreCompactHook: Sync {
    fn consult<'a>(
        &'a self,
        request: PreCompactRequest<'a>,
    ) -> Option<PortFuture<'a, Result<PreCompactOutcome, PortError>>>;
    fn step_boundary<'a>(
        &'a self, request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<StepBoundaryOutcome, PortError>>;

    /// HK-15: the same consultation with its adopted state updates. The port
    /// above keeps the Runtime's signature; this is what the Runtime reads once
    /// it carries `applied` into the intake transaction.
    fn step_boundary_with_state<'a>(
        &'a self, request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<BoundaryOutcome, PortError>>;

    /// HK-14: the `stop` timing. `None` when the configuration declares no handlers.
    fn stop_gate<'a>(
        &'a self, request: StopGateRequest<'a>,
    ) -> Option<StopGatePort<'a>>;

}

pub(crate) struct PreCompactHttp {
    client: Client,
    diagnostics: HookDiagnostics,
    /// R-04: engine diagnostics the Runtime hands over through `RunTools::report_diagnostic`.
    run_diagnostics: RunDiagnostics,
}

impl PreCompactHttp {
    pub(crate) fn new() -> Result<Self, &'static str> {
        Ok(Self {
            client: flat_hook_client()?,
            diagnostics: HookDiagnostics::default(),
            run_diagnostics: RunDiagnostics::default(),
        })
    }

    pub(crate) fn diagnostics(&self) -> &HookDiagnostics {
        &self.diagnostics
    }

    pub(crate) fn run_diagnostics(&self) -> &RunDiagnostics {
        &self.run_diagnostics
    }

    pub(crate) fn bind<'a, S: ConfigProvenanceStore>(
        &'a self,
        store: &'a S,
        product_id: &'a str,
        secrets: &'a SecretCodec,
    ) -> impl PreCompactHook + 'a {
        BoundPreCompact { http: self, store, product_id, secrets }
    }

    async fn post(
        &self,
        secrets: &SecretCodec,
        handler: &Handler,
        payload: &Value,
    ) -> Result<Vec<u8>, Failure> {
        let call = async {
            let request = handler.http.request(&self.client, secrets)?;
            let mut response = request.json(payload).send().await.map_err(transport_failure)?;
            if !response.status().is_success()
                || response.content_length().is_some_and(|bytes| bytes > MAX_REPLY_BYTES as u64)
            {
                return Err(Failure::InvalidResponse);
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(transport_failure)? {
                if chunk.len() > MAX_REPLY_BYTES - body.len() {
                    return Err(Failure::InvalidResponse);
                }
                body.extend_from_slice(&chunk);
            }
            Ok(body)
        };
        tokio::time::timeout(handler.timeout(), call).await.map_err(|_| Failure::Timeout)?
    }

    /// One authenticated callback with the declared timeout, the reply bound and
    /// the per-handler diagnostic, followed by one admission step on the parsed
    /// answer. Every synchronous timing shares this path, so a decision-chain
    /// hook (HK-03/HK-05) fails and is counted exactly like the others (HK-06).
    ///
    /// HK-15: the state write check is part of that admission, so a refused
    /// `state` leaves through the same exit as a malformed body — counted in the
    /// handler's diagnostics and resolved by its `on_failure` — and never
    /// reaches the caller as a success.
    async fn consult_handler_with<T, U>(
        &self,
        scope: [&str; 3],
        timing: Timing,
        secrets: &SecretCodec,
        handler: &Handler,
        payload: &Value,
        parse: fn(&[u8]) -> Result<T, Failure>,
        admit: impl FnOnce(T, Option<&HookCall>) -> Result<U, Failure>,
    ) -> Result<U, Failure> {
        let call = self.diagnostics.start(scope, timing, &handler.id);
        let result = self.post(secrets, handler, payload).await
            .and_then(|body| parse(&body))
            .and_then(|reply| admit(reply, call.as_ref()));
        if let (Some(call), Err(reason)) = (call, &result) {
            call.failed(*reason);
        }
        result
    }

    /// HK-15: the admission step of one handler's answer. The answer's `state`
    /// is checked against the handler's `state_writes` and the committed state it
    /// would replace; the adopted pair `(answer, state)` comes back only when the
    /// answer is valid as a whole.
    fn admit_hook_state<'a, T>(
        handler: &'a Handler,
        hook_states: &'a HookStates,
    ) -> impl FnOnce(HookReply<T>, Option<&HookCall>) -> Result<(T, Option<Value>), Failure> + use<'a, T> {
        move |reply: HookReply<T>, _| {
            let state = check_hook_state(handler, reply.state, previous_hook_state(handler, hook_states))?;
            Ok((reply.answer, state))
        }
    }

    /// HK-12 / HK-15: ask every `pre_compact` handler once, concurrently, and
    /// fold the answers in declaration order. `hook_states` is the agent's
    /// committed hook state; the caller that has none passes an empty map, and
    /// every handler then simply receives no `state`.
    async fn consult_main(
        &self,
        product_id: &str,
        secrets: &SecretCodec,
        request: PreCompactRequest<'_>,
        handlers: Vec<Handler>,
        hook_states: &HookStates,
    ) -> Result<CompactConsult, PreCompactFailure> {
        let mut payload = json!({"trigger": match request.trigger {
            CompactionTrigger::Predictive => "threshold",
            CompactionTrigger::Reactive => "overflow",
            CompactionTrigger::Manual => "manual",
        }});
        if request.trigger == CompactionTrigger::Manual {
            payload["request_id"] = json!(request.request_id);
        }
        let payload = flat_callback(request.run, "pre_compact", request.compaction_key, payload);
        let scope = [product_id, &request.run.session_id, &request.run.agent_id];
        // HK-15: one outbound body per handler, each with its own projection.
        let bodies: Vec<Value> = handlers.iter().map(|handler| {
            with_hook_state(&payload, project_hook_state(handler, hook_states))
        }).collect();
        let replies = join_all(handlers.iter().zip(&bodies).map(|(handler, body)| {
            self.consult_handler_with(
                scope, Timing::PreCompact, secrets, handler, body, parse_flat_compact_reply,
                |reply, call| {
                    let (answer, state) = Self::admit_hook_state(handler, hook_states)(reply, call)?;
                    if let Some(call) = call {
                        let title = answer.as_ref().and_then(|answer| answer.title.as_deref())
                            .map(|title| handler.http.diagnostic_title(secrets, &request.config.value, title));
                        call.record_reply_title(title.as_deref());
                    }
                    Ok((answer.map(|answer| answer.text), state))
                },
            )
        })).await;
        let event_id = payload["event_id"].as_str().unwrap_or_default().to_owned();
        let mut consult = CompactConsult::default();
        let mut failure = None;
        for (handler, reply) in handlers.into_iter().zip(replies) {
            match reply {
                Ok((None, state)) => {
                    if let Some(applied) = HookApplied::pass(&handler, &event_id, request.compaction_key, state) {
                        consult.applied.push(applied);
                    }
                }
                Ok((Some(text), state)) => {
                    if let Some(applied) = HookApplied::with_text(
                        &handler, &event_id, "inject", request.compaction_key, Some(&text), state,
                    ) {
                        consult.applied.push(applied);
                    }
                    consult.notes.push(CompactionHookNote { id: handler.id, text });
                }
                // HK-06 `pass`: this handler adds nothing to the summary and the
                // compaction goes ahead. The failure itself is already in this
                // handler's diagnostic counter (`consult_handler_with` records
                // it); R-04 keeps it off stderr.
                Err(_) if handler.on_failure == OnFailure::Pass => {}
                Err(reason) => {
                    failure.get_or_insert(PreCompactFailure { handler_id: handler.id, reason });
                }
            }
        }
        match failure {
            // HK-15: a handler's `fail` closes the work; the other handlers'
            // answers of this event are void with it, state updates included.
            Some(failure) => Err(failure),
            None => Ok(consult),
        }
    }

    /// Carry the validated state updates with the adopted notes.
    fn compact_outcome(consult: Result<CompactConsult, PreCompactFailure>) -> PreCompactOutcome {
        match consult {
            Ok(consult) if consult.applied.is_empty() => PreCompactOutcome::Continue(consult.notes),
            Ok(CompactConsult { notes, applied }) => {
                use anywhere_engine_store::store::compaction::{CompactionHookAction, CompactionHookState};
                let applied = applied.into_iter().map(|answer| CompactionHookState {
                    hook_id: answer.hook_id, event_id: answer.event_id,
                    action: match answer.action {
                        "pass" => CompactionHookAction::Pass,
                        "inject" => CompactionHookAction::Inject { text: answer.text.expect("adopted injection text") },
                        _ => unreachable!("pre_compact adopted an unsupported action"),
                    },
                    state: answer.state,
                }).collect();
                PreCompactOutcome::ContinueWithState(notes, applied)
            }
            Err(failure) => PreCompactOutcome::Fail(failure),
        }
    }
    /// HK-14 / HK-15: ask every handler this step has not already answered.
    /// `hook_states` is the agent's committed hook state; a caller that has none
    /// passes an empty map and every handler receives no `state`.
    async fn consult_stop(
        &self, product_id: &str, secrets: &SecretCodec, request: StopGateRequest<'_>,
        hook_states: &HookStates,
    ) -> Result<Result<StopConsult, StopGateFailure>, PortError> {
        let Some(hooks) = request.config.get("hooks") else {
            return Ok(Ok(StopConsult::answered(StopGateReply::Pass)));
        };
        let handlers = sync_handlers(hooks, "stop")?;
        // HK-14 dedup: an unread notice for this step keeps the end held without
        // another call or write; a notice already folded into the journal had its
        // veto take effect and lets the end through.
        let mut held = false;
        let todo: Vec<(&Handler, String)> = handlers.iter().filter_map(|handler| {
            let key = format!("hook:{}:{}:{}", handler.id, request.run.run_id, request.step);
            if request.pending.contains(&key) {
                held = true;
                return None;
            }
            (!request.committed.contains(&key)
                && !request.committed.contains(&format!("{key}:applied"))).then_some((handler, key))
        }).collect();
        if held {
            return Ok(Ok(StopConsult::answered(StopGateReply::Held)));
        }
        if todo.is_empty() {
            return Ok(Ok(StopConsult::answered(StopGateReply::Pass)));
        }
        let last_assistant_text = request.last_message.map(bounded_callback_text);
        let point = format!("{}:{}", request.run.run_id, request.step);
        let payload = flat_callback(request.run, "stop", &point, json!({"last_assistant_text": last_assistant_text}));
        let scope = [product_id, &request.run.session_id, &request.run.agent_id];
        // HK-15: one outbound body per handler, each with its own projection.
        let bodies: Vec<Value> = todo.iter().map(|(handler, _)| {
            with_hook_state(&payload, project_hook_state(handler, hook_states))
        }).collect();
        let replies = join_all(todo.iter().zip(&bodies).map(|((handler, _), body)| {
            self.consult_handler_with(
                scope, Timing::Stop, secrets, handler, body, parse_flat_stop_reply,
                Self::admit_hook_state(handler, hook_states),
            )
        })).await;
        let event_id = payload["event_id"].as_str().unwrap_or_default().to_owned();
        let mut consult = StopConsult::answered(StopGateReply::Pass);
        let mut failure = None;
        for ((handler, key), reply) in todo.into_iter().zip(replies) {
            match reply {
                Ok((None, state)) => {
                    // HK-15: a `pass` keeps its own state update even when
                    // another handler vetoes the end.
                    if let Some(applied) = HookApplied::pass(&handler, &event_id, &point, state) {
                        consult.applied.push(applied);
                    }
                }
                Ok((Some(text), state)) => match consult.reply {
                    StopGateReply::Veto(_) => {
                        // HK-14: the first veto in declaration order is the one
                        // adopted; a later veto is superseded by the merge rule
                        // and keeps no state (HK-15).
                    }
                    _ => {
                        if let Some(applied) = HookApplied::with_text(
                            &handler, &event_id, "veto", &point, Some(&text), state,
                        ) {
                            consult.applied.push(applied);
                        }
                        consult.reply = StopGateReply::Veto(StopVeto {
                            source_key: key, text,
                            on_failure: match handler.on_failure {
                                OnFailure::Pass => StopFailurePolicy::Pass,
                                OnFailure::Fail => StopFailurePolicy::Fail,
                            },
                        });
                    }
                },
                Err(reason) => {
                    if handler.on_failure == OnFailure::Fail {
                        failure.get_or_insert(StopGateFailure { handler_id: handler.id.clone(), kind: reason, reason: reason.as_str() });
                    }
                    // HK-06 `pass` releases the ending. The failure is already in
                    // this handler's diagnostic counter (`consult_handler_with`
                    // records it); R-04 keeps it off stderr.
                }
            }
        }
        match failure {
            // HK-15: a handler's `fail` closes the work; the other handlers'
            // answers of this event are void with it, state updates included.
            Some(failure) => Ok(Err(failure)),
            None => Ok(Ok(consult)),
        }
    }

    /// Carry the validated state updates with the gate decision.
    fn stop_outcome(
        consult: Result<StopConsult, StopGateFailure>,
    ) -> StopGateOutcome {
        match consult {
            Ok(StopConsult { reply, applied }) if !applied.is_empty() => {
                let applied = applied.into_iter().map(HookApplied::into_runtime).collect();
                Ok(match reply {
                    StopGateReply::Pass => StopGateReply::PassWithState(applied),
                    StopGateReply::Veto(veto) => StopGateReply::VetoWithState(veto, applied),
                    other => other,
                })
            }
            Ok(consult) => Ok(consult.reply),
            Err(failure) => Err(failure),
        }
    }

    async fn consult_boundary(
        &self, product_id: &str, secrets: &SecretCodec, request: StepBoundaryRequest<'_>,
    ) -> Result<BoundaryOutcome, PortError> {
        let hooks = request.config.get("hooks").ok_or("missing step_boundary configuration")?;
        let handlers = sync_handlers(hooks, "step_boundary")?;
        let Some(payload) = flat_boundary_payload(&request) else { return Ok(Ok(BoundaryConsult::default())) };
        let handlers = handlers.into_iter().filter_map(|handler| {
            let key = format!("hook:{}:{}:{}", handler.id, request.run.run_id, request.point);
            (!request.snapshot.seen_sources.contains(&key)
                && !request.snapshot.seen_sources.contains(&format!("{key}:applied"))
                && !request.snapshot.pending.iter().any(|message| message.source_key == key))
                .then_some((handler, key))
        }).collect::<Vec<_>>();
        let scope = [product_id, &request.run.session_id, &request.run.agent_id];
        let hook_states = &request.snapshot.hook_states;
        // HK-15: each handler sees only the fields it declared, so the outbound
        // body is a per-handler copy of the shared payload. A handler with a
        // projection and one without are both asked; the second gets no `state`.
        let bodies: Vec<Value> = handlers.iter().map(|(handler, _)| {
            with_hook_state(&payload, project_hook_state(handler, hook_states))
        }).collect();
        let replies = join_all(handlers.iter().zip(&bodies).map(|((handler, _), body)| {
            self.consult_handler_with(
                scope, Timing::StepBoundary, secrets, handler, body, parse_flat_boundary_reply,
                Self::admit_hook_state(handler, hook_states),
            )
        })).await;
        let event_id = payload["event_id"].as_str().unwrap_or_default().to_owned();
        let mut consult = BoundaryConsult::default();
        let mut failure = None;
        for ((handler, source_key), reply) in handlers.into_iter().zip(replies) {
            // An answer that reaches this point is valid as a whole: its `state`
            // passed the write check inside the callback (HK-15). One that did not
            // arrives as the failure the handler's `on_failure` resolves, and the
            // committed state stands.
            match reply {
                Ok((None, state)) => {
                    // HK-10 / HK-15: a `pass` writes no inbox row; it writes a
                    // `hook.applied` row only to carry a state update.
                    if let Some(applied) = boundary_applied(
                        &handler, &event_id, "pass", request.point, None, state,
                    ) {
                        consult.applied.push(applied);
                    }
                }
                Ok((Some((title, body)), state)) => {
                    if let Some(applied) = boundary_applied(
                        &handler, &event_id, "inject", request.point, Some((&title, &body)), state,
                    ) {
                        consult.applied.push(applied);
                    }
                    consult.injections.push(BoundaryInjection { source_key, title, body });
                }
                Err(reason) => {
                    // The failure is already in this handler's diagnostic
                    // counter (`consult_handler_with` records it), whichever
                    // `on_failure` resolves it; R-04 keeps it off stderr.
                    if handler.on_failure == OnFailure::Fail {
                        failure.get_or_insert(StepBoundaryFailure { handler_id: handler.id, reason: reason.as_str() });
                    }
                }
            }
        }
        match failure {
            // HK-15: a handler's `fail` closes the work; every answer the other
            // handlers gave for this event is void with it, state updates
            // included. Nothing of this consultation is adopted.
            Some(failure) => Ok(Err(failure)),
            None => Ok(Ok(consult)),
        }
    }
}

fn flat_boundary_payload(request: &StepBoundaryRequest<'_>) -> Option<Value> {
    let pending = &request.snapshot.pending;
    let initial = request.point == "exec_start";
    // A pure compaction has no model call that could see a boundary injection.
    if initial && !pending.is_empty() && pending.iter().all(|message| {
        message.kind == "system_notice" || message.product_input.as_ref().is_some_and(|input| {
            matches!(input.kind, BoundaryProductInputKind::Compact { .. } | BoundaryProductInputKind::ConfigUpdate)
        })
    }) {
        return None;
    }
    let pending_inputs = pending.iter().filter_map(|message| {
        let input = message.product_input.as_ref()?;
        let limit = |text: &str| text.chars().take(MAX_INJECTION_CHARS).collect::<String>();
        Some(match &input.kind {
            BoundaryProductInputKind::Message => json!({
                "request_id": input.request_id, "kind": "message",
                "title": limit(&message.title), "text": limit(&message.body),
            }),
            BoundaryProductInputKind::Compact { instruction } => {
                let mut wire = json!({ "request_id": input.request_id, "kind": "compact" });
                if let Some(text) = instruction { wire["instruction"] = json!(limit(text)); }
                wire
            }
            BoundaryProductInputKind::ConfigUpdate => {
                json!({ "request_id": input.request_id, "kind": "config_update" })
            }
        })
    }).collect::<Vec<_>>();
    // The proposed run ID can change before run.started exists. The first
    // frozen inbox row identifies that initial read across a fresh claim.
    let anchor = if initial {
        pending.first().map(|message| message.source_key.as_str()).unwrap_or(&request.run.run_id)
    } else {
        &request.run.run_id
    };
    // A narrowed batch after withdrawal is a new event at the same step.
    let arrivals = pending.iter().map(|message| message.arrival).collect::<Vec<_>>();
    let point = json!([request.point, anchor, arrivals]).to_string();
    Some(flat_callback(request.run, "step_boundary", &point, json!({
            "phase": if initial { "initial" } else { "before_step" },
            "pending_inputs": pending_inputs,
            "context_compacted": request.snapshot.compacted,
    })))
}

pub(crate) fn flat_callback(run: &RunIdentity, event: &str, point: &str, payload: Value) -> Value {
    json!({
        "event": event,
        "event_id": hook_event_id(run, event, point),
        "session_id": run.session_id,
        "agent_id": run.agent_id,
        "payload": payload,
    })
}

/// HK-15 / HK-02: the top-level `state` of one synchronous request, as the
/// handler declared it to be read back. The outer key is the handler's own
/// `id`; the value holds only the `state_reads` fields that have a committed
/// value. With no declared read, or no committed field matching one, the
/// request carries no `state` at all — `None` means "omit the field", never
/// `null` (an empty object would tell the product its state exists and is empty).
pub(crate) fn project_hook_state(
    handler: &Handler,
    hook_states: &HookStates,
) -> Option<Value> {
    let reads = handler.state_reads.as_ref()?;
    // `validate_submit_config` only admits a single source equal to the
    // handler's own id; a state committed under another handler's id never
    // answers for this one.
    let reads = reads.get(&handler.id)?;
    let committed = hook_states.get(&handler.id)?;
    let projected: Map<String, Value> = reads.iter()
        .filter_map(|field| committed.get(field).map(|value| (field.clone(), value.clone())))
        .collect();
    (!projected.is_empty()).then(|| json!({ &handler.id: Value::Object(projected) }))
}

/// HK-15: the committed state of one handler, whole, as the previous value an
/// answer's replacement is validated against. The validation must see every old
/// key the replacement would drop, not only the fields the handler reads back.
pub(crate) fn previous_hook_state<'a>(
    handler: &Handler,
    hook_states: &'a HookStates,
) -> Option<&'a Map<String, Value>> {
    hook_states.get(&handler.id)
}

/// HK-15: attach one handler's committed-state projection to its request. Each
/// handler of an event sees its own `state`, so the outbound body is a per
/// handler copy of the shared payload.
pub(crate) fn with_hook_state(payload: &Value, state: Option<Value>) -> Value {
    let Some(state) = state else { return payload.clone() };
    let mut body = payload.clone();
    body["state"] = state;
    body
}

/// HK-15: validate one answer's `state` against the handler's `state_writes`
/// and the keys it would replace. `None` when the answer carries no update
/// (nothing to validate, the committed state is kept). A refusal is the
/// answer's own invalidity: the caller applies the handler's `on_failure` and
/// the committed state stands.
pub(crate) fn check_hook_state(
    handler: &Handler,
    state: Option<Value>,
    previous: Option<&Map<String, Value>>,
) -> Result<Option<Value>, Failure> {
    match state {
        None => Ok(None),
        // The parser already refused every non-object, non-null `state`.
        Some(state) => validate_hook_state_update(handler.state_writes.as_deref(), &state, previous)
            .map(|()| Some(state))
            .map_err(|_| Failure::InvalidResponse),
    }
}

/// HK-15: one adopted answer's `hook.applied` draft for a read boundary. Only an
/// answer that carries a state update produces a row: a `pass` without one is
/// omitted (HK-10), and an `inject` without one is the inbox row alone.
/// `action` is `"pass"`, with no notice, or `"inject"`, with its title and text.
pub(crate) fn boundary_applied(
    handler: &Handler,
    event_id: &str,
    action: &'static str,
    boundary_id: &str,
    notice: Option<(&str, &str)>,
    state: Option<Value>,
) -> Option<HookAppliedDraft> {
    let state = state?;
    let (title, text) = notice.map_or((None, None), |(title, text)| (Some(title.into()), Some(text.into())));
    Some(HookAppliedDraft {
        hook_id: handler.id.clone(),
        hook_event: "step_boundary".into(),
        event_id: event_id.into(),
        action: action.into(),
        boundary_id: boundary_id.into(),
        title,
        text,
        state: Some(state),
    })
}

pub(crate) fn hook_event_id(run: &RunIdentity, event: &str, point: &str) -> String {
    let identity = json!([run.product_id, run.session_id, run.agent_id, event, point]);
    format!("hook-{:x}", Sha256::digest(identity.to_string()))
}

fn bounded_callback_text(text: &str) -> &str {
    let end = text.char_indices().nth(MAX_INJECTION_CHARS).map_or(text.len(), |(index, _)| index);
    &text[..end]
}

fn sync_handlers(hooks: &Value, event: &str) -> Result<Vec<Handler>, &'static str> {
    let Some(hooks) = hooks.as_array() else {
        return Ok(Vec::new());
    };
    hooks.iter().filter(|hook| {
        hook.get("event").and_then(Value::as_str) == Some(event)
            && hook.get("mode").and_then(Value::as_str) == Some("sync")
    }).map(|hook| {
        let declaration = FlatHook::deserialize(hook).map_err(|_| "hooks: invalid synchronous declaration")?;
        let timeout_s = declaration.timeout_s.ok_or("hooks: timeout_s must be positive and finite")?;
        if !(timeout_s > 0.0 && Duration::try_from_secs_f64(timeout_s).is_ok()) {
            return Err("hooks: timeout_s must be positive and finite");
        }
        let on_failure = match declaration.on_failure {
            Some(FlatFailure::Pass) => OnFailure::Pass,
            Some(FlatFailure::Fail) => OnFailure::Fail,
            _ => return Err("hooks: invalid synchronous declaration"),
        };
        let handler = Handler {
            id: declaration.id,
            http: declaration.http,
            timeout_s,
            on_failure,
            state_reads: declaration.state_reads,
            state_writes: declaration.state_writes,
        };
        handler.assert_state_declaration();
        Ok(handler)
    }).collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FlatHook {
    id: String,
    event: FlatEvent,
    mode: FlatMode,
    #[serde(flatten)]
    http: FlatHookHttp,
    #[serde(default, deserialize_with = "provided_hook_field")]
    timeout_s: Option<f64>,
    #[serde(default, deserialize_with = "provided_hook_field")]
    on_failure: Option<FlatFailure>,
    #[serde(default, deserialize_with = "provided_hook_field")]
    max_retries: Option<u64>,
    #[serde(default, deserialize_with = "provided_hook_field")]
    state_reads: Option<std::collections::BTreeMap<String, Vec<String>>>,
    #[serde(default, deserialize_with = "provided_hook_field")]
    state_writes: Option<Vec<String>>,
}

#[derive(Clone, Deserialize)]
pub(crate) struct FlatHookHttp {
    url: String,
    #[serde(default)]
    headers: std::collections::BTreeMap<String, Value>,
}

pub(crate) fn flat_hook_client() -> Result<Client, &'static str> {
    Client::builder().use_rustls_tls().no_proxy().referer(false)
        .retry(reqwest::retry::never()).redirect(Policy::none()).build()
        .map_err(|_| "cannot initialize flat Hook HTTP client")
}

impl FlatHookHttp {
    fn validated_headers(&self) -> Result<Vec<(HeaderName, &Value)>, &'static str> {
        let mut names = HashSet::new();
        self.headers.iter().map(|(name, value)| {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| "hooks: invalid HTTP header name")?;
            if !names.insert(name.clone()) || matches!(name.as_str(),
                "host" | "content-length" | "transfer-encoding" | "connection" | "content-type")
            {
                return Err("hooks: duplicate or reserved HTTP header");
            }
            let sealed = value.as_object().is_some_and(|fields| {
                fields.len() == 1 && fields.get("$secret").is_some_and(Value::is_object)
            });
            if !sealed && (matches!(name.as_str(), "authorization" | "cookie" | "proxy-authorization")
                || !value.as_str().is_some_and(|s| HeaderValue::from_str(s).is_ok()))
            {
                return Err("hooks: invalid or unsealed HTTP header value");
            }
            Ok((name, value))
        }).collect()
    }

    fn diagnostic_title(&self, secrets: &SecretCodec, config: &Map<String, Value>, title: &str) -> String {
        use crate::secrets::redaction::{MARK, OutputRedactor, secret_values};

        let open = |value: &Value| secrets.open_string(value).ok().map(Zeroizing::new);
        let (mut values, blocked) = secret_values(config, &open);
        if blocked {
            return MARK.into();
        }
        for (name, value) in &self.headers {
            let name = name.to_ascii_lowercase();
            if !matches!(name.as_str(), "authorization" | "proxy-authorization" | "cookie") {
                continue;
            }
            let Some(header) = open(value) else { return MARK.into() };
            if name == "cookie" {
                for pair in header.split(';') {
                    let Some((key, value)) = pair.trim().split_once('=') else { return MARK.into() };
                    if key.trim().is_empty() {
                        return MARK.into();
                    }
                    values.push(Zeroizing::new(value.trim().trim_matches('"').to_owned()));
                }
            } else {
                let Some((scheme, value)) = header.split_once(' ') else { return MARK.into() };
                let value = value.trim();
                if !scheme.eq_ignore_ascii_case("bearer")
                    || value.is_empty() || value.chars().any(char::is_whitespace)
                {
                    return MARK.into();
                }
                values.push(Zeroizing::new(value.to_owned()));
            }
        }
        OutputRedactor::from_values(values).text(title)
    }

    pub(crate) fn request(
        &self, client: &Client, secrets: &SecretCodec,
    ) -> Result<reqwest::RequestBuilder, Failure> {
        let endpoint = parse_http_endpoint(&self.url).ok_or(Failure::Unreachable)?;
        let mut headers = HeaderMap::new();
        for (name, value) in self.validated_headers().map_err(|_| Failure::AuthSecret)? {
            let header = if let Some(text) = value.as_str() {
                HeaderValue::from_str(text)
            } else {
                let text = Zeroizing::new(secrets.open_string(value).map_err(|_| Failure::AuthSecret)?);
                HeaderValue::from_str(text.as_str())
            };
            let mut header = header.map_err(|_| Failure::AuthSecret)?;
            header.set_sensitive(!value.is_string());
            headers.insert(name, header);
        }
        Ok(client.post(endpoint).headers(headers))
    }
}

pub(crate) struct IdleHook {
    pub(crate) id: String,
    pub(crate) http: FlatHookHttp,
    pub(crate) timeout: Duration,
    pub(crate) max_retries: u64,
}

pub(crate) fn idle_hooks(config: &serde_json::Map<String, Value>) -> Vec<IdleHook> {
    config.get("hooks").and_then(Value::as_array).into_iter().flatten()
        .filter_map(|value| {
            let hook = FlatHook::deserialize(value).ok()?;
            if !matches!((hook.event, hook.mode), (FlatEvent::SessionIdle, FlatMode::Async)) {
                return None;
            }
            Some(IdleHook {
                id: hook.id,
                http: hook.http,
                timeout: Duration::try_from_secs_f64(hook.timeout_s.unwrap_or(5.0)).ok()?
                    .max(Duration::from_nanos(1)),
                max_retries: hook.max_retries.unwrap_or_default(),
            })
        }).collect()
}

fn provided_hook_field<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum FlatEvent { StepBoundary, PreTool, Approval, PreCompact, Stop, SessionIdle }

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum FlatMode { Sync, Async }

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum FlatFailure { Pass, Fail, Deny }

fn valid_state_fields(fields: &[String]) -> bool {
    let mut seen = HashSet::new();
    !fields.is_empty() && fields.iter().all(|field| !field.trim().is_empty() && seen.insert(field))
}

pub(crate) fn validate_submit_config(config: &Value) -> Result<(), &'static str> {
    let Some(hooks) = config.get("hooks") else { return Ok(()) };
    let flat = Vec::<FlatHook>::deserialize(hooks).map_err(|_| "hooks: invalid flat declaration")?;
    let mut ids = HashSet::new();
    for hook in flat {
        if hook.id.trim().is_empty() || hook.id.bytes().any(|byte| byte.is_ascii_control())
            || !ids.insert(hook.id.clone())
        {
            return Err("hooks: invalid or duplicate handler id");
        }
        hook.http.validated_headers()?;
        if parse_http_endpoint(&hook.http.url).is_none() {
            return Err("hooks: url must be an HTTP(S) endpoint");
        }
        if hook.timeout_s.is_some_and(|timeout| {
            timeout <= 0.0 || Duration::try_from_secs_f64(timeout).is_err()
        }) {
            return Err("hooks: timeout_s must be positive and finite");
        }
        let valid_event = match (hook.mode, hook.event, hook.on_failure) {
            (FlatMode::Sync, FlatEvent::PreTool | FlatEvent::Approval,
                Some(FlatFailure::Pass | FlatFailure::Deny))
            | (FlatMode::Sync, FlatEvent::StepBoundary | FlatEvent::PreCompact | FlatEvent::Stop,
                Some(FlatFailure::Pass | FlatFailure::Fail)) => {
                hook.timeout_s.is_some() && hook.max_retries.is_none()
            }
            (FlatMode::Async, FlatEvent::SessionIdle, None) => {
                hook.max_retries.is_none_or(|count| count <= 9_007_199_254_740_991)
                    && hook.state_reads.is_none() && hook.state_writes.is_none()
            }
            _ => false,
        };
        if !valid_event {
            return Err("hooks: invalid fields for event or mode");
        }
        if hook.state_reads.as_ref().is_some_and(|reads| {
            reads.len() != 1 || !reads.get(&hook.id).is_some_and(|fields| valid_state_fields(fields))
        }) || hook.state_writes.as_deref().is_some_and(|fields| !valid_state_fields(fields)) {
            return Err("hooks: invalid state declaration");
        }
    }
    Ok(())
}

struct BoundPreCompact<'a, S> {
    http: &'a PreCompactHttp,
    store: &'a S,
    product_id: &'a str,
    secrets: &'a SecretCodec,
}

impl<S: ConfigProvenanceStore> PreCompactHook for BoundPreCompact<'_, S> {
    fn consult<'a>(
        &'a self,
        request: PreCompactRequest<'a>,
    ) -> Option<PortFuture<'a, Result<PreCompactOutcome, PortError>>> {
        let hooks = request.config.value.get("hooks")?;
        let handlers = sync_handlers(hooks, "pre_compact");
        if handlers.as_ref().is_ok_and(Vec::is_empty) { return None }
        Some(Box::pin(async move {
            // All providers require parent_agent_id IS NULL and a current product
            // source for this exact config_seq. Other roles are disabled here.
            let provenance = self.store.config_provenance(ConfigProvenanceScope {
                product_id: self.product_id,
                session_id: &request.run.session_id,
                agent_id: &request.run.agent_id,
                config_seq: request.config.source_seq,
            }).await?;
            if provenance.is_none() {
                return Ok(PreCompactOutcome::Continue(Vec::new()));
            }
            Ok(PreCompactHttp::compact_outcome(
                self.http.consult_main(
                    self.product_id, self.secrets, request, handlers?, request.hook_states,
                ).await,
            ))
        }))
    }
    fn step_boundary<'a>(
        &'a self, request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<StepBoundaryOutcome, PortError>> {
        Box::pin(async move {
            Ok(self.step_boundary_with_state(request).await?.map(|consult| consult.injections))
        })
    }

    fn step_boundary_with_state<'a>(
        &'a self, request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<BoundaryOutcome, PortError>> {
        Box::pin(self.http.consult_boundary(self.product_id, self.secrets, request))
    }

    fn stop_gate<'a>(
        &'a self, request: StopGateRequest<'a>,
    ) -> Option<StopGatePort<'a>> {
        Some(Box::pin(async move {
            let states = request.hook_states;
            Ok(PreCompactHttp::stop_outcome(
                self.http.consult_stop(self.product_id, self.secrets, request, states).await?,
            ))
        }))
    }

}

pub(crate) struct Handler {
    pub(crate) id: String,
    pub(crate) http: FlatHookHttp,
    pub(crate) timeout_s: f64,
    pub(crate) on_failure: OnFailure,
    /// HK-15: the committed fields this handler reads back, by source id. A
    /// synchronous handler may only name itself, so the map has at most one
    /// key, equal to `id`.
    pub(crate) state_reads: Option<BTreeMap<String, Vec<String>>>,
    /// HK-15: the fields this handler may write. Without it every state update
    /// in an answer is invalid.
    pub(crate) state_writes: Option<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnFailure {
    Pass,
    Fail,
}

impl Handler {
    pub(crate) fn timeout(&self) -> Duration {
        Duration::try_from_secs_f64(self.timeout_s)
            .expect("validated callback timeout")
            .max(Duration::from_nanos(1))
    }

    /// HK-15: a handler's `state_reads` may only name its own id. Admission
    /// (`validate_submit_config`) already refuses anything else; this is the
    /// construction-time restatement, so a declaration that reached this point
    /// through another path cannot read another handler's state.
    pub(crate) fn assert_state_declaration(&self) {
        assert!(
            self.state_reads.as_ref().is_none_or(|reads| {
                reads.len() == 1 && reads.contains_key(&self.id)
            }),
            "hooks: a synchronous handler reads only its own state"
        );
    }
}

fn transport_failure(error: reqwest::Error) -> Failure {
    if error.is_timeout() {
        Failure::Timeout
    } else if error.is_redirect() {
        Failure::InvalidResponse
    } else {
        Failure::Unreachable
    }
}

/// HK-15: the top-level `state` of a synchronous answer: omitted, `null` or an
/// object, on one path for every action. An omitted field never reaches this
/// function (`#[serde(default)]` supplies `None`), so an explicit `null` arrives
/// here as `Value::Null` and stays distinguishable from "absent" — the two mean
/// different things (`null` clears the handler's state, an omitted field keeps
/// it). `Option::deserialize` would fold the one into the other. Any other type
/// is an invalid response.
pub(crate) fn optional_hook_state<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    let state = Value::deserialize(deserializer)?;
    if state.is_object() || state.is_null() {
        Ok(Some(state))
    } else {
        Err(serde::de::Error::custom("state must be an object or null"))
    }
}

/// HK-15: an answer without any state update. Kept private on purpose: the
/// only way to attach a `state` is through a parser, which refuses every shape
/// the contract does not declare.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HookReply<T> {
    pub(crate) answer: T,
    /// `Some(object)` replaces the handler's whole state, `Some(null)` clears
    /// it, `None` keeps the committed state.
    pub(crate) state: Option<Value>,
}

#[derive(Debug, PartialEq, Eq)]
struct CompactInjection {
    text: String,
    title: Option<String>,
}

fn parse_flat_compact_reply(body: &[u8]) -> Result<HookReply<Option<CompactInjection>>, Failure> {
    #[derive(Deserialize)]
    #[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
    enum Reply {
        Pass {
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Inject {
            text: String,
            #[serde(default, deserialize_with = "provided_hook_field")]
            title: Option<String>,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
    }
    match serde_json::from_slice(body).map_err(|_| Failure::InvalidResponse)? {
        Reply::Pass { state } => Ok(HookReply { answer: None, state }),
        Reply::Inject { text, title, state }
            if title.as_ref().is_none_or(|title| !title.trim().is_empty()) =>
        {
            let answer = flat_reply_text(text)?.map(|text| CompactInjection { text, title });
            Ok(HookReply { answer, state })
        }
        Reply::Inject { .. } => Err(Failure::InvalidResponse),
    }
}

pub(crate) fn parse_flat_stop_reply(body: &[u8]) -> Result<HookReply<Option<String>>, Failure> {
    #[derive(Deserialize)]
    #[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
    enum Reply {
        Pass {
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Veto {
            text: String,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
    }
    match serde_json::from_slice(body).map_err(|_| Failure::InvalidResponse)? {
        Reply::Pass { state } => Ok(HookReply { answer: None, state }),
        Reply::Veto { text, state } => Ok(HookReply { answer: flat_reply_text(text)?, state }),
    }
}

fn flat_reply_text(text: String) -> Result<Option<String>, Failure> {
    if text.trim().is_empty() || text.chars().count() > MAX_INJECTION_CHARS {
        return Err(Failure::InvalidResponse);
    }
    Ok(Some(text))
}

pub(crate) fn parse_flat_boundary_reply(
    body: &[u8],
) -> Result<HookReply<Option<(String, String)>>, Failure> {
    #[derive(Deserialize)]
    #[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
    enum Reply {
        Pass {
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
        Inject {
            title: String,
            text: String,
            #[serde(default, deserialize_with = "optional_hook_state")]
            state: Option<Value>,
        },
    }
    match serde_json::from_slice(body).map_err(|_| Failure::InvalidResponse)? {
        Reply::Pass { state } => Ok(HookReply { answer: None, state }),
        Reply::Inject { title, text, state }
            if !title.trim().is_empty() && !text.trim().is_empty()
                && text.chars().count() <= MAX_INJECTION_CHARS => {
            Ok(HookReply { answer: Some((title, text)), state })
        }
        Reply::Inject { .. } => Err(Failure::InvalidResponse),
    }
}

#[cfg(test)]
mod tests;
