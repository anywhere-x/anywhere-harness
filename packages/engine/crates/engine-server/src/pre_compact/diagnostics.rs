use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};

use anywhere_engine_runtime::execution::PreCompactFailureKind;
use serde::Serialize;

const MAX_AGENTS: usize = 512;
const MAX_HANDLERS: usize = 64;
const MAX_ID_BYTES: usize = 512;
const MAX_REPLY_TITLE_BYTES: usize = 512;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Timing {
    StepBoundary,
    /// HK-03: the decision chain before judgement. Counts like every other
    /// synchronous timing so a product can see a broken guard hook (HK-06).
    PreTool,
    /// HK-05: the decision chain before asking a human or the AI reviewer.
    Approval,
    PreCompact,
    Stop,
}

#[derive(Clone, Default, Serialize)]
pub(super) struct CallCounts {
    call_count: u32,
    failure_count: u32,
    last_failure_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_reply_title: Option<String>,
}

pub(super) struct HookCall(Arc<Mutex<CallCounts>>);

impl HookCall {
    pub(super) fn record_reply_title(&self, title: Option<&str>) {
        self.0.lock().expect("hook call counts").last_reply_title = title.map(|title| {
            title[..title.floor_char_boundary(MAX_REPLY_TITLE_BYTES)].to_owned()
        });
    }

    pub(super) fn failed(self, reason: PreCompactFailureKind) {
        let mut counts = self.0.lock().expect("hook call counts");
        counts.failure_count = counts.failure_count.saturating_add(1);
        counts.last_failure_reason = Some(reason.as_str());
    }
}

struct HandlerRecord {
    timing: Timing,
    id: String,
    counts: Arc<Mutex<CallCounts>>,
}

struct AgentRecords {
    last_call: Instant,
    handlers: VecDeque<HandlerRecord>,
}

#[derive(Serialize)]
pub(crate) struct HookDiagnostic {
    timing: Timing,
    id: String,
    #[serde(flatten)]
    counts: CallCounts,
}

#[derive(Default)]
pub(crate) struct HookDiagnostics {
    agents: Mutex<HashMap<[String; 3], AgentRecords>>,
}

impl HookDiagnostics {
    pub(super) fn start(&self, scope: [&str; 3], timing: Timing, id: &str) -> Option<HookCall> {
        if id.len() > MAX_ID_BYTES || scope.iter().any(|part| part.len() > MAX_ID_BYTES) {
            return None;
        }
        let scope = scope.map(str::to_owned);
        let mut agents = self.agents.lock().expect("hook diagnostic agents");
        if agents.len() == MAX_AGENTS && !agents.contains_key(&scope) {
            let oldest = agents
                .iter()
                .min_by_key(|(_, agent)| agent.last_call)
                .map(|(scope, _)| scope.clone())
                .expect("bounded map is full");
            agents.remove(&oldest);
        }
        let now = Instant::now();
        let agent = agents.entry(scope).or_insert_with(|| AgentRecords {
            last_call: now,
            handlers: VecDeque::new(),
        });
        agent.last_call = now;
        let handlers = &mut agent.handlers;
        let record = handlers
            .iter()
            .position(|entry| entry.timing == timing && entry.id == id)
            .and_then(|index| handlers.remove(index))
            .unwrap_or_else(|| {
                if handlers.len() == MAX_HANDLERS {
                    handlers.pop_front();
                }
                HandlerRecord {
                    timing,
                    id: id.to_owned(),
                    counts: Arc::default(),
                }
            });
        let call = {
            let mut counts = record.counts.lock().expect("hook call counts");
            counts.call_count = counts.call_count.saturating_add(1);
            // Keep this specific record alive for a late reply without restoring
            // an evicted record or attributing its reply to a replacement.
            HookCall(record.counts.clone())
        };
        handlers.push_back(record);
        Some(call)
    }

    pub(crate) fn snapshot(&self, scope: [&str; 3]) -> Vec<HookDiagnostic> {
        if scope.iter().any(|part| part.len() > MAX_ID_BYTES) {
            return Vec::new();
        }
        let agents = self.agents.lock().expect("hook diagnostic agents");
        let Some(agent) = agents.get(&scope.map(str::to_owned)) else {
            return Vec::new();
        };
        agent
            .handlers
            .iter()
            .map(|entry| {
                let counts = entry.counts.lock().expect("hook call counts");
                HookDiagnostic {
                    timing: entry.timing,
                    id: entry.id.clone(),
                    counts: counts.clone(),
                }
            })
            .collect()
    }
}

/// R-04: the assembly's record of an engine diagnostic the Runtime hands over — a fault that
/// did not change the Run's outcome and so is not a durable fact. The kernel treats a failed
/// stop check as permission to end (K-13 "留出错信号") and lets the end through when a veto
/// could not write its notice under `on_failure: pass` (HK-14 "原因进诊断"). Both used to be
/// dropped on the floor or written to stderr; this is the in-process channel that keeps them.
///
/// The record is a bounded counter per kind: a fixed low-cardinality label, the number of
/// occurrences and the most recent occurrence. The engine's own `detail` text can quote a
/// Store error, so the engine hands over a typed reason beside it and only that fixed
/// category is kept; the text is never stored or delivered verbatim (HK-06: a diagnosis
/// never carries a configured value).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunDiagnosticKind {
    /// The stop check itself failed, so a product veto may not have been consulted.
    StopGateFault,
    /// A veto could not write its notice and its policy let the end through, so the Run
    /// ended without the veto fact.
    StopNoticeWriteFailed,
}

impl RunDiagnosticKind {
    fn label(self) -> &'static str {
        match self {
            Self::StopGateFault => "stop_gate_fault",
            Self::StopNoticeWriteFailed => "stop_notice_write_failed",
        }
    }
}

/// The bounded reason classes of a diagnostic, fixed like the hook failure reasons.
/// The Runtime fills the class at the record callback from the typed fault it raised
/// (DC-01): this assembly never reads the engine's `detail` text to decide one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunDiagnosticReason {
    /// The callback did not answer in time.
    Timeout,
    /// The callback was unreachable or answered outside its contract.
    InvalidResponse,
    /// The Store refused or could not complete the write.
    StoreError,
    /// The Run no longer holds the execution right.
    LeaseLost,
    /// Anything else the engine reported.
    Other,
}

impl From<anywhere_engine_runtime::execution::DiagnosticReason> for RunDiagnosticReason {
    fn from(reason: anywhere_engine_runtime::execution::DiagnosticReason) -> Self {
        use anywhere_engine_runtime::execution::DiagnosticReason as Reported;
        match reason {
            Reported::Timeout => Self::Timeout,
            Reported::InvalidResponse => Self::InvalidResponse,
            Reported::StoreError => Self::StoreError,
            Reported::LeaseLost => Self::LeaseLost,
            // A handler's own declared failure and a shutdown hand-off are each a
            // contained fault the record counts under the one remaining fixed label.
            // `HandlerFailed` is defensive here (A11-MINOR-3): the Runtime only
            // derives it from a `StopGateFailure`, which the kernel ends the Run
            // on instead of handing it to this channel — see the note on the
            // test `the_runtime_types_the_reason_from_the_fault_not_its_text`.
            Reported::HandlerFailed | Reported::Shutdown | Reported::Other => Self::Other,
        }
    }
}

impl RunDiagnosticReason {
    fn label(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::InvalidResponse => "invalid response",
            Self::StoreError => "store error",
            Self::LeaseLost => "lease lost",
            Self::Other => "other",
        }
    }
}

#[derive(Clone, Copy, Serialize)]
pub(crate) struct RunDiagnostic {
    /// The fixed label of what the diagnostic is about.
    kind: &'static str,
    /// Occurrences since the node started.
    count: u64,
    /// The fixed reason class of the most recent occurrence, when one was reported.
    last_reason: Option<&'static str>,
}

#[derive(Default)]
struct RunDiagnosticCounts {
    count: u64,
    last_reason: Option<RunDiagnosticReason>,
}

/// Node-wide counters: two kinds in a fixed array, so there is no unbounded key and no
/// per-Run identity to retain.
#[derive(Default)]
pub(crate) struct RunDiagnostics {
    counts: Mutex<[RunDiagnosticCounts; 2]>,
}

impl RunDiagnostics {
    /// The R-04 callback body. One lock and two integer writes, no I/O and no allocation that
    /// depends on the Run, so it is safe on the Run's own path and while the Runtime is
    /// finishing a Run. The reason arrives typed from the engine that raised the fault;
    /// the engine's own `detail` text is not an input here (DC-01).
    pub(crate) fn report(
        &self,
        kind: RunDiagnosticKind,
        reason: anywhere_engine_runtime::execution::DiagnosticReason,
    ) {
        let mut counts = self.counts.lock().unwrap_or_else(|poison| poison.into_inner());
        let entry = &mut counts[kind as usize];
        entry.count = entry.count.saturating_add(1);
        entry.last_reason = Some(RunDiagnosticReason::from(reason));
    }

    pub(crate) fn snapshot(&self) -> Vec<RunDiagnostic> {
        let counts = self.counts.lock().unwrap_or_else(|poison| poison.into_inner());
        [RunDiagnosticKind::StopGateFault, RunDiagnosticKind::StopNoticeWriteFailed]
            .into_iter()
            .enumerate()
            .map(|(index, kind)| RunDiagnostic {
                kind: kind.label(),
                count: counts[index].count,
                last_reason: counts[index].last_reason.map(RunDiagnosticReason::label),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anywhere_engine_core::PortError;
    use anywhere_engine_runtime::execution::StopGateFailure;
    use serde_json::json;

    // R-04: the record is keyed on the typed reason the Runtime hands over, so a consumer
    // never infers a class from the engine's error text (DC-01). Each typed class lands in
    // one fixed label, and the engine's own words never reach the record.
    #[test]
    fn run_diagnostics_count_by_kind_and_keep_only_a_typed_reason() {
        use anywhere_engine_runtime::execution::DiagnosticReason as Reported;
        let diagnostics = RunDiagnostics::default();
        assert_eq!(
            json!(diagnostics.snapshot()),
            json!([
                {"kind":"stop_gate_fault","count":0,"last_reason":null},
                {"kind":"stop_notice_write_failed","count":0,"last_reason":null},
            ])
        );
        diagnostics.report(RunDiagnosticKind::StopGateFault, Reported::Timeout);
        // Every typed class the engine can report maps to exactly one fixed label.
        for (reported, expected) in [
            (Reported::Timeout, RunDiagnosticReason::Timeout),
            (Reported::InvalidResponse, RunDiagnosticReason::InvalidResponse),
            (Reported::StoreError, RunDiagnosticReason::StoreError),
            (Reported::LeaseLost, RunDiagnosticReason::LeaseLost),
            (Reported::HandlerFailed, RunDiagnosticReason::Other),
            (Reported::Shutdown, RunDiagnosticReason::Other),
            (Reported::Other, RunDiagnosticReason::Other),
        ] {
            assert_eq!(RunDiagnosticReason::from(reported), expected, "{reported:?}");
        }
        diagnostics.report(RunDiagnosticKind::StopNoticeWriteFailed, Reported::StoreError);
        diagnostics.report(RunDiagnosticKind::StopNoticeWriteFailed, Reported::StoreError);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot[0].count, 1);
        assert_eq!(snapshot[0].last_reason, Some("timeout"));
        assert_eq!(snapshot[1].count, 2);
        assert_eq!(snapshot[1].last_reason, Some("store error"));
        // Nothing but the fixed labels is serialised: the record has no field for a detail.
        assert_eq!(
            serde_json::to_value(&snapshot).unwrap(),
            json!([
                {"kind":"stop_gate_fault","count":1,"last_reason":"timeout"},
                {"kind":"stop_notice_write_failed","count":2,"last_reason":"store error"},
            ])
        );
    }

    // DC-01 at the engine boundary: the Runtime decides the reason from the fault's type,
    // not from its Display text. The classes a stop gate and a veto notice can raise are
    // each named by the type that carries them.
    //
    // A11-MINOR-3: the two `StopGateFailure` assertions below cover a branch of
    // `DiagnosticReason::of_stop_gate` that no production path reaches today.
    // The only construction site (`pre_compact.rs`, `consult_stop`) returns the
    // failure as `Ok(Err(failure))`; the Runtime turns that into
    // `StopDecision::Fail` (`hooks.rs`, the `Ok(Err(failure))` arm), and the
    // kernel's `decide_stop` maps it to `Halt::Failed`. `stop_gate_error` — the
    // only input `report_diagnostic` ever reads — is assigned solely when
    // `stop_before` itself returns `Err` (`steps.rs`, `end_gate`). So a typed
    // handler failure ends the Run as failed and is never handed to this
    // diagnostic channel. The assertions stay as a lock on the classifier's
    // contract (DC-01) and as a guard should the kernel ever route a
    // `StopGateFailure` here; they do not describe a reachable event. The
    // definitions live in engine-runtime and are out of this crate's reach.
    #[test]
    fn the_runtime_types_the_reason_from_the_fault_not_its_text() {
        use anywhere_engine_runtime::execution::{DiagnosticReason as Reported, PreCompactFailureKind};
        use anywhere_engine_runtime::run_state::RunStateError;
        use anywhere_engine_store::store::StoreError;
        let gate = |error: PortError| Reported::of_stop_gate(error.as_ref());
        assert_eq!(gate(RunStateError::LeaseLost.into()), Reported::LeaseLost);
        assert_eq!(gate(RunStateError::RunEnded.into()), Reported::LeaseLost);
        assert_eq!(gate(StoreError::LeaseDenied.into()), Reported::LeaseLost);
        assert_eq!(gate(StoreError::WriteCancelled.into()), Reported::Shutdown);
        assert_eq!(gate(StoreError::AtCapacity.into()), Reported::StoreError);
        // Defensive only: `StopGateFailure` is not produced on the live path (see above).
        assert_eq!(
            gate(StopGateFailure { handler_id: "reviewer-7".into(), kind: PreCompactFailureKind::AuthSecret, reason: "cannot unseal auth secret" }.into()),
            Reported::HandlerFailed,
        );
        // A handler whose Display word is changed underneath keeps its typed class.
        // Defensive only, same unreachable branch as the assertion above.
        assert_eq!(
            gate(StopGateFailure { handler_id: "reviewer-7".into(), kind: PreCompactFailureKind::Timeout, reason: "rewritten" }.into()),
            Reported::Timeout,
        );
        assert_eq!(Reported::of_store_error(&StoreError::LeaseDenied), Reported::LeaseLost);
        assert_eq!(Reported::of_store_error(&StoreError::InconsistentState), Reported::StoreError);
    }

    // A3-3: a stop gate that failed because the Run is handing off on shutdown is a
    // shutdown, not a lost lease. The old text classifier read the io error's Display
    // string and filed it under `lease lost`; the typed reason keeps the two apart, and
    // the record folds shutdown into `other` — never into `lease lost`. Asserted on the
    // enums and the fixed labels, with the text deliberately unchanged so a regression
    // to text matching would be the only way to fail this.
    #[test]
    fn a_shutdown_hand_off_at_the_stop_gate_is_not_a_lost_lease() {
        use anywhere_engine_runtime::execution::DiagnosticReason as Reported;
        // Exactly the error `RunControl::check` raises for `StopReason::Shutdown`.
        let hand_off: PortError = std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "Run is handing off on shutdown",
        )
        .into();
        assert_eq!(Reported::of_stop_gate(hand_off.as_ref()), Reported::Shutdown);
        assert_ne!(Reported::of_stop_gate(hand_off.as_ref()), Reported::LeaseLost);
        let diagnostics = RunDiagnostics::default();
        diagnostics.report(RunDiagnosticKind::StopGateFault, Reported::of_stop_gate(hand_off.as_ref()));
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot[0].count, 1);
        assert_eq!(snapshot[0].last_reason, Some("other"));
        assert_ne!(snapshot[0].last_reason, Some("lease lost"), "shutdown is not a lost lease");
        assert_eq!(
            json!(snapshot),
            json!([
                {"kind":"stop_gate_fault","count":1,"last_reason":"other"},
                {"kind":"stop_notice_write_failed","count":0,"last_reason":null},
            ])
        );
    }

    #[test]
    fn evicts_old_handler_counters_without_attributing_their_late_failures() {
        let diagnostics = HookDiagnostics::default();
        let scope = ["product", "session", "agent"];
        let timing = Timing::StepBoundary;
        let first = diagnostics.start(scope, timing, "reused").unwrap();
        for index in 0..MAX_HANDLERS {
            diagnostics
                .start(scope, timing, &format!("handler-{index}"))
                .unwrap();
        }
        assert!(
            diagnostics
                .snapshot(scope)
                .iter()
                .all(|entry| entry.id != "reused")
        );

        diagnostics.start(scope, timing, "reused").unwrap();
        first.failed(PreCompactFailureKind::InvalidResponse);
        let records = diagnostics.snapshot(scope);
        assert_eq!(records.len(), MAX_HANDLERS);
        let replacement = records.iter().find(|entry| entry.id == "reused").unwrap();
        assert_eq!(replacement.counts.call_count, 1);
        assert_eq!(replacement.counts.failure_count, 0);
        assert_eq!(replacement.counts.last_failure_reason, None);
    }

    #[test]
    fn bounds_agent_scopes_and_identifier_bytes() {
        let diagnostics = HookDiagnostics::default();
        let timing = Timing::PreCompact;
        let scope = ["product", "session", "agent"];
        assert!(
            diagnostics
                .start(scope, timing, &"a".repeat(MAX_ID_BYTES + 1))
                .is_none()
        );
        assert!(diagnostics.snapshot(scope).is_empty());
        for index in 0..=MAX_AGENTS {
            diagnostics
                .start(
                    ["product", "session", &format!("agent-{index}")],
                    timing,
                    "handler",
                )
                .unwrap();
        }
        assert_eq!(diagnostics.agents.lock().unwrap().len(), MAX_AGENTS);
    }
}
