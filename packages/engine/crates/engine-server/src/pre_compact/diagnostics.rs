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
/// Store error, so it is classified into a fixed category and never stored or delivered
/// verbatim (HK-06: a diagnosis never carries a configured value).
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

    /// Classify an engine error text by its fixed category. Only fixed words are produced;
    /// the input is never kept. The texts are the engine's own `Display` strings, in the two
    /// shapes the Runtime hands over:
    ///
    /// * the stop gate: `hook handler failed (<reason>) at timing stop, handler …`;
    /// * a veto notice: `stop handler … could not write its veto notice: <Store error>`,
    ///   or a Run-state error when the execution right was lost meanwhile.
    fn classify(detail: &str) -> Self {
        // RunStateError::LeaseLost and StoreError::LeaseDenied.
        if detail.contains("lease is no longer held") {
            return Self::LeaseLost;
        }
        // The stop-gate failure text names the hook reason in parentheses.
        if let Some((_, reason)) = detail.split_once("hook handler failed (") {
            let reason = reason.split(')').next().unwrap_or_default();
            return match reason {
                "timeout" => Self::Timeout,
                "unreachable" | "invalid response" => Self::InvalidResponse,
                _ => Self::Other,
            };
        }
        // A notice write the Run could not make because its own window had closed.
        if detail.contains("Run is handing off on shutdown") || detail.contains("Run has ended") {
            return Self::LeaseLost;
        }
        // Any other Store error: the write itself is what failed. The backend's own
        // text is not examined and never kept.
        Self::StoreError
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
    /// finishing a Run.
    pub(crate) fn report(&self, kind: RunDiagnosticKind, detail: &str) {
        let mut counts = self.counts.lock().unwrap_or_else(|poison| poison.into_inner());
        let entry = &mut counts[kind as usize];
        entry.count = entry.count.saturating_add(1);
        entry.last_reason = Some(RunDiagnosticReason::classify(detail));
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
    use serde_json::json;

    // R-04: every engine error text the two diagnostic kinds can carry classifies into a
    // fixed reason, so the record never keeps the engine's own words.
    #[test]
    fn run_diagnostics_count_by_kind_and_keep_only_a_fixed_reason() {
        let diagnostics = RunDiagnostics::default();
        assert_eq!(
            json!(diagnostics.snapshot()),
            json!([
                {"kind":"stop_gate_fault","count":0,"last_reason":null},
                {"kind":"stop_notice_write_failed","count":0,"last_reason":null},
            ])
        );
        diagnostics.report(
            RunDiagnosticKind::StopGateFault,
            "hook handler failed (timeout) at timing stop, handler reviewer-7 declared fail",
        );
        // The real StoreError / RunStateError display texts and the hook failure reasons.
        // The exact `Display` texts of the Store and Run-state errors a notice write returns.
        for (detail, reason) in [
            ("the execution lease is no longer held", RunDiagnosticReason::LeaseLost),
            ("Run lease is no longer held", RunDiagnosticReason::LeaseLost),
            ("Run is handing off on shutdown", RunDiagnosticReason::LeaseLost),
            ("storage operation failed", RunDiagnosticReason::StoreError),
            ("temporary storage failure", RunDiagnosticReason::StoreError),
            ("storage commit outcome is unknown", RunDiagnosticReason::StoreError),
            ("invalid admission identity", RunDiagnosticReason::StoreError),
            ("request identifier already has a different fact", RunDiagnosticReason::StoreError),
        ] {
            assert_eq!(RunDiagnosticReason::classify(detail), reason, "{detail}");
        }
        // The stop-gate failure text names the hook's own fixed reason.
        for (reason, expected) in [
            ("timeout", RunDiagnosticReason::Timeout),
            ("unreachable", RunDiagnosticReason::InvalidResponse),
            ("invalid response", RunDiagnosticReason::InvalidResponse),
            ("cannot unseal auth secret", RunDiagnosticReason::Other),
        ] {
            let detail = format!(
                "hook handler failed ({reason}) at timing stop, handler reviewer-7 declared fail"
            );
            assert_eq!(RunDiagnosticReason::classify(&detail), expected, "{reason}");
        }
        let notice = "stop handler \"reviewer-7\" could not write its veto notice: storage operation failed";
        diagnostics.report(RunDiagnosticKind::StopNoticeWriteFailed, notice);
        diagnostics.report(RunDiagnosticKind::StopNoticeWriteFailed, notice);
        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot[0].count, 1);
        assert_eq!(snapshot[0].last_reason, Some("timeout"));
        assert_eq!(snapshot[1].count, 2);
        assert_eq!(snapshot[1].last_reason, Some("store error"));
        // A handler identifier appears only in the engine's text, never in the record.
        assert!(!serde_json::to_string(&snapshot).unwrap().contains("reviewer-7"));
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
