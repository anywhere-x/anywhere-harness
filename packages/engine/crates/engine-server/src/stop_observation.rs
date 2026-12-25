//! S-05: preserve the captured prefix of a single model attempt.

use std::time::Duration;

use anywhere_engine_store::store::{PartialSource, StopPartialOutput};
use tokio::time::timeout;

use crate::message_bus::{LiveBinding, LiveSnapshot, MessageBus, Target, live::LiveKind};

const SNAPSHOT_BUDGET: Duration = Duration::from_millis(250);

pub(crate) async fn capture(bus: &dyn MessageBus, target: Target<'_>) -> Option<StopPartialOutput> {
    let (binding, snapshot) = timeout(SNAPSHOT_BUDGET, bus.stop_snapshot(target))
        .await
        .ok()?
        .ok()??;
    partial_output(binding, snapshot)
}

fn partial_output(binding: LiveBinding, snapshot: LiveSnapshot) -> Option<StopPartialOutput> {
    let mut run_id = None;
    let mut latest = (0, 0);
    for item in snapshot.items.values() {
        if run_id.is_some_and(|id| id != item.run_id.as_str()) {
            return None;
        }
        run_id = Some(item.run_id.as_str());
        if let Some(attempt) = model_attempt(&item.details) {
            latest = latest.max((item.step, attempt));
        }
    }
    let (step, attempt) = latest;
    if step == 0 || attempt == 0 || binding.owner.is_empty() {
        return None;
    }
    let run_id = run_id?.to_owned();
    let mut text = None;
    let mut reasoning = None;
    let mut has_tool_delta = false;
    for item in snapshot.items.into_values() {
        if item.step != step || model_attempt(&item.details) != Some(attempt) {
            continue;
        }
        match item.details {
            LiveKind::Text { text: value, .. } => {
                if text.replace(value).is_some() {
                    return None;
                }
            }
            LiveKind::Thinking { text: value, .. } => {
                if reasoning.replace(value).is_some() {
                    return None;
                }
            }
            LiveKind::ModelToolEvidence { .. } => has_tool_delta = true,
            _ => {}
        }
    }
    let text = text.unwrap_or_default();
    let reasoning = reasoning.unwrap_or_default();
    if text.is_empty() && reasoning.is_empty() && !has_tool_delta {
        return None;
    }
    Some(StopPartialOutput {
        run_id,
        step,
        attempt,
        lease_witness: binding.owner,
        text,
        reasoning,
        has_tool_delta,
        // CF-30: this process holds no buffered answer, so the only text available
        // is the live display, which RunLive already masked on delivery. Declaring
        // that origin keeps the captured fragment, tells the public cards not to
        // replace it a second time, and never pretends it is the private original.
        source: PartialSource::LiveDisplay,
    })
}

fn model_attempt(kind: &LiveKind) -> Option<u64> {
    match kind {
        LiveKind::Text { attempt, .. }
        | LiveKind::Thinking { attempt, .. }
        | LiveKind::ModelAttempt { attempt }
        | LiveKind::ModelToolEvidence { attempt }
        | LiveKind::ModelRetryWait { attempt, .. } => Some(*attempt),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message_bus::live::{LiveItem, LiveStats};

    fn text(attempt: u64, value: &str) -> LiveKind {
        LiveKind::Text {
            attempt,
            text: value.into(),
            stats: LiveStats {
                first_token_ms: None,
                output_tokens: 0,
                tokens_per_s: None,
                estimated: true,
            },
        }
    }

    fn capture_items(items: impl IntoIterator<Item = (&'static str, &'static str, u64, LiveKind)>) -> Option<StopPartialOutput> {
        let items = items.into_iter().map(|(key, run_id, step, details)| {
            (key.into(), LiveItem { key: key.into(), run_id: run_id.into(), step, started_at: 1.0, details })
        }).collect();
        partial_output(
            LiveBinding { incarnation: "bus".into(), version: "binding".into(), owner: "owner".into() },
            LiveSnapshot { rev: 1, items },
        )
    }

    #[test]
    fn stop_uses_only_current_step_and_attempt() {
        let partial = capture_items([
            ("earlier-step", "run", 1, text(3, "past")),
            ("earlier-attempt", "run", 2, text(1, "failed")),
            ("current", "run", 2, text(2, "café")),
            ("retry", "run", 2, LiveKind::ModelRetryWait { attempt: 2, remaining_s: 1 }),
        ]).unwrap();
        assert_eq!((&*partial.run_id, partial.step, partial.attempt, &*partial.text), ("run", 2, 2, "café"));
        assert_eq!(partial.lease_witness, "owner");
    }

    // @proves S-05 CF-30
    // The live document holds text RunLive already masked on delivery. The capture
    // keeps that fragment and declares it a display copy, so nobody re-masks it a
    // second time and nobody reads it back as private model output.
    #[test]
    fn a_live_capture_keeps_the_masked_fragment_and_declares_it_a_display_copy() {
        let partial = capture_items([
            ("text", "run", 1, text(1, "answer [redacted]")),
            ("thinking", "run", 1, LiveKind::Thinking {
                attempt: 1,
                text: "thought [redacted]".into(),
                stats: LiveStats { first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: true },
                ended_at: None,
            }),
        ]).unwrap();
        assert_eq!(partial.text, "answer [redacted]");
        assert_eq!(partial.reasoning, "thought [redacted]");
        assert_eq!(partial.source, PartialSource::LiveDisplay);
    }

    // @proves S-05 CF-30
    // Tool-only evidence keeps its progress with the same declared origin.
    #[test]
    fn a_tool_only_capture_keeps_the_same_origin() {
        let partial = capture_items([("tool", "run", 1, LiveKind::ModelToolEvidence { attempt: 1 })]).unwrap();
        assert!(partial.has_tool_delta);
        assert_eq!(partial.source, PartialSource::LiveDisplay);
    }

    #[test]
    fn tool_only_is_evidence_but_idle_fresh_attempt_is_not() {
        let partial = capture_items([("tool", "run", 1, LiveKind::ModelToolEvidence { attempt: 1 })]).unwrap();
        assert!(partial.has_tool_delta);
        assert!(partial.text.is_empty() && partial.reasoning.is_empty());
        assert!(capture_items([
            ("failed", "run", 1, text(1, "failed text")),
            ("new", "run", 1, LiveKind::ModelAttempt { attempt: 2 }),
        ]).is_none());
    }

    #[test]
    fn inconsistent_run_identity_cannot_supply_partial_output() {
        assert!(capture_items([
            ("old", "previous-run", 1, text(1, "past")),
            ("new", "new-run", 1, text(1, "current")),
        ]).is_none());
    }
}
