//! S-05. Optional live output for the stop transaction and its context projection.

use serde_json::{Value, json};

use crate::store::{LeaseToken, RunCommitRow, RunRowKind};

use super::{StopInitiator, reminder, step_ended, stop_row};

// Live documents have a 2 MiB serialized ceiling. The Store also enforces a
// byte bound on the strings it can durably copy from this optional snapshot.
const MAX_PARTIAL_BYTES: usize = 2 * 1024 * 1024;

/// A best-effort prefix of one model attempt, captured outside the SQL transaction.
/// `lease_witness` identifies the live owner. It is never a SQL credential.
#[derive(Clone)]
pub struct StopPartialOutput {
    pub run_id: String,
    pub step: u64,
    pub attempt: u64,
    pub lease_witness: String,
    pub text: String,
    pub reasoning: String,
    pub has_tool_delta: bool,
    /// CF-30. Where `text` / `reasoning` came from. The producer declares it;
    /// the Store never carries a second copy of the body.
    pub source: PartialSource,
}

/// CF-30. The declared origin of a stopped model output. The value is journaled
/// on the interrupted `model.call` as `partial_source`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartialSource {
    /// The stopping process held the model's buffered text: the private
    /// original. The public cards are masked with the step's replacer.
    BufferedModel,
    /// Only the live display could be collected, and that display was already
    /// masked on delivery (CF-30). What is journaled is that masked fragment,
    /// not a lossless original: the projection does not replace it a second
    /// time, and nothing may read it back as private model output.
    LiveDisplay,
}

/// The journal value of [`PartialSource::LiveDisplay`] on `model.call.partial_source`.
/// The producer (`stop`) owns it; every consumer names the source through it.
pub const PARTIAL_SOURCE_LIVE_DISPLAY: &str = "live_display";

impl PartialSource {
    /// The journal value of this source (`model.call.partial_source`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BufferedModel => "buffered_model",
            Self::LiveDisplay => PARTIAL_SOURCE_LIVE_DISPLAY,
        }
    }
}

impl StopPartialOutput {
    pub(crate) fn within_budget(&self) -> bool {
        self.text
            .len()
            .saturating_add(self.reasoning.len())
            .saturating_add(self.run_id.len())
            .saturating_add(self.lease_witness.len())
            <= MAX_PARTIAL_BYTES
    }
}

/// The caller supplies active Run facts and the previous token, if it was
/// unexpired by the database clock when replaced under the write locks.
/// An ineligible snapshot cannot fail the stop.
pub(crate) fn partial_model_rows(
    partial: Option<&StopPartialOutput>,
    previous_lease: Option<&LeaseToken>,
    run_id: &str,
    committed_step: u64,
    has_committed_model: bool,
    initiator: StopInitiator,
    timestamp: f64,
) -> Option<[RunCommitRow; 3]> {
    let partial = partial?;
    if has_committed_model
        || partial.run_id != run_id
        || Some(partial.step) != committed_step.checked_add(1)
        || i64::try_from(partial.step).is_err()
        || partial.attempt == 0
        || !timestamp.is_finite()
        || timestamp < 0.0
        || !partial.within_budget()
        || (partial.text.is_empty() && partial.reasoning.is_empty() && !partial.has_tool_delta)
        || previous_lease?.observation_owner() != partial.lease_witness
    {
        return None;
    }
    let (by, _, _) = initiator.declaration();
    let mut content = json!({
        "outcome": "interrupted", "stopped_by": by,
        "attempts": partial.attempt, "retries": [],
        "message": {
            "role": "assistant", "content": partial.text, "reasoning": partial.reasoning,
            "timestamp": timestamp, "metadata": {}, "tool_calls": [], "usage": null,
            "model": "", "finished_reason": "interrupted", "latency_ms": 0,
            "ttft_ms": 0, "throughput_tps": 0, "reasoning_ms": 0, "content_ms": 0, "tool_ms": 0,
        },
    });
    // CF-30: the producer's declaration of where this text came from travels
    // with the row. It is the only thing that says whether the text is a
    // private original or an already-masked display fragment.
    content["partial_source"] = json!(partial.source.as_str());
    Some([
        stop_row(run_id, RunRowKind::StepStarted, "", json!({})),
        stop_row(run_id, RunRowKind::ModelCall, "", content),
        step_ended(run_id),
    ])
}

pub(crate) fn declared_initiator(content: &Value) -> Option<StopInitiator> {
    match content["stopped_by"].as_str()? {
        "user" => Some(StopInitiator::User),
        "parent" => Some(StopInitiator::Parent),
        _ => None,
    }
}

pub(crate) fn matching_stop_reason(content: &Value, terminal: &Value) -> bool {
    let Some(initiator) = declared_initiator(content) else {
        return false;
    };
    let (_, reason, _) = initiator.declaration();
    terminal["outcome"] == "interrupted" && terminal["stop_reason"]["kind"] == reason
}

/// Only the model context receives the typed reminder. Journal and timeline
/// continue to read the original assistant reply from the same row.
pub(crate) fn project_interrupted_model_context(content: &Value) -> Option<Value> {
    if content["outcome"] != "interrupted" {
        return None;
    }
    let initiator = declared_initiator(content)?;
    let (by, _, _) = initiator.declaration();
    let text = match initiator {
        StopInitiator::User => "Stopped by the user; output interrupted here",
        StopInitiator::Parent => "Stopped by the main agent; output interrupted here",
    };
    let mut message = content["message"].as_object()?.clone();
    let timestamp = message
        .get("timestamp")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    message
        .entry("system_reminders")
        .or_insert_with(|| json!([]))
        .as_array_mut()?
        .push(reminder("model_interrupted", "", text, by, timestamp));
    Some(Value::Object(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    // @proves S-05 CF-30
    #[test]
    fn the_partial_source_is_journaled_and_no_second_copy_of_the_body_travels() {
        let previous = LeaseToken("token".into());
        let output = StopPartialOutput {
            run_id: "run".into(),
            step: 1,
            attempt: 1,
            // The snapshot names the owner of the credential it was taken under.
            lease_witness: previous.observation_owner(),
            text: "half a SEKRITTERM answer".into(),
            reasoning: String::new(),
            has_tool_delta: false,
            source: PartialSource::LiveDisplay,
        };
        let rows = partial_model_rows(
            Some(&output),
            Some(&previous),
            "run",
            0,
            false,
            StopInitiator::User,
            10.0,
        )
        .expect("an eligible snapshot");
        let model = &rows[1].content;
        // The declaration is the one thing that says where the text came from…
        assert_eq!(model["partial_source"], json!("live_display"));
        // …and no public copy of the body is journaled beside the message.
        assert!(model.get("public_output").is_none());
        assert_eq!(
            model["message"]["content"],
            json!("half a SEKRITTERM answer")
        );
        assert_eq!(model["message"]["tool_calls"], json!([]));
        assert_eq!(rows[0].kind, RunRowKind::StepStarted);
        assert_eq!(rows[2].kind, RunRowKind::StepEnded);
    }

    // @proves S-05 CF-30
    #[test]
    fn a_buffered_original_declares_itself_and_the_live_display_names_the_masked_fragment() {
        assert_eq!(PartialSource::BufferedModel.as_str(), "buffered_model");
        // The journal value is the one the timeline projector exempts from a
        // second replacement: both sides name it by the same constant.
        assert_eq!(
            PartialSource::LiveDisplay.as_str(),
            PARTIAL_SOURCE_LIVE_DISPLAY
        );
    }

    // @proves S-05
    #[test]
    fn the_body_counts_toward_the_durable_copy_budget() {
        let mut output = StopPartialOutput {
            run_id: "run".into(),
            step: 1,
            attempt: 1,
            lease_witness: "owner".into(),
            text: String::new(),
            reasoning: String::new(),
            has_tool_delta: true,
            source: PartialSource::BufferedModel,
        };
        assert!(output.within_budget());
        output.text = "字".repeat(MAX_PARTIAL_BYTES / 3 + 1);
        assert!(!output.within_budget(), "the body is bounded");
    }
}
