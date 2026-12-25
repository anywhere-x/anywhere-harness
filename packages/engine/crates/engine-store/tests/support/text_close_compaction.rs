//! Shared shapes for the CP-13 text-only final batch contract. PostgreSQL and
//! MySQL run the same batches; only the fixture and the durable-fact reads differ.
//!
//! "Text-only final batch": the step's start, a completed model call with a
//! non-empty reply and no tool calls, the completed step end and the Run's
//! `model_completed` end, committed as one batch (C-03). The commit gate must
//! refuse it while a manual compaction is pending, so the Runtime falls back to
//! the ordinary close that reads the request first.

use anywhere_engine_store::store::{RunCommitRow, RunRowKind};
use serde_json::{Value, json};

/// A fresh text-only final batch. Source keys carry `tag` so one Run can hold
/// several distinct steps (the ordinary close after a refusal).
pub fn text_close_batch(tag: &str, reply: &str) -> Vec<RunCommitRow> {
    vec![
        row(
            RunRowKind::StepStarted,
            &format!("{tag}-started"),
            json!({}),
        ),
        model_call(tag, reply, vec![]),
        row(
            RunRowKind::StepEnded,
            &format!("{tag}-step-end"),
            json!({"outcome": "completed"}),
        ),
        run_ended(tag),
    ]
}

/// The model call of a text-only final batch, on its own: the Runtime's fallback
/// after the gate refused the combined batch persists the reply first.
pub fn model_call(tag: &str, reply: &str, tool_calls: Vec<Value>) -> RunCommitRow {
    row(
        RunRowKind::ModelCall,
        &format!("{tag}-model"),
        json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": reply, "tool_calls": tool_calls},
        }),
    )
}

pub fn run_ended(tag: &str) -> RunCommitRow {
    row(
        RunRowKind::RunEnded,
        &format!("{tag}-run-end"),
        json!({
            "outcome": "completed",
            "stop_reason": {"kind": "model_completed", "text": "Complete"},
        }),
    )
}

/// The ordinary close: the step end and the Run end, after the model call was
/// already committed on its own. It is not a text-only final batch.
pub fn ordinary_close(tag: &str) -> Vec<RunCommitRow> {
    vec![
        row(
            RunRowKind::StepEnded,
            &format!("{tag}-step-end"),
            json!({"outcome": "completed"}),
        ),
        run_ended(tag),
    ]
}

/// The ordinary close of a step that used one synchronous tool (C-05: the tool
/// end rides with the step end).
pub fn tooled_close(tag: &str) -> Vec<RunCommitRow> {
    vec![
        row(
            RunRowKind::ToolDispatched,
            &format!("{tag}-dispatch"),
            json!({"call_id": format!("{tag}-tool"), "arguments": {}, "allow_basis": {}}),
        ),
        row(
            RunRowKind::ToolEnded,
            &format!("{tag}-tool-end"),
            json!({
                "call_id": format!("{tag}-tool"), "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": format!("{tag}-tool"), "content": "result"},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            &format!("{tag}-step-end"),
            json!({"outcome": "completed"}),
        ),
        run_ended(tag),
    ]
}

pub fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}
