use std::{collections::BTreeMap, future::Future};

use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{
    ProductSource, RunCommitRow, RunRowKind, RunVersion, StoreError,
    admission::VerifiedProduct,
    commit::projection::{OpenPointers, ToolPointer},
    journal::checked_fields,
    valid_identifier,
};

pub(crate) mod partial;
pub use partial::{PARTIAL_SOURCE_LIVE_DISPLAY, PartialSource, StopPartialOutput};

/// Product stop admission for a single agent (SK-05, S-05). The server supplies
/// the verified product and its own node identity.
#[derive(Clone, Copy)]
pub struct StopAgent<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub holder: &'a str,
}

#[derive(Debug, Eq, PartialEq)]
pub enum StopOutcome {
    Idle,
    Accepted {
        /// The Run closed by this transaction, for cancelling only that execution.
        run_id: String,
        /// The committed Journal sequence and document revision, for observation.
        version: RunVersion,
        /// An eligible user input was pending at the end of the stop transaction.
        wake: bool,
        /// The terminal batch durably queued a return result for the parent.
        result_delivery_queued: bool,
        /// This stop ended the last active Run of its product and session.
        session_became_idle: bool,
    },
}

pub(crate) struct ClosedRun {
    pub(crate) run_id: String,
    pub(crate) version: RunVersion,
    pub(crate) result_delivery_queued: bool,
    pub(crate) session_became_idle: bool,
}

pub trait StopStore: Send + Sync {
    fn stop_agent(
        &self,
        request: StopAgent<'_>,
    ) -> impl Future<Output = Result<StopOutcome, StoreError>> + Send {
        self.stop_agent_with_partial(request, None)
    }

    /// S-05. The authorized stop is independent of optional live evidence.
    fn stop_agent_with_partial(
        &self,
        request: StopAgent<'_>,
        partial: Option<&StopPartialOutput>,
    ) -> impl Future<Output = Result<StopOutcome, StoreError>> + Send;

    /// Close only the named Run, checking its identity inside the write transaction.
    fn stop_run_with_partial(
        &self,
        request: StopAgent<'_>,
        run_id: &str,
        partial: Option<&StopPartialOutput>,
    ) -> impl Future<Output = Result<StopOutcome, StoreError>> + Send;
}

pub(crate) struct StopRequest {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) holder: String,
    expected_run: Option<String>,
}

impl TryFrom<StopAgent<'_>> for StopRequest {
    type Error = StoreError;

    fn try_from(request: StopAgent<'_>) -> Result<Self, StoreError> {
        let product = request.product;
        if ![
            request.session_id,
            request.agent_id,
            request.holder,
            product.product_id,
        ]
        .into_iter()
        .all(valid_identifier)
            || product.product_auth_version <= 0
            || product.product_key_version <= 0
            || !product.expires_at.is_finite()
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(Self {
            product: VerifiedProduct {
                id: product.product_id.to_owned(),
                auth_version: product.product_auth_version,
                key_version: product.product_key_version,
                expires_at: product.expires_at,
            },
            session_id: request.session_id.to_owned(),
            agent_id: request.agent_id.to_owned(),
            holder: request.holder.to_owned(),
            expected_run: None,
        })
    }
}

impl StopRequest {
    pub(crate) fn for_run(request: StopAgent<'_>, run_id: &str) -> Result<Self, StoreError> {
        if !valid_identifier(run_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let mut request = Self::try_from(request)?;
        request.expected_run = Some(run_id.to_owned());
        Ok(request)
    }

    pub(crate) fn needs_close(
        &self,
        authorized: bool,
        owner: Option<&str>,
        archived: bool,
        status: Option<&str>,
        active_run: Option<&str>,
    ) -> Result<bool, StoreError> {
        if !authorized {
            return Err(StoreError::UnverifiedProduct);
        }
        if owner.ok_or(StoreError::AgentNotFound)? != self.product.id {
            return Err(StoreError::Forbidden);
        }
        if archived {
            return Err(StoreError::SessionArchived);
        }
        match status {
            Some("idle") => Ok(false),
            Some("running") => Ok(self
                .expected_run
                .as_deref()
                .is_none_or(|run| Some(run) == active_run)),
            // Suspended Runs need cancellation through the shared resolve writer.
            _ => Err(StoreError::InconsistentState),
        }
    }
}

/// Convert the dispatch and terminal event times to the M-10 tool duration.
pub fn tool_duration_ms(dispatched_at: f64, ended_at: f64) -> Option<f64> {
    let duration = (ended_at - dispatched_at) * 1_000.0;
    (dispatched_at > 0.0 && duration.is_finite() && duration >= 0.0).then_some(duration)
}

pub(crate) type StopDispatchFact = (i64, Option<String>, f64);

pub(crate) fn unfinished_dispatch_sequences(open: &OpenPointers) -> Result<Vec<i64>, StoreError> {
    open.tools
        .iter()
        .filter(|tool| tool.ended.is_none())
        .filter_map(|tool| tool.dispatched)
        .map(|seq| i64::try_from(seq).map_err(|_| StoreError::InconsistentState))
        .collect()
}

/// Initiator declared by a trusted stop producer. The product port always uses
/// `User`. A parent-directed stop must come from the authorized delivery boundary.
#[derive(Clone, Copy)]
pub enum StopInitiator {
    User,
    Parent,
}

impl StopInitiator {
    pub(crate) fn close_step(
        self,
        run_id: &str,
        open: &OpenPointers,
        model: Option<(&str, &str, i64)>,
        dispatches: Vec<StopDispatchFact>,
        timestamp: f64,
    ) -> Result<Vec<RunCommitRow>, StoreError> {
        let mut rows = self.cancel_blocks(open).collect::<Vec<_>>();
        if open.tools.iter().any(|tool| tool.ended.is_none()) {
            let (content, digest, format) = model.ok_or(StoreError::InconsistentState)?;
            let fact = checked_fields(content, digest, format)?;
            let message = raw_field(&fact, "message")?;
            let message: BTreeMap<String, &RawValue> =
                serde_json::from_str(message).map_err(|_| StoreError::InconsistentState)?;
            let calls: Vec<BTreeMap<String, &RawValue>> =
                serde_json::from_str(raw_field(&message, "tool_calls")?)
                    .map_err(|_| StoreError::InconsistentState)?;
            if calls.len() != open.tools.len() {
                return Err(StoreError::InconsistentState);
            }
            let mut dispatches: BTreeMap<_, _> = dispatches
                .into_iter()
                .map(|(seq, call, at)| (seq, (call, at)))
                .collect();
            for (tool, call) in open.tools.iter().zip(calls) {
                let id: String = serde_json::from_str(raw_field(&call, "id")?)
                    .map_err(|_| StoreError::InconsistentState)?;
                if id != tool.call_id {
                    return Err(StoreError::InconsistentState);
                }
                if tool.ended.is_some() {
                    continue;
                }
                let name: String = serde_json::from_str(raw_field(&call, "name")?)
                    .map_err(|_| StoreError::InconsistentState)?;
                let dispatched_at = tool
                    .dispatched
                    .map(|seq| {
                        let seq = i64::try_from(seq).map_err(|_| StoreError::InconsistentState)?;
                        let (call, at) = dispatches
                            .remove(&seq)
                            .ok_or(StoreError::InconsistentState)?;
                        if call.as_deref() != Some(id.as_str()) || !at.is_finite() {
                            return Err(StoreError::InconsistentState);
                        }
                        Ok(at)
                    })
                    .transpose()?;
                rows.push(self.stop_tool(run_id, tool, &name, timestamp, dispatched_at));
            }
            if !dispatches.is_empty() {
                return Err(StoreError::InconsistentState);
            }
        }
        rows.push(step_ended(run_id));
        Ok(rows)
    }

    pub(crate) fn cancel_blocks(
        self,
        open: &OpenPointers,
    ) -> impl Iterator<Item = RunCommitRow> + '_ {
        open.tools.iter().filter_map(|tool| {
            let block = tool.block.as_ref().filter(|block| block.ended.is_none())?;
            Some(
                block
                    .block
                    .kind
                    .cancelled()
                    .row(&block.block.block_id, &tool.call_id),
            )
        })
    }

    pub(crate) fn stop_tool(
        self,
        run_id: &str,
        tool: &ToolPointer,
        name: &str,
        timestamp: f64,
        dispatched_at: Option<f64>,
    ) -> RunCommitRow {
        if tool
            .block
            .as_ref()
            .is_some_and(|block| block.ended.is_none() && block.block.kind.is_approval())
        {
            self.approval_cancelled(run_id, &tool.call_id, name, timestamp)
        } else {
            self.tool_ended(run_id, &tool.call_id, name, timestamp, dispatched_at)
        }
    }

    fn declaration(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::User => ("user", "user_stopped", "was stopped by the user."),
            Self::Parent => (
                "parent",
                "parent_stopped",
                "was stopped by the parent agent.",
            ),
        }
    }

    pub(crate) fn tool_ended(
        self,
        run_id: &str,
        call_id: &str,
        name: &str,
        timestamp: f64,
        dispatched_at: Option<f64>,
    ) -> RunCommitRow {
        let (by, _, reason) = self.declaration();
        let (interruption, detail) = match dispatched_at {
            Some(_) => (
                "unknown",
                "The tool call was dispatched, but its result is unknown.",
            ),
            None => (
                "not_started",
                "The tool call was not dispatched or executed.",
            ),
        };
        let message_text = format!("The run {reason} {detail}");
        let mut message = json!({
            "role": "tool", "content": "", "timestamp": timestamp, "metadata": {},
            "tool_call_id": call_id, "tool_name": name, "is_error": true,
            "execution_time_ms": 0, "attachments": [], "outcome": "interrupted",
            "system_reminders": [reminder("tool_interrupted", "Tool Interrupted", &message_text, by, timestamp)],
        });
        if let Some(duration) = dispatched_at.and_then(|start| tool_duration_ms(start, timestamp)) {
            message["duration_ms"] = json!(duration);
        }
        let mut content = json!({
            "call_id": call_id, "outcome": "interrupted", "interruption": interruption,
            "stopped_by": by, "message": message,
        });
        if dispatched_at.is_some() {
            content["error"] = json!({
                "code": "RESULT_UNKNOWN",
                "detail": "The operation may have executed. Verify its effect before starting another request.",
                "dispatch_stage": "sent", "result_certainty": "unknown",
            });
        }
        stop_row(run_id, RunRowKind::ToolEnded, call_id, content)
    }

    pub(crate) fn approval_cancelled(
        self,
        run_id: &str,
        call_id: &str,
        name: &str,
        timestamp: f64,
    ) -> RunCommitRow {
        let (by, _, reason) = self.declaration();
        let text =
            format!("The run {reason} Approval was cancelled, and the tool was not executed.");
        stop_row(
            run_id,
            RunRowKind::ToolEnded,
            call_id,
            json!({
                "call_id": call_id, "outcome": "denied", "stopped_by": by,
                "deny_basis": {"basis": "approval", "outcome": "cancelled"},
                "message": {"role": "tool", "content": "", "timestamp": timestamp, "metadata": {},
                    "tool_call_id": call_id, "tool_name": name, "is_error": true,
                    "execution_time_ms": 0, "attachments": [], "outcome": "denied",
                    "system_reminders": [reminder("tool_interrupted", "Tool Interrupted", &text, by, timestamp)]},
            }),
        )
    }

    pub(crate) fn run_ended(self, run_id: &str, timestamp: f64) -> RunCommitRow {
        let (by, kind, reason) = self.declaration();
        stop_row(
            run_id,
            RunRowKind::RunEnded,
            "",
            json!({
                "outcome": "interrupted",
                "stop_reason": {"kind": kind, "text": format!("The run {reason}")},
                "message": reminder("run_interrupted", "Previous Run Interrupted", &format!("The previous run {reason}"), by, timestamp),
            }),
        )
    }
}

fn raw_field<'a>(
    fields: &BTreeMap<String, &'a RawValue>,
    name: &str,
) -> Result<&'a str, StoreError> {
    fields
        .get(name)
        .map(|field| field.get())
        .ok_or(StoreError::InconsistentState)
}

pub(crate) fn step_ended(run_id: &str) -> RunCommitRow {
    stop_row(
        run_id,
        RunRowKind::StepEnded,
        "",
        json!({"outcome": "interrupted"}),
    )
}

fn stop_row(run_id: &str, kind: RunRowKind, suffix: &str, content: Value) -> RunCommitRow {
    // The stop producer's identity is distinct from a worker's commit, including
    // a replay that arrives after the next Run has opened. Keep MySQL's index bound.
    let mut source_key = format!("stop:{}:{run_id}:{}:{suffix}", run_id.len(), kind.name());
    if source_key.chars().count() > 190 {
        let mut digest = Sha256::new();
        digest.update(b"anywhere-engine.stop-source-key.v1\0");
        digest.update(source_key.as_bytes());
        source_key = format!("stop-hash:{:x}", digest.finalize());
    }
    RunCommitRow {
        kind,
        source_key,
        content: content
            .as_object()
            .expect("stop rows are JSON objects")
            .clone(),
    }
}

fn reminder(kind: &str, title: &str, content: &str, by: &str, timestamp: f64) -> Value {
    json!({"role": "system-reminder", "kind": kind, "title": title, "content": content,
           "timestamp": timestamp, "metadata": {}, "payload": {}, "by": by})
}
