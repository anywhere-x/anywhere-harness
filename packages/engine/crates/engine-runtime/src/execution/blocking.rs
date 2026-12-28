//! A-04 / W-04 / S-04. A parked Run has no local task or lease. Store facts
//! identify the exact open tool and determine what a new owner can do with it.

use std::{collections::HashMap, time::Duration};

use anywhere_engine_core::{PortError, ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_store::store::{
    ApprovalConfig, ApprovalConfigScope, ApprovalEnd, ApprovalReviewer, ApprovedAction,
    BlockCheckpoint, BlockEnd, BlockRun, BlockStart, BlockingStore, ConfigProvenance,
    ExternalWaitBlock, InboxWaitStatus, LeaseToken, OpenedRunKind, RunCommitRow, RunCommitStore,
    RunIntakeStore, RunVersion, RunWriteGuard, StoreError, SuspendOutcome, WaitEnd, WaitResult,
    WaitStart,
};
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::{
    message_codec::decode_fields,
    run_state::{CommitIntent, IntakeError, LoadedRun, RunIdentity, RunState, RunStateError},
};

use super::{
    AdvanceOutcome, Resident, RunWrites,
    lease::StopReason,
    write::{COMMIT_WINDOW, check_commit_window},
};

/// Returned by a dispatched tool when its result will be delivered later.
#[derive(Clone, Debug, PartialEq)]
pub enum ToolSuspension {
    External {
        block: ExternalWaitBlock,
        /// Absolute product deadline in epoch seconds.
        deadline: Option<f64>,
    },
    Inbox {
        timeout: Duration,
    },
}

/// The original authorization scope of an approved action. Adapters match its
/// frozen execution facts and check current connection and product access.
pub struct ApprovedTool<'a> {
    pub block_id: &'a str,
    pub started_seq: u64,
    pub format_version: i64,
    pub action: &'a ApprovedAction,
    pub reason: &'a Map<String, Value>,
    pub provenance: &'a ConfigProvenance,
}

pub enum ApprovedToolAuthorization {
    Allow,
    Delivery {
        action: anywhere_engine_store::store::ToolDeliveryAction,
        result: ToolMessage,
    },
    InvalidParams {
        reason: String,
    },
    Deny {
        basis: Map<String, Value>,
        reason: String,
    },
}

impl ApprovedToolAuthorization {
    pub(super) fn unavailable() -> Self {
        Self::Deny {
            basis: Map::from_iter([("source".into(), json!("approval_revalidation_unavailable"))]),
            reason: "Could not revalidate permission to execute the approved action.".into(),
        }
    }
}

pub(super) enum BlockContinuation {
    Pending,
    Approved(ToolCall),
    Settled {
        result: ToolMessage,
        deny_basis: Option<Value>,
    },
}

pub(super) fn resume_call(
    proposed: &ToolCall,
    block: &BlockCheckpoint,
) -> Result<BlockContinuation, IntakeError> {
    let Some(end) = &block.end else {
        return Ok(BlockContinuation::Pending);
    };
    match (&block.start, end) {
        (
            BlockStart::Approval {
                action,
                reason,
                reviewer,
                ..
            },
            BlockEnd::Approval(end),
        ) => {
            if proposed.name != action.name {
                return Err(IntakeError::InvalidProjection);
            }
            if matches!(end, ApprovalEnd::Approved { .. }) {
                let mut call = proposed.clone();
                call.arguments = decode_fields(
                    Value::Object(action.arguments.clone()),
                    "approved.arguments",
                )
                .map_err(|_| IntakeError::InvalidProjection)?;
                call.argument_error.clear();
                return Ok(BlockContinuation::Approved(call));
            }
            let (text, shown) = denied_text(*reviewer, end, reason)?;
            let mut basis = reason.clone();
            basis.insert("source".into(), json!("approval"));
            basis.insert(
                "outcome".into(),
                json!(BlockEnd::Approval(end.clone()).outcome()),
            );
            basis.insert("responder".into(), json!(reviewer));
            if let Some(shown) = shown {
                basis.insert("reply_reason".into(), json!(shown));
            }
            Ok(BlockContinuation::Settled {
                result: ToolMessage::new(proposed, text, ToolStatus::Denied),
                deny_basis: Some(Value::Object(basis)),
            })
        }
        (BlockStart::Wait(start), BlockEnd::Wait(end)) => {
            let (text, outcome) = match (start, end) {
                (
                    WaitStart::External { .. },
                    WaitEnd::Resolved(WaitResult::External { content }),
                ) => (content.clone(), ToolStatus::Completed),
                (WaitStart::Inbox { .. }, WaitEnd::Resolved(WaitResult::Inbox)) => {
                    (inbox_ready(), ToolStatus::Completed)
                }
                (WaitStart::Inbox { .. }, WaitEnd::TimedOut) => (
                    json!({"status": "timed_out", "hint": "Waiting for the inbox timed out."}).to_string(),
                    ToolStatus::Failed,
                ),
                (WaitStart::External { block, .. }, WaitEnd::TimedOut) => (
                    // A-08: the body is the sentence the product declared when it
                    // suspended (TL-10), read back from the committed start row.
                    block.timeout_result.clone().unwrap_or_else(wait_timed_out_text),
                    ToolStatus::Failed,
                ),
                (_, WaitEnd::TimedOut) => (wait_timed_out_text(), ToolStatus::Failed),
                (_, WaitEnd::Cancelled) => ("The wait was cancelled.".into(), ToolStatus::Failed),
                _ => return Err(IntakeError::InvalidProjection),
            };
            Ok(BlockContinuation::Settled {
                result: ToolMessage::new(proposed, text, outcome),
                deny_basis: None,
            })
        }
        _ => Err(IntakeError::InvalidProjection),
    }
}

pub(super) fn approved_tool<'a>(
    block: &'a BlockCheckpoint,
    provenance: &'a ConfigProvenance,
) -> Result<ApprovedTool<'a>, IntakeError> {
    let BlockStart::Approval { action, reason, .. } = &block.start else {
        return Err(IntakeError::InvalidProjection);
    };
    Ok(ApprovedTool {
        block_id: &block.block_id,
        started_seq: block.started_seq,
        format_version: block.format_version,
        action,
        reason,
        provenance,
    })
}

fn denied_text<'a>(
    reviewer: ApprovalReviewer,
    end: &'a ApprovalEnd,
    reason: &'a Map<String, Value>,
) -> Result<(String, Option<&'a str>), IntakeError> {
    let (text, suffix) = match end {
        ApprovalEnd::Rejected { reason, .. } => {
            let text = if reviewer == ApprovalReviewer::User {
                "The user denied this operation"
            } else {
                "AI review denied this operation"
            };
            (text, reason.as_deref())
        }
        ApprovalEnd::TimedOut if reviewer == ApprovalReviewer::Ai => {
            ("AI review timed out. The operation was denied", None)
        }
        ApprovalEnd::TimedOut => (
            "Approval timed out. The operation was denied",
            reason.get("reason").and_then(Value::as_str),
        ),
        ApprovalEnd::Cancelled => ("Approval was cancelled. The tool was not executed", None),
        ApprovalEnd::Unavailable { reason } if reviewer == ApprovalReviewer::Ai => (
            "AI review was unavailable. The operation was denied",
            Some(reason.as_str()),
        ),
        ApprovalEnd::Unavailable { .. } | ApprovalEnd::Approved { .. } => {
            return Err(IntakeError::InvalidProjection);
        }
    };
    let suffix = suffix.filter(|suffix| !suffix.is_empty());
    let body = suffix.map_or_else(|| format!("{text}."), |suffix| format!("{text}: {suffix}"));
    Ok((body, suffix))
}

/// The engine's own sentence for a wait that timed out with nothing declared.
/// The inbox wait shapes its own structured result (BL-13); this is the plain
/// body of any other timed-out wait.
pub(super) fn wait_timed_out_text() -> String {
    "The wait timed out.".into()
}

/// BL-13. `resolved` says one thing: the inbox was updated, and the message
/// read in next is the new message. It names no kind and no sender: the
/// messages that ended the wait are read in right after this result, in that
/// order, and that order is what tells the model which message ended it.
pub(super) fn inbox_ready() -> String {
    json!({
        "status": "resolved",
        "hint": "The inbox has been updated. The message read in next is the new message.",
    }).to_string()
}

fn inbox_skipped() -> String {
    json!({
        "status": "skipped", "reason": "no_waitable_source",
        "hint": "There are no active subagents, messages in transit, or background processes. You do not need to wait again. End this step or continue with other work.",
    }).to_string()
}

pub(super) enum WaitAction {
    Open(BlockStart),
    Settle(ToolMessage),
}

pub(super) async fn wait_action<S: BlockingStore>(
    store: &RunWrites<'_, S>,
    run: &RunIdentity,
    call: &ToolCall,
    wait: ToolSuspension,
) -> Result<WaitAction, PortError> {
    let start = match wait {
        ToolSuspension::External { block, deadline } => WaitStart::External { block, deadline },
        ToolSuspension::Inbox { timeout } => {
            if !(Duration::from_secs(5)..=Duration::from_secs(900)).contains(&timeout) {
                return Ok(WaitAction::Settle(ToolMessage::new(
                    call,
                    "The inbox wait duration must be between 5 seconds and 15 minutes.",
                    ToolStatus::Failed,
                )));
            }
            match store.inbox_wait_status(run).await? {
                InboxWaitStatus::Ready => {
                    return Ok(WaitAction::Settle(ToolMessage::new(
                        call,
                        inbox_ready(),
                        ToolStatus::Completed,
                    )));
                }
                InboxWaitStatus::NoSource => {
                    return Ok(WaitAction::Settle(ToolMessage::new(
                        call,
                        inbox_skipped(),
                        ToolStatus::Completed,
                    )));
                }
                InboxWaitStatus::Waitable => WaitStart::Inbox {
                    deadline: store.block_deadline(timeout).await?,
                },
            }
        }
    };
    Ok(WaitAction::Open(BlockStart::Wait(start)))
}

/// Local checkpoint cache for the open step. Only external end rows can advance
/// its version asynchronously, and every such row must name a tracked start.
#[derive(Default)]
pub(super) struct RunBlocks {
    awaiting: HashMap<String, (String, u64)>,
    pub(super) answered: HashMap<String, Box<BlockCheckpoint>>,
}

impl RunBlocks {
    pub(super) fn loaded(blocks: HashMap<String, Box<BlockCheckpoint>>) -> Self {
        let mut result = Self::default();
        for (id, block) in blocks {
            if block.end.is_none() {
                result
                    .awaiting
                    .insert(id, (block.block_id, block.started_seq));
            } else {
                result.answered.insert(id, block);
            }
        }
        result
    }

    pub(super) fn has_unanswered(&self) -> bool {
        !self.awaiting.is_empty()
    }

    pub(super) fn is_awaiting(&self, call_id: &str) -> bool {
        self.awaiting.contains_key(call_id)
    }

    pub(super) fn opened(&mut self, call: &ToolCall, block_id: String, seq: u64) {
        self.answered.remove(&call.id);
        self.awaiting.insert(call.id.clone(), (block_id, seq));
    }

    pub(super) fn settled(&mut self, call: &ToolCall) {
        self.answered.remove(&call.id);
        self.awaiting.remove(&call.id);
    }

    fn verify_refresh(&self, next: &Self) -> Result<u64, IntakeError> {
        if next.answered.len() + next.awaiting.len() != self.answered.len() + self.awaiting.len()
            || self
                .answered
                .iter()
                .any(|(id, block)| next.answered.get(id) != Some(block))
        {
            return Err(IntakeError::InvalidProjection);
        }
        let mut advanced = 0;
        for (call_id, (id, seq)) in &self.awaiting {
            if next
                .awaiting
                .get(call_id)
                .is_some_and(|(other, start)| other == id && start == seq)
            {
                continue;
            }
            if next
                .answered
                .get(call_id)
                .is_none_or(|block| block.block_id != *id || block.started_seq != *seq)
            {
                return Err(IntakeError::InvalidProjection);
            }
            advanced += 1;
        }
        Ok(advanced)
    }
}

impl<F> Resident<F> {
    pub(super) async fn commit_tool_facts<S: RunCommitStore + RunIntakeStore>(
        &mut self,
        store: &RunWrites<'_, S>,
        rows: &[RunCommitRow],
    ) -> Result<(Instant, Option<f64>), IntakeError> {
        self.submit_tool_batch(store, rows, CommitIntent::Advance).await
    }

    /// C-02. A delivery, a suspension and a regular tool batch all retry
    /// conflicts only after a durable answer advanced this same Run.
    pub(super) async fn submit_tool_batch<S: RunCommitStore + RunIntakeStore>(
        &mut self,
        store: &RunWrites<'_, S>,
        rows: &[RunCommitRow],
        intent: CommitIntent<anywhere_engine_store::store::ToolDelivery<'_>>,
    ) -> Result<(Instant, Option<f64>), IntakeError> {
        let write_by = store.commit_deadline();
        loop {
            let result = self.state.submit_commit(store, rows, intent, write_by).await;
            if result.is_ok() {
                self.flush_held_continuation();
            }
            if !matches!(
                result,
                Err(IntakeError::Storage(StoreError::RequestConflict))
            ) || !self.blocks.has_unanswered()
            {
                return result;
            }
            // A retry requires evidence of an intervening answer. Each retry
            // consumes at least one tracked start and cannot spin on a conflict.
            if self.refresh_block_answers_before(store, None, write_by).await? == 0 {
                return result;
            }
        }
    }

    pub(super) async fn refresh_block_answers<S: RunIntakeStore>(
        &mut self,
        store: &RunWrites<'_, S>,
        at_least: Option<RunVersion>,
    ) -> Result<u64, IntakeError> {
        self.refresh_block_answers_before(store, at_least, Instant::now() + COMMIT_WINDOW).await
    }

    async fn refresh_block_answers_before<S: RunIntakeStore>(
        &mut self,
        store: &RunWrites<'_, S>,
        at_least: Option<RunVersion>,
        write_by: Instant,
    ) -> Result<u64, IntakeError> {
        let run = self.state.identity().clone();
        // The position this claim last knew, before the reads below move it.
        let known = self.state.committed().version.journal_seq;
        // The snapshot and the subject's span after `known` come from two
        // transactions. They describe one position only when their versions
        // agree; otherwise the subject moved in between and both are read
        // again, a bounded number of times within the same window.
        let mut attempts = 0;
        let (snapshot, span) = loop {
            let snapshot = store
                .reload_committed_snapshot(&run, store.token, write_by)
                .await
                .map_err(IntakeError::Storage)?;
            let span = store
                .subject_span_after(&run, store.token, known, write_by)
                .await
                .map_err(IntakeError::Storage)?;
            if span.version == snapshot.version {
                break (snapshot, span);
            }
            attempts += 1;
            if attempts == 3 {
                return Err(IntakeError::State(RunStateError::NeedsReload));
            }
        };
        if at_least.is_some_and(|version| {
            snapshot.version.journal_seq < version.journal_seq
                || snapshot.version.revision < version.revision
        }) {
            return Err(IntakeError::InvalidProjection);
        }
        let LoadedRun {
            state,
            dispatched,
            blocks,
            ..
        } = RunState::hydrate_snapshot(run, store.token.clone(), OpenedRunKind::Resumed, snapshot)?;
        let blocks = RunBlocks::loaded(blocks);
        let count = self.blocks.verify_refresh(&blocks)?;
        // Cold loading already classifies dispatched calls with a recorded wait.
        // Calls whose tool results still ride in the buffer (C-05) are known to
        // this claim even though the database reports them without a result.
        let buffered = self.state.pending_tool_end_call_ids();
        if !dispatched.iter().all(|(id, at)| self.dispatched.get(id) == Some(at) || buffered.contains(id))
            || self
                .dispatched
                .keys()
                .filter(|id| !dispatched.contains_key(*id))
                .any(|id| !blocks.awaiting.contains_key(id) && !blocks.answered.contains_key(id))
            || at_least.is_some() && blocks.has_unanswered()
        {
            return Err(IntakeError::InvalidProjection);
        }
        self.state.merge_block_version(state, count, &span)?;
        self.blocks = blocks;
        Ok(count)
    }
}

impl<'a, S: BlockingStore> RunWrites<'a, S> {
    pub(super) async fn approved_config(
        &self,
        run: &RunIdentity,
        call: &ToolCall,
        block: &BlockCheckpoint,
    ) -> Result<ApprovalConfig, PortError> {
        let BlockStart::Approval { action, .. } = &block.start else {
            return Err(IntakeError::InvalidProjection.into());
        };
        let scope = ApprovalConfigScope {
            run: block_run(run, self.token),
            block_id: &block.block_id,
            call_id: &call.id,
            started_seq: block.started_seq,
            format_version: block.format_version,
            action,
        };
        let receipt = self
            .control
            .external(self.store.approval_config(scope))
            .await?;
        if matches!(receipt, Err(StoreError::LeaseDenied)) {
            self.control.request_stop(StopReason::LeaseLost);
        }
        Ok(receipt?)
    }

    pub(super) async fn park_blocked_run(
        &self,
        run: RunIdentity,
    ) -> Result<SuspendOutcome, StoreError> {
        let (store, control) = (self.store, self.control);
        let lease = self.token.clone();
        let write_by = Instant::now() + COMMIT_WINDOW;
        let guard = RunWriteGuard::new(move || check_commit_window(write_by));
        self.submit(guard, move |guard| async move {
            let outcome = store
                .suspend_run_guarded(block_run(&run, &lease), guard)
                .await?;
            // Only a successful Store receipt can confirm that this task's
            // claim was actually released by the suspend transaction.
            if outcome == SuspendOutcome::Parked {
                control.confirm_closed(AdvanceOutcome::Suspended { run });
            }
            Ok(outcome)
        })
        .await
    }

    pub(super) async fn block_deadline(&self, timeout: Duration) -> Result<f64, PortError> {
        let now = self.control.external(self.store.block_clock()).await??;
        let deadline = now + timeout.as_secs_f64();
        if !now.is_finite() || now < 0.0 || !deadline.is_finite() || timeout.is_zero() {
            return Err(IntakeError::InvalidProjection.into());
        }
        Ok(deadline)
    }

    async fn inbox_wait_status(&self, run: &RunIdentity) -> Result<InboxWaitStatus, PortError> {
        let status = self
            .control
            .external(self.store.inbox_wait_status(block_run(run, self.token)))
            .await?;
        if matches!(status, Err(StoreError::LeaseDenied)) {
            self.control.request_stop(StopReason::LeaseLost);
        }
        Ok(status?)
    }
}

fn block_run<'a>(run: &'a RunIdentity, lease: &'a LeaseToken) -> BlockRun<'a> {
    BlockRun {
        session_id: &run.session_id,
        agent_id: &run.agent_id,
        run_id: &run.run_id,
        lease,
    }
}
