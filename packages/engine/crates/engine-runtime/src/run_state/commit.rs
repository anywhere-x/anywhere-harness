use anywhere_engine_core::{AssistantMessage, ContextUpdate, Message, ToolMessage};

use std::sync::Arc;
use anywhere_engine_store::store::{
    ContextCoordinate, LeaseToken, ModelCallOutcome, OpenedRunKind, ReplayReceipt as StoredReplay,
    RunCommit, RunCommitDelta, RunCommitOutcome, RunCommitRow, RunCommitStep, RunCommitStore,
    RunIntakeStore, RunRowKind, StoreError, workspace::WorkspaceState,
};
use serde_json::Value;

use crate::{execution::RunWrites, message_codec::decode_message};

use super::{
    CommitEffect, CommitOutcome, CommitReceipt, EffectiveConfig, IntakeError, LogicalStep,
    ReplayReceipt, RunDelta, RunIdentity, RunState, RunStateError, RunVersion, VersionOrder,
};

/// A single submit decision survives staging, retries and receipt confirmation.
/// The delivery payload is borrowed at admission and owned by the retry draft.
#[derive(Clone, Copy)]
pub(crate) enum CommitIntent<D> {
    Advance,
    Deliver(D),
    Park,
    // Only a terminal failure can synthesize an extra close for an open step.
    Terminal { open_step: bool },
    // C-05. Drain once before compaction, never recursively re-drain a refusal.
    BeforeCompaction,
}

impl CommitIntent<anywhere_engine_store::store::ToolDelivery<'_>> {
    fn validate(self, rows: &[RunCommitRow]) -> Result<(), IntakeError> {
        let valid = match self {
            Self::Advance => true,
            Self::Deliver(delivery) => rows.iter().any(|row|
                row.kind == RunRowKind::ToolDispatched && row.source_key == delivery.dispatch_source_key),
            Self::Park => rows.last().is_some_and(|row| row.kind == RunRowKind::WaitStarted)
                && rows.iter().any(|row| row.kind == RunRowKind::ToolDispatched),
            Self::Terminal { .. } => matches!(rows, [row] if row.kind == RunRowKind::RunEnded),
            Self::BeforeCompaction => rows.iter().all(|row| matches!(row.kind,
                RunRowKind::StepStarted | RunRowKind::ModelCall | RunRowKind::ToolEnded)),
        };
        if valid { Ok(()) } else { Err(IntakeError::InvalidProjection) }
    }
}

impl RunState<LeaseToken> {
    pub fn identity(&self) -> &RunIdentity {
        &self.run
    }

    /// C-05: accept a tool result into the ride-along buffer. It lands inside
    /// the next commit — normally this step's close batch (C-03) — and vanishes
    /// with the process when that commit never happens (C-07).
    pub(crate) fn hold_tool_end(&mut self, row: RunCommitRow) -> Result<(), IntakeError> {
        if row.kind != RunRowKind::ToolEnded {
            return Err(IntakeError::InvalidProjection);
        }
        self.pending_tool_ends.push(row);
        Ok(())
    }

    /// C-05: keep `step.started` with `model.call` until the next commit point.
    /// A failed commit puts the same rows back. The process drop discards them.
    pub(crate) fn hold_model_preface(
        &mut self,
        rows: Vec<RunCommitRow>,
        step: u64,
        config_seq: std::num::NonZeroU64,
    ) -> Result<(), IntakeError> {
        match rows.as_slice() {
            [call] | [RunCommitRow { kind: RunRowKind::StepStarted, .. }, call]
                if call.kind == RunRowKind::ModelCall && call.content.get("outcome").and_then(Value::as_str) == Some("completed") => {}
            _ => return Err(IntakeError::InvalidProjection),
        }
        {
            let mut hold = self.model_hold.lock().expect("model hold");
            if !hold.rows.is_empty() {
                return Err(IntakeError::InvalidProjection);
            }
            hold.step = step;
            hold.config_seq = Some(config_seq);
            hold.lease_witness = self.lease.observation_owner();
            hold.rows = rows;
        }
        super::hold::register(&self.run, Arc::clone(&self.model_hold));
        Ok(())
    }

    /// V-18: the in-memory context includes this answer before it is durable.
    /// The kernel's copy and this one stay equal, so a later native replay can
    /// match them. The receipt skips these messages instead of appending twice.
    pub(crate) fn stage_provisional_reply(&mut self, reply: AssistantMessage) {
        self.committed.context.push(Message::Assistant(reply));
        self.provisional_context += 1;
    }

    /// The kernel may end the step or dispatch before this answer is durable.
    /// The open reply is what those gates read.
    pub(crate) fn note_open_reply(&mut self, number: u64, reply: AssistantMessage) {
        let Some(number) = std::num::NonZeroU64::new(number) else {
            return;
        };
        self.committed.step = LogicalStep::Open {
            number,
            reply: Some(Box::new(reply)),
        };
    }

    pub(crate) fn has_pending_model_rows(&self) -> bool {
        !self.model_hold.lock().expect("model hold").rows.is_empty()
    }

    /// Tool preparation resolves workspaces before the next dispatch commits
    /// the buffered results. Apply those declarations to a working copy (R-06).
    pub(crate) fn tool_config(&self) -> Result<EffectiveConfig, IntakeError> {
        let mut config = self.committed.config.clone().ok_or(IntakeError::InvalidProjection)?;
        for row in &self.pending_tool_ends {
            if row.content.get("outcome").and_then(Value::as_str) == Some("completed")
                && let Some(value) = row.content.get("workspaces")
                && let Ok(workspaces) = WorkspaceState::decode(value)
            {
                let _ = workspaces.apply(Arc::make_mut(&mut config.value));
            }
        }
        Ok(config)
    }

    /// Whether buffered `tool.ended` drafts are waiting for the next commit.
    pub(crate) fn has_pending_tool_ends(&self) -> bool {
        !self.pending_tool_ends.is_empty()
    }

    /// The call ids whose `tool.ended` rows still ride in the buffer (C-05).
    /// The database does not know they settled yet; a reload that reports them
    /// as "dispatched without a result" must treat these ids as known.
    pub(crate) fn pending_tool_end_call_ids(&self) -> std::collections::HashSet<String> {
        self.pending_tool_ends
            .iter()
            .filter_map(|row| row.content.get("call_id").and_then(Value::as_str).map(str::to_owned))
            .collect()
    }

    /// Prepend the buffered rows so the next commit carries them first, in
    /// record order (R-04). Model rows stay in the shared buffer for the whole
    /// SQL call: a same-process stop reads that buffer, and only a copy enters
    /// the transaction (C-05). Tool drafts still move, and a failed commit puts
    /// those drafts back (C-02). The immutable model prefix is also the
    /// identity used to clear the hold on success, without another deep copy.
    fn stage_pending(&mut self, rows: &[RunCommitRow]) -> (Vec<RunCommitRow>, usize) {
        let mut batch = self.model_hold.lock().expect("model hold").rows.clone();
        let model_count = batch.len();
        batch.reserve(self.pending_tool_ends.len() + rows.len());
        batch.append(&mut std::mem::take(&mut self.pending_tool_ends));
        batch.extend_from_slice(rows);
        (batch, model_count)
    }

    fn restore_tools(&mut self, mut batch: Vec<RunCommitRow>, model_count: usize, tool_count: usize) {
        // The caller keeps its rows and supplies them again on retry. Model
        // rows never left the buffer, so a failed commit does not write them back.
        batch.truncate(model_count + tool_count);
        let mut tools = batch.split_off(model_count);
        tools.append(&mut self.pending_tool_ends);
        self.pending_tool_ends = tools;
    }

    /// The store has answered. A landed batch drops the staged rows when they
    /// are still the ones we copied. A lost lease drops the buffer outright
    /// (L-09). Any other outcome leaves the model rows where they are.
    fn settle_held_model(&self, identity: &[RunCommitRow], outcome: &CommitOutcome) {
        if identity.is_empty() {
            return;
        }
        match outcome {
            CommitOutcome::LeaseLost => super::hold::discard(&self.run),
            CommitOutcome::Committed { .. } | CommitOutcome::AlreadyCommitted { .. } => {
                let mut hold = self.model_hold.lock().expect("model hold");
                super::hold::clear_matching_rows(&mut hold, identity);
            }
            CommitOutcome::Rejected => {}
        }
    }

    /// The caller serializes durable writes and receipts for this Run. The Store
    /// fences the write and declares the only permitted revision-only gap.
    ///
    /// Production commits go through [`Self::commit_batch_or_reload`], which adds
    /// the commit window, backoff and receipt reload. This unwrapped entry exists
    /// only for tests that need a raw Store to provoke a rejected receipt.
    #[cfg(test)]
    pub(crate) async fn commit_batch(
        &mut self,
        store: &impl RunCommitStore,
        rows: &[RunCommitRow],
    ) -> Result<CommitEffect, IntakeError> {
        let tool_count = self.pending_tool_ends.len();
        let (batch, model_count) = self.stage_pending(rows);
        self.declared_reply_seq = None;
        let receipt = match self.commit_request(&batch) {
            Ok(request) => store.commit_run(request).await,
            Err(error) => {
                self.restore_tools(batch, model_count, tool_count);
                return Err(error);
            }
        };
        let (outcome, context) = match self.decode_receipt(receipt, &batch, false) {
            Ok(pair) => pair,
            Err(error) => {
                self.restore_tools(batch, model_count, tool_count);
                return Err(error);
            }
        };
        self.settle_held_model(&batch[..model_count], &outcome);
        self.apply_receipt(outcome, context)
    }

    /// Returns the original batch deadline and the committed dispatch time, when requested.
    /// R-05: commit a terminal-only failure. The Store may add one leading
    /// `step.ended(failed)` when it closes a still open step inside the same
    /// transaction, so this receipt is allowed to cover one more row than was
    /// submitted — and only for this shape, and only ending in the terminal.
    /// `open` is the caller's own view of the step before the commit; a receipt
    /// naming the extra row when the step was already closed is refused.
    pub(crate) async fn commit_terminal(
        &mut self,
        store: &RunWrites<'_, impl RunCommitStore + RunIntakeStore>,
        rows: &[RunCommitRow],
        open: bool,
    ) -> Result<(), IntakeError> {
        self.submit_commit(store, rows, CommitIntent::Terminal { open_step: open }, store.commit_deadline()).await?;
        Ok(())
    }

    pub(crate) async fn commit_batch_or_reload(
        &mut self,
        store: &RunWrites<'_, impl RunCommitStore + RunIntakeStore>,
        rows: &[RunCommitRow],
    ) -> Result<(tokio::time::Instant, Option<f64>), IntakeError> {
        self.submit_commit(store, rows, CommitIntent::Advance, store.commit_deadline()).await
    }

    pub(crate) async fn submit_commit(
        &mut self,
        store: &RunWrites<'_, impl RunCommitStore + RunIntakeStore>,
        rows: &[RunCommitRow],
        intent: CommitIntent<anywhere_engine_store::store::ToolDelivery<'_>>,
        write_by: tokio::time::Instant,
    ) -> Result<(tokio::time::Instant, Option<f64>), IntakeError> {
        // Validate the producer's intent before moving anything out of the buffer.
        intent.validate(rows)?;
        let terminal_step_end = matches!(intent, CommitIntent::Terminal { open_step: true });
        let tool_count = self.pending_tool_ends.len();
        let (batch, model_count) = self.stage_pending(rows);
        self.declared_reply_seq = None;
        // Regression hook: the staged model rows are still in the shared buffer,
        // and this commit has not called the store. Unarmed commits do not wait.
        #[cfg(feature = "test-model-commit-pause")]
        if model_count > 0 {
            super::hold::pause_model_commit(&self.run.session_id).await;
        }
        let rows: &[RunCommitRow] = &batch;
        let receipt = match self.commit_request(rows) {
            Ok(request) => store.commit_with_window(request, intent, write_by).await,
            Err(error) => {
                self.restore_tools(batch, model_count, tool_count);
                return Err(error);
            }
        };
        let dispatch_call = rows.last().filter(|row| row.kind == RunRowKind::ToolDispatched)
            .and_then(|row| row.content.get("call_id"))
            .and_then(serde_json::Value::as_str);
        let dispatched_at = match (&receipt, dispatch_call) {
            (Ok(RunCommitOutcome::Committed { delta, .. }), Some(_)) => Some(delta.occurred_at),
            _ => None,
        };
        let (outcome, context) = match self.decode_receipt(receipt, rows, terminal_step_end) {
            Ok(pair) => pair,
            Err(error) => {
                let drain = !matches!(intent, CommitIntent::BeforeCompaction)
                    && matches!(error, IntakeError::Storage(StoreError::PendingManualCompaction));
                let held = model_count + tool_count > 0;
                let mut preface = Vec::new();
                if drain && !held {
                    preface = batch;
                    preface.retain(|row| matches!(row.kind,
                        RunRowKind::StepStarted | RunRowKind::ModelCall | RunRowKind::ToolEnded));
                } else {
                    self.restore_tools(batch, model_count, tool_count);
                }
                if drain && (held || !preface.is_empty()) {
                    Box::pin(self.submit_commit(store, &preface, CommitIntent::BeforeCompaction, write_by)).await?;
                }
                return Err(error);
            }
        };
        self.settle_held_model(&batch[..model_count], &outcome);
        if let CommitOutcome::AlreadyCommitted { receipt } = outcome
            && !self.committed.version.covers(receipt.version)
            && rows
                .last()
                .is_some_and(|row| row.kind != RunRowKind::RunEnded)
        {
            // The batch is already durable. Recover its projection in the same
            // window and only while this exact Run and lease are still active.
            let known = self.committed.version;
            self.blocked = Some(RunStateError::NeedsReload);
            let row_count =
                u64::try_from(rows.len()).map_err(|_| IntakeError::InvalidProjection)?;
            // The receipt, not the submitted row count, says where the batch
            // sits. A view that is not exactly at the batch's preceding row
            // missed a batch of this subject or already passed one; it cannot
            // be extended by this batch alone.
            let Some(step) = ReplayStep::from_receipt(known, &receipt, row_count) else {
                return Err(IntakeError::State(RunStateError::NeedsReload));
            };
            if matches!(intent, CommitIntent::Park) {
                // The released claim cannot reload its own snapshot. Leave this
                // RunState blocked: the next claimant hydrates the durable wait.
                return Ok((write_by, None));
            }
            let version = step.version;
            let snapshot = match store
                .reload_committed_snapshot(&self.run, &self.lease, write_by)
                .await
            {
                Ok(snapshot) => snapshot,
                Err(StoreError::LeaseDenied) => {
                    self.blocked = Some(RunStateError::LeaseLost);
                    return Err(IntakeError::State(RunStateError::LeaseLost));
                }
                Err(error) => return Err(IntakeError::Storage(error)),
            };
            if snapshot.version.journal_seq != version.journal_seq
                || snapshot.version.revision < version.revision
            {
                return Err(IntakeError::State(RunStateError::NeedsReload));
            }
            let loaded = Self::hydrate_snapshot(
                self.run.clone(),
                self.lease.clone(),
                OpenedRunKind::Resumed,
                snapshot,
            )?;
            let dispatched_at = dispatch_call.and_then(|id| loaded.dispatched.get(id).copied().flatten());
            let restored = loaded.state;
            // The staged assistant is already in memory (V-18) and is not part of
            // the prefix this batch extends. M-10 may stamp that prefix.
            let base_len = self
                .committed
                .context
                .len()
                .saturating_sub(self.provisional_context);
            let Some(appended_at) = super::projected_extension(
                &restored.committed.context,
                &self.committed.context[..base_len],
            ) else {
                return Err(IntakeError::State(RunStateError::NeedsReload));
            };
            let appended = &restored.committed.context[appended_at..];
            let Some(added) = restored.compaction.coordinates.strip_prefix(self.compaction.coordinates.as_slice()) else {
                return Err(IntakeError::State(RunStateError::NeedsReload));
            };
            if let Some(seq) = model_reply_coordinate(rows, appended, added, receipt.first_seq)
            {
                self.model_slots.insert(base_len, seq);
                self.declared_reply_seq = Some(seq);
            }
            self.compaction = restored.compaction;
            self.committed = restored.committed;
            self.provisional_context = 0;
            self.environment_notice_step = restored.environment_notice_step;
            self.blocked = None;
            return Ok((write_by, dispatched_at));
        }
        let seq = Self::model_reply_seq(rows, &outcome, context.as_ref());
        let slot = self
            .committed
            .context
            .len()
            .saturating_sub(self.provisional_context);
        let effect = self.apply_receipt(outcome, context)?;
        if effect == CommitEffect::Applied
            && let Some(seq) = seq
        {
            self.model_slots.insert(slot, seq);
            self.declared_reply_seq = Some(seq);
        }
        Ok((write_by, dispatched_at))
    }

    fn model_reply_seq(
        rows: &[RunCommitRow],
        outcome: &CommitOutcome,
        committed: Option<&CommitContext>,
    ) -> Option<std::num::NonZeroU64> {
        let CommitOutcome::Committed { delta, .. } = outcome else {
            return None;
        };
        let ContextUpdate::Append(messages) = &delta.context else {
            return None;
        };
        if let (Some(LogicalStep::Open { reply: Some(reply), .. }), Some(Message::Assistant(message))) =
            (&delta.step, messages.first())
            && message != reply.as_ref()
        {
            return None;
        }
        let committed = committed?;
        model_reply_coordinate(rows, messages, &committed.coordinates, committed.first_seq)
    }

    pub(crate) fn apply_hook_notice_receipt(
        &mut self,
        receipt: RunCommitOutcome,
        rows: &[RunCommitRow],
    ) -> Result<(), IntakeError> {
        let (outcome, context) = self.decode_receipt(Ok(receipt), rows, false)?;
        self.apply_receipt(outcome, context)?;
        Ok(())
    }

    fn commit_request<'a>(
        &'a self,
        rows: &'a [RunCommitRow],
    ) -> Result<RunCommit<'a>, IntakeError> {
        if let Some(error) = self.blocked {
            return Err(IntakeError::State(error));
        }
        let known = self.committed.version;
        Ok(RunCommit {
            product_id: &self.run.product_id,
            session_id: &self.run.session_id,
            agent_id: &self.run.agent_id,
            run_id: &self.run.run_id,
            lease: &self.lease,
            expected: anywhere_engine_store::store::RunVersion {
                revision: known.revision,
                journal_seq: known.journal_seq,
            },
            rows,
        })
    }

    fn decode_receipt(
        &mut self,
        receipt: Result<RunCommitOutcome, StoreError>,
        rows: &[RunCommitRow],
        terminal_step_end: bool,
    ) -> Result<(CommitOutcome, Option<CommitContext>), IntakeError> {
        Ok(match receipt {
            Ok(RunCommitOutcome::Committed { previous, version, mut delta, .. }) => {
                // The Store declares the batch's first sequence. The batch must
                // start strictly after `previous` (no row may overlap one an
                // earlier version already covers), account for exactly the rows
                // submitted, and hold every coordinate it names. Rows between
                // `previous` and `first_seq` belong to other writers and are
                // allowed. The same check serves the notifier.
                //
                // R-05: a terminal-only failure is the one exception. The Store
                // may close a still open step with a leading `step.ended`
                // inside this transaction, so that receipt may cover one row
                // more than was submitted. The extra row is accepted only when
                // it really is that row: the receipt then ends the Run.
                let covered = delta.covers_batch(previous, version, rows.len())
                    || (terminal_step_end
                        && delta.covers_batch(previous, version, rows.len() + 1)
                        && matches!(&delta.step, Some(RunCommitStep::Ended { .. })));
                if !covered {
                    return self.invalid_compaction_receipt();
                }
                let coordinates = std::mem::take(&mut delta.message_coordinates);
                if delta.messages.len() != coordinates.len()
                    || coordinates.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return self.invalid_compaction_receipt();
                }
                let context = CommitContext { first_seq: delta.first_seq, coordinates, used: delta.context_used, archive_seq: delta.context_archive_seq };
                let delta = decode_delta(delta).inspect_err(|_| {
                    self.blocked = Some(RunStateError::NeedsReload);
                })?;
                (CommitOutcome::Committed {
                    previous: previous,
                    version: version,
                    delta,
                }, Some(context))
            }
            Ok(RunCommitOutcome::AlreadyCommitted { receipt }) => (
                CommitOutcome::AlreadyCommitted {
                    receipt: replay_receipt(receipt),
                },
                None,
            ),
            Err(StoreError::LeaseDenied) => (CommitOutcome::LeaseLost, None),
            Err(error) => return Err(IntakeError::Storage(error)),
        })
    }

    fn apply_receipt(&mut self, outcome: CommitOutcome, context: Option<CommitContext>) -> Result<CommitEffect, IntakeError> {
        let run = self.run.clone();
        let lease = self.lease.clone();
        let effect = self.observe_with_admissions(
            CommitReceipt { run: &run, lease: &lease, outcome },
            true,
        ).map_err(IntakeError::State)?;
        if effect == CommitEffect::Applied && let Some(context) = context {
            self.compaction.coordinates.extend(context.coordinates);
            self.compaction.state.context_used = context.used;
            if let Some(seq) = context.archive_seq {
                self.compaction.state.context_archive_seq = seq;
            }
        }
        Ok(effect)
    }
}

/// The step one exact replay may extend the local view by, once the receipt
/// has been reconciled against that view: the batch's version and the
/// subject's Journal sequence the view must stand on.
struct ReplayStep {
    version: RunVersion,
}

impl ReplayStep {
    /// Reconcile a replay receipt with the local view at `known`, for a batch
    /// of `row_count` rows. The receipt is the Store's declaration of where the
    /// original batch sits; nothing here is derived from the submitted rows
    /// beyond their count.
    ///
    /// The view may be extended exactly when it stands on the batch's real
    /// preceding row: the last Journal row of this session and agent before
    /// the batch's first row, with no row of this subject in between. The
    /// receipt reports no preceding row when the subject recorded nothing
    /// before the batch — its first batch — which is the zero watermark a
    /// fresh view holds, whatever sequence the session's numbering gave that
    /// first row. A view below the preceding row missed a batch of this
    /// subject; a view above it already passed the batch. Neither is this
    /// batch's to extend. Rows of other subjects between the preceding row
    /// and the batch are allowed: they are a gap before the batch, not a
    /// missing batch.
    ///
    /// The batch must also account for exactly the submitted rows, start after
    /// the preceding row without overlapping it, end on its own version, and
    /// not move the revision backwards.
    fn from_receipt(known: RunVersion, receipt: &ReplayReceipt, row_count: u64) -> Option<Self> {
        let version = receipt.version;
        let preceding = receipt.preceding.map_or(0, |seq| seq.get());
        let first_seq = receipt.first_seq.get();
        // The last row of the batch. A batch has at least one row; adding the
        // row span, not the count, keeps a single row at the top of the range
        // from overflowing.
        let end = row_count
            .checked_sub(1)
            .and_then(|span| first_seq.checked_add(span));
        (known.journal_seq == preceding
            && preceding < first_seq
            && first_seq <= version.journal_seq
            && end == Some(version.journal_seq)
            && known.revision <= version.revision)
            .then_some(Self { version })
    }
}

/// What the Runtime kept from one verified commit receipt: the Store-declared
/// first sequence of the batch and the message coordinates it checked against
/// that declaration.
struct CommitContext {
    first_seq: std::num::NonZeroU64,
    coordinates: Vec<ContextCoordinate>,
    used: Option<u64>,
    archive_seq: Option<u64>,
}

/// Find the assistant message at the exact ModelCall row in the declared batch.
fn model_reply_coordinate(
    rows: &[RunCommitRow],
    messages: &[Message],
    coordinates: &[ContextCoordinate],
    first_seq: std::num::NonZeroU64,
) -> Option<std::num::NonZeroU64> {
    let mut model_rows = rows.iter().enumerate().filter(|(_, row)| row.kind == RunRowKind::ModelCall);
    let (offset, _) = model_rows.next()?;
    if model_rows.next().is_some() || messages.len() != coordinates.len() {
        return None;
    }
    let expected = first_seq.checked_add(u64::try_from(offset).ok()?)?;
    let [Message::Assistant(_), ..] = messages else { return None };
    let coordinate = coordinates.first()?;
    (coordinate.seq == expected.get() && coordinate.idx == 0
        && !messages[1..].iter().any(|message| matches!(message, Message::Assistant(_))))
        .then_some(expected)
}

/// The one translation of a Store replay receipt into the Run state's own
/// terms. Every field is carried over as the Store declared it; only the
/// version changes into the Runtime's `RunVersion`.
fn replay_receipt(receipt: StoredReplay) -> ReplayReceipt {
    ReplayReceipt {
        version: receipt.version,
        first_seq: receipt.first_seq,
        preceding: receipt.preceding,
    }
}

fn decode_delta(delta: RunCommitDelta) -> Result<RunDelta, IntakeError> {
    let step = delta
        .step
        .map(|step| match step {
            RunCommitStep::Between { number } => Ok(LogicalStep::Between { number }),
            RunCommitStep::Ended { number } => Ok(LogicalStep::Ended { number }),
            RunCommitStep::Open {
                number,
                model_outcome,
                reply,
            } => Ok(LogicalStep::Open {
                number,
                reply: decode_reply(model_outcome, reply)?.map(Box::new),
            }),
        })
        .transpose()?;
    let context = if delta.messages.is_empty() {
        ContextUpdate::Unchanged
    } else {
        ContextUpdate::Append(decode_messages(delta.messages)?)
    };
    Ok(RunDelta {
        step,
        context,
        completed_tools: decode_tools(delta.completed_tools)?,
        workspaces: delta.workspaces,
        tool_state: delta.tool_state,
        tool_sources: delta.tool_sources,
        ..RunDelta::default()
    })
}

pub(super) fn decode_reply(
    outcome: ModelCallOutcome,
    reply: Option<Value>,
) -> Result<Option<AssistantMessage>, IntakeError> {
    match (outcome, reply) {
        (ModelCallOutcome::Completed, Some(value)) => match decode(value)? {
            Message::Assistant(reply) => Ok(Some(reply)),
            _ => Err(IntakeError::InvalidProjection),
        },
        (ModelCallOutcome::Failed, None) => Ok(None),
        _ => Err(IntakeError::InvalidProjection),
    }
}

pub(super) fn decode_tools(values: Vec<Value>) -> Result<Vec<ToolMessage>, IntakeError> {
    values
        .into_iter()
        .map(|value| match decode(value)? {
            Message::Tool(message) => Ok(message),
            _ => Err(IntakeError::InvalidProjection),
        })
        .collect()
}

pub(super) fn decode_messages(values: Vec<Value>) -> Result<Vec<Message>, IntakeError> {
    values.into_iter().map(decode).collect()
}

fn decode(value: Value) -> Result<Message, IntakeError> {
    decode_message(value).map_err(|_| IntakeError::InvalidProjection)
}

/// The Runtime judges a normal commit receipt against the batch the Store
/// declared (`first_seq..=version`), never against the version before it.
/// A gap before the batch is allowed; a batch that would overlap `previous`,
/// does not account for the submitted rows, or names a coordinate outside
/// itself is an invalid receipt. `RunCommitDelta::empty` is `pub(crate)` to
/// the Store, so the fixture takes its receipt from one real normal commit
/// and then edits the public fields to shape the cases.
#[cfg(test)]
mod receipt_range_tests {
    use super::pending_fixture_config::pending_config;
    use super::*;
    use crate::run_state::{RunSnapshot, RunVersion};
    use anywhere_engine_core::{AssistantMessage, Message};
    use anywhere_engine_store::providers::sqlite::SqliteProvider;
    use anywhere_engine_store::store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, NewSession, PreparedUserMessage, ProductSource, ProductStore,
        ScheduledAdmissionStore,
        RunCommitStore, RunIntakeStore, RunVersion as StoredVersion, SessionAdmission,
    };
    use std::num::{NonZeroU16, NonZeroU64};

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "runtime-receipt-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };

    /// The model reply as a Journal message. Built through the Runtime's own
    /// `encode_message` so it decodes back with `decode_message`; a hand-written
    /// object would miss the fields the decoder requires.
    fn reply_value() -> Value {
        crate::message_codec::encode_message(&Message::Assistant(AssistantMessage {
            content: "done".into(),
            model: "model-a".into(),
            finished_reason: "stop".into(),
            ..AssistantMessage::default()
        }))
        .unwrap()
    }

    fn rows() -> Vec<RunCommitRow> {
        vec![
            RunCommitRow {
                kind: RunRowKind::StepStarted,
                source_key: "step".into(),
                content: serde_json::Map::new(),
            },
            RunCommitRow {
                kind: RunRowKind::ModelCall,
                source_key: "model".into(),
                content: serde_json::json!({
                    "outcome": "completed", "attempts": 1, "retries": [], "message": reply_value(),
                })
                .as_object()
                .unwrap()
                .clone(),
            },
        ]
    }

    /// One real normal commit: a step opening with its completed model reply.
    /// Returns the lease it used and the receipt's three parts as the Store
    /// produced them. `LeaseToken` has no public constructor, so the real
    /// lease is the only way to build a `RunState` that can decode a receipt.
    struct Committed {
        lease: LeaseToken,
        previous: StoredVersion,
        version: StoredVersion,
        delta: RunCommitDelta,
    }

    async fn open_fixture(
        config: &serde_json::Map<String, Value>,
    ) -> (tempfile::TempDir, SqliteProvider, RunIdentity, LeaseToken, anywhere_engine_store::store::OpenedRun) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("runtime-receipt.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(1).unwrap())
            .await
            .unwrap();
        store
            .product_put(
                PRODUCT.product_id,
                "Fixture",
                "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n",
            )
            .await
            .unwrap();
        let SessionAdmission::Created(session_id) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: "agent",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fresh test session")
        };
        store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session_id,
                agent_id: "agent",
                request_id: "send",
                body: "hello",
                title: None,
                config: &pending_config(config),
                metadata: None,
            })
            .await
            .unwrap();
        let lease = store
            .acquire_lease(&session_id, "agent", "holder")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = store
            .open_run(&session_id, "agent", "run", &lease)
            .await
            .unwrap()
            .unwrap();
        let identity = RunIdentity {
            product_id: PRODUCT.product_id.to_owned(),
            session_id,
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        (directory, store, identity, lease, opened)
    }

    async fn normal_commit() -> Committed {
        let config = serde_json::json!({"model": {"provider": "openai", "name": "model-a", "input_types": ["text/plain"]}});
        let (_directory, store, identity, lease, opened) =
            open_fixture(config.as_object().unwrap()).await;
        let rows = rows();
        let RunCommitOutcome::Committed {
            previous,
            version,
            delta,
            ..
        } = store
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &identity.session_id,
                agent_id: "agent",
                run_id: "run",
                lease: &lease,
                expected: opened.snapshot.version,
                rows: &rows,
            })
            .await
            .unwrap()
        else {
            panic!("expected a fresh commit")
        };
        Committed {
            lease,
            previous,
            version,
            delta,
        }
    }

    /// A Store version, as `RunCommitOutcome` carries.
    fn stored(revision: u64, journal_seq: u64) -> StoredVersion {
        StoredVersion {
            revision,
            journal_seq,
        }
    }

    /// A `RunState` whose committed version is the receipt's `previous`, bound
    /// to the lease the real commit used.
    fn state_with(lease: &LeaseToken, previous: RunVersion) -> RunState<LeaseToken> {
        RunState::from_claim(
            RunIdentity {
                product_id: "fixture".to_owned(),
                session_id: "session".into(),
                agent_id: "agent".into(),
                run_id: "run".into(),
            },
            lease.clone(),
            RunSnapshot {
                version: previous,
                step: LogicalStep::Between { number: 0 },
                config: None,
                context: Vec::new(),
                completed_tools: Vec::new(),
                tool_state: Default::default(),
                tool_sources: Default::default(),
            },
        )
    }

    fn decode(
        state: &mut RunState<LeaseToken>,
        receipt: Result<RunCommitOutcome, StoreError>,
        rows: &[RunCommitRow],
        terminal_step_end: bool,
    ) -> Result<(CommitOutcome, Option<CommitContext>), IntakeError> {
        state.decode_receipt(receipt, rows, terminal_step_end)
    }

    fn rejected<T>(result: Result<T, IntakeError>) -> bool {
        matches!(result, Err(IntakeError::State(RunStateError::NeedsReload)))
    }

    #[test]
    fn release_and_terminal_are_distinct_from_a_buffer_drain() {
        let mut batch = rows();
        assert!(CommitIntent::BeforeCompaction.validate(&batch).is_ok());
        assert!(CommitIntent::Park.validate(&batch).is_err());
        assert!(CommitIntent::Terminal { open_step: true }.validate(&batch).is_err());
        for kind in [RunRowKind::ToolDispatched, RunRowKind::WaitStarted] {
            batch.push(RunCommitRow { kind, source_key: kind.name().into(), content: Default::default() });
        }
        assert!(CommitIntent::Park.validate(&batch).is_ok());
        assert!(CommitIntent::BeforeCompaction.validate(&batch).is_err());
    }

    // @proves C-03 C-05
    #[tokio::test]
    async fn a_model_draft_cannot_defer_dispatch_or_other_commit_boundaries() {
        let config = serde_json::json!({"model": {"provider":"openai", "name":"model-a", "input_types":["text/plain"]}});
        let (_dir, _store, id, lease, opened) = open_fixture(config.as_object().unwrap()).await;
        let mut loaded = RunState::hydrate_snapshot(id, lease, opened.kind, opened.snapshot).unwrap();
        let state = &mut loaded.state;
        let config_seq = std::num::NonZeroU64::MIN;
        for kind in [RunRowKind::ToolDispatched, RunRowKind::ApprovalStarted, RunRowKind::WaitStarted,
                     RunRowKind::StepEnded, RunRowKind::RunEnded, RunRowKind::ModelCall] {
            let mut batch = rows();
            batch.push(RunCommitRow { kind, source_key: "unexpected".into(), content: Default::default() });
            assert!(matches!(state.hold_model_preface(batch, 1, config_seq), Err(IntakeError::InvalidProjection)),
                "{kind:?} cannot ride in the provisional model buffer");
            assert!(!state.has_pending_model_rows());
            assert!(matches!(state.hold_tool_end(RunCommitRow {
                kind, source_key: "unexpected".into(), content: Default::default(),
            }), Err(IntakeError::InvalidProjection)));
            assert!(!state.has_pending_tool_ends());
        }
        state.hold_model_preface(rows(), 1, config_seq).unwrap();
        assert!(state.has_pending_model_rows());
        super::super::hold::discard(state.identity());
    }

    // @proves R-06
    #[tokio::test]
    async fn rejected_tool_result_batch_preserves_the_committed_snapshot() {
        use anywhere_engine_core::{ToolCall, ToolStatus};
        use serde_json::json;

        let config = json!({
            "model": {"provider": "openai", "name": "model-a", "input_types": ["text/plain"]},
            "workspaces": {"active": "fixture", "list": [{"id": "fixture", "path": "/original"}]},
        });
        let (_directory, store, identity, lease, opened) =
            open_fixture(config.as_object().unwrap()).await;
        let mut loaded = RunState::hydrate_snapshot(
            identity.clone(), lease.clone(), opened.kind, opened.snapshot,
        ).unwrap();
        let state = &mut loaded.state;
        let call = ToolCall {
            id: "change-workspace".into(),
            name: "fixture".into(),
            ..ToolCall::default()
        };
        let reply = crate::message_codec::encode_message(&Message::Assistant(AssistantMessage {
            tool_calls: vec![call.clone()],
            finished_reason: "tool_calls".into(),
            ..AssistantMessage::default()
        })).unwrap();
        let mut dispatched = rows();
        dispatched[1].content.insert("message".into(), reply);
        dispatched.push(RunCommitRow {
            kind: RunRowKind::ToolDispatched,
            source_key: "dispatch".into(),
            content: json!({
                "call_id": call.id, "arguments": {}, "allow_basis": {"kind": "fixture"},
            }).as_object().unwrap().clone(),
        });
        assert_eq!(state.commit_batch(&store, &dispatched).await.unwrap(), CommitEffect::Applied);
        let previous = state.committed().clone();

        let result = crate::message_codec::encode_message(&Message::Tool(ToolMessage::new(
            &call, "changed workspace", ToolStatus::Completed,
        ))).unwrap();
        state.hold_tool_end(RunCommitRow {
            kind: RunRowKind::ToolEnded,
            source_key: "tool-result".into(),
            content: json!({
                "call_id": call.id, "outcome": "completed", "message": result,
                "workspaces": {"current_workspace_id": "fixture", "list": [{"id": "fixture", "cwd": "/updated"}]},
                "tool_state_update": {"fixture": {"version": "updated"}},
            }).as_object().unwrap().clone(),
        }).unwrap();
        let before_rejection = state.committed().clone();
        let rejected_close = RunCommitRow {
            kind: RunRowKind::StepEnded,
            source_key: "invalid-close".into(),
            content: json!({"outcome": "invalid"}).as_object().unwrap().clone(),
        };
        let rejected = state.commit_batch(&store, &[rejected_close]).await;
        assert!(matches!(rejected, Err(IntakeError::Storage(StoreError::RequestConflict))), "{rejected:?}");
        let durable = store.read_run_snapshot(
            &identity.session_id, &identity.agent_id, &identity.run_id, &lease,
        ).await.unwrap();
        assert_eq!(durable.version, previous.version);
        assert_eq!(Some(&durable.config), previous.config.as_ref().map(|config| config.value.as_ref()));
        assert_eq!(&durable.tool_state, previous.tool_state.as_ref());
        assert_eq!(state.committed().version, previous.version);
        assert_eq!(
            (
                anywhere_engine_store::store::workspace::cwd(
                    &state.committed().config.as_ref().unwrap().value, "fixture",
                ),
                state.committed().tool_state.contains_key("fixture"),
            ),
            (
                anywhere_engine_store::store::workspace::cwd(&durable.config, "fixture"),
                durable.tool_state.contains_key("fixture"),
            ),
            "the same committed version must expose the same workspace and tool state after rejection",
        );
        assert_eq!(state.committed(), &previous);
        assert_eq!(before_rejection, previous, "the draft must stay local before a commit");
        let working = state.tool_config().unwrap();
        assert_eq!(
            WorkspaceState::from_config(&working.value).unwrap().cwd("fixture"),
            Some("/updated"),
            "a subsequent tool can resolve the buffered workspace after rejection",
        );

        let close = RunCommitRow {
            kind: RunRowKind::StepEnded,
            source_key: "close".into(),
            content: serde_json::Map::from_iter([("outcome".into(), json!("completed"))]),
        };
        assert_eq!(state.commit_batch(&store, &[close]).await.unwrap(), CommitEffect::Applied);
        let committed = state.committed();
        assert_eq!(
            WorkspaceState::from_config(&committed.config.as_ref().unwrap().value)
                .unwrap()
                .cwd("fixture"),
            Some("/updated"),
        );
        assert_eq!(committed.tool_state["fixture"].value, json!({"version": "updated"}));
        assert!(!state.has_pending_tool_ends());
    }

    #[tokio::test]
    async fn a_real_model_commit_is_accepted_and_names_its_reply() {
        let Committed {
            lease,
            previous,
            version,
            delta,
        } = normal_commit().await;
        // The real receipt carries the open step and its assistant reply.
        assert!(matches!(
            delta.step,
            Some(RunCommitStep::Open { reply: Some(_), .. })
        ));
        assert_eq!(delta.messages.len(), 1);
        assert!(matches!(
            decode_messages(delta.messages.clone()).unwrap().as_slice(),
            [Message::Assistant(_)]
        ));
        let mut state = state_with(&lease, previous);
        let (outcome, context) = decode(
            &mut state,
            Ok(RunCommitOutcome::Committed {
                previous,
                version,
                delta,
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }),
            &rows(), false,
        )
        .unwrap();
        let context = context.unwrap();
        assert_eq!(context.first_seq.get(), previous.journal_seq + 1);
        let named = RunState::model_reply_seq(&rows(), &outcome, Some(&context));
        assert_eq!(named, std::num::NonZeroU64::new(version.journal_seq));
    }

    #[tokio::test]
    async fn a_gap_before_the_declared_batch_is_accepted() {
        let Committed {
            lease,
            previous,
            version,
            mut delta,
        } = normal_commit().await;
        let shift = 4;
        delta.first_seq = std::num::NonZeroU64::new(delta.first_seq.get() + shift).unwrap();
        let version = stored(version.revision, version.journal_seq + shift);
        for coordinate in &mut delta.message_coordinates {
            coordinate.seq += shift;
        }
        let mut state = state_with(&lease, previous);
        let (outcome, context) = decode(
            &mut state,
            Ok(RunCommitOutcome::Committed {
                previous,
                version,
                delta,
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }),
            &rows(), false,
        )
        .unwrap();
        assert_eq!(
            RunState::model_reply_seq(&rows(), &outcome, context.as_ref()),
            std::num::NonZeroU64::new(version.journal_seq)
        );
    }

    #[tokio::test]
    async fn a_batch_overlapping_the_previous_version_is_rejected() {
        let Committed {
            lease,
            previous,
            version,
            mut delta,
        } = normal_commit().await;
        // The first row moved back onto the prior version's own row.
        delta.first_seq = std::num::NonZeroU64::new(previous.journal_seq).unwrap();
        let mut state = state_with(&lease, previous);
        assert!(rejected(decode(
            &mut state,
            Ok(RunCommitOutcome::Committed {
                previous,
                version,
                delta,
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }),
            &rows(), false,
        )));
    }

    #[tokio::test]
    async fn the_declared_range_must_account_for_the_submitted_rows() {
        let Committed {
            lease,
            previous,
            version,
            delta,
        } = normal_commit().await;
        // One fewer row than the range holds.
        let mut state = state_with(&lease, previous);
        assert!(rejected(decode(
            &mut state,
            Ok(RunCommitOutcome::Committed {
                previous,
                version,
                delta: delta.clone(),
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }),
            &rows()[..1], false,
        )));
        // One more.
        let mut state = state_with(&lease, previous);
        let mut extra = rows();
        extra.push(RunCommitRow {
            kind: RunRowKind::StepEnded,
            source_key: "end".into(),
            content: serde_json::json!({"outcome": "completed"})
                .as_object()
                .unwrap()
                .clone(),
        });
        assert!(rejected(decode(
            &mut state,
            Ok(RunCommitOutcome::Committed {
                previous,
                version,
                delta,
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }),
            &extra, false,
        )));
    }

    #[tokio::test]
    async fn a_coordinate_outside_the_declared_batch_is_rejected() {
        // On the prior version's own row, or in a gap another writer owns.
        for seq in [0, 1] {
            let Committed {
                lease,
                previous,
                version,
                mut delta,
            } = normal_commit().await;
            delta.message_coordinates[0].seq = previous.journal_seq - seq;
            let mut state = state_with(&lease, previous);
            assert!(
                rejected(decode(
                    &mut state,
                    Ok(RunCommitOutcome::Committed {
                        previous,
                        version,
                        delta,
                        lease_remaining_seconds: None,
                        parent_revision: None,
                        product_auth: None,
                    }),
                    &rows(), false,
                )),
                "seq below the batch"
            );
        }
        // Past the committed version.
        let Committed {
            lease,
            previous,
            version,
            mut delta,
        } = normal_commit().await;
        delta.message_coordinates[0].seq = version.journal_seq + 1;
        let mut state = state_with(&lease, previous);
        assert!(rejected(decode(
            &mut state,
            Ok(RunCommitOutcome::Committed {
                previous,
                version,
                delta,
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }),
            &rows(), false,
        )));
    }

    /// One real terminal-only failure commit: the Runtime submits a single
    /// `run.ended` row and the Store reports where it landed. Returns the
    /// lease, the version before the batch and the receipt as the Store
    /// produced it, for a batch of `rows` rows ending in that terminal.
    async fn terminal_commit(open_step: bool) -> (LeaseToken, StoredVersion, RunCommitOutcome) {
        let config = serde_json::json!({"model": {"provider": "openai", "name": "model-a", "input_types": ["text/plain"]}});
        let (_directory, store, identity, lease, opened) =
            open_fixture(config.as_object().unwrap()).await;
        let mut previous = opened.snapshot.version;
        if open_step {
            // Open a step exactly as a committed model reply would, so the
            // Store sees an open step with no unfinished tool.
            let rows = rows();
            let RunCommitOutcome::Committed { version, .. } = store
                .commit_run(RunCommit {
                    product_id: PRODUCT.product_id,
                    session_id: &identity.session_id,
                    agent_id: "agent",
                    run_id: "run",
                    lease: &lease,
                    expected: previous,
                    rows: &rows,
                })
                .await
                .unwrap()
            else {
                panic!("expected a fresh commit")
            };
            previous = version;
        }
        let terminal = terminal_row(&lease);
        let receipt = store
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &identity.session_id,
                agent_id: "agent",
                run_id: "run",
                lease: &lease,
                expected: previous,
                rows: std::slice::from_ref(&terminal),
            })
            .await
            .unwrap();
        (lease, previous, receipt)
    }

    /// The Runtime's `run.ended` row for a terminal-only failure, built by the
    /// production terminal builder so the test locks the real shape (the Store
    /// requires a failed terminal to carry its failure reminder).
    fn terminal_row(_lease: &LeaseToken) -> RunCommitRow {
        crate::execution::terminal_row(
            &RunIdentity {
                product_id: PRODUCT.product_id.to_owned(),
                session_id: "session".into(),
                agent_id: "agent".into(),
                run_id: "run".into(),
            },
            crate::execution::Terminal::Failed,
            Some("fixture"),
        )
        .unwrap()
    }

    // @proves T-13
    // The step was still open, so the Store closed it with its own leading
    // `step.ended(failed)` and the receipt covers one row more than the Runtime
    // submitted. The ordinary range check refuses that; the terminal entry,
    // told the step was open, accepts exactly this shape.
    #[tokio::test]
    async fn an_open_step_terminal_accepts_the_store_added_step_end() {
        let (lease, previous, receipt) = terminal_commit(true).await;
        let RunCommitOutcome::Committed { previous: store_previous, version, delta, .. } = receipt else {
            panic!("expected a fresh commit")
        };
        assert_eq!(store_previous, previous);
        // Two rows in the Store's batch: its `step.ended(failed)` and the terminal.
        assert_eq!(delta.first_seq.get() + 1, version.journal_seq);
        assert!(matches!(delta.step, Some(RunCommitStep::Ended { .. })));

        let mut state = state_with(&lease, previous);
        let terminal = terminal_row(&lease);
        let rows = std::slice::from_ref(&terminal);
        assert!(
            rejected(decode(&mut state, Ok(RunCommitOutcome::Committed {
                previous, version, delta: delta.clone(),
                lease_remaining_seconds: None,
                parent_revision: None,
                product_auth: None,
            }), rows, false)),
            "the ordinary single-row check must refuse the two-row receipt"
        );
        let mut state = state_with(&lease, previous);
        let (outcome, _) = decode(
            &mut state,
            Ok(RunCommitOutcome::Committed { previous, version, delta, lease_remaining_seconds: None, parent_revision: None, product_auth: None, }),
            rows,
            true,
        )
        .unwrap();
        let CommitOutcome::Committed { delta, .. } = outcome else {
            panic!("a committed terminal")
        };
        // The Store's own `step.ended(failed)` for the open step 1, then the terminal.
        assert_eq!(delta.step, Some(LogicalStep::Ended { number: 1 }));
    }

    // The receipt's range against the submitted batch, when the Store adds
    // nothing: between steps the terminal is the batch's only row.
    // Between steps the Store adds nothing: the receipt covers exactly the one
    // row the Runtime submitted, and the view lands on the ended Run.
    #[tokio::test]
    async fn a_between_steps_terminal_covers_exactly_the_submitted_row() {
        let (lease, previous, receipt) = terminal_commit(false).await;
        let RunCommitOutcome::Committed { version, delta, .. } = receipt else {
            panic!("expected a fresh commit")
        };
        assert_eq!(delta.first_seq.get(), version.journal_seq, "one row: the terminal alone");
        let mut state = state_with(&lease, previous);
        let terminal = terminal_row(&lease);
        let (outcome, _) = decode(
            &mut state,
            Ok(RunCommitOutcome::Committed { previous, version, delta, lease_remaining_seconds: None, parent_revision: None, product_auth: None, }),
            std::slice::from_ref(&terminal),
            true,
        )
        .unwrap();
        // `decode` only judges and translates the receipt; applying it is the
        // caller's step. The decoded delta is what the terminal commits.
        let CommitOutcome::Committed { delta, .. } = outcome else {
            panic!("a committed terminal")
        };
        assert_eq!(delta.step, Some(LogicalStep::Ended { number: 0 }));
    }

    // @proves T-13
    // The extra row is a privilege of the terminal entry only, and only when it
    // really is the Store's `step.ended`: a receipt that names two rows without
    // ending the Run is refused even for the terminal entry.
    #[tokio::test]
    async fn the_terminal_entry_refuses_an_extra_row_that_does_not_end_the_run() {
        let Committed { lease, previous, version, mut delta } = normal_commit().await;
        // Shift the declared first row back by one so the range covers one row
        // more than the single terminal row submitted.
        delta.first_seq = std::num::NonZeroU64::new(delta.first_seq.get() - 1).unwrap();
        let mut state = state_with(&lease, previous);
        let terminal = terminal_row(&lease);
        assert!(rejected(decode(
            &mut state,
            Ok(RunCommitOutcome::Committed { previous, version, delta: delta.clone(), lease_remaining_seconds: None, parent_revision: None, product_auth: None, }),
            std::slice::from_ref(&terminal),
            true,
        )));
    }

    // The receipt's range against the caller's own view of the step. A test of
    // the receipt check itself; it maps to no single spec constraint.
    // The extra row is granted only when the caller's own view says the step
    // was still open. A closed step (`open = false`) is told the same
    // two-row story — a leading row and an ended step — and must refuse it:
    // the Store adds a `step.ended` only for a step it closes itself, so a
    // receipt like this for a closed step names a row nobody wrote.
    #[tokio::test]
    async fn a_closed_step_terminal_refuses_the_extra_row_even_when_it_ends_the_run() {
        // A real terminal commit between steps: one row, the terminal alone.
        let (lease, previous, receipt) = terminal_commit(false).await;
        let RunCommitOutcome::Committed { version, mut delta, .. } = receipt else {
            panic!("expected a fresh commit")
        };
        assert!(matches!(delta.step, Some(RunCommitStep::Ended { .. })));
        assert_eq!(
            delta.first_seq.get(),
            version.journal_seq,
            "between steps the terminal is the batch's only row"
        );
        // Extend the declared batch by one leading row, after `previous`: the
        // shape the Store produces when it closes an open step itself. The
        // terminal, and the reminder message on it, move to the second row.
        let version = stored(version.revision, version.journal_seq + 1);
        for coordinate in &mut delta.message_coordinates {
            coordinate.seq += 1;
        }
        assert!(
            delta.covers_batch(previous, version, 2),
            "the fixture must describe exactly a two-row batch"
        );
        let terminal = terminal_row(&lease);
        // Told the step was open, this is the accepted Store-added shape.
        let mut state = state_with(&lease, previous);
        assert!(decode(
            &mut state,
            Ok(RunCommitOutcome::Committed { previous, version, delta: delta.clone(), lease_remaining_seconds: None, parent_revision: None, product_auth: None, }),
            std::slice::from_ref(&terminal),
            true,
        )
        .is_ok());
        // Told the step was closed, it is refused: the single terminal row
        // cannot account for two rows.
        let mut state = state_with(&lease, previous);
        assert!(
            rejected(decode(
                &mut state,
                Ok(RunCommitOutcome::Committed { previous, version, delta, lease_remaining_seconds: None, parent_revision: None, product_auth: None, }),
                std::slice::from_ref(&terminal),
                false,
            )),
            "a closed step must not accept a Store-added step end"
        );
    }

    #[tokio::test]
    async fn an_exact_replay_carries_no_batch_and_no_reply_slot() {
        let Committed {
            lease, previous, ..
        } = normal_commit().await;
        let mut state = state_with(&lease, previous);
        let (outcome, context) = decode(
            &mut state,
            Ok(RunCommitOutcome::AlreadyCommitted {
                receipt: StoredReplay {
                    version: stored(2, 9),
                    first_seq: NonZeroU64::new(8).unwrap(),
                    preceding: Some(NonZeroU64::new(7).unwrap()),
                },
            }),
            &rows(), false,
        )
        .unwrap();
        // The receipt reaches the Run state whole: version, first row and the
        // subject's preceding row, exactly as the Store declared them.
        let CommitOutcome::AlreadyCommitted { receipt } = outcome else {
            panic!("an exact replay carries no batch");
        };
        assert_eq!(receipt.version, stored(2, 9));
        assert_eq!(receipt.first_seq.get(), 8);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(7));
        assert!(context.is_none());
        assert_eq!(
            RunState::model_reply_seq(&rows(), &outcome, context.as_ref()),
            None
        );
    }

    /// A Runtime replay receipt, as `decode_receipt` hands it to the Run state.
    fn runtime_receipt(
        version: StoredVersion,
        first_seq: u64,
        preceding: Option<u64>,
    ) -> ReplayReceipt {
        ReplayReceipt {
            version: version,
            first_seq: NonZeroU64::new(first_seq).unwrap(),
            preceding: preceding.map(|seq| NonZeroU64::new(seq).unwrap()),
        }
    }

    /// A view on `known` may extend itself by a replayed batch of `rows` rows
    /// exactly when the receipt's preceding row is that view's watermark.
    fn extends(
        known: StoredVersion,
        version: StoredVersion,
        first_seq: u64,
        preceding: Option<u64>,
        rows: u64,
    ) -> bool {
        ReplayStep::from_receipt(
            known,
            &runtime_receipt(version, first_seq, preceding),
            rows,
        )
        .is_some()
    }

    /// A view on watermark `known` whose revision is below every receipt here.
    fn on(known: u64) -> StoredVersion {
        stored(0, known)
    }

    // The receipt, not the submitted rows, places the batch; the view must
    // stand exactly on the subject's row before it.
    #[test]
    fn a_view_on_the_preceding_row_is_extended_and_the_receipt_survives_whole() {
        // A batch directly after the view: two rows, 6..=7.
        assert!(extends(on(5), stored(1, 7), 6, Some(5), 2));
        // The same two rows after a gap another subject left (rows 6..=9).
        assert!(extends(on(5), stored(1, 11), 10, Some(5), 2));
        // The first batch of the subject: no preceding row, zero watermark.
        assert!(extends(on(0), stored(1, 2), 1, None, 2));
        // The subject's first batch may start anywhere the session's numbering
        // has reached: rows before it belong to other subjects, not to a batch
        // this view missed.
        assert!(extends(on(0), stored(1, 11), 10, None, 2));
        let step = ReplayStep::from_receipt(
            stored(3, 5),
            &runtime_receipt(stored(4, 11), 10, Some(5)),
            2,
        )
        .unwrap();
        assert_eq!(step.version, stored(4, 11));
        // The revision may advance by more than one across the gap.
        assert!(extends(on(5), stored(9, 11), 10, Some(5), 2));
        // A single row at the top of the range is the batch's last row; the
        // arithmetic must not overflow before it gets there.
        assert!(extends(on(0), stored(1, u64::MAX), u64::MAX, None, 1));
        // Two rows cannot end at the top of the range.
        assert!(!extends(on(0), stored(1, u64::MAX), u64::MAX, None, 2));
    }

    #[test]
    fn a_view_off_the_preceding_row_is_not_extended() {
        // The view missed a batch of this subject: it stands below the
        // receipt's preceding row.
        assert!(!extends(on(4), stored(1, 7), 6, Some(5), 2));
        assert!(!extends(on(0), stored(1, 11), 10, Some(5), 2));
        // The view already passed the preceding row.
        assert!(!extends(on(6), stored(1, 7), 6, Some(5), 2));
        // The receipt names no preceding row but the view holds one.
        assert!(!extends(on(5), stored(1, 7), 6, None, 2));
        // The receipt names a preceding row but the view is at zero.
        assert!(!extends(on(0), stored(1, 7), 6, Some(5), 2));
    }

    #[test]
    fn the_batch_must_account_for_the_submitted_rows_inside_its_own_range() {
        // Exactly the submitted rows, and no row before the batch's first.
        assert!(!extends(on(5), stored(1, 7), 6, Some(5), 1));
        assert!(!extends(on(5), stored(1, 7), 6, Some(5), 3));
        assert!(!extends(on(5), stored(1, 7), 6, Some(5), 0));
        // The first row overlaps the preceding row.
        assert!(!extends(on(5), stored(1, 7), 5, Some(5), 3));
        assert!(!extends(on(5), stored(1, 7), 4, Some(5), 4));
        // The first row lies past the version, or no row is left for it.
        assert!(!extends(on(5), stored(1, 7), 8, Some(5), 1));
        // A preceding row at or above the first row cannot exist.
        assert!(!extends(on(6), stored(1, 7), 6, Some(6), 2));
    }

    #[test]
    fn a_replay_never_moves_the_revision_backwards() {
        // The view is at revision 3: a batch recorded at revision 2 is behind it.
        assert!(!extends(stored(3, 5), stored(2, 7), 6, Some(5), 2));
        // At or above the view's revision is fine.
        assert!(extends(stored(3, 5), stored(3, 7), 6, Some(5), 2));
        assert!(extends(stored(3, 5), stored(4, 7), 6, Some(5), 2));
        // The same batch for a view at the same watermark but a lower revision.
        assert!(extends(stored(1, 5), stored(2, 7), 6, Some(5), 2));
    }
}

#[cfg(test)]
#[path = "../../tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
