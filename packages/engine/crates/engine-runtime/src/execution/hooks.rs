use anywhere_engine_core::{
    ContextUpdate, HardLimit, Hooks, Message, PortError, PortFuture, PreStepAction, PreparedTool,
    StepEvent, Stop, StopDecision, ToolCall,
};
use anywhere_engine_store::store::{
    BoundaryIntakeOutcome, CompactionStore, CompactionTrigger, HookNotice, LeaseStore, RunCommitStore, RunIntakeStore,
    RunCommitRow, RunRowKind, RunWriteGuard, StoreError, ToolSourceBatch, ToolSourceMode, has_step_boundary, has_stop_hook,
};
use serde_json::json;
use tokio::sync::Mutex;

use crate::run_state::{IntakeError, LogicalStep};

use super::{
    Resident, RunModel, RunTools, RunWrites, Terminal, committed_hook_states,
    budget::RunClock,
    compaction::Maintenance,
    lease::RunControl,
    record::{fact, terminal_row},
    stop_gate::{StopGateReply, StopGateRequest},
};

/// The reason recorded when a Run resumes with an open step whose model call
/// already failed and no more specific reason was hydrated with it (R-12).
const OPEN_STEP_FAILURE: &str = "the open step's model call failed before this Run resumed";

/// CP-13: the most times a `completed` ending consumes a manual compaction
/// intent and retries before it gives up and surfaces the Store's refusal.
/// One intent is consumed per round, so this bounds a source that keeps filing
/// intents while the ending is closing. A stop or a lost execution right ends
/// the loop earlier on its own.
const MAX_COMPACTION_RETRIES: u32 = 50;

/// HK-14: how many consecutive times this Run's ending may be vetoed before the
/// next ending is non-vetoable. "Each veto goes one more step, and the ending
/// after the limit is reached is non-vetoable (K-14)", so a handler that vetoes
/// every ending cannot keep the Run alive until the step or wall-clock budget
/// runs out.
///
/// The spec states the rule but gives no number. **8 is an implementation
/// choice**, the same order as the stop-hook limit of common agent frameworks;
/// the number is pending in the spec (HK-14). It is a fixed value here, not a
/// configuration key, until the spec supplies one.
///
/// The count is per holder: it lives in memory for this Run's current holder
/// and starts again from zero on takeover. Nothing durable identifies a veto
/// as a stop veto (its notice row has the same declared fields as a
/// `step_boundary` injection), so a taking-over holder does not reconstruct
/// the count and never parses source keys to guess it. A Run that is handed
/// over N times can therefore be vetoed up to N times this limit; what bounds
/// that across takeovers is the persistent hard limit (K-14): the step budget,
/// `budget.max_steps`, whose default is 500.
pub const STOP_VETO_LIMIT: usize = 8;

pub(super) struct Boundaries<'a, 'claim, S, M: RunModel, T> {
    pub store: &'a RunWrites<'claim, S>,
    pub clock: RunClock,
    /// The database wall clock the Run's snapshot sampled, the same origin the
    /// tool port stamps its results with. The stop gate's failure exit settles
    /// unfinished tools with it.
    pub database_now: f64,
    pub window: &'a RunControl,
    pub resident: &'a Mutex<Resident<M::Forwarding>>,
    pub model: &'a M,
    pub tools: &'a T,
    pub is_main: bool,
    pub end_pending: bool,
    pub stop_applied: Vec<RunCommitRow>,
    pub compaction_trigger: Option<CompactionTrigger>,
    pub compacted_at_pre_step: bool,
    pub recovery_only_context: bool,
    /// CP-02: the last predictive estimate, keyed by the effective configuration
    /// and the exact context it was computed for. A step that changed neither
    /// reuses it without reading the context again.
    pub estimate: Option<Estimate>,
    pub sync_tool_context: bool,
    /// HK-14: endings vetoed so far in this Run by this holder.
    pub vetoes: usize,
}

/// One predictive estimate and what it was computed from (CP-02).
#[derive(Clone, Copy)]
pub(super) struct Estimate {
    pub source_seq: std::num::NonZeroU64,
    /// The committed version the context stood on: the same message count with
    /// a different last sequence is a different context, so a replacement that
    /// keeps the length can never hit an estimate of the context it replaced.
    pub journal_seq: u64,
    pub context_len: usize,
    pub used: Option<u64>,
}

impl Estimate {
    /// Whether this estimate was computed for exactly this configuration and
    /// this context. All three parts of the key must match: the configuration
    /// source, the committed Journal sequence the context stood on, and its
    /// length. The sequence is what separates two contexts of equal length.
    pub(super) fn covers(
        &self,
        source_seq: std::num::NonZeroU64,
        journal_seq: u64,
        context_len: usize,
    ) -> bool {
        self.source_seq == source_seq
            && self.journal_seq == journal_seq
            && self.context_len == context_len
    }
}

impl<'a, 'claim, S, M, T> Boundaries<'a, 'claim, S, M, T>
where
    S: RunIntakeStore + RunCommitStore + CompactionStore + LeaseStore,
    M: RunModel,
    T: RunTools,
{
    pub(super) fn maintenance(&self) -> Maintenance<'a, 'claim, S, M, T> {
        Maintenance {
            store: self.store,
            window: self.window,
            resident: self.resident,
            model: self.model,
            tools: self.tools,
        }
    }

    async fn limit(&self) -> Result<Option<HardLimit>, PortError> {
        let resident = self.resident.lock().await;
        self.window.check()?;
        let config = resident.config()?;
        Ok(self
            .clock
            .limit(&config.value, resident.state.committed().step.number())?)
    }

    /// T-07. The row is not committed here: the caller merges it with the step
    /// boundary when that is the next commit, and commits it alone otherwise.
    async fn tool_source_row(&self) -> Result<Option<(RunCommitRow, ToolSourceBatch)>, PortError> {
        let (config, prior, run_id, step) = {
            let resident = self.resident.lock().await;
            (
                resident.config()?,
                resident.state.committed().tool_sources.clone(),
                resident.state.identity().run_id.clone(),
                resident.state.committed().step.number(),
            )
        };
        let preparation = super::ToolPreparation {
            control: self.window,
            lease: self.store.token,
            run_id: &run_id,
        };
        let sources = self
            .window
            .external(self.tools.discover_sources(&config, &prior, &preparation, step))
            .await?;
        let mode = if prior.is_initialized() {
            if sources.is_empty() {
                return Ok(None);
            }
            ToolSourceMode::Delta
        } else {
            ToolSourceMode::Initial
        };
        let batch = ToolSourceBatch { mode, sources };
        let resident = self.resident.lock().await;
        let state = &resident.state;
        let row = fact(
            state.identity(),
            state.committed().step.number(),
            RunRowKind::ToolsResolved,
            json!(batch),
        )?;
        Ok(Some((row, batch)))
    }

    pub(super) async fn prepare_tool_sources(&self) -> Result<(), PortError> {
        let Some((row, _)) = self.tool_source_row().await? else {
            return Ok(());
        };
        self.commit_rows(vec![row]).await?;
        let resident = self.resident.lock().await;
        self.tools
            .install_sources(resident.state.committed().tool_sources.clone());
        Ok(())
    }

    async fn commit_rows(&self, rows: Vec<RunCommitRow>) -> Result<(), PortError> {
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        resident.state.commit_batch_or_reload(self.store, &rows).await?;
        resident.flush_held_continuation();
        Ok(())
    }

    async fn close_step(&mut self) -> Result<(), PortError> {
        if !self.end_pending {
            return Ok(());
        }
        let row = {
            let mut resident = self.resident.lock().await;
            self.window.check()?;
            if matches!(resident.state.committed().step, LogicalStep::Ended { .. }) {
                resident.dispatched.clear();
                resident.tool_rewrites.clear();
                self.end_pending = false;
                return Ok(());
            }
            let state = &resident.state;
            fact(
                state.identity(),
                state.committed().step.number(),
                RunRowKind::StepEnded,
                json!({ "outcome": "completed" }),
            )?
        };
        // A step end is a single `step.ended` row, which the Store's CP-13
        // guard does not cover: the guard applies only to a `completed`
        // terminal and to the fast text close, so a step end is never refused
        // behind a pending manual compaction and needs no consumption retry.
        // An intent that arrived while the step ran is read by the next
        // `before_model`, which carries its replacement to the kernel there.
        self.commit_rows(vec![row]).await?;
        let mut resident = self.resident.lock().await;
        resident.dispatched.clear();
        resident.tool_rewrites.clear();
        self.end_pending = false;
        Ok(())
    }

    pub(super) async fn finish_failed_step(&mut self) -> Result<(), PortError> {
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let state = &mut resident.state;
        let run = state.identity();
        // R-12: a failed terminal always carries the reason this Run knows: the
        // reactive-overflow reason hydrated with the open step, else the fact
        // that its model call failed. It never records "no reason".
        let reason = state
            .overflow_reason()
            .map_or_else(|| OPEN_STEP_FAILURE.to_owned(), str::to_owned);
        let rows = [
            fact(
                run,
                state.committed().step.number(),
                RunRowKind::StepEnded,
                json!({ "outcome": "failed", "reason": reason }),
            )?,
            terminal_row(run, Terminal::Failed, Some(&reason))?,
        ];
        state.commit_batch_or_reload(self.store, &rows).await?;
        Ok(())
    }

    /// The reactive-overflow terminal is a `failed` terminal, which the Store's
    /// CP-13 guard does not cover: the guard applies only to a `completed`
    /// terminal and to the fast text close, because a Run that already failed
    /// must always be able to record its reason. So a pending manual compaction
    /// never refuses this terminal and no consumption retry is needed; the
    /// intent stays for the next Run that reaches a safe point.
    pub(super) async fn finish_overflow(&mut self) -> Result<(), PortError> {
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let state = &mut resident.state;
        let reason = state
            .overflow_reason()
            .ok_or(IntakeError::InvalidProjection)?;
        let row = terminal_row(state.identity(), Terminal::Failed, Some(reason))?;
        state.commit_batch_or_reload(self.store, &[row]).await?;
        Ok(())
    }

    /// R-05: the Runtime's own terminal for a failed Run, written when the Store
    /// did not already write one. The reason is durable in `run.ended`.
    ///
    /// The batch is terminal-only, the same shape the Store's own intake
    /// failure writes: when the step is still open the Store closes it as
    /// `step.ended(failed)` inside the same transaction, so the journal never
    /// keeps a half-open step behind an ended Run. A step that already ended is
    /// left exactly as the Store recorded it.
    pub(super) async fn finish_failure(&self, reason: &str) -> Result<(), PortError> {
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let state = &mut resident.state;
        if matches!(state.committed().step, LogicalStep::Ended { .. }) {
            // The Store already ended this Run in its own transaction.
            return Ok(());
        }
        let open = matches!(state.committed().step, LogicalStep::Open { .. });
        let row = terminal_row(state.identity(), Terminal::Failed, Some(reason))?;
        state.commit_terminal(self.store, &[row], open).await?;
        Ok(())
    }

    /// R-12, the last leg: what the Runtime does when the kernel hands back
    /// "interrupted". The decision is made on the Runtime's two explicitly
    /// declared states first, and `control.check()` raises exactly those two —
    /// a node shutdown, which the caller hands over on (L-05), and a lost
    /// execution right, on which not one row is written (L-09).
    ///
    /// What passes that check is an unexpected cancellation: the execution
    /// right is still valid and no stop was initiated. It is wound down as
    /// `failed`, and the failure reason states that this was an unexpected
    /// cancellation. A node shutdown is never read as a business failure merely
    /// because a cancellation was seen, and a user stop is never fabricated.
    ///
    /// The close is the ending gate's failure exit, not a terminal-only batch:
    /// a call the holder dispatched and never saw a result for is settled as
    /// RESULT_UNKNOWN in the same transaction, because the Store refuses to end
    /// a step over an unfinished tool (T-13).
    pub(super) async fn settle_interrupted(&self, control: &RunControl) -> Result<Terminal, PortError> {
        control.check()?;
        self.finish_stop_failure(super::UNEXPECTED_CANCELLATION).await?;
        Ok(Terminal::Failed)
    }

    /// HK-14/K-13, R-12: close the open step and commit the failed terminal in
    /// one batch, with the caller's reason. Two callers end a Run here: the
    /// stop gate's declared failure, and an unexpected cancellation the kernel
    /// handed back while the execution right was still held.
    ///
    /// T-13: every pair the Run opened must be closed by its `run.ended`. A
    /// call the holder dispatched and never saw a result for is settled here,
    /// in the same transaction, as `RESULT_UNKNOWN` (S-01, S-02) — the row the
    /// tool port writes when it has no result. Without it the Store refuses
    /// the whole batch (a step cannot end over an unfinished tool) and the Run
    /// is left half open behind an error that is nobody's business failure.
    ///
    /// Today this cannot be reached through the kernel: the only vetoable end
    /// gate is `finish_final_reply`, whose reply declares no tool, and a
    /// dispatch can only exist for a declared call. The branch is kept because
    /// that invariant is maintained by derivation alone — asynchronous tools or
    /// a stop in mid-step would open this path — and this is the correct
    /// terminal shape for it when they do.
    pub(super) async fn finish_stop_failure(&self, text: &str) -> Result<(), PortError> {
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let (run, step, dispatched, declared, blocked) = {
            let state = &resident.state;
            if matches!(state.committed().step, LogicalStep::Ended { .. }) {
                // The Store already ended this Run in its own transaction; a
                // second step end would be a second close of a closed pair (T-10).
                return Ok(());
            }
            // `dispatched` holds exactly the calls with a committed dispatch and
            // no result yet: the tool port removes a call when it ends and the
            // step close clears the rest. Their names come from the open step's
            // own model declaration.
            let dispatched: Vec<(String, Option<f64>)> = resident
                .dispatched
                .iter()
                .map(|(id, at)| (id.clone(), *at))
                .collect();
            let declared = match &state.committed().step {
                LogicalStep::Open { reply: Some(reply), .. } => reply.tool_calls.clone(),
                _ => Vec::new(),
            };
            (
                state.identity().clone(),
                state.committed().step.number(),
                dispatched,
                declared,
                resident.blocks.has_unanswered(),
            )
        };
        let mut rows = Vec::new();
        if !dispatched.is_empty() {
            // Every dispatched call was declared by this step's model reply.
            if dispatched.iter().any(|(id, _)| !declared.iter().any(|call| call.id == *id)) {
                return Err(IntakeError::InvalidProjection.into());
            }
            // A pending block is closed by `resolve` (C-04), never by a Run
            // batch; the kernel does not reach the end gate with one.
            if blocked {
                return Err(IntakeError::InvalidProjection.into());
            }
            let now = self.database_now + self.clock.sampled_at.elapsed().as_secs_f64();
            for (id, started_at) in &dispatched {
                let call = declared
                    .iter()
                    .find(|call| call.id == *id)
                    .ok_or(IntakeError::InvalidProjection)?;
                rows.push(super::tools::unknown_tool_end(&run, step, call, *started_at, now)?);
            }
        }
        rows.push(fact(
            &run,
            step,
            RunRowKind::StepEnded,
            json!({ "outcome": "failed" }),
        )?);
        rows.push(terminal_row(&run, Terminal::Failed, Some(text))?);
        resident.state.commit_batch_or_reload(self.store, &rows).await?;
        resident.dispatched.clear();
        resident.tool_rewrites.clear();
        Ok(())
    }

        async fn intake_boundary(&self) -> Result<BoundaryIntake, PortError> {
        let hook = {
            let resident = self.resident.lock().await;
            self.window.check()?;
            let committed = resident.state.committed();
            let config = committed
                .config
                .as_ref()
                .ok_or(IntakeError::InvalidProjection)?;
            (self.tools.step_boundary_enabled() && has_step_boundary(&config.value)).then(|| {
                (
                    resident.state.identity().clone(),
                    committed.step.number(),
                    config.value.clone(),
                    committed_hook_states(&committed.tool_state),
                )
            })
        };
        let Some((run, step, config, hook_states)) = hook else {
            return Ok(BoundaryIntake::Deferred);
        };
        let token = self.store.token;
        let point = format!("step:{step}");
        loop {
            let snapshot = self.store.store.peek_step_boundary_with_states(
                &run.session_id, &run.agent_id, &run.run_id, token, step, Some(hook_states.clone()),
            ).await.inspect_err(|error| {
                if matches!(error, StoreError::LeaseDenied) {
                    self.window.request_stop(super::lease::StopReason::LeaseLost);
                }
            })?;
            let frozen = super::step_boundary::consult(
                self.store, self.tools, &run, self.is_main, &point, &config, snapshot,
            ).await?;
            // The Store validates its own failure batch against this exact row.
            let failed_terminal = frozen.terminal.clone();
            let mut resident = self.resident.lock().await;
            self.window.check()?;
            match self.store.intake_frozen_step(
                &run.session_id, &run.agent_id, &run.run_id, token, step, frozen,
                RunWriteGuard::unrestricted(),
            ).await {
                Err(StoreError::BoundaryInputsChanged) => continue,
                Ok(BoundaryIntakeOutcome::Failed(committed)) => {
                    // The Store ended the Run in its own transaction. Adopt that
                    // receipt so this view agrees the Run is over, then stop with
                    // the recorded reason rather than a bare error.
                    let text = failure_text(failed_terminal.as_ref());
                    let rows = failed_terminal.iter().cloned().collect::<Vec<_>>();
                    resident.state.apply_hook_notice_receipt(committed, &rows)?;
                    return Err(text.into());
                }
                Ok(BoundaryIntakeOutcome::Read(receipt)) => {
                    return Ok(BoundaryIntake::Read(resident.state.apply_step_intake(Ok(receipt))?));
                }
                Err(error) => return Ok(BoundaryIntake::Read(resident.state.apply_step_intake(Err(error))?)),
            }
        }
    }

    pub(super) async fn finish(&mut self, terminal: Terminal) -> Result<(), PortError> {
        if self.window.is_closed() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut self.stop_applied);
        {
            let resident = self.resident.lock().await;
            self.window.check()?;
            let state = &resident.state;
            let step = state.committed().step.number();
            if self.end_pending {
                rows.push(fact(
                    state.identity(),
                    step,
                    RunRowKind::StepEnded,
                    json!({ "outcome": "completed" }),
                )?);
            }
            rows.push(terminal_row(state.identity(), terminal, None)?);
        }
        // A `completed` terminal is behind the CP-13 guard: an intent that
        // arrived during the final answer is read before the Run closes. This
        // is the one close the guard refuses, so it is the one that retries.
        //
        // CP-13: the retry is a loop, not a single second attempt. Another
        // intent can arrive while the consumption that answers one refusal is
        // landing, so the retried ending can be refused again. Giving up there
        // exits the Run on a storage error with its step still open and its
        // credential already released.
        // A stop or a lost execution right ends the loop before the next
        // consumption: the Run is handed over or abandoned, never closed as
        // failed. The ending is already built, so the consumption's own
        // context update is unused.
        retry_behind_manual_compaction(
            || self.commit_rows(rows.clone()),
            || async { self.window.check() },
            || async { self.consume_manual_compaction(ContextUpdate::Unchanged).await.map(|_| ()) },
        )
        .await?;
        let mut resident = self.resident.lock().await;
        resident.dispatched.clear();
        resident.tool_rewrites.clear();
        Ok(())
    }

    async fn manual_after(&self, intake: ContextUpdate) -> Result<ContextUpdate, PortError> {
        if self
            .resident
            .lock()
            .await
            .state
            .compaction()
            .intent_through
            .is_none()
        {
            return Ok(intake);
        }
        let compacted = self
            .maintenance()
            .compact(CompactionTrigger::Manual)
            .await?;
        Ok(match compacted {
            ContextUpdate::Replace { context, mut added } => {
                if let ContextUpdate::Append(mut input) | ContextUpdate::Replace { added: mut input, .. } = intake {
                    input.append(&mut added);
                    added = input;
                }
                ContextUpdate::Replace { context, added }
            }
            ContextUpdate::Unchanged => intake,
            ContextUpdate::Append(_) | ContextUpdate::ConfirmTools { .. } => {
                return Err(IntakeError::InvalidProjection.into());
            }
        })
    }

    async fn finish_manual_compaction(&self) -> Result<ContextUpdate, PortError> {
        // CP-13: with no known intent there is nothing to consume, so the dedicated
        // read is skipped and this costs no round trip. An intent that arrives
        // while the step runs is still honoured, by one of two reachable paths:
        // the next `before_model` reads it and carries its replacement to the
        // kernel, or, when the Run is ending, the Store refuses the `completed`
        // terminal (CP-13) and `finish` consumes the intent before it retries.
        // A step end and a `failed` terminal are not guarded, so neither needs
        // a consumption retry of its own.
        if self
            .resident
            .lock()
            .await
            .state
            .compaction()
            .intent_through
            .is_none()
        {
            return Ok(ContextUpdate::Unchanged);
        }
        self.consume_manual_compaction(ContextUpdate::Unchanged).await
    }

    /// CP-13: read and carry out the manual compaction an intent announced,
    /// before the step that is closing may commit its end.
    async fn consume_manual_compaction(
        &self,
        update: ContextUpdate,
    ) -> Result<ContextUpdate, PortError> {
        // On takeover the previous node may already have read an intent. Give
        // it its outcome before another input can replace its coordinate.
        let mut update = self.manual_after(update).await?;
        loop {
            let (progress, intake) = {
                let mut resident = self.resident.lock().await;
                self.window.check()?;
                let scope = resident.state.compaction_scope()?;
                let receipt = self.store.read_explicit_compaction(scope).await;
                // C-05/CP-13: buffered tool results must land before the
                // consuming intake can run, including after a takeover.
                let receipt = match receipt {
                    Err(StoreError::RequestConflict) if resident.state.has_pending_tool_ends() => {
                        resident.state.commit_batch_or_reload(self.store, &[]).await?;
                        let scope = resident.state.compaction_scope()?;
                        self.store.read_explicit_compaction(scope).await
                    }
                    receipt => receipt,
                };
                let progress = receipt.as_ref().is_ok_and(|result| {
                    result.version.journal_seq > result.previous.journal_seq
                });
                (progress, resident.state.apply_step_intake(receipt)?)
            };
            if !progress {
                return Ok(update);
            }
            if let ContextUpdate::Append(messages) = intake {
                update = merge_appended(update, &messages);
            }
            update = self.manual_after(update).await?;
        }
    }
}

/// CP-13: submit an ending, and each time the Store refuses it behind an
/// unread manual compaction intent, consume the intent and submit again.
///
/// The loop is bounded. One intent is consumed per round, so a source that
/// keeps filing intents while the ending is closing would otherwise keep the
/// Run here forever; after [`MAX_COMPACTION_RETRIES`] rounds the last refusal
/// is returned and the caller surfaces it. `check` runs before every
/// consumption, so a stop or a lost execution right leaves at once through its
/// own error: the Run is handed over or abandoned, never closed as failed.
///
/// It is written over its three effects, rather than over the Store and the
/// claim, so the bound and the early exit can be driven directly.
async fn retry_behind_manual_compaction<F, K, C, CE>(
    mut submit: impl FnMut() -> F,
    mut check: impl FnMut() -> K,
    mut consume: impl FnMut() -> C,
) -> Result<(), PortError>
where
    F: Future<Output = Result<(), PortError>>,
    K: Future<Output = Result<(), PortError>>,
    C: Future<Output = Result<(), CE>>,
    CE: Into<PortError>,
{
    let mut rounds = 0u32;
    loop {
        match submit().await {
            Err(error) if is_pending_compaction(&error) => {
                rounds = rounds.saturating_add(1);
                if rounds > MAX_COMPACTION_RETRIES {
                    return Err(error);
                }
                check().await?;
                consume().await.map_err(Into::into)?;
            }
            result => return result,
        }
    }
}

/// The reason a Store-written failure terminal recorded, for the error the
/// boundary reports after the Run has already ended.
fn failure_text(terminal: Option<&RunCommitRow>) -> String {
    terminal
        .and_then(|row| row.content["stop_reason"]["text"].as_str())
        .filter(|text| !text.is_empty())
        .map_or_else(|| "Step boundary Hook ended the Run".to_owned(), str::to_owned)
}

/// Whether an error is the Store refusing to close behind an unread manual
/// compaction. `commit_batch_or_reload` reports storage faults as
/// `IntakeError::Storage`, and a bare `StoreError` when the commit request
/// itself could not be built.
fn is_pending_compaction(error: &PortError) -> bool {
    let mut current = Some(error.as_ref() as &(dyn std::error::Error + 'static));
    while let Some(error) = current {
        if let Some(IntakeError::Storage(StoreError::PendingManualCompaction)) =
            error.downcast_ref::<IntakeError>()
        {
            return true;
        }
        if let Some(StoreError::PendingManualCompaction) = error.downcast_ref::<StoreError>() {
            return true;
        }
        current = error.source();
    }
    false
}

fn stop_rows(run_id: &str, step: u64, applied: &[super::HookApplied]) -> Vec<RunCommitRow> {
    applied.iter().map(|answer| {
        let mut row = answer.row("stop", None);
        row.source_key = format!("hook:{}:{run_id}:{step}:applied", answer.hook_id);
        row
    }).collect()
}

/// Fold one boundary's producer output into the intake update so the kernel
/// sees every injected message exactly once, in producer order.
fn merge_appended(intake: ContextUpdate, appended: &[Message]) -> ContextUpdate {
    match intake {
        ContextUpdate::Unchanged => ContextUpdate::Append(appended.to_vec()),
        ContextUpdate::Append(mut messages) => {
            messages.extend_from_slice(appended);
            ContextUpdate::Append(messages)
        }
        ContextUpdate::Replace {
            mut context,
            mut added,
        } => {
            context.extend_from_slice(appended);
            added.extend_from_slice(appended);
            ContextUpdate::Replace { context, added }
        }
        ContextUpdate::ConfirmTools { results, mut added } => {
            added.extend_from_slice(appended);
            ContextUpdate::ConfirmTools { results, added }
        }
    }
}

/// Which step-boundary path `before_model` is on.
enum BoundaryIntake {
    /// The step-boundary hook path read the intake under its frozen snapshot.
    Read(ContextUpdate),
    /// The ordinary path: `before_model` reads the intake itself.
    Deferred,
}

/// The step-boundary rows, assembled without any `await` (R-10: the resolved
/// tools precede the environment notice, CF-19). A plain function: the notice
/// is rendered from the state and facts it is handed, so a merged boundary
/// answer can be consumed here and nowhere later.
struct BoundaryPlan;

impl BoundaryPlan {
    #[allow(clippy::too_many_arguments)]
    fn assemble(
        state: &mut crate::run_state::RunState<anywhere_engine_store::store::LeaseToken>,
        is_main: bool,
        resolved: Option<(RunCommitRow, ToolSourceBatch)>,
        // `Some` only while the facts were read for the configuration the
        // committed state carries; `None` publishes no Device fact.
        facts_for: Option<std::num::NonZeroU64>,
        device_info: &std::collections::BTreeMap<String, super::WorkspaceDeviceInfo>,
    ) -> Result<Vec<RunCommitRow>, IntakeError> {
        let LogicalStep::Between { number } = state.committed().step else {
            return Err(IntakeError::InvalidProjection);
        };
        let mut boundary = Vec::new();
        let pending_sources = resolved.map(|(row, batch)| {
            boundary.push(row);
            batch
        });
        if state.environment_notice_committed(number) {
            return Ok(boundary);
        }
        let config = state
            .committed()
            .config
            .as_ref()
            .ok_or(IntakeError::InvalidProjection)?;
        // The resolved row rides in this same batch, below. The notice must
        // already see what that row establishes: apply it to the catalogue the
        // reminder is computed from, or a newly failing source stays invisible
        // until the next boundary (CF-19, R-10).
        let mut catalogue = state.committed().tool_sources.clone();
        if let Some(batch) = pending_sources {
            std::sync::Arc::make_mut(&mut catalogue).apply(&batch)
                .map_err(|_| IntakeError::InvalidProjection)?;
        }
        let empty = Default::default();
        let facts = (facts_for == Some(config.source_seq)).then_some(device_info);
        if let Some(notice) = super::environment::notice(
            &config.value,
            is_main,
            catalogue.as_sources().unwrap_or(&empty),
            &state.committed().tool_state,
            facts,
        )? {
            let row = super::record::environment_notice(state.identity(), number, notice)?;
            boundary.push(row);
        }
        Ok(boundary)
    }
}

/// `Read`: the step-boundary hook path consumed the intake itself.
    /// `Deferred`: the ordinary path; `before_model` reads the intake, merged
    /// with the notice source when it can.
impl<S, M, T> Hooks for Boundaries<'_, '_, S, M, T>
where
    S: RunIntakeStore + RunCommitStore + CompactionStore + LeaseStore,
    M: RunModel,
    T: RunTools,
{
    fn pre_step<'a>(
        &'a mut self,
        _context: &'a [Message],
    ) -> PortFuture<'a, Result<PreStepAction, PortError>> {
        Box::pin(async move {
            // Keep the pending step end with run.ended when a hard budget terminates this step.
            if let Some(limit) = self.limit().await? {
                return Ok(PreStepAction::Stop(limit.stop()));
            }
            self.close_step().await?;
            if self.compacted_at_pre_step {
                return Ok(PreStepAction::Normal);
            }
            let manual = self
                .resident
                .lock()
                .await
                .state
                .compaction()
                .intent_through
                .is_some();
            self.compaction_trigger = if manual {
                Some(CompactionTrigger::Manual)
            } else if self.maintenance().predictive(&mut self.estimate).await? {
                Some(CompactionTrigger::Predictive)
            } else {
                None
            };
            Ok(if self.compaction_trigger.is_some() {
                PreStepAction::Compact
            } else {
                PreStepAction::Normal
            })
        })
    }

    fn compact<'a>(
        &'a mut self,
        _context: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        Box::pin(async move {
            let trigger = self
                .compaction_trigger
                .take()
                .ok_or(IntakeError::InvalidProjection)?;
            self.compacted_at_pre_step = true;
            self.maintenance().compact(trigger).await
        })
    }

    fn before_model<'a>(
        &'a mut self,
        _context: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        Box::pin(async move {
            self.compacted_at_pre_step = false;
            // The step-boundary hook path reads the intake under its own
            // frozen snapshot and is never merged.
            let intake = match self.intake_boundary().await? {
                BoundaryIntake::Read(update) => Some(update),
                BoundaryIntake::Deferred => None,
            };
            // One merged read answers an ordinary boundary of a main Agent:
            // the proof that nothing new arrived and the notice source of its
            // declared configuration, from one statement snapshot. It is taken
            // only when the tool sources are already settled — resolving them
            // then contacts nothing — so nothing that may `await` runs between
            // the read and the synchronous notice it answers.
            //
            // The read is also asked about boundaries that turn out not to be
            // empty. Its receipt is then applied like any intake, but the
            // resolution made before it was made under the earlier configuration
            // and is discarded: the sources are resolved again under the
            // configuration the receipt installed, exactly as the original
            // order resolves them once after the intake.
            let mut merged = None;
            if intake.is_none() && self.is_main && {
                let resident = self.resident.lock().await;
                let state = &resident.state;
                let config = state.committed().config.as_ref().ok_or(IntakeError::InvalidProjection)?;
                self.tools.tool_sources_settled(config, &state.committed().tool_sources)
            } {
                self.maintenance().refresh_archive_limit().await?;
                // Settled sources resolve without contacting anything. Valid
                // only while the configuration stays as it is; a receipt below
                // that installs a new one discards this resolution.
                let settled_resolution = self.tool_source_row().await?;
                let mut resident = self.resident.lock().await;
                self.window.check()?;
                let number = match resident.state.committed().step {
                    LogicalStep::Between { number } => number,
                    _ => return Err(IntakeError::InvalidProjection.into()),
                };
                let notice_pending = !resident.state.environment_notice_committed(number);
                let (product_id, config_seq) = {
                    let state = &resident.state;
                    let config = state.committed().config.as_ref().ok_or(IntakeError::InvalidProjection)?;
                    (state.identity().product_id.clone(), config.source_seq.get())
                };
                // The merged read is the last `await` of this span. The
                // receipt is applied exactly as the ordinary intake applies
                // it; the source is kept beside it, here, and is never written
                // into the state.
                let merged_read = {
                    let state = &mut resident.state;
                    self.store
                        .intake_step_for_notice(
                            &state.identity().session_id,
                            &state.identity().agent_id,
                            &state.identity().run_id,
                            self.store.token,
                            &product_id,
                            config_seq,
                        )
                        .await
                };
                match merged_read {
                    // Only an empty boundary that also answered the source is
                    // merged. Anything else is an ordinary intake: keep its
                    // receipt, drop the earlier resolution, and let the
                    // original order finish the boundary below.
                    Ok((receipt, source @ Some(_))) => {
                        let update = resident.state.apply_step_intake(Ok(receipt))?;
                        // An empty boundary has no manual intent, so the
                        // ordinary path's `manual_after` returns the update as is.
                        merged = Some((update, settled_resolution, notice_pending.then_some(source).flatten()));
                    }
                    Ok((receipt, None)) => {
                        // The receipt is kept; the Resident is released before
                        // the steps below, which each take it themselves.
                        let intake = resident.state.apply_step_intake(Ok(receipt))?;
                        drop(resident);
                        self.maintenance().refresh_archive_limit().await?;
                        let resolved = self.tool_source_row().await?;
                        // An intent read after the pre-step check takes effect
                        // before this model call.
                        merged = Some((self.manual_after(intake).await?, resolved, None));
                    }
                    // A Store without the merged entry point reads nothing: the
                    // boundary is untouched and the original order reads it once.
                    Err(StoreError::UnsupportedDatabase) => {}
                    // `apply_step_intake` records the lost lease and answers
                    // the error the ordinary read answers.
                    Err(error) => {
                        let refused: Result<ContextUpdate, IntakeError> =
                            resident.state.apply_step_intake(Err(error));
                        return Err(refused.unwrap_err().into());
                    }
                }
            }

            // A boundary that was not read above takes the original order in
            // full: read the intake (unless the step-boundary hook path already
            // did), refresh, resolve the tool sources exactly once, apply a
            // manual intent read after the pre-step check, and read the Device
            // facts asynchronously.
            let (intake, resolved, source) = match merged {
                Some(merged) => merged,
                None => {
                    let intake = match intake {
                        Some(update) => update,
                        None => {
                            self.resident
                                .lock()
                                .await
                                .state
                                .read_before_model(self.store)
                                .await?
                        }
                    };
                    self.maintenance().refresh_archive_limit().await?;
                    let resolved = self.tool_source_row().await?;
                    // An intent read after the pre-step check takes effect before this model call.
                    (self.manual_after(intake).await?, resolved, None)
                }
            };

            // The Device facts the notice may cite. The merged path asks the
            // synchronous read under the merged source while the Resident is
            // held; a refusal (a routed Device, a cold credential) releases the
            // lock and takes the ordinary asynchronous read, which reads the
            // authority itself and is never offered the merged source. The
            // facts are keyed to the configuration they were read for.
            let (device_info, facts_seq) = 'facts: {
                let resident = self.resident.lock().await;
                self.window.check()?;
                let workspace_config = resident.config()?;
                let seq = workspace_config.source_seq;
                match &source {
                    Some(source) => match self.tools.workspace_device_info_sync(&workspace_config, source) {
                        Some(facts) => break 'facts (facts, Some(seq)),
                        None => {}
                    },
                    None => {}
                }
                drop(resident);
                // The asynchronous read answers by its own authority: the merged
                // source is offered to the synchronous read above and to nothing else.
                let facts = self
                    .window
                    .external(self.tools.workspace_device_info(&workspace_config))
                    .await?;
                break 'facts (facts, Some(seq));
            };

            let mut produced: Vec<Message> = Vec::new();
            {
                // The Resident is held from here through the synchronous plan
                // and the commit; nothing between them `await`s a read.
                let mut resident = self.resident.lock().await;
                self.window.check()?;
                let boundary = BoundaryPlan::assemble(
                    &mut resident.state,
                    self.is_main,
                    resolved,
                    facts_seq,
                    &device_info,
                )?;
                if !boundary.is_empty() {
                    let number = resident.state.committed().step.number();
                    let seen = resident.state.committed().context.len();
                    resident.state.commit_batch_or_reload(self.store, &boundary).await?;
                    if boundary.iter().any(|row| row.kind == RunRowKind::BoundaryNotice) {
                        resident.state.mark_environment_notice_committed(number);
                    }
                    produced.extend_from_slice(&resident.state.committed().context[seen..]);
                    self.tools
                        .install_sources(resident.state.committed().tool_sources.clone());
                }
            }
            let update = if produced.is_empty() {
                intake
            } else {
                merge_appended(intake, &produced)
            };
            let recovery = std::mem::take(&mut self.recovery_only_context);
            let sync_tools = std::mem::take(&mut self.sync_tool_context);
            if !(recovery || sync_tools) {
                return Ok(update);
            }
            let added = match update {
                ContextUpdate::Append(messages) => messages,
                ContextUpdate::Unchanged => Vec::new(),
                ContextUpdate::Replace { .. } => return Ok(update),
                ContextUpdate::ConfirmTools { .. } => return Err(IntakeError::InvalidProjection.into()),
            };
            let resident = self.resident.lock().await;
            let committed = resident.state.committed();
            if recovery {
                // Drop the temporarily recovered entries only after the step
                // commits its newly settled results.
                return Ok(ContextUpdate::Replace { context: committed.context.clone(), added });
            }
            // C-05 buffers results until the step closes. Reconcile the
            // kernel's provisional copies with the committed results.
            Ok(ContextUpdate::ConfirmTools { results: committed.completed_tools.clone(), added })
        })
    }

    fn before_tool_batch<'a>(
        &'a mut self,
        calls: &'a [ToolCall],
    ) -> PortFuture<'a, Result<Vec<PreparedTool>, PortError>> {
        Box::pin(async move { Ok(calls.iter().cloned().map(PreparedTool::Execute).collect()) })
    }

    fn stop_before<'a>(
        &'a mut self,
        stop: &'a Stop,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<StopDecision, PortError>> {
        Box::pin(async move {
            // The kernel only asks for vetoable ends. A run without a declared
            // `stop` handler ends without any product round trip.
            let (run, step, config, last_message, hook_states) = {
                let resident = self.resident.lock().await;
                self.window.check()?;
                let committed = resident.state.committed();
                let config = committed
                    .config
                    .as_ref()
                    .ok_or(IntakeError::InvalidProjection)?;
                if !has_stop_hook(&config.value) {
                    return Ok(StopDecision::End);
                }
                // HK-14: this Run has already spent its vetoes, so this ending
                // is non-vetoable. The product is not asked again: the kernel
                // only calls this port for a vetoable end, so the limit is
                // enforced here, on the Runtime side that owns the counter.
                if self.vetoes >= STOP_VETO_LIMIT {
                    return Ok(StopDecision::End);
                }
                let last_message = context.iter().rev().find_map(|message| match message {
                    Message::Assistant(reply) if !reply.content.trim().is_empty() => {
                        Some(reply.content.clone())
                    }
                    _ => None,
                });
                (
                    resident.state.identity().clone(),
                    committed.step.number(),
                    config.value.clone(),
                    last_message,
                    committed_hook_states(&committed.tool_state),
                )
            };
            // HK-14 dedup state: unread notices in the inbox and hook lines already
            // folded into this run's journal. The consult future is dropped on stop
            // or handoff; the write below rechecks the claim in its own transaction.
            let notices = self
                .store
                .hook_notice_state(
                    &run.session_id,
                    &run.agent_id,
                    &run.run_id,
                    self.store.token,
                )
                .await?;
            let reply = self
                .store
                .control
                .external(self.tools.stop_gate(StopGateRequest {
                    run: &run,
                    is_main: self.is_main,
                    config: &config,
                    step,
                    reason: &stop.reason,
                    last_message: last_message.as_deref(),
                    pending: &notices.pending,
                    committed: &notices.committed,
                    hook_states: &hook_states,
                }))
                .await?;
            match reply {
                Ok(Ok(StopGateReply::Pass)) => Ok(StopDecision::End),
                Ok(Ok(StopGateReply::PassWithState(applied))) => {
                    self.stop_applied = stop_rows(&run.run_id, step, &applied);
                    Ok(StopDecision::End)
                }
                Ok(Ok(StopGateReply::Held)) => {
                    // The same veto is still unread; it counts once, when written.
                    Ok(StopDecision::Veto)
                }
                Ok(Ok(reply @ (StopGateReply::Veto(_) | StopGateReply::VetoWithState(..)))) => {
                    let (veto, applied) = match reply {
                        StopGateReply::Veto(veto) => (veto, Vec::new()),
                        StopGateReply::VetoWithState(veto, applied) => (veto, applied),
                        _ => unreachable!(),
                    };
                    let notice = HookNotice {
                        run_id: &run.run_id,
                        source_key: &veto.source_key,
                        // The frozen notice-title key of the end-vetoed system notice.
                        title: "End Vetoed",
                        body: &veto.text,
                    };
                    let rows = stop_rows(&run.run_id, step, &applied);
                    let written = if rows.is_empty() {
                        self.store.write_hook_notice(&run.session_id, &run.agent_id, &notice, self.store.token)
                            .await.map(|_| ())
                    } else {
                        let mut resident = self.resident.lock().await;
                        self.window.check()?;
                        match self.store.store.write_hook_notice_with_state(
                            &run.session_id, &run.agent_id, &notice, self.store.token, &rows,
                        ).await {
                            Ok((_, Some(receipt))) => {
                                resident.state.apply_hook_notice_receipt(receipt, &rows)?;
                                Ok(())
                            }
                            Ok((false, None)) => Ok(()),
                            Ok((true, None)) => return Err(IntakeError::InvalidProjection.into()),
                            Err(StoreError::LeaseDenied) => {
                                self.window.request_stop(super::lease::StopReason::LeaseLost);
                                return Err(StoreError::LeaseDenied.into());
                            }
                            Err(error @ StoreError::CommitUnknown(_)) => return Err(error.into()),
                            Err(error) => Err(error),
                        }
                    };
                    match written {
                        Ok(_) => {
                            self.vetoes = self.vetoes.saturating_add(1);
                            Ok(StopDecision::Veto)
                        }
                        Err(error) => match veto.on_failure {
                            super::stop_gate::StopFailurePolicy::Fail => {
                                // The K-13 failure exit: close this run as failed.
                                let text = format!(
                                    "stop handler {:?} could not write its veto notice: {error}",
                                    veto.source_key,
                                );
                                self.finish_stop_failure(&text).await?;
                                Ok(StopDecision::Fail(error.into()))
                            }
                            super::stop_gate::StopFailurePolicy::Pass => {
                                // No write means no veto fact; let the end through.
                                // R-10: hand the fault to the assembly's
                                // diagnostic channel instead of stderr.
                                self.tools.report_diagnostic(super::Diagnostic {
                                    run: run.clone(),
                                    kind: super::DiagnosticKind::StopNoticeWriteFailed,
                                    reason: super::DiagnosticReason::of_store_error(&error),
                                    detail: format!(
                                        "stop handler {:?} could not write its veto notice: {error}",
                                        veto.source_key
                                    ),
                                });
                                Ok(StopDecision::End)
                            }
                        },
                    }
                }
                Ok(Err(failure)) => {
                    let text = failure.to_string();
                    self.finish_stop_failure(&text).await?;
                    Ok(StopDecision::Fail(Box::new(failure)))
                }
                Err(error) => Err(error),
            }
        })
    }

    fn hard_limit(&mut self) -> PortFuture<'_, Result<Option<HardLimit>, PortError>> {
        Box::pin(self.limit())
    }

    fn record<'a>(
        &'a mut self,
        event: StepEvent,
        _context: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        Box::pin(async move {
            // A final text reply may already have committed the step and Run.
            if event == StepEvent::Ended && self.window.is_closed() {
                return Ok(ContextUpdate::Unchanged);
            }
            {
                let mut resident = self.resident.lock().await;
                self.window.check()?;
                match event {
                    StepEvent::Started
                        if matches!(
                            resident.state.committed().step,
                            LogicalStep::Between { .. }
                        ) && !resident.start_pending =>
                    {
                        resident.start_pending = true;
                        return Ok(ContextUpdate::Unchanged);
                    }
                    StepEvent::Ended
                        if matches!(
                            resident.state.committed().step,
                            LogicalStep::Ended { .. } | LogicalStep::Between { .. }
                        ) =>
                    {
                        // SA-01 already closed this step in the dispatch commit.
                        // That receipt leaves the step between steps.
                        return Ok(ContextUpdate::Unchanged);
                    }
                    StepEvent::Ended
                        if matches!(resident.state.committed().step, LogicalStep::Open { .. })
                            && !self.end_pending =>
                    {
                        self.sync_tool_context = matches!(
                            &resident.state.committed().step,
                            LogicalStep::Open { reply: Some(reply), .. } if !reply.tool_calls.is_empty()
                        );
                    }
                    _ => return Err(IntakeError::InvalidProjection.into()),
                }
            }
            let update = self.finish_manual_compaction().await?;
            self.end_pending = true;
            Ok(update)
        })
    }
}

#[cfg(test)]
#[path = "hooks/stop_failure_tests.rs"]
mod stop_failure_tests;

#[cfg(test)]
mod compaction_retry_tests {
    //! CP-13: the bound and the early exit of the ending's retry loop, driven
    //! directly over the loop's own effects. The defect the loop fixes — a
    //! second intent landing between a refusal and the retried ending — is
    //! not reproduced here: it needs an intent to arrive inside one
    //! consumption, and no fixture places one there deterministically.

    use super::{MAX_COMPACTION_RETRIES, retry_behind_manual_compaction};
    use anywhere_engine_core::PortError;
    use anywhere_engine_store::store::StoreError;
    use std::cell::Cell;
    use std::sync::{Arc, Mutex};

    fn refused() -> PortError {
        IntakeError::Storage(StoreError::PendingManualCompaction).into()
    }

    /// The Store refusing the ending, as `commit_batch_or_reload` reports it.
    use crate::run_state::IntakeError;

    // @proves CP-13
    // A source that keeps filing intents cannot keep the ending here forever:
    // after the bound the last refusal is returned as the storage error it is,
    // rather than looping or being turned into a Run outcome.
    #[tokio::test]
    async fn the_ending_gives_up_after_the_bound_and_returns_the_refusal() {
        let submits = Arc::new(Mutex::new(0u32));
        let consumes = Arc::new(Mutex::new(0u32));
        let (a, b) = (Arc::clone(&submits), Arc::clone(&consumes));
        let error = retry_behind_manual_compaction(
            || {
                *a.lock().unwrap() += 1;
                std::future::ready(Err::<(), PortError>(refused()))
            },
            || std::future::ready(Ok::<(), PortError>(())),
            || {
                *b.lock().unwrap() += 1;
                std::future::ready(Ok::<(), PortError>(()))
            },
        )
        .await
        .expect_err("a source that never stops filing intents exhausts the bound");

        assert_eq!(*submits.lock().unwrap(), MAX_COMPACTION_RETRIES + 1, "the last attempt is the one that gives up");
        assert_eq!(*consumes.lock().unwrap(), MAX_COMPACTION_RETRIES, "one intent is consumed per round");
        assert!(
            error.downcast_ref::<IntakeError>().is_some(),
            "the bound surfaces the Store's refusal, not a Run outcome: {error}"
        );
        let text = error.to_string();
        assert!(!text.contains("failed"), "the Run is not closed as failed: {text}");
    }

    // @proves CP-13 L-05 L-09
    // Negative control: the first refusal is answered by a consumption, and
    // the claim check that precedes it finds a stop. The loop leaves at once
    // with the stop's error; it neither consumes, retries, nor ends the Run as
    // failed.
    #[tokio::test]
    async fn a_stop_during_consumption_leaves_the_loop_at_once() {
        let submits = Cell::new(0u32);
        let consumes = Cell::new(0u32);
        let stopped = || {
            std::future::ready(Err::<(), PortError>(
                std::io::Error::new(std::io::ErrorKind::Interrupted, "Run is handing off on shutdown").into(),
            ))
        };
        let error = retry_behind_manual_compaction(
            || {
                submits.set(submits.get() + 1);
                std::future::ready(Err::<(), PortError>(refused()))
            },
            stopped,
            || {
                consumes.set(consumes.get() + 1);
                std::future::ready(Ok::<(), PortError>(()))
            },
        )
        .await
        .expect_err("a stop ends the retry");

        assert_eq!(submits.get(), 1, "the ending is not submitted again after a stop");
        assert_eq!(consumes.get(), 0, "nothing is consumed once the claim is gone");
        let io = error
            .downcast_ref::<std::io::Error>()
            .expect("the stop's own error is what leaves the loop");
        assert_eq!(io.kind(), std::io::ErrorKind::Interrupted);
    }
}

#[cfg(test)]
mod estimate_key_tests {
    use super::Estimate;
    use std::num::NonZeroU64;

    fn estimate(journal_seq: u64, context_len: usize) -> Estimate {
        Estimate {
            source_seq: NonZeroU64::new(1).unwrap(),
            journal_seq,
            context_len,
            used: Some(7),
        }
    }

    // @proves CP-02
    // The cache key carries the committed Journal sequence, not only the
    // message count. A context replacement can keep the count while changing
    // every message, so two contexts of equal length must not share an estimate.
    #[test]
    fn an_equal_length_context_at_a_new_sequence_does_not_hit_the_old_estimate() {
        let cached = estimate(10, 4);
        // Same configuration and length, same sequence: the one case that hits.
        assert!(
            cached.covers(NonZeroU64::new(1).unwrap(), 10, 4),
            "an unchanged context reuses its estimate"
        );
        // Same length, new sequence: a replacement, so the old value is stale.
        assert!(
            !cached.covers(NonZeroU64::new(1).unwrap(), 11, 4),
            "an equal-length context at a new sequence must be projected again"
        );
        // A changed length or configuration source also misses, as before.
        assert!(!cached.covers(NonZeroU64::new(1).unwrap(), 10, 5));
        assert!(!cached.covers(NonZeroU64::new(2).unwrap(), 10, 4));
    }
}
