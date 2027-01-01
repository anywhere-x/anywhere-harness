//! Turn authoritative Store receipts into best-effort observation publications.

mod blocking;
mod compaction;

use std::{sync::{Arc, OnceLock}, time::Instant};

use anywhere_engine_runtime::run_state::RunIdentity;
use anywhere_engine_store::store::{
    HookNotice, HookNoticeState,
    BoundaryIntake, BoundaryIntakeOutcome, BoundarySnapshot, OpenRunMode, RunOpening,
    BlockEnd, BlockStart, ClaimedRun, CommittedToolState, DeliveryCommitStore, LeaseClaim, LeaseGrant,
    LeaseReadPurpose, LeaseStatus,
    LeaseStore, LeaseToken, OpenedRun, OpenedRunKind, PendingStop, RunClaimStore, RunCommit, RunCommitOutcome,
    RunCommitDelta, RunCommitRow, RunCommitStep, RunCommitStore, RunIntakeStore, RunRowKind, RunSnapshot, RunVersion,
    RunWriteGuard, StepIntake, StoreError, ToolDelivery, ToolDeliveryAction, WaitEnd, WaitResult, WaitStart,
    child_agent_id_for, ReplayReceipt,
    observe::docs::ParentRevision,
};

use crate::{
    bench_trace::{StoreCall, Trace},
    bus_publication::Publications,
    committed_docs::CommitCue,
    engine_store::{EngineStore, session_admission},
    maintenance::{DeliveryWake, ProgressRetirements, background_process::BackgroundProcessWake},
    message_bus::{ObservationEvent, Target},
    run_live::{RunLive, RunLiveCommit},
    scheduler::StopSignal,
};

pub(crate) struct ObservedStore<'a, S> {
    pub(crate) inner: &'a S,
    pub(crate) secrets: Option<&'a Arc<crate::secrets::SecretCodec>>,
    /// The product the launched `WakeTarget` declared. Every claim is requested
    /// under it; the Store verifies it before granting a lease.
    pub(crate) product_id: &'a str,
    pub(crate) publications: &'a Publications,
    pub(crate) retirements: &'a ProgressRetirements,
    pub(crate) delivery_wake: &'a DeliveryWake,
    pub(crate) background_process_wake: &'a BackgroundProcessWake,
    pub(crate) agent_role: &'a OnceLock<bool>,
    /// CF-30: the Run's bound tool service, used once at Run open to publish the
    /// model-output replacer from the admitted snapshot. `None` keeps the live
    /// writer on pass-through (fixtures without a device service).
    pub(crate) model_tools: Option<&'a crate::device_tools::BoundDeviceTools<'a>>,
    pub(crate) live: &'a RunLive<S>,
    pub(crate) stop: &'a StopSignal,
    pub(crate) trace: Option<&'a Trace>,
}

impl<S: EngineStore> ObservedStore<'_, S> {
    fn intake_guard(&self, guard: RunWriteGuard) -> RunWriteGuard {
        match self.secrets {
            Some(secrets) => guard.with_config_secrets(secrets.clone()),
            None => guard,
        }
    }

    /// One direct `lease_status` read that bypasses the measured `LeaseStore`
    /// entry (this one guards a pending stop at open). It is independent: no
    /// adjacent commit of this Run covers it (step 0.4).
    async fn trace_lease_read<T>(
        &self,
        session_id: &str,
        agent_id: &str,
        read: impl std::future::Future<Output = T>,
    ) -> T {
        if let Some(trace) = self.trace {
            trace.lease_read(session_id, agent_id, LeaseReadPurpose::Independent);
        }
        read.await
    }

    fn observe_intake(&self, session_id: &str, agent_id: &str, run_id: &str, intake: &StepIntake) {
        if let Some(trace) = self.trace.filter(|trace| trace.workflow()) {
            if intake.messages.len() == intake.message_coordinates.len() {
                for (message, coordinate) in intake.messages.iter().zip(&intake.message_coordinates) {
                    if coordinate.idx == 0 && message["role"] == "system-reminder" && message["kind"] == "subagent_result"
                        && let Some(child) = message["payload"]["origin"]["agent_id"].as_str()
                    {
                        trace.child_result(&identity(self.product_id, session_id, agent_id, run_id), child, coordinate.seq);
                    }
                }
            } else {
                trace.incomplete(&identity(self.product_id, session_id, agent_id, run_id));
            }
        }
        if intake.previous.revision != intake.version.revision {
            self.announce_commit(session_id, agent_id, Some(intake.previous), intake.version, intake.parent_revision.as_ref());
        }
    }

    async fn observe_opened_run(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
        opened: &OpenedRun,
    ) -> Result<(), StoreError> {
        let resumed_at = self.trace.filter(|trace| trace.workflow() && opened.kind == OpenedRunKind::Resumed)
            .map(|_| Instant::now());
        let pending_stop = self.stop.bind(&opened.run_id);
        self.agent_role.set(opened.is_main).map_err(|_| StoreError::InconsistentState)?;
        let opening_queued = opened.start_transition.as_ref().is_some_and(|start| {
            self.announce_commit(session_id, agent_id, Some(start.previous), opened.snapshot.version, start.parent_revision.as_ref())
        });
        if pending_stop
            && matches!(
                self.trace_lease_read(session_id, agent_id,
                    self.inner.lease_status(session_id, agent_id, token)).await?,
                LeaseStatus::Lost,
            )
        {
            return Err(StoreError::LeaseDenied);
        }
        // CF-30: publish the Run's model-output replacer from the same admitted
        // snapshot, then hand it to the live writer before any progress flows.
        if let Some(tools) = self.model_tools {
            tools.set_model_redactor_from_config(&opened.snapshot.config);
            if let Some(redactor) = tools.model_redactor().get() {
                self.live.set_model_redactor(Arc::clone(redactor));
            }
        }
        let current = identity(self.product_id, session_id, agent_id, &opened.run_id);
        self.live.bind_opening(&current, token, opened.snapshot.version, opening_queued && opened.kind == OpenedRunKind::Started);
        if let Some(trace) = self.trace {
            match opened.kind {
                OpenedRunKind::Started => trace.bind(session_id, agent_id, &opened.run_id, opened.is_main),
                OpenedRunKind::Resumed if let Some(arrived) = resumed_at => {
                    let inbox_block = opened.snapshot.open_step.as_ref().and_then(|step| {
                        let mut blocks = step.tools.iter().filter_map(|tool| match &tool.state {
                            CommittedToolState::Blocked { block }
                                if matches!(block.start, BlockStart::Wait(WaitStart::Inbox { .. })) => Some(block),
                            _ => None,
                        });
                        let block = blocks.next()?;
                        blocks.next().is_none().then(|| (
                            block.block_id.as_str(),
                            matches!(block.end, Some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::Inbox)))),
                        ))
                    });
                    trace.resumed(&current, inbox_block, opened.snapshot.version, arrived);
                }
                OpenedRunKind::Resumed => trace.incomplete(&current),
            }
        }
        Ok(())
    }

    /// This Run belongs to a subagent. Known once the Run opened.
    fn is_subagent(&self) -> bool {
        self.agent_role.get() == Some(&false)
    }

    fn confirm_live_lease(&self, request: RunCommit<'_>, sampled_from: Instant, receipt: &RunCommitOutcome) {
        let RunCommitOutcome::Committed { version, lease_remaining_seconds: Some(remaining), .. } = receipt else {
            return;
        };
        if ends_run(request) {
            return;
        }
        self.live.confirm_lease(
            &identity(request.product_id, request.session_id, request.agent_id, request.run_id),
            request.lease, *version, sampled_from, *remaining,
        );
    }

    fn committed(&self, session_id: &str, agent_id: &str, previous: Option<RunVersion>, version: RunVersion) {
        self.announce_commit(session_id, agent_id, previous, version, None);
    }

    fn announce_commit(
        &self, session_id: &str, agent_id: &str, previous: Option<RunVersion>, version: RunVersion,
        parent: Option<&ParentRevision>,
    ) -> bool {
        // Idle intake and failed starts have no bound Run. Their transaction
        // still owns the exact directory revision that must reach the parent.
        if parent.is_some() || self.is_subagent() {
            self.publications.parent(Target { product_id: self.product_id, session_id, agent_id }, parent.cloned());
        }
        let cue = previous.and_then(|previous| CommitCue::from_receipt(previous, version));
        self.publish_documents(session_id, agent_id, version, cue)
    }

    fn publish_documents(&self, session_id: &str, agent_id: &str, version: RunVersion, cue: Option<CommitCue>) -> bool {
        if let Some(cue) = cue {
            return self.publications.committed(Target { product_id: self.product_id, session_id, agent_id }, cue);
        } else if let Ok(revision) = i64::try_from(version.revision) {
            self.publications.observe(Target { product_id: self.product_id, session_id, agent_id }, ObservationEvent::Docs { revision });
        }
        false
    }

    fn record_commit_timing(&self, request: RunCommit<'_>, direct: Option<(RunVersion, &RunCommitDelta)>) {
        let Some(trace) = self.trace else { return };
        let run = identity(self.product_id, request.session_id, request.agent_id, request.run_id);
        let Some((version, delta)) = direct else {
            trace.incomplete(&run);
            return;
        };
        if trace.workflow() {
            for row in request.rows {
                match row.kind {
                    RunRowKind::WaitStarted => {
                        let block = row.content.get("block_id").and_then(|id| id.as_str());
                        if row.content.get("awaiting").and_then(|kind| kind.as_str()) == Some("inbox")
                            && let Some(block) = block
                        {
                            trace.mailbox(&run, block);
                        } else {
                            trace.incomplete(&run);
                        }
                    }
                    RunRowKind::ToolEnded => {
                        let tool_name = row.content.get("message")
                            .and_then(|message| message.get("tool_name"))
                            .and_then(|name| name.as_str());
                        if !matches!(tool_name, Some("Write" | "Read" | "DispatchSubagent" | "WaitMailbox"))
                            || row.content.get("outcome").and_then(|outcome| outcome.as_str()) != Some("completed")
                        {
                            trace.incomplete(&run);
                        }
                    }
                    RunRowKind::ApprovalStarted => trace.incomplete(&run),
                    RunRowKind::RunEnded if row.content.get("outcome").and_then(|outcome| outcome.as_str()) != Some("completed") => {
                        trace.incomplete(&run);
                    }
                    _ => {}
                }
            }
        } else if request.rows.iter().any(|row| matches!(row.kind, RunRowKind::ToolDispatched | RunRowKind::ToolEnded)) {
            trace.incomplete(&run);
        }
        if ends_run(request) {
            trace.finish(&run, delta.result_delivery_queued.then_some(version.journal_seq));
        }
    }

    fn publish_run_commit(
        &self,
        request: RunCommit<'_>,
        previous: Option<RunVersion>,
        version: RunVersion,
        delta: Option<&RunCommitDelta>,
        parent_revision: Option<&ParentRevision>,
    ) {
        // A replay has no transition delta. Publish only the Store's fresh receipt.
        if delta.is_some_and(|delta| delta.session_became_idle) {
            let target = Target {
                product_id: request.product_id,
                session_id: request.session_id,
                agent_id: request.agent_id,
            };
            self.publications.session_became_idle(target, request.run_id, version);
        }
        if let Some(revision) = delta.and_then(|delta| delta.process_directory_revision) {
            self.publications.process_directory_changed(request.product_id, request.session_id, Some(revision));
        }
        // A direct receipt or exact confirmation can hint the patrol. The
        // patrol reads committed registrations from the Store using its own cursor.
        if has_process_registration(request.rows) {
            self.background_process_wake.trigger();
        }
        // SV-10: a subagent's commit also belongs to its parent's pipe. The Step and
        // Ended paths below hand the child's own cue to the live writer instead of
        // `committed`, so the parent is announced here, once for every path. The
        // receipt's parent declaration rides along; the worker spares its read
        // when it has one.
        if self.is_subagent() {
            self.publications.parent(
                Target { product_id: self.product_id, session_id: request.session_id, agent_id: request.agent_id },
                parent_revision.cloned(),
            );
        }
        if request.rows.iter().any(|row| {
            row.kind == RunRowKind::WaitStarted
                && row.content.get("awaiting").and_then(serde_json::Value::as_str) == Some("inbox")
        }) {
            self.publications.observe_inbox(Target { product_id: self.product_id, session_id: request.session_id, agent_id: request.agent_id });
        }
        let has_model_call = request.rows.iter().any(|row| row.kind == RunRowKind::ModelCall);
        let run = identity(self.product_id, request.session_id, request.agent_id, request.run_id);
        let cue = previous.and_then(|previous| CommitCue::from_receipt(previous, version))
            .map(|cue| cue.with_projection(delta.and_then(|delta| delta.observation.as_ref())));
        let calls = |kind| request.rows.iter().filter(move |row| row.kind == kind)
            .filter_map(|row| row.content.get("call_id")?.as_str());
        for call in calls(RunRowKind::ToolDispatched) {
            self.live.tool_dispatched(&run, call);
        }
        let queued_tool_end = self.live.tools_committed(&run, calls(RunRowKind::ToolEnded), version, cue.clone());
        let retirement = if ends_run(request) {
            if self.is_subagent() {
                self.delivery_wake.trigger();
            }
            RunLiveCommit::Ended
        } else if has_model_call && let Some(step) = committed_model_step(delta.and_then(|d| d.step.as_ref())) {
            RunLiveCommit::Step(step)
        } else {
            if !queued_tool_end {
                self.publish_documents(request.session_id, request.agent_id, version, cue);
            }
            if has_model_call {
                // Exact replay has no step delta. Resolve it from durable facts under the live fence.
                self.retirements.request(identity(self.product_id, request.session_id, request.agent_id, request.run_id));
            }
            return;
        };
        self.live.committed_with_cue(&run, version, retirement, cue);
    }
}

// A complete model + tool commit can already be between steps. Its
// receipt identifies exactly the same preview as an open model commit.
// Reserve the durable lookup for replays without the original delta.
fn committed_model_step(step: Option<&RunCommitStep>) -> Option<u64> {
    match step? {
        RunCommitStep::Open { number, .. } => Some(number.get()),
        RunCommitStep::Between { number } if *number > 0 => Some(*number),
        _ => None,
    }
}

#[cfg(test)]
#[test]
fn a_closed_step_retires_its_own_preview_and_replay_still_requires_lookup() {
    assert_eq!(committed_model_step(Some(&RunCommitStep::Between { number: 4 })), Some(4));
    assert_eq!(committed_model_step(Some(&RunCommitStep::Between { number: 0 })), None);
    assert_eq!(committed_model_step(None), None);
}

fn identity(product_id: &str, session_id: &str, agent_id: &str, run_id: &str) -> RunIdentity {
    RunIdentity { product_id: product_id.to_owned(), session_id: session_id.to_owned(), agent_id: agent_id.to_owned(), run_id: run_id.to_owned() }
}

fn ends_run(request: RunCommit<'_>) -> bool {
    request.rows.last().is_some_and(|row| row.kind == RunRowKind::RunEnded)
}

/// Internal test fixture (`exact-fault-hooks`): whether this batch is this
/// generation's main-agent text close, the same shape the Store recognizes
/// in `closes_text_step`. A subagent's close, a stop, a failed step or a
/// tool close is not the shape under test and is never paused.
#[cfg(feature = "exact-fault-hooks")]
fn exact_fault_text_close<S: EngineStore>(store: &ObservedStore<'_, S>, request: RunCommit<'_>) -> bool {
    !store.is_subagent()
        && ends_run(request)
        && request.rows.iter().any(|row| {
            row.kind == RunRowKind::ModelCall && row.content["outcome"] == "completed"
        })
        && request.rows.last().is_some_and(|row| row.content["outcome"] == "completed")
}

fn has_process_registration(rows: &[RunCommitRow]) -> bool {
    rows.iter().any(|row| {
        row.kind == RunRowKind::ToolEnded && row.content.contains_key("background_process")
    })
}

#[cfg(test)]
#[test]
fn process_cue_uses_only_the_committed_tool_end_declaration() {
    let row = RunCommitRow {
        kind: RunRowKind::ToolEnded,
        source_key: "fixture-end".into(),
        content: serde_json::Map::from_iter([(
            "message".into(),
            serde_json::json!({"role": "tool", "content": "background_process"}),
        )]),
    };
    assert!(!has_process_registration(std::slice::from_ref(&row)));
    let mut row = row;
    row.content.insert("background_process".into(), serde_json::json!({"process_id": "fixture"}));
    assert!(has_process_registration(std::slice::from_ref(&row)));
    row.kind = RunRowKind::ToolDispatched;
    assert!(!has_process_registration(&[row]));
}

impl<S: EngineStore> RunClaimStore for ObservedStore<'_, S> {
    async fn claim_lease(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<LeaseClaim, StoreError> {
        Trace::measure_store(
            self.trace, session_id, agent_id, StoreCall::AcquireLease,
            self.inner.claim_lease(product_id, session_id, agent_id, holder),
        )
        .await
    }

    async fn claim_run_with_boundary(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        holder: &str,
        prepare_boundary: bool,
        guard: RunWriteGuard,
    ) -> Result<ClaimedRun, StoreError> {
        let outcome = Trace::measure_store(
            self.trace,
            session_id,
            agent_id,
            StoreCall::ClaimAndOpenRun,
            self.inner.claim_run_with_boundary(
                product_id, session_id, agent_id, proposed_run_id, holder, prepare_boundary, self.intake_guard(guard),
            ),
        ).await?;
        if let ClaimedRun::Opened { grant, run } = &outcome
            && let Err(error) = self.observe_opened_run(session_id, agent_id, &grant.token, run).await
        {
            // The grant is known here, but the caller receives only the error.
            // Remove only that credential if binding the committed snapshot fails.
            if !matches!(error, StoreError::LeaseDenied) {
                self.inner.release_lease(session_id, agent_id, &grant.token).await?;
            }
            return Err(error);
        }
        if let ClaimedRun::IdleIntake(receipt) = &outcome {
            self.announce_commit(session_id, agent_id, Some(receipt.previous), receipt.version, receipt.parent_revision.as_ref());
        }
        Ok(outcome)
    }
}

impl<S: EngineStore> RunIntakeStore for ObservedStore<'_, S> {
    async fn open_run(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
    ) -> Result<Option<OpenedRun>, StoreError> {
        self.open_run_guarded(session_id, agent_id, proposed_run_id, token, RunWriteGuard::unrestricted()).await
    }

    async fn open_run_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<Option<OpenedRun>, StoreError> {
        match self.open_run_in_mode(session_id, agent_id, proposed_run_id, token, OpenRunMode::Direct, guard).await? {
            RunOpening::Opened(run) => Ok(run),
            RunOpening::IdleIntake(_) => Ok(None),
            RunOpening::Boundary(_) | RunOpening::FailedStart(_) => Err(StoreError::InconsistentState),
        }
    }

    async fn open_run_in_mode(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
        mode: OpenRunMode, guard: RunWriteGuard,
    ) -> Result<RunOpening, StoreError> {
        let result = Trace::measure_store(
            self.trace, session_id, agent_id, StoreCall::OpenRun,
            self.inner.open_run_in_mode(session_id, agent_id, run_id, token, mode, self.intake_guard(guard)),
        ).await?;
        match &result {
            RunOpening::Opened(Some(opened)) => self.observe_opened_run(session_id, agent_id, token, opened).await?,
            RunOpening::IdleIntake(receipt) => {
                self.announce_commit(session_id, agent_id, Some(receipt.previous), receipt.version, receipt.parent_revision.as_ref());
            }
            RunOpening::FailedStart(receipt) => {
                self.announce_commit(session_id, agent_id, Some(receipt.previous), receipt.version, receipt.parent_revision.as_ref());
                if receipt.result_delivery_queued {
                    self.delivery_wake.trigger();
                }
            }
            RunOpening::Opened(None) | RunOpening::Boundary(_) => {}
        }
        Ok(result)
    }

    async fn peek_step_boundary(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken, step: u64,
    ) -> Result<BoundarySnapshot, StoreError> {
        self.inner.peek_step_boundary(session_id, agent_id, run_id, token, step).await
    }

    /// MB-05. Forward the state-aware entry rather than falling back to the trait
    /// default, which would read the boundary once more and stitch the hook states
    /// on this side. The provider freezes the next inputs and the committed hook
    /// view in one read-only snapshot; `None` lets it load that view itself.
    async fn peek_step_boundary_with_states(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken, step: u64,
        hook_states: Option<std::collections::BTreeMap<String, serde_json::Map<String, serde_json::Value>>>,
    ) -> Result<BoundarySnapshot, StoreError> {
        self.inner
            .peek_step_boundary_with_states(session_id, agent_id, run_id, token, step, hook_states)
            .await
    }

    async fn intake_frozen_step(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
        step: u64, frozen: BoundaryIntake, guard: RunWriteGuard,
    ) -> Result<BoundaryIntakeOutcome, StoreError> {
        let terminal = frozen.terminal.clone();
        let outcome = Trace::measure_store(
            self.trace, session_id, agent_id, StoreCall::IntakeStep,
            self.inner.intake_frozen_step(session_id, agent_id, run_id, token, step, frozen, self.intake_guard(guard)),
        ).await?;
        match &outcome {
            BoundaryIntakeOutcome::Read(intake) => self.observe_intake(session_id, agent_id, run_id, intake),
            BoundaryIntakeOutcome::Failed(RunCommitOutcome::Committed { previous, version, delta, parent_revision, .. }) => {
                let row = terminal.as_ref().ok_or(StoreError::InconsistentState)?;
                let request = RunCommit {
                    product_id: self.product_id, session_id, agent_id, run_id, lease: token,
                    expected: *previous, rows: std::slice::from_ref(row),
                };
                self.record_commit_timing(request, Some((*version, delta)));
                self.publish_run_commit(request, Some(*previous), *version, Some(delta), parent_revision.as_ref());
            }
            BoundaryIntakeOutcome::Failed(RunCommitOutcome::AlreadyCommitted { .. }) => {
                return Err(StoreError::InconsistentState);
            }
        }
        Ok(outcome)
    }

    async fn hook_notice_state(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
    ) -> Result<HookNoticeState, StoreError> {
        self.inner.hook_notice_state(session_id, agent_id, run_id, token).await
    }

    async fn write_hook_notice(
        &self, session_id: &str, agent_id: &str, notice: &HookNotice<'_>, token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.inner.write_hook_notice(session_id, agent_id, notice, token).await
    }

    async fn intake_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<StepIntake, StoreError> {
        self.intake_step_guarded(session_id, agent_id, run_id, token, RunWriteGuard::unrestricted()).await
    }

    /// The merged boundary read, forwarded to the provider. It is measured
    /// and published as the intake it contains; the notice source rides beside
    /// the receipt and is never written anywhere.
    async fn intake_step_for_notice(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        product_id: &str,
        config_seq: u64,
    ) -> Result<(StepIntake, Option<anywhere_engine_store::store::ConfigProvenance>), StoreError> {
        let (intake, source) = Trace::measure_store(
            self.trace,
            session_id,
            agent_id,
            StoreCall::IntakeStep,
            self.inner.intake_step_for_notice(session_id, agent_id, run_id, token, product_id, config_seq),
        ).await?;
        self.observe_intake(session_id, agent_id, run_id, &intake);
        Ok((intake, source))
    }

    async fn intake_step_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let intake = Trace::measure_store(
            self.trace,
            session_id,
            agent_id,
            StoreCall::IntakeStep,
            self.inner.intake_step_guarded(session_id, agent_id, run_id, token, self.intake_guard(guard)),
        ).await?;
        self.observe_intake(session_id, agent_id, run_id, &intake);
        Ok(intake)
    }

    async fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        let snapshot = self.inner.read_run_snapshot(session_id, agent_id, run_id, token).await;
        if matches!(snapshot, Err(StoreError::LeaseDenied)) {
            self.live.mute();
        }
        snapshot
    }
}

impl<S: EngineStore> RunCommitStore for ObservedStore<'_, S> {
    async fn commit_run(&self, request: RunCommit<'_>) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_guarded(request, RunWriteGuard::unrestricted()).await
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let receipt = {
            let _admission = session_admission().acquire_session(request.session_id).await;
            self.inner.commit_run_releasing_lease_guarded(request, guard).await?
        };
        #[cfg(feature = "exact-fault-hooks")]
        if !self.is_subagent() && matches!(receipt, RunCommitOutcome::Committed { .. }) {
            anywhere_engine_store::exact_fault::pause(
                anywhere_engine_store::exact_fault::Cut::BeforeReleasePublish,
                request.session_id,
                request.agent_id,
            );
        }
        match &receipt {
            RunCommitOutcome::Committed { version, delta, .. } => {
                self.record_commit_timing(request, Some((*version, delta)));
                if let Some(trace) = self.trace.filter(|trace| trace.workflow()) {
                    trace.parked(&identity(self.product_id, request.session_id, request.agent_id, request.run_id));
                }
            }
            RunCommitOutcome::AlreadyCommitted { .. } => self.record_commit_timing(request, None),
        }
        Ok(receipt)
    }

    async fn commit_run_guarded(&self, request: RunCommit<'_>, guard: RunWriteGuard) -> Result<RunCommitOutcome, StoreError> {
        let call = if self.trace.is_some() {
            let has_model = request.rows.iter().any(|row| row.kind == RunRowKind::ModelCall);
            match (has_model, ends_run(request)) {
                (true, true) => StoreCall::CommitModelTerminal,
                (true, false) => StoreCall::CommitModel,
                (false, true) => StoreCall::CommitTerminal,
                (false, false) => StoreCall::CommitOther,
            }
        } else {
            StoreCall::CommitOther
        };
        let sampled_from = Instant::now();
        let receipt = Trace::measure_store(
            self.trace, request.session_id, request.agent_id, call,
            async {
                let _admission = session_admission().acquire_session(request.session_id).await;
                self.inner.commit_run_guarded(request, guard).await
            },
        ).await?;
        match &receipt {
            RunCommitOutcome::Committed { previous, version, delta, parent_revision, .. } => {
                self.record_commit_timing(request, Some((*version, delta)));
                // Internal test fixture (`exact-fault-hooks`): scoped to this
                // generation's main-agent text close -- a main agent's batch
                // that carries the completed model reply and ends the Run.
                // The Store's COMMIT returned and its receipt is in hand, and
                // nothing of this commit has been announced yet. Reached only
                // for a fresh commit -- an exact replay takes the arm below.
                #[cfg(feature = "exact-fault-hooks")]
                if exact_fault_text_close(self, request) {
                    anywhere_engine_store::exact_fault::pause(
                        anywhere_engine_store::exact_fault::Cut::BeforePublish,
                        request.session_id,
                        request.agent_id,
                    );
                } else if !self.is_subagent()
                    && request.rows.iter().any(|row| row.kind == RunRowKind::ModelCall)
                    && request.rows.iter().any(|row| row.kind == RunRowKind::ToolDispatched)
                {
                    anywhere_engine_store::exact_fault::pause(
                        anywhere_engine_store::exact_fault::Cut::BeforeCombinedPublish,
                        request.session_id,
                        request.agent_id,
                    );
                } else if !self.is_subagent()
                    && anywhere_engine_store::exact_fault::is_boundary_notice(request.rows)
                {
                    // Internal test fixture (`exact-fault-hooks`): the
                    // environment boundary notice is durable (COMMIT
                    // returned) and the step's own rows are still in the
                    // Runtime's ride-along buffer. Nothing announced yet.
                    anywhere_engine_store::exact_fault::pause(
                        anywhere_engine_store::exact_fault::Cut::AfterBoundaryNotice,
                        request.session_id,
                        request.agent_id,
                    );
                }
                if previous.revision != version.revision {
                    self.confirm_live_lease(request, sampled_from, &receipt);
                    self.publish_run_commit(request, Some(*previous), *version, Some(delta), parent_revision.as_ref());
                }
            }
            // An exact replay is not a new commit: it carries no delta, so it is
            // never announced as one. Only the batch's version -- read from the
            // Store's own receipt, never from the caller's `expected` -- reaches
            // the recovery paths; `first_seq` and `preceding` are the caller's.
            RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } } => {
                self.record_commit_timing(request, None);
                self.publish_run_commit(request, None, *version, None, None);
            }
        }
        Ok(receipt)
    }

    /// The receipt is the Store's and is handed on untouched; this layer reads
    /// only `version` to restore what the lost commit should have announced.
    async fn confirm_run_releasing_lease(&self, request: RunCommit<'_>) -> Result<Option<ReplayReceipt>, StoreError> {
        let receipt = {
            let _admission = session_admission().acquire_session(request.session_id).await;
            self.inner.confirm_run_releasing_lease(request).await?
        };
        if receipt.is_some() {
            self.record_commit_timing(request, None);
        }
        Ok(receipt)
    }

    async fn confirm_run_commit(&self, request: RunCommit<'_>) -> Result<Option<ReplayReceipt>, StoreError> {
        let receipt = {
            let _admission = session_admission().acquire_session(request.session_id).await;
            self.inner.confirm_run_commit(request).await?
        };
        if let Some(ReplayReceipt { version, .. }) = receipt {
            self.record_commit_timing(request, None);
            self.publish_run_commit(request, None, version, None, None);
        }
        Ok(receipt)
    }

    async fn confirm_terminal_commit(&self, request: RunCommit<'_>) -> Result<Option<ReplayReceipt>, StoreError> {
        let receipt = {
            let _admission = session_admission().acquire_session(request.session_id).await;
            self.inner.confirm_terminal_commit(request).await?
        };
        if let Some(ReplayReceipt { version, .. }) = receipt {
            self.record_commit_timing(request, None);
            self.publish_run_commit(request, None, version, None, None);
        }
        Ok(receipt)
    }
}

impl<S: EngineStore> DeliveryCommitStore for ObservedStore<'_, S> {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let child_trace = self.trace.filter(|trace| trace.workflow()).and_then(|trace| {
            if !matches!(delivery.action, ToolDeliveryAction::CreateSubagent(_)) {
                return None;
            }
            let dispatch = request.rows.iter().find(|row| {
                row.kind == RunRowKind::ToolDispatched && row.source_key == delivery.dispatch_source_key
            })?;
            let call_id = dispatch.content.get("call_id")?.as_str()?;
            let child = child_agent_id_for(request.session_id, call_id).ok()?;
            let run = identity(self.product_id, request.session_id, request.agent_id, request.run_id);
            trace.stage_child(&run, &child);
            Some((trace, run, child))
        });
        let sampled_from = Instant::now();
        let receipt = {
            let _admission = session_admission().acquire_session(request.session_id).await;
            self.inner.commit_run_with_delivery(request, delivery, guard).await?
        };
        match &receipt {
            RunCommitOutcome::Committed { previous, version, delta, parent_revision, .. } => {
                if let Some((trace, run, child)) = child_trace {
                    trace.accept_child(&run, &child);
                }
                self.record_commit_timing(request, Some((*version, delta)));
                self.confirm_live_lease(request, sampled_from, &receipt);
                self.publish_run_commit(request, Some(*previous), *version, Some(delta), parent_revision.as_ref());
            }
            // Same as `commit_run_guarded`: an exact replay restores the
            // announcement from the Store's receipt and carries no delta.
            RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } } => {
                self.record_commit_timing(request, None);
                self.publish_run_commit(request, None, *version, None, None);
            }
        }
        self.delivery_wake.trigger();
        Ok(receipt)
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let receipt = {
            let _admission = session_admission().acquire_session(request.session_id).await;
            self.inner.confirm_run_with_delivery(request, delivery).await?
        };
        if let Some(ReplayReceipt { version, .. }) = receipt {
            self.record_commit_timing(request, None);
            self.publish_run_commit(request, None, version, None, None);
            self.delivery_wake.trigger();
        }
        Ok(receipt)
    }
}

impl<S: LeaseStore> LeaseStore for ObservedStore<'_, S> {
    async fn acquire_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        Trace::measure_store(
            self.trace, session_id, agent_id, StoreCall::AcquireLease,
            self.inner.acquire_lease(session_id, agent_id, holder),
        ).await
    }

    async fn renew_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        let status = Trace::measure_store(
            self.trace, session_id, agent_id, StoreCall::RenewLease,
            self.inner.renew_lease(session_id, agent_id, token),
        ).await?;
        if status == LeaseStatus::Lost {
            self.live.mute();
        }
        Ok(status)
    }

    async fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        let status = Trace::measure_store(
            self.trace, session_id, agent_id, StoreCall::LeaseStatus,
            self.inner.lease_status(session_id, agent_id, token),
        ).await?;
        if status == LeaseStatus::Lost {
            self.live.mute();
        }
        Ok(status)
    }

    async fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        let pending = self.inner.has_pending_stop(hint).await?;
        if pending {
            self.live.mute();
        }
        Ok(pending)
    }

    async fn release_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.inner.release_lease(session_id, agent_id, token).await
    }
}
