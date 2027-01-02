use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use anywhere_engine_core::{PortError, PortFuture};
use anywhere_engine_store::store::{
    BoundaryIntake, BoundaryIntakeOutcome, DeliveryCommitStore, HookNotice, HookNoticeState,
    LeaseReadPurpose, LeaseStatus, LeaseStore, LeaseToken, OpenRunMode, OpenedRun, ReplayReceipt, RunCommit,
    RunCommitOutcome, RunCommitRow, RunCommitStep, RunCommitStore, RunIntakeStore, RunOpening,
    RunRowKind, RunSnapshot, RunVersion, RunWriteGuard, StepIntake, StoreError, SubjectSpan,
    ToolDelivery, ToolDeliveryAction, lease_read_scope,
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep_until, timeout_at},
};

use crate::run_state::{CommitIntent, RunIdentity, RunStateError};

use super::{
    AdvanceOutcome, AdvanceTarget, Terminal,
    lease::{RunControl, StopReason},
};

#[path = "compaction/writes.rs"]
pub(super) mod compaction;

const CONFIRM_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a commit batch may stay open before its write is refused. The
/// integration tests read it so a case that needs the window to have elapsed
/// waits for this value rather than a hand-copied number. `pub` rather than
/// `pub(crate)` because the integration tests sit outside the crate and reach
/// it through `execution::COMMIT_WINDOW`.
pub const COMMIT_WINDOW: Duration = Duration::from_secs(3);

fn commit_backoff() -> impl Iterator<Item = Duration> {
    [25, 75, 175]
        .into_iter()
        .chain(std::iter::repeat(350))
        .map(Duration::from_millis)
}

/// The claim owns its in-flight SQL, independently of the awaiting kernel port.
/// All Run writes are serialized through their receipts by the caller. In
/// particular, dropping one port when another parallel tool fails cannot
/// detach the provider transaction from the claim.
pub(crate) struct RunWrites<'a, S> {
    pub(super) store: &'a S,
    pub(super) control: &'a Arc<RunControl>,
    product_id: &'a str,
    session_id: &'a str,
    agent_id: &'a str,
    pub(super) token: &'a LeaseToken,
    active_tool: Mutex<Option<Arc<anywhere_engine_store::store::ActiveToolCard>>>,
    pending: Mutex<Option<PortFuture<'a, ()>>>,
}

struct WriteWaiter(Arc<AtomicBool>);

impl Drop for WriteWaiter {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn check_write(control: &RunControl) -> Result<(), StoreError> {
    match control.reason() {
        None => Ok(()),
        Some(StopReason::Shutdown) => Err(StoreError::WriteCancelled),
        Some(StopReason::LeaseLost) => Err(StoreError::LeaseDenied),
    }
}

impl<'a, S> RunWrites<'a, S> {
    pub(super) fn new(
        store: &'a S,
        control: &'a Arc<RunControl>,
        target: &AdvanceTarget<'a>,
        token: &'a LeaseToken,
    ) -> Self {
        Self {
            store,
            control,
            product_id: target.product_id,
            session_id: target.session_id,
            agent_id: target.agent_id,
            token,
            active_tool: Mutex::new(None),
            pending: Mutex::new(None),
        }
    }

    /// Return the current-token sample with its request start so its caller
    /// can account for database latency when checking the remaining lease.
    /// `purpose` labels this read for the benchmark trace (step 0.4):
    /// receipt-coverable when a fresh commit receipt could stand in for it,
    /// independent when no adjacent commit of this Run exists.
    ///
    /// A receipt-coverable confirmation first tries the claim's dispatch
    /// sample (L-03/L-04): the latest receipt already declared the credential
    /// held, and inside its 1-second freshness the sample replaces the read.
    /// A stale or spent sample falls back to the read below; only the read
    /// may declare the lease lost.
    pub(super) async fn confirm_dispatch_authority(
        &self,
        dispatch_by: Instant,
        purpose: LeaseReadPurpose,
    ) -> Result<(Instant, f64), PortError>
    where
        S: LeaseStore,
    {
        if purpose == LeaseReadPurpose::ReceiptCoverable
            && let Some(sample) = self.control.usable_dispatch_sample()
        {
            self.control.check()?;
            check_commit_window(dispatch_by)?;
            // The same gate the read path asks: the claim's own conservative
            // deadline (L-03) must still be ahead, not only the sample's.
            self.control.deadline().ok_or_else(|| {
                self.control.request_stop(StopReason::LeaseLost);
                RunStateError::LeaseLost
            })?;
            return Ok(sample);
        }
        let mut backoff = commit_backoff();
        loop {
            self.control.check()?;
            check_commit_window(dispatch_by)?;
            let lease_deadline = self.control.deadline().ok_or_else(|| {
                self.control.request_stop(StopReason::LeaseLost);
                RunStateError::LeaseLost
            })?;
            let sampled_from = Instant::now();
            let read = timeout_at(
                lease_deadline.min(dispatch_by),
                self.store
                    .lease_status(self.session_id, self.agent_id, self.token),
            );
            let mut read = pin!(read);
            let status = self
                .control
                .external(poll_fn(|cx| {
                    lease_read_scope(purpose, || read.as_mut().poll(cx))
                }))
                .await?;
            match status {
                Ok(Ok(LeaseStatus::Lost) | Err(StoreError::LeaseDenied)) => {
                    self.control.request_stop(StopReason::LeaseLost);
                    return Err(RunStateError::LeaseLost.into());
                }
                Ok(Ok(LeaseStatus::Held { remaining_seconds })) => {
                    self.control.check()?;
                    check_commit_window(dispatch_by)?;
                    return Ok((sampled_from, remaining_seconds));
                }
                Ok(Err(error @ (StoreError::AtCapacity | StoreError::Retryable(_)))) => {
                    // Only the current-token read may retry.
                    let delay = backoff.next().expect("repeating commit backoff");
                    if !wait_before_retry(self.control, delay, dispatch_by).await? {
                        return Err(error.into());
                    }
                }
                Ok(Err(error)) => return Err(error.into()),
                Err(error) => {
                    self.control.check()?;
                    check_commit_window(dispatch_by)?;
                    return Err(error.into());
                }
            }
        }
    }

    pub(super) async fn submit<T, F>(
        &self,
        caller: RunWriteGuard,
        write: impl FnOnce(RunWriteGuard) -> F + Send,
    ) -> Result<T, StoreError>
    where
        T: Send + 'a,
        F: Future<Output = Result<T, StoreError>> + Send + 'a,
    {
        check_write(self.control)?;
        let waiter = WriteWaiter(Arc::new(AtomicBool::new(false)));
        let cancelled = Arc::clone(&waiter.0);
        let local = Arc::clone(self.control);
        let guard = RunWriteGuard::new(move || {
            check_write(&local)?;
            // The kernel may drop just this port if a parallel tool fails.
            // The owning Run still drains the provider operation in that case.
            if cancelled.load(Ordering::Acquire) {
                return Err(StoreError::WriteCancelled);
            }
            caller.check()
        });
        let write = write(guard);
        let control = self.control;
        let (send, receive) = oneshot::channel();
        {
            let mut pending = self.pending.lock().expect("Run write mutex");
            assert!(
                pending.is_none(),
                "the Run must serialize SQL through its receipt"
            );
            *pending = Some(Box::pin(async move {
                let result = write.await;
                if matches!(result, Err(StoreError::LeaseDenied)) {
                    control.request_stop(StopReason::LeaseLost);
                }
                let _ = send.send(result);
            }));
        }
        self.drain().await;
        receive.await.expect("the Run writer supplies a receipt")
    }

    pub(super) async fn drain(&self) {
        poll_fn(|cx| {
            let mut pending = self.pending.lock().expect("Run write mutex");
            if let Some(write) = pending.as_mut()
                && write.as_mut().poll(cx).is_pending()
            {
                return Poll::Pending;
            }
            *pending = None;
            Poll::Ready(())
        })
        .await;
    }
}

impl<S: RunIntakeStore> RunWrites<'_, S> {
    pub(crate) async fn reload_committed_snapshot(
        &self,
        run: &RunIdentity,
        token: &LeaseToken,
        write_by: Instant,
    ) -> Result<RunSnapshot, StoreError> {
        let mut backoff = commit_backoff();
        loop {
            check_write(self.control)?;
            check_commit_window(write_by)?;
            let result = tokio::select! {
                biased;
                () = self.control.interrupted() => {
                    check_write(self.control)?;
                    unreachable!("a Run stop cannot be cleared")
                }
                result = timeout_at(write_by, self.read_run_snapshot(&run.session_id, &run.agent_id, &run.run_id, token)) => {
                    result.map_err(|error| StoreError::Retryable(Box::new(error)))?
                }
            };
            check_write(self.control)?;
            check_commit_window(write_by)?;
            match result {
                Err(error @ (StoreError::AtCapacity | StoreError::Retryable(_))) => {
                    let delay = backoff.next().expect("repeating commit backoff");
                    if !wait_before_retry(self.control, delay, write_by).await? {
                        return Err(error);
                    }
                }
                result => return result,
            }
        }
    }

    /// What the subject itself recorded after `known`, read under the claim's
    /// lease in the same window as the snapshot it reconciles. The same
    /// backoff, stop and window checks as the snapshot read apply.
    pub(crate) async fn subject_span_after(
        &self,
        run: &RunIdentity,
        token: &LeaseToken,
        known: u64,
        write_by: Instant,
    ) -> Result<SubjectSpan, StoreError> {
        let mut backoff = commit_backoff();
        loop {
            check_write(self.control)?;
            check_commit_window(write_by)?;
            let result = tokio::select! {
                biased;
                () = self.control.interrupted() => {
                    check_write(self.control)?;
                    unreachable!("a Run stop cannot be cleared")
                }
                result = timeout_at(write_by, self.read_subject_span(&run.product_id, &run.session_id, &run.agent_id, &run.run_id, token, known)) => {
                    result.map_err(|error| StoreError::Retryable(Box::new(error)))?
                }
            };
            check_write(self.control)?;
            check_commit_window(write_by)?;
            match result {
                Err(error @ (StoreError::AtCapacity | StoreError::Retryable(_))) => {
                    let delay = backoff.next().expect("repeating commit backoff");
                    if !wait_before_retry(self.control, delay, write_by).await? {
                        return Err(error);
                    }
                }
                result => return result,
            }
        }
    }
}

impl<S: RunIntakeStore> RunIntakeStore for RunWrites<'_, S> {
    async fn read_subject_span(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        known: u64,
    ) -> Result<SubjectSpan, StoreError> {
        self.store
            .read_subject_span(product_id, session_id, agent_id, run_id, token, known)
            .await
            .inspect_err(|error| {
                if matches!(error, StoreError::LeaseDenied) {
                    self.control.request_stop(StopReason::LeaseLost);
                }
            })
    }
    async fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        self.store
            .read_run_snapshot(session_id, agent_id, run_id, token)
            .await
            .inspect_err(|error| {
                if matches!(error, StoreError::LeaseDenied) {
                    self.control.request_stop(StopReason::LeaseLost);
                }
            })
    }

    async fn open_run_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<Option<OpenedRun>, StoreError> {
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            proposed_run_id.to_owned(),
            token.clone(),
        );
        let (store, control, product) = (self.store, self.control, self.product_id);
        self.submit(guard, move |guard| async move {
            let receipt = store
                .open_run_guarded(&session, &agent, &run, &token, guard)
                .await?;
            if let Some(opened) = &receipt {
                // A takeover can return a different Run than the proposed identity.
                control.bind_run(product, &session, &agent, &opened.run_id);
            } else {
                // Idle intake releases this precise credential in its own transaction.
                control.confirm_closed(AdvanceOutcome::Idle);
            }
            Ok(receipt)
        })
        .await
    }

    async fn open_run_in_mode(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        mode: OpenRunMode,
        guard: RunWriteGuard,
    ) -> Result<RunOpening, StoreError> {
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
        );
        let (store, control, product) = (self.store, self.control, self.product_id);
        self.submit(guard, move |guard| async move {
            let receipt = store
                .open_run_in_mode(&session, &agent, &run, &token, mode, guard)
                .await?;
            match &receipt {
                RunOpening::Opened(Some(opened)) => {
                    control.bind_run(product, &session, &agent, &opened.run_id)
                }
                RunOpening::Opened(None) | RunOpening::IdleIntake(_) => control.confirm_closed(AdvanceOutcome::Idle),
                RunOpening::FailedStart(_) => control.confirm_closed(AdvanceOutcome::Finished {
                    run: RunIdentity {
                        product_id: product.to_owned(),
                        session_id: session,
                        agent_id: agent,
                        run_id: run,
                    },
                    terminal: Terminal::Failed,
                }),
                RunOpening::Boundary(_) => (),
            }
            Ok(receipt)
        })
        .await
    }

    async fn intake_frozen_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        frozen: BoundaryIntake,
        guard: RunWriteGuard,
    ) -> Result<BoundaryIntakeOutcome, StoreError> {
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
        );
        let (store, control, product) = (self.store, self.control, self.product_id);
        self.submit(guard, move |guard| async move {
            let outcome = store
                .intake_frozen_step(&session, &agent, &run, &token, step, frozen, guard)
                .await?;
            if matches!(outcome, BoundaryIntakeOutcome::Failed(_)) {
                control.confirm_closed(AdvanceOutcome::Finished {
                    run: RunIdentity { product_id: product.to_owned(), session_id: session, agent_id: agent, run_id: run },
                    terminal: Terminal::Failed,
                });
            }
            Ok(outcome)
        })
        .await
    }

    async fn hook_notice_state(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<HookNoticeState, StoreError> {
        self.store
            .hook_notice_state(session_id, agent_id, run_id, token)
            .await
            .inspect_err(|error| {
                if matches!(error, StoreError::LeaseDenied) {
                    self.control.request_stop(StopReason::LeaseLost);
                }
            })
    }

    async fn write_hook_notice(
        &self,
        session_id: &str,
        agent_id: &str,
        notice: &HookNotice<'_>,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.store
            .write_hook_notice(session_id, agent_id, notice, token)
            .await
            .inspect_err(|error| {
                if matches!(error, StoreError::LeaseDenied) {
                    self.control.request_stop(StopReason::LeaseLost);
                }
            })
    }

    /// R-01: the ordinary `before_model` intake. It is a fenced Run write like
    /// every other one: it waits on the stop guard, is serialized behind the
    /// claim's in-flight SQL through `submit`, and a rejected credential stops
    /// the Run as a lost lease (`submit` maps it). Declared here rather than
    /// inherited from the trait's default so the boundary intake names its
    /// guarded entry explicitly, the same way `open_run` and the snapshot
    /// reads do.
    async fn intake_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<StepIntake, StoreError> {
        self.intake_step_guarded(session_id, agent_id, run_id, token, RunWriteGuard::unrestricted())
            .await
    }

    /// The merged boundary read, through the same window as the ordinary
    /// intake so a stop still covers it. The notice source rides beside the
    /// receipt and is not a write.
    async fn intake_step_for_notice(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        product_id: &str,
        config_seq: u64,
    ) -> Result<(StepIntake, Option<anywhere_engine_store::store::ConfigProvenance>), StoreError> {
        let (session, agent, run, token, product) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
            product_id.to_owned(),
        );
        let store = self.store;
        self.submit(RunWriteGuard::unrestricted(), move |_guard| async move {
            store
                .intake_step_for_notice(&session, &agent, &run, &token, &product, config_seq)
                .await
        })
        .await
    }

    async fn intake_step_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
        );
        let store = self.store;
        self.submit(guard, move |guard| async move {
            store
                .intake_step_guarded(&session, &agent, &run, &token, guard)
                .await
        })
        .await
    }
}

impl<S: RunCommitStore> RunWrites<'_, S> {
    pub(crate) fn commit_deadline(&self) -> Instant {
        Instant::now() + COMMIT_WINDOW
    }

    pub(crate) async fn commit_with_window(
        &self,
        request: RunCommit<'_>,
        intent: CommitIntent<ToolDelivery<'_>>,
        write_by: Instant,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_before(request, intent, RunWriteGuard::unrestricted(), write_by).await
    }

    async fn commit_before(
        &self,
        request: RunCommit<'_>,
        intent: CommitIntent<ToolDelivery<'_>>,
        guard: RunWriteGuard,
        write_by: Instant,
    ) -> Result<RunCommitOutcome, StoreError> {
        let draft = Arc::new(CommitDraft {
            run: RunIdentity {
                product_id: request.product_id.to_owned(),
                session_id: request.session_id.to_owned(),
                agent_id: request.agent_id.to_owned(),
                run_id: request.run_id.to_owned(),
            },
            lease: request.lease.clone(),
            expected: request.expected,
            rows: request.rows.to_vec(),
            intent: match intent {
                CommitIntent::Deliver(delivery) => CommitIntent::Deliver((
                    delivery.dispatch_source_key.to_owned(), delivery.action.clone(),
                )),
                CommitIntent::Advance => CommitIntent::Advance,
                CommitIntent::Park => CommitIntent::Park,
                CommitIntent::Terminal { open_step } => CommitIntent::Terminal { open_step },
                CommitIntent::BeforeCompaction => CommitIntent::BeforeCompaction,
            },
        });
        let (store, control) = (self.store, self.control);
        let guard = RunWriteGuard::new(move || {
            guard.check()?;
            // The provider checks this again under the write locks. A batch
            // that already passed the check must finish and return its receipt.
            check_commit_window(write_by)
        });
        let mut backoff = commit_backoff();
        loop {
            let draft = Arc::clone(&draft);
            let prior = self.active_tool.lock().expect("Run tool projection").clone();
            let attempt = self
                .submit(guard.clone(), move |guard| async move {
                    check_commit_window(write_by)?;
                    // The clock of a successful attempt starts when that
                    // attempt's request goes out. A retry that does not commit
                    // leaves the previous sample alone.
                    let requested_at = Instant::now();
                    let attempt = try_commit(store, &draft, guard.with_active_tool(prior), write_by, control, requested_at).await?;
                    if let CommitAttempt::Committed(receipt) = &attempt {
                        if matches!(draft.intent, CommitIntent::Park) {
                            // A confirmed atomic park retires this credential even if the
                            // original acknowledgement was lost or the waiter was dropped.
                            control.clear_dispatch_sample();
                            control.confirm_closed(AdvanceOutcome::Suspended { run: draft.run.clone() });
                        } else if let Some(terminal) = draft.closed_by(receipt) {
                            control.confirm_closed(AdvanceOutcome::Finished {
                                run: draft.run.clone(), terminal,
                            });
                        }
                    }
                    Ok(attempt)
                })
                .await?;
            match attempt {
                CommitAttempt::Committed(receipt) => {
                    // Only a fresh receipt can seed the next write. Replays
                    // and ambiguous confirmations have no projection delta.
                    *self.active_tool.lock().expect("Run tool projection") = match &receipt {
                        RunCommitOutcome::Committed { delta, .. } => delta.active_tool.clone(),
                        RunCommitOutcome::AlreadyCommitted { .. } => None,
                    };
                    return Ok(receipt);
                }
                CommitAttempt::Retry(error) => {
                    let delay = backoff.next().expect("repeating commit backoff");
                    if !wait_before_retry(control, delay, write_by).await? {
                        return Err(error);
                    }
                }
            }
        }
    }
}

impl<S: RunCommitStore> RunCommitStore for RunWrites<'_, S> {
    async fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_before(request, CommitIntent::Advance, guard, Instant::now() + COMMIT_WINDOW)
            .await
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_before(request, CommitIntent::Park, guard, Instant::now() + COMMIT_WINDOW).await
    }

    async fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.store.confirm_run_releasing_lease(request).await
    }

    async fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.store.confirm_run_commit(request).await
    }
}

impl<S: RunCommitStore> DeliveryCommitStore for RunWrites<'_, S> {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_before(
            request,
            CommitIntent::Deliver(delivery),
            guard,
            Instant::now() + COMMIT_WINDOW,
        )
        .await
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.store
            .confirm_run_with_delivery(request, delivery)
            .await
    }
}

struct CommitDraft {
    run: RunIdentity,
    lease: LeaseToken,
    expected: RunVersion,
    rows: Vec<RunCommitRow>,
    intent: CommitIntent<(String, ToolDeliveryAction)>,
}

impl CommitDraft {
    fn delivery(&self) -> Option<ToolDelivery<'_>> {
        match &self.intent {
            CommitIntent::Deliver((key, action)) => Some(ToolDelivery { dispatch_source_key: key, action }),
            _ => None,
        }
    }

    fn request(&self) -> RunCommit<'_> {
        RunCommit {
            product_id: &self.run.product_id,
            session_id: &self.run.session_id,
            agent_id: &self.run.agent_id,
            run_id: &self.run.run_id,
            lease: &self.lease,
            expected: self.expected,
            rows: &self.rows,
        }
    }

    fn closed_by(&self, receipt: &RunCommitOutcome) -> Option<Terminal> {
        if let RunCommitOutcome::Committed { delta, .. } = receipt
            && !matches!(delta.step, Some(RunCommitStep::Ended { .. }))
        {
            return None;
        }
        self.rows
            .last()
            .filter(|row| row.kind == RunRowKind::RunEnded)
            .and_then(|row| row.content["stop_reason"]["kind"].as_str())
            .and_then(Terminal::from_record)
    }
}

enum CommitAttempt {
    Committed(RunCommitOutcome),
    Retry(StoreError),
}

/// L-03/L-04, C-02. Only a fresh commit that verified an execution lease, and
/// that does not end the run, leaves a dispatch sample. The database measures
/// the remainder after the request is sent, so the freshness window and the
/// conservative deadline both start at `requested_at`. A replay the Store
/// returns from the write itself, a commit with no remainder, and a batch
/// containing `run.ended` clear any sample already held, so the next external
/// dispatch reads the lease.
///
/// A confirming read after a lost receipt is also shaped as `AlreadyCommitted`,
/// but it is not a replay: this function is not called for it. That read has
/// no remainder to grant, and it must not drop a sample that is still fresh.
fn note_commit_dispatch_sample(
    control: &RunControl,
    draft: &CommitDraft,
    requested_at: Instant,
    outcome: &RunCommitOutcome,
) {
    let ends_run = draft.rows.iter().any(|row| row.kind == RunRowKind::RunEnded);
    match outcome {
        RunCommitOutcome::Committed {
            lease_remaining_seconds: Some(remaining),
            ..
        } if !ends_run => control.note_dispatch_sample(requested_at, *remaining),
        RunCommitOutcome::Committed { .. } | RunCommitOutcome::AlreadyCommitted { .. } => {
            control.clear_dispatch_sample();
        }
    }
}

async fn try_commit(
    store: &impl RunCommitStore,
    draft: &CommitDraft,
    guard: RunWriteGuard,
    write_by: Instant,
    control: &RunControl,
    requested_at: Instant,
) -> Result<CommitAttempt, StoreError> {
    let request = draft.request();
    let receipt = match &draft.intent {
        CommitIntent::Deliver((key, action)) => {
            let delivery = ToolDelivery { dispatch_source_key: key, action };
            store.commit_run_with_delivery(request, delivery, guard).await
        }
        CommitIntent::Park => store.commit_run_releasing_lease_guarded(request, guard).await,
        CommitIntent::Advance | CommitIntent::Terminal { .. } | CommitIntent::BeforeCompaction => {
            store.commit_run_guarded(request, guard).await
        }
    };
    match receipt {
        Ok(receipt) => {
            note_commit_dispatch_sample(control, draft, requested_at, &receipt);
            Ok(CommitAttempt::Committed(receipt))
        }
        Err(error @ (StoreError::AtCapacity | StoreError::Retryable(_))) => {
            Ok(CommitAttempt::Retry(error))
        }
        Err(error @ StoreError::CommitUnknown(_)) => {
            confirm_ambiguous_commit(store, draft, error, write_by).await
        }
        Err(error) => Err(error),
    }
}

async fn confirm_ambiguous_commit(
    store: &impl RunCommitStore,
    draft: &CommitDraft,
    error: StoreError,
    write_by: Instant,
) -> Result<CommitAttempt, StoreError> {
    // An admitted transaction can finish late or delete its own lease. Give
    // its receipt one bounded read even after the write window or lease ends.
    let mut confirm_by = Instant::now() + CONFIRM_TIMEOUT;
    let retry_by = confirm_by.min(write_by);
    let mut backoff = commit_backoff();
    loop {
        let confirmation = async {
            match draft.delivery() {
                Some(delivery) => {
                    store
                        .confirm_run_with_delivery(draft.request(), delivery)
                        .await
                }
                None if matches!(draft.intent, CommitIntent::Park) => {
                    store.confirm_run_releasing_lease(draft.request()).await
                }
                None => store.confirm_run_commit(draft.request()).await,
            }
        };
        match timeout_at(confirm_by, confirmation).await {
            Ok(Ok(Some(receipt))) => {
                // The confirming read returns the batch as the Store verified
                // it: its version, its first row and the subject's real
                // preceding position. Forward the whole receipt; the Run state
                // reconciles it against the local view. This is not a replay
                // of a duplicate write, so it neither grants nor clears a
                // dispatch sample (`note_commit_dispatch_sample`).
                return Ok(CommitAttempt::Committed(
                    RunCommitOutcome::AlreadyCommitted { receipt },
                ));
            }
            Ok(Ok(None)) => return Ok(CommitAttempt::Retry(error)),
            Ok(Err(conflict @ (StoreError::RequestConflict | StoreError::InconsistentState))) => {
                return Err(conflict);
            }
            Ok(Err(StoreError::AtCapacity | StoreError::Retryable(_))) => {
                // A failed read conveys no evidence of absence. Only retry the read.
                let retry_at = Instant::now() + backoff.next().expect("repeating commit backoff");
                if retry_at >= retry_by {
                    return Err(error);
                }
                sleep_until(retry_at).await;
                if Instant::now() >= retry_by {
                    return Err(error);
                }
                confirm_by = retry_by;
            }
            _ => return Err(error),
        }
    }
}

/// Whether the batch's write window is still open at `write_by`. Exposed so a
/// test can prove, through the Runtime's own check, that a window has elapsed.
/// `pub` for the same reason as `COMMIT_WINDOW`: the integration tests are outside the crate.
pub fn check_commit_window(write_by: Instant) -> Result<(), StoreError> {
    if Instant::now() >= write_by {
        return Err(StoreError::Retryable(Box::new(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "run commit window elapsed",
        ))));
    }
    Ok(())
}

async fn wait_before_retry(
    control: &RunControl,
    delay: Duration,
    write_by: Instant,
) -> Result<bool, StoreError> {
    let wake_at = (Instant::now() + delay).min(write_by);
    loop {
        check_write(control)?;
        let now = Instant::now();
        if now >= wake_at {
            return Ok(now < write_by);
        }
        let Some(deadline) = control.deadline() else {
            control.request_stop(StopReason::LeaseLost);
            return Err(StoreError::LeaseDenied);
        };
        tokio::select! {
            biased;
            () = control.interrupted() => (),
            () = sleep_until(wake_at.min(deadline)) => (),
        }
    }
}
