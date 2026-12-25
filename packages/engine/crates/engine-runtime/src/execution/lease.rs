use std::future::poll_fn;
use std::pin::pin;
use std::sync::Mutex;
use std::time::Duration;

use anywhere_engine_core::PortError;
use anywhere_engine_store::store::{
    LeaseReadPurpose, LeaseStatus, LeaseStore, LeaseToken, PendingStop, StoreError, lease_read_scope,
};
use tokio::{
    sync::{Notify, oneshot, watch},
    time::{Instant, sleep_until, timeout_at},
};

use crate::run_state::{RunIdentity, RunStateError};

use super::{AdvanceOutcome, AdvanceTarget};

const MARGIN: Duration = Duration::from_secs(10);
const RENEW_INTERVAL: Duration = Duration::from_secs(10);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// L-03: how long an execution-authority sample may stand in for a
/// pre-dispatch `lease_status` read. Fixed at 1 second, not configurable.
const SAMPLE_FRESHNESS: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StopReason {
    Shutdown,
    LeaseLost,
}

pub(super) type StopHints = (
    oneshot::Receiver<RunIdentity>,
    watch::Receiver<Option<StopHint>>,
);

#[derive(Clone, Debug)]
pub struct StopHint {
    pub run: RunIdentity,
    pub delivery_id: Option<String>,
}

pub struct RunHints {
    pub(super) stops: watch::Receiver<Option<StopHint>>,
    pub(super) lease_rechecks: Option<watch::Receiver<()>>,
}

impl RunHints {
    pub fn new(stops: watch::Receiver<Option<StopHint>>, lease_rechecks: watch::Receiver<()>) -> Self {
        Self { stops, lease_rechecks: Some(lease_rechecks) }
    }
}

impl From<watch::Receiver<Option<StopHint>>> for RunHints {
    fn from(stops: watch::Receiver<Option<StopHint>>) -> Self {
        Self { stops, lease_rechecks: None }
    }
}

/// L-03/L-04: the execution-authority sample of this claim's latest receipt
/// (the claim grant, a renewal, or a fresh commit). `sampled_from` is the
/// monotonic instant the confirming request was sent. The database measures
/// `remaining_seconds` after the request goes out, so both the one-second
/// freshness window and the conservative deadline start at `sampled_from`.
#[derive(Clone, Copy, Debug, PartialEq)]
struct DispatchSample {
    sampled_from: Instant,
    remaining_seconds: f64,
}

/// A single stop signal for all work in the claim. Lease loss supersedes a
/// shutdown request because a stale owner must not release the lease (L-09).
pub(super) struct RunControl {
    stop: watch::Sender<Option<StopReason>>,
    deadline: Mutex<Option<Instant>>,
    closed: Mutex<Option<AdvanceOutcome>>,
    bind_run: Mutex<Option<oneshot::Sender<RunIdentity>>>,
    identity: Mutex<Option<RunIdentity>>,
    dispatch_sample: Mutex<Option<DispatchSample>>,
}

impl RunControl {
    pub(super) fn new(
        start: Instant,
        remaining_seconds: f64,
        bind_run: Option<oneshot::Sender<RunIdentity>>,
    ) -> Self {
        Self {
            stop: watch::Sender::new(None),
            deadline: Mutex::new(safe_deadline(start, remaining_seconds)),
            closed: Mutex::new(None),
            bind_run: Mutex::new(bind_run),
            identity: Mutex::new(None),
            // The claim grant is the first sample: the claiming transaction
            // declared this remainder when `start`'s request went out.
            dispatch_sample: Mutex::new(Some(DispatchSample {
                sampled_from: start,
                remaining_seconds,
            })),
        }
    }

    /// Record the execution-authority sample a receipt declared (L-04). A
    /// newer receipt replaces the previous sample: its transaction read the
    /// credential later than any earlier one. `sampled_from` is when that
    /// request was sent, not when the answer arrived.
    pub(super) fn note_dispatch_sample(&self, sampled_from: Instant, remaining_seconds: f64) {
        *self.dispatch_sample.lock().expect("dispatch sample mutex") =
            Some(DispatchSample { sampled_from, remaining_seconds });
    }

    /// Drop the sample so the next external dispatch reads the lease. A replay
    /// grants no execution authority (C-02), a commit that verified no lease
    /// has nothing to declare, and a batch that ends the run deletes the lease.
    pub(super) fn clear_dispatch_sample(&self) {
        *self.dispatch_sample.lock().expect("dispatch sample mutex") = None;
    }

    /// The current sample while `sampled_from.elapsed() < 1s` (L-03) and the
    /// conservative deadline `sampled_from + remaining - margin` is still
    /// ahead. A stale or nearly-spent sample is not evidence of loss — it
    /// only falls back to a read, so this never stops the Run.
    pub(super) fn usable_dispatch_sample(&self) -> Option<(Instant, f64)> {
        let sample = (*self.dispatch_sample.lock().expect("dispatch sample mutex"))?;
        let fresh = sample.sampled_from.elapsed() < SAMPLE_FRESHNESS;
        let holds = safe_deadline(sample.sampled_from, sample.remaining_seconds)
            .is_some_and(|limit| Instant::now() < limit);
        (fresh && holds).then_some((sample.sampled_from, sample.remaining_seconds))
    }

    pub(super) fn check_dispatch_sample(
        &self,
        sampled_from: Instant,
        remaining_seconds: f64,
    ) -> Result<(), PortError> {
        if safe_deadline(sampled_from, remaining_seconds)
            .is_none_or(|limit| Instant::now() >= limit)
        {
            self.request_stop(StopReason::LeaseLost);
        }
        self.check()
    }

    pub(super) fn bind_run(&self, product: &str, session: &str, agent: &str, run: &str) {
        let id = RunIdentity {
            product_id: product.to_owned(),
            session_id: session.to_owned(),
            agent_id: agent.to_owned(),
            run_id: run.to_owned(),
        };
        *self.identity.lock().expect("Run identity mutex") = Some(id.clone());
        if let Some(send) = self.bind_run.lock().expect("Run identity mutex").take() {
            let _ = send.send(id);
        }
    }

    pub(super) fn request_stop(&self, reason: StopReason) {
        if reason == StopReason::LeaseLost
            && let Some(id) = self.identity.lock().expect("Run identity mutex").clone()
        {
            // L-09: a lost lease drops the ride-along buffer. The same rows the
            // stop handle reads are cleared here, not a separate copy.
            crate::run_state::discard(&id);
        }
        self.stop.send_if_modified(|current| {
            if current.is_none()
                || (*current == Some(StopReason::Shutdown) && reason == StopReason::LeaseLost)
            {
                *current = Some(reason);
                true
            } else {
                false
            }
        });
    }

    pub(super) fn reason(&self) -> Option<StopReason> {
        if self.deadline().is_none() {
            self.request_stop(StopReason::LeaseLost);
        }
        *self.stop.borrow()
    }

    pub(super) fn check(&self) -> Result<(), PortError> {
        match self.reason() {
            Some(StopReason::Shutdown) => Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "Run is handing off on shutdown",
            )
            .into()),
            Some(StopReason::LeaseLost) => Err(RunStateError::LeaseLost.into()),
            None => Ok(()),
        }
    }

    pub(super) async fn interrupted(&self) {
        let _ = self.stop.subscribe().wait_for(Option::is_some).await;
    }

    /// Only use this for external I/O. SQL may outlive a dropped future.
    pub(super) async fn external<T>(&self, io: impl Future<Output = T>) -> Result<T, PortError> {
        self.check()?;
        tokio::select! {
            biased;
            () = self.interrupted() => {
                self.check()?;
                unreachable!("a Run stop cannot be cleared")
            }
            result = io => Ok(result),
        }
    }

    pub(super) fn confirm_closed(&self, outcome: AdvanceOutcome) {
        *self.closed.lock().expect("closed claim mutex") = Some(outcome);
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.lock().expect("closed claim mutex").is_some()
    }

    pub(super) fn take_closed(&self) -> Option<AdvanceOutcome> {
        self.closed.lock().expect("closed claim mutex").take()
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.deadline
            .lock()
            .expect("lease clock mutex")
            .filter(|deadline| *deadline > Instant::now())
    }

    pub(super) async fn watch(
        &self,
        acquired_at: Instant,
        store: &impl LeaseStore,
        target: &AdvanceTarget<'_>,
        token: &LeaseToken,
        finished: &Notify,
        hints: Option<StopHints>,
        lease_rechecks: Option<watch::Receiver<()>>,
    ) {
        let renew = self.renew(acquired_at, store, target, token, finished);
        let check_hints = async {
            if let Some((bound_run, hints)) = hints {
                self.check_hints(store, token, bound_run, hints).await;
            }
        };
        let mut renew = pin!(renew);
        tokio::select! {
            biased;
            () = &mut renew => return,
            () = self.interrupted() => (),
            () = async { tokio::join!(check_hints, self.recheck_lease(store, target, token, lease_rechecks)); } => (),
        }
        // Keep polling an already issued renewal even if a hint cancels the run.
        renew.await;
    }

    async fn recheck_lease(
        &self,
        store: &impl LeaseStore,
        target: &AdvanceTarget<'_>,
        token: &LeaseToken,
        rechecks: Option<watch::Receiver<()>>,
    ) {
        let Some(mut rechecks) = rechecks else { return };
        while rechecks.changed().await.is_ok() {
            let Some(deadline) = self.deadline() else { return };
            // Independent: a background recheck has no adjacent commit (step 0.4).
            let mut read = pin!(timeout_at(
                deadline,
                store.lease_status(target.session_id, target.agent_id, token),
            ));
            let status = poll_fn(|cx| {
                lease_read_scope(LeaseReadPurpose::Independent, || read.as_mut().poll(cx))
            }).await;
            if matches!(status, Ok(Ok(LeaseStatus::Lost))) {
                self.request_stop(StopReason::LeaseLost);
                return;
            }
        }
    }

    async fn check_hints(
        &self,
        store: &impl LeaseStore,
        token: &LeaseToken,
        bound_run: oneshot::Receiver<RunIdentity>,
        mut hints: watch::Receiver<Option<StopHint>>,
    ) {
        let Ok(run) = bound_run.await else { return };
        hints.mark_changed();
        while hints.changed().await.is_ok() {
            let hint = hints.borrow_and_update().clone();
            let Some(hint) = hint.filter(|hint| hint.run == run) else {
                continue;
            };
            let Some(deadline) = self.deadline() else {
                return;
            };
            let stopped = timeout_at(deadline, async {
                // Independent: a stop-hint check has no adjacent commit (step 0.4).
                let mut read = pin!(store.lease_status(&run.session_id, &run.agent_id, token));
                let status = poll_fn(|cx| {
                    lease_read_scope(LeaseReadPurpose::Independent, || read.as_mut().poll(cx))
                }).await;
                if status? == LeaseStatus::Lost {
                    return Ok(true);
                }
                let Some(delivery_id) = hint.delivery_id.as_deref() else {
                    return Ok(false);
                };
                store.has_pending_stop(PendingStop {
                    product_id: &run.product_id,
                    session_id: &run.session_id,
                    agent_id: &run.agent_id,
                    run_id: &run.run_id,
                    delivery_id,
                }).await
            }).await;
            if matches!(stopped, Ok(Ok(true))) {
                self.request_stop(StopReason::LeaseLost);
                return;
            }
            // Held or unavailable leaves the renewal schedule and deadline intact.
        }
    }

    async fn renew(
        &self,
        acquired_at: Instant,
        store: &impl LeaseStore,
        target: &AdvanceTarget<'_>,
        token: &LeaseToken,
        finished: &Notify,
    ) {
        let mut due = acquired_at + RENEW_INTERVAL;
        loop {
            let Some(deadline) = self.deadline() else {
                self.request_stop(StopReason::LeaseLost);
                return;
            };
            tokio::select! {
                biased;
                () = finished.notified() => return,
                () = self.interrupted() => return,
                () = sleep_until(due.min(deadline)) => (),
            }
            let requested_at = Instant::now();
            if requested_at >= deadline {
                self.request_stop(StopReason::LeaseLost);
                return;
            }
            let mut renewal =
                std::pin::pin!(store.renew_lease(target.session_id, target.agent_id, token));
            let receipt = tokio::select! {
                biased;
                () = sleep_until(deadline) => {
                    self.request_stop(StopReason::LeaseLost);
                    // Stop the driver at the safety margin, then join the actual
                    // renewal so it cannot race an explicit release.
                    let _ = renewal.await;
                    return;
                }
                receipt = &mut renewal => receipt,
            };
            match receipt {
                Ok(LeaseStatus::Held { remaining_seconds }) => {
                    *self.deadline.lock().expect("lease clock mutex") =
                        safe_deadline(requested_at, remaining_seconds);
                    // A renewal receipt is an authority sample like a commit's.
                    self.note_dispatch_sample(requested_at, remaining_seconds);
                    due = requested_at + RENEW_INTERVAL;
                }
                Err(
                    StoreError::AtCapacity
                    | StoreError::Retryable(_)
                    | StoreError::CommitUnknown(_)
                    | StoreError::ConnectionLost
                    | StoreError::Backend(_),
                ) => {
                    // An ambiguous renewal may have committed. Only a declared
                    // Held receipt advances the conservative deadline.
                    due = Instant::now() + RETRY_INTERVAL;
                }
                Ok(LeaseStatus::Lost) | Err(_) => {
                    self.request_stop(StopReason::LeaseLost);
                    return;
                }
            }
        }
    }
}

fn safe_deadline(start: Instant, remaining: f64) -> Option<Instant> {
    let remaining = Duration::try_from_secs_f64(remaining).ok()?;
    start.checked_add(remaining.checked_sub(MARGIN)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    // @proves L-03
    #[tokio::test(start_paused = true)]
    async fn dispatch_sample_is_fresh_for_one_second_then_falls_back_without_stopping() {
        let start = Instant::now();
        let control = RunControl::new(start, 30.0, None);
        // The claim grant seeds the first sample.
        assert_eq!(control.usable_dispatch_sample(), Some((start, 30.0)));
        // A newer receipt replaces it.
        control.note_dispatch_sample(start, 12.0);
        assert_eq!(control.usable_dispatch_sample(), Some((start, 12.0)));
        // Past the freshness window the sample no longer stands in for a read.
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(control.usable_dispatch_sample(), None);
        // A fresh sample whose conservative margin is already spent is unusable
        // but is not evidence of loss: the caller falls back to a read.
        let now = Instant::now();
        control.note_dispatch_sample(now, 10.0);
        assert_eq!(control.usable_dispatch_sample(), None);
        assert_eq!(control.reason(), None);
    }

    // @proves L-03
    #[tokio::test(start_paused = true)]
    async fn dispatch_sample_margin_counts_from_the_sample_moment() {
        let start = Instant::now();
        let control = RunControl::new(start, 12.0, None);
        tokio::time::advance(Duration::from_millis(900)).await;
        // 12s declared with a 10s margin: still inside both windows.
        assert_eq!(control.usable_dispatch_sample(), Some((start, 12.0)));
        // A sample taken now whose declared remainder is spent by the margin
        // is unusable; the Run itself is not stopped by an unusable sample.
        control.note_dispatch_sample(Instant::now(), 9.5);
        assert_eq!(control.usable_dispatch_sample(), None);
        assert_eq!(control.reason(), None);
    }

    // @proves L-03
    // The sample a renewal records for `Held { remaining_seconds: 8.0 }`:
    // a remainder inside the 10-second margin leaves the claim no
    // conservative deadline from that moment, and leaves the sample unusable,
    // so a dispatch confirmation before the claim's next check reads rather
    // than standing on it. The renewal loop's own stop on that deadline is
    // driven with a real credential in the execution tests.
    #[tokio::test(start_paused = true)]
    async fn a_held_remainder_inside_the_margin_leaves_no_deadline_and_no_usable_sample() {
        let start = Instant::now();
        let control = RunControl::new(start, 30.0, None);
        assert!(control.usable_dispatch_sample().is_some());
        // What `renew` records for `Held { remaining_seconds: 8.0 }`.
        let renewed_at = Instant::now();
        control.note_dispatch_sample(renewed_at, 8.0);
        assert_eq!(control.usable_dispatch_sample(), None);
        assert_eq!(
            safe_deadline(renewed_at, 8.0),
            None,
            "the renewal leaves no conservative deadline inside the margin"
        );
    }

    // @proves L-03
    #[test]
    fn dispatch_sample_cannot_add_query_time_to_the_remaining_lease() {
        let now = Instant::now();
        let control = RunControl::new(now, 30.0, None);
        assert!(control.check_dispatch_sample(now, 30.0).is_ok());
        let sampled_from = now - Duration::from_secs(3);
        let error = control
            .check_dispatch_sample(sampled_from, 12.0)
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<RunStateError>(),
            Some(&RunStateError::LeaseLost)
        );
        assert_eq!(control.reason(), Some(StopReason::LeaseLost));
    }

    /// Commit receipts feed the dispatch sample through `commit_before`.
    /// Tokio time is paused: a scripted commit's delay is `sleep`, which the
    /// paused clock advances. Nothing here waits on a wall clock.
    mod commit_receipt {
        use std::collections::VecDeque;
        use std::num::{NonZeroU16, NonZeroU64};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use anywhere_engine_store::providers::sqlite::SqliteProvider;
        use anywhere_engine_store::store::{
            CreateSessionWithBackground, CreationBackground, DeliveryCommitStore, LeaseGrant,
            LeaseReadPurpose, LeaseStatus, LeaseStore, LeaseToken, NewSession, PreparedUserMessage,
            ProductSource, ProductStore, ReplayReceipt, RunCommit, RunCommitDelta, RunCommitOutcome,
            RunCommitRow, RunCommitStore, RunRowKind, RunVersion, RunWriteGuard,
            ScheduledAdmissionStore, SessionAdmission, StoreError,
        };
        use serde_json::json;
        use tokio::time::Instant;

        use super::super::RunControl;
        use super::super::super::write::{COMMIT_WINDOW, RunWrites};
        use super::super::super::AdvanceTarget;

        use super::super::pending_fixture_config::pending_config;

        const PRODUCT: ProductSource<'static> = ProductSource {
            product_id: "runtime-dispatch-sample",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };

        struct Script {
            delay: Duration,
            outcome: RunCommitOutcome,
        }

        struct Scripted {
            reads: AtomicUsize,
            scripts: Mutex<VecDeque<Script>>,
            /// The next guarded commit loses its receipt. The confirming read
            /// returns this batch and consumes nothing from `scripts`.
            lost_receipt: Mutex<Option<ReplayReceipt>>,
            confirmations: AtomicUsize,
        }

        impl Scripted {
            fn new(scripts: Vec<Script>) -> Self {
                Self {
                    reads: AtomicUsize::new(0),
                    scripts: Mutex::new(scripts.into()),
                    lost_receipt: Mutex::new(None),
                    confirmations: AtomicUsize::new(0),
                }
            }

            fn reads(&self) -> usize {
                self.reads.load(Ordering::SeqCst)
            }

            fn lose_next_receipt(&self, receipt: ReplayReceipt) {
                *self.lost_receipt.lock().expect("lost receipt") = Some(receipt);
            }

            fn confirmations(&self) -> usize {
                self.confirmations.load(Ordering::SeqCst)
            }
        }

        impl LeaseStore for Scripted {
            async fn acquire_lease(
                &self,
                _session_id: &str,
                _agent_id: &str,
                _holder: &str,
            ) -> Result<Option<LeaseGrant>, StoreError> {
                panic!("acquire_lease is not part of this fixture");
            }

            async fn renew_lease(
                &self,
                _session_id: &str,
                _agent_id: &str,
                _token: &LeaseToken,
            ) -> Result<LeaseStatus, StoreError> {
                panic!("renew_lease is not part of this fixture");
            }

            async fn lease_status(
                &self,
                _session_id: &str,
                _agent_id: &str,
                _token: &LeaseToken,
            ) -> Result<LeaseStatus, StoreError> {
                self.reads.fetch_add(1, Ordering::SeqCst);
                Ok(LeaseStatus::Held { remaining_seconds: 30.0 })
            }

            async fn release_lease(
                &self,
                _session_id: &str,
                _agent_id: &str,
                _token: &LeaseToken,
            ) -> Result<bool, StoreError> {
                panic!("release_lease is not part of this fixture");
            }
        }

        impl DeliveryCommitStore for Scripted {
            async fn commit_run_with_delivery(
                &self,
                _request: RunCommit<'_>,
                _delivery: anywhere_engine_store::store::ToolDelivery<'_>,
                _guard: RunWriteGuard,
            ) -> Result<RunCommitOutcome, StoreError> {
                panic!("delivery commit is not part of this fixture");
            }

            async fn confirm_run_with_delivery(
                &self,
                _request: RunCommit<'_>,
                _delivery: anywhere_engine_store::store::ToolDelivery<'_>,
            ) -> Result<Option<ReplayReceipt>, StoreError> {
                panic!("delivery confirm is not part of this fixture");
            }
        }

        impl RunCommitStore for Scripted {
            async fn commit_run_guarded(
                &self,
                _request: RunCommit<'_>,
                _guard: RunWriteGuard,
            ) -> Result<RunCommitOutcome, StoreError> {
                if self.lost_receipt.lock().expect("lost receipt").is_some() {
                    return Err(StoreError::CommitUnknown(Box::new(std::io::Error::other(
                        "lost commit receipt",
                    ))));
                }
                let script = self
                    .scripts
                    .lock()
                    .expect("script queue")
                    .pop_front()
                    .expect("a scripted commit");
                if !script.delay.is_zero() {
                    tokio::time::sleep(script.delay).await;
                }
                Ok(script.outcome)
            }

            async fn confirm_run_commit(
                &self,
                _request: RunCommit<'_>,
            ) -> Result<Option<ReplayReceipt>, StoreError> {
                let receipt = self.lost_receipt.lock().expect("lost receipt").take();
                let Some(receipt) = receipt else {
                    panic!("confirm_run_commit is not part of this fixture");
                };
                self.confirmations.fetch_add(1, Ordering::SeqCst);
                Ok(Some(receipt))
            }
        }

        fn version(revision: u64, journal_seq: u64) -> RunVersion {
            RunVersion { revision, journal_seq }
        }

        fn committed(remaining: Option<f64>) -> RunCommitOutcome {
            RunCommitOutcome::Committed {
                previous: version(1, 1),
                version: version(2, 2),
                delta: RunCommitDelta {
                    first_seq: NonZeroU64::new(2).unwrap(),
                    occurred_at: 0.0,
                    step: None,
                    messages: Vec::new(),
                    message_coordinates: Vec::new(),
                    completed_tools: Vec::new(),
                    workspaces: None,
                    tool_state: Vec::new(),
                    tool_sources: Vec::new(),
                    context_used: None,
                    context_archive_seq: None,
                    result_delivery_queued: false,
                    session_became_idle: false,
                    process_directory_revision: None,
                    observation: None,
                    active_tool: None,
                },
                lease_remaining_seconds: remaining,
                parent_revision: None,
                product_auth: None,
            }
        }

        fn replay() -> RunCommitOutcome {
            RunCommitOutcome::AlreadyCommitted {
                receipt: ReplayReceipt {
                    version: version(2, 2),
                    first_seq: NonZeroU64::new(2).unwrap(),
                    preceding: Some(NonZeroU64::new(1).unwrap()),
                },
            }
        }

        fn row(kind: RunRowKind) -> RunCommitRow {
            RunCommitRow {
                kind,
                source_key: "sample".into(),
                content: serde_json::Map::new(),
            }
        }

        fn target() -> AdvanceTarget<'static> {
            AdvanceTarget {
                product_id: "p",
                session_id: "s",
                agent_id: "a",
                proposed_run_id: "r",
                holder: "holder",
            }
        }

        /// `LeaseToken` has no public constructor. One real acquisition mints
        /// it; the scripted store never opens that database.
        async fn mint_lease() -> LeaseToken {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("lease.db");
            let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
            store
                .product_put(
                    PRODUCT.product_id,
                    "Fixture",
                    "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n",
                )
                .await
                .unwrap();
            let SessionAdmission::Created(session) = store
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
                panic!("fresh test session");
            };
            let config = json!({
                "model": {"provider": "openai", "name": "model-a", "input_types": ["text/plain"]}
            });
            store
                .submit_pending_message(PreparedUserMessage {
                    product: PRODUCT,
                    session_id: &session,
                    agent_id: "agent",
                    request_id: "send",
                    body: "hello",
                    title: None,
                    config: &pending_config(config.as_object().unwrap()),
                    metadata: None,
                })
                .await
                .unwrap();
            store
                .acquire_lease(&session, "agent", "holder")
                .await
                .unwrap()
                .unwrap()
                .token
        }

        fn claim() -> Arc<RunControl> {
            // 30s declared, 10s margin: a couple of seconds of paused time
            // still leaves the claim's own deadline ahead.
            Arc::new(RunControl::new(Instant::now(), 30.0, None))
        }

        async fn commit(
            store: &Scripted,
            control: &Arc<RunControl>,
            token: &LeaseToken,
            rows: &[RunCommitRow],
        ) -> RunCommitOutcome {
            let target = target();
            let writes = RunWrites::new(store, control, &target, token);
            writes
                .commit_run_guarded(
                    RunCommit {
                        product_id: "p",
                        session_id: "s",
                        agent_id: "a",
                        run_id: "r",
                        lease: token,
                        expected: version(1, 1),
                        rows,
                    },
                    RunWriteGuard::unrestricted(),
                )
                .await
                .unwrap()
        }

        /// `true` when this confirmation read the lease instead of the sample.
        async fn dispatch_read(store: &Scripted, control: &Arc<RunControl>, token: &LeaseToken) -> bool {
            let before = store.reads();
            let target = target();
            let writes = RunWrites::new(store, control, &target, token);
            writes
                .confirm_dispatch_authority(Instant::now() + COMMIT_WINDOW, LeaseReadPurpose::ReceiptCoverable)
                .await
                .unwrap();
            store.reads() > before
        }

        async fn age_claim_grant() {
            // The claim grant is the first sample. Past one second only a
            // commit receipt can cover the next dispatch.
            tokio::time::advance(Duration::from_secs(1)).await;
        }

        // @proves L-03 L-04
        // The database measures the remainder after the request is sent, so
        // both the 1-second freshness and the conservative deadline start then.
        // 900ms inside the commit leaves the sample usable at the receipt;
        // 200ms later the request is 1.1s old and the dispatch must read.
        #[tokio::test(start_paused = true)]
        async fn commit_dispatch_sample_slow_commit_is_stale_two_hundred_millis_after_the_receipt() {
            let token = mint_lease().await;
            let control = claim();
            age_claim_grant().await;
            let store = Scripted::new(vec![Script {
                delay: Duration::from_millis(900),
                outcome: committed(Some(30.0)),
            }]);
            let requested = Instant::now();
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            assert_eq!(requested.elapsed(), Duration::from_millis(900));
            assert!(
                !dispatch_read(&store, &control, &token).await,
                "900ms after the request the receipt is still inside the freshness window"
            );
            tokio::time::advance(Duration::from_millis(200)).await;
            assert_eq!(requested.elapsed(), Duration::from_millis(1100));
            assert!(
                dispatch_read(&store, &control, &token).await,
                "200ms after that receipt the request is older than one second, so dispatch reads"
            );
        }

        // @proves C-02 L-04
        #[tokio::test(start_paused = true)]
        async fn commit_dispatch_sample_replay_clears_the_prior_sample() {
            let token = mint_lease().await;
            let control = claim();
            age_claim_grant().await;
            let store = Scripted::new(vec![
                Script { delay: Duration::ZERO, outcome: committed(Some(30.0)) },
                Script { delay: Duration::ZERO, outcome: replay() },
            ]);
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            assert!(
                dispatch_read(&store, &control, &token).await,
                "an exact replay grants no execution authority, so dispatch reads"
            );
        }

        // @proves L-03 L-04
        // A fresh receipt is already on the claim. The next commit loses its
        // receipt; the confirming read returns that batch as AlreadyCommitted
        // and does not record or clear a dispatch sample. Inside the
        // one-second freshness the earlier receipt still covers dispatch.
        #[tokio::test(start_paused = true)]
        async fn commit_dispatch_sample_lost_receipt_confirmation_keeps_the_fresh_sample() {
            let token = mint_lease().await;
            let control = claim();
            age_claim_grant().await;
            let store = Scripted::new(vec![Script {
                delay: Duration::ZERO,
                outcome: committed(Some(30.0)),
            }]);
            let fresh = commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            assert!(
                matches!(
                    fresh,
                    RunCommitOutcome::Committed {
                        lease_remaining_seconds: Some(_),
                        ..
                    }
                ),
                "the first commit records a fresh execution-authority sample"
            );
            store.lose_next_receipt(ReplayReceipt {
                version: version(2, 2),
                first_seq: NonZeroU64::new(2).unwrap(),
                preceding: Some(NonZeroU64::new(1).unwrap()),
            });
            let confirmed = commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            assert!(
                matches!(confirmed, RunCommitOutcome::AlreadyCommitted { .. }),
                "the confirming read returns the batch without a new dispatch sample"
            );
            assert_eq!(store.confirmations(), 1);
            assert!(
                !dispatch_read(&store, &control, &token).await,
                "inside one second the earlier receipt still covers dispatch, so it does not read"
            );
        }

        // @proves L-04
        #[tokio::test(start_paused = true)]
        async fn commit_dispatch_sample_terminal_batch_clears_the_prior_sample() {
            let token = mint_lease().await;
            let control = claim();
            age_claim_grant().await;
            let store = Scripted::new(vec![
                Script { delay: Duration::ZERO, outcome: committed(Some(30.0)) },
                Script { delay: Duration::ZERO, outcome: committed(Some(30.0)) },
            ]);
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            commit(&store, &control, &token, &[row(RunRowKind::RunEnded)]).await;
            assert!(
                dispatch_read(&store, &control, &token).await,
                "a batch that ends the run leaves no dispatch sample"
            );
        }

        // @proves L-04
        // A fresh commit that verified no execution lease (a block settlement,
        // a free resolve) must not keep an older sample.
        #[tokio::test(start_paused = true)]
        async fn commit_dispatch_sample_missing_remainder_clears_the_prior_sample() {
            let token = mint_lease().await;
            let control = claim();
            age_claim_grant().await;
            let store = Scripted::new(vec![
                Script { delay: Duration::ZERO, outcome: committed(Some(30.0)) },
                Script { delay: Duration::ZERO, outcome: committed(None) },
            ]);
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            assert!(
                dispatch_read(&store, &control, &token).await,
                "a commit receipt without a remainder clears the sample, so dispatch reads"
            );
        }

        // @proves L-03 L-04
        #[tokio::test(start_paused = true)]
        async fn commit_dispatch_sample_fast_commit_covers_the_next_dispatch() {
            let token = mint_lease().await;
            let control = claim();
            age_claim_grant().await;
            let store = Scripted::new(vec![Script {
                delay: Duration::ZERO,
                outcome: committed(Some(30.0)),
            }]);
            commit(&store, &control, &token, &[row(RunRowKind::ToolEnded)]).await;
            assert!(
                !dispatch_read(&store, &control, &token).await,
                "a fast commit's receipt covers dispatch inside the one-second freshness window"
            );
        }
    }
}

#[cfg(test)]
#[path = "../../tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
