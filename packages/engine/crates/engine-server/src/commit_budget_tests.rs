//! Counting Store wrapper for the commit round-trip budget (design step 0.3).
//!
//! The wrapper sits between the production assembly (ObservedStore, delivery
//! pump, inbox observer, CommittedDeviceAuthority) and the real SQLite
//! provider, counting every Store interface call in the categories of the
//! design's budget table. SQLite pools map to the design's categories as:
//! admissions ⇒ write transaction, observations ⇒ read-only transaction,
//! leases ⇒ single read outside a transaction.
// @scenario commit-round-trips@eeae8345df045a26

use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anywhere_engine_core::PortFuture;
use anywhere_engine_runtime::{
    execution::{
        AdvanceOutcome, AdvanceTarget, ResponsesRunModel, RunHints, RunProgressEvent, Terminal,
        advance_with_stop_hints,
    },
    model_http::ResponsesClient,
    model_port::ModelPolicy,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveError, ArchiveExpiryCursor, ArchivePurge, ArchiveSession, ArchiveTarget,
        ArchivedSession, ArchiveStore, NotifyConfigStore, NormalizedImage, PendingCompactionConfig,
        PendingMessagePreflight, ProductAuthSnapshot, ProductRecord, ProductStore,
        RewindCommit, RewindForkError, RewindForkStore, ForkOutcome, RotateExpected, RotateOutcome,
        RunnableCursor, RunnablePage, RunObservationClosure, RunObservationStore,
        RunObservationTarget, ScheduledAdmission, SessionFork, SessionRewind, StopAgent,
        StopOutcome, StopStore, WakeLookup, WakeStore, WithdrawPendingInput, WithdrawPendingOutcome,
        WithdrawStore,
        ai_review::{AiReviewConclusion, AiReviewInput, AiReviewStatus, AiReviewStore, AiReviewTarget},
        background_process::{
            AbandonBackgroundProcesses, BackgroundAbandonment,
            BackgroundProcess as StoredBackgroundProcess, BackgroundProcessConfig,
            BackgroundProcessIdentity, BackgroundProcessKey, BackgroundProcessPage,
            BackgroundProcessSettlement, BackgroundProcessStore, BackgroundSettlementOutcome,
        },
        device_endpoint::{DeviceEndpointStore, IndependentAdmission, EndpointAccess, EndpointAdmission, EndpointError, EndpointRoute},
        process_reads::{
            ProcessDirectoryBatch, ProcessDirectoryRead, ProcessDirectoryResult, ProcessLogSource,
            ProcessReadStore,
        },
        subagent_directory::{ChildResumeSnapshot, DirectoryPage, DirectoryWindow, SubagentDirectoryStore},
        subagent_status::{StatusAccess, StatusError, StatusRead, SubagentStatusStore},
        observe::{
            AgentSnapshot, ContextSnapshot, DebugJournalStore, InputReceiptStatus, JournalPage,
            JournalWindow, ObserveAuthorization, ObserveStore, ObservationWatermark, RevisionFloor,
            SessionHistoryCursor, SessionHistoryRead, SessionObservationTarget, SessionStatusItem,
            SessionTimelinePage, SubagentPage, SubagentPageCursor, Timeline, TimelineChanges,
            TimelineCoordinate, TimelineSelection,
        },
        ApprovalConfig, ApprovalConfigScope, BlockPatrolChange, BlockPatrolCursor, BlockPatrolKind,
        BlockPatrolPage, BlockResolution, BlockRun, BlockingStore, BoundaryIntake,
        BoundaryIntakeOutcome, BoundarySnapshot, ClaimedRun, CompactionOperation, CompactionReceipt,
        CompactionResult, CompactionScope, CompactionStore, ConfigProvenance, ConfigProvenanceScope,
        ConfigProvenanceStore, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCandidate, DeliveryClaim, DeliveryCommitStore,
        DeliveryCursor, DeliveryEffect, DeliveryFault, DeliveryScanBoundary, HookNotice,
        HookNoticeState, InboxWaitStatus, LeaseClaim, LeaseGrant, LeaseReadPurpose, LeaseStatus,
        LeaseStore, LeaseToken, NewSession, OpenRunMode, OpenedRun, PendingStop, PreDefaultContext,
        PreparedUserMessage, ProductSource, QueueSubagentStop, ReplayReceipt, RunClaimStore,
        RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunOpening,
        RunSnapshot, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission,
        SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget, StepIntake,
        StopPartialOutput, StoreError, SubjectSpan, SuspendOutcome, ToolDelivery, WakeTarget,
        child_agent_id_for, current_lease_read_purpose,
        compaction::CompactionInput,
        observe::{
            ObserveError, ObserveTarget,
            docs::{CommittedDocsStore, DocsBatch, ParentRevision},
        },
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Bytes, header::AUTHORIZATION, server::conn::http1, service::service_fn};
use rand::rngs::OsRng;
use rsa::RsaPrivateKey;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    sync::watch,
    task::JoinHandle,
    time::{Duration as TokioDuration, timeout},
};

use crate::{
    bus_publication::Publications,
    committed_docs::CommitCue,
    device_tools::{DeviceAuthority, DevicePrincipal, DeviceTools},
    maintenance::{
        DeliveryWake, ProgressRetirements, background_process::BackgroundProcessWake,
        start_inbox_wait_observer,
    },
    message_bus::{Hint, MessageBus, SharedMessageBus},
    observed_store::ObservedStore,
    pre_compact::PreCompactHttp,
    realtime::LocalObservation,
    recovery::RecoveryBarrier,
    run_live::{ObservationRepair, RunLive},
    scheduler::StopSignal,
    secrets::{MasterKeyring, SecretCodec},
};

// The design's "回执" column (step 1: receipts replace re-reads), tightened
// per interface call from this fixture's "现在" baseline (90/28/47/8/6/3,
// pinned 2026-12-07, 26936e61). The pool mapping is unchanged: every interface
// call takes one pool checkout on SQLite. The workflow connection budget is
// write_tx + read_tx + the advance path's single reads. Pump scan reads and
// live `held_for` reads are counted apart, each on its own ceiling.
//
// Conversion from the design's "回执" column (wire counts per workflow
// session) to this fixture's interface-call budgets:
// - LEASE_READS 8 → 3 (wire 15 → ≤3): the receipt-coverable class goes to
//   zero — pre-dispatch confirmations use the commit receipt's
//   execution-authority sample inside its 1-second freshness window
//   (L-03/L-04); only the independent class (no adjacent commit of this Run
//   to borrow from) keeps reading, within the design's ≤3 allowance. The
//   live writer's `held_for` checks are counted apart (LIVE_LEASE_READS ≤ 12,
//   displayed in the dump): they ride the display channel, not the advance
//   path, and fluctuated 7–10 across runs, which made the combined baseline
//   unstable.
// - READ_TX 47 → 11 (wire read-only tx 10 → ≤1): the fixture has no docs
//   subscription (the scenario's premise). A fresh child commit carries
//   parent_revision on the SQLite receipt, so that announcement does not
//   read it back, and an unwatched pipe is not published (committed_docs
//   is 0). Measured 8 on 2026-12-08: parent_revision 3, resolve_inbox_wait
//   3, inbox_wait_status 1, delivery_faults 1. 11 keeps the same slack of 3
//   the subscribed run used (27 → 30) and is not raised above that 30.
//   The delivery pump's per-round scan reads are counted apart
//   (PUMP_SCAN_READS ≤ 24, displayed in the dump): one scan boundary and
//   one page of due deliveries per round, a round count decided by
//   scheduling rather than by the workflow. The subscribed runs moved
//   16–18; one unsubscribed run measured 19. The ceiling stays 24.
// - CONNECTIONS 90 → 70 (wire 82 → ≤55): write_tx + read_tx + pump_scan +
//   advance-path single reads. Live `held_for` reads are not in this sum.
//   The subscribed measurement was 77–81 under a ceiling of 85. Dropping
//   the subscription removes the 19 committed_docs checkouts; one
//   unsubscribed run measured 63. 70 is 7 above that sample and stays under
//   the previous ceiling of 85.
// - WRITE_TX 28, STEP_BOUNDARY_READS 6, DEVICE_AUTH_READS 3 unchanged: the
//   "回执" column keeps every write transaction (wire 31), the step
//   boundary's multi-purpose read stays (design premise 2), and device
//   authority still reads the Store (product-auth snapshot is empty;
//   measured 2, ceiling 3).
// Measured on the merged commit path: 50 pool checkouts and 18 write
// transactions (the step-1 ceilings were 70 and 28; the temporary ceilings
// before this measurement were 61 and 19). That sum mixed the workflow with
// the delivery pump's scan reads. The pump's count is scheduling-dependent
// and already capped at PUMP_SCAN_READS (24); a single ceiling cannot cover
// that allowance without either pinning one sample (50) or fitting another
// (55) that 33 + 24 still exceeds. Split by source, quiet runs on
// 2026-12-09 measured 33 workflow checkouts every time (write_tx 18,
// read_tx 6, step_boundary 6, device_auth 2, single_other 1, advance-path
// lease reads 0). Pump scans on those runs were 14–22 and stay on their own
// ceiling of 24; they are not part of this 33. The ceiling is that
// measurement.
// Real-workflow baseline (2026-12-11, 20 runs under the real clock). The
// earlier figures were measured on a fixture whose Device answered with the
// wrong request fingerprint (DV-29), so the Engine refused every capability
// receipt and the parent never wrote, the child never read. The workflow now
// completes for real — the parent writes the draft, the child reads its bytes
// and reports, the parent sees the report — and each ceiling below is that
// measured load.
//
// The workspace reminder (CF-19) re-reads the device authority on every call
// and never reuses a principal across calls: the observation cache cannot
// learn of a revocation, so a borrowed principal could publish the previous
// generation's facts. A boundary that has nothing to read (no Local Device
// and no observation of this product on the route) refuses on the cache
// alone and costs no authority read. Measured authority reads: parent 5
// (reminder at 3 boundaries, Write preparation, subagent list), child 5
// (reminder at 2 boundaries, Read preparation, Read dispatch, child
// provenance), parent resume 1 — 11 in all, identical on every run.
//
// - WRITE_TX 21: 20 of 20 runs. The real Write and Read each add their
//   dispatch commit and result commit that the broken fixture never reached.
// - READ_TX 6: 18 of 20 runs measured 5 (parent_revision 3,
//   inbox_wait_status 1, resolve_inbox_wait 1). The other 2 measured 6: the
//   delivery pump read its fault list once more in a round it would not
//   always take, the same scheduling-dependent round count that moves
//   PUMP_SCAN_READS. 6 admits exactly that one read and no more; the former
//   11 was slack for a subscribed run, and this fixture has no subscription.
// - WORKFLOW_CONNECTIONS 45: 18 of 20 runs measured 44 = write_tx 21 +
//   read_tx 5 + step_boundary 6 + device_auth 11 + single_other 1. The
//   advance path's lease-status reads were 0 (`lease_write` 3 is the claim's
//   own write and is already inside write_tx, so it is not added again); the
//   same 2 runs measured 45 through the one extra `delivery_faults` read. The
//   former 35 was the broken fixture's load plus an allowance for two
//   reminder reads that the real load does not make.
// - STEP_BOUNDARY_READS 6, LEASE_READS 3, PUMP_SCAN_READS 24,
//   LIVE_LEASE_READS 12 and PARENT_REVISION_READS 3 are unchanged: each
//   measured at or below its former ceiling on every run (pump_scan 15 in 18
//   runs, 16 and 17 once each; live 6; parent_revision 3).
const BUDGET_WORKFLOW_CONNECTIONS: usize = 45;
const BUDGET_WRITE_TX: usize = 21;
const BUDGET_READ_TX: usize = 6;
const BUDGET_LEASE_READS: usize = 3;
const BUDGET_STEP_BOUNDARY_READS: usize = 6;
const BUDGET_DEVICE_AUTH_READS: usize = 11;
// Separate allowance for the live writer's `held_for` lease reads: they ride
// the display channel (one activation handshake per launch, retried against
// binding races), not the advance path, and fluctuate with that timing.
const BUDGET_LIVE_LEASE_READS: usize = 12;
// Separate allowance for the delivery pump's per-round scan reads (a scan
// boundary, then one page of due deliveries). Their count is the number of
// rounds the fixture's wake nudges happen to start, not a round trip of the
// advance path. Subscribed runs measured 16–18; one unsubscribed run
// measured 19. The ceiling stays 24.
const BUDGET_PUMP_SCAN_READS: usize = 24;
/// `parent_revision` calls that have no commit receipt to borrow: the pump's
/// create delivery (the child) and the combined inbox + wait resolution
/// publication (the parent). Fresh child commits already name their parent.
const PARENT_REVISION_READS: usize = 2;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "budget-product",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "m";
const CHILD_DEF: &str = "bench-review";
const HOLDER: &str = "budget-node";
const WAIT_TIMEOUT: TokioDuration = TokioDuration::from_secs(30);
/// In-process SQLite poll interval. The deadline is one order of magnitude
/// above the previous 2s spin cap; the wait returns as soon as the row exists.
const POLL_INTERVAL: TokioDuration = TokioDuration::from_millis(10);
const POLL_DEADLINE: TokioDuration = TokioDuration::from_secs(20);

/// Interface-call counts in the design's categories. Every counter is an
/// atomic so parallel tasks (advance, pump, observer, live writer, docs
/// publisher) can race their calls in; the session is serialized by facts,
/// not by the clock.
#[derive(Default)]
struct Counters {
    write_tx: AtomicUsize,
    read_tx: AtomicUsize,
    lease_status_coverable: AtomicUsize,
    lease_status_independent: AtomicUsize,
    lease_status_unlabeled: AtomicUsize,
    // The live writer's `held_for` checks ride the display channel, not the
    // advance path; they fluctuate with binding timing (7–10 across runs), so
    // they are counted apart from the advance path's lease reads.
    lease_status_live: AtomicUsize,
    // The delivery pump's per-round scan reads (a scan boundary, then one
    // page of due deliveries). How many rounds run is decided by scheduling,
    // not by the workflow, so they are counted apart from the advance path's
    // read transactions (the same split as the live channel's lease reads).
    pump_scan_reads: AtomicUsize,
    step_boundary: AtomicUsize,
    device_auth: AtomicUsize,
    lease_write: AtomicUsize,
    single_other: AtomicUsize,
    /// `parent_revision` reads. A fresh child commit does not call this: the
    /// SQLite receipt already names the parent. The calls that remain are
    /// paths with no receipt (intake, the pump, a replay).
    parent_revision: AtomicUsize,
    parent_revision_agents: Mutex<Vec<String>>,
    /// Diagnostic split only (not a budget): each write transaction and
    /// device-authority read is tagged with the workflow phase that was
    /// running when it was issued, so the real workload's cost can be read
    /// per phase instead of as one opaque total.
    phase: Mutex<&'static str>,
    write_tx_by_phase: Mutex<Vec<(&'static str, u32)>>,
    device_auth_by_phase: Mutex<Vec<(&'static str, u32)>>,
    /// Diagnostic split only: which Store method issued each authority read.
    device_auth_by_method: Mutex<Vec<(&'static str, u32)>>,
    /// Count each read by method, including the delivery probe.
    read_tx_by_method: Mutex<Vec<(&'static str, u32)>>,
}

impl Counters {
    /// Attribute one counted call to the current workflow phase. The phase
    /// and the log are read and written under their own short locks, never
    /// across an await.
    fn set_phase(&self, phase: &'static str) {
        *self.phase.lock().expect("phase tag") = phase;
    }

    fn tag(phase: &Mutex<&'static str>, log: &Mutex<Vec<(&'static str, u32)>>) {
        let phase = *phase.lock().expect("phase tag");
        Self::tag_named(phase, log);
    }

    fn tag_named(name: &'static str, log: &Mutex<Vec<(&'static str, u32)>>) {
        let mut log = log.lock().expect("phase log");
        match log.iter_mut().find(|(existing, _)| *existing == name) {
            Some((_, count)) => *count += 1,
            None => log.push((name, 1)),
        }
    }

    fn bump(field: &AtomicUsize) {
        field.fetch_add(1, Ordering::Relaxed);
    }

    /// Advance-path lease reads only: the live channel's `held_for` checks are
    /// excluded here and asserted separately against LIVE_LEASE_READS.
    fn lease_reads(&self) -> usize {
        self.coverable_lease_reads() + self.independent_lease_reads() + self.unlabeled_lease_reads()
    }

    fn coverable_lease_reads(&self) -> usize {
        self.lease_status_coverable.load(Ordering::Relaxed)
    }

    fn independent_lease_reads(&self) -> usize {
        self.lease_status_independent.load(Ordering::Relaxed)
    }

    fn unlabeled_lease_reads(&self) -> usize {
        self.lease_status_unlabeled.load(Ordering::Relaxed)
    }

    fn parent_revision_reads(&self) -> usize {
        self.parent_revision.load(Ordering::Relaxed)
    }

    fn live_lease_reads(&self) -> usize {
        self.lease_status_live.load(Ordering::Relaxed)
    }

    /// Read transactions of the advance path only: the delivery pump's scan
    /// rounds are counted apart here and asserted separately against
    /// PUMP_SCAN_READS.
    fn read_tx(&self) -> usize {
        self.read_tx.load(Ordering::Relaxed)
    }

    fn pump_scan_reads(&self) -> usize {
        self.pump_scan_reads.load(Ordering::Relaxed)
    }

    fn single_reads(&self) -> usize {
        self.lease_reads()
            + self.step_boundary.load(Ordering::Relaxed)
            + self.device_auth.load(Ordering::Relaxed)
            + self.single_other.load(Ordering::Relaxed)
    }

    fn connections(&self) -> usize {
        self.write_tx.load(Ordering::Relaxed)
            + self.read_tx.load(Ordering::Relaxed)
            + self.pump_scan_reads.load(Ordering::Relaxed)
            + self.single_reads()
    }

    /// Pool checkouts that belong to the workflow. Pump scan reads are a
    /// separate source (see `pump_scan_reads`) and are not included.
    fn workflow_connections(&self) -> usize {
        self.connections() - self.pump_scan_reads()
    }

    fn write_tx(&self) -> usize {
        self.write_tx.load(Ordering::Relaxed)
    }

    fn step_boundary(&self) -> usize {
        self.step_boundary.load(Ordering::Relaxed)
    }

    fn device_auth(&self) -> usize {
        self.device_auth.load(Ordering::Relaxed)
    }

    fn dump(&self) -> String {
        format!(
            "write_tx={} read_tx={} pump_scan={} parent_revision={}[{}] lease(可回执覆盖={} 独立={} 未标记={} live={}) step_boundary={} device_auth={} lease_write={} single_other={} workflow_connections={} connections={}",
            self.write_tx.load(Ordering::Relaxed),
            self.read_tx.load(Ordering::Relaxed),
            self.pump_scan_reads.load(Ordering::Relaxed),
            self.parent_revision.load(Ordering::Relaxed),
            self.parent_revision_agents.lock().expect("parent revision log").join(","),
            self.lease_status_coverable.load(Ordering::Relaxed),
            self.lease_status_independent.load(Ordering::Relaxed),
            self.lease_status_unlabeled.load(Ordering::Relaxed),
            self.lease_status_live.load(Ordering::Relaxed),
            self.step_boundary.load(Ordering::Relaxed),
            self.device_auth.load(Ordering::Relaxed),
            self.lease_write.load(Ordering::Relaxed),
            self.single_other.load(Ordering::Relaxed),
            self.workflow_connections(),
            self.connections(),
        ) + &format!(" write_tx_by_phase={} device_auth_by_phase={} device_auth_by_method={} read_tx_by_method={}", Self::phases(&self.write_tx_by_phase), Self::phases(&self.device_auth_by_phase), Self::phases(&self.device_auth_by_method), Self::phases(&self.read_tx_by_method))
    }

    fn phases(log: &Mutex<Vec<(&'static str, u32)>>) -> String {
        log.lock().expect("phase log").iter().map(|(phase, count)| format!("{phase}:{count}")).collect::<Vec<_>>().join(",")
    }
}

/// The counting Store. It implements exactly the ports the workflow assembly
/// uses, forwarding to the provider and classifying one interface call per
/// forwarded method. Trait defaults that forward (e.g. `intake_step` →
/// `intake_step_guarded`) are left to the wrapper's own leaf override, so a
/// logical operation counts once.
#[derive(Clone)]
struct CountingStore {
    inner: SqliteProvider,
    counters: Arc<Counters>,
    /// Set on the clone handed to the live writer: its `lease_status` reads
    /// are the display channel's `held_for` checks, counted under
    /// `lease_status_live` instead of the advance-path purpose labels. Every
    /// other port is classified the same either way.
    live: bool,
}

impl CountingStore {
    /// Record one write transaction against the phase the workflow is in.
    fn count_write_tx(&self) {
        Counters::bump(&self.counters.write_tx);
        Counters::tag(&self.counters.phase, &self.counters.write_tx_by_phase);
    }

    /// Record one read transaction against the Store method that issued it.
    #[track_caller]
    fn count_read_tx(&self, method: &'static str) {
        Counters::bump(&self.counters.read_tx);
        Counters::tag_named(method, &self.counters.read_tx_by_method);
    }

    /// Record one device-authority read against the phase the workflow is in
    /// and the Store method that issued it.
    fn count_device_auth(&self, method: &'static str) {
        Counters::bump(&self.counters.device_auth);
        Counters::tag(&self.counters.phase, &self.counters.device_auth_by_phase);
        Counters::tag_named(method, &self.counters.device_auth_by_method);
    }

    fn new(inner: SqliteProvider) -> Self {
        Self { inner, counters: Arc::new(Counters::default()), live: false }
    }

    fn counters(&self) -> &Arc<Counters> {
        &self.counters
    }

    /// The clone the live writer uses. `RunLive` reads `lease_status` only
    /// from `held_for`, so flagging the whole clone is exact.
    fn for_live(&self) -> Self {
        Self { live: true, ..self.clone() }
    }
}

impl LeaseStore for CountingStore {
    async fn acquire_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        Counters::bump(&self.counters.lease_write);
        self.inner.acquire_lease(session_id, agent_id, holder).await
    }

    async fn renew_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        Counters::bump(&self.counters.lease_write);
        self.inner.renew_lease(session_id, agent_id, token).await
    }

    async fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        if self.live {
            Counters::bump(&self.counters.lease_status_live);
        } else {
            match current_lease_read_purpose() {
                Some(LeaseReadPurpose::ReceiptCoverable) => {
                    Counters::bump(&self.counters.lease_status_coverable)
                }
                Some(LeaseReadPurpose::Independent) => {
                    Counters::bump(&self.counters.lease_status_independent)
                }
                None => Counters::bump(&self.counters.lease_status_unlabeled),
            }
        }
        self.inner.lease_status(session_id, agent_id, token).await
    }

    async fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        Counters::bump(&self.counters.single_other);
        self.inner.has_pending_stop(hint).await
    }

    async fn release_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        Counters::bump(&self.counters.lease_write);
        self.inner.release_lease(session_id, agent_id, token).await
    }
}

impl RunClaimStore for CountingStore {
    async fn claim_lease(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<LeaseClaim, StoreError> {
        Counters::bump(&self.counters.lease_write);
        self.inner.claim_lease(product_id, session_id, agent_id, holder).await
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
        // The SQLite provider takes the trait default: one claim (single
        // checkout) plus one open (write transaction). Count both here so the
        // pair costs exactly once.
        Counters::bump(&self.counters.lease_write);
        self.count_write_tx();
        self.inner
            .claim_run_with_boundary(
                product_id,
                session_id,
                agent_id,
                proposed_run_id,
                holder,
                prepare_boundary,
                guard,
            )
            .await
    }
}

impl RunIntakeStore for CountingStore {
    async fn open_run_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<Option<OpenedRun>, StoreError> {
        self.count_write_tx();
        self.inner.open_run_guarded(session_id, agent_id, proposed_run_id, token, guard).await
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
        self.count_write_tx();
        self.inner.open_run_in_mode(session_id, agent_id, run_id, token, mode, guard).await
    }

    async fn intake_step_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        // The design's "步边界版本单读": MySQL serves this from one probe
        // statement. SQLite takes a write transaction for the same logical
        // read; it is counted in its own budget line, not in write_tx.
        Counters::bump(&self.counters.step_boundary);
        self.inner.intake_step_guarded(session_id, agent_id, run_id, token, guard).await
    }

    async fn read_subject_span(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        known: u64,
    ) -> Result<SubjectSpan, StoreError> {
        self.count_read_tx("read_subject_span");
        self.inner.read_subject_span(product_id, session_id, agent_id, run_id, token, known).await
    }

    async fn peek_step_boundary(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
    ) -> Result<BoundarySnapshot, StoreError> {
        self.count_read_tx("peek_step_boundary");
        self.inner.peek_step_boundary(session_id, agent_id, run_id, token, step).await
    }

    async fn peek_step_boundary_with_states(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        hook_states: Option<BTreeMap<String, Map<String, Value>>>,
    ) -> Result<BoundarySnapshot, StoreError> {
        self.count_read_tx("peek_step_boundary_with_states");
        self.inner.peek_step_boundary_with_states(session_id, agent_id, run_id, token, step, hook_states).await
    }

    async fn intake_frozen_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        intake: BoundaryIntake,
        guard: RunWriteGuard,
    ) -> Result<BoundaryIntakeOutcome, StoreError> {
        self.count_write_tx();
        self.inner.intake_frozen_step(session_id, agent_id, run_id, token, step, intake, guard).await
    }

    async fn hook_notice_state(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<HookNoticeState, StoreError> {
        self.count_read_tx("hook_notice_state");
        self.inner.hook_notice_state(session_id, agent_id, run_id, token).await
    }

    async fn write_hook_notice_with_state(
        &self,
        session_id: &str,
        agent_id: &str,
        notice: &HookNotice<'_>,
        token: &LeaseToken,
        rows: &[RunCommitRow],
    ) -> Result<(bool, Option<RunCommitOutcome>), StoreError> {
        self.count_write_tx();
        self.inner.write_hook_notice_with_state(session_id, agent_id, notice, token, rows).await
    }

    async fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        self.count_read_tx("read_run_snapshot");
        self.inner.read_run_snapshot(session_id, agent_id, run_id, token).await
    }
}

impl RunCommitStore for CountingStore {
    async fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.count_write_tx();
        self.inner.commit_run_guarded(request, guard).await
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.count_write_tx();
        self.inner.commit_run_releasing_lease_guarded(request, guard).await
    }

    async fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.count_read_tx("confirm_run_releasing_lease");
        self.inner.confirm_run_releasing_lease(request).await
    }

    async fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.count_read_tx("confirm_run_commit");
        self.inner.confirm_run_commit(request).await
    }

    async fn confirm_terminal_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.count_read_tx("confirm_terminal_commit");
        self.inner.confirm_terminal_commit(request).await
    }
}

impl DeliveryCommitStore for CountingStore {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.count_write_tx();
        self.inner.commit_run_with_delivery(request, delivery, guard).await
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.count_read_tx("confirm_run_with_delivery");
        self.inner.confirm_run_with_delivery(request, delivery).await
    }
}

impl BlockingStore for CountingStore {
    async fn respond_to_session_block(
        &self,
        target: SessionBlockTarget<'_>,
        answer: SessionBlockAnswer,
    ) -> Result<SessionBlockResolution, StoreError> {
        self.count_write_tx();
        self.inner.respond_to_session_block(target, answer).await
    }

    async fn approval_config(
        &self,
        scope: ApprovalConfigScope<'_>,
    ) -> Result<ApprovalConfig, StoreError> {
        self.count_read_tx("approval_config");
        self.inner.approval_config(scope).await
    }

    async fn inbox_wait_status(&self, run: BlockRun<'_>) -> Result<InboxWaitStatus, StoreError> {
        self.count_read_tx("inbox_wait_status");
        self.inner.inbox_wait_status(run).await
    }

    async fn has_inbox_yield_input(&self, run: BlockRun<'_>) -> Result<bool, StoreError> {
        self.count_read_tx("has_inbox_yield_input");
        self.inner.has_inbox_yield_input(run).await
    }

    async fn approve(
        &self,
        target: anywhere_engine_store::store::BlockTarget<'_>,
        answer: anywhere_engine_store::store::ApprovalAnswer,
    ) -> Result<BlockResolution, StoreError> {
        self.count_write_tx();
        self.inner.approve(target, answer).await
    }

    async fn resolve(
        &self,
        target: anywhere_engine_store::store::BlockTarget<'_>,
        answer: anywhere_engine_store::store::WaitAnswer,
    ) -> Result<BlockResolution, StoreError> {
        self.count_write_tx();
        self.inner.resolve(target, answer).await
    }

    async fn resolve_inbox_wait(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<BlockPatrolChange>, StoreError> {
        // One logical call: the provider probes with a read-only transaction
        // and, on a hit, applies in a write transaction. MySQL reports the
        // same shape per the probe; the write half stays inside the same
        // budget line as every other observer application.
        self.count_read_tx("resolve_inbox_wait");
        self.inner.resolve_inbox_wait(product_id, session_id, agent_id).await
    }

    async fn block_clock(&self) -> Result<f64, StoreError> {
        Counters::bump(&self.counters.single_other);
        self.inner.block_clock().await
    }

    async fn suspend_run_guarded(
        &self,
        run: BlockRun<'_>,
        guard: RunWriteGuard,
    ) -> Result<SuspendOutcome, StoreError> {
        self.count_write_tx();
        self.inner.suspend_run_guarded(run, guard).await
    }

    async fn patrol_blocks(
        &self,
        kind: BlockPatrolKind,
        limit: usize,
        after: Option<&BlockPatrolCursor>,
    ) -> Result<BlockPatrolPage, StoreError> {
        self.count_write_tx();
        self.inner.patrol_blocks(kind, limit, after).await
    }
}

impl CompactionStore for CountingStore {
    fn compaction_summary_dispatched(&self, scope: CompactionScope<'_>, operation_id: &str) {
        self.inner.compaction_summary_dispatched(scope, operation_id);
    }

    async fn read_compaction_archives(
        &self, product_id: &str, session_id: &str, agent_id: &str, run_id: &str, limit: usize,
    ) -> Result<anywhere_engine_store::store::compaction::CompactionArchiveDirectory, StoreError> {
        self.inner.read_compaction_archives(product_id, session_id, agent_id, run_id, limit).await
    }

    async fn read_compaction_input(
        &self,
        scope: CompactionScope<'_>,
        intent_through: u64,
    ) -> Result<CompactionInput, StoreError> {
        self.count_read_tx("read_compaction_input");
        self.inner.read_compaction_input(scope, intent_through).await
    }

    async fn begin_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        guard: RunWriteGuard,
    ) -> Result<(), StoreError> {
        self.count_write_tx();
        self.inner.begin_compaction(scope, operation, guard).await
    }

    async fn confirm_compaction_started(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> Result<bool, StoreError> {
        self.count_read_tx("confirm_compaction_started");
        self.inner.confirm_compaction_started(scope, operation).await
    }

    async fn commit_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
        guard: RunWriteGuard,
    ) -> Result<CompactionReceipt, StoreError> {
        self.count_write_tx();
        self.inner.commit_compaction(scope, operation, result, guard).await
    }

    async fn confirm_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
    ) -> Result<Option<RunVersion>, StoreError> {
        self.count_read_tx("confirm_compaction");
        self.inner.confirm_compaction(scope, operation, result).await
    }

    async fn intake_compaction(
        &self,
        scope: CompactionScope<'_>,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        self.count_write_tx();
        self.inner.intake_compaction(scope, guard).await
    }
}

impl ConfigProvenanceStore for CountingStore {
    async fn config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.count_device_auth("config_provenance");
        self.inner.config_provenance(scope).await
    }

    async fn dispatch_config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.count_device_auth("dispatch_config_provenance");
        self.inner.dispatch_config_provenance(scope, token).await
    }

    async fn child_config_provenance(
        &self,
        scope: anywhere_engine_store::store::ChildDispatchScope<'_>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.count_device_auth("child_config_provenance");
        self.inner.child_config_provenance(scope).await
    }

    async fn dispatch_child_config_provenance(
        &self,
        scope: anywhere_engine_store::store::ChildDispatchScope<'_>,
        token: &LeaseToken,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.count_device_auth("dispatch_child_config_provenance");
        self.inner.dispatch_child_config_provenance(scope, token).await
    }

    async fn approval_dispatch_current(
        &self,
        scope: anywhere_engine_store::store::ApprovalDispatchScope<'_>,
        source: &ConfigProvenance,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.count_device_auth("approval_dispatch_current");
        self.inner.approval_dispatch_current(scope, source, token).await
    }
}

impl CrossAgentDeliveryStore for CountingStore {
    async fn enqueue_subagent_stop(
        &self,
        request: QueueSubagentStop<'_>,
    ) -> Result<Option<String>, StoreError> {
        self.count_write_tx();
        self.inner.enqueue_subagent_stop(request).await
    }

    async fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
        Counters::bump(&self.counters.pump_scan_reads);
        self.inner.delivery_scan_boundary().await
    }

    async fn due_deliveries(
        &self,
        boundary: DeliveryScanBoundary,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> Result<Vec<DeliveryCandidate>, StoreError> {
        Counters::bump(&self.counters.pump_scan_reads);
        self.inner.due_deliveries(boundary, after, limit).await
    }

    async fn claim_delivery(&self, delivery_id: &str) -> Result<Option<DeliveryClaim>, StoreError> {
        self.count_write_tx();
        self.inner.claim_delivery(delivery_id).await
    }

    async fn claim_delivery_candidate(
        &self,
        candidate: &DeliveryCandidate,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        self.count_write_tx();
        self.inner.claim_delivery_candidate(candidate).await
    }

    async fn apply_delivery_with_partial(
        &self,
        claim: &DeliveryClaim,
        holder: &str,
        partial: Option<&StopPartialOutput>,
    ) -> Result<DeliveryEffect, StoreError> {
        self.count_write_tx();
        self.inner.apply_delivery_with_partial(claim, holder, partial).await
    }

    async fn retry_delivery(&self, claim: &DeliveryClaim) -> Result<bool, StoreError> {
        self.count_write_tx();
        self.inner.retry_delivery(claim).await
    }

    async fn delivery_faults(&self, limit: usize) -> Result<Vec<DeliveryFault>, StoreError> {
        self.count_read_tx("delivery_faults");
        self.inner.delivery_faults(limit).await
    }

    async fn has_waitable_delivery(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<bool, StoreError> {
        self.count_read_tx("has_waitable_delivery");
        self.inner.has_waitable_delivery(session_id, agent_id).await
    }
}

impl CommittedDocsStore for CountingStore {
    async fn committed_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        from_rev: i64,
        min_committed_rev: i64,
    ) -> Result<DocsBatch, ObserveError> {
        self.count_read_tx("committed_docs");
        self.inner.committed_docs(product_id, target, from_rev, min_committed_rev).await
    }

    async fn parent_revision(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<ParentRevision>, StoreError> {
        self.count_read_tx("parent_revision");
        Counters::bump(&self.counters.parent_revision);
        self.counters
            .parent_revision_agents
            .lock()
            .expect("parent revision log")
            .push(agent_id.to_owned());
        self.inner.parent_revision(product_id, session_id, agent_id).await
    }
}

impl CreateSessionWithBackground for CountingStore {
    async fn create_session_current(
        &self,
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> Result<SessionAdmission, StoreError> {
        self.count_write_tx();
        self.inner.create_session_current(request, background).await
    }
}


// --- The remaining EngineStore ports. None of them is on the workflow path;
// each forwards with the counter of the pool its SQLite implementation uses,
// so an unexpected call shows up in exactly the right budget line instead of
// passing silently.

macro_rules! counting_forward {
    // `write_tx_phase` is the write-transaction counter with the workflow
    // phase tag; every other field is a plain atomic bump.
    ($this:ident, write_tx_phase, $call:expr) => {{
        $this.count_write_tx();
        $call.await
    }};
    ($this:ident, $field:ident, $call:expr) => {{
        Counters::bump(&$this.counters.$field);
        $call.await
    }};
}

impl ProductStore for CountingStore {
    async fn product_auth_snapshot(
        &self,
        product_id: &str,
    ) -> Result<Option<ProductAuthSnapshot>, StoreError> {
        counting_forward!(self, read_tx, self.inner.product_auth_snapshot(product_id))
    }

    async fn product_get(&self, product_id: &str) -> Result<Option<ProductRecord>, StoreError> {
        counting_forward!(self, read_tx, self.inner.product_get(product_id))
    }

    async fn product_put(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> Result<ProductRecord, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.product_put(product_id, name, public_key_pem))
    }

    async fn product_register_local(
        &self,
        product_id: &str,
        request_id: &str,
        public_key_pem: &str,
    ) -> Result<ProductRecord, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.product_register_local(product_id, request_id, public_key_pem))
    }

    async fn product_rotate_cas(
        &self,
        principal: ProductSource<'_>,
        expected: RotateExpected,
        request_id: &str,
        public_key_pem: &str,
    ) -> Result<RotateOutcome, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.product_rotate_cas(principal, expected, request_id, public_key_pem))
    }
}

impl NotifyConfigStore for CountingStore {
    async fn notify_session_config(
        &self,
        product_id: &str,
        session_id: &str,
    ) -> Result<Option<Map<String, Value>>, StoreError> {
        counting_forward!(self, read_tx, self.inner.notify_session_config(product_id, session_id))
    }
}

impl ArchiveStore for CountingStore {
    async fn archive_current(
        &self,
        request: ArchiveSession<'_>,
        request_id: &str,
    ) -> Result<ArchivedSession, ArchiveError> {
        counting_forward!(self, write_tx_phase, self.inner.archive_current(request, request_id))
    }

    async fn restore_current(
        &self,
        target: ArchiveTarget<'_>,
        request_id: &str,
    ) -> Result<Vec<String>, ArchiveError> {
        counting_forward!(self, write_tx_phase, self.inner.restore_current(target, request_id))
    }

    async fn delete_current(
        &self,
        target: ArchiveTarget<'_>,
        allow_delete: bool,
    ) -> Result<Vec<String>, ArchiveError> {
        counting_forward!(self, write_tx_phase, self.inner.delete_current(target, allow_delete))
    }

    async fn purge_expired_archives(
        &self,
        after: Option<&ArchiveExpiryCursor>,
    ) -> Result<ArchivePurge, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.purge_expired_archives(after))
    }

    async fn reclaim_storage(&self) -> Result<(u32, u32), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.reclaim_storage())
    }
}

impl BackgroundProcessStore for CountingStore {
    async fn background_process(
        &self,
        key: &BackgroundProcessKey,
    ) -> Result<Option<StoredBackgroundProcess>, StoreError> {
        counting_forward!(self, read_tx, self.inner.background_process(key))
    }

    async fn background_process_config(
        &self,
        expected: &BackgroundProcessIdentity,
    ) -> Result<Option<BackgroundProcessConfig>, StoreError> {
        counting_forward!(self, read_tx, self.inner.background_process_config(expected))
    }

    async fn background_processes(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        limit: usize,
        after_process_id: Option<&str>,
    ) -> Result<BackgroundProcessPage, StoreError> {
        counting_forward!(
            self, read_tx,
            (self.inner.background_processes(product_id, session_id, agent_id, limit, after_process_id))
        )
    }

    async fn background_process_page(
        &self,
        limit: usize,
        after: Option<&BackgroundProcessKey>,
    ) -> Result<BackgroundProcessPage, StoreError> {
        counting_forward!(self, read_tx, self.inner.background_process_page(limit, after))
    }

    async fn abandon_background_processes(
        &self,
        request: AbandonBackgroundProcesses<'_>,
    ) -> Result<BackgroundAbandonment, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.abandon_background_processes(request))
    }

    async fn abandon_background_process_exact(
        &self,
        expected: &BackgroundProcessIdentity,
        lease: &LeaseToken,
    ) -> Result<BackgroundAbandonment, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.abandon_background_process_exact(expected, lease))
    }

    async fn settle_background_process(
        &self,
        settlement: BackgroundProcessSettlement,
        guard: RunWriteGuard,
    ) -> Result<BackgroundSettlementOutcome, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.settle_background_process(settlement, guard))
    }
}

impl DeviceEndpointStore for CountingStore {
    async fn endpoint_admit(
        &self,
        admission: EndpointAdmission,
    ) -> Result<EndpointRoute, EndpointError> {
        counting_forward!(self, write_tx_phase, self.inner.endpoint_admit(admission))
    }

    async fn endpoint_admit_independent(&self, admission: IndependentAdmission) -> Result<EndpointRoute, EndpointError> {
        counting_forward!(self, write_tx_phase, self.inner.endpoint_admit_independent(admission))
    }

    async fn endpoint_lookup(
        &self,
        endpoint: &str,
        product_id: &str,
        access: EndpointAccess,
    ) -> Result<Option<EndpointRoute>, StoreError> {
        counting_forward!(self, read_tx, self.inner.endpoint_lookup(endpoint, product_id, access))
    }

    async fn endpoint_renew(&self, endpoint: &str, connection_id: &str) -> Result<bool, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.endpoint_renew(endpoint, connection_id))
    }

    async fn endpoint_release(&self, endpoint: &str, connection_id: &str) -> Result<(), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.endpoint_release(endpoint, connection_id))
    }

    async fn endpoint_cleanup(&self) -> Result<u64, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.endpoint_cleanup())
    }
}

impl StopStore for CountingStore {
    async fn stop_agent_with_partial(
        &self,
        request: StopAgent<'_>,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.stop_agent_with_partial(request, partial))
    }

    async fn stop_run_with_partial(
        &self,
        request: StopAgent<'_>,
        run_id: &str,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.stop_run_with_partial(request, run_id, partial))
    }
}

impl WakeStore for CountingStore {
    async fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<WakeTarget>, StoreError> {
        counting_forward!(self, single_other, self.inner.wake_target(session_id, agent_id))
    }

    async fn wake_targets(&self, targets: &[WakeLookup<'_>]) -> Result<Vec<WakeTarget>, StoreError> {
        counting_forward!(self, single_other, self.inner.wake_targets(targets))
    }

    async fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> Result<RunnablePage, StoreError> {
        counting_forward!(self, single_other, self.inner.runnable_page(limit, after))
    }

    async fn runnable_agents(&self, limit: usize) -> Result<Vec<WakeTarget>, StoreError> {
        counting_forward!(self, single_other, self.inner.runnable_agents(limit))
    }
}

impl WithdrawStore for CountingStore {
    async fn withdraw_pending_input(
        &self,
        request: WithdrawPendingInput<'_>,
    ) -> Result<WithdrawPendingOutcome, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.withdraw_pending_input(request))
    }
}

impl RunObservationStore for CountingStore {
    async fn run_observation_closure(
        &self,
        target: RunObservationTarget<'_>,
    ) -> Result<Option<RunObservationClosure>, StoreError> {
        counting_forward!(self, read_tx, self.inner.run_observation_closure(target))
    }
}

impl RewindForkStore for CountingStore {
    async fn rewind_session(&self, request: SessionRewind<'_>) -> Result<RewindCommit, RewindForkError> {
        counting_forward!(self, write_tx_phase, self.inner.rewind_session(request))
    }

    async fn fork_session(&self, request: SessionFork<'_>) -> Result<ForkOutcome, RewindForkError> {
        counting_forward!(self, write_tx_phase, self.inner.fork_session(request))
    }
}

impl AiReviewStore for CountingStore {
    async fn read_ai_review(&self, target: &AiReviewTarget) -> Result<Option<AiReviewInput>, StoreError> {
        counting_forward!(self, read_tx, self.inner.read_ai_review(target))
    }

    async fn ai_review_status(
        &self,
        target: &AiReviewTarget,
        provenance: &ConfigProvenance,
    ) -> Result<AiReviewStatus, StoreError> {
        counting_forward!(self, read_tx, self.inner.ai_review_status(target, provenance))
    }

    async fn finish_ai_review(
        &self,
        target: &AiReviewTarget,
        conclusion: AiReviewConclusion,
    ) -> Result<BlockResolution, StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.finish_ai_review(target, conclusion))
    }
}

impl SubagentDirectoryStore for CountingStore {
    async fn child_resume_snapshot(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        child: &str,
    ) -> Result<ChildResumeSnapshot, StoreError> {
        counting_forward!(self, read_tx, self.inner.child_resume_snapshot(caller, token, child))
    }

    async fn subagent_directory(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        window: DirectoryWindow,
    ) -> Result<DirectoryPage, StoreError> {
        counting_forward!(self, read_tx, self.inner.subagent_directory(caller, token, window))
    }
}

impl SubagentStatusStore for CountingStore {
    async fn subagent_status(
        &self,
        caller: ConfigProvenanceScope<'_>,
        child: &str,
        access: StatusAccess,
    ) -> Result<StatusRead, StatusError> {
        counting_forward!(self, read_tx, self.inner.subagent_status(caller, child, access))
    }
}

impl ProcessReadStore for CountingStore {
    async fn process_directory(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
        read: ProcessDirectoryRead,
    ) -> Result<ProcessDirectoryResult, ObserveError> {
        counting_forward!(self, read_tx, self.inner.process_directory(auth, session_id, read))
    }

    async fn process_directory_batch(
        &self,
        product_id: &str,
        session_id: &str,
        revision: i64,
    ) -> Result<Option<ProcessDirectoryBatch>, StoreError> {
        counting_forward!(self, read_tx, self.inner.process_directory_batch(product_id, session_id, revision))
    }

    async fn process_log_source(
        &self,
        auth: ObserveAuthorization<'_>,
        key: &BackgroundProcessKey,
        call_id: Option<&str>,
    ) -> Result<Option<ProcessLogSource>, ObserveError> {
        counting_forward!(self, read_tx, self.inner.process_log_source(auth, key, call_id))
    }
}

impl ObserveStore for CountingStore {
    async fn session_subagents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        after: Option<SubagentPageCursor>,
    ) -> Result<Option<SubagentPage>, ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_subagents(product, session_id, limit, after))
    }

    async fn session_input_status(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> Result<InputReceiptStatus, ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_input_status(product, session_id, request_id))
    }

    async fn session_observation_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_observation_watermark(auth, target))
    }

    async fn session_observation_history(
        &self,
        product: ProductSource<'_>,
        target: SessionObservationTarget<'_>,
        limit: usize,
        expand_recent: usize,
        before: Option<SessionHistoryCursor<'_>>,
    ) -> Result<SessionHistoryRead, ObserveError> {
        counting_forward!(
            self, read_tx,
            (self.inner.session_observation_history(product, target, limit, expand_recent, before))
        )
    }

    async fn session_observation_run(
        &self,
        product: ProductSource<'_>,
        target: SessionObservationTarget<'_>,
        run_id: &str,
    ) -> Result<Timeline, ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_observation_run(product, target, run_id))
    }

    async fn session_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_watermark(auth, session_id))
    }

    async fn session_timeline(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        before: Option<Option<TimelineCoordinate>>,
    ) -> Result<SessionTimelinePage, ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_timeline(product, session_id, limit, before))
    }

    async fn session_status_read(
        &self,
        product: ProductSource<'_>,
        session_ids: &[String],
    ) -> Result<Vec<SessionStatusItem>, ObserveError> {
        counting_forward!(self, read_tx, self.inner.session_status_read(product, session_ids))
    }

    async fn agents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
    ) -> Result<Vec<AgentSnapshot>, ObserveError> {
        counting_forward!(self, read_tx, self.inner.agents(product, session_id))
    }

    async fn timeline(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        selection: TimelineSelection<'_>,
    ) -> Result<Timeline, ObserveError> {
        counting_forward!(self, read_tx, self.inner.timeline(product, target, selection))
    }

    async fn context(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ContextSnapshot, ObserveError> {
        counting_forward!(self, read_tx, self.inner.context(product, target))
    }

    async fn context_with_wire(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ContextSnapshot, ObserveError> {
        counting_forward!(self, read_tx, self.inner.context_with_wire(product, target))
    }

    async fn observation_watermark_with_reset(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ObservationWatermark, ObserveError> {
        counting_forward!(self, read_tx, self.inner.observation_watermark_with_reset(auth, target))
    }

    async fn timeline_changes(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
        floor: Option<RevisionFloor>,
    ) -> Result<TimelineChanges, ObserveError> {
        counting_forward!(self, read_tx, self.inner.timeline_changes(auth, target, floor))
    }
}

impl DebugJournalStore for CountingStore {
    async fn journal(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        window: JournalWindow,
    ) -> Result<JournalPage, ObserveError> {
        counting_forward!(self, read_tx, self.inner.journal(product, target, window))
    }
}

impl ScheduledAdmissionStore for CountingStore {
    async fn pending_message_preflight(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> Result<PendingMessagePreflight, StoreError> {
        counting_forward!(self, read_tx, self.inner.pending_message_preflight(product, session_id, request_id))
    }

    async fn admit_scheduled_user_message(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
        pre_default_context: Option<PreDefaultContext>,
        compaction: Option<bool>,
    ) -> Result<ScheduledAdmission, StoreError> {
        counting_forward!(
            self, write_tx,
            (self.inner.admit_scheduled_user_message(request, images, pre_default_context, compaction))
        )
    }

    async fn submit_pending_message_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.submit_pending_message_with_images(request, images))
    }

    async fn submit_pending_config_patch_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        patch: &Map<String, Value>,
        images: &[NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.submit_pending_config_patch_with_images(request, patch, images))
    }

    async fn submit_pending_inherited_config_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.submit_pending_inherited_config_with_images(request, images))
    }

    async fn submit_pending_config_update(
        &self,
        request: PreparedUserMessage<'_>,
        patch: bool,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.submit_pending_config_update(request, patch))
    }

    async fn submit_pending_compaction(
        &self,
        request: PreparedUserMessage<'_>,
        config: PendingCompactionConfig<'_>,
        instruction: Option<&str>,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        counting_forward!(self, write_tx_phase, self.inner.submit_pending_compaction(request, config, instruction))
    }
}

/// The device-authority the scheduler builds over the Store. Every port is a
/// provenance family read, so it lands in the 设备授权单读 line through the
/// counting Store.
struct CountingAuthority<'a> {
    store: &'a CountingStore,
    target: &'a WakeTarget,
    stop: &'a StopSignal,
}

impl CountingAuthority<'_> {
    fn scope(&self, config: &EffectiveConfig) -> ConfigProvenanceScope<'_> {
        ConfigProvenanceScope {
            product_id: &self.target.product_id,
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            config_seq: config.source_seq,
        }
    }
}

impl DeviceAuthority for CountingAuthority<'_> {
    fn child_resume_snapshot<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
        child: &'a str,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_directory::ChildResumeSnapshot, StoreError>> {
        Box::pin(self.store.inner.child_resume_snapshot(self.scope(config), token, child))
    }

    fn subagent_status<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        child: &'a str,
        access: anywhere_engine_store::store::subagent_status::StatusAccess,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_status::StatusRead, anywhere_engine_store::store::subagent_status::StatusError>> {
        Box::pin(self.store.inner.subagent_status(self.scope(config), child, access))
    }

    fn subagent_directory<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
        window: anywhere_engine_store::store::subagent_directory::DirectoryWindow,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_directory::DirectoryPage, StoreError>> {
        Box::pin(self.store.inner.subagent_directory(self.scope(config), token, window))
    }

    fn authorize<'a>(&'a self, config: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            self.store
                .config_provenance(self.scope(config))
                .await
                .ok()
                .flatten()
                .map(Into::into)
        })
    }

    fn authorize_dispatch<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            self.store
                .dispatch_config_provenance(self.scope(config), token)
                .await
                .ok()
                .flatten()
                .map(Into::into)
        })
    }

    fn authorize_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        if is_main {
            return self.authorize(config);
        }
        Box::pin(async move {
            let run_id = self.stop.bound_run()?;
            let scope = anywhere_engine_store::store::ChildDispatchScope {
                session_id: &self.target.session_id,
                agent_id: &self.target.agent_id,
                product_id: &self.target.product_id,
                config_seq: config.source_seq,
                run_id: &run_id,
            };
            self.store
                .child_config_provenance(scope)
                .await
                .ok()
                .flatten()
                .map(Into::into)
        })
    }

    fn authorize_run_dispatch<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        fence: &'a anywhere_engine_runtime::execution::DispatchFence<'a>,
        is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        if is_main {
            return self.authorize_dispatch(config, fence.lease());
        }
        let scope = anywhere_engine_store::store::ChildDispatchScope {
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            product_id: &self.target.product_id,
            config_seq: config.source_seq,
            run_id: fence.run_id(),
        };
        Box::pin(async move {
            self.store
                .dispatch_child_config_provenance(scope, fence.lease())
                .await
                .ok()
                .flatten()
                .map(Into::into)
        })
    }

    fn authorize_approved_skill_dispatch<'a>(
        &'a self,
        source: &'a ConfigProvenance,
        fence: &'a anywhere_engine_runtime::execution::DispatchFence<'a>,
    ) -> PortFuture<'a, bool> {
        let scope = anywhere_engine_store::store::ApprovalDispatchScope {
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            product_id: &self.target.product_id,
            run_id: fence.run_id(),
        };
        Box::pin(async move {
            self.store
                .approval_dispatch_current(scope, source, fence.lease())
                .await
                .unwrap_or(false)
        })
    }

    fn inbox_yield_probe<'a>(
        &'a self,
        fence: &'a anywhere_engine_runtime::execution::DispatchFence<'a>,
    ) -> PortFuture<'a, Result<bool, StoreError>> {
        Box::pin(self.store.has_inbox_yield_input(BlockRun {
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            run_id: fence.run_id(),
            lease: fence.lease(),
        }))
    }

    fn authorize_approved<'a>(&'a self, source: &'a ConfigProvenance) -> PortFuture<'a, bool> {
        Box::pin(async move {
            if source.product_id != self.target.product_id
                || source.product_auth_version <= 0
                || source.product_key_version <= 0
            {
                return false;
            }
            self.store
                .inner
                .product_get(&source.product_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|current| {
                    current.id == source.product_id
                        && current.status == anywhere_engine_store::store::ProductStatus::Enabled
                        && current.product_auth_version == source.product_auth_version
                        && current.product_key_version == source.product_key_version
                })
        })
    }
}

/// Script-driven Responses endpoint: each scenario gets its own turn queue,
/// selected by the `x-mock-scenario` header the configuration declares, with
/// the next turn's marker returned in `x-mock-next-turn` and sent back by the
/// Runtime's forwarding rule. The tool-call validation the benchmark mock
/// performs is reproduced: a follow-up turn must echo exactly the pending
/// call's output, and the parent's final turn must carry the child result.
struct MockModel {
    addr: std::net::SocketAddr,
    task: JoinHandle<()>,
}

#[derive(Clone)]
struct Turn {
    tool: Option<(&'static str, &'static str, Value)>,
    text: Option<&'static str>,
}

fn sse_frames(id: &str, turn: &Turn) -> String {
    let mut frames = String::new();
    let mut push = |kind: &str, data: Value| {
        frames.push_str(&format!("event: {kind}\ndata: {data}\n\n"));
    };
    push("response.created", json!({"type":"response.created","response":{"id":id,"object":"response","status":"in_progress","output":[]}}));
    let mut output = Vec::new();
    if let Some(text) = turn.text {
        push("response.output_item.added", json!({"type":"response.output_item.added","output_index":0,"item":{"id":format!("{id}-message"),"type":"message","role":"assistant","status":"in_progress","content":[]}}));
        push("response.output_text.delta", json!({"type":"response.output_text.delta","item_id":format!("{id}-message"),"output_index":0,"content_index":0,"delta":text}));
        let item = json!({"id":format!("{id}-message"),"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]});
        push("response.output_item.done", json!({"type":"response.output_item.done","output_index":0,"item":item}));
        output.push(item);
    }
    if let Some((call_id, name, arguments)) = &turn.tool {
        let serialized = arguments.to_string();
        push("response.output_item.added", json!({"type":"response.output_item.added","output_index":0,"item":{"id":format!("{id}-call"),"type":"function_call","call_id":call_id,"name":name,"status":"in_progress","arguments":""}}));
        push("response.function_call_arguments.delta", json!({"type":"response.function_call_arguments.delta","item_id":format!("{id}-call"),"output_index":0,"delta":serialized}));
        let item = json!({"id":format!("{id}-call"),"type":"function_call","call_id":call_id,"name":name,"status":"completed","arguments":serialized});
        push("response.output_item.done", json!({"type":"response.output_item.done","output_index":0,"item":item}));
        output.push(item);
    }
    push("response.completed", json!({"type":"response.completed","response":{"id":id,"object":"response","status":"completed","output":output,"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}));
    frames
}

impl MockModel {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Header forwarding crosses connections: the model client opens a new
        // connection per request, so the last forwarded marker must survive
        // across accept iterations, exactly like the benchmark's Node mock.
        let markers = Arc::new(std::sync::Mutex::new(HashMap::<String, Option<String>>::from([
            ("parent".to_owned(), None),
            ("child".to_owned(), None),
        ])));
        let request_counts = Arc::new(std::sync::Mutex::new(HashMap::<String, usize>::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let turns: HashMap<String, Vec<Turn>> = HashMap::from([
                (
                    "parent".to_owned(),
                    vec![
                        Turn {
                            tool: Some(("bench-write", "Write", json!({"path":"draft.txt","content":"benchmark workflow draft\n"}))),
                            text: None,
                        },
                        Turn {
                            tool: Some(("bench-dispatch", "DispatchSubagent", json!({"template":CHILD_DEF,"task_title":"Review benchmark draft","task":"Read draft.txt and report the synthetic review result."}))),
                            text: None,
                        },
                        Turn {
                            tool: Some(("bench-wait", "WaitMailbox", json!({"wait_for":"Await file review","timeout_ms":15000}))),
                            text: None,
                        },
                        Turn { tool: None, text: Some("benchmark workflow complete") },
                    ],
                ),
                (
                    "child".to_owned(),
                    vec![
                        Turn { tool: Some(("bench-read", "Read", json!({"path":"draft.txt"}))), text: None },
                        Turn { tool: None, text: Some("benchmark review complete") },
                    ],
                ),
            ]);
            while let Ok((socket, _)) = listener.accept().await {
                let turns = turns.clone();
                let markers = markers.clone();
                let request_counts = request_counts.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let turns = turns.clone();
                        let markers = markers.clone();
                        let request_counts = request_counts.clone();
                        async move {
                            assert_eq!(request.uri().path(), "/v1/responses");
                            let headers = request.headers().clone();
                            let bytes = request.into_body().collect().await?.to_bytes();
                            let scenario = headers
                                .get("x-mock-scenario")
                                .and_then(|value| value.to_str().ok())
                                .expect("x-mock-scenario")
                                .to_owned();
                            let marker = headers
                                .get("x-mock-turn")
                                .and_then(|value| value.to_str().ok())
                                .map(str::to_owned);
                            let queue = turns.get(&scenario).expect("scenario");
                            // A parked run loses its in-memory forwarding
                            // state across suspend/resume, so the resumed
                            // request may arrive without the marker. Advance
                            // by per-scenario request count instead — the
                            // benchmark's wire contract stays observable in
                            // the echo checks below.
                            let served = {
                                let mut counts = request_counts.lock().unwrap();
                                let entry = counts.entry(scenario.clone()).or_insert(0usize);
                                let current = *entry;
                                *entry += 1;
                                current
                            };
                            let index = match &marker {
                                None => served,
                                Some(marker) => {
                                    let index = marker
                                        .rsplit_once('.')
                                        .and_then(|(_, tail)| tail.parse::<usize>().ok())
                                        .unwrap_or(0);
                                    (index.max(1) - 1).max(served).min(served)
                                }
                            };
                            let body: Value = serde_json::from_slice(&bytes).unwrap();
                            let inputs = body["input"].as_array().unwrap();
                            let workspace_notices = |kind: &str| {
                                let prefix = format!("<system-reminder kind=\"{kind}\" ");
                                inputs.iter().filter_map(|item| item["content"].as_str())
                                    .filter(move |text| text.starts_with(&prefix))
                            };
                            // The committed context is cumulative, so each request
                            // carries every notice the model has already been
                            // shown. Assert the stable facts, not the turn on
                            // which a notice first appeared.
                            let initial = workspace_notices("workspace_init").collect::<Vec<_>>();
                            assert_eq!(initial.len(), 1, "one workspace baseline on {scenario} turn {index}");
                            if scenario == "parent" {
                                // The parent's first boundary has a cold cache: the
                                // Device has not been contacted on its behalf, so
                                // the baseline cannot state what it did not verify.
                                assert!(initial[0].contains("- OS: `Unspecified`"), "a cold remote hint cannot discover the Device");
                                // Once a real tool has contacted the Device, the
                                // next boundary reports the verified facts. At most
                                // one such update exists and it is never repeated.
                                let updates = workspace_notices("workspace_list_change").collect::<Vec<_>>();
                                assert!(updates.len() <= 1, "the capability update is committed once: {updates:?}");
                                if index == 3 {
                                    assert_eq!(updates.len(), 1, "the finished parent has seen the verified facts: {updates:?}");
                                    for field in ["OS: `linux`", "Shell: `/bin/sh`", "Shell syntax: `posix`"] {
                                        assert_eq!(updates[0].matches(field).count(), 1, "{field}: {updates:?}");
                                    }
                                }
                            } else {
                                // The child's own first boundary follows the parent's
                                // real Write, so its baseline already carries the
                                // verified facts of the same Device.
                                assert!(initial[0].contains("- Shell syntax: `posix`"), "the authorized child sees verified facts");
                            }
                            if index > 0 {
                                let call = queue[index - 1].tool.as_ref().expect("prior turn tool");
                                let output = inputs.iter().find(|item| {
                                    item["type"] == "function_call_output" && item["call_id"] == call.0
                                }).unwrap_or_else(|| panic!("turn {index} of {scenario} must echo {}", call.0));
                                if call.0 == "bench-read" {
                                    assert!(output["output"].as_str().is_some_and(|text| text.contains("benchmark workflow draft")),
                                        "the child must receive the actual draft bytes: {output}");
                                }
                            }
                            if scenario == "parent" && index == 3 {
                                let echoed = body["input"].as_array().unwrap().iter().any(|item| {
                                    item["content"].as_str().is_some_and(|content| {
                                        content.contains("benchmark review complete")
                                    })
                                });
                                assert!(echoed, "final parent turn must carry the child result");
                            }
                            let turn = &queue[index];
                            let next = if index + 1 < queue.len() {
                                Some(format!("{scenario}.{}", index + 2))
                            } else {
                                None
                            };
                            // A parked run drops its in-memory forwarding
                            // state across suspend/resume, so the resumed
                            // request legitimately arrives without the marker.
                            // When present it must continue the last sequence.
                            if let (Some(marker), Some(expected)) = (&marker, markers.lock().unwrap().get(&scenario).cloned().flatten()) {
                                assert_eq!(marker.as_str(), expected.as_str(), "scenario {scenario} turn {index} marker");
                            }
                            if let Some(next) = &next {
                                markers.lock().unwrap().insert(scenario.clone(), Some(next.clone()));
                            }
                            let stream = sse_frames(&format!("mock-{scenario}-{}", index + 1), turn);
                            let mut response = Response::builder()
                                .header("content-type", "text/event-stream; charset=utf-8");
                            if let Some(next) = next {
                                response = response.header("x-mock-next-turn", next);
                            }
                            Ok::<_, hyper::Error>(response
                                .body(Full::new(Bytes::from(stream)))
                                .unwrap())
                        }
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { addr, task }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }
}

impl Drop for MockModel {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// One in-process Device speaking the v11 HTTP contract: identity,
/// capabilities, file.stat/read/write on an isolated temp directory.
struct MockDevice {
    endpoint: String,
    disk: Arc<TempDir>,
    operations: Arc<std::sync::Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl MockDevice {
    async fn start(session: &str, agent: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let disk = Arc::new(tempfile::tempdir().unwrap());
        let operations = Arc::new(std::sync::Mutex::new(Vec::new()));
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let session: Arc<str> = session.into();
        let agent: Arc<str> = agent.into();
        let storage = disk.clone();
        let seen = operations.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let storage = storage.clone();
                let seen = seen.clone();
                let session = session.clone();
                let agent = agent.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let storage = storage.clone();
                        let seen = seen.clone();
                        let session = session.clone();
                        let agent = agent.clone();
                        async move {
                            if request.method() == hyper::Method::GET {
                                assert_eq!(request.uri().path(), "/v1/device/identity");
                                assert!(request.headers().get(AUTHORIZATION).is_none());
                                seen.lock().unwrap().push("identity".into());
                                return Ok::<_, std::io::Error>(json_response(json!({
                                    "protocol_version":11,"device_id":"isolated-test-device",
                                    "runtime_instance_id":"isolated-test-runtime",
                                    "contract_digest":device_contract_digest()
                                })));
                            }
                            assert_eq!(request.method(), hyper::Method::POST);
                            assert_eq!(request.uri().path(), "/v1/device");
                            assert_eq!(request.headers()[AUTHORIZATION].to_str().unwrap(), "Bearer fixture-only-device-token");
                            let bytes = request.into_body().collect().await.map_err(std::io::Error::other)?.to_bytes();
                            let wire: Value = serde_json::from_slice(&bytes).unwrap();
                            assert_eq!(wire["protocol_version"], 11);
                            assert_eq!(wire["device_id"], "isolated-test-device");
                            let authorization = wire["authorization"].as_object().unwrap();
                            assert_eq!(authorization["stage"], "device_dispatch");
                            assert_eq!(authorization["transport"], "http");
                            assert_eq!(
                                authorization["device_auth"],
                                json!({"scheme":"bearer","credential":"fixture-only-device-token"})
                            );
                            let context = &authorization["auth_context"];
                            assert_eq!(context["kind"], "agent_session");
                            assert_eq!(context["product_id"], "budget-product");
                            assert_eq!(context["session_id"], &*session);
                            // The main agent and the dispatched child both use
                            // this Device within the one session.
                            let caller = context["agent_id"].as_str().unwrap();
                            assert!(
                                caller == &*agent || caller.starts_with("c-"),
                                "unexpected device caller {caller}"
                            );
                            let operation = wire["operation"].as_str().unwrap().to_owned();
                            let params = &wire["params"];
                            seen.lock().unwrap().push(operation.clone());
                            let mut receipt = json!({"device_id":"isolated-test-device",
                                "runtime_instance_id":"isolated-test-runtime",
                                "request_id":wire["request_id"],"operation":operation,
                                "request_fingerprint":fingerprint(&wire),"state":"completed"});
                            let result = if operation == "capabilities" {
                                assert!(wire["params"].as_object().is_none_or(Map::is_empty));
                                json!({
                                    "protocol_version":11,"device_id":"isolated-test-device",
                                    "runtime_instance_id":"isolated-test-runtime",
                                    "contract_digest":device_contract_digest(),
                                    "runtime_version":"fixture","os":"linux","arch":"aarch64","shell":"/bin/sh","shell_syntax":"posix",
                                    "directory_status":{"home":"missing","tmp":"missing","desktop":"missing",
                                        "downloads":"missing","documents":"missing","pictures":"missing",
                                        "music":"missing","movies":"missing"},
                                    "directories":{},
                                    "scan_no_follow_symlinks":true,"request_dedupe":false,"file_create_new":true,
                                    "sandbox":"seatbelt","sandbox_reason":"fixture",
                                    "admission_clock":{"domain":"device_runtime_monotonic","clock_id":"clock-1",
                                        "sample_id":"sample-1","runtime_instance_id":"isolated-test-runtime",
                                        "probe_request_id":wire["request_id"],"device_sent_at":"2030-01-01T00:00:00.000Z",
                                        "sample_expires_at":"2030-01-01T00:05:30.000Z","precision_ms":1,
                                        "max_rate_error_ppm":1000,"default_admission_horizon_ms":30000,
                                        "max_admission_horizon_ms":300000}
                                })
                            } else {
                                let path = params["path"].as_str().unwrap();
                                let local = resolve_path(storage.path(), path);
                                match operation.as_str() {
                                    "file.stat" => match std::fs::metadata(&local) {
                                        Ok(meta) => json!({"exists":true,"resolved_path":path,
                                            "type":if meta.is_dir() {"dir"} else {"file"},
                                            "size":meta.len(),"modified_at":"2030-01-01T00:00:00.000Z"}),
                                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                                            json!({"exists":false,"resolved_path":path})
                                        }
                                        Err(error) => return Err(error),
                                    },
                                    "file.read" => {
                                        let data = std::fs::read(&local)?;
                                        let offset = params["offset"].as_u64().unwrap() as usize;
                                        let length = params["length"].as_u64().unwrap() as usize;
                                        let slice = &data[offset.min(data.len())..(offset + length).min(data.len())];
                                        let next = offset + slice.len();
                                        json!({"delivery":"inline","modified_at":"2030-01-01T00:00:00.000Z","data_b64":STANDARD.encode(slice),
                                            "offset":offset,"size":data.len(),"byte_length":slice.len(),
                                            "next_offset":next,"eof":next >= data.len()})
                                    }
                                    "file.write" => {
                                        let bytes = STANDARD.decode(params["data_b64"].as_str().unwrap()).unwrap();
                                        std::fs::write(&local, &bytes)?;
                                        receipt["result_certainty"] = json!("known");
                                        json!({"ok":true,"size":bytes.len(),
                                            "content_hash":format!("{:x}", Sha256::digest(&bytes)),
                                            "modified_at":"2030-01-01T00:00:00.000Z"})
                                    }
                                    other => panic!("unexpected fixture operation {other}"),
                                }
                            };
                            receipt["result"] = result;
                            Ok(json_response(receipt))
                        }
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { endpoint, disk, operations, task }
    }

    fn operations(&self) -> Vec<String> {
        self.operations.lock().unwrap().clone()
    }
}

impl Drop for MockDevice {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn json_response(value: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .header("content-type", "application/json; charset=utf-8")
        .body(Full::new(Bytes::from(value.to_string())))
        .unwrap()
}

fn device_contract_digest() -> Value {
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../device-protocol/contracts/manifest.json"
    ))
    .unwrap();
    manifest["contract_digest"].clone()
}

fn fingerprint(wire: &Value) -> String {
    // The Device side of DV-29, computed here from the published contract (the
    // ten-key projection plus RFC 8785), not copied from production: the
    // Engine's own computation is `pub(super)` inside `device_tools` and the
    // real Device's lives in another crate, so neither is reachable without
    // widening production visibility — and reusing the Engine's would make the
    // mock agree with the code under test instead of with the contract.
    // The projection hashes the stable caller identity and operation, never
    // the bearer or the product credential versions.
    let context = &wire["authorization"]["auth_context"];
    let projection = json!({
        "protocol_version":wire["protocol_version"], "device_id":wire["device_id"],
        "runtime_instance_id":wire["runtime_instance_id"], "request_id":wire["request_id"],
        "operation":wire["operation"], "params":wire["params"],
        "admission_clock_id":wire["admission_clock_id"], "admission_sample_id":wire["admission_sample_id"],
        "admission_deadline_at":wire["admission_deadline_at"],
        "auth_identity":{
            "kind":context["kind"], "product_id":context["product_id"], "session_id":context["session_id"],
            "agent_id":context["agent_id"], "authorization_context_id":context["authorization_context_id"],
        },
    });
    let canonical = serde_json_canonicalizer::to_vec(&projection).unwrap();
    format!("{:x}", Sha256::digest(canonical))
}

fn resolve_path(root: &std::path::Path, remote: &str) -> std::path::PathBuf {
    let path = remote
        .strip_prefix("/workspace")
        .or_else(|| remote.strip_prefix("/device-root"))
        .unwrap();
    assert!(path.is_empty() || path.starts_with('/'));
    root.join(path.trim_start_matches('/'))
}

/// The full workflow configuration, sealed exactly like a product submission.
async fn workflow_config(secrets: &SecretCodec, key: &rsa::RsaPublicKey, base_url: &str, device: &MockDevice) -> Map<String, Value> {
    let sealed_token = support::seal(key, "fixture-only-device-token");
    let wire = json!({
        "devices": {"list": [{
            "id":"ref","type":"http","root":"/device-root","base_url":device.endpoint,
            "device_id":"isolated-test-device","token":sealed_token,
        }]},
        "workspaces": {"active":"selected","list":[{"id":"selected","device":"ref","path":"/workspace"}]},
        "models": [
            {"id":"parent","provider":"openai-responses","name":"parent-v1","base_url":base_url,"max_retries":0,
             "extra_headers":{"x-mock-scenario":"parent"},
             "response_header_forwarding":{"x-mock-next-turn":"x-mock-turn"}},
            {"id":"child","provider":"openai-responses","name":"child-v1","base_url":base_url,"max_retries":0,
             "extra_headers":{"x-mock-scenario":"child"},
             "response_header_forwarding":{"x-mock-next-turn":"x-mock-turn"}},
        ],
        "agent": {"name":"assistant","tools":["Write","DispatchSubagent","WaitMailbox"],
                  "model_policy":{"model_id":"parent"}},
        "subagents": [{
            "name":CHILD_DEF,"label":"Draft review",
            "description":"Read the draft in the current workspace and report the review.",
            "model_policy":{"model_id":"child"},"tools":["Read"],
        }],
        "permission": {"preset":"workspace_auto"},
    });
    let sealed = secrets.receive_config(&wire).unwrap();
    anywhere_engine_store::store::validate_catalog_shapes(sealed.as_object().unwrap()).unwrap();
    for tool in sealed["agent"]["tools"].as_array().unwrap() {
        assert!(
            crate::device_tools::DeviceTools::accepts_builtin_tool_config_name(tool.as_str().unwrap()),
            "unknown built-in tool {tool}"
        );
    }
    crate::pre_compact::validate_submit_config(&sealed).unwrap();
    let mut sealed = sealed;
    crate::device_tools::normalize_main_permission(&mut sealed).unwrap();
    assert!(
        sealed["workspaces"]["list"].as_array().unwrap().iter()
            .any(|workspace| workspace["id"] == sealed["workspaces"]["active"]),
        "active workspace must be declared"
    );
    sealed.as_object().unwrap().clone()
}

struct WorkflowFixture {
    _dir: TempDir,
    store: CountingStore,
    sql: rusqlite::Connection,
    session: String,
    bus: Arc<LocalObservation>,
    publications: Publications,
    publishers: crate::bus_publication::PublicationWorkers,
    _publisher_stop: watch::Sender<bool>,
    retirements: ProgressRetirements,
    delivery_wake: DeliveryWake,
    pump: JoinHandle<()>,
    _observer: crate::maintenance::InboxWaitObserver,
    observer_worker: JoinHandle<()>,
    hints: Box<dyn crate::message_bus::HintReader>,
    device: MockDevice,
    _model: MockModel,
    secrets: Arc<SecretCodec>,
    tools: DeviceTools,
    policy: ModelPolicy,
    pre_compact: PreCompactHttp,
    stopping: watch::Sender<bool>,
}

impl WorkflowFixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("budget.db");
        let provider = SqliteProvider::open(&db_path, NonZeroU16::new(4).unwrap()).await.unwrap();
        let store = CountingStore::new(provider);
        let sql = rusqlite::Connection::open(&db_path).unwrap();
        sql.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, ?1, 'fixture-public-key', '2030-01-01T00:00:00Z')",
            [PRODUCT.product_id],
        )
        .unwrap();
        let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let key = Arc::new(key);
        let master = STANDARD.encode([0x31; 32]);
        let secrets = Arc::new(
            SecretCodec::new(
                key.clone(),
                Some(MasterKeyring::from_base64([("fixture", master.as_str())], "fixture").unwrap()),
            )
            .unwrap(),
        );
        let model = MockModel::start().await;
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "budget-session",
                    main_agent_id: MAIN,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("isolated session required")
        };
        let device = MockDevice::start(&session, MAIN).await;
        let config = workflow_config(&secrets, &key.to_public_key(), &model.base_url(), &device).await;
        let (agent, admission) = store
            .submit_pending_message_with_images(
                PreparedUserMessage {
                    product: PRODUCT,
                    session_id: &session,
                    agent_id: MAIN,
                    request_id: "budget-message",
                    body: "Prepare the benchmark workflow",
                    title: None,
                    config: &config,
                    metadata: None,
                },
                &[],
            )
            .await
            .unwrap();
        assert_eq!(agent, MAIN);
        assert!(matches!(
            admission.admission,
            anywhere_engine_store::store::MessageAdmission::Delivered(_)
        ));
        let bus = Arc::new(LocalObservation::new());
        let (stopping, stopped) = watch::channel(false);
        // Stop producers first, then close and drain their publication queue.
        let (publisher_stop, publisher_stopped) = watch::channel(false);
        let (publications, publishers) = Publications::start(store.clone(), bus.clone(), publisher_stopped);
        let retirements = ProgressRetirements::detached();
        // Match the server: the pump must see the same fallback observer
        // as execution, even when immediate resolution is unavailable.
        let (observer, observer_worker) = crate::maintenance::start_inbox_wait_observer(
            store.clone(),
            publications.clone(),
            RecoveryBarrier::expired_only(),
            stopped.clone(),
            None, false,
        );
        let publications = publications.with_inbox_waits(observer.clone());
        let (delivery_wake, pump) = crate::maintenance::start_delivery_pump(
            store.clone(),
            publications.clone(),
            bus.clone(),
            ProgressRetirements::detached(),
            RecoveryBarrier::expired_only(),
            stopped.clone(),
            Arc::from(HOLDER),
            None,
        );
        // No docs subscription. The scenario's premise is an unwatched
        // session: a fresh child commit asks `has_watch` with the receipt's
        // parent revision and, on a miss, publishes nothing and does not
        // read `parent_revision`. Hint delivery is a separate channel.
        let hints = bus.subscribe_hints().await.unwrap();
        let fixture = Self {
            _dir: dir,
            store,
            sql,
            session,
            bus,
            publications,
            publishers,
            _publisher_stop: publisher_stop,
            retirements,
            delivery_wake,
            pump,
            _observer: observer,
            observer_worker,
            hints,
            device,
            _model: model,
            secrets,
            tools: DeviceTools::new().unwrap(),
            // The workflow config declares response_header_forwarding; the
            // fixture's loopback mock satisfies it with the mock permit the
            // benchmark assembly also uses.
            policy: ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding(),
            pre_compact: PreCompactHttp::new().unwrap(),
            stopping,
        };
        // The HTTP layer (sessions/submit.rs) publishes the first Wake after a
        // delivered message; calling the Store directly bypasses it, so the
        // fixture stands in for that one hint once the hint reader exists.
        fixture
            .bus
            .publish_hint(crate::message_bus::Hint::Wake {
                product_id: PRODUCT.product_id.to_owned(),
                session_id: fixture.session.clone(),
                agent_id: MAIN.to_owned(),
            })
            .await
            .unwrap();
        fixture
    }

    fn target<'a>(&'a self, agent: &'a str) -> WakeTarget {
        WakeTarget {
            session_id: self.session.clone(),
            agent_id: agent.to_owned(),
            product_id: PRODUCT.product_id.to_owned(),
        }
    }

    fn authority<'a>(&'a self, target: &'a WakeTarget, stop: &'a StopSignal) -> CountingAuthority<'a> {
        CountingAuthority { store: &self.store, target, stop }
    }

    /// One scheduler.launch, exactly as the production dispatcher assembles
    /// it, with the counting Store under the ObservedStore.
    async fn launch(&self, target: &WakeTarget, proposed_run_id: &str) -> Result<AdvanceOutcome, String> {
        let (send_stop, receive_stop) = watch::channel(None);
        let signal = StopSignal::new(send_stop);
        let (_recheck, lease_rechecks) = watch::channel(());
        let hints = RunHints::new(receive_stop, lease_rechecks);
        let live = RunLive::start_traced(
            self.store.for_live(),
            self.bus.clone(),
            self.stopping.subscribe(),
            Some(ObservationRepair {
                publications: self.publications.clone(),
                retirements: self.retirements.clone(),
            }),
            None,
        );
        let result = {
            let authority = self.authority(target, &signal);
            let hook = self.pre_compact.bind(&self.store, &target.product_id, &self.secrets);
            let tool_output = |run: &str, step: u64, call: &str, text: &str| {
                live.tool_output(run, step, call, text);
            };
            let mcp_progress = |run: &str, step, name: &str| live.mcp_prepare(run, step, name);
            let bound_run = || signal.bound_run();
            let tools = self
                .tools
                .bind(
                    &target.product_id,
                    &target.session_id,
                    &target.agent_id,
                    &self.secrets,
                    &authority,
                )
                .with_pre_compact(&hook)
                .with_tool_output(self.bus.clone(), &tool_output)
                .with_mcp_progress(&mcp_progress)
                .with_decision_hooks(&self.pre_compact, &self.secrets, &bound_run);
            let progress = |event: RunProgressEvent<'_>| {
                live.progress(event);
            };
            let model = ResponsesRunModel::new(
                &self.policy,
                &target.product_id,
                Some(&*self.secrets),
                |config: &EffectiveConfig| tools.declarations(config),
            )
            .with_agent_role(tools.agent_role())
            .with_progress(&progress)
            .with_attachment_reader(&tools);
            let store = ObservedStore {
                inner: &self.store,
                secrets: Some(&self.secrets),
                product_id: &target.product_id,
                publications: &self.publications,
                retirements: &self.retirements,
                delivery_wake: &self.delivery_wake,
                background_process_wake: &BackgroundProcessWake::detached(),
                agent_role: tools.agent_role(),
                model_tools: Some(&tools),
                live: &live,
                stop: &signal,
                trace: None,
            };
            advance_with_stop_hints(
                &store,
                AdvanceTarget {
                    product_id: &target.product_id,
                    session_id: &target.session_id,
                    agent_id: &target.agent_id,
                    proposed_run_id,
                    holder: HOLDER,
                },
                &model,
                &tools,
                std::future::pending(),
                hints,
            )
            .await
        };
        live.join().await;
        result.map_err(|error| error.to_string())
    }

    async fn next_wake(&mut self) -> WakeTarget {
        // notify_one stores a permit when nobody waits yet, so one trigger per
        // wait is never lost. The hint stream itself is the wait; the existing
        // WAIT_TIMEOUT bounds it so a missing hint fails instead of hanging.
        self.delivery_wake.trigger();
        let hint = timeout(WAIT_TIMEOUT, self.hints.next())
            .await
            .expect("a wake hint arrives within WAIT_TIMEOUT")
            .expect("hint stream")
            .expect("wake hint value");
        match hint {
            Hint::Wake { product_id, session_id, agent_id } => WakeTarget { product_id, session_id, agent_id },
            Hint::Stopped { .. } => panic!("no stop hint expected in this workload"),
        }
    }

    async fn yield_turn(&self) {
        tokio::task::yield_now().await;
    }

    /// Poll a durable fact until it holds. `DeliveryWake` only nudges the
    /// pump; nothing in the fixture publishes "this journal row committed",
    /// so the wait is the row itself. The 10ms interval is the in-process
    /// SQLite poll from AGENTS.md, and the test runs on the real clock (a
    /// paused clock would advance timers ahead of the loopback Device's real
    /// TCP replies and expire the HTTP timeouts). The 20s deadline is an order
    /// of magnitude past the old 2s cap; a hit returns on that check.
    async fn poll_until(&self, description: &str, mut check: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + POLL_DEADLINE;
        loop {
            if check() {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("condition not reached: {description}");
            }
            self.delivery_wake.trigger();
            tokio::task::yield_now().await;
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    fn last_facts(&self, run_id: &str, n: i64) -> String {
        let mut stmt = self
            .sql
            .prepare("SELECT type, content FROM journal WHERE run_id = ?1 ORDER BY seq DESC LIMIT ?2")
            .unwrap();
        let rows = stmt
            .query_map([run_id, &n.to_string()], |row| {
                Ok(format!("{} {}", row.get::<_, String>(0)?, row.get::<_, String>(1)?.chars().take(160).collect::<String>()))
            })
            .unwrap()
            .map(|r| r.unwrap())
            .collect::<Vec<_>>()
            .join(" | ");
        rows
    }

    fn run_ended(&self, run_id: &str) -> bool {
        self.sql
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM journal WHERE run_id = ?1 AND type = 'run.ended')",
                [run_id],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    }

    fn model_calls(&self) -> i64 {
        self.sql
            .query_row(
                "SELECT count(*) FROM journal WHERE type = 'model.call'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    }

    fn outbox_count(&self) -> i64 {
        self.sql
            .query_row("SELECT count(*) FROM delivery_outbox", [], |row| row.get::<_, i64>(0))
            .unwrap()
    }
}

#[path = "../tests/pre_compact_support/mod.rs"]
mod support;

// @scenario commit-round-trips@eeae8345df045a26
#[tokio::test]
async fn workflow_session_stays_within_the_interface_call_budget() -> Result<(), String> {
    let mut fixture = WorkflowFixture::new().await;
    let counters = fixture.store.counters().clone();

    // 1. The admitted message wakes the main agent.
    counters.set_phase("parent-start");
    let wake = fixture.next_wake().await;
    assert_eq!(wake.agent_id, MAIN);
    let outcome = fixture.launch(&wake, "budget-parent-run").await.map_err(|error| format!("parent first advance: {error}"))?;
    let parent_run = match outcome {
        AdvanceOutcome::Suspended { run } => run,
        other => panic!("parent must park at WaitMailbox, got {other:?}; facts: {}; device ops: {:?}", fixture.last_facts("budget-parent-run", 6), fixture.device.operations()),
    };
    assert_eq!(parent_run.run_id, "budget-parent-run");
    assert_eq!(fixture.model_calls(), 3, "parent wrote, dispatched and waits");
    assert_eq!(
        std::fs::read_to_string(fixture.device.disk.path().join("draft.txt")).ok().as_deref(),
        Some("benchmark workflow draft\n"),
        "parent must actually write the draft; device ops: {:?}; facts: {}",
        fixture.device.operations(), fixture.last_facts("budget-parent-run", 20),
    );
    // The write of the dispatch delivery and the pump's application of it are
    // separate commits; give the pump its cue and let both settle.
    fixture.delivery_wake.trigger();
    fixture
        .poll_until("dispatch delivery queued", || {
            let queued: i64 = fixture
                .sql
                .query_row("SELECT count(*) FROM delivery_outbox", [], |r| r.get(0))
                .unwrap();
            let subagents: i64 = fixture
                .sql
                .query_row("SELECT count(*) FROM view_agent WHERE agent_id != 'm'", [], |r| r.get(0))
                .unwrap();
            queued > 0 || subagents > 0
        })
        .await;

    // 2. The pump delivers the child creation; its hint wakes the child run.
    counters.set_phase("child-start");
    fixture.delivery_wake.trigger();
    let wake = fixture.next_wake().await;
    let child = child_agent_id_for(&fixture.session, "bench-dispatch").unwrap();
    assert_eq!(wake.agent_id, child);
    fixture.yield_turn().await;
    let outcome = fixture.launch(&wake, "budget-child-run").await.map_err(|error| format!("child advance: {error}"))?;
    assert!(
        matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }),
        "child must finish, got {outcome:?}"
    );
    assert_eq!(fixture.model_calls(), 5, "child read the draft and answered");

    // 3. Wait for the real delivery wake, not an extra observer cue from
    // the test. The resolution must be durable before that wake is sent.
    counters.set_phase("parent-resume");
    let wake = fixture.next_wake().await;
    assert_eq!(wake.agent_id, MAIN);
    let resolved: i64 = fixture.sql.query_row(
        "SELECT count(*) FROM journal WHERE run_id = 'budget-parent-run' AND type = 'wait.ended'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(resolved, 1, "the parent wake follows exactly one committed inbox resolution");
    // The resumed advance continues the same parked Run; the proposal only
    // names a fresh id when the scheduler claims a new one.
    let outcome = fixture.launch(&wake, "budget-parent-run").await.map_err(|error| format!("parent resume: {error}"))?;
    assert!(
        matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }),
        "parent must finish, got {outcome:?}"
    );
    assert_eq!(fixture.model_calls(), 6, "six model calls in the session");
    assert_eq!(fixture.outbox_count(), 0, "every delivery applied");
    assert!(fixture.run_ended("budget-parent-run"), "parent run ended");
    assert!(fixture.run_ended("budget-child-run"), "child run ended");
    let child_result = fixture
        .sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM journal WHERE run_id = 'budget-parent-run'
               AND type = 'input.received' AND json_extract(content, '$.messages[0].kind') = 'subagent_result')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap();
    assert!(child_result, "parent intake carried the child result");

    // A wake may reach the scheduler before the directory lookup finishes.
    // Join the publishers, rather than sampling their counters after one yield.
    counters.set_phase("drain");
    fixture.stopping.send_replace(true);
    timeout(WAIT_TIMEOUT, &mut fixture.pump).await.unwrap().unwrap();
    timeout(WAIT_TIMEOUT, &mut fixture.observer_worker).await.unwrap().unwrap();
    drop(fixture.publications);
    timeout(WAIT_TIMEOUT, fixture.publishers.join()).await.unwrap().unwrap();

    let dump = counters.dump();
    assert!(
        counters.read_tx_by_method.lock().unwrap().contains(&("resolve_inbox_wait", 1)),
        "the workflow must observe the committed result exactly once: {dump}"
    );
    assert!(counters.workflow_connections() > 0, "the counting layer saw calls: {dump}");
    assert!(
        counters.workflow_connections() <= BUDGET_WORKFLOW_CONNECTIONS,
        "工作流取连接 budget {BUDGET_WORKFLOW_CONNECTIONS} exceeded: {dump}"
    );
    assert!(
        counters.write_tx() <= BUDGET_WRITE_TX,
        "写事务 budget {BUDGET_WRITE_TX} exceeded: {dump}"
    );
    assert!(
        counters.read_tx() <= BUDGET_READ_TX,
        "只读事务 budget {BUDGET_READ_TX} exceeded: {dump}"
    );
    assert!(
        counters.pump_scan_reads() <= BUDGET_PUMP_SCAN_READS,
        "投递泵巡检读 budget {BUDGET_PUMP_SCAN_READS} exceeded: {dump}"
    );
    assert_eq!(
        counters.coverable_lease_reads(),
        0,
        "可由回执覆盖的租约读取应为 0: {dump}"
    );
    assert_eq!(
        counters.unlabeled_lease_reads(),
        0,
        "未标记的租约读取应为 0: {dump}"
    );
    assert!(
        counters.independent_lease_reads() <= BUDGET_LEASE_READS,
        "独立类租约剩余单读 budget {BUDGET_LEASE_READS} exceeded: {dump}"
    );
    assert!(
        counters.lease_reads() <= BUDGET_LEASE_READS,
        "租约剩余单读 budget {BUDGET_LEASE_READS} exceeded: {dump}"
    );
    let parent_agents = counters.parent_revision_agents.lock().expect("parent revision log").clone();
    let child_parent_reads = parent_agents.iter().filter(|id| id.as_str() != MAIN).count();
    assert_eq!(
        child_parent_reads, 1,
        "子代理编号上的 parent_revision 读取应为 1，只来自投递泵的无回执公告，新鲜提交不读: {dump}"
    );
    assert_eq!(
        parent_agents.len(),
        PARENT_REVISION_READS,
        "无回执的 parent_revision 读取应为 {PARENT_REVISION_READS}（子代理创建投递 1，父代理结果投递与等待解除合计 1）: {dump}"
    );
    assert!(
        counters.live_lease_reads() <= BUDGET_LIVE_LEASE_READS,
        "live 通道租约读 budget {BUDGET_LIVE_LEASE_READS} exceeded: {dump}"
    );
    assert!(
        counters.step_boundary() <= BUDGET_STEP_BOUNDARY_READS,
        "步边界版本单读 budget {BUDGET_STEP_BOUNDARY_READS} exceeded: {dump}"
    );
    assert!(
        counters.device_auth() <= BUDGET_DEVICE_AUTH_READS,
        "设备授权单读 budget {BUDGET_DEVICE_AUTH_READS} exceeded: {dump}"
    );
    Ok(())
}
