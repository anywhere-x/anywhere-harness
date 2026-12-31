//! Local, opt-in timing evidence for the database benchmark.

use std::{
    collections::HashMap,
    ffi::OsStr,
    io::{self, Write},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[cfg(feature = "database-contract-tests")]
use std::sync::atomic::{AtomicU64, Ordering};

use anywhere_engine_runtime::{
    execution::RunHttpWait, model_http::HttpWaitKind, run_state::RunIdentity,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

#[cfg(feature = "database-contract-tests")]
pub(crate) mod device;
pub(crate) mod observe;
mod sql;
mod workflow;

pub(crate) use sql::StoreCall;
use anywhere_engine_store::store::LeaseReadPurpose;
use workflow::{Child, HandoffRecord, Workflow};

pub(crate) const PRODUCT_ID: &str = "engine-benchmark";
const PREFIX: &str = "ENGINE_BENCH_V1 ";
const MAX_PENDING: usize = 512;
const MAX_WAITS: usize = 32;
const MAX_WORKFLOW_WAITS: usize = 128;
const PENDING_LIFETIME: Duration = Duration::from_secs(600);
type Key = [u8; 32];

/// What a slow wave could be waiting on. Each name is a fixed vocabulary item
/// declared here by the producer: a reader subtracts one wave's counters from
/// the next and never infers meaning from a name it does not know. These are
/// process-local and monotonic for the life of the engine process; they ride
/// the process-level probe, never a Run record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitKind {
    /// A Redis observation command waiting for its lane's connection slot.
    /// Read, Publish and Lease share this counter; Publish and Lease are the
    /// single-slot lanes, and Publish is the one every docs and live write takes.
    RedisSlot,
    /// The same command waiting for a factory-wide observation capacity permit.
    RedisCapacity,
    /// A wake hint sitting in the dispatcher queue, from acceptance until the
    /// moment its target actually launches. Its only sampler is the dispatcher's
    /// `wait_sample` call, which exists under `database-contract-tests` like
    /// `wait_sample` itself; the variant is built on the same condition so the
    /// plain bin defines no counter nothing samples.
    #[cfg(feature = "database-contract-tests")]
    WakeQueue,
    /// The Run task's final wait for its own RunLive worker to drain, which holds
    /// the dispatcher slot until every confirmed commit is published.
    LiveJoin,
    /// W13: one delivery waiting for its session's local admission gate before
    /// the pump applies it (the same gate a Run commit takes for that session).
    DeliverAdmission,
    /// W13: one delivery's whole apply call as the pump sees it. Inside it: the
    /// routing read, the wait for its group, and the group write transaction.
    /// The pump cannot see those three apart; this is their sum per delivery.
    DeliverApply,
    /// W13: the separate write transaction that ends the target's Inbox wait,
    /// run by the pump right after the apply commits. Zero samples in a wave
    /// means no delivery found a wait to end (or none ran).
    DeliverResolve,
    /// W13: one delivery end to end, from the pump starting `deliver` to its
    /// effect being applied. The four counters above are parts of this one, so
    /// `whole - (admission + apply + resolve)` is the pump's own unattributed time.
    DeliverWhole,
    /// W13: one hint waiting in the publication queue and then on the bus's
    /// single publish. `wake_queue` starts only once the dispatcher has the
    /// hint; this is what happens before that.
    HintForward,
}

#[cfg(feature = "database-contract-tests")]
const WAIT_COUNTERS: &[WaitKind] = &[
    WaitKind::RedisSlot,
    WaitKind::RedisCapacity,
    WaitKind::WakeQueue,
    WaitKind::LiveJoin,
    WaitKind::DeliverAdmission,
    WaitKind::DeliverApply,
    WaitKind::DeliverResolve,
    WaitKind::DeliverWhole,
    WaitKind::HintForward,
];

#[cfg(feature = "database-contract-tests")]
impl WaitKind {
    fn name(self) -> &'static str {
        match self {
            Self::RedisSlot => "redis_slot",
            Self::RedisCapacity => "redis_capacity",
            Self::WakeQueue => "wake_queue",
            Self::LiveJoin => "live_join",
            Self::DeliverAdmission => "deliver_admission",
            Self::DeliverApply => "deliver_apply",
            Self::DeliverResolve => "deliver_resolve",
            Self::DeliverWhole => "deliver_whole",
            Self::HintForward => "hint_forward",
        }
    }
}

/// One monotonic wait counter. `max` is a high-water mark, so a wave reports
/// the longest single wait that ended inside it only when that wait is also
/// the longest so far; a reader treats it as a floor unless it reset.
#[cfg(feature = "database-contract-tests")]
#[derive(Default)]
struct WaitTotals {
    count: AtomicU64,
    total_ns: AtomicU64,
    max_ns: AtomicU64,
}

#[cfg(feature = "database-contract-tests")]
#[derive(Serialize)]
struct WaitSample {
    count: u64,
    total_ns: u64,
    max_ns: u64,
}

pub(crate) struct Trace {
    node_id: String,
    origin: Instant,
    pending: Mutex<PendingRuns>,
    store_timing: bool,
    workflow: bool,
    #[cfg(feature = "database-contract-tests")]
    waits: [WaitTotals; WAIT_COUNTERS.len()],
    #[cfg(feature = "database-contract-tests")]
    depths: Mutex<QueueDepths>,
    /// W13: counters that are not durations of an awaited future, so they do
    /// not fit `WaitKind`: how many pages the pump read, how long each read
    /// took and how many rows it returned, and how many deliveries went
    /// through the group path with how many members.
    #[cfg(feature = "database-contract-tests")]
    pump: Mutex<PumpTotals>,
}

#[derive(Default)]
struct PendingRuns {
    main: HashMap<Key, Pending>,
    child_parents: HashMap<Key, Key>,
}

struct Pending {
    admission: Key,
    admitted_ns: u64,
    admission_committed_ns: Option<u64>,
    main: MeasuredRun,
    unambiguous: bool,
    workflow: Option<Workflow>,
    sql_samples: Vec<sql::Sample>,
    sql_samples_truncated: bool,
    /// `lease_status` reads by purpose, counted per admission scope so parent
    /// and child reads both land on the session's record (step 0.4).
    lease_reads: LeaseReads,
}

#[derive(Default, Serialize)]
struct LeaseReads {
    receipt_coverable: u64,
    independent: u64,
}

impl LeaseReads {
    fn count(&mut self, purpose: LeaseReadPurpose) {
        match purpose {
            LeaseReadPurpose::ReceiptCoverable => self.receipt_coverable += 1,
            LeaseReadPurpose::Independent => self.independent += 1,
        }
    }

    fn is_empty(&self) -> bool {
        self.receipt_coverable == 0 && self.independent == 0
    }
}

#[derive(Default)]
struct MeasuredRun {
    execution: Option<(Key, u64)>,
    terminal_ns: Option<u64>,
    waits: Vec<Wait>,
}

#[derive(Serialize)]
struct Wait {
    kind: &'static str,
    start_ns: u64,
    end_ns: u64,
}

#[derive(Serialize)]
struct ChildRecord {
    execution: String,
    run_bound_ns: u64,
    terminal_ns: u64,
    handoff: HandoffRecord,
}

#[derive(Serialize)]
struct Record<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    node_id: &'a str,
    admission: String,
    execution: String,
    admitted_ns: u64,
    admission_committed_ns: u64,
    run_bound_ns: u64,
    terminal_ns: u64,
    external_waits: Vec<Wait>,
    waits_complete: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    children: Vec<ChildRecord>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    sql_samples: Vec<sql::Sample>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    sql_samples_truncated: bool,
    #[serde(skip_serializing_if = "LeaseReads::is_empty")]
    lease_status_reads: LeaseReads,
}

impl Trace {
    pub(crate) fn from_env(node_id: &str) -> Option<Arc<Self>> {
        if !cfg!(feature = "database-contract-tests")
            || std::env::var_os("ANYWHERE_ENGINE_BENCH_TRACE").as_deref() != Some(OsStr::new("1"))
            || node_id.is_empty()
            || node_id.len() > 128
            || !node_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return None;
        }
        let mut trace = Self::new(node_id, Instant::now());
        trace.store_timing = std::env::var_os("ANYWHERE_ENGINE_BENCH_STORE_TIMING").as_deref()
            == Some(OsStr::new("1"));
        trace.workflow = std::env::var_os("ANYWHERE_ENGINE_BENCH_WORKFLOW").as_deref()
            == Some(OsStr::new("1"));
        let trace = Arc::new(trace);
        #[cfg(feature = "database-contract-tests")]
        install_process_sink(&trace);
        Some(trace)
    }

    #[cfg(all(test, feature = "database-contract-tests"))]
    pub(crate) fn for_test(node_id: &str) -> Arc<Self> {
        Arc::new(Self::new(node_id, Instant::now()))
    }

    fn new(node_id: &str, origin: Instant) -> Self {
        Self {
            node_id: node_id.to_owned(),
            origin,
            pending: Mutex::new(PendingRuns::default()),
            store_timing: false,
            workflow: false,
            #[cfg(feature = "database-contract-tests")]
            waits: Default::default(),
            #[cfg(feature = "database-contract-tests")]
            depths: Mutex::new(QueueDepths::default()),
            #[cfg(feature = "database-contract-tests")]
            pump: Mutex::new(PumpTotals::default()),
        }
    }

    pub(crate) fn workflow(&self) -> bool {
        self.workflow
    }

    /// Record one wait of `nanos` under a declared name. Safe from any task;
    /// a duration that does not fit is clamped, never wrapped.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn wait_sample(&self, kind: WaitKind, nanos: u64) {
        // `WAIT_COUNTERS` lists the variants in declaration order, so the
        // discriminant is the counter's index; the assertion below pins that.
        let totals = &self.waits[kind as usize];
        totals.count.fetch_add(1, Ordering::Relaxed);
        totals.total_ns.fetch_add(nanos, Ordering::Relaxed);
        totals.max_ns.fetch_max(nanos, Ordering::Relaxed);
    }

    /// Raise the dispatcher gauges' high-water marks. The dispatcher calls
    /// this after each of its loops. The pump's two gauges are raised
    /// separately by `report_pump_depths`, so this call never lowers them:
    /// `raise` takes a maximum, and a gauge this call does not name is zero.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn report_depths(&self, seen: QueueDepths) {
        self.depths.lock().expect("trace queue depths").raise(&seen);
    }

    /// W13: raise only the delivery pump's two gauges. The pump calls this
    /// after each of its loops; the dispatcher's three gauges are untouched
    /// because the unseen ones are zero and never lower a mark.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn report_pump_depths(&self, active: usize, pending: usize) {
        self.depths.lock().expect("trace queue depths").raise(&QueueDepths {
            pending_wakes: 0, active: 0, deferred_wakes: 0, pump_active: active, pump_pending: pending,
        });
    }

    /// The dispatcher gauges' high-water marks since the last read, then start
    /// the marks from zero for the next wave. The probe calls this once.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn queue_depths(&self) -> QueueDepths {
        std::mem::take(&mut *self.depths.lock().expect("trace queue depths"))
    }

    /// W13: one page read by the delivery pump. `nanos` is the whole read
    /// (boundary query when the scan opens, then the reservation query); `rows`
    /// is how many reserved rows came back, zero for an empty page.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn pump_page(&self, nanos: u64, rows: usize) {
        let mut pump = self.pump.lock().expect("trace pump totals");
        let page = &mut pump.page;
        page.count = page.count.saturating_add(1);
        page.total_ns = page.total_ns.saturating_add(nanos);
        page.max_ns = page.max_ns.max(nanos);
        let rows = u64::try_from(rows).unwrap_or(u64::MAX);
        page.rows = page.rows.saturating_add(rows);
        page.max_rows = page.max_rows.max(rows);
    }

    /// W13: the pump's page-read totals since the last probe read, then start
    /// them from zero. A gauge-and-counter hybrid: `rows` and `count` are
    /// monotonic within a wave and reset on read, like the queue gauges.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn pump_page_totals(&self) -> PumpPageTotals {
        std::mem::take(&mut *self.pump.lock().expect("trace pump totals")).page
    }

    #[cfg(feature = "database-contract-tests")]
    /// Every declared counter, in declaration order. A reader relies on the
    /// same vocabulary on both ends of a wave.
    pub(crate) fn wait_counters(&self) -> serde_json::Map<String, serde_json::Value> {
        WAIT_COUNTERS
            .iter()
            .enumerate()
            .map(|(index, wait)| {
                let totals = &self.waits[index];
                (
                    wait.name().to_owned(),
                    serde_json::to_value(WaitSample {
                        count: totals.count.load(Ordering::Relaxed),
                        total_ns: totals.total_ns.load(Ordering::Relaxed),
                        max_ns: totals.max_ns.load(Ordering::Relaxed),
                    })
                    .expect("a wait sample is three integers"),
                )
            })
            .collect()
    }
}

#[cfg(feature = "database-contract-tests")]
pub(crate) fn nanos_since(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// W13: the delivery pump's page reads, kept apart from the wait counters
/// because a page read is work the pump does, not a wait it suffers, and
/// because it carries a row count. Read and reset by each probe.
#[cfg(feature = "database-contract-tests")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct PumpPageTotals {
    pub(crate) count: u64,
    pub(crate) total_ns: u64,
    pub(crate) max_ns: u64,
    /// Reserved rows returned, summed over every page.
    pub(crate) rows: u64,
    /// The largest single page.
    pub(crate) max_rows: u64,
}

#[cfg(feature = "database-contract-tests")]
#[derive(Default)]
struct PumpTotals {
    page: PumpPageTotals,
}

/// The dispatcher's queue depths, a gauge the engine samples rather than
/// counts. A gauge moves both ways, so the trace keeps the high-water mark of
/// each depth since the last probe read it: that mark is what one wave reports,
/// and reading it starts the next wave's mark from zero again.
#[cfg(feature = "database-contract-tests")]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct QueueDepths {
    /// Wake hints accepted but not yet looked up or launched.
    pub(crate) pending_wakes: usize,
    /// Run advancement tasks in flight.
    pub(crate) active: usize,
    /// Targets whose wake arrived while active and that need a recheck on exit.
    pub(crate) deferred_wakes: usize,
    /// W13: deliveries the pump has started and not yet finished (`deliver` in
    /// flight). The ceiling is the pump's lane count, 24 on a parallel store.
    pub(crate) pump_active: usize,
    /// W13: reserved rows the pump holds that have not started, because every
    /// lane is busy or their session already has a row in flight.
    pub(crate) pump_pending: usize,
}

#[cfg(feature = "database-contract-tests")]
impl QueueDepths {
    fn raise(&mut self, seen: &Self) {
        self.pending_wakes = self.pending_wakes.max(seen.pending_wakes);
        self.active = self.active.max(seen.active);
        self.deferred_wakes = self.deferred_wakes.max(seen.deferred_wakes);
        self.pump_active = self.pump_active.max(seen.pump_active);
        self.pump_pending = self.pump_pending.max(seen.pump_pending);
    }
}

impl Trace {
    /// `admitted_at` is captured on HTTP entry, before auth. Register after decoding the
    /// bench fixture request and before the admission transaction (and potential patrol wake).
    pub(crate) fn begin(&self, session: &str, agent: &str, request: &str, admitted_at: Instant) {
        let Some(admitted_ns) = self.nanos(admitted_at) else {
            return;
        };
        let scope = key(&[session, agent]);
        let admission = key(&[session, agent, request]);
        let Ok(mut pending) = self.pending.lock() else {
            return;
        };
        if let Some(existing) = pending.main.get_mut(&scope) {
            // Two candidates for the same agent leave the execution/admission join ambiguous.
            existing.unambiguous = false;
            return;
        }
        let mut evicted = None;
        if pending.main.len() >= MAX_PENDING {
            // Missing callbacks may leave completed workflows queued until shutdown.
            // Prefer emitting the oldest such record to dropping a fresh admission.
            let oldest_complete = pending.main.iter()
                .filter(|(_, entry)| entry.ready())
                .min_by_key(|(_, entry)| entry.admitted_ns)
                .map(|(key, _)| *key);
            evicted = oldest_complete.and_then(|scope| pending.remove(&scope));
            if let Some(oldest) = Instant::now().checked_sub(PENDING_LIFETIME).and_then(|time| self.nanos(time)) {
                let PendingRuns { main, child_parents } = &mut *pending;
                main.retain(|_, entry| entry.admitted_ns >= oldest || entry.ready());
                child_parents.retain(|_, parent| main.contains_key(parent));
            }
        }
        if pending.main.len() < MAX_PENDING {
            pending.main.insert(
                scope,
                Pending {
                    admission,
                    admitted_ns,
                    admission_committed_ns: None,
                    main: MeasuredRun::default(),
                    unambiguous: true,
                    workflow: self.workflow.then(Workflow::default),
                    sql_samples: Vec::new(),
                    sql_samples_truncated: false,
                    lease_reads: LeaseReads::default(),
                },
            );
        }
        drop(pending);
        self.emit(evicted.and_then(|entry| self.record(entry)));
    }

    /// Only a first Delivered receipt may confirm an admission.
    pub(crate) fn confirmed(&self, session: &str, agent: &str, request: &str) {
        self.emit(self.confirm_at(session, agent, request, Instant::now()));
    }

    fn confirm_at(
        &self,
        session: &str,
        agent: &str,
        request: &str,
        arrived: Instant,
    ) -> Option<Record<'_>> {
        let receipt_ns = self.nanos(arrived)?;
        let scope = key(&[session, agent]);
        let admission = key(&[session, agent, request]);
        let completed = {
            let mut pending = self.pending.lock().ok()?;
            let entry = pending.main.get_mut(&scope)?;
            if entry.admission != admission {
                entry.unambiguous = false;
                return None;
            }
            if entry.admission_committed_ns.is_some() || receipt_ns < entry.admitted_ns {
                entry.unambiguous = false;
            } else {
                entry.admission_committed_ns = Some(receipt_ns);
            }
            pending.take_completed(&scope)?
        };
        self.record(completed)
    }

    pub(crate) fn rejected(&self, session: &str, agent: &str, request: &str) {
        let scope = key(&[session, agent]);
        let admission = key(&[session, agent, request]);
        if let Ok(mut pending) = self.pending.lock()
            && pending.main.get(&scope).is_some_and(|entry| {
                entry.admission_committed_ns.is_none() && entry.admission == admission
            })
        {
            pending.remove(&scope);
        }
    }

    /// Bind from a newly Started Store receipt. Patrol can bind before the HTTP task
    /// processes its Delivered receipt, so keep these transitions independent.
    pub(crate) fn bind(&self, session: &str, agent: &str, run: &str, is_main: bool) {
        self.bind_opened_at(session, agent, run, is_main, Instant::now());
    }

    fn bind_opened_at(&self, session: &str, agent: &str, run: &str, is_main: bool, arrived: Instant) {
        let Some(bound_ns) = self.nanos(arrived) else {
            return;
        };
        let scope = key(&[session, agent]);
        let execution = key(&[session, agent, run]);
        let Ok(mut pending) = self.pending.lock() else { return };
        if !self.workflow || is_main {
            if let Some(entry) = pending.main.get_mut(&scope) {
                if entry.main.execution.is_some() || bound_ns < entry.admitted_ns {
                    entry.unambiguous = false;
                } else {
                    entry.main.execution = Some((execution, bound_ns));
                }
            }
        } else if let Some(parent) = pending.child_parents.get(&scope).copied()
            && let Some(entry) = pending.main.get_mut(&parent)
            && let Some(child) = entry.child_mut()
            && child.run.execution.is_none()
        {
            // The first Start owns this slot; a subsequent Run must never
            // contribute waits or a terminal to the original parent's trace.
            child.run.execution = Some((execution, bound_ns));
        }
    }

    /// Stage the exact effect before submitting its Store transaction. A concurrent pump
    /// may see the durable effect before this task receives its commit acknowledgement.
    pub(crate) fn stage_child(&self, run: &RunIdentity, child_agent: &str) {
        let (scope, execution) = run_keys(run);
        let child_scope = key(&[&run.session_id, child_agent]);
        let Ok(mut pending) = self.pending.lock() else { return };
        let duplicate = pending.child_parents.contains_key(&child_scope);
        let Some(entry) = pending.main.get_mut(&scope).filter(|entry| entry.main.matches(&execution)) else { return };
        let Some(workflow) = entry.workflow.as_mut() else { return };
        if duplicate || workflow.child.is_some() {
            entry.unambiguous = false;
            return;
        }
        workflow.child = Some(Child::new(child_scope));
        pending.child_parents.insert(child_scope, scope);
    }

    pub(crate) fn accept_child(&self, run: &RunIdentity, child_agent: &str) {
        let child_scope = key(&[&run.session_id, child_agent]);
        self.with_run(run, |entry, is_child| {
            if !is_child && let Some(child) = entry.child_mut().filter(|child| child.scope == child_scope) {
                child.accepted = true;
            }
        });
    }

    pub(crate) fn model_http_wait(&self, event: RunHttpWait<'_>) {
        let p4_head = self.workflow && event.step.get() == 4 && event.attempt == 1
            && event.wait.kind == HttpWaitKind::ResponseHead;
        self.transport_wait(event.run, "model", event.wait.start, event.wait.end, p4_head);
    }

    /// The transport supplies actual external I/O interval boundaries on this process clock.
    #[cfg(any(test, feature = "database-contract-tests"))]
    pub(crate) fn http_wait(&self, run: &RunIdentity, kind: &'static str, start: Instant, end: Instant) {
        self.transport_wait(run, kind, start, end, false);
    }

    fn transport_wait(&self, run: &RunIdentity, kind: &'static str, start: Instant, end: Instant, p4_head: bool) {
        let span = self.nanos(start).zip(self.nanos(end));
        let limit = if self.workflow { MAX_WORKFLOW_WAITS } else { MAX_WAITS };
        self.with_run(run, |entry, is_child| {
            let admitted_ns = entry.admitted_ns;
            let member = entry.member_mut(is_child);
            if let Some((start_ns, end_ns)) = span
                && admitted_ns < start_ns
                && start_ns < end_ns
                && member.terminal_ns.is_none()
                && member.waits.len() < limit
            {
                member.waits.push(Wait { kind, start_ns, end_ns });
                if p4_head && !is_child && let Some(workflow) = &mut entry.workflow {
                    // A single send may wait more than once before its response head.
                    workflow.p4_response_head_pending_ns.get_or_insert(start_ns);
                }
            } else {
                entry.unambiguous = false;
            }
        });
    }

    /// Retries, unknown outcomes, and unmeasured external I/O leave incomplete timing.
    pub(crate) fn incomplete(&self, run: &RunIdentity) {
        self.with_run(run, |entry, _| entry.unambiguous = false);
    }

    /// One `lease_status` read with its purpose (step 0.4). Counted on the
    /// admission scope so parent and child reads share the session's record;
    /// an untraced scope contributes nothing and never fails the read.
    pub(crate) fn lease_read(&self, session: &str, agent: &str, purpose: LeaseReadPurpose) {
        let scope = key(&[session, agent]);
        if let Ok(mut pending) = self.pending.lock() {
            let scope = pending.child_parents.get(&scope).copied()
                .unwrap_or(scope);
            if let Some(entry) = pending.main.get_mut(&scope) {
                entry.lease_reads.count(purpose);
            }
        }
    }

    fn with_run(&self, run: &RunIdentity, update: impl FnOnce(&mut Pending, bool)) {
        let (scope, execution) = run_keys(run);
        if let Ok(mut pending) = self.pending.lock()
            && let Some((entry, is_child)) = pending.member_mut(&scope, &execution)
        {
            update(entry, is_child);
        }
    }

    /// Call at the direct successful RunEnded receipt. Its Journal sequence
    /// identifies the ReturnResult staged in the same transaction, if any.
    pub(crate) fn finish(&self, run: &RunIdentity, return_result_seq: Option<u64>) {
        self.emit(self.finish_receipt_at(run, Instant::now(), return_result_seq));
    }

    fn finish_receipt_at(
        &self,
        run: &RunIdentity,
        terminal_at: Instant,
        return_result_seq: Option<u64>,
    ) -> Option<Record<'_>> {
        let terminal_ns = self.nanos(terminal_at)?;
        let (scope, execution) = run_keys(run);
        let completed = {
            let mut pending = self.pending.lock().ok()?;
            let parent = pending.child_parents.get(&scope).copied();
            let (entry, is_child) = pending.member_mut(&scope, &execution)?;
            let member = entry.member_mut(is_child);
            let duplicate = member.terminal_ns.is_some();
            if duplicate {
                entry.unambiguous = false;
            } else {
                member.terminal_ns = Some(terminal_ns);
            }
            if is_child {
                entry.child_mut()?.returned(run, return_result_seq, duplicate);
            }
            pending.take_completed(if is_child { parent.as_ref()? } else { &scope })?
        };
        self.record(completed)
    }

    /// The worker joins have drained possible late receipts. Retain end-to-end
    /// evidence and explicitly surface any handoff points that never arrived.
    pub(crate) fn flush(&self) {
        let entries = {
            let Ok(mut pending) = self.pending.lock() else { return };
            std::mem::take(&mut *pending).main
        };
        for (_, entry) in entries {
            self.emit(self.record(entry));
        }
    }

    fn record(&self, entry: Pending) -> Option<Record<'_>> {
        let terminal_ns = entry.main.terminal_ns?;
        let (execution, run_bound_ns) = entry.main.execution?;
        let admission_committed_ns = entry.admission_committed_ns?;
        if terminal_ns <= entry.admitted_ns || terminal_ns < run_bound_ns {
            return None;
        }
        let mut waits_complete = entry.unambiguous && entry.main.valid_waits();
        let mut waits = entry.main.waits;
        let mut children = Vec::new();
        if let Some(workflow) = entry.workflow {
            let handoff = workflow.record();
            waits_complete &= workflow.valid_park();
            if let Some(child) = workflow.child.filter(|child| child.accepted) {
                waits_complete &= child.has_return() && child.run.valid_waits()
                    && child.run.waits.iter().all(|wait| wait.end_ns < terminal_ns);
                if let Some((execution, bound)) = child.run.execution
                    && let Some(end) = child.run.terminal_ns
                    && run_bound_ns <= bound && bound < end
                    && let Some(handoff) = handoff
                {
                    children.push(ChildRecord { execution: hex(&execution), run_bound_ns: bound, terminal_ns: end, handoff });
                } else {
                    waits_complete = false;
                }
                waits.extend(child.run.waits);
            } else {
                waits_complete = false;
            }
        }
        Some(Record {
            kind: "run",
            node_id: &self.node_id,
            admission: hex(&entry.admission),
            execution: hex(&execution),
            admitted_ns: entry.admitted_ns,
            admission_committed_ns,
            run_bound_ns,
            terminal_ns,
            external_waits: waits,
            waits_complete,
            children,
            sql_samples: entry.sql_samples,
            sql_samples_truncated: entry.sql_samples_truncated,
            lease_status_reads: entry.lease_reads,
        })
    }

    fn nanos(&self, at: Instant) -> Option<u64> {
        at.checked_duration_since(self.origin)?.as_nanos().try_into().ok()
    }

    fn emit(&self, record: Option<Record<'_>>) {
        if let Some(record) = record
            && let Ok(json) = serde_json::to_string(&record)
        {
            // An unavailable log stream never changes Run behavior or durable facts.
            let _ = writeln!(io::stderr().lock(), "{PREFIX}{json}");
        }
    }
}

impl PendingRuns {
    fn member_mut(&mut self, scope: &Key, execution: &Key) -> Option<(&mut Pending, bool)> {
        if let Some(parent) = self.child_parents.get(scope)
            && let Some(entry) = self.main.get(parent)
            && entry.workflow.as_ref()?.child.as_ref()?.run.matches(execution)
        {
            return self.main.get_mut(parent).map(|entry| (entry, true));
        }
        self.main.get_mut(scope).filter(|entry| entry.main.matches(execution)).map(|entry| (entry, false))
    }

    fn remove(&mut self, scope: &Key) -> Option<Pending> {
        let entry = self.main.remove(scope)?;
        if let Some(child) = entry.workflow.as_ref().and_then(|workflow| workflow.child.as_ref()) {
            self.child_parents.remove(&child.scope);
        }
        Some(entry)
    }

    fn take_completed(&mut self, scope: &Key) -> Option<Pending> {
        let entry = self.main.get(scope)?;
        if entry.ready() && !entry.workflow.as_ref().is_some_and(Workflow::awaiting_receipts) {
            self.remove(scope)
        } else {
            None
        }
    }
}

impl Pending {
    fn ready(&self) -> bool {
        self.admission_committed_ns.is_some() && self.main.terminal_ns.is_some() && self.main.execution.is_some()
    }

    fn child_mut(&mut self) -> Option<&mut Child> {
        self.workflow.as_mut()?.child.as_mut()
    }

    fn member_mut(&mut self, is_child: bool) -> &mut MeasuredRun {
        if is_child {
            &mut self.child_mut().expect("the traced child is bound").run
        } else {
            &mut self.main
        }
    }
}

impl MeasuredRun {
    fn matches(&self, execution: &Key) -> bool {
        self.execution.is_some_and(|(key, _)| key == *execution)
    }

    fn valid_waits(&self) -> bool {
        let Some((_, bound)) = self.execution else { return false };
        let Some(terminal) = self.terminal_ns else { return false };
        !self.waits.is_empty() && self.waits.iter().all(|wait| bound <= wait.start_ns && wait.end_ns < terminal)
    }
}

fn run_keys(run: &RunIdentity) -> (Key, Key) {
    let session = run.session_id.as_str();
    let agent = run.agent_id.as_str();
    (key(&[session, agent]), key(&[session, agent, &run.run_id]))
}

fn key(parts: &[&str]) -> Key {
    let json = serde_json::to_vec(parts).expect("string slices serialize as JSON");
    Sha256::digest(json).into()
}

fn hex(key: &Key) -> String {
    const DIGITS: &[u8] = b"0123456789abcdef";
    let mut text = String::with_capacity(64);
    for byte in key {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 15)]));
    }
    text
}

/// The one process-level trace, if any, for components that never see a `Trace`
/// (the Redis connection factory, the dispatcher). A component calls one of the
/// `waited`/`queued` functions below from a single `#[cfg]`-wrapped line; with
/// the feature off every one of them compiles to nothing.
#[cfg(feature = "database-contract-tests")]
static PROCESS_TRACE: std::sync::OnceLock<Arc<Trace>> = std::sync::OnceLock::new();

#[cfg(feature = "database-contract-tests")]
fn install_process_sink(trace: &Arc<Trace>) {
    let _ = PROCESS_TRACE.set(trace.clone());
}


/// Await `future` and record its whole duration under `kind`, whichever way it
/// ends. A producer wraps one await with this; nothing else at that site changes.
#[cfg(feature = "database-contract-tests")]
pub(crate) async fn timed<T>(kind: WaitKind, future: impl std::future::Future<Output = T>) -> T {
    timed_on(PROCESS_TRACE.get().map(|trace| trace.as_ref()), kind, future).await
}

/// The same, for a producer that already holds its trace (the delivery pump,
/// which is handed one). `None` reads no clock and keeps no counter, so a
/// pump without a trace times nothing, exactly as a build without the feature.
#[cfg(feature = "database-contract-tests")]
pub(crate) async fn timed_on<T>(trace: Option<&Trace>, kind: WaitKind, future: impl std::future::Future<Output = T>) -> T {
    let Some(trace) = trace else { return future.await };
    let started = Instant::now();
    let result = future.await;
    trace.wait_sample(kind, nanos_since(started));
    result
}

/// Without the trace feature this is the identity on the future: no clock is
/// read, no counter exists, and the inlined body is the bare `await`.
#[cfg(not(feature = "database-contract-tests"))]
#[inline]
pub(crate) async fn timed<T>(_kind: WaitKind, future: impl std::future::Future<Output = T>) -> T {
    future.await
}

#[cfg(not(feature = "database-contract-tests"))]
#[inline]
pub(crate) async fn timed_on<T>(_trace: Option<&Trace>, _kind: WaitKind, future: impl std::future::Future<Output = T>) -> T {
    future.await
}

#[cfg(test)]
#[path = "bench_trace/tests.rs"]
mod tests;
