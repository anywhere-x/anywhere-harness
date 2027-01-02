//! One bounded dispatcher per node. Wakeups are hints; committed Store state decides.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use anywhere_engine_core::{PortError, PortFuture};
use anywhere_engine_runtime::{
    execution::{
        AdvanceOutcome, AdvanceTarget, DispatchFence, ResponsesRunModel, RunHttpWait,
        RunHints, RunProgressEvent, RunProgressKind, StopHint, advance_with_stop_hints,
    },
    model_http::ResponsesClient,
    model_port::ModelPolicy,
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::store::{
    ApprovalDispatchScope, BlockRun, ChildDispatchScope, ConfigProvenance, ConfigProvenanceScope,
    LeaseToken, ProductStatus, RunnableCursor, RunnablePage, StoreError, WakeLookup, WakeTarget,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::{Id, JoinHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval, interval_at, sleep},
};

use crate::{
    ai_review::{AiReviewService, AiReviewSubmitter},
    bench_trace::Trace,
    bus_publication::Publications,
    device_tools::{DeviceAuthority, DevicePrincipal, DeviceTools},
    engine_store::EngineStore,
    maintenance::{DeliveryWake, ProgressRetirements, background_process::BackgroundProcessWake},
    message_bus::{HINT_CAPACITY, Hint, SharedMessageBus},
    observed_store::ObservedStore,
    pre_compact::{HookDiagnostics, PreCompactHttp, RunDiagnostic},
    recovery::RecoveryBarrier,
    run_live::{ObservationRepair, RunLive},
    secrets::SecretCodec,
    shutdown,
};

/// Keys drained from the hint queue and resolved per `wake_targets` call. A batch
/// bound, not a concurrency bound: it keeps arrivals at the SQL round trip spread.
const WAKE_BATCH_SIZE: usize = 64;
// Bound SQL fan-out even when the node admits thousands of active Runs.
const MAX_WAKE_PAGES: usize = 4;
const MIN_PATROL_RECHECK_BATCH: usize = 8;
const PATROL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Counts {
    active: usize,
    pending_wakes: usize,
    patrol_rounds: u64,
    patrol_failures: u64,
    notifications_discarded: u64,
    execution_failures: u64,
    last_patrol: Option<Instant>,
}

#[derive(Clone)]
pub(crate) struct LocalWakeSender {
    sender: mpsc::Sender<TargetKey>,
    counts: Arc<Mutex<Counts>>,
    max_active: usize,
}

impl LocalWakeSender {
    pub(crate) fn channel(max_active: usize) -> (Self, mpsc::Receiver<TargetKey>) {
        let (sender, receiver) = mpsc::channel(HINT_CAPACITY);
        (Self { sender, counts: Arc::default(), max_active }, receiver)
    }

    pub(crate) fn try_wake(&self, hint: &Hint) -> bool {
        let Hint::Wake { product_id, session_id, agent_id } = hint else { return false };
        let counts = self.counts.lock().expect("dispatcher counters");
        let queued = self.sender.max_capacity() - self.sender.capacity();
        // This is a routing estimate. The dispatcher still owns its run slots.
        if counts.active + counts.pending_wakes + queued >= self.max_active {
            return false;
        }
        self.sender.try_send(TargetKey {
            product_id: product_id.clone(),
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
        }).is_ok()
    }
}

pub(crate) struct Scheduler {
    counts: Arc<Mutex<Counts>>,
    holder: Arc<str>,
    pre_compact: Arc<PreCompactHttp>,
}

pub(crate) struct SchedulerSnapshot {
    pub(crate) active: usize,
    pub(crate) patrol_rounds: u64,
    pub(crate) patrol_failures: u64,
    pub(crate) notifications_discarded: u64,
    pub(crate) execution_failures: u64,
    pub(crate) patrol_age_s: Option<f64>,
}

pub(crate) struct SchedulerResources {
    pub(crate) log: Arc<crate::process_log::ProcessLog>,
    /// Recovery startup budget, separate from Run slots held through model waits.
    pub(crate) patrol_openings: usize,
    pub(crate) secrets: Arc<SecretCodec>,
    pub(crate) bus: SharedMessageBus,
    pub(crate) publications: Publications,
    pub(crate) retirements: ProgressRetirements,
    pub(crate) delivery_wake: DeliveryWake,
    pub(crate) background_process_wake: BackgroundProcessWake,
    pub(crate) trace: Option<Arc<Trace>>,
    pub(crate) device_tools: DeviceTools,
    /// `server.max_active_runs`: in-flight Run advancement tasks on this node. A Run
    /// holds its slot through model and device waits, so an orchestration load needs
    /// roughly parent + child Runs per session. The loader bounds it to `1..=512`.
    pub(crate) local_wakes: (LocalWakeSender, mpsc::Receiver<TargetKey>),
}

impl Scheduler {
    pub(crate) fn start<S: EngineStore>(
        store: S,
        resources: SchedulerResources,
        stopping: watch::Receiver<bool>,
        recovery: RecoveryBarrier,
        holder: Arc<str>,
    ) -> Result<(Self, JoinHandle<()>), &'static str> {
        let client = ResponsesClient::new().map_err(|_| "cannot initialize model HTTP client")?;
        let policy = ModelPolicy::new(client).with_forwarding(resources.secrets.clone());
        let tools = resources.device_tools;
        let pre_compact = Arc::new(PreCompactHttp::new()?);
        let (local_wakes, wakes) = resources.local_wakes;
        let counts = local_wakes.counts.clone();
        let (ai_reviewer, review_worker) = AiReviewService::start(
            store.clone(), policy.clone(), resources.secrets.clone(), resources.publications.clone(), stopping.clone(),
        );
        let (diagnostics, mut lines) = mpsc::channel::<String>(1024);
        let log = resources.log;
        let writer = tokio::spawn(async move {
            while let Some(line) = lines.recv().await {
                let log = log.clone();
                tokio::task::spawn_blocking(move || {
                    use std::io::Write;
                    let _ = writeln!(std::io::stderr().lock(), "{line}");
                    log.mirror(&line);
                }).await.expect("compaction diagnostic writer panicked");
            }
        });
        let dispatcher = Dispatcher {
            diagnostics,
            store,
            max_active: local_wakes.max_active,
            secrets: resources.secrets.clone(),
            publications: resources.publications,
            retirements: resources.retirements,
            delivery_wake: resources.delivery_wake,
            background_process_wake: resources.background_process_wake,
            policy,
            tools,
            pre_compact: pre_compact.clone(),
            ai_reviewer,
            bus: resources.bus,
            trace: resources.trace,
            holder: holder.clone(),
            counts: counts.clone(),
            stopping,
            running: JoinSet::new(),
            patrol_cursor: None,
            patrol_pending: VecDeque::new(),
            patrol_freshness: PageFreshness::New,
            openings: Arc::new(Semaphore::new(resources.patrol_openings)),
            queued_wakes: VecDeque::new(),
            queued_index: HashSet::new(),
            deferred_wakes: HashSet::new(),
            task_targets: HashMap::new(),
            stop_hints: StopChannels::default(),
            #[cfg(feature = "database-contract-tests")]
            wake_queued_at: HashMap::new(),
            #[cfg(feature = "database-contract-tests")]
            wake_lookup_at: HashMap::new(),
        };
        let worker = tokio::spawn(async move {
            dispatcher.run(recovery, local_wakes.sender, wakes).await;
            writer.await.expect("compaction diagnostic writer stopped unexpectedly");
            review_worker.await.expect("AI review worker stopped unexpectedly");
        });
        Ok((Self { counts, holder, pre_compact }, worker))
    }

    pub(crate) fn hook_diagnostics(&self) -> &HookDiagnostics {
        self.pre_compact.diagnostics()
    }

    /// R-04: the node's counters of engine diagnostics handed over by the Runtime.
    pub(crate) fn run_diagnostics(&self) -> Vec<RunDiagnostic> {
        self.pre_compact.run_diagnostics().snapshot()
    }

    pub(crate) fn holder(&self) -> &str {
        &self.holder
    }

    pub(crate) fn snapshot(&self) -> SchedulerSnapshot {
        let counts = self.counts.lock().expect("dispatcher counters");
        SchedulerSnapshot {
            active: counts.active,
            patrol_rounds: counts.patrol_rounds,
            patrol_failures: counts.patrol_failures,
            notifications_discarded: counts.notifications_discarded,
            execution_failures: counts.execution_failures,
            patrol_age_s: counts.last_patrol.map(|last| last.elapsed().as_secs_f64()),
        }
    }
}

/// The scheduling identity of one agent under one product. Every in-flight
/// slot, queued wake and deferred recheck is keyed by all three: the same
/// `(session_id, agent_id)` under two products is two independent scheduling
/// states. The product comes declared on the hint or on the Store's `WakeTarget`;
/// the dispatcher never derives or defaults it (MB-01, MB-07).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct TargetKey {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
}

impl TargetKey {
    #[cfg(test)]
    pub(crate) fn new(product_id: &str, session_id: &str, agent_id: &str) -> Self {
        Self {
            product_id: product_id.to_owned(),
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
        }
    }
}

type JobResult = Result<AdvanceOutcome, PortError>;
#[derive(PartialEq, Eq)]
enum PageFreshness {
    New,
    // Only this many candidates at the front can dispatch without a refresh.
    Buffered { ready: usize },
}

enum PatrolRead {
    Page(RunnablePage),
    Front(Option<WakeTarget>),
    Rechecked(Vec<WakeTarget>),
    Clock,
}
type PatrolResult = Result<PatrolRead, StoreError>;
type WakeBatch = Result<Vec<WakeTarget>, StoreError>;
struct WakeLookupResult {
    result: Result<WakeBatch, tokio::task::JoinError>,
    #[cfg(feature = "database-contract-tests")]
    keys: Arc<[TargetKey]>,
}

#[derive(Default)]
struct WakeLookups {
    tasks: JoinSet<WakeBatch>,
    // Keep the submitted keys until join, including on cancellation or panic.
    // A missing row must free its slot, just like a runnable row.
    pages: HashMap<Id, Arc<[TargetKey]>>,
}

impl WakeLookups {
    fn reserved(&self) -> usize {
        self.pages.values().map(|page| page.len()).sum()
    }

    async fn next(&mut self) -> Option<WakeLookupResult> {
        let result = self.tasks.join_next_with_id().await?;
        let id = match &result { Ok((id, _)) => *id, Err(error) => error.id() };
        let _keys = self.pages.remove(&id).expect("wake lookup owns its reservation");
        Some(WakeLookupResult {
            result: result.map(|(_, batch)| batch),
            #[cfg(feature = "database-contract-tests")]
            keys: _keys,
        })
    }
}

#[cfg(feature = "database-contract-tests")]
enum WakeStamp {
    Fresh,
    Retry(Option<std::time::Instant>),
}

type StopChannels = Arc<Mutex<HashMap<TargetKey, Arc<StopSignal>>>>;

fn target_key(target: &WakeTarget) -> TargetKey {
    TargetKey {
        product_id: target.product_id.clone(),
        session_id: target.session_id.clone(),
        agent_id: target.agent_id.clone(),
    }
}

/// The lookups for one drained wake batch, in queue order and one per key.
/// Nothing is merged here: deduplication is the Store's, on the full triple, so
/// two products waiting on the same pair reach the Store as two lookups and
/// neither can be swallowed by the other.
fn wake_lookups(keys: &[TargetKey]) -> Vec<WakeLookup<'_>> {
    keys.iter()
        .map(|key| WakeLookup {
            product_id: &key.product_id,
            session_id: &key.session_id,
            agent_id: &key.agent_id,
        })
        .collect()
}

pub(crate) struct StopSignal {
    state: Mutex<StopSignalState>,
    sender: watch::Sender<Option<StopHint>>,
    lease_recheck: watch::Sender<()>,
}

enum StopSignalState {
    Opening { hinted: bool },
    Bound(String),
}

impl StopSignal {
    pub(crate) fn new(sender: watch::Sender<Option<StopHint>>) -> Self {
        Self {
            state: Mutex::new(StopSignalState::Opening { hinted: false }),
            sender,
            lease_recheck: watch::Sender::new(()),
        }
    }

    /// True if the caller must verify the returned lease before exposing the snapshot.
    pub(crate) fn bind(&self, run_id: &str) -> bool {
        let mut state = self.state.lock().expect("stop signal identity");
        match &*state {
            StopSignalState::Opening { hinted } => {
                let hinted = *hinted;
                *state = StopSignalState::Bound(run_id.to_owned());
                hinted
            }
            StopSignalState::Bound(bound) => bound != run_id,
        }
    }

    pub(crate) fn bound_run(&self) -> Option<String> {
        let state = self.state.lock().expect("stop signal identity");
        match &*state {
            StopSignalState::Bound(run_id) => Some(run_id.clone()),
            StopSignalState::Opening { .. } => None,
        }
    }

    fn notify(&self, hint: StopHint) {
        let mut state = self.state.lock().expect("stop signal identity");
        match &mut *state {
            // A later message about a different Run cannot erase this obligation.
            StopSignalState::Opening { hinted } => {
                *hinted = true;
                self.sender.send_replace(Some(hint));
            }
            StopSignalState::Bound(run_id) if *run_id == hint.run.run_id => {
                self.sender.send_replace(Some(hint));
            }
            StopSignalState::Bound(_) => {}
        }
    }
}

struct Dispatcher<S> {
    diagnostics: mpsc::Sender<String>,
    store: S,
    max_active: usize,
    secrets: Arc<SecretCodec>,
    publications: Publications,
    retirements: ProgressRetirements,
    delivery_wake: DeliveryWake,
    background_process_wake: BackgroundProcessWake,
    policy: ModelPolicy,
    tools: DeviceTools,
    pre_compact: Arc<PreCompactHttp>,
    ai_reviewer: AiReviewSubmitter,
    bus: SharedMessageBus,
    trace: Option<Arc<Trace>>,
    holder: Arc<str>,
    counts: Arc<Mutex<Counts>>,
    stopping: watch::Receiver<bool>,
    running: JoinSet<JobResult>,
    patrol_cursor: Option<RunnableCursor>,
    // One Store page plus a periodic front check. These hold no leases.
    patrol_pending: VecDeque<WakeTarget>,
    patrol_freshness: PageFreshness,
    openings: Arc<Semaphore>,
    queued_wakes: VecDeque<TargetKey>,
    // The membership half of `queued_wakes`: the same keys, so the queue keeps
    // its arrival order while a repeat hint is still one lookup, without a scan
    // of the whole queue per arrival or per launch. Every removal from the
    // queue removes from the index in the same statement.
    queued_index: HashSet<TargetKey>,
    deferred_wakes: HashSet<TargetKey>,
    task_targets: HashMap<Id, TargetKey>,
    stop_hints: StopChannels,
    // Slow-wave diagnosis: a stamp belongs either to a queued wake or to its
    // lookup page. A second hint may queue while that page is in flight.
    #[cfg(feature = "database-contract-tests")]
    wake_queued_at: HashMap<TargetKey, std::time::Instant>,
    #[cfg(feature = "database-contract-tests")]
    wake_lookup_at: HashMap<TargetKey, std::time::Instant>,
}

impl<S: EngineStore> Dispatcher<S> {
    async fn run(
        mut self,
        recovery: RecoveryBarrier,
        sender: mpsc::Sender<TargetKey>,
        mut wakes: mpsc::Receiver<TargetKey>,
    ) {
        let recovered = tokio::select! {
            biased;
            () = shutdown::wait(&mut self.stopping) => false,
            recovered = recovery.wait() => recovered,
        };
        if !recovered {
            return;
        }
        let hint_reader = tokio::spawn(receive_hints(
            self.bus.clone(),
            sender,
            self.stop_hints.clone(),
            self.stopping.clone(),
            self.counts.clone(),
        ));
        let phase = Duration::from_millis(
            1 + rand::random::<u64>() % PATROL_INTERVAL.as_millis() as u64,
        );
        let mut patrol = interval_at(Instant::now() + phase, PATROL_INTERVAL);
        patrol.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let reaper_tools = self.tools.clone();
        let mut reaper_stop = self.stopping.clone();
        let mcp_reaper = tokio::spawn(async move {
            let mut reap = interval(Duration::from_secs(15));
            reap.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    () = shutdown::wait(&mut reaper_stop) => break,
                    _ = reap.tick() => reaper_tools.reap_http_mcp(false).await,
                }
            }
        });
        let openings = self.openings.clone();
        let mut scan = JoinSet::new();
        let mut lookup = WakeLookups::default();
        let mut patrol_slot = 0;
        let mut patrol_due = true;
        let mut check_front = false;
        let mut front_checked = false;
        let mut prefer_patrol = true;
        loop {
            let mut looking_up = lookup.reserved();
            if !*self.stopping.borrow() {
                if lookup.pages.len() < MAX_WAKE_PAGES {
                    self.drain_wakes(&mut wakes);
                }
                let available = self.capacity().saturating_sub(looking_up);
                // If both need the last slot, alternate so a permanent backlog
                // on either path cannot keep the other from dispatching.
                let patrol_has_turn = prefer_patrol || available > 1 || looking_up > 0
                    || self.queued_wakes.is_empty();
                let can_recover = patrol_has_turn && available > 0 && openings.available_permits() > 0;
                if check_front && !front_checked && scan.is_empty() && can_recover {
                    // New expiries sort before the current cursor. Give the
                    // oldest candidate one turn without restarting the sweep.
                    check_front = false;
                    if self.patrol_cursor.is_some() || !self.patrol_pending.is_empty() {
                        self.start_front_check(&mut scan);
                        patrol_slot = 1;
                        front_checked = true;
                    }
                }
                if can_recover && !self.patrol_pending.is_empty() && scan.is_empty() {
                    let pending = self.patrol_pending.len();
                    if self.advance_patrol(&mut scan, looking_up) {
                        patrol_slot = 1;
                    } else if !self.patrol_pending.is_empty() && self.patrol_pending.len() < pending {
                        // An empty queue must reach the next page before
                        // another front check can populate it.
                        front_checked = false;
                    }
                    prefer_patrol = false;
                }
                if patrol_due && scan.is_empty() && self.patrol_pending.is_empty()
                    && self.capacity() > looking_up && patrol_has_turn && openings.available_permits() > 0
                {
                    // Read a page of candidates even if only one task just
                    // exited. The Store caps the page, and we drain it before
                    // asking for more. The claim rechecks current authority.
                    self.start_patrol(&mut scan, self.max_active);
                    front_checked = false;
                    // Keep one slot for recovery while other slots remain available to hints.
                    patrol_slot = 1;
                    patrol_due = false;
                    prefer_patrol = false;
                }
                let added = self.start_wake_lookup(&mut lookup, patrol_slot);
                if added > 0 {
                    looking_up += added;
                    prefer_patrol = true;
                }
            }
            self.counts.lock().expect("dispatcher counters").pending_wakes =
                self.queued_wakes.len() + looking_up + patrol_slot;
            #[cfg(feature = "database-contract-tests")]
            if let Some(trace) = &self.trace {
                trace.report_depths(crate::bench_trace::QueueDepths {
                    pending_wakes: self.queued_wakes.len() + looking_up + patrol_slot,
                    active: self.stop_hints.lock().expect("active stop signals").len(),
                    deferred_wakes: self.deferred_wakes.len(),
                    // The pump's two gauges are raised by the pump alone
                    // (`report_pump_depths`); zero here never lowers a mark.
                    pump_active: 0,
                    pump_pending: 0,
                });
            }
            tokio::select! {
                biased;
                () = shutdown::wait(&mut self.stopping) => break,
                completed = self.running.join_next_with_id(), if !self.running.is_empty() => {
                    self.completed(completed);
                }
                Some(page) = lookup.next(), if !lookup.pages.is_empty() => {
                    self.drain_wakes(&mut wakes);
                    self.complete_wake_page(page, patrol_slot + lookup.reserved());
                }
                Some(result) = scan.join_next(), if !scan.is_empty() => {
                    patrol_slot = 0;
                    self.drain_wakes(&mut wakes);
                    // A full page is a reason to continue, even if every
                    // candidate was already active here or claimed elsewhere.
                    // Run the same slot arbitration again before reading more.
                    // Keep a tick that arrived while the query was in flight.
                    patrol_due |= self.complete_patrol(result);
                }
                _ = patrol.tick() => {
                    patrol_due = true;
                    check_front = true;
                    if scan.is_empty() && (self.capacity() == 0 || openings.available_permits() == 0) {
                        // Keep the readiness check live without scanning candidates
                        // we cannot dispatch. Leave the patrol due for the next slot.
                        let store = self.store.clone();
                        scan.spawn(async move { store.block_clock().await.map(|_| PatrolRead::Clock) });
                    }
                }
                // The first model call can release a startup slot long before
                // its task exits. Only the dispatcher takes new permits.
                permit = openings.acquire(), if (!self.patrol_pending.is_empty() || patrol_due)
                    && scan.is_empty() && self.capacity() > looking_up => {
                    drop(permit.expect("opening budget remains open"));
                }
                Some(key) = wakes.recv() => self.accept_wake(key),
            }
        }
        wakes.close();
        lookup.tasks.shutdown().await;
        scan.shutdown().await;
        while self.running.join_next().await.is_some() {}
        let _ = mcp_reaper.await;
        self.tools.reap_http_mcp(true).await;
        let _ = hint_reader.await;
        self.counts.lock().expect("dispatcher counters").active = 0;
    }

    fn drain_wakes(&mut self, wakes: &mut mpsc::Receiver<TargetKey>) {
        // Pick up already queued hints without setting a timer on the common path.
        for _ in 0..WAKE_BATCH_SIZE {
            let Ok(key) = wakes.try_recv() else { break };
            self.accept_wake(key);
        }
    }

    fn accept_wake(&mut self, key: TargetKey) {
        self.queue_wake(key, #[cfg(feature = "database-contract-tests")] WakeStamp::Fresh);
    }

    fn queue_wake(&mut self, key: TargetKey, #[cfg(feature = "database-contract-tests")] stamp: WakeStamp) {
        if self.is_active(&key) {
            // Recheck after this task exits if the hint raced intake or terminal commit.
            self.deferred_wakes.insert(key);
        } else {
            // A repeat hint while its key is still queued is one wake. `insert`
            // on a present key changes nothing and answers `queued`, so the
            // dropped `key` is the whole cost of the repeat.
            let queued = !self.queued_index.insert(key.clone());
            if !queued && self.queued_wakes.len() == HINT_CAPACITY {
                self.queued_index.remove(&key);
                discarded(&self.counts);
                return;
            }
            #[cfg(feature = "database-contract-tests")]
            match stamp {
                WakeStamp::Fresh if self.trace.is_some() => {
                    self.wake_queued_at.entry(key.clone()).or_insert_with(std::time::Instant::now);
                }
                WakeStamp::Retry(Some(stamp)) => {
                    self.wake_queued_at.entry(key.clone()).and_modify(|current| *current = (*current).min(stamp)).or_insert(stamp);
                }
                _ => {}
            }
            if !queued {
                self.queued_wakes.push_back(key);
            }
        }
    }

    fn is_active(&self, key: &TargetKey) -> bool {
        self.stop_hints.lock().expect("active stop signals").contains_key(key)
    }

    fn start_wake_lookup(&mut self, lookup: &mut WakeLookups, patrol_slot: usize) -> usize {
        let room = MAX_WAKE_PAGES - lookup.pages.len();
        let limit = self.capacity().saturating_sub(patrol_slot + lookup.reserved())
            .min(room * WAKE_BATCH_SIZE).min(self.queued_wakes.len());
        // The first request starts immediately. While SQL is in flight, group
        // new arrivals into full pages instead of issuing one query per hint.
        if limit == 0 || (!lookup.pages.is_empty() && limit < WAKE_BATCH_SIZE) {
            return 0;
        }
        let mut keys = if lookup.pages.is_empty() {
            // Take the front of the queue together with its index entries: the
            // two must leave as one, or a repeat hint would be mis-counted.
            let keys: Vec<_> = self.queued_wakes.drain(..limit).collect();
            for key in &keys {
                self.queued_index.remove(key);
            }
            keys
        } else {
            // A repeated hint may be newer than the pending snapshot. Keep it
            // queued until that page returns; don't block unrelated targets.
            let pending: HashSet<_> = lookup.pages.values().flat_map(|page| page.iter()).collect();
            let mut keys = Vec::with_capacity(limit);
            self.queued_wakes.retain(|key| {
                if keys.len() == limit || pending.contains(key) { return true; }
                self.queued_index.remove(key);
                keys.push(key.clone());
                false
            });
            keys
        };
        let count = keys.len();
        while !keys.is_empty() {
            let page: Arc<[TargetKey]> = keys.drain(..keys.len().min(WAKE_BATCH_SIZE)).collect();
            #[cfg(feature = "database-contract-tests")]
            for key in page.iter() {
                if let Some(stamp) = self.wake_queued_at.remove(key) {
                    self.wake_lookup_at.insert(key.clone(), stamp);
                }
            }
            let batch = page.clone();
            let store = self.store.clone();
            let task = lookup.tasks.spawn(async move {
                store.wake_targets(&wake_lookups(&batch)).await
            });
            lookup.pages.insert(task.id(), page);
        }
        count
    }

    fn complete_wake_page(&mut self, page: WakeLookupResult, patrol_slot: usize) {
        self.complete_wake_lookup(page.result, patrol_slot);
        #[cfg(feature = "database-contract-tests")]
        for key in page.keys.iter() {
            // Matching hits consumed or requeued their stamps. On a miss or
            // failed page, retire only the in-flight stamp, not a newer wake.
            self.wake_lookup_at.remove(key);
        }
    }

    fn complete_wake_lookup(&mut self, result: Result<WakeBatch, tokio::task::JoinError>, patrol_slot: usize) {
        let Ok(Ok(targets)) = result else {
            self.failure();
            return;
        };
        for target in targets {
            self.dispatch_target(target, patrol_slot, None);
        }
    }

    fn dispatch_target(&mut self, target: WakeTarget, reserved: usize, slot: Option<OwnedSemaphorePermit>) {
        let key = target_key(&target);
        let from_wake = slot.is_none();
        if self.is_active(&key) || self.capacity() <= reserved || !self.launch(target, slot) {
            #[cfg(feature = "database-contract-tests")]
            let stamp = if from_wake { self.wake_lookup_at.remove(&key) } else { None };
            self.queue_wake(key, #[cfg(feature = "database-contract-tests")] WakeStamp::Retry(stamp));
        } else {
            // The new claim starts after every hint already in this queue.
            // An absent lookup result leaves its queued hint intact: it may
            // have arrived after the lookup took its snapshot.
            // The index answers first: a target with no queued hint skips the scan.
            if self.queued_index.remove(&key) {
                self.queued_wakes.retain(|pending| pending != &key);
            }
            if from_wake && let Some(index) = self.patrol_pending.iter().position(|old|
                old.product_id == key.product_id && old.session_id == key.session_id
                    && old.agent_id == key.agent_id)
            {
                self.patrol_pending.remove(index);
                if let PageFreshness::Buffered { ready } = &mut self.patrol_freshness
                    && index < *ready
                {
                    *ready -= 1;
                }
            }
        }
    }

    // Recheck only the next batch. A small floor amortizes reads when
    // capacity returns one slot at a time. A failed read leaves that batch
    // available for normal conditional claims.
    fn advance_patrol(&mut self, scan: &mut JoinSet<PatrolResult>, looking_up: usize) -> bool {
        if matches!(self.patrol_freshness, PageFreshness::Buffered { ready: 0 }) {
            let available = self.capacity().saturating_sub(self.patrol_reserved_slots(looking_up))
                .min(self.openings.available_permits());
            if available == 0 {
                return false;
            }
            let count = available.clamp(MIN_PATROL_RECHECK_BATCH, WAKE_BATCH_SIZE);
            let count = count.min(self.patrol_pending.len());
            self.patrol_freshness = PageFreshness::Buffered { ready: count };
            if count > 1 {
                let pending: Vec<_> = self.patrol_pending.iter().take(count).cloned().collect();
                let store = self.store.clone();
                scan.spawn(async move {
                    let lookups: Vec<_> = pending.iter().map(WakeTarget::lookup).collect();
                    store.wake_targets(&lookups).await.map(PatrolRead::Rechecked)
                });
                return true;
            }
        }
        self.drain_patrol(looking_up);
        if self.patrol_freshness == PageFreshness::New {
            self.patrol_freshness = PageFreshness::Buffered { ready: 0 };
        }
        false
    }

    fn patrol_reserved_slots(&self, looking_up: usize) -> usize {
        // Reserve one fresh wake when there is room for both. The outer
        // loop arbitrates the last slot when only one remains.
        let reserve_hint = looking_up == 0 && self.capacity() > 1 && !self.queued_wakes.is_empty();
        looking_up + usize::from(reserve_hint)
    }

    fn drain_patrol(&mut self, looking_up: usize) {
        let reserved = self.patrol_reserved_slots(looking_up);
        // Duplicates cost no slot. Keep going even when a whole page
        // overlaps running tasks and no new completion can wake this loop.
        while self.capacity() > reserved
            && !matches!(self.patrol_freshness, PageFreshness::Buffered { ready: 0 })
        {
            let Ok(slot) = self.openings.clone().try_acquire_owned() else { break };
            let Some(target) = self.patrol_pending.pop_front() else { break };
            if let PageFreshness::Buffered { ready } = &mut self.patrol_freshness {
                *ready -= 1;
            }
            self.dispatch_target(target, reserved, Some(slot));
        }
    }

    fn capacity(&self) -> usize {
        self.max_active.saturating_sub(self.stop_hints.lock().expect("active stop signals").len())
    }

    fn completed(
        &mut self,
        completed: Option<Result<(Id, JobResult), tokio::task::JoinError>>,
    ) {
        let Some(completed) = completed else { return };
        let (id, result) = match completed {
            Ok((id, result)) => (id, result),
            Err(error) => (error.id(), Err(error.into())),
        };
        let Some(key) = self.task_targets.remove(&id) else {
            self.failure();
            return;
        };
        let active = {
            let mut signals = self.stop_hints.lock().expect("active stop signals");
            signals.remove(&key);
            signals.len()
        };
        self.counts.lock().expect("dispatcher counters").active = active;
        let follow_up = self.deferred_wakes.remove(&key)
            || matches!(result, Ok(AdvanceOutcome::Finished { .. }));
        if result.is_err() {
            self.failure();
        }
        if follow_up {
            self.accept_wake(key);
        }
    }

    fn start_front_check(&self, scan: &mut JoinSet<PatrolResult>) {
        let store = self.store.clone();
        scan.spawn(async move {
            let page = store.runnable_page(1, None).await?;
            Ok(PatrolRead::Front(page.targets.into_iter().next()))
        });
    }

    fn start_patrol(&self, scan: &mut JoinSet<PatrolResult>, limit: usize) {
        let store = self.store.clone();
        let cursor = self.patrol_cursor.clone();
        scan.spawn(async move {
            store.runnable_page(limit, cursor.as_ref()).await.map(PatrolRead::Page)
        });
    }

    fn complete_patrol(&mut self, result: Result<PatrolResult, tokio::task::JoinError>) -> bool {
        match result {
            Ok(Ok(read)) => {
                let more = match read {
                    PatrolRead::Rechecked(targets) => {
                        // Live wakes may have launched and removed targets during
                        // the read. Filter only the surviving queried prefix.
                        let PageFreshness::Buffered { ready } = &mut self.patrol_freshness else {
                            unreachable!("patrol recheck requires a buffered batch");
                        };
                        let mut remaining = *ready;
                        self.patrol_pending.retain(|target| {
                            if remaining == 0 {
                                return true;
                            }
                            remaining -= 1;
                            let keep = targets.contains(target);
                            *ready -= usize::from(!keep);
                            keep
                        });
                        false
                    }
                    PatrolRead::Page(mut page) => {
                        debug_assert!(self.patrol_pending.is_empty());
                        // Peers scanning the same page should not all race for
                        // the same first window. Never reorder distinct deadlines.
                        page.stagger_ties(rand::random::<u32>() as usize, self.openings.available_permits());
                        self.patrol_pending = page.targets.into();
                        self.patrol_freshness = PageFreshness::New;
                        let more = page.next_cursor.is_some() && page.next_cursor != self.patrol_cursor;
                        self.patrol_cursor = page.next_cursor;
                        more
                    }
                    PatrolRead::Front(Some(target)) => {
                        if !self.is_active(&target_key(&target)) && !self.patrol_pending.contains(&target) {
                            // Keep one turn for the buffered page even when
                            // each new Front finds the same runnable candidate.
                            let index = self.patrol_pending.len().min(1);
                            self.patrol_pending.insert(index, target);
                            // Keep the checked prefix bounded. A front check
                            // can displace its last candidate into the next batch.
                        }
                        false
                    }
                    PatrolRead::Clock | PatrolRead::Front(None) => false,
                };
                let mut counts = self.counts.lock().expect("dispatcher counters");
                counts.patrol_rounds = counts.patrol_rounds.saturating_add(1);
                counts.last_patrol = Some(Instant::now());
                more
            }
            _ => {
                let mut counts = self.counts.lock().expect("dispatcher counters");
                counts.patrol_failures = counts.patrol_failures.saturating_add(1);
                false
            }
        }
    }

    fn launch(&mut self, target: WakeTarget, slot: Option<OwnedSemaphorePermit>) -> bool {
        if *self.stopping.borrow() {
            return false;
        }
        let key = target_key(&target);
        let (signal, hints, active) = {
            let mut signals = self.stop_hints.lock().expect("active stop signals");
            if signals.contains_key(&key) {
                return true;
            }
            if signals.len() >= self.max_active {
                return false;
            }
            let (send_stop, receive_stop) = watch::channel(None);
            let signal = Arc::new(StopSignal::new(send_stop));
            let hints = RunHints::new(receive_stop, signal.lease_recheck.subscribe());
            signals.insert(key.clone(), signal.clone());
            (signal, hints, signals.len())
        };
        self.counts.lock().expect("dispatcher counters").active = active;
        let store = self.store.clone();
        let bus = self.bus.clone();
        let publications = self.publications.clone();
        let retirements = self.retirements.clone();
        let delivery_wake = self.delivery_wake.clone();
        let background_process_wake = self.background_process_wake.clone();
        let policy = self.policy.clone();
        let tools = self.tools.clone();
        let diagnostics = self.diagnostics.clone();
        let pre_compact = self.pre_compact.clone();
        let ai_reviewer = self.ai_reviewer.clone();
        let trace = self.trace.clone();
        let secrets = self.secrets.clone();
        let holder = self.holder.clone();
        let mut stopping = self.stopping.clone();
        #[cfg(feature = "database-contract-tests")]
        let from_wake = slot.is_none();
        let task = self.running.spawn(async move {
            // Opening the Run and preparing its first model step both use the
            // Store. Hand the permit back at the first attempt or task exit.
            let startup = slot.map(|permit| Mutex::new(Some(permit)));
            let trace = trace.filter(|_| target.product_id == crate::bench_trace::PRODUCT_ID);
            let run = format!("r-{:032x}", rand::random::<u128>());
            let live = RunLive::start_traced(
                store.clone(),
                bus.clone(),
                stopping.clone(),
                Some(ObservationRepair {
                    publications: publications.clone(),
                    retirements: retirements.clone(),
                }),
                trace.clone(),
            );
            let result = {
                let authority = CommittedDeviceAuthority {
                    store: &store,
                    target: &target,
                    stop: &signal,
                };
                let hook = pre_compact.bind(&store, &target.product_id, &secrets);
                let tool_output = |run: &str, step: u64, call: &str, text: &str| {
                    live.tool_output(run, step, call, text);
                };
                let mcp_progress = |run: &str, step, name: &str| live.mcp_prepare(run, step, name);
                // SV-13: tools that can measure their own progress report a
                // plain 0..100 share; the entry retires with the call.
                let tool_progress = |run: &str, step: u64, call: &str, percent: u8, label: Option<&str>| {
                    live.tool_progress(run, step, call, percent, label);
                };
                let bound_run = || signal.bound_run();
                let tools = tools
                    .bind(
                        &target.product_id,
                        &target.session_id,
                        &target.agent_id,
                        &secrets,
                        &authority,
                    )
                    .with_pre_compact(&hook)
                    .with_tool_output(bus, &tool_output)
                    .with_tool_progress(&tool_progress)
                    .with_mcp_progress(&mcp_progress)
                    // HK-03 / HK-05: the same client and codec serve the decision chain.
                    .with_decision_hooks(&pre_compact, &secrets, &bound_run)
                    .with_ai_reviewer(&ai_reviewer);
                let attempt_started = |_: &RunIdentity, _, _, config: &EffectiveConfig| {
                    if let Some(slot) = &startup { slot.lock().unwrap().take(); }
                    // CF-30 / CF-03: bind this step's model-output replacer synchronously
                    // before `RunProgressKind::AttemptStarted` enqueues `Progress::Started`.
                    live.set_model_redactor(tools.model_output_redactor(config));
                };
                let progress = |event: RunProgressEvent<'_>| {
                    if let Some(trace) = trace.as_deref()
                        && ((!trace.workflow() && event.step.get() != 1) || event.attempt != 1
                            || matches!(event.kind, RunProgressKind::RetryScheduled { .. }))
                    {
                        trace.incomplete(event.run);
                    }
                    live.progress(event);
                };
                let http_wait = |event: RunHttpWait<'_>| {
                    if let Some(trace) = trace.as_deref() {
                        trace.model_http_wait(event);
                    }
                };
                let model = ResponsesRunModel::new(
                    &policy,
                    &target.product_id,
                    Some(&*secrets),
                    |config: &EffectiveConfig| tools.declarations(config),
                )
                    .with_agent_role(tools.agent_role())
                    .with_attempt_started(&attempt_started)
                    .with_progress(&progress)
                    .with_attachment_reader(&tools);
                let model = if trace.is_some() { model.with_http_wait(&http_wait) } else { model };
                let store = ObservedStore {
                    inner: &store,
                    secrets: Some(&secrets),
                    product_id: &target.product_id,
                    publications: &publications,
                    retirements: &retirements,
                    delivery_wake: &delivery_wake,
                    background_process_wake: &background_process_wake,
                    agent_role: tools.agent_role(),
                    model_tools: Some(&tools),
                    live: &live,
                    stop: &signal,
                    trace: trace.as_deref(),
                };
                let advance = advance_with_stop_hints(
                    &store,
                    AdvanceTarget {
                        product_id: &target.product_id,
                        session_id: &target.session_id,
                        agent_id: &target.agent_id,
                        proposed_run_id: &run,
                        holder: &holder,
                    },
                    &model,
                    &tools,
                    shutdown::wait(&mut stopping),
                    hints,
                );
                #[cfg(feature = "database-contract-tests")]
                let advance = crate::bench_trace::device::scope(
                    trace.as_ref(), &signal, &target.product_id, &target.session_id, &target.agent_id,
                    // Keep the provider-specific future off the nested task-local poll stack.
                    Box::pin(advance),
                );
                anywhere_engine_runtime::compaction_diag::scope(diagnostics, advance).await
            };
            // Slow-wave diagnosis: the Run task holds its dispatcher slot until its
            // own live worker has drained every confirmed commit. One line; with
            // the feature off `timed` is the bare `await`.
            let joined = crate::bench_trace::timed(crate::bench_trace::WaitKind::LiveJoin, live.join());
            joined.await;
            result
        });
        #[cfg(feature = "database-contract-tests")]
        {
            let queued = self.wake_queued_at.remove(&key);
            let in_lookup = self.wake_lookup_at.remove(&key);
            // Patrol can beat the lookup to launch. Retire both stamps in that
            // case without reporting it as a launch caused by a queued wake.
            if from_wake && let (Some(trace), Some(stamp)) =
                (&self.trace, queued.into_iter().chain(in_lookup).min())
            {
                trace.wait_sample(crate::bench_trace::WaitKind::WakeQueue, u64::try_from(stamp.elapsed().as_nanos()).unwrap_or(u64::MAX));
            }
        }
        self.task_targets.insert(task.id(), key);
        true
    }

    fn failure(&self) {
        let mut counts = self.counts.lock().expect("dispatcher counters");
        counts.execution_failures = counts.execution_failures.saturating_add(1);
    }

    /// The index is only the membership half of the queue. After every mutation
    /// the two hold exactly the same keys, in whatever order the queue keeps.
    #[cfg(test)]
    fn assert_wake_queue_synced(&self) {
        let queued: HashSet<&TargetKey> = self.queued_wakes.iter().collect();
        assert_eq!(queued.len(), self.queued_wakes.len(), "a key is queued at most once");
        assert_eq!(
            queued,
            self.queued_index.iter().collect(),
            "the index must hold exactly the queue's keys"
        );
    }
}

async fn receive_hints(
    bus: SharedMessageBus,
    wakes: mpsc::Sender<TargetKey>,
    stop_signals: StopChannels,
    mut stopping: watch::Receiver<bool>,
    counts: Arc<Mutex<Counts>>,
) {
    // A broken subscription never blocks the independently scheduled SQL patrol.
    let follow = async {
        let mut subscribed = false;
        loop {
            if let Ok(mut reader) = bus.subscribe_hints().await {
                if subscribed {
                    // L-10: a stop may have changed ownership while the bus was down.
                    // Each task checks the credential it actually holds.
                    for signal in stop_signals.lock().expect("active stop signals").values() {
                        signal.lease_recheck.send_replace(());
                    }
                }
                subscribed = true;
                while let Ok(Some(hint)) = reader.next().await {
                    match hint {
                        Hint::Wake { product_id, session_id, agent_id } => {
                            match wakes.try_send(TargetKey { product_id, session_id, agent_id }) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(_)) => discarded(&counts),
                                Err(mpsc::error::TrySendError::Closed(_)) => return,
                            }
                        }
                        Hint::Stopped { product_id, session_id, agent_id, run_id: Some(run_id), delivery_id } => {
                            // The hint's product, declared by the producer, selects
                            // the in-flight task. A stop under another product never
                            // reaches this pair's task (MB-07).
                            let key = TargetKey { product_id, session_id, agent_id };
                            let signal = stop_signals.lock().expect("active stop signals").get(&key).cloned();
                            if let Some(signal) = signal {
                                signal.notify(StopHint {
                                    run: RunIdentity { product_id: key.product_id, session_id: key.session_id, agent_id: key.agent_id, run_id },
                                    delivery_id,
                                });
                            }
                        }
                        Hint::Stopped { run_id: None, .. } => {}
                    }
                }
            }
            sleep(PATROL_INTERVAL).await;
        }
    };
    tokio::select! {
        biased;
        () = shutdown::wait(&mut stopping) => {},
        () = follow => {},
    }
}

fn discarded(counts: &Mutex<Counts>) {
    let mut counts = counts.lock().expect("dispatcher counters");
    counts.notifications_discarded = counts.notifications_discarded.saturating_add(1);
}

struct CommittedDeviceAuthority<'a, S> {
    store: &'a S,
    target: &'a WakeTarget,
    stop: &'a StopSignal,
}

impl<S> CommittedDeviceAuthority<'_, S> {
    fn scope(&self, config: &EffectiveConfig) -> ConfigProvenanceScope<'_> {
        ConfigProvenanceScope {
            product_id: &self.target.product_id,
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            config_seq: config.source_seq,
        }
    }
}

impl<S: EngineStore> DeviceAuthority for CommittedDeviceAuthority<'_, S> {
    fn child_resume_snapshot<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
        child: &'a str,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_directory::ChildResumeSnapshot, StoreError>> {
        Box::pin(self.store.child_resume_snapshot(self.scope(config), token, child))
    }

    fn subagent_status<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        child: &'a str,
        access: anywhere_engine_store::store::subagent_status::StatusAccess,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_status::StatusRead, anywhere_engine_store::store::subagent_status::StatusError>> {
        Box::pin(self.store.subagent_status(self.scope(config), child, access))
    }

    fn subagent_directory<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
        window: anywhere_engine_store::store::subagent_directory::DirectoryWindow,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_directory::DirectoryPage, StoreError>> {
        Box::pin(self.store.subagent_directory(self.scope(config), token, window))
    }

    fn authorize<'a>(&'a self, config: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            self.store.config_provenance(self.scope(config)).await.ok()?.map(Into::into)
        })
    }

    fn authorize_dispatch<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            self.store.dispatch_config_provenance(self.scope(config), token)
                .await.ok()?.map(Into::into)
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
            let scope = ChildDispatchScope {
                session_id: &self.target.session_id,
                agent_id: &self.target.agent_id,
                product_id: &self.target.product_id,
                config_seq: config.source_seq,
                run_id: &run_id,
            };
            self.store.child_config_provenance(scope).await.ok()?.map(Into::into)
        })
    }

    fn authorize_run_dispatch<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        fence: &'a DispatchFence<'a>,
        is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        if is_main {
            return self.authorize_dispatch(config, fence.lease());
        }
        let scope = ChildDispatchScope {
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            product_id: &self.target.product_id,
            config_seq: config.source_seq,
            run_id: fence.run_id(),
        };
        Box::pin(async move {
            self.store.dispatch_child_config_provenance(scope, fence.lease())
                .await.ok()?.map(Into::into)
        })
    }

    fn authorize_approved_skill_dispatch<'a>(
        &'a self,
        source: &'a ConfigProvenance,
        fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, bool> {
        let scope = ApprovalDispatchScope {
            session_id: &self.target.session_id,
            agent_id: &self.target.agent_id,
            product_id: &self.target.product_id,
            run_id: fence.run_id(),
        };
        Box::pin(async move {
            self.store.approval_dispatch_current(scope, source, fence.lease())
                .await.unwrap_or(false)
        })
    }

    fn inbox_yield_probe<'a>(
        &'a self,
        fence: &'a DispatchFence<'a>,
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
            self.store.product_get(&source.product_id).await.ok().flatten().is_some_and(|current| {
                current.id == source.product_id
                    && current.status == ProductStatus::Enabled
                    && current.product_auth_version == source.product_auth_version
                    && current.product_key_version == source.product_key_version
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        message_bus::{
            BusError, BusFuture, HintReader, LiveSnapshot, MessageBus, ObservationEvent,
            ObservationSubscription, PublishOutcome, Target,
        },
        realtime::LocalObservation,
    };
    use tokio::time::{timeout, timeout_at};

    const A: &str = "product-a";
    const B: &str = "product-b";
    const DEADLINE: Duration = Duration::from_secs(5);

    /// Same session and agent under two products are two scheduling states. The
    /// in-flight table keys by all three, so neither a stop nor a dedup under one
    /// product can touch the other's task (MB-07, EW-02).
    #[test]
    fn target_key_distinguishes_products() {
        let a = TargetKey::new(A, "session", "agent");
        let b = TargetKey::new(B, "session", "agent");
        assert_ne!(a, b);
        assert_eq!(a, TargetKey::new(A, "session", "agent"));
        let mut table = HashMap::new();
        table.insert(a.clone(), ());
        table.insert(b.clone(), ());
        assert_eq!(table.len(), 2, "the same pair under two products occupies two slots");
        assert!(table.contains_key(&TargetKey::new(A, "session", "agent")));
        assert!(!table.contains_key(&TargetKey::new("product-c", "session", "agent")));
    }

    #[tokio::test]
    async fn local_wake_admission_accounts_for_running_and_pending_work() {
        let (local, mut pending) = LocalWakeSender::channel(2);
        let wake = Hint::Wake {
            product_id: "product".into(),
            session_id: "session".into(),
            agent_id: "agent".into(),
        };
        local.counts.lock().unwrap().active = 1;
        assert!(local.try_wake(&wake));
        assert!(!local.try_wake(&wake));

        assert_eq!(pending.try_recv().unwrap().agent_id, "agent");
        local.counts.lock().unwrap().pending_wakes = 1;
        assert!(!local.try_wake(&wake));
        local.counts.lock().unwrap().pending_wakes = 0;
        assert!(local.try_wake(&wake));
    }

    async fn dispatcher_fixture() -> (
        tempfile::TempDir,
        Dispatcher<anywhere_engine_store::providers::sqlite::SqliteProvider>,
        watch::Sender<bool>,
    ) {
        use anywhere_engine_store::providers::sqlite::SqliteProvider;
        use rsa::{RsaPrivateKey, rand_core::OsRng};

        let directory = tempfile::tempdir().unwrap();
        let store = SqliteProvider::open(
            &directory.path().join("scheduler.db"),
            std::num::NonZeroU16::new(2).unwrap(),
        ).await.unwrap();
        let (stop, stopping) = watch::channel(false);
        let bus = Arc::new(LocalObservation::new());
        let (publications, _) = Publications::start(store.clone(), bus.clone(), stopping.clone());
        let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let secrets = Arc::new(SecretCodec::new(Arc::new(key), None).unwrap());
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let (ai_reviewer, _) = AiReviewService::start(
            store.clone(), policy.clone(), secrets.clone(), publications.clone(), stopping.clone(),
        );
        let dispatcher = Dispatcher {
            store,
            diagnostics: mpsc::channel(1).0,
            max_active: 1,
            secrets,
            publications,
            retirements: ProgressRetirements::detached(),
            delivery_wake: DeliveryWake::detached(),
            background_process_wake: BackgroundProcessWake::detached(),
            policy,
            tools: DeviceTools::new().unwrap(),
            pre_compact: Arc::new(PreCompactHttp::new().unwrap()),
            ai_reviewer,
            bus,
            trace: None,
            holder: Arc::from("fixture"),
            counts: Arc::default(),
            stopping,
            running: JoinSet::new(),
            patrol_cursor: None,
            patrol_pending: VecDeque::new(),
            patrol_freshness: PageFreshness::New,
            openings: Arc::new(Semaphore::new(32)),
            queued_wakes: VecDeque::new(),
            queued_index: HashSet::new(),
            deferred_wakes: HashSet::new(),
            task_targets: HashMap::new(),
            stop_hints: StopChannels::default(),
            #[cfg(feature = "database-contract-tests")]
            wake_queued_at: HashMap::new(),
            #[cfg(feature = "database-contract-tests")]
            wake_lookup_at: HashMap::new(),
        };
        (directory, dispatcher, stop)
    }

    // W-06 / P-02. Queue the entire burst before yielding to the Store. A
    // second page must be able to start even if the first has yet to return.
    #[tokio::test]
    async fn wake_backlog_fills_available_slots_without_waiting_for_the_first_page() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 2 * WAKE_BATCH_SIZE + 1;
        for index in 0..dispatcher.max_active {
            dispatcher.accept_wake(TargetKey::new(A, &format!("queued-{index}"), "agent"));
        }
        let mut lookup = WakeLookups::default();
        let reserved = dispatcher.start_wake_lookup(&mut lookup, 1);
        assert_eq!(reserved, 2 * WAKE_BATCH_SIZE);
        assert_eq!(lookup.pages.len(), 2);
        assert_eq!(dispatcher.queued_wakes.len(), 1, "leave one opening for recovery");
        stop.send_replace(true);
    }

    // The queue's membership index is not a cache that may drift: every path
    // that adds, dedupes, refuses, extracts or keeps a key updates both halves
    // together, so a repeat hint is one lookup and a launch removes exactly
    // the hint it owes, on any product/session/agent triple.
    #[tokio::test]
    async fn the_queued_wake_index_stays_the_queue_through_every_path() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        let key = |session: &str| TargetKey::new(A, session, "agent");
        dispatcher.assert_wake_queue_synced();

        // New keys enter once, in arrival order; a repeat is one wake.
        for session in ["one", "two", "three"] {
            dispatcher.accept_wake(key(session));
        }
        dispatcher.accept_wake(key("two"));
        assert_eq!(dispatcher.queued_wakes.len(), 3);
        assert!(dispatcher.queued_index.contains(&key("two")));
        dispatcher.assert_wake_queue_synced();

        // A full queue refuses a new key outright, and the refusal leaves no
        // trace in the index either.
        let full = dispatcher.queued_wakes.len();
        dispatcher.queued_wakes.extend((0..HINT_CAPACITY - full).map(|index| key(&format!("fill-{index}"))));
        dispatcher.queued_index.extend(dispatcher.queued_wakes.iter().cloned());
        let before = dispatcher.counts.lock().unwrap().notifications_discarded;
        dispatcher.accept_wake(key("refused"));
        assert_eq!(dispatcher.counts.lock().unwrap().notifications_discarded, before + 1);
        assert!(!dispatcher.queued_index.contains(&key("refused")), "a refused key leaves no index entry");
        // A repeat of a queued key is still admitted without a second discard.
        dispatcher.accept_wake(key("one"));
        assert_eq!(dispatcher.counts.lock().unwrap().notifications_discarded, before + 1);
        dispatcher.assert_wake_queue_synced();

        // The front page takes its keys out of both halves at once.
        let mut lookup = WakeLookups::default();
        dispatcher.max_active = WAKE_BATCH_SIZE;
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), WAKE_BATCH_SIZE);
        assert_eq!(lookup.pages.len(), 1, "a lookup of one page is in flight");
        assert_eq!(dispatcher.queued_wakes.len(), HINT_CAPACITY - WAKE_BATCH_SIZE);
        assert!(!dispatcher.queued_index.contains(&key("one")));
        dispatcher.assert_wake_queue_synced();

        // While that page is in flight, a key of the page is kept queued (its
        // repeat may be newer than the page), and a different key is extracted
        // from the middle of the queue with its index entry.
        dispatcher.accept_wake(key("one"));
        assert_eq!(dispatcher.queued_wakes.len(), HINT_CAPACITY - WAKE_BATCH_SIZE + 1);
        dispatcher.max_active = 4 * WAKE_BATCH_SIZE;
        let extracted = dispatcher.start_wake_lookup(&mut lookup, 0);
        assert!(extracted >= WAKE_BATCH_SIZE, "a later page fills from the keys unrelated to the pending one: {extracted}");
        assert!(dispatcher.queued_index.contains(&key("one")), "a key pending in a page stays queued");
        assert!(dispatcher.queued_wakes.iter().any(|queued| queued == &key("one")));
        assert_eq!(dispatcher.queued_wakes.len(), HINT_CAPACITY - WAKE_BATCH_SIZE + 1 - extracted);
        dispatcher.assert_wake_queue_synced();

        // An active target's hint goes to the recheck set and touches neither half.
        dispatcher.stop_hints.lock().unwrap().insert(key("active"), Arc::new(StopSignal::new(watch::channel(None).0)));
        dispatcher.accept_wake(key("active"));
        assert!(dispatcher.deferred_wakes.contains(&key("active")));
        assert!(!dispatcher.queued_index.contains(&key("active")));
        dispatcher.assert_wake_queue_synced();
        stop.send_replace(true);
    }

    // Slow-wave diagnosis: every wake the dispatcher queues is stamped, and the
    // stamp is consumed exactly once, when that target actually launches. A
    // wake for an already-active Run is a recheck, never a queue wait, so it
    // is not stamped at all.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_queued_wake_is_stamped_once_and_an_active_targets_wake_is_not_a_queue_wait() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        let trace = crate::bench_trace::Trace::for_test("fixture");
        dispatcher.trace = Some(trace.clone());
        let queued = TargetKey::new(A, "stamped", "agent");
        dispatcher.accept_wake(queued.clone());
        // The same key arriving again while still queued is one wake, not two stamps.
        dispatcher.accept_wake(queued.clone());
        assert_eq!(dispatcher.wake_queued_at.len(), 1, "{:?}", dispatcher.wake_queued_at);
        assert!(dispatcher.wake_queued_at.contains_key(&queued));
        // An active target's hint goes to the recheck set and is never stamped.
        dispatcher.stop_hints.lock().unwrap().insert(queued.clone(), Arc::new(StopSignal::new(watch::channel(None).0)));
        dispatcher.accept_wake(queued.clone());
        assert!(dispatcher.deferred_wakes.contains(&queued));
        assert_eq!(dispatcher.wake_queued_at.len(), 1, "an active target adds no stamp");
        stop.send_replace(true);
    }

    // The stamp a queued wake carries becomes one `wake_queue` sample when the
    // target launches, and the stamp is then gone: a sample is never counted twice.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn launching_a_queued_target_reports_its_queue_wait_once() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        let trace = crate::bench_trace::Trace::for_test("fixture");
        dispatcher.trace = Some(trace.clone());
        dispatcher.max_active = 4;
        let key = TargetKey::new(A, "launched", "agent");
        dispatcher.accept_wake(key.clone());
        let target = |key: &TargetKey| WakeTarget { product_id: key.product_id.clone(), session_id: key.session_id.clone(), agent_id: key.agent_id.clone() };
        assert!(dispatcher.launch(target(&key), None), "a free slot launches");
        let counters = trace.wait_counters();
        assert_eq!(counters["wake_queue"]["count"], serde_json::json!(1), "{}", serde_json::to_string(&counters).unwrap());
        assert!(dispatcher.wake_queued_at.is_empty(), "the stamp is consumed on launch");
        // A second launch of the same target (already active) is a no-op and reports nothing.
        assert!(dispatcher.launch(target(&key), None), "an already-active target is reported as handled");
        assert_eq!(trace.wait_counters()["wake_queue"]["count"], serde_json::json!(1), "no second sample");
        stop.send_replace(true);
    }

    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_missed_wake_lookup_leaves_only_the_newer_queued_stamp() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.trace = Some(crate::bench_trace::Trace::for_test("fixture"));
        let key = TargetKey::new(A, "missing", "agent");
        let mut lookup = WakeLookups::default();
        dispatcher.accept_wake(key.clone());
        let old = std::time::Instant::now() - Duration::from_secs(1);
        dispatcher.wake_queued_at.insert(key.clone(), old);
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), 1);

        dispatcher.accept_wake(key.clone());
        let page = lookup.next().await.unwrap();
        assert!(matches!(&page.result, Ok(Ok(targets)) if targets.is_empty()));
        dispatcher.complete_wake_page(page, lookup.reserved());
        assert_eq!(dispatcher.queued_wakes, [key.clone()]);
        assert!(dispatcher.wake_queued_at[&key] > old, "the miss must retire only the old stamp");

        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), 1);
        let page = lookup.next().await.unwrap();
        assert!(matches!(&page.result, Ok(Ok(targets)) if targets.is_empty()));
        dispatcher.complete_wake_page(page, lookup.reserved());
        assert!(dispatcher.wake_queued_at.is_empty(), "the last miss leaves no stamp behind");
        assert!(dispatcher.wake_lookup_at.is_empty(), "the settled pages leave no stamps behind");
        stop.send_replace(true);
    }

    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_failed_wake_lookup_retires_its_stamp_even_without_a_launch() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.trace = Some(crate::bench_trace::Trace::for_test("fixture"));
        let key = TargetKey::new(A, "", "agent");
        let mut lookup = WakeLookups::default();
        dispatcher.accept_wake(key.clone());
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), 1);
        dispatcher.accept_wake(key.clone());
        let newer = dispatcher.wake_queued_at[&key];

        let page = lookup.next().await.unwrap();
        assert!(matches!(&page.result, Ok(Err(StoreError::InvalidIdentity))));
        dispatcher.complete_wake_page(page, lookup.reserved());
        assert_eq!(dispatcher.wake_queued_at[&key], newer);
        assert!(dispatcher.wake_lookup_at.is_empty());
        assert_eq!(dispatcher.counts.lock().unwrap().execution_failures, 1);
        stop.send_replace(true);
    }

    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_requeued_wake_keeps_its_stamp_until_one_successful_launch() {
        let (directory, mut dispatcher, stop) = dispatcher_fixture().await;
        rusqlite::Connection::open(directory.path().join("scheduler.db")).unwrap().execute_batch(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                 status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('ready','agent','product-a','created','running',0,1,1,0);",
        ).unwrap();
        let trace = crate::bench_trace::Trace::for_test("fixture");
        dispatcher.trace = Some(trace.clone());
        let key = TargetKey::new(A, "ready", "agent");
        let mut lookup = WakeLookups::default();
        dispatcher.accept_wake(key.clone());
        let first = dispatcher.wake_queued_at[&key];
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), 1);
        dispatcher.accept_wake(key.clone());
        let page = lookup.next().await.unwrap();
        assert!(matches!(&page.result, Ok(Ok(targets)) if targets.len() == 1));
        dispatcher.complete_wake_page(page, 1); // No slot at this dispatch.
        assert_eq!(dispatcher.queued_wakes, [key.clone()]);
        assert!(dispatcher.queued_index.contains(&key), "a requeued hint is indexed again");
        dispatcher.assert_wake_queue_synced();
        assert_eq!(dispatcher.wake_queued_at[&key], first);
        assert!(dispatcher.wake_lookup_at.is_empty());
        assert_eq!(trace.wait_counters()["wake_queue"]["count"].as_u64(), Some(0));

        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), 1);
        let page = lookup.next().await.unwrap();
        dispatcher.complete_wake_page(page, lookup.reserved());
        assert!(dispatcher.is_active(&key));
        assert!(dispatcher.queued_wakes.is_empty());
        assert!(dispatcher.queued_index.is_empty(), "a launch removes its hint from both halves");
        dispatcher.assert_wake_queue_synced();
        assert!(dispatcher.wake_queued_at.is_empty());
        assert!(dispatcher.wake_lookup_at.is_empty());
        assert_eq!(trace.wait_counters()["wake_queue"]["count"].as_u64(), Some(1));
        stop.send_replace(true);
    }

    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_patrol_launch_retires_old_stamps_without_counting_a_wake() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        let trace = crate::bench_trace::Trace::for_test("fixture");
        dispatcher.trace = Some(trace.clone());
        dispatcher.max_active = 3;
        let key = TargetKey::new(A, "missing", "agent");
        let mut lookup = WakeLookups::default();
        dispatcher.accept_wake(key.clone());
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 0), 1);
        dispatcher.accept_wake(key.clone());
        dispatcher.patrol_pending.push_back(WakeTarget {
            product_id: key.product_id.clone(),
            session_id: key.session_id.clone(),
            agent_id: key.agent_id.clone(),
        });
        dispatcher.drain_patrol(lookup.reserved());
        assert!(dispatcher.is_active(&key));
        assert!(dispatcher.wake_lookup_at.is_empty());
        assert!(dispatcher.wake_queued_at.is_empty());
        assert_eq!(lookup.reserved(), 1, "patrol does not change the lookup reservation");
        assert_eq!(trace.wait_counters()["wake_queue"]["count"].as_u64(), Some(0));

        dispatcher.accept_wake(key.clone());
        assert!(dispatcher.deferred_wakes.contains(&key));
        assert!(dispatcher.wake_queued_at.is_empty(), "an active wake is not yet queued");
        let (&task_id, _) = dispatcher.task_targets.iter().next().unwrap();
        dispatcher.completed(Some(Ok((task_id, Ok(AdvanceOutcome::Idle)))));
        let recheck = dispatcher.wake_queued_at[&key];
        let page = lookup.next().await.unwrap();
        assert!(matches!(&page.result, Ok(Ok(targets)) if targets.is_empty()));
        dispatcher.complete_wake_page(page, lookup.reserved());
        assert_eq!(dispatcher.wake_queued_at[&key], recheck);
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn independent_wake_pages_survive_cancellation_and_hold_repeated_keys_for_recheck() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        #[cfg(feature = "database-contract-tests")]
        {
            dispatcher.trace = Some(crate::bench_trace::Trace::for_test("fixture"));
        }
        dispatcher.max_active = 2 * WAKE_BATCH_SIZE + 2;
        let mut lookup = WakeLookups::default();
        let duplicate = TargetKey::new(A, "race", "agent");
        dispatcher.accept_wake(duplicate.clone());
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 1), 1);
        // The first task has not yet been polled. Another hint might name a
        // later commit and must not be discarded on a miss or a cancelled read.
        lookup.tasks.abort_all();
        dispatcher.accept_wake(duplicate.clone());
        #[cfg(feature = "database-contract-tests")]
        let newer = dispatcher.wake_queued_at[&duplicate];
        for i in 0..2 * WAKE_BATCH_SIZE {
            dispatcher.accept_wake(TargetKey::new(B, &format!("other-{i}"), "agent"));
        }
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 1), 2 * WAKE_BATCH_SIZE);
        assert_eq!(dispatcher.queued_wakes, [duplicate.clone()]);
        assert_eq!(lookup.reserved(), dispatcher.max_active - 1);
        let mut cancelled = 0;
        while let Some(page) = lookup.next().await {
            if page.result.as_ref().is_err_and(|error| error.is_cancelled()) { cancelled += 1; }
            dispatcher.complete_wake_page(page, 1 + lookup.reserved());
        }
        assert_eq!(cancelled, 1);
        assert_eq!(lookup.reserved(), 0);
        #[cfg(feature = "database-contract-tests")]
        {
            assert!(dispatcher.wake_lookup_at.is_empty());
            assert_eq!(dispatcher.wake_queued_at.len(), 1);
            assert_eq!(dispatcher.wake_queued_at[&duplicate], newer);
        }
        assert_eq!(dispatcher.queued_wakes, [duplicate]);
        assert_eq!(dispatcher.start_wake_lookup(&mut lookup, 1), 1);
        let page = lookup.next().await.unwrap();
        assert!(matches!(&page.result, Ok(Ok(targets)) if targets.is_empty()));
        dispatcher.complete_wake_page(page, lookup.reserved());
        #[cfg(feature = "database-contract-tests")]
        assert!(dispatcher.wake_lookup_at.is_empty() && dispatcher.wake_queued_at.is_empty());
        assert_eq!(lookup.reserved(), 0);
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn positive_lookup_consumes_only_hints_seen_before_launch() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        let target = TargetKey::new(A, "session", "agent");
        let newly_runnable = TargetKey::new(B, "session", "agent");

        // Both hints arrived while the Store was reading. Its snapshot found
        // the first key but may have missed the commit for the second one.
        dispatcher.accept_wake(target.clone());
        dispatcher.accept_wake(newly_runnable.clone());
        dispatcher.complete_wake_lookup(Ok(Ok(vec![WakeTarget {
            product_id: target.product_id.clone(),
            session_id: target.session_id.clone(),
            agent_id: target.agent_id.clone(),
        }])), 0);
        assert!(dispatcher.is_active(&target));
        assert_eq!(dispatcher.queued_wakes, [newly_runnable.clone()]);

        dispatcher.accept_wake(target.clone());
        assert!(dispatcher.deferred_wakes.contains(&target));
        let (&task_id, _) = dispatcher.task_targets.iter().next().unwrap();
        dispatcher.completed(Some(Ok((task_id, Ok(AdvanceOutcome::Idle)))));
        assert_eq!(dispatcher.queued_wakes, [newly_runnable, target]);
        stop.send_replace(true);
    }

    // W-06 / P-02. No wake hints. The first page overlaps local tasks that
    // have registered but not acquired a lease yet. The rest of the page
    // sequence must be read without spending a timer period per hundred rows.
    #[tokio::test(start_paused = true)]
    async fn patrol_follows_full_pages_with_idle_slots_before_the_next_tick() {
        let (directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 256;
        let db = rusqlite::Connection::open(directory.path().join("scheduler.db")).unwrap();
        db.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product-a', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<101)
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                 status, folded_through, rev, agent_rev, inbox_rev)
             SELECT printf('s-%04d', n), 'agent', 'product-a', 'created', 'running', 0, 1, 1, 0 FROM ids;",
        ).unwrap();
        for n in 1..=101 {
            let key = TargetKey::new(A, &format!("s-{n:04}"), "agent");
            dispatcher.stop_hints.lock().unwrap().insert(key, Arc::new(StopSignal::new(watch::channel(None).0)));
        }
        let counts = dispatcher.counts.clone();
        let (sender, wakes) = mpsc::channel(HINT_CAPACITY);
        let start = Instant::now();
        let worker = tokio::spawn(dispatcher.run(RecoveryBarrier::expired_only(), sender, wakes));
        // Yield to the SQL worker while keeping the Tokio clock frozen.
        let deadline = std::time::Instant::now() + DEADLINE;
        while counts.lock().unwrap().patrol_rounds < 2 && std::time::Instant::now() < deadline {
            tokio::task::yield_now().await;
        }
        stop.send_replace(true);
        worker.await.unwrap();
        let counts = counts.lock().unwrap();
        assert_eq!(counts.patrol_failures, 0);
        assert_eq!(counts.patrol_rounds, 2, "the tail page cannot wait for a timer");
        assert_eq!(counts.execution_failures, 0);
        assert_eq!(Instant::now(), start);
    }

    #[tokio::test]
    async fn patrol_dispatches_expired_lease_and_keeps_remaining_work_when_hints_reserve_slots() {
        let (directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 2;
        rusqlite::Connection::open(directory.path().join("scheduler.db")).unwrap().execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product-a', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('a-unleased', 'agent', 'product-a', 'created', 'running', 0, 1, 1, 0),
                    ('b-held', 'agent', 'product-a', 'created', 'running', 0, 1, 1, 0),
                    ('z-expired', 'agent', 'product-a', 'created', 'running', 0, 1, 1, 0);
             INSERT INTO lease (session_id, agent_id, product_id, holder, token, expires_at)
             VALUES ('z-expired', 'agent', 'product-a', 'old-node', 'expired', 1),
                    ('b-held', 'agent', 'product-a', 'another-node', 'valid', 9999999999);",
        ).unwrap();

        let expired = TargetKey::new(A, "z-expired", "agent");
        let unleased = TargetKey::new(A, "a-unleased", "agent");
        dispatcher.accept_wake(TargetKey::new(B, "hinted", "agent"));
        let mut patrol = JoinSet::new();
        let mut lookup = WakeLookups::default();
        dispatcher.start_patrol(&mut patrol, 2);
        let wake_slots = dispatcher.start_wake_lookup(&mut lookup, 1);
        assert_eq!(wake_slots, 1);
        let page = timeout(DEADLINE, patrol.join_next()).await.unwrap().unwrap();
        assert!(dispatcher.complete_patrol(page));
        dispatcher.drain_patrol(wake_slots);

        assert!(dispatcher.is_active(&expired));
        assert!(!dispatcher.is_active(&unleased));
        assert_eq!(dispatcher.patrol_pending.len(), 1);
        assert_eq!(target_key(&dispatcher.patrol_pending[0]), unleased);
        assert!(dispatcher.patrol_cursor.is_some());
        assert_eq!(dispatcher.counts.lock().unwrap().patrol_rounds, 1);

        // A new expiry sorts *before* the outstanding continuation. A periodic
        // head check must find it without losing our position in the backlog.
        let cursor = dispatcher.patrol_cursor.clone();
        rusqlite::Connection::open(directory.path().join("scheduler.db")).unwrap().execute_batch(
            "UPDATE lease SET expires_at = 9999999999 WHERE session_id = 'z-expired';
             UPDATE lease SET expires_at = 2 WHERE session_id = 'b-held';",
        ).unwrap();
        dispatcher.start_front_check(&mut patrol);
        let refreshed = timeout(DEADLINE, patrol.join_next()).await.unwrap().unwrap();
        dispatcher.complete_patrol(refreshed);
        assert_eq!(dispatcher.patrol_cursor, cursor);
        assert_eq!(target_key(&dispatcher.patrol_pending[0]), unleased);
        assert_eq!(target_key(&dispatcher.patrol_pending[1]), TargetKey::new(A, "b-held", "agent"));
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn queued_patrol_targets_leave_room_for_fresh_wakes_and_do_not_duplicate_launch() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 2;
        let target = |session: &str| WakeTarget {
            product_id: A.into(), session_id: session.into(), agent_id: "m".into(),
        };
        let wake = target("wake");
        dispatcher.accept_wake(target_key(&wake));
        dispatcher.patrol_pending = [target("first"), target("next"), wake.clone()].into();
        dispatcher.drain_patrol(0);
        assert!(dispatcher.is_active(&target_key(&target("first"))));
        assert_eq!(dispatcher.capacity(), 1, "the waiting hint can still launch");
        dispatcher.complete_wake_lookup(Ok(Ok(vec![wake.clone()])), 0);
        assert!(dispatcher.is_active(&target_key(&wake)));
        assert_eq!(dispatcher.patrol_pending, [target("next")]);
        let id = *dispatcher.task_targets.iter().find(|(_, k)| **k == target_key(&wake)).unwrap().0;
        dispatcher.completed(Some(Ok((id, Ok(AdvanceOutcome::Idle)))));
        dispatcher.drain_patrol(0);
        assert!(dispatcher.is_active(&target_key(&target("next"))));
        assert!(dispatcher.patrol_pending.is_empty());
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn patrol_reserves_startup_capacity_before_registering_a_task() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 3;
        dispatcher.openings = Arc::new(Semaphore::new(1));
        let target = |id: &str| WakeTarget {
            product_id: A.into(), session_id: id.into(), agent_id: "m".into(),
        };
        dispatcher.patrol_pending = [target("a"), target("b")].into();
        dispatcher.drain_patrol(0);
        assert_eq!(dispatcher.patrol_pending, [target("b")]);
        assert_eq!(dispatcher.openings.available_permits(), 0);
        dispatcher.complete_wake_lookup(Ok(Ok(vec![target("fresh")])), 0);
        assert!(dispatcher.is_active(&target_key(&target("fresh"))));
        assert!(!dispatcher.is_active(&target_key(&target("b"))));
        stop.send_replace(true);
        dispatcher.running.shutdown().await;
        assert_eq!(dispatcher.openings.available_permits(), 1);
    }

    // W-05 / W-06. During startup backpressure another node can acquire
    // some of the still-unregistered candidates. Do not spend a task or
    // a claim transaction on a lease that is already known to be held.
    #[tokio::test]
    async fn delayed_patrol_page_drops_peer_claims_and_preserves_the_scan_position() {
        for claimed_index in 0..3 {
            check_delayed_patrol_page(claimed_index).await;
        }
    }

    async fn check_delayed_patrol_page(claimed_index: usize) {
        let (directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 4;
        dispatcher.openings = Arc::new(Semaphore::new(1));
        let db = rusqlite::Connection::open(directory.path().join("scheduler.db")).unwrap();
        db.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product-a', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                 status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('a','m','product-a','created','running',0,1,1,0),
                    ('b','m','product-a','created','running',0,1,1,0),
                    ('c','m','product-a','created','running',0,1,1,0);",
        ).unwrap();
        let mut scan = JoinSet::new();
        dispatcher.start_patrol(&mut scan, 3);
        assert!(dispatcher.complete_patrol(scan.join_next().await.unwrap()));
        let cursor = dispatcher.patrol_cursor.clone();
        // SQL order fixes pagination. Claims may start at any offset in this
        // three-way tie. Check every position of the competing peer.
        let mut order: Vec<_> = dispatcher.patrol_pending.iter().map(target_key).collect();
        assert_eq!(order.len(), 3);
        let claimed = order.remove(claimed_index);
        let waiting = dispatcher.openings.clone().try_acquire_owned().unwrap();
        assert!(!dispatcher.advance_patrol(&mut scan, 0));
        db.execute(
            "INSERT INTO lease (session_id,agent_id,product_id,holder,token,expires_at)
             VALUES (?1,'m','product-a','peer','other',9999999999)",
            [&claimed.session_id],
        ).unwrap();
        drop(waiting);
        assert!(dispatcher.advance_patrol(&mut scan, 0));
        assert!(!dispatcher.complete_patrol(scan.join_next().await.unwrap()));
        assert!(!dispatcher.advance_patrol(&mut scan, 0));
        assert!(!dispatcher.is_active(&claimed));
        assert!(dispatcher.is_active(&order[0]));
        assert_eq!(dispatcher.patrol_pending.len(), 1);
        assert_eq!(target_key(&dispatcher.patrol_pending[0]), order[1]);
        assert_eq!(dispatcher.patrol_cursor, cursor);
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn patrol_refreshes_later_candidates_after_a_peer_claims_without_a_hint() {
        use anywhere_engine_store::{providers::sqlite::SqliteProvider, store::LeaseStore};

        let (directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 16;
        dispatcher.openings = Arc::new(Semaphore::new(1));
        let path = directory.path().join("scheduler.db");
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product-a', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             WITH RECURSIVE ids(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM ids WHERE n<11)
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                 status, folded_through, rev, agent_rev, inbox_rev)
             SELECT printf('s%02d', n), 'm', 'product-a', 'created', 'running', 0, 1, 1, 0 FROM ids;",
        ).unwrap();
        let peer = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap()).await.unwrap();

        let mut scan = JoinSet::new();
        dispatcher.start_patrol(&mut scan, 12);
        assert!(dispatcher.complete_patrol(scan.join_next().await.unwrap()));
        let cursor = dispatcher.patrol_cursor.clone();
        // Tie order can differ per node. Race the first candidate of each
        // refresh window, and verify every surviving launch in that order.
        let order: Vec<_> = dispatcher.patrol_pending.iter().map(target_key).collect();
        assert_eq!(order.len(), 12);
        let permit = dispatcher.openings.clone().try_acquire_owned().unwrap();
        assert!(!dispatcher.advance_patrol(&mut scan, 0));
        assert!(peer.acquire_lease(&order[0].session_id, "m", "peer").await.unwrap().is_some());
        drop(permit);

        assert!(dispatcher.advance_patrol(&mut scan, 0));
        dispatcher.complete_patrol(scan.join_next().await.unwrap());
        assert!(peer.acquire_lease(&order[8].session_id, "m", "peer").await.unwrap().is_some());
        for target in &order[1..8] {
            assert!(!dispatcher.advance_patrol(&mut scan, 0), "use the existing batch");
            assert!(dispatcher.is_active(target));
            let completed = dispatcher.running.join_next_with_id().await;
            dispatcher.completed(completed);
        }

        assert!(dispatcher.advance_patrol(&mut scan, 0), "refresh the next batch before claiming");
        dispatcher.complete_patrol(scan.join_next().await.unwrap());
        assert!(!dispatcher.is_active(&order[8]));
        assert!(!dispatcher.advance_patrol(&mut scan, 0));
        assert!(dispatcher.is_active(&order[9]));
        assert_eq!(dispatcher.patrol_cursor, cursor);
        assert!(dispatcher.queued_wakes.is_empty());
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn repeated_front_checks_leave_a_turn_for_the_buffered_page() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        let target = |session: &str| WakeTarget {
            product_id: A.into(), session_id: session.into(), agent_id: "m".into(),
        };
        dispatcher.patrol_pending = [target("b"), target("c")].into();
        for _ in 0..2 {
            dispatcher.complete_patrol(Ok(Ok(PatrolRead::Front(Some(target("a"))))));
        }
        dispatcher.drain_patrol(0);
        assert!(dispatcher.is_active(&target_key(&target("b"))));
        assert_eq!(dispatcher.patrol_pending, [target("a"), target("c")]);
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn failed_second_recheck_batch_keeps_the_buffered_page() {
        let (_directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = WAKE_BATCH_SIZE + 2;
        dispatcher.openings = Arc::new(Semaphore::new(dispatcher.max_active));
        let pending: VecDeque<_> = (0..WAKE_BATCH_SIZE + 2).map(|n| WakeTarget {
            product_id: A.into(),
            session_id: if n == WAKE_BATCH_SIZE { String::new() } else { format!("s-{n}") },
            agent_id: "m".into(),
        }).collect();
        dispatcher.patrol_pending = pending.clone();
        dispatcher.patrol_freshness = PageFreshness::Buffered { ready: 0 };
        let mut scan = JoinSet::new();
        assert!(dispatcher.advance_patrol(&mut scan, 0));
        dispatcher.complete_patrol(scan.join_next().await.unwrap());
        let suffix: VecDeque<_> = pending.into_iter().skip(WAKE_BATCH_SIZE).collect();
        assert_eq!(dispatcher.patrol_pending, suffix);
        assert!(dispatcher.advance_patrol(&mut scan, 0));
        let result = scan.join_next().await.unwrap();
        assert!(matches!(&result, Ok(Err(StoreError::InvalidIdentity))));
        dispatcher.complete_patrol(result);
        assert_eq!(dispatcher.patrol_pending, suffix);
        assert_eq!(dispatcher.counts.lock().unwrap().patrol_failures, 1);
        assert!(!dispatcher.advance_patrol(&mut scan, 0), "use conditional claims after a failed read");
        assert!(dispatcher.is_active(&target_key(&suffix[1])));
        stop.send_replace(true);
    }

    #[tokio::test]
    async fn recheck_cannot_restore_a_target_launched_by_a_live_wake() {
        let (directory, mut dispatcher, stop) = dispatcher_fixture().await;
        dispatcher.max_active = 2;
        rusqlite::Connection::open(directory.path().join("scheduler.db")).unwrap().execute_batch(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                 status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('a','m','product-a','created','running',0,1,1,0),
                    ('b','m','product-a','created','running',0,1,1,0);",
        ).unwrap();
        let target = |session: &str| WakeTarget {
            product_id: A.into(), session_id: session.into(), agent_id: "m".into(),
        };
        dispatcher.patrol_pending = [target("a"), target("b")].into();
        dispatcher.patrol_freshness = PageFreshness::Buffered { ready: 0 };
        let mut scan = JoinSet::new();
        assert!(dispatcher.advance_patrol(&mut scan, 0));
        let result = scan.join_next().await.unwrap();
        assert!(matches!(&result, Ok(Ok(PatrolRead::Rechecked(ready))) if ready.len() == 2));

        dispatcher.complete_wake_lookup(Ok(Ok(vec![target("a")])), 0);
        let completed = dispatcher.running.join_next_with_id().await;
        dispatcher.completed(completed);
        assert!(!dispatcher.is_active(&target_key(&target("a"))));
        dispatcher.complete_patrol(result);
        assert_eq!(dispatcher.patrol_pending, [target("b")]);
        stop.send_replace(true);
    }

    async fn subscribed_hints() -> (
        Arc<LocalObservation>,
        mpsc::Receiver<TargetKey>,
        StopChannels,
        watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    ) {
        let bus = Arc::new(LocalObservation::new());
        let stop_signals: StopChannels = Arc::default();
        let (sender, wakes) = mpsc::channel(HINT_CAPACITY);
        let (stopping, receiver) = watch::channel(false);
        let reader = tokio::spawn(receive_hints(
            bus.clone(),
            sender,
            stop_signals.clone(),
            receiver,
            Arc::default(),
        ));
        // The spawned reader subscribes on its first poll (`subscribe_hints` is
        // ready for the in-memory bus) before it blocks on `next()`. Yielding once
        // lets a current-thread runtime run that poll; this is task scheduling,
        // not a timed wait.
        tokio::task::yield_now().await;
        (bus, wakes, stop_signals, stopping, reader)
    }

    async fn publish(bus: &LocalObservation, hint: Hint) {
        assert_eq!(bus.publish_hint(hint).await.unwrap(), PublishOutcome::Published);
    }

    struct ReconnectingBus(tokio::sync::Mutex<mpsc::Receiver<mpsc::Receiver<Hint>>>);

    impl MessageBus for ReconnectingBus {
        fn subscribe<'a>(&'a self, _: Target<'a>) -> BusFuture<'a, ObservationSubscription> {
            unreachable!("only run hints use this bus")
        }

        fn observation_snapshot<'a>(&'a self, _: Target<'a>) -> BusFuture<'a, LiveSnapshot> {
            unreachable!("only run hints use this bus")
        }

        fn publish_observation<'a>(&'a self, _: Target<'a>, _: ObservationEvent) -> BusFuture<'a, PublishOutcome> {
            unreachable!("only run hints use this bus")
        }

        fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>> {
            Box::pin(async move {
                let reader = self.0.lock().await.recv().await.ok_or(BusError::Unavailable)?;
                Ok(Box::new(TestHintReader(reader)) as Box<dyn HintReader>)
            })
        }

        fn publish_hint(&self, _: Hint) -> BusFuture<'_, PublishOutcome> {
            unreachable!("the test supplies hints directly")
        }

        fn ready(&self) -> BusFuture<'_, bool> {
            unreachable!("the test controls connection availability")
        }

        fn close(&self) {}
    }

    struct TestHintReader(mpsc::Receiver<Hint>);

    impl HintReader for TestHintReader {
        fn next(&mut self) -> BusFuture<'_, Option<Hint>> {
            Box::pin(async { Ok(self.0.recv().await) })
        }
    }

    #[tokio::test]
    async fn redis_hint_subscription_recovers_and_rechecks_active_leases() {
        use crate::redis_observation::tests::{IsolatedRedis, inspect};

        let fixture = IsolatedRedis::start().await;
        let observer = fixture.bus();
        let (send_stop, _stop) = watch::channel(None);
        let signal = Arc::new(StopSignal::new(send_stop));
        signal.bind("fixture-run");
        let mut recheck = signal.lease_recheck.subscribe();
        let target = TargetKey::new(A, "session", "agent");
        let signals = Arc::new(Mutex::new(HashMap::from([(target.clone(), signal)])));
        let (send_wake, mut wake) = mpsc::channel(1);
        let (stop, stopping) = watch::channel(false);
        let reader = tokio::spawn(receive_hints(
            Arc::new(fixture.bus()), send_wake, signals, stopping, Arc::default(),
        ));

        let subscription_id = timeout(DEADLINE, async {
            loop {
                let mut list = redis::cmd("CLIENT");
                list.arg("LIST").arg("TYPE").arg("PUBSUB");
                let clients: String = inspect(&observer, list).await;
                if let Some(id) = clients.split_whitespace().find_map(|field| field.strip_prefix("id=")) {
                    break id.to_owned();
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("the scheduler subscribed to Redis");
        // Redis reports a Pub/Sub client after the first SUBSCRIBE, before
        // the second acknowledgement and before the scheduler owns its reader.
        // Kill only an established reader, not its initial handshake.
        assert_eq!(observer.publish_hint(Hint::Wake {
            product_id: target.product_id.clone(),
            session_id: target.session_id.clone(),
            agent_id: target.agent_id.clone(),
        }).await.unwrap(), PublishOutcome::Published);
        assert_eq!(timeout(DEADLINE, wake.recv()).await.unwrap(), Some(target));
        assert!(!recheck.has_changed().unwrap());

        let mut kill = redis::cmd("CLIENT");
        kill.arg("KILL").arg("ID").arg(subscription_id);
        assert_eq!(inspect::<u64>(&observer, kill).await, 1);
        timeout(DEADLINE, recheck.changed()).await
            .expect("the restored Redis subscription must cue a lease check").unwrap();
        stop.send_replace(true);
        timeout(DEADLINE, reader).await.unwrap().unwrap();
    }

    // @scenario lease-recovery-clock@f0488277854984c9
    // @proves L-10
    #[tokio::test(start_paused = true)]
    async fn restored_subscription_rechecks_all_active_leases_without_overwriting_stop() {
        let (connections, subscriptions) = mpsc::channel(2);
        let bus = Arc::new(ReconnectingBus(tokio::sync::Mutex::new(subscriptions)));
        let (sender, mut wakes) = mpsc::channel(HINT_CAPACITY);
        let (stopping, receiver) = watch::channel(false);
        let (stop_tx, stop_rx) = watch::channel(None);
        let bound = Arc::new(StopSignal::new(stop_tx));
        bound.bind("run-a");
        let (opening_stop, _opening_stop_rx) = watch::channel(None);
        let opening = Arc::new(StopSignal::new(opening_stop));
        let bound_recheck = bound.lease_recheck.subscribe();
        let opening_recheck = opening.lease_recheck.subscribe();
        let key_a = TargetKey::new(A, "session", "agent");
        let key_b = TargetKey::new(B, "session", "agent");
        let signals = Arc::new(Mutex::new(HashMap::from([
            (key_a.clone(), bound),
            (key_b, opening),
        ])));
        let reader = tokio::spawn(receive_hints(bus, sender, signals, receiver, Arc::default()));
        let (first, connected) = mpsc::channel(2);
        connections.send(connected).await.unwrap();
        first.send(Hint::Stopped {
            product_id: A.into(),
            session_id: "session".into(),
            agent_id: "agent".into(),
            run_id: Some("run-a".into()),
            delivery_id: Some("stop-delivery".into()),
        }).await.unwrap();
        let wake = || Hint::Wake {
            product_id: A.into(),
            session_id: "session".into(),
            agent_id: "agent".into(),
        };
        first.send(wake()).await.unwrap();
        assert_eq!(timeout(DEADLINE, wakes.recv()).await.unwrap(), Some(key_a.clone()));
        assert!(!bound_recheck.has_changed().unwrap(), "first subscription does not recheck");
        assert!(!opening_recheck.has_changed().unwrap());

        drop(first);
        let (restored, reconnected) = mpsc::channel(1);
        connections.send(reconnected).await.unwrap();
        restored.send(wake()).await.unwrap();
        assert_eq!(timeout(DEADLINE, wakes.recv()).await.unwrap(), Some(key_a));
        assert!(bound_recheck.has_changed().unwrap(), "bound Run rechecks before handling hints");
        assert!(opening_recheck.has_changed().unwrap(), "opening task also rechecks");
        assert_eq!(
            stop_rx.borrow().as_ref().and_then(|hint| hint.delivery_id.as_deref()),
            Some("stop-delivery"),
        );
        stopping.send_replace(true);
        reader.await.unwrap();
    }

    /// A Wake under each product for the same pair arrives as two distinct keys:
    /// the queued-wake dedup cannot merge one product's wake into the other's.
    #[tokio::test]
    async fn wake_hints_are_keyed_by_product() {
        let (bus, mut wakes, _signals, stopping, reader) = subscribed_hints().await;
        for product in [A, B] {
            publish(&bus, Hint::Wake {
                product_id: product.into(),
                session_id: "session".into(),
                agent_id: "agent".into(),
            })
            .await;
        }
        // Wait on the result, not on time: the reader hands each key over when
        // the runtime schedules it.
        let a = timeout(DEADLINE, wakes.recv()).await.expect("wake under product A").expect("channel open");
        let b = timeout(DEADLINE, wakes.recv()).await.expect("wake under product B").expect("channel open");
        assert_ne!(a, b);
        assert_eq!(a.product_id, A);
        assert_eq!(b.product_id, B);
        // No third key: a second product does not produce a second wake for the
        // pair, and nothing is duplicated. Give the reader one more poll.
        tokio::task::yield_now().await;
        assert!(wakes.try_recv().is_err(), "exactly one key per product");
        stopping.send_replace(true);
        reader.await.unwrap();
    }

    /// A Stop names the product it belongs to. With the same pair in flight under
    /// both products, only the named product's signal is notified; the other
    /// product's Run is untouched.
    #[tokio::test]
    async fn stop_hint_reaches_only_the_declared_products_task() {
        let (bus, _wakes, signals, stopping, reader) = subscribed_hints().await;
        let (send_a, mut receive_a) = watch::channel(None);
        let (send_b, mut receive_b) = watch::channel(None);
        // Both products' tasks are open and bound to their own Run.
        let signal_a = Arc::new(StopSignal::new(send_a));
        signal_a.bind("run-a");
        signals.lock().unwrap().insert(TargetKey::new(A, "session", "agent"), signal_a);
        let signal_b = Arc::new(StopSignal::new(send_b));
        signal_b.bind("run-b");
        signals.lock().unwrap().insert(TargetKey::new(B, "session", "agent"), signal_b);
        publish(&bus, Hint::Stopped {
            product_id: B.into(),
            session_id: "session".into(),
            agent_id: "agent".into(),
            run_id: Some("run-b".into()),
            delivery_id: None,
        })
        .await;
        // `wait_for` returns when the stop identity is actually present; a bare
        // `changed()` would resolve on the mark alone. Take the owned identity so
        // the borrow ends before the channel is read again.
        let notified = timeout(DEADLINE, receive_b.wait_for(|identity| identity.is_some()))
            .await
            .ok()
            .and_then(|result| result.ok())
            .and_then(|identity| identity.clone());
        assert_eq!(
            notified.as_ref().map(|hint| hint.run.run_id.as_str()),
            Some("run-b"),
            "the declared product's task is notified"
        );
        // Product A's task is likewise open and bound to its own Run. The reader
        // looks the signal up and notifies it in one step, so B's delivery above
        // proves the hint was fully processed; a bounded negative check then rules
        // out any delivery to A rather than racing it.
        let deadline = Instant::now() + Duration::from_millis(100);
        assert!(
            timeout_at(deadline, receive_a.changed()).await.is_err(),
            "a stop under product B must not reach product A's task"
        );
        assert!(receive_a.borrow().is_none());
        stopping.send_replace(true);
        reader.await.unwrap();
    }

    /// Binding is per product: a Run under product B bound to the shared pair
    /// does not make product A's signal report a different Run. `bind` reports
    /// whether a hint arrived before the Run opened; none did here.
    #[test]
    fn binding_is_scoped_to_the_products_own_signal() {
        let a = Arc::new(StopSignal::new(watch::channel(None).0));
        let b = Arc::new(StopSignal::new(watch::channel(None).0));
        assert!(!b.bind("run-b"));
        assert_eq!(b.bound_run().as_deref(), Some("run-b"));
        assert_eq!(a.bound_run(), None, "product A's signal stays unbound");
        assert!(!a.bind("run-a"), "no hint reached product A's signal");
        assert!(a.bind("run-other"), "binding a different Run reports the mismatch");
        assert!(!b.bind("run-b"), "rebinding product B's own Run is consistent");
    }

    /// The dispatcher hands the Store one lookup per queued key. Two products
    /// waiting on the same pair are two lookups in queue order; nothing is merged
    /// or dropped before the Store sees them.
    #[test]
    fn wake_lookups_keep_every_key_under_its_own_product() {
        let a = TargetKey::new(A, "session", "agent");
        let b = TargetKey::new(B, "session", "agent");
        let other = TargetKey::new(A, "other", "agent");
        let keys = [a.clone(), b.clone(), other.clone()];
        let lookups = wake_lookups(&keys);
        assert_eq!(lookups.len(), 3, "one lookup per key, none swallowed");
        assert_eq!(
            (lookups[0].product_id, lookups[0].session_id, lookups[0].agent_id),
            (A, "session", "agent")
        );
        assert_eq!(
            (lookups[1].product_id, lookups[1].session_id, lookups[1].agent_id),
            (B, "session", "agent"),
            "the second product reaches the Store as its own lookup"
        );
        assert_eq!(lookups[2].session_id, "other");
        assert!(wake_lookups(&[]).is_empty());
    }

    /// Feedback through the real Store: the agent belongs to product A. A batch
    /// holding the same pair under both products comes back as exactly A's
    /// target, whichever product was queued first, and the answer re-keys to A's
    /// own scheduling key. B's forged hint produces nothing to launch.
    #[tokio::test]
    async fn lookup_feedback_answers_only_the_owning_product() {
        use anywhere_engine_store::{
            providers::sqlite::SqliteProvider,
            store::WakeStore,
        };
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("wake-feedback.db");
        let store = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap()).await.unwrap();
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product-a', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('session', 'agent', 'product-a', 'created', 'running', 0, 1, 1, 0);",
        ).unwrap();
        let owned = TargetKey::new(A, "session", "agent");
        let forged = TargetKey::new(B, "session", "agent");
        for batch in [[owned.clone(), forged.clone()], [forged.clone(), owned.clone()]] {
            let targets = store.wake_targets(&wake_lookups(&batch)).await.unwrap();
            assert_eq!(targets.len(), 1, "exactly the owning product answers");
            assert_eq!(target_key(&targets[0]), owned, "the answer re-keys to the owner");
        }
        // The forged product alone wakes nothing.
        assert!(store.wake_targets(&wake_lookups(&[forged])).await.unwrap().is_empty());
    }

    /// The scheduler's claim path: `launch` hands `target.product_id` to the
    /// Store, and the Store refuses a product the agent does not belong to
    /// before writing any lease or opening any Run. Driven through the real
    /// SQLite provider with the same arguments `launch` passes.
    #[tokio::test]
    async fn claim_under_a_forged_product_takes_no_lease_and_opens_no_run() {
        use anywhere_engine_store::{
            providers::sqlite::SqliteProvider,
            store::{ClaimedRun, RunClaimStore, RunWriteGuard},
        };
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("claim-product.db");
        let store = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap()).await.unwrap();
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product-a', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('session', 'agent', 'product-a', 'created', 'idle', 0, 1, 1, 0);",
        ).unwrap();
        let key = TargetKey::new(B, "session", "agent");
        let forged = store
            .claim_run_with_boundary(&key.product_id, &key.session_id, &key.agent_id, "r-trespass", "node", false, RunWriteGuard::unrestricted())
            .await
            .unwrap();
        assert!(matches!(forged, ClaimedRun::ProductMismatch), "{forged:?}");
        let leases = |sql: &str| -> i64 {
            rusqlite::Connection::open(&path).unwrap().query_row(sql, [], |row| row.get(0)).unwrap()
        };
        assert_eq!(leases("SELECT count(*) FROM lease"), 0, "the refused claim wrote no lease");
        assert_eq!(leases("SELECT count(*) FROM journal"), 0, "the refused claim opened no Run");

        // Under the owning product the same pair is admitted. The bare claim
        // isolates the lease decision from opening a Run, which needs an agent
        // history this minimal fixture does not seed.
        let owned = TargetKey::new(A, "session", "agent");
        let granted = store
            .claim_lease(&owned.product_id, &owned.session_id, &owned.agent_id, "node")
            .await
            .unwrap();
        assert!(matches!(granted, anywhere_engine_store::store::LeaseClaim::Granted(_)), "{granted:?}");
        assert_eq!(leases("SELECT count(*) FROM lease WHERE holder = 'node'"), 1);
    }
}
