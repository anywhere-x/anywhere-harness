//! Bounded, non-authoritative delivery after a Store operation commits.

use std::collections::{HashMap, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use anywhere_engine_store::store::{RunVersion, observe::docs::{CommittedDocsStore, DocsCoverage, ParentRevision}, process_reads::ProcessReadStore};
use futures_util::{StreamExt, stream::FuturesUnordered};
use sha2::{Digest, Sha256};
use tokio::{sync::{mpsc, watch}, task::JoinHandle};

const PARALLEL_PUBLICATIONS: usize = 12;
const BURST_PUBLICATIONS: usize = 36;
const BURST_START_BACKLOG: usize = HINT_CAPACITY / 2;
const BURST_END_BACKLOG: usize = HINT_CAPACITY / 4;

use crate::{
    committed_docs::{self, CommitCue},
    maintenance::InboxWaitObserver,
    message_bus::{BusError, HINT_CAPACITY, Hint, ObservationEvent, PublishOutcome, SharedMessageBus, Target},
    scheduler::LocalWakeSender,
    shutdown,
};

#[derive(Clone)]
pub(crate) struct Publications {
    urgent: mpsc::Sender<Hint>,
    hints: mpsc::Sender<Hint>,
    observations: Arc<Mutex<Option<ObservationQueue>>>,
    observation_ready: mpsc::Sender<()>,
    queue_drops: Arc<AtomicU64>,
    inbox_waits: Option<InboxWaitObserver>,
    session_idle: Option<mpsc::Sender<SessionIdle>>,
    dropped: Arc<AtomicU64>,
}

/// SV-10. Resolve the parent of an update that carries no commit receipt.
async fn publish_parent(
    store: &impl CommittedDocsStore,
    bus: &dyn crate::message_bus::MessageBus,
    target: Target<'_>,
) -> Result<PublishOutcome, BusError> {
    let Some((parent, cue)) = committed_docs::parent_pipe(store, target).await? else {
        return Ok(PublishOutcome::Skipped);
    };
    let parent_target = Target { agent_id: &parent.agent_id, ..target };
    committed_docs::publish(store, bus, parent_target, cue).await
}

pub(crate) struct SessionIdle {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    agent_id: String,
    run_id: String,
    version: RunVersion,
}

impl SessionIdle {
    pub(crate) fn event_id(&self) -> String {
        // Keep product-supplied identifiers out of the deployment log.
        let identity = serde_json::json!([
            self.product_id, self.session_id, self.agent_id, self.run_id, self.version.journal_seq,
        ]);
        let digest = Sha256::digest(identity.to_string());
        format!("{digest:x}")
    }
}

type SessionKey = Arc<(String, String)>;

struct Observation {
    agent_id: String,
    update: ObservationUpdate,
}

enum ObservationUpdate {
    Transport(ObservationEvent),
    ProcessDirectory(i64),
    Committed { cue: CommitCue, parent: Option<String> },
    CommittedWithParent(CommitCue),
    ResolveParent,
}

struct CoveredRead {
    target_agent_id: String,
    coverage: DocsCoverage,
}

#[derive(Default)]
struct ObservationQueue {
    // A session stays registered while a publication is in flight, even when
    // its queue is empty. A ready session has work and no publication in flight.
    sessions: HashMap<SessionKey, VecDeque<Observation>>,
    ready: VecDeque<SessionKey>,
    outstanding: usize,
    bursting: bool,
}

impl ObservationQueue {
    fn push(&mut self, session: SessionKey, agent_id: &str, update: ObservationUpdate) -> bool {
        // Coalesce before checking capacity, including while all publishers are busy.
        if let Some(last) = self.sessions.get_mut(&session).and_then(VecDeque::back_mut)
            && let (
                ObservationUpdate::Committed { cue: old, parent: old_parent },
                ObservationUpdate::Committed { cue: new, parent: new_parent },
            ) = (&mut last.update, &update)
            // A child announcement and a main-agent commit can share a pipe.
            && old_parent.as_deref().unwrap_or(&last.agent_id) == new_parent.as_deref().unwrap_or(agent_id)
            && old.extend_read(new)
        {
            return true;
        }
        if self.outstanding == HINT_CAPACITY {
            return false;
        }
        let queue = self.sessions.entry(session.clone()).or_insert_with(|| {
            self.ready.push_back(session);
            VecDeque::new()
        });
        queue.push_back(Observation { agent_id: agent_id.to_owned(), update });
        self.outstanding += 1;
        true
    }

    fn next(&mut self, in_flight: usize) -> Option<(SessionKey, Observation)> {
        // Count actual queued items after coalescing. The two thresholds keep
        // the limit steady while the queue drains. Only new starts are gated.
        let backlog = self.outstanding - in_flight;
        if backlog >= BURST_START_BACKLOG {
            self.bursting = true;
        } else if backlog <= BURST_END_BACKLOG {
            self.bursting = false;
        }
        let limit = if self.bursting { BURST_PUBLICATIONS } else { PARALLEL_PUBLICATIONS };
        if in_flight >= limit {
            return None;
        }
        let session = self.ready.pop_front()?;
        let item = self.sessions.get_mut(&session).unwrap().pop_front().unwrap();
        Some((session, item))
    }

    fn complete(&mut self, session: SessionKey, covered: Option<CoveredRead>) {
        self.outstanding -= 1;
        let queue = self.sessions.get_mut(&session).unwrap();
        if let Some(CoveredRead { target_agent_id, coverage }) = covered {
            // The queue already fixes the product and session. An own cue and a
            // child's parent cue can target the same observation pipe. Paired
            // notifications stay in order so both of their targets are serviced.
            while let Some(Observation { agent_id, update: ObservationUpdate::Committed { cue, parent } }) = queue.front_mut()
                && parent.as_deref().unwrap_or(agent_id) == target_agent_id
                && cue.apply_coverage(coverage)
            {
                queue.pop_front();
                self.outstanding -= 1;
            }
        }
        if queue.is_empty() {
            self.sessions.remove(&session);
        } else {
            self.ready.push_back(session);
        }
    }
}

pub(crate) struct PublicationWorkers {
    hints: JoinHandle<()>,
    observations: JoinHandle<()>,
}

impl PublicationWorkers {
    pub(crate) async fn join(self) -> Result<(), &'static str> {
        let (hints, observations) = tokio::join!(self.hints, self.observations);
        hints.and(observations).map_err(|_| "message bus publisher stopped unexpectedly")
    }
}

impl Publications {
    /// Test-only entry without a process directory. Production assembles through
    /// `start_with_directory`; the fixtures that need no directory call this.
    #[cfg(test)]
    pub(crate) fn start(
        store: impl CommittedDocsStore + 'static,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
    ) -> (Self, PublicationWorkers) {
        Self::start_inner(store, bus, stopping, None::<anywhere_engine_store::providers::sqlite::SqliteProvider>, None)
    }

    pub(crate) fn start_with_directory(
        store: impl CommittedDocsStore + ProcessReadStore + Clone + 'static,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
        local_wakes: LocalWakeSender,
    ) -> (Self, PublicationWorkers) {
        Self::start_inner(store.clone(), bus, stopping, Some(store), Some(local_wakes))
    }

    fn start_inner(
        store: impl CommittedDocsStore + 'static,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
        directory: Option<impl ProcessReadStore + 'static>,
        local_wakes: Option<LocalWakeSender>,
    ) -> (Self, PublicationWorkers) {
        let (urgent, mut pending_stops) = mpsc::channel(HINT_CAPACITY);
        let (hints, mut pending_hints) = mpsc::channel(HINT_CAPACITY);
        let observations = Arc::new(Mutex::new(Some(ObservationQueue::default())));
        // Only readiness travels over this channel. The bounded session queues
        // remain accessible to producers even while every worker awaits I/O.
        let (observation_ready, mut pending_observations) = mpsc::channel(1);
        let dropped = Arc::new(AtomicU64::new(0));
        let queue_drops = Arc::new(AtomicU64::new(0));

        // Stops must not wait for either busy SSE writers or a burst of ordinary wakes.
        //
        // Keep one bus publish per await on the broadcast path. This looks like a serialization bug —
        // a 120-way burst waits ~0.5ms per hint here — but it is the closest thing
        // to an admission controller the dispatch path has. Hints are advisory and
        // the SQL claim that follows each one slows down sharply under concurrency,
        // so releasing them at a steady pace keeps claims from trampling each other.
        // Measured 2026-11-27 (perf-dispatch-progress.md): batching these into one
        // pipeline, with or without a bounded claim gate, moved the queue into the
        // claim and made the 120-way p95 25–45% WORSE on both MySQL and PostgreSQL.
        // Do not "fix" this without also raising the claim's service rate.
        let hint_sender = {
            let bus = bus.clone();
            let dropped = dropped.clone();
            let mut stopping = stopping.clone();
            let forward = async move {
                loop {
                    let hint = tokio::select! {
                        biased;
                        hint = pending_stops.recv() => hint,
                        hint = pending_hints.recv() => hint,
                    };
                    let Some(hint) = hint else { break };
                    if local_wakes.as_ref().is_some_and(|local| local.try_wake(&hint)) {
                        continue;
                    }
                    // W13: a hint that goes to the bus waits here for its one
                    // publish (the forwarder is a single task, so this is also
                    // the queue other hints wait in). A hint handed straight to
                    // the local dispatcher is not timed: its queue is
                    // `wake_queue`. With the trace feature off `timed` is the
                    // bare `await`.
                    let published = crate::bench_trace::timed(crate::bench_trace::WaitKind::HintForward, bus.publish_hint(hint)).await;
                    record_failure(&dropped, published);
                }
            };
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    () = shutdown::wait(&mut stopping) => {},
                    () = forward => {},
                }
            })
        };
        let document_sender = {
            let dropped = dropped.clone();
            let queue = observations.clone();
            tokio::spawn(async move {
                let forward = async {
                    let store = &store;
                    let directory = &directory;
                    let bus = bus.as_ref();
                    let dropped = &dropped;
                    let send = |session: SessionKey, item: Observation| async move {
                        let Observation { agent_id, update } = item;
                        let target = Target { product_id: &session.0, session_id: &session.1, agent_id: &agent_id };
                        let mut covered = None;
                        let result = match update {
                            ObservationUpdate::Transport(event) => bus.publish_observation(target, event).await,
                            ObservationUpdate::ProcessDirectory(revision) => {
                                match directory {
                                    Some(store) => publish_process_directory(store, bus, target, revision).await,
                                    None => Ok(PublishOutcome::Skipped),
                                }
                            }
                            ObservationUpdate::Committed { cue, parent } => {
                                let target = Target { agent_id: parent.as_deref().unwrap_or(&agent_id), ..target };
                                committed_docs::publish_with_coverage(store, bus, target, cue).await.map(|publication| {
                                    covered = publication.coverage.map(|coverage| CoveredRead {
                                        target_agent_id: parent.unwrap_or(agent_id),
                                        coverage,
                                    });
                                    publication.outcome
                                })
                            }
                            ObservationUpdate::CommittedWithParent(cue) => {
                                record_failure(dropped, committed_docs::publish(store, bus, target, cue).await);
                                publish_parent(store, bus, target).await
                            }
                            ObservationUpdate::ResolveParent => publish_parent(store, bus, target).await,
                        };
                        record_failure(dropped, result);
                        (session, covered)
                    };
                    // A child's update can also target its parent. Serialize that entire
                    // session, while independent sessions overlap Redis and SQL waits.
                    let mut sending = FuturesUnordered::new();
                    let mut open = true;
                    loop {
                        loop {
                            let next = queue.lock().unwrap().as_mut().unwrap().next(sending.len());
                            let Some((session, item)) = next else { break };
                            sending.push(send(session, item));
                        }
                        if !open && sending.is_empty() {
                            break;
                        }
                        tokio::select! {
                            biased;
                            Some((session, covered)) = sending.next(), if !sending.is_empty() => {
                                queue.lock().unwrap().as_mut().unwrap().complete(session, covered);
                            }
                            // Incoming work can raise the limit even while every
                            // normal slot is waiting on I/O.
                            notification = pending_observations.recv(), if open => {
                                open = notification.is_some();
                            }
                        }
                    }
                };
                let mut stopping = stopping;
                tokio::select! {
                    biased;
                    () = shutdown::wait(&mut stopping) => {},
                    () = forward => {},
                }
                let queued = queue.lock().unwrap().take();
                drop(queued);
            })
        };
        (
            Self {
                urgent, hints, observations, observation_ready, inbox_waits: None, session_idle: None, dropped, queue_drops,
            },
            PublicationWorkers { hints: hint_sender, observations: document_sender },
        )
    }

    pub(crate) fn with_session_idle(mut self) -> (Self, mpsc::Receiver<SessionIdle>) {
        let (sender, pending) = mpsc::channel(HINT_CAPACITY);
        self.session_idle = Some(sender);
        (self, pending)
    }

    pub(crate) fn session_became_idle(&self, target: Target<'_>, run_id: &str, version: RunVersion) {
        let Some(sender) = &self.session_idle else { return };
        let event = SessionIdle {
            product_id: target.product_id.to_owned(),
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            run_id: run_id.to_owned(),
            version,
        };
        if sender.try_send(event).is_err() {
            self.queue_drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn with_inbox_waits(mut self, inbox_waits: InboxWaitObserver) -> Self {
        self.inbox_waits = Some(inbox_waits);
        self
    }

    pub(crate) fn observe_inbox(&self, target: Target<'_>) {
        if let Some(observer) = &self.inbox_waits {
            observer.enqueue(target);
        }
    }

    pub(crate) fn hint(&self, hint: Hint) {
        let queue = if matches!(hint, Hint::Stopped { .. }) { &self.urgent } else { &self.hints };
        if queue.try_send(hint).is_err() {
            self.queue_drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn observe(&self, target: Target<'_>, event: ObservationEvent) {
        self.send_observation(target, ObservationUpdate::Transport(event));
    }

    pub(crate) fn process_directory_changed(&self, product_id: &str, session_id: &str, revision: Option<i64>) {
        let target = crate::session_processes::directory_target(product_id, session_id);
        let update = match revision {
            Some(revision) => ObservationUpdate::ProcessDirectory(revision),
            None => ObservationUpdate::Transport(ObservationEvent::Refresh),
        };
        self.send_observation(target, update);
    }

    pub(crate) fn committed(&self, target: Target<'_>, cue: CommitCue) -> bool {
        self.send_observation(target, ObservationUpdate::Committed { cue, parent: None })
    }

    /// Hold one slot while the session worker publishes the agent's commit
    /// and independently resolves and publishes its parent's change (SV-10).
    pub(crate) fn committed_with_parent(&self, target: Target<'_>, cue: CommitCue) {
        self.send_observation(target, ObservationUpdate::CommittedWithParent(cue));
    }

    /// SV-10. Queue the announcement of this subagent's commit to its parent's
    /// pipe. `receipt` is the parent the commit's receipt declared, when the
    /// announcement follows a fresh commit; `None` keeps the worker's read.
    pub(crate) fn parent(&self, target: Target<'_>, receipt: Option<ParentRevision>) {
        let update = match receipt {
            Some(ParentRevision { agent_id, revision }) => {
                let Some(cue) = CommitCue::new(revision.saturating_sub(1), revision) else { return };
                ObservationUpdate::Committed { cue: cue.child_change(), parent: Some(agent_id) }
            }
            None => ObservationUpdate::ResolveParent,
        };
        self.send_observation(target, update);
    }

    fn send_observation(&self, target: Target<'_>, update: ObservationUpdate) -> bool {
        let session = Arc::new((target.product_id.to_owned(), target.session_id.to_owned()));
        let accepted = self.observations.lock().unwrap().as_mut()
            .is_some_and(|queue| queue.push(session, target.agent_id, update));
        if !accepted {
            self.queue_drops.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        // One notification is enough for the worker to drain all ready sessions.
        let _ = self.observation_ready.try_send(());
        true
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.queue_drops() + self.publish_failures()
    }

    pub(crate) fn queue_drops(&self) -> u64 {
        self.queue_drops.load(Ordering::Relaxed)
    }

    pub(crate) fn publish_failures(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

async fn publish_process_directory(
    store: &impl ProcessReadStore,
    bus: &dyn crate::message_bus::MessageBus,
    target: Target<'_>,
    revision: i64,
) -> Result<PublishOutcome, BusError> {
    if !bus.has_watch(target).await? {
        return Ok(PublishOutcome::Skipped);
    }
    let batch = store.process_directory_batch(target.product_id, target.session_id, revision)
        .await.map_err(|_| BusError::Unavailable)?;
    let event = match batch {
        Some(batch) => ObservationEvent::ProcessDirectory(Arc::new(batch)),
        None => ObservationEvent::Refresh,
    };
    bus.publish_observation(target, event).await
}

fn record_failure(dropped: &AtomicU64, result: Result<PublishOutcome, BusError>) {
    if matches!(result, Ok(PublishOutcome::Dropped) | Err(_)) {
        dropped.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anywhere_engine_store::providers::sqlite::SqliteProvider;
    use std::{num::NonZeroU16, sync::atomic::AtomicUsize, time::Duration};

    #[tokio::test]
    async fn ordinary_wake_uses_local_dispatch_and_falls_back_to_broadcast() {
        use crate::message_bus::MessageBus;
        use tokio::time::timeout;

        let (stop, stopping) = watch::channel(false);
        let bus = Arc::new(crate::realtime::LocalObservation::new());
        let mut remote = bus.subscribe_hints().await.unwrap();
        let (local, mut pending) = LocalWakeSender::channel(HINT_CAPACITY + 1);
        let (publications, workers) = Publications::start_inner(
            ReadRecorder::default(),
            bus,
            stopping,
            None::<SqliteProvider>,
            Some(local.clone()),
        );
        let wake = |agent: &str| Hint::Wake {
            product_id: "product".into(),
            session_id: "session".into(),
            agent_id: agent.into(),
        };
        let stopped = || Hint::Stopped {
            product_id: "product".into(),
            session_id: "session".into(),
            agent_id: "local".into(),
            run_id: Some("run".into()),
            delivery_id: Some("stop".into()),
        };
        let deadline = Duration::from_secs(5);

        publications.hint(wake("local"));
        publications.hint(stopped());
        assert_eq!(timeout(deadline, pending.recv()).await.unwrap().unwrap().agent_id, "local");
        assert!(matches!(timeout(deadline, remote.next()).await.unwrap().unwrap(),
            Some(Hint::Stopped { .. })));

        for _ in 0..HINT_CAPACITY {
            assert!(local.try_wake(&wake("queued")));
        }
        publications.hint(wake("full"));
        assert!(matches!(timeout(deadline, remote.next()).await.unwrap().unwrap(),
            Some(Hint::Wake { agent_id, .. }) if agent_id == "full"));

        pending.try_recv().unwrap();
        pending.close();
        publications.hint(wake("closed"));
        assert!(matches!(timeout(deadline, remote.next()).await.unwrap().unwrap(),
            Some(Hint::Wake { agent_id, .. }) if agent_id == "closed"));

        stop.send_replace(true);
        workers.join().await.unwrap();
    }

    // @proves H-05 H-06 H-07
    #[tokio::test]
    async fn saturated_session_idle_queue_preserves_accepted_events() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteProvider::open(&dir.path().join("engine.db"), NonZeroU16::MIN)
            .await
            .unwrap();
        let (stop, stopping) = watch::channel(false);
        let (publications, workers) = Publications::start(
            store, Arc::new(crate::realtime::LocalObservation::new()), stopping,
        );
        let (publications, mut events) = publications.with_session_idle();
        let target = Target { product_id: "product", session_id: "session", agent_id: "agent" };
        let capacity = HINT_CAPACITY as u64;
        assert_eq!(events.max_capacity(), HINT_CAPACITY);

        for journal_seq in 1..=capacity {
            publications.session_became_idle(target, "run", RunVersion { revision: 1, journal_seq });
        }
        assert_eq!(publications.dropped(), 0);
        publications.session_became_idle(target, "run", RunVersion {
            revision: 1, journal_seq: capacity + 1,
        });
        assert_eq!(publications.dropped(), 1);
        for journal_seq in 1..=capacity {
            assert_eq!(events.try_recv().unwrap().version.journal_seq, journal_seq);
        }
        assert!(matches!(events.try_recv(), Err(mpsc::error::TryRecvError::Empty)));

        stop.send_replace(true);
        workers.join().await.unwrap();
    }

    #[tokio::test]
    async fn session_idle_diagnostics_preserve_the_commit_identity_and_product_scope() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteProvider::open(&dir.path().join("engine.db"), NonZeroU16::MIN)
            .await
            .unwrap();
        let (stop, stopping) = watch::channel(false);
        let (publications, workers) = Publications::start(
            store, Arc::new(crate::realtime::LocalObservation::new()), stopping.clone(),
        );
        let (publications, mut events) = publications.with_session_idle();
        let target = Target { product_id: "first-product", session_id: "session", agent_id: "agent" };
        let version = RunVersion { revision: 12, journal_seq: 20 };
        publications.session_became_idle(target, "run", version);
        publications.session_became_idle(Target { product_id: "second-product", ..target }, "run", version);
        publications.session_became_idle(target, "run", RunVersion { journal_seq: 24, ..version });
        assert_eq!(publications.dropped(), 0);
        drop(publications);
        let expected = [("first-product", 20), ("second-product", 20), ("first-product", 24)].map(
            |(product, seq)| {
                let identity = serde_json::to_string(&(product, "session", "agent", "run", seq)).unwrap();
                let digest = Sha256::digest(identity);
                format!("{digest:x}")
            },
        );
        for id in expected {
            let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await.unwrap().unwrap();
            assert_eq!(event.event_id(), id);
        }
        assert!(events.recv().await.is_none());
        stop.send_replace(true);
        workers.join().await.unwrap();
    }

    // @proves MB-08 SV-03
    #[test]
    fn observation_queue_stays_at_twelve_until_half_capacity_is_waiting() {
        let mut queue = ObservationQueue::default();
        let enqueue = |queue: &mut ObservationQueue, index: usize| {
            let session = Arc::new(("product".into(), index.to_string()));
            assert!(queue.push(session, "main", ObservationUpdate::Transport(ObservationEvent::Refresh)));
        };
        for in_flight in 0..12 {
            enqueue(&mut queue, in_flight);
            assert!(queue.next(in_flight).is_some());
        }
        for index in 12..(12 + HINT_CAPACITY / 2 - 1) {
            enqueue(&mut queue, index);
        }
        assert!(queue.next(12).is_none());
        enqueue(&mut queue, 12 + HINT_CAPACITY / 2 - 1);
        assert!(queue.next(12).is_some());
    }

    // @proves MB-08 SV-03
    #[tokio::test]
    async fn blocked_projection_does_not_stall_another_session_or_reorder_its_own() {
        use crate::message_bus::MessageBus;
        use anywhere_engine_store::store::observe::{ObserveTarget, ObserveError, docs::DocsBatch};
        use tokio::{sync::Notify, time::timeout};

        struct Gated {
            entered: mpsc::UnboundedSender<(String, i64, i64)>,
            release: Arc<Notify>,
        }
        impl CommittedDocsStore for Gated {
            async fn committed_docs(&self, product_id: &str, target: ObserveTarget<'_>, from: i64, to: i64)
                -> Result<DocsBatch, ObserveError>
            {
                self.entered.send((target.session_id.to_owned(), from, to)).unwrap();
                if target.session_id == "slow" && to == 2 {
                    self.release.notified().await;
                }
                Ok(projected_batch(Target { product_id, session_id: target.session_id, agent_id: target.agent_id }, from, to))
            }
        }
        let (stop, stopping) = watch::channel(false);
        let bus = Arc::new(crate::realtime::LocalObservation::new());
        let slow = Target { product_id: "product", session_id: "slow", agent_id: "main" };
        let fast = Target { session_id: "fast", ..slow };
        let _first = bus.subscribe(slow).await.unwrap();
        let _second = bus.subscribe(fast).await.unwrap();
        let (entered, mut reads) = mpsc::unbounded_channel();
        let release = Arc::new(Notify::new());
        let (publications, workers) = Publications::start(Gated { entered, release: release.clone() }, bus, stopping);
        let budget = Duration::from_secs(5);
        publications.committed(slow, CommitCue::new(1, 2).unwrap());
        assert_eq!(timeout(budget, reads.recv()).await.unwrap(), Some(("slow".into(), 1, 2)));
        publications.committed(slow, CommitCue::new(2, 3).unwrap());
        publications.committed(slow, CommitCue::new(3, 4).unwrap());
        publications.committed(slow, CommitCue::new(6, 7).unwrap());
        publications.committed(fast, CommitCue::new(1, 2).unwrap());
        assert_eq!(timeout(budget, reads.recv()).await.unwrap(), Some(("fast".into(), 1, 2)));
        assert!(reads.try_recv().is_err());
        release.notify_one();
        assert_eq!(timeout(budget, reads.recv()).await.unwrap(), Some(("slow".into(), 2, 4)));
        assert_eq!(timeout(budget, reads.recv()).await.unwrap(), Some(("slow".into(), 6, 7)));
        stop.send_replace(true);
        workers.join().await.unwrap();
    }

    #[test]
    fn queued_reads_keep_direct_projections_and_version_gaps_separate() {
        let target = Target { product_id: "p", session_id: "s", agent_id: "agent" };
        let projection = Arc::new(projected_batch(target, 3, 4));
        let mut direct = CommitCue::new(3, 4).unwrap().with_projection(Some(&projection));
        let mut read = CommitCue::new(1, 3).unwrap();
        assert!(!read.extend_read(&direct));
        assert!(!direct.extend_read(&CommitCue::new(4, 5).unwrap()));
        assert!(!read.extend_read(&CommitCue::new(4, 5).unwrap()));
        assert!(!read.extend_read(&CommitCue::new(2, 4).unwrap()));
        assert!(read.extend_read(&CommitCue::new(3, 4).unwrap()));
    }

    // @proves MB-08 SV-03 V-20
    #[tokio::test]
    async fn saturated_publishers_accept_a_contiguous_burst_as_one_read() {
        use crate::message_bus::{MessageBus, ObservationRead, ObservationRecord};
        use anywhere_engine_store::store::observe::{ObserveError, ObserveTarget, docs::DocsBatch};
        use tokio::{sync::Semaphore, time::timeout};

        struct Gated {
            reads: mpsc::UnboundedSender<(String, i64, i64)>,
            release: Arc<Semaphore>,
        }

        impl CommittedDocsStore for Gated {
            async fn committed_docs(&self, product_id: &str, target: ObserveTarget<'_>, from: i64, to: i64)
                -> Result<DocsBatch, ObserveError>
            {
                self.reads.send((target.session_id.to_owned(), from, to)).unwrap();
                if target.session_id.starts_with("blocked-") {
                    self.release.acquire().await.unwrap().forget();
                }
                Ok(projected_batch(Target { product_id, session_id: target.session_id, agent_id: target.agent_id }, from, to))
            }
        }

        let (_stop, stopping) = watch::channel(false);
        let bus = Arc::new(crate::realtime::LocalObservation::new());
        let target = Target { product_id: "product", session_id: "burst", agent_id: "main" };
        let mut subscription = bus.subscribe(target).await.unwrap();
        let (reads, mut entered) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let (publications, workers) = Publications::start(Gated { reads, release: release.clone() }, bus.clone(), stopping);
        let budget = Duration::from_secs(5);
        let mut blockers = Vec::new();
        for index in 0..PARALLEL_PUBLICATIONS {
            let session_id = format!("blocked-{index}");
            let blocked = Target { session_id: &session_id, ..target };
            blockers.push(bus.subscribe(blocked).await.unwrap());
            publications.committed(blocked, CommitCue::new(0, 1).unwrap());
            assert_eq!(timeout(budget, entered.recv()).await.unwrap(), Some((session_id, 0, 1)));
        }

        let latest = HINT_CAPACITY as i64 + 8;
        for from in 0..latest {
            publications.committed(target, CommitCue::new(from, from + 1).unwrap());
        }
        assert_eq!(publications.queue_drops(), 0);
        assert!(entered.try_recv().is_err());
        release.add_permits(PARALLEL_PUBLICATIONS);
        assert_eq!(timeout(budget, entered.recv()).await.unwrap(), Some(("burst".into(), 0, latest)));
        let delivered = timeout(budget, subscription.reader.next(&subscription.start)).await.unwrap().unwrap();
        let ObservationRead::Event { event: ObservationRecord::DocsBatch(batch), .. } = delivered else {
            panic!("expected the complete queued interval");
        };
        assert_eq!((batch.coverage().from_rev, batch.coverage().to_rev), (0, latest));
        drop(publications);
        timeout(budget, workers.join()).await.unwrap().unwrap();
        assert!(entered.try_recv().is_err());
    }

    struct PublicationProbe {
        attempted: mpsc::UnboundedSender<(String, ObservationEvent)>,
        first_interval: Result<PublishOutcome, BusError>,
        watch_checks: Arc<AtomicUsize>,
    }

    impl crate::message_bus::MessageBus for PublicationProbe {
        fn subscribe<'a>(&'a self, _: Target<'a>) -> crate::message_bus::BusFuture<'a, crate::message_bus::ObservationSubscription> {
            unreachable!()
        }
        fn observation_snapshot<'a>(&'a self, _: Target<'a>) -> crate::message_bus::BusFuture<'a, crate::message_bus::live::LiveSnapshot> {
            unreachable!()
        }
        fn has_watch<'a>(&'a self, target: Target<'a>) -> crate::message_bus::BusFuture<'a, bool> {
            self.watch_checks.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::ready(Ok(target.agent_id != "unwatched")))
        }
        fn publish_observation<'a>(&'a self, target: Target<'a>, event: ObservationEvent) -> crate::message_bus::BusFuture<'a, PublishOutcome> {
            let result = if matches!(&event, ObservationEvent::DocsBatch(batch) if batch.coverage().from_rev == 1) {
                self.first_interval
            } else {
                Ok(PublishOutcome::Published)
            };
            self.attempted.send((target.agent_id.to_owned(), event)).unwrap();
            Box::pin(std::future::ready(result))
        }
        fn subscribe_hints(&self) -> crate::message_bus::BusFuture<'_, Box<dyn crate::message_bus::HintReader>> {
            unreachable!()
        }
        fn publish_hint(&self, _: Hint) -> crate::message_bus::BusFuture<'_, PublishOutcome> {
            unreachable!()
        }
        fn ready(&self) -> crate::message_bus::BusFuture<'_, bool> {
            unreachable!()
        }
        fn close(&self) {}
    }

    // @proves MB-08 SV-10
    #[tokio::test]
    async fn paired_publications_check_each_watch_and_handle_each_failure_in_session_order() {
        use anywhere_engine_store::store::{StoreError, observe::{ObserveError, ObserveTarget, docs::DocsBatch}};
        use tokio::sync::Notify;

        struct ParentLookup {
            reading: Arc<Notify>,
            release: Arc<Notify>,
        }

        impl CommittedDocsStore for ParentLookup {
            async fn committed_docs(&self, product_id: &str, target: ObserveTarget<'_>, from: i64, to: i64)
                -> Result<DocsBatch, ObserveError>
            {
                assert_ne!(target.agent_id, "unwatched");
                let target = Target { product_id, session_id: target.session_id, agent_id: target.agent_id };
                if (from, to) == (0, 1) {
                    self.reading.notify_one();
                    self.release.notified().await;
                    return Ok(projected_batch(target, from, 3));
                }
                Ok(projected_batch(target, from, to))
            }

            async fn parent_revision(&self, _: &str, _: &str, child: &str) -> Result<Option<ParentRevision>, StoreError> {
                let agent_id = match child {
                    "parent-error" => return Err(StoreError::InconsistentState),
                    "parent-unwatched" => "unwatched",
                    _ => "main",
                };
                Ok(Some(ParentRevision { agent_id: agent_id.into(), revision: 9 }))
            }
        }

        let (_stop, stopping) = watch::channel(false);
        let (attempted, mut events) = mpsc::unbounded_channel();
        let bus = Arc::new(PublicationProbe {
            attempted,
            first_interval: Err(BusError::Unavailable),
            watch_checks: Arc::new(AtomicUsize::new(0)),
        });
        let reading = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let lookup = ParentLookup { reading: reading.clone(), release: release.clone() };
        let (publications, workers) = Publications::start(lookup, bus, stopping);
        let main = Target { product_id: "product", session_id: "session", agent_id: "main" };
        let child = Target { agent_id: "child", ..main };
        let budget = Duration::from_secs(5);
        publications.committed(child, CommitCue::new(0, 1).unwrap());
        tokio::time::timeout(budget, reading.notified()).await.unwrap();
        // The first append covers the child's half of the paired notification.
        // The probe rejects the paired child append. Its parent still publishes.
        publications.committed_with_parent(child, CommitCue::new(1, 2).unwrap());
        publications.observe(main, ObservationEvent::Refresh);
        for agent_id in ["unwatched", "parent-unwatched", "parent-error"] {
            publications.committed_with_parent(Target { agent_id, ..main }, CommitCue::new(2, 3).unwrap());
        }
        publications.observe(main, ObservationEvent::Refresh);
        release.notify_one();

        for (agent, revision) in [
            ("child", Some(3)), ("child", Some(2)), ("main", Some(9)), ("main", None),
            ("main", Some(9)), ("parent-unwatched", Some(3)), ("parent-error", Some(3)), ("main", None),
        ] {
            let (actual_agent, event) = tokio::time::timeout(budget, events.recv()).await.unwrap().unwrap();
            assert_eq!(actual_agent, agent);
            match event {
                ObservationEvent::DocsBatch(batch) => assert_eq!(Some(batch.coverage().to_rev), revision),
                ObservationEvent::Refresh => assert_eq!(None, revision),
                _ => panic!("unexpected observation"),
            }
        }
        assert_eq!(publications.publish_failures(), 2);
        assert_eq!(publications.queue_drops(), 0);
        drop(publications);
        tokio::time::timeout(budget, workers.join()).await.unwrap().unwrap();
        assert!(events.try_recv().is_err());
    }

    // @proves MB-08 SV-03
    #[tokio::test]
    async fn saturated_observations_expand_then_return_to_normal_as_work_finishes() {
        use anywhere_engine_store::store::observe::{ObserveError, ObserveTarget, docs::DocsBatch};
        use tokio::{sync::oneshot, time::timeout};

        struct Started {
            session: usize,
            finished: usize,
            release: oneshot::Sender<()>,
        }

        struct GatedReads(mpsc::UnboundedSender<Started>, AtomicUsize);

        impl CommittedDocsStore for GatedReads {
            async fn committed_docs(&self, product: &str, target: ObserveTarget<'_>, from: i64, to: i64)
                -> Result<DocsBatch, ObserveError>
            {
                let (release, gate) = oneshot::channel();
                self.0.send(Started {
                    session: target.session_id.parse().unwrap(),
                    finished: self.1.load(Ordering::Relaxed),
                    release,
                }).ok().unwrap();
                gate.await.unwrap();
                self.1.fetch_add(1, Ordering::Relaxed);
                Ok(projected_batch(Target { product_id: product, session_id: target.session_id, agent_id: target.agent_id }, from, to))
            }
        }

        let (_stop, stopping) = watch::channel(false);
        let (attempted, mut published) = mpsc::unbounded_channel();
        let bus = Arc::new(PublicationProbe {
            attempted,
            first_interval: Ok(PublishOutcome::Published),
            watch_checks: Arc::new(AtomicUsize::new(0)),
        });
        let (entered, mut reads) = mpsc::unbounded_channel();
        let (publications, workers) = Publications::start(GatedReads(entered, AtomicUsize::new(0)), bus, stopping);
        let budget = Duration::from_secs(5);
        let enqueue = |index: usize| publications.committed(
            Target { product_id: "product", session_id: &index.to_string(), agent_id: "main" },
            CommitCue::new(0, 1).unwrap(),
        );
        let mut running = VecDeque::new();
        for index in 0..12 {
            enqueue(index);
            let read = timeout(budget, reads.recv()).await.unwrap().unwrap();
            assert_eq!((read.session, read.finished), (index, 0));
            running.push_back(read.release);
        }
        // The worker cannot run again before this synchronous burst finishes.
        for index in 12..=HINT_CAPACITY {
            enqueue(index);
        }
        assert_eq!(publications.queue_drops(), 1);
        let mut extra = Vec::new();
        for _ in 12..36 {
            let read = timeout(budget, reads.recv()).await.expect("saturation opens more slots").unwrap();
            assert_eq!(read.finished, 0);
            extra.push(read.session);
            running.push_back(read.release);
        }
        extra.sort_unstable();
        assert!(extra.into_iter().eq(12..36));

        let backlog_after_expansion = HINT_CAPACITY - 36;
        let expanded_refills = backlog_after_expansion - HINT_CAPACITY / 4;
        for refill in 0..expanded_refills {
            running.pop_front().unwrap().send(()).unwrap();
            timeout(budget, published.recv()).await.unwrap().unwrap();
            let read = timeout(budget, reads.recv()).await.unwrap().unwrap();
            assert_eq!((read.session, read.finished), (36 + refill, refill + 1));
            running.push_back(read.release);
        }

        for _ in 0..(36 - 12 + 1) {
            running.pop_front().unwrap().send(()).unwrap();
            timeout(budget, published.recv()).await.unwrap().unwrap();
        }
        let read = timeout(budget, reads.recv()).await.unwrap().unwrap();
        assert_eq!((read.session, read.finished), (36 + expanded_refills, expanded_refills + 25));
        running.push_back(read.release);
        assert_eq!(running.len(), 12);

        drop(publications);
        for release in running {
            release.send(()).unwrap();
        }
        let mut remaining = Vec::new();
        for _ in 37 + expanded_refills..HINT_CAPACITY {
            let read = timeout(budget, reads.recv()).await.unwrap().unwrap();
            remaining.push(read.session);
            read.release.send(()).unwrap();
        }
        remaining.sort_unstable();
        assert!(remaining.into_iter().eq(37 + expanded_refills..HINT_CAPACITY));
        timeout(budget, workers.join()).await.unwrap().unwrap();
        // All remaining accepted jobs published, including the twelve held when
        // the limit went back down.
        assert_eq!(published.len(), HINT_CAPACITY - expanded_refills - 25);
        assert!(reads.try_recv().is_err());
    }

    // @proves MB-08 SV-03 SV-10 V-20
    #[tokio::test]
    async fn only_appended_coverage_retires_pending_reads_for_the_same_target() {
        use anywhere_engine_store::store::observe::{ObserveError, ObserveTarget, docs::DocsBatch};
        use tokio::{sync::Notify, time::timeout};

        struct ReadAhead {
            reads: mpsc::UnboundedSender<(String, i64, i64)>,
            release: Arc<Notify>,
        }
        impl CommittedDocsStore for ReadAhead {
            async fn committed_docs(&self, product_id: &str, target: ObserveTarget<'_>, from: i64, to: i64)
                -> Result<DocsBatch, ObserveError>
            {
                self.reads.send((target.agent_id.to_owned(), from, to)).unwrap();
                let through = if (from, to) == (1, 2) {
                    self.release.notified().await;
                    5
                } else if (from, to) == (7, 8) {
                    return Err(ObserveError::ChangeLimitExceeded);
                } else {
                    to
                };
                Ok(projected_batch(Target { product_id, session_id: target.session_id, agent_id: target.agent_id }, from, through))
            }
        }

        let budget = Duration::from_secs(5);
        let parent = Target { product_id: "product", session_id: "session", agent_id: "main" };
        let child = Target { agent_id: "child", ..parent };
        let sibling = Target { agent_id: "sibling", ..parent };
        let unwatched = Target { agent_id: "unwatched", ..parent };
        let receipt = |revision| Some(ParentRevision { agent_id: parent.agent_id.to_owned(), revision });

        for first_interval in [
            Ok(PublishOutcome::Published), Ok(PublishOutcome::Skipped),
            Ok(PublishOutcome::Dropped), Err(BusError::Unavailable),
        ] {
            let appended = first_interval == Ok(PublishOutcome::Published);
            let (_stop, stopping) = watch::channel(false);
            let (attempted, mut published) = mpsc::unbounded_channel();
            let bus = Arc::new(PublicationProbe {
                attempted,
                first_interval,
                watch_checks: Arc::new(AtomicUsize::new(0)),
            });
            let (reads, mut entered) = mpsc::unbounded_channel();
            let release = Arc::new(Notify::new());
            let (publications, workers) = Publications::start(ReadAhead { reads, release: release.clone() }, bus, stopping);

            publications.parent(child, receipt(2));
            assert_eq!(timeout(budget, entered.recv()).await.unwrap(), Some(("main".into(), 1, 2)));
            if appended {
                publications.committed(parent, CommitCue::new(1, 3).unwrap());
            }
            publications.parent(child, receipt(3));
            publications.parent(child, receipt(4));
            publications.committed(parent, CommitCue::new(4, 5).unwrap());
            publications.committed(parent, CommitCue::new(4, 7).unwrap());
            publications.observe(parent, ObservationEvent::Refresh);
            publications.committed(parent, CommitCue::new(4, 5).unwrap());
            publications.parent(sibling, receipt(8));
            publications.committed(parent, CommitCue::new(7, 9).unwrap());
            publications.committed(unwatched, CommitCue::new(0, 1).unwrap());
            publications.parent(sibling, receipt(10));
            release.notify_one();
            drop(publications);
            timeout(budget, workers.join()).await.unwrap().unwrap();

            let mut expected_reads = Vec::new();
            if !appended {
                expected_reads.push((2, 5));
            }
            expected_reads.extend([(5, 7), (4, 5), (7, 8), (7, 9), (9, 10)]);
            for (from, to) in expected_reads {
                assert_eq!(entered.try_recv().unwrap(), ("main".into(), from, to));
            }
            assert!(entered.try_recv().is_err());

            let mut events = Vec::new();
            while let Ok((agent, event)) = published.try_recv() {
                assert_eq!(agent, "main");
                events.push(match event {
                    ObservationEvent::DocsBatch(batch) => {
                        let coverage = batch.coverage();
                        (Some(coverage.from_rev), coverage.to_rev)
                    }
                    ObservationEvent::Docs { revision } => (None, revision),
                    ObservationEvent::Refresh => (None, 0),
                    _ => panic!("unexpected observation"),
                });
            }
            let mut expected_events = vec![(Some(1), 5)];
            if !appended {
                expected_events.push((Some(2), 5));
            }
            expected_events.extend([(Some(5), 7), (None, 0), (Some(4), 5), (None, 8), (Some(7), 9), (Some(9), 10)]);
            assert_eq!(events, expected_events);
        }
    }

    // A Store whose only job is to record what the publication worker read.
    #[derive(Clone, Default)]
    struct ReadRecorder {
        state: Arc<StoreReads>,
    }

    #[derive(Default)]
    struct StoreReads {
        documents: AtomicUsize,
    }

    impl anywhere_engine_store::store::observe::docs::CommittedDocsStore for ReadRecorder {
        async fn committed_docs(
            &self,
            product_id: &str,
            target: anywhere_engine_store::store::observe::ObserveTarget<'_>,
            from: i64,
            to: i64,
        ) -> Result<
            anywhere_engine_store::store::observe::docs::DocsBatch,
            anywhere_engine_store::store::observe::ObserveError,
        > {
            self.state.documents.fetch_add(1, Ordering::Relaxed);
            Ok(projected_batch(
                Target { product_id, session_id: target.session_id, agent_id: target.agent_id },
                from, to,
            ))
        }
    }

    /// A one-entry committed interval carrying model output, decoded through the
    /// same public packet the bus accepts. Its text is already the public copy:
    /// the producer masked it and the public reader never masks again.
    fn projected_batch(
        target: Target<'_>,
        from: i64,
        to: i64,
    ) -> anywhere_engine_store::store::observe::docs::DocsBatch {
        use anywhere_engine_store::store::observe::docs::DocsBatch;
        let payload = serde_json::json!({
            "scope": {
                "session_id": target.session_id,
                "agent_id": target.agent_id,
                "product_id": target.product_id,
            },
            "from_rev": from,
            "to_rev": to,
            "docs": {"timeline": [{
                "agent_id": target.agent_id, "seq": 1, "idx": 0, "entry_key": "model:1",
                "last_seq": 1, "rev": to, "run_id": "fixture-run", "step": 1,
                "kind": "model.call.content",
                "payload": {"content": "answer [redacted] tail"},
                "replaces": [],
            }]},
        });
        DocsBatch::decode(&serde_json::to_vec(&payload).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn direct_projection_skips_the_redundant_watch_probe() {
        let (stop, stopping) = watch::channel(false);
        let (attempted, mut events) = mpsc::unbounded_channel();
        let watch_checks = Arc::new(AtomicUsize::new(0));
        let bus = Arc::new(PublicationProbe {
            attempted,
            first_interval: Ok(PublishOutcome::Published),
            watch_checks: watch_checks.clone(),
        });
        let recorder = ReadRecorder::default();
        let (publications, workers) = Publications::start(recorder.clone(), bus, stopping);
        let target = Target { product_id: "product", session_id: "session", agent_id: "watched" };
        let projection = Arc::new(projected_batch(target, 1, 2));
        publications.committed(target, CommitCue::new(1, 2).unwrap().with_projection(Some(&projection)));
        let (agent, event) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await.expect("direct projection was submitted").unwrap();
        assert_eq!(agent, "watched");
        assert!(matches!(event, ObservationEvent::DocsBatch(batch) if batch.coverage().from_rev == 1 && batch.coverage().to_rev == 2));
        assert_eq!(watch_checks.load(Ordering::Relaxed), 0);
        assert_eq!(recorder.state.documents.load(Ordering::Relaxed), 0);
        stop.send_replace(true);
        workers.join().await.unwrap();
    }

    // @proves CF-30 MB-08
    // The worker publishes a watched interval exactly as the Store produced it:
    // no configuration read and no second masking pass on the delivery path.
    #[tokio::test]
    async fn a_watched_interval_is_published_without_rereading_or_remasking() {
        use crate::message_bus::{MessageBus, ObservationRead, ObservationRecord};

        let (stop, stopping) = watch::channel(false);
        let bus = Arc::new(crate::realtime::LocalObservation::new());
        let recorder = ReadRecorder::default();
        let (publications, workers) = Publications::start(recorder.clone(), bus.clone(), stopping);

        let watched = Target { product_id: "product", session_id: "session", agent_id: "watched" };
        let subscription = bus.subscribe(watched).await.unwrap();
        // A commit of an agent nobody watches.
        publications.committed(
            Target { agent_id: "unwatched", ..watched },
            CommitCue::new(1, 2).unwrap(),
        );
        // The watched commit rides its own projection, so it needs no document read.
        let projection = Arc::new(projected_batch(watched, 1, 2));
        publications.committed(
            watched,
            CommitCue::new(1, 2).unwrap().with_projection(Some(&projection)),
        );

        let mut reader = subscription.reader;
        let event = tokio::time::timeout(Duration::from_secs(5), reader.next(&subscription.start))
            .await
            .expect("the watched interval is published")
            .unwrap();
        let ObservationRead::Event { event: ObservationRecord::DocsBatch(delivered), .. } = event else {
            panic!("expected the committed batch of the watched pipe");
        };
        let wire = serde_json::to_value(&delivered).unwrap();
        assert_eq!(wire["docs"]["timeline"][0]["payload"]["content"], "answer [redacted] tail");
        assert_eq!(recorder.state.documents.load(Ordering::Relaxed), 0);
        stop.send_replace(true);
        workers.join().await.unwrap();
    }
}
