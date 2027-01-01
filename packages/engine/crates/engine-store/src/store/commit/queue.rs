//! Bounded cross-session commit coordination. SQL, connection cleanup and
//! driver-specific error classification stay with the provider.
use super::{
    PreparedRunCommit, RunCommitOutcome,
    checkpoint::{CheckpointKind, MAX_MEMBER_BYTES, classify, member_bytes},
};
use crate::bench_sql::{BatchQueue, BatchShape, note_batch};
use crate::store::{
    LeaseToken, RunWriteGuard, StoreError, delivery::PreparedToolDelivery, read_batch::SessionBurst,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
// Only the contract-test hold below counts members.
#[cfg(feature = "database-contract-tests")]
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot},
    time::{Duration, Instant, timeout_at},
};

pub(crate) const MAX_CLOSES: usize = 16;
// Group density must not increase the retained work or aggregate payload budget.
const PENDING_PER_CONNECTION: usize = 8;
const MAX_GROUP_BYTES: usize = 8 * MAX_MEMBER_BYTES;
pub(crate) struct CloseQueue {
    tools: Lane,
    parks: Lane,
    terminals: Lane,
    child_terminals: Lane,
    child_dispatches: Lane,
    child_owners: Mutex<std::collections::HashSet<String>>,
    boundaries: Lane,
    capacity: Arc<Semaphore>,
    max_pending: usize,
    // Contract-test fixture only: members the next group this queue opens
    // must hold before its leader may collect it. Whether commits fired
    // together share one physical batch otherwise depends on each peer being
    // polled inside the leader's checkout, which is the host's to decide.
    #[cfg(feature = "database-contract-tests")]
    hold: AtomicUsize,
}

#[derive(Default)]
struct ProductLane {
    group: Weak<Group>,
    recent: SessionBurst,
    last_burst: Option<Instant>,
}

impl ProductLane {
    fn should_gather(&mut self, session: &str, now: Instant) -> bool {
        // External model waiting must not split a proven multi-session wave
        // into individual writes. Only three distinct recent sessions refresh
        // this bounded hint; one caller cannot keep it alive. It changes no
        // group's collection window, checkout deadline or retained-work budget.
        const BURST_MEMORY: Duration = Duration::from_secs(2);
        if self.recent.observe(session, now) {
            self.last_burst = Some(now);
        }
        self.last_burst
            .is_some_and(|last| now.duration_since(last) < BURST_MEMORY)
    }
}

struct Lane {
    open: Mutex<HashMap<String, ProductLane>>,
    turn: Arc<Semaphore>,
}

impl Lane {
    fn new() -> Self {
        Self {
            open: Mutex::default(),
            turn: Arc::new(Semaphore::new(1)),
        }
    }
}

impl CloseQueue {
    pub(crate) fn new(connections: u32) -> Self {
        let max_pending = (connections as usize)
            .saturating_mul(PENDING_PER_CONNECTION)
            .min(Semaphore::MAX_PERMITS);
        Self {
            tools: Lane::new(),
            parks: Lane::new(),
            terminals: Lane::new(),
            child_terminals: Lane::new(),
            child_dispatches: Lane::new(),
            child_owners: Mutex::default(),
            boundaries: Lane::new(),
            capacity: Arc::new(Semaphore::new(max_pending)),
            max_pending,
            #[cfg(feature = "database-contract-tests")]
            hold: AtomicUsize::new(0),
        }
    }

    /// Contract-test fixture only. The next group this queue opens cannot be
    /// collected until it holds `members` requests, so commits a test fires
    /// together form one physical batch on every host. The hold shapes that
    /// one group and is spent; a group that never reaches the number is still
    /// released at its leader's deadline.
    #[cfg(feature = "database-contract-tests")]
    pub(crate) fn hold_next(&self, members: usize) {
        self.hold.store(members.clamp(1, MAX_CLOSES), Ordering::Release);
    }

    // A one-shot hint routes a known child terminal before checkout. Losing
    // it only costs a probe: the locked head always verifies the role.
    pub(crate) fn note_child(&self, token: &LeaseToken) {
        let owner = token.observation_owner();
        let mut known = self.child_owners.lock().unwrap();
        if known.len() >= self.max_pending {
            known.clear();
        }
        known.insert(owner);
    }

    pub(crate) fn eligible(
        &self,
        request: &PreparedRunCommit,
        delivery: Option<&PreparedToolDelivery>,
    ) -> Option<CheckpointKind> {
        let kind = classify(request, delivery)?;
        if kind == CheckpointKind::TextTerminal {
            let owner = request.lease.observation_owner();
            if self.child_owners.lock().unwrap().remove(&owner) {
                return Some(CheckpointKind::ChildTerminal);
            }
        }
        Some(kind)
    }

    // Only eligible callers wait here, before borrowing a connection. The
    // outer provider deadline includes this FIFO wait and any fallback.
    pub(crate) async fn admit(&self) -> Result<OwnedSemaphorePermit, StoreError> {
        self.capacity
            .clone()
            .acquire_owned()
            .await
            .map_err(StoreError::backend)
    }
}

struct Group {
    burst: bool,
    full: Notify,
    // Wakes a held leader when a member joins. Separate from `full`, whose
    // permit also tells `gather` not to wait for the lane.
    #[cfg(feature = "database-contract-tests")]
    joined: Notify,
    turn: Arc<Semaphore>,
    pending: Mutex<Option<Vec<Member>>>,
    phase: Arc<PhaseGate>,
    label: Arc<BatchLabel>,
    #[cfg(feature = "database-contract-tests")]
    hold: usize,
}

pub(crate) struct Member {
    // The driver can still hold this member after its caller times out.
    // Do not admit a replacement until both have released the payload.
    _admission: Arc<OwnedSemaphorePermit>,
    pub(crate) request: Arc<PreparedRunCommit>,
    pub(crate) delivery: Option<Arc<PreparedToolDelivery>>,
    pub(crate) kind: CheckpointKind,
    bytes: usize,
    guard: RunWriteGuard,
    reply: Mutex<Option<oneshot::Sender<Result<RunCommitOutcome, StoreError>>>>,
}

pub(crate) struct Ticket {
    driver: Option<Arc<Group>>,
    phase: Arc<PhaseGate>,
    label: Arc<BatchLabel>,
    // Set once this caller collected the group, i.e. executed its SQL. It also
    // receives through `receive`, and must not be relabelled a peer there.
    executed: bool,
    reply: oneshot::Receiver<Result<RunCommitOutcome, StoreError>>,
}

// The same mutex orders the caller's timeout against handing COMMIT to SQLx.
// A dropped leader closes all channels. Before COMMIT, peers can retry the
// original request. Afterwards, only confirmation of that identity is safe.
#[derive(Default)]
pub(crate) struct PhaseGate(Mutex<bool>);

// The physical batch a group became, settled once by its leader. Peers read it
// when their reply arrives. It names the batch by a bounded number and counts
// its members; it holds no request, SQL or credential.
//
// The type and both methods exist in every build, so a queue's call sites carry
// no feature gate. Everything that stores a label lives in the `batch` module,
// which is compiled only with the trace feature. Without it `settle` and `peer`
// report nothing and no batch number is ever taken: a production batch
// allocates and retains nothing for a label.
#[derive(Default)]
pub(crate) struct BatchLabel(#[cfg(feature = "database-contract-tests")] batch::Stored);

impl BatchLabel {
    pub(crate) fn settle(&self, queue: BatchQueue, members: usize) -> Option<BatchShape> {
        #[cfg(feature = "database-contract-tests")]
        return self.0.settle(queue, members);
        #[cfg(not(feature = "database-contract-tests"))]
        {
            let _ = (queue, members);
            None
        }
    }

    /// The batch this group became, seen by a member that did not execute it.
    /// `None` until the leader settles it; a released caller then ran alone.
    pub(crate) fn peer(&self) -> Option<BatchShape> {
        #[cfg(feature = "database-contract-tests")]
        return self.0.peer();
        #[cfg(not(feature = "database-contract-tests"))]
        None
    }

    /// The same membership, for a member that ran SQL of its own before it
    /// joined the group. `None` until the leader settles it.
    pub(crate) fn peer_read(&self) -> Option<BatchShape> {
        #[cfg(feature = "database-contract-tests")]
        return self.0.peer_read();
        #[cfg(not(feature = "database-contract-tests"))]
        None
    }
}

/// The label's storage. This whole module is the one place the trace feature is
/// tested for batch labels; the public methods above are the same in every build.
#[cfg(feature = "database-contract-tests")]
mod batch {
    use super::BatchShape;
    use crate::bench_sql::{BatchQueue, BatchRole};
    use std::sync::Mutex;

    #[derive(Default)]
    pub(super) struct Stored(Mutex<Option<BatchShape>>);

    impl Stored {
        pub(super) fn settle(&self, queue: BatchQueue, members: usize) -> Option<BatchShape> {
            let mut settled = self.0.lock().unwrap();
            // The number is taken here, not at the call site, so a build without
            // the trace feature never advances the counter.
            Some(*settled.get_or_insert_with(|| BatchShape {
                id: BatchShape::next_id(),
                role: BatchRole::Leader,
                members: members as u32,
                queue,
            }))
        }

        pub(super) fn peer(&self) -> Option<BatchShape> {
            self.0.lock().unwrap().map(|shape| BatchShape { role: BatchRole::Peer, ..shape })
        }

        /// The same membership for a caller that ran SQL of its own before it
        /// joined: same batch, same member count, its own role.
        pub(super) fn peer_read(&self) -> Option<BatchShape> {
            self.0.lock().unwrap().map(|shape| BatchShape { role: BatchRole::PeerRead, ..shape })
        }
    }
}

impl PhaseGate {
    pub(crate) fn issued(&self) -> bool {
        *self.0.lock().unwrap()
    }

    pub(crate) fn issue_if(&self, ready: impl FnOnce() -> bool) -> bool {
        let mut issued = self.0.lock().unwrap();
        if *issued || !ready() {
            return false;
        }
        *issued = true;
        true
    }

    pub(crate) fn classify<T>(&self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        match *self.0.lock().unwrap() {
            false => result,
            // Once sent, no member can infer rollback from a missing or
            // unreadable acknowledgement, including the connection owner.
            true => result.map_err(|error| match error {
                StoreError::CommitUnknown(_) => error,
                other => StoreError::CommitUnknown(Box::new(other)),
            }),
        }
    }
}

impl CloseQueue {
    pub(crate) fn enqueue(
        &self,
        request: Arc<PreparedRunCommit>,
        delivery: Option<Arc<PreparedToolDelivery>>,
        kind: CheckpointKind,
        guard: RunWriteGuard,
        admission: Arc<OwnedSemaphorePermit>,
    ) -> Ticket {
        let (sender, reply) = oneshot::channel();
        let member = Member {
            _admission: admission,
            bytes: member_bytes(&request, delivery.as_deref()).unwrap_or(usize::MAX),
            request,
            delivery,
            kind,
            guard,
            reply: Mutex::new(Some(sender)),
        };
        let lane = match kind {
            CheckpointKind::Boundary => &self.boundaries,
            CheckpointKind::ToolClose | CheckpointKind::ToolDispatch => &self.tools,
            CheckpointKind::InboxPark => &self.parks,
            CheckpointKind::TextTerminal => &self.terminals,
            CheckpointKind::ChildTerminal => &self.child_terminals,
            CheckpointKind::ChildDispatch => &self.child_dispatches,
        };
        let mut open = lane.open.lock().unwrap();
        let product = &member.request.product_id;
        // The admission semaphore bounds the number of live drivers. Do not
        // retain the history of inactive products beyond that same limit.
        if open.len() >= self.max_pending && !open.contains_key(product) {
            open.retain(|_, entry| entry.group.strong_count() > 0);
        }
        let entry = open.entry(product.clone()).or_default();
        let burst = entry.should_gather(&member.request.session_id, Instant::now());
        if let Some(group) = entry.group.upgrade() {
            let mut pending = group.pending.lock().unwrap();
            if let Some(rows) = pending.as_mut() {
                let total = rows
                    .iter()
                    .fold(0usize, |n, row| n.saturating_add(row.bytes))
                    .saturating_add(member.bytes);
                if rows.len() < MAX_CLOSES
                    && total <= MAX_GROUP_BYTES
                    && rows[0].request.product_id == member.request.product_id
                    && rows
                        .iter()
                        .all(|r| r.request.session_id != member.request.session_id)
                {
                    rows.push(member);
                    if rows.len() == MAX_CLOSES || total == MAX_GROUP_BYTES {
                        group.full.notify_one();
                    }
                    #[cfg(feature = "database-contract-tests")]
                    group.joined.notify_one();
                    return Ticket {
                        driver: None,
                        phase: group.phase.clone(),
                        label: group.label.clone(),
                        executed: false,
                        reply,
                    };
                }
                // This arrival opens a new group below. The byte-limited old
                // group cannot collect further members through this lane.
                if total > MAX_GROUP_BYTES {
                    group.full.notify_one();
                }
            }
        }
        let phase = Arc::new(PhaseGate::default());
        let group = Arc::new(Group {
            burst,
            full: Notify::new(),
            #[cfg(feature = "database-contract-tests")]
            joined: Notify::new(),
            turn: lane.turn.clone(),
            pending: Mutex::new(Some(vec![member])),
            phase: phase.clone(),
            label: Arc::new(BatchLabel::default()),
            // A hold belongs to the next group opened, never to a later one.
            #[cfg(feature = "database-contract-tests")]
            hold: self.hold.swap(0, Ordering::AcqRel),
        });
        entry.group = Arc::downgrade(&group);
        let label = group.label.clone();
        Ticket {
            driver: Some(group),
            phase,
            label,
            executed: false,
            reply,
        }
    }
}

impl Group {
    async fn gather(&self, deadline: Instant) -> Option<OwnedSemaphorePermit> {
        // A burst can span several completed writes. A short, fixed window
        // lets the next group fill even if the previous writer just finished.
        // The timer never owns a SQL connection and no arrival extends it.
        if self.burst {
            let until = deadline.min(Instant::now() + Duration::from_millis(8));
            let _ = timeout_at(until, self.full.notified()).await;
            return self.turn.clone().try_acquire_owned().ok();
        }
        let until = deadline.min(Instant::now() + Duration::from_millis(1));
        tokio::select! {
            biased;
            permit = self.turn.clone().acquire_owned() => permit.ok(),
            () = self.full.notified() => None,
            () = tokio::time::sleep_until(until) => None,
        }
    }

    // Contract-test fixture only. The leader waits here, owning neither a
    // connection nor the lane turn, until the held membership has arrived.
    // `full` releases a group that can grow no further; the deadline one that
    // never reaches the number.
    #[cfg(feature = "database-contract-tests")]
    async fn hold_open(&self, deadline: Instant) {
        loop {
            let waiting = self
                .pending
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|rows| rows.len() < self.hold);
            if !waiting {
                return;
            }
            let released = timeout_at(deadline, async {
                tokio::select! {
                    () = self.joined.notified() => (),
                    () = self.full.notified() => (),
                }
            })
            .await;
            if released.is_err() {
                return;
            }
        }
    }
}

// The same wait, already boxed. Building the box here keeps `hold_open`'s
// state out of the frame of the function that awaits it (`Ticket::collect`,
// deep in the commit chain's poll stack).
#[cfg(feature = "database-contract-tests")]
fn held_open(group: &Group, deadline: Instant) -> std::pin::Pin<Box<impl Future<Output = ()> + '_>> {
    Box::pin(group.hold_open(deadline))
}

impl Ticket {
    pub(crate) fn phase(&self) -> Arc<PhaseGate> {
        self.phase.clone()
    }

    // The group remains open during checkout. A single member reuses the
    // checkout, and the lane permit covers its ordinary transaction too.
    pub(crate) async fn collect<C>(
        &mut self,
        deadline: Instant,
        turn: &mut Option<OwnedSemaphorePermit>,
        checkout: impl Future<Output = Result<C, StoreError>>,
    ) -> Result<Option<(C, Option<Batch>)>, StoreError> {
        let Some(group) = self.driver.take() else {
            return Ok(None);
        };
        self.executed = true;
        // Contract-test fixture only: a held group is collected once its held
        // membership has arrived, not by winning a race against it. Awaited only
        // under a hold, and boxed in its own function: `collect` is polled deep
        // in the commit chain, which a debug build polls within bytes of a
        // Windows worker's stack limit, so even an unreached await point here
        // only fits beside the boxed checkout the MySQL group hands in.
        #[cfg(feature = "database-contract-tests")]
        if group.hold != 0 {
            held_open(&group, deadline).await;
        }
        *turn = group.gather(deadline).await;
        let conn = checkout.await?;
        let mut members = group.pending.lock().unwrap().take().unwrap();
        members.retain(|job| !job.cancelled());
        if let Some(shape) = group.label.settle(BatchQueue::Commit, members.len()) {
            note_batch(shape);
        }
        if members.len() < 2 || Instant::now() >= deadline {
            return Ok(Some((conn, None)));
        }
        members.sort_unstable_by(|a, b| a.request.session_id.cmp(&b.request.session_id));
        Ok(Some((
            conn,
            Some(Batch {
                members,
                phase: self.phase(),
            }),
        )))
    }

    // Before COMMIT the last Batch owner must first finish rollback or
    // discard the connection. Dropping its senders then releases the peers.
    // An explicit producer refusal is authoritative even if rollback lost
    // its acknowledgement. Only an unanswered driver reports cleanup failure.
    pub(crate) async fn receive(
        self,
        cleanup: Result<(), StoreError>,
    ) -> Result<Option<RunCommitOutcome>, StoreError> {
        let result = match self.reply.await {
            Ok(result) => result.map(Some),
            Err(err) if *self.phase.0.lock().unwrap() => {
                Err(StoreError::CommitUnknown(Box::new(err)))
            }
            Err(_) => cleanup.map(|()| None),
        };
        // Only a caller that received its group's outcome ran as a peer. A
        // caller the group released (`Ok(None)`) is unlabelled here: the
        // provider's own-transaction fallback then labels it leader of one,
        // so its phases never masquerade as a peer's wait.
        if !self.executed
            && matches!(result, Ok(Some(_)))
            && let Some(shape) = self.label.peer()
        {
            note_batch(shape);
        }
        result
    }
}

impl Member {
    fn cancelled(&self) -> bool {
        self.reply
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(oneshot::Sender::is_closed)
    }

    fn send(&self, result: Result<RunCommitOutcome, StoreError>) {
        if let Some(reply) = self.reply.lock().unwrap().take() {
            let _ = reply.send(result);
        }
    }
}

pub(crate) struct Batch {
    members: Vec<Member>,
    phase: Arc<PhaseGate>,
}

impl Batch {
    pub(crate) fn members(&self) -> &[Member] {
        &self.members
    }

    /// A grouped direct projection must account for every declared subject.
    /// A child commit also advances the parent directory. A delivery can
    /// change a different document, so both keep the authorized read path.
    pub(crate) fn can_project_directly(&self, main: impl ExactSizeIterator<Item = bool>) -> bool {
        main.len() == self.members.len() && self.members.iter().zip(main).all(|(member, is_main)| {
            is_main && member.request.direct_observation_candidate(member.delivery.is_some())
        })
    }

    // A refusal belongs to exactly one caller. Deliver it synchronously,
    // before any rollback await can drop the leader and invite a retry.
    pub(crate) fn check_guards(&self) -> Result<(), StoreError> {
        for member in &self.members {
            if member.cancelled() {
                return Err(StoreError::WriteCancelled);
            }
            if let Err(error) = member.guard.check() {
                member.send(Err(error));
                return Err(StoreError::WriteCancelled);
            }
        }
        Ok(())
    }

    pub(crate) fn issue_commit(&self, outcomes: &[RunCommitOutcome]) -> Result<(), StoreError> {
        if outcomes.len() != self.members.len() || self.phase.issued() {
            return Err(StoreError::InconsistentState);
        }
        self.phase
            .issue_if(|| !self.members.iter().any(Member::cancelled))
            .then_some(())
            .ok_or(StoreError::WriteCancelled)
    }

    pub(crate) fn publish(&self, outcomes: Vec<RunCommitOutcome>) {
        for (member, outcome) in self.members.iter().zip(outcomes) {
            member.send(Ok(outcome));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{RunRowKind, RunVersion, commit::PreparedRow};

    fn submit(queue: &CloseQueue, product: &str, session: &str) -> Ticket {
        let admission = Arc::new(queue.capacity.clone().try_acquire_owned().unwrap());
        submit_admitted(queue, product, session, admission)
    }

    fn submit_admitted(
        queue: &CloseQueue,
        product: &str,
        session: &str,
        admission: Arc<OwnedSemaphorePermit>,
    ) -> Ticket {
        submit_admitted_sized(queue, product, session, admission, None)
    }

    fn submit_admitted_sized(
        queue: &CloseQueue,
        product: &str,
        session: &str,
        admission: Arc<OwnedSemaphorePermit>,
        size: Option<usize>,
    ) -> Ticket {
        let mut request = PreparedRunCommit {
            product_id: product.into(),
            session_id: session.into(),
            agent_id: "main".into(),
            run_id: "run".into(),
            lease: LeaseToken("token".into()),
            expected: RunVersion {
                revision: 1,
                journal_seq: 1,
            },
            rows: vec![PreparedRow {
                kind: RunRowKind::BoundaryNotice,
                source_key: "notice".into(),
                content: serde_json::json!({}),
                serialized: "{}".into(),
                digest: String::new(),
                interrupted_context: None,
            }],
            release_lease: false,
        };
        if let Some(size) = size {
            let previous = member_bytes(&request, None).unwrap();
            assert!(size >= previous);
            request.run_id.push_str(&"x".repeat(size - previous));
            assert_eq!(member_bytes(&request, None), Some(size));
            assert_eq!(classify(&request, None), Some(CheckpointKind::Boundary));
        }
        queue.enqueue(
            Arc::new(request),
            None,
            CheckpointKind::Boundary,
            RunWriteGuard::unrestricted(),
            admission,
        )
    }

    #[test]
    fn pending_budget_does_not_grow_with_group_member_capacity() {
        let queue = CloseQueue::new(32);
        assert_eq!(queue.capacity.available_permits(), 256);
        assert_eq!(queue.max_pending, 256);
    }

    #[test]
    fn a_group_splits_at_the_existing_total_payload_budget() {
        let queue = CloseQueue::new(3);
        let mut tickets = Vec::new();
        for i in 0..(MAX_GROUP_BYTES / MAX_MEMBER_BYTES) {
            let admission = Arc::new(queue.capacity.clone().try_acquire_owned().unwrap());
            tickets.push(submit_admitted_sized(
                &queue,
                "a",
                &i.to_string(),
                admission,
                Some(MAX_MEMBER_BYTES),
            ));
        }
        let group = tickets[0].driver.as_ref().unwrap();
        assert!(
            tickets
                .iter()
                .all(|ticket| Arc::ptr_eq(&ticket.phase, &group.phase))
        );
        let pending = group.pending.lock().unwrap();
        assert_eq!(
            pending
                .as_ref()
                .unwrap()
                .iter()
                .map(|row| row.bytes)
                .sum::<usize>(),
            MAX_GROUP_BYTES
        );
        drop(pending);
        let next = submit(&queue, "a", "next");
        assert!(!Arc::ptr_eq(&group.phase, &next.phase));
        assert!(next.driver.is_some());
    }

    #[tokio::test]
    async fn byte_limited_groups_wake_without_waiting_for_the_collection_timer() {
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };
        for size in [MAX_MEMBER_BYTES, MAX_MEMBER_BYTES - 1] {
            let queue = CloseQueue::new(4);
            let seed = submit(&queue, "a", "seed-one").driver.unwrap();
            let _second = submit(&queue, "a", "seed-two");
            let _third = submit(&queue, "a", "seed-three");
            drop(seed.pending.lock().unwrap().take());
            drop(seed);
            let until = Instant::now() + Duration::from_secs(10);
            queue
                .boundaries
                .open
                .lock()
                .unwrap()
                .get_mut("a")
                .unwrap()
                .recent
                .pin(until);
            let sized = |session: &str| {
                let admission = Arc::new(queue.capacity.clone().try_acquire_owned().unwrap());
                submit_admitted_sized(&queue, "a", session, admission, Some(size))
            };
            let first = sized("first").driver.unwrap();
            let mut waiting = std::pin::pin!(first.gather(until));
            poll_fn(|cx| {
                assert!(waiting.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let peers: Vec<_> = (1..8).map(|i| sized(&i.to_string())).collect();
            assert!(
                peers
                    .iter()
                    .all(|peer| Arc::ptr_eq(&first.phase, &peer.phase))
            );
            let _next = if size < MAX_MEMBER_BYTES {
                poll_fn(|cx| {
                    assert!(waiting.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                let next = sized("next");
                assert!(!Arc::ptr_eq(&first.phase, &next.phase));
                Some(next)
            } else {
                None
            };
            poll_fn(|cx| {
                assert!(
                    waiting.as_mut().poll(cx).is_ready(),
                    "a byte-full group must wake before the timer"
                );
                Poll::Ready(())
            })
            .await;
        }
    }

    #[test]
    fn small_members_fill_the_larger_group_without_more_pending_capacity() {
        let queue = CloseQueue::new(3);
        let tickets: Vec<_> = (0..MAX_CLOSES)
            .map(|i| submit(&queue, "a", &i.to_string()))
            .collect();
        assert!(
            tickets
                .iter()
                .all(|ticket| Arc::ptr_eq(&ticket.phase, &tickets[0].phase))
        );
        assert_eq!(
            tickets[0]
                .driver
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .len(),
            16
        );
        assert!(!Arc::ptr_eq(
            &submit(&queue, "a", "next").phase,
            &tickets[0].phase
        ));
    }

    #[test]
    fn interleaved_products_keep_independent_open_groups() {
        let queue = CloseQueue::new(1);
        let a = submit(&queue, "a", "first");
        let b = submit(&queue, "b", "first");
        let a2 = submit(&queue, "a", "second");
        let b2 = submit(&queue, "b", "second");
        assert!(!Arc::ptr_eq(&a.phase, &b.phase));
        assert!(Arc::ptr_eq(&a.phase, &a2.phase));
        assert!(Arc::ptr_eq(&b.phase, &b2.phase));
        let duplicate = submit(&queue, "a", "first");
        assert!(!Arc::ptr_eq(&a.phase, &duplicate.phase));
    }

    #[tokio::test]
    async fn repeated_small_writes_do_not_open_a_burst_window() {
        let queue = CloseQueue::new(2);
        for _ in 0..3 {
            let first = submit(&queue, "a", "one").driver.unwrap();
            let other = submit(&queue, "a", "two");
            assert!(Arc::ptr_eq(&first.phase, &other.phase));
            assert!(
                !first.burst,
                "two sessions cannot fill the rest of the batch"
            );
            drop(first.pending.lock().unwrap().take());
        }
    }

    #[test]
    fn proven_cross_session_activity_survives_external_wait_but_still_expires() {
        let mut lane = ProductLane::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        assert!(!lane.should_gather("first", at(0)));
        assert!(!lane.should_gather("second", at(1)));
        assert!(lane.should_gather("third", at(2)));
        assert!(
            lane.should_gather("fourth", at(1002)),
            "external model waiting must not erase the observed multi-session burst"
        );
        assert!(lane.should_gather("fourth", at(1999)));
        assert!(
            !lane.should_gather("fourth", at(2002)),
            "one repeat session must not refresh the proven burst"
        );
        assert!(
            !ProductLane::default().should_gather("fourth", at(1002)),
            "a different product cannot inherit another lane's burst"
        );
    }

    #[test]
    fn a_brief_gap_between_dense_writes_keeps_the_next_group_open() {
        let mut lane = ProductLane::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        assert!(!lane.should_gather("first", at(0)));
        assert!(!lane.should_gather("second", at(1)));
        assert!(lane.should_gather("third", at(2)));
        // A short gap interrupts the arrivals, but the previous group was dense.
        assert!(lane.should_gather("fourth", at(16)));
        assert!(lane.should_gather("fifth", at(20)));
        // Two repeat callers cannot keep this window open forever.
        assert!(lane.should_gather("fourth", at(26)));
        assert!(lane.should_gather("fifth", at(27)));
        assert!(lane.should_gather("sixth", at(28)));
        assert!(!lane.should_gather("fourth", at(2028)));
        assert!(!lane.should_gather("fifth", at(2029)));
        assert!(!lane.should_gather("seventh", at(2100)));
    }

    #[test]
    fn staggered_sessions_can_gather_across_finished_groups() {
        let queue = CloseQueue::new(2);
        // Pin recent arrivals so scheduler delays cannot expire them.
        let until = Instant::now() + Duration::from_secs(10);
        for session in ["one", "two", "three"] {
            let group = submit(&queue, "product", session).driver.unwrap();
            drop(group.pending.lock().unwrap().take());
            let mut open = queue.boundaries.open.lock().unwrap();
            open.get_mut("product").unwrap().recent.pin(until);
        }
        let next = submit(&queue, "product", "four").driver.unwrap();
        assert!(
            next.burst,
            "the previous three sessions used separate transactions"
        );
        let other = submit(&queue, "other", "five").driver.unwrap();
        assert!(!other.burst, "the burst belongs to its own product");
    }

    #[tokio::test]
    async fn a_fresh_group_in_a_burst_can_fill_even_when_the_writer_is_idle() {
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };
        let queue = CloseQueue::new(3);
        let first = submit(&queue, "a", "one").driver.unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        let _second = submit(&queue, "a", "other");
        let _third = submit(&queue, "a", "third");
        let idle = first
            .gather(until)
            .await
            .expect("first caller takes the idle lane");
        drop(first.pending.lock().unwrap().take());
        drop(idle);
        // Pin the arrival within the burst even when the test task is descheduled.
        let mut open = queue.boundaries.open.lock().unwrap();
        let recent = &mut open.get_mut("a").unwrap().recent;
        recent.pin(until);
        drop(open);
        let next = submit(&queue, "a", "two").driver.unwrap();
        let mut waiting = std::pin::pin!(next.gather(until));
        poll_fn(|cx| {
            assert!(
                waiting.as_mut().poll(cx).is_pending(),
                "the next burst should gather before checkout"
            );
            Poll::Ready(())
        })
        .await;
        let peers: Vec<_> = (1..MAX_CLOSES)
            .map(|i| submit(&queue, "a", &i.to_string()))
            .collect();
        assert!(
            peers
                .iter()
                .all(|peer| Arc::ptr_eq(&peer.phase, &next.phase))
        );
        poll_fn(|cx| {
            assert!(
                waiting.as_mut().poll(cx).is_ready(),
                "a full batch must not wait for the timer"
            );
            Poll::Ready(())
        })
        .await;
    }

    #[tokio::test]
    async fn full_group_can_start_while_an_earlier_write_is_blocked() {
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };
        let queue = CloseQueue::new(3);
        let first = submit(&queue, "a", "one").driver.unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        let _busy = first
            .gather(until)
            .await
            .expect("idle lane starts immediately");
        let second = submit(&queue, "b", "one").driver.unwrap();
        let mut waiting = std::pin::pin!(second.gather(until));
        poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let members: Vec<_> = (1..MAX_CLOSES)
            .map(|i| submit(&queue, "b", &i.to_string()))
            .collect();
        assert!(
            members
                .iter()
                .all(|ticket| Arc::ptr_eq(&ticket.phase, &second.phase))
        );
        poll_fn(|cx| {
            assert!(matches!(waiting.as_mut().poll(cx), Poll::Ready(None)));
            Poll::Ready(())
        })
        .await;
        assert!(submit(&queue, "b", "next").driver.is_some());
    }

    #[tokio::test]
    async fn cancelled_member_still_counts_until_the_batch_lets_go() {
        let queue = CloseQueue::new(1);
        let leader_admission = Arc::new(queue.admit().await.unwrap());
        let leader = submit_admitted(&queue, "a", "one", leader_admission.clone());
        let peer_admission = Arc::new(queue.admit().await.unwrap());
        let peer = submit_admitted(&queue, "a", "two", peer_admission.clone());
        drop(peer);
        drop(peer_admission);
        assert_eq!(
            queue.capacity.available_permits(),
            PENDING_PER_CONNECTION - 2
        );
        drop(leader);
        assert_eq!(
            queue.capacity.available_permits(),
            PENDING_PER_CONNECTION - 1
        );
    }

    #[tokio::test]
    async fn cancelled_waiter_returns_capacity_to_the_next_writer() {
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };
        let queue = CloseQueue::new(1);
        let mut admitted = Vec::new();
        for _ in 0..PENDING_PER_CONNECTION {
            admitted.push(queue.admit().await.unwrap());
        }
        let mut cancelled = Box::pin(queue.admit());
        let mut next = Box::pin(queue.admit());
        poll_fn(|cx| {
            assert!(cancelled.as_mut().poll(cx).is_pending());
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(admitted.pop());
        drop(cancelled);
        let permit = tokio::time::timeout(Duration::from_secs(10), next)
            .await
            .unwrap()
            .unwrap();
        drop(permit);
        drop(admitted);
        assert_eq!(queue.capacity.available_permits(), PENDING_PER_CONNECTION);
    }

    #[tokio::test]
    async fn lost_driver_only_allows_fallback_before_commit() {
        for issued in [false, true] {
            let queue = CloseQueue::new(1);
            let mut leader = submit(&queue, "product", "first");
            let peer = submit(&queue, "product", "second");
            let phase = leader.phase();
            let mut turn = None;
            let (_, Some(batch)) = leader
                .collect(Instant::now() + Duration::from_secs(10), &mut turn, async {
                    Ok(())
                })
                .await
                .unwrap()
                .unwrap()
            else {
                panic!("expected group")
            };
            let invalid_reply =
                || StoreError::backend(std::io::Error::from(std::io::ErrorKind::InvalidData));
            assert!(matches!(
                batch.issue_commit(&[]),
                Err(StoreError::InconsistentState)
            ));
            assert!(!phase.issued());
            if issued {
                let receipt = crate::store::ReplayReceipt {
                    version: RunVersion {
                        revision: 1,
                        journal_seq: 1,
                    },
                    first_seq: std::num::NonZeroU64::MIN,
                    preceding: None,
                };
                batch
                    .issue_commit(&[
                        RunCommitOutcome::AlreadyCommitted { receipt },
                        RunCommitOutcome::AlreadyCommitted { receipt },
                    ])
                    .unwrap();
            }
            drop(leader);
            drop(batch);
            if issued {
                assert!(matches!(
                    peer.receive(Ok(())).await,
                    Err(StoreError::CommitUnknown(_))
                ));
                assert!(matches!(
                    phase.classify::<RunCommitOutcome>(Err(invalid_reply())),
                    Err(StoreError::CommitUnknown(_))
                ));
            } else {
                assert!(peer.receive(Ok(())).await.unwrap().is_none());
                assert!(matches!(
                    phase.classify::<RunCommitOutcome>(Err(invalid_reply())),
                    Err(StoreError::Backend(_))
                ));
            }
        }
    }

    // W9: each member's task leaves the queue with the shape of the physical
    // batch it belongs to. The leader is the only executor; a peer carries the
    // same batch identity and member count and no phase of its own.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_group_labels_its_leader_and_every_peer_with_the_same_batch() {
        use crate::bench_sql::{BatchKind, BatchRole};
        let queue = CloseQueue::new(2);
        let mut leader = submit(&queue, "product", "first");
        let peer = submit(&queue, "product", "second");
        let peer = tokio::spawn(async move {
            let ((), samples, batch) = crate::bench_sql::capture(async {
                peer.receive(Ok(())).await.ok().map(|_| ()).unwrap_or(())
            })
            .await;
            (batch, samples)
        });
        let ((), leader_samples, batch) = crate::bench_sql::capture(async {
            let mut turn = None;
            let (_, collected) = leader
                .collect(Instant::now() + Duration::from_secs(10), &mut turn, async { Ok(()) })
                .await
                .unwrap()
                .unwrap();
            let batch = collected.expect("two sessions form one batch");
            assert_eq!(batch.members().len(), 2);
            batch.publish(vec![
                RunCommitOutcome::AlreadyCommitted { receipt: crate::store::ReplayReceipt {
                    version: RunVersion { revision: 1, journal_seq: 1 },
                    first_seq: std::num::NonZeroU64::MIN,
                    preceding: None,
                } }; 2
            ]);
            // The provider's real sequence: the leader also collects its own
            // outcome through `receive` after executing. Leaving that out hid
            // a defect where `receive` relabelled the executor as a peer.
            assert!(leader.receive(Ok(())).await.unwrap().is_some());
        })
        .await;
        let leader = batch.expect("the leader's task is labelled");
        let (peer, peer_samples) = peer.await.unwrap();
        let peer = peer.expect("the peer's task is labelled");
        // The leader is the only executor: at this layer neither side has run
        // SQL, and the peer's sample must not borrow the leader's phases.
        assert!(peer_samples.is_empty());
        assert!(leader_samples.is_empty());
        assert_eq!((leader.queue, leader.role, leader.members), (BatchQueue::Commit, BatchRole::Leader, 2));
        assert_eq!((peer.queue, peer.role, peer.members), (BatchQueue::Commit, BatchRole::Peer, 2));
        assert_eq!(leader.id, peer.id, "one physical batch has one identity");
    }

    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_single_write_is_its_own_single_member_batch() {
        use crate::bench_sql::{BatchKind, BatchRole};
        // A lone caller, and a leader whose only queued peer was cancelled
        // before collection: each executes alone and is a single-member batch.
        for queued_peer in [false, true] {
            let queue = CloseQueue::new(2);
            let mut leader = submit(&queue, "product", "first");
            if queued_peer {
                drop(submit(&queue, "product", "second"));
            }
            let ((), _, batch) = crate::bench_sql::capture(async {
                let mut turn = None;
                leader
                    .collect(Instant::now() + Duration::from_secs(10), &mut turn, async { Ok(()) })
                    .await
                    .unwrap()
                    .unwrap();
            })
            .await;
            let batch = batch.expect("a caller that reaches execution is labelled");
            assert_eq!((batch.role, batch.members), (BatchRole::Leader, 1), "queued_peer={queued_peer}");
            assert_eq!(batch.kind(), BatchKind::Single, "queued_peer={queued_peer}");
        }
    }

    // The contract-test hold makes grouping deterministic: the leader of a
    // held group cannot reach its checkout before the held membership has
    // arrived, the hold shapes that one group only, and the leader's deadline
    // still releases a group that never fills.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_held_group_collects_only_once_its_members_have_arrived() {
        use std::{cell::Cell, future::{Future, poll_fn}, task::Poll};
        let queue = CloseQueue::new(2);
        let until = Instant::now() + Duration::from_secs(10);
        queue.hold_next(2);
        let mut leader = submit(&queue, "product", "first");
        assert_eq!(queue.hold.load(Ordering::Acquire), 0, "the held group spent the hold");
        let reached_checkout = Cell::new(false);
        let mut turn = None;
        {
            let checkout = async {
                reached_checkout.set(true);
                Ok::<(), StoreError>(())
            };
            let mut collecting = std::pin::pin!(leader.collect(until, &mut turn, checkout));
            poll_fn(|cx| {
                assert!(
                    collecting.as_mut().poll(cx).is_pending(),
                    "one member must not collect a group held for two"
                );
                Poll::Ready(())
            })
            .await;
            assert!(!reached_checkout.get(), "the hold ends before `gather`, not at the checkout");
            // Bound to this block until collection: a dropped ticket is a cancelled member.
            let _peer = submit(&queue, "product", "second");
            let (_, collected) = tokio::time::timeout(Duration::from_secs(10), collecting)
                .await
                .expect("the arrived member releases the hold")
                .unwrap()
                .unwrap();
            assert!(reached_checkout.get());
            assert_eq!(collected.expect("two members form one batch").members().len(), 2);
        }
        turn = None;
        let mut next = submit(&queue, "product", "third");
        let (_, collected) = next
            .collect(until, &mut turn, async { Ok::<(), StoreError>(()) })
            .await
            .unwrap()
            .unwrap();
        assert!(collected.is_none(), "the hold is spent: an unheld single member runs alone");
        turn = None;
        queue.hold_next(usize::MAX);
        assert_eq!(queue.hold.load(Ordering::Acquire), MAX_CLOSES, "a hold never exceeds a full group");
        queue.hold_next(2);
        let mut lonely = submit(&queue, "other", "alone");
        let (_, collected) = lonely
            .collect(Instant::now(), &mut turn, async { Ok::<(), StoreError>(()) })
            .await
            .unwrap()
            .unwrap();
        assert!(collected.is_none(), "the deadline releases a group that never fills");
    }
}
