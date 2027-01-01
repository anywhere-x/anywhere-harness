//! Bounded scheduling for independent starts, admissions and deliveries.
//! The provider owns SQL, lock ordering inside the database, and rollback.
use super::{
    ClaimedRun, DeliveryClaim, DeliveryEffect, RunWriteGuard, ScheduledAdmission, StoreError,
    admission::PendingMessage, commit::queue::PhaseGate,
};
use super::commit::queue::BatchLabel;
use crate::bench_sql::{BatchQueue, note_batch};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot},
    time::{Instant, timeout_at},
};

// Pack more independent small operations per checkout without adding queue slots.
const PENDING_PER_CONNECTION: usize = 8;
pub(crate) const MAX_GROUP_SIZE: usize = 16;
const GATHER_WINDOW: Duration = Duration::from_millis(1);
pub(crate) const START_INPUT_BYTES: usize = 192 * 1024;

/// Evidence from the locked agent, parent and sole inbox row. Only a first
/// start with empty prior views can build its snapshot from the receipt alone.
pub(crate) struct FirstStart {
    pub(crate) child: bool,
    pub(crate) journal_head: u64,
    pub(crate) version: super::RunVersion,
    pub(crate) config_seq: u64,
    pub(crate) has_mcp_source: bool,
    pub(crate) has_rewind: bool,
    pub(crate) empty_snapshot: bool,
}

impl FirstStart {
    pub(crate) fn check(self, internal_origin: bool) -> Result<(), StoreError> {
        if !self.empty_snapshot
            || self.child != internal_origin
            || (!self.child && (self.journal_head != 1 || self.version.journal_seq != 1))
            || (self.child && self.version.journal_seq <= 1)
            || self.journal_head < self.version.journal_seq
            || self.config_seq != 0
            || self.has_mcp_source
            || self.has_rewind
        {
            return Err(StoreError::RequestConflict);
        }
        Ok(())
    }

    // Patches, inherited declarations and control messages use the normal
    // intake. The full decoder still verifies the origin against the parent.
    pub(crate) fn eligible_input(kind: &str, format: i64, internal_origin: bool) -> bool {
        kind == super::InternalInboxKind::UserMessage.as_str()
            && format
                == if internal_origin {
                    super::admission::INTERNAL_INPUT_FORMAT
                } else {
                    super::admission::PENDING_INPUT_FORMAT
                }
    }
}

#[derive(Clone)]
pub(crate) struct StartRequest {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) proposed_run_id: String,
    pub(crate) holder: String,
    pub(crate) prepare_boundary: bool,
    pub(crate) guard: RunWriteGuard,
}

impl StartRequest {
    pub(crate) fn finish_first_start(
        &self,
        is_main: bool,
        archive_seq: u64,
        receipt: super::StepIntake,
        clock: (f64, f64, bool),
        grant: super::LeaseGrant,
    ) -> Result<ClaimedRun, StoreError> {
        if receipt.intent_through.is_some()
            || !receipt.tool_state.is_empty()
            || receipt.messages.len() != 1
            || receipt.message_coordinates.len() != 1
            || receipt.parent_revision.is_some() == is_main
        {
            return Err(StoreError::RequestConflict);
        }
        super::run::RunSnapshotViews::default()
            .started_run(
                &self.proposed_run_id,
                is_main,
                super::RunPurpose::Normal,
                None,
                archive_seq,
                receipt,
                clock,
            )?
            .into_claim(grant)
    }

    pub(crate) fn bounded(&self) -> bool {
        [
            &self.product_id,
            &self.session_id,
            &self.agent_id,
            &self.proposed_run_id,
            &self.holder,
        ]
        .iter()
        .all(|id| id.len() <= super::read_batch::MAX_IDENTIFIER_BYTES)
    }
}

pub(crate) trait GroupRequest: Send + Sync + Sized {
    type Outcome: Send;
    const SORT_BY_MEMBER_KEY: bool;
    fn group_key(&self) -> &str;
    fn member_key(&self) -> &str;
    fn write_guard(&mut self) -> Option<&mut RunWriteGuard> {
        None
    }
}

impl GroupRequest for StartRequest {
    type Outcome = ClaimedRun;

    fn write_guard(&mut self) -> Option<&mut RunWriteGuard> {
        Some(&mut self.guard)
    }

    const SORT_BY_MEMBER_KEY: bool = true;

    fn group_key(&self) -> &str {
        &self.product_id
    }

    fn member_key(&self) -> &str {
        &self.session_id
    }
}

pub(crate) struct ResultIntake {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    pub(crate) token: super::LeaseToken,
    pub(crate) guard: RunWriteGuard,
}

impl ResultIntake {
    pub(crate) fn eligible_input(kind: &str, format: i64, internal_origin: bool) -> bool {
        kind == super::InternalInboxKind::SubagentResult.as_str()
            && format == super::admission::INTERNAL_INPUT_FORMAT
            && internal_origin
    }
}

impl GroupRequest for ResultIntake {
    type Outcome = super::StepIntake;
    const SORT_BY_MEMBER_KEY: bool = true;
    fn write_guard(&mut self) -> Option<&mut RunWriteGuard> {
        Some(&mut self.guard)
    }
    fn group_key(&self) -> &str {
        &self.product_id
    }
    fn member_key(&self) -> &str {
        &self.session_id
    }
}

impl GroupRequest for Arc<PendingMessage> {
    type Outcome = (String, ScheduledAdmission);
    const SORT_BY_MEMBER_KEY: bool = true;

    fn group_key(&self) -> &str {
        &self.product.id
    }
    fn member_key(&self) -> &str {
        &self.session_id
    }
}

impl GroupRequest for DeliveryClaim {
    type Outcome = DeliveryEffect;

    const SORT_BY_MEMBER_KEY: bool = false;

    fn group_key(&self) -> &str {
        // Only the database can verify the claims' product and session scopes.
        ""
    }

    fn member_key(&self) -> &str {
        &self.delivery_id
    }
}

pub(crate) struct GroupQueue<R: GroupRequest> {
    open: Mutex<HashMap<String, Weak<Group<R>>>>,
    capacity: Arc<Semaphore>,
    max_pending: usize,
}

/// A committed wake lookup can rule out the first-start fast path. A missing
/// or stale hint changes only batching; the locked claim still checks every
/// credential, input and snapshot, including on the ordinary path.
pub(crate) struct FirstStartQueue {
    groups: GroupQueue<StartRequest>,
    lanes: StartLanes,
    wakes: Mutex<HashMap<(String, String, String), StartHint>>,
}

enum StartLanes {
    Mixed,
    SeparateChildren(GroupQueue<StartRequest>),
}

enum StartHint {
    Existing,
    Candidate,
    Child,
}

impl FirstStartQueue {
    pub(crate) fn mixed(groups: GroupQueue<StartRequest>) -> Self {
        Self {
            groups,
            lanes: StartLanes::Mixed,
            wakes: Mutex::default(),
        }
    }

    pub(crate) fn separate_children(groups: GroupQueue<StartRequest>) -> Self {
        let lanes = StartLanes::SeparateChildren(groups.sibling());
        Self {
            groups,
            lanes,
            wakes: Mutex::default(),
        }
    }

    // A mixed lane needs only the scheduling state, not the parent relation.
    pub(crate) fn note_mixed_wake(&self, target: &super::WakeTarget, idle: bool) {
        self.record(target, if idle { StartHint::Candidate } else { StartHint::Existing });
    }

    pub(crate) fn note_wake(&self, target: &super::WakeTarget, candidate: bool, child: bool) {
        let hint = match (candidate, child) {
            (false, _) => StartHint::Existing,
            (true, false) => StartHint::Candidate,
            (true, true) => StartHint::Child,
        };
        self.record(target, hint);
    }

    fn record(&self, target: &super::WakeTarget, hint: StartHint) {
        if [&target.product_id, &target.session_id, &target.agent_id]
            .iter()
            .any(|id| id.len() > super::read_batch::MAX_IDENTIFIER_BYTES)
        {
            return;
        }
        let mut wakes = self.wakes.lock().unwrap();
        if wakes.len() >= self.groups.max_pending {
            wakes.clear();
        }
        wakes.insert(
            (
                target.product_id.clone(),
                target.session_id.clone(),
                target.agent_id.clone(),
            ),
            hint,
        );
    }

    pub(crate) fn enqueue(&self, request: StartRequest) -> Option<Ticket<StartRequest>> {
        if !request.bounded() {
            return None;
        }
        let hint = self.wakes.lock().unwrap().remove(&(
            request.product_id.clone(),
            request.session_id.clone(),
            request.agent_id.clone(),
        ));
        let lane = match (&self.lanes, hint) {
            (_, Some(StartHint::Existing)) => return None,
            (StartLanes::SeparateChildren(children), Some(StartHint::Child)) => children,
            // Without an origin, don't hold up an origin-specific group.
            (StartLanes::SeparateChildren(_), None) => return self.groups.enqueue(request, None),
            _ => &self.groups,
        };
        lane.coalesce(request)
    }
}

struct Group<R: GroupRequest> {
    gather_until: Option<Instant>,
    full: Notify,
    pending: Mutex<Option<Vec<Member<R>>>>,
    phase: Arc<PhaseGate>,
    label: Arc<BatchLabel>,
}

pub(crate) struct Member<R: GroupRequest> {
    pub(crate) request: R,
    packet_slots: usize,
    reply: oneshot::Sender<R::Outcome>,
    _permit: OwnedSemaphorePermit,
}

pub(crate) struct Ticket<R: GroupRequest> {
    // Only the driver owns the group. Dropping it wakes every waiting peer.
    driver: Option<Arc<Group<R>>>,
    phase: Arc<PhaseGate>,
    label: Arc<BatchLabel>,
    // Set once this caller collected the group, i.e. executed its SQL. It also
    // receives through `receive`, and must not be relabelled a peer there.
    executed: bool,
    // Declared by the caller, not inferred: it ran SQL of its own task before
    // joining. A waiter that did is not a peer (a peer ran no SQL).
    own_sql: bool,
    reply: oneshot::Receiver<R::Outcome>,
    refusal: Option<super::run::GroupRefusal>,
}


impl<R: GroupRequest> GroupQueue<R> {
    pub(crate) fn new(connections: u32) -> Self {
        let max_pending = (connections as usize)
            .saturating_mul(PENDING_PER_CONNECTION)
            .min(Semaphore::MAX_PERMITS);
        Self {
            open: Mutex::default(),
            capacity: Arc::new(Semaphore::new(max_pending)),
            max_pending,
        }
    }

    pub(crate) fn sibling<S: GroupRequest>(&self) -> GroupQueue<S> {
        GroupQueue {
            open: Mutex::default(),
            capacity: self.capacity.clone(),
            max_pending: self.max_pending,
        }
    }

    pub(crate) fn coalesce(&self, request: R) -> Option<Ticket<R>> {
        self.enqueue(request, Some(GATHER_WINDOW))
    }

    fn enqueue(
        &self,
        request: R,
        gather_for: Option<Duration>,
    ) -> Option<Ticket<R>> {
        self.enqueue_weighted(request, gather_for, 1)
    }

    fn enqueue_weighted(
        &self,
        mut request: R,
        gather_for: Option<Duration>,
        packet_slots: usize,
    ) -> Option<Ticket<R>> {
        // A saturated queue leaves the caller on its ordinary path. No
        // payload waits on the admission semaphore.
        let permit = self.capacity.clone().try_acquire_owned().ok()?;
        let refusal = request
            .write_guard()
            .and_then(RunWriteGuard::record_group_refusal);
        let mut open = self.open.lock().unwrap();
        let (sender, reply) = oneshot::channel();
        if let Some(group) = open.get(request.group_key()).and_then(Weak::upgrade) {
            let mut pending = group.pending.lock().unwrap();
            if let Some(members) = pending.as_mut() {
                members.retain(|member| !member.cancelled());
                // Keep the group open to other requests after a duplicate.
                if members
                    .iter()
                    .any(|member| member.request.member_key() == request.member_key())
                {
                    return None;
                }
                let occupied = members.iter().map(|member| member.packet_slots).sum::<usize>();
                if occupied + packet_slots <= MAX_GROUP_SIZE {
                    members.push(Member {
                        request,
                        packet_slots,
                        reply: sender,
                        _permit: permit,
                    });
                    if occupied + packet_slots == MAX_GROUP_SIZE || members.len() == self.max_pending {
                        group.full.notify_one();
                    }
                    return Some(Ticket {
                        driver: None,
                        phase: group.phase.clone(),
                        label: group.label.clone(),
                        executed: false,
                        own_sql: false,
                        refusal,
                        reply,
                    });
                }
            }
        }
        if open.len() >= self.max_pending {
            open.retain(|_, group| group.strong_count() != 0);
        }
        let key = request.group_key().to_owned();
        let group = Arc::new(Group {
            gather_until: gather_for.map(|delay| Instant::now() + delay),
            full: Notify::new(),
            pending: Mutex::new(Some(vec![Member {
                request,
                packet_slots,
                reply: sender,
                _permit: permit,
            }])),
            phase: Arc::default(),
            label: Arc::default(),
        });
        let phase = group.phase.clone();
        let label = group.label.clone();
        open.insert(key, Arc::downgrade(&group));
        Some(Ticket {
            driver: Some(group),
            phase,
            label,
            executed: false,
            own_sql: false,
            refusal,
            reply,
        })
    }
}

impl<R: GroupRequest> Group<R> {
    async fn gather(&self) -> Vec<Member<R>> {
        // A single deadline covers the whole group. A full group never waits for the timer.
        if let Some(deadline) = self.gather_until {
            let _ = timeout_at(deadline, self.full.notified()).await;
        } else {
            tokio::task::yield_now().await;
        }
        let mut members = self
            .pending
            .lock()
            .unwrap()
            .take()
            .expect("one group driver");
        members.retain(|member| !member.cancelled());
        if R::SORT_BY_MEMBER_KEY {
            members.sort_unstable_by(|a, b| a.request.member_key().cmp(b.request.member_key()));
        }
        members
    }
}

impl GroupQueue<Arc<PendingMessage>> {
    pub(crate) fn admission(
        &self,
        request: &Arc<PendingMessage>,
        packet_limit: usize,
    ) -> Option<Ticket<Arc<PendingMessage>>> {
        let limit = packet_limit.min(256 * 1024).saturating_sub(8192);
        // Preserve the original per-request bound. Large inputs consume
        // two packet slots, so a mixed batch still fits one bounded write.
        let bytes = request.payload_bytes().saturating_add(1024);
        if bytes > limit / 8 {
            return None;
        }
        let slots = bytes.saturating_mul(MAX_GROUP_SIZE).div_ceil(limit);
        self.enqueue_weighted(request.clone(), Some(GATHER_WINDOW), slots)
    }
}
impl<R: GroupRequest> Member<R> {
    pub(crate) fn cancelled(&self) -> bool {
        self.reply.is_closed()
    }
    pub(crate) fn publish(self, outcome: R::Outcome) {
        let _ = self.reply.send(outcome);
    }
}
impl<R: GroupRequest> Ticket<R> {
    /// The caller declares that its own task already ran SQL before it joined
    /// this group. Only what happens to a waiter changes: it reports its
    /// membership with the `peer_read` role instead of `peer`.
    pub(crate) fn ran_own_sql(&mut self) {
        self.own_sql = true;
    }

    pub(crate) fn phase(&self) -> Arc<PhaseGate> {
        self.phase.clone()
    }
    pub(crate) async fn collect(&mut self) -> Option<Vec<Member<R>>> {
        let group = self.driver.take()?;
        self.executed = true;
        let members = group.gather().await;
        if let Some(shape) = group.label.settle(BatchQueue::Start, members.len()) {
            note_batch(shape);
        }
        (members.len() >= 2).then_some(members)
    }
    pub(crate) async fn receive(
        self,
        cleanup: Result<(), StoreError>,
    ) -> Result<Option<R::Outcome>, StoreError> {
        let result = match self.reply.await {
            Ok(outcome) => cleanup.map(|()| Some(outcome)),
            Err(error) if self.phase.issued() => {
                cleanup.and(Err(StoreError::CommitUnknown(Box::new(error))))
            }
            // The driver drops its members after rollback or connection discard.
            // Only an unanswered, non-refused request may then retry alone.
            Err(_) => match self.refusal.and_then(super::run::GroupRefusal::take) {
                Some(error) => Err(error),
                None => cleanup.map(|()| None),
            },
        };
        // Only a caller that received its group's outcome waited on the group. A
        // caller the group released (`Ok(None)`) stays unlabelled; the
        // provider's ordinary single-session path then labels it leader of one.
        // A waiter that declared SQL of its own keeps its membership but is not
        // a peer: a peer ran no SQL, and its phases would contradict the label.
        if !self.executed && matches!(result, Ok(Some(_))) {
            let shape = if self.own_sql { self.label.peer_read() } else { self.label.peer() };
            if let Some(shape) = shape {
                note_batch(shape);
            }
        }
        result
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::RunWriteGuard;

    fn request(session: &str) -> StartRequest {
        StartRequest {
            product_id: "product".into(),
            session_id: session.into(),
            agent_id: "main".into(),
            proposed_run_id: "run".into(),
            holder: "worker".into(),
            prepare_boundary: true,
            guard: RunWriteGuard::unrestricted(),
        }
    }

    // @proves R-06 SV-10
    #[test]
    fn first_start_never_substitutes_a_receipt_for_history_or_a_different_origin() {
        use crate::store::admission::{
            INTERNAL_INPUT_FORMAT, PATCH_INPUT_FORMAT, PENDING_INPUT_FORMAT,
        };
        let main = || FirstStart {
            child: false,
            journal_head: 1,
            version: super::super::RunVersion {
                journal_seq: 1,
                revision: 2,
            },
            config_seq: 0,
            has_mcp_source: false,
            has_rewind: false,
            empty_snapshot: true,
        };
        assert!(main().check(false).is_ok());
        assert!(main().check(true).is_err());
        for state in [
            FirstStart {
                empty_snapshot: false,
                ..main()
            },
            FirstStart {
                has_rewind: true,
                ..main()
            },
            FirstStart {
                config_seq: 1,
                ..main()
            },
            FirstStart {
                has_mcp_source: true,
                ..main()
            },
            FirstStart {
                journal_head: 2,
                ..main()
            },
        ] {
            assert!(matches!(
                state.check(false),
                Err(StoreError::RequestConflict)
            ));
        }
        let child = || FirstStart {
            child: true,
            journal_head: 9,
            version: super::super::RunVersion {
                journal_seq: 7,
                revision: 2,
            },
            ..main()
        };
        assert!(child().check(true).is_ok());
        assert!(child().check(false).is_err());
        assert!(FirstStart::eligible_input(
            "user_message",
            PENDING_INPUT_FORMAT,
            false
        ));
        assert!(FirstStart::eligible_input(
            "user_message",
            INTERNAL_INPUT_FORMAT,
            true
        ));
        assert!(!FirstStart::eligible_input(
            "user_message",
            INTERNAL_INPUT_FORMAT,
            false
        ));
        assert!(!FirstStart::eligible_input(
            "user_message",
            PATCH_INPUT_FORMAT,
            false
        ));
        assert!(!FirstStart::eligible_input(
            "subagent_result",
            INTERNAL_INPUT_FORMAT,
            true
        ));
    }

    #[tokio::test]
    async fn wake_routing_is_one_shot_and_scoped_to_the_full_identity() {
        let queue = FirstStartQueue::mixed(GroupQueue::new(1));
        let target = super::super::WakeTarget {
            product_id: "product".into(), session_id: "s".into(), agent_id: "main".into(),
        };
        queue.note_mixed_wake(&target, false);
        let mut foreign = request("s");
        foreign.product_id = "other".into();
        assert!(queue.enqueue(foreign).is_some());
        let mut sibling = request("s");
        sibling.agent_id = "child".into();
        assert!(queue.enqueue(sibling).is_some());
        assert!(queue.enqueue(request("other")).is_some());
        assert!(queue.enqueue(request("s")).is_none());
        assert!(queue.enqueue(request("s")).is_some());
        queue.note_mixed_wake(&target, false);
        queue.note_mixed_wake(&target, true);
        let child = queue.enqueue(request("s")).unwrap();
        let main = queue.enqueue(request("other")).unwrap();
        assert!(Arc::ptr_eq(&child.phase, &main.phase));
    }

    #[tokio::test]
    async fn child_lane_shares_capacity_but_not_a_transaction_with_main_starts() {
        let queue = FirstStartQueue::separate_children(GroupQueue::new(1));
        let enqueue = |session: &str, child| {
            queue.note_wake(&super::super::WakeTarget {
                product_id: "product".into(), session_id: session.into(), agent_id: "main".into(),
            }, true, child);
            queue.enqueue(request(session)).unwrap()
        };
        let first = enqueue("a", true);
        let second = enqueue("b", true);
        let main = enqueue("c", false);
        assert!(Arc::ptr_eq(&first.phase, &second.phase));
        assert!(!Arc::ptr_eq(&first.phase, &main.phase));
        assert_eq!(queue.groups.capacity.available_permits(), PENDING_PER_CONNECTION - 3);
    }

    #[tokio::test]
    async fn four_start_branches_join_in_the_first_poll() {
        let queue = GroupQueue::new(1);
        async fn join_one(
            queue: &GroupQueue<StartRequest>,
            session: &str,
        ) -> (Ticket<StartRequest>, usize) {
            let ticket = queue.enqueue(request(session), None).unwrap();
            let count = match ticket.driver.as_ref() {
                Some(group) => group.gather().await.len(),
                None => 0,
            };
            (ticket, count)
        }
        let ((leader, count), (second, b), (third, c), (fourth, d)) = tokio::join!(biased;
            join_one(&queue, "one"), join_one(&queue, "two"),
            join_one(&queue, "three"), join_one(&queue, "four"),
        );
        assert_eq!((count, b, c, d), (4, 0, 0, 0));
        for peer in [second, third, fourth] {
            assert!(Arc::ptr_eq(&leader.phase, &peer.phase));
        }
        assert_eq!(queue.capacity.available_permits(), PENDING_PER_CONNECTION);
    }

    #[tokio::test]
    async fn dropping_the_driver_before_commit_releases_pending_permits() {
        let queue = GroupQueue::new(1);
        let leader = queue.enqueue(request("one"), None).unwrap();
        let peer = queue.enqueue(request("two"), None).unwrap();
        assert_eq!(queue.capacity.available_permits(), PENDING_PER_CONNECTION - 2);
        drop(leader);
        assert!(peer.reply.await.is_err());
        assert_eq!(queue.capacity.available_permits(), PENDING_PER_CONNECTION);
        assert!(!peer.phase.issued());
    }

    #[tokio::test]
    async fn a_burst_of_small_starts_shares_checkout_without_raising_the_payload_capacity() {
        let queue = GroupQueue::new(2);
        let mut wave: Vec<_> = (0..16)
            .map(|i| queue.enqueue(request(&i.to_string()), None).unwrap())
            .collect();
        assert!(queue.enqueue(request("overflow"), None).is_none());
        let batch = wave[0].collect().await.unwrap();
        assert_eq!(batch.len(), 16);
        assert!(wave.iter().all(|peer| Arc::ptr_eq(&wave[0].phase, &peer.phase)));
        drop(batch);
        assert_eq!(queue.capacity.available_permits(), 16);
    }

    #[tokio::test]
    async fn mixed_packet_sizes_preserve_the_group_byte_limit() {
        let queue = GroupQueue::new(2);
        let mut first = queue.enqueue_weighted(request("0"), None, 2).unwrap();
        let peers: Vec<_> = (1..15)
            .map(|i| queue.enqueue(request(&i.to_string()), None).unwrap())
            .collect();
        let mut next = queue.enqueue(request("15"), None).unwrap();
        assert_eq!(first.collect().await.unwrap().len(), 15);
        assert!(next.driver.is_some());
        assert!(next.collect().await.is_none());
        drop(peers);
    }

    #[tokio::test]
    async fn duplicate_and_overflow_deliveries_leave_the_open_group_intact() {
        let queue = GroupQueue::new((2 * MAX_GROUP_SIZE / PENDING_PER_CONNECTION) as u32);
        let enqueue = |id: usize| {
            queue.enqueue(
                DeliveryClaim {
                    delivery_id: id.to_string(),
                    token: "token".into(),
                    route: super::super::DeliveryRoute {
                        product_id: "product".into(), session_id: "session".into(), recorded_seq: id as i64 + 1,
                    },
                    stop_scope: None,
                },
                None,
            )
        };
        let leader = enqueue(0).unwrap();
        assert!(enqueue(0).is_none());
        let peers: Vec<_> = (1..MAX_GROUP_SIZE).map(|id| enqueue(id).unwrap()).collect();
        // A full group starts a second transaction without disturbing the first.
        let second = enqueue(MAX_GROUP_SIZE).expect("second independent group");
        assert!(!Arc::ptr_eq(&leader.phase, &second.phase));
        let extra: Vec<_> = (MAX_GROUP_SIZE + 1..MAX_GROUP_SIZE * 2)
            .map(|id| enqueue(id).unwrap())
            .collect();
        assert!(enqueue(MAX_GROUP_SIZE * 2).is_none());
        assert_eq!(queue.capacity.available_permits(), 0);
        assert_eq!(
            second.driver.as_ref().unwrap().gather().await.len(),
            MAX_GROUP_SIZE
        );
        assert!(
            extra
                .iter()
                .all(|peer| Arc::ptr_eq(&second.phase, &peer.phase))
        );
        assert_eq!(queue.capacity.available_permits(), MAX_GROUP_SIZE);
        assert_eq!(
            leader.driver.as_ref().unwrap().gather().await.len(),
            MAX_GROUP_SIZE
        );
        assert!(
            peers
                .iter()
                .all(|peer| Arc::ptr_eq(&leader.phase, &peer.phase))
        );
        assert_eq!(queue.capacity.available_permits(), MAX_GROUP_SIZE * 2);
    }

    #[tokio::test]
    async fn rollback_failure_does_not_replace_a_drivers_producer_refusal() {
        let queue = GroupQueue::new(1);
        let mut first = request("a");
        first.guard = RunWriteGuard::new(|| Err(StoreError::LeaseDenied));
        let mut driver = queue.enqueue(first, None).unwrap();
        let peer = queue.enqueue(request("b"), None).unwrap();
        let members = driver.collect().await.unwrap();
        assert!(members[0].request.guard.check().is_err());
        drop(members);
        assert!(matches!(
            driver.receive(Err(StoreError::ConnectionLost)).await,
            Err(StoreError::LeaseDenied)
        ));
        assert!(peer.receive(Ok(())).await.unwrap().is_none());

        let mut driver = queue.enqueue(request("a"), None).unwrap();
        let peer = queue.enqueue(request("b"), None).unwrap();
        drop(driver.collect().await.unwrap());
        assert!(matches!(
            driver.receive(Err(StoreError::ConnectionLost)).await,
            Err(StoreError::ConnectionLost)
        ));
        assert!(peer.receive(Ok(())).await.unwrap().is_none());
    }

    #[test]
    fn a_lost_reply_after_commit_is_unknown() {
        let phase = PhaseGate::default();
        assert!(matches!(
            phase.classify::<ClaimedRun>(Err(StoreError::ConnectionLost)),
            Err(StoreError::ConnectionLost),
        ));
        assert!(phase.issue_if(|| true));
        assert!(matches!(
            phase.classify::<ClaimedRun>(Err(StoreError::ConnectionLost)),
            Err(StoreError::CommitUnknown(_)),
        ));
    }
    // W9: a grouped start labels the driver as the batch's leader and every
    // waiting caller as a peer of the same batch; a lone start is single.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn grouped_starts_label_the_leader_and_each_peer_with_one_batch() {
        use crate::bench_sql::{BatchKind, BatchQueue, BatchRole};
        for grouped in [true, false] {
            let queue = GroupQueue::new(2);
            let mut leader = queue.enqueue(request("one"), None).unwrap();
            let peers: Vec<_> = if grouped {
                (2..5).map(|n| queue.enqueue(request(&n.to_string()), None).unwrap()).collect()
            } else {
                Vec::new()
            };
            let peers: Vec<_> = peers
                .into_iter()
                .map(|peer| {
                    tokio::spawn(async move {
                        let ((), samples, batch) = crate::bench_sql::capture(async {
                            peer.receive(Ok(())).await.ok().map(|_| ()).unwrap_or(())
                        })
                        .await;
                        (batch, samples)
                    })
                })
                .collect();
            let ((), leader_samples, batch) = crate::bench_sql::capture(async {
                let members = leader.collect().await;
                for member in members.into_iter().flatten() {
                    member.publish(ClaimedRun::Busy);
                }
                // The provider's real sequence: the leader also collects its own
                // outcome through `receive` after executing, and must stay leader.
                if grouped {
                    assert!(leader.receive(Ok(())).await.unwrap().is_some());
                }
            })
            .await;
            let leader = batch.expect("the driver's task is labelled");
            let expected = if grouped { 4 } else { 1 };
            assert_eq!(
                (leader.queue, leader.role, leader.members),
                (BatchQueue::Start, BatchRole::Leader, expected)
            );
            assert_eq!(leader.kind(), if grouped { BatchKind::Group } else { BatchKind::Single });
            // No SQL ran at this layer: neither side may borrow the other's phases.
            assert!(leader_samples.is_empty());
            for peer in peers {
                let (peer, samples) = peer.await.unwrap();
                let peer = peer.expect("each peer's task is labelled");
                assert_eq!((peer.id, peer.role, peer.members), (leader.id, BatchRole::Peer, expected));
                assert!(samples.is_empty(), "a peer carries no phase of its own");
            }
        }
    }

    // A caller's label must say what this call really ran. The bench validator
    // rejects a sample as `batch_contradiction` when a `peer` carries a phase:
    // a peer waited for its group's driver and ran no SQL. A caller that ran
    // SQL of its own task before it joined (the provider's `intake_step` when
    // the probe answered `StepProbe::Result` after a point read) is not a
    // peer. It declares that, and keeps its membership: same batch, same
    // member count, its own role.
    //
    // `own_sql` is the pair: with none, a waiter is rightly a peer with no
    // phase; with some, the same waiter must not be reported as a peer.
    #[cfg(feature = "database-contract-tests")]
    async fn label_of_a_waiter_that(own_sql: bool) -> (Option<crate::bench_sql::BatchShape>, Vec<&'static str>) {
        use crate::bench_sql::{capture, measure, span, Phase};
        let queue = GroupQueue::new(2);
        let mut leader = queue.enqueue(request("leader"), None).unwrap();
        let waiter = queue.enqueue(request("waiter"), None).unwrap();
        let mut waiter = waiter;
        if own_sql { waiter.ran_own_sql(); }
        let ((_, _, driver), (_, phases, waiter)) = tokio::join!(
            capture(async {
                let members = leader.collect().await.unwrap();
                for member in members {
                    member.publish(ClaimedRun::Busy);
                }
                leader.receive(Ok(())).await
            }),
            capture(async {
                if own_sql {
                    // The bench's observed shape: the probe's point read on the
                    // caller's own task (no `begin`/`lock`/`commit`).
                    let _all = span(Phase::Checkout);
                    measure(Phase::CheckoutQueue, tokio::task::yield_now()).await;
                    measure(Phase::CheckoutSlot, tokio::task::yield_now()).await;
                    let _hold = span(Phase::Hold);
                    measure(Phase::Work, tokio::task::yield_now()).await;
                }
                waiter.receive(Ok(())).await
            })
        );
        let driver = driver.expect("the driver's task is labelled");
        assert_eq!((driver.queue, driver.role, driver.members), (crate::bench_sql::BatchQueue::Start, crate::bench_sql::BatchRole::Leader, 2));
        (waiter, phases.iter().map(|sample| sample.phase_name()).collect())
    }

    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_waiter_that_declares_its_own_sql_keeps_its_membership_and_is_not_a_peer() {
        use crate::bench_sql::{BatchQueue, BatchRole};
        // Negative control: a pure waiter is a peer of the group, with no phase.
        let (batch, phases) = label_of_a_waiter_that(false).await;
        let batch = batch.expect("the waiter's task is labelled");
        assert_eq!((batch.queue, batch.role, batch.members), (BatchQueue::Start, BatchRole::Peer, 2));
        assert!(phases.is_empty(), "a pure waiter carries no phase");

        // The same waiter, having declared SQL of its own.
        let (batch, phases) = label_of_a_waiter_that(true).await;
        let batch = batch.expect("the waiter's task is labelled");
        // The validator's invariant, verbatim: no phase may sit on a peer.
        assert!(
            batch.role != BatchRole::Peer || phases.is_empty(),
            "batch_contradiction: batch={batch:?} phases={phases:?}"
        );
        assert_eq!(batch.role, BatchRole::PeerRead, "it declares what it is, neither peer nor leader");
        // Membership is a fact about the group and does not change.
        assert_eq!((batch.queue, batch.members), (BatchQueue::Start, 2));
        // The phases it ran are its own evidence and must be kept.
        assert_eq!(phases, ["checkout", "checkout_queue", "checkout_slot", "hold", "work"]);
    }

    // A driver is never relabelled by its own declaration: `collect` settles
    // the group's label and `receive` leaves an executed caller alone.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_driver_that_declared_its_own_sql_still_reports_the_group_it_led() {
        use crate::bench_sql::{BatchQueue, BatchRole, capture};
        let queue = GroupQueue::new(2);
        let mut leader = queue.enqueue(request("leader"), None).unwrap();
        let _waiter = queue.enqueue(request("waiter"), None).unwrap();
        let (_, _, batch) = capture(async {
            leader.ran_own_sql();
            let members = leader.collect().await.unwrap();
            for member in members {
                member.publish(ClaimedRun::Busy);
            }
            leader.receive(Ok(())).await
        })
        .await;
        let batch = batch.expect("labelled");
        assert_eq!((batch.queue, batch.role, batch.members), (BatchQueue::Start, BatchRole::Leader, 2));
    }
}
