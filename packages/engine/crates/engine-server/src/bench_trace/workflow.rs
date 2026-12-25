use anywhere_engine_runtime::run_state::RunIdentity;
use anywhere_engine_store::store::{DeliveryKind, RunVersion, delivery_id_for};
use serde::Serialize;
use std::time::Instant;

use super::{Key, MeasuredRun, Trace, hex, key, run_keys};

const MAX_INBOX_CANDIDATES: usize = 8;

#[derive(Default)]
pub(super) struct Workflow {
    pub(super) child: Option<Child>,
    mailbox_block: Point<Key>,
    parked: Point<()>,
    resumed: Point<Option<Key>>,
    claim: Point<JournalPoint>,
    wait_ended: Point<JournalPoint>,
    inbox: Vec<(Key, Point<InboxPoint>)>,
    inbox_overflow: bool,
    pub(super) p4_response_head_pending_ns: Option<u64>,
}

pub(super) struct Child {
    pub(super) scope: Key,
    pub(super) accepted: bool,
    pub(super) run: MeasuredRun,
    delivery: Point<Key>,
    intake_seq: Point<u64>,
}

#[derive(Clone, Copy, Default, Serialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "value")]
pub(super) enum Point<T> {
    #[default]
    Missing,
    Observed(T),
    Duplicate,
}

impl<T> Point<T> {
    fn record(&mut self, value: T) {
        *self = match self {
            Self::Missing => Self::Observed(value),
            _ => Self::Duplicate,
        };
    }

    fn get(&self) -> Option<&T> {
        match self {
            Self::Observed(value) => Some(value),
            _ => None,
        }
    }

    fn missing(&self) -> bool {
        matches!(self, Self::Missing)
    }

    fn map<U>(&self, convert: impl FnOnce(&T) -> U) -> Point<U> {
        match self {
            Self::Missing => Point::Missing,
            Self::Observed(value) => Point::Observed(convert(value)),
            Self::Duplicate => Point::Duplicate,
        }
    }
}

#[derive(Clone, Copy, Serialize)]
struct InboxPoint {
    at_ns: u64,
    revision: u64,
}

#[derive(Clone, Copy, Serialize)]
struct JournalPoint {
    at_ns: u64,
    journal_seq: u64,
    revision: u64,
}

impl JournalPoint {
    fn new(version: RunVersion, at_ns: u64) -> Self {
        Self { at_ns, journal_seq: version.journal_seq, revision: version.revision }
    }
}

#[derive(Serialize)]
pub(super) struct HandoffRecord {
    delivery: Point<String>,
    intake_seq: Point<u64>,
    inbox: Point<InboxPoint>,
    wait_block: Point<String>,
    wait_ended: Point<JournalPoint>,
    parent_claim: Point<JournalPoint>,
    p4_response_head_pending_ns: Option<u64>,
}

fn delivery_key(session: &str, id: &str) -> Key {
    key(&[session, "return_result", id])
}

impl Child {
    pub(super) fn new(scope: Key) -> Self {
        Self { scope, accepted: false, run: MeasuredRun::default(), delivery: Point::Missing, intake_seq: Point::Missing }
    }

    pub(super) fn returned(&mut self, run: &RunIdentity, terminal_seq: Option<u64>, duplicate: bool) {
        if duplicate {
            self.delivery = Point::Duplicate;
        } else if let Some(seq) = terminal_seq {
            let id = delivery_id_for(&run.session_id, &run.agent_id, seq, DeliveryKind::ReturnResult);
            self.delivery.record(delivery_key(&run.session_id, &id));
        }
    }

    pub(super) fn has_return(&self) -> bool {
        self.delivery.get().is_some() && self.intake_seq.get().is_some()
    }
}

impl Workflow {
    fn inbox_point(&self, child: &Child) -> Point<InboxPoint> {
        match &child.delivery {
            Point::Duplicate => Point::Duplicate,
            Point::Missing => Point::Missing,
            Point::Observed(expected) => self.inbox.iter().find(|(id, _)| id == expected)
                .map_or(if self.inbox_overflow { Point::Duplicate } else { Point::Missing }, |(_, point)| *point),
        }
    }

    pub(super) fn awaiting_receipts(&self) -> bool {
        let Some(child) = &self.child else { return false };
        // Parents can finish while any of these callers are still returning from a
        // successful commit. Only defer when the parent actually read a child result.
        child.accepted && child.intake_seq.get().is_some()
            && (child.run.terminal_ns.is_none()
                || (child.delivery.get().is_some() && self.inbox_point(child).missing())
                || (self.mailbox_block.get().is_some() && self.wait_ended.missing())
                || (matches!(self.resumed.get(), Some(Some(_)))
                    && self.parked.missing()
                    && (self.mailbox_block.missing() || self.resume_matches())))
    }

    fn resume_matches(&self) -> bool {
        matches!(self.resumed.get(), Some(Some(block)) if self.mailbox_block.get() == Some(block))
    }

    pub(super) fn valid_park(&self) -> bool {
        self.resumed.missing() || (self.resume_matches() && self.parked.get().is_some())
    }

    pub(super) fn record(&self) -> Option<HandoffRecord> {
        let child = self.child.as_ref()?;
        Some(HandoffRecord {
            delivery: child.delivery.map(hex),
            intake_seq: child.intake_seq,
            inbox: self.inbox_point(child),
            wait_block: self.mailbox_block.map(hex),
            wait_ended: self.wait_ended,
            parent_claim: match (&self.resumed, &self.parked) {
                (Point::Duplicate, _) | (_, Point::Duplicate) => Point::Duplicate,
                (_, Point::Observed(())) if self.resume_matches() => self.claim,
                _ => Point::Missing,
            },
            p4_response_head_pending_ns: self.p4_response_head_pending_ns,
        })
    }
}

impl Trace {
    /// The message and this coordinate are returned by the same successful intake.
    /// The driver joins it to the exact input.received fact and its ReturnResult ID.
    pub(crate) fn child_result(&self, run: &RunIdentity, child_agent: &str, intake_seq: u64) {
        let child_scope = key(&[&run.session_id, child_agent]);
        self.with_run(run, |entry, is_child| {
            if !is_child && let Some(child) = entry.child_mut().filter(|child| child.scope == child_scope) {
                child.intake_seq.record(intake_seq);
            }
        });
    }

    pub(crate) fn mailbox(&self, run: &RunIdentity, block_id: &str) {
        self.with_run(run, |entry, is_child| {
            if !is_child && let Some(workflow) = &mut entry.workflow {
                workflow.mailbox_block.record(key(&[&run.session_id, &run.agent_id, block_id]));
            } else {
                entry.unambiguous = false;
            }
        });
    }

    pub(crate) fn parked(&self, run: &RunIdentity) {
        let (scope, execution) = run_keys(run);
        self.parent_receipt(&scope, |workflow, parent| {
            if parent.matches(&execution) && workflow.mailbox_block.get().is_some() {
                workflow.parked.record(());
            }
        });
    }

    pub(crate) fn resumed(
        &self,
        run: &RunIdentity,
        inbox_block: Option<(&str, bool)>,
        version: RunVersion,
        arrived: Instant,
    ) {
        let at_ns = self.nanos(arrived);
        self.with_run(run, |entry, is_child| {
            if !is_child && let Some(workflow) = &mut entry.workflow {
                // The next claimant can observe the committed block before
                // the parking task receives its COMMIT acknowledgment.
                workflow.resumed.record(inbox_block.map(|(id, _)| key(&[&run.session_id, &run.agent_id, id])));
                if let Some((_, true)) = inbox_block && let Some(at_ns) = at_ns {
                    workflow.claim.record(JournalPoint::new(version, at_ns));
                }
                return;
            }
            entry.unambiguous = false;
        });
    }

    /// An Inbox patrol receipt identifies the appended Journal position in this
    /// parent scope. The driver verifies that position against the unique Inbox
    /// wait.ended fact for this Run and its wait block.
    pub(crate) fn inbox_wait_ended(&self, session: &str, parent: &str, version: RunVersion, arrived: Instant) {
        let Some(at_ns) = self.nanos(arrived) else { return };
        self.parent_receipt(&key(&[session, parent]), |workflow, _| {
            workflow.wait_ended.record(JournalPoint::new(version, at_ns));
        });
    }

    pub(crate) fn inbox_committed(&self, session: &str, parent: &str, delivery: &str, revision: i64, arrived: Instant) {
        let Some(at_ns) = self.nanos(arrived) else { return };
        let Ok(revision) = revision.try_into() else { return };
        self.parent_receipt(&key(&[session, parent]), |workflow, _| {
            let Some(child) = &workflow.child else { return };
            let delivery = delivery_key(session, delivery);
            if child.delivery.get().is_some_and(|expected| expected != &delivery) {
                return;
            }
            // The pump may return before the child knows its terminal sequence.
            // Buffer bounded candidates, then select solely by exact delivery ID.
            let point = InboxPoint { at_ns, revision };
            if let Some((_, existing)) = workflow.inbox.iter_mut().find(|(id, _)| *id == delivery) {
                existing.record(point);
            } else if workflow.inbox.len() < MAX_INBOX_CANDIDATES || child.delivery.get() == Some(&delivery) {
                workflow.inbox.push((delivery, Point::Observed(point)));
            } else {
                workflow.inbox_overflow = true;
            }
        });
    }

    fn parent_receipt(&self, scope: &Key, record: impl FnOnce(&mut Workflow, &MeasuredRun)) {
        let completed = {
            let Ok(mut pending) = self.pending.lock() else { return };
            let Some(entry) = pending.main.get_mut(scope) else { return };
            let Some(workflow) = &mut entry.workflow else { return };
            record(workflow, &entry.main);
            pending.take_completed(scope)
        };
        self.emit(completed.and_then(|entry| self.record(entry)));
    }
}
