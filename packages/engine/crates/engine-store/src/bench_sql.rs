//! Opt-in timings of the existing SQL path. Samples contain no SQL or identity.

use std::future::Future;

use serde::Serialize;

use std::sync::atomic::{AtomicU32, Ordering};
#[cfg(feature = "database-contract-tests")]
use std::{cell::RefCell, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    Checkout,
    // Slow-wave diagnosis: the two waits inside one checkout, each measured on
    // its own so a reader can tell a long queue from a slow pool. Both sit
    // inside `Checkout` and never replace it.
    CheckoutQueue,
    CheckoutSlot,
    Hold,
    Begin,
    Lock,
    Work,
    Commit,
    ReplayAnchor,
    AgentFence,
    JournalBatch,
    TimelineProjection,
    FinalFence,
}

#[cfg(feature = "database-contract-tests")]
const PHASES: [Phase; 13] = [
    Phase::Checkout,
    Phase::CheckoutQueue,
    Phase::CheckoutSlot,
    Phase::Hold,
    Phase::Begin,
    Phase::Lock,
    Phase::Work,
    Phase::Commit,
    Phase::ReplayAnchor,
    Phase::AgentFence,
    Phase::JournalBatch,
    Phase::TimelineProjection,
    Phase::FinalFence,
];

#[derive(Serialize)]
pub struct PhaseSample {
    phase: Phase,
    count: u32,
    elapsed_ns: u64,
}

impl PhaseSample {
    /// The phase's name as the trace serializes it, for assertions. Taken from
    /// `Phase` itself so no second table can drift from the real spelling.
    #[cfg(feature = "database-contract-tests")]
    pub fn phase_name(&self) -> &'static str {
        match self.phase {
            Phase::Checkout => "checkout",
            Phase::CheckoutQueue => "checkout_queue",
            Phase::CheckoutSlot => "checkout_slot",
            Phase::Hold => "hold",
            Phase::Begin => "begin",
            Phase::Lock => "lock",
            Phase::Work => "work",
            Phase::Commit => "commit",
            Phase::ReplayAnchor => "replay_anchor",
            Phase::AgentFence => "agent_fence",
            Phase::JournalBatch => "journal_batch",
            Phase::TimelineProjection => "timeline_projection",
            Phase::FinalFence => "final_fence",
        }
    }
}



/// Which scheduling queue formed the physical batch. The name is a declaration
/// by the producer; consumers must not infer the queue from the call's name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchQueue {
    Commit,
    Start,
    Read,
}

/// The caller's place in its physical batch. Only the leader executes the
/// batch's SQL.
///
/// `Peer` waited for the leader and ran no SQL at all, so its task carries no
/// phase. `PeerRead` waited for the leader too, and belongs to the same batch
/// (`id`, `members`), but ran SQL of its own **before** it joined: a point
/// read taken on its own task. Its phases are that read, never the batch's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchRole {
    Leader,
    Peer,
    PeerRead,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchKind {
    Single,
    Group,
}

/// The shape of the one physical batch this Store call belonged to. It carries
/// a bounded process-local number, the caller's role and the member count.
/// It never carries SQL, parameters, a request body or a credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct BatchShape {
    pub id: u32,
    pub role: BatchRole,
    pub members: u32,
    pub queue: BatchQueue,
}

impl BatchShape {
    pub fn kind(&self) -> BatchKind {
        if self.members >= 2 { BatchKind::Group } else { BatchKind::Single }
    }

    /// Take the next process-local batch number. Numbers start at 1, advance
    /// by one per physical batch and wrap to 1 after `u32::MAX`, so 0 never
    /// names a batch. A wrap may repeat an old number; a consumer joins members
    /// by number within one trace record, never across the process lifetime.
    pub fn next_id() -> u32 {
        static NEXT: AtomicU32 = AtomicU32::new(1);
        match NEXT.fetch_add(1, Ordering::Relaxed) {
            0 => BatchShape::next_id(),
            id => id,
        }
    }
}

#[cfg(feature = "database-contract-tests")]
#[derive(Clone, Copy, Default)]
struct Total {
    count: u32,
    elapsed_ns: u64,
}

#[cfg(feature = "database-contract-tests")]
tokio::task_local! {
    static TIMINGS: RefCell<[Total; PHASES.len()]>;
    // Set by a scheduling queue on the caller's own task, once that caller's
    // place in its physical batch is known. It rides out with this task's
    // phase totals and never crosses to another member's task.
    static BATCH: RefCell<Option<BatchShape>>;
}

/// Measure an existing Store call. Each scope belongs to just one future.
/// Hold includes the transaction's subphases. Work includes the detailed
/// PostgreSQL Run commit timings. The third element is the batch this call
/// belonged to, when a scheduling queue labelled this task.
pub async fn capture<T>(future: impl Future<Output = T>) -> (T, Vec<PhaseSample>, Option<BatchShape>) {
    #[cfg(feature = "database-contract-tests")]
    {
        BATCH.scope(RefCell::new(None), TIMINGS.scope(RefCell::default(), async {
            let result = future.await;
            let totals = TIMINGS.with(RefCell::take);
            let batch = take_batch();
            let samples = PHASES
                .into_iter()
                .zip(totals)
                .filter(|(_, total)| total.count != 0)
                .map(|(phase, total)| PhaseSample {
                    phase,
                    count: total.count,
                    elapsed_ns: total.elapsed_ns,
                })
                .collect();
            (result, samples, batch)
        }))
        .await
    }
    #[cfg(not(feature = "database-contract-tests"))]
    {
        (future.await, Vec::new(), None)
    }
}

// The batch API's shape exists in every build, so a queue labels a caller from
// one unconditional call site. Only the work behind it is compiled out: without
// the trace feature a label is dropped, no number is taken and nothing is
// stored, so a production batch carries no label and pays nothing for one.
//
// `note_batch` is not `#[inline]` on purpose. With the feature off its body is
// empty and the argument is a `Copy` value, so the call compiles to nothing at
// the call site either way; keeping the plain call in the trace build avoids
// duplicating the task-local lookup into every queue.

/// Label the current task's Store call with its batch. A queue calls this on
/// each member's own task. A later call replaces an earlier label, so a call
/// that falls back to its own transaction reports the batch it really ran in.
pub fn note_batch(batch: BatchShape) {
    #[cfg(feature = "database-contract-tests")]
    {
        let _ = BATCH.try_with(|slot| *slot.borrow_mut() = Some(batch));
    }
    #[cfg(not(feature = "database-contract-tests"))]
    let _ = batch;
}

/// A grouped caller that fell back to its own single-session transaction. It
/// ran SQL, so it is the leader of the batch it really executed, not a peer of
/// the group that did not happen. Called before that transaction starts.
pub fn note_solo_batch(queue: BatchQueue) {
    #[cfg(feature = "database-contract-tests")]
    note_batch(BatchShape { id: BatchShape::next_id(), role: BatchRole::Leader, members: 1, queue });
    #[cfg(not(feature = "database-contract-tests"))]
    let _ = queue;
}

#[cfg(feature = "database-contract-tests")]
fn take_batch() -> Option<BatchShape> {
    BATCH.try_with(RefCell::take).ok().flatten()
}

pub(crate) struct Span {
    #[cfg(feature = "database-contract-tests")]
    started: Option<(Phase, Instant)>,
}

#[inline]
pub(crate) fn span(phase: Phase) -> Span {
    #[cfg(not(feature = "database-contract-tests"))]
    let _ = phase;
    Span {
        #[cfg(feature = "database-contract-tests")]
        started: TIMINGS.try_with(|_| (phase, Instant::now())).ok(),
    }
}

pub(crate) async fn measure<T>(phase: Phase, future: impl Future<Output = T>) -> T {
    let _elapsed = span(phase);
    future.await
}

#[cfg(feature = "database-contract-tests")]
impl Drop for Span {
    fn drop(&mut self) {
        let Some((phase, start)) = self.started else {
            return;
        };
        let elapsed_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let _ = TIMINGS.try_with(|timings| {
            let mut totals = timings.borrow_mut();
            let total = &mut totals[phase as usize];
            total.count = total.count.saturating_add(1);
            total.elapsed_ns = total.elapsed_ns.saturating_add(elapsed_ns);
        });
    }
}

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests {
    use super::*;

    use crate::bench_sql::{BatchQueue, BatchRole, BatchShape, note_batch};

    #[tokio::test]
    async fn concurrent_store_calls_keep_their_phase_counts_separate() {
        let mut calls = tokio::task::JoinSet::new();
        for count in [1, 2] {
            calls.spawn(capture(async move {
                for _ in 0..count {
                    measure(Phase::Checkout, tokio::task::yield_now()).await;
                }
                let _hold = span(Phase::Hold);
                measure(Phase::Commit, tokio::task::yield_now()).await;
                count
            }));
        }
        while let Some(result) = calls.join_next().await {
            let (count, samples, batch) = result.unwrap();
            assert_eq!(batch, None, "an unlabelled call carries no batch");
            assert_eq!(samples.len(), 3);
            assert_eq!(samples[0].count, count);
            assert_eq!(samples[1].count, 1);
            assert_eq!(samples[2].count, 1);
        }
    }

    fn shape(id: u32, role: BatchRole, members: u32) -> BatchShape {
        BatchShape { id, role, members, queue: BatchQueue::Commit }
    }

    // W9: a queue labels the batch this caller belongs to on the caller's own
    // task. The label rides out with that caller's phase totals; it never
    // crosses to another member's task, and an unlabelled call reports none.
    #[tokio::test]
    async fn a_batch_label_rides_out_with_its_own_tasks_totals_only() {
        let mut calls = tokio::task::JoinSet::new();
        for (id, role, members) in [(7, BatchRole::Leader, 3), (7, BatchRole::Peer, 3), (8, BatchRole::Leader, 1)] {
            calls.spawn(capture(async move {
                note_batch(shape(id, role, members));
                if role == BatchRole::Leader {
                    measure(Phase::Commit, tokio::task::yield_now()).await;
                }
            }));
        }
        let mut seen = Vec::new();
        while let Some(result) = calls.join_next().await {
            let ((), samples, batch) = result.unwrap();
            seen.push((batch, samples.len()));
        }
        // Compare without depending on which task the runtime finished first.
        seen.sort_by_key(|(batch, _)| batch.map(|batch| (batch.id, batch.role == BatchRole::Peer)));
        assert_eq!(seen, vec![
            (Some(shape(7, BatchRole::Leader, 3)), 1),
            (Some(shape(7, BatchRole::Peer, 3)), 0),
            (Some(shape(8, BatchRole::Leader, 1)), 1),
        ]);
        let ((), samples, batch) = capture(async { note_batch(shape(9, BatchRole::Peer, 2)); }).await;
        assert_eq!(batch.map(|batch| batch.id), Some(9));
        assert!(samples.is_empty(), "a peer's label does not invent a phase");
        let ((), _, batch) = capture(async {}).await;
        assert_eq!(batch, None, "an unlabelled call carries no batch");
    }

    // Slow-wave diagnosis: the pool wait inside one checkout is split into the
    // FIFO wait for a turn (`CheckoutQueue`) and the wait for a connection slot
    // (`CheckoutSlot`). Both live inside `Checkout`, so a reader can still add
    // the old total up; a peer still never carries either.
    #[tokio::test]
    async fn a_checkout_reports_its_fifo_and_slot_waits_inside_the_checkout_total() {
        let ((), samples, _) = capture(async {
            let _all = span(Phase::Checkout);
            measure(Phase::CheckoutQueue, tokio::task::yield_now()).await;
            measure(Phase::CheckoutSlot, tokio::task::yield_now()).await;
        })
        .await;
        let names: Vec<_> = samples.iter().map(|sample| sample.phase).collect();
        assert_eq!(names, [Phase::Checkout, Phase::CheckoutQueue, Phase::CheckoutSlot]);
        // The checkout span encloses both sub-waits, so it is at least their sum.
        let elapsed = |phase: Phase| samples.iter().find(|sample| sample.phase == phase).unwrap().elapsed_ns;
        assert!(elapsed(Phase::Checkout) >= elapsed(Phase::CheckoutQueue) + elapsed(Phase::CheckoutSlot));
        let ((), samples, _) = capture(async { measure(Phase::CheckoutQueue, tokio::task::yield_now()).await; }).await;
        assert_eq!(samples[0].count, 1, "each sub-wait counts on its own");
    }
}
