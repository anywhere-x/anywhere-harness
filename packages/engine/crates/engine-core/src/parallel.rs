//! Poll runnable tool calls on the caller's executor, in readiness order.

use crate::{PortError, PortFuture, ToolCall, ToolOutcome, ToolPort};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

struct Ready {
    indices: VecDeque<usize>,
    enqueued: Vec<bool>,
    parent: Option<Waker>,
}

struct WakeCall {
    index: usize,
    ready: Arc<Mutex<Ready>>,
}

impl Wake for WakeCall {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let parent = {
            let mut ready = self.ready.lock().unwrap();
            if ready.parent.is_none() || ready.enqueued[self.index] {
                return;
            }
            ready.enqueued[self.index] = true;
            ready.indices.push_back(self.index);
            ready.parent.clone()
        };
        if let Some(parent) = parent {
            parent.wake();
        }
    }
}

struct Job<'a> {
    call: &'a ToolCall,
    future: Option<PortFuture<'a, Result<ToolOutcome, PortError>>>,
    waker: Waker,
}

pub(crate) struct ParallelBatch<'a> {
    tools: &'a dyn ToolPort,
    jobs: Vec<Option<Job<'a>>>,
    ready: Arc<Mutex<Ready>>,
    dependencies: Option<Dependencies>,
    runnable: usize,
}

pub(crate) struct Dependencies {
    dependents: Vec<Vec<usize>>,
    waiting_for: Vec<usize>,
    /// For each call, how many of its waiting edges are only the side-effect
    /// group ordering (K-15) rather than a tool-declared conflict (DC-04).
    ordering_waits: Vec<usize>,
    /// Whether any call declared a conflict with an earlier one (DC-04). A
    /// batch with a declared conflict is ordered strictly: nothing behind a
    /// suspended call runs until it settles. A batch ordered only by the
    /// side-effect grouping keeps the group order but does not park the rest
    /// of the batch behind a suspension.
    declared_conflict: bool,
}

impl Dependencies {
    /// The one scheduling rule for a batch. A batch is planned whenever a call
    /// declares a conflict with an earlier one **or** any call has a side
    /// effect, so mutating calls always wait for the preceding group of safe
    /// calls and the next group waits for the mutation to settle. There is no
    /// separate "no conflict" ordering: every batch uses this rule (K-15).
    pub(crate) fn for_calls(calls: &[&ToolCall], tools: &dyn ToolPort) -> Option<Self> {
        let mut dependencies = None;
        let mut declared_conflict = false;
        for (later, call) in calls.iter().enumerate() {
            for (earlier, predecessor) in calls[..later].iter().enumerate() {
                if tools.conflicts(predecessor, call) {
                    dependencies
                        .get_or_insert_with(|| Self::empty(calls.len()))
                        .add_conflict(earlier, later);
                    declared_conflict = true;
                }
            }
        }
        if calls.iter().any(|call| call.side_effect) {
            dependencies.get_or_insert_with(|| Self::empty(calls.len()));
        }
        let mut dependencies = dependencies?;
        dependencies.declared_conflict = declared_conflict;
        // Each mutating call waits for the preceding group of safe calls,
        // and the next group cannot start until the mutation settles.
        let mut last_mutation = None;
        for (later, call) in calls.iter().enumerate() {
            if call.side_effect {
                for earlier in last_mutation.unwrap_or(0)..later {
                    dependencies.add_ordering(earlier, later);
                }
                last_mutation = Some(later);
            } else if let Some(earlier) = last_mutation {
                dependencies.add_ordering(earlier, later);
            }
        }
        Some(dependencies)
    }

    fn empty(len: usize) -> Self {
        Self {
            dependents: vec![Vec::new(); len],
            waiting_for: vec![0; len],
            ordering_waits: vec![0; len],
            declared_conflict: false,
        }
    }

    /// A tool-declared conflict (DC-04). The later call cannot run until the
    /// earlier one has a settled result.
    fn add_conflict(&mut self, earlier: usize, later: usize) {
        self.dependents[earlier].push(later);
        self.waiting_for[later] += 1;
    }

    /// The side-effect group ordering (K-15). The later call waits for the
    /// earlier one, but a suspension of the earlier call does not park it.
    fn add_ordering(&mut self, earlier: usize, later: usize) {
        self.add_conflict(earlier, later);
        self.ordering_waits[later] += 1;
    }
}

impl<'a> ParallelBatch<'a> {
    pub(crate) fn new(
        calls: Vec<&'a ToolCall>,
        tools: &'a dyn ToolPort,
        dependencies: Option<Dependencies>,
    ) -> Self {
        let enqueued: Vec<_> = (0..calls.len())
            .map(|index| dependencies.as_ref().is_none_or(|deps| deps.waiting_for[index] == 0))
            .collect();
        let indices: VecDeque<_> = enqueued
            .iter()
            .enumerate()
            .filter_map(|(index, ready)| ready.then_some(index))
            .collect();
        let runnable = indices.len();
        let ready = Arc::new(Mutex::new(Ready {
            indices,
            enqueued,
            parent: None,
        }));
        let jobs = calls
            .into_iter()
            .enumerate()
            .map(|(index, call)| {
                Some(Job {
                    call,
                    future: None,
                    waker: Waker::from(Arc::new(WakeCall {
                        index,
                        ready: Arc::clone(&ready),
                    })),
                })
            })
            .collect();
        Self {
            tools,
            jobs,
            ready,
            dependencies,
            runnable,
        }
    }

    pub(crate) async fn next(&mut self) -> Option<(&'a ToolCall, Result<ToolOutcome, PortError>)> {
        poll_fn(|cx| self.poll_next(cx, true)).await
    }

    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        start_new: bool,
    ) -> Poll<Option<(&'a ToolCall, Result<ToolOutcome, PortError>)>> {
        if self.runnable == 0 {
            return Poll::Ready(None);
        }
        let ready_count = {
            let mut ready = self.ready.lock().unwrap();
            ready.parent = Some(cx.waker().clone());
            ready.indices.len()
        };
        // A child may wake itself during poll. Defer that wake to a later poll,
        // giving the other children and the caller's interruption future a turn.
        for _ in 0..ready_count {
            let index = {
                let mut ready = self.ready.lock().unwrap();
                let index = ready.indices.pop_front().expect("ready queue shrank");
                ready.enqueued[index] = false;
                index
            };
            let Some(job) = &mut self.jobs[index] else {
                continue;
            };
            if !start_new && job.future.is_none() {
                continue;
            }
            let mut cx = Context::from_waker(&job.waker);
            let future = job.future.get_or_insert_with(|| self.tools.execute(job.call));
            if let Poll::Ready(outcome) = future.as_mut().poll(&mut cx) {
                let call = job.call;
                self.jobs[index] = None;
                self.runnable -= 1;
                match &outcome {
                    Ok(ToolOutcome::Settled(_)) => self.release_dependents(index, false),
                    Ok(ToolOutcome::Suspended) => self.release_dependents(index, true),
                    Err(_) => (),
                }
                return Poll::Ready(Some((call, outcome)));
            }
        }
        Poll::Pending
    }

    /// Release the calls that waited on `index`. A settled result releases
    /// every edge. A suspended call releases only the side-effect group
    /// ordering, and only in a batch that declared no conflict: a call behind
    /// the mutation then only needed its turn and keeps running, so an answer
    /// that arrives later still merges with the sibling tool in the same claim
    /// (D-04). A batch with a declared conflict is strictly ordered — every
    /// edge, ordering or conflict, waits for a settled result (DC-04).
    fn release_dependents(&mut self, index: usize, suspended: bool) {
        let Some(dependencies) = &mut self.dependencies else {
            return;
        };
        let mut ready = self.ready.lock().unwrap();
        for &dependent in &dependencies.dependents[index] {
            if suspended {
                // A batch with a declared conflict is strictly ordered: every
                // edge waits for a settled result. Otherwise only the
                // side-effect group ordering is released by a suspension.
                if dependencies.declared_conflict || dependencies.ordering_waits[dependent] == 0 {
                    continue;
                }
                dependencies.ordering_waits[dependent] -= 1;
            }
            let remaining = &mut dependencies.waiting_for[dependent];
            *remaining -= 1;
            if *remaining == 0 {
                ready.enqueued[dependent] = true;
                ready.indices.push_back(dependent);
                self.runnable += 1;
            }
        }
    }
}

impl Drop for ParallelBatch<'_> {
    fn drop(&mut self) {
        // A child operation may still hold a waker after dropping its awaiting
        // future. Do not keep the invoking executor task alive through that waker.
        self.ready.lock().unwrap().parent = None;
    }
}
