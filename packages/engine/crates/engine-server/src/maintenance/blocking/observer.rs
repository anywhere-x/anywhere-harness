//! A bounded post-commit observer for the current Inbox wait (A-06/W-06).

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Instant,
};

use anywhere_engine_store::store::BlockingStore;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{sync::{mpsc, watch}, task::JoinHandle};

use crate::{
    bench_trace::Trace, bus_publication::Publications, message_bus::{HINT_CAPACITY, Target},
    recovery::RecoveryBarrier, shutdown,
};

use super::{publish_block_resolution, trace_inbox_wait_end};

#[derive(PartialEq, Eq, Hash)]
struct InboxScope {
    product_id: String,
    session_id: String,
    agent_id: String,
}

type InboxTarget = Arc<InboxScope>;

#[derive(Clone)]
pub(crate) struct InboxWaitObserver {
    sender: mpsc::Sender<InboxTarget>,
    queued: Arc<Mutex<HashSet<InboxTarget>>>,
}

impl InboxWaitObserver {
    /// Offer a generic agent cue after the producing operation commits. A full
    /// queue can drop it: the Inbox and any pending block remain visible to patrol.
    pub(crate) fn enqueue(&self, target: Target<'_>) {
        self.offer(Arc::new(InboxScope {
            product_id: target.product_id.to_owned(),
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
        }));
    }

    fn offer(&self, target: InboxTarget) {
        let mut queued = self.queued.lock().expect("inbox observer queue");
        if !queued.contains(&target) && self.sender.try_send(target.clone()).is_ok() {
            queued.insert(target);
        }
    }

    fn channel(capacity: usize) -> (Self, mpsc::Receiver<InboxTarget>) {
        let (sender, receiver) = mpsc::channel(capacity);
        (Self { sender, queued: Arc::default() }, receiver)
    }

    fn take(&self, target: &InboxTarget) {
        // Clear the queued key before reading. A commit during the read can
        // schedule one more pass even when this pass samples the old state.
        self.queued.lock().expect("inbox observer queue").remove(target);
    }
}

pub(crate) fn start_inbox_wait_observer(
    store: impl BlockingStore + 'static,
    publications: Publications,
    recovery: RecoveryBarrier,
    mut stopping: watch::Receiver<bool>,
    trace: Option<Arc<Trace>>,
    parallel_sessions: bool,
) -> (InboxWaitObserver, JoinHandle<()>) {
    let (observer, mut cues) = InboxWaitObserver::channel(HINT_CAPACITY);
    let intake = observer.clone();
    let task = tokio::spawn(async move {
        let recovered = tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => return,
            recovered = recovery.wait() => recovered,
        };
        if !recovered {
            return;
        }
        let limit = if parallel_sessions { 16 } else { 1 };
        let mut probes = FuturesUnordered::new();
        // A queued cue may race the current read. Keep one follow-up for that
        // target without starting competing transactions or blocking other keys.
        let mut active = HashMap::<InboxTarget, bool>::new();
        loop {
            tokio::select! {
                biased;
                () = shutdown::wait(&mut stopping) => break,
                Some((target, again)) = probes.next(), if !probes.is_empty() => {
                    let deferred = active.remove(&target).expect("active inbox probe");
                    if deferred {
                        intake.take(&target);
                    }
                    if deferred || again {
                        intake.offer(target);
                    }
                }
                target = cues.recv(), if probes.len() < limit => {
                    let Some(target) = target else { break };
                    if let Some(deferred) = active.get_mut(&target) {
                        *deferred = true;
                        continue;
                    }
                    intake.take(&target);
                    active.insert(target.clone(), false);
                    probes.push(resolve(&store, &publications, trace.as_deref(), target));
                }
            }
        }
        // SQLite can hand work to a blocking thread. Join every accepted probe.
        while probes.next().await.is_some() {}
    });
    (observer, task)
}

async fn resolve(
    store: &impl BlockingStore,
    publications: &Publications,
    trace: Option<&Trace>,
    target: InboxTarget,
) -> (InboxTarget, bool) {
    let Ok(Some(change)) = store.resolve_inbox_wait(
        &target.product_id, &target.session_id, &target.agent_id,
    ).await else {
        return (target, false);
    };
    if let Some(trace) = trace {
        trace_inbox_wait_end(trace, &change, Instant::now());
    }
    publish_block_resolution(
        publications, &change.product_id, &change.session_id, &change.agent_id, change.version, change.wake,
    );
    // A ready Run has no remaining blocks. A further Inbox wait may otherwise
    // need a separate resolution with the same persisted input.
    (target, !change.wake)
}

#[cfg(test)]
mod tests;
