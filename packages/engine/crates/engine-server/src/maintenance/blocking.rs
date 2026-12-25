//! Repair missed wakeups and expire pending blocks from committed Store state.

use std::{sync::Arc, time::{Duration, Instant}};

use anywhere_engine_store::store::{BlockPatrolChange, BlockPatrolKind, BlockPatrolPage, BlockingStore, RunVersion};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{MissedTickBehavior, interval},
};

mod observer;
pub(crate) use observer::{InboxWaitObserver, start_inbox_wait_observer};

use crate::{
    bench_trace::{PRODUCT_ID, Trace},
    bus_publication::Publications,
    message_bus::{Hint, ObservationEvent, Target},
    recovery::RecoveryBarrier,
    shutdown,
};

const PAGE_SIZE: usize = 64;
const INTERVAL: Duration = Duration::from_secs(1);

pub(crate) fn start_block_patrol(
    store: impl BlockingStore + 'static,
    publications: Publications,
    recovery: RecoveryBarrier,
    mut stopping: watch::Receiver<bool>,
    trace: Option<Arc<Trace>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let patrol = async {
            if !recovery.wait().await {
                return;
            }
            let mut tick = interval(INTERVAL);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            let mut deadlines = None;
            let mut inbox = None;
            let publish = |kind, page: BlockPatrolPage| {
                let inbox_trace = trace.as_deref()
                    .filter(|_| kind == BlockPatrolKind::Inbox && !page.changes.is_empty())
                    .map(|trace| (trace, Instant::now()));
                for change in page.changes {
                    if let Some((trace, receipt_at)) = inbox_trace {
                        trace_inbox_wait_end(trace, &change, receipt_at);
                    }
                    publish_block_resolution(
                        &publications, &change.product_id, &change.session_id,
                        &change.agent_id, change.version, change.wake,
                    );
                }
                page.next
            };
            loop {
                tick.tick().await;
                let first = if deadlines.is_none() && inbox.is_none() {
                    store.patrol_block_head(PAGE_SIZE).await
                } else {
                    store.patrol_blocks(BlockPatrolKind::Deadline, PAGE_SIZE, deadlines.as_ref())
                        .await.map(|page| (BlockPatrolKind::Deadline, page))
                };
                if let Ok((kind, page)) = first {
                    match kind {
                        BlockPatrolKind::Inbox => {
                            inbox = publish(kind, page);
                            continue;
                        }
                        BlockPatrolKind::Deadline => deadlines = publish(kind, page),
                    }
                }
                // Even a failed deadline discovery must not starve Inbox repair.
                if let Ok(page) = store.patrol_blocks(BlockPatrolKind::Inbox, PAGE_SIZE, inbox.as_ref()).await {
                    inbox = publish(BlockPatrolKind::Inbox, page);
                }
            }
        };
        tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => {},
            () = patrol => {},
        }
    })
}

fn trace_inbox_wait_end(trace: &Trace, change: &BlockPatrolChange, receipt_at: Instant) {
    if change.product_id == PRODUCT_ID {
        trace.inbox_wait_ended(&change.session_id, &change.agent_id, change.version, receipt_at);
    }
}

pub(crate) fn publish_block_resolution(
    publications: &Publications,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    version: RunVersion,
    wake: bool,
) {
    let target = Target { product_id, session_id, agent_id };
    if let Ok(revision) = i64::try_from(version.revision) {
        publications.observe(target, ObservationEvent::Docs { revision });
    }
    // SV-10: a resolved block of a subagent changed its state; its parent's pipe
    // is told too. A main agent has no parent and nothing is published for it.
    // A block resolution carries no commit receipt, so the worker resolves the parent.
    publications.parent(target, None);
    if wake {
        publications.hint(Hint::Wake {
            product_id: product_id.to_owned(),
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
        });
    }
}
