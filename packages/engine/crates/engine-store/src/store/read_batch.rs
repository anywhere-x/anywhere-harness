//! Pre-checkout collection shared by the database read paths.
use std::sync::{Arc, Mutex, Weak};

use tokio::{
    sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, Semaphore, oneshot},
    time::{Duration, Instant},
};

use super::commit::queue::BatchLabel;
use crate::bench_sql::{BatchQueue, note_batch};
use crate::store::StoreError;
use crate::store::observe::WatermarkCheck;

pub(crate) const MAX_IDENTIFIER_BYTES: usize = 190 * 4;
pub(crate) const MAX_BATCH: usize = 64;
const OBSERVER_ACTIVITY: Duration = Duration::from_millis(8);
const OBSERVER_GATHER: Duration = Duration::from_millis(1);

pub(crate) fn observer_slots(connections: u32) -> usize {
    (connections as usize / 4).max(1)
}

pub(crate) type Reply<T> = oneshot::Sender<Result<T, StoreError>>;

pub(crate) struct Pending<R, T> {
    pub check: R,
    pub reply: Reply<T>,
}

pub(crate) struct Batch<R, T> {
    pub gather_until: Option<Instant>,
    coalesce_in_flight: bool,
    pub pending: Mutex<Option<Vec<Pending<R, T>>>>,
    pub checkout: AsyncMutex<()>,
    full: Notify,
    // The physical batch this became, settled by the caller that sealed it.
    // Same type as the write queues: no storage without the trace feature.
    label: BatchLabel,
}

pub(crate) fn gather_until(previous: Option<Instant>, now: Instant) -> Option<Instant> {
    previous
        .filter(|last| now.duration_since(*last) < OBSERVER_ACTIVITY)
        .map(|_| now + OBSERVER_GATHER)
}

fn enqueue<R, T>(
    open: &mut Weak<Batch<R, T>>,
    request: Pending<R, T>,
    gather_until: Option<Instant>,
    coalesce_in_flight: bool,
    limit: usize,
) -> Arc<Batch<R, T>> {
    if let Some(batch) = open.upgrade() {
        let mut pending = batch.pending.lock().unwrap();
        if let Some(requests) = pending.as_mut() {
            if requests.len() == limit {
                requests.retain(|row| !row.reply.is_closed());
            }
            if requests.len() < limit {
                requests.push(request);
                if requests.len() == limit && batch.gather_until.is_some() {
                    batch.full.notify_one();
                }
                return Arc::clone(&batch);
            }
        }
    }
    let batch = Arc::new(Batch {
        gather_until,
        coalesce_in_flight,
        pending: Mutex::new(Some(vec![request])),
        checkout: AsyncMutex::new(()),
        full: Notify::new(),
        label: BatchLabel::default(),
    });
    *open = Arc::downgrade(&batch);
    batch
}

impl<R, T> Batch<R, T> {
    pub(crate) async fn gather(&self, active: &Arc<AsyncMutex<()>>) -> Option<OwnedMutexGuard<()>> {
        // The caller holds checkout so a cancelled driver can hand it to a peer.
        tokio::task::yield_now().await;
        match self.gather_until {
            Some(until) => {
                if until > Instant::now() {
                    tokio::select! {
                        () = self.full.notified() => (),
                        () = tokio::time::sleep_until(until) => (),
                    }
                }
                None
            }
            None if self.coalesce_in_flight => coalesce(active).await,
            None => None,
        }
    }
}

// Keep the next group open briefly while a same-kind read is in flight.
pub(crate) async fn coalesce(active: &Arc<AsyncMutex<()>>) -> Option<OwnedMutexGuard<()>> {
    tokio::time::timeout(Duration::from_millis(1), active.clone().lock_owned())
        .await
        .ok()
}

/// A sealed read owns only its own statement snapshot. New requests never
/// join an in-flight query, including when a previous caller has cancelled.
pub(crate) struct ReadQueue<R, T> {
    open: Mutex<Open<R, T>>,
    active: Arc<AsyncMutex<()>>,
    readers: Option<Arc<Semaphore>>,
}

struct Open<R, T> {
    batch: Weak<Batch<R, T>>,
    last: Option<Instant>,
    sessions: SessionBurst,
}

impl<R: Send + 'static, T: Send + 'static> ReadQueue<R, T> {
    pub(crate) fn new() -> Self {
        Self {
            open: Mutex::new(Open {
                batch: Weak::new(),
                last: None,
                sessions: SessionBurst::default(),
            }),
            active: Default::default(),
            readers: None,
        }
    }

    pub(crate) fn for_observers(connections: u32) -> Self {
        Self {
            readers: Some(Arc::new(Semaphore::new(observer_slots(connections)))),
            ..Self::new()
        }
    }

    /// Separate statement shapes gather independently but consume the same
    /// observer capacity, so adding a shape never steals more execution slots.
    pub(crate) fn sibling<S: Send + 'static, U: Send + 'static>(&self) -> ReadQueue<S, U> {
        ReadQueue {
            readers: self.readers.clone(),
            ..ReadQueue::new()
        }
    }

    #[cfg(all(test, feature = "database-contract-tests"))]
    pub(crate) fn pending_count(&self) -> usize {
        let open = self.open.lock().unwrap();
        let batch = open
            .batch
            .upgrade()
            .expect("concurrent checks share an open batch");
        batch.pending.lock().unwrap().as_ref().unwrap().len()
    }

    pub(crate) fn enqueue(
        &self,
        request: Pending<R, T>,
        policy: ReadPolicy<R>,
    ) -> Arc<Batch<R, T>> {
        self.enqueue_with_clock(request, policy, Instant::now)
    }

    fn enqueue_with_clock(
        &self,
        request: Pending<R, T>,
        policy: ReadPolicy<R>,
        clock: impl FnOnce() -> Instant,
    ) -> Arc<Batch<R, T>> {
        let mut open = self.open.lock().unwrap();
        let now = clock();
        // Watermarks opt in by statement shape, independently of which
        // semaphore owns the reader slot. Session is a timing hint only.
        let (until, coalesce_in_flight) = match policy.lane {
            ReadLane::Watermarks(session) => (
                open.sessions
                    .observe_with(session(&request.check), now, 2, OBSERVER_ACTIVITY)
                    .then(|| now + OBSERVER_GATHER),
                false,
            ),
            ReadLane::Documents => (gather_until(open.last.replace(now), now), true),
            ReadLane::Execution(_) if self.readers.is_some() => {
                (gather_until(open.last.replace(now), now), true)
            }
            ReadLane::Execution(session) => (
                session(&request.check)
                    .filter(|session| open.sessions.observe(session, now))
                    .map(|_| now + Duration::from_millis(2)),
                true,
            ),
        };
        enqueue(&mut open.batch, request, until, coalesce_in_flight, policy.limit)
    }

    #[cfg(test)]
    pub(crate) fn pin_arrivals(&self, when: Instant) {
        let mut open = self.open.lock().unwrap();
        open.last = Some(when);
        open.sessions.pin(when);
    }

    /// Keep collecting until the driver's resource is ready. MySQL needs
    /// the checked-out connection's packet limit; PostgreSQL takes no
    /// resource until seal. Neither adapter owns the collection lifecycle.
    pub(crate) async fn dispatch<C, F, Fut>(
        &self,
        check: R,
        policy: ReadPolicy<R>,
        prepare: impl Future<Output = C> + Send,
        execute: F,
    ) -> Result<T, StoreError>
    where
        C: Send + 'static,
        F: FnOnce(C, Vec<Pending<R, T>>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (reply, mut response) = oneshot::channel();
        let batch = self.enqueue(Pending { check, reply }, policy);
        // Only the caller that seals the batch executes the read. Until seal,
        // any remaining caller can take over if that driver is cancelled.
        // `dispatch` is polled inline on this caller's task and never spawned, so
        // one stack flag records who sealed: no `Arc`, no heap allocation. It is
        // an `AtomicBool` only because the future must stay `Send`.
        let executed = std::sync::atomic::AtomicBool::new(false);
        let dispatch = async {
            let driver = batch.checkout.lock().await;
            if batch.pending.lock().unwrap().is_none() {
                return;
            }
            let turn = batch.gather(&self.active).await;
            let reader = match &self.readers {
                Some(slots) => Some(
                    slots
                        .clone()
                        .acquire_owned()
                        .await
                        .expect("reader gate stays open"),
                ),
                None => None,
            };
            let resource = prepare.await;
            let mut pending = batch
                .pending
                .lock()
                .unwrap()
                .take()
                .expect("batch driver owns dispatch");
            drop(driver);
            pending.retain(|request| !request.reply.is_closed());
            if pending.is_empty() {
                return;
            }
            // Label this task before execution leaves it: a multi-reader batch
            // runs on its own task and must not carry a label.
            if let Some(shape) = batch.label.settle(BatchQueue::Read, pending.len()) {
                note_batch(shape);
            }
            executed.store(true, std::sync::atomic::Ordering::Relaxed);
            if pending.len() == 1 {
                // Keep the adapter's packet/snapshot state machine off the
                // caller's stack, just as in the multi-reader task below.
                Box::pin(execute(resource, pending)).await;
            } else {
                // Once sealed, the work belongs to all participants. A single
                // cancelled caller cannot discard another participant's result.
                tokio::spawn(async move {
                    let (_turn, _reader) = (turn, reader);
                    execute(resource, pending).await;
                });
            }
        };
        let result = tokio::select! {
            biased;
            result = &mut response => result,
            () = dispatch => response.await,
        }
        .map_err(StoreError::backend)?;
        // A caller that never took the checkout is a peer of the batch the
        // leader settled. Its own task ran no SQL and carries no phase.
        if !executed.load(std::sync::atomic::Ordering::Relaxed)
            && let Some(shape) = batch.label.peer()
        {
            note_batch(shape);
        }
        result
    }

    pub(crate) async fn read<F, Fut>(
        &self,
        check: R,
        policy: ReadPolicy<R>,
        execute: F,
    ) -> Result<T, StoreError>
    where
        F: FnOnce(Vec<R>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<T>, StoreError>> + Send + 'static,
    {
        self.dispatch(
            check,
            policy,
            std::future::ready(()),
            move |(), pending| async move {
                let (checks, mut replies): (Vec<_>, Vec<_>) = pending
                    .into_iter()
                    .map(|request| (request.check, request.reply))
                    .unzip();
                let result = tokio::select! {
                    biased;
                    () = async {
                        for reply in &mut replies {
                            reply.closed().await;
                        }
                    } => return,
                    result = execute(checks) => result,
                };
                deliver(&mut replies, result);
            },
        )
        .await
    }
}

pub(crate) struct ReadPolicy<R> {
    pub(crate) limit: usize,
    pub(crate) lane: ReadLane<R>,
}

pub(crate) enum ReadLane<R> {
    Documents,
    Execution(fn(&R) -> Option<&str>),
    Watermarks(fn(&R) -> &str),
}

impl<R> ReadPolicy<R> {
    pub(crate) fn documents() -> Self {
        Self {
            limit: MAX_BATCH,
            lane: ReadLane::Documents,
        }
    }

    pub(crate) fn execution(session: fn(&R) -> Option<&str>) -> Self {
        Self {
            limit: MAX_BATCH,
            lane: ReadLane::Execution(session),
        }
    }
}

impl ReadPolicy<WatermarkCheck> {
    pub(crate) fn watermark() -> Self {
        Self { limit: MAX_BATCH, lane: ReadLane::Watermarks(|check| &check.session) }
    }
}

pub(crate) fn deliver<T>(replies: &mut Vec<Reply<T>>, rows: Result<Vec<T>, StoreError>) {
    match rows {
        Ok(rows) if rows.len() == replies.len() => {
            for (reply, row) in replies.drain(..).zip(rows) {
                let _ = reply.send(Ok(row));
            }
        }
        Ok(_) => {
            for reply in replies.drain(..) {
                let _ = reply.send(Err(StoreError::InconsistentState));
            }
        }
        Err(error) => send_error(replies.drain(..), error),
    }
}

pub(crate) fn send_error<T>(replies: impl IntoIterator<Item = Reply<T>>, error: StoreError) {
    let error = Arc::new(error);
    for reply in replies {
        let _ = reply.send(Err(StoreError::backend(Arc::clone(&error))));
    }
}

// Pool checkout times do not reliably indicate whether independent sessions
// are arriving together. Keep a bounded history per queue, without retaining
// any credential, decision or query result.
#[derive(Default)]
pub(crate) struct SessionBurst {
    recent: Vec<(String, tokio::time::Instant)>,
}

impl SessionBurst {
    pub(crate) fn observe(&mut self, session: &str, now: tokio::time::Instant) -> bool {
        self.observe_with(session, now, 3, Duration::from_millis(12))
    }

    fn observe_with(&mut self, session: &str, now: Instant, minimum: usize, window: Duration) -> bool {
        if let Some(index) = self.recent.iter().position(|(id, _)| id == session) {
            let (id, _) = self.recent.remove(index);
            self.recent.push((id, now));
        } else {
            if self.recent.len() == 3 {
                self.recent.remove(0);
            }
            self.recent.push((session.to_owned(), now));
        }
        self.recent.iter().rev().nth(minimum - 1)
            .is_some_and(|(_, seen)| now.duration_since(*seen) < window)
    }

    #[cfg(test)]
    pub(crate) fn pin(&mut self, when: tokio::time::Instant) {
        for (_, seen) in &mut self.recent {
            *seen = when;
        }
    }
}

#[cfg(test)]
mod burst_tests {
    use super::SessionBurst;
    use tokio::time::{Duration, Instant};

    #[test]
    fn only_recent_distinct_sessions_can_keep_a_burst_open() {
        let mut lane = SessionBurst::default();
        let now = Instant::now();
        let later = now + Duration::from_millis(12);
        assert!(!lane.observe("a", now));
        assert!(!lane.observe("b", now));
        assert!(!lane.observe("a", now));
        assert!(lane.observe("c", now));
        assert!(!lane.observe("c", later));
        assert!(!lane.observe("a", later));
        assert!(lane.observe("b", later));
        assert!(lane.observe("d", later));
        assert_eq!(lane.recent.len(), 3);
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    use crate::store::observe::WatermarkCheck;
    use std::{future::poll_fn, task::Poll};

    fn watermark(session: &str, auth_version: i64) -> WatermarkCheck {
        WatermarkCheck {
            product: "p".into(), session: session.into(), agent: "main".into(),
            auth_version, key_version: 1,
        }
    }

    #[test]
    fn successive_watermarks_from_one_session_never_start_a_timed_batch() {
        let queue = ReadQueue::<WatermarkCheck, ()>::for_observers(8);
        let now = Instant::now();
        let mut windows = Vec::new();
        for i in 0..8 {
            let (reply, _response) = oneshot::channel();
            let batch = queue.enqueue_with_clock(
                Pending { check: watermark("only-session", 1), reply },
                ReadPolicy::watermark(),
                || now + Duration::from_millis(i),
            );
            windows.push(batch.gather_until.is_some());
            // Each preceding frame already sealed and left the queue.
            assert_eq!(batch.pending.lock().unwrap().take().unwrap().len(), 1);
        }
        assert_eq!(windows, [false; 8], "serial frames do not have peers to gather");
    }

    #[test]
    fn two_recent_watermark_sessions_keep_the_one_millisecond_window() {
        let queue = ReadQueue::<WatermarkCheck, ()>::for_observers(8);
        let now = Instant::now();
        let submit = |session, i| {
            let (reply, response) = oneshot::channel();
            let batch = queue.enqueue_with_clock(
                Pending { check: watermark(session, 1), reply },
                ReadPolicy::watermark(),
                || now + Duration::from_millis(i),
            );
            (batch, response)
        };
        let (first, _first) = submit("a", 0);
        assert!(first.gather_until.is_none());
        assert_eq!(first.pending.lock().unwrap().take().unwrap().len(), 1);
        let (second, _second) = submit("b", 2);
        assert_eq!(second.gather_until, Some(now + Duration::from_millis(3)));
        let (peer, _peer) = submit("a", 2);
        assert!(Arc::ptr_eq(&second, &peer));
        assert_eq!(second.pending.lock().unwrap().take().unwrap().len(), 2);

        // b's last arrival is exactly 8 ms old, so a alone cannot extend it.
        let (stale, _stale) = submit("a", 10);
        assert!(stale.gather_until.is_none());
    }

    async fn poll_once<T>(mut future: std::pin::Pin<&mut impl Future<Output = T>>) {
        poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    // @proves SV-03 DI-04
    #[tokio::test]
    async fn ready_watermarks_still_batch_after_driver_cancellation_without_sharing_authorization() {
        use crate::store::observe::{ObserveError, WatermarkRow, authorized_watermark};
        let queue = ReadQueue::<WatermarkCheck, WatermarkRow>::for_observers(1);
        let mut cancelled = Box::pin(queue.dispatch(
            watermark("shared", 1),
            ReadPolicy::watermark(),
            std::future::pending::<()>(),
            |(), _| async { panic!("the driver was cancelled before seal") },
        ));
        let mut current = Box::pin(queue.read(
            watermark("shared", 2),
            ReadPolicy::watermark(),
            |checks| async move {
                assert_eq!(
                    checks.iter().map(|check| (&*check.session, check.auth_version)).collect::<Vec<_>>(),
                    [("shared", 2), ("shared", 1), ("different", 2)],
                );
                Ok(vec![Some((Some(7), Some(3))), None, Some((None, None))])
            },
        ));
        let unexpected = |_| async { panic!("ready peers must share the surviving read") };
        let mut revoked = Box::pin(queue.read(watermark("shared", 1), ReadPolicy::watermark(), unexpected));
        let mut wrong_owner = Box::pin(queue.read(watermark("different", 2), ReadPolicy::watermark(), unexpected));
        poll_once(cancelled.as_mut()).await;
        poll_once(current.as_mut()).await;
        poll_once(revoked.as_mut()).await;
        poll_once(wrong_owner.as_mut()).await;
        drop(cancelled);
        let (current, revoked, wrong_owner) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(current, revoked, wrong_owner)
        }).await.unwrap();
        let current = authorized_watermark(current.unwrap()).unwrap();
        assert_eq!((current.revision, current.timeline_reset_rev), (7, 3));
        assert!(matches!(authorized_watermark(revoked.unwrap()), Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        assert!(matches!(authorized_watermark(wrong_owner.unwrap()), Err(ObserveError::Store(StoreError::AgentNotFound))));
    }

    #[tokio::test]
    async fn cancelled_leader_hands_an_unsealed_batch_to_the_next_reader() {
        let q = ReadQueue::<u32, u32>::for_observers(1);
        let mut first = Box::pin(q.dispatch(
            1,
            ReadPolicy::documents(),
            std::future::pending::<()>(),
            |(), _| async { panic!("cancelled before seal") },
        ));
        let mut next = Box::pin(q.read(2, ReadPolicy::documents(), |checks| async move {
            assert_eq!(checks, [2]);
            Ok(checks)
        }));
        poll_once(first.as_mut()).await;
        poll_once(next.as_mut()).await;
        drop(first);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), next)
                .await
                .unwrap()
                .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn dropping_the_first_reader_after_seal_does_not_shift_replies() {
        let q = ReadQueue::<u32, u32>::for_observers(1);
        let (sealed, ready) = oneshot::channel();
        let (resume, go) = oneshot::channel();
        let mut first = Box::pin(
            q.read(1, ReadPolicy::documents(), move |checks| async move {
                assert_eq!(checks, [1, 2]);
                sealed.send(()).unwrap();
                go.await.unwrap();
                Ok(vec![11, 22])
            }),
        );
        let mut next = Box::pin(q.read(2, ReadPolicy::documents(), |_| async {
            panic!("not a second read")
        }));
        poll_once(first.as_mut()).await;
        poll_once(next.as_mut()).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut first => panic!("response before database release: {result:?}"),
                result = ready => result.unwrap(),
            }
            drop(first);
            resume.send(()).unwrap();
            assert_eq!(next.await.unwrap(), 22);
            assert_eq!(
                q.read(3, ReadPolicy::documents(), |checks| async { Ok(checks) })
                    .await
                    .unwrap(),
                3
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn truncated_batch_cannot_authorize_even_the_first_member() {
        let q = ReadQueue::<u32, bool>::new();
        let read = |id| q.read(id, ReadPolicy::documents(), |_| async { Ok(vec![true]) });
        let (first, second) = tokio::join!(read(1), read(2));
        for result in [first, second] {
            assert!(matches!(result, Err(StoreError::InconsistentState)));
        }
    }

    // W9: a read batch labels each caller on its own task with the same batch
    // identity. One member is the leader and the rest are peers; a lone read is single.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_read_batch_labels_its_leader_and_peers_with_one_identity() {
        use crate::bench_sql::{BatchKind, BatchQueue, BatchRole, BatchShape, capture};
        fn labelled(q: Arc<ReadQueue<u32, u32>>, id: u32) -> tokio::task::JoinHandle<(u32, Option<BatchShape>)> {
            tokio::spawn(async move {
                let (result, _, batch) = capture(async {
                    q.read(id, ReadPolicy::documents(), |checks| async move { Ok(checks) }).await
                })
                .await;
                (result.unwrap(), batch)
            })
        }
        let (result, lone) = labelled(Arc::new(ReadQueue::new()), 1).await.unwrap();
        assert_eq!(result, 1);
        let lone = lone.expect("a lone read is labelled");
        assert_eq!((lone.queue, lone.role, lone.members), (BatchQueue::Read, BatchRole::Leader, 1));
        assert_eq!(lone.kind(), BatchKind::Single);

        let q = Arc::new(ReadQueue::<u32, u32>::new());
        // Pin the previous arrival so the leader gathers for a fixed 1 ms
        // window instead of sealing after one yield. That window is real time
        // passing in the queue, which is the behaviour under test.
        q.pin_arrivals(Instant::now());
        let leader = labelled(q.clone(), 1);
        let second = labelled(q.clone(), 2);
        let third = labelled(q.clone(), 3);
        let mut batches = Vec::new();
        for (id, joined) in (1..=3).zip([leader, second, third]) {
            let (result, batch) = joined.await.unwrap();
            assert_eq!(result, id);
            batches.push(batch.expect("every read caller is labelled"));
        }
        let leaders: Vec<_> = batches.iter().filter(|batch| batch.role == BatchRole::Leader).collect();
        assert_eq!(leaders.len(), 1, "a physical read has exactly one leader");
        let leader = leaders[0];
        assert_eq!((leader.queue, leader.role, leader.members), (BatchQueue::Read, BatchRole::Leader, 3));
        assert_eq!(leader.kind(), BatchKind::Group);
        let peers: Vec<_> = batches.iter().filter(|batch| batch.role == BatchRole::Peer).collect();
        assert_eq!(peers.len(), 2);
        for peer in peers {
            assert_eq!((peer.id, peer.role, peer.members), (leader.id, BatchRole::Peer, 3));
        }
    }
}
