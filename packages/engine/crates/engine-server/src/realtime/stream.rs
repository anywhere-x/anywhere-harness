use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use anywhere_engine_store::store::{
    StoreError,
    observe::{
        ObservationSource, ObservationWatermark, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget,
        RevisionFloor,
        docs::{DocsBatch, DocsDelivery, DocsScope},
    },
};
use hyper::body::{Body, Bytes, Frame};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout, timeout_at},
};

#[cfg(feature = "database-contract-tests")]
use crate::bench_trace::observe::PairRefusal;
use crate::{
    bench_trace::observe::{CheckSource, PairSkip, refused},
    identity::AuthPrincipal,
    message_bus::{
        Cursor, LiveEvent, LiveSnapshot, ObservationRead, ObservationReader, ObservationRecord,
        ObservationSubscription, SharedMessageBus, Target,
    },
    shutdown,
};

use super::{
    MAX_SAFE_REVISION, SessionCursor, valid_revision,
    session_feed::SessionFeed,
    wire::Terminal,
};

// While idle, reserve one second of the five-second revalidation budget for the Store read.
const AUTH_INTERVAL: Duration = Duration::from_secs(4);
const AUTH_BUDGET: Duration = Duration::from_secs(1);
const WATERMARK_INTERVAL: Duration = Duration::from_secs(15);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
const SNAPSHOT_BUDGET: Duration = Duration::from_secs(4);
const SUBSCRIPTION_BUDGET: Duration = Duration::from_millis(500);

type PendingFrame<S> =
    Pin<Box<dyn Future<Output = (Option<Bytes>, Option<ObservationStream<S>>)> + Send>>;

/// Pull only when Hyper accepts another frame. Dropping the response drops the pending Store
/// and bus calls and the subscription. There is no per-connection producer task or queue.
pub(super) struct AgentBody<S> {
    next: Option<PendingFrame<S>>,
}

impl<S: ObserveStore + 'static> AgentBody<S> {
    pub(super) fn new(stream: ObservationStream<S>) -> Self {
        Self {
            next: Some(pending_frame(stream)),
        }
    }
}

fn pending_frame<S: ObserveStore + 'static>(mut stream: ObservationStream<S>) -> PendingFrame<S> {
    Box::pin(async move {
        match stream.next_frame().await {
            Ok(bytes) => (Some(bytes), Some(stream)),
            Err(finish) => {
                let _ = timeout(SUBSCRIPTION_BUDGET, stream.reader.close()).await;
                let frame = match finish {
                    Finish::Control(reason) => Some(reason.session_frame()),
                    Finish::Shutdown => None,
                };
                (frame, None)
            }
        }
    })
}

impl<S: ObserveStore + 'static> Body for AgentBody<S> {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let Some(next) = self.next.as_mut() else {
            return Poll::Ready(None);
        };
        let (bytes, stream) = ready!(next.as_mut().poll(cx));
        self.next = stream.map(pending_frame);
        Poll::Ready(bytes.map(|bytes| Ok(Frame::data(bytes))))
    }

    fn is_end_stream(&self) -> bool {
        self.next.is_none()
    }
}

pub(super) struct StreamOpening {
    pub(super) session_id: String,
    pub(super) agent_id: String,
    pub(super) cursor: SessionCursor,
    pub(super) admitted_revision: i64,
}

pub(super) struct ObservationStream<S> {
    store: S,
    bus: SharedMessageBus,
    principal: AuthPrincipal,
    reader: Box<dyn ObservationReader>,
    session_id: String,
    agent_id: String,
    stopping: watch::Receiver<bool>,
    position: Cursor,
    ack_pending: bool,
    safe: i64,
    live_revision: Option<u64>,
    session_feed: SessionFeed,
    opening_watermark: Option<i64>,
    auth_at: Instant,
    watermark_at: Instant,
    heartbeat_at: Instant,
    behind_once: bool,
}

impl<S: ObserveStore> ObservationStream<S> {
    pub(super) fn new(
        store: S,
        bus: SharedMessageBus,
        principal: AuthPrincipal,
        stopping: watch::Receiver<bool>,
        subscription: ObservationSubscription,
        opening: StreamOpening,
    ) -> Self {
        let now = Instant::now();
        Self {
            store,
            bus,
            principal,
            stopping,
            position: subscription.start,
            ack_pending: false,
            safe: opening.cursor.revision,
            opening_watermark: Some(opening.admitted_revision),
            live_revision: None,
            session_feed: SessionFeed::new(opening.cursor),
            auth_at: now + AUTH_INTERVAL,
            watermark_at: now + WATERMARK_INTERVAL,
            heartbeat_at: now + HEARTBEAT_INTERVAL,
            behind_once: false,
            reader: subscription.reader,
            session_id: opening.session_id,
            agent_id: opening.agent_id,
        }
    }

    async fn next_frame(&mut self) -> Result<Bytes, Finish> {
        if *self.stopping.borrow() {
            return Err(Finish::Shutdown);
        }
        if std::mem::take(&mut self.ack_pending) {
            // Hyper accepted the previous frame when it polls again. The client still
            // controls its resume cursor by acknowledging its own applied events.
            let result = timeout(SUBSCRIPTION_BUDGET, self.reader.ack(&self.position)).await;
            if !matches!(result, Ok(Ok(()))) {
                return Err(Terminal::StreamUnavailable.into());
            }
        }
        if let Some(pending) = self.session_feed.pending.take() {
            self.check_current(CheckSource::CatchUpTail).await?;
            return Ok(pending);
        }
        if let Some(admitted) = self.opening_watermark.take() {
            return self.catch_up(admitted, self.position.clone(), CheckSource::CatchUpTail).await;
        }

        loop {
            let now = Instant::now();
            let poll_watermark = now >= self.watermark_at;
            if now >= self.auth_at || poll_watermark {
                // W59: name the deadline that fired. Both due in one loop pass
                // counts once, under the fifteen-second poll: it is the one
                // that must never be skipped (the lost-hint backstop).
                let source = if poll_watermark { CheckSource::Timer15s } else { CheckSource::Timer4s };
                let revision = self.check_current(source).await?;
                if poll_watermark {
                    self.watermark_at = now + WATERMARK_INTERVAL;
                    let behind = revision > self.safe;
                    let needs_catch_up = self.behind_once && behind;
                    self.behind_once = behind;
                    if needs_catch_up {
                        // Durable recovery preserves the pipeline position.
                        return self.catch_up(revision, self.position.clone(), CheckSource::CatchUpTail).await;
                    }
                }
            }
            if Instant::now() >= self.heartbeat_at {
                self.heartbeat_at = Instant::now() + HEARTBEAT_INTERVAL;
                return Ok(Bytes::from_static(b": ping\n\n"));
            }
            let check_at = self.auth_at.min(self.watermark_at).min(self.heartbeat_at);
            let event = tokio::select! {
                biased;
                _ = shutdown::wait(&mut self.stopping) => return Err(Finish::Shutdown),
                _ = sleep_until(check_at) => continue,
                event = self.reader.next(&self.position) => event.map_err(|_| Terminal::StreamUnavailable)?,
            };
            match event {
                ObservationRead::Closed => return Err(Terminal::StreamUnavailable.into()),
                ObservationRead::RetentionLost => {
                    // The bus lost its position. The Store may still be able
                    // to reconstruct the complete committed interval.
                    self.reanchor().await?;
                    self.session_feed.snapshot = serde_json::Value::Null;
                    return self.catch_up(self.safe, self.position.clone(), CheckSource::CatchUpTail).await;
                }
                ObservationRead::Idle => {}
                ObservationRead::CheckStore => {
                    let revision = self.check_current(CheckSource::CheckStore).await?;
                    if revision > self.safe {
                        return self.catch_up(revision, self.position.clone(), CheckSource::CatchUpTail).await;
                    }
                }
                ObservationRead::Event {
                    cursor,
                    event: ObservationRecord::Docs { revision },
                } => {
                    if revision > self.safe {
                        return self.catch_up(revision, cursor, CheckSource::CatchUpTail).await;
                    }
                    self.position = cursor;
                }
                ObservationRead::Event {
                    cursor,
                    event: ObservationRecord::DocsBatch(batch),
                } => {
                    if let Some(bytes) = self.deliver_batch(&batch, cursor).await? {
                        return Ok(bytes);
                    }
                }
                ObservationRead::Event {
                    cursor,
                    event: ObservationRecord::ProcessDirectory(_),
                } => {
                    self.position = cursor;
                }
                ObservationRead::Event {
                    cursor,
                    event: ObservationRecord::Live(event),
                } => {
                    if self.live_revision.is_some_and(|rev| event.rev <= rev) {
                        self.position = cursor;
                        continue;
                    }
                    let Some(event) = event.into_public() else {
                        // Internal evidence occupies a pipe position and may advance the live
                        // revision. The SDK applies the next public op at its declared revision.
                        self.position = cursor;
                        continue;
                    };
                    if let Some(bytes) = self.live_frame(event, cursor).await? {
                        return Ok(bytes);
                    }
                }
            }
        }
    }

    async fn check_current(&mut self, source: CheckSource) -> Result<i64, Finish> {
        crate::bench_trace::observe::note_check(source);
        let watermark = self.current_snapshot().await?;
        self.check_delivery(watermark)
    }

    async fn current_snapshot(&mut self) -> Result<ObservationWatermark, Finish> {
        self.auth_at = Instant::now() + AUTH_INTERVAL;
        let query = self.store.observation_watermark_with_reset(
            established(&self.principal),
            store_target(&self.session_id, &self.agent_id),
        );
        let outcome = tokio::select! {
            biased;
            _ = shutdown::wait(&mut self.stopping) => return Err(Finish::Shutdown),
            outcome = timeout(AUTH_BUDGET, query) => outcome,
        };
        store_result(outcome)
    }

    fn check_delivery(&self, watermark: ObservationWatermark) -> Result<i64, Finish> {
        if self.session_feed.cursor.generation != watermark.timeline_reset_rev || watermark.revision < self.safe {
            return Err(Terminal::TimelineReset.into());
        }
        if !valid_revision(watermark.revision) {
            return Err(Terminal::StreamUnavailable.into());
        }
        check_timeline_reset(
            watermark.revision,
            watermark.timeline_reset_rev,
            Some(self.safe),
        )?;
        Ok(watermark.revision)
    }

    /// SV-03 连接开头: a truncated pipe position recovers on the same connection.
    /// Capture the pipeline tail before reading the Store so records published from
    /// now on flow through the fresh reader while the SQL backfill covers everything
    /// committed through its snapshot. Records before the anchor, including the lost
    /// position, are intentionally skipped: durable ones ride the backfill snapshot
    /// and live ones are covered by its full live snapshot, with the revision dedupe
    /// of the delivery arms dropping the overlap.
    async fn reanchor(&mut self) -> Result<(), Finish> {
        // SV-03: recover inside the existing subscription first. It already holds its
        // observer slot, so this succeeds even when the bus is at its observer cap; a
        // fresh subscription here would be refused with AtCapacity and close a healthy
        // connection. The provider alone picks the new position, so no caller-supplied
        // position is involved.
        let relocated = self.reader.reanchor();
        let outcome = tokio::select! {
            biased;
            _ = shutdown::wait(&mut self.stopping) => return Err(Finish::Shutdown),
            outcome = timeout(SUBSCRIPTION_BUDGET, relocated) => outcome,
        };
        match outcome {
            Ok(Ok(Some(position))) => {
                self.position = position;
                return Ok(());
            }
            // A relocation that failed on the provider is not a transport failure: fall
            // through to a fresh subscription, which is the previous recovery path.
            _ => {}
        }
        let target = Target {
            product_id: self.principal.product_source().product_id,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
        };
        let subscribe = self.bus.subscribe(target);
        let outcome = tokio::select! {
            biased;
            _ = shutdown::wait(&mut self.stopping) => return Err(Finish::Shutdown),
            outcome = timeout(SUBSCRIPTION_BUDGET, subscribe) => outcome,
        };
        let subscription = match outcome {
            Ok(Ok(subscription)) => subscription,
            _ => return Err(Terminal::StreamUnavailable.into()),
        };
        // Dropping the previous reader releases its subscription; the pipe survives
        // because the fresh one is registered before the swap.
        self.reader = subscription.reader;
        self.position = subscription.start;
        Ok(())
    }

    async fn live_snapshot(&mut self, deadline: Instant) -> Result<(LiveSnapshot, Option<String>), Finish> {
        let query = self.bus.preview_snapshot(Target {
            product_id: self.principal.product_source().product_id,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
        });
        let outcome = tokio::select! {
            biased;
            _ = shutdown::wait(&mut self.stopping) => return Err(Finish::Shutdown),
            outcome = timeout_at(deadline, query) => outcome,
        };
        let (snapshot, version) = match outcome {
            Ok(Ok(snapshot)) => snapshot,
            _ => return Err(Terminal::StreamUnavailable.into()),
        };
        if snapshot.rev > MAX_SAFE_REVISION as u64 {
            return Err(Terminal::StreamUnavailable.into());
        }
        Ok((snapshot.into_public(), version))
    }

    async fn deliver_batch(
        &mut self,
        batch: &DocsBatch,
        position: Cursor,
    ) -> Result<Option<Bytes>, Finish> {
        let scope = DocsScope::new(
            store_target(&self.session_id, &self.agent_id),
            self.principal.product_source().product_id,
        );
        if batch.scope() != &scope {
            return Err(Terminal::ProtocolError.into());
        }
        let coverage = batch.coverage();
        if coverage.to_rev <= self.safe {
            self.position = position;
            return Ok(None);
        }
        if self.safe < coverage.from_rev {
            // The pipe cannot fill this gap: the Store backfills it, and what
            // leaves is a docs frame.
            return self.catch_up(coverage.to_rev, position, CheckSource::FrameDocs).await.map(Some);
        }

        // Counted before the read: a read that refuses is still a read.
        crate::bench_trace::observe::note_check(CheckSource::FrameDocs);
        let snapshot = self.current_snapshot().await?;
        let authorized = self.check_delivery(snapshot)?;
        match batch
            .delivery_after(&scope, self.safe, authorized)
            .map_err(|_| Terminal::StreamUnavailable)?
        {
            DocsDelivery::Send(frame) => {
                // A newer snapshot could jump past live records queued after this batch.
                let revision = frame.revision();
                let feed = &mut self.session_feed;
                let bytes = frame.try_session_update(&mut feed.snapshot, |data| {
                    if data.as_object().is_some_and(|fields| fields.is_empty()) {
                        Ok(None)
                    } else {
                        super::wire::session_frame("update", Some(&feed.cursor.at(revision)), data).map(Some)
                    }
                })?;
                let Some(bytes) = bytes else {
                    // A subsequent public frame can cover this internal change.
                    self.position = position;
                    return Ok(None);
                };
                self.note_docs(revision, position);
                self.same_write(bytes, snapshot).map(Some)
            }
            DocsDelivery::AlreadyCovered => {
                self.position = position;
                Ok(None)
            }
            DocsDelivery::NeedsCatchUp => self
                .catch_up(coverage.to_rev, position, CheckSource::FrameDocs)
                .await
                .map(Some),
        }
    }

    /// `frame` names the frame this catch-up is delivering. Its tail read is
    /// that frame's own authorization read, so it is counted under the frame:
    /// a docs cue that arrives with a gap is backfilled here, and without the
    /// name it would be counted as a nameless catch-up tail and the docs frame
    /// it authorized would never appear as a docs frame.
    async fn catch_up(
        &mut self,
        minimum: i64,
        position: Cursor,
        frame: CheckSource,
    ) -> Result<Bytes, Finish> {
        let deadline = Instant::now() + SNAPSHOT_BUDGET;
        let live = if self.session_feed.snapshot.is_null() {
            Some(self.live_snapshot(deadline).await?)
        } else {
            None
        };
        let floor = if self.session_feed.snapshot.is_null() {
            RevisionFloor::AttachAfter(self.safe)
        } else {
            RevisionFloor::ResumeAfter(self.safe)
        };
        let query = self.store.timeline_changes(
            established(&self.principal),
            store_target(&self.session_id, &self.agent_id),
            Some(floor),
        );
        let outcome = tokio::select! {
            biased;
            _ = shutdown::wait(&mut self.stopping) => return Err(Finish::Shutdown),
            outcome = timeout_at(deadline, query) => outcome,
        };
        if matches!(
                &outcome,
                Ok(Err(
                    ObserveError::ChangeLimitExceeded | ObserveError::FrameTooLarge
                ))
            )
        {
            // A rewind can make a stale cursor cross the batch limits. Prefer its
            // explicit reset decision when a fresh authorization check confirms it.
            self.check_current(CheckSource::ChangeLimit).await?;
        }
        let mut snapshot = store_result(outcome)?;
        if snapshot.agent.agent_id != self.agent_id
            || snapshot
                .entries
                .iter()
                .any(|entry| entry.agent_id != self.agent_id)
        {
            return Err(Terminal::StorageCorrupted.into());
        }
        let revision = snapshot.rev;
        if !valid_revision(revision) || revision < self.safe || revision < minimum {
            return Err(Terminal::StreamUnavailable.into());
        }
        check_timeline_reset(
            revision,
            snapshot.timeline_reset_rev,
            Some(self.safe),
        )?;
        // S1: the usage estimate waits on a shared pool and a blocking projection. Bound that
        // wait by the remaining snapshot budget rather than by pool availability, so an
        // authorized frame is never held open indefinitely past its authorization read.
        crate::observe::usage::agent_within(&mut snapshot.agent, deadline).await;
        let feed = &mut self.session_feed;
        if feed.cursor.generation != snapshot.timeline_reset_rev {
            return Err(Terminal::TimelineReset.into());
        }
        let (replacement, data) = snapshot.into_resume_update(&self.session_id, self.safe, &feed.snapshot);
        let mut update = if revision > self.safe {
            Some(feed.update(revision, &data)?)
        } else {
            None
        };
        // `feed.update` is pure, so at this point no stream state has changed yet.
        // S1: authorization and the history generation were read before the estimate wait.
        // Confirm both against the live Store before any of this snapshot becomes stream
        // state, so a revoke or rewind during the wait delivers no stale frame at all.
        let current = self.check_current(frame).await?;
        if current < revision {
            // The live watermark no longer reaches this snapshot's revision: the snapshot is
            // no longer a prefix of the current history.
            return Err(Terminal::TimelineReset.into());
        }
        let feed = &mut self.session_feed;
        feed.snapshot = replacement;
        let bytes = if let Some((live, version)) = live {
            self.live_revision = Some(live.rev);
            feed.pending = update;
            feed.open_preview(&self.agent_id, live, version)?
        } else {
            update.take().ok_or(Terminal::StreamUnavailable)?
        };
        self.note_docs(revision, position);
        Ok(bytes)
    }

    fn note_docs(&mut self, revision: i64, position: Cursor) {
        self.safe = revision;
        self.position = position;
        self.ack_pending = true;
        self.heartbeat_at = Instant::now() + HEARTBEAT_INTERVAL;
        self.behind_once = false;
    }

    // Both records must be ready on this connection before the database read.
    // Each frame checks the authorized image against its own current floor.
    // Return one transport write, with separate SSE boundaries and cursor.
    // Never hold authorization across another poll, recovery or backpressure.
    fn same_write(&mut self, first: Bytes, snapshot: ObservationWatermark) -> Result<Bytes, Finish> {
        use crate::message_bus::live::LiveOperation;
        if first.len() > super::wire::MAX_FRAME_BYTES / 2 {
            crate::bench_trace::observe::note_pair(PairSkip::FirstTooLarge);
            return Ok(first);
        }
        self.check_delivery(snapshot)?;
        let mut paired = None;
        let mut slow_consumer = false;
        self.reader.visit_buffered_live(&self.position, &mut |cursor, event| {
            // W59: a record the reader offered but this callback declined is
            // counted here, so that with the reader's own refusals it accounts
            // for every `NoEligibleRecord`. The slow-consumer decline below is
            // not one of these: it has its own pairing outcome. The name is
            // written inside `refused!`, so the variant is only named in the
            // trace build.
            if event.rev == 0 || event.rev > MAX_SAFE_REVISION as u64
                || self.live_revision.is_some_and(|rev| event.rev <= rev)
                || !matches!(event.operation, LiveOperation::Put { .. } | LiveOperation::Remove { .. })
            {
                refused!(PairRefusal::CallbackDeclined);
                return false;
            }
            let Some(event) = event.into_public() else {
                refused!(PairRefusal::CallbackDeclined);
                return false;
            };
            let revision = event.rev;
            // Put and remove validate before changing the preview. Defer
            // invalid input to the normal live snapshot recovery path.
            let next = self.session_feed.live(&self.agent_id, cursor, event);
            if matches!(next, Err(Terminal::SlowConsumer)) {
                slow_consumer = true;
                return false;
            }
            let accepted = next.is_ok();
            paired = Some((cursor.clone(), revision, next));
            accepted
        });
        let Some((position, revision, next)) = paired else {
            crate::bench_trace::observe::note_pair(if slow_consumer {
                PairSkip::SlowConsumer
            } else {
                PairSkip::NoEligibleRecord
            });
            return Ok(first);
        };
        let next = next?;
        self.position = position;
        self.live_revision = Some(revision);
        let Some(next) = next else {
            crate::bench_trace::observe::note_pair(PairSkip::NoPublicFrame);
            return Ok(first);
        };
        if first.len() + next.len() > super::wire::MAX_FRAME_BYTES {
            crate::bench_trace::observe::note_pair(PairSkip::PairTooLarge);
            return Err(Terminal::FrameTooLarge.into());
        }
        let mut bytes = Vec::with_capacity(first.len() + next.len());
        bytes.extend_from_slice(&first);
        bytes.extend_from_slice(&next);
        crate::bench_trace::observe::note_pair(PairSkip::Paired);
        Ok(bytes.into())
    }

    async fn live_frame(&mut self, event: LiveEvent, position: Cursor) -> Result<Option<Bytes>, Finish> {
        if event.rev == 0 || event.rev > MAX_SAFE_REVISION as u64 {
            return Err(Terminal::ProtocolError.into());
        }
        // Authorization is reconfirmed per connection right before a live frame is
        // delivered. Two connections can share one bus pipe; only this read tells a
        // revoked one from an authorized one (`a_live_frame_is_reauthorized_...`).
        // Counted before the read: a read that refuses is still a read.
        crate::bench_trace::observe::note_check(CheckSource::FrameLive);
        let snapshot = self.current_snapshot().await?;
        self.check_delivery(snapshot)?;
        let mut revision = event.rev;
        let mut recovered = false;
        let bytes = match self.session_feed.live(&self.agent_id, &position, event) {
            Err(Terminal::SlowConsumer) => {
                recovered = true;
                // A missing preview operation does not invalidate committed history.
                let (preview, version) = self.live_snapshot(Instant::now() + SNAPSHOT_BUDGET).await?;
                self.check_current(CheckSource::SlowConsumer).await?;
                if preview.rev < revision {
                    return Err(Terminal::StreamUnavailable.into());
                }
                revision = preview.rev;
                Some(self.session_feed.open_preview(&self.agent_id, preview, version)?)
            }
            result => result?,
        };
        self.position = position;
        self.ack_pending = bytes.is_some();
        self.live_revision = Some(revision);
        self.heartbeat_at = Instant::now() + HEARTBEAT_INTERVAL;
        if recovered { return Ok(bytes); }
        bytes.map(|first| self.same_write(first, snapshot)).transpose()
    }
}

fn check_timeline_reset(revision: i64, reset: i64, previous: Option<i64>) -> Result<(), Finish> {
    if !(0..=revision).contains(&reset) {
        return Err(Terminal::StorageCorrupted.into());
    }
    if previous.is_some_and(|previous| previous < reset) {
        return Err(Terminal::TimelineReset.into());
    }
    Ok(())
}

fn store_target<'a>(session_id: &'a str, agent_id: &'a str) -> ObserveTarget<'a> {
    ObserveTarget {
        session_id,
        agent_id,
    }
}

fn established(principal: &AuthPrincipal) -> ObserveAuthorization<'_> {
    ObserveAuthorization::Established(ObservationSource::from_authenticated(
        principal.product_source(),
    ))
}

#[derive(Debug)]
enum Finish {
    Shutdown,
    Control(Terminal),
}

impl From<Terminal> for Finish {
    fn from(terminal: Terminal) -> Self {
        Self::Control(terminal)
    }
}

fn store_result<T>(
    result: Result<Result<T, ObserveError>, tokio::time::error::Elapsed>,
) -> Result<T, Finish> {
    let terminal = match result {
        Ok(Ok(value)) => return Ok(value),
        Ok(Err(
            ObserveError::InvalidArgument | ObserveError::Store(StoreError::InvalidIdentity),
        )) => Terminal::ProtocolError,
        Ok(Err(ObserveError::ChangeLimitExceeded)) => Terminal::SlowConsumer,
        Ok(Err(ObserveError::FrameTooLarge)) => Terminal::FrameTooLarge,
        Ok(Err(ObserveError::Store(
            StoreError::UnverifiedProduct
            | StoreError::Forbidden
            | StoreError::AgentNotFound
            | StoreError::SessionArchived,
        ))) => Terminal::AccessRevoked,
        Ok(Err(ObserveError::Store(StoreError::InconsistentState))) => Terminal::StorageCorrupted,
        Ok(Err(ObserveError::Store(StoreError::UnsupportedJournalFormat))) => {
            Terminal::JournalFormatUnsupported
        }
        _ => Terminal::StreamUnavailable,
    };
    Err(terminal.into())
}

#[cfg(test)]
mod tests;
