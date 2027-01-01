//! MB-08 / SV-03: Redis observation transport. SQL owns durable state.

mod connection;
mod cursor;
mod directory;
mod dns;
mod docs;
mod hints;
mod progress;

use std::{
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use anywhere_engine_store::store::observe::docs::MAX_DOCS_BATCH_BYTES;
use anywhere_engine_store::store::process_reads::ProcessDirectoryBatch;
use redis::{Script, ScriptInvocation};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, sleep_until},
};

use crate::message_bus::{
    BusError, BusFuture, Cursor, Hint, HintReader, LiveRetirementFence, LiveRetirementOutcome,
    LiveMutation, LiveRunCandidate, LiveScanKey, LiveSnapshot, MAX_OBSERVERS, MessageBus, ObservationEvent,
    ObservationRead, ObservationReader, ObservationRecord, ObservationSubscription, PublicationStats, PublishOutcome,
    RETAINED_OBSERVATIONS, RetirementCue, Target,
    live::{self, LiveBinding, LiveChallenge, LiveChange, LiveItem, LiveKind, LiveOperation},
};

#[cfg(test)]
use crate::message_bus::ChannelStats;
// W59: the pairing visit's refusals are counted by name. `refused!` is empty
// without the trace feature, including the work of choosing a name.
#[cfg(feature = "database-contract-tests")]
use crate::bench_trace::observe::PairRefusal;
use crate::bench_trace::observe::refused;

use self::{
    connection::{Connection, Lane, Request},
    cursor::RedisPosition,
};

const LEASE_DURATION: Duration = Duration::from_secs(12);
const FALLBACK_READ_INTERVAL: Duration = Duration::from_secs(3);
// Only consecutive tail probes can wait. The previous page fixes the end
// of the collection window, so continuous writes cannot postpone delivery.
const TAIL_READ_INTERVAL: Duration = Duration::from_millis(8);
const READ_BATCH: usize = 16;
// Keep only one small page per subscription. Larger events travel alone.
const READ_PAGE_BYTES: usize = 32 * 1024;
// Include the stream's field names, revision, and nonce around a full docs batch.
const MAX_RETAINED_BYTES: usize = MAX_DOCS_BATCH_BYTES + 128;
const MAX_DOCS_REVISION: i64 = (1 << 53) - 1;
const MAX_ID_BYTES: usize = 512;
static SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(include_str!("observation.lua")));

#[derive(Clone)]
pub(crate) struct RedisObservation(Arc<Bus>);

struct Bus {
    connection: Arc<Connection>,
    notifications: Arc<hints::Notifications>,
    scope: String,
    lease_duration: Duration,
    subscribers: Arc<Semaphore>,
    stopping: watch::Sender<bool>,
    stats: Mutex<PublicationStats>,
}

impl Drop for Bus {
    fn drop(&mut self) {
        self.connection.close();
    }
}

struct Keys {
    leases: String,
    stream: String,
    versions: String,
    progress: String,
    directory: String,
    lease_prefix: String,
}

impl Keys {
    fn new(scope: &str, target: Target<'_>) -> Result<Self, BusError> {
        let fingerprint = fingerprint(&[scope, target.product_id, target.session_id, target.agent_id])?;
        let bucket = directory::bucket(&fingerprint);
        let bucket_prefix = directory::prefix(scope, bucket);
        let prefix = format!("{bucket_prefix}:{fingerprint}");
        Ok(Self {
            leases: format!("{prefix}:leases"),
            stream: format!("{prefix}:stream"),
            versions: format!("{prefix}:versions"),
            progress: format!("{prefix}:progress"),
            directory: directory::key(scope, bucket),
            lease_prefix: format!("{prefix}:lease:"),
        })
    }

    fn request(&self, action: &str) -> ScriptInvocation<'static> {
        let mut command = SCRIPT.prepare_invoke();
        // Keep the script's keys explicit, but avoid sending a full set of
        // session keys for every interest check, progress read and stream poll.
        match action {
            "has_watch" => { command.key(&self.leases); }
            "live_remove_unwatched" => { command.key(&self.leases).key(&self.progress).key(&self.directory); }
            "live_retire_empty" => { command.key(&self.versions).key(&self.progress).key(&self.directory); }
            "live_step" => { command.key(&self.leases).key(&self.versions).key(&self.progress); }
            "live_fence" => { command.key(&self.progress); }
            "live_load" | "live_load_items" | "live_binding" | "live_prepare" => {
                command.key(&self.versions).key(&self.progress);
            }
            _ => {
                command.key(&self.leases).key(&self.stream).key(&self.versions);
                match action {
                    "subscribe" | "reanchor" => { command.key(&self.progress); }
                    "live_items_commit" | "live_commit" | "live_activate" | "live_model_transition" | "live_ready_step" => {
                        command.key(&self.progress).key(&self.directory);
                    }
                    _ => {}
                }
            }
        }
        command.arg(action);
        command
    }

    fn lease_key(&self, id: &str) -> String {
        format!("{}{}", self.lease_prefix, id)
    }

    fn request_with_lease(&self, action: &str, id: &str) -> ScriptInvocation<'static> {
        let mut command = self.request(action);
        command.key(self.lease_key(id));
        command
    }
}

fn fingerprint(parts: &[&str]) -> Result<String, BusError> {
    let mut hash = Sha256::new();
    for part in parts {
        if part.is_empty() || part.len() > MAX_ID_BYTES {
            return Err(BusError::Unavailable);
        }
        hash.update((part.len() as u32).to_be_bytes());
        hash.update(part.as_bytes());
    }
    Ok(format!("{:x}", hash.finalize()))
}

impl RedisObservation {
    /// `namespace` identifies the SQL installation. All its nodes use this same
    /// namespace. Installations sharing a Redis use distinct namespaces.
    pub(crate) fn new(client: redis::Client, namespace: &str) -> Result<Self, BusError> {
        // Redis Pub/Sub is shared across logical databases. Include SELECT's
        // database in the deployment scope for both transport paths.
        let database = client.get_connection_info().redis.db.to_string();
        let scope = fingerprint(&[namespace, &database])?;
        let (stopping, _) = watch::channel(false);
        Ok(Self(Arc::new(Bus {
            connection: Arc::new(Connection::new(client, stopping.clone())),
            notifications: Arc::new(hints::Notifications::new()),
            scope,
            lease_duration: LEASE_DURATION,
            subscribers: Arc::new(Semaphore::new(MAX_OBSERVERS)),
            stopping,
            stats: Mutex::new(PublicationStats::default()),
        })))
    }

    fn ensure_open(&self) -> Result<(), BusError> {
        if *self.0.stopping.borrow() {
            return Err(BusError::Unavailable);
        }
        Ok(())
    }

    async fn health(&self) -> bool {
        if self.ensure_open().is_err() {
            return false;
        }
        let pong: Result<String, _> = self
            .0
            .connection
            .run(Lane::Probe, Request::Command(redis::cmd("PING")))
            .await;
        pong.as_deref().is_ok_and(|pong| pong == "PONG")
    }

    /// Register and capture a position in one Redis command. After admission,
    /// the shared handler installs the opening live/SQL snapshots before polling.
    async fn open(
        &self,
        target: Target<'_>,
    ) -> Result<(RedisReader, Cursor), BusError> {
        self.ensure_open()?;
        let keys = Keys::new(&self.0.scope, target)?;
        let permit = self
            .0
            .subscribers
            .clone()
            .try_acquire_owned()
            .map_err(|_| BusError::AtCapacity)?;
        let mut lease = Lease {
            bus: self.clone(),
            keys,
            id: nonce(),
            permit: Some(permit),
        };
        let wake = self.0.notifications.watch_target(&lease.keys.stream);
        self.start_listener();
        let mut command = lease.request("subscribe");
        command.arg(self.ttl()).arg(MAX_OBSERVERS).arg(nonce());
        let renew_at = Instant::now() + self.renew_interval();
        let reply = self.execute_in(Lane::Lease, command).await?;
        match reply.as_slice() {
            [status, id, nonce, refresh] if status == "snapshot" => {
                self.ensure_open()?;
                let start = RedisPosition::cursor(id, nonce)?;
                let reader = RedisReader {
                    lease,
                    seen_refresh: refresh.clone(),
                    renew_at,
                    read_needed: true,
                    prefetched: None,
                    last_idle_position: None,
                    next_tail_read: Instant::now(),
                    fallback_at: Instant::now() + FALLBACK_READ_INTERVAL,
                    wake: Some(wake),
                    stopping: self.0.stopping.subscribe(),
                };
                Ok((reader, start))
            }
            [status] if status == "capacity" => {
                lease.permit.take();
                Err(BusError::AtCapacity)
            }
            _ => Err(BusError::Unavailable),
        }
    }

    async fn publish_docs(
        &self,
        target: Target<'_>,
        revision: i64,
    ) -> Result<PublishOutcome, BusError> {
        let revision = match docs_revision(revision) {
            Some(revision) => revision,
            None => return Ok(PublishOutcome::Dropped),
        };
        let keys = Keys::new(&self.0.scope, target)?;
        let mut command = keys.request("docs");
        command
            .arg(revision)
            .arg(nonce())
            .arg(RETAINED_OBSERVATIONS)
            .arg(MAX_RETAINED_BYTES);
        let reply = self.execute(command).await;
        self.publication_result(Channel::Docs, reply)
    }

    async fn refresh(&self, target: Target<'_>) -> Result<PublishOutcome, BusError> {
        let keys = Keys::new(&self.0.scope, target)?;
        let mut command = keys.request("refresh");
        command.arg(nonce());
        match self.execute(command).await?.as_slice() {
            [status] if status == "skipped" => Ok(PublishOutcome::Skipped),
            [status] if status == "refreshed" => Ok(PublishOutcome::Published),
            _ => Err(BusError::Unavailable),
        }
    }

    async fn publish_process_directory(
        &self, target: Target<'_>, batch: &ProcessDirectoryBatch,
    ) -> Result<PublishOutcome, BusError> {
        let bytes = serde_json::to_vec(batch).map_err(|_| BusError::Unavailable)?;
        if bytes.len() > crate::message_bus::live::MAX_LIVE_DOCUMENT_BYTES {
            return self.refresh(target).await;
        }
        let keys = Keys::new(&self.0.scope, target)?;
        let mut command = keys.request("process_directory");
        command.arg(batch.revision).arg(nonce()).arg(RETAINED_OBSERVATIONS)
            .arg(MAX_RETAINED_BYTES).arg(bytes.as_slice());
        self.publication_result(Channel::Docs, self.execute(command).await)
    }

    fn publication_result(
        &self,
        channel: Channel,
        reply: Result<Vec<String>, BusError>,
    ) -> Result<PublishOutcome, BusError> {
        match reply.as_deref() {
            Ok([status]) if status == "skipped" => Ok(PublishOutcome::Skipped),
            Ok([status, bytes]) if status == "published" => {
                let bytes = bytes.parse().map_err(|_| BusError::Unavailable)?;
                self.record(channel, Some(bytes));
                Ok(PublishOutcome::Published)
            }
            _ => {
                self.record(channel, None);
                Err(BusError::Unavailable)
            }
        }
    }

    /// The publication counters. Read by the `publication_stats` bus method under
    /// `database-contract-tests` (the process-level probe) and by the fixtures
    /// directly; the plain bin has no reader.
    #[cfg(any(test, feature = "database-contract-tests"))]
    pub(crate) fn stats(&self) -> PublicationStats {
        *self
            .0
            .stats
            .lock()
            .expect("publication counters must be accessible")
    }

    fn record(&self, channel: Channel, bytes: Option<u64>) {
        let mut stats = self
            .0
            .stats
            .lock()
            .expect("publication counters must be accessible");
        let counts = match channel {
            Channel::Docs => &mut stats.docs,
            Channel::Live => &mut stats.live,
            Channel::Hints => &mut stats.hints,
        };
        if let Some(bytes) = bytes {
            counts.count = counts.count.saturating_add(1);
            counts.bytes = counts.bytes.saturating_add(bytes);
        } else {
            counts.unconfirmed = counts.unconfirmed.saturating_add(1);
        }
    }

    fn ttl(&self) -> u64 {
        self.0.lease_duration.as_millis() as u64
    }

    fn renew_interval(&self) -> Duration {
        self.0.lease_duration / 3
    }

    async fn execute(&self, request: ScriptInvocation<'_>) -> Result<Vec<String>, BusError> {
        self.execute_in(Lane::Publish, request).await
    }

    async fn execute_in(
        &self,
        lane: Lane,
        request: ScriptInvocation<'_>,
    ) -> Result<Vec<String>, BusError> {
        self.0.connection.run(lane, Request::Script(request)).await
    }
}

impl MessageBus for RedisObservation {
    #[cfg(feature = "database-contract-tests")]
    fn publication_stats(&self) -> Option<PublicationStats> {
        Some(self.stats())
    }

    fn subscribe<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, ObservationSubscription> {
        Box::pin(async move {
            let (reader, start) = self.open(target).await?;
            Ok(ObservationSubscription {
                reader: Box::new(reader),
                start,
            })
        })
    }

    fn observation_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveSnapshot> {
        Box::pin(self.live_snapshot(target))
    }

    fn preview_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, (LiveSnapshot, Option<String>)> {
        Box::pin(self.live_preview_snapshot(target))
    }

    fn stop_snapshot<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, Option<(LiveBinding, LiveSnapshot)>> {
        Box::pin(self.atomic_stop_snapshot(target))
    }

    fn prepare_live<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveChallenge> {
        Box::pin(self.prepare_progress(target))
    }

    fn activate_live<'a>(
        &'a self,
        target: Target<'a>,
        challenge: &'a LiveChallenge,
        owner: &'a str,
    ) -> BusFuture<'a, LiveBinding> {
        Box::pin(self.activate_progress(target, challenge, owner))
    }

    #[cfg(test)]
    fn live_binding<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, Option<LiveBinding>> {
        Box::pin(self.current_live_binding(target))
    }

    fn publish_observation<'a>(
        &'a self,
        target: Target<'a>,
        event: ObservationEvent,
    ) -> BusFuture<'a, PublishOutcome> {
        Box::pin(async move {
            self.ensure_open()?;
            match event {
                ObservationEvent::Docs { revision } => self.publish_docs(target, revision).await,
                ObservationEvent::DocsBatch(batch) => self.publish_docs_batch(target, &batch).await,
                ObservationEvent::ProcessDirectory(batch) => self.publish_process_directory(target, &batch).await,
                ObservationEvent::Refresh => self.refresh(target).await,
                ObservationEvent::Live(mutation) => self.mutate_live(target, mutation, &mut None).await,
            }
        })
    }

    fn publish_progress<'a>(
        &'a self, target: Target<'a>, mutation: LiveMutation,
        preview: &'a mut Option<crate::message_bus::ConfirmedPreview>,
    ) -> BusFuture<'a, PublishOutcome> {
        Box::pin(self.mutate_live(target, mutation, preview))
    }

    fn try_model_transition_with_tool<'a>(
        &'a self,
        target: Target<'a>,
        binding: &'a LiveBinding,
        keys: &'a [String],
        item: &'a LiveItem,
        remove_first: bool,
        first_tool: Option<&'a LiveItem>,
        preview: &'a mut Option<crate::message_bus::ConfirmedPreview>,
    ) -> BusFuture<'a, Option<PublishOutcome>> {
        *preview = None;
        Box::pin(async move {
            self.ensure_open()?;
            if keys.len() > live::MAX_ITEMS || !matches!(&item.details,
                LiveKind::ModelAttempt { .. } | LiveKind::Text { .. }
                    | LiveKind::Thinking { .. } | LiveKind::ModelToolEvidence { .. })
            {
                return Ok(None);
            }
            let prepare = |item: &LiveItem| live::prepare(
                &std::collections::BTreeMap::new(), 0, 0, 0, binding,
                LiveMutation {
                    binding: binding.clone(),
                    run_id: item.run_id.clone(),
                    step: Some(item.step),
                    operation: LiveChange::Apply(LiveOperation::Put { item: item.clone() }),
                },
            );
            let Ok(Some(prepared)) = prepare(item) else {
                return Ok(None);
            };
            let LiveOperation::Put { item: normalized } = prepared.event.operation else {
                return Err(BusError::LiveUnavailable);
            };
            let encode = |key: &str| serde_json::to_string(key).map_err(|_| BusError::LiveUnavailable);
            let mut encoded = serde_json::to_string(&normalized).map_err(|_| BusError::LiveUnavailable)?;
            let member = directory::member(target, &normalized.run_id)?;
            let redis_keys = Keys::new(&self.0.scope, target)?;
            let mut request = redis_keys.request("live_model_transition");
            let etag = nonce();
            request
                .arg(&binding.incarnation).arg(&binding.version).arg(&binding.owner)
                .arg(&etag).arg(member).arg(if first_tool.is_some() { "tool_start" } else if remove_first { "1" } else { "0" })
                .arg(&normalized.key).arg(&encoded).arg(prepared.item_bytes)
                .arg(MAX_DOCS_REVISION).arg(live::MAX_ITEMS).arg(live::MAX_LIVE_DOCUMENT_BYTES)
                .arg(RETAINED_OBSERVATIONS).arg(MAX_RETAINED_BYTES).arg(nonce()).arg(nonce());
            if let Some(tool) = first_tool {
                if remove_first || keys.len() != 1 || !matches!(item.details, LiveKind::ModelToolEvidence { .. })
                    || !matches!(tool.details, LiveKind::ToolCall { .. })
                    || tool.key == item.key || tool.run_id != item.run_id
                    || tool.step != item.step || tool.started_at != item.started_at
                {
                    return Ok(None);
                }
                let Ok(Some(put)) = prepare(tool) else { return Ok(None) };
                let LiveOperation::Put { item: tool } = put.event.operation else { return Ok(None) };
                encoded = serde_json::to_string(&tool).map_err(|_| BusError::LiveUnavailable)?;
                request.arg(&tool.key).arg(&encoded).arg(put.item_bytes);
            }
            let mut unique = std::collections::HashSet::new();
            for key in keys.iter().filter(|key| !key.is_empty() && key.len() <= 512) {
                if unique.insert(key) {
                    request.arg(encode(key)?);
                }
            }
            let mut reply = self.execute(request).await;
            let mut next = progress::confirmed_insert(&mut reply, etag, encoded)?
                .filter(|base| progress::keep_preview(first_tool.unwrap_or(&normalized), &base.encoded_item));
            let outcome = match reply.as_deref() {
                Ok([status]) if status == "fallback" => return Ok(None),
                Ok([status]) if status == "skipped" => PublishOutcome::Skipped,
                Ok([status, bytes @ ..]) if status == "published" => {
                    let bytes = bytes.iter().map(|value| value.parse::<u64>())
                        .collect::<Result<Vec<_>, _>>().map_err(|_| BusError::LiveUnavailable)?;
                    if !(1..=2).contains(&bytes.len()) {
                        return Err(BusError::LiveUnavailable);
                    }
                    for size in bytes {
                        self.record(Channel::Live, Some(size));
                    }
                    PublishOutcome::Published
                }
                _ => {
                    self.record(Channel::Live, None);
                    return Err(BusError::LiveUnavailable);
                }
            };
            if let Some(base) = &mut next {
                base.published = outcome == PublishOutcome::Published;
                if first_tool.is_some() { base.evidence = Some(normalized); }
            }
            *preview = next;
            Ok(Some(outcome))
        })
    }

    fn try_publish_step<'a>(
        &'a self, target: Target<'a>, binding: &'a LiveBinding, run_id: &'a str, step: u64,
        preview: &'a crate::message_bus::ConfirmedPreview, docs: &'a anywhere_engine_store::store::observe::docs::DocsBatch,
    ) -> BusFuture<'a, bool> {
        Box::pin(self.publish_ready_preview(target, binding, run_id, Some(step), preview, Some(docs)))
    }

    fn try_finish_preview<'a>(
        &'a self, target: Target<'a>, binding: &'a LiveBinding, run_id: &'a str,
        preview: &'a crate::message_bus::ConfirmedPreview,
        docs: Option<&'a anywhere_engine_store::store::observe::docs::DocsBatch>,
    ) -> BusFuture<'a, bool> {
        Box::pin(self.publish_ready_preview(target, binding, run_id, None, preview, docs))
    }

    fn try_capture_step<'a>(
        &'a self, target: Target<'a>, binding: &'a LiveBinding, run_id: &'a str, step: u64,
        preview: Option<crate::message_bus::ConfirmedPreview>,
    ) -> BusFuture<'a, Option<crate::message_bus::StepCapture<'a>>> {
        Box::pin(async move { self.capture_step(target, binding, run_id, step, preview).await.map(Some) })
    }

    fn has_watch<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, bool> {
        Box::pin(async move {
            self.ensure_open()?;
            let keys = Keys::new(&self.0.scope, target)?;
            let reply = self.execute(keys.request("has_watch")).await?;
            match reply.as_slice() {
                [status] if status == "watched" => Ok(true),
                [status] if status == "unwatched" => Ok(false),
                _ => Err(BusError::Unavailable),
            }
        })
    }

    fn live_scan_boundary(&self) -> BusFuture<'_, Option<LiveScanKey>> {
        Box::pin(self.scan_boundary())
    }

    fn live_scan_page<'a>(
        &'a self,
        after: Option<&'a LiveScanKey>,
        until: &'a LiveScanKey,
        limit: usize,
    ) -> BusFuture<'a, Vec<LiveRunCandidate>> {
        Box::pin(self.scan_page(after, until, limit))
    }

    fn capture_live_retirement<'a>(
        &'a self,
        target: Target<'a>,
        run_id: &'a str,
    ) -> BusFuture<'a, Option<LiveRetirementFence>> {
        Box::pin(self.capture_retirement(target, run_id))
    }

    fn retire_terminal_live<'a>(
        &'a self,
        fence: &'a LiveRetirementFence,
        cue: RetirementCue,
    ) -> BusFuture<'a, LiveRetirementOutcome> {
        Box::pin(self.retire_terminal(fence, cue))
    }

    fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>> {
        Box::pin(self.open_hint_reader())
    }

    fn publish_hint(&self, hint: Hint) -> BusFuture<'_, PublishOutcome> {
        Box::pin(self.send_hint(hint))
    }

    fn ready(&self) -> BusFuture<'_, bool> {
        Box::pin(async move { Ok(self.health().await) })
    }

    fn close(&self) {
        self.0.connection.close();
    }
}

#[derive(Clone, Copy)]
enum Channel {
    Docs,
    Live,
    Hints,
}

// Raw transport fields only. Decode one event at a time; authorization and
// cursor acknowledgement remain per delivery in the stream consumer.
struct ReadPage {
    after: Cursor,
    fields: std::vec::IntoIter<String>,
    at_tail: bool,
}

struct RedisReader {
    prefetched: Option<ReadPage>,
    lease: Lease,
    seen_refresh: String,
    renew_at: Instant,
    read_needed: bool,
    last_idle_position: Option<Cursor>,
    next_tail_read: Instant,
    fallback_at: Instant,
    wake: Option<hints::TargetWake>,
    stopping: watch::Receiver<bool>,
}

impl RedisReader {
    /// Test-only: make the next acknowledgement reach the renewal script without waiting
    /// for the lease interval to elapse on the clock.
    #[cfg(test)]
    pub(super) fn due_for_renewal(&mut self) {
        self.renew_at = Instant::now();
    }

    async fn renew(&mut self) -> Result<bool, BusError> {
        let started = Instant::now();
        if started < self.renew_at {
            return Ok(true);
        }
        self.prefetched = None;
        let mut command = self.lease.request("renew");
        command.arg(self.lease.bus.ttl());
        let reply = self.lease.bus.execute_in(Lane::Lease, command).await?;
        match reply.as_slice() {
            [status] if status == "renewed" => {
                self.renew_at = started + self.lease.bus.renew_interval();
                Ok(true)
            }
            [status] if status == "expired" => Ok(false),
            _ => Err(BusError::Unavailable),
        }
    }

    async fn read(&mut self, after: &Cursor) -> Result<ObservationRead, BusError> {
        if self.lease.permit.is_none() || *self.stopping.borrow() {
            return Ok(ObservationRead::Closed);
        }
        let Some(position) = RedisPosition::parse(after) else {
            return Ok(ObservationRead::RetentionLost);
        };
        let mut fallback = false;
        loop {
            let renewal_due = Instant::now() >= self.renew_at;
            if let Some(page) = self.prefetched.take() && &page.after == after {
                if renewal_due && !self.renew().await? {
                    return Ok(ObservationRead::Closed);
                }
                return self.take_page(page.fields, page.at_tail);
            }
            let needs_read = self.read_needed || self.last_idle_position.as_ref() != Some(after);
            if needs_read {
                self.read_needed = true;
                // Record the wake before waiting. A cancelled next() can be
                // retried without another notification or cursor advance.
                let until = self.next_tail_read.min(self.renew_at).min(self.fallback_at);
                if self.last_idle_position.as_ref() == Some(after) && Instant::now() < until {
                    tokio::select! {
                        biased;
                        _ = hints::closed(&mut self.stopping) => return Ok(ObservationRead::Closed),
                        _ = sleep_until(until) => continue,
                    }
                }
                self.wake.as_mut().expect("open observation lease").receiver.borrow_and_update();
                match self.read_once(&position, renewal_due).await? {
                    ObservationRead::Idle => {
                        self.read_needed = false;
                        self.last_idle_position = Some(after.clone());
                        self.fallback_at = Instant::now() + FALLBACK_READ_INTERVAL;
                        if fallback {
                            return Ok(ObservationRead::Idle);
                        }
                    }
                    event => return Ok(event),
                }
            } else if renewal_due && !self.renew().await? {
                return Ok(ObservationRead::Closed);
            }
            let wake = &mut self.wake.as_mut().expect("open observation lease").receiver;
            tokio::select! {
                biased;
                _ = hints::closed(&mut self.stopping) => return Ok(ObservationRead::Closed),
                _ = sleep_until(self.renew_at) => {},
                wake = wake.changed() => {
                    wake.map_err(|_| BusError::Unavailable)?;
                    self.read_needed = true;
                },
                _ = sleep_until(self.fallback_at) => {
                    fallback = true;
                    self.read_needed = true;
                },
            }
        }
    }

    async fn read_once(&mut self, position: &RedisPosition, renew: bool) -> Result<ObservationRead, BusError> {
        let started = Instant::now();
        let (id, nonce) = position.redis_args();
        let mut command = self.lease.request("read");
        command.arg(id).arg(nonce).arg(READ_BATCH).arg(&self.seen_refresh).arg(READ_PAGE_BYTES);
        if renew {
            command.arg(self.lease.bus.ttl());
        } else {
            command.arg("");
        }
        let reply = tokio::select! {
            biased;
            _ = hints::closed(&mut self.stopping) => return Ok(ObservationRead::Closed),
            reply = self.lease.bus.execute_in(Lane::Read, command) => reply?,
        };
        if renew && !reply.first().is_some_and(|tag| tag == "expired" || tag == "unavailable") {
            self.renew_at = started + self.lease.bus.renew_interval();
        }
        if reply.first().is_some_and(|tag| tag == "page") {
            let mut fields = reply.into_iter();
            fields.next();
            let at_tail = fields.as_slice().first().is_some_and(|tag| tag == "at_tail");
            if at_tail { fields.next(); }
            if fields.len() < 10 || fields.len() > READ_BATCH * 5 || fields.len() % 5 != 0
                || fields.as_slice().iter().map(String::len).sum::<usize>() > READ_PAGE_BYTES
            {
                return Err(BusError::Unavailable);
            }
            return self.take_page(fields, at_tail);
        }
        let (at_tail, fields) = match reply.as_slice() {
            [tag, rest @ ..] if tag == "at_tail" => (true, rest),
            fields => (false, fields),
        };
        self.decode_read(fields, at_tail)
    }

    fn take_page(
        &mut self, mut fields: std::vec::IntoIter<String>, at_tail: bool,
    ) -> Result<ObservationRead, BusError> {
        let event = self.decode_read(&fields.as_slice()[..5], at_tail && fields.len() == 5)?;
        if let ObservationRead::Event { cursor, .. } = &event && fields.len() > 5 {
            fields.nth(4);
            self.prefetched = Some(ReadPage { after: cursor.clone(), fields, at_tail });
        }
        Ok(event)
    }

    fn decode_read(&mut self, fields: &[String], at_tail: bool) -> Result<ObservationRead, BusError> {
        let result = match fields {
            [status] if status == "expired" => Ok(ObservationRead::Closed),
            [status] if status == "cursor_expired" => Ok(ObservationRead::RetentionLost),
            [status] if status == "idle" => Ok(ObservationRead::Idle),
            [status, refresh] if status == "check_store" => {
                self.seen_refresh.clone_from(refresh);
                Ok(ObservationRead::CheckStore)
            }
            [status, id, nonce, version] if status == "docs" => {
                let revision = version
                    .parse::<i64>()
                    .ok()
                    .and_then(docs_revision)
                    .ok_or(BusError::Unavailable)?;
                Ok(ObservationRead::Event {
                    cursor: RedisPosition::cursor(id, nonce)?,
                    event: ObservationRecord::Docs { revision },
                })
            }
            [status, id, nonce, version, payload] if status == "docs_batch" => {
                let revision = version
                    .parse::<i64>()
                    .ok()
                    .and_then(docs_revision)
                    .ok_or(BusError::Unavailable)?;
                // A bad payload leaves an ordered, versioned cue for SQL recovery.
                let event = match docs::decode_batch(revision, payload) {
                    Some(batch) => ObservationRecord::DocsBatch(Arc::new(batch)),
                    None => ObservationRecord::Docs { revision },
                };
                Ok(ObservationRead::Event {
                    cursor: RedisPosition::cursor(id, nonce)?,
                    event,
                })
            }
            [status, id, nonce, version, payload] if status == "process_directory" => {
                let revision = version.parse::<i64>().ok().and_then(docs_revision)
                    .ok_or(BusError::Unavailable)?;
                // Deserialize the public flat fields from a JSON value so the
                // arbitrary-precision number tokens reach the typed fields.
                // A bad body still leaves a cue for the authorized SQL reader.
                let event = serde_json::from_str(payload).ok()
                    .and_then(|value| serde_json::from_value::<ProcessDirectoryBatch>(value).ok())
                    .filter(|batch| batch.revision == revision)
                    .map_or(ObservationRecord::Docs { revision }, ObservationRecord::ProcessDirectory);
                Ok(ObservationRead::Event {
                    cursor: RedisPosition::cursor(id, nonce)?,
                    event,
                })
            }
            [status, id, nonce, version, payload] if status == "live" => {
                let live = progress::decode_live_event(version, payload)?;
                Ok(ObservationRead::Event {
                    cursor: RedisPosition::cursor(id, nonce)?,
                    event: ObservationRecord::Live(live),
                })
            }
            _ => Err(BusError::Unavailable),
        }?;
        if at_tail && let ObservationRead::Event { cursor, .. } = &result {
            // The wake receiver was marked seen before the script ran. Any
            // concurrent publication stays pending. Only this exact cursor may
            // wait for a wake, and a lost notification still gets a timed read.
            self.note_tail(cursor);
        }
        Ok(result)
    }

    fn note_tail(&mut self, cursor: &Cursor) {
        self.read_needed = false;
        self.last_idle_position = Some(cursor.clone());
        self.next_tail_read = Instant::now() + TAIL_READ_INTERVAL;
        self.fallback_at = Instant::now() + FALLBACK_READ_INTERVAL;
    }
}

impl ObservationReader for RedisReader {
    fn next<'a>(&'a mut self, after: &'a Cursor) -> BusFuture<'a, ObservationRead> {
        Box::pin(self.read(after))
    }

    #[cfg(test)]
    fn due_for_renewal(&mut self) {
        RedisReader::due_for_renewal(self)
    }

    fn visit_buffered_live(&mut self, after: &Cursor, accept: &mut dyn FnMut(&Cursor, live::LiveEvent) -> bool) {
        // W59: each way this visit can offer no record is counted under its own
        // name, so a reader can tell an idle page from a page of docs, a lease
        // that is due for renewal, a page that belongs to another position, or
        // a record that failed to decode. The stream's callback may still
        // decline a record that is offered; that refusal is the stream's and is
        // counted there. Without the trace feature `refused!` is empty and so
        // is everything written inside it.
        if self.lease.permit.is_none() || *self.stopping.borrow() || Instant::now() >= self.renew_at {
            refused!(PairRefusal::LeasePermitOrRenew);
            return;
        }
        let Some(page) = self.prefetched.as_mut().filter(|page| &page.after == after) else {
            refused!(if self.prefetched.is_some() {
                PairRefusal::PageMismatch
            } else {
                PairRefusal::NoPage
            });
            return;
        };
        let [kind, id, nonce, version, payload, ..] = page.fields.as_slice() else { return };
        if kind != "live" {
            refused!(match kind.as_str() {
                "docs_batch" => PairRefusal::PageHeadDocsBatch,
                "process_directory" => PairRefusal::PageHeadProcessDirectory,
                // A plain `docs` revision cue is not a live record either.
                _ => PairRefusal::PageHeadOther,
            });
            return;
        }
        // Errors stay in the page. The ordinary read reports them after
        // the valid prefix has reached the transport.
        let Ok(cursor) = RedisPosition::cursor(id, nonce) else {
            refused!(PairRefusal::DecodeFailed);
            return;
        };
        let Ok(event) = progress::decode_live_event(version, payload) else {
            refused!(PairRefusal::DecodeFailed);
            return;
        };
        if !accept(&cursor, event) {
            return;
        }
        page.fields.nth(4);
        if page.fields.len() == 0 {
            let at_tail = page.at_tail;
            self.prefetched = None;
            if at_tail {
                self.note_tail(&cursor);
            }
        } else {
            page.after = cursor;
        }
    }

    fn ack<'a>(&'a mut self, _after: &'a Cursor) -> BusFuture<'a, ()> {
        Box::pin(async move {
            if self.lease.permit.is_none() || *self.stopping.borrow() || !self.renew().await? {
                return Err(BusError::Unavailable);
            }
            Ok(())
        })
    }

    /// Capture the stream's current tail under this reader's existing lease. The script
    /// refuses an unknown lease, so an expired reader never resurrects itself; it must
    /// register a new lease. No caller-supplied position is involved, which keeps the
    /// record nonce a server-only fact, and no second observer slot is taken.
    fn reanchor<'a>(&'a mut self) -> BusFuture<'a, Option<Cursor>> {
        Box::pin(async move {
            if self.lease.permit.is_none() || *self.stopping.borrow() {
                return Ok(None);
            }
            self.prefetched = None;
            let mut command = self.lease.request("reanchor");
            command.arg(self.lease.bus.ttl()).arg(MAX_OBSERVERS).arg(nonce());
            let reply = tokio::select! {
                biased;
                _ = hints::closed(&mut self.stopping) => return Ok(None),
                reply = self.lease.bus.execute_in(Lane::Lease, command) => match reply {
                    Ok(reply) => reply,
                    Err(_) => return Ok(None),
                },
            };
            let started = Instant::now();
            let cursor = match reply.as_slice() {
                [status, id, nonce, refresh] if status == "snapshot" => {
                    let Some(cursor) = RedisPosition::cursor(id, nonce).ok() else {
                        return Ok(None);
                    };
                    self.seen_refresh.clone_from(refresh);
                    cursor
                }
                _ => return Ok(None),
            };
            self.renew_at = started + self.lease.bus.renew_interval();
            self.read_needed = true;
            Ok(Some(cursor))
        })
    }

    fn close(&mut self) -> BusFuture<'_, ()> {
        Box::pin(async move {
            if self.lease.permit.is_none() {
                return Ok(());
            }
            self.prefetched = None;
            let reply = self
                .lease
                .bus
                .execute_in(Lane::Lease, self.lease.request("release"))
                .await;
            self.wake.take();
            self.lease.permit.take();
            match reply?.as_slice() {
                [status] if status == "released" => Ok(()),
                _ => Err(BusError::Unavailable),
            }
        })
    }
}

struct Lease {
    bus: RedisObservation,
    keys: Keys,
    id: String,
    permit: Option<OwnedSemaphorePermit>,
}

impl Lease {
    fn request(&self, action: &str) -> ScriptInvocation<'static> {
        let mut command = match action {
            "subscribe" | "reanchor" | "read" | "renew" | "release" =>
                self.keys.request_with_lease(action, &self.id),
            _ => self.keys.request(action),
        };
        command.arg(&self.id);
        command
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let command = self.request("release");
            let bus = self.bus.clone();
            handle.spawn(async move {
                // Keep the local slot occupied until the bounded release finishes.
                let _permit = permit;
                let _ = bus.execute_in(Lane::Lease, command).await;
            });
        }
        // If release cannot reach Redis, the lease expires on the Redis clock.
    }
}

fn nonce() -> String {
    format!("{:032x}", rand::random::<u128>())
}

fn docs_revision(value: i64) -> Option<i64> {
    (0..=MAX_DOCS_REVISION).contains(&value).then_some(value)
}

#[cfg(test)]
pub(crate) mod tests;
