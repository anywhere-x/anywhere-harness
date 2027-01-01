//! MB-05/08: the in-process MessageBus for single deployment.

mod cleanup;

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    future::ready,
    sync::{Arc, Mutex},
};

use tokio::sync::{broadcast, watch};

use crate::message_bus::{
    BusError, BusFuture, Cursor, HINT_CAPACITY, Hint, HintReader, LiveBinding, LiveChallenge,
    LiveEvent, LiveMutation, LiveRetirementFence, LiveRetirementOutcome, LiveRunCandidate,
    LiveScanKey, LiveSnapshot, MAX_OBSERVERS, MessageBus, ObservationEvent, ObservationRead,
    ObservationReader, ObservationRecord, ObservationSubscription, PublishOutcome,
    RETAINED_OBSERVATIONS, RetirementCue, Target,
    live::{self, LiveChange, LiveError, MAX_LIVE_DOCUMENT_BYTES},
};

const RETAINED_POSITIONS: usize = RETAINED_OBSERVATIONS;
const MAX_HINT_READERS: usize = 16;
const MAX_LIVE_TARGETS: usize = MAX_OBSERVERS + 128;
const MAX_LOCAL_LIVE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct LocalObservation {
    instance: u128,
    state: Arc<Mutex<State>>,
}

struct State {
    next_identity: u64,
    subscriptions: usize,
    sessions: HashMap<String, HashMap<String, HashMap<String, Pipe>>>,
    live: HashMap<(String, String, String), LiveState>,
    live_directory: cleanup::LiveDirectory,
    live_bytes: usize,
    hints: Option<broadcast::Sender<Hint>>,
}

struct LiveState {
    binding: LiveBinding,
    snapshot: LiveSnapshot,
    item_bytes: usize,
    run_keys: HashMap<String, u64>,
}

impl LiveState {
    fn bytes(&self) -> usize {
        if self.snapshot.items.is_empty() { 0 } else {
            live::document_bytes(self.snapshot.rev, self.snapshot.items.len(), self.item_bytes)
        }
    }
}

struct Pipe {
    generation: u64,
    subscribers: usize,
    tail: u64,
    history: VecDeque<(Option<ObservationRecord>, usize)>,
    bytes: usize,
    last_docs: Option<i64>,
    changed: watch::Sender<u64>,
}

impl LocalObservation {
    pub(crate) fn new() -> Self {
        let (hints, _) = broadcast::channel(HINT_CAPACITY);
        Self {
            instance: rand::random(),
            state: Arc::new(Mutex::new(State {
                next_identity: 0,
                subscriptions: 0,
                sessions: HashMap::new(),
                live: HashMap::new(),
                live_directory: cleanup::LiveDirectory::default(),
                live_bytes: 0,
                hints: Some(hints),
            })),
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.state.lock().is_ok_and(|state| state.hints.is_some())
    }

    pub(crate) fn close(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.hints = None;
            state.sessions.clear();
            state.live.clear();
            state.live_directory = cleanup::LiveDirectory::default();
            state.live_bytes = 0;
        }
    }

    /// An unwatched target has no pipeline and costs no allocations or projection reads.
    pub(crate) fn committed(
        &self,
        target: Target<'_>,
        version: i64,
    ) -> PublishOutcome {
        let Ok(mut state) = self.state.lock() else {
            return PublishOutcome::Dropped;
        };
        if state.hints.is_none() {
            return PublishOutcome::Dropped;
        }
        state.publish_docs(target, version)
    }

    /// Request a Store check without allocating a pipeline position or a document payload.
    pub(crate) fn changed_without_revision(
        &self,
        target: Target<'_>,
    ) -> PublishOutcome {
        let Ok(state) = self.state.lock() else {
            return PublishOutcome::Dropped;
        };
        if state.hints.is_none() {
            return PublishOutcome::Dropped;
        }
        let Some(pipe) = state
            .sessions
            .get(target.product_id)
            .and_then(|sessions| sessions.get(target.session_id))
            .and_then(|agents| agents.get(target.agent_id))
        else {
            return PublishOutcome::Skipped;
        };
        pipe.changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        PublishOutcome::Published
    }

    fn with_open<T>(
        &self,
        f: impl FnOnce(&mut State) -> Result<T, BusError>,
    ) -> Result<T, BusError> {
        let mut state = self.state.lock().map_err(|_| BusError::Unavailable)?;
        if state.hints.is_none() {
            return Err(BusError::Unavailable);
        }
        f(&mut state)
    }

    fn subscribe_local(
        &self,
        target: Target<'_>,
    ) -> Result<Subscription, BusError> {
        let mut state = self.state.lock().map_err(|_| BusError::Unavailable)?;
        if state.hints.is_none() {
            return Err(BusError::Unavailable);
        }
        if state.subscriptions == MAX_OBSERVERS {
            return Err(BusError::AtCapacity);
        }
        let identity = state
            .next_identity
            .checked_add(1)
            .ok_or(BusError::AtCapacity)?;
        state.next_identity = identity;
        state.subscriptions += 1;
        let pipe = state
            .sessions
            .entry(target.product_id.to_owned())
            .or_default()
            .entry(target.session_id.to_owned())
            .or_default()
            .entry(target.agent_id.to_owned())
            .or_insert_with(|| Pipe::new(identity));
        pipe.subscribers += 1;
        let tail = Position {
            instance: self.instance,
            generation: pipe.generation,
            index: pipe.tail,
        };
        Ok(Subscription {
            bus: self.clone(),
            product_id: target.product_id.to_owned(),
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            start: tail,
            seen_unversioned: *pipe.changed.borrow(),
            changed: pipe.changed.subscribe(),
        })
    }
}

impl MessageBus for LocalObservation {
    fn subscribe<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, ObservationSubscription> {
        let subscription = self.subscribe_local(target);
        Box::pin(ready(subscription.map(|subscription| {
            ObservationSubscription {
                start: subscription.start.cursor(),
                reader: Box::new(subscription),
            }
        })))
    }

    fn observation_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveSnapshot> {
        Box::pin(ready(self.with_open(|state| {
            Ok(state
                .live
                .get(&scope_key(target))
                .map(|entry| entry.snapshot.clone())
                .unwrap_or_default())
        })))
    }

    fn preview_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, (LiveSnapshot, Option<String>)> {
        Box::pin(ready(self.with_open(|state| {
            Ok(state.live.get(&scope_key(target)).map(|entry| (
                entry.snapshot.clone(),
                Some(format!("l{}.{}", entry.binding.incarnation, entry.snapshot.rev)),
            )).unwrap_or_default())
        })))
    }

    fn stop_snapshot<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, Option<(LiveBinding, LiveSnapshot)>> {
        Box::pin(ready(self.with_open(|state| {
            Ok(state
                .live
                .get(&scope_key(target))
                .filter(|entry| !entry.binding.owner.is_empty() && !entry.snapshot.items.is_empty())
                .map(|entry| (entry.binding.clone(), entry.snapshot.clone())))
        })))
    }

    fn prepare_live<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveChallenge> {
        Box::pin(ready(self.with_open(|state| {
            let key = scope_key(target);
            if let Some(entry) = state.live.get(&key) {
                return Ok(entry.binding.challenge());
            }
            if state.live.len() >= MAX_LIVE_TARGETS {
                let reusable = state
                    .live
                    .iter()
                    .find(|((product, session, agent), entry)| {
                        entry.snapshot.items.is_empty()
                            && state
                                .sessions
                                .get(product)
                                .and_then(|sessions| sessions.get(session))
                                .is_none_or(|agents| !agents.contains_key(agent))
                    })
                    .map(|(key, _)| key.clone());
                let reusable = reusable.ok_or(BusError::AtCapacity)?;
                if let Some(entry) = state.live.remove(&reusable) {
                    state.live_bytes -= entry.bytes();
                }
            }
            let binding = LiveBinding {
                incarnation: nonce(),
                version: nonce(),
                owner: String::new(),
            };
            let challenge = LiveChallenge { created_empty: true, ..binding.challenge() };
            state.live.insert(
                key,
                LiveState {
                    binding,
                    snapshot: LiveSnapshot::default(),
                    item_bytes: 0,
                    run_keys: HashMap::new(),
                },
            );
            Ok(challenge)
        })))
    }

    fn activate_live<'a>(
        &'a self,
        target: Target<'a>,
        challenge: &'a LiveChallenge,
        owner: &'a str,
    ) -> BusFuture<'a, LiveBinding> {
        Box::pin(ready(self.with_open(|state| {
            if owner.is_empty() || owner.len() > 512 {
                return Err(BusError::LiveUnavailable);
            }
            let entry = state
                .live
                .get_mut(&scope_key(target))
                .ok_or(BusError::LiveUnavailable)?;
            if !entry.binding.matches(challenge)
                || (challenge.created_empty && (!entry.binding.owner.is_empty() || !entry.snapshot.items.is_empty()))
            {
                return Err(BusError::LiveUnavailable);
            }
            let previous_bytes = entry.bytes();
            let event = live::reset(&mut entry.snapshot).map_err(live_error)?;
            for (_, key) in entry.run_keys.drain() {
                state.live_directory.remove(key);
            }
            state.live_bytes -= previous_bytes;
            entry.item_bytes = 0;
            entry.binding.version = nonce();
            entry.binding.owner = owner.to_owned();
            let binding = entry.binding.clone();
            state.publish_live_record(target, event);
            Ok(binding)
        })))
    }

    #[cfg(test)]
    fn live_binding<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, Option<LiveBinding>> {
        Box::pin(ready(self.with_open(|state| {
            Ok(state
                .live
                .get(&scope_key(target))
                .filter(|entry| !entry.binding.owner.is_empty())
                .map(|entry| entry.binding.clone()))
        })))
    }

    fn publish_observation<'a>(
        &'a self,
        target: Target<'a>,
        event: ObservationEvent,
    ) -> BusFuture<'a, PublishOutcome> {
        let outcome = match event {
            ObservationEvent::Docs { revision } => {
                Ok(self.committed(target, revision))
            }
            ObservationEvent::DocsBatch(batch) => self.with_open(|state| {
                let scope = batch.scope();
                if !target.matches_docs(scope) {
                    return Err(BusError::Unavailable);
                }
                let revision = batch.coverage().to_rev;
                let bytes = batch.encoded_len();
                Ok(if bytes <= MAX_LIVE_DOCUMENT_BYTES {
                    state.append_docs(target, revision, ObservationRecord::DocsBatch(batch), bytes)
                } else {
                    // Keep the same bounded retention window. The revision cue takes the
                    // existing SQL catch-up path when the batch exceeds this pipe's budget.
                    state.publish_docs(target, revision)
                })
            }),
            ObservationEvent::ProcessDirectory(batch) => {
                let bytes = serde_json::to_vec(batch.as_ref()).map(|wire| wire.len());
                match bytes {
                    Ok(bytes) if bytes <= MAX_LIVE_DOCUMENT_BYTES => self.with_open(|state| {
                        Ok(state.append_docs(target, batch.revision,
                            ObservationRecord::ProcessDirectory((*batch).clone()), bytes))
                    }),
                    _ => Ok(self.changed_without_revision(target)),
                }
            }
            ObservationEvent::Refresh => {
                Ok(self.changed_without_revision(target))
            }
            ObservationEvent::Live(mutation) => {
                self.with_open(|state| state.apply_live(target, mutation))
            }
        };
        Box::pin(ready(outcome))
    }

    fn has_watch<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, bool> {
        Box::pin(ready(self.with_open(|state| {
            Ok(state
                .sessions
                .get(target.product_id)
                .and_then(|sessions| sessions.get(target.session_id))
                .is_some_and(|agents| agents.contains_key(target.agent_id)))
        })))
    }

    fn live_scan_boundary(&self) -> BusFuture<'_, Option<LiveScanKey>> {
        Box::pin(ready(
            self.with_open(|state| Ok(state.live_directory.boundary())),
        ))
    }

    fn live_scan_page<'a>(
        &'a self,
        after: Option<&'a LiveScanKey>,
        until: &'a LiveScanKey,
        limit: usize,
    ) -> BusFuture<'a, Vec<LiveRunCandidate>> {
        Box::pin(ready(self.with_open(|state| {
            state.live_directory.page(after, until, limit)
        })))
    }

    fn capture_live_retirement<'a>(
        &'a self,
        target: Target<'a>,
        run_id: &'a str,
    ) -> BusFuture<'a, Option<LiveRetirementFence>> {
        Box::pin(ready(self.with_open(|state| {
            let Some(entry) = state.live.get(&scope_key(target)) else {
                return Ok(None);
            };
            if entry.binding.owner.is_empty() || !entry.run_keys.contains_key(run_id) {
                return Ok(None);
            }
            Ok(Some(LiveRetirementFence {
                product_id: target.product_id.to_owned(),
                session_id: target.session_id.to_owned(),
                agent_id: target.agent_id.to_owned(),
                run_id: run_id.to_owned(),
                binding: entry.binding.clone(),
                compare: entry.snapshot.rev.to_string(),
            }))
        })))
    }

    fn retire_terminal_live<'a>(
        &'a self,
        fence: &'a LiveRetirementFence,
        cue: RetirementCue,
    ) -> BusFuture<'a, LiveRetirementOutcome> {
        Box::pin(ready(
            self.with_open(|state| state.retire_terminal(fence, cue)),
        ))
    }

    fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>> {
        let reader = (|| {
            let state = self.state.lock().map_err(|_| BusError::Unavailable)?;
            let sender = state.hints.as_ref().ok_or(BusError::Unavailable)?;
            if sender.receiver_count() >= MAX_HINT_READERS {
                return Err(BusError::AtCapacity);
            }
            Ok(Box::new(LocalHints(sender.subscribe())) as Box<dyn HintReader>)
        })();
        Box::pin(ready(reader))
    }

    fn publish_hint(&self, hint: Hint) -> BusFuture<'_, PublishOutcome> {
        let result = (|| {
            let state = self.state.lock().map_err(|_| BusError::Unavailable)?;
            let sender = state.hints.as_ref().ok_or(BusError::Unavailable)?;
            Ok(if sender.send(hint).is_ok() {
                PublishOutcome::Published
            } else {
                PublishOutcome::Skipped
            })
        })();
        Box::pin(ready(result))
    }

    fn ready(&self) -> BusFuture<'_, bool> {
        Box::pin(ready(Ok(self.is_ready())))
    }

    fn close(&self) {
        LocalObservation::close(self);
    }
}

impl State {
    fn publish_docs(&mut self, target: Target<'_>, revision: i64) -> PublishOutcome {
        self.append_docs(target, revision, ObservationRecord::Docs { revision }, 0)
    }

    fn append_docs(
        &mut self,
        target: Target<'_>,
        revision: i64,
        record: ObservationRecord,
        bytes: usize,
    ) -> PublishOutcome {
        let Some(pipe) = self
            .sessions
            .get_mut(target.product_id)
            .and_then(|sessions| sessions.get_mut(target.session_id))
            .and_then(|agents| agents.get_mut(target.agent_id))
        else {
            return PublishOutcome::Skipped;
        };
        if revision < 0 || pipe.last_docs.is_some_and(|latest| revision <= latest) {
            return PublishOutcome::Skipped;
        }
        let result = pipe.append(record, bytes);
        if result == PublishOutcome::Published {
            pipe.last_docs = Some(revision);
        }
        result
    }

    fn retire_terminal(
        &mut self,
        fence: &LiveRetirementFence,
        cue: RetirementCue,
    ) -> Result<LiveRetirementOutcome, BusError> {
        let target = fence.target();
        let Some(entry) = self.live.get(&scope_key(target)) else {
            return Ok(LiveRetirementOutcome::Stale);
        };
        if entry.binding != fence.binding
            || entry.snapshot.rev.to_string() != fence.compare
            || !entry.run_keys.contains_key(&fence.run_id)
        {
            return Ok(LiveRetirementOutcome::Stale);
        }
        let (revision, operation) = match cue {
            RetirementCue::ModelCommitted {
                revision,
                through_step,
            } => {
                let identities = fence.model_items(&entry.snapshot, through_step);
                if identities.is_empty() {
                    return Ok(LiveRetirementOutcome::Stale);
                }
                (Some(revision), LiveChange::RetireItems { identities })
            }
            RetirementCue::Committed(revision) => (
                Some(revision),
                LiveChange::RetireRun {
                    run_id: fence.run_id.clone(),
                },
            ),
            RetirementCue::Archived => (
                None,
                LiveChange::RetireRun {
                    run_id: fence.run_id.clone(),
                },
            ),
        };
        // Keep the fence, docs cue, and mutation under the same in-memory lock.
        if let Some(revision) = revision {
            if revision < 0 || self.publish_docs(target, revision) == PublishOutcome::Dropped {
                return Err(BusError::LiveUnavailable);
            }
        }
        let mutation = LiveMutation {
            binding: fence.binding.clone(),
            run_id: fence.run_id.clone(),
            step: None,
            operation,
        };
        match self.apply_live(target, mutation)? {
            PublishOutcome::Published | PublishOutcome::Skipped => {
                Ok(LiveRetirementOutcome::Retired)
            }
            PublishOutcome::Dropped => Err(BusError::LiveUnavailable),
        }
    }

    fn apply_live(
        &mut self,
        target: Target<'_>,
        mutation: LiveMutation,
    ) -> Result<PublishOutcome, BusError> {
        let Some(entry) = self.live.get_mut(&scope_key(target)) else {
            return Ok(PublishOutcome::Skipped);
        };
        let terminal = matches!(&mutation.operation, LiveChange::RetireRun { .. });
        let permit = match &mutation.operation {
            LiveChange::McpPut { permit, .. } => Some(permit.clone()),
            _ => None,
        };
        let run_id = mutation.run_id.clone();
        let prepared = match live::prepare(
            &entry.snapshot.items, entry.snapshot.rev, entry.snapshot.items.len(),
            entry.item_bytes, &entry.binding, mutation,
        ) {
            Ok(Some(prepared)) => prepared,
            Ok(None) | Err(LiveError::StaleBinding) => return Ok(PublishOutcome::Skipped),
            Err(LiveError::AtCapacity) => return Err(BusError::AtCapacity),
            Err(LiveError::Invalid) => return Ok(PublishOutcome::Dropped),
        };
        let empty = prepared.item_count == 0;
        let bytes = if empty { 0 } else {
            live::document_bytes(prepared.event.rev, prepared.item_count, prepared.item_bytes)
        };
        let total = self.live_bytes - entry.bytes() + bytes;
        if total > MAX_LOCAL_LIVE_BYTES {
            return Err(BusError::AtCapacity);
        }
        if permit.is_some_and(|permit| !permit.try_admit()) {
            return Ok(PublishOutcome::Skipped);
        }
        let present = match &prepared.event.operation {
            live::LiveOperation::Remove { keys } => entry.snapshot.items.iter()
                .any(|(key, item)| item.run_id == run_id && !keys.contains(key)),
            _ => true,
        };
        if present && !entry.run_keys.contains_key(&run_id) {
            let key = self.live_directory.insert(target, &run_id)?;
            entry.run_keys.insert(run_id, key);
        } else if !present && let Some(key) = entry.run_keys.remove(&run_id) {
            self.live_directory.remove(key);
        }
        self.live_bytes = total;
        entry.item_bytes = prepared.item_bytes;
        let event_bytes = prepared.event_bytes;
        let event = prepared.commit(&mut entry.snapshot);
        // A no-op retirement cannot revoke a just-activated writer for another run.
        if terminal && empty {
            entry.binding.version = nonce();
            entry.binding.owner.clear();
        }
        Ok(self.publish_sized_live_record(target, event, event_bytes))
    }

    fn publish_live_record(
        &mut self,
        target: Target<'_>,
        event: Option<LiveEvent>,
    ) -> PublishOutcome {
        let Some(event) = event else {
            return PublishOutcome::Skipped;
        };
        let Ok(bytes) = live::encoded_size(&event) else {
            return PublishOutcome::Dropped;
        };
        self.publish_sized_live_record(target, event, bytes)
    }

    fn publish_sized_live_record(&mut self, target: Target<'_>, event: LiveEvent, bytes: usize) -> PublishOutcome {
        let Some(pipe) = self
            .sessions
            .get_mut(target.product_id)
            .and_then(|sessions| sessions.get_mut(target.session_id))
            .and_then(|agents| agents.get_mut(target.agent_id))
        else {
            return PublishOutcome::Skipped;
        };
        pipe.append(ObservationRecord::Live(event), bytes)
    }
}

fn scope_key(target: Target<'_>) -> (String, String, String) {
    (target.product_id.to_owned(), target.session_id.to_owned(), target.agent_id.to_owned())
}

fn nonce() -> String {
    format!("{:032x}", rand::random::<u128>())
}

fn live_error(error: LiveError) -> BusError {
    match error {
        LiveError::AtCapacity => BusError::AtCapacity,
        LiveError::Invalid | LiveError::StaleBinding => BusError::LiveUnavailable,
    }
}

struct LocalHints(broadcast::Receiver<Hint>);

impl HintReader for LocalHints {
    fn next(&mut self) -> BusFuture<'_, Option<Hint>> {
        Box::pin(async {
            loop {
                match self.0.recv().await {
                    Ok(hint) => return Ok(Some(hint)),
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return Ok(None),
                }
            }
        })
    }
}

impl Pipe {
    fn new(generation: u64) -> Self {
        let (changed, _) = watch::channel(0);
        Self {
            generation,
            subscribers: 0,
            tail: 0,
            history: VecDeque::from([(None, 0)]),
            bytes: 0,
            last_docs: None,
            changed,
        }
    }

    fn append(&mut self, event: ObservationRecord, bytes: usize) -> PublishOutcome {
        let Some(next) = self.tail.checked_add(1) else {
            return PublishOutcome::Dropped;
        };
        debug_assert!(bytes <= MAX_LIVE_DOCUMENT_BYTES);
        while self.history.len() >= RETAINED_POSITIONS
            || self.bytes + bytes > MAX_LIVE_DOCUMENT_BYTES
        {
            let (_, discarded_bytes) = self
                .history
                .pop_front()
                .expect("bounded record fits empty history");
            self.bytes -= discarded_bytes;
        }
        self.history.push_back((Some(event), bytes));
        self.bytes += bytes;
        self.tail = next;
        self.changed.send_modify(|_| {});
        PublishOutcome::Published
    }

    fn retains(&self, instance: u128, position: Position) -> bool {
        position.instance == instance
            && position.generation == self.generation
            && self
                .tail
                .checked_sub(position.index)
                .is_some_and(|offset| offset < self.history.len() as u64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Position {
    instance: u128,
    generation: u64,
    index: u64,
}

impl Position {
    fn cursor(self) -> Cursor {
        Cursor::new(&self.to_string()).expect("local cursor is printable and bounded")
    }

    fn parse(value: &str) -> Option<Self> {
        let (instance, rest) = value.strip_prefix('l')?.split_once('.')?;
        let (generation, index) = rest.split_once('.')?;
        let canonical_hex = |part: &str, width| {
            part.len() == width
                && part
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        };
        if !canonical_hex(instance, 32)
            || !canonical_hex(generation, 16)
            || !canonical_hex(index, 16)
        {
            return None;
        }
        Some(Self {
            instance: u128::from_str_radix(instance, 16).ok()?,
            generation: u64::from_str_radix(generation, 16).ok()?,
            index: u64::from_str_radix(index, 16).ok()?,
        })
    }
}

impl fmt::Display for Position {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "l{:032x}.{:016x}.{:016x}",
            self.instance, self.generation, self.index
        )
    }
}

enum After {
    Idle,
    Event {
        position: Position,
        event: ObservationRecord,
    },
    Lagged,
    Closed,
}

struct Subscription {
    bus: LocalObservation,
    product_id: String,
    session_id: String,
    agent_id: String,
    start: Position,
    seen_unversioned: u64,
    changed: watch::Receiver<u64>,
}

impl Subscription {
    /// Validate retention and take the latest hint under one lock. A docs snapshot
    /// covers the entire interval after the reader's last safe Store revision.
    fn after(&self, position: Position) -> After {
        let Ok(state) = self.bus.state.lock() else {
            return After::Closed;
        };
        let Some(pipe) = state
            .sessions
            .get(&self.product_id)
            .and_then(|sessions| sessions.get(&self.session_id))
            .and_then(|agents| agents.get(&self.agent_id))
        else {
            return After::Closed;
        };
        if !pipe.retains(self.bus.instance, position) {
            return After::Lagged;
        }
        let remaining = (pipe.tail - position.index) as usize;
        let mut items = pipe.history.iter().skip(pipe.history.len() - remaining);
        let Some((Some(first), _)) = items.next() else {
            return After::Idle;
        };
        let mut event = first;
        let mut index = position.index + 1;
        if matches!(first, ObservationRecord::Docs { .. }) {
            for (record, _) in items {
                let Some(next @ ObservationRecord::Docs { .. }) = record else {
                    break;
                };
                index += 1;
                event = next;
            }
        }
        After::Event {
            position: Position { index, ..position },
            event: event.clone(),
        }
    }

    fn take_unversioned_change(&mut self) -> bool {
        let generation = *self.changed.borrow();
        // Leave the watch wake armed in case a commit arrives after `after` checked the pipe.
        std::mem::replace(&mut self.seen_unversioned, generation) != generation
    }
}

impl ObservationReader for Subscription {
    fn next<'a>(&'a mut self, after: &'a Cursor) -> BusFuture<'a, ObservationRead> {
        Box::pin(async move {
            let Some(position) = Position::parse(after.as_str()) else {
                return Ok(ObservationRead::RetentionLost);
            };
            loop {
                match self.after(position) {
                    After::Event { position, event } => {
                        return Ok(ObservationRead::Event {
                            cursor: position.cursor(),
                            event,
                        });
                    }
                    After::Lagged => return Ok(ObservationRead::RetentionLost),
                    After::Closed => return Ok(ObservationRead::Closed),
                    After::Idle if self.take_unversioned_change() => {
                        return Ok(ObservationRead::CheckStore);
                    }
                    After::Idle => {}
                }
                if self.changed.changed().await.is_err() {
                    return Ok(ObservationRead::Closed);
                }
            }
        })
    }

    /// Move this same subscription to the pipe's current tail. The tail and the unversioned
    /// hint generation are read under one lock, so a commit landing between the two cannot be
    /// lost. The pipe was already identified by this subscription, and its slot is retained:
    /// the reader count is unchanged, so this succeeds at the observer cap.
    fn reanchor<'a>(&'a mut self) -> BusFuture<'a, Option<Cursor>> {
        Box::pin(async move {
            let Ok(state) = self.bus.state.lock() else {
                return Ok(None);
            };
            let Some(pipe) = state
                .sessions
                .get(&self.product_id)
                .and_then(|sessions| sessions.get(&self.session_id))
                .and_then(|agents| agents.get(&self.agent_id))
            else {
                return Ok(None);
            };
            // A rebuilt pipe has another generation, and this reader's wake channel belongs
            // to the old one. It must subscribe anew rather than relocate blindly.
            if pipe.generation != self.start.generation {
                return Ok(None);
            }
            let tail = Position {
                instance: self.bus.instance,
                generation: pipe.generation,
                index: pipe.tail,
            };
            // The wake stays armed: a commit after this lock is released still notifies.
            self.seen_unversioned = *pipe.changed.borrow();
            self.start = tail;
            Ok(Some(tail.cursor()))
        })
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let Ok(mut state) = self.bus.state.lock() else {
            return;
        };
        state.subscriptions -= 1;
        if let Some(sessions) = state.sessions.get_mut(&self.product_id) {
            if let Some(agents) = sessions.get_mut(&self.session_id) {
                if let Some(pipe) = agents.get_mut(&self.agent_id) {
                    pipe.subscribers -= 1;
                    if pipe.subscribers == 0 {
                        agents.remove(&self.agent_id);
                    }
                }
                if agents.is_empty() {
                    sessions.remove(&self.session_id);
                }
            }
            if sessions.is_empty() {
                state.sessions.remove(&self.product_id);
            }
        }
    }
}

#[cfg(test)]
mod tests;
