//! BP-02/03/07/08/09/11. Recover observers from committed registrations.

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use anywhere_engine_store::store::{
    RunWriteGuard, StoreError,
    background_process::{
        BACKGROUND_PROCESS_PAGE, BackgroundProcess, BackgroundProcessIdentity,
        BackgroundProcessKey, BackgroundProcessObservation, BackgroundProcessOutcome,
        BackgroundProcessSettlement, BackgroundProcessStore, BackgroundProcessTerminal,
        BackgroundProcessTiming, BackgroundSettlementOutcome,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore, watch},
    task::JoinHandle,
    time::{Instant, sleep, timeout_at},
};

const SLOTS: usize = 512;
/// The slot bound the maintenance fixture asserts on. Reached from
/// `tests/background_process_maintenance.rs`, which compiles this file by path
/// into its own crate: `cfg(test)` keeps it out of the plain bin, and the unit
/// target never sees that caller, so the allow is what keeps it quiet here.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) const OBSERVER_SLOTS: usize = SLOTS;
const OBSERVATION: Duration = Duration::from_secs(30);
const RPC_BUDGET: Duration = Duration::from_secs(35);
const LIFETIME: Duration = Duration::from_secs(300);
const RETRY_START: Duration = Duration::from_millis(200);
const POLL_BYTES: u64 = 4096;
const SUMMARY_HALF: u64 = 4096;
const MAX_OFFSET: u64 = (1 << 53) - 1;

/// Executes one read-only request using current agent-scoped authority for the
/// registration's workspace and configured Device. Before sending a Log or
/// Wait, check `binding` against the newly authenticated route. Status with
/// the original pair can ask the same stable Device about an older Runtime.
pub(crate) trait ProcessDevice: Send + Sync + 'static {
    fn request(
        &self,
        registered: &BackgroundProcess,
        binding: Option<&AuthenticatedDevice>,
        request: ProcessRequest,
        slot: RpcSlot,
    ) -> impl Future<Output = Result<ProcessReceipt, ObservationUnavailable>> + Send;

    /// CF-29: the declared-secret values of the registration's configuration, opened so the
    /// bounded summary text can be redacted before it reaches the model. Default: none.
    fn declared_secrets(
        &self,
        _registered: &BackgroundProcess,
    ) -> impl Future<Output = Vec<zeroize::Zeroizing<String>>> + Send {
        async { Vec::new() }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProcessRequest {
    Status,
    Log { offset: u64, max_bytes: u64, wait_ms: u64 },
    Wait,
}

/// Local binding checks happen in the host. Only the network protocol adapter
/// receives the stable coordinate alongside the original Runtime.
#[derive(Clone, Copy)]
pub(crate) enum ProcessTransport { Local, Network }

impl ProcessTransport {
    pub(crate) fn pinned_params(self, id: &str, stable: &str, runtime: &str) -> Value {
        match self {
            Self::Local => json!({"process_id":id, "original_runtime_instance_id":runtime}),
            Self::Network => json!({"process_id":id, "original_device_id":stable, "original_runtime_instance_id":runtime}),
        }
    }
}

impl ProcessRequest {
    /// Original coordinates belong only in status params. The transport's
    /// authorization envelope always uses the current authenticated Runtime.
    pub(crate) fn wire(self, original: &BackgroundProcessIdentity, transport: ProcessTransport) -> (&'static str, Value) {
        let process_id = &original.key.process_id;
        match self {
            Self::Status => {
                let params = match (&original.stable_device_id, &original.runtime_instance_id) {
                    (Some(device), Some(runtime)) => transport.pinned_params(process_id, device, runtime),
                    _ => json!({"process_id": process_id}),
                };
                ("process.status", params)
            }
            Self::Log { offset, max_bytes, wait_ms } => (
                "process.log",
                json!({"process_id": process_id, "offset": offset, "max_bytes": max_bytes,
                    "wait_ms": wait_ms, "follow": false}),
            ),
            Self::Wait => ("process.wait", json!({"process_id": process_id})),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AuthenticatedDevice {
    /// Configured Device id resolved from the registered workspace.
    pub(crate) device_id: String,
    /// Actual protocol-authenticated response envelope coordinates.
    pub(crate) stable_device_id: String,
    pub(crate) runtime_instance_id: String,
}

pub(crate) struct ProcessReceipt {
    device: AuthenticatedDevice,
    fact: ProcessFact,
}

enum ProcessFact {
    Status { process_id: String, running: bool, next_offset: u64 },
    Log(LogChunk),
    Wait { process_id: String, exit_code: Option<i64>, terminated: bool, timing: BackgroundProcessTiming, log_path: String },
    RuntimeEnded(BackgroundProcessObservation),
    NotFound,
}

#[derive(Debug)]
struct LogChunk {
    process_id: String,
    base_offset: u64,
    next_offset: u64,
    bytes: Vec<u8>,
    exited: bool,
}

/// Transport failure, denied access, a mismatched Runtime and malformed facts
/// all leave the original registration eligible for another observation.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ObservationUnavailable;

impl ProcessReceipt {
    pub(crate) fn runtime_ended(
        device: AuthenticatedDevice,
        observed: BackgroundProcessObservation,
    ) -> Self {
        Self { device, fact: ProcessFact::RuntimeEnded(observed) }
    }

    /// The adapter calls this only for a verified successful protocol receipt, after
    /// validating operation, request identity and the receiving authority.
    pub(crate) fn completed(
        device: AuthenticatedDevice,
        request: ProcessRequest,
        result: Value,
    ) -> Result<Self, ObservationUnavailable> {
        let process_id = text(&result, "process_id")?.to_owned();
        let fact = match request {
            ProcessRequest::Status if result.get("reason").is_some() => {
                if result["reason"] != "runtime_ended" || result["wake"].as_bool() != Some(false) {
                    return Err(ObservationUnavailable);
                }
                ProcessFact::RuntimeEnded(BackgroundProcessObservation {
                    process_id,
                    stable_device_id: text(&result, "device_id")?.to_owned(),
                    runtime_instance_id: text(&result, "runtime_instance_id")?.to_owned(),
                })
            }
            ProcessRequest::Status => {
                let running = match result["state"].as_str() {
                    Some("running") => true,
                    Some("exited" | "stopped" | "lost") => false,
                    _ => return Err(ObservationUnavailable),
                };
                ProcessFact::Status { process_id, running, next_offset: offset(&result, "next_offset")? }
            }
            ProcessRequest::Log { offset: requested, max_bytes, .. } => {
                let base_offset = offset(&result, "base_offset")?;
                let next_offset = offset(&result, "next_offset")?;
                let start = requested.max(base_offset);
                if result["mode"] != "snapshot" || next_offset < start || next_offset - start > max_bytes {
                    return Err(ObservationUnavailable);
                }
                let encoded = result["data_b64"].as_str().ok_or(ObservationUnavailable)?;
                if encoded.len() as u64 > max_bytes.div_ceil(3) * 4 {
                    return Err(ObservationUnavailable);
                }
                let bytes = STANDARD.decode(encoded).map_err(|_| ObservationUnavailable)?;
                if bytes.len() as u64 != next_offset - start {
                    return Err(ObservationUnavailable);
                }
                ProcessFact::Log(LogChunk {
                    process_id, base_offset, next_offset, bytes,
                    exited: result["exited"].as_bool().ok_or(ObservationUnavailable)?,
                })
            }
            ProcessRequest::Wait => {
                let exit_code = match result.get("exit_code") {
                    Some(Value::Null) => None,
                    Some(value) => Some(value.as_i64().ok_or(ObservationUnavailable)?),
                    None => return Err(ObservationUnavailable),
                };
                let log_path = result["log_path"].as_str().filter(|path| {
                    path.len() <= 4096 && !path.chars().any(char::is_control)
                }).ok_or(ObservationUnavailable)?;
                ProcessFact::Wait {
                    process_id, exit_code, log_path: log_path.to_owned(),
                    terminated: result["terminated"].as_bool().ok_or(ObservationUnavailable)?,
                    timing: timing(&result)?,
                }
            }
        };
        Ok(Self { device, fact })
    }

    /// The adapter calls this only for an authenticated operation error. Only
    /// process-specific absence is terminal for the current Runtime.
    pub(crate) fn failed(
        device: AuthenticatedDevice,
        code: &str,
    ) -> Result<Self, ObservationUnavailable> {
        if code != "PROCESS_NOT_FOUND" {
            return Err(ObservationUnavailable);
        }
        Ok(Self {
            device,
            fact: ProcessFact::NotFound,
        })
    }
}

fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str, ObservationUnavailable> {
    value[key].as_str().filter(|text| valid_id(text)).ok_or(ObservationUnavailable)
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_control)
}

fn offset(value: &Value, key: &str) -> Result<u64, ObservationUnavailable> {
    value[key].as_u64().filter(|&offset| offset <= MAX_OFFSET).ok_or(ObservationUnavailable)
}

fn timing(value: &Value) -> Result<BackgroundProcessTiming, ObservationUnavailable> {
    let field = |key| match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_f64().filter(|n| n.is_finite() && *n >= 0.0)
            .map(Some).ok_or(ObservationUnavailable),
    };
    let started_at = field("started_at")?;
    let finished_at = field("finished_at")?;
    let duration_ms = field("duration_ms")?;
    if (finished_at.is_some() || duration_ms.is_some())
        && (started_at.is_none() || finished_at.is_none() || duration_ms.is_none())
    {
        return Err(ObservationUnavailable);
    }
    Ok(BackgroundProcessTiming { started_at, finished_at, duration_ms })
}

/// Store the slot in the native closure whenever the adapter starts blocking
/// work. Dropping its await does not release the slot while that work runs.
/// An async adapter holds the slot for the lifetime of its request future.
/// The permit is never read: it is held so the slot is released when the
/// adapter's work is dropped, which is the whole purpose of the type.
pub(crate) struct RpcSlot {
    _permit: OwnedSemaphorePermit,
}

impl RpcSlot {
    #[cfg(test)]
    pub(crate) fn fixture(permit: OwnedSemaphorePermit) -> Self {
        Self { _permit: permit }
    }

    /// Test-only: run blocking work under the slot the maintenance fixture holds.
    /// Reached from `tests/background_process_maintenance.rs` by path into its
    /// own crate, so the unit target has no caller to see (`OBSERVER_SLOTS`).
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) async fn run_native<T: Send + 'static>(
        self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, ObservationUnavailable> {
        tokio::task::spawn_blocking(move || {
            let _permit = self._permit;
            work()
        }).await.map_err(|_| ObservationUnavailable)
    }
}

type SettlementNotice = dyn Fn(&BackgroundProcessIdentity, BackgroundSettlementOutcome) + Send + Sync;

/// An advisory signal from a committed registration batch. One pending scan is enough.
#[derive(Clone, Default)]
pub(crate) struct BackgroundProcessWake(Arc<Notify>);

impl BackgroundProcessWake {
    pub(crate) fn trigger(&self) {
        self.0.notify_one();
    }

    /// Test fixture: a wake nobody pumps. Only the notify tests need it.
    #[cfg(test)]
    pub(crate) fn detached() -> Self {
        Self(Arc::new(Notify::new()))
    }
}

#[derive(Clone, Default)]
pub(crate) struct BackgroundProcessCancellation(Arc<Mutex<Vec<Observer>>>);

impl BackgroundProcessCancellation {
    /// Call with the exact registrations returned by a committed abandonment.
    pub(crate) fn cancel(&self, identities: &[BackgroundProcessIdentity]) {
        for observer in &*self.0.lock().unwrap() {
            if identities.contains(&observer.identity) {
                observer.stop.send_replace(true);
            }
        }
    }
}

/// Create one manager per Engine process so recovery and commit hints share
/// the same observer limit, RPC budget and cursor.
pub(crate) struct BackgroundProcesses<S, D>(Arc<Inner<S, D>>);

struct Inner<S, D> {
    store: S,
    device: D,
    notify: Box<SettlementNotice>,
    observers: BackgroundProcessCancellation,
    observer_finished: Notify,
    native: Arc<Semaphore>,
    slots: usize,
    closed: watch::Sender<bool>,
    cursor: AsyncMutex<Option<BackgroundProcessKey>>,
    wake: BackgroundProcessWake,
}

struct Observer {
    identity: BackgroundProcessIdentity,
    stop: watch::Sender<bool>,
}

impl<S, D> Clone for BackgroundProcesses<S, D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Observe {
    Started,
    AlreadyObserving,
    Unresolved,
    AtCapacity,
    Closed,
}

impl<S: BackgroundProcessStore + 'static, D: ProcessDevice> BackgroundProcesses<S, D> {
    pub(crate) fn new(
        store: S,
        device: D,
        notify: impl Fn(&BackgroundProcessIdentity, BackgroundSettlementOutcome) + Send + Sync + 'static,
    ) -> Self {
        Self::with_slots(store, device, notify, SLOTS)
    }

    /// Tests exercise the saturation behaviour itself — refused keys, fair
    /// resumption, slot holding — which a small bound proves exactly as well
    /// without hundreds of parked workers. The integration suite includes
    /// this file by path, so the gate is `anyhow`-free plain visibility.
    pub(crate) fn with_slots(
        store: S,
        device: D,
        notify: impl Fn(&BackgroundProcessIdentity, BackgroundSettlementOutcome) + Send + Sync + 'static,
        slots: usize,
    ) -> Self {
        assert!(slots > 0);
        Self(Arc::new(Inner {
            store,
            device,
            notify: Box::new(notify),
            observers: BackgroundProcessCancellation::default(),
            observer_finished: Notify::new(),
            native: Arc::new(Semaphore::new(slots)),
            slots,
            closed: watch::channel(false).0,
            cursor: AsyncMutex::new(None),
            wake: BackgroundProcessWake::default(),
        }))
    }

    pub(crate) fn wake(&self) -> BackgroundProcessWake {
        self.0.wake.clone()
    }

    pub(crate) fn cancellation(&self) -> BackgroundProcessCancellation {
        self.0.observers.clone()
    }

    /// `registered` comes from a committed Store read.
    pub(crate) fn observe(&self, registered: BackgroundProcess) -> Observe {
        let mut observers = self.0.observers.0.lock().unwrap();
        if *self.0.closed.borrow() {
            return Observe::Closed;
        }
        if registered.workspace_id.as_deref().is_none_or(|workspace| !valid_id(workspace)) {
            return Observe::Unresolved;
        }
        if observers.iter().any(|observer| observer.identity == registered.identity) {
            return Observe::AlreadyObserving;
        }
        if observers.len() >= self.0.slots || self.0.native.available_permits() == 0 {
            return Observe::AtCapacity;
        }
        let (stop, cancelled) = watch::channel(false);
        observers.push(Observer { identity: registered.identity.clone(), stop: stop.clone() });
        let active = Active { inner: self.0.clone(), stop };
        tokio::spawn(async move {
            let cancelled = Cancellation { local: cancelled, closed: active.inner.closed.subscribe() };
            active.inner.watch(registered, cancelled).await;
        });
        Observe::Started
    }

    pub(crate) fn close(&self) {
        // Serialize with admission so no observer can start after closure.
        let _observers = self.0.observers.0.lock().unwrap();
        self.0.closed.send_replace(true);
    }

    /// Wait for local observers after closing admission. Native work that is
    /// already in flight continues to own its slot until it actually returns.
    pub(crate) async fn drained(&self) {
        loop {
            let finished = self.0.observer_finished.notified();
            if self.0.observers.0.lock().unwrap().is_empty() {
                return;
            }
            finished.await;
        }
    }

    pub(crate) async fn recover_once(&self) -> Result<usize, StoreError> {
        let mut closed = self.0.closed.subscribe();
        let mut cursor = tokio::select! {
            biased;
            () = wait_signal(&mut closed) => return Ok(0),
            cursor = self.0.cursor.lock() => cursor,
        };
        let page = tokio::select! {
            biased;
            () = wait_signal(&mut closed) => return Ok(0),
            page = self.0.store.background_process_page(BACKGROUND_PROCESS_PAGE, cursor.as_ref()) => page?,
        };
        let mut started = 0;
        for registered in page.processes {
            let key = registered.identity.key.clone();
            match self.observe(registered) {
                Observe::AtCapacity | Observe::Closed => return Ok(started),
                Observe::Started => started += 1,
                Observe::AlreadyObserving | Observe::Unresolved => {}
            }
            // A candidate refused at capacity must remain the next candidate.
            *cursor = Some(key);
        }
        *cursor = page.next_cursor;
        Ok(started)
    }

    /// Scan immediately after recovery, then once per periodic or commit cue.
    pub(crate) fn start_patrol(
        &self,
        recovered: impl Future<Output = bool> + Send + 'static,
        interval: Duration,
        mut stopping: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let manager = self.clone();
        tokio::spawn(async move {
            let mut closed = manager.0.closed.subscribe();
            tokio::select! {
                biased;
                () = wait_signal(&mut stopping) => {},
                () = wait_signal(&mut closed) => {},
                () = async {
                    if !recovered.await {
                        return;
                    }
                    loop {
                        let _ = manager.recover_once().await;
                        tokio::select! {
                            () = manager.0.wake.0.notified() => {},
                            () = sleep(interval) => {},
                        }
                    }
                } => {},
            }
            manager.close();
            manager.drained().await;
        })
    }
}

struct Active<S, D> {
    inner: Arc<Inner<S, D>>,
    stop: watch::Sender<bool>,
}

impl<S, D> Drop for Active<S, D> {
    fn drop(&mut self) {
        self.inner.observers.0.lock().unwrap().retain(|item| !item.stop.same_channel(&self.stop));
        self.inner.observer_finished.notify_waiters();
    }
}

#[derive(Clone)]
struct Cancellation {
    local: watch::Receiver<bool>,
    closed: watch::Receiver<bool>,
}

impl Cancellation {
    fn cancelled(&self) -> bool {
        *self.local.borrow() || *self.closed.borrow()
    }

    async fn wait(&mut self) {
        tokio::select! {
            () = wait_signal(&mut self.local) => {},
            () = wait_signal(&mut self.closed) => {},
        }
    }
}

async fn wait_signal(signal: &mut watch::Receiver<bool>) {
    let _ = signal.wait_for(|&stopped| stopped).await;
}

impl<S: BackgroundProcessStore, D: ProcessDevice> Inner<S, D> {
    async fn watch(&self, registered: BackgroundProcess, mut cancel: Cancellation) {
        let until = Instant::now() + LIFETIME;
        let mut retry = RETRY_START;
        let mut offset = None;
        let mut binding = None;
        let mut terminal = None;
        while Instant::now() < until && !cancel.cancelled() {
            if terminal.is_none() {
                match self.observe_slice(&registered, &mut binding, &mut offset, &mut cancel, until).await {
                    Ok(Progress::Running) => {
                        retry = RETRY_START;
                        continue;
                    }
                    Ok(Progress::Ended(evidence)) => terminal = Some(evidence),
                    Err(ObservationUnavailable) => {}
                }
            }
            if let Some(evidence) = &terminal {
                let while_live = cancel.clone();
                let guard = RunWriteGuard::new(move || {
                    if while_live.cancelled() { Err(StoreError::WriteCancelled) } else { Ok(()) }
                });
                let settlement = evidence.settlement(&registered.identity);
                match self.store.settle_background_process(settlement, guard).await {
                    Ok(BackgroundSettlementOutcome::Ignored) | Err(StoreError::WriteCancelled) => return,
                    Ok(settled) => {
                        (self.notify)(&registered.identity, settled);
                        return;
                    }
                    Err(_) => {}
                }
            }
            tokio::select! {
                biased;
                () = cancel.wait() => return,
                () = tokio::time::sleep_until(until.min(Instant::now() + retry)) => {},
            }
            retry = (retry * 2).min(OBSERVATION);
        }
    }

    async fn observe_slice(
        &self,
        registered: &BackgroundProcess,
        binding: &mut Option<AuthenticatedDevice>,
        offset: &mut Option<u64>,
        cancel: &mut Cancellation,
        until: Instant,
    ) -> Result<Progress, ObservationUnavailable> {
        let status = self.rpc(registered, binding.as_ref(), ProcessRequest::Status, cancel, until).await?;
        let original = &registered.identity;
        let (running, end) = match status.fact {
            ProcessFact::RuntimeEnded(observed) if retirement(original, &status.device, &observed) => {
                return Ok(Progress::Ended(Evidence::RuntimeEnded(observed)));
            }
            ProcessFact::NotFound if current(original, binding.as_ref(), &status.device) => {
                return Ok(Progress::Ended(Evidence::NotFound(observation(original, &status.device))));
            }
            ProcessFact::Status { process_id, running, next_offset }
                if process_id == original.key.process_id && current(original, binding.as_ref(), &status.device) => (running, next_offset),
            _ => return Err(ObservationUnavailable),
        };
        let device = binding.get_or_insert(status.device);
        if !running {
            return self.exit(registered, device, end, cancel, until).await;
        }
        // Existing output is fetched only for a bounded post-exit summary.
        let cursor = offset.get_or_insert(end);
        if *cursor > end {
            return Err(ObservationUnavailable);
        }
        let slice = until.min(Instant::now() + OBSERVATION);
        while let Some(remaining) = slice.checked_duration_since(Instant::now()) {
            let wait_ms = remaining.as_millis() as u64;
            if wait_ms == 0 {
                break;
            }
            let read = ProcessRequest::Log { offset: *cursor, max_bytes: POLL_BYTES, wait_ms };
            let reply = self.rpc(registered, Some(device), read, cancel, until).await?;
            if &reply.device != device {
                return Err(ObservationUnavailable);
            }
            match reply.fact {
                ProcessFact::Log(chunk) if chunk.process_id == original.key.process_id => {
                    if chunk.exited {
                        return self.exit(registered, device, chunk.next_offset, cancel, until).await;
                    }
                    if chunk.next_offset == *cursor {
                        // An empty long poll closes this slice. Throttle an
                        // early empty reply, including older implementations.
                        tokio::select! {
                            biased;
                            () = cancel.wait() => return Err(ObservationUnavailable),
                            () = tokio::time::sleep_until(slice.min(Instant::now() + RETRY_START)) => {},
                        }
                        break;
                    }
                    *cursor = chunk.next_offset;
                }
                ProcessFact::NotFound => return Ok(Progress::Ended(Evidence::NotFound(observation(original, device)))),
                _ => return Err(ObservationUnavailable),
            }
        }
        Ok(Progress::Running)
    }

    async fn exit(
        &self,
        registered: &BackgroundProcess,
        device: &AuthenticatedDevice,
        end: u64,
        cancel: &mut Cancellation,
        until: Instant,
    ) -> Result<Progress, ObservationUnavailable> {
        let original = &registered.identity;
        let reply = self.rpc(registered, Some(device), ProcessRequest::Wait, cancel, until).await?;
        if &reply.device != device {
            return Err(ObservationUnavailable);
        }
        let observed = observation(original, device);
        match reply.fact {
            ProcessFact::Wait { process_id, exit_code, terminated, timing, log_path }
                if process_id == original.key.process_id => {
                let summary = self.summary(registered, device, end, cancel, until).await.ok();
                Ok(Progress::Ended(Evidence::Exited {
                    observed, exit_code, terminated, timing, log_path, summary,
                }))
            }
            ProcessFact::NotFound => Ok(Progress::Ended(Evidence::NotFound(observed))),
            _ => Err(ObservationUnavailable),
        }
    }

    async fn summary(
        &self,
        registered: &BackgroundProcess,
        device: &AuthenticatedDevice,
        end: u64,
        cancel: &mut Cancellation,
        until: Instant,
    ) -> Result<String, ObservationUnavailable> {
        let fetch = |offset, max_bytes| ProcessRequest::Log { offset, max_bytes, wait_ms: 0 };
        let first = self.rpc(registered, Some(device), fetch(0, SUMMARY_HALF * 2), cancel, until).await?;
        let ProcessFact::Log(head) = first.fact else { return Err(ObservationUnavailable) };
        if &first.device != device || head.process_id != registered.identity.key.process_id || head.base_offset != 0 {
            return Err(ObservationUnavailable);
        }
        // CF-29: the summary is shown to the model as an inbox notification. The log bytes flow
        // through observation unredacted (redacting them would break the device's byte-offset
        // accounting); the assembled summary text is redacted here instead.
        let secrets = self.device.declared_secrets(registered).await;
        if end <= SUMMARY_HALF * 2 {
            if head.next_offset != end || !head.exited {
                return Err(ObservationUnavailable);
            }
            return Ok(mask_text(&secrets, &String::from_utf8_lossy(&head.bytes)));
        }
        if (head.bytes.len() as u64) < SUMMARY_HALF {
            return Err(ObservationUnavailable);
        }
        let tail_start = end - SUMMARY_HALF;
        let last = self.rpc(registered, Some(device), fetch(tail_start, SUMMARY_HALF), cancel, until).await?;
        let ProcessFact::Log(tail) = last.fact else { return Err(ObservationUnavailable) };
        if &last.device != device || tail.process_id != head.process_id || tail.base_offset > tail_start
            || tail.next_offset != end || !tail.exited {
            return Err(ObservationUnavailable);
        }
        let assembled = format!("{}\n[{} bytes omitted]\n{}", String::from_utf8_lossy(&head.bytes[..SUMMARY_HALF as usize]),
            end - SUMMARY_HALF * 2, String::from_utf8_lossy(&tail.bytes));
        Ok(mask_text(&secrets, &assembled))
    }

    async fn rpc(
        &self,
        registered: &BackgroundProcess,
        binding: Option<&AuthenticatedDevice>,
        request: ProcessRequest,
        cancel: &mut Cancellation,
        until: Instant,
    ) -> Result<ProcessReceipt, ObservationUnavailable> {
        let execute = async {
            let slot = self.native.clone().acquire_owned().await.map_err(|_| ObservationUnavailable)?;
            self.device.request(registered, binding, request, RpcSlot { _permit: slot }).await
        };
        tokio::select! {
            biased;
            () = cancel.wait() => Err(ObservationUnavailable),
            reply = timeout_at(until.min(Instant::now() + RPC_BUDGET), execute) => reply.map_err(|_| ObservationUnavailable)?,
        }
    }
}

/// CF-29: replace every declared secret (longest first) in summary text with the mark. The
/// summary is assembled from raw log bytes, so this is where its plaintext is removed.
fn mask_text(secrets: &[zeroize::Zeroizing<String>], text: &str) -> String {
    if secrets.is_empty() {
        return text.to_owned();
    }
    let mut ordered: Vec<&str> = secrets.iter().map(|s| s.as_str()).filter(|s| !s.is_empty()).collect();
    ordered.sort_by(|a, b| b.len().cmp(&a.len()));
    let mut safe = text.to_owned();
    for secret in ordered {
        if safe.contains(secret) {
            safe = safe.replace(secret, "[redacted]");
        }
    }
    safe
}

fn current(
    original: &BackgroundProcessIdentity,
    pinned: Option<&AuthenticatedDevice>,
    device: &AuthenticatedDevice,
) -> bool {
    device.device_id == original.device_id
        && valid_id(&device.stable_device_id) && valid_id(&device.runtime_instance_id)
        && original.stable_device_id.as_ref().is_none_or(|stable| stable == &device.stable_device_id)
        && original.runtime_instance_id.as_ref().is_none_or(|runtime| runtime == &device.runtime_instance_id)
        && pinned.is_none_or(|pinned| pinned == device)
}

fn retirement(original: &BackgroundProcessIdentity, device: &AuthenticatedDevice, observed: &BackgroundProcessObservation) -> bool {
    device.device_id == original.device_id
        && valid_id(&device.runtime_instance_id)
        && device.stable_device_id == observed.stable_device_id
        && original.key.process_id == observed.process_id
        && original.stable_device_id.as_ref() == Some(&observed.stable_device_id)
        && original.runtime_instance_id.as_ref() == Some(&observed.runtime_instance_id)
        && device.runtime_instance_id != observed.runtime_instance_id
}

fn observation(original: &BackgroundProcessIdentity, device: &AuthenticatedDevice) -> BackgroundProcessObservation {
    BackgroundProcessObservation {
        process_id: original.key.process_id.clone(),
        stable_device_id: device.stable_device_id.clone(),
        runtime_instance_id: device.runtime_instance_id.clone(),
    }
}

enum Progress {
    Running,
    Ended(Evidence),
}

enum Evidence {
    RuntimeEnded(BackgroundProcessObservation),
    NotFound(BackgroundProcessObservation),
    Exited {
        observed: BackgroundProcessObservation,
        exit_code: Option<i64>,
        terminated: bool,
        timing: BackgroundProcessTiming,
        log_path: String,
        summary: Option<String>,
    },
}

impl Evidence {
    fn settlement(&self, identity: &BackgroundProcessIdentity) -> BackgroundProcessSettlement {
        let copy = |observed: &BackgroundProcessObservation| BackgroundProcessObservation {
            process_id: observed.process_id.clone(), stable_device_id: observed.stable_device_id.clone(),
            runtime_instance_id: observed.runtime_instance_id.clone(),
        };
        let (terminal, body) = match self {
            Self::RuntimeEnded(observed) => (
                BackgroundProcessTerminal::RuntimeEnded(copy(observed)),
                "The original Device Runtime ended. The process exit status is unknown.".into(),
            ),
            Self::NotFound(observed) => (
                BackgroundProcessTerminal::NotFound(copy(observed)),
                "The authenticated Device could no longer find the background process.".into(),
            ),
            Self::Exited { observed, exit_code, terminated, timing, log_path, summary } => {
                let terminal = BackgroundProcessTerminal::Exited {
                    observation: copy(observed), exit_code: *exit_code, terminated: *terminated, timing: *timing,
                };
                let summary = summary.as_deref().unwrap_or("Log summary unavailable.");
                let log_path = if log_path.is_empty() { "(unavailable)" } else { log_path };
                let code = exit_code.map_or_else(|| "unknown".to_owned(), |code| code.to_string());
                let outcome = match terminal.outcome() {
                    BackgroundProcessOutcome::Completed => "completed",
                    BackgroundProcessOutcome::Failed => "failed",
                    BackgroundProcessOutcome::Stopped => "stopped",
                    BackgroundProcessOutcome::Lost => "lost",
                };
                let body = format!("Process {outcome} (exit code: {code}).\nLog path: {log_path}\n{summary}");
                (terminal, body)
            }
        };
        BackgroundProcessSettlement { expected: identity.clone(), terminal, body }
    }
}
