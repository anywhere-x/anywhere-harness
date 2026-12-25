//! Read-only process RPCs share framing with ordinary commands, but hold their
//! own capacity and await their own correlated receipts (BP-09, BP-11).

use std::{future::Future, sync::Mutex as SyncMutex};

use crate::maintenance::background_process::RpcSlot;

use super::*;

#[cfg(test)]
#[path = "process_observation_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "process_observation_control_tests.rs"]
mod control_tests;

pub(super) const REQUEST_LIMIT: usize = 8192;
const RPC_BUDGET: Duration = Duration::from_secs(35);
const MAX_LOG_BYTES: usize = 256 * 1024;

type ResultReceipt = Result<Payload, DeviceError>;

pub(super) fn handles(operation: &str) -> bool {
    matches!(operation, "process.status" | "process.log" | "process.wait" | "exec.log")
}

impl LocalDevice {
    pub(in super::super) fn supports_exec_log(&self) -> bool {
        self.runtime.available()
    }

    pub(in super::super) fn process_identity(&self) -> Option<(&str, &str)> {
        let runtime = &self.runtime;
        runtime
            .available()
            .then_some((&runtime.device_id, &runtime.runtime_instance_id))
    }

    pub(in super::super) async fn observe_process(
        &self,
        operation: &'static str,
        id: &str,
        params: Value,
        authorize: impl Future<Output = bool> + Send,
        slot: RpcSlot,
    ) -> Result<Value, DeviceError> {
        self.process_observation(operation, id, params, authorize, Some(slot))
            .await
    }

    pub(in super::super) async fn process_observation(
        &self,
        operation: &'static str,
        id: &str,
        params: Value,
        authorize: impl Future<Output = bool> + Send,
        slot: Option<RpcSlot>,
    ) -> Result<Value, DeviceError> {
        let runtime = &self.runtime;
        if !handles(operation) {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        if !runtime.available() {
            return Err(unavailable());
        }
        if runtime
            .scope
            .get()
            .is_none_or(|scope| !scope.permits(if operation == "exec.log" { "exec" } else { operation }))
        {
            return Err(known("PERMISSION_DENIED"));
        }
        if !identifier(id) || !params.is_object() {
            return Err(known("INVALID_ARGUMENT"));
        }
        // The observation lane carries the same per-call identity as an
        // ordinary command: one binding, one identity, both paths.
        if !self.identity.valid() || !self.identity.permits(operation) {
            return Err(known("INVALID_ARGUMENT"));
        }
        let deadline = Instant::now() + RPC_BUDGET;
        let response_limit = if operation == "process.log" {
            let length = params["max_bytes"]
                .as_u64()
                .unwrap_or_default()
                .min(MAX_LOG_BYTES as u64) as usize;
            RESPONSE_LIMIT.max(length.div_ceil(3) * 4 + 4096)
        } else {
            RESPONSE_LIMIT
        };
        let body = serde_json::to_vec(&json!({
            "protocol_version": PROTOCOL_VERSION,
            "runtime_instance_id": &*runtime.runtime_instance_id,
            "request_id": id,
            "operation": operation,
            "auth_identity": self.identity.projection(),
            "params": params,
        }))
        .map_err(|_| known("INVALID_ARGUMENT"))?;
        if body.len() > REQUEST_LIMIT.min(runtime.max_frame_bytes) {
            return Err(known("RESOURCE_EXHAUSTED"));
        }

        let (ready, head) = oneshot::channel();
        let (done, mut result) = oneshot::channel();
        runtime.observations.send(ObservationRequest {
            id: id.into(),
            expected: Expected {
                runtime_instance_id: runtime.runtime_instance_id.clone(),
                operation,
                response_limit: response_limit.min(runtime.max_frame_bytes),
            },
            body,
            deadline,
            ready: Some(ready),
            done,
            _slot: slot,
        }).map_err(|_| unavailable())?;
        tokio::time::timeout_at(deadline, async {
            let permit = tokio::select! {
                biased;
                receipt = &mut result => return receipt.map_err(|_| unavailable())?.and_then(Payload::decode),
                head = head => head,
            };
            if let Ok(permit) = permit {
                tokio::select! {
                    biased;
                    receipt = &mut result => return receipt.map_err(|_| unavailable())?.and_then(Payload::decode),
                    allowed = authorize => { let _ = permit.send(allowed && runtime.available()); }
                }
            }
            result.await.map_err(|_| unavailable())?.and_then(Payload::decode)
        }).await.map_err(|_| unavailable())?
    }
}

pub(super) struct ObservationRequest {
    id: String,
    expected: Expected,
    body: Vec<u8>,
    deadline: Instant,
    ready: Option<oneshot::Sender<oneshot::Sender<bool>>>,
    done: oneshot::Sender<ResultReceipt>,
    _slot: Option<RpcSlot>,
}

/// One control frame (`exec.yield`). Control is not work: it holds neither the
/// command slot nor an observation place, it carries no `RpcSlot`, and its
/// budget (`deadline`) is the caller's own — the original exec's dispatch
/// deadline plays no part.
pub(super) struct ControlRequest {
    pub(super) id: String,
    pub(super) expected: Expected,
    pub(super) body: Vec<u8>,
    pub(super) deadline: Instant,
    pub(super) done: oneshot::Sender<ResultReceipt>,
}

pub(super) struct Expected {
    pub(super) runtime_instance_id: Arc<str>,
    pub(super) operation: &'static str,
    pub(super) response_limit: usize,
}

pub(super) type CommandReceipt = oneshot::Receiver<ResultReceipt>;

enum Destination {
    Command(oneshot::Sender<ResultReceipt>),
    Observation {
        done: oneshot::Sender<ResultReceipt>,
        slot: Option<RpcSlot>,
    },
    /// A control frame's own receipt, holding the single control place until
    /// that receipt is consumed or the transport closes.
    Control {
        done: oneshot::Sender<ResultReceipt>,
    },
}

impl Destination {
    fn deliver(self, receipt: ResultReceipt) {
        let done = match self {
            Self::Command(done) => done,
            Self::Observation { done, slot } => {
                drop(slot);
                done
            }
            Self::Control { done } => done,
        };
        let _ = done.send(receipt);
    }
}

#[derive(Default)]
pub(super) struct Router {
    state: SyncMutex<Routes>,
    pub(super) failed: tokio::sync::Notify,
}

#[derive(Default)]
struct Routes {
    pending: HashMap<String, (Expected, Destination)>,
    error: Option<DeviceError>,
    fault: Option<String>,
}

impl Router {
    pub(super) fn check(&self, id: &str) -> Result<(), DeviceError> {
        let state = self.state.lock().unwrap();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if state.pending.contains_key(id) {
            return Err(known("REQUEST_CONFLICT"));
        }
        Ok(())
    }

    pub(super) fn while_open<T>(&self, operation: impl FnOnce() -> T) -> Result<T, DeviceError> {
        let state = self.state.lock().unwrap();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        Ok(operation())
    }

    // All senders register with the frame writer lock held. The reader can
    // only remove routes, so a checked request id stays available to insert.
    pub(super) fn command(&self, request: &Request) -> Result<CommandReceipt, DeviceError> {
        let mut state = self.state.lock().unwrap();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        let (done, result) = oneshot::channel();
        state.pending.insert(
            request.id.clone(),
            (
                Expected {
                    runtime_instance_id: request.runtime_instance_id.clone(),
                    operation: request.operation,
                    response_limit: request.response_limit,
                },
                Destination::Command(done),
            ),
        );
        Ok(result)
    }

    fn observation(&self, request: ObservationRequest) {
        let mut state = self.state.lock().unwrap();
        state.pending.insert(
            request.id,
            (
                request.expected,
                Destination::Observation {
                    done: request.done,
                    slot: request._slot,
                },
            ),
        );
    }

    /// Register a control's receipt. `place` is the control permit; the route
    /// holds it, so the place comes back only when the paired receipt is
    /// consumed or the channel closes.
    pub(super) fn control(
        &self,
        id: String,
        expected: Expected,
        done: oneshot::Sender<ResultReceipt>,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        if let Some(error) = &state.error {
            let _ = done.send(Err(error.clone()));
            return false;
        }
        if state.pending.contains_key(&id) {
            let _ = done.send(Err(known("REQUEST_CONFLICT")));
            return false;
        }
        state.pending.insert(id, (expected, Destination::Control { done }));
        true
    }

    pub(super) fn transport_closed(&self) {
        self.fail(uncertain("DEVICE_UNAVAILABLE"), "transport_closed");
        self.state.lock().unwrap().pending.clear();
    }

    /// Withdraw a route whose frame never reached the pipe: its place goes back
    /// at once and the caller is told the request was never sent.
    pub(super) fn withdraw(&self, id: &str, error: DeviceError) {
        if let Some((_, route)) = self.state.lock().unwrap().pending.remove(id) {
            route.deliver(Err(error));
        }
    }

    fn response_limit(&self) -> usize {
        self.state
            .lock()
            .unwrap()
            .pending
            .values()
            .map(|(expected, _)| expected.response_limit)
            .max()
            .unwrap_or(RESPONSE_LIMIT)
    }

    pub(super) fn fail(&self, error: DeviceError, fault: impl Into<String>) {
        let mut state = self.state.lock().unwrap();
        if state.error.is_none() {
            state.error = Some(error);
            state.fault = Some(fault.into());
            // The command route is dropped with the error (its caller already
            // owns the failure). Observation and control places are kept: their
            // sent frames still need a paired receipt to give the place back,
            // and a place is never returned before that receipt is consumed or
            // the transport has actually closed.
            state.pending.retain(|_, (_, route)| {
                matches!(route, Destination::Observation { .. } | Destination::Control { .. })
            });
            self.failed.notify_one();
        }
    }

    pub(super) fn fault(&self) -> Option<String> {
        self.state.lock().unwrap().fault.clone()
    }

    pub(super) fn failure(&self) -> DeviceError {
        self.state
            .lock()
            .unwrap()
            .error
            .clone()
            .unwrap_or_else(|| uncertain("DEVICE_UNAVAILABLE"))
    }

    fn reply(&self, bytes: &[u8]) -> Result<(), String> {
        let reply = serde_json::from_slice::<Reply>(bytes)
            .map_err(|_| "reply_decode".to_owned())?;
        let mut state = self.state.lock().unwrap();
        let id = reply.request_id.clone();
        let (expected, _) = state.pending.get(&id)
            .ok_or_else(|| "reply_unmatched".to_owned())?;
        if bytes.len() > expected.response_limit {
            return Err(format!("reply_size operation={} bytes={} limit={}",
                expected.operation, bytes.len(), expected.response_limit));
        }
        let receipt = decode_reply(expected, reply)
            .map_err(|_| format!("reply_validation operation={}", expected.operation))?;
        if let Some((_, route)) = state.pending.remove(&id) {
            route.deliver(receipt);
        }
        Ok(())
    }
}

pub(super) async fn read_replies(
    mut output: impl AsyncRead + Unpin,
    max_frame_bytes: usize,
    routes: &Router,
) {
    let error = loop {
        let length = match output.read_u32().await {
            Ok(length) => length as usize,
            Err(error) => break (uncertain("DEVICE_UNAVAILABLE"), format!("reply_header_{:?}", error.kind())),
        };
        // Lookup happens after the header arrives, so the sender has already
        // registered the operation's bound before we allocate the reply.
        let limit = routes.response_limit().min(max_frame_bytes);
        if !(1..=limit).contains(&length) {
            break (invalid_receipt(), format!("reply_size bytes={length} limit={limit}"));
        }
        let mut bytes = vec![0; length];
        if let Err(error) = output.read_exact(&mut bytes).await {
            break (uncertain("DEVICE_UNAVAILABLE"), format!("reply_body_{:?}", error.kind()));
        }
        if let Err(fault) = routes.reply(&bytes) {
            break (invalid_receipt(), fault);
        }
    };
    routes.fail(error.0, error.1);
    // If framing is lost, keep consuming bytes while the child closes.
    let _ = tokio::io::copy(&mut output, &mut tokio::io::sink()).await;
}

pub(super) async fn write_observations(
    input: &Mutex<impl AsyncWrite + Unpin>,
    mut queue: mpsc::UnboundedReceiver<ObservationRequest>,
    mut stop: watch::Receiver<bool>,
    mut closing: watch::Receiver<bool>,
    routes: &Router,
) {
    while !*stop.borrow() && !*closing.borrow() {
        let request = tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = closing.changed() => break,
            item = queue.recv() => item,
        };
        let Some(mut request) = request else { break };
        let mut writer = tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = closing.changed() => break,
            _ = request.done.closed() => continue,
            _ = sleep_until(request.deadline) => continue,
            writer = input.lock() => writer,
        };
        if let Err(error) = routes.check(&request.id) {
            let _ = request.done.send(Err(error));
            continue;
        }
        // Ask the original caller after taking the frame writer.
        let (permit, allowed) = oneshot::channel();
        let Some(ready) = request.ready.take() else {
            continue;
        };
        if ready.send(permit).is_err() {
            continue;
        }
        let allowed = tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = closing.changed() => break,
            _ = request.done.closed() => continue,
            _ = sleep_until(request.deadline) => continue,
            allowed = allowed => allowed,
        };
        match allowed {
            Ok(true) => (),
            Ok(false) => {
                let _ = request.done.send(Err(known("PERMISSION_DENIED")));
                continue;
            }
            Err(_) => continue,
        }
        let header = (request.body.len() as u32).to_be_bytes();
        let first = tokio::select! {
            biased;
            _ = closing.changed() => break,
            first = write_first(&mut *writer, &header, request.deadline, &mut request.done, &mut stop) => first,
        };
        let count = match first {
            FirstWrite::Sent(count) => count,
            FirstWrite::Unsent(error) => {
                let _ = request.done.send(Err(error));
                continue;
            }
            FirstWrite::Broken => {
                routes.fail(uncertain("DEVICE_UNAVAILABLE"), "observation_write_header");
                break;
            }
        };
        let body = std::mem::take(&mut request.body);
        // From the first byte onward the route owns the original RpcSlot.
        // No caller cancellation or await timeout can make this slot reusable.
        routes.observation(request);
        match timeout(
            IO_DEADLINE,
            send_frame(&mut *writer, &header[count..], &body),
        )
        .await
        {
            Ok(Ok(())) => (),
            Ok(Err(error)) => {
                routes.fail(error, "observation_write_body");
                break;
            }
            Err(_) => {
                routes.fail(uncertain("RESULT_UNKNOWN"), "observation_write_timeout");
                break;
            }
        }
    }
}

/// Where a control frame stands, so a cancelled future can do exactly the
/// right thing instead of guessing.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ControlStage {
    /// Nothing written: the route may be withdrawn and the place returned.
    Unwritten,
    /// The first byte is on the pipe but the frame is not whole: the stream is
    /// poisoned and must be closed; the route stays for the reader to resolve.
    Partial,
    /// The whole frame is on the pipe: the caller may stop waiting, but the
    /// route stays (and keeps the place) until the paired receipt is consumed.
    Sent,
}

/// Cancellation-safe guard for one control frame.
///
/// Dropping it in `Unwritten` withdraws the route with "never sent" and returns
/// the place; dropping it in `Partial` fails the channel, because a half frame
/// on the pipe would glue onto the next one; dropping it in `Sent` does nothing,
/// leaving the route to give the place back when the receipt arrives.
struct ControlGuard<'a> {
    routes: &'a Router,
    id: String,
    stage: ControlStage,
}

impl ControlGuard<'_> {
    fn mark(&mut self, stage: ControlStage) {
        self.stage = stage;
    }
}

impl Drop for ControlGuard<'_> {
    fn drop(&mut self) {
        match self.stage {
            ControlStage::Unwritten => self.routes.withdraw(&self.id, unavailable()),
            ControlStage::Partial => {
                // A partial frame cannot be completed or skipped: the stream is
                // unusable. Fail it exactly as a broken command write fails it,
                // so the reader resolves every outstanding route (the original
                // exec included) with the ordinary "unknown" verdict.
                self.routes.fail(uncertain("RESULT_UNKNOWN"), "control_write_incomplete");
            }
            ControlStage::Sent => (),
        }
    }
}

/// Send one control frame on the control lane.
///
/// It reuses the command lane's guarantees without taking its slot:
///
/// * The writer lock is taken, the id is checked and the route is registered
///   *before* any byte leaves, so a fast reply always has a route to resolve
///   against and no id can be inserted twice.
/// * The first byte is written through the same shape as
///   `write_authorized_first`: the permission covers one real I/O attempt, and
///   the caller must re-check before that attempt can resume. Control has no
///   "ready" permit of its own, so its re-check is the `authorize` future —
///   which re-validates the Run's current lease and principal every attempt.
/// * After the first byte the writer is held to completion under `deadline`;
///   only then is the caller free to stop waiting (the route keeps the place).
///
/// Cancellation is safe at every point because `ControlGuard` reads the stage:
/// unwritten → withdrawn and the place returned; partially written → the
/// channel is failed; fully written → the route stays until the receipt.
pub(super) async fn write_control<A>(
    input: &Mutex<impl AsyncWrite + Unpin>,
    routes: &Router,
    request: ControlRequest,
    stop: &mut watch::Receiver<bool>,
    mut authorize: impl FnMut() -> A,
) where
    A: Future<Output = Result<(), DeviceError>>,
{
    let ControlRequest { id, expected, body, deadline, mut done } = request;
    let mut writer = tokio::select! {
        biased;
        _ = stop.changed() => { let _ = done.send(Err(unavailable())); return; }
        _ = done.closed() => return,
        _ = sleep_until(deadline) => { let _ = done.send(Err(known("REQUEST_EXPIRED"))); return; }
        writer = input.lock() => writer,
    };
    if !routes.control(id.clone(), expected, done) {
        return;
    }
    // On cancellation the guard runs while the writer is still locked.
    let mut guard = ControlGuard { routes, id, stage: ControlStage::Unwritten };
    let header = (body.len() as u32).to_be_bytes();
    let first = match authorized_first_byte(&mut *writer, &header, deadline, routes, stop, &mut authorize).await {
        Ok(count) => count,
        Err(error) => {
            routes.withdraw(&guard.id, error);
            return;
        }
    };
    guard.mark(ControlStage::Partial);
    if matches!(timeout_at(deadline, send_frame(&mut *writer, &header[first..], &body)).await, Ok(Ok(()))) {
        guard.mark(ControlStage::Sent);
    }
}

/// The first byte of a control frame, written only while the caller's
/// authorization still holds. Each loop iteration asks `authorize` again before
/// the one I/O attempt it permits — the same contract `write_authorized_first`
/// gives a command, but driven by the caller's future instead of a permit.
async fn authorized_first_byte<W: AsyncWrite + Unpin, A, F>(
    input: &mut W,
    header: &[u8; 4],
    deadline: Instant,
    routes: &Router,
    stop: &mut watch::Receiver<bool>,
    authorize: &mut F,
) -> Result<usize, DeviceError>
where
    F: FnMut() -> A,
    A: Future<Output = Result<(), DeviceError>>,
{
    use std::{pin::Pin, task::{Context, Poll, Wake, Waker}};
    struct Readiness(tokio::sync::Notify);
    impl Wake for Readiness {
        fn wake(self: Arc<Self>) { self.0.notify_one(); }
        fn wake_by_ref(self: &Arc<Self>) { self.0.notify_one(); }
    }
    let readiness = Arc::new(Readiness(tokio::sync::Notify::new()));
    let waker = Waker::from(readiness.clone());
    loop {
        if *stop.borrow() || Instant::now() >= deadline {
            return Err(known("REQUEST_EXPIRED"));
        }
        // Re-verify the Run's current lease and principal before the attempt.
        tokio::select! {
            biased;
            _ = stop.changed() => return Err(unavailable()),
            _ = sleep_until(deadline) => return Err(known("REQUEST_EXPIRED")),
            verdict = authorize() => verdict?,
        }
        if *stop.borrow() {
            return Err(unavailable());
        }
        if Instant::now() >= deadline {
            return Err(known("REQUEST_EXPIRED"));
        }
        let attempt = routes.while_open(|| {
            Ok::<_, DeviceError>(Pin::new(&mut *input)
                .poll_write(&mut Context::from_waker(&waker), header))
        });
        match attempt {
            Err(error) => return Err(error),
            Ok(Err(error)) => return Err(error),
            Ok(Ok(Poll::Ready(Ok(count)))) if count > 0 => return Ok(count),
            Ok(Ok(Poll::Ready(_))) => return Err(uncertain("DEVICE_UNAVAILABLE")),
            Ok(Ok(Poll::Pending)) => (),
        }
        // The permission covered one attempt. Before it can resume, real
        // readiness must wake us and the caller must recheck.
        tokio::select! {
            biased;
            _ = stop.changed() => return Err(unavailable()),
            _ = sleep_until(deadline) => return Err(known("REQUEST_EXPIRED")),
            _ = readiness.0.notified() => (),
        }
    }
}
