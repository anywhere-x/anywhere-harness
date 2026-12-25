use std::{
    collections::HashMap,
    io::{self, Write},
    path::PathBuf,
    sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::super::Fault;
use super::{IDLE_LEASE, Launch, Origin, not_sent, pipe, preflight, rpc, unknown};

const WAIT_TICK: Duration = Duration::from_millis(20);
const READ_TICK: Duration = Duration::from_millis(100);
const TAIL_LIMIT: Duration = Duration::from_secs(1);

pub(super) struct Instance {
    pub(super) id: String,
    pub(super) origin: Origin,
    pub(super) key: [u8; 32],
    state: Mutex<State>,
    changed: Condvar,
    input: Mutex<Option<pipe::Input>>,
}

struct State {
    phase: Phase,
    started: bool,
    active: usize,
    touched: Instant,
    next_id: u64,
    waiting: HashMap<String, Pending>,
    worker: Option<JoinHandle<()>>,
    error: StartError,
}

enum Phase {
    New,
    Starting,
    Ready(Value),
    Stopping,
    Closed(bool),
}

#[derive(Clone, Copy)]
enum StartError {
    Launch,
    Initialize,
    Unconfirmed,
    Closed,
}

impl StartError {
    fn fault(self, started: bool) -> Fault {
        match self {
            Self::Launch => Fault::rejected("MCP_START_FAILED", "MCP process could not start"),
            Self::Initialize => Fault::failed(
                "MCP_INITIALIZE_FAILED",
                "MCP server rejected initialization",
                true,
            ),
            Self::Unconfirmed => unknown("MCP initialization result is unconfirmed"),
            Self::Closed if started => unknown("MCP instance closed before its result"),
            Self::Closed => not_sent(),
        }
    }
}

struct Pending {
    caller_id: Value,
    shape: rpc::ReplyShape,
    deadline: Instant,
    cancelled: bool,
    reply: Option<Value>,
}

pub(super) struct Activity(Arc<Instance>);

impl Drop for Activity {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.active -= 1;
        state.touched = Instant::now();
        if state.active == 0 {
            state.phase = match state.phase {
                Phase::New => Phase::Closed(true),
                Phase::Starting => Phase::Stopping,
                _ => return,
            };
            self.0.changed.notify_all();
        }
    }
}

struct Ticket<'a> {
    instance: &'a Instance,
    wire_id: String,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.instance
            .state
            .lock()
            .unwrap()
            .waiting
            .remove(&self.wire_id);
    }
}

impl Instance {
    pub(super) fn new(id: String, origin: Origin, key: [u8; 32]) -> Self {
        Self {
            id,
            origin,
            key,
            state: Mutex::new(State {
                phase: Phase::New,
                started: false,
                active: 0,
                touched: Instant::now(),
                next_id: 0,
                waiting: HashMap::new(),
                worker: None,
                error: StartError::Closed,
            }),
            changed: Condvar::new(),
            input: Mutex::new(None),
        }
    }

    pub(super) fn acquire(self: &Arc<Self>, ready_only: bool) -> Option<Activity> {
        let mut state = self.state.lock().unwrap();
        match state.phase {
            Phase::Ready(_) if state.active == 0 && state.touched.elapsed() >= IDLE_LEASE => {
                state.phase = Phase::Stopping;
                self.changed.notify_all();
                return None;
            }
            Phase::Ready(_) => (),
            Phase::New | Phase::Starting if !ready_only => (),
            _ => return None,
        }
        state.active += 1;
        state.touched = Instant::now();
        Some(Activity(Arc::clone(self)))
    }

    pub(super) fn open(
        self: &Arc<Self>,
        launch: &Launch,
        deadline: Instant,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let mut state = self.state.lock().unwrap();
        let launches_here = matches!(state.phase, Phase::New);
        if launches_here {
            preflight(recheck, cancelled)?;
            // Reserve the worker before spawning. From that point the worker
            // has sole lifecycle ownership for every process that starts.
            let (tx, rx) = mpsc::channel();
            let instance = Arc::clone(self);
            let worker = thread::Builder::new()
                .name("device-mcp".into())
                .spawn(move || {
                    if let Ok((child, cwd)) = rx.recv() {
                        instance.run(child, cwd, deadline);
                    }
                })
                .map_err(|_| StartError::Launch.fault(false))?;
            state.worker = Some(worker);
            pipe::check_deadline(deadline, cancelled).map_err(|_| not_sent())?;
            let peer = match pipe::Peer::start(launch) {
                Ok(peer) => peer,
                Err(()) => {
                    state.error = StartError::Launch;
                    state.phase = Phase::Closed(true);
                    self.changed.notify_all();
                    return Err(state.error.fault(false));
                }
            };
            state.started = true;
            state.phase = Phase::Starting;
            if let Err(mpsc::SendError((peer, _))) = tx.send((peer, launch.cwd.clone())) {
                state.error = StartError::Unconfirmed;
                state.phase = Phase::Closed(peer.stop());
                self.changed.notify_all();
                return Err(state.error.fault(true));
            }
        }
        loop {
            if cancelled() || Instant::now() >= deadline {
                return Err(if state.started {
                    unknown("MCP open ended before its receipt")
                } else {
                    not_sent()
                });
            }
            match &state.phase {
                Phase::Ready(result) => {
                    // This invocation has not started a process if it is borrowing a handle.
                    if !launches_here {
                        preflight(recheck, cancelled)?;
                    }
                    return Ok(result.clone());
                }
                Phase::Closed(_) | Phase::Stopping => return Err(state.error.fault(state.started)),
                _ => state = self.wait(state, deadline),
            }
        }
    }

    fn run(&self, mut peer: pipe::Peer, cwd: PathBuf, deadline: Instant) {
        let input = peer.take_input();
        let failure = match (input, peer.output()) {
            (Some(mut input), Some(output)) => {
                let mut output = output;
                let mut reader = rpc::Reader::default();
                match self.initialize(&mut input, &mut output, &mut reader, deadline) {
                    Ok(capabilities) => {
                        *self.input.lock().unwrap() = Some(input);
                        {
                            let mut state = self.state.lock().unwrap();
                            if matches!(state.phase, Phase::Starting) {
                                state.phase = Phase::Ready(json!({"instance_id": self.id,
                                    "resolved_cwd": cwd, "capabilities": capabilities}));
                                self.changed.notify_all();
                            }
                        }
                        self.read_replies(&mut output, &mut reader);
                        StartError::Closed
                    }
                    Err(failure) => failure,
                }
            }
            _ => StartError::Unconfirmed,
        };
        {
            let mut state = self.state.lock().unwrap();
            state.phase = Phase::Stopping;
            state.error = failure;
            self.changed.notify_all();
        }
        // Wake waiters before taking the pipe away. The writer returns when it
        // sees Stopping, then this owner joins the original child.
        self.input.lock().unwrap().take();
        let clean = peer.stop();
        let mut state = self.state.lock().unwrap();
        state.phase = Phase::Closed(clean);
        self.changed.notify_all();
    }

    fn initialize(
        &self,
        input: &mut pipe::Input,
        output: &mut pipe::Output<'_>,
        reader: &mut rpc::Reader,
        deadline: Instant,
    ) -> Result<Value, StartError> {
        let failed = |_| StartError::Unconfirmed;
        pipe::prepare(input, output).map_err(failed)?;
        let stopped = || self.stopping();
        let out = rpc::line(&rpc::initialize()).map_err(|_| StartError::Unconfirmed)?;
        write_line(self, input, &out, deadline, &|| false, &|| Ok(()))
            .map_err(|_| StartError::Unconfirmed)?;
        loop {
            let reply = reader
                .next(output, deadline, &stopped)
                .map_err(failed)?
                .ok_or(StartError::Unconfirmed)?;
            if reply.get("id").and_then(Value::as_str) != Some(rpc::INITIALIZE_ID) {
                continue;
            }
            if !rpc::ReplyShape::Initialize.accepts(&reply) {
                return Err(StartError::Unconfirmed);
            }
            if reply.get("error").is_some() {
                return Err(StartError::Initialize);
            }
            let initialized =
                rpc::line(&rpc::initialized()).map_err(|_| StartError::Unconfirmed)?;
            write_line(self, input, &initialized, deadline, &|| false, &|| Ok(()))
                .map_err(|_| StartError::Unconfirmed)?;
            return Ok(reply["result"]["capabilities"].clone());
        }
    }

    fn read_replies(&self, output: &mut pipe::Output<'_>, reader: &mut rpc::Reader) {
        while !self.expired_or_stopping() {
            let result = reader.next(output, Instant::now() + READ_TICK, &|| self.stopping());
            let message = match result {
                Ok(Some(message)) if message.is_object() => message,
                Err(error)
                    if error.kind() == io::ErrorKind::TimedOut
                        && matches!(output.exited(), Ok(false)) =>
                {
                    continue;
                }
                _ => break,
            };
            let Some(id) = message.get("id").and_then(Value::as_str) else {
                continue;
            };
            let mut state = self.state.lock().unwrap();
            let Some(slot) = state.waiting.get_mut(id) else {
                continue;
            };
            if slot.cancelled || slot.reply.is_some() || Instant::now() >= slot.deadline {
                continue;
            }
            if !slot.shape.accepts(&message) {
                // An invalid response paired to an active ID invalidates this connection.
                state.phase = Phase::Stopping;
                self.changed.notify_all();
                break;
            }
            let caller_id = slot.caller_id.clone();
            let mut message = message;
            message["id"] = caller_id;
            slot.reply = Some(message);
            self.changed.notify_all();
        }
    }

    fn expired_or_stopping(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        if matches!(state.phase, Phase::Ready(_))
            && state.active == 0
            && state.touched.elapsed() >= IDLE_LEASE
        {
            state.phase = Phase::Stopping;
            self.changed.notify_all();
        }
        matches!(state.phase, Phase::Stopping | Phase::Closed(_))
    }

    fn stopping(&self) -> bool {
        matches!(
            self.state.lock().unwrap().phase,
            Phase::Stopping | Phase::Closed(_)
        )
    }

    pub(super) fn send(
        &self,
        mut message: Value,
        deadline: Instant,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Value>, Fault> {
        let (method, caller_id) = rpc::request(&message)?;
        let explicit_cancel = method == "notifications/cancelled" && caller_id.is_none();
        let mut writer = self.writer(deadline, cancelled)?;
        let input = writer.as_mut().ok_or_else(not_sent)?;
        let mut cancel_id = None;
        if explicit_cancel {
            let alias = message
                .pointer("/params/requestId")
                .filter(|id| rpc::valid_id(id))
                .ok_or_else(rpc::invalid_request)?;
            let state = self.state.lock().unwrap();
            let mut candidates = state.waiting.iter().filter(|(_, slot)| {
                !slot.cancelled
                    && slot.reply.is_none()
                    && Instant::now() < slot.deadline
                    && &slot.caller_id == alias
            });
            if let Some((id, _)) = candidates.next() {
                if candidates.next().is_some() {
                    return Err(Fault::rejected(
                        "REQUEST_CONFLICT",
                        "MCP cancellation does not identify a unique pending request",
                    ));
                }
                cancel_id = Some(id.clone());
            }
            drop(state);
            if let Some(id) = &cancel_id {
                message["params"]["requestId"] = Value::String(id.clone());
            } else {
                preflight(recheck, cancelled)?;
                return Ok(None);
            }
        }
        let (method, caller_id) = rpc::request(&message)?;
        let ticket = caller_id
            .map(|id| self.ticket(id, rpc::ReplyShape::for_method(method), deadline))
            .transpose()?;
        if let Some(ticket) = &ticket {
            message["id"] = Value::String(ticket.wire_id.clone());
        }
        let bytes = rpc::line(&message)?;
        let delivery = write_line(self, input, &bytes, deadline, cancelled, recheck);
        drop(writer);
        match delivery {
            Ok(()) => (),
            Err(WriteError::Before(fault)) => return Err(fault),
            Err(WriteError::Abandoned) => {
                if let Some(ticket) = ticket {
                    let id = ticket.wire_id.clone();
                    drop(ticket);
                    self.cancel_best_effort(&id);
                }
                return Err(unknown("MCP request ended after dispatch"));
            }
            Err(WriteError::Broken(started)) => {
                self.stop();
                return Err(if started {
                    unknown("MCP request write is unconfirmed")
                } else {
                    Fault::rejected("MCP_UNREACHABLE", "MCP pipe failed before dispatch")
                });
            }
        }
        if let Some(id) = cancel_id {
            let mut state = self.state.lock().unwrap();
            if let Some(slot) = state.waiting.get_mut(&id)
                && slot.reply.is_none()
            {
                slot.cancelled = true;
                self.changed.notify_all();
            }
        }
        let Some(ticket) = ticket else {
            return Ok(None);
        };
        let (reply, abandoned) = self.await_reply(&ticket.wire_id, deadline, cancelled);
        let id = ticket.wire_id.clone();
        drop(ticket);
        if abandoned {
            self.cancel_best_effort(&id);
        }
        reply.map(Some)
    }

    fn ticket(
        &self,
        caller_id: &Value,
        shape: rpc::ReplyShape,
        deadline: Instant,
    ) -> Result<Ticket<'_>, Fault> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| {
            Fault::rejected("DEVICE_UNAVAILABLE", "MCP request identity is unavailable")
        })?;
        let mut state = self.state.lock().unwrap();
        if !matches!(state.phase, Phase::Ready(_)) {
            return Err(not_sent());
        }
        state.next_id = state.next_id.checked_add(1).ok_or_else(|| {
            Fault::rejected(
                "RESOURCE_EXHAUSTED",
                "MCP request identity space is exhausted",
            )
        })?;
        let wire_id = format!("rpc-{:032x}-{}", u128::from_be_bytes(nonce), state.next_id);
        state.waiting.insert(
            wire_id.clone(),
            Pending {
                caller_id: caller_id.clone(),
                shape,
                deadline,
                cancelled: false,
                reply: None,
            },
        );
        Ok(Ticket {
            instance: self,
            wire_id,
        })
    }

    fn await_reply(
        &self,
        id: &str,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> (Result<Value, Fault>, bool) {
        let mut state = self.state.lock().unwrap();
        loop {
            if cancelled() {
                return (
                    Err(unknown("MCP request was cancelled after dispatch")),
                    true,
                );
            }
            let slot = state
                .waiting
                .get_mut(id)
                .expect("the caller still owns this ticket");
            if let Some(reply) = slot.reply.take() {
                return (Ok(reply), false);
            }
            if slot.cancelled || !matches!(state.phase, Phase::Ready(_)) {
                return (Err(unknown("MCP request has no trusted result")), false);
            }
            if Instant::now() >= deadline {
                return (
                    Err(unknown("MCP response deadline elapsed after dispatch")),
                    true,
                );
            }
            state = self.wait(state, deadline);
        }
    }

    fn writer(
        &self,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<MutexGuard<'_, Option<pipe::Input>>, Fault> {
        loop {
            if self.stopping() || pipe::check_deadline(deadline, cancelled).is_err() {
                return Err(not_sent());
            }
            match self.input.try_lock() {
                Ok(writer) => return Ok(writer),
                Err(TryLockError::WouldBlock) => pipe::pause(deadline).map_err(|_| not_sent())?,
                Err(TryLockError::Poisoned(_)) => return Err(not_sent()),
            }
        }
    }

    fn cancel_best_effort(&self, id: &str) {
        // A cancel that cannot enter the pipe atomically is dropped. It never
        // interrupts another write or claims the remote work has stopped.
        if let Ok(mut writer) = self.input.try_lock()
            && let Some(input) = writer.as_mut()
            && !self.stopping()
            && let Ok(frame) = rpc::line(&rpc::cancellation(id))
            && let Ok(written) = input.write(&frame)
            && written != 0
            && written != frame.len()
        {
            self.stop();
        }
    }

    pub(super) fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        match state.phase {
            Phase::New => state.phase = Phase::Closed(true),
            Phase::Starting | Phase::Ready(_) => state.phase = Phase::Stopping,
            Phase::Stopping | Phase::Closed(_) => (),
        }
        self.changed.notify_all();
    }

    pub(super) fn cleaned(&self) -> Option<bool> {
        let mut state = self.state.lock().unwrap();
        let Phase::Closed(clean) = state.phase else {
            return None;
        };
        if state
            .worker
            .as_ref()
            .is_some_and(|worker| !worker.is_finished())
        {
            return None;
        }
        let confirmed = state
            .worker
            .take()
            .is_none_or(|worker| worker.join().is_ok())
            && clean;
        state.phase = Phase::Closed(confirmed);
        Some(confirmed)
    }

    pub(super) fn wait_until_cleaned(
        &self,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        loop {
            if let Phase::Closed(clean) = state.phase {
                let worker = state.worker.take();
                drop(state);
                return worker.is_none_or(|worker| worker.join().is_ok()) && clean;
            }
            if cancelled() || Instant::now() >= deadline {
                return false;
            }
            state = self.wait(state, deadline);
        }
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State>, deadline: Instant) -> MutexGuard<'a, State> {
        let time = deadline
            .saturating_duration_since(Instant::now())
            .min(WAIT_TICK);
        self.changed.wait_timeout(state, time).unwrap().0
    }
}

enum WriteError {
    Before(Fault),
    Abandoned,
    Broken(bool),
}

fn write_line(
    instance: &Instance,
    input: &mut pipe::Input,
    bytes: &[u8],
    deadline: Instant,
    cancelled: &dyn Fn() -> bool,
    recheck: &dyn Fn() -> Result<(), Fault>,
) -> Result<(), WriteError> {
    let mut offset = 0;
    let mut tail_until = None;
    // Whether nothing of this frame can be on the wire. On POSIX that is
    // exactly "no bytes credited": the pipe is non-blocking and credits what
    // it wrote. Where the blocking write runs on a thread of the instance's
    // own, a frame handed over may be partly on the wire with nothing yet
    // credited, so the pipe is asked as well. Everything below that means
    // "it may have been sent" goes through this, never through `offset`.
    let unsent = |input: &pipe::Input, offset: usize| {
        offset == 0 && !pipe::dispatched(input, bytes)
    };
    while offset < bytes.len() {
        if cancelled() || Instant::now() >= deadline {
            if unsent(input, offset) {
                return Err(WriteError::Before(not_sent()));
            }
            // Complete an abandoned frame within a short transport grace so an
            // unrelated request can still use the same wire. A stuck tail means
            // the stream's next message boundary is lost.
            let finish = tail_until.get_or_insert_with(|| Instant::now() + TAIL_LIMIT);
            if Instant::now() >= *finish {
                return Err(WriteError::Broken(true));
            }
        }
        if offset == 0 {
            preflight(recheck, cancelled).map_err(WriteError::Before)?;
        }
        let write = {
            // The write never parks this thread. This gate orders the write
            // with owner close without holding the state during a pipe wait.
            let state = instance.state.lock().unwrap();
            if matches!(state.phase, Phase::Stopping | Phase::Closed(_)) {
                return Err(if unsent(input, offset) {
                    WriteError::Before(not_sent())
                } else {
                    WriteError::Broken(true)
                });
            }
            if unsent(input, offset) && (cancelled() || Instant::now() >= deadline) {
                return Err(WriteError::Before(not_sent()));
            }
            input.write(&bytes[offset..])
        };
        let sent = !unsent(input, offset);
        match write {
            Ok(0) => return Err(WriteError::Broken(sent)),
            Ok(count) => offset += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                pipe::wait_output(input, tail_until.unwrap_or(deadline))
                    .map_err(|_| WriteError::Broken(sent))?;
            }
            Err(_) => return Err(WriteError::Broken(sent)),
        }
    }
    if tail_until.is_some() {
        Err(WriteError::Abandoned)
    } else {
        Ok(())
    }
}
