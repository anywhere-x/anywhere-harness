//! Fixed-device MCP sessions. The Runtime owns initialization, idle eviction and DELETE.

mod transport;

#[cfg(test)]
mod tests;

use std::{
    cell::Cell,
    collections::HashMap,
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::{runtime::Runtime, sync::Notify, time};

use super::{Fault, IDLE_LEASE, Invocation, not_sent, preflight, rpc, unknown};
pub(super) use transport::Endpoint;
use transport::{Failure, Session, Transport};

const TICK: Duration = Duration::from_millis(15);

#[derive(Default)]
pub(super) struct Io(OnceLock<Result<Driver, ()>>);

struct Driver(Option<Runtime>);

impl Drop for Driver {
    fn drop(&mut self) {
        // The owning Device may be dropped on a Tokio thread. finish() has
        // already waited for pending requests and confirmed cleanup.
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl Io {
    pub(super) fn runtime(&self) -> Result<&Runtime, Fault> {
        self.0
            .get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .max_blocking_threads(4)
                    .thread_name("device-http-mcp")
                    .enable_all()
                    .build()
                    .map(|runtime| Driver(Some(runtime)))
                    .map_err(|_| ())
            })
            .as_ref()
            .map(|driver| driver.0.as_ref().expect("MCP Driver owns a Runtime"))
            .map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "HTTP MCP I/O is unavailable"))
    }
}

pub(super) struct Origin {
    runtime: String,
    domain: String,
    // A stateless entry is owned by the Runtime, not by the first borrower.
    stateful: Option<(String, String)>,
}

impl Origin {
    pub(super) fn new(call: &Invocation<'_>, domain: &str, owner: String, stateful: bool) -> Self {
        Self {
            runtime: call.runtime_instance_id.to_owned(),
            domain: domain.to_owned(),
            stateful: stateful.then(|| (call.namespace.to_owned(), owner)),
        }
    }

    pub(super) fn matches(&self, call: &Invocation<'_>) -> bool {
        self.runtime == call.runtime_instance_id
            && Some(self.domain.as_str()) == call.authorization_domain
            && self
                .stateful
                .as_ref()
                .is_none_or(|(namespace, _)| namespace == call.namespace)
    }

    pub(super) fn owned_by(&self, call: &Invocation<'_>, owner: &str) -> bool {
        self.matches(call)
            && self
                .stateful
                .as_ref()
                .is_some_and(|(_, stored)| stored == owner)
    }

    pub(super) fn matches_open(&self, call: &Invocation<'_>, owner: &str) -> bool {
        self.matches(call)
            && self
                .stateful
                .as_ref()
                .is_none_or(|(_, stored)| stored == owner)
    }
}

pub(super) struct Instance {
    pub(super) id: String,
    pub(super) origin: Origin,
    pub(super) key: [u8; 32],
    state: Mutex<State>,
    changed: Condvar,
    wake_driver: Notify,
    stop_driver: Notify,
}

#[derive(Clone)]
struct Ready {
    wire: Arc<Transport>,
    session: Session,
    capabilities: Arc<Value>,
}

struct State {
    phase: Phase,
    active: usize,
    touched: Instant,
    started: bool,
    failure: Option<Failure>,
    pending: HashMap<String, Pending>,
}

enum Phase {
    New,
    Starting,
    Ready(Ready),
    Closing,
    Closed(bool),
}

struct Pending {
    caller_id: Option<Value>,
    namespace: String,
    cancelled: Arc<AtomicBool>,
    deadline: Instant,
}

pub(super) struct Activity(Arc<Instance>);

impl Drop for Activity {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.active -= 1;
        state.touched = Instant::now();
        if state.active == 0 && matches!(state.phase, Phase::New) {
            state.phase = Phase::Closed(true);
        }
        self.0.signal();
    }
}

struct Ticket<'a> {
    instance: &'a Instance,
    wire_id: String,
    cancelled: Arc<AtomicBool>,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.instance
            .state
            .lock()
            .unwrap()
            .pending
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
                active: 0,
                touched: Instant::now(),
                started: false,
                failure: None,
                pending: HashMap::new(),
            }),
            changed: Condvar::new(),
            wake_driver: Notify::new(),
            stop_driver: Notify::new(),
        }
    }

    pub(super) fn acquire(self: &Arc<Self>, ready_only: bool) -> Option<Activity> {
        let mut state = self.state.lock().unwrap();
        match state.phase {
            Phase::Ready(_) if state.active == 0 && state.touched.elapsed() >= IDLE_LEASE => {
                self.mark_closing(&mut state);
                return None;
            }
            Phase::Ready(_) => (),
            Phase::New | Phase::Starting if !ready_only => (),
            _ => return None,
        }
        state.touched = Instant::now();
        state.active += 1;
        self.signal();
        Some(Activity(Arc::clone(self)))
    }

    pub(super) fn open(
        self: &Arc<Self>,
        endpoint: Endpoint,
        io: &Runtime,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let now = Instant::now();
        let initialize_deadline = endpoint.initialize_timeout.map(|timeout| now + timeout);
        let deadline = initialize_deadline.unwrap_or_else(|| now + 2 * endpoint.timeout);
        let mut state = self.state.lock().unwrap();
        if matches!(state.phase, Phase::New) {
            let wire = Arc::new(Transport::new(endpoint)?);
            preflight(recheck, cancelled)?;
            state.phase = Phase::Starting;
            state.started = true;
            let instance = Arc::clone(self);
            io.spawn(async move { instance.run(wire, initialize_deadline).await });
        }
        loop {
            if cancelled() {
                return Err(if state.started {
                    unknown("HTTP MCP open ended after dispatch")
                } else {
                    not_sent()
                });
            }
            match &state.phase {
                Phase::Ready(ready) => {
                    return Ok(
                        json!({"transport":"http", "instance_id":self.id, "capabilities":ready.capabilities.as_ref()}),
                    );
                }
                Phase::Closing | Phase::Closed(_) => {
                    return Err(match state.failure {
                        Some(failure) => failure.init_fault(),
                        None if state.started => {
                            unknown("HTTP MCP instance closed during initialization")
                        }
                        None => not_sent(),
                    });
                }
                _ if Instant::now() >= deadline => return Err(Failure::TimedOut.init_fault()),
                _ => state = self.changed.wait_timeout(state, TICK).unwrap().0,
            }
        }
    }

    async fn run(self: Arc<Self>, wire: Arc<Transport>, initialize_deadline: Option<Instant>) {
        let mut session = Session::default();
        let result = tokio::select! {
            biased;
            () = self.closing() => None,
            result = wire.initialize(&mut session, initialize_deadline.map(Into::into)) => Some(result),
        };
        {
            let mut state = self.state.lock().unwrap();
            match result {
                Some(Ok(capabilities)) if matches!(state.phase, Phase::Starting) => {
                    state.phase = Phase::Ready(Ready {
                        wire: Arc::clone(&wire),
                        session: session.clone(),
                        capabilities: Arc::new(capabilities),
                    });
                    self.signal();
                }
                Some(Err(error)) => {
                    state.failure = Some(error);
                    self.mark_closing(&mut state);
                }
                _ => self.mark_closing(&mut state),
            }
        }
        self.drain().await;
        let clean = wire.close(&session).await;
        drop(wire);
        self.state.lock().unwrap().phase = Phase::Closed(clean);
        self.signal();
    }

    async fn closing(&self) {
        loop {
            let wake = self.stop_driver.notified();
            if self.is_closing() {
                return;
            }
            wake.await;
        }
    }

    async fn drain(&self) {
        loop {
            let wake = self.wake_driver.notified();
            let idle_deadline = {
                let mut state = self.state.lock().unwrap();
                if matches!(state.phase, Phase::Ready(_)) && state.active == 0 {
                    let idle_deadline = state.touched + IDLE_LEASE;
                    if Instant::now() < idle_deadline {
                        Some(idle_deadline)
                    } else {
                        self.mark_closing(&mut state);
                        return;
                    }
                } else if matches!(state.phase, Phase::Closing) && state.active == 0 {
                    return;
                } else {
                    None
                }
            };
            if let Some(deadline) = idle_deadline {
                tokio::select! { () = wake => (), () = time::sleep_until(deadline.into()) => () }
            } else {
                wake.await;
            }
        }
    }

    pub(super) fn send(
        &self,
        mut message: Value,
        deadline: Instant,
        namespace: &str,
        io: &Runtime,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Value>, Fault> {
        let (method, caller_id) = rpc::request(&message)?;
        if method == "notifications/cancelled" && caller_id.is_none() {
            return self.cancel_alias(&message, deadline, namespace, recheck, cancelled);
        }
        if matches!(method, "initialize" | "notifications/initialized") {
            return Err(rpc::invalid_request());
        }
        let shape = caller_id.map(|_| rpc::ReplyShape::for_method(method));
        let caller_id = caller_id.cloned();
        let (ready, ticket, deadline) = self.ticket(caller_id.clone(), deadline, namespace)?;
        if caller_id.is_some() {
            message["id"] = Value::String(ticket.wire_id.clone());
        }
        let body = rpc::encode(&message)?;
        let reply = shape.map(|shape| (ticket.wire_id.as_str(), shape));

        // The Device operation runs on a synchronous binding worker. Check the
        // current admission immediately before polling this request's I/O.
        io.block_on(async {
            {
                let state = self.state.lock().unwrap();
                preflight(recheck, cancelled)?;
                if !matches!(state.phase, Phase::Ready(_))
                    || Instant::now() >= deadline
                    || ticket.cancelled.load(Ordering::Acquire)
                {
                    return Err(not_sent());
                }
            }
            let dispatched = Cell::new(false);
            let exchange = async {
                if Instant::now() >= deadline {
                    return Err(Failure::TimedOut);
                }
                dispatched.set(true);
                ready.wire.send(body, &ready.session, reply).await
            };
            let result = tokio::select! {
                biased;
                () = self.interrupted(cancelled, &ticket.cancelled) => None,
                result = time::timeout_at(deadline.into(), exchange) => Some(result),
            };
            if !dispatched.get() {
                return Err(not_sent());
            }
            let interrupted = result.is_none();
            match result {
                Some(Ok(Ok(mut reply))) => {
                    if let (Some(reply), Some(id)) = (&mut reply, caller_id) {
                        reply["id"] = id;
                    }
                    Ok(reply)
                }
                Some(Ok(Err(error))) => {
                    self.stop();
                    Err(error.fault())
                }
                None | Some(Err(_)) => {
                    if shape.is_some() && !self.is_closing() {
                        ready.wire.cancel(&ready.session, &ticket.wire_id).await;
                    }
                    Err(if interrupted {
                        Fault::failed(
                            "MCP_UNREACHABLE",
                            "HTTP MCP request ended after dispatch",
                            true,
                        )
                    } else {
                        Failure::TimedOut.fault()
                    })
                }
            }
        })
    }

    fn cancel_alias(
        &self,
        message: &Value,
        deadline: Instant,
        namespace: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Value>, Fault> {
        let alias = message
            .pointer("/params/requestId")
            .filter(|id| rpc::valid_id(id))
            .ok_or_else(rpc::invalid_request)?;
        let state = self.state.lock().unwrap();
        preflight(recheck, cancelled)?;
        if !matches!(state.phase, Phase::Ready(_)) || Instant::now() >= deadline {
            return Err(not_sent());
        }
        let mut targets = state.pending.values().filter(|slot| {
            slot.namespace == namespace
                && slot.caller_id.as_ref() == Some(alias)
                && Instant::now() < slot.deadline
                && !slot.cancelled.load(Ordering::Acquire)
        });
        if let Some(target) = targets.next() {
            if targets.next().is_some() {
                return Err(Fault::rejected(
                    "REQUEST_CONFLICT",
                    "MCP cancellation does not identify a unique pending request",
                ));
            }
            target.cancelled.store(true, Ordering::Release);
        }
        Ok(None)
    }

    fn ticket(
        &self,
        caller_id: Option<Value>,
        deadline: Instant,
        namespace: &str,
    ) -> Result<(Ready, Ticket<'_>, Instant), Fault> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| {
            Fault::rejected("DEVICE_UNAVAILABLE", "MCP request identity is unavailable")
        })?;
        let wire_id = format!("rpc-{:032x}", u128::from_be_bytes(nonce));
        let mut state = self.state.lock().unwrap();
        let Phase::Ready(ready) = &state.phase else {
            return Err(not_sent());
        };
        let ready = ready.clone();
        let deadline = deadline.min(Instant::now() + ready.wire.timeout());
        if state.pending.contains_key(&wire_id) {
            return Err(Fault::rejected(
                "REQUEST_CONFLICT",
                "HTTP MCP request identity is already in use",
            ));
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        state.pending.insert(
            wire_id.clone(),
            Pending {
                caller_id,
                namespace: namespace.to_owned(),
                cancelled: Arc::clone(&cancelled),
                deadline,
            },
        );
        Ok((
            ready,
            Ticket {
                instance: self,
                wire_id,
                cancelled,
            },
            deadline,
        ))
    }

    async fn interrupted(&self, cancelled: &dyn Fn() -> bool, rpc_cancelled: &AtomicBool) {
        while !cancelled() && !rpc_cancelled.load(Ordering::Acquire) && !self.is_closing() {
            time::sleep(TICK).await;
        }
    }

    fn is_closing(&self) -> bool {
        matches!(
            self.state.lock().unwrap().phase,
            Phase::Closing | Phase::Closed(_)
        )
    }

    pub(super) fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        self.mark_closing(&mut state);
    }

    fn mark_closing(&self, state: &mut State) {
        match state.phase {
            Phase::New => state.phase = Phase::Closed(true),
            Phase::Starting | Phase::Ready(_) => state.phase = Phase::Closing,
            Phase::Closing | Phase::Closed(_) => (),
        }
        self.stop_driver.notify_one();
        self.signal();
    }

    fn signal(&self) {
        self.wake_driver.notify_one();
        self.changed.notify_all();
    }

    pub(super) fn cleaned(&self) -> Option<bool> {
        match self.state.lock().unwrap().phase {
            Phase::Closed(clean) => Some(clean),
            _ => None,
        }
    }

    pub(super) fn wait_until_cleaned(
        &self,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        loop {
            if let Phase::Closed(clean) = state.phase {
                return clean;
            }
            if cancelled() || Instant::now() >= deadline {
                return false;
            }
            state = self.changed.wait_timeout(state, TICK).unwrap().0;
        }
    }
}
