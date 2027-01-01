use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex, Weak, atomic::{AtomicUsize, Ordering}},
    task::Poll,
    time::Duration,
};

use redis::{
    AsyncConnectionConfig, Cmd, ConnectionAddr, ConnectionInfo, FromRedisValue, Pipeline,
    ProtocolVersion, RedisConnectionInfo, ScriptInvocation, aio::MultiplexedConnection,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout_at},
};

use crate::message_bus::{BusError, live::McpPutPermit};

use super::{dns::Resolver, hints};

#[cfg(test)]
mod tests;

pub(super) const COMMAND_BUDGET: Duration = Duration::from_secs(2);
const READ_SLOTS: usize = 3;
const CONNECTION_SLOTS: usize = READ_SLOTS + 5;

/// One process-owned factory, with seven command connections and one Pub/Sub
/// connection. Observation lanes reuse compatible idle sockets while keeping
/// their own admission limits. Run hints and probes have dedicated sockets.
pub(super) struct Connection {
    info: ConnectionInfo,
    resolver: Resolver,
    read: Pool,
    publish: Pool,
    lease: Pool,
    observation_capacity: Arc<Semaphore>,
    control: Pool,
    probe: Pool,
    capacity: Arc<Semaphore>,
    hint_slot: Arc<Semaphore>,
    hint: Mutex<Weak<Mutex<Option<HintTransport>>>>,
    stopping: watch::Sender<bool>,
}

#[derive(Clone, Copy)]
pub(super) enum Lane {
    Read,
    Publish,
    Lease,
    Control,
    Probe,
}

pub(super) enum Request<'a> {
    Script(ScriptInvocation<'a>),
    Command(Cmd),
    Pipeline(Pipeline),
}

impl Connection {
    pub(super) fn new(client: redis::Client, stopping: watch::Sender<bool>) -> Self {
        let observation_sockets = Arc::new(Mutex::new(Vec::with_capacity(READ_SLOTS + 2)));
        Self {
            info: client.get_connection_info().clone(),
            resolver: Resolver::new(),
            read: Pool::new(READ_SLOTS, observation_sockets.clone()),
            publish: Pool::new(1, observation_sockets.clone()),
            lease: Pool::new(1, observation_sockets),
            observation_capacity: Arc::new(Semaphore::new(READ_SLOTS + 2)),
            control: Pool::dedicated(),
            probe: Pool::dedicated(),
            capacity: Arc::new(Semaphore::new(CONNECTION_SLOTS)),
            hint_slot: Arc::new(Semaphore::new(1)),
            hint: Mutex::new(Weak::new()),
            stopping,
        }
    }

    pub(super) fn close(&self) {
        self.stopping.send_replace(true);
        self.capacity.close();
        self.observation_capacity.close();
        for pool in [
            &self.read,
            &self.publish,
            &self.lease,
            &self.control,
            &self.probe,
        ] {
            pool.close();
        }
        if let Some(hint) = self.hint.lock().expect("hint connection lock").upgrade() {
            hint.lock().expect("hint transport lock").take();
        }
    }

    pub(super) async fn run<T: FromRedisValue>(
        &self,
        lane: Lane,
        request: Request<'_>,
    ) -> Result<T, BusError> {
        self.run_admitted(lane, request, None)
            .await
            .map(|result| result.expect("unguarded Redis request"))
    }

    pub(super) async fn run_admitted<T: FromRedisValue>(
        &self,
        lane: Lane,
        request: Request<'_>,
        permit: Option<&McpPutPermit>,
    ) -> Result<Option<T>, BusError> {
        let deadline = Instant::now() + COMMAND_BUDGET;
        let pool = match lane {
            Lane::Read => &self.read,
            Lane::Publish => &self.publish,
            Lane::Lease => &self.lease,
            Lane::Control => &self.control,
            Lane::Probe => &self.probe,
        };
        let observation = match lane {
            Lane::Read | Lane::Publish | Lane::Lease => Some(&self.observation_capacity),
            Lane::Control | Lane::Probe => None,
        };
        let mut stopping = self.stopping.subscribe();
        let work = async {
            if self.capacity.available_permits() == 0 {
                return Err(BusError::AtCapacity);
            }
            // Exclusive commands, guarded writes and probes keep their original cancellation boundary.
            if observation.is_some() && permit.is_none() && let Request::Script(script) = request {
                return self.script(pool, script, deadline).await.map(Some);
            }
            let mut lease = pool.acquire(&self.capacity, observation).await?;
            // The driver owns the socket. On cancellation it closes before the
            // slot is returned, even if Redis is still processing the command.
            let mut socket = match lease.socket.take() {
                Some(socket) => socket,
                None => {
                    self.connect(
                        &self.info,
                        AsyncConnectionConfig::new(),
                        deadline,
                        &lease.permit,
                    )
                    .await?
                }
            };
            if *self.stopping.borrow() {
                return Err(BusError::Unavailable);
            }
            // Admit a guarded write only once the transport is ready.
            let result = if permit.is_some_and(|permit| !permit.try_admit()) {
                None
            } else {
                Some(socket.request(request).await?)
            };
            let open = self.stopping.borrow();
            if *open {
                return Err(BusError::Unavailable);
            }
            pool.recycle(socket);
            Ok(result)
        };
        tokio::select! {
            biased;
            _ = hints::closed(&mut stopping) => Err(BusError::Unavailable),
            result = timeout_at(deadline, work) => result.map_err(|_| BusError::Unavailable)?,
        }
    }

    // Only non-blocking observation scripts may share a flight. Each caller
    // drives its own command future and retains its original deadline. The
    // socket driver is polled by one live caller at a time, so dropping that
    // caller hands polling to a peer without spawning a detached worker.
    async fn script<T: FromRedisValue>(
        &self,
        pool: &Pool,
        script: ScriptInvocation<'_>,
        deadline: Instant,
    ) -> Result<T, BusError> {
        let group = pool.join_scripts();
        let shared = group.socket.get_or_init(|| async {
            let mut lease = pool.acquire(&self.capacity, Some(&self.observation_capacity)).await?;
            let socket = match lease.socket.take() {
                Some(socket) => socket,
                None => self.connect(&self.info, AsyncConnectionConfig::new(), deadline, &lease.permit).await?,
            };
            Ok(Flight {
                commands: socket.commands.clone(),
                driver: tokio::sync::Mutex::new(Some(socket)),
                permit: lease.permit,
            })
        }).await.as_ref().map_err(|error| *error)?;
        if *self.stopping.borrow() {
            return Err(BusError::Unavailable);
        }
        let mut commands = shared.commands.clone();
        let result = tokio::select! {
            reply = script.invoke_async(&mut commands) => reply.map_err(|_| BusError::Unavailable)?,
            () = async {
                let mut transport = shared.driver.lock().await;
                if let Some(socket) = transport.as_mut() {
                    socket.driver.as_mut().await;
                    *transport = None;
                }
            } => return Err(BusError::Unavailable),
        };
        let stopping = self.stopping.borrow();
        if *stopping {
            return Err(BusError::Unavailable);
        }
        group.completed.fetch_add(1, Ordering::Relaxed);
        if let Some(group) = Arc::into_inner(group)
            && group.completed.into_inner() == group.members.into_inner()
            && let Some(Ok(flight)) = group.socket.into_inner()
        {
            // Any cancellation or error discards the socket after the other
            // borrowers leave. Never return a connection with unread replies.
            if let Some(socket) = flight.driver.into_inner() {
                pool.recycle(socket);
            }
            drop(flight.permit);
        }
        Ok(result)
    }

    pub(super) async fn subscribe(
        &self,
        channels: &[&str],
        config: AsyncConnectionConfig,
    ) -> Result<HintConnection, BusError> {
        let deadline = Instant::now() + COMMAND_BUDGET;
        let mut info = self.info.clone();
        info.redis.protocol = ProtocolVersion::RESP3;
        let mut stopping = self.stopping.subscribe();
        let work = async {
            let lane = try_acquire(&self.hint_slot)?;
            let permit = Arc::new(ConnectionPermit::new(try_acquire(&self.capacity)?, lane));
            let mut socket = self.connect(&info, config, deadline, &permit).await?;
            if *self.stopping.borrow() {
                return Err(BusError::Unavailable);
            }
            for channel in channels {
                let mut command = redis::cmd("SUBSCRIBE");
                command.arg(channel);
                socket.request::<()>(Request::Command(command)).await?;
            }
            let open = self.stopping.borrow();
            if *open {
                return Err(BusError::Unavailable);
            }
            let transport = Arc::new(Mutex::new(Some(HintTransport {
                socket,
                _permit: permit,
            })));
            *self.hint.lock().expect("hint connection lock") = Arc::downgrade(&transport);
            Ok(HintConnection { transport })
        };
        tokio::select! {
            biased;
            _ = hints::closed(&mut stopping) => Err(BusError::Unavailable),
            result = timeout_at(deadline, work) => result.map_err(|_| BusError::Unavailable)?,
        }
    }

    async fn connect(
        &self,
        info: &ConnectionInfo,
        config: AsyncConnectionConfig,
        deadline: Instant,
        permit: &Arc<ConnectionPermit>,
    ) -> Result<Socket, BusError> {
        match &info.addr {
            ConnectionAddr::Tcp(host, port) => {
                let addresses = self.resolver.resolve(host, *port, deadline, permit).await?;
                let stream = TcpStream::connect(addresses.as_slice())
                    .await
                    .map_err(|_| BusError::Unavailable)?;
                stream
                    .set_nodelay(true)
                    .map_err(|_| BusError::Unavailable)?;
                Socket::open(&info.redis, config, stream).await
            }
            #[cfg(unix)]
            ConnectionAddr::Unix(path) => {
                let stream = tokio::net::UnixStream::connect(path)
                    .await
                    .map_err(|_| BusError::Unavailable)?;
                Socket::open(&info.redis, config, stream).await
            }
            _ => Err(BusError::Unavailable),
        }
    }
}

// A fixed membership cap bounds outstanding replies on each socket. The
// pool retains no strong reference, even during connection establishment.
#[derive(Default)]
struct Scripts {
    members: AtomicUsize,
    completed: AtomicUsize,
    socket: tokio::sync::OnceCell<Result<Flight, BusError>>,
}

struct Flight {
    commands: MultiplexedConnection,
    driver: tokio::sync::Mutex<Option<Socket>>,
    permit: Arc<ConnectionPermit>,
}

struct Pool {
    scripts: Mutex<Weak<Scripts>>,
    sockets: Arc<Mutex<Vec<Socket>>>,
    slots: Arc<Semaphore>,
}

impl Pool {
    fn join_scripts(&self) -> Arc<Scripts> {
        const MAX_IN_FLIGHT: usize = 16;
        let mut open = self.scripts.lock().expect("script group lock");
        let group = open.upgrade().unwrap_or_default();
        let size = group.members.fetch_add(1, Ordering::Relaxed) + 1;
        *open = if size == MAX_IN_FLIGHT { Weak::new() } else { Arc::downgrade(&group) };
        group
    }

    fn new(capacity: usize, sockets: Arc<Mutex<Vec<Socket>>>) -> Self {
        Self {
            scripts: Mutex::default(),
            sockets,
            slots: Arc::new(Semaphore::new(capacity)),
        }
    }

    fn dedicated() -> Self {
        Self::new(1, Arc::new(Mutex::new(Vec::with_capacity(1))))
    }

    async fn acquire(
        &self,
        capacity: &Arc<Semaphore>,
        observation: Option<&Arc<Semaphore>>,
    ) -> Result<PoolLease, BusError> {
        if let Some(observation) = observation
            && let Some(lease) = self.borrow_idle(capacity, observation)?
        {
            return Ok(lease);
        }
        let lane = crate::bench_trace::timed(crate::bench_trace::WaitKind::RedisSlot, self.slots.clone().acquire_owned())
            .await
            .map_err(|_| BusError::Unavailable)?;
        // A busy observation pool can still have dedicated factory slots free.
        // Wait for this pool within the request's original command deadline.
        let observation = match observation {
            Some(slots) => Some(
                crate::bench_trace::timed(crate::bench_trace::WaitKind::RedisCapacity, slots.clone().acquire_owned())
                    .await
                    .map_err(|_| BusError::Unavailable)?,
            ),
            None => None,
        };
        let mut permit = ConnectionPermit::new(try_acquire(capacity)?, lane);
        permit._observation = observation;
        let socket = self.sockets.lock().expect("connection pool lock").pop();
        Ok(PoolLease {
            socket,
            permit: Arc::new(permit),
        })
    }

    fn borrow_idle(
        &self,
        capacity: &Arc<Semaphore>,
        observation: &Arc<Semaphore>,
    ) -> Result<Option<PoolLease>, BusError> {
        let mut sockets = self.sockets.lock().expect("connection pool lock");
        if sockets.is_empty() {
            return Ok(None);
        }
        let observation = match try_acquire(observation) {
            Ok(permit) => permit,
            Err(BusError::AtCapacity) => return Ok(None),
            Err(error) => return Err(error),
        };
        let permit = ConnectionPermit {
            _capacity: try_acquire(capacity)?,
            _observation: Some(observation),
            _lane: None,
        };
        Ok(Some(PoolLease {
            socket: sockets.pop(),
            permit: Arc::new(permit),
        }))
    }

    fn recycle(&self, socket: Socket) {
        self.sockets
            .lock()
            .expect("connection pool lock")
            .push(socket);
    }

    fn close(&self) {
        self.slots.close();
        self.sockets.lock().expect("connection pool lock").clear();
    }
}

struct PoolLease {
    socket: Option<Socket>,
    permit: Arc<ConnectionPermit>,
}

pub(super) struct ConnectionPermit {
    // Return the factory slot before allowing another borrower in the same lane.
    _capacity: OwnedSemaphorePermit,
    _observation: Option<OwnedSemaphorePermit>,
    _lane: Option<OwnedSemaphorePermit>,
}

impl ConnectionPermit {
    pub(super) fn new(capacity: OwnedSemaphorePermit, lane: OwnedSemaphorePermit) -> Self {
        Self {
            _capacity: capacity,
            _observation: None,
            _lane: Some(lane),
        }
    }
}

fn try_acquire(slots: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, BusError> {
    slots
        .clone()
        .try_acquire_owned()
        .map_err(|error| match error {
            tokio::sync::TryAcquireError::Closed => BusError::Unavailable,
            tokio::sync::TryAcquireError::NoPermits => BusError::AtCapacity,
        })
}

struct Socket {
    commands: MultiplexedConnection,
    driver: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl Socket {
    async fn open<S>(
        info: &RedisConnectionInfo,
        config: AsyncConnectionConfig,
        stream: S,
    ) -> Result<Self, BusError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (commands, driver) = MultiplexedConnection::new_with_config(info, stream, config)
            .await
            .map_err(|_| BusError::Unavailable)?;
        Ok(Self {
            commands,
            driver: Box::pin(driver),
        })
    }

    async fn request<T: FromRedisValue>(&mut self, request: Request<'_>) -> Result<T, BusError> {
        let request = async {
            match request {
                Request::Script(script) => script.invoke_async(&mut self.commands).await,
                Request::Command(command) => command.query_async(&mut self.commands).await,
                Request::Pipeline(pipeline) => pipeline.query_async(&mut self.commands).await,
            }
        };
        tokio::select! {
            result = request => result.map_err(|_| BusError::Unavailable),
            _ = &mut self.driver => Err(BusError::Unavailable),
        }
    }
}

pub(super) struct HintConnection {
    transport: Arc<Mutex<Option<HintTransport>>>,
}

struct HintTransport {
    socket: Socket,
    _permit: Arc<ConnectionPermit>,
}

impl HintConnection {
    pub(super) async fn wait_disconnect(&mut self) {
        poll_fn(|context| {
            let mut transport = self.transport.lock().expect("hint transport lock");
            match transport.as_mut() {
                Some(transport) => transport.socket.driver.as_mut().poll(context),
                None => Poll::Ready(()),
            }
        })
        .await;
    }
}
