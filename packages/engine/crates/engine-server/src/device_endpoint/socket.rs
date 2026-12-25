mod output;
#[cfg(test)]
mod tests;

use std::{collections::HashMap, future::{Future, poll_fn}, sync::Arc, task::Poll, time::Duration};

use futures_util::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header, upgrade,
};
use hyper_util::rt::TokioIo;
use serde_json::{Map, Value};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, oneshot, watch},
    time::{Instant, MissedTickBehavior, interval_at, timeout, timeout_at},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error, Message, Utf8Bytes,
        handshake::server::create_response_with_body,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};
use zeroize::Zeroizing;

use super::{
    Admission, AdmissionError, Authority, Broker, Deadlines, Failure, ProductGeneration, Route,
    SendGate, expired, hello, random_id, stopping, storage, unavailable, wire,
};

const WRITE_BUDGET: Duration = Duration::from_secs(2);
const POLICY: CloseCode = CloseCode::Library(4008);
const TOO_BIG: CloseCode = CloseCode::Library(4009);
const INTERNAL: CloseCode = CloseCode::Library(4011);
type Socket = WebSocketStream<TokioIo<upgrade::Upgraded>>;
type Payload = Result<Map<String, Value>, Failure>;
/// The socket actor asks the dispatching caller for a fresh authority verdict
/// before every first-byte write attempt of a gated request.
type AuthorityAsk = oneshot::Sender<Result<(), Failure>>;

#[derive(Clone)]
pub(super) struct Peer {
    pub(super) endpoint: String,
    pub(super) product: Option<ProductGeneration>,
    pub(super) credential: Arc<Zeroizing<String>>,
    pub(super) connected_at: Instant,
    queue: mpsc::UnboundedSender<Command>,
    /// Control (`exec.yield`) has its own queue: it must not sit behind queued
    /// work, and its admission never depends on a work receipt (DV-32, EW-04).
    control: mpsc::UnboundedSender<Command>,
}

impl Peer {
    /// Test-only construction of a socket peer.
    #[cfg(test)]
    fn fixture(
        endpoint: &str,
        product: Option<ProductGeneration>,
        queue: mpsc::UnboundedSender<Command>,
        control: mpsc::UnboundedSender<Command>,
    ) -> Self {
        Self {
            endpoint: endpoint.to_owned(),
            product,
            credential: Arc::new(Zeroizing::new(String::new())),
            connected_at: Instant::now(),
            queue,
            control,
        }
    }
}

struct Command {
    caller: ProductGeneration,
    id: String,
    text: String,
    pending: Pending,
}

struct Pending {
    reply: oneshot::Sender<Result<Received, Failure>>,
    stage: output::SendState,
    deadlines: Deadlines,
    response_limit: usize,
    authority: Option<mpsc::Sender<AuthorityAsk>>,
}

pub(super) struct Received {
    pub(super) body: Map<String, Value>,
    pub(super) rpc_bytes: Bytes,
}

struct WireReply(Utf8Bytes);

impl AsRef<[u8]> for WireReply {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl Pending {
    fn refuse(self, failure: Failure) {
        let _ = self.reply.send(Err(failure));
    }

    fn deliver(self, frame: wire::DeviceResponse, raw: Utf8Bytes) {
        if self.reply.is_closed() {
            return;
        }
        if raw.len() > self.response_limit {
            self.refuse(Failure::unknown("DEVICE_PROTOCOL_VIOLATION"));
            return;
        }
        let delivery = frame.body
            .map(|body| Received { body, rpc_bytes: Bytes::from_owner(WireReply(raw)) })
            .ok_or_else(|| Failure::unknown("RESULT_UNKNOWN"));
        let _ = self.reply.send(delivery);
    }
}

struct Receipt(output::SendState);

impl Drop for Receipt {
    fn drop(&mut self) {
        self.0.detach();
    }
}

pub(super) async fn call(
    peer: Peer,
    caller: ProductGeneration,
    lane: wire::Lane,
    id: String,
    text: String,
    deadlines: Deadlines,
    response_limit: usize,
    gate: Option<SendGate<'_>>,
) -> Payload {
    exchange(peer, caller, lane, id, text, deadlines, response_limit, gate)
        .await
        .map(|reply| reply.body)
}

pub(super) async fn exchange(
    peer: Peer,
    caller: ProductGeneration,
    lane: wire::Lane,
    id: String,
    text: String,
    deadlines: Deadlines,
    response_limit: usize,
    gate: Option<SendGate<'_>>,
) -> Result<Received, Failure> {
    if Instant::now() >= deadlines.send_by {
        return Err(expired());
    }
    let queue = match lane {
        wire::Lane::Work => peer.queue.clone(),
        wire::Lane::Control => peer.control.clone(),
    };
    let response_limit = response_limit.min(lane.reply_bytes());
    let (reply, mut wait) = oneshot::channel();
    let receipt = Receipt(output::SendState::default());
    let (authority, mut asks) = mpsc::channel(1);
    let command = Command {
        caller,
        id,
        text,
        pending: Pending {
            reply,
            stage: receipt.0.clone(),
            deadlines,
            response_limit,
            authority: gate.is_some().then_some(authority),
        },
    };
    queue.send(command).map_err(|_| unavailable())?;
    // The socket actor asks for a fresh verdict right before it would write the
    // first byte of the queued frame. Answer from this frame, where the Run
    // credential is still borrowed, until the command is settled or dropped.
    let verdicts = async {
        let Some(recheck) = gate else {
            std::future::pending::<()>().await;
            return;
        };
        while let Some(ask) = asks.recv().await {
            let _ = ask.send(recheck().await);
        }
    };
    tokio::pin!(verdicts);
    let result = tokio::select! {
        () = &mut verdicts => Phase::Waited(Ok((&mut wait).await)),
        result = settle(&mut wait, deadlines, &receipt.0) => result,
    };
    match result {
        Phase::UnsentCutoff => Err(expired()),
        Phase::Waited(Ok(Ok(outcome))) => outcome,
        Phase::Waited(_) if receipt.0.detach() => Err(Failure::unknown("RESULT_UNKNOWN")),
        Phase::Waited(_) if Instant::now() >= deadlines.send_by => Err(expired()),
        Phase::Waited(_) => Err(unavailable()),
    }
}

/// The two-phase wait of the original socket exchange: the send cutoff first,
/// then the paired reply budget once the first byte was accepted.
enum Phase {
    /// The send cutoff elapsed while the frame had never been accepted.
    UnsentCutoff,
    /// The raw reply-channel outcome after the applicable deadline phase:
    /// `Elapsed`, then the receiver's `RecvError`, then the paired receipt.
    Waited(
        std::result::Result<
            std::result::Result<Result<Received, Failure>, tokio::sync::oneshot::error::RecvError>,
            tokio::time::error::Elapsed,
        >,
    ),
}

async fn settle(
    wait: &mut oneshot::Receiver<Result<Received, Failure>>,
    deadlines: Deadlines,
    state: &output::SendState,
) -> Phase {
    match timeout_at(deadlines.send_by, &mut *wait).await {
        Err(_) if deadlines.send_by < deadlines.reply_by => {
            // Detachment and the socket's first-byte acceptance share a lock.
            // Once a byte was accepted, give the same paired receipt its full budget.
            if !state.detach() {
                return Phase::UnsentCutoff;
            }
            Phase::Waited(timeout_at(deadlines.reply_by, &mut *wait).await)
        }
        result => Phase::Waited(result),
    }
}

impl<A: Authority> Broker<A> {
    pub(crate) fn connect(
        self: &Arc<Self>,
        mut request: Request<Incoming>,
    ) -> Response<Full<Bytes>> {
        if request.method() != Method::GET
            || request.uri().path() != wire::CONNECT
            || request.uri().query().is_some()
            || request.uri().authority().is_some()
            || request.headers().contains_key(header::TRANSFER_ENCODING)
            || request
                .headers()
                .get(header::CONTENT_LENGTH)
                .is_some_and(|len| len != "0")
            || [
                header::SEC_WEBSOCKET_KEY,
                header::SEC_WEBSOCKET_VERSION,
                header::UPGRADE,
            ]
            .iter()
            .any(|name| request.headers().get_all(name).iter().count() != 1)
        {
            return super::rpc::reject(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
        }
        if *self.shutdown.borrow() || !self.authority.has_keyring() {
            return super::rpc::reject(StatusCode::SERVICE_UNAVAILABLE, "DEVICE_UNAVAILABLE");
        }
        let Ok(slot) = self.connections.clone().try_acquire_owned() else {
            return super::rpc::reject(StatusCode::SERVICE_UNAVAILABLE, "RESOURCE_EXHAUSTED");
        };
        let Ok(response) = create_response_with_body(&request, Full::<Bytes>::default) else {
            return super::rpc::reject(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
        };
        let upgraded = upgrade::on(&mut request);
        let broker = self.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let mut stop = broker.shutdown.clone();
            let stream = tokio::select! {
                biased;
                () = stopping(&mut stop) => return,
                result = timeout(wire::HELLO_TIMEOUT, upgraded) => match result {
                    Ok(Ok(stream)) => stream,
                    _ => return,
                },
            };
            broker.serve_peer(TokioIo::new(stream), stop).await;
        });
        response
    }

    async fn serve_peer(
        &self,
        mut stream: TokioIo<upgrade::Upgraded>,
        mut stop: watch::Receiver<bool>,
    ) {
        let at = Instant::now() + wire::HELLO_TIMEOUT;
        let first = tokio::select! {
            biased;
            () = stopping(&mut stop) => return,
            result = timeout_at(at, hello::read_message(&mut stream)) => match result {
                Ok(Ok(message)) => message,
                Ok(Err(error @ (hello::Error::Policy | hello::Error::TooBig))) => {
                    let mut socket = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config(wire::HELLO_BYTES))).await;
                    return close(&mut socket, if matches!(error, hello::Error::TooBig) { TOO_BIG } else { POLICY }).await;
                }
                _ => return,
            },
        };
        let mut socket = WebSocketStream::from_partially_read(
            stream,
            first,
            Role::Server,
            Some(config(wire::HELLO_BYTES)),
        )
        .await;
        let hello = match timeout_at(at, socket.next()).await {
            Ok(Some(Ok(Message::Text(raw)))) => match wire::Hello::decode(raw.as_bytes()) {
                Ok(hello) => hello,
                Err(()) => return close(&mut socket, POLICY).await,
            },
            Ok(Some(Err(Error::Capacity(_)))) => return close(&mut socket, TOO_BIG).await,
            Ok(Some(Err(Error::Protocol(_)) | Ok(Message::Binary(_)))) => {
                return close(&mut socket, POLICY).await;
            }
            _ => return,
        };
        let (route, credential) = tokio::select! {
            biased;
            () = stopping(&mut stop) => return,
            result = timeout_at(at, self.admit_peer(hello)) => match result {
                Ok(Ok(admission)) => admission,
                Ok(Err(AdmissionError::Rejected)) => return close(&mut socket, POLICY).await,
                _ => return close(&mut socket, INTERNAL).await,
            },
        };
        // The first codec was given exactly the hello message, so into_inner
        // preserves any later bytes still buffered in the upgraded stream.
        let mut socket = WebSocketStream::from_raw_socket(
            socket.into_inner(),
            Role::Server,
            Some(config(wire::MCP_REPLY_BYTES)),
        )
        .await;
        if let Some(code) = self
            .connected(&mut socket, &route, credential, &mut stop, at)
            .await
        {
            close(&mut socket, code).await;
        }
        let _ = timeout(
            super::STORAGE_BUDGET,
            self.authority
                .release(&route.endpoint, &route.connection_id),
        )
        .await;
    }

    async fn admit_peer(
        &self,
        hello: wire::Hello,
    ) -> Result<(Route, Zeroizing<String>), AdmissionError> {
        let (registration, generation) = match hello.proof {
            wire::HelloProof::Product(token) => {
                let product = storage(self.authority.authenticate(&token)).await?;
                let generation = product.generation.clone();
                (super::Registration::Product(product), Some(generation))
            }
            wire::HelloProof::Independent(digest) => (super::Registration::Independent(digest), None),
        };
        let credential =
            Zeroizing::new(random_id("", 32).map_err(|_| AdmissionError::Unavailable)?);
        let admission = Admission {
            proposed_endpoint: random_id("dep_", 24).map_err(|_| AdmissionError::Unavailable)?,
            existing_endpoint: hello.endpoint,
            connection_id: random_id("dcn_", 24).map_err(|_| AdmissionError::Unavailable)?,
            device_id: hello.device_id,
            runtime_instance_id: hello.runtime_instance_id,
            owner_node_id: self.node_id.clone(),
            rpc_origin: self.rpc_origin.clone(),
            sealed_credential: self.authority.seal_route(&credential)?,
            registration,
        };
        let expected = (
            admission.connection_id.clone(),
            admission.device_id.clone(),
            admission.runtime_instance_id.clone(),
        );
        let route = storage(self.authority.admit(admission)).await?;
        if !wire::endpoint(&route.endpoint)
            || route.owner_node_id != self.node_id
            || route.rpc_origin != self.rpc_origin
            || route.product != generation
            || (
                route.connection_id.as_str(),
                route.device_id.as_str(),
                route.runtime_instance_id.as_str(),
            ) != (
                expected.0.as_str(),
                expected.1.as_str(),
                expected.2.as_str(),
            )
        {
            return Err(AdmissionError::Unavailable);
        }
        Ok((route, credential))
    }

    async fn connected(
        &self,
        socket: &mut Socket,
        route: &Route,
        credential: Zeroizing<String>,
        stop: &mut watch::Receiver<bool>,
        hello_deadline: Instant,
    ) -> Option<CloseCode> {
        let Ok(ack) = wire::encode(&wire::Connected::new(&route.endpoint, &route.connection_id))
        else {
            return Some(INTERNAL);
        };
        let (queue, inbox) = mpsc::unbounded_channel();
        let (control, controls) = mpsc::unbounded_channel();
        {
            let Ok(mut sockets) = self.sockets.lock() else {
                return Some(INTERNAL);
            };
            sockets.insert(
                route.connection_id.clone(),
                Peer {
                    endpoint: route.endpoint.clone(),
                    product: route.product.clone(),
                    credential: Arc::new(credential),
                    connected_at: Instant::now(),
                    queue,
                    control,
                },
            );
        }
        // Dispatches may queue while connected is flushed. They cannot reach
        // the device before it, and failed ack writes leave them unsent.
        let closed = if write(socket, Message::Text(ack.into()), hello_deadline).await {
            self.active(socket, route, inbox, controls, stop).await
        } else {
            None
        };
        if let Ok(mut sockets) = self.sockets.lock() {
            sockets.remove(&route.connection_id);
        }
        closed
    }

    async fn active(
        &self,
        socket: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
        route: &Route,
        mut inbox: mpsc::UnboundedReceiver<Command>,
        mut controls: mpsc::UnboundedReceiver<Command>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<CloseCode> {
        let mut pending = HashMap::<String, Pending>::new();
        let mut last_received = Instant::now();
        let mut auth_deadline = last_received + wire::AUTH_MAX_STALENESS;
        let mut heartbeat = interval_at(last_received + wire::HEARTBEAT, wire::HEARTBEAT);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = stopping(stop) => return Some(CloseCode::Away),
                _ = tokio::time::sleep_until(auth_deadline.min(last_received + wire::IDLE_TIMEOUT)) => return Some(INTERNAL),
                _ = heartbeat.tick() => {
                    let sampled = Instant::now();
                    let bound = auth_deadline.min(sampled + super::STORAGE_BUDGET);
                    let renewal = tokio::select! {
                        biased;
                        () = stopping(stop) => return Some(CloseCode::Away),
                        result = timeout_at(bound, self.authority.renew(route)) => result,
                    };
                    match renewal {
                        Ok(Ok(true)) => auth_deadline = sampled + wire::AUTH_MAX_STALENESS,
                        Ok(Ok(false) | Err(AdmissionError::Rejected)) => return Some(POLICY),
                        _ => return Some(INTERNAL),
                    }
                    let now = Instant::now();
                    // A caller's deadline retires only its own receipt.
                    // The transport uses fresh IDs and can ignore any late response.
                    pending.retain(|_, item| item.deadlines.reply_by > now && !item.reply.is_closed());
                    if !write(socket, Message::Ping(Bytes::new()), auth_deadline).await { return None; }
                }
                message = socket.next() => {
                    last_received = Instant::now();
                    match message {
                        Some(Ok(Message::Text(raw))) => {
                            let Ok(frame) = wire::DeviceResponse::decode(raw.as_bytes()) else { return Some(POLICY) };
                            if let Some(item) = pending.remove(&frame.id) {
                                item.deliver(frame, raw);
                            }
                        }
                        Some(Ok(Message::Ping(_))) => {
                            // Tungstenite queues the required pong when reading the ping.
                            if !matches!(timeout(WRITE_BUDGET, socket.flush()).await, Ok(Ok(()))) { return None; }
                        }
                        Some(Ok(Message::Pong(_))) => (),
                        Some(Ok(Message::Close(_))) => {
                            let _ = timeout(WRITE_BUDGET, socket.flush()).await;
                            return None;
                        }
                        Some(Err(Error::Capacity(_))) => return Some(TOO_BIG),
                        Some(Err(Error::Protocol(_)) | Ok(Message::Binary(_))) => return Some(POLICY),
                        _ => return None,
                    }
                }
                command = controls.recv() => {
                    let Some(command) = command else { return Some(CloseCode::Away) };
                    match self.accepted(socket.get_mut(), route, command, &mut pending, &mut auth_deadline, stop).await {
                        Dispatch::Started | Dispatch::Skipped => (),
                        Dispatch::Close(code) => return code,
                    }
                }
                command = inbox.recv() => {
                    let Some(command) = command else { return Some(CloseCode::Away) };
                    match self.accepted(socket.get_mut(), route, command, &mut pending, &mut auth_deadline, stop).await {
                        Dispatch::Started | Dispatch::Skipped => (),
                        Dispatch::Close(code) => return code,
                    }
                }
            }
        }
    }

    /// Refuse a repeated id, then write one admitted frame. The write holds the
    /// socket until it settles; a frame whose caller already gave up keeps its
    /// registered place until the paired receipt or the reply budget ends it.
    async fn accepted(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        route: &Route,
        command: Command,
        pending: &mut HashMap<String, Pending>,
        auth_deadline: &mut Instant,
        stop: &mut watch::Receiver<bool>,
    ) -> Dispatch {
        if pending.contains_key(&command.id) {
            command.pending.refuse(Failure::refused("REQUEST_CONFLICT"));
            return Dispatch::Skipped;
        }
        // This actor owns the socket. The acknowledgement and every control
        // write were flushed before entering this branch.
        self.send_command(stream, route, command, pending, auth_deadline, stop)
            .await
    }

    async fn send_command(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        route: &Route,
        command: Command,
        pending: &mut HashMap<String, Pending>,
        auth_deadline: &mut Instant,
        stop: &mut watch::Receiver<bool>,
    ) -> Dispatch {
        use output::FirstWrite;
        use tokio::time::sleep_until;

        let Command { caller, id, text, pending: mut item } = command;
        let Some(frame) = output::Frame::new(&text) else {
            item.refuse(unavailable());
            return Dispatch::Close(Some(INTERNAL));
        };
        let send_by = item.deadlines.send_by;
        let mut write_deadline = None;
        let (accepted, bound) = loop {
            let sampled = Instant::now();
            let bound = send_by.min(*auth_deadline);
            let bound = write_deadline.map_or(bound, |write_at| bound.min(write_at));
            let current = tokio::select! {
                biased;
                () = stopping(stop) => return Dispatch::Close(Some(CloseCode::Away)),
                () = item.reply.closed() => return Dispatch::Skipped,
                result = self.load(&route.endpoint, &caller, bound) => result,
            };
            if Instant::now() >= send_by {
                item.refuse(expired());
                return Dispatch::Skipped;
            }
            let Ok(current) = current else {
                // Caller revocation must not tear down a shared socket. No bytes
                // are sent and only successful checks extend its auth deadline.
                item.refuse(unavailable());
                return Dispatch::Skipped;
            };
            if current.connection_id != route.connection_id
                || current.runtime_instance_id != route.runtime_instance_id
                || current.owner_node_id != self.node_id
                || current.device_id != route.device_id
                || current.product != route.product
            {
                item.refuse(unavailable());
                return Dispatch::Close(Some(POLICY));
            }
            *auth_deadline = sampled + wire::AUTH_MAX_STALENESS;
            let write_at = *write_deadline.get_or_insert_with(|| Instant::now() + WRITE_BUDGET);
            let bound = send_by.min(*auth_deadline).min(write_at);
            // A gated request re-verifies its dispatch authority at the send
            // head: the frame may have waited behind other commands since the
            // caller admitted it, and a Run credential replaced in that window
            // must refuse the bytes instead of executing them.
            if let Some(authority) = item.authority.clone() {
                let (ask, verdict) = oneshot::channel();
                let asked = tokio::select! {
                    biased;
                    () = stopping(stop) => return Dispatch::Close(Some(CloseCode::Away)),
                    () = item.reply.closed() => return Dispatch::Skipped,
                    () = sleep_until(bound) => None,
                    asked = authority.send(ask) => Some(asked),
                };
                let verdict = match asked {
                    Some(Ok(())) => tokio::select! {
                        biased;
                        () = stopping(stop) => return Dispatch::Close(Some(CloseCode::Away)),
                        () = item.reply.closed() => return Dispatch::Skipped,
                        () = sleep_until(bound) => None,
                        verdict = verdict => Some(verdict),
                    },
                    Some(Err(_)) => return Dispatch::Skipped,
                    None => None,
                };
                match verdict {
                    Some(Ok(Ok(()))) => (),
                    Some(Ok(Err(failure))) => {
                        item.refuse(failure);
                        return Dispatch::Skipped;
                    }
                    Some(Err(_)) => return Dispatch::Skipped,
                    None => {
                        item.refuse(expired());
                        return Dispatch::Skipped;
                    }
                }
            }
            let first = tokio::select! {
                biased;
                () = stopping(stop) => return Dispatch::Close(Some(CloseCode::Away)),
                () = item.reply.closed() => return Dispatch::Skipped,
                () = sleep_until(bound) => FirstWrite::TimedOut,
                first = frame.first_write(stream, &item.stage, bound) => first,
            };
            match first {
                FirstWrite::Accepted(count) => break (count, bound),
                FirstWrite::Recheck => (),
                FirstWrite::Detached => return Dispatch::Skipped,
                FirstWrite::TimedOut if Instant::now() >= send_by => {
                    item.refuse(expired());
                    return Dispatch::Skipped;
                }
                FirstWrite::TimedOut | FirstWrite::Closed => return Dispatch::Close(None),
            }
        };

        // Close the byte stream on any incomplete write. A close frame would
        // otherwise be interpreted as the tail of the unfinished request.
        let complete = tokio::select! {
            biased;
            () = stopping(stop) => false,
            () = item.reply.closed() => false,
            () = sleep_until(bound) => false,
            result = frame.finish(stream, accepted, bound) => result.is_ok(),
        };
        if complete {
            // The whole frame is on the wire. From here the place and bytes are
            // owned by the route, never by the caller's patience: only the
            // paired receipt, the reply budget or the socket itself ends them
            // (EW-04, DE-06).
            pending.insert(id, item);
            Dispatch::Started
        } else {
            Dispatch::Close(None)
        }
    }
}

enum Dispatch {
    Started,
    Skipped,
    Close(Option<CloseCode>),
}

fn config(max_message: usize) -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(8 * 1024)
        .write_buffer_size(0)
        .max_write_buffer_size(wire::FRAME_BYTES + 14)
        .max_message_size(Some(max_message))
        .max_frame_size(Some(max_message))
}

async fn write(
    socket: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    message: Message,
    deadline: Instant,
) -> bool {
    let deadline = deadline.min(Instant::now() + WRITE_BUDGET);
    let mut send = std::pin::pin!(socket.send(message));
    tokio::select! {
        biased;
        () = tokio::time::sleep_until(deadline) => false,
        finished = poll_fn(|cx| {
            if Instant::now() >= deadline {
                return Poll::Ready(false);
            }
            send.as_mut().poll(cx).map(|result| result.is_ok())
        }) => finished,
    }
}

async fn close(socket: &mut Socket, code: CloseCode) {
    let _ = timeout(
        WRITE_BUDGET,
        socket.close(Some(CloseFrame {
            code,
            reason: "".into(),
        })),
    )
    .await;
}
