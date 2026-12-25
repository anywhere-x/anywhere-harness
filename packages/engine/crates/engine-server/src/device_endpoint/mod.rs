//! DE-01..DE-06 reverse Device transport. The SQL integration owns binding,
//! generation, expiry and authorization. This broker owns only live sockets.

mod clock;
mod hello;
mod receipt;
mod rpc;
mod socket;
mod wire;

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Map, Value};
use tokio::{
    sync::{Semaphore, watch},
    time::{Instant, timeout, timeout_at},
};
use zeroize::Zeroizing;

pub(crate) use clock::{OwnerClock, SendDeadline};
pub(crate) use receipt::capability_keys_match;
pub(crate) use rpc::RpcOrigin;
pub(crate) use wire::{CONNECT, Certainty, DISPATCH, DispatchStage, Failure, Path};

/// Durable dispatch authority the sender re-verifies immediately before the
/// frame is written to the Device. The verdict is awaited at the send head, so
/// a Run credential that was replaced or released while the request waited in
/// a queue refuses the dispatch as `not_sent/not_executed` (L-06, L-09, DE-05).
/// The credential itself never travels on any wire.
pub(crate) type SendGate<'a> =
    &'a (dyn Fn() -> anywhere_engine_core::PortFuture<'a, Result<(), Failure>> + Send + Sync);

const STORAGE_BUDGET: Duration = Duration::from_secs(2);

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProductGeneration {
    pub(crate) id: String,
    pub(crate) auth_version: i64,
    pub(crate) key_version: i64,
}

pub(crate) struct VerifiedProduct {
    pub(crate) generation: ProductGeneration,
    pub(crate) expires_at: f64,
}

/// A read of the unexpired route joined to the current enabled product.
#[derive(Clone)]
pub(crate) struct Route {
    pub(crate) endpoint: String,
    pub(crate) connection_id: String,
    pub(crate) device_id: String,
    pub(crate) runtime_instance_id: String,
    pub(crate) owner_node_id: String,
    pub(crate) rpc_origin: RpcOrigin,
    pub(crate) sealed_credential: Value,
    pub(crate) product: Option<ProductGeneration>,
}

pub(crate) enum Registration {
    Product(VerifiedProduct),
    Independent([u8; 32]),
}

pub(crate) struct Admission {
    pub(crate) proposed_endpoint: String,
    pub(crate) existing_endpoint: Option<String>,
    pub(crate) connection_id: String,
    pub(crate) device_id: String,
    pub(crate) runtime_instance_id: String,
    pub(crate) owner_node_id: String,
    pub(crate) rpc_origin: RpcOrigin,
    pub(crate) sealed_credential: Value,
    pub(crate) registration: Registration,
}

#[derive(Clone, Copy)]
pub(crate) enum AdmissionError {
    /// Explicit bad credentials, revoked product, or a binding owned by a different identity.
    Rejected,
    /// Storage, keyring, or a deadline could not establish authorization.
    Unavailable,
}

/// Contract for the DB-03 integration. New admission verifies original product
/// versions and JWT expiry in the same transaction as binding and replacement.
/// Existing connections compare only the original versions and current status.
/// Route lookup/renewal use database time and compare the connection generation.
/// No returned object owns a SQL transaction while sending to the socket.
pub(crate) trait Authority: Send + Sync + 'static {
    fn has_keyring(&self) -> bool;
    fn seal_route(&self, value: &str) -> Result<Value, AdmissionError>;
    fn open_route(&self, value: &Value) -> Result<Zeroizing<String>, AdmissionError>;
    fn authenticate(
        &self,
        jwt: &str,
    ) -> impl Future<Output = Result<VerifiedProduct, AdmissionError>> + Send;
    fn admit(
        &self,
        request: Admission,
    ) -> impl Future<Output = Result<Route, AdmissionError>> + Send;
    fn current(
        &self,
        endpoint: &str,
        caller: &ProductGeneration,
    ) -> impl Future<Output = Result<Option<Route>, AdmissionError>> + Send;
    fn renew(&self, route: &Route) -> impl Future<Output = Result<bool, AdmissionError>> + Send;
    fn release(&self, endpoint: &str, connection_id: &str) -> impl Future<Output = ()> + Send;
}

pub(crate) struct Broker<A> {
    authority: A,
    node_id: String,
    rpc_origin: RpcOrigin,
    contract_digest: &'static str,
    shutdown: watch::Receiver<bool>,
    connections: Arc<Semaphore>,
    sockets: Mutex<HashMap<String, socket::Peer>>,
    rpc: reqwest::Client,
    rpc_activity: rpc::Activity,
}

/// An observation is bound to the connection and Runtime which produced it.
/// Keep the generation with the stream id through next/close and never migrate it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Generation {
    pub(crate) connection_id: String,
    pub(crate) runtime_instance_id: String,
}

pub(crate) struct Reply {
    /// A transport body. The v11 adapter still checks its fingerprint, result
    /// shape and certainty before projecting an operation outcome.
    pub(crate) body: Map<String, Value>,
    pub(crate) generation: Generation,
    /// Present only for an identity obtained from the current remote owner.
    pub(crate) owner_clock: Option<OwnerClock>,
}

#[derive(Clone, Copy)]
struct Deadlines {
    send_by: Instant,
    reply_by: Instant,
}

impl Deadlines {
    fn new(reply_by: Instant, send_by: Option<Instant>) -> Self {
        Self { send_by: send_by.map_or(reply_by, |at| at.min(reply_by)), reply_by }
    }
}

impl<A: Authority> Broker<A> {
    pub(crate) fn new(
        authority: A,
        node_id: String,
        rpc_origin: RpcOrigin,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Arc<Self>, Failure> {
        if !authority.has_keyring() {
            return Err(Failure::refused("DEVICE_UNSUPPORTED"));
        }
        Ok(Arc::new(Self {
            authority,
            node_id,
            rpc_origin,
            contract_digest: receipt::contract_digest()?,
            shutdown,
            connections: Arc::new(Semaphore::new(wire::CONNECTIONS)),
            sockets: Mutex::new(HashMap::new()),
            rpc: rpc::client()?,
            rpc_activity: rpc::Activity::new(),
        }))
    }

    /// Wait for upgraded sockets to attempt their fenced route release and for
    /// admitted RPC replies to leave the HTTP queues. Signal shutdown first.
    pub(crate) async fn drain(&self) {
        let mut stop = self.shutdown.clone();
        stopping(&mut stop).await;
        let (_connections, _rpc) = tokio::join!(
            self.connections.acquire_many(wire::CONNECTIONS as u32),
            self.rpc_activity.wait(),
        );
    }

    pub(crate) async fn matches_generation(
        &self,
        product: &ProductGeneration,
        endpoint: &str,
        generation: &Generation,
    ) -> bool {
        self.load(endpoint, product, Instant::now() + STORAGE_BUDGET).await
            .is_ok_and(|route| route.generation() == *generation)
    }

    pub(crate) async fn call(
        &self,
        product: &ProductGeneration,
        endpoint: &str,
        path: Path,
        body: Option<Map<String, Value>>,
        pinned: Option<&Generation>,
        send_by: Option<SendDeadline<'_>>,
        gate: Option<SendGate<'_>>,
    ) -> Result<Reply, Failure> {
        if !wire::endpoint(endpoint)
            || (matches!(path, Path::Next | Path::Close) && pinned.is_none())
        {
            return Err(Failure::refused("INVALID_ARGUMENT"));
        }
        let frame = wire::Request::new(random_id("", 24)?, path, body)?;
        let budget = frame.budget();
        let deadlines = Deadlines::new(Instant::now() + budget, send_by.map(|fence| fence.at));
        // Refuse invalid/beyond-limit frames locally even if the endpoint is remote.
        let encoded = wire::encode(&frame)?;
        let route = self.load(endpoint, product, deadlines.send_by).await?;
        let generation = route.generation();
        if pinned.is_some_and(|pinned| pinned != &generation) {
            return Err(Failure::refused("RUNTIME_INSTANCE_MISMATCH"));
        }
        route.bind(&frame, product)?;
        let expected = receipt::ExpectedReply::new(&frame, &route, self.contract_digest);
        let (body, owner_clock) = if route.owner_node_id == self.node_id {
            (self.local(&route, product, &frame, encoded, deadlines, gate).await?, None)
        } else {
            drop(encoded);
            let send_before_ms = send_by
                .map(|fence| {
                    let clock = fence.owner_clock.ok_or_else(clock::unverifiable)?;
                    clock.send_before(&route.connection_id, deadlines.send_by)
                })
                .transpose()?;
            // The last moment this node controls the send. A Run credential
            // replaced while the request waited for the route is refused here;
            // the owning node bounds its own queue with the send cutoff.
            if let Some(gate) = gate {
                if Instant::now() >= deadlines.send_by {
                    return Err(expired());
                }
                let verdict = tokio::select! {
                    verdict = gate() => verdict,
                    _ = tokio::time::sleep_until(deadlines.send_by) => return Err(expired()),
                };
                verdict?;
            }
            self.forward(&route, product, frame, deadlines, send_before_ms).await?
        };
        expected.validate(&body)?;
        Ok(Reply {
            body,
            generation,
            owner_clock,
        })
    }

    async fn load(
        &self,
        endpoint: &str,
        caller: &ProductGeneration,
        deadline: Instant,
    ) -> Result<Route, Failure> {
        let now = Instant::now();
        if now >= deadline {
            return Err(expired());
        }
        if *self.shutdown.borrow() || !self.authority.has_keyring() {
            return Err(unavailable());
        }
        let at = deadline.min(now + STORAGE_BUDGET);
        let route = timeout_at(at, self.authority.current(endpoint, caller)).await;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let route = route
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        if route.endpoint != endpoint
            || !wire::connection_id(&route.connection_id)
        {
            return Err(unavailable());
        }
        Ok(route)
    }

    async fn local(
        &self,
        route: &Route,
        caller: &ProductGeneration,
        frame: &wire::Request,
        encoded: String,
        deadlines: Deadlines,
        gate: Option<SendGate<'_>>,
    ) -> Result<Map<String, Value>, Failure> {
        let peer = self.peer(&route.connection_id).ok_or_else(unavailable)?;
        if peer.endpoint != route.endpoint || peer.product != route.product {
            return Err(unavailable());
        }
        socket::call(
            peer,
            caller.clone(),
            frame.lane(),
            frame.id.clone(),
            encoded,
            deadlines,
            frame.response_limit(),
            gate,
        )
        .await
    }

    fn peer(&self, connection_id: &str) -> Option<socket::Peer> {
        self.sockets.lock().ok()?.get(connection_id).cloned()
    }
}

impl Route {
    fn generation(&self) -> Generation {
        Generation {
            connection_id: self.connection_id.clone(),
            runtime_instance_id: self.runtime_instance_id.clone(),
        }
    }

    fn bind(&self, request: &wire::Request, caller: &ProductGeneration) -> Result<(), Failure> {
        let invalid = || Failure::refused("PERMISSION_DENIED");
        if request.path == Path::Identity {
            return Ok(());
        }
        let body = request.body.as_ref().ok_or_else(invalid)?;
        let auth = body.get("authorization").ok_or_else(invalid)?;
        let context = &auth["auth_context"];
        if auth["stage"] != "device_dispatch"
            || auth["transport"] != "ws"
            || auth["device_auth"]["scheme"] != "bearer"
            || context["product_id"] != caller.id
            || !version_matches(&context["product_auth_version"], caller.auth_version)
            || !version_matches(&context["product_key_version"], caller.key_version)
        {
            return Err(invalid());
        }
        if request.path != Path::Operation {
            return Ok(());
        }
        if body.get("device_id").and_then(Value::as_str) != Some(self.device_id.as_str()) {
            return Err(Failure::refused("DEVICE_NOT_FOUND"));
        }
        match body.get("runtime_instance_id").and_then(Value::as_str) {
            Some(runtime) if runtime == self.runtime_instance_id => Ok(()),
            None if !body.contains_key("runtime_instance_id")
                && body.get("operation").and_then(Value::as_str) == Some("capabilities") =>
            {
                Ok(())
            }
            _ => Err(Failure::refused("RUNTIME_INSTANCE_MISMATCH")),
        }
    }
}

fn version_matches(value: &Value, expected: i64) -> bool {
    expected > 0
        && value.as_str().is_some_and(|v| {
            !v.starts_with('0')
                && v.bytes().all(|c| c.is_ascii_digit())
                && v.parse::<i64>().ok() == Some(expected)
        })
}

fn random_id(prefix: &str, bytes: usize) -> Result<String, Failure> {
    let mut random = Zeroizing::new([0; 32]);
    SystemRandom::new()
        .fill(&mut random[..bytes])
        .map_err(|_| unavailable())?;
    Ok(format!(
        "{prefix}{}",
        URL_SAFE_NO_PAD.encode(&random[..bytes])
    ))
}

fn unavailable() -> Failure {
    Failure::refused("DEVICE_UNREACHABLE")
}

fn expired() -> Failure {
    Failure::refused("REQUEST_EXPIRED")
}

async fn storage<T>(
    work: impl Future<Output = Result<T, AdmissionError>>,
) -> Result<T, AdmissionError> {
    timeout(STORAGE_BUDGET, work)
        .await
        .map_err(|_| AdmissionError::Unavailable)?
}

async fn stopping(signal: &mut watch::Receiver<bool>) {
    let _ = signal.wait_for(|closing| *closing).await;
}
