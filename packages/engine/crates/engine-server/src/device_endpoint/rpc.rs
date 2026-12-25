use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode, Uri,
    body::{Bytes, Incoming},
    header,
};
use serde_json::{Map, Value, json};
use subtle::ConstantTimeEq;
use tokio::{
    sync::watch,
    time::{Instant, timeout, timeout_at},
};
use zeroize::Zeroizing;

use super::{
    Authority, Broker, Deadlines, Failure, OwnerClock, Route, clock, expired, socket, unavailable,
    wire,
};

const CONNECT_BUDGET: Duration = Duration::from_secs(2);
const MAX_TOKEN: usize = 43; // base64url, 32 independent random bytes
const CLOCK_HEADER: header::HeaderName =
    header::HeaderName::from_static("x-anywhere-device-clock-ms");

/// Tracks the lifetime of accepted RPCs through the HTTP response body.
pub(super) struct Activity(watch::Sender<usize>);

impl Activity {
    pub(super) fn new() -> Self {
        Self(watch::channel(0).0)
    }

    fn begin(&self) -> ActiveRpc {
        self.0.send_modify(|active| *active += 1);
        ActiveRpc(self.0.clone())
    }

    pub(super) async fn wait(&self) {
        let _ = self.0.subscribe().wait_for(|active| *active == 0).await;
    }
}

struct ActiveRpc(watch::Sender<usize>);

impl Drop for ActiveRpc {
    fn drop(&mut self) {
        self.0.send_modify(|active| *active -= 1);
    }
}

struct HttpReply {
    bytes: Bytes,
    _active: ActiveRpc,
}

impl AsRef<[u8]> for HttpReply {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

/// A deployment-owned HTTP(S) origin. It is never taken from a Device request,
/// its endpoint string, the current HTTP peer, proxy headers, DNS, or Redis.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct RpcOrigin(String);

impl RpcOrigin {
    pub(crate) fn declared(raw: &str) -> Result<Self, Failure> {
        let invalid = || Failure::refused("INVALID_ARGUMENT");
        let origin = raw.strip_suffix('/').unwrap_or(raw);
        let uri: Uri = origin.parse().map_err(|_| invalid())?;
        let (_, authority) = origin.split_once("://").ok_or_else(invalid)?;
        let host = uri.host().ok_or_else(invalid)?;
        let ip = host
            .strip_prefix('[')
            .and_then(|v| v.strip_suffix(']'))
            .unwrap_or(host);
        if !matches!(uri.scheme_str(), Some("http" | "https"))
            || uri.query().is_some()
            || authority.contains(['/', '@', '?', '#', '\\'])
            || uri.port_u16().is_none_or(|port| port == 0)
            || ip.parse::<IpAddr>().is_err()
        {
            return Err(invalid());
        }
        Ok(Self(origin.to_owned()))
    }

    /// Only for single deployments. Derive the reachable address from the
    /// already bound listener, retaining its assigned port (including bind :0).
    pub(crate) fn single_listener(mut addr: SocketAddr) -> Result<Self, Failure> {
        if addr.ip().is_unspecified() {
            addr.set_ip(if addr.is_ipv4() {
                IpAddr::V4(Ipv4Addr::LOCALHOST)
            } else {
                IpAddr::V6(Ipv6Addr::LOCALHOST)
            });
        }
        Self::declared(&format!("http://{addr}"))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

pub(super) fn client() -> Result<reqwest::Client, Failure> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_BUDGET)
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|_| unavailable())
}

impl<A: Authority> Broker<A> {
    pub(super) async fn forward(
        &self,
        route: &Route,
        caller: &super::ProductGeneration,
        frame: wire::Request,
        deadlines: Deadlines,
        send_before_ms: Option<u64>,
    ) -> Result<(Map<String, Value>, Option<OwnerClock>), Failure> {
        let credential = self
            .authority
            .open_route(&route.sealed_credential)
            .map_err(|_| unavailable())?;
        if !routing_token(&credential) {
            return Err(unavailable());
        }
        let payload = wire::Dispatch {
            caller: caller.clone(),
            endpoint: route.endpoint.clone(),
            connection_id: route.connection_id.clone(),
            frame,
            send_before_ms,
        };
        let text = wire::encode(&payload)?;
        let target = format!("{}{}", route.rpc_origin.as_str(), wire::DISPATCH);
        let remaining = deadlines.reply_by
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or_else(expired)?;
        let request = self
            .rpc
            .post(target)
            .bearer_auth(credential.as_str())
            .header(header::CONNECTION, "close")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_LENGTH, text.len())
            .timeout(remaining)
            .body(text)
            .build()
            .map_err(|_| unavailable())?;
        drop(credential);
        if Instant::now() >= deadlines.send_by {
            return Err(expired());
        }
        // The owner enforces the paired send cutoff. Keep this one HTTP exchange
        // alive to receive either its refusal or the operation's bounded result.
        let received = timeout_at(deadlines.reply_by, self.rpc.execute(request))
            .await
            .map_err(|_| Failure::unknown("RESULT_UNKNOWN"))?
            .map_err(|error| {
                if error.is_connect() {
                    unavailable()
                } else {
                    Failure::unknown("RESULT_UNKNOWN")
                }
            })?;
        let clock_sample = (payload.frame.path == wire::Path::Identity)
            .then(|| read_clock(received.headers()))
            .flatten();
        let text = timeout_at(deadlines.reply_by, receive(received, payload.frame.response_limit()))
            .await
            .map_err(|_| Failure::unknown("RESULT_UNKNOWN"))??;
        let received_at = Instant::now();
        let frame = wire::Response::decode(&text)
            .map_err(|()| Failure::unknown("DEVICE_PROTOCOL_VIOLATION"))?;
        if frame.id != payload.frame.id {
            return Err(Failure::unknown("DEVICE_PROTOCOL_VIOLATION"));
        }
        let body = frame.result()?;
        let owner_clock = clock_sample.map(|elapsed_ms| OwnerClock {
            connection_id: payload.connection_id,
            elapsed_ms,
            received_at,
        });
        Ok((body, owner_clock))
    }

    pub(crate) async fn dispatch(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        if request.method() != Method::POST
            || request.uri().path() != wire::DISPATCH
            || request.uri().query().is_some()
            || request.uri().authority().is_some()
        {
            return reject(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
        }
        if *self.shutdown.borrow() || !self.authority.has_keyring() {
            return reject(StatusCode::SERVICE_UNAVAILABLE, "DEVICE_UNAVAILABLE");
        }
        let Some(credential) = single(request.headers(), header::AUTHORIZATION)
            .and_then(|text| text.strip_prefix("Bearer "))
            .filter(|token| routing_token(token))
            .map(|token| Zeroizing::new(token.to_owned()))
        else {
            return reject(StatusCode::UNAUTHORIZED, "UNAUTHORIZED");
        };
        let authorized = self.sockets.lock().is_ok_and(|sockets| {
            sockets.values().fold(false, |matched, peer| {
                matched | constant_time(&peer.credential, &credential)
            })
        });
        if !authorized {
            return reject(StatusCode::UNAUTHORIZED, "UNAUTHORIZED");
        }
        let Some(length) = authorized_length(request.headers(), wire::FRAME_BYTES) else {
            return reject(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
        };
        let active = {
            // Serialize the last admission check with the shutdown signal.
            let closing = self.shutdown.borrow();
            if *closing {
                return reject(StatusCode::SERVICE_UNAVAILABLE, "DEVICE_UNAVAILABLE");
            }
            self.rpc_activity.begin()
        };
        let (status, bytes, clock) = self.read_dispatch(request, length, &credential).await;
        let bytes = Bytes::from_owner(HttpReply { bytes, _active: active });
        respond(status, bytes, clock)
    }

    async fn read_dispatch(
        &self,
        request: Request<Incoming>,
        length: usize,
        credential: &str,
    ) -> (StatusCode, Bytes, Option<u64>) {
        let invalid = || (StatusCode::BAD_REQUEST, error_bytes("INVALID_ARGUMENT"), None);
        let mut stop = self.shutdown.clone();
        let raw = tokio::select! {
            biased;
            () = super::stopping(&mut stop) => {
                return (StatusCode::SERVICE_UNAVAILABLE, error_bytes("DEVICE_UNAVAILABLE"), None);
            }
            result = timeout(wire::HELLO_TIMEOUT, Limited::new(request.into_body(), length).collect()) => {
                match result {
                    Ok(Ok(bytes)) => bytes.to_bytes(),
                    _ => return invalid(),
                }
            }
        };
        if raw.len() != length {
            return invalid();
        }
        let Ok(payload) = wire::Dispatch::decode(&raw) else {
            return invalid();
        };
        drop(raw);
        let id = payload.frame.id.clone();
        match self.dispatch_once(payload, credential).await {
            Ok((bytes, clock)) => (StatusCode::OK, bytes, clock),
            Err(error) => {
                let text = wire::encode(&wire::Response::new(id, Err(error)))
                    .expect("fixed bounded endpoint error");
                (StatusCode::OK, Bytes::from(text), None)
            }
        }
    }

    async fn dispatch_once(
        &self,
        mut payload: wire::Dispatch,
        credential: &str,
    ) -> Result<(Bytes, Option<u64>), Failure> {
        let peer = self
            .peer(&payload.connection_id)
            .filter(|peer| {
                peer.endpoint == payload.endpoint && constant_time(&peer.credential, credential)
            })
            .ok_or_else(|| Failure::refused("UNAUTHORIZED"))?;
        let now = Instant::now();
        let connected_at = peer.connected_at;
        let send_by = payload.send_before_ms
            .map(|tick| clock::cutoff(connected_at, tick, now))
            .transpose()?;
        let deadlines = Deadlines::new(now + payload.frame.budget(), send_by);
        let mut stop = self.shutdown.clone();
        let route = tokio::select! {
            biased;
            () = super::stopping(&mut stop) => return Err(unavailable()),
            result = self.load(&payload.endpoint, &payload.caller, deadlines.send_by) => result?,
        };
        if route.connection_id != payload.connection_id
            || route.owner_node_id != self.node_id
            || route.product != peer.product
        {
            return Err(unavailable());
        }
        route.bind(&payload.frame, &payload.caller)?;
        let path = payload.frame.path;
        let expected =
            super::receipt::ExpectedReply::new(&payload.frame, &route, self.contract_digest);
        let text = wire::encode(&payload.frame)?;
        let response_limit = payload.frame.response_limit();
        let lane = payload.frame.lane();
        let id = std::mem::take(&mut payload.frame.id);
        let caller = payload.caller;
        drop(payload.frame);
        // Only this owner can send. A changed route cannot induce a second RPC.
        // A forwarded arrival carries no originator-local gate: the sending
        // node re-verified its own credential before the RPC left, and this
        // node bounds the queue with the paired send cutoff.
        let reply = socket::exchange(
            peer,
            caller,
            lane,
            id,
            text,
            deadlines,
            response_limit,
            None,
        )
        .await?;
        expected.validate(&reply.body)?;
        let sample = (path == wire::Path::Identity)
            .then(|| clock::tick(connected_at, Instant::now()))
            .flatten();
        Ok((reply.rpc_bytes, sample))
    }
}

fn routing_token(value: &str) -> bool {
    value.len() == MAX_TOKEN
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn constant_time(expected: &str, supplied: &str) -> bool {
    bool::from(expected.as_bytes().ct_eq(supplied.as_bytes()))
}

fn single(headers: &hyper::HeaderMap, name: hyper::header::HeaderName) -> Option<&str> {
    let all = headers.get_all(name);
    let mut iter = all.iter();
    let value = iter.next()?.to_str().ok()?;
    iter.next().is_none().then_some(value)
}

fn authorized_length(headers: &hyper::HeaderMap, limit: usize) -> Option<usize> {
    if headers.contains_key(header::TRANSFER_ENCODING)
        || single(headers, header::CONTENT_TYPE)?
            .split(';')
            .next()?
            .trim()
            != "application/json"
    {
        return None;
    }
    let length = single(headers, header::CONTENT_LENGTH)?;
    if !length.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    length
        .parse()
        .ok()
        .filter(|len| (1..=limit).contains(len))
}

async fn receive(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, Failure> {
    if response.status() != StatusCode::OK
        || response.headers().contains_key(header::CONTENT_ENCODING)
    {
        return Err(Failure::unknown("RESULT_UNKNOWN"));
    }
    let length = authorized_length(response.headers(), limit)
        .ok_or_else(|| Failure::unknown("DEVICE_PROTOCOL_VIOLATION"))?;
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| Failure::unknown("RESULT_UNKNOWN"))?
    {
        if chunk.len() > length - data.len() {
            return Err(Failure::unknown("DEVICE_PROTOCOL_VIOLATION"));
        }
        data.extend_from_slice(&chunk);
    }
    if data.len() != length {
        return Err(Failure::unknown("RESULT_UNKNOWN"));
    }
    Ok(data)
}

pub(super) fn reject(status: StatusCode, code: &str) -> Response<Full<Bytes>> {
    respond(status, error_bytes(code), None)
}

fn error_bytes(code: &str) -> Bytes {
    Bytes::from(json!({"error": code}).to_string())
}

fn read_clock(headers: &hyper::HeaderMap) -> Option<u64> {
    let sample = single(headers, CLOCK_HEADER)?;
    if sample.is_empty() || !sample.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    sample.parse().ok().filter(|ms| *ms <= clock::MAX_TICK_MS)
}

fn respond(status: StatusCode, bytes: Bytes, clock: Option<u64>) -> Response<Full<Bytes>> {
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, bytes.len())
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONNECTION, "close");
    if let Some(clock) = clock {
        response = response.header(CLOCK_HEADER, clock);
    }
    response
        .body(Full::new(bytes))
        .expect("fixed response metadata")
}
