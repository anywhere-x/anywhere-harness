//! Streamable HTTP on the device. Each MCP instance owns its HTTP client.

use std::{path::Path, sync::Arc, time::Duration};

use reqwest::{
    Client, Method, Response, StatusCode, Url,
    header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
};
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{oneshot, Mutex},
    task::AbortHandle,
    time::{self, Instant},
};

use super::super::{Fault, IDLE_LEASE, files, rpc, valid_id};

const SESSION: HeaderName = HeaderName::from_static("mcp-session-id");
const VERSION: HeaderName = HeaderName::from_static("mcp-protocol-version");
const VERSIONS: &[&str] = &["2025-06-18", "2025-11-25", "2025-03-26", "2024-11-05"];
const MAINTENANCE_LIMIT: Duration = Duration::from_secs(1);
const LEGACY_INIT_ID: &str = "legacy-initialize";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Open {
    transport: String,
    root: String,
    owner: String,
    name: String,
    url: String,
    #[serde(deserialize_with = "rpc::strict_message")]
    headers: Value,
    timeout_s: f64,
    #[serde(default, deserialize_with = "files::present")]
    initialize_timeout_s: Option<f64>,
    stateful: bool,
}

pub(in crate::local_ipc::mcp) struct Endpoint {
    url: Url,
    headers: HeaderMap,
    pub(super) timeout: Duration,
    pub(super) initialize_timeout: Option<Duration>,
    pub(in crate::local_ipc::mcp) key: [u8; 32],
    pub(in crate::local_ipc::mcp) stateful: bool,
}

impl Endpoint {
    pub(in crate::local_ipc::mcp) fn parse(raw: &RawValue) -> Result<(String, Self), Fault> {
        let open: Open = files::parse(raw)?;
        let invalid = || files::invalid("Invalid HTTP MCP endpoint or connection options");
        if open.transport != "http"
            || !valid_id(&open.owner)
            || !valid_id(&open.name)
            || !Path::new(&open.root).is_absolute()
            || open.root.contains('\0')
            || !valid_timeout(open.timeout_s)
            || open
                .initialize_timeout_s
                .is_some_and(|timeout| !valid_timeout(timeout))
            || !open.url.split_once("://").is_some_and(|(scheme, _)| {
                scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
            })
            || open
                .url
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(invalid());
        }
        let mut url = Url::parse(&open.url).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(invalid());
        }
        url.set_fragment(None);
        let mut headers = HeaderMap::new();
        for (name, value) in open.headers.as_object().ok_or_else(invalid)? {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
            if matches!(
                name.as_str(),
                "accept"
                    | "content-type"
                    | "content-length"
                    | "host"
                    | "connection"
                    | "transfer-encoding"
                    | "upgrade"
                    | "trailer"
                    | "proxy-authorization"
                    | "proxy-connection"
                    | "mcp-session-id"
                    | "mcp-protocol-version"
            ) || headers.contains_key(&name)
            {
                return Err(invalid());
            }
            let mut value = HeaderValue::from_str(value.as_str().ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        let timeout = Duration::from_secs_f64(open.timeout_s);
        let initialize_timeout = open.initialize_timeout_s.map(Duration::from_secs_f64);
        let mut ordered: Vec<_> = headers.iter().collect();
        ordered.sort_unstable_by_key(|(key, _)| key.as_str());
        let mut key = Sha256::new();
        digest_field(&mut key, url.as_str().as_bytes());
        key.update(timeout.as_nanos().to_be_bytes());
        key.update([u8::from(initialize_timeout.is_some())]);
        if let Some(timeout) = initialize_timeout {
            key.update(timeout.as_nanos().to_be_bytes());
        }
        key.update([u8::from(open.stateful)]);
        for (name, value) in ordered {
            digest_field(&mut key, name.as_str().as_bytes());
            digest_field(&mut key, value.as_bytes());
        }
        Ok((
            open.owner,
            Self {
                url,
                headers,
                timeout,
                initialize_timeout,
                key: key.finalize().into(),
                stateful: open.stateful,
            },
        ))
    }
}

fn valid_timeout(seconds: f64) -> bool {
    seconds > 0.0 && seconds <= 300.0
}

fn digest_field(key: &mut Sha256, value: &[u8]) {
    key.update((value.len() as u64).to_be_bytes());
    key.update(value);
}

pub(super) struct Transport {
    client: Client,
    endpoint: Endpoint,
    /// TL-33: set when the streamable initialize met a structured
    /// 404/405/415 and the connection fell back to the legacy HTTP+SSE
    /// transport. `None` keeps the streamable path.
    legacy: Mutex<Option<LegacyWire>>,
}

/// Live wiring of one legacy HTTP+SSE connection: the POST address resolved
/// from the stream's `endpoint` event, the shared reply bus and the reader.
#[derive(Clone)]
pub(super) struct LegacyWire {
    postings: Url,
    bus: Arc<LegacyBus>,
    reader: AbortHandle,
}

impl LegacyWire {
    fn share(held: &Option<LegacyWire>) -> Option<Arc<LegacyWire>> {
        held.as_ref().map(|wire| Arc::new(wire.clone()))
    }
}

#[derive(Default)]
pub(super) struct LegacyBus {
    state: std::sync::Mutex<LegacyState>,
}

#[derive(Default)]
pub(super) struct LegacyState {
    broken: bool,
    waiters: std::collections::HashMap<String, oneshot::Sender<Result<Value, ()>>>,
}

impl LegacyBus {
    pub(super) fn broken(&self) -> bool {
        self.state.lock().unwrap().broken
    }

    fn fail_all(&self) {
        let mut state = self.state.lock().unwrap();
        state.broken = true;
        for (_, waiter) in state.waiters.drain() {
            let _ = waiter.send(Err(()));
        }
    }

    /// Route one stream frame: responses (no method) with a known id reach
    /// their waiter; notifications and unknown ids are dropped.
    fn deliver(&self, message: Value) {
        let mut state = self.state.lock().unwrap();
        if state.broken || message.get("method").is_some() {
            return;
        }
        let Some(id) = message.get("id").and_then(Value::as_str) else {
            return;
        };
        if let Some(waiter) = state.waiters.remove(id) {
            let _ = waiter.send(Ok(message));
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct Session {
    id: Option<HeaderValue>,
    version: Option<HeaderValue>,
}

#[derive(Clone, Copy)]
pub(super) enum Failure {
    Connect,
    Unreachable,
    InvalidResponse,
    TimedOut,
    /// TL-33: the streamable initialize met a structured 404/405/415. Internal
    /// to establishment; never surfaces to callers.
    TransportMismatch,
}

impl Failure {
    fn transport(error: reqwest::Error) -> Self {
        if error.is_connect() {
            Self::Connect
        } else {
            Self::Unreachable
        }
    }

    pub(super) fn fault(self) -> Fault {
        match self {
            Self::Connect | Self::TransportMismatch => Fault::failed(
                "MCP_UNREACHABLE",
                "HTTP MCP connection could not be established",
                false,
            ),
            Self::Unreachable => Fault::failed("MCP_UNREACHABLE", "HTTP MCP exchange failed", true),
            Self::TimedOut => Fault::failed(
                "MCP_UNREACHABLE",
                "HTTP MCP response deadline elapsed",
                true,
            ),
            Self::InvalidResponse => Fault::failed(
                "MCP_INVALID_RESPONSE",
                "HTTP MCP returned an invalid or oversized response",
                true,
            ),
        }
    }

    pub(super) fn init_fault(self) -> Fault {
        Fault::failed(
            "MCP_INITIALIZE_FAILED",
            "HTTP MCP initialization failed",
            !matches!(self, Self::Connect | Self::TransportMismatch),
        )
    }
}

impl Transport {
    pub(super) fn new(endpoint: Endpoint) -> Result<Self, Fault> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .pool_idle_timeout(IDLE_LEASE)
            .pool_max_idle_per_host(1)
            .build()
            .map_err(|_| {
                Fault::rejected("MCP_START_FAILED", "Device HTTP MCP client is unavailable")
            })?;
        Ok(Self {
            client,
            endpoint,
            legacy: Mutex::new(None),
        })
    }

    pub(super) fn timeout(&self) -> Duration {
        self.endpoint.timeout
    }

    pub(super) async fn initialize(
        &self,
        session: &mut Session,
        deadline: Option<Instant>,
    ) -> Result<Value, Failure> {
        let initialize_deadline = deadline.unwrap_or_else(|| Instant::now() + self.timeout());
        if Instant::now() >= initialize_deadline {
            return Err(Failure::TimedOut);
        }
        let streamable = time::timeout_at(initialize_deadline, async {
            let body = rpc::encode(&rpc::initialize()).map_err(|_| Failure::InvalidResponse)?;
            let response = self.post_probe(body, session).await?;
            session.id = one_header(response.headers(), &SESSION)?;
            let response =
                read_response(response, rpc::INITIALIZE_ID, rpc::ReplyShape::Initialize).await?;
            let result = response.get("result").ok_or(Failure::InvalidResponse)?;
            let version = result["protocolVersion"]
                .as_str()
                .filter(|version| VERSIONS.contains(version))
                .ok_or(Failure::InvalidResponse)?;
            session.version =
                Some(HeaderValue::from_str(version).map_err(|_| Failure::InvalidResponse)?);
            Ok(result["capabilities"].clone())
        })
        .await
        .map_err(|_| Failure::TimedOut);
        // TL-33: a structured 404/405/415 on the streamable initialize is the
        // only fallback signal; both attempts share one budget.
        let capabilities = match streamable {
            Ok(capabilities) => capabilities?,
            Err(Failure::TransportMismatch) => {
                let wire = self.initialize_legacy(initialize_deadline).await?;
                self.legacy.lock().await.replace(wire);
                // Complete the handshake through the legacy wire: capabilities
                // come from the stream reply.
                let (caps, ()) = self.legacy_initialize(initialize_deadline).await?;
                let notice = rpc::initialized();
                self.legacy_notice(&notice, initialize_deadline).await?;
                return Ok(caps);
            }
            Err(failure) => return Err(failure),
        };
        let initialized_deadline = deadline.unwrap_or_else(|| Instant::now() + self.timeout());
        if Instant::now() >= initialized_deadline {
            return Err(Failure::TimedOut);
        }
        let body = rpc::encode(&rpc::initialized()).map_err(|_| Failure::InvalidResponse)?;
        time::timeout_at(initialized_deadline, self.post(body, session))
            .await
            .map_err(|_| Failure::TimedOut)?
            // initialize has already been sent, even if initialized cannot connect.
            .map_err(|failure| match failure {
                Failure::Connect => Failure::Unreachable,
                failure => failure,
            })?;
        Ok(capabilities)
    }

    pub(super) async fn send(
        &self,
        body: Vec<u8>,
        session: &Session,
        reply: Option<(&str, rpc::ReplyShape)>,
    ) -> Result<Option<Value>, Failure> {
        if let Some(wire) = LegacyWire::share(&self.legacy.lock().await.clone()) {
            // Legacy transport: the wire ids on the message endpoint are the
            // same strings the caller already put into the body.
            let Some((id, shape)) = reply else {
                return self.legacy_notice_body(body, &wire).await;
            };
            let message = rpc::decode(&body).map_err(|_| Failure::InvalidResponse)?;
            let reply = self
                .legacy_exchange(&wire, message, id, Instant::now() + self.timeout())
                .await?;
            let accepted = shape.accepts(&reply);
            accepted
                .then_some(Some(reply))
                .ok_or(Failure::InvalidResponse)
        } else {
            let response = self.post(body, session).await?;
            if let Some(returned) = one_header(response.headers(), &SESSION)?
                && session.id.as_ref() != Some(&returned)
            {
                return Err(Failure::InvalidResponse);
            }
            match reply {
                Some((id, shape)) => read_response(response, id, shape).await.map(Some),
                None => Ok(None),
            }
        }
    }

    pub(super) async fn cancel(&self, session: &Session, wire_id: &str) {
        let Ok(body) = rpc::encode(&rpc::cancellation(wire_id)) else {
            return;
        };
        let _ = tokio::time::timeout(
            self.timeout().min(MAINTENANCE_LIMIT),
            self.post(body, session),
        )
        .await;
    }

    pub(super) async fn close(&self, session: &Session) -> bool {
        if let Some(wire) = self.legacy.lock().await.take() {
            // TL-33: legacy connections have no protocol DELETE; dropping the
            // event stream and failing waiters is the whole close.
            wire.bus.fail_all();
            wire.reader.abort();
            return true;
        }
        if session.id.is_none() {
            return true;
        }
        let mut session = session.clone();
        if session.version.is_none() {
            session.version = Some(HeaderValue::from_static(VERSIONS[0]));
        }
        matches!(tokio::time::timeout(self.timeout().min(MAINTENANCE_LIMIT), self.request(Method::DELETE, &session).send()).await,
            Ok(Ok(response)) if response.status().is_success() || response.status() == StatusCode::METHOD_NOT_ALLOWED)
    }

    /// The streamable initialize exchange: same as `post`, but a structured
    /// 404/405/415 becomes the TL-33 fallback signal.
    async fn post_probe(&self, body: Vec<u8>, session: &Session) -> Result<Response, Failure> {
        let response = self
            .request(Method::POST, session)
            .body(body)
            .send()
            .await
            .map_err(Failure::transport)?;
        if matches!(
            response.status(),
            StatusCode::NOT_FOUND
                | StatusCode::METHOD_NOT_ALLOWED
                | StatusCode::UNSUPPORTED_MEDIA_TYPE
        ) && session.id.is_none()
        {
            return Err(Failure::TransportMismatch);
        }
        if !response.status().is_success() {
            return Err(Failure::Unreachable);
        }
        Ok(response)
    }

    /// Legacy establishment (TL-33): GET the configured URL, take the message
    /// endpoint from the first stream event, spawn the stream reader.
    async fn initialize_legacy(&self, budget: Instant) -> Result<LegacyWire, Failure> {
        let stream = time::timeout_at(budget, async {
            let mut headers = self.endpoint.headers.clone();
            headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
            self.client
                .get(self.endpoint.url.clone())
                .headers(headers)
                .send()
                .await
                .map_err(Failure::transport)
        })
        .await
        .map_err(|_| Failure::TimedOut)??;
        if !stream.status().is_success() {
            return Err(Failure::Unreachable);
        }
        let mut stream = stream;
        let mut events = Events::default();
        let endpoint = 'resolve: {
            loop {
                let Some(chunk) = time::timeout_at(budget, stream.chunk())
                    .await
                    .map_err(|_| Failure::TimedOut)?
                    .map_err(Failure::transport)?
                else {
                    return Err(Failure::InvalidResponse);
                };
                for byte in chunk {
                    if let Some(event) = events.push(byte)
                        && let Some(endpoint) = endpoint_payload(&event)
                    {
                        break 'resolve endpoint;
                    }
                }
            }
        };
        let postings = self
            .endpoint
            .url
            .join(&endpoint)
            .map_err(|_| Failure::InvalidResponse)?;
        let bus = Arc::new(LegacyBus::default());
        let reader = tokio::spawn(read_legacy_stream(stream, events, Arc::clone(&bus)));
        Ok(LegacyWire {
            postings,
            bus,
            reader: reader.abort_handle(),
        })
    }

    /// Legacy initialize exchange through an established wire: POST and wait
    /// for the reply on the stream.
    async fn legacy_initialize(&self, budget: Instant) -> Result<(Value, ()), Failure> {
        let Some(wire) = LegacyWire::share(&self.legacy.lock().await.clone()) else {
            return Err(Failure::InvalidResponse);
        };
        let mut message = rpc::initialize();
        message["id"] = Value::String(LEGACY_INIT_ID.to_owned());
        let reply = self.legacy_exchange(&wire, message, LEGACY_INIT_ID, budget).await?;
        let result = reply.get("result").ok_or(Failure::InvalidResponse)?;
        let version = result["protocolVersion"]
            .as_str()
            .filter(|version| VERSIONS.contains(version))
            .ok_or(Failure::InvalidResponse)?;
        let _ = version;
        Ok((result["capabilities"].clone(), ()))
    }

    /// Send one legacy notification (no reply expected) to the message
    /// endpoint, e.g. notifications/initialized.
    async fn legacy_notice(&self, notice: &Value, budget: Instant) -> Result<(), Failure> {
        let Some(wire) = LegacyWire::share(&self.legacy.lock().await.clone()) else {
            return Err(Failure::InvalidResponse);
        };
        let body = rpc::encode(notice).map_err(|_| Failure::InvalidResponse)?;
        time::timeout_at(budget, async {
            let mut headers = self.endpoint.headers.clone();
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/json, text/event-stream"),
            );
            let response = self
                .client
                .post(wire.postings.clone())
                .headers(headers)
                .body(body)
                .send()
                .await
                .map_err(Failure::transport)?;
            response
                .status()
                .is_success()
                .then_some(())
                .ok_or(Failure::Unreachable)
        })
        .await
        .map_err(|_| Failure::TimedOut)?
    }

    /// POST a pre-encoded notification body (used by `send` for notices the
    /// caller already encoded with its own wire id).
    async fn legacy_notice_body(&self, body: Vec<u8>, wire: &LegacyWire) -> Result<Option<Value>, Failure> {
        time::timeout(self.timeout(), async {
            let mut headers = self.endpoint.headers.clone();
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/json, text/event-stream"),
            );
            let response = self
                .client
                .post(wire.postings.clone())
                .headers(headers)
                .body(body)
                .send()
                .await
                .map_err(Failure::transport)?;
            response
                .status()
                .is_success()
                .then_some(None)
                .ok_or(Failure::Unreachable)
        })
        .await
        .map_err(|_| Failure::TimedOut)?
    }

    /// One legacy request/response: POST to the message endpoint, wait for the
    /// matching reply on the event stream. A stream break fails the exchange.
    async fn legacy_exchange(
        &self,
        wire: &LegacyWire,
        message: Value,
        wire_id: &str,
        deadline: Instant,
    ) -> Result<Value, Failure> {
        if wire.bus.broken() {
            return Err(Failure::Unreachable);
        }
        let body = rpc::encode(&message).map_err(|_| Failure::InvalidResponse)?;
        let (sender, receiver) = oneshot::channel();
        wire.bus
            .state
            .lock()
            .unwrap()
            .waiters
            .insert(wire_id.to_owned(), sender);
        let posted = time::timeout_at(deadline, async {
            let mut headers = self.endpoint.headers.clone();
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/json, text/event-stream"),
            );
            self.client
                .post(wire.postings.clone())
                .headers(headers)
                .body(body)
                .send()
                .await
                .map_err(Failure::transport)
        })
        .await
        .map_err(|_| Failure::TimedOut)??;
        if !posted.status().is_success() {
            wire.bus.state.lock().unwrap().waiters.remove(wire_id);
            return Err(Failure::Unreachable);
        }
        let reply = time::timeout_at(deadline, async {
            let _ = posted.text().await.map_err(|_| Failure::Unreachable)?;
            receiver.await.map_err(|_| Failure::Unreachable)
        })
        .await
        .map_err(|_| Failure::TimedOut)??;
        wire.bus.state.lock().unwrap().waiters.remove(wire_id);
        match reply {
            Ok(message) => {
                let accepted = rpc::ReplyShape::Object.accepts(&message)
                    && message.get("id").and_then(Value::as_str) == Some(wire_id);
                accepted.then_some(message).ok_or(Failure::InvalidResponse)
            }
            Err(()) => Err(Failure::Unreachable),
        }
    }

    async fn post(&self, body: Vec<u8>, session: &Session) -> Result<Response, Failure> {
        let response = self
            .request(Method::POST, session)
            .body(body)
            .send()
            .await
            .map_err(Failure::transport)?;
        if !response.status().is_success() {
            return Err(Failure::Unreachable);
        }
        Ok(response)
    }

    fn request(&self, method: Method, session: &Session) -> reqwest::RequestBuilder {
        let mut headers = self.endpoint.headers.clone();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        if let Some(version) = &session.version {
            headers.insert(VERSION, version.clone());
        }
        if let Some(id) = &session.id {
            headers.insert(SESSION, id.clone());
        }
        self.client
            .request(method, self.endpoint.url.clone())
            .headers(headers)
    }
}

fn one_header(headers: &HeaderMap, name: &HeaderName) -> Result<Option<HeaderValue>, Failure> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if value.is_empty()
        || value.len() > 1024
        || values.next().is_some()
        || !value
            .as_bytes()
            .iter()
            .all(|byte| (0x21..=0x7e).contains(byte))
    {
        return Err(Failure::InvalidResponse);
    }
    let mut value = value.clone();
    value.set_sensitive(true);
    Ok(Some(value))
}

/// Decode one legacy stream event: its `data:` payload when the event name is
/// `endpoint`, None otherwise.
fn endpoint_payload(event: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(event).ok()?;
    let mut name = "";
    let mut data = "";
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if let Some(rest) = line.strip_prefix("event:") {
            name = rest.strip_prefix(' ').unwrap_or(rest);
        } else if let Some(rest) = line.strip_prefix("data:") {
            data = rest.strip_prefix(' ').unwrap_or(rest);
        }
    }
    (name == "endpoint" && !data.is_empty()).then(|| data.to_owned())
}

/// Background reader for the legacy event stream: parse SSE frames, route
/// replies to waiters, drop notifications, fail everything on a break.
async fn read_legacy_stream(
    mut stream: Response,
    mut events: Events,
    bus: Arc<LegacyBus>,
) {
    loop {
        let chunk = match stream.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) | Err(_) => {
                bus.fail_all();
                return;
            }
        };
        for byte in chunk {
            if let Some(frame) = events.push(byte) {
                let Ok(message) = serde_json::from_slice::<Value>(&frame) else {
                    bus.fail_all();
                    return;
                };
                if message.get("method").is_none() {
                    bus.deliver(message);
                }
            }
        }
    }
}

async fn read_response(
    mut response: Response,
    id: &str,
    shape: rpc::ReplyShape,
) -> Result<Value, Failure> {
    let limit = shape.response_limit();
    let mut types = response.headers().get_all(CONTENT_TYPE).iter();
    let media = types
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim);
    let event_stream = match media {
        Some(mime) if mime.eq_ignore_ascii_case("text/event-stream") => true,
        Some(mime) if mime.eq_ignore_ascii_case("application/json") => false,
        _ => return Err(Failure::InvalidResponse),
    };
    if types.next().is_some()
        || (!event_stream
            && response
                .content_length()
                .is_some_and(|len| len > limit as u64))
    {
        return Err(Failure::InvalidResponse);
    }
    let mut bytes = Vec::new();
    let mut events = Events::default();
    let mut received = 0;
    while let Some(chunk) = response.chunk().await.map_err(Failure::transport)? {
        if event_stream {
            for byte in chunk {
                received += 1;
                if received > limit {
                    return Err(Failure::InvalidResponse);
                }
                if let Some(data) = events.push(byte)
                    && let Some(reply) = rpc_reply(&data, id, shape, true)?
                {
                    return Ok(reply);
                }
            }
        } else {
            if chunk.len() > limit.saturating_sub(bytes.len()) {
                return Err(Failure::InvalidResponse);
            }
            bytes.extend_from_slice(&chunk);
        }
    }
    if event_stream {
        return Err(Failure::InvalidResponse);
    }
    rpc_reply(&bytes, id, shape, false)?.ok_or(Failure::InvalidResponse)
}

fn rpc_reply(
    bytes: &[u8],
    id: &str,
    shape: rpc::ReplyShape,
    sse: bool,
) -> Result<Option<Value>, Failure> {
    let value = rpc::decode(bytes).map_err(|_| Failure::InvalidResponse)?;
    if sse && value.get("id").is_none() && rpc::request(&value).is_ok() {
        return Ok(None);
    }
    if value.get("id").and_then(Value::as_str) != Some(id) || !shape.accepts(&value) {
        return Err(Failure::InvalidResponse);
    }
    Ok(Some(value))
}

#[derive(Default)]
struct Events {
    started: bool,
    skip_lf: bool,
    line: Vec<u8>,
    data: Vec<u8>,
}

impl Events {
    fn push(&mut self, byte: u8) -> Option<Vec<u8>> {
        if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
            return None;
        }
        if !matches!(byte, b'\r' | b'\n') {
            self.line.push(byte);
            return None;
        }
        self.skip_lf = byte == b'\r';
        let mut line = self.line.as_slice();
        if !std::mem::replace(&mut self.started, true) {
            line = line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(line);
        }
        let message = if line.is_empty() && !self.data.is_empty() {
            self.data.pop();
            Some(std::mem::take(&mut self.data))
        } else {
            if let Some(data) = line.strip_prefix(b"data:") {
                self.data
                    .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                self.data.push(b'\n');
            }
            None
        };
        self.line.clear();
        message
    }
}
