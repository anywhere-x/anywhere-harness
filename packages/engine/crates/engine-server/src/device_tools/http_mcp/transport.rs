//! Engine-direct Streamable HTTP. Connections own negotiated protocol state only.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use reqwest::{
    Client, Method, RequestBuilder, Response, StatusCode, Url,
    header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderValue},
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{OnceCell, Semaphore, oneshot},
    task::AbortHandle,
    time::{Instant, timeout, timeout_at},
};

use super::super::{DevicePrincipal, http::DeviceError};

const VERSIONS: &[&str] = &["2025-06-18", "2025-11-25", "2025-03-26", "2024-11-05"];
const SESSION: &str = "mcp-session-id";
const VERSION: &str = "mcp-protocol-version";
const IDLE: Duration = Duration::from_secs(120);
const CLEANUP: Duration = Duration::from_secs(2);
const MAX_CONNECTIONS: usize = 256;
const MAX_IN_FLIGHT: usize = 128;
const MAX_MESSAGE: usize = 16 * 1024 * 1024;
const MAX_TOOL_CALL_RESPONSE: usize = 72 * 1024 * 1024;
const MAX_REQUEST: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    InvalidConfig,
    InvalidResponse,
    InvalidResult,
    InvalidExtension,
    Unreachable,
    /// TL-33: the streamable initialize exchange met a structured 404/405/415.
    /// Internal to establishment; never surfaces to callers.
    StreamableMismatch,
    TimedOut,
    RpcError,
    SessionGone,
    Capacity,
    Unauthorized,
    Unsupported,
    Conflict,
    ParameterConflict,
    Device {
        phase: &'static str,
        error: DeviceError,
    },
}

impl Fault {
    pub(super) fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig => "mcp_bad_declaration",
            Self::InvalidResponse => "mcp_invalid_response",
            Self::InvalidResult | Self::InvalidExtension => "mcp_invalid_result",
            Self::Unreachable | Self::SessionGone | Self::StreamableMismatch => {
                "mcp_unreachable"
            }
            Self::TimedOut => "mcp_timeout",
            Self::RpcError => "mcp_error",
            Self::Capacity => "mcp_resource_exhausted",
            Self::Unauthorized => "mcp_not_authorized",
            Self::Unsupported => "mcp_unsupported",
            Self::Conflict => "mcp_name_conflict",
            Self::ParameterConflict => "mcp_parameter_conflict",
            Self::Device { error, .. } => error.code,
        }
    }
}

pub(super) struct Endpoint {
    pub url: Url,
    pub headers: HeaderMap,
    pub timeout: Duration,
    pub initialize_timeout: Option<Duration>,
    pub list_tools_timeout: Option<Duration>,
    pub call_tool_timeout: Option<Duration>,
    pub stateful: bool,
}

impl Endpoint {
    fn key(&self, product: &DevicePrincipal, session: &str) -> [u8; 32] {
        fn field(key: &mut Sha256, value: &[u8]) {
            key.update((value.len() as u64).to_be_bytes());
            key.update(value);
        }
        let mut key = Sha256::new();
        field(&mut key, product.product_id.as_bytes());
        key.update(product.product_auth_version.to_be_bytes());
        key.update(product.product_key_version.to_be_bytes());
        field(&mut key, self.url.as_str().as_bytes());
        key.update(self.timeout.as_nanos().to_be_bytes());
        key.update(self.initialize_timeout.unwrap_or_default().as_nanos().to_be_bytes());
        key.update(self.list_tools_timeout.unwrap_or_default().as_nanos().to_be_bytes());
        key.update(self.call_tool_timeout.unwrap_or_default().as_nanos().to_be_bytes());
        key.update([u8::from(self.stateful)]);
        if self.stateful {
            field(&mut key, session.as_bytes());
        }
        let mut headers: Vec<_> = self.headers.iter().collect();
        headers.sort_unstable_by_key(|(name, _)| name.as_str());
        for (name, value) in headers {
            field(&mut key, name.as_str().as_bytes());
            field(&mut key, value.as_bytes());
        }
        key.finalize().into()
    }
}

pub(in crate::device_tools) struct Pool {
    client: Client,
    requests: Arc<Semaphore>,
    maintenance: Arc<Semaphore>,
    connections: Mutex<Vec<Arc<Connection>>>,
}

impl Pool {
    pub(in crate::device_tools) fn new() -> Result<Self, &'static str> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .pool_idle_timeout(IDLE)
            .build()
            .map_err(|_| "cannot initialize MCP HTTP client")?;
        Ok(Self {
            client,
            requests: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            maintenance: Arc::new(Semaphore::new(16)),
            connections: Mutex::new(Vec::new()),
        })
    }

    pub(super) fn checkout(
        &self,
        endpoint: Endpoint,
        product: &DevicePrincipal,
        session: &str,
    ) -> Result<Borrowed, Fault> {
        let key = endpoint.key(product, session);
        let mut entries = self.connections.lock().expect("MCP pool registry");
        let existing = entries.iter().find_map(|entry| {
            if entry.key != key {
                return None;
            }
            let mut state = entry.state.lock().expect("MCP connection state");
            if state.invalid || (state.active == 0 && state.touched.elapsed() >= IDLE) {
                return None;
            }
            state.active += 1;
            state.touched = Instant::now();
            Some(Arc::clone(entry))
        });
        if let Some(connection) = existing {
            return Ok(Borrowed(connection));
        }
        if entries.len() >= MAX_CONNECTIONS {
            return Err(Fault::Capacity);
        }
        let connection = Arc::new(Connection {
            endpoint,
            key,
            client: self.client.clone(),
            requests: Arc::clone(&self.requests),
            maintenance: Arc::clone(&self.maintenance),
            state: Mutex::new(Activity {
                active: 1,
                touched: Instant::now(),
                invalid: false,
            }),
            hello: OnceCell::new(),
            next_id: AtomicU64::new(1),
        });
        entries.push(Arc::clone(&connection));
        Ok(Borrowed(connection))
    }

    pub(in crate::device_tools) async fn reap(&self, shutdown: bool) {
        let removed = {
            let mut entries = self.connections.lock().expect("MCP pool registry");
            let mut removed = Vec::new();
            entries.retain(|entry| {
                let state = entry.state.lock().expect("MCP connection state");
                if state.active == 0
                    && (shutdown || state.invalid || state.touched.elapsed() >= IDLE)
                {
                    removed.push(Arc::clone(entry));
                    false
                } else {
                    true
                }
            });
            removed
        };
        let _ = timeout(
            CLEANUP,
            futures_util::future::join_all(removed.iter().map(|entry| entry.close())),
        )
        .await;
    }
}

struct Connection {
    endpoint: Endpoint,
    key: [u8; 32],
    client: Client,
    requests: Arc<Semaphore>,
    maintenance: Arc<Semaphore>,
    state: Mutex<Activity>,
    hello: OnceCell<Handshake>,
    next_id: AtomicU64,
}

struct Activity {
    active: usize,
    touched: Instant,
    invalid: bool,
}

struct Handshake {
    version: HeaderValue,
    session: Option<HeaderValue>,
    capabilities: Map<String, Value>,
    legacy: Option<LegacyLink>,
}

/// Wiring for the legacy HTTP+SSE transport (TL-33): where JSON-RPC is POSTed
/// and how stream replies travel back to waiting requests.
struct LegacyLink {
    postings: Url,
    bus: Arc<LegacyBus>,
    reader: AbortHandle,
}

#[derive(Default)]
struct LegacyBus {
    state: Mutex<LegacyState>,
}

#[derive(Default)]
struct LegacyState {
    broken: bool,
    /// Each pending request, by the JSON-RPC id it was sent with, next to the
    /// size limit of the one response it is waiting for (TL-27): the stream
    /// carries every response of the connection in sequence, so the reader
    /// bounds each frame on its own rather than the connection's lifetime total.
    waiters: HashMap<u64, (oneshot::Sender<Result<Value, Fault>>, usize)>,
}

/// Whose response was oversized, as far as the reader knows when it refuses
/// the stream.
#[derive(Clone, Copy)]
enum Culprit {
    /// The finished frame's id: `None` when no request is parked for it, so
    /// the frame was nobody's response and every parked call is a bystander.
    Known(Option<u64>),
    /// The frame is not finished and its id is unreadable; only a request
    /// parked with at least this limit could own a frame this large.
    ByLimit(usize),
}

impl LegacyBus {
    fn broken(&self) -> bool {
        self.state.lock().expect("MCP legacy bus").broken
    }

    /// Park a reply waiter and the limit of the response it accepts.
    fn register(
        &self,
        id: u64,
        waiter: oneshot::Sender<Result<Value, Fault>>,
        limit: usize,
    ) {
        self.state
            .lock()
            .expect("MCP legacy bus")
            .waiters
            .insert(id, (waiter, limit));
    }

    /// The size limit of the response the given id is parked for; a frame
    /// nobody is waiting for (a notification, a late or unknown id) keeps the
    /// ordinary message limit.
    fn frame_limit(&self, id: Option<u64>) -> usize {
        id.and_then(|id| {
            self.state
                .lock()
                .expect("MCP legacy bus")
                .waiters
                .get(&id)
                .map(|(_, limit)| *limit)
        })
        .unwrap_or(MAX_MESSAGE)
    }

    /// The largest limit any parked waiter would accept. While a frame is
    /// still arriving its id is not known yet, so this is the ceiling up to
    /// which the reader lets it grow; the finished frame is then judged
    /// against its own id's limit.
    fn admission_limit(&self) -> usize {
        self.state
            .lock()
            .expect("MCP legacy bus")
            .waiters
            .values()
            .map(|(_, limit)| *limit)
            .max()
            .unwrap_or(MAX_MESSAGE)
    }

    /// Whether a request is parked for this id: only then is an oversized
    /// frame with that id its response, and only then is it the culprit.
    fn is_parked(&self, id: Option<u64>) -> bool {
        id.is_some_and(|id| {
            self.state
                .lock()
                .expect("MCP legacy bus")
                .waiters
                .contains_key(&id)
        })
    }

    fn fail_all(&self, fault: Fault) {
        let mut state = self.state.lock().expect("MCP legacy bus");
        state.broken = true;
        for (_, (waiter, _)) in state.waiters.drain() {
            let _ = waiter.send(Err(fault.clone()));
        }
    }

    /// Invalidate the connection because one response was too large (TL-26:
    /// each call ends with its own failure). The call whose response was
    /// oversized ends as `Capacity`; every other call parked on the stream
    /// ends as `SessionGone`, since its own response was never the problem —
    /// the stream it was waiting on is gone. `culprit` names the oversized
    /// response's id when it is known; before its id can be read, the only
    /// requests whose response could have exceeded `admission` are those
    /// parked with that very limit, and they are the culprits.
    fn fail_oversized(&self, culprit: Culprit) {
        let mut state = self.state.lock().expect("MCP legacy bus");
        state.broken = true;
        for (id, (waiter, limit)) in state.waiters.drain() {
            let mine = match culprit {
                Culprit::Known(None) => false,
                Culprit::Known(Some(culprit)) => culprit == id,
                Culprit::ByLimit(admission) => limit >= admission,
            };
            let _ = waiter.send(Err(if mine { Fault::Capacity } else { Fault::SessionGone }));
        }
    }

    /// Route one parsed stream frame: only responses (no method) with a known
    /// id reach their waiter; notifications and unknown ids are dropped.
    fn deliver(&self, message: Value) {
        let mut state = self.state.lock().expect("MCP legacy bus");
        if state.broken || message.get("method").is_some() {
            return;
        }
        let Some(id) = message.get("id").and_then(Value::as_u64) else {
            return;
        };
        if let Some((waiter, _)) = state.waiters.remove(&id) {
            let _ = waiter.send(Ok(message));
        }
    }
}

pub(super) struct Borrowed(Arc<Connection>);

impl Drop for Borrowed {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().expect("MCP connection state");
        state.active -= 1;
        state.touched = Instant::now();
    }
}

impl Borrowed {
    pub(super) async fn capabilities(&self) -> Result<&Map<String, Value>, Fault> {
        Ok(&self.0.initialize().await?.capabilities)
    }

    pub(super) fn list_tools_deadline(&self) -> Result<Option<Instant>, Fault> {
        stage_deadline(self.0.endpoint.list_tools_timeout)
    }

    pub(super) async fn catalogue_page(
        &self,
        method: &str,
        params: Value,
        deadline: Option<Instant>,
    ) -> Result<Map<String, Value>, Fault> {
        let hello = self.0.initialize().await?;
        self.0
            .rpc(
                Some(hello),
                method,
                params,
                std::future::ready(true),
                deadline.unwrap_or_else(|| self.0.request_deadline()),
            )
            .await
            .map(|(result, _)| result)
    }

    pub(super) async fn execute<F>(
        &self,
        method: &str,
        params: Value,
        authority: impl Fn() -> F,
    ) -> Result<Map<String, Value>, Fault>
    where
        F: Future<Output = bool>,
    {
        let hello = self.0.initialize_with(&authority).await?;
        if !hello
            .capabilities
            .contains_key(method.split('/').next().unwrap_or_default())
        {
            return Err(Fault::Unsupported);
        }
        let timeout = (method == "tools/call").then_some(self.0.endpoint.call_tool_timeout).flatten();
        let deadline = stage_deadline(timeout)?.unwrap_or_else(|| self.0.request_deadline());
        self.0
            .rpc(Some(hello), method, params, authority(), deadline)
            .await
            .map(|(result, _)| result)
    }
}

pub(super) fn stage_deadline(timeout: Option<Duration>) -> Result<Option<Instant>, Fault> {
    timeout
        .map(|duration| Instant::now().checked_add(duration).ok_or(Fault::InvalidConfig))
        .transpose()
}

impl Connection {
    fn request_deadline(&self) -> Instant {
        Instant::now() + self.endpoint.timeout
    }

    async fn initialize(&self) -> Result<&Handshake, Fault> {
        self.initialize_with(|| std::future::ready(true)).await
    }

    async fn initialize_with<F>(&self, authority: impl Fn() -> F) -> Result<&Handshake, Fault>
    where
        F: Future<Output = bool>,
    {
        self.hello.get_or_try_init(|| async {
            let handshake_deadline = stage_deadline(self.endpoint.initialize_timeout)?;
            let budget = handshake_deadline.unwrap_or_else(|| self.request_deadline());
            let exchange = self
                .rpc_inner(None, "initialize", json!({
                    "protocolVersion":VERSIONS[0],"capabilities":{},"clientInfo":{"name":"anywhere","version":"0"},
                }), authority(), budget, true)
                .await;
            // TL-33: only a structured 404/405/415 on the streamable
            // initialize exchange falls back to the legacy HTTP+SSE transport;
            // the judgement reads the status alone, never error bodies.
            let (hello, session, legacy) = match exchange {
                Ok((result, session)) => (result, session, None),
                Err(Fault::StreamableMismatch) => {
                    let (result, link) = self.initialize_legacy(authority(), budget).await?;
                    (result, None, Some(link))
                }
                Err(fault) => return Err(fault),
            };
            let version = hello.get("protocolVersion").and_then(Value::as_str)
                .filter(|version| VERSIONS.contains(version)).ok_or(Fault::InvalidResponse)?;
            let capabilities = hello.get("capabilities").and_then(Value::as_object).ok_or(Fault::InvalidResponse)?;
            if ["tools", "resources", "prompts"].into_iter().any(|name| capabilities.get(name).is_some_and(|value| !value.is_object())) {
                return Err(Fault::InvalidResponse);
            }
            let hello = Handshake {
                version: HeaderValue::from_str(version).map_err(|_| Fault::InvalidResponse)?,
                session,
                capabilities: capabilities.clone(),
                legacy,
            };
            if let Some(link) = &hello.legacy {
                // Legacy transport: the notice goes to the message endpoint
                // and no protocol session DELETE exists; a failed notice
                // makes the whole connection unusable, so the reader stops.
                let notice = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
                let body =
                    serde_json::to_vec(&notice).map_err(|_| Fault::InvalidConfig)?;
                let sent = timeout_at(budget, self.legacy_post(&link.postings, body))
                    .await
                    .map_err(|_| Fault::TimedOut)?
                    .map_err(|fault| fault)?;
                if !sent.status().is_success() {
                    link.reader.abort();
                    return Err(Fault::Unreachable);
                }
                return Ok(hello);
            }
            let initialized = self.request(Method::POST, Some(&hello)).json(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
            if let Some(deadline) = handshake_deadline {
                // Cleanup of a partially initialized session has its own budget.
                let mut close = BestEffortRequest(hello.session.as_ref().map(|_| (
                    self.maintenance.clone(), self.request(Method::DELETE, Some(&hello)),
                )));
                self.send_notice(initialized, deadline).await?;
                close.0 = None;
            } else {
                let notice = self.send_notice(initialized, self.request_deadline()).await;
                if notice.is_err() {
                    self.close_session(&hello).await;
                }
                notice?;
            }
            Ok(hello)
        }).await
    }

    /// Legacy HTTP+SSE establishment (TL-33): GET the configured URL, take the
    /// message endpoint from the stream's first event, then initialize through
    /// it. Both attempts share one initialize budget.
    async fn initialize_legacy(
        &self,
        authority: impl Future<Output = bool>,
        budget: Instant,
    ) -> Result<(Map<String, Value>, LegacyLink), Fault> {
        if Instant::now() >= budget {
            return Err(Fault::TimedOut);
        }
        if !timeout_at(budget, authority)
            .await
            .map_err(|_| Fault::TimedOut)?
        {
            return Err(Fault::Unauthorized);
        }
        let _permit = timeout_at(budget, self.requests.acquire())
            .await
            .map_err(|_| Fault::TimedOut)?
            .map_err(|_| Fault::Unreachable)?;
        let stream = timeout_at(budget, async {
            let mut headers = self.endpoint.headers.clone();
            headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
            self.client
                .get(self.endpoint.url.clone())
                .headers(headers)
                .send()
                .await
                .map_err(transport_error)
        })
        .await
        .map_err(|_| Fault::TimedOut)??;
        let mut stream = stream;
        if !stream.status().is_success() {
            return Err(Fault::Unreachable);
        }
        // The first event on a legacy stream is the `endpoint` event carrying
        // the POST address for JSON-RPC (a relative path resolves against the
        // configured URL).
        let mut events = Events::default();
        let endpoint = 'resolve: {
            loop {
                let Some(chunk) = timeout_at(budget, stream.chunk())
                    .await
                    .map_err(|_| Fault::TimedOut)?
                    .map_err(transport_error)?
                else {
                    return Err(Fault::InvalidResponse);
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
            .map_err(|_| Fault::InvalidResponse)?;
        let bus = Arc::new(LegacyBus::default());
        let wire_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        bus.register(wire_id, sender, MAX_MESSAGE);
        let reader = tokio::spawn(read_legacy_stream(stream, events, Arc::clone(&bus)));
        let link = LegacyLink {
            postings: postings.clone(),
            bus: Arc::clone(&bus),
            reader: reader.abort_handle(),
        };
        let result = self
            .legacy_initialize_exchange(&link, wire_id, receiver, budget)
            .await;
        match result {
            Ok(result) => Ok((result, link)),
            Err(fault) => {
                link.reader.abort();
                Err(fault)
            }
        }
    }

    /// POST the legacy initialize and wait for its reply on the event stream.
    async fn legacy_initialize_exchange(
        &self,
        link: &LegacyLink,
        wire_id: u64,
        receiver: oneshot::Receiver<Result<Value, Fault>>,
        budget: Instant,
    ) -> Result<Map<String, Value>, Fault> {
        let body = serde_json::to_vec(&json!({"jsonrpc":"2.0","id":wire_id,"method":"initialize","params":{
            "protocolVersion":VERSIONS[0],"capabilities":{},"clientInfo":{"name":"anywhere","version":"0"},
        }}))
        .map_err(|_| Fault::InvalidConfig)?;
        let reply = timeout_at(budget, async {
            let response = self
                .legacy_post(&link.postings, body)
                .await?;
            if !response.status().is_success() {
                return Err(Fault::Unreachable);
            }
            // The message endpoint acknowledges the POST; the reply itself
            // arrives on the event stream.
            let _ = response.text().await.map_err(transport_error)?;
            receiver.await.map_err(|_| Fault::InvalidResponse)
        })
        .await
        .map_err(|_| Fault::TimedOut)??;
        link.bus
            .state
            .lock()
            .expect("MCP legacy bus")
            .waiters
            .remove(&wire_id);
        match reply {
            Ok(Value::Object(mut message)) => {
                // Keep only the result map of a well-formed initialize reply.
                match (message.remove("result"), message.remove("error")) {
                    (Some(Value::Object(result)), None) => Ok(result),
                    (None, Some(Value::Object(_))) => Err(Fault::RpcError),
                    _ => Err(Fault::InvalidResponse),
                }
            }
            Ok(_) => Err(Fault::InvalidResponse),
            // The reader failed the whole stream while initialize was pending.
            Err(fault) => Err(fault),
        }
    }

    fn legacy_post(&self, postings: &Url, body: Vec<u8>) -> impl Future<Output = Result<Response, Fault>> + use<'_> {
        let mut headers = self.endpoint.headers.clone();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        let request = self
            .client
            .post(postings.clone())
            .headers(headers)
            .body(body)
            .build()
            .map_err(|_| Fault::InvalidConfig);
        async move {
            let request = request?;
            self.client.execute(request).await.map_err(transport_error)
        }
    }

    async fn rpc(
        &self,
        hello: Option<&Handshake>,
        method: &str,
        params: Value,
        authority: impl Future<Output = bool>,
        deadline: Instant,
    ) -> Result<(Map<String, Value>, Option<HeaderValue>), Fault> {
        self.rpc_inner(hello, method, params, authority, deadline, false)
            .await
    }

    /// `probe` marks the very first streamable initialize exchange: a
    /// structured 404/405/415 there is the TL-33 fallback signal instead of a
    /// plain unreachable.
    async fn rpc_inner(
        &self,
        hello: Option<&Handshake>,
        method: &str,
        params: Value,
        authority: impl Future<Output = bool>,
        deadline: Instant,
        probe: bool,
    ) -> Result<(Map<String, Value>, Option<HeaderValue>), Fault> {
        let _permit = timeout_at(deadline, self.requests.acquire())
            .await
            .map_err(|_| Fault::TimedOut)?
            .map_err(|_| Fault::Unreachable)?;
        if !timeout_at(deadline, authority)
            .await
            .map_err(|_| Fault::TimedOut)?
        {
            return Err(Fault::Unauthorized);
        }
        if Instant::now() >= deadline {
            return Err(Fault::TimedOut);
        }
        if self.state.lock().expect("MCP connection state").invalid {
            return Err(Fault::SessionGone);
        }
        if let Some(link) = hello.and_then(|hello| hello.legacy.as_ref()) {
            return self
                .legacy_exchange(link, method, params, deadline)
                .await
                .map(|result| (result, None));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body =
            serde_json::to_vec(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
                .map_err(|_| Fault::InvalidConfig)?;
        if body.len() > MAX_REQUEST {
            return Err(Fault::Capacity);
        }
        let request = self.request(Method::POST, hello).body(body);
        let mut cancel = BestEffortRequest(None);
        if hello.is_some() {
            cancel.0 = Some((
                self.maintenance.clone(),
                self.request(Method::POST, hello).json(&json!({
                    "jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id},
                })),
            ));
        }
        let result = timeout_at(deadline, async {
            let response = request.send().await.map_err(transport_error)?;
            if response.status() == StatusCode::NOT_FOUND
                && hello.is_some_and(|hello| hello.session.is_some())
            {
                self.state.lock().expect("MCP connection state").invalid = true;
                return Err(Fault::SessionGone);
            }
            if probe
                && hello.is_none()
                && matches!(
                    response.status(),
                    StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED | StatusCode::UNSUPPORTED_MEDIA_TYPE
                )
            {
                return Err(Fault::StreamableMismatch);
            }
            if !response.status().is_success() {
                return Err(Fault::Unreachable);
            }
            let session = if hello.is_none() {
                let session = response.headers().get(SESSION).cloned();
                if session.as_ref().is_some_and(|header| {
                    header.is_empty()
                        || header.len() > 1024
                        || !header
                            .as_bytes()
                            .iter()
                            .all(|byte| (0x21..=0x7e).contains(byte))
                }) {
                    return Err(Fault::InvalidResponse);
                }
                session
            } else {
                None
            };
            Ok((read_response(response, id, method).await?, session))
        })
        .await;
        match result {
            Ok(result) => {
                cancel.0 = None;
                result
            }
            Err(_) => Err(Fault::TimedOut),
        }
    }

    /// One request/response round trip on the legacy transport: POST to the
    /// message endpoint, wait for the matching reply on the event stream.
    /// A stream break invalidates the whole connection (TL-26 applies).
    async fn legacy_exchange(
        &self,
        link: &LegacyLink,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Map<String, Value>, Fault> {
        if link.bus.broken() {
            return Err(Fault::SessionGone);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body =
            serde_json::to_vec(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
                .map_err(|_| Fault::InvalidConfig)?;
        if body.len() > MAX_REQUEST {
            return Err(Fault::Capacity);
        }
        // TL-27: a tools/call response may carry images, so it gets the
        // larger budget; every other reply keeps the ordinary message limit.
        let limit = if method == "tools/call" {
            MAX_TOOL_CALL_RESPONSE
        } else {
            MAX_MESSAGE
        };
        let (sender, receiver) = oneshot::channel();
        link.bus.register(id, sender, limit);
        // Whatever ends this exchange, its waiter (and the limit parked with
        // it) leaves the bus: a leftover would keep admitting oversized frames.
        struct Parked<'a>(&'a LegacyBus, u64);
        impl Drop for Parked<'_> {
            fn drop(&mut self) {
                self.0
                    .state
                    .lock()
                    .expect("MCP legacy bus")
                    .waiters
                    .remove(&self.1);
            }
        }
        let parked = Parked(&link.bus, id);
        let posted = self.legacy_post(&link.postings, body).await?;
        if posted.status() == StatusCode::NOT_FOUND {
            // The session behind the message endpoint is gone.
            link.bus.fail_all(Fault::SessionGone);
            return Err(Fault::SessionGone);
        }
        if !posted.status().is_success() {
            return Err(Fault::Unreachable);
        }
        let reply = timeout_at(deadline, async {
            let _ = posted.text().await.map_err(transport_error)?;
            receiver.await.map_err(|_| Fault::SessionGone)
        })
        .await
        .map_err(|_| Fault::TimedOut)??;
        drop(parked);
        match reply {
            Ok(Value::Object(message)) => {
                let message = validate_reply(message, id)?;
                // The reply body is the whole message; extract the result map.
                match message {
                    Value::Object(mut message) => match (message.remove("result"), message.remove("error")) {
                        (Some(Value::Object(result)), None) => Ok(result),
                        (None, Some(Value::Object(_))) => Err(Fault::RpcError),
                        _ => Err(Fault::InvalidResponse),
                    },
                    _ => Err(Fault::InvalidResponse),
                }
            }
            Ok(_) => Err(Fault::InvalidResponse),
            Err(fault) => Err(fault),
        }
    }

    fn request(&self, method: Method, hello: Option<&Handshake>) -> RequestBuilder {
        let mut headers = self.endpoint.headers.clone();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        if let Some(hello) = hello {
            headers.insert(VERSION, hello.version.clone());
            if let Some(session) = &hello.session {
                let mut session = session.clone();
                session.set_sensitive(true);
                headers.insert(SESSION, session);
            }
        }
        self.client
            .request(method, self.endpoint.url.clone())
            .headers(headers)
    }

    async fn send_notice(&self, request: RequestBuilder, deadline: Instant) -> Result<(), Fault> {
        if Instant::now() >= deadline {
            return Err(Fault::TimedOut);
        }
        timeout_at(deadline, async {
            let _permit = self
                .requests
                .acquire()
                .await
                .map_err(|_| Fault::Unreachable)?;
            if Instant::now() >= deadline {
                return Err(Fault::TimedOut);
            }
            let response = request.send().await.map_err(transport_error)?;
            if response.status().is_success() {
                Ok(())
            } else {
                Err(Fault::Unreachable)
            }
        })
        .await
        .map_err(|_| Fault::TimedOut)?
    }

    async fn close(&self) {
        if let Some(hello) = self.hello.get() {
            if let Some(link) = &hello.legacy {
                // Legacy transport has no protocol DELETE (TL-33): dropping
                // the event stream and releasing locally is the whole close.
                link.bus.fail_all(Fault::SessionGone);
                link.reader.abort();
                return;
            }
            self.close_session(hello).await;
        }
    }

    async fn close_session(&self, hello: &Handshake) {
        if hello.session.is_none() {
            return;
        }
        let _ = timeout(CLEANUP, async {
            let _permit = self.maintenance.acquire().await;
            let _ = self.request(Method::DELETE, Some(hello)).send().await;
        })
        .await;
    }
}

// Cleanup on timeout or cancellation runs with a separate request budget.
struct BestEffortRequest(Option<(Arc<Semaphore>, RequestBuilder)>);

impl Drop for BestEffortRequest {
    fn drop(&mut self) {
        if let Some((slots, request)) = self.0.take()
            && let Ok(permit) = slots.try_acquire_owned()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                let _permit = permit;
                let _ = timeout(CLEANUP, request.send()).await;
            });
        }
    }
}

fn transport_error(error: reqwest::Error) -> Fault {
    if error.is_timeout() {
        Fault::TimedOut
    } else {
        Fault::Unreachable
    }
}

/// Decode one legacy stream event: return its `data:` payload when the event
/// name is `endpoint`, None otherwise (message events carry JSON-RPC frames).
fn endpoint_payload(event: &[u8]) -> Option<String> {
    // The SSE parser (Events::push) hands over the concatenated `data:`
    // payload alone; event names were consumed as framing. The first event on
    // a legacy stream is the endpoint address, so validate the payload shape.
    let text = std::str::from_utf8(event).ok()?;
    if text.is_empty()
        || text.len() > 4096
        || text.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    let absolute = text
        .split_once("://")
        .is_some_and(|(scheme, _)| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        });
    (absolute || text.starts_with('/')).then(|| text.to_owned())
}

/// Validate one JSON-RPC message that arrived on the legacy stream: it must
/// be a well-formed reply to the given id (no notifications pass here).
fn validate_reply(message: Map<String, Value>, id: u64) -> Result<Value, Fault> {
    if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || message.get("id").and_then(Value::as_u64) != Some(id)
        || message.contains_key("method")
    {
        return Err(Fault::InvalidResponse);
    }
    match (message.get("result"), message.get("error")) {
        (Some(_), None) | (None, Some(Value::Object(_))) => Ok(Value::Object(message)),
        _ => Err(Fault::InvalidResponse),
    }
}

/// Background reader for the legacy event stream: parse SSE frames, route
/// replies to waiters, drop notifications, and fail the whole connection on
/// any stream break (TL-26: invalid, no replay).
async fn read_legacy_stream(
    mut stream: Response,
    mut events: Events,
    bus: Arc<LegacyBus>,
) {
    // Raw bytes read since the last frame was dispatched in full. This, not
    // the parser's payload count, is what bounds memory while a frame grows:
    // it holds for every frame shape (one long `data:` line, many lines, or
    // a server that never sends a newline at all) and is the same accounting
    // the Streamable path's `read_response` applies to a whole response.
    let mut inflight = 0usize;
    loop {
        let chunk = match stream.chunk().await {
            Ok(Some(chunk)) => chunk,
            // A clean EOF still ends the server-push channel: without it no
            // reply can ever arrive, so the connection is invalid.
            Ok(None) | Err(_) => {
                bus.fail_all(Fault::SessionGone);
                return;
            }
        };
        inflight += chunk.len();
        // TL-27: the limit is per response, as on the Streamable path. This
        // stream is one long-lived connection carrying every response in turn
        // (TL-33), so `inflight` is reset at every frame boundary and never
        // accumulates over the connection. Judged per chunk, before any of
        // its bytes are parsed or buffered, so an oversized frame is refused
        // at the limit rather than after it has been held whole.
        let admission = bus.admission_limit();
        if inflight > admission {
            bus.fail_oversized(Culprit::ByLimit(admission));
            return;
        }
        for (index, byte) in chunk.iter().enumerate() {
            if let Some(frame) = events.push(*byte) {
                match serde_json::from_slice::<Value>(&frame) {
                    Ok(message) => {
                        if message.get("method").is_none() {
                            let id = message.get("id").and_then(Value::as_u64);
                            if frame.len() > bus.frame_limit(id) {
                                let culprit = bus.is_parked(id).then_some(id).flatten();
                                bus.fail_oversized(Culprit::Known(culprit));
                                return;
                            }
                            bus.deliver(message);
                        }
                    }
                    Err(e) => {
                        bus.fail_all(Fault::InvalidResponse);
                        return;
                    }
                }
                // A frame boundary, possibly in the middle of this chunk:
                // the count restarts from what the parser already holds for
                // the next frame plus the bytes of this chunk not yet pushed,
                // so a short frame followed by a long one in the same chunk
                // does not hand the long one a free head start.
                let consumed = index + 1;
                inflight = events.pending() + (chunk.len() - consumed);
            }
        }
    }
}

async fn read_response(
    mut response: Response,
    id: u64,
    method: &str,
) -> Result<Map<String, Value>, Fault> {
    let limit = if method == "tools/call" {
        MAX_TOOL_CALL_RESPONSE
    } else {
        MAX_MESSAGE
    };
    let media = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|mime| mime.split(';').next())
        .map(str::trim);
    let event_stream = match media {
        Some(mime) if mime.eq_ignore_ascii_case("text/event-stream") => true,
        Some(mime) if mime.eq_ignore_ascii_case("application/json") => false,
        _ => return Err(Fault::InvalidResponse),
    };
    if !event_stream
        && response
            .content_length()
            .is_some_and(|len| len > limit as u64)
    {
        return Err(Fault::Capacity);
    }
    let mut body = Vec::new();
    let mut events = Events::default();
    let mut received = 0usize;
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
        received += chunk.len();
        if received > limit {
            return Err(Fault::Capacity);
        }
        if !event_stream {
            body.extend_from_slice(&chunk);
            continue;
        }
        for byte in chunk {
            if let Some(message) = events.push(byte)
                && let Some(result) = rpc_reply(&message, id, true)?
            {
                return Ok(result);
            }
        }
    }
    if event_stream {
        return Err(Fault::InvalidResponse);
    }
    rpc_reply(&body, id, false)?.ok_or(Fault::InvalidResponse)
}

fn rpc_reply(
    body: &[u8],
    id: u64,
    event_stream: bool,
) -> Result<Option<Map<String, Value>>, Fault> {
    let Value::Object(mut reply) =
        serde_json::from_slice(body).map_err(|_| Fault::InvalidResponse)?
    else {
        return Err(Fault::InvalidResponse);
    };
    if reply.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(Fault::InvalidResponse);
    }
    if event_stream
        && !reply.contains_key("id")
        && reply.get("method").is_some_and(Value::is_string)
    {
        // Server notifications may precede the matching response on this POST.
        return Ok(None);
    }
    if reply.get("id").and_then(Value::as_u64) != Some(id) || reply.contains_key("method") {
        return Err(Fault::InvalidResponse);
    }
    match (reply.remove("result"), reply.remove("error")) {
        (Some(Value::Object(result)), None) => Ok(Some(result)),
        (None, Some(Value::Object(error)))
            if error.get("code").is_some_and(Value::is_i64)
                && error.get("message").is_some_and(Value::is_string) =>
        {
            Err(Fault::RpcError)
        }
        _ => Err(Fault::InvalidResponse),
    }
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
        // Standard SSE line endings: CRLF, LF, or CR. After a CR, swallow one
        // immediately-following LF so CRLF is a single break; a bare LF or CR
        // ends the line by itself. An empty line dispatches the accumulated
        // data buffer, which handles both CRLFCRLF and LFLF separators.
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

    /// Payload bytes accumulated for the frame still being received: the
    /// `data:` joined so far plus the line still open. The line counts
    /// because the commonest shape is one whole response on a single long
    /// `data:` line, which sits in `line` until its newline arrives.
    fn pending(&self) -> usize {
        self.data.len() + self.line.len()
    }
}

#[cfg(test)]
mod legacy_events_tests {
    use super::*;

    fn push_all(events: &mut Events, bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for b in bytes {
            if let Some(frame) = events.push(*b) {
                out.push(frame);
            }
        }
        out
    }

    #[test]
    fn real_server_chunk_sequence_parses_to_single_frames() {
        // chunk 0 exactly as the real server delivers it (LF separators).
        let chunk0 = b"event:endpoint\ndata:/project-workbench-server/project-management/mcp/messages?sessionId=abc\n\n";
        let mut events = Events::default();
        let frames = push_all(&mut events, chunk0);
        assert_eq!(frames.len(), 1, "one endpoint frame");
        // chunk 1 exactly as delivered after POST initialize.
        let chunk1 = b"event:message\ndata:{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}\n\n";
        let frames2 = push_all(&mut events, chunk1);
        assert_eq!(frames2.len(), 1, "one message frame: {:?}", frames2);
    }

    #[test]
    fn large_tools_frame_across_chunks_parses_once() {
        let mut events = Events::default();
        let head = b"event:endpoint\ndata:/m\n\n";
        assert_eq!(push_all(&mut events, head).len(), 1);
        // big frame split across two chunks mid-JSON
        let big = format!("event:message\ndata:{}\n\n", "{\"id\":3,\"result\":{\"tools\":[{\"n\":\"a\"}".to_owned() + &",".repeat(4000) + "]}}");
        let (a, b) = big.split_at(big.len() / 2);
        assert_eq!(push_all(&mut events, a.as_bytes()).len(), 0);
        assert_eq!(push_all(&mut events, b.as_bytes()).len(), 1);
    }

    #[test]
    fn pending_counts_the_line_still_being_received() {
        // The commonest shape of all: one whole response on a single `data:`
        // line. Until its newline arrives nothing sits in `data`, so a
        // pending() that ignored `line` would report an empty frame for a
        // frame of any size, and nothing could bound it while it grows.
        let mut events = Events::default();
        push_all(&mut events, b"event:message\n");
        assert_eq!(events.pending(), 0, "a completed line carries no payload");
        push_all(&mut events, b"data:{\"id\":7,\"result\":{\"content\":\"");
        let before = events.pending();
        assert!(before > 0, "a `data:` line counts as soon as it starts: {before}");
        for _ in 0..64 {
            push_all(&mut events, &[b'x'; 1024]);
        }
        let after = events.pending();
        assert_eq!(after, before + 64 * 1024, "pending() grows with the open line");
        assert!(push_all(&mut events, b"}}\n\n").len() == 1, "the line ends the frame");
        assert_eq!(events.pending(), 0, "a dispatched frame leaves nothing pending");
    }
}

/// TL-27 / TL-33: on the legacy HTTP+SSE transport the size limit belongs to
/// one response, exactly as on the Streamable path. The event stream is a
/// long-lived connection, so its lifetime total is not a limit.
#[cfg(test)]
mod legacy_limit_tests {
    use std::{convert::Infallible, sync::Mutex};

    use hyper::{
        Request, Response, StatusCode,
        body::{Bytes, Frame, Incoming},
        server::conn::http1,
        service::service_fn,
    };
    use hyper_util::rt::TokioIo;
    use http_body_util::{BodyExt, Empty, StreamBody, combinators::UnsyncBoxBody};
    use tokio::net::TcpListener;

     use super::*;

     const MIB: usize = 1024 * 1024;
    /// How big a chunk the scripted server writes, and how long it waits
    /// between two: small enough that a frame arrives over many reads, as a
    /// real server on a real socket delivers it.
    const CHUNK: usize = 64 * 1024;
    const CHUNK_PAUSE: Duration = Duration::from_millis(2);

     /// One legacy MCP server (TL-33): POST to the configured URL answers 404,
     /// so the engine degrades; GET opens the event stream whose first event
     /// names `/messages` as the message endpoint; each JSON-RPC reply is one
     /// `message` event on that stream. A `tools/call` for the tool `t<N>`
     /// answers with an N MiB text result; `tools/list` answers a catalogue of
     /// one tool whose `description` is as long as the request's `cursor` asks.
    /// A `tools/call` for the tool `s<N>` answers with one N MiB single-line
    /// `data:` frame pushed slowly, in `CHUNK`-sized pieces, and counts the
    /// bytes it managed to push before the client went away.
     /// The server counts the event streams it opened, so a test can tell a
     /// reused connection from a rebuilt one.
     #[derive(Clone)]
     struct LegacyServer {
         url: Url,
         streams_opened: Arc<AtomicU64>,
         stream: Arc<Mutex<Option<tokio::sync::mpsc::UnboundedSender<Bytes>>>>,
        pushed: Arc<AtomicU64>,
        /// `tools/list` calls acknowledged but deliberately never answered.
        held: Arc<AtomicU64>,
     }

     impl LegacyServer {
         async fn start() -> Self {
             let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
             let url =
                 Url::parse(&format!("http://{}/sse", listener.local_addr().unwrap())).unwrap();
             let server = Self {
                 url,
                 streams_opened: Arc::new(AtomicU64::new(0)),
                 stream: Arc::new(Mutex::new(None)),
                pushed: Arc::new(AtomicU64::new(0)),
                held: Arc::new(AtomicU64::new(0)),
             };
             // The accept loop lives as long as the test runtime.
             tokio::spawn({
                 let server = server.clone();
                 async move {
                     while let Ok((socket, _)) = listener.accept().await {
                         let server = server.clone();
                         tokio::spawn(async move {
                             let _ = http1::Builder::new()
                                 .serve_connection(
                                     TokioIo::new(socket),
                                     service_fn(move |request| {
                                         let server = server.clone();
                                         async move {
                                             Ok::<_, Infallible>(server.reply(request).await)
                                         }
                                     }),
                                 )
                                 .await;
                         });
                     }
                 }
             });
             server
         }

         fn streams_opened(&self) -> u64 {
             self.streams_opened.load(Ordering::SeqCst)
         }

         /// The scripted size rides in the tool name: `t<N>` asks for N MiB.
         fn mib(name: &Value) -> usize {
             name.as_str().unwrap().trim_start_matches('t').parse().unwrap()
         }

        /// Bytes the scripted server pushed onto the event stream so far.
        fn pushed(&self) -> usize {
            usize::try_from(self.pushed.load(Ordering::SeqCst)).unwrap()
        }

        /// How many `tools/list` calls the server is holding without an
        /// answer.
        fn held(&self) -> u64 {
            self.held.load(Ordering::SeqCst)
        }

        /// Push one single-line `data:` frame of `mib` MiB in `CHUNK`-sized
        /// pieces with a pause between them, counting what was pushed, and
        /// stop as soon as the client closes the stream. The frame opens with
        /// `event: message` and its `data:` line is the long one; the line is
        /// still open when the client refuses, so the terminator is never
        /// reached.
        async fn push_slowly(&self, id: u64, mib: usize) {
            let head = format!(
                "event: message\ndata: {{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\""
            )
            .into_bytes();
            let tail = b"\"}]}}\n\n".to_vec();
            self.push_pieces(head, tail, mib).await;
        }

        /// A frame boundary with a long open line behind it. The first write
        /// is a complete 9-byte frame (`data:1\n\n`: a reply to nobody,
        /// dropped on arrival) immediately followed by the start of one long
        /// `data:` line with no newline, all in one write, so the boundary
        /// falls inside the client's first read of it with that read's
        /// remaining bytes behind it. The rest of the line follows in
        /// `CHUNK`-sized writes with a pause, with no further boundary; the
        /// line is still open when the client refuses. Stopped as soon as the
        /// client closes the stream.
        async fn push_boundaries_then_payload(&self, mib: usize) {
            let sender = self
                .stream
                .lock()
                .unwrap()
                .as_ref()
                .expect("an open event stream")
                .clone();
            // First, one MiB of SSE comment lines. They carry no data and so
            // end no frame and open none, but they are what grows the
            // client's read buffer from its small start to its full size, so
            // that the boundary below lands in a large read rather than in
            // the first few KiB of the stream.
            // Whole lines only: a truncated last one would leave its line
            // open and swallow the `data:1` that follows into the same line.
            const COMMENT: &[u8] = b": keepalive\n";
            let filler: Vec<u8> =
                COMMENT.iter().cycle().take(MIB / COMMENT.len() * COMMENT.len()).cloned().collect();
            self.pushed.fetch_add(filler.len() as u64, Ordering::SeqCst);
            if sender.send(Bytes::from(filler)).is_err() {
                return;
            }
            tokio::time::sleep(CHUNK_PAUSE).await;
            // One write: the whole tiny frame, then the first MiB of the long
            // line. The client's first read of it holds the boundary with
            // that read's remaining bytes behind it.
            let mut first = b"data:1\n\ndata:".to_vec();
            first.resize(MIB, b'x');
            self.pushed.fetch_add(first.len() as u64, Ordering::SeqCst);
            if sender.send(Bytes::from(first)).is_err() {
                return;
            }
            tokio::time::sleep(CHUNK_PAUSE).await;
            let mut piece = vec![b'x'; CHUNK];
            for _ in 0..(mib - 1) * MIB / CHUNK {
                // The client refused and dropped the stream: stop pushing.
                if sender.send(Bytes::copy_from_slice(&piece)).is_err() {
                    break;
                }
                self.pushed.fetch_add(piece.len() as u64, Ordering::SeqCst);
                tokio::time::sleep(CHUNK_PAUSE).await;
            }
        }

        /// The writes themselves: `head`, then `mib` MiB of `x` on the same
        /// open line, then `tail`, a terminator the client must never reach,
        /// in `CHUNK`-sized pieces with a pause between them, stopped as soon
        /// as the client closes the stream.
        async fn push_pieces(&self, head: Vec<u8>, tail: Vec<u8>, mib: usize) {
            let sender = self
                .stream
                .lock()
                .unwrap()
                .as_ref()
                .expect("an open event stream")
                .clone();
            // The whole frame is materialised on the server side (it is the
            // scripted peer, not the code under test) and handed over in
            // pieces, so the client sees it arrive over many reads.
            let mut frame = head;
            frame.extend(std::iter::repeat_n(b'x', mib * MIB));
            frame.extend_from_slice(&tail);
            for piece in frame.chunks(CHUNK) {
                // The client refused and dropped the stream: stop pushing.
                if sender.send(Bytes::copy_from_slice(piece)).is_err() {
                    break;
                }
                self.pushed.fetch_add(piece.len() as u64, Ordering::SeqCst);
                tokio::time::sleep(CHUNK_PAUSE).await;
            }
        }

         fn plain(status: StatusCode) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
             Response::builder()
                 .status(status)
                .body(UnsyncBoxBody::new(Empty::<Bytes>::new()))
                 .unwrap()
         }

         async fn reply(&self, request: Request<Incoming>) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
             let (parts, incoming) = request.into_parts();
             match (parts.method.as_str(), parts.uri.path()) {
                 // The streamable probe: a structured 404 degrades to legacy.
                 ("POST", "/sse") => Self::plain(StatusCode::NOT_FOUND),
                 ("GET", "/sse") => {
                     self.streams_opened.fetch_add(1, Ordering::SeqCst);
                     let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
                     *self.stream.lock().unwrap() = Some(sender);
                     let first = Bytes::from_static(b"event: endpoint\ndata: /messages\n\n");
                     let opened = futures_util::stream::once(async move {
                         Ok::<_, Infallible>(Frame::data(first))
                     });
                     let replies =
                         futures_util::stream::unfold(receiver, |mut receiver| async move {
                             receiver.recv().await.map(|data| {
                                 (Ok::<_, Infallible>(Frame::data(data)), receiver)
                             })
                         });
                     let stream = futures_util::StreamExt::chain(opened, replies);
                     Response::builder()
                         .status(StatusCode::OK)
                         .header(CONTENT_TYPE, "text/event-stream")
                         .body(UnsyncBoxBody::new(StreamBody::new(stream)))
                         .unwrap()
                 }
                 ("POST", "/messages") => {
                     let body = incoming.collect().await.unwrap().to_bytes();
                     let message: Value = serde_json::from_slice(&body).unwrap();
                    let Some(id) = message["id"].as_u64() else {
                        // A notice (`notifications/initialized`) is acknowledged
                        // and never answered.
                        assert!(
                            message["method"].as_str().is_some_and(|method| method.starts_with("notifications/")),
                            "only a notice carries no id: {message}"
                        );
                        return Self::plain(StatusCode::ACCEPTED);
                    };
                    // `cursor: "held"` asks for a `tools/list` the server
                    // acknowledges but never answers, so the call stays parked
                    // on the stream for as long as the test needs a bystander.
                    if message["method"] == "tools/list"
                        && message["params"]["cursor"] == "held"
                    {
                        self.held.fetch_add(1, Ordering::SeqCst);
                        return Self::plain(StatusCode::ACCEPTED);
                    }
                    // `s<N>` or `b<N>` as the tool name (`tools/call`) or as
                    // the cursor (`tools/list`) asks for a long open `data:`
                    // line of N MiB pushed in pieces by a detached task, while
                    // this POST is acknowledged at once so the client is
                    // already waiting on the stream when the bytes arrive.
                    // `s`: the line is the frame's own `data:` line from the
                    // start. `b`: every write is a complete 9-byte frame
                    // followed by payload, so frame boundaries land inside the
                    // client's reads, each with payload behind it.
                    let scripted = message["params"]["name"]
                        .as_str()
                        .or(message["params"]["cursor"].as_str())
                        .and_then(|value| {
                             let kind = value.chars().next()?;
                             let rest = value.get(1..)?;
                             (kind == 's' || kind == 'b').then_some((kind, rest))
                        })
                        .and_then(|(kind, size)| Some((kind, size.parse::<usize>().ok()?)));
                    if let Some((kind, mib)) = scripted {
                        let server = self.clone();
                        tokio::spawn(async move {
                            if kind == 's' {
                                server.push_slowly(id, mib).await;
                            } else {
                                server.push_boundaries_then_payload(mib).await;
                            }
                        });
                        return Self::plain(StatusCode::ACCEPTED);
                    }
                     let result = match message["method"].as_str().unwrap() {
                         "initialize" => json!({
                             "protocolVersion": "2024-11-05",
                             "capabilities": {"tools": {}},
                             "serverInfo": {"name": "legacy-limit-fixture", "version": "1"},
                         }),
                         "tools/list" => {
                             let description: usize = message["params"]["cursor"]
                                 .as_str()
                                 .unwrap_or("0")
                                 .parse()
                                 .unwrap();
                             json!({"tools": [{
                                 "name": "one",
                                 "description": "d".repeat(description),
                                 "inputSchema": {"type": "object"},
                             }]})
                         }
                         "tools/call" => json!({"content": [{
                             "type": "text",
                             "text": "x".repeat(Self::mib(&message["params"]["name"]) * MIB),
                         }]}),
                         other => panic!("unexpected fixture method {other}"),
                     };
                     let frame = Bytes::from(
                         format!(
                             "event: message\ndata: {}\n\n",
                             json!({"jsonrpc": "2.0", "id": id, "result": result})
                         )
                         .into_bytes(),
                     );
                     self.stream
                         .lock()
                         .unwrap()
                         .as_ref()
                         .expect("an open event stream")
                         .send(frame)
                         .unwrap();
                     Self::plain(StatusCode::ACCEPTED)
                 }
                 _ => Self::plain(StatusCode::NOT_FOUND),
             }
         }
     }

    /// One pooled connection to the scripted server. The first `execute` drives
    /// the production handshake, so the degrade, the event stream and the
    /// initialize exchange all run as they do in production; every later
    /// `execute` on the returned handle is another exchange on that connection.
    /// The pool is returned too: it owns the connection for the test's life.
    async fn connect(server: &LegacyServer) -> (Pool, Borrowed) {
         let pool = Pool::new().unwrap();
         let endpoint = Endpoint {
             url: server.url.clone(),
             headers: HeaderMap::new(),
             timeout: Duration::from_secs(120),
             initialize_timeout: None,
             list_tools_timeout: None,
             call_tool_timeout: None,
             stateful: false,
         };
         let product = DevicePrincipal {
             product_id: "legacy-limit".into(),
             product_auth_version: 1,
             product_key_version: 1,
         };
        let connection = pool.checkout(endpoint, &product, "").unwrap();
        connection
             .execute("tools/list", json!({}), || std::future::ready(true))
             .await
             .expect("the legacy handshake completes");
        assert_eq!(server.streams_opened(), 1, "one handshake, one event stream");
        (pool, connection)
     }

     #[tokio::test]
     async fn two_large_tool_call_responses_share_one_legacy_connection() {
         let server = LegacyServer::start().await;
        let (_pool, connection) = connect(&server).await;
         // 9 MiB + 9 MiB = 18 MiB over one connection: above MAX_MESSAGE in
         // total, each response well below MAX_TOOL_CALL_RESPONSE.
         for _ in 0..2 {
             let result = connection
                 .execute(
                     "tools/call",
                     json!({"name": "t9", "arguments": {}}),
                     || std::future::ready(true),
                 )
                 .await;
             assert!(
                 matches!(result, Ok(ref reply) if reply["content"][0]["text"].as_str().is_some_and(|text| text.len() == 9 * MIB)),
                 "a 9 MiB tools/call response arrives: {result:?}"
             );
         }
         // The connection outlives its accumulated bytes: a third exchange and
         // no rebuilt event stream.
         let catalogue = connection
             .execute("tools/list", json!({}), || std::future::ready(true))
             .await;
         assert!(
             matches!(catalogue, Ok(ref reply) if reply["tools"][0]["name"] == "one"),
             "the connection is still usable: {catalogue:?}"
         );
         assert_eq!(
             server.streams_opened(),
             1,
             "one event stream served every exchange"
         );
     }

     #[tokio::test]
     async fn one_oversized_tool_call_response_fails_with_capacity() {
         let server = LegacyServer::start().await;
        let (_pool, connection) = connect(&server).await;
         let result = connection
             .execute(
                 "tools/call",
                 json!({"name": "t73", "arguments": {}}),
                 || std::future::ready(true),
             )
             .await;
         assert!(
             matches!(result, Err(Fault::Capacity)),
             "a 73 MiB tools/call response is refused: {result:?}"
         );
     }

     #[tokio::test]
     async fn an_oversized_catalogue_on_the_legacy_transport_still_meets_max_message() {
         let server = LegacyServer::start().await;
        let (_pool, connection) = connect(&server).await;
         // TL-27: only the tools/call response gets the larger budget; every
         // other reply is still bounded by the ordinary transport limit.
         let result = connection
             .execute(
                 "tools/list",
                 json!({"cursor": (MAX_MESSAGE + 1).to_string()}),
                 || std::future::ready(true),
             )
             .await;
         assert!(
             matches!(result, Err(Fault::Capacity)),
             "a reply above MAX_MESSAGE is refused: {result:?}"
         );
     }

    /// A frame that never ends must be refused while it is still arriving, at
    /// the limit, with the memory held bounded — not read to its end first
    /// and not left until the request deadline. The commonest shape is one
    /// whole response on a single `data:` line, which sits in the parser's
    /// open line until its newline comes, so this is the shape the server
    /// sends, in small pieces, and it never sends the newline.
    ///
    /// `write` is the size of the server's largest single write. The client
    /// judges once per chunk it reads, and a chunk is at most one read of the
    /// socket, so the read that crosses the limit overshoots it by less than
    /// one write; the server may then push once more before it sees the
    /// stream closed. The bound below is the limit plus those two writes, and
    /// no looser.
    /// What one `CHUNK_PAUSE` costs on this host. The time to the limit is made of the pusher's
    /// pauses, and a timer has a granularity of its own: a 2 ms pause is about 2 ms on macOS and
    /// Linux and about 16 ms on a Windows host that asked for nothing finer (measured
    /// 2026-12-31: the 72 MiB limit took 19 s there, against 2.3 s of nominal pauses, and a
    /// bound fixed at 10 s refused it).
    async fn pause_cost() -> Duration {
        const SAMPLES: u32 = 16;
        let started = Instant::now();
        for _ in 0..SAMPLES {
            tokio::time::sleep(CHUNK_PAUSE).await;
        }
        started.elapsed() / SAMPLES
    }

    async fn assert_refused_at_the_limit(request: (&str, Value), limit: usize, write: usize) {
        let pause = pause_cost().await;
        let server = LegacyServer::start().await;
        let (_pool, connection) = connect(&server).await;
        // Far more than any limit, and far more than the server can push in
        // the time a refusal at the limit takes: pushed whole it would take
        // four times as long, so a refusal that waits for the end is caught by
        // the elapsed bound below as well as by the pushed bound.
        let frame_mib = 300;
        let started = Instant::now();
        let result = connection.execute(request.0, request.1, || std::future::ready(true)).await;
        let elapsed = started.elapsed();
        assert!(
            matches!(result, Err(Fault::Capacity)),
            "refused with Capacity, not timed out or accepted: {result:?}"
        );
        // Give the detached pusher a moment to notice the closed stream, then
        // read how far it got.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let pushed = server.pushed();
        assert!(
            pushed <= limit + 2 * write,
            "the client went away near the {limit}-byte limit after the server pushed {pushed} bytes, \
             not after the whole {} MiB frame (limit + two {}-byte writes = {})",
            frame_mib,
            write,
            limit + 2 * write
        );
        // Halfway in pushes between the limit and the end of the frame, and two seconds for the
        // handshake: a refusal at the limit is under it with room, and one that waited for the
        // end is over it. (5.9 s at a 2 ms pause for the 72 MiB limit; 51 s at a 16 ms pause.)
        let pushes = |bytes: usize| u32::try_from(bytes / CHUNK).unwrap();
        let bound = Duration::from_secs(2) + pause * ((pushes(limit) + pushes(frame_mib * MIB)) / 2);
        assert!(
            elapsed < bound,
            "refused at the limit in {elapsed:?}, well before the request deadline (bound {bound:?} at {pause:?} a pause)"
        );
    }

    #[tokio::test]
    async fn an_endless_single_line_tool_call_frame_is_refused_at_the_tools_call_limit() {
        // A tools/call is parked, so the admission ceiling is the 72 MiB
        // tools/call budget; the frame is far past it.
        assert_refused_at_the_limit(
            ("tools/call", json!({"name": "s300", "arguments": {}})),
            MAX_TOOL_CALL_RESPONSE,
            CHUNK,
        )
        .await;
    }

    #[tokio::test]
    async fn an_endless_single_line_catalogue_frame_is_refused_at_max_message() {
        // Only a tools/list is parked, so the same endless frame meets the
        // ordinary 16 MiB limit (TL-27: the larger budget is for tools/call).
        assert_refused_at_the_limit(
            ("tools/list", json!({"cursor": "s300"})),
            MAX_MESSAGE,
            CHUNK,
        )
        .await;
    }

    #[tokio::test]
    async fn bytes_after_a_frame_boundary_in_the_same_chunk_still_count_toward_the_limit() {
        // After one MiB of comment filler (which opens no frame and so ends
        // none, and only serves to grow the client's reads to their full
        // size), one write holds a complete 9-byte frame and then the start
        // of a long open line; the rest of the line follows in small writes.
        // The client's first read of that write is about half a MiB, so the
        // boundary after the tiny frame has that much behind it in the same
        // read. The count must restart there with all of it, and the refusal
        // then lands at the 16 MiB limit like any other shape. Were the count
        // reset to what the parser holds alone, that half MiB would be a free
        // head start and the refusal would land half a MiB past the limit —
        // outside the bound below.
        let server = LegacyServer::start().await;
        let (_pool, connection) = connect(&server).await;
        let result = connection
            .execute("tools/list", json!({"cursor": "b300"}), || std::future::ready(true))
            .await;
        assert!(
            matches!(result, Err(Fault::Capacity)),
            "refused with Capacity: {result:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        let pushed = server.pushed();
        // The filler is counted here (the server did push it) though the
        // boundary settles it out of the client's count; then the read that
        // crosses the limit, plus at most one more write the server pushes
        // before it sees the stream closed.
        let bound = MIB + MAX_MESSAGE + 2 * CHUNK;
        assert!(
            pushed <= bound,
            "refused at the filler plus the 16 MiB limit plus two {}-byte writes ({}), after the server pushed \
             {pushed} bytes: the bytes behind the frame boundary must count toward the limit",
            CHUNK,
            bound
        );
    }

    #[tokio::test]
    async fn only_the_oversized_call_ends_as_capacity_and_bystanders_as_session_gone() {
        // Two calls parked on one legacy connection. The tools/call's
        // response is too large and breaks the stream (TL-33); the tools/list
        // never gets an answer because its stream is gone. TL-26: each call
        // ends with its own failure, so the caller whose response was
        // oversized is told so (mcp_resource_exhausted) and the bystander is
        // told the connection is gone (mcp_unreachable), never that its own
        // response was too large.
        let server = LegacyServer::start().await;
        let (_pool, connection) = connect(&server).await;
        let (bystander, oversized) = tokio::join!(
            async {
                // Held by the server: it stays parked until the stream breaks.
                connection
                    .execute("tools/list", json!({"cursor": "held"}), || std::future::ready(true))
                    .await
            },
            async {
                // Let the bystander park first, then overflow the stream.
                let mut waited = 0;
                while server.held() == 0 {
                    assert!(waited < 200, "the bystander never reached the server");
                    waited += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                connection
                    .execute(
                        "tools/call",
                        json!({"name": "t73", "arguments": {}}),
                        || std::future::ready(true),
                    )
                    .await
            }
        );
        assert!(
            matches!(oversized, Err(Fault::Capacity)),
            "the call whose response was oversized ends as Capacity: {oversized:?}"
        );
        assert!(
            matches!(bystander, Err(Fault::SessionGone)),
            "the bystander ends as SessionGone, not Capacity: {bystander:?}"
        );
        let bus = &connection
            .0
            .hello
            .get()
            .expect("the handshake completed")
            .legacy
            .as_ref()
            .expect("the legacy transport")
            .bus;
        assert!(bus.broken(), "the whole connection is invalid (TL-33)");
    }
 }
