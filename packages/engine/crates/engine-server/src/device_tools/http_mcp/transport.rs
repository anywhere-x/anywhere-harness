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
    waiters: HashMap<u64, oneshot::Sender<Result<Value, Fault>>>,
}

impl LegacyBus {
    fn broken(&self) -> bool {
        self.state.lock().expect("MCP legacy bus").broken
    }

    fn fail_all(&self, fault: Fault) {
        let mut state = self.state.lock().expect("MCP legacy bus");
        state.broken = true;
        for (_, waiter) in state.waiters.drain() {
            let _ = waiter.send(Err(fault.clone()));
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
        if let Some(waiter) = state.waiters.remove(&id) {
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
        bus.state
            .lock()
            .expect("MCP legacy bus")
            .waiters
            .insert(wire_id, sender);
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
        let (sender, receiver) = oneshot::channel();
        link.bus
            .state
            .lock()
            .expect("MCP legacy bus")
            .waiters
            .insert(id, sender);
        let posted = self.legacy_post(&link.postings, body).await?;
        if posted.status() == StatusCode::NOT_FOUND {
            // The session behind the message endpoint is gone.
            link.bus.fail_all(Fault::SessionGone);
            return Err(Fault::SessionGone);
        }
        if !posted.status().is_success() {
            return Err(Fault::Unreachable);
        }
        let limit = if method == "tools/call" {
            MAX_TOOL_CALL_RESPONSE
        } else {
            MAX_MESSAGE
        };
        let _ = limit;
        let reply = timeout_at(deadline, async {
            let _ = posted.text().await.map_err(transport_error)?;
            receiver.await.map_err(|_| Fault::SessionGone)
        })
        .await
        .map_err(|_| Fault::TimedOut)??;
        link.bus
            .state
            .lock()
            .expect("MCP legacy bus")
            .waiters
            .remove(&id);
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
    let mut received = 0usize;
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
        received += chunk.len();
        if received > MAX_MESSAGE {
            bus.fail_all(Fault::Capacity);
            return;
        }
        for byte in chunk {
            if let Some(frame) = events.push(byte) {
                match serde_json::from_slice::<Value>(&frame) {
                    Ok(message) => {
                        if message.get("method").is_none() {
                            bus.deliver(message);
                        }
                    }
                    Err(e) => {
                        bus.fail_all(Fault::InvalidResponse);
                        return;
                    }
                }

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
}
