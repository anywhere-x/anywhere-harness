//! Single-attempt HTTP model protocols (PV-02, PV-03, PV-07, PV-11, PV-12).
//!
//! The Runtime resolves the effective configuration, opens sealed values, and owns
//! the scope of any forwarded headers. It also owns cancellation, retry and persistence.

#[cfg(test)]
mod idle_pool;

mod anthropic;
mod chat;
mod headers;
pub(crate) mod media;
pub(crate) mod native;
mod output;
pub(crate) mod request;
mod sse;
mod stream;
mod wait;

pub use media::{ModelAttachmentReader, media_allowed};
pub use request::{parse_http_endpoint, wire_name as wire_tool_name};
pub use wait::{HttpWait, HttpWaitHook, HttpWaitKind};

/// Reuse the model transport's pending-to-wake probe for bench Device HTTP.
#[cfg(feature = "bench-io-wait")]
pub async fn track_http_wait<T>(
    kind: HttpWaitKind,
    hook: &HttpWaitHook<'_>,
    work: impl std::future::Future<Output = T>,
) -> T {
    wait::track(kind, hook, work).await
}

use anywhere_engine_core::{AssistantMessage, Message, ModelFailed};
use reqwest::{Client, Response, StatusCode, header};
use serde_json::{Map, Value};
use std::fmt;
use std::future::Future;
use std::time::{Duration, SystemTime};
use tokio::time::{Instant, timeout_at};

/// Idle pooled model connections are dropped on the next checkout after this.
/// Shorter than Node's 5s keep-alive and the same cap the product uses for undici.
pub(crate) const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelProtocol {
    OpenAiResponses,
    OpenAiChat,
    AnthropicMessages,
}

impl ModelProtocol {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiResponses => "openai-responses",
            Self::OpenAiChat => "openai-chat",
            Self::AnthropicMessages => "anthropic-messages",
        }
    }

    pub(crate) fn from_name(name: &str) -> Option<Self> {
        [
            Self::OpenAiResponses,
            Self::OpenAiChat,
            Self::AnthropicMessages,
        ]
        .into_iter()
        .find(|protocol| protocol.as_str() == name)
    }

    pub(crate) fn endpoint(self, base_url: &str) -> Result<reqwest::Url, AttemptFailure> {
        let suffix = match self {
            Self::OpenAiResponses => "responses",
            Self::OpenAiChat => "chat/completions",
            Self::AnthropicMessages => "messages",
        };
        request::endpoint(base_url, suffix)
    }
}

/// Responses-compatible endpoints may implement functions but not Custom Tools.
pub const DEFAULT_SUPPORTS_CUSTOM_TOOLS: bool = true;

pub fn supports_custom_tools(model: &Map<String, Value>) -> bool {
    model.get("provider").and_then(Value::as_str) == Some(ModelProtocol::OpenAiResponses.as_str())
        && model.get("supports_custom_tools").map_or(DEFAULT_SUPPORTS_CUSTOM_TOOLS, |v| v == true)
}

/// Effective configuration for one attempt. The timeouts come from the Runtime's
/// validated configuration. Header pairs preserve case-insensitive duplicates for validation.
#[derive(Clone)]
pub struct ResponsesConfig {
    pub base_url: String,
    pub model: String,
    pub api_key: Option<String>,
    pub session_id: Option<String>,
    /// Bounds connection/response headers and each subsequent network read.
    pub timeout: Duration,
    /// Bounds waiting for the first or next effective output independently of network traffic.
    pub output_idle_timeout: Duration,
    pub temperature: Option<f64>,
    pub max_output_tokens: Option<u64>,
    /// MIME patterns. Empty uses the text-only default (M-06).
    pub input_types: Vec<String>,
    pub supports_custom_tools: bool,
    pub extra_body: Map<String, Value>,
    /// Fixed header values opened for this outbound attempt by the caller.
    pub extra_headers: Vec<(String, String)>,
    /// Response source name to subsequent request target name.
    pub response_header_forwarding: Vec<(String, String)>,
    pub(crate) response_budget: Option<usize>,
}

impl ResponsesConfig {
    pub fn new(
        base_url: impl Into<String>,
        model: impl Into<String>,
        timeout: Duration,
        output_idle_timeout: Duration,
    ) -> Self {
        Self {
            base_url: base_url.into(),
            model: model.into(),
            api_key: None,
            session_id: None,
            timeout,
            output_idle_timeout,
            temperature: None,
            max_output_tokens: None,
            input_types: Vec::new(),
            supports_custom_tools: DEFAULT_SUPPORTS_CUSTOM_TOOLS,
            extra_body: Map::new(),
            extra_headers: Vec::new(),
            response_header_forwarding: Vec::new(),
            response_budget: None,
        }
    }
}

impl fmt::Debug for ResponsesConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponsesConfig")
            .field("timeout", &self.timeout)
            .field("output_idle_timeout", &self.output_idle_timeout)
            .field("fixed_header_count", &self.extra_headers.len())
            .field(
                "forwarding_rule_count",
                &self.response_header_forwarding.len(),
            )
            .finish_non_exhaustive()
    }
}

/// Active function declaration. `name` is the engine's tool identity.
pub struct ResponsesTool {
    /// A declared text grammar selects a Responses custom tool.
    pub custom_grammar: Option<&'static str>,
    pub name: String,
    pub description: String,
    pub parameters: Value,
    pub side_effect: bool,
    /// The definition says this tool only decides whether to wait for the inbox
    /// and has no external effect. Not sent to the model.
    pub inbox_wait_only: bool,
    /// Display-only. Never serialized into any provider request; attached to the
    /// live tool-call delta and the finished `ToolCall` from this declaration.
    pub title: Option<String>,
}

/// Transient events for the caller. A successful return supplies the terminal message.
pub enum AttemptEvent<'a> {
    /// A snapshot of valid single values for declared response source names. Emitted
    /// once on arrival when there are forwarding rules, including on error responses.
    /// Source names are lowercase. Values are sensitive and scoped by the Runtime.
    ResponseHeaders(&'a [(String, String)]),
    TextDelta(&'a str),
    ReasoningDelta(&'a str),
    ToolCallDelta {
        output_index: u64,
        call_id: Option<&'a str>,
        name: Option<&'a str>,
        arguments_delta: &'a str,
        /// Declared by the active tool declaration for this call's wire name.
        /// `None` when the identity is still unknown or no declaration matches.
        title: Option<&'a str>,
    },
}

impl fmt::Debug for AttemptEvent<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ResponseHeaders(headers) => f
                .debug_tuple("ResponseHeaders")
                .field(&headers.len())
                .finish(),
            Self::TextDelta(_) => f.write_str("TextDelta(..)"),
            Self::ReasoningDelta(_) => f.write_str("ReasoningDelta(..)"),
            Self::ToolCallDelta { output_index, .. } => f
                .debug_struct("ToolCallDelta")
                .field("output_index", output_index)
                .finish_non_exhaustive(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureCategory {
    Retryable,
    ContextOverflow,
    Fatal,
}

impl FailureCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retryable => "retryable",
            Self::ContextOverflow => "context_overflow",
            Self::Fatal => "fatal",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureKind {
    InvalidConfig(&'static str),
    ClientSetup,
    Network,
    NetworkTimeout,
    OutputIdleTimeout,
    Redirect,
    HttpStatus,
    InvalidStream,
    MissingTerminal,
    ProviderError,
}

/// Safe diagnostics for this attempt. Provider text, URLs and headers are excluded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttemptFailure {
    pub category: FailureCategory,
    pub kind: FailureKind,
    pub status: Option<u16>,
    pub retry_after: Option<Duration>,
}

impl AttemptFailure {
    const fn new(category: FailureCategory, kind: FailureKind) -> Self {
        Self {
            category,
            kind,
            status: None,
            retry_after: None,
        }
    }

    const fn invalid_config(field: &'static str) -> Self {
        Self::new(FailureCategory::Fatal, FailureKind::InvalidConfig(field))
    }

    const fn invalid_stream() -> Self {
        Self::new(FailureCategory::Fatal, FailureKind::InvalidStream)
    }

    const fn missing_terminal() -> Self {
        Self::new(FailureCategory::Retryable, FailureKind::MissingTerminal)
    }

    fn with_status(mut self, status: StatusCode) -> Self {
        self.status = Some(status.as_u16());
        self
    }
}

impl fmt::Display for AttemptFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let FailureKind::InvalidConfig(field) = self.kind {
            return write!(f, "invalid model HTTP configuration at {field}");
        }
        write!(f, "model HTTP {:?} ({})", self.kind, self.category.as_str())?;
        if let Some(status) = self.status {
            write!(f, ", HTTP {status}")?;
        }
        Ok(())
    }
}

impl std::error::Error for AttemptFailure {}

impl From<AttemptFailure> for ModelFailed {
    fn from(failure: AttemptFailure) -> Self {
        Self {
            category: failure.category.as_str().into(),
            detail: failure.to_string(),
        }
    }
}

/// Reusable Rustls HTTP client. All attempts have an explicit destination.
#[derive(Clone)]
pub struct ResponsesClient {
    client: Client,
    loopback_only: bool,
}

impl ResponsesClient {
    pub fn new() -> Result<Self, AttemptFailure> {
        Self::build(None, Some(POOL_IDLE_TIMEOUT))
    }

    /// Inject a private root only into an isolated HTTPS test client. Every
    /// request made by this client must address a literal loopback IP.
    pub fn with_loopback_root(certificate: reqwest::Certificate) -> Result<Self, AttemptFailure> {
        Self::build(Some(certificate), Some(POOL_IDLE_TIMEOUT))
    }

    /// Same client as production, with a stand-in idle cap. `None` keeps idle
    /// sockets until the pool itself is dropped. Not a product setting.
    #[cfg(test)]
    pub(crate) fn with_pool_idle_timeout(idle: Option<Duration>) -> Result<Self, AttemptFailure> {
        Self::build(None, idle)
    }

    fn build(
        root: Option<reqwest::Certificate>,
        idle: Option<Duration>,
    ) -> Result<Self, AttemptFailure> {
        let loopback_only = root.is_some();
        let mut builder = Client::builder()
            .use_rustls_tls()
            .redirect(reqwest::redirect::Policy::none())
            .referer(false)
            .no_proxy()
            .retry(reqwest::retry::never())
            // PV-12: drop idle sockets before common servers close keep-alive.
            .pool_idle_timeout(idle);
        if let Some(root) = root {
            builder = builder.tls_built_in_root_certs(false).add_root_certificate(root);
        }
        builder.build()
            .map(|client| Self { client, loopback_only })
            .map_err(|_| AttemptFailure::new(FailureCategory::Fatal, FailureKind::ClientSetup))
    }

    /// Sends one POST and returns an assistant message only for an explicit terminal
    /// event. Dropping the future cancels the in-flight operation.
    ///
    /// `forwarded_headers` are target/value pairs from the Runtime's trusted state
    /// for this scope. The adapter checks their names against the configured targets.
    /// Use the response event to collect an attempt's received values, even on failure.
    pub async fn call(
        &self,
        config: &ResponsesConfig,
        context: &[Message],
        tools: &[ResponsesTool],
        forwarded_headers: &[(String, String)],
        on_event: impl FnMut(AttemptEvent<'_>) + Send,
    ) -> Result<AssistantMessage, AttemptFailure> {
        self.call_protocol(
            ModelProtocol::OpenAiResponses,
            config,
            context,
            tools,
            forwarded_headers,
            on_event,
            None,
            &native::NativeExchange::default(),
            media::Media::new(&config.input_types),
        )
        .await
        .map(|reply| reply.message)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn call_protocol(
        &self,
        protocol: ModelProtocol,
        config: &ResponsesConfig,
        context: &[Message],
        tools: &[ResponsesTool],
        forwarded_headers: &[(String, String)],
        on_event: impl FnMut(AttemptEvent<'_>) + Send,
        on_wait: Option<&HttpWaitHook<'_>>,
        native: &native::NativeExchange<'_>,
        media: media::Media<'_>,
    ) -> Result<native::AttemptReply, AttemptFailure> {
        self.prepare_protocol(protocol, config, context, tools, forwarded_headers, native, media)?
            .send(config, on_event, on_wait)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_protocol<'a>(
        &self,
        protocol: ModelProtocol,
        config: &ResponsesConfig,
        context: &[Message],
        tools: &'a [ResponsesTool],
        forwarded_headers: &[(String, String)],
        native: &native::NativeExchange<'_>,
        media: media::Media<'_>,
    ) -> Result<PreparedAttempt<'a>, AttemptFailure> {
        let url = protocol.endpoint(&config.base_url)?;
        if self.loopback_only
            && (url.scheme() != "https" || !url.host_str().is_some_and(|host| {
                host.trim_matches(['[', ']']).parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
            }))
        {
            return Err(AttemptFailure::invalid_config("model.base_url"));
        }
        let (request_headers, response_sources) =
            headers::prepare(protocol, config, forwarded_headers)?;
        let (body, names) = request::body(protocol, config, context, tools, native, &media)?;
        Ok(PreparedAttempt {
            protocol,
            request: self.client.post(url).headers(request_headers).body(body),
            response_sources,
            names,
            collect_native: native.collect,
        })
    }
}

pub(crate) struct PreparedAttempt<'a> {
    protocol: ModelProtocol,
    request: reqwest::RequestBuilder,
    response_sources: Vec<header::HeaderName>,
    names: request::ToolNames<'a>,
    collect_native: bool,
}

impl PreparedAttempt<'_> {
    pub(crate) async fn send(
        self,
        config: &ResponsesConfig,
        mut on_event: impl FnMut(AttemptEvent<'_>) + Send,
        on_wait: Option<&HttpWaitHook<'_>>,
    ) -> Result<native::AttemptReply, AttemptFailure> {
        let Self { protocol, request, response_sources, names, collect_native } = self;
        let start = Instant::now();
        let idle = deadline(
            start,
            config.output_idle_timeout,
            "model.output_idle_timeout_s",
        )?;
        let network = deadline(start, config.timeout, "model.timeout_s")?;
        let mut response = await_io(
            network,
            idle,
            request.send(),
            HttpWaitKind::ResponseHead,
            on_wait,
        )
        .await?;
        let status = response.status();
        crate::compaction_diag::response(status.as_u16());
        if !response_sources.is_empty() {
            let selected = headers::selected(response.headers(), &response_sources);
            on_event(AttemptEvent::ResponseHeaders(&selected));
        }
        if !status.is_success() {
            return Err(http_failure(protocol, &mut response, config.timeout, idle, on_wait).await);
        }
        let is_sse = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"));
        let result = async {
            let mut input = StreamInput {
                response: &mut response,
                config,
                idle,
                on_wait,
                bytes_remaining: config.response_budget,
            };
            if !is_sse {
                if protocol != ModelProtocol::OpenAiChat {
                    return Err(AttemptFailure::invalid_stream());
                }
                let payload = input.chat_json().await?;
                return chat::ChatStream::new(start)
                    .completion(&payload, &config.model, &names, Instant::now())
                    .map(Into::into);
            }
            match protocol {
                ModelProtocol::OpenAiResponses => {
                    let mut stream = stream::ResponseStream::new(start, collect_native);
                    let (terminal, now) = input
                        .until_terminal(|frame, now| {
                            stream.accept(frame, &names, now, &mut on_event)
                        })
                        .await?;
                    match terminal {
                        Some(terminal) => stream.finish(terminal, &config.model, &names, now),
                        None => stream.finish_at_eof(&config.model, &names, now),
                    }
                }
                ModelProtocol::OpenAiChat => {
                    let mut stream = chat::ChatStream::new(start);
                    let (terminal, now) = input
                        .until_terminal(|frame, now| {
                            stream.accept(frame, &names, now, &mut on_event)
                        })
                        .await?;
                    terminal.ok_or_else(AttemptFailure::missing_terminal)?;
                    stream.finish(&config.model, &names, now).map(Into::into)
                }
                ModelProtocol::AnthropicMessages => {
                    let mut stream = anthropic::AnthropicStream::new(start, collect_native);
                    let (terminal, now) = input
                        .until_terminal(|frame, now| {
                            stream.accept(frame, &names, now, &mut on_event)
                        })
                        .await?;
                    terminal.ok_or_else(AttemptFailure::missing_terminal)?;
                    stream.finish(&config.model, &names, now)
                }
            }
        }
        .await;
        result.map_err(|failure| failure.with_status(status))
    }
}

struct StreamInput<'a> {
    response: &'a mut Response,
    config: &'a ResponsesConfig,
    idle: Instant,
    on_wait: Option<&'a HttpWaitHook<'a>>,
    bytes_remaining: Option<usize>,
}

impl StreamInput<'_> {
    fn accept_bytes(&mut self, len: usize) -> Result<(), AttemptFailure> {
        if let Some(remaining) = &mut self.bytes_remaining {
            *remaining = remaining.checked_sub(len).ok_or_else(AttemptFailure::invalid_stream)?;
        }
        Ok(())
    }

    async fn until_terminal<T>(
        &mut self,
        mut accept: impl FnMut(sse::Frame, Instant) -> Result<stream::FrameOutcome<T>, AttemptFailure>,
    ) -> Result<(Option<T>, Instant), AttemptFailure> {
        let mut decoder = sse::Decoder::default();
        loop {
            let network = deadline(Instant::now(), self.config.timeout, "model.timeout_s")?;
            let Some(chunk) = await_io(
                network,
                self.idle,
                self.response.chunk(),
                HttpWaitKind::ResponseBody,
                self.on_wait,
            )
            .await?
            else {
                return if decoder.at_frame_boundary() {
                    Ok((None, Instant::now()))
                } else {
                    Err(AttemptFailure::missing_terminal())
                };
            };
            self.accept_bytes(chunk.len())?;
            let mut bytes = chunk.as_ref();
            while let Some(frame) = decoder.next(&mut bytes)? {
                let now = Instant::now();
                if now >= self.idle {
                    return Err(AttemptFailure::new(
                        FailureCategory::Retryable,
                        FailureKind::OutputIdleTimeout,
                    ));
                }
                match accept(frame, now)? {
                    stream::FrameOutcome::Ignored => {}
                    stream::FrameOutcome::Progress => {
                        self.idle = deadline(
                            now,
                            self.config.output_idle_timeout,
                            "model.output_idle_timeout_s",
                        )?;
                    }
                    stream::FrameOutcome::Terminal(terminal) => return Ok((Some(terminal), now)),
                }
            }
        }
    }

    async fn chat_json(&mut self) -> Result<Value, AttemptFailure> {
        const MAX_BYTES: usize = 16 * 1024 * 1024;
        let mut body = Vec::new();
        loop {
            let network = deadline(Instant::now(), self.config.timeout, "model.timeout_s")?;
            let Some(chunk) = await_io(
                network,
                self.idle,
                self.response.chunk(),
                HttpWaitKind::ResponseBody,
                self.on_wait,
            )
            .await?
            else {
                break;
            };
            self.accept_bytes(chunk.len())?;
            if chunk.len() > MAX_BYTES - body.len() {
                return Err(AttemptFailure::invalid_stream());
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| AttemptFailure::invalid_stream())
    }
}

fn deadline(
    start: Instant,
    timeout: Duration,
    field: &'static str,
) -> Result<Instant, AttemptFailure> {
    if timeout.is_zero() {
        return Err(AttemptFailure::invalid_config(field));
    }
    start
        .checked_add(timeout)
        .ok_or_else(|| AttemptFailure::invalid_config(field))
}

async fn await_io<T>(
    network: Instant,
    idle: Instant,
    work: impl Future<Output = Result<T, reqwest::Error>>,
    kind: HttpWaitKind,
    on_wait: Option<&HttpWaitHook<'_>>,
) -> Result<T, AttemptFailure> {
    let (end, failure_kind) = if idle <= network {
        (idle, FailureKind::OutputIdleTimeout)
    } else {
        (network, FailureKind::NetworkTimeout)
    };
    let expired = AttemptFailure::new(FailureCategory::Retryable, failure_kind);
    if Instant::now() >= end {
        return Err(expired);
    }
    let timed = timeout_at(end, work);
    let result = match on_wait {
        Some(hook) => wait::track(kind, hook, timed).await,
        None => timed.await,
    };
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) if error.is_builder() => Err(AttemptFailure::new(
            FailureCategory::Fatal,
            FailureKind::ClientSetup,
        )),
        Ok(Err(error)) if error.is_timeout() => Err(AttemptFailure::new(
            FailureCategory::Retryable,
            FailureKind::NetworkTimeout,
        )),
        Ok(Err(_)) => Err(AttemptFailure::new(
            FailureCategory::Retryable,
            FailureKind::Network,
        )),
        Err(_) => Err(expired),
    }
}

fn error_object(body: &Value) -> &Value {
    body.get("error")
        .filter(|value| value.is_object())
        .unwrap_or(body)
}

fn provider_error(body: &Value) -> FailureCategory {
    let error = error_object(body);
    let code = error
        .get("code")
        .and_then(Value::as_str)
        .or_else(|| error.get("type").and_then(Value::as_str));
    match code {
        Some("context_length_exceeded") => FailureCategory::ContextOverflow,
        Some("server_error" | "rate_limit_exceeded" | "rate_limit_error") => {
            FailureCategory::Retryable
        }
        _ => FailureCategory::Fatal,
    }
}

async fn http_failure(
    protocol: ModelProtocol,
    response: &mut Response,
    timeout: Duration,
    idle: Instant,
    on_wait: Option<&HttpWaitHook<'_>>,
) -> AttemptFailure {
    let status = response.status();
    let kind = if status.is_redirection() {
        FailureKind::Redirect
    } else {
        FailureKind::HttpStatus
    };
    let mut failure = AttemptFailure::new(FailureCategory::Fatal, kind).with_status(status);
    if status.is_server_error() || matches!(status.as_u16(), 408 | 409 | 429) {
        failure.category = FailureCategory::Retryable;
        failure.retry_after = retry_after(response);
    } else if status == StatusCode::BAD_REQUEST
        && let Some(body) = error_body(response, timeout, idle, on_wait).await
    {
        let overflow = match protocol {
            ModelProtocol::OpenAiResponses => {
                provider_error(&body) == FailureCategory::ContextOverflow
            }
            ModelProtocol::OpenAiChat => chat::http_context_overflow(&body),
            ModelProtocol::AnthropicMessages => anthropic::http_context_overflow(&body),
        };
        if overflow {
            failure.category = FailureCategory::ContextOverflow;
        }
    }
    failure
}

fn retry_after(response: &Response) -> Option<Duration> {
    let values = response.headers().get_all(header::RETRY_AFTER);
    let mut values = values.iter();
    let value = values.next()?.to_str().ok()?.trim();
    if values.next().is_some() {
        return None;
    }
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return value.parse().ok().map(Duration::from_secs);
    }
    httpdate::parse_http_date(value)
        .ok()
        .map(|date| date.duration_since(SystemTime::now()).unwrap_or_default())
}

async fn error_body(
    response: &mut Response,
    timeout: Duration,
    idle: Instant,
    on_wait: Option<&HttpWaitHook<'_>>,
) -> Option<Value> {
    const MAX_ERROR_BYTES: usize = 16 * 1024;
    let network = Instant::now().checked_add(timeout)?;
    let mut body = Vec::new();
    while let Some(chunk) = await_io(
        network,
        idle,
        response.chunk(),
        HttpWaitKind::ResponseBody,
        on_wait,
    )
    .await
    .ok()?
    {
        if chunk.len() > MAX_ERROR_BYTES - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).ok()
}
