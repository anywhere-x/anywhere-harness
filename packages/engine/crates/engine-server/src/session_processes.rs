//! DO-12..14 product process entrance. Device handles come only from committed starts.

mod log;
mod directory;

use std::time::Duration;

use anywhere_engine_core::PortFuture;
use anywhere_engine_store::store::{
    ProductSource, RunWriteGuard, StoreError,
    background_process::{
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessKey,
        BackgroundProcessSettlement, BackgroundProcessTerminal, BackgroundProcessTiming,
        BackgroundSettlementOutcome,
    },
    observe::{ObservationSource, ObserveAuthorization, ObserveError, ObserveTarget},
    process_reads::{ProcessRecord, ProcessState},
};
use futures_util::{StreamExt, stream};
use http_body_util::BodyExt;
use hyper::{Method, Request, Response, StatusCode, body::Incoming};
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout, timeout_at};

use crate::{
    AppState,
    committed_docs::CommitCue,
    device_tools::{ProcessError, ProcessStatus},
    engine_store::EngineStore,
    http::routes::{ResponseBody, json_response},
    identity::authenticate_product,
    message_bus::Target,
};

const AUTH_BUDGET: Duration = Duration::from_secs(2);
const STOP_ADMISSION: Duration = Duration::from_secs(10);
const STATUSES_BUDGET: Duration = Duration::from_secs(3);
const STATUSES_CONCURRENCY: usize = 4;

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Directory,
    DirectoryUpdates,
    Log,
    Stop,
}

impl Operation {
    pub(crate) fn from_request(request: &Request<Incoming>) -> Option<Self> {
        if request.method() != Method::POST {
            return None;
        }
        Some(match request.uri().path() {
            "/v1/sessions/processes/directory" => Self::Directory,
            "/v1/sessions/processes/directory/updates" => Self::DirectoryUpdates,
            "/v1/sessions/processes/log" => Self::Log,
            "/v1/sessions/processes/stop" => Self::Stop,
            _ => return None,
        })
    }

    pub(crate) async fn serve(
        self,
        state: &AppState<impl EngineStore>,
        request: Request<Incoming>,
    ) -> Response<ResponseBody> {
        self.handle(state, request)
            .await
            .unwrap_or_else(Error::into_response)
    }

    async fn handle(
        self,
        state: &AppState<impl EngineStore>,
        request: Request<Incoming>,
    ) -> Result<Response<ResponseBody>, Error> {
        if request.uri().query().is_some() || request.uri().authority().is_some() {
            return Err(Error::invalid());
        }
        if *state.shutdown.borrow() {
            return Err(Error::Draining);
        }
        let principal = match timeout(
            AUTH_BUDGET,
            authenticate_product(&state.store, request.headers()),
        )
        .await
        {
            Ok(Ok(principal)) => principal,
            Ok(Err(error)) => return Ok(error.into_response().map(BodyExt::boxed_unsync)),
            Err(_) => return Err(Error::AuthTimeout),
        };
        if *state.shutdown.borrow() {
            return Err(Error::Draining);
        }
        let body = request
            .into_body()
            .collect()
            .await
            .map_err(|_| Error::invalid())?
            .to_bytes();
        let product = principal.product_source();
        match self {
            Self::Directory => Ok(ok(directory::read(state, product, parse(&body)?).await?)),
            Self::DirectoryUpdates => directory::open(state, principal, parse(&body)?).await,
            Self::Stop => {
                let request: Selection = parse(&body)?;
                Ok(ok(stop(state, product, &request).await?))
            }
            Self::Log => log::open(state, principal, parse(&body)?).await,
        }
    }
}

pub(crate) fn directory_target<'a>(product_id: &'a str, session_id: &'a str) -> Target<'a> {
    // Agent identifiers cannot contain a control character, so the session's
    // process observer cannot share an agent's transport interest.
    Target { product_id, session_id, agent_id: "\u{1}process-directory" }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    session_id: String,
    agent_id: String,
    process_id: String,
    #[serde(default, deserialize_with = "present_call")]
    call_id: Option<String>,
}

impl Selection {
    fn key(&self, product_id: &str) -> Result<BackgroundProcessKey, Error> {
        if [&self.session_id, &self.agent_id, &self.process_id]
            .into_iter()
            .any(|value| !identifier(value))
        {
            return Err(Error::invalid());
        }
        Ok(BackgroundProcessKey {
            product_id: product_id.to_owned(),
            session_id: self.session_id.clone(),
            agent_id: self.agent_id.clone(),
            process_id: self.process_id.clone(),
        })
    }
}

fn identifier(value: &str) -> bool {
    !value.trim().is_empty() && value.chars().count() <= 256 && !value.chars().any(char::is_control)
}

fn present_call<'de, D: Deserializer<'de>>(value: D) -> Result<Option<String>, D::Error> {
    let call = String::deserialize(value)?;
    if !identifier(&call) {
        return Err(serde::de::Error::custom("invalid startup call identity"));
    }
    Ok(Some(call))
}

fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(bytes).map_err(|_| Error::invalid())
}

async fn refresh_statuses<S: EngineStore>(
    state: &AppState<S>,
    product: ProductSource<'_>,
    eligible: Vec<(usize, &BackgroundProcess)>,
    mut apply: impl FnMut(usize, bool, BackgroundProcessTiming),
) {
    let deadline = Instant::now() + STATUSES_BUDGET;
    let mut eligible = eligible.into_iter();
    let mut statuses = stream::FuturesUnordered::new();
    for (index, row) in eligible.by_ref().take(STATUSES_CONCURRENCY) {
        statuses.push(observe_registration(state, product, row, index, deadline));
    }
    while let Some((index, observation)) = statuses.next().await {
        if let Ok(ProcessStatus::Current(status)) = observation {
            apply(index, status.running, status.timing);
        }
        if Instant::now() < deadline
            && let Some((index, row)) = eligible.next()
        {
            statuses.push(observe_registration(state, product, row, index, deadline));
        }
    }
}

fn apply_status(record: &mut ProcessRecord, running: bool, timing: BackgroundProcessTiming) {
    record.active = running;
    record.state = if running { ProcessState::Running } else { ProcessState::Exited };
    record.apply_timing(timing);
}

fn observe_registration<'a, S: EngineStore>(
    state: &'a AppState<S>,
    product: ProductSource<'a>,
    row: &'a BackgroundProcess,
    index: usize,
    deadline: Instant,
) -> PortFuture<'a, (usize, Result<ProcessStatus, Error>)> {
    Box::pin(async move {
        let context = Registration {
            state,
            product,
            row,
        };
        // The Store read and the Device connect are timed separately, so a
        // Store that will not answer reports the Engine (A-2) while a Device
        // that cannot be connected keeps `DEVICE_UNAVAILABLE` (errors.md).
        let config = match timeout_at(deadline, context.configuration()).await {
            Ok(Ok(config)) => config,
            Ok(Err(error)) => return (index, Err(error)),
            Err(_) => return (index, Err(Error::StoreTimeout)),
        };
        let current = || -> PortFuture<'_, bool> { Box::pin(context.current(&config)) };
        let device = match timeout_at(deadline, state.device_tools.connect_session_process(
            &row.identity,
            row.workspace_id.as_deref(),
            &config,
            &state.secrets,
            &current,
        ))
        .await
        {
            Ok(Ok(device)) => device,
            Ok(Err(error)) => return (index, Err(Error::from(error))),
            Err(_) => return (index, Err(Error::Device(ProcessError::new("DEVICE_UNAVAILABLE")))),
        };
        let observation = timeout_at(deadline, async {
            if !device.original_runtime(&row.identity) {
                return Err(Error::ProcessNotFound);
            }
            let status = device
                .status(&row.identity, &current, Some(deadline))
                .await?;
            if !context.current(&config).await {
                return Err(Error::AuthorizationRevoked);
            }
            Ok(status)
        })
        .await
        .unwrap_or_else(|_| Err(Error::Device(ProcessError::new("DEVICE_UNAVAILABLE"))));
        (index, observation)
    })
}

struct Registration<'a, S> {
    state: &'a AppState<S>,
    product: ProductSource<'a>,
    row: &'a BackgroundProcess,
}

impl<S: EngineStore> Registration<'_, S> {
    async fn configuration(&self) -> Result<BackgroundProcessConfig, Error> {
        let key = &self.row.identity.key;
        verify(
            &self.state.store,
            ObserveAuthorization::Request(self.product),
            key,
        )
        .await?;
        let config = self
            .state
            .store
            .background_process_config(&self.row.identity)
            .await?
            .ok_or_else(|| Error::ProcessNotFound)?;
        if config.provenance.product_id != self.product.product_id {
            return Err(Error::AgentNotFound);
        }
        if config.provenance.product_auth_version != self.product.product_auth_version
            || config.provenance.product_key_version != self.product.product_key_version
        {
            return Err(Error::Unauthorized);
        }
        Ok(config)
    }

    async fn current(&self, expected: &BackgroundProcessConfig) -> bool {
        !*self.state.shutdown.borrow()
            && self
                .configuration()
                .await
                .is_ok_and(|now| same_config(&now, expected))
    }
}

fn same_config(before: &BackgroundProcessConfig, after: &BackgroundProcessConfig) -> bool {
    before.config_seq == after.config_seq
        && before.provenance == after.provenance
        && before.value == after.value
}

async fn stop<S: EngineStore>(
    state: &AppState<S>,
    product: ProductSource<'_>,
    selection: &Selection,
) -> Result<Value, Error> {
    let key = selection.key(product.product_id)?;
    verify(&state.store, ObserveAuthorization::Request(product), &key).await?;
    let row = state.store.background_process(&key).await?;
    if selection.call_id.as_ref().is_some_and(|selected| {
        row.as_ref()
            .is_none_or(|row| *selected != row.identity.call_id)
    }) {
        return Err(Error::ProcessNotFound);
    }
    let Some(row) = row else {
        return Ok(json!({"status":"not_found"}));
    };
    if row.identity.stable_device_id.is_none() || row.identity.runtime_instance_id.is_none() {
        return Err(Error::ProcessNotFound);
    }
    let context = Registration {
        state,
        product,
        row: &row,
    };
    let deadline = Instant::now() + STOP_ADMISSION;
    // The Store read and the Device connect are timed separately: a Store that
    // will not answer is the Engine's own fault (ENGINE_UNAVAILABLE, A-2),
    // while a Device that cannot be connected in time is `DEVICE_UNAVAILABLE`.
    let config = match timeout_at(deadline, context.configuration()).await {
        Ok(result) => result?,
        Err(_) => return Err(Error::StoreTimeout),
    };
    let current = || -> PortFuture<'_, bool> { Box::pin(context.current(&config)) };
    let device = match timeout_at(
        deadline,
        state.device_tools.connect_session_process(
            &row.identity,
            row.workspace_id.as_deref(),
            &config,
            &state.secrets,
            &current,
        ),
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => return Err(Error::Device(ProcessError::new("DEVICE_UNAVAILABLE"))),
    };

    if !device.original_runtime(&row.identity) {
        let fact = match timeout_at(
            deadline,
            device.status(&row.identity, &current, Some(deadline)),
        )
        .await
        {
            Ok(fact) => fact,
            Err(_) => return Err(Error::Device(ProcessError::new("DEVICE_UNAVAILABLE"))),
        };
        let fact = match fact {
            Ok(ProcessStatus::RuntimeEnded(fact)) => fact,
            Ok(_) => return Err(Error::ProcessNotFound),
            Err(error) if error.verified_absence || error.code == "RUNTIME_INSTANCE_MISMATCH" => {
                return Err(Error::ProcessNotFound);
            }
            Err(error) => return Err(Error::from(error)),
        };
        if !current().await {
            return Err(Error::ProcessNotFound);
        }
        let shutdown = state.shutdown.clone();
        let settled = state
            .store
            .settle_background_process(
                BackgroundProcessSettlement {
                    expected: row.identity.clone(),
                    terminal: BackgroundProcessTerminal::RuntimeEnded(fact),
                    body: "The original Device Runtime ended. The process exit status is unknown."
                        .into(),
                },
                RunWriteGuard::new(move || {
                    if *shutdown.borrow() {
                        Err(StoreError::Forbidden)
                    } else {
                        Ok(())
                    }
                }),
            )
            .await?;
        if let BackgroundSettlementOutcome::Settled { projection, directory_revision, .. } = settled {
            state.publications.process_directory_changed(product.product_id, &key.session_id, Some(directory_revision));
            state
                .background_process_cancellation
                .cancel(std::slice::from_ref(&row.identity));
            if let Some(cue) = CommitCue::new(projection.previous, projection.committed) {
                state
                    .publications
                    .committed(Target { product_id: product.product_id, session_id: &key.session_id, agent_id: &key.agent_id }, cue);
            }
        }
        return Ok(json!({"status":"already_ended","reason":"runtime_ended"}));
    }

    // The binding owns the first-send deadline. The receipt can arrive later.
    let result = device.terminate(&row.identity, &current, deadline).await;
    let status = match result {
        Ok(status) => status,
        Err(error) if error.code == "RUNTIME_INSTANCE_MISMATCH" => {
            return Err(Error::ProcessNotFound);
        }
        Err(error) if matches!(error.code, "PERMISSION_DENIED" | "AUTHORIZATION_REVOKED") => {
            context.configuration().await?;
            return Err(Error::from(error));
        }
        Err(error) => return Err(Error::from(error)),
    };
    let established =
        ObserveAuthorization::Established(ObservationSource::from_authenticated(product));
    if verify(&state.store, established, &key).await.is_err() {
        return Err(Error::ResultUnknown);
    }
    Ok(json!({"status":status}))
}

async fn verify(
    store: &impl EngineStore,
    auth: ObserveAuthorization<'_>,
    key: &BackgroundProcessKey,
) -> Result<(), Error> {
    let target = ObserveTarget {
        session_id: &key.session_id,
        agent_id: &key.agent_id,
    };
    match timeout(AUTH_BUDGET, store.observation_watermark(auth, target)).await {
        Ok(result) => result?,
        Err(_) => return Err(Error::StoreTimeout),
    };
    Ok(())
}
/// One rejection of a product process entry. The Engine-owned variants are
/// enumerated so `route_codes` (identity/error.rs) can hold each route's
/// OpenAPI `errors` against them exhaustively; a Device producer's own answer
/// arrives through the one `Device` variant and keeps its code (A-1/A-2).
///
/// The Engine's own faults — draining for shutdown, an authentication or
/// Store read that did not answer in its budget, a storage fault — are the
/// Engine's unavailability, not a Device the product should go and check
/// (errors.md reserves `DEVICE_UNAVAILABLE` for a Device operation that cannot
/// connect; its SDK recovery is `check_device`). This is the same repair the
/// identity and session routes already received (A11-MINOR-2).
pub(crate) enum Error {
    /// The Engine is draining for shutdown.
    Draining,
    /// Product authentication did not answer within its budget.
    AuthTimeout,
    /// An authorization read against the Store did not answer within its budget.
    StoreTimeout,
    /// The Store refused or could not complete a read or settlement.
    Store(StoreError),
    /// An observation read refused the target or could not complete.
    Observe(ObserveError),
    /// The request body, a cursor, an offset or an identifier is malformed.
    InvalidArgument,
    /// The registration's configuration belongs to another product.
    AgentNotFound,
    /// The registration's product key versions no longer match the principal.
    Unauthorized,
    /// Authority was withdrawn while a registration was being observed.
    AuthorizationRevoked,
    /// No process belongs to the selected startup call, or its runtime cannot
    /// be confirmed.
    ProcessNotFound,
    /// The original process log is unavailable and no file fallback applies.
    ProcessLogUnavailable,
    /// The registration's workspace no longer names the bound Device.
    DeviceNotFound,
    /// A stop was sent and no trusted receipt can be delivered.
    ResultUnknown,
    /// The Store answered a directory read with a result of another kind. An
    /// Engine-side invariant, never a Device fact.
    UnexpectedResult,
    /// A Device producer's own answer, forwarded with its code.
    Device(ProcessError),
}

impl Error {
    pub(crate) fn invalid() -> Self {
        Self::InvalidArgument
    }

    /// The closed code, its fixed safe explanation, and whether a Device (not
    /// the Engine) went away while the operation was in flight.
    fn parts(&self) -> (&'static str, &'static str, bool) {
        match self {
            Self::Draining => ("ENGINE_UNAVAILABLE", "The Engine is draining for shutdown", false),
            Self::AuthTimeout => (
                "ENGINE_UNAVAILABLE",
                "The Engine could not verify this process request in time",
                false,
            ),
            Self::StoreTimeout => (
                "ENGINE_UNAVAILABLE",
                "The Engine could not verify this process request in time",
                false,
            ),
            Self::Store(error) => (store_code(error), store_detail(error), false),
            Self::Observe(ObserveError::InvalidArgument) => {
                ("INVALID_ARGUMENT", "Invalid process request", false)
            }
            Self::Observe(ObserveError::Store(error)) => (store_code(error), store_detail(error), false),
            Self::Observe(_) | Self::UnexpectedResult => (
                "ENGINE_UNAVAILABLE",
                "The Engine could not complete this process observation",
                false,
            ),
            Self::InvalidArgument => ("INVALID_ARGUMENT", "Invalid process request", false),
            Self::AgentNotFound => ("AGENT_NOT_FOUND", "Session or agent is unavailable", false),
            Self::Unauthorized | Self::AuthorizationRevoked => (
                "UNAUTHORIZED",
                "Product authorization is unavailable or has changed",
                false,
            ),
            Self::ProcessNotFound => {
                ("PROCESS_NOT_FOUND", "No process belongs to the selected startup call", false)
            }
            Self::ProcessLogUnavailable => (
                "PROCESS_LOG_UNAVAILABLE",
                "The original process log is unavailable. Start a new observation with offset=0 to request a file snapshot.",
                false,
            ),
            Self::DeviceNotFound => (
                "DEVICE_NOT_FOUND",
                "The registration no longer names a Device in the current configuration",
                false,
            ),
            Self::ResultUnknown => (
                "RESULT_UNKNOWN",
                "The process may have been affected without a confirmed result. Check it before issuing another stop.",
                false,
            ),
            Self::Device(error) => {
                let disconnected = matches!(error.code, "DEVICE_UNREACHABLE" | "DEVICE_UNAVAILABLE");
                (error.code, device_detail(error.code), disconnected)
            }
        }
    }

    fn code(&self) -> &'static str {
        self.parts().0
    }

    fn detail(&self) -> &'static str {
        self.parts().1
    }

    /// True only for the two Device codes that mean the Device, not the
    /// request, was lost; the log stream checks authority before reporting one.
    fn device_disconnected(&self) -> bool {
        self.parts().2
    }

    pub(crate) fn into_response(self) -> Response<ResponseBody> {
        let (code, detail, _) = self.parts();
        json_response(status_of(code), &json!({"error":code,"detail":detail}))
            .map(BodyExt::boxed_unsync)
    }
}

/// The HTTP status of a closed code, from `x-errors.catalog` and the Device
/// entries: credential problems 401/403, a wrong request 400, the Engine or a
/// Device that cannot answer 503, a producer's protocol fault 502.
fn status_of(code: &str) -> StatusCode {
    match code {
        "UNAUTHORIZED" | "AUTHORIZATION_REVOKED" => StatusCode::UNAUTHORIZED,
        "PERMISSION_DENIED" => StatusCode::FORBIDDEN,
        "ENGINE_UNAVAILABLE" | "DEVICE_UNAVAILABLE" | "RESULT_UNKNOWN" | "RESOURCE_EXHAUSTED" => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        "DEVICE_PROTOCOL_VIOLATION" => StatusCode::BAD_GATEWAY,
        _ => StatusCode::BAD_REQUEST,
    }
}

// The five refusal codes the process entries already answer keep them; every
// other Store fault is the Engine's own unavailability (A-2). This is not a
// code-for-code match with the sibling session routes
// (`SessionError::into_response`): `Forbidden` (there FORBIDDEN/403) and
// `SessionArchived` (there SESSION_ARCHIVED) both fold into AGENT_NOT_FOUND
// here, and `TargetIsMainAgent` / `RequestConflict` have no process-entry
// code and fall through to ENGINE_UNAVAILABLE.
fn store_code(error: &StoreError) -> &'static str {
    match error {
        StoreError::UnverifiedProduct => "UNAUTHORIZED",
        StoreError::AgentNotFound | StoreError::Forbidden | StoreError::SessionArchived => {
            "AGENT_NOT_FOUND"
        }
        StoreError::InvalidIdentity => "INVALID_ARGUMENT",
        _ => "ENGINE_UNAVAILABLE",
    }
}

fn store_detail(error: &StoreError) -> &'static str {
    match error {
        StoreError::UnverifiedProduct => "Product authorization is unavailable or has changed",
        StoreError::AgentNotFound | StoreError::Forbidden | StoreError::SessionArchived => {
            "Session or agent is unavailable"
        }
        StoreError::InvalidIdentity => "Invalid process request",
        _ => "The Engine's storage could not complete this process operation",
    }
}

// A Device producer's code keeps the explanation it had before; the codes the
// Engine itself names share their wording with the variants above.
fn device_detail(code: &'static str) -> &'static str {
    match code {
        "AGENT_NOT_FOUND" => "Session or agent is unavailable",
        "INVALID_ARGUMENT" => "Invalid process request",
        "UNAUTHORIZED" | "AUTHORIZATION_REVOKED" => {
            "Product authorization is unavailable or has changed"
        }
        "PROCESS_NOT_FOUND" => "No process belongs to the selected startup call",
        "PROCESS_LOG_UNAVAILABLE" => {
            "The original process log is unavailable. Start a new observation with offset=0 to request a file snapshot."
        }
        "RESULT_UNKNOWN" => {
            "The process may have been affected without a confirmed result. Check it before issuing another stop."
        }
        _ => "The selected Device could not complete this process operation",
    }
}

impl From<ProcessError> for Error {
    fn from(error: ProcessError) -> Self {
        Self::Device(error)
    }
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<ObserveError> for Error {
    fn from(error: ObserveError) -> Self {
        Self::Observe(error)
    }
}

fn ok(value: Value) -> Response<ResponseBody> {
    json_response(StatusCode::OK, &value).map(BodyExt::boxed_unsync)
}

/// Which product process entries a request can reach each `Error` variant on.
/// Exhaustive over the enum: a new variant is a compile error here, and
/// `identity::error::route_codes` derives every route's code set from this
/// table through the real `into_response`, so a code changed in `parts` cannot
/// land without the OpenAPI `errors` array following it.
///
/// Written from each handler's control flow (`Operation::handle`,
/// `directory::read`, `directory::open`, `log::open`, `stop`, `verify`,
/// `Registration::configuration`). The status refresh behind `/directory`
/// (`refresh_statuses`) deliberately drops every error a registration probe
/// raises — it only paints `active`/`state` on a record it already returns —
/// so `observe_registration`'s `ProcessNotFound`, `AgentNotFound`,
/// `Unauthorized`, `AuthorizationRevoked`, `Store` and `Device` answers reach
/// no route over HTTP and are not listed under it.
#[cfg(test)]
pub(crate) mod route_codes {
    use super::Error;

    /// The four product process entries, spelled as the OpenAPI paths.
    pub(crate) const DIRECTORY: &str = "/v1/sessions/processes/directory";
    pub(crate) const UPDATES: &str = "/v1/sessions/processes/directory/updates";
    pub(crate) const LOG: &str = "/v1/sessions/processes/log";
    pub(crate) const STOP: &str = "/v1/sessions/processes/stop";

    /// Which product process entries a request can reach each `Error` variant
    /// on. Exhaustive over the enum: a new variant is a compile error here.
    pub(crate) fn routes_reaching(error: &Error) -> &'static [&'static str] {
        match error {
            // `handle`: checked before authentication on every entry.
            Error::Draining => &[DIRECTORY, UPDATES, LOG, STOP],
            // `handle`: product authentication did not answer in its budget.
            Error::AuthTimeout => &[DIRECTORY, UPDATES, LOG, STOP],
            // `verify` (stop), `lookup` (log), the Position read and subscribe
            // (directory/updates): a Store read that did not answer.
            Error::StoreTimeout => &[UPDATES, LOG, STOP],
            // `stop`: `background_process`, `settle_background_process`,
            // `background_process_config` (through `configuration`).
            Error::Store(_) => &[STOP],
            // `directory::read` / `directory::open` (`process_directory`) and
            // `lookup`/`select` (`process_log_source`), plus `verify` (stop).
            Error::Observe(_) => &[DIRECTORY, UPDATES, LOG, STOP],
            // `handle` (query, authority, body, parse), `Selection::key` (log,
            // stop), the cursor (directory, directory/updates), the offset (log).
            Error::InvalidArgument => &[DIRECTORY, UPDATES, LOG, STOP],
            // `Registration::configuration`: reached by `stop` only — the status
            // refresh behind `/directory` drops it (see the comment above).
            Error::AgentNotFound => &[STOP],
            // `Registration::configuration` (stop) and `LogStream::select` (the
            // latter only inside the stream, never by `open`).
            Error::Unauthorized => &[STOP],
            // `observe_registration` only: dropped by `refresh_statuses`.
            Error::AuthorizationRevoked => &[],
            // `stop` (call_id mismatch, missing identity, runtime mismatch) and
            // `log::open` (`lookup` found no source).
            Error::ProcessNotFound => &[LOG, STOP],
            // `log::open` (no path and no fallback); inside the stream it is an
            // SSE `error` frame.
            Error::ProcessLogUnavailable => &[LOG],
            // `LogStream::select`/`chunk` only: an SSE `error` frame, never HTTP.
            Error::DeviceNotFound => &[],
            // `stop`: the post-terminate authority check failed.
            Error::ResultUnknown => &[STOP],
            // `directory::read`: the Store answered a read with another kind.
            Error::UnexpectedResult => &[DIRECTORY],
            // A producer's answer reaches HTTP only through `stop` (connect,
            // status, terminate). `/directory` drops it in the refresh; `/log`
            // and `/directory/updates` deliver it in an SSE frame after `open`.
            Error::Device(_) => &[STOP],
        }
    }
}
