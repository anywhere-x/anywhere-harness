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
            .unwrap_or_else(Error::response)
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
            return Err(Error::new("DEVICE_UNAVAILABLE"));
        }
        let principal = match timeout(
            AUTH_BUDGET,
            authenticate_product(&state.store, request.headers()),
        )
        .await
        {
            Ok(Ok(principal)) => principal,
            Ok(Err(error)) => return Ok(error.into_response().map(BodyExt::boxed_unsync)),
            Err(_) => return Err(Error::new("DEVICE_UNAVAILABLE")),
        };
        if *state.shutdown.borrow() {
            return Err(Error::new("DEVICE_UNAVAILABLE"));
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
        let observation = timeout_at(deadline, async {
            let context = Registration {
                state,
                product,
                row,
            };
            let config = context.configuration().await?;
            let current = || -> PortFuture<'_, bool> { Box::pin(context.current(&config)) };
            let device = state
                .device_tools
                .connect_session_process(
                    &row.identity,
                    row.workspace_id.as_deref(),
                    &config,
                    &state.secrets,
                    &current,
                )
                .await?;
            if !device.original_runtime(&row.identity) {
                return Err(Error::new("PROCESS_NOT_FOUND"));
            }
            let status = device
                .status(&row.identity, &current, Some(deadline))
                .await?;
            if !context.current(&config).await {
                return Err(Error::new("AUTHORIZATION_REVOKED"));
            }
            Ok(status)
        })
        .await
        .unwrap_or_else(|_| Err(Error::new("DEVICE_UNAVAILABLE")));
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
            .ok_or_else(|| Error::new("PROCESS_NOT_FOUND"))?;
        if config.provenance.product_id != self.product.product_id {
            return Err(Error::new("AGENT_NOT_FOUND"));
        }
        if config.provenance.product_auth_version != self.product.product_auth_version
            || config.provenance.product_key_version != self.product.product_key_version
        {
            return Err(Error::new("UNAUTHORIZED"));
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
        return Err(Error::new("PROCESS_NOT_FOUND"));
    }
    let Some(row) = row else {
        return Ok(json!({"status":"not_found"}));
    };
    if row.identity.stable_device_id.is_none() || row.identity.runtime_instance_id.is_none() {
        return Err(Error::new("PROCESS_NOT_FOUND"));
    }
    let context = Registration {
        state,
        product,
        row: &row,
    };
    let deadline = Instant::now() + STOP_ADMISSION;
    let config = timeout_at(deadline, context.configuration())
        .await
        .map_err(|_| Error::new("DEVICE_UNAVAILABLE"))??;
    let current = || -> PortFuture<'_, bool> { Box::pin(context.current(&config)) };
    let device = timeout_at(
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
    .map_err(|_| Error::new("DEVICE_UNAVAILABLE"))??;

    if !device.original_runtime(&row.identity) {
        let fact = timeout_at(
            deadline,
            device.status(&row.identity, &current, Some(deadline)),
        )
        .await
        .map_err(|_| Error::new("DEVICE_UNAVAILABLE"))?;
        let fact = match fact {
            Ok(ProcessStatus::RuntimeEnded(fact)) => fact,
            Ok(_) => return Err(Error::new("PROCESS_NOT_FOUND")),
            Err(error) if error.verified_absence || error.code == "RUNTIME_INSTANCE_MISMATCH" => {
                return Err(Error::new("PROCESS_NOT_FOUND"));
            }
            Err(error) => return Err(error.into()),
        };
        if !current().await {
            return Err(Error::new("PROCESS_NOT_FOUND"));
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
            return Err(Error::new("PROCESS_NOT_FOUND"));
        }
        Err(error) if matches!(error.code, "PERMISSION_DENIED" | "AUTHORIZATION_REVOKED") => {
            context.configuration().await?;
            return Err(error.into());
        }
        Err(error) => return Err(error.into()),
    };
    let established =
        ObserveAuthorization::Established(ObservationSource::from_authenticated(product));
    if verify(&state.store, established, &key).await.is_err() {
        return Err(Error::new("RESULT_UNKNOWN"));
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
    timeout(AUTH_BUDGET, store.observation_watermark(auth, target))
        .await
        .map_err(|_| Error::new("DEVICE_UNAVAILABLE"))??;
    Ok(())
}

#[derive(Clone, Copy)]
struct Error {
    code: &'static str,
    detail: &'static str,
    device_disconnected: bool,
}

impl Error {
    fn new(code: &'static str) -> Self {
        let detail = match code {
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
        };
        Self {
            code,
            detail,
            device_disconnected: false,
        }
    }

    fn invalid() -> Self {
        Self::new("INVALID_ARGUMENT")
    }

    fn response(self) -> Response<ResponseBody> {
        let status = match self.code {
            "UNAUTHORIZED" | "AUTHORIZATION_REVOKED" => StatusCode::UNAUTHORIZED,
            "AGENT_NOT_FOUND" | "DEVICE_UNREACHABLE" => StatusCode::BAD_REQUEST,
            "PERMISSION_DENIED" => StatusCode::FORBIDDEN,
            "DEVICE_UNAVAILABLE" | "RESULT_UNKNOWN" | "RESOURCE_EXHAUSTED" => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            "DEVICE_PROTOCOL_VIOLATION" => StatusCode::BAD_GATEWAY,
            _ => StatusCode::BAD_REQUEST,
        };
        json_response(status, &json!({"error":self.code,"detail":self.detail}))
            .map(BodyExt::boxed_unsync)
    }
}

impl From<ProcessError> for Error {
    fn from(error: ProcessError) -> Self {
        Self {
            device_disconnected: matches!(error.code, "DEVICE_UNREACHABLE" | "DEVICE_UNAVAILABLE"),
            ..Self::new(error.code)
        }
    }
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::new(match error {
            StoreError::UnverifiedProduct => "UNAUTHORIZED",
            StoreError::AgentNotFound | StoreError::Forbidden | StoreError::SessionArchived => {
                "AGENT_NOT_FOUND"
            }
            StoreError::InvalidIdentity => "INVALID_ARGUMENT",
            _ => "DEVICE_UNAVAILABLE",
        })
    }
}

impl From<ObserveError> for Error {
    fn from(error: ObserveError) -> Self {
        match error {
            ObserveError::Store(error) => error.into(),
            ObserveError::InvalidArgument => Self::invalid(),
            _ => Self::new("DEVICE_UNAVAILABLE"),
        }
    }
}

fn ok(value: Value) -> Response<ResponseBody> {
    json_response(StatusCode::OK, &value).map(BodyExt::boxed_unsync)
}
