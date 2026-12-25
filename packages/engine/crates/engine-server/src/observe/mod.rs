//! Product history JSON reads. SK-09 authentication precedes body and Store access.

mod context;
mod session_search;
mod session_status;
mod session_subagents;
mod session_timeline;
pub(crate) mod usage;

use anywhere_engine_store::store::{
    ProductSource, ProductStore, StoreError,
    observe::{
        DEFAULT_JOURNAL_ROWS, DebugJournalStore, JournalWindow, ObserveAuthorization, ObserveError, ObserveStore,
        ObserveTarget, SessionObservationTarget,
    },
};
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;

use crate::{identity::authenticate_product, pre_compact::HookDiagnostics};

pub(crate) async fn handle(
    store: &(impl ObserveStore + ProductStore),
    hook_diagnostics: Option<&HookDiagnostics>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let Some(operation) = Operation::from_request(&request) else {
        return response(
            StatusCode::NOT_FOUND,
            &json!({"error": "NOT_FOUND", "detail": "Route not found"}),
        );
    };
    if request.uri().query().is_some() {
        return error(ObserveError::InvalidArgument);
    }
    let principal = match authenticate_product(store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => return error.into_response(),
    };
    // SK-10 allows ordinary product JSON without a fixed transport byte limit.
    let bytes = match request.into_body().collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return error(ObserveError::InvalidArgument),
    };
    match operation
        .read(store, hook_diagnostics, principal.product_source(), &bytes)
        .await
    {
        Ok(response) => response,
        Err(failure) => error(failure),
    }
}

pub(crate) async fn debug_journal(
    store: &(impl DebugJournalStore + ProductStore),
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    if request.uri().query().is_some() {
        return error(ObserveError::InvalidArgument);
    }
    let principal = match authenticate_product(store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => return error.into_response(),
    };
    let bytes = match request.into_body().collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return error(ObserveError::InvalidArgument),
    };
    let request: JournalRequest = match parse(&bytes) {
        Ok(request) => request,
        Err(failure) => return error(failure),
    };
    let target = request.target.target();
    let window = JournalWindow {
        limit: request.limit,
        before_seq: request.before_seq,
    };
    match store.journal(principal.product_source(), target, window).await {
        Ok(page) => response(StatusCode::OK, &page.into_json(target.session_id, target.agent_id)),
        Err(failure) => error(failure),
    }
}

#[derive(Clone, Copy)]
enum Operation {
    SessionSearch,
    SessionStatus,
    HookDiagnostics,
    SessionTimeline,
    SessionSubagents,
    InputReceipt,
    Context,
    ContextEntries,
}

impl Operation {
    fn from_request(request: &Request<Incoming>) -> Option<Self> {
        if request.method() != Method::POST {
            return None;
        }
        Some(match request.uri().path() {
            "/sessions/search" => Self::SessionSearch,
            "/sessions/status/read" => Self::SessionStatus,
            "/sessions/hooks/diagnostics/read" => Self::HookDiagnostics,
            "/sessions/timeline/read" => Self::SessionTimeline,
            "/sessions/subagents/read" => Self::SessionSubagents,
            "/sessions/inputs/read" => Self::InputReceipt,
            "/v1/sessions/context" => Self::Context,
            "/v1/sessions/context-entries" => Self::ContextEntries,
            _ => return None,
        })
    }

    async fn read(
        self,
        store: &impl ObserveStore,
        hook_diagnostics: Option<&HookDiagnostics>,
        product: ProductSource<'_>,
        bytes: &[u8],
    ) -> Result<Response<Full<Bytes>>, ObserveError> {
        let value = match self {
            Self::HookDiagnostics => {
                let diagnostics = hook_diagnostics.ok_or(StoreError::UnsupportedDatabase)?;
                let request: HookDiagnosticsRequest = parse(bytes)?;
                let target = SessionObservationTarget {
                    session_id: &request.session_id,
                    agent_id: Some(&request.agent_id),
                };
                let (agent_id, _) = store.session_observation_watermark(
                    ObserveAuthorization::Request(product), target,
                ).await?;
                json!({
                    "session_id": request.session_id,
                    "agent_id": agent_id,
                    "hook_diagnostics": diagnostics.snapshot([
                        product.product_id, &request.session_id, &agent_id,
                    ]),
                })
            }
            Self::SessionSearch => session_search::read(store, product, bytes).await?,
            Self::SessionTimeline => session_timeline::read(store, product, bytes).await?,
            Self::SessionSubagents => session_subagents::read(store, product, bytes).await?,
            Self::InputReceipt => {
                let request: InputReceiptRequest = parse(bytes)?;
                store.session_input_status(product, &request.session_id, &request.request_id)
                    .await?.into_json(&request.request_id)
            }
            Self::SessionStatus => session_status::read(store, product, bytes).await?,
            Self::Context => {
                let request: TargetRequest = parse(bytes)?;
                let body = context::read(store, product, request.target()).await?;
                return Ok(json_response(StatusCode::OK, body));
            }
            Self::ContextEntries => {
                let request: TargetRequest = parse(bytes)?;
                let target = request.target();
                let snapshot = store.context(product, target).await?;
                snapshot.into_json(
                    target.session_id,
                    target.agent_id,
                    true,
                )
            }
        };
        Ok(response(StatusCode::OK, &value))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputReceiptRequest {
    session_id: String,
    request_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HookDiagnosticsRequest {
    session_id: String,
    agent_id: String,
}

#[derive(Deserialize)]
struct TargetRequest {
    session_id: String,
    agent_id: String,
}

impl TargetRequest {
    fn target(&self) -> ObserveTarget<'_> {
        ObserveTarget {
            session_id: &self.session_id,
            agent_id: &self.agent_id,
        }
    }
}

#[derive(Deserialize)]
struct JournalRequest {
    #[serde(flatten)]
    target: TargetRequest,
    #[serde(default = "default_limit")]
    limit: u64,
    before_seq: Option<i64>,
}

fn default_limit() -> u64 {
    DEFAULT_JOURNAL_ROWS
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, ObserveError> {
    serde_json::from_slice(body).map_err(|_| ObserveError::InvalidArgument)
}

fn error(error: ObserveError) -> Response<Full<Bytes>> {
    let (status, code, detail) = match error {
        ObserveError::InvalidArgument | ObserveError::Store(StoreError::InvalidIdentity) => (
            StatusCode::BAD_REQUEST,
            "INVALID_ARGUMENT",
            "Invalid history request",
        ),
        ObserveError::Store(StoreError::UnverifiedProduct) => (
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Product credentials are no longer authorized",
        ),
        ObserveError::Store(
            StoreError::AgentNotFound | StoreError::Forbidden | StoreError::SessionArchived,
        ) => (
            StatusCode::BAD_REQUEST,
            "AGENT_NOT_FOUND",
            "Session or agent is unavailable",
        ),
        ObserveError::RunNotFound => (StatusCode::BAD_REQUEST, "RUN_NOT_FOUND", "Run is unavailable"),
        ObserveError::ContextTooLarge => (
            StatusCode::BAD_REQUEST,
            "CONTEXT_TOO_LARGE",
            "Current context exceeds the read limit",
        ),
        ObserveError::Store(StoreError::InconsistentState) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "STORAGE_CORRUPTED",
            "Stored history failed its integrity check",
        ),
        ObserveError::Store(StoreError::UnsupportedJournalFormat) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "JOURNAL_FORMAT_UNSUPPORTED",
            "Stored journal format is unsupported",
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            "DEVICE_UNAVAILABLE",
            "History storage is unavailable",
        ),
    };
    response(status, &json!({"error": code, "detail": detail}))
}

fn response(status: StatusCode, value: &impl Serialize) -> Response<Full<Bytes>> {
    let body = serde_json::to_vec(value).expect("observation responses are JSON");
    json_response(status, body.into())
}

fn json_response(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Full::new(body))
        .expect("observation response uses static HTTP headers")
}
