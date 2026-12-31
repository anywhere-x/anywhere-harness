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

// SK-09: a read carries exactly its declared fields. An unknown key is a wrong request,
// not a silently ignored one, the same as the input-receipt and hook-diagnostic reads.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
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

// The window is a separate struct flattened over the target. serde's flatten
// routes every unmatched key into the flattened struct and does not consult the
// inner struct's `deny_unknown_fields`, so the refusal has to sit here, on the
// outer struct, where the remaining unknown keys are still visible.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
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
        // The fallback is a Store or engine fault on a read that never touches a Device,
        // so it names the engine (the same class the realtime stream fallback uses).
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ENGINE_UNAVAILABLE",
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

#[cfg(test)]
mod tests {
    use super::*;

    async fn body(response: Response<Full<Bytes>>) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = response.into_body().collect().await.expect("a full body").to_bytes();
        (status, serde_json::from_slice(&bytes).expect("observation errors are JSON"))
    }

    // A history read never touches a Device, so its fallback names the engine: the
    // same 503 / `ENGINE_UNAVAILABLE` the realtime stream fallback uses. A plain
    // Store fault is the one path that reaches the arm.
    // @proves SK-09
    #[tokio::test]
    async fn a_store_fault_on_a_history_read_is_engine_unavailable() {
        for fault in [
            StoreError::AtCapacity,
            StoreError::ConnectionLost,
            StoreError::UnsupportedDatabase,
        ] {
            let (status, reply) = body(error(ObserveError::Store(fault))).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(reply["error"], "ENGINE_UNAVAILABLE", "{reply}");
            assert_eq!(reply["detail"], "History storage is unavailable");
            assert_ne!(reply["error"], "DEVICE_UNAVAILABLE", "the read involves no Device");
        }
    }

    // The named classes keep their own codes; only the unnamed Store faults fall back.
    #[tokio::test]
    async fn named_observation_failures_keep_their_own_codes() {
        let (status, reply) = body(error(ObserveError::InvalidArgument)).await;
        assert_eq!((status, reply["error"].as_str().unwrap()), (StatusCode::BAD_REQUEST, "INVALID_ARGUMENT"));
        let (status, reply) = body(error(ObserveError::RunNotFound)).await;
        assert_eq!((status, reply["error"].as_str().unwrap()), (StatusCode::BAD_REQUEST, "RUN_NOT_FOUND"));
        let (status, reply) = body(error(ObserveError::ContextTooLarge)).await;
        assert_eq!((status, reply["error"].as_str().unwrap()), (StatusCode::BAD_REQUEST, "CONTEXT_TOO_LARGE"));
        let (status, reply) = body(error(ObserveError::Store(StoreError::InconsistentState))).await;
        assert_eq!((status, reply["error"].as_str().unwrap()), (StatusCode::INTERNAL_SERVER_ERROR, "STORAGE_CORRUPTED"));
    }

    // SK-09: the two context reads reject an unknown key at decode time, like the
    // input-receipt and hook-diagnostic reads already do.
    #[test]
    fn the_context_reads_reject_an_unknown_key_at_decode() {
        for body in [
            r#"{"session_id":"s","agent_id":"m","unexpected":1}"#,
            r#"{"session_id":"s","agent":"m"}"#,
        ] {
            assert!(parse::<TargetRequest>(body.as_bytes()).is_err(), "{body}");
        }
        assert!(parse::<TargetRequest>(br#"{"session_id":"s","agent_id":"m"}"#).is_ok());
        // The journal read flattens the same target. The flattened struct's own
        // refusal is not consulted (serde routes unmatched keys into it first), so
        // the outer struct refuses instead; an unknown key is still a 400 beside
        // its own window fields.
        assert!(parse::<JournalRequest>(br#"{"session_id":"s","agent_id":"m","limit":1,"unexpected":1}"#).is_err());
        assert!(parse::<JournalRequest>(br#"{"session_id":"s","agent_id":"m","limit":1}"#).is_ok());
        assert!(parse::<JournalRequest>(br#"{"session_id":"s","agent_id":"m"}"#).is_ok(), "limit defaults");
    }
}
