//! SV-03, MB-05/08: the single-process observation pipeline and SSE transport.

mod bus;
mod session_cursor;
mod session_feed;
mod stream;
mod wire;
mod write_deadline;

pub(crate) use session_cursor::{HistoryCursor, SessionCursor};

use std::time::Duration;

use anywhere_engine_store::store::{
    ProductStore, StoreError,
    observe::{ObserveAuthorization, ObserveError, ObserveStore, SessionObservationTarget},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
};
use serde::{Deserialize, Deserializer};
use serde_json::json;
use tokio::{sync::watch, time::timeout};

use crate::{
    http::routes::ResponseBody,
    identity::authenticate_product,
    message_bus::{SharedMessageBus, Target},
    shutdown,
};

use self::stream::{AgentBody, ObservationStream, StreamOpening};
pub(crate) use self::{bus::LocalObservation, write_deadline::WriteDeadlineIo};

const MAX_REQUEST_BYTES: usize = 4 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_SAFE_REVISION: i64 = (1 << 53) - 1;

pub(crate) async fn handle<S: ObserveStore + ProductStore + Clone + 'static>(
    store: &S,
    bus: SharedMessageBus,
    mut stopping: watch::Receiver<bool>,
    request: Request<Incoming>,
) -> Response<ResponseBody> {
    let principal = match authenticate_product(store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => return error.into_response().map(BodyExt::boxed_unsync),
    };
    let auth = ObserveAuthorization::Request(principal.product_source());
    let body: SessionRequest = match read_request(request.into_body()).await {
        Ok(body) => body,
        Err(error) => return error.into_response(),
    };
    let target = SessionObservationTarget {
        session_id: &body.session_id,
        agent_id: body.agent_id.as_deref(),
    };
    let (agent_id, watermark) = match timeout(REQUEST_TIMEOUT, store.session_observation_watermark(auth, target)).await {
        Ok(Ok(result)) if valid_revision(result.1.revision) => result,
        Ok(Err(error)) => return AdmissionError::from(error).into_response(),
        _ => return AdmissionError::Unavailable.into_response(),
    };
    let product_id = principal.product_source().product_id;
    let Some(cursor) = SessionCursor::parse(&body.observation_cursor, product_id, &body.session_id, &agent_id) else {
        return AdmissionError::InvalidArgument.into_response();
    };
    if cursor.generation != watermark.timeline_reset_rev || cursor.revision > watermark.revision {
        return events_response(Full::new(wire::reset("history_changed")).boxed_unsync());
    }
    let opening = StreamOpening {
        session_id: body.session_id,
        agent_id,
        cursor,
        admitted_revision: watermark.revision,
    };
    let subscribe = bus.subscribe(
        Target { product_id, session_id: &opening.session_id, agent_id: &opening.agent_id }
    );
    let subscription = tokio::select! {
        biased;
        _ = shutdown::wait(&mut stopping) => return AdmissionError::Unavailable.into_response(),
        outcome = timeout(REQUEST_TIMEOUT, subscribe) => match outcome {
            Ok(Ok(subscription)) => subscription,
            _ => return AdmissionError::Unavailable.into_response(),
        },
    };
    let stream = ObservationStream::new(
        store.clone(),
        bus,
        principal,
        stopping,
        subscription,
        opening,
    );
    events_response(AgentBody::new(stream).boxed_unsync())
}

fn events_response(body: ResponseBody) -> Response<ResponseBody> {
    Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .expect("observation response uses static HTTP headers")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRequest {
    session_id: String,
    #[serde(default, deserialize_with = "read_agent_id")]
    agent_id: Option<String>,
    observation_cursor: String,
}

async fn read_request<T: serde::de::DeserializeOwned>(body: Incoming) -> Result<T, AdmissionError> {
    let bytes = timeout(
        REQUEST_TIMEOUT,
        Limited::new(body, MAX_REQUEST_BYTES).collect(),
    )
    .await
    .map_err(|_| AdmissionError::InvalidArgument)?
    .map_err(|_| AdmissionError::InvalidArgument)?
    .to_bytes();
    if bytes.trim_ascii_start().first() != Some(&b'{') {
        return Err(AdmissionError::InvalidArgument);
    }
    serde_json::from_slice(&bytes).map_err(|_| AdmissionError::InvalidArgument)
}

fn read_agent_id<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

fn valid_revision(revision: i64) -> bool {
    (0..=MAX_SAFE_REVISION).contains(&revision)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdmissionError {
    InvalidArgument,
    Unauthorized,
    AgentNotFound,
    Unavailable,
}

impl From<ObserveError> for AdmissionError {
    fn from(error: ObserveError) -> Self {
        match error {
            ObserveError::InvalidArgument | ObserveError::Store(StoreError::InvalidIdentity) => {
                Self::InvalidArgument
            }
            ObserveError::Store(StoreError::UnverifiedProduct) => Self::Unauthorized,
            ObserveError::Store(
                StoreError::AgentNotFound | StoreError::SessionArchived | StoreError::Forbidden,
            ) => Self::AgentNotFound,
            _ => Self::Unavailable,
        }
    }
}

impl AdmissionError {
    fn into_response(self) -> Response<ResponseBody> {
        let (status, error, detail) = match self {
            Self::InvalidArgument => (
                StatusCode::BAD_REQUEST,
                "INVALID_ARGUMENT",
                "Invalid observation request",
            ),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "Product credentials are no longer authorized",
            ),
            Self::AgentNotFound => (
                StatusCode::BAD_REQUEST,
                "AGENT_NOT_FOUND",
                "Session or agent is unavailable",
            ),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ENGINE_UNAVAILABLE",
                "Session observation is unavailable",
            ),
        };
        let payload = json!({"error": error, "detail": detail});
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CACHE_CONTROL, "no-store")
            .body(Full::new(Bytes::from(payload.to_string())).boxed_unsync())
            .expect("observation errors use static HTTP headers")
    }
}

#[cfg(test)]
mod tests;
