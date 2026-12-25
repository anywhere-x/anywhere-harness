//! SK-02 and RW-09: idempotent history writes through the authenticated session API.

use anywhere_engine_store::store::{
    ForkOutcome, RewindForkError, RewindRejection,
    SessionFork, SessionRewind, StoreError,
};
use http_body_util::Full;
use hyper::{Request, Response, StatusCode, body::{Bytes, Incoming}};
use serde::Deserialize;
use serde_json::json;

use super::{create_error, read_json};
use crate::{AppState, engine_store::EngineStore, http::routes::json_response,
    identity::authenticate_product, message_bus::{ObservationEvent, Target}};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRequest {
    session_id: String,
    request_id: String,
    checkpoint_id: String,
}

pub(crate) async fn fork_from_checkpoint(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let unavailable = || create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Session fork is unavailable");
    if *state.shutdown.borrow() {
        return unavailable();
    }
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return create_error(status, code, message);
        }
    };
    let request = match read_json::<CheckpointRequest>(request.into_body()).await {
        Ok(request) if !request.request_id.trim().is_empty() => request,
        _ => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid fork request"),
    };
    let result = state.store.fork_session(SessionFork {
        product: principal.product_source(),
        source_session_id: &request.session_id,
        checkpoint_id: &request.checkpoint_id,
        request_id: &request.request_id,
    }).await;
    match result {
        Ok(ForkOutcome::Forked { session_id, agent_id, .. } | ForkOutcome::AlreadyExists { session_id, agent_id }) =>
            json_response(StatusCode::OK, &json!({
                "request_id": request.request_id, "session_id": session_id,
                "main_agent_id": agent_id, "status": "created",
            })),
        Err(RewindForkError::NotABoundary | RewindForkError::Store(StoreError::InvalidIdentity)) =>
            create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "The requested checkpoint cannot be forked"),
        Err(RewindForkError::IncompleteForkOrigin) =>
            create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "The source contains an unresolved inherited subagent"),
        Err(RewindForkError::SessionNotFound) =>
            create_error(StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session not found"),
        Err(RewindForkError::Store(StoreError::RequestConflict)) =>
            create_error(StatusCode::CONFLICT, "REQUEST_CONFLICT", "The fork request identifier already has different content"),
        Err(RewindForkError::Store(StoreError::UnverifiedProduct)) =>
            create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        Err(_) => unavailable(),
    }
}

pub(crate) async fn rewind_from_checkpoint(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return create_error(status, code, message);
        }
    };
    let request = match read_json::<CheckpointRequest>(request.into_body()).await {
        Ok(request) => request,
        Err(_) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid rewind request"),
    };
    let product = principal.product_source();
    match state.store.rewind_session(SessionRewind {
        product,
        session_id: &request.session_id,
        request_id: &request.request_id,
        checkpoint_id: &request.checkpoint_id,
    }).await {
        Ok(committed) => {
            let target = Target {
                product_id: product.product_id,
                session_id: &committed.receipt.session_id,
                agent_id: &committed.receipt.agent_id,
            };
            state.publications.observe(target, ObservationEvent::Docs { revision: committed.timeline_reset.revision });
        }
        Err(RewindForkError::RewindRejected { reason: RewindRejection::Duplicate, receipt: Some(_) }) => {}
        Err(error) => {
            let (status, code, message) = match error {
                RewindForkError::SessionNotFound | RewindForkError::Store(StoreError::AgentNotFound | StoreError::Forbidden) =>
                    (StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session not found"),
                RewindForkError::Store(StoreError::SessionArchived) =>
                    (StatusCode::BAD_REQUEST, "SESSION_ARCHIVED", "Session is archived"),
                RewindForkError::AgentBusy =>
                    (StatusCode::BAD_REQUEST, "AGENT_BUSY", "The session must be idle without pending work"),
                RewindForkError::RewindRejected { reason: RewindRejection::Duplicate, .. }
                | RewindForkError::Store(StoreError::RequestConflict) =>
                    (StatusCode::CONFLICT, "REQUEST_CONFLICT", "The rewind request identifier already has different content"),
                RewindForkError::NotABoundary | RewindForkError::RewindRejected { .. }
                | RewindForkError::Store(StoreError::InvalidIdentity) =>
                    (StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "The requested checkpoint cannot be rewound"),
                RewindForkError::Store(StoreError::UnverifiedProduct) =>
                    (StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
                _ => (StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Session rewind is unavailable"),
            };
            return create_error(status, code, message);
        }
    }
    json_response(StatusCode::OK, &json!({
        "request_id": request.request_id, "session_id": request.session_id, "status": "rewound",
    }))
}
