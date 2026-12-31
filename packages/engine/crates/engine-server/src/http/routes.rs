use std::{convert::Infallible, net::SocketAddr};

use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
};
use serde::Serialize;
use serde_json::json;

use anywhere_engine_store::store::ProductStore;
use tokio::sync::watch;

use super::probes;
use crate::{
    AppState,
    config::DeploymentMode,
    engine_store::EngineStore,
    identity::{AuthPrincipal, IdentityError, authenticate_product},
};

pub(crate) type ResponseBody = UnsyncBoxBody<Bytes, Infallible>;

/// Match complete, fixed paths without query parameters.
pub(crate) async fn route(
    state: &AppState<impl EngineStore>,
    peer: SocketAddr,
    request: Request<Incoming>,
) -> Response<ResponseBody> {
    if request.uri().path().starts_with("/admin") {
        // The administration surface owns transport gating and its own 404s.
        return match &state.admin {
            Some(admin) => admin.handle(peer, request).await.map(BodyExt::boxed_unsync),
            None => json_response(
                StatusCode::NOT_FOUND,
                &json!({ "error": "ADMIN_DISABLED" }),
            )
            .map(BodyExt::boxed_unsync),
        };
    }
    if let Some(operation) = crate::session_processes::Operation::from_request(&request) {
        return operation.serve(state, request).await;
    }
    if request.method() == Method::POST
        && request.uri().path() == "/sessions/updates/subscribe"
        && request.uri().query().is_none()
        && !*state.shutdown.borrow()
    {
        return crate::realtime::handle(
            &state.store,
            state.bus.clone(),
            state.shutdown.clone(),
            request,
        ).await;
    }
    route_json(state, peer, request)
        .await
        .map(BodyExt::boxed_unsync)
}

async fn route_json(
    state: &AppState<impl EngineStore>,
    peer: SocketAddr,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let uri = request.uri();
    if request.method() == Method::POST && crate::product_device::Operation::from_path(uri.path()).is_some() {
        // The Device path authenticates and then applies its own drain gate
        // (`product_device::serve`), so a drain needs no earlier look here. Taken first,
        // it answered a request with bad credentials 503 where the contract says 401.
        return crate::product_device::handle(state, request).await;
    }
    if uri.query().is_some() {
        return json_response(
            StatusCode::BAD_REQUEST,
            &json!({
                "error": "INVALID_ARGUMENT",
                "detail": "Query parameters are not accepted",
            }),
        );
    }
    match (request.method(), uri.path()) {
        (&Method::GET, crate::device_endpoint::CONNECT)
        | (&Method::POST, crate::device_endpoint::DISPATCH) => {
            if uri.scheme().is_some() || uri.authority().is_some() {
                return json_response(StatusCode::BAD_REQUEST, &json!({ "error": "INVALID_ARGUMENT" }));
            }
            match &state.device_endpoint {
                Some(broker) if !*state.shutdown.borrow() => {
                    if request.method() == Method::GET {
                        broker.connect(request)
                    } else {
                        broker.dispatch(request).await
                    }
                }
                _ => json_response(StatusCode::SERVICE_UNAVAILABLE, &json!({ "error": "DEVICE_UNAVAILABLE" })),
            }
        }
        (&Method::GET, "/healthz") => probes::health(state).await,
        (&Method::GET, "/readyz") => probes::readiness(state).await,
        (&Method::POST, "/v1/products") if !state.registration_requested => {
            // Closed registration keeps its ordinary 404 response, including during drain.
            state.identity.handle(&state.store, peer, request, false, None).await
        }
        // The identity routes that carry no product authentication are the only ones a
        // drain refuses outright (`refuses_without_authentication`).
        _ if *state.shutdown.borrow() && refuses_without_authentication(request.method(), uri.path()) => drain_refusal(),
        // Every other product route, `POST /v1/products/rotate-key` among them, is refused
        // for a drain only after its product authentication (errors.md, `ENGINE_UNAVAILABLE`):
        // bad credentials still hear UNAUTHORIZED, and an authenticated product is never
        // sent to check its Device. The guard already saw the drain flag, so a principal
        // admitted anyway is refused too.
        _ if *state.shutdown.borrow() => match admit_product(&state.store, request.headers(), &state.shutdown).await {
            Ok(_) => drain_refusal(),
            Err(refusal) => refusal,
        },
        (&Method::POST, "/v1/products")
        | (&Method::POST, "/v1/products/rotate-key")
        | (&Method::GET, "/v1/transport-key" | "/v1/product-identity") => {
            let runtime = state.local_runtime.as_ref().map(|slot| slot.current());
            state.identity.handle(
                &state.store, peer, request, state.local_devices_allowed, runtime.as_deref(),
            ).await
        }
        (&Method::POST, "/sessions/create") => crate::sessions::create_current(&state.store, request).await,
        (&Method::POST, "/sessions/inputs/submit") => crate::sessions::submit_input(state, request).await,
        (&Method::POST, "/sessions/inputs/withdraw") => crate::sessions::withdraw_pending_input(state, request).await,
        (&Method::POST, "/sessions/stop") => crate::sessions::stop_current_run(state, request).await,
        (&Method::POST, "/sessions/blocks/respond") => crate::sessions::respond_to_block(state, request).await,
        (&Method::POST, "/sessions/fork") => crate::sessions::fork_from_checkpoint(state, request).await,
        (&Method::POST, "/sessions/rewind") => crate::sessions::rewind_from_checkpoint(state, request).await,
        (
            &Method::POST,
            "/v1/sessions/subagents/stop"
            | "/v1/sessions/processes/abandon",
        ) => crate::sessions::handle(state, request).await,
        (
            &Method::POST,
            "/sessions/archive" | "/sessions/restore" | "/sessions/delete",
        ) => crate::archive::handle(state, state.archive, request).await,
        (&Method::POST, "/v1/journal") => crate::observe::debug_journal(&state.store, request).await,
        (
            &Method::POST,
            "/sessions/search"
            | "/sessions/timeline/read"
            | "/sessions/subagents/read"
            | "/sessions/inputs/read"
            | "/sessions/status/read"
            | "/sessions/hooks/diagnostics/read"
            | "/v1/sessions/context"
            | "/v1/sessions/context-entries",
        ) => {
            let diagnostics = (state.deployment_mode == DeploymentMode::Single)
                .then(|| state.scheduler.hook_diagnostics());
            crate::observe::handle(&state.store, diagnostics, request).await
        }
        _ => json_response(
            StatusCode::NOT_FOUND,
            &json!({
                "error": "NOT_FOUND",
                "detail": "Route not found",
            }),
        ),
    }
}

/// errors.md (`ENGINE_UNAVAILABLE`): a product request is refused for a drain only after
/// its product authentication, so bad credentials still hear `UNAUTHORIZED` and an
/// authenticated product hears that the Engine, not its Device, is going away. The drain
/// flag only turns on, so one look after authentication also covers a drain that began
/// while authentication waited on storage (N-12, N-15).
pub(crate) async fn admit_product(
    store: &impl ProductStore,
    headers: &HeaderMap,
    shutdown: &watch::Receiver<bool>,
) -> Result<AuthPrincipal, Response<Full<Bytes>>> {
    let principal = authenticate_product(store, headers).await.map_err(IdentityError::into_response)?;
    if *shutdown.borrow() {
        return Err(drain_refusal());
    }
    Ok(principal)
}

/// The product surface's one drain refusal, in the contract's `{error, detail}` shape.
fn drain_refusal() -> Response<Full<Bytes>> {
    json_response(
        StatusCode::SERVICE_UNAVAILABLE,
        &json!({ "error": "ENGINE_UNAVAILABLE", "detail": "Engine is draining" }),
    )
}

/// The identity routes a drain refuses outright: the ones that carry no product
/// authentication, so there is none to come first (errors.md). `POST /v1/products` is the
/// anonymous local registration, `GET /v1/transport-key` is anonymous and
/// `GET /v1/product-identity` also admits an identity probe. `POST /v1/products/rotate-key`
/// is product authenticated, so a drain refuses it like every ordinary route, afterwards.
pub(super) fn refuses_without_authentication(method: &Method, path: &str) -> bool {
    matches!(
        (method, path),
        (&Method::POST, "/v1/products") | (&Method::GET, "/v1/transport-key" | "/v1/product-identity")
    )
}

pub(crate) fn json_response(status: StatusCode, value: &impl Serialize) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(value).expect("probe responses are JSON"),
        )))
        .expect("response uses static HTTP headers")
}
