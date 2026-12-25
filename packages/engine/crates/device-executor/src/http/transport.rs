//! The Device's public HTTP transport: one accept loop, one HTTP/1.1
//! connection and one route table shared by POSIX and Windows. The host
//! supplies session facts, observation handling and request deadlines.
//! Authentication and authorization are not here at all: they live in
//! `state.rs` and are the same code on every host.
//!
//! TLS terminates before this file sees a byte: a connection arrives as an
//! `AsyncRead + AsyncWrite` stream whether it came from a plaintext socket
//! or from a completed handshake, so the route never knows which it serves.
//! That is DV-43: the transport adds no identity of its own.

use std::{
    convert::Infallible,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use http_body_util::{BodyExt, Full, LengthLimitError, Limited, combinators::UnsyncBoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{CACHE_CONTROL, CONTENT_TYPE},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Serialize;
use serde_json::json;
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

use super::{
    state::{Caller, Lane, State},
    tls,
    wire::{Envelope, ParseError},
};

pub(super) const IDENTITY_PATH: &str = "/v1/device/identity";
pub(super) const OPERATION_PATH: &str = "/v1/device";
pub(super) const MAX_BODY: usize = 32 * 1024 * 1024;
/// Connections admitted and served concurrently. Each connection's I/O runs
/// on the shared tokio runtime, not on a dedicated blocking worker (DV-45),
/// so this bounds sockets, not threads; only an operation's own synchronous
/// work is handed to the blocking pool.
pub(super) const MAX_PENDING_CONNECTIONS: usize = 8;
pub(super) const CONNECTION_LIMIT: Duration = Duration::from_secs(45);
pub(super) const HEADER_LIMIT: Duration = Duration::from_secs(5);
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(8);
const STREAM_MEDIA: &str = "text/event-stream";
/// The private prefix exists only for the private test binding's session.
const PRIVATE_SHELL_PATH: &str = "/__private_shell_fixture";
/// Added to an `exec`'s own timeout before its receipt is given up on.
pub(super) const EXEC_RECEIPT_MARGIN: Duration = Duration::from_secs(15);

fn mcp_receipt_window(operation: &str, params: &serde_json::Map<String, serde_json::Value>) -> Option<Duration> {
    let seconds = |key: &str| {
        params.get(key)
            .and_then(serde_json::Value::as_f64)
            .filter(|seconds| *seconds > 0.0 && *seconds <= 300.0)
    };
    let budget = match operation {
        "mcp.open" => seconds("initialize_timeout_s").or_else(|| {
            if params.get("transport").and_then(serde_json::Value::as_str) == Some("http") {
                seconds("timeout_s").map(|seconds| 2.0 * seconds)
            } else {
                None
            }
        }),
        "mcp.send" => seconds("timeout_s"),
        _ => return None,
    };
    Some(budget.map_or(CONNECTION_LIMIT, |seconds| {
        CONNECTION_LIMIT.max(Duration::from_secs_f64(seconds) + Duration::from_secs(5))
    }))
}

/// Every reply is one JSON body, except a long observation, which is an
/// event stream. Both travel the same route and the same connection budget.
pub(super) type Reply = Response<UnsyncBoxBody<Bytes, Infallible>>;

/// A supervised listener retires on EOF even if its Node owner is killed.
/// The ordinary foreground service never consumes stdin.
pub(super) fn parent_exit(enabled: bool) -> std::io::Result<impl Future<Output = ()>> {
    let (exit, wait) = tokio::sync::oneshot::channel();
    if enabled {
        std::thread::Builder::new().name("device-parent".into()).spawn(move || {
            use std::io::Read;
            let _ = std::io::stdin().read(&mut [0; 1]);
            let _ = exit.send(());
        })?;
    }
    Ok(async move {
        if enabled { let _ = wait.await; } else { std::future::pending().await }
    })
}

/// Serve `listener` until `shutdown` resolves, then retire the host's Run
/// session within a bound. Plaintext never leaves the local host; a TLS
/// listener serves any peer, because the v11 credential, not the address,
/// decides who the caller is.
pub(super) async fn serve(
    listener: TcpListener,
    state: Arc<State>,
    tls: Option<tls::Acceptor>,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    let mut tasks = JoinSet::new();
    let pending_connections = Arc::new(Semaphore::new(MAX_PENDING_CONNECTIONS));
    tokio::pin!(shutdown);
    let listening = loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break Ok(()),
            _ = tasks.join_next(), if !tasks.is_empty() => (),
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => break Err(error),
                };
                let local_only = tls.is_none();
                if local_only && !peer.ip().is_loopback() {
                    continue;
                }
                let Ok(pending) = pending_connections.clone().try_acquire_owned() else {
                    continue;
                };
                let state = Arc::clone(&state);
                let tls = tls.clone();
                tasks.spawn(async move {
                    match tls {
                        Some(acceptor) => {
                            // The handshake is bounded and holds this one slot while
                            // it runs. A peer that never completes it is closed here,
                            // before any HTTP byte is read or written (DV-45).
                            match timeout(tls::HANDSHAKE_LIMIT, acceptor.accept(stream)).await {
                                Ok(Ok(stream)) => connection(stream, state, pending).await,
                                _ => (),
                            }
                        }
                        None => connection(stream, state, pending).await,
                    }
                });
            }
        }
    };
    drop(listener);
    state.closing.store(true, Ordering::Release);
    tasks.shutdown().await;
    // `finish_session` returns a future that borrows `state`; pin it here so
    // the bound covers the whole retirement, not just its first poll.
    let retired = state.finish_session();
    tokio::pin!(retired);
    if !matches!(timeout(SHUTDOWN_LIMIT, &mut retired).await, Ok(Ok(()))) {
        return Err(std::io::Error::other("Device process cleanup is unconfirmed"));
    }
    listening
}

/// When the post-header bound applies. `Follow` is an open observation
/// stream: it is not cut by the body and receipt budgets.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Bound {
    Pending,
    Until(Instant),
    Follow,
}

/// One connection: HTTP/1.1 only, no keep-alive, bounded header read, and a
/// whole-connection bound that a Run session's `exec` may legitimately use.
pub(super) async fn connection<S>(stream: S, state: Arc<State>, pending: OwnedSemaphorePermit)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = http1::Builder::new();
    builder
        .keep_alive(false)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_LIMIT)
        .max_headers(32);
    // The bound starts when the request headers are in, not at accept, and it
    // stays armed until the response bytes have been written. A client that
    // never reads is closed at that instant and the connection slot is
    // dropped with this task. Handshake and header limits stay on their own
    // clocks, before the bound is armed.
    let (bound_tx, mut bound_rx) = watch::channel(Bound::Pending);
    let pending = std::sync::Mutex::new(Some(pending));
    let service = service_fn(move |request| {
        drop(pending.lock().unwrap().take());
        let state = Arc::clone(&state);
        let bound_tx = bound_tx.clone();
        async move {
            let started = Instant::now();
            let widest = state.body_budget.saturating_add(state.connection_limit());
            let _ = bound_tx.send(Bound::Until(started + widest));
            Ok::<_, Infallible>(route(request, state, started, bound_tx).await)
        }
    });
    let mut serving = std::pin::pin!(builder.serve_connection(TokioIo::new(stream), service));
    loop {
        let bound = *bound_rx.borrow();
        match bound {
            Bound::Pending => {
                tokio::select! {
                    result = serving.as_mut() => {
                        let _ = result;
                        break;
                    }
                    changed = bound_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
            }
            Bound::Until(deadline) => {
                tokio::select! {
                    result = timeout_at(deadline, serving.as_mut()) => {
                        let _ = result;
                        break;
                    }
                    changed = bound_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
            }
            // An open follow stream keeps the observation's own close rules.
            Bound::Follow => {
                let _ = serving.await;
                break;
            }
        }
    }
}

/// The route table. Every request on this socket arrived over HTTP; nothing
/// in the request can select another lane.
async fn route(
    request: Request<Incoming>,
    state: Arc<State>,
    started: Instant,
    bound: watch::Sender<Bound>,
) -> Reply {
    if request.uri().query().is_some() || request.uri().authority().is_some() {
        return layer_error(
            StatusCode::BAD_REQUEST,
            ParseError(
                "INVALID_ARGUMENT",
                "Device routes require a path without query parameters",
            ),
        );
    }
    let path = request.uri().path();
    // The private prefix exists only for the private test binding's session.
    // A public listener keeps its ordinary routes: the prefix is not
    // stripped, so such a path is simply not a v11 route.
    let private_path = state
        .fixture_lane()
        .then(|| path.strip_prefix(PRIVATE_SHELL_PATH))
        .flatten();
    let private_lane = private_path.is_some();
    let caller = Caller { lane: Lane::Http, private_lane };
    match (request.method(), private_path.unwrap_or(path)) {
        (&Method::GET, IDENTITY_PATH) => return state.identity(),
        (&Method::POST, OPERATION_PATH) => (),
        _ => {
            return layer_error(
                StatusCode::NOT_FOUND,
                ParseError(
                    "DEVICE_UNSUPPORTED",
                    "Only the canonical Device v11 routes are available",
                ),
            );
        }
    }
    let mut content_types = request.headers().get_all(CONTENT_TYPE).into_iter();
    if !content_types
        .next()
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
        })
        || content_types.next().is_some()
    {
        return layer_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ParseError(
                "INVALID_ARGUMENT",
                "Device requests require application/json",
            ),
        );
    }
    // Read before the body takes the request. A follow operation answered as a
    // stream needs this; every other request ignores it.
    let accepts_stream = accepts_event_stream(&request);
    let body = Limited::new(request.into_body(), MAX_BODY).collect();
    let bytes = match timeout(state.body_budget, body).await {
        Ok(Ok(body)) => body.to_bytes(),
        Ok(Err(error)) if error.is::<LengthLimitError>() => {
            return layer_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                ParseError(
                    "RESOURCE_EXHAUSTED",
                    "Device request exceeds its transport limit",
                ),
            );
        }
        Ok(Err(_)) => return layer_error(StatusCode::BAD_REQUEST, super::wire::BAD_REQUEST),
        Err(_) => {
            return layer_error(
                StatusCode::REQUEST_TIMEOUT,
                ParseError(
                    "REQUEST_EXPIRED",
                    "Device did not receive the request body in time",
                ),
            );
        }
    };
    let request = match state.schema.parse(&bytes) {
        Ok(request) => request,
        Err(error) => return layer_error(StatusCode::BAD_REQUEST, error),
    };
    drop(bytes);
    let fingerprint = match request.fingerprint() {
        Ok(fingerprint) => fingerprint,
        Err(error) => return layer_error(StatusCode::BAD_REQUEST, error),
    };
    let operation = request.operation.as_str();
    // Parsed: the cap is this request's own receipt, not the listener's widest.
    let receipt = mcp_receipt_window(operation, &request.params)
        .unwrap_or_else(|| state.receipt_window(&request, private_lane));
    let _ = bound.send(Bound::Until(
        started + state.body_budget.saturating_add(receipt),
    ));
    // The two reads that need no authorization beyond a well-formed envelope
    // and no sandbox probe: answered on the calling task, without a worker.
    if operation == "capabilities" && !request.probes_sandbox() {
        return state.operation_result(
            &request,
            &fingerprint,
            state.execute(&request, &fingerprint, caller, &|| false),
        );
    }
    // One authorization for the whole request: the subject it returns is
    // handed to `execute_authorized` below, so the credential's SHA-256 and
    // the bound-subject construction do not run a second time.
    let subject = match state.authorize(&request, caller) {
        Ok(subject) => subject.into_owned(),
        Err(fault) => return state.operation_result(&request, &fingerprint, fault.into()),
    };
    // A long observation is the same request on the same route, answered as
    // an event stream instead of one JSON body (DV-32). A follow request
    // without the stream media keeps its JSON receipt. The receipt's own
    // dispatch reuses the same single authorization (`observe`).
    if stream_requested(&request, accepts_stream) {
        let reply = state.observe(request, fingerprint, private_lane, subject).await;
        // The stream is open. Its lifetime is the observation's own close
        // rule, not the body and receipt budgets.
        if reply
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with(STREAM_MEDIA))
        {
            let _ = bound.send(Bound::Follow);
        }
        return reply;
    }
    let observation_slot = match state.reserve_process_observation(operation) {
        Ok(slot) => slot,
        Err(fault) => return state.operation_result(&request, &fingerprint, fault.into()),
    };
    let operation_guard = state.begin_operation();
    let receipt_limit = mcp_receipt_window(operation, &request.params)
        .unwrap_or_else(|| state.receipt_window(&request, private_lane));
    let cancellation = Arc::new(AtomicBool::new(false));
    let _on_disconnect = CancelOnDrop(Arc::clone(&cancellation));
    #[cfg(test)]
    let receipt_delay = state.receipt_delay;
    let execute = move || {
        let _operation = operation_guard;
        let _observation_slot = observation_slot;
        let outcome = state.execute_authorized(&request, &fingerprint, caller, subject, &|| {
            cancellation.load(Ordering::Acquire)
        });
        state.operation_result(&request, &fingerprint, outcome)
    };
    #[cfg(not(test))]
    let receipt = tokio::task::spawn_blocking(execute);
    #[cfg(test)]
    let receipt = async {
        if !receipt_delay.is_zero() {
            tokio::time::sleep(receipt_delay).await;
        }
        tokio::task::spawn_blocking(execute).await
    };
    match timeout(receipt_limit, receipt).await {
        Ok(Ok(result)) => result,
        _ => layer_error(
            StatusCode::SERVICE_UNAVAILABLE,
            ParseError("RESULT_UNKNOWN", "Device returned no trusted result"),
        ),
    }
}

/// Whether the caller asked for the stream form of a follow operation. This
/// mirrors the Node listener exactly: the operation is a declared stream
/// operation, `follow` is `true`, and the caller offered the stream media.
fn stream_requested(request: &Envelope, accepts_stream: bool) -> bool {
    accepts_stream
        && matches!(request.operation.as_str(), "process.log" | "terminal.output")
        && request.params.get("follow").and_then(serde_json::Value::as_bool) == Some(true)
}

/// Whether an `Accept` header names the stream media, as the Node listener
/// reads it: any listed type, trimmed.
fn accepts_event_stream(request: &Request<Incoming>) -> bool {
    request.headers().get_all(hyper::header::ACCEPT).iter().any(|value| {
        value.to_str().unwrap_or_default().split(',').any(|media| media.trim() == STREAM_MEDIA)
    })
}

pub(super) struct CancelOnDrop(pub(super) Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) fn layer_error(status: StatusCode, ParseError(code, detail): ParseError) -> Reply {
    response(status, &json!({"error": {"code": code, "detail": detail}}))
}

pub(super) fn response(status: StatusCode, value: &impl Serialize) -> Reply {
    response_bounded(status, value, MAX_BODY)
}

pub(super) fn response_bounded(
    status: StatusCode,
    value: &impl Serialize,
    limit: usize,
) -> Reply {
    let (status, body) = match serde_json::to_vec(value) {
        Ok(body) if body.len() <= limit => (status, body),
        _ => (StatusCode::SERVICE_UNAVAILABLE, b"{\"error\":{\"code\":\"RESULT_UNKNOWN\",\"detail\":\"Device returned no trusted result\"}}".to_vec()),
    };
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json; charset=utf-8")
        .header(CACHE_CONTROL, "no-store")
        .body(Full::new(body.into()).boxed_unsync())
        .expect("fixed HTTP headers")
}

/// The two replies every host gives identically, written once. `observe` is
/// implemented by the host session that owns the stream.
impl State {
    /// The anonymous identity facts, on the one route that needs no caller.
    pub(super) fn identity(&self) -> Reply {
        response(StatusCode::OK, &self.identity_facts())
    }

    /// An operation's outcome as the v11 receipt envelope, on the caller's
    /// media. An MCP tool call's reply has its own, larger bound.
    pub(super) fn operation_result(
        &self,
        request: &Envelope,
        fingerprint: &str,
        outcome: crate::local_ipc::Outcome,
    ) -> Reply {
        let limit = if request.is_mcp_tool_call() { MCP_TOOL_CALL_REPLY_BYTES } else { MAX_BODY };
        response_bounded(
            StatusCode::OK,
            &self.operation_receipt(request, fingerprint, outcome),
            limit,
        )
    }

    /// The whole-connection bound: the widest receipt the installed session
    /// can produce, or the ordinary connection limit without one.
    pub(super) fn connection_limit(&self) -> Duration {
        if self.session_installed() { SESSION_CONNECTION_LIMIT } else { self.receipt_budget }
    }
}

/// The receipt bound of an MCP tool call, which carries a tool's whole reply.
pub(super) const MCP_TOOL_CALL_REPLY_BYTES: usize = 73 * 1024 * 1024;
/// The whole-connection bound on a host with a Run session, whose `exec` may
/// legitimately run for minutes.
pub(super) const SESSION_CONNECTION_LIMIT: Duration = Duration::from_secs(650);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_send_receipt_outlives_a_long_operation() {
        let params = json!({"timeout_s": 60.5});
        assert_eq!(
            mcp_receipt_window("mcp.send", params.as_object().unwrap()),
            Some(Duration::from_secs_f64(65.5)),
        );
        for invalid in [json!(301), json!(-1), json!("60.5")] {
            let params = json!({"timeout_s": invalid});
            assert_eq!(
                mcp_receipt_window("mcp.send", params.as_object().unwrap()),
                Some(CONNECTION_LIMIT),
            );
        }
    }
}
