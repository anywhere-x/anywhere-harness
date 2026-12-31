#[cfg(test)]
mod admission_test;
mod probes;
pub(crate) mod routes;

use std::{convert::Infallible, io, net::SocketAddr, sync::{Arc, Mutex}, time::Duration};

use http_body_util::BodyExt;
use hyper::{StatusCode, server::conn::http1, service::service_fn};
use serde_json::json;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
    task::JoinSet,
    time::timeout,
};

use crate::{AppState, engine_store::EngineStore, message_bus::MAX_OBSERVERS, process_log::ProcessLog, shutdown};

// Allow one ordinary HTTP/1.1 connection per observer at full SSE load.
// The cap applies to accepted connections; the kernel owns the listen backlog.
const MAX_CONNECTIONS: usize = MAX_OBSERVERS * 2;
const DRAIN_BUDGET: Duration = Duration::from_secs(5);
/// 该时限同时关闭空闲 keep-alive。连引擎的客户端连接池空闲须短于 5 秒或不复用。
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const SHUTDOWN_INCOMPLETE: &str = "HTTP shutdown incomplete";

pub(crate) async fn serve<S: EngineStore>(
    listener: TcpListener,
    state: Arc<AppState<S>>,
    stop: watch::Sender<bool>,
    log: &ProcessLog,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let mut stopping = state.shutdown.clone();
    let (close_transport, transport_closed) = watch::channel(false);
    let result = loop {
        tokio::select! {
            biased;
            _ = shutdown::wait(&mut stopping) => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => {}
            connected = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                match connected {
                    Ok((socket, peer)) => {
                        if *state.shutdown.borrow() { break Ok(()); }
                        connections.spawn(serve_connection(socket, peer, state.clone(), transport_closed.clone()));
                    }
                    Err(error) if matches!(error.kind(), io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted) => {}
                    Err(error) => break Err(error),
                }
            }
        }
    };
    stop.send_replace(true);
    drop(listener);
    if timeout(DRAIN_BUDGET, drain(&mut connections)).await.is_err() {
        let diagnostic = "HTTP shutdown incomplete: waiting for admitted requests to exit";
        eprintln!("{diagnostic}");
        log.mirror(diagnostic);
        close_transport.send_replace(true);
        drain(&mut connections).await;
        return Err(io::Error::new(io::ErrorKind::TimedOut, SHUTDOWN_INCOMPLETE));
    }
    result
}

async fn drain<T: 'static>(tasks: &mut JoinSet<T>) {
    while tasks.join_next().await.is_some() {}
}

async fn serve_connection<S: EngineStore>(
    socket: TcpStream,
    peer: SocketAddr,
    state: Arc<AppState<S>>,
    mut close_transport: watch::Receiver<bool>,
) {
    let mut stopping = state.shutdown.clone();
    let handlers = Mutex::new(JoinSet::new());
    {
        let service = service_fn(|request| {
            let (reply, response) = oneshot::channel();
            let state = state.clone();
            // Hyper can drop the response future on disconnect. The connection
            // task still owns the handler until it actually exits.
            let mut handlers = handlers.lock().expect("HTTP request tasks");
            while handlers.try_join_next().is_some() {}
            handlers.spawn(async move {
                let _ = reply.send(routes::route(&state, peer, request).await);
            });
            async move {
                let response = response.await.unwrap_or_else(|_| {
                    routes::json_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &json!({"error": "INTERNAL_ERROR"}),
                    ).map(BodyExt::boxed_unsync)
                });
                Ok::<_, Infallible>(response)
            }
        });
        let connection = http1::Builder::new()
            // Preserve Device RPC quota ownership in Bytes through Hyper's write queue.
            .writev(true)
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_READ_TIMEOUT)
            .max_headers(64)
            .max_buf_size(64 * 1024)
            .serve_connection(
                crate::realtime::WriteDeadlineIo::new(TokioIo::new(socket)),
                service,
            )
            .with_upgrades();
        tokio::pin!(connection);
        tokio::select! {
            biased;
            _ = shutdown::wait(&mut stopping) => {
                connection.as_mut().graceful_shutdown();
                tokio::select! {
                    biased;
                    _ = shutdown::wait(&mut close_transport) => {}
                    _ = connection => {}
                }
            }
            _ = &mut connection => {}
        }
    }
    // Dropping the transport wakes handlers waiting for a partial body.
    // Handlers already inside storage or Device work retain their dependencies.
    drain(&mut handlers.into_inner().expect("HTTP request tasks")).await;
}
