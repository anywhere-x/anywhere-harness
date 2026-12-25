//! P0 terminal fault fixtures for the SQLite `single` engine: reusable
//! kill → restart → resume with the public surfaces only.
//!
//! Scenarios
//! - semantic/scenarios/p0-terminal-before-commit-takeover.md
//! - semantic/scenarios/p0-terminal-after-commit-notification-loss.md
//!
//! Everything here drives the *real* engine through its ordinary mechanisms:
//! an isolated SQLite file, a loopback model gate that withholds the final
//! `response.completed` frame, SIGKILL of the child, a fresh process on the
//! same database file, the scheduler's own patrol/claim to resume, and the
//! public read surfaces. No production path is touched and no fault is
//! injected into the store.
//!
//! # Where the early fault actually sits
//!
//! Two fixture families live here.
//!
//! **Model gate only** (`HeldModel` parks before `response.completed`). While
//! the gate holds, the model exchange has not returned, so
//! `engine-runtime/src/execution/record.rs` has not built the closing rows and
//! **no terminal transaction has begun**. Killing there proves "the closing
//! transaction never started", not "rows were written before COMMIT".
//!
//! **Exact hooks** (`FaultGate`, needs the non-default `exact-fault-hooks`
//! feature so the engine child carries `anywhere_engine_store::exact_fault`).
//! The engine itself reports, from inside, that it has reached a named cut and
//! parks there until killed or released: every closing row is inside the open
//! transaction and the lease has been re-checked (`before-commit`), or COMMIT
//! returned and no notification for it has been published (`before-publish`).
//! Only the one agent and the one cut named in the gate's `target` file are
//! ever paused.
//! The cut points are stated in this file (`Cut`) and exercised by the
//! `before-commit` and `before-publish` cases in `tests/process.rs` and
//! `tests/p0_exact_fault.rs`.

#[cfg(feature = "exact-fault-hooks")]
use std::fs;
// `HashMap`, `IpAddr` and `Ipv4Addr` are read only by the feature-gated `FaultGate`.
#[cfg(feature = "exact-fault-hooks")]
use std::{collections::HashMap, net::{IpAddr, Ipv4Addr}};
use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    num::NonZeroU16,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, Sender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

/// How long the engine-side hook parks before it gives up (and panics). Well
/// under `LEASE_SECONDS`, so the parked writer's lease cannot lapse first.
#[cfg(feature = "exact-fault-hooks")]
const HOOK_WAIT_SECS: &str = "10";

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, ProductSource, ProductStore,
        SessionAdmission,
    },
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::{EncodePublicKey, LineEnding},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{Value, json};
use sha2::Sha256;

use super::{Process, Reply, parse_reply};

pub(super) const PRODUCT: &str = "p0-fault-fixture";
pub(super) const POLL: Duration = Duration::from_millis(25);
pub(super) const TERMINAL_BUDGET: Duration = Duration::from_secs(20);
/// Text the original node's model exchange streams before it is killed.
pub(super) const ORIGINAL_REPLY: &str = "original-node-reply";
/// Text the takeover node's model exchange streams when it resumes the Run.
pub(super) const TAKEOVER_REPLY: &str = "takeover-node-reply";

const CHILD_BUDGET: Duration = Duration::from_secs(20);
const IO_BUDGET: Duration = Duration::from_secs(5);
const GATE_BUDGET: Duration = Duration::from_secs(60);
const HEAD: &str = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
const COMPLETED_FRAME: &str = concat!(
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
);

fn text_frame(text: &str) -> String {
    format!(
        "event: response.output_text.delta\ndata: {}\n\n",
        json!({ "type": "response.output_text.delta", "delta": text })
    )
}

pub(super) fn wait<T>(label: &str, budget: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + budget;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "deadline waiting for {label}");
        thread::park_timeout(POLL);
    }
}

// ---------------------------------------------------------------------------
// Model gate
// ---------------------------------------------------------------------------

/// How one held exchange ended, from the gate's point of view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Settled {
    /// The test released the terminal frame and the engine read it to the end.
    Released,
    /// The engine closed its side before the terminal frame arrived (SIGKILL).
    Cancelled,
}

/// One accepted model call. Created whole at accept time. `complete` and
/// `outcome` are the only mutable contact points and both are `Send + Sync`:
/// the test releases through the channel, the serving thread records the
/// result under the mutex, so an `Arc<Exchange>` can cross threads freely.
struct Exchange {
    /// Reply text this exchange streams before parking.
    reply: &'static str,
    /// The test releases the terminal frame through this.
    complete: Sender<()>,
    /// How the exchange ended, written once by the serving thread.
    outcome: Mutex<Option<Settled>>,
    /// The request body the engine sent, written once by the serving thread
    /// once the headers have been read. `None` until then.
    body: Mutex<Option<Vec<u8>>>,
}

/// A loopback `openai-responses` model. Every request is one exchange: it
/// streams the scripted text, then parks before `response.completed` until the
/// test calls [`HeldModel::complete`]. A takeover that re-issues the model call
/// is simply the next exchange, with its own script entry, so the two nodes'
/// replies are distinguishable by content and by call index.
pub(super) struct HeldModel {
    address: SocketAddr,
    script: Arc<[&'static str]>,
    exchanges: Arc<Mutex<Vec<Arc<Exchange>>>>,
    abort: Option<Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl HeldModel {
    pub(super) fn start(script: &[&'static str]) -> Self {
        assert!(
            !script.is_empty(),
            "the gate needs at least one scripted reply"
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let exchanges = Arc::new(Mutex::new(Vec::new()));
        let shared = Arc::clone(&exchanges);
        let script: Arc<[&'static str]> = Arc::from(script);
        let worker_script = Arc::clone(&script);
        let (abort, aborted) = mpsc::channel::<()>();
        let worker = thread::spawn(move || {
            loop {
                if aborted.try_recv().is_ok() {
                    return;
                }
                let (socket, _) = match listener.accept() {
                    Ok(accepted) => accepted,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::park_timeout(POLL);
                        continue;
                    }
                    Err(error) => panic!("model gate stopped accepting: {error}"),
                };
                // Read the request line before publishing anything. The
                // engine's HTTP client may open a connection it never uses
                // (pool warm-up, a retried dial) and close it without a
                // request; such a connection is not a model call and must not
                // take a slot, or the test's "exchange 0" would be that empty
                // socket.
                //
                // Byte by byte, never through a buffer: a buffered reader could
                // pull header bytes into its own buffer and drop them here,
                // leaving the serving thread to read a truncated request.
                let mut socket = socket;
                let is_request = read_request_line(&mut socket)
                    .is_some_and(|line| line.starts_with("POST /v1/responses "));
                if !is_request {
                    continue;
                }
                // Build the whole exchange before publishing it: readers that
                // see the slot never observe a half-initialised entry.
                let reply = {
                    let exchanges = shared.lock().unwrap();
                    worker_script[exchanges.len().min(worker_script.len() - 1)]
                };
                let (complete, released) = mpsc::channel();
                let exchange = Arc::new(Exchange {
                    reply,
                    complete,
                    outcome: Mutex::new(None),
                    body: Mutex::new(None),
                });
                let reported = Arc::clone(&exchange);
                shared.lock().unwrap().push(exchange);
                thread::spawn(move || {
                    let outcome = serve(socket, reply, &released, &reported);
                    *reported.outcome.lock().unwrap() = Some(outcome);
                });
            }
        });
        Self {
            address,
            script,
            exchanges,
            abort: Some(abort),
            worker: Some(worker),
        }
    }

    pub(super) fn base_url(&self) -> String {
        format!("http://{}/v1", self.address)
    }

    pub(super) fn calls(&self) -> usize {
        self.exchanges.lock().unwrap().len()
    }

    /// Reply text the n-th exchange (0-based) was scripted with.
    pub(super) fn reply_of(&self, index: usize) -> &'static str {
        self.script[index.min(self.script.len() - 1)]
    }

    /// The JSON request body of the n-th exchange, as the engine sent it.
    /// Waits for the body to arrive, so a caller can read exactly what the
    /// model was asked.
    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn request_body(&self, index: usize) -> Value {
        let exchange = self.exchange(index);
        let bytes = wait(
            &format!("model exchange {index} to deliver its request body"),
            CHILD_BUDGET,
            || exchange.body.lock().unwrap().clone(),
        );
        serde_json::from_slice(&bytes).expect("the model request is JSON")
    }

    fn exchange(&self, index: usize) -> Arc<Exchange> {
        wait(
            &format!("model exchange {index} to be accepted"),
            CHILD_BUDGET,
            || self.exchanges.lock().unwrap().get(index).cloned(),
        )
    }

    /// Release the terminal frame of the n-th exchange.
    pub(super) fn complete(&self, index: usize) {
        let exchange = self.exchange(index);
        if exchange.complete.send(()).is_err() {
            // The serving thread already let go: the engine closed its side
            // before the release. Report how that exchange ended so a failure
            // names the cause instead of a bare `SendError`.
            let outcome = wait(
                &format!("model exchange {index} to settle after a failed release"),
                GATE_BUDGET,
                || exchange.outcome.lock().unwrap().take(),
            );
            panic!("exchange {index} was not parked when released; it had settled as {outcome:?}");
        }
    }

    /// Block until the n-th exchange ended and report how.
    fn settled(&self, index: usize) -> Settled {
        wait(
            &format!("model exchange {index} to settle"),
            GATE_BUDGET,
            || self.exchange(index).outcome.lock().unwrap().take(),
        )
    }

    pub(super) fn wait_released(&self, index: usize) {
        assert_eq!(
            self.settled(index),
            Settled::Released,
            "exchange {index} did not reach the engine as a completed reply"
        );
    }

    /// Only the gate-only `process` cases call this (they kill the engine
    /// while the gate still holds the reply); the exact-cut cases release the
    /// reply first and the exchange settles as `Released`.
    #[cfg_attr(feature = "exact-fault-hooks", allow(dead_code))]
    pub(super) fn wait_cancelled(&self, index: usize) {
        assert_eq!(
            self.settled(index),
            Settled::Cancelled,
            "exchange {index} was not abandoned by the engine"
        );
    }
}

impl Drop for HeldModel {
    fn drop(&mut self) {
        // Stop the accept loop. Per-connection threads end on their own: the
        // engine side is closed by the kill or by a completed read.
        if let Some(abort) = self.abort.take() {
            let _ = abort.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// Read one line from the socket byte by byte, stopping after `\n`. Returns
/// `None` on EOF, error or an over-long line. Never buffers ahead, so the
/// caller can hand the socket to a buffered reader afterwards without losing
/// bytes that belong to the next line.
fn read_request_line(socket: &mut TcpStream) -> Option<String> {
    // A nonblocking listener yields a nonblocking socket on Darwin. A read
    // timeout does not wait on that socket: the first byte returns
    // `WouldBlock` whenever the engine has completed the handshake but has
    // not written the request yet, and treating that as "not a request"
    // drops a real model call. Blocking mode makes the timeout wait for
    // those bytes. A pooled connection that closes without a request still
    // returns EOF and is ignored.
    socket.set_nonblocking(false).ok()?;
    socket.set_read_timeout(Some(CHILD_BUDGET)).ok()?;
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        let count = socket.read(&mut byte).ok()?;
        if count == 0 {
            return None;
        }
        line.push(byte[0]);
        if byte[0] == b'\n' {
            return String::from_utf8(line).ok();
        }
        if line.len() > 4096 {
            return None;
        }
    }
}

/// One connection = one model call. The accept loop has already consumed the
/// request line; what follows is the headers, then a text delta, then park.
fn serve(
    mut socket: TcpStream,
    reply: &'static str,
    released: &Receiver<()>,
    record: &Exchange,
) -> Settled {
    exchange(&mut socket, reply, released, record)
}

fn exchange(
    socket: &mut TcpStream,
    reply: &'static str,
    released: &Receiver<()>,
    record: &Exchange,
) -> Settled {
    // Names the exit path in the failure message: a cancellation that races
    // the test's release is the one flake this gate can produce, and knowing
    // *where* the engine went away is what tells a fixture bug from an
    // engine bug.
    macro_rules! gone {
        ($why:literal) => {{
            if released.try_recv().is_err() {
                eprintln!("model gate exchange ended early: {}", $why);
            }
            return Settled::Cancelled;
        }};
    }
    socket
        .set_read_timeout(Some(GATE_BUDGET))
        .unwrap_or_else(|error| panic!("model gate read timeout: {error}"));
    socket
        .set_write_timeout(Some(IO_BUDGET))
        .unwrap_or_else(|error| panic!("model gate write timeout: {error}"));
    let mut reader = BufReader::new(match socket.try_clone() {
        Ok(clone) => clone,
        Err(_) => gone!("clone"),
    });
    // The accept loop consumed the request line; the headers start here.
    let mut line = String::new();
    let mut length = None;
    loop {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            gone!("headers");
        }
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse::<u64>().ok();
        }
    }
    let length = length.unwrap_or(0);
    // Keep the request body: a case may need to read exactly what the model
    // was asked. The read itself is unchanged, so a body that fails to
    // arrive still ends the exchange the same way it always did.
    let mut body = Vec::with_capacity(usize::try_from(length).unwrap_or(0));
    if io::copy(&mut reader.by_ref().take(length), &mut body).is_err() {
        gone!("body");
    }
    *record.body.lock().unwrap() = Some(body);
    let delta = text_frame(reply);
    if socket.write_all(HEAD.as_bytes()).is_err() || chunk(socket, delta.as_bytes()).is_err() {
        gone!("delta write");
    }
    // Park before the terminal frame until the test releases it, or until the
    // engine goes away. A killed engine never releases, so poll the release
    // channel alongside the engine's read side: `recv == Ok(0)` is its EOF.
    let deadline = Instant::now() + GATE_BUDGET;
    loop {
        match released.try_recv() {
            Ok(()) => break,
            Err(mpsc::TryRecvError::Disconnected) => return Settled::Cancelled,
            Err(mpsc::TryRecvError::Empty) => {}
        }
        if Instant::now() >= deadline {
            gone!("park deadline");
        }
        let mut probe = [0_u8; 1];
        socket.set_nonblocking(true).unwrap();
        // Only a real EOF counts. `WouldBlock` is the normal "engine alive,
        // nothing to read" case and must keep the exchange parked.
        let closed = match socket.read(&mut probe) {
            Ok(0) => true,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => false,
            Err(_) => true,
            // The engine sends nothing after the request body; a stray byte is
            // not an EOF, so keep waiting for the release or the real close.
            Ok(_) => false,
        };
        socket.set_nonblocking(false).unwrap();
        if closed {
            gone!("engine closed while parked");
        }
        thread::park_timeout(POLL);
    }
    if chunk(socket, COMPLETED_FRAME.as_bytes()).is_err() || socket.write_all(b"0\r\n\r\n").is_err()
    {
        return Settled::Cancelled;
    }
    Settled::Released
}

fn chunk(socket: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    write!(socket, "{:x}\r\n", bytes.len())?;
    socket.write_all(bytes)?;
    socket.write_all(b"\r\n")
}

// ---------------------------------------------------------------------------
// Exact-fault gate (engine-side hooks, `exact-fault-hooks` feature). Compiled
// only for the `p0_exact_fault` target; the gate-only `process` cases do not
// carry the feature and never see any of this.
// ---------------------------------------------------------------------------

/// One named cut point, spelled exactly as the engine spells its files.
#[cfg(feature = "exact-fault-hooks")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cut {
    /// Every closing row is written inside the open transaction and the lease
    /// has been re-checked; `COMMIT` has not been issued.
    BeforeCommit,
    /// `COMMIT` returned and the Store's receipt is in hand; no observation
    /// notification for this commit has been published.
    BeforePublish,
    /// The batch carrying the environment boundary notice has written its
    /// row and re-checked the lease; `COMMIT` has not been issued.
    BeforeBoundaryNoticeCommit,
    /// That boundary batch's `COMMIT` returned; nothing has been announced.
    /// The notice is durable and the step's own rows are not.
    AfterBoundaryNotice,
}

#[cfg(feature = "exact-fault-hooks")]
impl Cut {
    fn stem(self) -> &'static str {
        match self {
            Self::BeforeCommit => "before-commit",
            Self::BeforePublish => "before-publish",
            Self::BeforeBoundaryNoticeCommit => "before-boundary-notice-commit",
            Self::AfterBoundaryNotice => "after-boundary-notice",
        }
    }
}

/// The test side of `anywhere_engine_store::exact_fault`. The engine child is
/// told the directory through `ANYWHERE_ENGINE_EXACT_FAULT` and pauses only
/// for the one agent and the one cut named in `target`. Arrival is reported by
/// the engine creating `<cut>.arrived`; the test lets it continue by creating
/// `<cut>.release`.
///
/// The arrival file is the synchronisation: when `wait_arrived` returns, the
/// engine is known -- from inside, not inferred from locks or journals -- to be
/// parked exactly at the cut.
#[cfg(feature = "exact-fault-hooks")]
pub(super) struct FaultGate {
    directory: tempfile::TempDir,
    /// The loopback endpoint the engine connects to on arrival.
    endpoint: SocketAddr,
    /// One accepted arrival per cut stem, parked until the test answers it.
    /// Written by the acceptor thread, read by the test.
    arrivals: Arc<Mutex<HashMap<&'static str, TcpStream>>>,
}

#[cfg(feature = "exact-fault-hooks")]
impl FaultGate {
    /// Arm the gate for one session (and its main agent `m`) at one cut.
    /// Every other cut on the path passes through untouched. `target` is read
    /// by the engine on its first closing commit, so the session ID must be
    /// known before the gated node starts.
    pub(super) fn arm(session: &str, cut: Cut) -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::write(
            directory.path().join("target"),
            format!("{session}\nm\n{}\n", cut.stem()),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = listener.local_addr().unwrap();
        let arrivals = Arc::new(Mutex::new(HashMap::new()));
        let shared = Arc::clone(&arrivals);
        let armed_cut = cut.stem();
        // The acceptor records each arrival and parks the engine by holding
        // the socket open. It validates the line against the one armed cut, so
        // an arrival at any other cut is a protocol fault, not a pass.
        thread::spawn(move || {
            loop {
                let (mut socket, peer) = match listener.accept() {
                    Ok(accepted) => accepted,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::park_timeout(POLL);
                        continue;
                    }
                    Err(_) => return,
                };
                assert!(
                    peer.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST),
                    "the exact-fault channel accepted a non-loopback peer"
                );
                // Same Darwin accept rule as `read_request_line`: the arrival
                // line is written after the handshake, so the read has to block.
                socket
                    .set_nonblocking(false)
                    .expect("arrival socket blocks for the engine's line");
                socket
                    .set_read_timeout(Some(CHILD_BUDGET))
                    .expect("set arrival read timeout");
                let mut line = Vec::new();
                let mut byte = [0_u8; 1];
                loop {
                    match socket.read(&mut byte) {
                        Ok(1) => {
                            line.push(byte[0]);
                            if byte[0] == b'\n' {
                                break;
                            }
                            assert!(line.len() <= 64, "over-long arrival line");
                        }
                        _ => break,
                    }
                }
                let line = String::from_utf8(line).unwrap_or_default();
                assert_eq!(
                    line,
                    format!("ARRIVED {armed_cut}\n"),
                    "the engine reported an unexpected arrival"
                );
                shared.lock().unwrap().insert(armed_cut, socket);
            }
        });
        Self {
            directory,
            endpoint,
            arrivals,
        }
    }

    /// The loopback endpoint the engine is told to connect to.
    pub(super) fn endpoint(&self) -> SocketAddr {
        self.endpoint
    }

    /// Block until the engine reports it is parked at `cut`.
    pub(super) fn wait_arrived(&self, cut: Cut) {
        wait(
            &format!("the engine to reach {}", cut.stem()),
            CHILD_BUDGET,
            || {
                self.arrivals
                    .lock()
                    .unwrap()
                    .contains_key(cut.stem())
                    .then_some(())
            },
        );
    }

    /// Whether the engine has reported reaching `cut` yet (no waiting).
    pub(super) fn arrived(&self, cut: Cut) -> bool {
        self.arrivals.lock().unwrap().contains_key(cut.stem())
    }

    /// Forget the last arrival at `cut`. The engine that reported it is dead;
    /// drop its parked socket so the next arrival must report again.
    pub(super) fn reset(&self, cut: Cut) {
        self.arrivals.lock().unwrap().remove(cut.stem());
    }

    /// Let the parked engine continue past `cut`, and forget this arrival.
    /// No current case releases a parked writer (both kill it); kept as the
    /// other half of the protocol for the release-then-observe scenarios.
    #[allow(dead_code)]
    pub(super) fn release(&self, cut: Cut) {
        let mut socket = self
            .arrivals
            .lock()
            .unwrap()
            .remove(cut.stem())
            .expect("a parked arrival");
        socket
            .write_all(b"RELEASE\n")
            .expect("answer the parked engine");
    }

    /// The engine is parked at `cut` and will be killed there: the test holds
    /// the parked socket and has never answered it, so nothing could have
    /// released it.
    pub(super) fn assert_parked(&self, cut: Cut) {
        assert!(self.arrived(cut), "the engine never reached {}", cut.stem());
    }
}

// ---------------------------------------------------------------------------
// Isolated database + product credential
// ---------------------------------------------------------------------------

/// A `single` engine on an isolated SQLite file, plus one product and one
/// session seeded through the ordinary Store API before the engine starts.
pub(super) struct Fixture {
    pub(super) directory: tempfile::TempDir,
    pub(super) path: PathBuf,
    pub(super) token: String,
    pub(super) session: String,
}

impl Fixture {
    pub(super) async fn seed() -> Self {
        Self::seed_inner(true).await
    }

    #[cfg(feature = "exact-fault-hooks")]
    pub(super) async fn create_through_http(model: &HeldModel) -> Self {
        let mut fixture = Self::seed_inner(false).await;
        fixture.session = {
            let node = fixture.start(model);
            let created = node.post("/sessions/create", &json!({"request_id":"p0-create"}));
            assert_eq!(created.status, 200, "create: {}", created.body);
            assert_eq!(created.body["main_agent_id"], "m");
            let session = created.body["session_id"].as_str().unwrap().to_owned();
            node.process.stop();
            session
        };
        fixture
    }

    async fn seed_inner(seed_session: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
        let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let public = key
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        store
            .product_put(PRODUCT, "P0 fixture", &public)
            .await
            .unwrap();
        let session = if seed_session {
            let SessionAdmission::Created(session) = store
                .create_session_current(
                    NewSession {
                        product: ProductSource {
                            product_id: PRODUCT,
                            product_auth_version: 1,
                            product_key_version: 1,
                            expires_at: f64::MAX,
                        },
                        request_id: "p0-create",
                        main_agent_id: "m",
                        metadata: None,
                    },
                    CreationBackground::default(),
                )
                .await
                .unwrap()
            else {
                panic!("fresh fixture session")
            };
            session
        } else {
            String::new()
        };
        Self {
            directory,
            path,
            token: jwt(&SigningKey::new(key), PRODUCT),
            session,
        }
    }

    /// A read-only handle on the same database file the engine uses, to check
    /// durable state from outside the engine process.
    pub(super) fn inspect(&self) -> Connection {
        Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }

    /// Only the gate-only `process` cases call this; the `p0_exact_fault`
    /// target always arms a gate. Both link this module under the feature.
    #[cfg_attr(feature = "exact-fault-hooks", allow(dead_code))]
    pub(super) fn start<'f, 'm>(&'f self, model: &'m HeldModel) -> Running<'m, 'f> {
        let command = super::command(self.directory.path());
        self.launch(model, command)
    }

    /// Start the engine with an exact-fault gate armed. The child must be a
    /// build with the `exact-fault-hooks` feature; `cargo test --features
    /// exact-fault-hooks` builds the test binary and `CARGO_BIN_EXE_anywhere-engine`
    /// from the same invocation, so they always agree.
    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn start_gated<'f, 'm>(
        &'f self,
        model: &'m HeldModel,
        gate: &'f FaultGate,
    ) -> Running<'m, 'f> {
        let mut command = super::command(self.directory.path());
        command.env("ANYWHERE_ENGINE_EXACT_FAULT", gate.endpoint().to_string());
        command.env("ANYWHERE_ENGINE_EXACT_FAULT_DIR", gate.directory.path());
        // The park must stay well inside the lease term (`LEASE_SECONDS`), so
        // the parked writer still holds a *valid* lease and the later takeover
        // is a recovery rather than an expiry race. A hook that times out
        // panics, which this fixture surfaces as a failed commit instead of
        // a hung child.
        command.env("ANYWHERE_ENGINE_EXACT_FAULT_WAIT_SECS", HOOK_WAIT_SECS);
        self.launch(model, command)
    }

    /// Start the engine with an exact-fault gate armed and a written
    /// deployment file, for a case that needs a declared local Device. The
    /// file names the fixture's own database, so `inspect()` and a later
    /// ungated `start` see the same rows. A later `start` on this fixture
    /// must therefore also pass the file; the case drives both through
    /// `start_configured`.
    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn start_gated_configured<'f, 'm>(
        &'f self,
        model: &'m HeldModel,
        gate: &'f FaultGate,
        config: &std::path::Path,
    ) -> Running<'m, 'f> {
        let mut command = super::command(self.directory.path());
        command.env("ANYWHERE_ENGINE_EXACT_FAULT", gate.endpoint().to_string());
        command.env("ANYWHERE_ENGINE_EXACT_FAULT_DIR", gate.directory.path());
        command.env("ANYWHERE_ENGINE_EXACT_FAULT_WAIT_SECS", HOOK_WAIT_SECS);
        self.launch_configured(model, command, config)
    }

    /// The ungated successor of `start_gated_configured`: same file, no gate.
    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn start_configured<'f, 'm>(
        &'f self,
        model: &'m HeldModel,
        config: &std::path::Path,
    ) -> Running<'m, 'f> {
        let command = super::command(self.directory.path());
        self.launch_configured(model, command, config)
    }

    #[cfg(feature = "exact-fault-hooks")]
    fn launch_configured<'f, 'm>(
        &'f self,
        model: &'m HeldModel,
        mut command: std::process::Command,
        config: &std::path::Path,
    ) -> Running<'m, 'f> {
        command.args(["--config", config.to_str().expect("UTF-8 config path"), "--parent-control"]);
        let mut process = Process::spawn(&mut command);
        let address = process.address();
        super::wait_for_ready(address);
        Running {
            process,
            address,
            model,
            token: self.token.as_str(),
            session: self.session.as_str(),
            database: &self.path,
        }
    }

    fn launch<'f, 'm>(
        &'f self,
        model: &'m HeldModel,
        mut command: std::process::Command,
    ) -> Running<'m, 'f> {
        command.env("ANYWHERE_DEPLOYMENT", "single").args([
            "--config",
            "",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--parent-control",
        ]);
        let mut process = Process::spawn(&mut command);
        let address = process.address();
        super::wait_for_ready(address);
        Running {
            process,
            address,
            model,
            token: self.token.as_str(),
            session: self.session.as_str(),
            database: &self.path,
        }
    }
}

fn jwt(signer: &SigningKey<Sha256>, product: &str) -> String {
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss": product, "aud": "anywhere-engine", "iat": now, "exp": now + 240,
            "product_auth_version": "1", "product_key_version": "1",
        })
        .to_string(),
    );
    let input = format!("{header}.{claims}");
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(signer.sign(input.as_bytes()).to_bytes())
    )
}

// ---------------------------------------------------------------------------
// Engine process with authenticated public HTTP
// ---------------------------------------------------------------------------

pub(super) struct Running<'a, 'b> {
    pub(super) process: Process,
    pub(super) address: SocketAddr,
    model: &'a HeldModel,
    token: &'b str,
    session: &'b str,
    database: &'b std::path::Path,
}

impl Running<'_, '_> {
    pub(super) fn wait_first_model_call(&self) -> &'static str {
        let deadline = Instant::now() + CHILD_BUDGET;
        loop {
            if let Some(exchange) = self.model.exchanges.lock().unwrap().first() {
                return exchange.reply;
            }
            if Instant::now() >= deadline {
                let db = Connection::open_with_flags(self.database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
                let kinds = facts(&db, self.session).into_iter().map(|fact| fact.kind).collect::<Vec<_>>();
                let pending = queued_inputs(&db, self.session);
                let ready = super::request_with_budget(self.address, "GET", "/readyz", IO_BUDGET);
                panic!("first model request timed out with {pending} queued inputs, journal {kinds:?}, readiness {}", ready.body);
            }
            thread::park_timeout(POLL);
        }
    }

    fn post(&self, path: &str, body: &Value) -> Reply {
        self.request("POST", path, Some(body))
    }

    fn request(&self, method: &str, path: &str, body: Option<&Value>) -> Reply {
        let mut socket = TcpStream::connect_timeout(&self.address, IO_BUDGET).unwrap();
        socket.set_read_timeout(Some(IO_BUDGET)).unwrap();
        socket.set_write_timeout(Some(IO_BUDGET)).unwrap();
        let data = body.map_or_else(Vec::new, |value| serde_json::to_vec(value).unwrap());
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\nAuthorization: Bearer {}\r\n\r\n",
            self.address, data.len(), self.token
        )
        .unwrap();
        socket.write_all(&data).unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        parse_reply(&response)
    }

    /// Submit the plain-text input to this node with the gate as its model.
    /// One request id per Run; a resumed Run is never re-submitted.
    pub(super) fn submit(&self, request_id: &str) {
        let sent = self.post("/sessions/inputs/submit", &json!({
            "session_id": self.session,
            "request_id": request_id,
            "input": {"kind":"message", "text":"p0 fixture input"},
            "config": {
                "agent": {"name":"assistant", "model_policy":{"model_id":"p0-catalog"}, "tools":[]},
                "models": [{"id":"p0-catalog", "provider":"openai-responses", "name":"p0-fault",
                    "base_url":self.model.base_url(), "context_window_tokens":32768, "max_tokens":1024,
                    "input_types":["text/plain"], "timeout_s":120,
                    "output_idle_timeout_s":120, "max_retries":0}],
                "permission": {"preset":"readonly"}
            }
        }));
        assert_eq!(sent.status, 200, "message intake: {}", sent.body);
        assert_eq!(
            sent.body,
            json!({"request_id":request_id, "status":"accepted"})
        );
    }

    /// The same submission with a caller-supplied request configuration, for
    /// a case whose tools need a declared Device and workspace.
    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn submit_with_config(&self, request_id: &str, config: &Value) {
        let sent = self.post("/sessions/inputs/submit", &json!({
            "session_id": self.session,
            "request_id": request_id,
            "input": {"kind":"message", "text":"p0 fixture input"},
            "config": config,
        }));
        assert_eq!(sent.status, 200, "message intake: {}", sent.body);
        assert_eq!(
            sent.body,
            json!({"request_id":request_id, "status":"accepted"})
        );
    }

    pub(super) fn session_timeline(&self) -> Value {
        let reply = self.post(
            "/sessions/timeline/read",
            &json!({"session_id":self.session}),
        );
        assert_eq!(reply.status, 200, "session timeline: {}", reply.body);
        reply.body
    }

    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn product_token(&self) -> &str {
        self.token
    }

    #[cfg(feature = "exact-fault-hooks")]
    pub(super) fn session_status(&self) -> Value {
        let reply = self.post(
            "/sessions/status/read",
            &json!({"session_ids":[self.session]}),
        );
        assert_eq!(reply.status, 200, "session status: {}", reply.body);
        let items = reply.body["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["session_id"], self.session);
        assert_eq!(items[0]["result"], "ok");
        items[0].clone()
    }

    /// SIGKILL this node. The fixture never shuts a crashed node down cleanly.
    pub(super) fn kill(mut self) {
        self.process.child.kill().expect("kill the isolated engine");
        assert!(!self.process.expect_exit().success());
    }
}

// ---------------------------------------------------------------------------
// Durable facts, read from outside the engine
// ---------------------------------------------------------------------------

/// One journal row as the store wrote it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Fact {
    pub(super) seq: i64,
    pub(super) kind: String,
    pub(super) run_id: Option<String>,
    pub(super) content: Value,
}

pub(super) fn facts(connection: &Connection, session: &str) -> Vec<Fact> {
    let mut statement = connection
        .prepare(
            "SELECT seq, type, run_id, content FROM journal
             WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq",
        )
        .unwrap();
    statement
        .query_map([session], |row| {
            let content: String = row.get(3)?;
            Ok(Fact {
                seq: row.get(0)?,
                kind: row.get(1)?,
                run_id: row.get(2)?,
                content: serde_json::from_str(&content).unwrap_or(Value::Null),
            })
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

pub(super) fn only<'a>(facts: &'a [Fact], kind: &str) -> Result<&'a Fact, usize> {
    let mut matching = facts.iter().filter(|fact| fact.kind == kind);
    let first = matching.next();
    let extra = matching.count();
    match (first, extra) {
        (Some(only), 0) => Ok(only),
        (None, _) => Err(0),
        (Some(_), extra) => Err(extra + 1),
    }
}

pub(super) fn count(connection: &Connection, sql: &str) -> i64 {
    connection.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// `(status, last_outcome, active run_id)` of the agent view.
pub(super) fn agent(
    connection: &Connection,
    session: &str,
) -> (String, Option<String>, Option<String>) {
    connection
        .query_row(
            "SELECT status, last_outcome, run_id FROM view_agent WHERE session_id = ?1 AND agent_id = 'm'",
            [session],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

/// `(holder, token, expires_at)` of the agent lease, if any row exists.
/// `expires_at` is the absolute database clock value, so two readings can be
/// compared with each other (unlike a relative "seconds remaining").
pub(super) fn lease(connection: &Connection, session: &str) -> Option<(String, String, f64)> {
    connection
        .query_row(
            "SELECT holder, token, expires_at FROM lease
             WHERE session_id = ?1 AND agent_id = 'm'",
            [session],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .expect("read the committed lease from the fixture database")
}

/// The database clock, the same `unixepoch('subsec')` the store uses for leases.
pub(super) fn now(connection: &Connection) -> f64 {
    connection
        .query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))
        .unwrap()
}

/// `LEASE_SECONDS` from the store (`engine-store/src/store/lease.rs`).
pub(super) const LEASE_SECONDS: f64 = 30.0;

/// The input is queued (inbox) rather than consumed into the timeline.
pub(super) fn queued_inputs(connection: &Connection, session: &str) -> i64 {
    count(
        connection,
        &format!("SELECT count(*) FROM inbox WHERE session_id = '{session}' AND agent_id = 'm'"),
    )
}

/// The run id of the single `run.started` fact.
pub(super) fn started_run(facts: &[Fact]) -> String {
    only(facts, "run.started")
        .expect("exactly one run.started")
        .run_id
        .clone()
        .expect("run.started carries the run id")
}
