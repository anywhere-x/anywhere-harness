//! Two-node P0 terminal fault fixture on the real cluster deployment
//! (PostgreSQL or MySQL + Redis MessageBus).
//!
//! Scenario documents:
//! - semantic/scenarios/p0-terminal-after-commit-notification-loss.md
//! - semantic/scenarios/p0-terminal-before-commit-takeover.md (declared cut;
//!   its engine-side hook exists only in the SQLite provider at this baseline)
//!
//! This module only *reuses* what `cluster_support` already owns and never
//! changes it: process start (`Node::start` under sandbox-exec), the database
//! clock (`Observer::lease` returns the backend's own `now`), and the per-run
//! schema/database + Redis logical DB that `run.mjs` provisions and retires.
//! The engine-side stop points are `anywhere_engine_store::exact_fault`, built
//! only with `exact-fault-hooks`; the engine child this fixture spawns comes
//! from the same `cargo test` invocation, so it always carries the hooks.
//!
//! # Why the hook protocol is duplicated rather than shared
//!
//! `p0_fault_support::FaultGate` is bound to the SQLite `single` fixture
//! through `super::{Process, Reply, parse_reply}` and is linked by two other
//! test targets. Importing it here would pull the SQLite `Process` into a
//! cluster target. The protocol itself is a few lines of file I/O, so the
//! cluster target keeps its own copy against the same on-disk contract.

use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
    signature::{SignatureEncoding, Signer},
};
use serde_json::{Value, json};
use sha2::Sha256;

use super::{db::Scoped, http, process::Node, redis::Redis, wait};
pub(super) const PRODUCT: &str = "p0-cluster-fault-fixture";
/// Mirrors the SQLite fixture: the engine-side hook parks at most this long
/// before it panics. Well under the lease term, so a parked writer still holds
/// a *valid* lease and a later takeover is a recovery, not an expiry race.
pub(super) const HOOK_WAIT_SECS: &str = "3";
/// `HOOK_WAIT_SECS` as a number, to assert the lease outlives the park.
pub(super) const HOOK_WAIT: f64 = 10.0;

/// The named cut points this fixture can park at, spelled as the engine
/// spells them.
///
/// Both are reached on the cluster only with the `exact-fault-hooks` build:
/// `before-commit` sits in each provider's `commit.rs` after the final write
/// and lease re-check and before `COMMIT`; `before-publish` sits in
/// `ObservedStore::commit_run_guarded` after `COMMIT` returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cut {
    /// Every closing row is written inside the open transaction and the lease
    /// has been re-checked; `COMMIT` has not been issued.
    BeforeCommit,
    /// `COMMIT` returned and the Store's receipt is in hand; no observation
    /// notification for this commit has been published yet.
    BeforePublish,
    BeforeCombinedCommit,
    BeforeCombinedPublish,
    BeforeReleaseCommit,
    BeforeReleasePublish,
}

impl Cut {
    pub(super) fn stem(self) -> &'static str {
        match self {
            Self::BeforeCommit => "before-commit",
            Self::BeforePublish => "before-publish",
            Self::BeforeCombinedCommit => "before-combined-commit",
            Self::BeforeCombinedPublish => "before-combined-publish",
            Self::BeforeReleaseCommit => "before-release-commit",
            Self::BeforeReleasePublish => "before-release-publish",
        }
    }
}

/// Test side of `anywhere_engine_store::exact_fault`: a loopback listener
/// that receives the engine's arrival line and answers with the release line.
///
/// The engine child is told the endpoint through `ANYWHERE_ENGINE_EXACT_FAULT`
/// and the directory of the `target` file through `ANYWHERE_ENGINE_EXACT_FAULT_DIR`;
/// it pauses only for the one agent and the one cut named in `target`. The
/// signal never touches the filesystem, which is what lets it work on a cluster
/// node deployed on a read-only filesystem.
///
/// # Boundaries (mirrored on the engine side)
///
/// * The listener binds `127.0.0.1:0` only; `endpoint()` hands out that port.
/// * One accepted connection per `wait_arrived`; the line must be exactly
///   `ARRIVED <cut>\n` for the armed cut, else the gate panics naming what
///   it got (a fixed expectation, never echoed child output).
/// * `wait_arrived` is bounded by the caller's budget; a dead engine shows up
///   as a deadline, not a hang.
pub(super) struct FaultGate {
    directory: tempfile::TempDir,
    listener: std::net::TcpListener,
    cut: Cut,
}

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
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self {
            directory,
            listener,
            cut,
        }
    }

    /// The loopback endpoint the engine is told to connect to.
    pub(super) fn endpoint(&self) -> std::net::SocketAddr {
        self.listener.local_addr().unwrap()
    }

    /// The directory holding the armed `target`.
    pub(super) fn directory_path(&self) -> PathBuf {
        self.directory.path().to_path_buf()
    }

    /// Block until the engine reports it is parked at the armed cut, and
    /// return the parked connection. The engine stays parked until the test
    /// drops or answers that connection.
    pub(super) fn wait_arrived(&self, budget: Duration) -> TcpStream {
        // Bounded poll: WouldBlock is the normal "engine not there yet".
        let (mut socket, peer) = wait(
            &format!("the engine to reach {}", self.cut.stem()),
            budget,
            || match self.listener.accept() {
                Ok(accepted) => Some(accepted),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => None,
                Err(error) => panic!("exact-fault channel stopped accepting: {error}"),
            },
        );
        assert!(
            peer.ip() == std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            "the exact-fault channel accepted a non-loopback peer"
        );
        let line = read_line(&mut socket);
        assert_eq!(
            line,
            format!("ARRIVED {}\n", self.cut.stem()),
            "the engine reported an unexpected arrival"
        );
        socket
    }

    /// Let the parked engine continue past the cut, and forget this arrival.
    /// No current case releases a parked writer (both kill it); kept as the
    /// other half of the protocol for the release-then-observe scenarios.
    #[allow(dead_code)]
    pub(super) fn release(socket: &mut TcpStream) {
        socket
            .write_all(b"RELEASE\n")
            .expect("answer the parked engine");
    }

    /// The engine is parked at the cut and will be killed there: close the
    /// channel without answering so nothing could have released it.
    pub(super) fn park_for_kill(socket: TcpStream) {
        drop(socket);
    }
}

/// Read one `\n`-terminated line with a hard bound on its length.
fn read_line(socket: &mut TcpStream) -> String {
    // The listener is nonblocking, and Darwin returns that socket still
    // nonblocking. Block so the read timeout waits for the arrival line
    // instead of seeing `WouldBlock` before the engine writes it.
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        let count = socket.read(&mut byte).expect("read the arrival line");
        assert!(count == 1, "the engine closed the channel before reporting");
        line.push(byte[0]);
        if byte[0] == b'\n' {
            return String::from_utf8(line).expect("UTF-8 arrival line");
        }
        assert!(line.len() <= 64, "over-long arrival line");
    }
}

/// Everything a node needs to start against this run's isolated services.
pub(super) struct Launcher {
    root: PathBuf,
    backend: &'static str,
    config: Value,
    dsn: String,
    redis_password: String,
    master: String,
    transport_pem: zeroize::Zeroizing<String>,
}

impl Launcher {
    /// `backend` is `Kind::name()`: the readiness check asserts the node
    /// really assembled the backend under test.
    pub(super) fn new(
        root: &Path,
        backend: &'static str,
        scoped: &Scoped,
        redis: &Redis,
        transport: &RsaPrivateKey,
    ) -> Self {
        Self {
            root: root.to_path_buf(),
            backend,
            config: json!({
                "server": {
                    "deployment_mode": "cluster", "host": "127.0.0.1", "port": 0,
                    "local_devices": "deny", "transport_key": "${CLUSTER_FIXTURE_TRANSPORT_KEY}",
                    "master_keys": {"active": "fixture", "keys": [
                        {"kid": "fixture", "key": "${CLUSTER_FIXTURE_MASTER_KEY}"}
                    ]},
                },
                "auth": {"allow_product_registration": false},
                "components": {"store": scoped.config(), "message_bus": redis.config()},
            }),
            dsn: scoped.dsn.clone(),
            redis_password: redis.password().to_owned(),
            master: STANDARD.encode(rand::random::<[u8; 32]>()),
            transport_pem: transport.to_pkcs8_pem(LineEnding::LF).unwrap(),
        }
    }

    /// Start an ordinary node with no fault gate armed.
    pub(super) fn launch(&self) -> Node {
        self.launch_inner(&[])
    }

    /// Start a node with the exact-fault gate armed. The child must be a build
    /// with the `exact-fault-hooks` feature; `cargo test --features
    /// exact-fault-hooks` builds the test binary and `CARGO_BIN_EXE_anywhere-engine`
    /// from the same invocation, so they always agree.
    pub(super) fn launch_gated(&self, gate: &FaultGate) -> Node {
        // The park must stay well inside the lease term, so the parked writer
        // still holds a *valid* lease. A hook that times out panics, which this
        // fixture surfaces as a failed commit instead of a hung child.
        self.launch_inner(&[
            ("ANYWHERE_ENGINE_EXACT_FAULT", &gate.endpoint().to_string()),
            (
                "ANYWHERE_ENGINE_EXACT_FAULT_DIR",
                gate.directory_path()
                    .to_str()
                    .expect("UTF-8 gate directory"),
            ),
            ("ANYWHERE_ENGINE_EXACT_FAULT_WAIT_SECS", HOOK_WAIT_SECS),
        ])
    }

    fn launch_inner(&self, extra: &[(&str, &str)]) -> Node {
        let mut values = vec![
            ("CLUSTER_FIXTURE_TRANSPORT_KEY", self.transport_pem.as_str()),
            ("CLUSTER_FIXTURE_MASTER_KEY", self.master.as_str()),
            ("CLUSTER_FIXTURE_SQL_DSN", self.dsn.as_str()),
            (
                "CLUSTER_FIXTURE_REDIS_PASSWORD",
                self.redis_password.as_str(),
            ),
        ];
        values.extend_from_slice(extra);
        let mut node = Node::start(&self.root, &self.config, &values);
        node.ready(self.backend);
        node
    }
}

pub(super) fn public_key(private: &RsaPrivateKey) -> String {
    private
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap()
}

pub(super) fn signer(product: &RsaPrivateKey) -> SigningKey<Sha256> {
    SigningKey::<Sha256>::new(product.clone())
}

pub(super) fn jwt(signer: &SigningKey<Sha256>, product: &str) -> String {
    let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() - 1;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss": product, "aud": "anywhere-engine", "iat": issued, "exp": issued + 240,
            "product_auth_version": "1", "product_key_version": "1",
        })
        .to_string(),
    );
    let data = format!("{header}.{claims}");
    format!(
        "{data}.{}",
        URL_SAFE_NO_PAD.encode(signer.sign(data.as_bytes()).to_bytes())
    )
}

/// `POST` with the product token and assert the exact HTTP status.
pub(super) fn post(node: &Node, path: &str, jwt: &str, body: &Value, status: u16) -> Value {
    http::request(node.address, "POST", path, Some(jwt), Some(body), status)
}

/// Read the first page with this fixture's single Run expanded so its
/// committed process items can be compared with SSE catch-up.
pub(super) fn timeline(node: &Node, jwt: &str, session: &str) -> Value {
    post(
        node,
        "/sessions/timeline/read",
        jwt,
        &json!({"session_id": session, "expand_recent": 1}),
        200,
    )
}

/// `POST /sessions/status/read` -- the next-generation status, one session.
pub(super) fn status(node: &Node, jwt: &str, session: &str) -> Value {
    let reply = post(
        node,
        "/sessions/status/read",
        jwt,
        &json!({"session_ids": [session]}),
        200,
    );
    let items = reply["items"].as_array().expect("status items");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["session_id"], session);
    assert_eq!(items[0]["result"], "ok");
    items[0].clone()
}

pub(super) use super::db::Fact;

/// The run id of the single `run.started` fact.
pub(super) fn started_run(facts: &[Fact]) -> String {
    only(facts, "run.started")
        .expect("exactly one run.started")
        .run_id
        .clone()
        .expect("run.started carries the run id")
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
