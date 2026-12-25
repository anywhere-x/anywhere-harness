//! The v3 pairing handshake, driven against a real child process on inherited
//! pipes.
//!
//! Every case that must be refused also asserts the child received **zero
//! request bytes**. The peer reports what it has taken off its stdin in a marker
//! file, and the test confirms the peer really started before it trusts any
//! reading, so "the pairing gate runs before any business frame" is a fact about
//! a pipe rather than about a mock.
//!
//! The peer is a small CommonJS program (`pairing.cjs`) written into the test's
//! own temporary directory and run by Node. It emits a `ready.frame` and echoes
//! `reply.frame` for each framed request it reads. Its only inputs are two files
//! beside itself, so the production spawn path stays untouched: the Engine still
//! runs `<program> <args...>` with a cleared environment and no test-only
//! argument or variable.
//!
//! Two things make the launch identical on Windows and Unix:
//!
//! * The interpreter is resolved to an **absolute path** before it is used.
//!   `start` spawns the Device with `env_clear()`, so neither a `#!` line nor a
//!   `PATH` lookup survives into the child; an absolute `node` does on both
//!   hosts. A missing interpreter is a hard failure, never a skip.
//! * The peer is a `.cjs` file addressed by **absolute path**, so nothing depends
//!   on an executable bit, a shebang, or how each host treats an extensionless
//!   file.
//!
//! Why not re-enter the libtest binary (`resource_lifecycle.rs`'s `current_exe`
//! trick, the other precedent in this crate): that child's stdout carries the
//! harness banner, and it is documented there as acceptable only because its
//! assertions never read the reply stream. This suite must read the ready frame
//! through the production handshake, so a polluted stdout is disqualifying.
//!
//! Scope: Ready and its verification only. `auth_identity`, the request frame,
//! slots, authority, dispatch, start scope and yield belong to other batches.

use std::{ffi::OsString, fs, path::PathBuf, time::Duration};

use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;

use super::*;

const BUDGET: Duration = Duration::from_secs(10);
const PEER_FILE: &str = "pairing.cjs";

/// The peer program, embedded at compile time: the test writes it into its
/// temporary directory, so no build script, shipped target or extra source file
/// is needed at run time — and this change stays one file.
///
/// CommonJS on purpose: `.cjs` fixes the module type regardless of any
/// `package.json` above the temporary directory, so `require` and `__dirname`
/// behave the same everywhere.
const PEER: &str = r#"// A fake Device: emits one ready frame, then counts every stdin byte.
// Inputs beside this file: ready.frame, reply.frame. Output: received.
const fs = require("node:fs");
const path = require("node:path");

const marker = path.join(__dirname, "received");
const pendingMarker = marker + ".pending";

// The reader can observe the marker while the peer is still receiving bytes.
// Publish each count only after writing it in full.
function publishCount(count) {
  fs.writeFileSync(pendingMarker, count + "\n");
  fs.renameSync(pendingMarker, marker);
}

// Written before any read, so the test can prove the peer really ran before it
// trusts a count: a missing marker is a fixture failure, not a zero.
publishCount(0);

const ready = fs.readFileSync(path.join(__dirname, "ready.frame"));
const reply = fs.readFileSync(path.join(__dirname, "reply.frame"));

fs.writeSync(1, ready);

let received = 0;
let pending = Buffer.alloc(0);

process.stdin.on("data", (chunk) => {
  // Counted at the chunk entry, before any framing: bytes that arrived but did
  // not yet complete a frame are still bytes the Device received, and a partial
  // request must never read as zero.
  received += chunk.length;
  publishCount(received);

  pending = Buffer.concat([pending, chunk]);
  for (;;) {
    if (pending.length < 4) return;
    const length = pending.readUInt32BE(0);
    if (pending.length < 4 + length) return;
    pending = pending.subarray(4 + length);
    fs.writeSync(1, reply);
  }
});

process.stdin.on("end", () => process.exit(0));
"#;

fn manifest() -> Value {
    serde_json::from_str(MANIFEST).unwrap()
}

/// The `os` member's vocabulary, which is `DeviceOs`
/// (`device_tools/paths.rs:7-14`), not `std::env::consts::OS`: `macos` is not a
/// member and would fail to deserialize on macOS.
fn ready_os() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "linux" => "linux",
        "windows" => "windows",
        // `Ready::verify` does not compare `os`; any other host reports the
        // contract's own catch-all member rather than inventing a value.
        _ => "posix",
    }
}

/// A correct v3 ready frame, in the contract's key set.
fn ready_frame() -> Value {
    let manifest = manifest();
    json!({
        "type": "ready",
        "ipc_version": manifest["local_ipc_version"],
        "protocol_version": PROTOCOL_VERSION,
        "contract_digest": manifest["contract_digest"],
        "local_frame_digest": manifest["local_frame_digest"],
        "runtime_instance_id": "0123456789abcdef0123456789abcdef",
        "runtime_version": env!("CARGO_PKG_VERSION"),
        // The Device's own facts, not the host's: `Ready::verify` checks the
        // `sandbox` vocabulary and `arch` non-emptiness, not a platform match.
        "os": ready_os(),
        "arch": std::env::consts::ARCH,
        "sandbox": "none",
        "sandbox_reason": "the pairing peer has no sandbox",
        "terminal_follow": false,
        "request_dedupe": false,
        "file_stat_hash": true,
        "file_create_new": false,
        "max_frame_bytes": 4 * 1024 * 1024,
        "max_file_bytes": 1024,
        "max_file_write_bytes": 0,
        "directories": {},
    })
}

fn frame(body: &[u8]) -> Vec<u8> {
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(body);
    out
}

/// The Node interpreter resolved to an absolute path.
///
/// `start` spawns the Device with `env_clear()`, so a bare `node` or a `#!`
/// line would not resolve inside the child. `ANYWHERE_TEST_NODE` wins when set
/// (the same override `tests/node_device_receipt.rs` uses); otherwise `node` is
/// looked up on the current `PATH`. Either way the result is canonicalized, and
/// a missing or unusable interpreter panics rather than skipping the suite.
fn node() -> PathBuf {
    let configured = std::env::var_os("ANYWHERE_TEST_NODE").map(PathBuf::from);
    let candidate = configured
        .as_deref()
        .and_then(resolve)
        .or_else(|| find_on_path("node"))
        .unwrap_or_else(|| {
            panic!(
                "no Node interpreter: set ANYWHERE_TEST_NODE to an absolute path \
                 or put `node` on PATH (this suite has no skip path)"
            )
        });
    // `std::path::absolute` and not `fs::canonicalize`: both settle the path
    // against the working directory, but canonicalize on Windows returns a
    // `\\?\`-prefixed path, and this value is handed straight to `Command`.
    std::path::absolute(&candidate).unwrap_or_else(|error| {
        panic!("the Node interpreter {candidate:?} has no absolute form: {error}")
    })
}

/// Resolve one configured name: an absolute or path-bearing value is taken as
/// is, a bare name is looked up on `PATH`.
fn resolve(value: &std::path::Path) -> Option<PathBuf> {
    let text = value.to_string_lossy();
    let absolute = value.is_absolute() || text.contains(std::path::MAIN_SEPARATOR);
    if absolute {
        value.is_file().then(|| value.to_path_buf())
    } else {
        find_on_path(&text)
    }
}

fn find_on_path(program: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    let suffixes: &[&str] = if cfg!(windows) {
        &["", ".exe", ".cmd"]
    } else {
        &[""]
    };
    for directory in std::env::split_paths(&path) {
        for suffix in suffixes {
            let candidate = directory.join(format!("{program}{suffix}"));
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

/// One peer installation: the program, the two frames it serves, its marker,
/// and the interpreter that will run it.
struct Peer {
    directory: tempfile::TempDir,
    marker: PathBuf,
    node: PathBuf,
}

impl Peer {
    fn new(ready: &Value) -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join(PEER_FILE), PEER).unwrap();
        fs::write(
            directory.path().join("ready.frame"),
            frame(&serde_json::to_vec(ready).unwrap()),
        )
        .unwrap();
        let reply = serde_json::to_vec(&json!({
            "runtime_instance_id": "0123456789abcdef0123456789abcdef",
            "request_id": "pairing-request",
            "operation": "file.stat",
            "state": "completed",
            "result_certainty": "known",
            "result": {"ok": true},
        }))
        .unwrap();
        fs::write(directory.path().join("reply.frame"), frame(&reply)).unwrap();
        let marker = directory.path().join("received");
        Self {
            directory,
            marker,
            node: node(),
        }
    }

    /// The Device's own command line, assembled from an absolute interpreter and
    /// an absolute program path: the same two-piece shape on every host, so no
    /// `cfg` branch changes what the Engine launches.
    fn command(&self) -> (PathBuf, Vec<OsString>) {
        let program = self.directory.path().join(PEER_FILE);
        let arguments = vec![
            program.into_os_string(),
            OsString::from("local-ipc"),
        ];
        (self.node.clone(), arguments)
    }

    /// Start it the way `start` starts a Device — cleared environment, piped
    /// stdio, kill on drop — and then wait until it has really run.
    async fn launch(&self) -> (Child, ChildStdin, ChildStdout) {
        let (program, arguments) = self.command();
        let mut child = Command::new(program)
            .args(arguments)
            .env_clear()
            .envs(device_environment())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn the pairing peer");
        let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        self.confirm_started().await;
        (child, input, output)
    }

    /// Confirm the peer ran and published its starting count.
    ///
    /// Polling rather than sleeping: the marker is written by the peer's first
    /// statement, so its appearance is proof of a real start. Absence past the
    /// budget is a fixture failure — never a silent zero.
    async fn confirm_started(&self) {
        let deadline = tokio::time::Instant::now() + BUDGET;
        while tokio::time::Instant::now() < deadline {
            if self.marker.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!(
            "the pairing peer never published its startup marker at {:?}",
            self.marker
        );
    }

    /// The bytes the peer has taken off its stdin.
    ///
    /// Read the latest published count. Once the peer is reaped it is final.
    /// A missing or unparseable marker is a fixture failure.
    fn counted(&self) -> u64 {
        let text = fs::read_to_string(&self.marker).unwrap_or_else(|error| {
            panic!("the pairing peer never published a count at {:?}: {error}", self.marker)
        });
        text.trim().parse().unwrap_or_else(|error| {
            panic!("the pairing peer's marker is not a byte count: {error}")
        })
    }
}

/// Run the production handshake over the peer and report whether it was
/// accepted, plus how many bytes the Device received.
///
/// The refusal path closes both pipes and reaps the child inside `reach_ready`;
/// the accepted path finishes the same way here. Either way the count is read
/// only after the child is gone.
async fn attempt(ready: &Value) -> (bool, u64) {
    let peer = Peer::new(ready);
    let (mut child, input, output) = peer.launch().await;
    let bound = reach_ready(&mut child, input, output).await;
    let accepted = bound.is_ok();
    if let Ok((_ready, input, output)) = bound {
        drop(input);
        drop(output);
        let _ = reap(&mut child).await;
    }
    (accepted, peer.counted())
}

async fn assert_refused(ready: Value, label: &str) {
    let (accepted, received) = attempt(&ready).await;
    assert!(!accepted, "{label}: the pairing was accepted");
    assert_eq!(
        received, 0,
        "{label}: the Device received {received} request byte(s)"
    );
}

// ------------------------------------------------------ refused pairings ----

/// A v1 Device's ready frame: `ipc_version` 1 and no `local_frame_digest`.
#[tokio::test]
async fn a_legacy_ready_frame_is_refused_before_any_request() {
    let mut ready = ready_frame();
    ready["ipc_version"] = json!(1);
    ready.as_object_mut().unwrap().remove("local_frame_digest");
    assert_refused(ready, "legacy frame").await;
}

/// The version switch stands on its own: a frame that is otherwise perfect is
/// still refused when it claims another version.
#[tokio::test]
async fn a_future_ipc_version_is_refused_before_any_request() {
    let mut ready = ready_frame();
    ready["ipc_version"] = json!(IPC_VERSION + 1);
    assert_refused(ready, "future IPC version").await;
    let mut ready = ready_frame();
    ready["ipc_version"] = json!(1);
    assert_refused(ready, "ipc_version 1").await;
}

/// A well-formed but wrong frame digest is a mismatched pair.
#[tokio::test]
async fn a_wrong_frame_digest_is_refused_before_any_request() {
    let mut ready = ready_frame();
    ready["local_frame_digest"] =
        json!("0000000000000000000000000000000000000000000000000000000000000000");
    assert_refused(ready, "wrong local_frame_digest").await;
}

/// The HTTP operations digest is a separate authority and cannot stand in for
/// the private frame digest.
#[tokio::test]
async fn the_http_contract_digest_does_not_satisfy_the_frame_digest() {
    let mut ready = ready_frame();
    ready["local_frame_digest"] = ready["contract_digest"].clone();
    assert_refused(ready, "contract_digest as frame digest").await;
}

/// The digest's shape is part of the contract: 64 lowercase hex digits.
#[tokio::test]
async fn a_malformed_frame_digest_is_refused() {
    for bad in [
        "46E1B66556D3D7031A7378D2A3F0575C90759F742722A90D088B46A49B8855A0",
        "46e1b66556d3d7031a7378d2a3f0575c90759f742722a90d088b46a49b8855a",
        "not-a-digest",
    ] {
        let mut ready = ready_frame();
        ready["local_frame_digest"] = json!(bad);
        assert_refused(ready, &format!("malformed digest {bad}")).await;
    }
}

/// A v3 Device's frame without the new field does not parse: `Ready` denies
/// unknown fields and requires this one, so a half-upgraded pair never verifies.
#[tokio::test]
async fn a_frame_without_the_frame_digest_is_refused() {
    let mut ready = ready_frame();
    ready.as_object_mut().unwrap().remove("local_frame_digest");
    assert_refused(ready, "missing local_frame_digest").await;
}

#[tokio::test]
async fn invalid_directory_facts_are_refused_before_any_request() {
    for (label, directories) in [
        ("null named directory", json!({"tmp":null})),
        ("unknown directory name", json!({"unknown":"/fixture"})),
        ("relative directory path", json!({"home":"relative"})),
    ] {
        let mut ready = ready_frame();
        ready["directories"] = directories;
        assert_refused(ready, label).await;
    }
    let mut ready = ready_frame();
    ready.as_object_mut().unwrap().remove("directories");
    assert_refused(ready, "missing directories").await;
}

/// The HTTP contract digest is still compared; the frame digest did not replace
/// it.
#[tokio::test]
async fn a_wrong_http_contract_digest_is_still_refused() {
    let mut ready = ready_frame();
    ready["contract_digest"] =
        json!("0000000000000000000000000000000000000000000000000000000000000000");
    assert_refused(ready, "wrong contract_digest").await;
}

/// The crate version lock is still enforced against a correct digest.
#[tokio::test]
async fn a_mismatched_runtime_version_is_still_refused() {
    let mut ready = ready_frame();
    ready["runtime_version"] = json!("0.0.0-not-this-engine");
    assert_refused(ready, "wrong runtime_version").await;
}

// ------------------------------------------------------- counting itself ----

/// The peer counts bytes at each stdin chunk, not at each completed frame.
///
/// This is the property every zero-request assertion above relies on. A count
/// that only advanced after a whole frame parsed would report 0 for a request
/// whose header and part of its body crossed the pipe before the answer — which
/// is exactly the shape of a "sent but the pairing was refused" bug.
#[tokio::test]
async fn a_partial_request_frame_is_counted_and_never_reads_as_zero() {
    let peer = Peer::new(&ready_frame());
    let (mut child, mut input, _output) = peer.launch().await;
    assert_eq!(peer.counted(), 0, "the peer starts at zero");

    // A header and half a body: no complete frame, but real bytes on the pipe.
    let body = br#"{"request_id":"half","operation":"file.stat"}"#;
    let mut partial = (body.len() as u32).to_be_bytes().to_vec();
    partial.extend_from_slice(&body[..6]);
    input.write_all(&partial).await.unwrap();
    input.flush().await.unwrap();

    let counted = wait_until(&peer, partial.len() as u64).await;
    assert_eq!(
        counted,
        partial.len() as u64,
        "a partial frame is counted at the chunk, not dropped until it parses"
    );

    drop(input);
    let _ = reap(&mut child).await;
}

/// Poll until the peer's count reaches `at_least`, and return the reading.
async fn wait_until(peer: &Peer, at_least: u64) -> u64 {
    let deadline = tokio::time::Instant::now() + BUDGET;
    loop {
        let counted = peer.counted();
        if counted >= at_least || tokio::time::Instant::now() >= deadline {
            return counted;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// ---------------------------------------------------------- accepted pair ----

/// The accepted direction: the current pair binds and one request is
/// answered. This is the case the previous `IPC_VERSION = 1` gate cannot pass,
/// which is what makes the refusals above meaningful.
#[tokio::test]
async fn the_current_pair_is_let_through_and_serves_one_request() {
    let peer = Peer::new(&ready_frame());
    let (mut child, input, output) = peer.launch().await;
    let (ready, mut input, mut output) = reach_ready(&mut child, input, output)
        .await
        .expect("the current pair binds");
    assert_eq!(ready.ipc_version, IPC_VERSION);
    assert_eq!(ready.local_frame_digest, manifest()["local_frame_digest"]);
    assert_eq!(ready.contract_digest, manifest()["contract_digest"]);

    let request = serde_json::to_vec(&json!({
        "protocol_version": PROTOCOL_VERSION,
        "runtime_instance_id": ready.runtime_instance_id,
        "request_id": "pairing-request",
        "operation": "file.stat",
        "params": {"root": "/tmp", "path": "x"},
    }))
    .unwrap();
    input.write_u32(request.len() as u32).await.unwrap();
    input.write_all(&request).await.unwrap();
    input.flush().await.unwrap();
    let reply = read_frame(&mut output, RESPONSE_LIMIT).await.unwrap();
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["state"], "completed", "{reply}");
    assert_eq!(reply["request_id"], "pairing-request");

    drop(input);
    drop(output);
    let _ = reap(&mut child).await;
    let received = peer.counted();
    assert_eq!(
        received,
        (4 + request.len()) as u64,
        "the accepted pair wrote exactly one framed request"
    );
}

/// The pairing values are the shipped manifest's, and the private frame digest
/// is not the HTTP operations digest. Read from disk rather than restated.
#[test]
fn the_pairing_values_come_from_the_manifest_not_a_rust_constant() {
    let manifest = manifest();
    assert_eq!(manifest["local_ipc_version"], IPC_VERSION);
    assert_ne!(
        manifest["local_frame_digest"], manifest["contract_digest"],
        "the private frame must not be folded into the HTTP digest"
    );
    let schema: Value = serde_json::from_str(include_str!(
        "../../../../../../device-protocol/contracts/device-local-frame.schema.json"
    ))
    .unwrap();
    assert_eq!(
        schema["x-local-binding"]["ipc_version"],
        manifest["local_ipc_version"]
    );
    assert_eq!(
        schema["x-local-binding"]["protocol_version"],
        manifest["protocol_version"]
    );
    assert_eq!(
        schema["$defs"]["local_ready"]["properties"]["ipc_version"]["const"],
        manifest["local_ipc_version"]
    );
    assert!(schema["$defs"]["local_ready"]["required"]
        .as_array()
        .unwrap()
        .iter()
        .any(|key| key == "local_frame_digest"));
}
