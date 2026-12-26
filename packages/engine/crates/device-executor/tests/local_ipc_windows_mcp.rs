//! STDIO MCP on the Windows Local binding, through the real entry point.
//!
//! Every case here drives `anywhere-device local-ipc` as a child process, over
//! the real private frame protocol, through the real bootstrap, grant digest
//! and authorization path. The only process on the MCP wire is a synthetic
//! peer written in PowerShell (`fixtures/windows_mcp_peer.ps1`), run through
//! the interpreter DV-21 really selects on this host. Nothing reaches a pool
//! directly and nothing here is a unit of the Device: the Device is a
//! separate process, as it is for a product.
//!
//! This is a test target of its own (`--test local_ipc_windows_mcp`) so it
//! links with the Device's library and binary and nothing else, and it is
//! compiled only for Windows. On another host it is an empty target, and the
//! Local IPC tests that do run there (`local_ipc`) are untouched by it.
//!
//! What a Windows host must honour for the STDIO MCP migration, in the order
//! the tests state it:
//!
//! 1. **A bidirectional session** — the handshake, then requests answered
//!    through the pipe, bound to the device and runtime that opened it.
//! 2. **stderr stays off the protocol stream** — a peer that writes a
//!    diagnostic to stderr first still initializes, because the Device
//!    launched it with stderr discarded.
//! 3. **A write the peer will not drain is bounded, and ends the peer** —
//!    the owner's deadline passes, the frame is reported as unknown, the Job
//!    is terminated, and the instance is gone.
//! 4. **Owner close reaps the peer** — through `mcp.close_owner`.
//! 5. **Host EOF reaps the peer** — the Device exits on its own and takes
//!    the peer with it.
//! 6. **A killed Device does not orphan the peer** — the Job was enrolled at
//!    start, so the kernel reclaims the peer when the Device's last Job
//!    handle closes, with no Device code left to run.
//!
//! Liveness is asked of the process table through `tasklist`, never assumed
//! from a pipe closing.

#![cfg(windows)]
#![deny(unsafe_code)]

use anywhere_device_executor::local_ipc::PROTOCOL_VERSION;
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// How long the Device gets to end a peer it has decided to stop.
const REAP: Duration = Duration::from_secs(10);
/// The request timeout the blocked-write case gives the Device.
const SHORT: f64 = 0.5;
/// How much of a frame the blocked-write case sends, well past any pipe
/// buffer, so the writer cannot finish it against a peer that reads nothing.
const FLOOD: usize = 2 * 1024 * 1024;

const BOOTSTRAP: &str = "ANYWHERE_LOCAL_STDIO_MCP";
const BINARY: &str = env!("CARGO_BIN_EXE_anywhere-device");
const OWNER: &str = "windows-mcp-fixture-owner";
const NAMESPACE: &str = "windows-mcp-fixture/session-one";
const OPERATIONS: [&str; 3] = ["mcp.open", "mcp.send", "mcp.close_owner"];
const PEER: &str = include_str!("fixtures/windows_mcp_peer.ps1");

// ---- The private frame protocol, as the POSIX Local IPC tests drive it ----

fn frame(mut output: impl Write, body: &[u8]) {
    output.write_all(&(body.len() as u32).to_be_bytes()).unwrap();
    output.write_all(body).unwrap();
    output.flush().unwrap();
}

fn receive(mut input: impl Read) -> Value {
    let mut prefix = [0; 4];
    input.read_exact(&mut prefix).unwrap();
    let size = u32::from_be_bytes(prefix) as usize;
    assert!((1..=32 * 1024 * 1024).contains(&size));
    let mut body = vec![0; size];
    input.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn request(runtime: &str, id: &str, operation: &str, params: Value) -> Value {
    json!({
        "protocol_version": PROTOCOL_VERSION, "runtime_instance_id": runtime,
        "request_id": id, "operation": operation, "params": params,
        "auth_identity": {"kind": "agent_session", "product_id": "prod", "session_id": "sess",
                          "agent_id": "main", "authorization_context_id": null},
    })
}

fn assert_outcome(reply: &Value, state: &str, certainty: &str, code: Option<&str>) {
    assert_eq!(reply["state"], state, "{reply}");
    assert_eq!(reply["result_certainty"], certainty, "{reply}");
    assert_eq!(reply["error"]["code"].as_str(), code, "{reply}");
    assert_eq!(reply.get("result").is_some(), state == "completed", "{reply}");
}

// ---- The fixture ----

struct Root {
    _fixture: tempfile::TempDir,
    /// The plain `C:\…` spelling of the fixture directory: the one form the
    /// managed entry accepts as its own canonical identity.
    path: PathBuf,
    shell: PathBuf,
}

impl Root {
    /// Start the Device once with no bootstrap, only to learn which
    /// interpreter DV-21 selected on this host: the `ready` frame reports it,
    /// and the peer must run under that one, found by no other route.
    fn new() -> Self {
        let fixture = tempfile::tempdir().unwrap();
        let path = plain(&fixture.path().canonicalize().unwrap());
        let probe = Device::start(None);
        let shell = probe.ready["shell"].as_str().expect(
            "this host declares no Shell: the DV-21 probe found no usable PowerShell, \
             so the STDIO MCP peer cannot be started here",
        );
        let shell = plain(&Path::new(shell).canonicalize().unwrap());
        probe.finish(true);
        Self {
            _fixture: fixture,
            path,
            shell,
        }
    }

    /// The launch as a product would write it: the selected interpreter, the
    /// peer's text as an encoded command, and one environment entry.
    fn launch(&self, mode: &str) -> Value {
        json!({
            "root": self.path,
            "cwd": self.path,
            "owner": OWNER,
            "name": "windows-mcp-fixture-source",
            "command": self.command(mode),
            "env": {"FIXTURE": "synthetic"},
        })
    }

    fn command(&self, mode: &str) -> Vec<String> {
        let script = format!("$mode = '{mode}';\n{PEER}");
        let units: Vec<u16> = script.encode_utf16().collect();
        let bytes: Vec<u8> = units.iter().flat_map(|unit| unit.to_le_bytes()).collect();
        vec![
            self.shell.to_str().unwrap().to_owned(),
            "-NoLogo".into(),
            "-NoProfile".into(),
            "-NonInteractive".into(),
            "-EncodedCommand".into(),
            STANDARD.encode(bytes),
        ]
    }

    /// The grant the way an issuing product derives it: SHA-256 of the
    /// canonical JSON for `[name, command, env entries]`, entries in UTF-16
    /// key order. Computed here from the launch's own fields.
    fn grant(&self, launch: &Value) -> String {
        let mut entries: Vec<(String, String)> = launch["env"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| (key.clone(), value.as_str().unwrap().to_owned()))
            .collect();
        entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
        let bytes = serde_json_canonicalizer::to_vec(&json!([
            launch["name"],
            launch["command"],
            entries
        ]))
        .unwrap();
        format!("{:x}", Sha256::digest(bytes))
    }

    fn bootstrap(&self, launch: &Value) -> Value {
        json!({

            "namespace": NAMESPACE,
            "cwd": self.path,
            "grants": [self.grant(launch)],
        })
    }
}

/// `C:\…` for `\\?\C:\…`. The Device's managed entry accepts only the plain
/// spelling of a canonical path, which is what `fs::canonicalize` returns
/// minus the prefix it adds.
fn plain(path: &Path) -> PathBuf {
    let text = path.to_str().unwrap();
    text.strip_prefix(r"\\?\").map_or_else(|| path.to_owned(), PathBuf::from)
}

struct Device {
    child: Child,
    input: Option<ChildStdin>,
    output: ChildStdout,
    ready: Value,
}

impl Device {
    fn command(bootstrap: Option<&Value>) -> Command {
        let mut command = Command::new(BINARY);
        command
            .arg("local-ipc")
            // The bootstrap is the one MCP input and is passed per case; a
            // probe without one must not inherit one from this test's own
            // environment.
            .env_remove(BOOTSTRAP)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(bootstrap) = bootstrap {
            command.env(BOOTSTRAP, bootstrap.to_string());
        }
        command
    }

    /// The environment is inherited, not replaced: on Windows the Device's
    /// trusted environment is built from the account's own `SystemRoot` and
    /// profile, and a product launcher gives a dedicated child exactly those.
    fn start(bootstrap: Option<&Value>) -> Self {
        let mut child = Self::command(bootstrap).spawn().unwrap();
        let input = child.stdin.take();
        let mut output = child.stdout.take().unwrap();
        let ready = receive(&mut output);
        Self {
            child,
            input,
            output,
            ready,
        }
    }

    fn exchange(&mut self, id: &str, operation: &str, params: Value) -> Value {
        self.send_body(request(
            self.ready["runtime_instance_id"].as_str().unwrap(),
            id,
            operation,
            params,
        ));
        let reply = receive(&mut self.output);
        assert!(reply.get("device_id").is_none());
        assert_eq!(reply["runtime_instance_id"], self.ready["runtime_instance_id"]);
        assert_eq!(reply["request_id"], id);
        assert_eq!(reply["operation"], operation);
        reply
    }

    fn send_body(&mut self, body: Value) {
        frame(self.input.as_mut().unwrap(), &serde_json::to_vec(&body).unwrap());
    }

    /// Closes the host pipe and waits for the device to exit on its own.
    fn finish(mut self, success: bool) {
        drop(self.input.take());
        let began = Instant::now();
        let status = self.child.wait().unwrap();
        assert_eq!(status.success(), success, "device exited {status:?} after {:?}", began.elapsed());
    }

    /// Ends the device without letting it run any cleanup.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}


fn send(id: &str, caller: Value, method: &str, value: &str) -> Value {
    json!({"instance_id": id, "timeout_s": 5.0,
        "message": {"jsonrpc": "2.0", "id": caller, "method": method, "params": {"value": value}}})
}

/// A live session: the fixture root (which must outlive the peer's working
/// directory — it is held here for its lifetime, never read), the device,
/// the instance id and the peer's own PID as the peer reported it.
struct Session {
    _root: Root,
    device: Device,
    id: String,
    pid: u32,
}

fn opened(mode: &str) -> Session {
    let root = Root::new();
    let launch = root.launch(mode);
    let mut device = Device::start(Some(&root.bootstrap(&launch)));
    assert!(device.ready.get("operations").is_none());
    let opened = device.exchange("open", "mcp.open", launch);
    assert_outcome(&opened, "completed", "known", None);
    let id = opened["result"]["instance_id"].as_str().unwrap().to_owned();
    let pid = peer_pid(&mut device, &id);
    Session { _root: root, device, id, pid }
}

fn peer_pid(device: &mut Device, id: &str) -> u32 {
    let echoed = device.exchange("pid", "mcp.send", send(id, json!("pid"), "echo", "fixture-pid-query"));
    assert_outcome(&echoed, "completed", "known", None);
    echoed["result"]["message"]["result"]["pid"].as_u64().unwrap() as u32
}

fn wait_for(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

/// Whether a process with this PID exists, asked of the process table. `tasklist`
/// filters by PID server-side and prints nothing when there is no such process.
fn alive(pid: u32) -> bool {
    let tasklist = std::env::var_os("SYSTEMROOT")
        .map(PathBuf::from)
        .map(|root| root.join("System32").join("tasklist.exe"))
        .expect("SYSTEMROOT is inherited by a dedicated device child and its test");
    let output = Command::new(tasklist)
        .args(["/NH", "/FO", "CSV", "/FI", &format!("PID eq {pid}")])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .expect("tasklist runs");
    let text = String::from_utf8_lossy(&output.stdout);
    text.lines().any(|line| line.contains(&format!("\"{pid}\"")))
}

// 1. The handshake, then requests answered through the pipe, bound to the
// device and runtime that opened it. A request from another device or under
// another runtime never reaches the peer.
#[test]
fn a_windows_stdio_peer_is_answered_through_the_pipe_and_bound_to_its_caller() {
    let Session { mut device, id, .. } = opened("normal");
    for turn in ["first", "second-turn", "third"] {
        let echoed = device.exchange("turn", "mcp.send", send(&id, json!(turn), "echo", turn));
        assert_outcome(&echoed, "completed", "known", None);
        assert_eq!(echoed["result"]["message"]["id"], turn);
        assert_eq!(echoed["result"]["message"]["result"]["value"], turn);
        // `notifications/initialized` reached the peer before any request.
        assert_eq!(echoed["result"]["message"]["result"]["initialized"], true);
    }

    let mut other_session = request(
        device.ready["runtime_instance_id"].as_str().unwrap(),
        "other-device",
        "mcp.send",
        send(&id, json!("other"), "echo", ""),
    );
    other_session["auth_identity"]["session_id"] = json!("another-session");
    device.send_body(other_session);
    let other_session = receive(&mut device.output);
    assert_outcome(&other_session, "rejected", "not_executed", Some("MCP_INSTANCE_NOT_FOUND"));

    let other_runtime = request(
        "00000000000000000000000000000000",
        "other-runtime",
        "mcp.send",
        send(&id, json!("runtime"), "echo", ""),
    );
    device.send_body(other_runtime);
    let other_runtime = receive(&mut device.output);
    assert_outcome(&other_runtime, "rejected", "not_executed", Some("RUNTIME_INSTANCE_MISMATCH"));
    device.finish(true);
}

// 2. The peer writes a diagnostic to stderr before anything else. The Device
// launched it with stderr discarded, so the first line on the protocol stream
// is the `initialize` reply and the handshake succeeds. With stderr merged
// the first line would be the diagnostic and the open would fail.
#[test]
fn a_windows_peers_stderr_never_reaches_the_protocol_stream() {
    let Session { mut device, id, .. } = opened("normal");
    let echoed = device.exchange("echo", "mcp.send", send(&id, json!(1), "echo", "after-a-diagnostic"));
    assert_outcome(&echoed, "completed", "known", None);
    assert_eq!(echoed["result"]["message"]["result"]["value"], "after-a-diagnostic");
    device.finish(true);
}

// 3. A peer that stops reading stdin. The Device's request carries more than
// any pipe buffer holds, under a short timeout. The owner cannot finish the
// frame, does not park in it, reports the request as unknown (part of it may
// be on the wire), ends the peer's Job, and retires the instance.
#[test]
fn a_write_the_windows_peer_will_not_drain_is_bounded_and_ends_the_peer() {
    let Session { mut device, id, pid, .. } = opened("stall");
    assert!(alive(pid), "the peer is alive before the blocked write");
    let began = Instant::now();
    let flooded = json!({"instance_id": id, "timeout_s": SHORT,
        "message": {"jsonrpc": "2.0", "id": "flood", "method": "echo", "params": {"value": "x".repeat(FLOOD)}}});
    device.send_body(request(
        device.ready["runtime_instance_id"].as_str().unwrap(),
        "flood",
        "mcp.send",
        flooded,
    ));
    let reply = receive(&mut device.output);
    // The owner's deadline, then the one-second transport grace for a frame
    // that may be partly sent. Far inside the request's own bounds either way.
    let took = began.elapsed();
    assert!(took < Duration::from_secs(10), "the blocked write held the caller for {took:?}");
    assert_outcome(&reply, "failed", "unknown", Some("RESULT_UNKNOWN"));
    // The writer thread is released only by the peer's stdin closing, which
    // the Job's termination brings about.
    assert!(wait_for(REAP, || !alive(pid)), "the peer outlived the write it blocked");
    // The instance is retired: no later request reaches what is left.
    let again = device.exchange("again", "mcp.send", send(&id, json!(2), "echo", "after"));
    assert_outcome(&again, "rejected", "not_executed", Some("MCP_INSTANCE_NOT_FOUND"));
    device.finish(true);
}

// 4. Owner close, through the operation a product uses, ends the peer.
#[test]
fn owner_close_reaps_a_windows_stdio_peer() {
    let Session { mut device, pid, .. } = opened("normal");
    let closed = device.exchange("close", "mcp.close_owner", json!({"owner": OWNER}));
    assert_outcome(&closed, "completed", "known", None);
    assert_eq!(closed["result"], json!({"ok": true}));
    assert!(wait_for(REAP, || !alive(pid)), "the peer outlived owner close");
    device.finish(true);
}

// 5. Host EOF with a peer live: the Device runs its cleanup on the way out
// and the peer is gone when it has exited.
#[test]
fn host_eof_reaps_a_live_windows_stdio_peer() {
    let Session { device, pid, .. } = opened("normal");
    device.finish(true);
    assert!(wait_for(REAP, || !alive(pid)), "the peer outlived the device that started it");
}

// 6. The Device is killed with a peer live, so none of its cleanup runs. The
// peer was enrolled in its Job at start: the kernel reclaims it when the
// Device's last handle to the Job closes with the process.
#[test]
fn a_killed_device_does_not_orphan_its_windows_stdio_peer() {
    let Session { device, pid, .. } = opened("normal");
    assert!(alive(pid));
    device.kill();
    assert!(wait_for(REAP, || !alive(pid)), "the peer outlived a killed device");
}
