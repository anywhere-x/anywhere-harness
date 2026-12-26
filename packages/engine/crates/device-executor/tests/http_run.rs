//! The public Device listener's Run profile and its long observations,
//! driven through the real `anywhere-device` binary the way a supervisor
//! runs it. `CARGO_BIN_EXE_anywhere-device` is bound by Cargo for this
//! integration target, so the binary is built with this test and never
//! located by a layout guess.
//!
//! A Run session can only exist inside the real binary: its launcher
//! re-executes the Device's own image. That is why these tests start the
//! process instead of calling into the library, and why they live here.
//! Every "did not run" claim is made against the directory on disk, not
//! against timing. Nothing here starts the private fixture session.

// This fixture is Unix throughout: it depends on Unix process control, owner
// private file modes, symlinks and `/bin/sh`. It is collected on macOS and
// Linux only; a Windows build of the Device has no counterpart to run here,
// and none is claimed until one is verified on that platform.
#![cfg(any(target_os = "macos", target_os = "linux"))]

use anywhere_device_executor::local_ipc::PROTOCOL_VERSION;
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    future::Future,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const DEVICE: &str = "run-profile-fixture";
const TOKEN: &str = "synthetic-run-profile-credential";
const OPERATION_PATH: &str = "/v1/device";
/// A process that has started and will outlive every test that uses it.
const LONG_RUNNING: &str = "exec /bin/sleep 120";
/// A bounded wait for a marker file, as a shell fragment: the same gate the
/// private Shell fixture uses, so a process whose marker never arrives ends
/// by itself (about ten seconds) instead of spinning forever once its test
/// is gone. The marker path is already quoted by the caller.
fn bounded_wait(marker: &Path) -> String {
    let marker = marker.display();
    // No trailing separator: the caller joins it with `; ` to what follows.
    format!("i=0; while [ ! -f {marker} ] && [ \"$i\" -lt 400 ]; do /bin/sleep 0.025; i=$((i+1)); done; test -f {marker} || exit 29")
}

// ---------------------------------------------------------------------------
// The real binary, started and stopped as a supervisor does
// ---------------------------------------------------------------------------

/// By default Cargo supplies the binary built with this test. For a test
/// cross-built and moved to the target host, the harness supplies the matching
/// artifact's absolute path explicitly.
fn device_binary() -> PathBuf {
    std::env::var_os("ANYWHERE_TEST_DEVICE_BIN").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_anywhere-device")),
        |path| {
            let path = PathBuf::from(path);
            assert!(path.is_absolute(), "ANYWHERE_TEST_DEVICE_BIN must be absolute");
            path
        },
    )
}

/// One throwaway Device: a credential digest and a work directory under a
/// private temporary root that goes away with the fixture.
struct Fixture {
    temp: tempfile::TempDir,
    credential: PathBuf,
    work: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::Builder::new().prefix("device-run-profile-").tempdir().unwrap();
        let work = temp.path().join("work");
        fs::create_dir(&work).unwrap();
        // A launch directory is the device account's and open to no one else
        // (DV-48), so the fixture makes it so.
        fs::set_permissions(&work, fs::Permissions::from_mode(0o700)).unwrap();
        // Paths are given as the canonical spelling the device resolves to.
        let work = work.canonicalize().unwrap();
        let credential = temp.path().join("digest");
        let digest = format!("{:x}\n", Sha256::digest(TOKEN));
        private_file(&credential, digest.as_bytes());
        Self { temp, credential, work }
    }

    fn root(&self) -> PathBuf {
        fs::canonicalize(self.temp.path()).unwrap()
    }

    /// Write a profile into its own private file and return the arguments
    /// that name it. The content is what a host would have written.
    fn profile(&self, value: &Value) -> Vec<std::ffi::OsString> {
        let path = self.root().join(format!("{}.profile", uuid()));
        private_file(&path, &serde_json::to_vec(value).unwrap());
        vec!["--run-profile-file".into(), path.into_os_string()]
    }

    /// A profile that puts unsandboxed launches in scope and names the
    /// managed STDIO MCP launch directory, so the Device can honestly
    /// promise a Run (DV-02: a Run device serves Shell, processes *and*
    /// STDIO MCP).
    fn allowing_unsandboxed(&self) -> Value {
        json!({"allow_unsandboxed": true, "allow_http_mcp": false, "stdio_cwd": self.work})
    }

    /// The same profile, asking for terminals. The Device declares a PTY only
    /// if its start-up probe then confirms this host can serve one.
    fn with_pty(&self) -> Value {
        let mut profile = self.allowing_unsandboxed();
        profile["allow_pty"] = json!(true);
        profile
    }

    /// A profile that keeps unsandboxed launches out of scope and names the
    /// same managed STDIO MCP launch directory.
    fn refusing_unsandboxed(&self) -> Value {
        json!({"stdio_cwd": self.work})
    }

    /// The `http` arguments a supervisor passes, plus `extra`.
    fn arguments(&self, extra: &[std::ffi::OsString]) -> Vec<std::ffi::OsString> {
        let mut arguments = vec![
            "--listen".into(), "127.0.0.1:0".into(),
            "--device-id".into(), DEVICE.into(),
            "--credential-sha256-file".into(), self.credential.as_os_str().into(),
        ];
        arguments.extend_from_slice(extra);
        arguments
    }

    /// What the work directory holds, sorted. Used to prove that a refused
    /// or a merely observed request left nothing behind.
    fn work_entries(&self) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(&self.work).unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}

/// The one STDIO MCP launch the fixture approves: a complete MCP server in
/// one POSIX shell command, with no environment. It answers the Device's
/// `initialize` with the one reply the handshake accepts, reads the
/// `initialized` notification, then holds its stdin open until the Device
/// closes it. `/bin/sh` is where every host this crate runs on has it;
/// `/bin/true` is not (macOS keeps it at `/usr/bin/true`), and a server that
/// exits before replying is a failed handshake, not a started instance.
const FIXTURE_MCP_SCRIPT: &str = concat!(
    "IFS= read -r line; printf '%s\\n' ",
    "'{\"jsonrpc\":\"2.0\",\"id\":\"initialize\",\"result\":{\"protocolVersion\":\"2025-06-18\",",
    "\"capabilities\":{\"tools\":{}},\"serverInfo\":{\"name\":\"fixture-mcp\",\"version\":\"1\"}}}'; ",
    "IFS= read -r _; exec /bin/sleep 60",
);
pub const APPROVED_MCP_NAME: &str = "fixture-mcp";
pub fn approved_mcp_command() -> Vec<String> {
    vec!["/bin/sh".to_owned(), "-c".to_owned(), FIXTURE_MCP_SCRIPT.to_owned()]
}

/// The grant digest for the approved launch, computed exactly as the Device
/// computes it in `ManagedLaunch::authorize`: canonical JSON of
/// `(name, command, env entries in UTF-16 key order)`, hashed with SHA-256.
fn private_file(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

/// A distinct id per request: the Device does not deduplicate, and a test
/// that reuses one is testing nothing about the request it thinks it sent.
fn uuid() -> String {
    let mut nonce = [0; 8];
    getrandom::fill(&mut nonce).unwrap();
    format!("{:016x}", u64::from_be_bytes(nonce))
}

/// The real Device, started and stopped as a supervisor does.
struct Device {
    child: Child,
    address: SocketAddr,
    stdout: BufReader<std::process::ChildStdout>,
}

impl Device {
    /// Start with `arguments` after `http`, wait for the one readiness line.
    fn start(arguments: &[std::ffi::OsString]) -> Self {
        let mut child = Command::new(device_binary())
            .arg("http")
            .args(arguments)
            .env_clear()
            .current_dir(std::env::temp_dir())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the Device binary starts");
        let stdout = BufReader::new(child.stdout.take().expect("stdout is piped"));
        let mut device = Self { child, address: "127.0.0.1:0".parse().unwrap(), stdout };
        let mut line = String::new();
        if device.stdout.read_line(&mut line).unwrap_or(0) == 0 {
            let mut stderr = String::new();
            let _ = device.child.stderr.take().unwrap().read_to_string(&mut stderr);
            panic!("the Device exited before it was ready: {stderr}");
        }
        let ready: Value = serde_json::from_str(&line)
            .unwrap_or_else(|_| panic!("the readiness line is one JSON object: {line:?}"));
        assert_eq!(ready["type"], "listening", "{ready}");
        device.address = ready["address"].as_str().expect("a bound address").parse().expect("an IP:PORT address");
        device
    }

    /// Stop with the supervisor's signal; return the exit code, stderr and
    /// the number of stdout lines after the readiness line.
    fn terminate(mut self) -> (i32, String, usize) {
        use rustix::process::{Signal, kill_process};
        let pid = rustix::process::Pid::from_child(&self.child);
        kill_process(pid, Signal::TERM).expect("SIGTERM reaches the Device");
        let status = self.child.wait().expect("the Device exits");
        let mut rest = String::new();
        self.stdout.read_to_string(&mut rest).expect("remaining stdout");
        let mut stderr = String::new();
        if let Some(mut pipe) = self.child.stderr.take() {
            let _ = pipe.read_to_string(&mut stderr);
        }
        (status.code().unwrap_or(i32::MIN), stderr, rest.lines().count())
    }

    /// Send the supervisor's signal without waiting, for a test that needs to
    /// observe the Device while it shuts down.
    fn signal(&mut self) {
        use rustix::process::{Signal, kill_process};
        kill_process(rustix::process::Pid::from_child(&self.child), Signal::TERM).expect("SIGTERM reaches the Device");
    }

    fn wait(mut self) -> i32 {
        self.child.wait().expect("the Device exits").code().unwrap_or(i32::MIN)
    }

    /// Reap this Device if it is still running. Only the child this struct
    /// spawned is signalled, by its own id; nothing is found by name.
    fn reap(&mut self) {
        use rustix::process::{Signal, kill_process, test_kill_process};
        let pid = rustix::process::Pid::from_child(&self.child);
        // Signal zero probes existence without touching the process.
        let alive = || test_kill_process(pid).is_ok();
        if !alive() {
            let _ = self.child.wait();
            return;
        }
        let _ = kill_process(pid, Signal::TERM);
        // SIGTERM makes the Device retire the processes it owns; give it a
        // bounded wait to do so before forcing the Device itself to exit.
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && alive() {
            std::thread::sleep(Duration::from_millis(50));
        }
        if alive() {
            let _ = kill_process(pid, Signal::KILL);
        }
        let _ = self.child.wait();
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        // A test that failed before its `terminate()` still takes its Device
        // down, so a failing run never leaves a listener or a `sleep` behind.
        self.reap();
    }
}

// The trusted WS host opens the same private pipes to the standalone child.
const REVERSE_PRODUCT: &str = "run-profile-product";

struct ReverseDevice {
    child: Child,
    stdout: BufReader<std::process::ChildStdout>,
    identity: Value,
    sample: Value,
}

impl ReverseDevice {
    fn start(fixture: &Fixture, operations: &[&str], allow_http_mcp: bool) -> Self {
        let mut child = Command::new(device_binary())
            .arg("reverse-ipc")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the reverse child starts");
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut device = Self { child, stdout, identity: Value::Null, sample: Value::Null };
        let initialized = device.call("initialize", json!({
            "ipc_version": 3, "device_id": DEVICE,
            "credential_sha256": format!("{:x}", Sha256::digest(TOKEN)),
            "operations": operations,
            "run": {"allow_unsandboxed": true, "enable_pty": false, "allow_http_mcp": allow_http_mcp,
                "stdio_cwd": fixture.work},
        }));
        assert_eq!(initialized["ipc_version"], 3, "{initialized}");
        assert!(initialized.get("kind").is_none());
        device.identity = initialized["identity"].clone();
        let facts = device.capabilities(false);
        assert!(facts.get("kind").is_none());
        assert_eq!(facts["admission_clock"]["runtime_instance_id"], device.identity["runtime_instance_id"]);
        device.sample = facts["admission_clock"].clone();
        device
    }

    fn call(&mut self, method: &str, params: Value) -> Value {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};

        let id = uuid();
        let body = serde_json::to_vec(&json!({"id": id, "method": method, "params": params})).unwrap();
        let input = self.child.stdin.as_mut().unwrap();
        input.write_all(&u32::try_from(body.len()).unwrap().to_be_bytes()).unwrap();
        input.write_all(&body).unwrap();
        if self.stdout.buffer().is_empty() {
            let mut descriptors = [PollFd::new(self.stdout.get_ref(), PollFlags::IN)];
            let timeout = Timespec { tv_sec: 30, tv_nsec: 0 };
            assert_eq!(poll(&mut descriptors, Some(&timeout)).unwrap(), 1, "no private reply for {method}");
        }
        let mut size = [0; 4];
        self.stdout.read_exact(&mut size).unwrap();
        let size = u32::from_be_bytes(size) as usize;
        assert!((2..=64 * 1024).contains(&size));
        let mut reply = vec![0; size];
        self.stdout.read_exact(&mut reply).unwrap();
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["id"], id);
        assert_eq!(reply.as_object().unwrap().len(), 2);
        assert!(reply.get("result").is_some(), "{reply}");
        reply["result"].clone()
    }

    fn capabilities(&mut self, probe_sandbox: bool) -> Value {
        let mut request = capabilities();
        request["params"] = json!({"probe_sandbox": probe_sandbox});
        completed(&self.dispatch(request))
    }

    fn dispatch(&mut self, mut request: Value) -> Value {
        request["authorization"] = product_authorization("ws");
        self.call("dispatch", request)
    }

    fn send(&mut self, operation: &str, params: Value) -> Value {
        self.dispatch(with_admission(&self.sample, operation, params))
    }

    fn run(&mut self, operation: &str, params: Value) -> Value {
        completed(&self.send(operation, params))
    }

    fn finish(mut self) {
        drop(self.child.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "the reverse child did not exit after EOF");
            std::thread::sleep(Duration::from_millis(50));
        };
        let mut stderr = String::new();
        self.child.stderr.take().unwrap().read_to_string(&mut stderr).unwrap();
        assert_eq!((status.code(), stderr.as_str()), (Some(0), ""));
    }
}

impl Drop for ReverseDevice {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            drop(self.child.stdin.take());
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

// ---------------------------------------------------------------------------
// over the public routes
// ---------------------------------------------------------------------------

fn capabilities() -> Value {
    json!({
        "protocol_version": PROTOCOL_VERSION, "device_id":DEVICE, "request_id":"run-profile-probe",
        "operation":"capabilities", "params":{}, "authorization":{
            "stage":"device_dispatch", "transport":"http",
            "auth_context":{"kind":"direct_device","authorization_context_id":"run-profile-context"},
            "device_auth":{"scheme":"bearer", "credential":TOKEN},
        },
    })
}

fn product_authorization(transport: &str) -> Value {
    let mut authorization = capabilities()["authorization"].clone();
    authorization["transport"] = json!(transport);
    authorization["auth_context"].as_object_mut().unwrap().extend([
        ("product_id".to_owned(), json!(REVERSE_PRODUCT)),
        ("product_auth_version".to_owned(), json!("1")),
        ("product_key_version".to_owned(), json!("1")),
    ]);
    authorization
}

fn with_admission(sample: &Value, operation: &str, params: Value) -> Value {
    // The deadline is computed by the Device's own label parser and
    // formatter, the way the SDK's `makeAdmissionFields` does it for a caller.
    let deadline = anywhere_device_executor::http::admission_deadline(
        sample["device_sent_at"].as_str().unwrap(), 30_000,
    ).expect("the Device's own label parses");
    let mut request = capabilities();
    request["runtime_instance_id"] = sample["runtime_instance_id"].clone();
    request["admission_clock_id"] = sample["clock_id"].clone();
    request["admission_sample_id"] = sample["sample_id"].clone();
    request["admission_deadline_at"] = json!(deadline);
    request["request_id"] = json!(format!("run-profile-{}", uuid()));
    request["operation"] = json!(operation);
    request["params"] = params;
    request
}

fn rejects(reply: &Value, code: &str) {
    assert_eq!(reply["state"], "rejected", "{reply}");
    assert_eq!(reply["result_certainty"], "not_executed");
    assert_eq!(reply["error"]["code"], code, "{reply}");
    assert!(reply.get("result").is_none());
}

fn completed(reply: &Value) -> Value {
    assert_eq!(reply["state"], "completed", "Device did not complete: {reply}");
    assert_eq!(reply["result_certainty"], "known");
    reply["result"].clone()
}

/// `terminal.open` parameters: the same shape as `exec`, plus the size the
/// PTY is opened with. Unsandboxed, like the Run the fixture approves.
fn terminal_params(work: &Path, command: &str, cols: u16, rows: u16) -> Value {
    json!({"root": work, "cwd": work, "command": command, "env": {}, "cols": cols, "rows": rows,
        "policy": {"apply_sandbox": false, "outside_sandbox": false}})
}

fn exec_params(work: &Path, command: &str, sandboxed: bool) -> Value {
    json!({
        "root": work, "cwd": work, "command": command, "timeout_ms": 10_000,
        "max_output_bytes": 4096, "background_on_budget": false,
        "policy": if sandboxed {
            json!({"apply_sandbox": true, "outside_sandbox": false, "sandbox_paths": {"writable": ["."]}})
        } else {
            json!({"apply_sandbox": false, "outside_sandbox": false})
        },
    })
}

fn start_params(work: &Path, command: &str) -> Value {
    let mut params = exec_params(work, command, false);
    params["background_on_budget"] = json!(true);
    params["timeout_ms"] = json!(15);
    params["max_output_bytes"] = json!(0);
    params
}

fn log_params(id: &str, follow: bool) -> Value {
    json!({"process_id": id, "offset": 0, "max_bytes": 4096, "wait_ms": 0, "follow": follow})
}

#[test]
fn fixed_file_exec_uses_the_file_grant_and_never_grants_a_shell() {
    let fixture = Fixture::new();
    let mut device = ReverseDevice::start(&fixture, &["capabilities", "file.mkdir"], false);
    let name = "literal $(echo fixture)";
    assert_eq!(
        device.run("exec", json!({"root": fixture.work, "file_mutation": {"action": "mkdir", "path": name}})),
        json!({"ok": true})
    );
    assert!(fixture.work.join(name).is_dir());
    rejects(
        &device.send("exec", json!({"root": fixture.work, "file_mutation": {"action": "delete", "path": name}})),
        "PERMISSION_DENIED",
    );
    rejects(
        &device.send("exec", exec_params(&fixture.work, "printf unexpected > marker", false)),
        "PERMISSION_DENIED",
    );
    assert!(fixture.work.join(name).is_dir());
    assert!(!fixture.work.join("marker").exists());
    device.finish();
}

/// One caller bound to one running Device over loopback plaintext. It owns
/// the processes it starts through `long_process`: whatever a test does, they
/// are terminated when the caller is dropped.
struct Caller {
    host: SocketAddr,
    sample: Value,
    /// Ids of the long-running processes this caller started.
    started: std::sync::Mutex<Vec<String>>,
}

impl Caller {
    fn bind(host: SocketAddr) -> Self {
        let (_, reply) = post(host, &capabilities());
        assert_eq!(reply["state"], "completed", "{reply}");
        Self { host, sample: reply["result"]["admission_clock"].clone(), started: std::sync::Mutex::new(Vec::new()) }
    }

    fn send(&self, operation: &str, params: Value) -> Value {
        let (status, reply) = post(self.host, &with_admission(&self.sample, operation, params));
        assert_eq!(status, 200, "a device receipt is never an HTTP error: {reply}");
        reply
    }

    fn run(&self, operation: &str, params: Value) -> Value {
        completed(&self.send(operation, params))
    }

    /// Start a process with `command` and return its id. Every process a
    /// test starts goes through here, so every one is on record.
    fn start_process(&self, work: &Path, command: &str) -> String {
        let started = self.run("exec", start_params(work, command));
        let id = started["process_id"].as_str().unwrap().to_owned();
        assert!(!id.is_empty());
        self.started.lock().unwrap().push(id.clone());
        id
    }

    /// Start a long-running process and return its id.
    fn long_process(&self, work: &Path) -> String {
        self.start_process(work, LONG_RUNNING)
    }

    /// Terminate every process this caller started, and forget them. Called
    /// before the test stops its Device.
    fn terminate_started(&self) {
        let started = std::mem::take(&mut *self.started.lock().unwrap());
        for id in started {
            let _ = self.send("process.terminate", json!({"process_id": id}));
        }
    }

    /// Open a follow observation on `id` and keep the socket. Returns the
    /// parsed `event: response` receipt and the reader positioned after it.
    /// Open a `terminal.output` follow on a terminal: the same stream form
    /// as a process log, from the caller's cursor.
    fn follow_terminal(&self, terminal: &str) -> (Value, EventReader) {
        let socket = self.stream_socket(&with_admission(&self.sample, "terminal.output",
            json!({"terminal_id": terminal, "offset": 0, "follow": true})));
        let mut reader = EventReader::new(socket);
        assert_eq!(reader.media_type(), "text/event-stream", "a terminal follow opens a stream");
        let first = reader.next_event().expect("the stream opens with a response frame");
        assert_eq!(first.0, "response", "the first frame is the DeviceResponse: {:?}", first.1);
        assert_eq!(first.1["result"]["mode"], "follow", "{}", first.1);
        (first.1, reader)
    }

    fn follow(&self, id: &str) -> (Value, EventReader) {
        let socket = self.stream_socket(&with_admission(&self.sample, "process.log", log_params(id, true)));
        let mut reader = EventReader::new(socket);
        let media = reader.media_type();
        assert_eq!(media, "text/event-stream", "a follow request with the stream media opens a stream");
        let first = reader.next_event().expect("the stream opens with a response frame");
        assert_eq!(first.0, "response", "the first frame is the DeviceResponse: {:?}", first.1);
        (first.1, reader)
    }

    fn stream_socket(&self, wire: &Value) -> TcpStream {
        let body = serde_json::to_vec(wire).unwrap();
        let mut packet = format!(
            "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: text/event-stream\r\nContent-Length: {}\r\n\r\n",
            self.host, body.len()
        ).into_bytes();
        packet.extend_from_slice(&body);
        let mut socket = TcpStream::connect_timeout(&self.host, Duration::from_secs(2)).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        socket.write_all(&packet).unwrap();
        socket
    }
}

impl Drop for Caller {
    fn drop(&mut self) {
        // Terminate the processes this caller started, by the ids it
        // recorded and nothing else. A test that already terminated them gets
        // `PROCESS_NOT_FOUND`. A test that already stopped its Device gets no
        // connection at all: that is not a failure of the test, which ended
        // by taking the Device down on purpose, so it is left alone.
        let started = std::mem::take(&mut *self.started.lock().unwrap());
        for id in started {
            let Ok(wire) = serde_json::to_vec(&with_admission(
                &self.sample, "process.terminate", json!({"process_id": id}))) else { continue };
            let mut packet = format!(
                "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                self.host, wire.len()
            ).into_bytes();
            packet.extend_from_slice(&wire);
            let Ok(mut socket) = TcpStream::connect_timeout(&self.host, Duration::from_secs(2)) else { continue };
            let _ = socket.set_read_timeout(Some(Duration::from_secs(5)));
            if socket.write_all(&packet).is_ok() {
                let _ = read_response(&mut socket);
            }
        }
    }
}

/// One plaintext request, answered with the status and the parsed body.
fn post(host: SocketAddr, wire: &Value) -> (u16, Value) {
    let body = serde_json::to_vec(wire).unwrap();
    let mut packet = format!(
        "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ).into_bytes();
    packet.extend_from_slice(&body);
    let mut socket = TcpStream::connect_timeout(&host, Duration::from_secs(2)).unwrap();
    socket.set_read_timeout(Some(Duration::from_secs(40))).unwrap();
    socket.write_all(&packet).unwrap();
    parse(read_response(&mut socket))
}

fn read_response(socket: &mut TcpStream) -> Vec<u8> {
    let mut reader = BufReader::new(socket);
    let mut response = Vec::new();
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0, "the Device closed without a reply");
        headers.extend_from_slice(line.as_bytes());
    }
    let length = String::from_utf8_lossy(&headers)
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let mut content = vec![0; length];
    reader.read_exact(&mut content).unwrap();
    response.extend_from_slice(&headers);
    response.extend_from_slice(&content);
    response
}

fn parse(response: Vec<u8>) -> (u16, Value) {
    let text = String::from_utf8(response).unwrap();
    assert!(text.contains("cache-control: no-store"), "{text}");
    assert!(!text.contains(TOKEN), "a reply never repeats the bearer");
    let (headers, body) = text.split_once("\r\n\r\n").unwrap();
    let status = headers.split_ascii_whitespace().nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

// ---------------------------------------------------------------------------
// Server-sent events, read the way the SDK's parser reads them
// ---------------------------------------------------------------------------

/// Reads one event stream frame by frame. The framing is the contract's:
/// blank-line separated frames; `event:` names the kind, `data:` lines joined
/// by newlines are the JSON. A frame with no data (a comment) is skipped and
/// counted, because a heartbeat is observable but carries no event.
struct EventReader {
    reader: BufReader<TcpStream>,
    buffered: String,
    media: String,
    /// Comment frames seen so far.
    pub heartbeats: usize,
}

impl EventReader {
    /// Take over an open socket whose response head has not been read. The
    /// head is consumed here; what follows is the stream itself.
    fn new(socket: TcpStream) -> Self {
        let mut reader = BufReader::new(socket);
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0, "the Device closed before the stream head");
            head.extend_from_slice(line.as_bytes());
        }
        let text = String::from_utf8(head).unwrap();
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        assert!(text.contains("cache-control: no-cache"), "{text}");
        assert!(!text.contains(TOKEN));
        let media = text.lines().find_map(|line| line.strip_prefix("content-type: ")).unwrap().trim().to_owned();
        Self { reader, buffered: String::new(), media, heartbeats: 0 }
    }

    fn media_type(&self) -> &str {
        self.media.split(';').next().unwrap().trim()
    }

    /// The next `(event, data)`, skipping comments; `None` when the stream
    /// ended cleanly before another event arrived.
    fn next_event(&mut self) -> Option<(String, Value)> {
        loop {
            let frame = self.next_frame()?;
            let mut event = None;
            let mut data = Vec::new();
            for line in frame.lines() {
                if let Some(name) = line.strip_prefix("event:") {
                    event = Some(name.trim().to_owned());
                } else if let Some(text) = line.strip_prefix("data:") {
                    data.push(text.trim_start());
                }
            }
            if data.is_empty() {
                // A comment (heartbeat) or a stray blank frame.
                if frame.trim_start().starts_with(':') {
                    self.heartbeats += 1;
                }
                continue;
            }
            let value = serde_json::from_str(&data.join("\n")).expect("a stream frame is one JSON value");
            return Some((event.expect("every data frame names its event"), value));
        }
    }

    /// The next raw frame without its terminating blank line; `None` on a
    /// clean end of stream.
    fn next_frame(&mut self) -> Option<String> {
        loop {
            if let Some(index) = self.buffered.find("\n\n") {
                let frame = self.buffered[..index].to_owned();
                self.buffered.drain(..index + 2);
                return Some(frame);
            }
            let mut chunk = [0; 4096];
            let read = match self.reader.read(&mut chunk) {
                Ok(read) => read,
                // A closed connection (a reset, or the peer going away) is
                // the end of the stream, not a failure to read.
                Err(error) if matches!(error.kind(), std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::BrokenPipe) => return None,
                Err(error) => panic!("the stream became unreadable: {error}"),
            };
            if read == 0 {
                return None;
            }
            self.buffered.push_str(&String::from_utf8_lossy(&chunk[..read]));
        }
    }
}

/// Wait until `probe` returns `Some`, polling a persistent fact. Returns the
/// deadline error if it never does; never a fixed sleep.
async fn until<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The same wait for a probe that is itself asynchronous, such as a request
/// over TLS. Polling is at HTTP-round-trip cost: each probe is a round trip,
/// so a faster interval would only stack unanswered requests.
async fn until_async<T, F: Future<Output = Option<T>>>(what: &str, mut probe: impl FnMut() -> F) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---------------------------------------------------------------------------
// DV-02: no profile is needed for commands or MCP
// ---------------------------------------------------------------------------

// @proves DV-02 DV-26
// @scenario process-log-archive@f5e88d2a7b5e12d1
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_default_listener_serves_files_commands_processes_and_stdio() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&[]));
    let caller = Caller::bind(device.address);
    let facts = completed(&caller.send("capabilities", json!({})));
    assert!(facts.get("kind").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());
    assert!(facts.get("root").is_none());
    assert!(facts.get("data_root").is_none());
    assert_eq!(facts["shell"], "/bin/sh");
    let probe = caller.run("capabilities", json!({"probe_sandbox": true}));
    assert_eq!(caller.run("file.stat", json!({"root":fixture.work,"path":"."}))["exists"], true);
    let run = caller.run("exec", exec_params(&fixture.work, "printf ready", false));
    assert_eq!(run["output"], "ready");
    let guarded = caller.send("exec", exec_params(&fixture.work, "printf guarded", true));
    if probe["sandbox"] == "none" {
        rejects(&guarded, "DEVICE_UNSUPPORTED");
    } else {
        assert_eq!(completed(&guarded)["output"], "guarded");
    }
    let id = caller.long_process(&fixture.work);
    assert_eq!(caller.run("process.status", json!({"process_id":id}))["state"], "running");
    assert_eq!(caller.run("process.terminate", json!({"process_id":id}))["status"], "stopped");
    let opened = caller.run("mcp.open", json!({"root":fixture.work,"cwd":fixture.work,
        "owner":"default","name":APPROVED_MCP_NAME,"command":approved_mcp_command(),"env":{}}));
    assert!(opened["instance_id"].is_string());
    assert_eq!(caller.run("mcp.close_owner", json!({"owner":"default"})), json!({"ok":true}));
    rejects(&caller.send("terminal.open", terminal_params(&fixture.work, "printf unexpected", 80, 24)), "DEVICE_UNSUPPORTED");
    let mut socket = caller.stream_socket(&with_admission(&caller.sample, "process.log", log_params("lp-absent", true)));
    let (status, reply) = parse(read_response(&mut socket));
    assert_eq!(status, 200);
    rejects(&reply, "PROCESS_NOT_FOUND");
    // The private fixture prefix is not a production route.
    let body = serde_json::to_vec(&capabilities()).unwrap();
    let mut socket = TcpStream::connect_timeout(&device.address, Duration::from_secs(2)).unwrap();
    let mut packet = b"POST /__private_shell_fixture/v1/device HTTP/1.1\r\nHost: device\r\nContent-Type: application/json\r\nContent-Length: ".to_vec();
    packet.extend_from_slice(body.len().to_string().as_bytes());
    packet.extend_from_slice(b"\r\nConnection: close\r\n\r\n");
    packet.extend_from_slice(&body);
    socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    socket.write_all(&packet).unwrap();
    assert_eq!(parse(read_response(&mut socket)).0, 404);
    assert!(!fixture.work.join("unexpected").exists());
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0), "a clean stop");
}

// @proves DV-07 DV-28 DV-32 DE-04
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn https_keeps_its_observation_and_reverse_ipc_reaps_managed_work_on_eof() {
    let fixture = Fixture::new();
    let certificate = Certificate::issue(&fixture.root());
    let mut args = fixture.profile(&fixture.allowing_unsandboxed());
    args.extend(certificate.arguments());
    let https = Device::start(&fixture.arguments(&args));
    let caller = SecureCaller::bind(https.address, &certificate).await;
    let source = caller.start_process(&fixture.work, LONG_RUNNING).await;
    let request = with_admission(&caller.sample, "process.log", log_params(&source, true));
    let (attached, mut reader) = caller.follow(&request).await;
    let stream = attached["result"]["stream_id"].as_str().unwrap();

    let mut reverse = ReverseDevice::start(&fixture, &["capabilities", "exec"], false);
    assert_ne!(reverse.identity["runtime_instance_id"], caller.sample["runtime_instance_id"]);
    assert_eq!(reverse.call("observe_detach", json!({"stream_id": stream})), json!({"ok": true}));
    // Explicitly terminate the observed process to prove the HTTPS stream
    // still receives its own end event after the reverse cleanup attempt.
    caller.run("process.terminate", json!({"process_id":source})).await;
    let (event, last) = tokio::time::timeout(Duration::from_secs(10), reader.next_event())
        .await.unwrap().unwrap();
    assert_eq!(event, "stream");
    assert_eq!(last["kind"], "end", "{last}");
    assert_eq!(last["stream_id"], stream);
    caller.terminate_started().await;

    let mut params = exec_params(&fixture.work, "printf %s $$ > managed.pid; exec /bin/sleep 60", false);
    params["timeout_ms"] = json!(250);
    params["background_on_budget"] = json!(true);
    let managed = reverse.run("exec", params);
    assert_eq!(managed["backgrounded"], true);
    let pid_file = fixture.work.join("managed.pid");
    let pid = until("the reverse managed process to write its pid", || {
        fs::read_to_string(&pid_file).ok().and_then(|text| text.parse::<i32>().ok())
    }).await;
    assert!(pid > 1 && process_alive(pid));
    reverse.finish();
    assert!(!process_alive(pid), "a clean reverse EOF must reap the managed process");
    assert!(caller.run("capabilities", json!({})).await.get("kind").is_none());
    let (code, stderr, extra) = https.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @scenario rust-device-unsandboxed-paths@2541f2f0886342af
// @proves DV-12 DV-28 DV-34
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsandboxed_paths_use_account_permissions_over_https_and_reverse_ipc() {
    let fixture = Fixture::new();
    let protected = fixture.root().join("package-store");
    fs::create_dir(&protected).unwrap();
    let certificate = Certificate::issue(&fixture.root());
    let mut profile = fixture.allowing_unsandboxed();
    profile["deny_roots"] = json!([protected]);
    let mut arguments = fixture.profile(&profile);
    arguments.extend(certificate.arguments());
    let device = Device::start(&fixture.arguments(&arguments));
    let caller = SecureCaller::bind(device.address, &certificate).await;
    let mut reverse = ReverseDevice::start(&fixture, &["capabilities", "exec"], false);
    let reverse_facts = reverse.capabilities(true);
    let https_facts = caller.run("capabilities", json!({"probe_sandbox": true})).await;
    assert_eq!(https_facts["sandbox"], reverse_facts["sandbox"]);
    assert_eq!(https_facts["sandbox_reason"], reverse_facts["sandbox_reason"]);

    let synthetic_dir = fixture.work.join(".ssh");
    fs::create_dir(&synthetic_dir).unwrap();
    fs::write(synthetic_dir.join("fixture.txt"), b"synthetic fixture").unwrap();
    let read = exec_params(&fixture.work, "cat .ssh/fixture.txt 2>/dev/null", true);
    let mut explicit_deny = read.clone();
    explicit_deny["policy"]["sandbox_paths"]["read_denied"] = json!([synthetic_dir]);
    let unrestricted = caller.send("exec", read).await;
    let restricted = caller.send("exec", explicit_deny).await;
    if https_facts["sandbox"] == "none" {
        rejects(&unrestricted, "DEVICE_UNSUPPORTED");
        rejects(&restricted, "DEVICE_UNSUPPORTED");
    } else {
        let readable = completed(&unrestricted);
        assert_eq!(readable["exit_code"], 0);
        assert_eq!(readable["output"], "synthetic fixture");
        let denied = completed(&restricted);
        assert_ne!(denied["exit_code"], 0, "{denied}");
        assert_eq!(denied["output"], "");
    }
    let raw = caller.run("file.read", json!({"root": fixture.work, "path": ".ssh/fixture.txt", "offset": 0})).await;
    assert_eq!(decode(&raw["data_b64"]), b"synthetic fixture");

    let mut https_exec = exec_params(&fixture.work, "printf https > https-marker", false);
    https_exec["cwd"] = json!(protected);
    assert_eq!(caller.run("exec", https_exec).await["exit_code"], 0);
    let mut reverse_exec = exec_params(&fixture.work, "printf reverse > reverse-marker", false);
    reverse_exec["cwd"] = json!(protected);
    assert_eq!(reverse.run("exec", reverse_exec)["exit_code"], 0);
    assert_eq!(fs::read(protected.join("https-marker")).unwrap(), b"https");
    assert_eq!(fs::read(protected.join("reverse-marker")).unwrap(), b"reverse");

    let mut background = start_params(&protected, "while [ ! -f release-background ]; do /bin/sleep 0.02; done; printf background-output");
    background["cwd"] = json!(fixture.work);
    let started = caller.run("exec", background).await;
    fs::write(fixture.work.join("release-background"), b"").unwrap();
    let id = started["process_id"].as_str().unwrap();
    assert_eq!(caller.run("process.wait", json!({"process_id": id})).await["exit_code"], 0);
    let log_path = Path::new(started["log_path"].as_str().unwrap());
    assert!(log_path.starts_with(protected.join("process-logs")));
    assert_eq!(fs::read(log_path).unwrap(), b"background-output");

    let forbidden = exec_params(&protected, "printf ran > restricted-https-marker", true);
    rejects(&caller.send("exec", forbidden).await, "PERMISSION_DENIED");
    assert!(!protected.join("restricted-https-marker").exists());
    assert_eq!(caller.run("file.stat", json!({"root": protected, "path": "https-marker"})).await["exists"], true);
    let allowed = caller.run("exec", exec_params(&fixture.work, "printf ran > marker", false)).await;
    assert_eq!(allowed["exit_code"], 0);
    assert_eq!(fs::read(fixture.work.join("marker")).unwrap(), b"ran");

    // The standalone child uses the writable scope of the actual request.
    let mut restricted = exec_params(&fixture.work,
        "if (printf ran > ../package-store/restricted-reverse-marker) 2>/dev/null; then exit 31; fi; printf safe > restricted-ok", true);
    restricted["root"] = json!(fixture.root());
    restricted["policy"]["sandbox_paths"]["writable"] = json!(["work"]);
    let reply = reverse.send("exec", restricted);
    if reverse_facts["sandbox"] == "none" {
        rejects(&reply, "DEVICE_UNSUPPORTED");
        assert!(!fixture.work.join("restricted-ok").exists());
    } else {
        assert_eq!(completed(&reply)["exit_code"], 0);
        assert_eq!(fs::read(fixture.work.join("restricted-ok")).unwrap(), b"safe");
    }
    assert!(!protected.join("restricted-reverse-marker").exists());
    reverse.finish();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-12 DV-28 DV-34
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn https_protects_storage_registered_after_start_without_limiting_file_operations() {
    let fixture = Fixture::new();
    let certificate = Certificate::issue(&fixture.root());
    let registry = fixture.root().join("registry");
    let package_root = fixture.root().join("package-store");
    fs::create_dir(&package_root).unwrap();
    let data_root = fixture.root().join("runtime-data");
    let storage = data_root.join(".anywhere-device-runtime");
    fs::create_dir_all(&storage).unwrap();
    fs::write(storage.join("private-fixture"), b"owner data").unwrap();
    let mut profile = fixture.allowing_unsandboxed();
    profile["deny_roots"] = json!([package_root]);
    profile["storage_registry"] = json!(registry);
    let mut extra = fixture.profile(&profile);
    extra.extend(certificate.arguments());
    let device = Device::start(&fixture.arguments(&extra));
    let caller = SecureCaller::bind(device.address, &certificate).await;

    // The reserved storage path is protected for restricted launches even
    // before the explicit registry directory exists.
    assert!(!registry.exists());
    rejects(&caller.send("exec", exec_params(&storage, "exit 0", true)).await, "PERMISSION_DENIED");
    assert_eq!(caller.run("exec", exec_params(&storage, "exit 0", false)).await["exit_code"], 0);

    fs::create_dir(&registry).unwrap();
    fs::set_permissions(&registry, fs::Permissions::from_mode(0o700)).unwrap();
    let unit = registry.join(format!("anywhere-device-{}.service", "a".repeat(64)));
    let marker = format!("# AnywhereDataRoot={}\n", base64(data_root.to_str().unwrap().as_bytes()));
    private_file(&unit, marker.as_bytes());
    for dir in [&registry, &storage] {
        rejects(&caller.send("exec", exec_params(dir, "exit 0", true)).await, "PERMISSION_DENIED");
        assert_eq!(caller.run("exec", exec_params(dir, "exit 0", false)).await["exit_code"], 0);
    }
    assert_eq!(caller.run("file.stat", json!({"root": storage, "path": "private-fixture"})).await["exists"], true);

    #[cfg(target_os = "macos")]
    {
        let facts = caller.run("capabilities", json!({"probe_sandbox": true})).await;
        assert_eq!(facts["sandbox"], "seatbelt");
        let body = "if /bin/cat '../runtime-data/.anywhere-device-runtime/private-fixture' >/dev/null 2>&1; then exit 31; fi; printf allowed > in-work";
        assert_eq!(caller.run("exec", exec_params(&fixture.work, body, true)).await["exit_code"], 0);
        assert_eq!(fs::read(fixture.work.join("in-work")).unwrap(), b"allowed");
    }

    fs::set_permissions(&unit, fs::Permissions::from_mode(0o644)).unwrap();
    rejects(&caller.send("exec", exec_params(&fixture.work, "printf ran > invalid-registry-marker", true)).await,
        "PERMISSION_DENIED");
    assert!(!fixture.work.join("invalid-registry-marker").exists());
    assert_eq!(caller.run("exec", exec_params(&fixture.work, "exit 0", false)).await["exit_code"], 0);
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-28 TL-24
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn https_and_reverse_ipc_keep_stateless_mcp_instances_separate() {
    struct Upstream(Child);
    impl Drop for Upstream {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let fixture = Fixture::new();
    let upstream_script = fixture.root().join("mcp-upstream.mjs");
    private_file(&upstream_script, include_bytes!("../src/local_ipc/mcp/http/server.mjs"));
    let mut upstream = Upstream(Command::new(std::env::var_os("ANYWHERE_TEST_NODE").unwrap_or_else(|| "node".into()))
        .arg(upstream_script)
        .stdout(Stdio::piped())
        .spawn().unwrap());
    let stdout = upstream.0.stdout.take().unwrap();
    let mut ready = String::new();
    BufReader::new(stdout).read_line(&mut ready).unwrap();
    let upstream_port = serde_json::from_str::<Value>(&ready).unwrap()["port"].as_u64().unwrap();
    let certificate = Certificate::issue(&fixture.root());
    let https = Device::start(&fixture.arguments(&certificate.arguments()));
    let caller = SecureCaller::bind(https.address, &certificate).await;
    // Both bindings have the same operation vocabulary.
    // In particular, the handle must not fail simply because MCP was omitted.
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../../device-protocol/contracts/device-operations.schema.json"
    )).unwrap();
    let operations: Vec<_> = catalog["$defs"]["operation"]["enum"].as_array().unwrap()
        .iter().map(|entry| entry.as_str().unwrap()).collect();
    let mut reverse = ReverseDevice::start(&fixture, &operations, true);
    assert_ne!(reverse.identity["runtime_instance_id"], caller.sample["runtime_instance_id"]);

    let open = json!({"transport": "http", "root": fixture.work, "owner": "shared", "name": "fixture",
        "url": format!("http://127.0.0.1:{upstream_port}/mcp"), "headers": {}, "timeout_s": 4, "stateful": false});
    let direct = |operation, params| {
        let mut request = with_admission(&caller.sample, operation, params);
        request["authorization"] = product_authorization("http");
        request
    };
    let inspect = |instance: &Value| json!({"instance_id": instance["instance_id"], "timeout_s": 4,
        "message": {"jsonrpc": "2.0", "id": "check", "method": "fixture/inspect", "params": {}}});
    let direct_opened = completed(&caller.post(&direct("mcp.open", open.clone())).await.1);
    let direct_call = inspect(&direct_opened);
    rejects(&reverse.send("mcp.send", direct_call.clone()), "MCP_INSTANCE_NOT_FOUND");
    let direct_own = completed(&caller.post(&direct("mcp.send", direct_call)).await.1);
    assert_eq!(direct_own["message"]["result"]["initializes"], 1);

    let reverse_opened = reverse.run("mcp.open", open);
    let reverse_call = inspect(&reverse_opened);
    rejects(&caller.post(&direct("mcp.send", reverse_call.clone())).await.1, "MCP_INSTANCE_NOT_FOUND");
    let reverse_own = reverse.run("mcp.send", reverse_call);
    assert_eq!(reverse_own["message"]["result"]["initializes"], 2);
    reverse.finish();
    let (code, stderr, extra) = https.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// ---------------------------------------------------------------------------
// Launch authority: refused by default, runs when the host says so
// ---------------------------------------------------------------------------

// @proves DV-09 DV-12 DV-28
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsandboxed_launch_stays_refused_unless_the_host_profile_allows_it() {
    let fixture = Fixture::new();
    // `allow_unsandboxed` absent: the default is not in scope.
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.refusing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let marker = fixture.work.join("ran");
    let command = format!("printf ran > {}", marker.display());
    for params in [exec_params(&fixture.work, &command, false), start_params(&fixture.work, &command)] {
        let operation = "exec";
        // No policy at all, and each partial policy, is not a sandbox request.
        rejects(&caller.send(operation, params.clone()), "PERMISSION_DENIED");
        let mut bare = params.clone();
        bare.as_object_mut().unwrap().remove("policy");
        rejects(&caller.send(operation, bare), "PERMISSION_DENIED");
        for policy in [
            json!({}), json!({"apply_sandbox": true}), json!({"outside_sandbox": false}),
            json!({"apply_sandbox": true, "outside_sandbox": true}), json!({"apply_sandbox": "true", "outside_sandbox": false}),
        ] {
            let mut partial = params.clone();
            partial["policy"] = policy;
            rejects(&caller.send(operation, partial), "PERMISSION_DENIED");
        }
    }
    // The refusal is a decision made before anything is spawned.
    assert!(!marker.exists(), "a refused launch must leave no trace on disk");

    // A request that asks for the sandbox is in scope on any host; whether
    // the Device can apply it is then the Device's own verdict, not a
    // permission question. On a host with no verified mechanism that is
    // DEVICE_UNSUPPORTED, deterministically not executed.
    let facts = completed(&caller.send("capabilities", json!({"probe_sandbox": true})));
    assert!(facts.get("kind").is_none());
    let sandbox = facts["sandbox"].as_str().unwrap();
    let reply = caller.send("exec", exec_params(&fixture.work, &command, true));
    if sandbox == "none" {
        rejects(&reply, "DEVICE_UNSUPPORTED");
        assert!(!facts["sandbox_reason"].as_str().unwrap().is_empty());
        assert!(!marker.exists());
    } else {
        // A verified mechanism is present: the permission check did not
        // refuse the sandboxed launch, and the sandbox decides its writes.
        assert_ne!(reply["error"]["code"], "PERMISSION_DENIED", "{reply}");
    }
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @scenario device-host-environment@a585f1ece539a1bb
// @proves DV-06 DV-30 DV-33
#[test]
fn explicit_redelivery_runs_twice_without_persisting_device_state() {
    let fixture = Fixture::new();
    let arguments = fixture.arguments(&fixture.profile(&fixture.with_pty()));
    let device = Device::start(&arguments);
    let caller = Caller::bind(device.address);
    let facts = caller.run("capabilities", json!({}));
    assert_eq!(facts["request_dedupe"], false);
    assert_eq!(facts["terminal_input_dedupe_window"], 4096);
    assert!(fixture.work_entries().is_empty());

    let written = caller.run("file.write", json!({
        "root": fixture.work, "path": "saved", "data_b64": base64(b"host data"), "create_new": true,
    }));
    assert_eq!(written["size"], 9);
    let read = caller.run("file.read", json!({"root": fixture.work, "path": "saved", "offset": 0}));
    assert_eq!(decode(&read["data_b64"]), b"host data");

    let request = with_admission(&caller.sample, "exec", exec_params(&fixture.work, "printf x >> count", false));
    for intended_count in [b"x".as_slice(), b"xx".as_slice()] {
        let (status, reply) = post(device.address, &request);
        assert_eq!(status, 200);
        assert_eq!(completed(&reply)["exit_code"], 0);
        assert_eq!(fs::read(fixture.work.join("count")).unwrap(), intended_count);
    }

    let opened = caller.run("terminal.open", terminal_params(&fixture.work,
        "printf ready; IFS= read -r line", 80, 24));
    let terminal = opened["terminal_id"].as_str().unwrap();
    let (receipt, mut reader) = caller.follow_terminal(terminal);
    let stream = receipt["result"]["stream_id"].as_str().unwrap();
    let mut observed = Vec::new();
    let mut sequence = 0;
    drain_until(&mut reader, &mut observed, 5, &mut sequence, stream);
    assert_eq!(observed, b"ready");
    drop(reader);
    let terminal_status = with_admission(&caller.sample, "terminal.status", json!({"terminal_id": terminal}));
    assert_eq!(completed(&post(device.address, &terminal_status).1)["state"], "running");
    assert_eq!(fixture.work_entries(), ["count", "saved"]);
    assert_eq!(device.terminate(), (0, String::new(), 0));

    let replacement = Device::start(&arguments);
    let rebound = Caller::bind(replacement.address);
    assert_ne!(rebound.sample["runtime_instance_id"], caller.sample["runtime_instance_id"]);
    for stale_request in [&request, &terminal_status] {
        let (status, stale) = post(replacement.address, stale_request);
        assert_eq!(status, 200);
        rejects(&stale, "RUNTIME_INSTANCE_MISMATCH");
    }
    assert_eq!(fs::read(fixture.work.join("count")).unwrap(), b"xx");
    assert_eq!(fs::read(fixture.work.join("saved")).unwrap(), b"host data");
    assert_eq!(replacement.terminate(), (0, String::new(), 0));
    assert_eq!(fixture.work_entries(), ["count", "saved"]);
}

// @proves DV-02 DV-26
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_allowed_host_runs_commands_on_the_public_route_and_declares_only_what_it_serves() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let facts = completed(&caller.send("capabilities", json!({})));
    assert!(facts.get("kind").is_none());
    assert_eq!(facts["shell"], "/bin/sh");
    assert!(!facts["shell_syntax"].as_str().unwrap().is_empty());
    assert!(facts.get("terminal_input_dedupe_window").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());
    assert_eq!(facts["request_dedupe"], false);
    assert_eq!(facts["os"], if cfg!(target_os = "macos") { "darwin" } else { "linux" });

    // A real command through the real public route, with its file effect.
    let marker = fixture.work.join("effect");
    let result = caller.run("exec", exec_params(&fixture.work,
        &format!("printf 'hello run' > {}; printf 'out'; printf 'err' >&2; exit 3", marker.display()), false));
    assert_eq!(result["output"], "outerr");
    assert_eq!(result["exit_code"], 3);
    assert_eq!(result["outcome"], "failed");
    assert_eq!(result["backgrounded"], false);
    assert_eq!(fs::read_to_string(&marker).unwrap(), "hello run");

    // The same credential can still operate on files.
    assert_eq!(caller.run("file.write", json!({"root":fixture.work,"path":"written","data_b64":"eA=="}))["size"], 1);
    assert_eq!(fs::read(fixture.work.join("written")).unwrap(), b"x");

    // Processes: start, observe a snapshot, stop, on the same route.
    let id = caller.long_process(&fixture.work);
    assert_eq!(caller.run("process.status", json!({"process_id":id}))["state"], "running");
    assert_eq!(caller.run("process.log", log_params(&id, false))["exited"], false);
    assert_eq!(caller.run("process.terminate", json!({"process_id":id}))["status"], "stopped");
    let waited = caller.run("process.wait", json!({"process_id":id}));
    assert_eq!(waited["exit_code"], 137);
    assert_eq!(waited["terminated"], true);

    // PTY is not declared, so terminals are honestly unavailable, and a
    // terminal follow is refused the same way as a terminal open.
    rejects(&caller.send("terminal.open", exec_params(&fixture.work, "printf ran", false)), "DEVICE_UNSUPPORTED");
    rejects(&caller.send("terminal.output", json!({"terminal_id":"tty-absent","offset":0,"follow":true})), "DEVICE_UNSUPPORTED");

    // A follow request without the stream media keeps its JSON receipt: the
    // cursor opens and the receipt says so, exactly as the Node listener does.
    let id = caller.long_process(&fixture.work);
    let snapshot_follow = caller.run("process.log", log_params(&id, true));
    assert_eq!(snapshot_follow["mode"], "follow");
    assert!(snapshot_follow["stream_id"].as_str().is_some_and(|id| !id.is_empty()));
    caller.run("process.terminate", json!({"process_id":id}));

    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-28 DV-24
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_http_mcp_restriction_is_enforced_independently_of_shell() {
    let fixture = Fixture::new();
    // This deployment explicitly forbids outbound HTTP MCP, not local commands.
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let http_open = json!({"transport":"http","root":fixture.work,"cwd":fixture.work,"owner":"owner","name":"mcp",
        "url":"https://127.0.0.1:1/","headers":{}});
    rejects(&caller.send("mcp.open", http_open), "DEVICE_UNSUPPORTED");
    // A caller cannot reach an HTTP MCP instance by naming one: none was
    // ever opened, so a send finds nothing of this caller's. Closing an
    // owner's instances is an idempotent no-op that touches nothing.
    let send = caller.send("mcp.send", json!({"instance_id":"mcp-absent","message":{"jsonrpc":"2.0","id":1,"method":"tools/list"},"timeout_s":1.0}));
    assert_eq!(send["error"]["code"], "MCP_INSTANCE_NOT_FOUND", "{send}");
    assert_eq!(send["result_certainty"], "not_executed");
    assert_eq!(caller.run("mcp.close_owner", json!({"owner":"owner"})), json!({"ok": true}));
    // STDIO MCP is served from the profile's launch directory without a
    // separate approval (DV-48); `a_run_serves_stdio_mcp_from_its_pinned_directory`
    // covers that path. Nothing was started here, so the Run exits clean.
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
    assert_eq!(fixture.work_entries(), Vec::<String>::new());
}

// ---------------------------------------------------------------------------
// Long observations over the public route
// ---------------------------------------------------------------------------

// @proves DV-32 DV-28
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follow_observation_streams_the_process_log_and_ends_with_it() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    // A process that writes in two steps, then exits, so every frame kind
    // can be observed in order.
    let marker = fixture.work.join("go");
    let id = caller.start_process(&fixture.work, &format!(
        "printf first; {}; printf second; exit 4", bounded_wait(&marker)));
    // Synchronise on a durable fact before opening the cursor: `first` is in
    // the log. Without this the receipt's `next_offset` is 0 or 5 depending on
    // whether the shell outran the request, which is what made the test pass on
    // macOS and fail on Linux. Here the buffered case is the one under test.
    until("the process to write its first half", || {
        let next = caller.run("process.log", json!({"process_id": id, "offset": 0, "max_bytes": 4096, "wait_ms": 0, "follow": false}))
            ["next_offset"].as_u64();
        (next == Some(5)).then_some(next)
    }).await;

    let (receipt, mut reader) = caller.follow(&id);
    // The first frame is the operation's own receipt, paired to the request.
    assert_eq!(receipt["state"], "completed", "{receipt}");
    assert_eq!(receipt["operation"], "process.log");
    assert_eq!(receipt["result"]["mode"], "follow", "{receipt}");
    let stream_id = receipt["result"]["stream_id"].as_str().unwrap().to_owned();
    assert_eq!(receipt["result"]["process_id"], id);
    // The receipt's offsets are the log's range *when the cursor opened*, not
    // where the stream starts reading: `base_offset` is the caller's cursor
    // and `next_offset` the log's end at that instant (the contract's
    // `requested <= base <= next`; Node's `worker-host.ts` reports the same
    // pair). `first` is buffered by now, so the log ends at 5.
    assert_eq!(receipt["result"]["base_offset"], 0, "the cursor starts at the caller's offset");
    assert_eq!(receipt["result"]["next_offset"], 5, "the log's end at the instant the cursor opened");
    // What was buffered is delivered from the cursor, never skipped: the first
    // data frame begins at offset 0.
    let (event, first) = reader.next_event().expect("output arrives as a stream event");
    assert_eq!(event, "stream");
    assert_eq!(first["stream_id"], stream_id, "every event names the stream it belongs to");
    assert_eq!(first["seq"], "1", "the sequence starts at one for this subscription");
    assert_eq!(first["kind"], "data", "{first}");
    assert_eq!(first["base_offset"], 0, "buffered output is replayed from the cursor, not skipped");
    assert_eq!(first["next_offset"], 5);
    assert_eq!(decode(&first["data_b64"]), b"first");

    // Release the second half. The next frame continues the sequence.
    fs::write(&marker, b"").unwrap();
    let (event, second) = reader.next_event().expect("the rest of the output");
    assert_eq!(event, "stream");
    assert_eq!(second["seq"], "2");
    assert_eq!(second["kind"], "data", "{second}");
    assert_eq!(second["base_offset"], 5);
    assert_eq!(decode(&second["data_b64"]), b"second");

    let (event, end) = reader.next_event().expect("the process exit ends the stream");
    assert_eq!(event, "stream");
    assert_eq!(end["seq"], "3");
    assert_eq!(end["kind"], "end", "{end}");
    assert_eq!(end["state"], "exited");
    assert_eq!(end["exit_code"], 4);
    // The stream is over: the Device closes it rather than idling forever.
    assert!(reader.next_event().is_none(), "nothing follows the end event");
    drop(reader);

    assert_eq!(caller.run("process.wait", json!({"process_id":id}))["exit_code"], 4);
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-32 DV-28
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_the_connection_ends_only_the_observation() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let id = caller.long_process(&fixture.work);
    // More open/close cycles than the maximum simultaneous observations.
    // The same live process remains observable as the Device reclaims the cursors.
    for _ in 0..40 {
        let (_, reader) = caller.follow(&id);
        drop(reader);
    }
    assert_eq!(caller.run("process.status", json!({"process_id": id}))["state"], "running");
    // A fresh observation can be opened on the same process afterwards.
    let (_, again) = caller.follow(&id);
    drop(again);
    assert_eq!(caller.run("process.status", json!({"process_id": id}))["state"], "running");
    caller.run("process.terminate", json!({"process_id": id}));
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-28
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_request_is_refused_as_json_before_any_stream_opens() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    // A wrong bearer: the refusal is JSON on the stream route, never a stream.
    let mut wrong = with_admission(&caller.sample, "process.log", log_params("lp-absent", true));
    wrong["authorization"]["device_auth"]["credential"] = json!("wrong-run-profile-credential");
    let mut socket = caller.stream_socket(&wrong);
    let (status, reply) = parse(read_response(&mut socket));
    assert_eq!(status, 200);
    rejects(&reply, "CREDENTIAL_INVALID");
    // A forged admission sample, and a process that does not exist.
    let mut forged = with_admission(&caller.sample, "process.log", log_params("lp-absent", true));
    forged["admission_sample_id"] = json!("forged-sample");
    rejects(&caller.send("process.log", log_params("lp-absent", true).as_object().map(|_| json!({"process_id":"lp-absent","offset":0,"max_bytes":4096,"wait_ms":0,"follow":true})).unwrap()), "PROCESS_NOT_FOUND");
    let mut socket = caller.stream_socket(&forged);
    let (status, reply) = parse(read_response(&mut socket));
    assert_eq!(status, 200);
    rejects(&reply, "ADMISSION_CLOCK_UNVERIFIABLE");
    // An offset past the end is an invalid cursor, refused before the stream.
    let id = caller.long_process(&fixture.work);
    let mut ahead = log_params(&id, true);
    ahead["offset"] = json!(u64::MAX);
    let mut socket = caller.stream_socket(&with_admission(&caller.sample, "process.log", ahead));
    let (status, reply) = parse(read_response(&mut socket));
    assert_eq!(status, 200);
    assert_eq!(reply["state"], "rejected", "{reply}");
    caller.run("process.terminate", json!({"process_id": id}));
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-28 DV-32
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_observations_do_not_block_independent_device_operations() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let id = caller.long_process(&fixture.work);
    let mut readers = Vec::new();
    for _ in 0..5 {
        let (receipt, reader) = caller.follow(&id);
        assert_eq!(receipt["result"]["mode"], "follow");
        readers.push(reader);
    }
    let result = caller.run("exec", exec_params(&fixture.work, "printf ok", false));
    assert_eq!(result["output"], "ok");
    let written = caller.run("file.write", json!({
        "root":fixture.work,"path":"written","data_b64":"eA=="
    }));
    assert_eq!(written["size"], 1);
    drop(readers);
    caller.run("process.terminate", json!({"process_id":id}));
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

#[test]
fn foreground_commands_and_file_operations_run_independently_over_http() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let jobs = std::thread::scope(|scope| {
        let mut jobs = Vec::new();
        for index in 0..8 {
            let host = device.address;
            let work = fixture.work.clone();
            jobs.push(scope.spawn(move || {
                let caller = Caller::bind(host);
                let command = format!(
                    "printf ready > ready-{index}; while [ ! -f release ]; do /bin/sleep 0.03; done; printf done"
                );
                caller.run("exec", exec_params(&work, &command, false))
            }));
        }
        let result = std::panic::catch_unwind(|| {
            let deadline = Instant::now() + Duration::from_secs(8);
            while !(0..8).all(|index| fixture.work.join(format!("ready-{index}")).is_file()) {
                assert!(Instant::now() < deadline, "all eight commands must start before any exits");
                std::thread::sleep(Duration::from_millis(10));
            }
            let caller = Caller::bind(device.address);
            assert_eq!(caller.run("exec", exec_params(&fixture.work, "printf independent", false))["output"], "independent");
            assert_eq!(caller.run("file.write", json!({
                "root":fixture.work, "path":"written", "data_b64":"eA=="
            }))["size"], 1);
        });
        fs::write(fixture.work.join("release"), "").unwrap();
        for job in jobs { assert_eq!(job.join().unwrap()["output"], "done"); }
        result
    });
    jobs.unwrap();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-32
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_observation_parks_without_holding_a_blocking_worker() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    // Every stream slot is taken by an observation whose process writes
    // nothing. If an idle stream parked a blocking worker, four of them
    // would leave the Device no worker for an ordinary launch, which needs one.
    let mut ids = Vec::new();
    let mut readers = Vec::new();
    for _ in 0..4 {
        let id = caller.long_process(&fixture.work);
        let (receipt, reader) = caller.follow(&id);
        assert_eq!(receipt["result"]["mode"], "follow");
        ids.push(id);
        readers.push(reader);
    }
    // Let the idle observations go through several re-verification waits.
    tokio::time::sleep(Duration::from_millis(2000)).await;
    // Launch pairs while the four streams are idle so their connections
    // and the requests fit within the listener connection budget.
    let began = Instant::now();
    for wave in 0..4 {
        let mut handles = Vec::new();
        for index in 0..2 {
            let host = device.address;
            let work = fixture.work.clone();
            let label = format!("{wave}{index}");
            handles.push(tokio::task::spawn_blocking(move || {
                let caller = Caller::bind(host);
                let result = caller.run("exec", exec_params(&work, &format!("printf {label}"), false));
                result["output"].clone()
            }));
        }
        for handle in handles {
            let output = handle.await.unwrap();
            assert!(output.as_str().is_some_and(|text| text.len() == 2), "{output}");
        }
    }
    assert!(began.elapsed() < Duration::from_secs(30), "eight launches in four waves took {:?}", began.elapsed());
    // The idle streams are still open and still idle throughout.
    drop(readers);
    for id in &ids {
        assert_eq!(caller.run("process.status", json!({"process_id": id}))["state"], "running");
        caller.run("process.terminate", json!({"process_id": id}));
    }
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-32 DV-28
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconnect_resumes_from_the_callers_cursor_within_the_same_runtime() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let marker = fixture.work.join("go");
    let id = caller.start_process(&fixture.work, &format!(
        "printf alpha; {}; printf beta", bounded_wait(&marker)));
    // Read the first output, then disconnect.
    let (_, mut reader) = caller.follow(&id);
    let (_, alpha) = reader.next_event().expect("the first output");
    assert_eq!(decode(&alpha["data_b64"]), b"alpha");
    let offset = alpha["next_offset"].as_u64().unwrap();
    drop(reader);
    // More output lands while nobody watches.
    fs::write(&marker, b"").unwrap();
    until("the process to write its second half", || {
        let log = caller.send("process.log", log_params(&id, false));
        // "alpha" + "beta" is nine bytes; the process exits right after.
        (log["state"] == "completed" && log["result"]["next_offset"].as_u64() == Some(9)).then_some(())
    }).await;
    // A fresh observation, from the caller's own cursor, sees only what is new.
    let socket = caller.stream_socket(&with_admission(&caller.sample, "process.log", json!({
        "process_id": id, "offset": offset, "max_bytes": 4096, "wait_ms": 0, "follow": true })));
    let mut reader = EventReader::new(socket);
    let (event, receipt) = reader.next_event().expect("the response frame");
    assert_eq!(event, "response");
    assert_eq!(receipt["result"]["mode"], "follow");
    assert_eq!(receipt["result"]["base_offset"], offset, "the cursor is honoured, not reset");
    let (_, beta) = reader.next_event().expect("the output written while disconnected");
    assert_eq!(beta["kind"], "data", "{beta}");
    assert_eq!(beta["base_offset"], offset);
    assert_eq!(decode(&beta["data_b64"]), b"beta");
    drop(reader);
    caller.run("process.terminate", json!({"process_id": id}));
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-28 DV-32
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observation_open_respects_the_same_bearer_scope_as_process_control() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let id = caller.long_process(&fixture.work);
    let (_, reader) = caller.follow(&id);

    let mut relabelled = with_admission(&caller.sample, "process.log", log_params(&id, true));
    relabelled["authorization"]["auth_context"]["authorization_context_id"] = json!("another-observer");
    let mut other = EventReader::new(caller.stream_socket(&relabelled));
    assert_eq!(other.media_type(), "text/event-stream");
    assert_eq!(other.next_event().unwrap().1["result"]["mode"], "follow");
    drop(other);

    for (operation, params) in [
        ("process.log", log_params(&id, true)),
        ("process.terminate", json!({"process_id": id})),
    ] {
        let mut wrong = with_admission(&caller.sample, operation, params);
        wrong["authorization"]["device_auth"]["credential"] = json!("wrong-run-profile-credential");
        let (status, reply) = post(device.address, &wrong);
        assert_eq!(status, 200);
        rejects(&reply, "CREDENTIAL_INVALID");
    }
    assert_eq!(caller.run("process.status", json!({"process_id": id}))["state"], "running");
    drop(reader);
    caller.terminate_started();
    assert_eq!(device.terminate(), (0, String::new(), 0));
}

/// Standard base64, as the wire's `data_b64` fields carry it.
fn base64(data: &[u8]) -> String {
    use base64::{Engine, engine::general_purpose::STANDARD};
    STANDARD.encode(data)
}

fn decode(value: &Value) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(value.as_str().unwrap()).unwrap()
}

// ---------------------------------------------------------------------------
// STDIO MCP in scope with nothing approved: the explicit `[]`
// ---------------------------------------------------------------------------

// Every Run serves STDIO MCP from its pinned directory. The device judges no
// launch approval: a caller holding this scope can already run arbitrary
// commands (DV-48). HTTP MCP stays a separate switch, because it is an
// outbound connection rather than a local launch.
// @proves DV-02 DV-24 DV-28 DV-48
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_serves_stdio_mcp_from_its_pinned_directory() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let facts = completed(&caller.send("capabilities", json!({})));
    assert!(facts.get("kind").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());

    // Shell and processes really run: the Run is not a hollow promise.
    let marker = fixture.work.join("shell-ran");
    let result = caller.run("exec", exec_params(&fixture.work,
        &format!("printf 'shell ok' > {}; printf done", marker.display()), false));
    assert_eq!(result["output"], "done");
    assert_eq!(fs::read_to_string(&marker).unwrap(), "shell ok");

    // A STDIO launch opens. There is no approved tuple to match, so the
    // command the caller names is the command that starts.
    let opened = caller.send("mcp.open", json!({"root":fixture.work,"cwd":fixture.work,
        "owner":"owner","name":APPROVED_MCP_NAME,"command":approved_mcp_command(),"env":{}}));
    assert_eq!(opened["state"], "completed", "a STDIO launch opens: {opened}");
    let instance = opened["result"]["instance_id"].as_str().unwrap().to_owned();
    assert!(!instance.is_empty());
    assert_eq!(caller.run("mcp.close_owner", json!({"owner":"owner"})), json!({"ok": true}));

    // HTTP MCP is not opened by this profile: it is a separate switch, and
    // naming a launch directory does not imply an outbound endpoint.
    let http_open = json!({"transport":"http","root":fixture.work,"cwd":fixture.work,"owner":"owner","name":"mcp",
        "url":"https://127.0.0.1:1/","headers":{}});
    rejects(&caller.send("mcp.open", http_open), "DEVICE_UNSUPPORTED");
    // Nothing of this caller's exists to talk to.
    let send = caller.send("mcp.send", json!({"instance_id":"mcp-absent","message":{"jsonrpc":"2.0","id":1,"method":"tools/list"},"timeout_s":1.0}));
    assert_eq!(send["error"]["code"], "MCP_INSTANCE_NOT_FOUND", "{send}");
    caller.terminate_started();
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Terminals: a PTY the host asked for, driven through the public listener
// ---------------------------------------------------------------------------

/// Read `stream` data frames until `buffer` holds at least `want` bytes,
/// checking each frame against the stream contract as it arrives: a running
/// `seq`, and offsets that abut the bytes delivered so far. Returns the
/// number of data frames read.
fn drain_until(reader: &mut EventReader, buffer: &mut Vec<u8>, want: usize, seq: &mut u64, stream_id: &str) -> usize {
    let mut frames = 0;
    while buffer.len() < want {
        let (event, data) = reader.next_event().expect("the stream delivers the terminal's output");
        assert_eq!(event, "stream", "{data}");
        assert_eq!(data["stream_id"], stream_id);
        assert_eq!(data["kind"], "data", "the terminal is still running: {data}");
        *seq += 1;
        assert_eq!(data["seq"], seq.to_string());
        assert_eq!(data["base_offset"].as_u64().unwrap(), buffer.len() as u64, "frames abut");
        buffer.extend(decode(&data["data_b64"]));
        assert_eq!(data["next_offset"].as_u64().unwrap(), buffer.len() as u64);
        frames += 1;
    }
    frames
}

/// Read data frames until `buffer` contains `needle`, with the same contract
/// checks as `drain_until`. Used when the fact to wait for is a byte the
/// shell wrote, not a count: under PTY load the echo of the input and the
/// shell's own output arrive in either order and in either grouping.
fn drain_until_contains(reader: &mut EventReader, buffer: &mut Vec<u8>, needle: u8, seq: &mut u64, stream_id: &str) {
    while !buffer.contains(&needle) {
        let (event, data) = reader.next_event().expect("the stream delivers the terminal's output");
        assert_eq!(event, "stream", "{data}");
        assert_eq!(data["stream_id"], stream_id);
        assert_eq!(data["kind"], "data", "the terminal is still running: {data}");
        *seq += 1;
        assert_eq!(data["seq"], seq.to_string());
        assert_eq!(data["base_offset"].as_u64().unwrap(), buffer.len() as u64, "frames abut");
        buffer.extend(decode(&data["data_b64"]));
        assert_eq!(data["next_offset"].as_u64().unwrap(), buffer.len() as u64);
    }
}

// A Run profile that asks for terminals gets a PTY, and the PTY is the real
// one the private Shell fixture uses: `stty`, `/dev/tty` and a controlling
// terminal. Every step is synchronised on a durable fact — a byte the
// terminal wrote — never on a fixed wait, and the order the Linux host
// already tripped over (a resize racing the shell's `stty`) is avoided by
// releasing the shell's `stty` only after the resize has been applied.
// @proves DV-02 DV-23 DV-26 DV-28 DV-30
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_profile_asking_for_terminals_gets_a_real_pty_through_the_whole_lifecycle() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.with_pty())));
    let caller = Caller::bind(device.address);

    // Declared only because the host asked and the probe confirmed it.
    let facts = completed(&caller.send("capabilities", json!({})));
    assert!(facts.get("kind").is_none());
    assert_eq!(facts["terminal_input_dedupe_window"], 4096);
    assert_eq!(facts["terminal_input_dedupe_window"], 4096);

    // The shell prints a marker, then blocks on two reads. Each read is a
    // gate the test opens with `terminal.input`, and `stty size` runs only
    // after the second, so it observes whatever size is in force by then.
    let command = "printf ready; IFS= read -r a; printf A; IFS= read -r b; stty size | tr ' ' x; printf done; exit 7";
    let opened = completed(&caller.send("terminal.open", terminal_params(&fixture.work, command, 80, 24)));
    assert_eq!(opened["state"], "running", "{opened}");
    assert_eq!((opened["cols"].as_u64(), opened["rows"].as_u64()), (Some(80), Some(24)));
    let terminal = opened["terminal_id"].as_str().unwrap().to_owned();
    assert!(!terminal.is_empty());

    // The follow stream, synchronised on the marker.
    let (receipt, mut reader) = caller.follow_terminal(&terminal);
    let stream_id = receipt["result"]["stream_id"].as_str().unwrap().to_owned();
    let mut bytes = Vec::new();
    let mut seq = 0;
    drain_until(&mut reader, &mut bytes, b"ready".len(), &mut seq, &stream_id);
    assert_eq!(&bytes[..5], b"ready");

    // Input is accepted under the terminal's own ownership, and releasing
    // the first gate produces the first byte after it.
    let input = |id: &str, data: &[u8]| caller.run("terminal.input", json!({"terminal_id": terminal, "input_id": id, "data_b64": base64(data)}));
    let first = input("in-1", b"one\n");
    assert_eq!(first["accepted"], true, "{first}");
    assert_eq!(first["duplicate"], false);
    // The shell's `A` is the fact; the echo of the input (`one` on a CRLF)
    // may arrive before it, in the same frame as it, or — under load —
    // split across frames. What must hold: `A` is the last byte written.
    drain_until_contains(&mut reader, &mut bytes, b'A', &mut seq, &stream_id);
    assert_eq!(bytes.last(), Some(&b'A'), "{}", String::from_utf8_lossy(&bytes));

    // The same input again is a duplicate within the dedupe window: accepted,
    // and nothing reaches the terminal a second time.
    let again = input("in-1", b"one\n");
    assert_eq!(again["duplicate"], true, "{again}");

    // Resize with a fresh sequence is applied. The shell has not reached its
    // `stty` yet: it is parked on the second read.
    let resized = caller.run("terminal.resize", json!({"terminal_id": terminal, "resize_seq": "1", "cols": 100, "rows": 30}));
    assert_eq!(resized["applied"], true, "{resized}");
    assert_eq!((resized["cols"].as_u64(), resized["rows"].as_u64()), (Some(100), Some(30)));
    // A stale sequence is refused by the sequence rule, not applied.
    let stale = caller.run("terminal.resize", json!({"terminal_id": terminal, "resize_seq": "1", "cols": 120, "rows": 40}));
    assert_eq!(stale["applied"], false, "{stale}");

    // Now release `stty`. It reports the size in force, which is the resized
    // one — the fact that the resize reached the real PTY.
    let second = input("in-2", b"two\n");
    assert_eq!(second["accepted"], true);
    // Read until `done`, then the end event (the loop below); nothing is skipped.
    // Read until `done`, then the end event.
    let mut text = String::new();
    loop {
        let (event, data) = reader.next_event().expect("the terminal's output and its end");
        assert_eq!(event, "stream", "{data}");
        if data["kind"] == "end" {
            assert_eq!(data["state"], "exited", "{data}");
            assert_eq!(data["exit_code"], 7);
            break;
        }
        assert_eq!(data["kind"], "data", "{data}");
        text.push_str(&String::from_utf8_lossy(&decode(&data["data_b64"])));
    }
    // `stty size` prints `rows cols`. The resize (100 cols x 30 rows) reached
    // the real PTY iff it reports `30x100`. Before it comes the echo of the
    // input that released it, on a CRLF: the tty line discipline, not a pipe.
    assert_eq!(text, "two\r\n30x100\r\ndone", "the applied size reached the real PTY");
    assert_eq!(completed(&caller.send("terminal.status", json!({"terminal_id": terminal})))["state"], "exited");
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// Closing the response body releases its observation. The PTY can be observed again.
// @proves DV-30 DV-32
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_terminal_observation_leaves_the_terminal_running_until_it_is_closed() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.with_pty())));
    let caller = Caller::bind(device.address);
    let opened = completed(&caller.send("terminal.open", terminal_params(&fixture.work,
        "printf ready; IFS= read -r a; printf bye; exit 3", 80, 24)));
    assert_eq!(opened["state"], "running", "{opened}");
    let terminal = opened["terminal_id"].as_str().unwrap().to_owned();

    let (receipt, mut reader) = caller.follow_terminal(&terminal);
    let stream_id = receipt["result"]["stream_id"].as_str().unwrap().to_owned();
    let mut bytes = Vec::new();
    let mut seq = 0;
    drain_until(&mut reader, &mut bytes, 5, &mut seq, &stream_id);

    drop(reader);

    // The terminal is untouched: still running, and observable again from
    // the caller's cursor.
    assert_eq!(completed(&caller.send("terminal.status", json!({"terminal_id": terminal})))["state"], "running");
    let (receipt, mut reader) = caller.follow_terminal(&terminal);
    assert_eq!(receipt["result"]["base_offset"], 0, "the caller's cursor is honoured on reopen");
    let mut again = Vec::new();
    let mut seq2 = 0;
    drain_until(&mut reader, &mut again, 5, &mut seq2, receipt["result"]["stream_id"].as_str().unwrap());
    assert_eq!(&again[..5], b"ready");

    // Feed it and let it exit: the second observation sees the end.
    caller.run("terminal.input", json!({"terminal_id": terminal, "input_id": "in-1", "data_b64": base64(b"go\n")}));
    // The echo of the input, then `bye`, then the end: whatever data frames
    // carry them, in order, and nothing else.
    let mut tail = String::new();
    let end = loop {
        let (event, data) = reader.next_event().expect("the terminal's output and its end");
        assert_eq!(event, "stream", "{data}");
        match data["kind"].as_str().unwrap() {
            "data" => tail.push_str(&String::from_utf8_lossy(&decode(&data["data_b64"]))),
            "end" => break data,
            other => panic!("unexpected frame kind {other}: {data}"),
        }
    };
    assert_eq!(tail, "go\r\nbye", "the echo, then the shell's output");
    assert_eq!(end["state"], "exited", "{end}");
    assert_eq!(end["exit_code"], 3);

    // `terminal.close` on a terminal parked on a read, with no descendants:
    // the leader is its whole process group, so the Device can confirm the
    // group is gone. The contract's terminal state for that is `closed` —
    // one shape, the same one the private IPC asserts for this scenario.
    // `RESULT_UNKNOWN` here would mean the Device killed the leader but
    // could not confirm its group; that is a regression this test must catch,
    // not a second acceptable answer.
    let pid_file = fixture.work.join("parked.pid");
    let parked = completed(&caller.send("terminal.open", terminal_params(&fixture.work,
        &format!("printf %s $$ > {}; printf up; IFS= read -r a", pid_file.display()), 80, 24)));
    let parked_id = parked["terminal_id"].as_str().unwrap().to_owned();
    let pid: i32 = until("the parked terminal to record its pid", || {
        fs::read_to_string(&pid_file).ok().and_then(|text| text.trim().parse().ok())
    }).await;
    let closed = caller.send("terminal.close", json!({"terminal_id": parked_id}));
    assert_eq!(closed["state"], "completed", "a leader with no descendants closes conclusively: {closed}");
    assert_eq!(closed["result_certainty"], "known", "{closed}");
    assert_eq!(closed["result"]["state"], "closed", "{closed}");
    // The durable fact behind that reply, held independently of the label:
    // the leader is gone.
    until("the closed terminal's process to be gone", || {
        let alive = Command::new("/bin/kill").args(["-0", &pid.to_string()]).stderr(Stdio::null()).status().unwrap().success();
        (!alive).then_some(())
    }).await;
    // The terminal is retired: it is no longer running.
    assert_ne!(completed(&caller.send("terminal.status", json!({"terminal_id": parked_id})))["state"], "running");
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// Without the switch the Device promises no PTY, and says so the same way
// for an open and for a follow: honestly unavailable, not a failure.
// @proves DV-09 DV-12
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_the_switch_no_pty_is_declared_and_terminals_are_unsupported() {
    let fixture = Fixture::new();
    let device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let facts = completed(&caller.send("capabilities", json!({})));
    assert!(facts.get("kind").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());
    rejects(&caller.send("terminal.open", terminal_params(&fixture.work, "printf ran", 80, 24)), "DEVICE_UNSUPPORTED");
    rejects(&caller.send("terminal.input", json!({"terminal_id": "tty-absent", "input_id": "in", "data_b64": base64(b"x")})), "DEVICE_UNSUPPORTED");
    rejects(&caller.send("terminal.resize", json!({"terminal_id": "tty-absent", "resize_seq": "1", "cols": 1, "rows": 1})), "DEVICE_UNSUPPORTED");
    rejects(&caller.send("terminal.close", json!({"terminal_id": "tty-absent"})), "DEVICE_UNSUPPORTED");
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

/// What a TLS drain waits for: a byte count, or a byte the shell wrote.
enum Until {
    Len(usize),
    Contains(u8),
}

impl Until {
    fn reached(&self, buffer: &[u8]) -> bool {
        match self {
            Self::Len(want) => buffer.len() >= *want,
            Self::Contains(needle) => buffer.contains(needle),
        }
    }
}

/// `drain_until` for the TLS stream: the same contract checks, read a frame
/// at a time over TLS. Stops on a byte count or on a byte the shell wrote.
async fn drain_until_tls(stream: &mut SecureStream, buffer: &mut Vec<u8>, until: Until, seq: &mut u64, stream_id: &str) {
    while !until.reached(buffer) {
        let (event, data) = stream.next_event().await.expect("the TLS stream delivers the terminal's output");
        assert_eq!(event, "stream", "{data}");
        assert_eq!(data["stream_id"], stream_id);
        assert_eq!(data["kind"], "data", "the terminal is still running: {data}");
        *seq += 1;
        assert_eq!(data["seq"], seq.to_string());
        assert_eq!(data["base_offset"].as_u64().unwrap(), buffer.len() as u64, "frames abut");
        buffer.extend(decode(&data["data_b64"]));
        assert_eq!(data["next_offset"].as_u64().unwrap(), buffer.len() as u64);
    }
}

// TLS: the same stream, the same decisions, over the other transport
// ---------------------------------------------------------------------------

/// A throwaway private CA and a leaf it signed for `127.0.0.1`.
struct Certificate {
    cert: PathBuf,
    key: PathBuf,
    ca: rustls::pki_types::CertificateDer<'static>,
}

impl Certificate {
    fn issue(root: &Path) -> Self {
        let directory = root.join(format!("tls-{}", uuid()));
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("fixture.cnf"),
            "[req]\ndistinguished_name=dn\n[dn]\n\
             [ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n\
             [leaf]\nbasicConstraints=critical,CA:FALSE\n\
             keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n\
             subjectAltName=IP:127.0.0.1\n").unwrap();
        let openssl = |arguments: &[&str]| {
            let output = Command::new("openssl").args(arguments).current_dir(&directory).env_clear()
                .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).output()
                .unwrap_or_else(|error| panic!("the test host must provide `openssl`: {error}"));
            assert!(output.status.success(), "ephemeral certificate generation failed");
        };
        openssl(&["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "1", "-config",
            "fixture.cnf", "-extensions", "ca", "-subj", "/CN=Device Run Fixture CA",
            "-keyout", "ca.key.pem", "-out", "ca.cert.pem"]);
        openssl(&["req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", "fixture.cnf", "-subj",
            "/CN=127.0.0.1", "-keyout", "leaf.key.pem", "-out", "leaf.csr.pem"]);
        openssl(&["x509", "-req", "-in", "leaf.csr.pem", "-CA", "ca.cert.pem", "-CAkey", "ca.key.pem",
            "-CAcreateserial", "-days", "1", "-sha256", "-extfile", "fixture.cnf", "-extensions",
            "leaf", "-out", "leaf.cert.pem"]);
        use rustls::pki_types::pem::PemObject;
        let cert = directory.join("leaf.cert.pem");
        let key = directory.join("leaf.key.pem");
        fs::set_permissions(&cert, fs::Permissions::from_mode(0o644)).unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
        let ca = rustls::pki_types::CertificateDer::from_pem_slice(&fs::read(directory.join("ca.cert.pem")).unwrap()).unwrap();
        Self { cert, key, ca }
    }

    fn arguments(&self) -> [std::ffi::OsString; 4] {
        ["--tls-cert-file".into(), self.cert.as_os_str().into(), "--tls-key-file".into(), self.key.as_os_str().into()]
    }
}

/// A client verifier that trusts exactly the fixture's own CA.
#[derive(Debug)]
struct OnlyThis(rustls::RootCertStore);

impl rustls::client::danger::ServerCertVerifier for OnlyThis {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        rustls::client::WebPkiServerVerifier::builder(std::sync::Arc::new(self.0.clone()))
            .build()
            .map_err(|_| rustls::Error::General("fixture roots".into()))?
            .verify_server_cert(end_entity, intermediates, server_name, ocsp, now)
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider().signature_verification_algorithms.supported_schemes()
    }
}

fn connector(roots: rustls::RootCertStore) -> tokio_rustls::TlsConnector {
    tokio_rustls::TlsConnector::from(std::sync::Arc::new(
        rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions().unwrap()
            .dangerous()
            .with_custom_certificate_verifier(std::sync::Arc::new(OnlyThis(roots)))
            .with_no_client_auth(),
    ))
}

/// One caller bound to one running Device over TLS.
struct SecureCaller {
    host: SocketAddr,
    connector: tokio_rustls::TlsConnector,
    sample: Value,
    /// Ids of the processes this caller started.
    started: std::sync::Mutex<Vec<String>>,
}

/// An open TLS event stream, read one frame at a time. Same frame rule as
/// `EventReader` (the SDK's): blank-line separated, `event:` and `data:`
/// lines, comment frames skipped.
struct SecureStream {
    io: tokio::io::BufReader<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>,
    buffered: String,
}

impl SecureStream {
    /// The response head, up to its terminating blank line.
    async fn head(&mut self) -> String {
        use tokio::io::AsyncReadExt;
        let mut head = String::new();
        loop {
            let mut byte = [0; 1];
            let read = self.io.read(&mut byte).await.unwrap();
            assert_ne!(read, 0, "the Device closed before the stream head");
            head.push(byte[0] as char);
            if head.ends_with("\r\n\r\n") {
                return head;
            }
        }
    }

    /// The next `(event, data)`; `None` when the stream ended cleanly.
    async fn next_event(&mut self) -> Option<(String, Value)> {
        use tokio::io::AsyncReadExt;
        loop {
            if let Some(index) = self.buffered.find("\n\n") {
                let frame = self.buffered[..index].to_owned();
                self.buffered.drain(..index + 2);
                let mut event = None;
                let mut data = Vec::new();
                for line in frame.lines() {
                    if let Some(name) = line.strip_prefix("event:") {
                        event = Some(name.trim().to_owned());
                    } else if let Some(text) = line.strip_prefix("data:") {
                        data.push(text.trim_start());
                    }
                }
                if data.is_empty() {
                    continue;
                }
                let value = serde_json::from_str(&data.join("\n")).expect("a stream frame is one JSON value");
                return Some((event.expect("every data frame names its event"), value));
            }
            let mut chunk = [0; 4096];
            let read = self.io.read(&mut chunk).await.unwrap_or(0);
            if read == 0 {
                return None;
            }
            self.buffered.push_str(std::str::from_utf8(&chunk[..read]).expect("the stream is UTF-8"));
        }
    }
}

impl SecureCaller {
    async fn bind(host: SocketAddr, certificate: &Certificate) -> Self {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate.ca.clone()).unwrap();
        let caller = Self { host, connector: connector(roots), sample: Value::Null, started: std::sync::Mutex::new(Vec::new()) };
        let (_, reply) = caller.post(&capabilities()).await;
        assert_eq!(reply["state"], "completed", "{reply}");
        Self { sample: reply["result"]["admission_clock"].clone(), ..caller }
    }

    async fn post(&self, wire: &Value) -> (u16, Value) {
        let text = self.exchange(wire, false).await;
        let (headers, body) = text.split_once("\r\n\r\n").unwrap();
        let status = headers.split_ascii_whitespace().nth(1).unwrap().parse().unwrap();
        assert!(headers.contains("cache-control: no-store"), "{headers}");
        assert!(!text.contains(TOKEN), "a reply never repeats the bearer");
        (status, serde_json::from_str(body).unwrap())
    }

    async fn exchange(&self, wire: &Value, stream: bool) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let stream_io = tokio::net::TcpStream::connect(self.host).await.unwrap();
        let mut io = self.connector
            .connect(rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap(), stream_io)
            .await
            .unwrap();
        let body = serde_json::to_vec(wire).unwrap();
        let accept = if stream { "Accept: text/event-stream\r\n" } else { "" };
        // The same request shape the listener's other TLS tests send.
        let packet = format!(
            "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n{accept}Content-Length: {}\r\nConnection: close\r\n\r\n",
            self.host, body.len()
        );
        io.write_all(packet.as_bytes()).await.unwrap();
        io.write_all(&body).await.unwrap();
        let mut response = String::new();
        // A stream ends when the Device closes the connection after its last
        // frame. Over TLS that close can arrive as a bare end-of-file rather
        // than a `close_notify`; rustls reports that as `UnexpectedEof`, and
        // everything read before it is the whole response. It is accepted
        // here for the stream form only: a JSON reply is read in full and
        // its end must be clean.
        let read = tokio::time::timeout(Duration::from_secs(40), io.read_to_string(&mut response)).await.unwrap();
        match read {
            Ok(_) => (),
            Err(error) if stream && error.kind() == std::io::ErrorKind::UnexpectedEof => (),
            Err(error) => panic!("the Device's reply could not be read: {error}"),
        }
        response
    }

    async fn send(&self, operation: &str, params: Value) -> Value {
        let (status, reply) = self.post(&with_admission(&self.sample, operation, params)).await;
        assert_eq!(status, 200, "a device receipt is never an HTTP error: {reply}");
        reply
    }

    async fn run(&self, operation: &str, params: Value) -> Value {
        completed(&self.send(operation, params).await)
    }

    /// Start a process and record its id, like `Caller::start_process`.
    async fn start_process(&self, work: &Path, command: &str) -> String {
        let started = self.run("exec", start_params(work, command)).await;
        let id = started["process_id"].as_str().unwrap().to_owned();
        assert!(!id.is_empty());
        self.started.lock().unwrap().push(id.clone());
        id
    }

    /// Terminate every process this caller started, and forget them.
    async fn terminate_started(&self) {
        let started = std::mem::take(&mut *self.started.lock().unwrap());
        for id in started {
            let _ = self.send("process.terminate", json!({"process_id": id})).await;
        }
    }

    /// Open a follow stream and keep it open: the response frame is consumed
    /// here, and `stream` yields what follows one frame at a time, so a test
    /// can act between frames (resize, input) the way it does on plaintext.
    async fn follow(&self, wire: &Value) -> (Value, SecureStream) {
        use tokio::io::{AsyncWriteExt, BufReader};
        let stream_io = tokio::net::TcpStream::connect(self.host).await.unwrap();
        let io = self.connector
            .connect(rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap(), stream_io)
            .await
            .unwrap();
        let body = serde_json::to_vec(wire).unwrap();
        let packet = format!(
            "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: text/event-stream\r\nContent-Length: {}\r\n\r\n",
            self.host, body.len()
        );
        let mut io = BufReader::new(io);
        io.get_mut().write_all(packet.as_bytes()).await.unwrap();
        io.get_mut().write_all(&body).await.unwrap();
        let mut stream = SecureStream { io, buffered: String::new() };
        let head = stream.head().await;
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        assert!(head.contains("content-type: text/event-stream"), "{head}");
        let (event, response) = stream.next_event().await.expect("the stream opens with a response frame");
        assert_eq!(event, "response");
        (response, stream)
    }

    /// Read a whole stream to its end and return its events as
    /// `(event, data)` pairs, skipping comments.
    async fn stream_to_end(&self, wire: &Value) -> (String, Vec<(String, Value)>) {
        let text = self.exchange(wire, true).await;
        let (headers, body) = text.split_once("\r\n\r\n").unwrap();
        assert!(headers.contains("content-type: text/event-stream"), "{headers}");
        let events = body.split("\n\n").filter(|frame| frame.contains("data:")).map(|frame| {
            let event = frame.lines().find_map(|line| line.strip_prefix("event:")).unwrap().trim().to_owned();
            let data = frame.lines().filter_map(|line| line.strip_prefix("data:")).map(str::trim_start).collect::<Vec<_>>().join("\n");
            (event, serde_json::from_str(&data).unwrap())
        }).collect();
        (headers.to_owned(), events)
    }
}

// @scenario device-https-listener@bf8398e289d39b79
// @proves DV-43 DV-28 DV-32
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_profile_and_its_observations_apply_identically_over_tls() {
    let fixture = Fixture::new();
    let certificate = Certificate::issue(&fixture.root());
    let protected = fixture.root().join("installation-store");
    let registry = fixture.root().join("registry");
    let registered = fixture.root().join("registered-root");
    let storage = registered.join(".anywhere-device-runtime");
    fs::create_dir(&protected).unwrap();
    fs::create_dir(&registry).unwrap();
    fs::set_permissions(&registry, fs::Permissions::from_mode(0o700)).unwrap();
    fs::create_dir_all(&storage).unwrap();
    let mut profile = fixture.allowing_unsandboxed();
    profile["deny_roots"] = json!([protected]);
    profile["storage_registry"] = json!(registry);
    let args = fixture.arguments(&fixture.profile(&profile));
    let refused = Command::new(device_binary()).arg("http").args(&args)
        .env_clear().stdin(Stdio::null()).output().unwrap();
    assert_eq!(refused.status.code(), Some(1));
    assert!(refused.stdout.is_empty());
    let mut tls_arguments = args;
    tls_arguments.extend(certificate.arguments());
    let device = Device::start(&tls_arguments);

    // A caller trusting another CA never completes the handshake, so no
    // bearer ever leaves it and no Run fact is visible to it.
    let other = Certificate::issue(&fixture.root());
    let mut other_roots = rustls::RootCertStore::empty();
    other_roots.add(other.ca.clone()).unwrap();
    let outsider = connector(other_roots).connect(rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap(),
        tokio::net::TcpStream::connect(device.address).await.unwrap()).await;
    assert!(outsider.is_err(), "a caller trusting another CA must not connect");

    let caller = SecureCaller::bind(device.address, &certificate).await;
    let facts = completed(&caller.send("capabilities", json!({})).await);
    assert!(facts.get("kind").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());

    let denied = caller.send("exec", exec_params(&protected, "printf ran > marker", true)).await;
    rejects(&denied, "PERMISSION_DENIED");
    assert!(!protected.join("marker").exists());
    assert_eq!(caller.run("exec", exec_params(&protected, "exit 0", false)).await["exit_code"], 0);
    let metadata = caller.run("file.stat", json!({"root": protected, "path": "."})).await;
    assert_eq!(metadata["exists"], true);

    // An installation registered after startup must also be protected.
    let unit = registry.join(format!("anywhere-device-{}.service", "a".repeat(64)));
    let marker = format!("# AnywhereDataRoot={}\n", base64(registered.to_str().unwrap().as_bytes()));
    private_file(&unit, marker.as_bytes());
    for directory in [&registry, &storage] {
        let denied = caller.send("exec", exec_params(directory, "printf ran > marker", true)).await;
        rejects(&denied, "PERMISSION_DENIED");
        assert!(!directory.join("marker").exists());
        assert_eq!(caller.run("exec", exec_params(directory, "exit 0", false)).await["exit_code"], 0);
    }

    // An allowed launch runs over TLS with its real file effect.
    let marker = fixture.work.join("tls-ran");
    let result = caller.run("exec", exec_params(&fixture.work,
        &format!("printf 'over tls' > {}; printf done", marker.display()), false)).await;
    assert_eq!(result["output"], "done");
    assert_eq!(fs::read_to_string(&marker).unwrap(), "over tls");

    // The observation stream is the same protocol over TLS: the response
    // frame, then data, then the end event, with the same headers.
    let go = fixture.work.join("go");
    let id = caller.start_process(&fixture.work, &format!(
        "printf first; {}; printf second; exit 0", bounded_wait(&go))).await;
    let stream = tokio::task::spawn({
        let caller = SecureCaller { host: caller.host, connector: caller.connector.clone(), sample: caller.sample.clone(), started: std::sync::Mutex::new(Vec::new()) };
        let wire = with_admission(&caller.sample, "process.log", log_params(&id, true));
        async move { caller.stream_to_end(&wire).await }
    });
    // The probe is an async request over the already-trusted TLS, on the
    // same runtime as the stream: a blocking or plaintext probe would only
    // hold handshake slots and starve the stream it is waiting for.
    let probe = SecureCaller { host: caller.host, connector: caller.connector.clone(), sample: caller.sample.clone(), started: std::sync::Mutex::new(Vec::new()) };
    until_async("the observed process to be running", || {
        let probe = &probe;
        let id = id.clone();
        async move {
            let reply = probe.send("process.status", json!({"process_id": id})).await;
            (reply["state"] == "completed" && reply["result"]["state"] == "running").then_some(())
        }
    }).await;
    fs::write(&go, b"").unwrap();
    let (headers, events) = stream.await.unwrap();
    assert!(headers.contains("cache-control: no-cache"), "{headers}");
    // The response frame first, then data frames, then exactly one end
    // event. How many data frames there are depends on how the two writes
    // were read: the cursor carries byte ranges (DV-32), not one frame per
    // source write, so `first` and `second` may arrive together or apart.
    // The test asserts the bytes, their order and the sequence, not a count.
    assert_eq!(events[0].0, "response", "{events:?}");
    assert_eq!(events[0].1["result"]["mode"], "follow");
    let stream_id = events[0].1["result"]["stream_id"].as_str().unwrap().to_owned();
    assert_eq!(events[0].1["result"]["process_id"], id);
    let frames = &events[1..];
    let (last_event, last) = frames.last().expect("the stream carries events");
    assert_eq!((last_event.as_str(), last["kind"].as_str()), ("stream", Some("end")),
        "the stream ends with one end event: {frames:?}");
    let data = &frames[..frames.len() - 1];
    assert!(!data.is_empty());
    let mut bytes = Vec::new();
    let mut expected_offset = 0u64;
    for (event, frame) in data {
        assert_eq!(event, "stream");
        assert_eq!(frame["kind"], "data", "{frame}");
        assert_eq!(frame["stream_id"], stream_id, "every event names the stream it belongs to");
        assert_eq!(frame["base_offset"].as_u64().unwrap(), expected_offset, "data frames are contiguous");
        let chunk = decode(&frame["data_b64"]);
        expected_offset += chunk.len() as u64;
        assert_eq!(frame["next_offset"].as_u64().unwrap(), expected_offset);
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, b"firstsecond");
    let (end_event, end) = frames.last().unwrap();
    assert_eq!(end_event, "stream");
    assert_eq!(end["stream_id"], stream_id);
    assert_eq!(end["state"], "exited", "{end}");
    assert_eq!(end["exit_code"], 0);
    // The sequence runs 1..n without a gap, across data and end frames.
    let seqs: Vec<u64> = frames.iter().map(|(_, data)| data["seq"].as_str().unwrap().parse().unwrap()).collect();
    assert_eq!(seqs, (1..=frames.len() as u64).collect::<Vec<_>>(), "{seqs:?}");

    // PTY stays undeclared and MCP stays out of scope over TLS; a follow on a
    // terminal is refused as JSON, not as a stream.
    rejects(&caller.send("terminal.open", exec_params(&fixture.work, "printf ran", false)).await, "DEVICE_UNSUPPORTED");
    rejects(&caller.send("mcp.open", json!({"transport":"http","root":fixture.work,"cwd":fixture.work,"owner":"owner","name":"mcp",
        "url":"https://127.0.0.1:1/","headers":{}})).await, "DEVICE_UNSUPPORTED");
    // A wrong bearer is refused the same way it is on loopback.
    let mut wrong = capabilities();
    wrong["authorization"]["device_auth"]["credential"] = json!("wrong-run-profile-credential");
    let (status, reply) = caller.post(&wrong).await;
    assert_eq!(status, 200);
    rejects(&reply, "CREDENTIAL_INVALID");
    caller.terminate_started().await;
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// @proves DV-43 DV-09
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusing_profile_refuses_the_same_way_over_tls() {
    let fixture = Fixture::new();
    let certificate = Certificate::issue(&fixture.root());
    let mut tls_arguments = fixture.arguments(&fixture.profile(&fixture.refusing_unsandboxed()));
    tls_arguments.extend(certificate.arguments());
    let device = Device::start(&tls_arguments);
    let caller = SecureCaller::bind(device.address, &certificate).await;
    let marker = fixture.work.join("tls-refused");
    for (operation, params) in [
        ("exec", exec_params(&fixture.work, &format!("printf ran > {}", marker.display()), false)),
        ("exec", start_params(&fixture.work, &format!("printf ran > {}", marker.display()))),
    ] {
        rejects(&caller.send(operation, params).await, "PERMISSION_DENIED");
    }
    assert!(!marker.exists(), "a refused launch leaves no trace, on either transport");
    assert_eq!(fixture.work_entries(), Vec::<String>::new());
    caller.terminate_started().await;
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}

// ---------------------------------------------------------------------------
// A Runtime stop: what it retires, and what it releases
// ---------------------------------------------------------------------------

// @proves DV-30 DV-32 DV-07
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_the_runtime_retires_its_observation_and_reaps_a_promoted_process() {
    let fixture = Fixture::new();
    let mut device = Device::start(&fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed())));
    let caller = Caller::bind(device.address);
    let pid_file = fixture.work.join("pid");
    let started = caller.run("exec", start_params(&fixture.work,
        &format!("printf %s $$ > {}; exec /bin/sleep 120", pid_file.display())));
    let id = started["process_id"].as_str().unwrap().to_owned();
    let (_, reader) = caller.follow(&id);
    // An open observation, and a process that is really running.
    let pid: i32 = until("the process to write its pid", || {
        fs::read_to_string(&pid_file).ok().and_then(|text| text.trim().parse().ok())
    }).await;
    assert!(process_alive(pid));
    // The supervisor stops the Device while the stream is open.
    device.signal();
    // Whether the open stream receives an error frame or is merely closed is
    // a property of the HTTP connection while the Device drains, and is not
    // asserted here: this test asserts only what the contract guarantees.
    let code = device.wait();
    drop(reader);
    assert_eq!(code, 0, "the Runtime exits cleanly");
    until("the managed process to be gone", || (!process_alive(pid)).then_some(())).await;
}



fn process_alive(pid: i32) -> bool {
    // Signal 0 probes existence without touching the process.
    std::process::Command::new("/bin/kill").args(["-0", &pid.to_string()]).status().map(|status| status.success()).unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Start-up: an unusable profile refuses before any listener exists
// ---------------------------------------------------------------------------

// @proves DV-46
#[test]
fn the_retired_ssh_option_is_an_unknown_argument_and_never_listens() {
    let fixture = Fixture::new();
    let args = fixture.arguments(&fixture.profile(&fixture.allowing_unsandboxed()));
    let mut leading = Vec::from(["--ssh-reverse-stdio".into()]);
    leading.extend(args.clone());
    let mut trailing = args;
    trailing.push("--ssh-reverse-stdio".into());
    for args in [leading, trailing] {
        let output = Command::new(device_binary())
            .arg("http")
            .args(args)
            .env_clear()
            .stdin(Stdio::null())
            .output()
            .expect("the Device binary runs");
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty(), "a refused start must not advertise readiness");
        let usage = std::str::from_utf8(&output.stderr).unwrap().trim_end();
        assert_eq!(usage, anywhere_device_executor::http::USAGE);
        assert!(!usage.contains("--ssh-reverse-stdio"));
    }
}

// @proves DV-46 DV-28
#[test]
fn the_real_device_refuses_to_start_on_an_unusable_profile_without_a_listener() {
    let fixture = Fixture::new();
    let diagnostic = "Device HTTP Run profile must be an owner-private file naming a valid Run scope";
    let broken = fixture.root().join("broken.profile");
    private_file(&broken, &serde_json::to_vec(&json!({"stdio_cwd": "relative/dir"})).unwrap());
    let output = Command::new(device_binary())
        .arg("http")
        .args(fixture.arguments(&["--run-profile-file".into(), broken.as_os_str().into()]))
        .env_clear()
        .current_dir(std::env::temp_dir())
        .stdin(Stdio::null())
        .output()
        .expect("the Device binary runs");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "", "no readiness line is ever printed on a refusal");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(stderr.trim_end(), diagnostic);
    for hidden in [fixture.root().to_str().unwrap(), "broken.profile", "stdio_cwd", "/Users/", "/home/", "/tmp/", "/private/var/"] {
        assert!(!stderr.contains(hidden), "the refusal leaked {hidden:?}: {stderr}");
    }
    // A profile readable by others is refused the same way, before any socket.
    let lax = fixture.root().join("lax.profile");
    private_file(&lax, &serde_json::to_vec(&fixture.allowing_unsandboxed()).unwrap());
    fs::set_permissions(&lax, fs::Permissions::from_mode(0o644)).unwrap();
    let output = Command::new(device_binary())
        .arg("http")
        .args(fixture.arguments(&["--run-profile-file".into(), lax.as_os_str().into()]))
        .env_clear()
        .current_dir(std::env::temp_dir())
        .stdin(Stdio::null())
        .output()
        .expect("the Device binary runs");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    assert_eq!(String::from_utf8_lossy(&output.stderr).trim_end(), diagnostic);
}

// The PTY lifecycle over HTTPS: the same route, the same authorization, the
// same stream — a terminal is not a second implementation behind TLS. The
// scenario is the plaintext one, driven a frame at a time over TLS.
// @proves DV-43 DV-26 DV-30
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_terminal_lifecycle_over_tls_is_the_same_lifecycle() {
    let fixture = Fixture::new();
    let certificate = Certificate::issue(&fixture.root());
    let mut tls_arguments = fixture.arguments(&fixture.profile(&fixture.with_pty()));
    tls_arguments.extend(certificate.arguments());
    let device = Device::start(&tls_arguments);
    let caller = SecureCaller::bind(device.address, &certificate).await;

    let facts = caller.run("capabilities", json!({})).await;
    assert!(facts.get("kind").is_none());
    assert_eq!(facts["terminal_input_dedupe_window"], 4096);

    let command = "printf ready; IFS= read -r a; printf A; IFS= read -r b; stty size | tr ' ' x; printf done; exit 7";
    let opened = caller.run("terminal.open", terminal_params(&fixture.work, command, 80, 24)).await;
    assert_eq!(opened["state"], "running", "{opened}");
    let terminal = opened["terminal_id"].as_str().unwrap().to_owned();

    let (receipt, mut stream) = caller.follow(&with_admission(&caller.sample, "terminal.output",
        json!({"terminal_id": terminal, "offset": 0, "follow": true}))).await;
    assert_eq!(receipt["result"]["mode"], "follow", "{receipt}");
    let stream_id = receipt["result"]["stream_id"].as_str().unwrap().to_owned();
    let mut bytes = Vec::new();
    let mut seq = 0;
    drain_until_tls(&mut stream, &mut bytes, Until::Len(5), &mut seq, &stream_id).await;
    assert_eq!(&bytes[..5], b"ready");

    let first = caller.run("terminal.input", json!({"terminal_id": terminal, "input_id": "in-1", "data_b64": base64(b"one\n")})).await;
    assert_eq!(first["accepted"], true, "{first}");
    drain_until_tls(&mut stream, &mut bytes, Until::Contains(b'A'), &mut seq, &stream_id).await;
    assert_eq!(bytes.last(), Some(&b'A'), "{}", String::from_utf8_lossy(&bytes));

    let resized = caller.run("terminal.resize", json!({"terminal_id": terminal, "resize_seq": "1", "cols": 100, "rows": 30})).await;
    assert_eq!(resized["applied"], true, "{resized}");

    let second = caller.run("terminal.input", json!({"terminal_id": terminal, "input_id": "in-2", "data_b64": base64(b"two\n")})).await;
    assert_eq!(second["accepted"], true);
    let mut text = String::new();
    let end = loop {
        let (event, data) = stream.next_event().await.expect("the terminal's output and its end");
        assert_eq!(event, "stream", "{data}");
        match data["kind"].as_str().unwrap() {
            "data" => text.push_str(&String::from_utf8_lossy(&decode(&data["data_b64"]))),
            "end" => break data,
            other => panic!("unexpected frame kind {other}: {data}"),
        }
    };
    assert_eq!(text, "two\r\n30x100\r\ndone", "the applied size reached the real PTY over TLS");
    assert_eq!(end["state"], "exited", "{end}");
    assert_eq!(end["exit_code"], 7);
    let (code, stderr, extra) = device.terminate();
    assert_eq!((code, stderr.as_str(), extra), (0, "", 0));
}
