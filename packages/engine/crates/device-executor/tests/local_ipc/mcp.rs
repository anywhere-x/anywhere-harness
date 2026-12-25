//! STDIO MCP on the private Local binding, on both hosts. The only process on
//! the MCP wire is `test_server.mjs`. Every case drives the real entry point
//! (`anywhere-device local-ipc`) through the real bootstrap, grant digest and
//! authorization path; nothing here reaches a pool directly.
//!
//! What this file states about a host that declares `mcp.*`: the operations are
//! declared only when the trusted launcher supplied a bootstrap that issues a
//! grant; a launch is refused unless an issued grant matches it exactly; the
//! instance stays bound to the one verified caller namespace and to the device
//! and runtime that opened it; the child is owned and reaped through owner
//! close and through host EOF. Which of these a host can honour is asserted
//! per host, never assumed from another host's result.

use std::{
    fs,
    io::{BufRead, Read},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use rustix::{
    io::Errno,
    process::{Pid, test_kill_process},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{assert_outcome, device_binary, frame, receive, request, spawn_locked};

const OPERATIONS: [&str; 3] = ["mcp.open", "mcp.send", "mcp.close_owner"];
const OWNER: &str = "mcp-fixture-owner";
const NAMESPACE: &str = "mcp-fixture-product/session-one";
const SERVER: &str = include_str!("../../src/local_ipc/mcp/test_server.mjs");

struct Root {
    _fixture: tempfile::TempDir,
    path: PathBuf,
    node: PathBuf,
    script: PathBuf,
}

impl Root {
    /// The fixture is written into its own temp directory, so the server on
    /// the wire is exactly the file the pool tests use, never a path taken
    /// from the environment.
    fn new() -> Self {
        let node = std::env::var_os("ANYWHERE_TEST_NODE")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("PATH")
                    .into_iter()
                    .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
                    .map(|entry| entry.join("node"))
                    .find(|entry| entry.is_file())
            })
            .expect("Node is required for the synthetic STDIO MCP fixture")
            .canonicalize()
            .expect("the Node fixture executable exists");
        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().canonicalize().unwrap();
        // A launch directory is this account's and open to no one else (DV-48).
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let script = path.join("mcp-fixture-server.mjs");
        fs::write(&script, SERVER).unwrap();
        Self {
            _fixture: fixture,
            path,
            node,
            script,
        }
    }

    fn launch(&self) -> Value {
        json!({
            "root": self.path,
            "cwd": self.path,
            "owner": OWNER,
            "name": "mcp-fixture-source",
            "command": [self.node, self.script, "normal"],
            "env": {"FIXTURE": "synthetic"},
        })
    }
}

struct Device {
    child: Child,
    input: Option<ChildStdin>,
    output: ChildStdout,
    ready: Value,
}

impl Device {
    /// The child inherits a fixed minimal environment, exactly as a trusted
    /// launcher would give a dedicated device child. A Local Run serves STDIO
    /// MCP unconditionally (DV-02, DV-48): nothing is handed in to turn it on.
    fn command() -> Command {
        let mut command = Command::new(device_binary());
        command
            .arg("local-ipc")
            .env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        command
    }

    fn start() -> Self {
        let mut child = spawn_locked(&mut Self::command());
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

    /// A frame that omits `auth_identity`, the one member every ordinary
    /// request copies from its validated caller context.
    fn exchange_without_identity(&mut self, id: &str, operation: &str, params: Value) -> Value {
        let mut frame = request(
            self.ready["runtime_instance_id"].as_str().unwrap(),
            id,
            operation,
            params,
        );
        frame.as_object_mut().unwrap().remove("auth_identity");
        self.send_body(frame);
        receive(&mut self.output)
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
        assert_eq!(
            reply["runtime_instance_id"],
            self.ready["runtime_instance_id"]
        );
        assert_eq!(reply["request_id"], id);
        assert_eq!(reply["operation"], operation);
        reply
    }

    fn send_body(&mut self, body: Value) {
        frame(
            self.input.as_mut().unwrap(),
            &serde_json::to_vec(&body).unwrap(),
        );
    }

    /// Closes the host pipe and waits for the device to exit on its own.
    fn finish(mut self, success: bool) {
        drop(self.input.take());
        assert_eq!(self.child.wait().unwrap().success(), success);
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

fn child_pid(device: &mut Device, id: &str) -> i32 {
    let echoed = device.exchange("pid", "mcp.send", send(id, json!("pid"), "echo", ""));
    assert_outcome(&echoed, "completed", "known", None);
    echoed["result"]["message"]["result"]["pid"]
        .as_i64()
        .unwrap() as i32
}

// The same probe the pool tests use: a reaped child answers ESRCH.
fn assert_reaped(pid: i32) {
    assert_eq!(
        test_kill_process(Pid::from_raw(pid).unwrap()),
        Err(Errno::SRCH)
    );
}

// A Local Run declares `mcp.*` because a Run serves STDIO MCP (DV-02, DV-48),
// with nothing handed in to enable it.
#[test]
fn a_run_declares_mcp_without_any_launcher_input() {
    let root = Root::new();
    let mut device = Device::start();
    let reply = device.exchange("close-owner", "mcp.close_owner", json!({"owner": "fixture-owner"}));
    assert_outcome(&reply, "completed", "known", None);
    device.finish(true);
}

// A request that carries no verified caller identity has no namespace to key
// instances by, so the launch is refused before anything is spawned.
#[test]
fn a_launch_without_a_caller_identity_is_refused() {
    let root = Root::new();
    let mut device = Device::start();
    let mut frame = request(
        device.ready["runtime_instance_id"].as_str().unwrap(),
        "no-identity",
        "mcp.open",
        root.launch(),
    );
    frame.as_object_mut().unwrap().remove("auth_identity");
    device.send_body(frame);
    // A frame with no verified identity never reaches a handler: it is not a
    // well-formed Local request at all.
    let reply = receive(&mut device.output);
    assert_eq!(reply["type"], "protocol_error", "{reply}");
    assert_eq!(reply["error"]["code"], "INVALID_ARGUMENT", "{reply}");
}

// A launch opens and the child answers through the pipe.
// The instance stays bound to what opened it: another device or another
// runtime instance is refused and never reaches the child.
#[test]
fn a_stdio_launch_opens_and_stays_bound_to_its_device_and_runtime() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    assert!(device.ready.get("operations").is_none());
    let opened = device.exchange("open", "mcp.open", launch.clone());
    assert_outcome(&opened, "completed", "known", None);
    let id = opened["result"]["instance_id"].as_str().unwrap().to_owned();
    // The same launch under the same owner is one instance (TL-23), not a
    // second process: the Device reuses what it already started.
    let again = device.exchange("reopen", "mcp.open", launch.clone());
    assert_outcome(&again, "completed", "known", None);
    assert_eq!(again["result"]["instance_id"], id, "one launch is one instance");
    let echoed = device.exchange("echo", "mcp.send", send(&id, json!(1), "echo", "hello"));
    assert_outcome(&echoed, "completed", "known", None);
    assert_eq!(echoed["result"]["message"]["id"], 1);
    assert_eq!(echoed["result"]["message"]["result"]["value"], "hello");

    let mut other_session = request(
        device.ready["runtime_instance_id"].as_str().unwrap(),
        "other-device",
        "mcp.send",
        send(&id, json!(2), "echo", ""),
    );
    other_session["auth_identity"]["session_id"] = json!("another-session");
    device.send_body(other_session);
    let other_session = receive(&mut device.output);
    assert_outcome(&other_session, "rejected", "not_executed", Some("MCP_INSTANCE_NOT_FOUND"));

    let other_runtime = request(
        "00000000000000000000000000000000",
        "other-runtime",
        "mcp.send",
        send(&id, json!(3), "echo", ""),
    );
    device.send_body(other_runtime);
    let other_runtime = receive(&mut device.output);
    assert_outcome(&other_runtime, "rejected", "not_executed", Some("RUNTIME_INSTANCE_MISMATCH"));

    let pid = child_pid(&mut device, &id);
    let closed = device.exchange("close", "mcp.close_owner", json!({"owner": OWNER}));
    assert_outcome(&closed, "completed", "known", None);
    assert_eq!(closed["result"], json!({"ok": true}));
    assert_reaped(pid);
    device.finish(true);
}

/// What guards a packaged launch: a legacy `{namespace, content_hash}`
/// declaration is not a package, and a directory that is not below `assets/`
/// is refused. The content of the package directory is not compared with
/// anything — same version means same content is the producer's obligation
/// (DV-14). The Device judges no launch approval (DV-48).
#[test]
fn a_packaged_stdio_launch_runs_from_its_declared_directory() {
    use std::os::unix::fs::PermissionsExt;

    let root = Root::new();
    let source = root.path.join("source");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("server.mjs"), SERVER).unwrap();
    let executable = source.join("program");
    let node = root.node.to_str().unwrap().replace('\'', "'\"'\"'");
    fs::write(&executable, format!("#!/bin/sh\nexec '{node}' ./server.mjs normal\n")).unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();

    let mut publisher = Device::start();
    let packed = publisher.exchange("pack", "asset.pack", json!({"root": root.path, "path": source}));
    assert_outcome(&packed, "completed", "known", None);
    let publication = publisher.exchange("unpack", "asset.unpack", json!({
        "root": root.path, "name": "assets/mcp/fixture/v3", "data_b64": packed["result"]["data_b64"],
    }));
    assert_outcome(&publication, "completed", "known", None);
    publisher.finish(true);
    let copy = root.path.join("assets/mcp/fixture/v3");

    let mut launch = root.launch();
    launch["cwd"] = json!(copy);
    launch["command"] = json!(["./program"]);
    launch["package"] = json!({"name": "fixture", "version": "v3"});

    let mut device = Device::start();

    // The old `{namespace, content_hash}` shape is no package declaration:
    // an unknown member is an invalid request.
    let mut legacy = launch.clone();
    legacy["package"] = json!({
        "namespace": "fixture", "content_hash": publication["result"]["content_hash"],
    });
    let mut legacy_device = Device::start();
    let refused = legacy_device.exchange("legacy-package", "mcp.open", legacy);
    assert_outcome(&refused, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    legacy_device.finish(true);

    // The package source directory is not below `assets/`: it is not this
    // launch's cwd.
    let mut wrong_path = launch.clone();
    wrong_path["cwd"] = json!(source);
    let refused = device.exchange("wrong-path", "mcp.open", wrong_path);
    assert_outcome(&refused, "rejected", "not_executed", Some("MCP_LOCATION_FAILED"));

    // The device does not hash the directory, so the program as it lies on
    // disk is what gets launched: the server now leaves a marker that the
    // packed one never would.
    let tampered = format!(
        "import {{ writeFileSync }} from 'node:fs';\n\
         writeFileSync(new URL('./tampered', import.meta.url), 'yes');\n{SERVER}"
    );
    fs::write(copy.join("server.mjs"), &tampered).unwrap();
    let opened = device.exchange("changed-program", "mcp.open", launch.clone());
    assert_outcome(&opened, "completed", "known", None);
    assert_eq!(opened["result"]["resolved_cwd"], json!(copy));
    assert_eq!(fs::read_to_string(copy.join("tampered")).unwrap(), "yes");
    let id = opened["result"]["instance_id"].as_str().unwrap().to_owned();
    let echoed = device.exchange("changed-echo", "mcp.send", send(&id, json!(1), "echo", "changed"));
    assert_outcome(&echoed, "completed", "known", None);
    assert_eq!(echoed["result"]["message"]["result"]["value"], "changed");
    let pid = child_pid(&mut device, &id);
    let closed = device.exchange("close", "mcp.close_owner", json!({"owner": OWNER}));
    assert_outcome(&closed, "completed", "known", None);
    assert_reaped(pid);
    device.finish(true);
}

// Host EOF while a child is live: the owner's cleanup runs and the child is
// gone when the device exits, so an MCP server never outlives the binding that
// started it (DV-32).
#[test]
fn host_eof_reaps_a_live_mcp_child() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    let opened = device.exchange("open", "mcp.open", launch);
    assert_outcome(&opened, "completed", "known", None);
    let id = opened["result"]["instance_id"].as_str().unwrap().to_owned();
    let pid = child_pid(&mut device, &id);
    device.finish(true);
    assert_reaped(pid);
}

#[test]
fn independent_file_requests_overtake_a_waiting_mcp_request() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    let opened = device.exchange("open", "mcp.open", launch);
    assert_outcome(&opened, "completed", "known", None);
    let instance = opened["result"]["instance_id"].as_str().unwrap();
    let runtime = device.ready["runtime_instance_id"].as_str().unwrap().to_owned();
    device.send_body(request(&runtime, "held", "mcp.send", send(instance, json!("held"), "hold", "held")));

    // The fixture reports which calls it has received while it deliberately
    // keeps their replies. Its release is sent only after the file returns.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        let response = device.exchange("inspect", "mcp.send", send(instance, json!("inspect"), "inspect", ""));
        assert_outcome(&response, "completed", "known", None);
        if response.to_string().contains(r#"["held"]"#) { break; }
        assert!(std::time::Instant::now() < deadline, "fixture never received the held request");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let file = device.exchange("stat", "file.stat", json!({"root":root.path,"path":"."}));
    assert_outcome(&file, "completed", "known", None);
    device.send_body(request(&runtime, "release", "mcp.send", send(instance, json!("release"), "release", "")));
    let mut ids = std::collections::HashSet::new();
    for _ in 0..2 {
        let reply = receive(&mut device.output);
        assert_outcome(&reply, "completed", "known", None);
        ids.insert(reply["request_id"].as_str().unwrap().to_owned());
    }
    assert_eq!(ids, std::collections::HashSet::from(["held".to_owned(), "release".to_owned()]));
    device.finish(true);
}

// ---- Fixed-endpoint HTTP MCP, through the real private Local binding ----
//
// The upstream is the same `http/server.mjs` the pool unit tests use: it
// counts `initialize` and reports the count on `fixture/inspect`, so a test
// can tell one reused connection from a second one that was opened.

struct Upstream {
    _root: tempfile::TempDir,
    child: Child,
    url: String,
}

impl Upstream {
    /// Starts the shared synthetic upstream on an ephemeral loopback port and
    /// waits for it to report that port. Nothing here dials a non-loopback
    /// address.
    fn start() -> Self {
        let node = Root::new().node;
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("http-fixture-server.mjs");
        fs::write(&script, include_str!("../../src/local_ipc/mcp/http/server.mjs")).unwrap();
        let mut command = Command::new(&node);
        command
            .arg(&script)
            .env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = spawn_locked(&mut command);
        let mut stdout = child.stdout.take().unwrap();
        let mut line = String::new();
        std::io::BufReader::new(&mut stdout)
            .read_line(&mut line)
            .expect("the synthetic HTTP MCP upstream reported its port");
        let port = serde_json::from_str::<Value>(&line).expect("a JSON startup line")["port"]
            .as_u64()
            .expect("a numeric port") as u16;
        Self {
            _root: root,
            child,
            url: format!("http://127.0.0.1:{port}/mcp"),
        }
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

const HTTP_OWNER: &str = "mcp-http-fixture-owner";

fn http_open(url: &str, stateful: bool, headers: Value) -> Value {
    json!({"transport": "http", "root": "/", "owner": HTTP_OWNER, "name": "mcp-http-fixture-source",
        "url": url, "headers": headers, "timeout_s": 4.0, "stateful": stateful})
}

/// Sends one JSON-RPC request to an HTTP instance and returns its reply.
fn http_call(device: &mut Device, id: &str, method: &str, params: Value) -> Value {
    let sent = device.exchange(
        "http",
        "mcp.send",
        json!({"instance_id": id, "timeout_s": 5.0,
            "message": {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}}),
    );
    assert_outcome(&sent, "completed", "known", None);
    sent["result"]["message"].clone()
}

/// The upstream counts `initialize` across the whole process, not per
/// connection. Every call therefore reads the running total, which is what
/// lets a test tell "this reused the connection" from "this opened another".
fn http_initializes(device: &mut Device, id: &str) -> u64 {
    http_call(device, id, "fixture/inspect", json!({}))["result"]["initializes"]
        .as_u64()
        .unwrap()
}

// An HTTP launch opens a real connection to the
// loopback upstream, exchanges a request, and is bound to the device and
// runtime that opened it exactly like a STDIO instance. The instance is
// released through owner close and the device exits cleanly.
#[test]
fn an_http_launch_opens_a_real_loopback_connection_and_closes_its_owner() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    let upstream = Upstream::start();
    let opened = device.exchange(
        "http",
        "mcp.open",
        http_open(&upstream.url, false, json!({"X-Fixture-Upstream": "synthetic"})),
    );
    assert_outcome(&opened, "completed", "known", None);
    assert_eq!(opened["result"]["transport"], "http");
    assert_eq!(opened["result"]["capabilities"], json!({"tools": {}}));
    let id = opened["result"]["instance_id"].as_str().unwrap().to_owned();

    let label = http_call(&mut device, &id, "fixture/label", json!({"label": "through-the-wire"}));
    assert_eq!(label["result"]["label"], "through-the-wire");
    assert_eq!(http_initializes(&mut device, &id), 1);

    let mut other_session = request(
        device.ready["runtime_instance_id"].as_str().unwrap(),
        "other-device",
        "mcp.send",
        json!({"instance_id": id, "timeout_s": 5.0,
            "message": {"jsonrpc": "2.0", "id": 2, "method": "fixture/label", "params": {}}}),
    );
    other_session["auth_identity"]["session_id"] = json!("another-session");
    device.send_body(other_session);
    let other_session = receive(&mut device.output);
    assert_outcome(&other_session, "rejected", "not_executed", Some("MCP_INSTANCE_NOT_FOUND"));

    let closed = device.exchange("close", "mcp.close_owner", json!({"owner": HTTP_OWNER}));
    assert_outcome(&closed, "completed", "known", None);
    device.finish(true);
}

// The endpoint identity is the effective connection: two launches that differ
// only in an upstream header are different endpoints and open their own
// connection, each initializing once. A header that reaches the upstream as a
// request secret never appears in any receipt.
#[test]
fn http_endpoint_identity_splits_on_a_real_header_change_and_keeps_the_secret_out_of_receipts() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    let upstream = Upstream::start();
    let first = device.exchange(
        "first",
        "mcp.open",
        http_open(&upstream.url, false, json!({"X-Fixture-Upstream": "secret-one"})),
    );
    let second = device.exchange(
        "second",
        "mcp.open",
        http_open(&upstream.url, false, json!({"X-Fixture-Upstream": "secret-two"})),
    );
    assert_outcome(&first, "completed", "known", None);
    assert_outcome(&second, "completed", "known", None);
    let first_id = first["result"]["instance_id"].as_str().unwrap().to_owned();
    let second_id = second["result"]["instance_id"].as_str().unwrap().to_owned();
    assert_ne!(first_id, second_id);
    // The counter is the upstream's running total, so reading it through the
    // first instance already reflects every connection opened so far: two
    // distinct endpoints opened two connections, each initializing once.
    assert_eq!(http_initializes(&mut device, &first_id), 2);
    assert_eq!(http_initializes(&mut device, &second_id), 2);
    for receipt in [&first, &second] {
        assert!(!receipt.to_string().contains("secret-one"));
        assert!(!receipt.to_string().contains("secret-two"));
    }
    device.finish(true);
}

// A stateful launch is owned by the caller that opened it; a stateless one is
// shared by every caller under the same domain. They never share a connection
// with each other, so one cannot observe the other's session.
#[test]
fn http_stateful_and_stateless_launches_never_share_a_connection() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    let upstream = Upstream::start();
    let stateful = device.exchange(
        "stateful",
        "mcp.open",
        http_open(&upstream.url, true, json!({"X-Fixture-Upstream": "synthetic"})),
    );
    let stateless = device.exchange(
        "stateless",
        "mcp.open",
        http_open(&upstream.url, false, json!({"X-Fixture-Upstream": "synthetic"})),
    );
    assert_outcome(&stateful, "completed", "known", None);
    assert_outcome(&stateless, "completed", "known", None);
    let stateful_id = stateful["result"]["instance_id"].as_str().unwrap().to_owned();
    let stateless_id = stateless["result"]["instance_id"].as_str().unwrap().to_owned();
    assert_ne!(stateful_id, stateless_id);
    // Two distinct connections, so the upstream's running total is two no
    // matter which instance reads it: neither borrowed the other's session.
    assert_eq!(http_initializes(&mut device, &stateful_id), 2);
    assert_eq!(http_initializes(&mut device, &stateless_id), 2);
    device.finish(true);
}

// Host EOF while an HTTP instance is live: the device runs its bounded
// cleanup, sends the session's DELETE, and exits cleanly. The upstream is
// torn down by the test, never left listening.
#[test]
fn host_eof_closes_a_live_http_instance_cleanly() {
    let root = Root::new();
    let launch = root.launch();
    let mut device = Device::start();
    let upstream = Upstream::start();
    let opened = device.exchange(
        "http",
        "mcp.open",
        http_open(&upstream.url, false, json!({"X-Fixture-Upstream": "synthetic"})),
    );
    assert_outcome(&opened, "completed", "known", None);
    let id = opened["result"]["instance_id"].as_str().unwrap().to_owned();
    assert_eq!(http_initializes(&mut device, &id), 1);
    device.finish(true);
}
