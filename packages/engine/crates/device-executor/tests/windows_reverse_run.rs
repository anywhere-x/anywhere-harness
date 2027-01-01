//! The Windows Run over the private reverse channel, through the real entry
//! point.
//!
//! Every case here drives `anywhere-device reverse-ipc` as a child process,
//! over the real length-prefixed frame protocol the trusted host speaks:
//! one `initialize` that names the credential, the product, the operation
//! set and the whole Run configuration, then `dispatch` frames carrying the device envelope
//! envelopes, then the observation methods. Nothing reaches a session or an
//! owner directly: the Device is a separate process, as it is for a product,
//! and the Shell is whichever PowerShell DV-21 really selects on this host.
//!
//! This is a test target of its own (`--test windows_reverse_run`) so it
//! links with the Device's binary and nothing else, and it is compiled only
//! for Windows. On another host it is an empty target.

//!
//! What a Windows host must honour for the reverse-ipc Run, in the order the
//! tests state it:
//!
//! 1. **The Run is promised only when it can be served** — `initialize`
//!    answers `kind: "run"`, and `capabilities` reports the real shell, no
//!    sandbox, and `exec` plus the process operations in scope.
//! 2. **A real PowerShell command runs** — `exec` starts the interpreter the
//!    probe selected, in the working directory the request named, and
//!    reports what it printed and how it ended.
//! 3. **A background process is followed through the observation methods**
//!    — `process.log` with `follow` opens an observation, `observe_authorize`
//!    binds it to the caller, `observe_next` delivers data then the end.
//! 4. **Every process belongs to the caller that started it** — another
//!    caller's `status`, `log`, `wait` and `terminate` are answered
//!    `PROCESS_NOT_FOUND`, exactly as an unknown id is, and another caller's
//!    `observe_authorize` and `observe_cancel` reach nothing.
//! 5. **A command moved to the background keeps its caller** — an `exec`
//!    that spent its budget under `background_on_budget` belongs to the
//!    caller that ran it, and to no one else.
//! 6. **The host's own cleanup retires the lane's observation** —
//!    `observe_detach`, with no caller to verify, is `ok` and idempotent.
//!
//! Paths come from a temporary directory and are spelled the way
//! `fs::canonicalize` spells them on this host; nothing here uses a POSIX
//! `/` as a drive root. The process receipts name no pid, so liveness is
//! read from the Device's own receipts (a terminate receipt's `stopped` is
//! its confirmation that the tree is gone), never assumed from a pipe
//! closing.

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

/// How long a reply that should be prompt gets.
const PROMPT: Duration = Duration::from_secs(30);
/// How long the Device gets to end a process it has decided to stop.
const REAP: Duration = Duration::from_secs(10);

const BINARY: &str = env!("CARGO_BIN_EXE_anywhere-device");
const DEVICE_ID: &str = "windows-reverse-fixture";
const PRODUCT: &str = "windows-reverse-product";
/// The Device credential the trusted host names in `initialize`; the
/// envelopes then carry it as a bearer.
const TOKEN: &str = "synthetic-windows-reverse-credential";
/// Two callers of one product, as two distinct authorization contexts. The
/// Device derives a caller's identity from this id, so the two never share
/// a subject.
const CALLER_A: &str = "windows-reverse-caller-a";
const CALLER_B: &str = "windows-reverse-caller-b";
/// The operations the host puts in scope: the Run this batch serves — the
/// Shell, the process owner, managed STDIO MCP — with private observation controls. No terminals are requested.
/// The reverse binding also grants `exec.log` whenever it grants `exec`,
/// so the receipt must distinguish grant scope from a working handler.
const OPERATIONS: [&str; 9] = [
    "capabilities",
    "exec",
    "process.status",
    "process.log",
    "process.wait",
    "process.terminate",
    "mcp.open",
    "mcp.send",
    "mcp.close_owner",
];

// ---- The private frame protocol, as the trusted host speaks it ----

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

// ---- The fixture ----

/// `C:\…` for `\\?\C:\…`: the plain spelling of a canonical path.
fn plain(path: &Path) -> PathBuf {
    let text = path.to_str().unwrap();
    text.strip_prefix(r"\\?\").map_or_else(|| path.to_owned(), PathBuf::from)
}

/// One throwaway root: the Run's launch directory and the commands' working
/// directory, under a private temporary directory that goes away with it.
struct Root {
    _fixture: tempfile::TempDir,
    path: PathBuf,
}

impl Root {
    fn new() -> Self {
        let fixture = tempfile::Builder::new().prefix("anywhere-win-reverse-").tempdir().unwrap();
        let path = plain(&fixture.path().canonicalize().unwrap());
        assert!(
            path.as_os_str().to_str().unwrap().starts_with(|c: char| c.is_ascii_alphabetic()),
            "the fixture root must be a drive-absolute path on this host, never a POSIX root: {}",
            path.display()
        );
        Self { _fixture: fixture, path }
    }
}

/// The trusted host's `initialize`, with the whole Run configuration: the
/// credential digest, the operation set, unsandboxed launches
/// in scope, no terminals, and STDIO MCP grants arriving per call.
fn initialize(root: &Root) -> Value {
    json!({
        "ipc_version": 3,
        "device_id": DEVICE_ID,
        "credential_sha256": format!("{:x}", Sha256::digest(TOKEN)),
        "operations": OPERATIONS,
        "run": {
            "allow_unsandboxed": true,
            "enable_pty": false,
            "allow_http_mcp": false,
            "stdio_cwd": root.path,
        },
    })
}

/// The `authorization` member every reverse-lane request carries: the `ws`
/// transport, the product the lane is bound to, and the caller's own
/// authorization context — the id the Device derives the caller's identity
/// from. The observation methods take this same member to re-verify a
/// caller on every pull.
fn authorization(caller: &str) -> Value {
    json!({
        "stage": "device_dispatch",
        "transport": "ws",
        "auth_context": {
            "kind": "direct_device",
            "product_id": PRODUCT,
            "product_auth_version": "1",
            "product_key_version": "1",
            "authorization_context_id": caller,
        },
        "device_auth": {"scheme": "bearer", "credential": TOKEN},
    })
}

/// A envelope on the reverse lane.
fn envelope(caller: &str, id: &str, operation: &str, params: Value) -> Value {
    json!({
        "protocol_version": PROTOCOL_VERSION,
        "device_id": DEVICE_ID,
        "request_id": id,
        "operation": operation,
        "params": params,
        "authorization": authorization(caller),
    })
}

fn exec_params(root: &Root, command: &str) -> Value {
    json!({
        "root": root.path, "cwd": root.path, "command": command, "timeout_ms": 20_000,
        "max_output_bytes": 4096, "background_on_budget": false,
        "policy": {"apply_sandbox": false, "outside_sandbox": false},
    })
}

fn start_params(root: &Root, command: &str) -> Value {
    let mut params = exec_params(root, command);
    params["timeout_ms"] = json!(15);
    params["background_on_budget"] = json!(true);
    params["max_output_bytes"] = json!(0);
    params
}

fn log_follow(id: &str, offset: u64) -> Value {
    json!({"process_id": id, "offset": offset, "max_bytes": 4096, "wait_ms": 0, "follow": true})
}

fn rejected(reply: &Value, code: &str) {
    assert_eq!(reply["state"], "rejected", "{reply}");
    assert_eq!(reply["result_certainty"], "not_executed");
    assert_eq!(reply["error"]["code"], code, "{reply}");
}

fn completed(reply: &Value) -> Value {
    assert_eq!(reply["state"], "completed", "Device did not complete: {reply}");
    assert_eq!(reply["result_certainty"], "known");
    reply["result"].clone()
}

// ---- The Device ----

struct Device {
    child: Child,
    input: Option<ChildStdin>,
    output: ChildStdout,
    identity: Value,
    /// Each caller's own admission sample, taken from a `capabilities`
    /// receipt that caller obtained. A sample is signed for the caller it
    /// was issued to, so one caller's sample never admits another's request;
    /// every operation but a plain `capabilities` must carry one.
    samples: std::collections::HashMap<String, Value>,
}

impl Device {
    /// Start the standalone reverse child and bind it to one product and
    /// one Run. The first frame must be the `initialize`; its answer names
    /// the kind the Device promises.
    fn start(root: &Root) -> Self {
        let mut child = Command::new(BINARY)
            .arg("reverse-ipc")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let input = child.stdin.take();
        let output = child.stdout.take().unwrap();
        let mut device = Self { child, input, output, identity: Value::Null, samples: Default::default() };
        let bound = device.call("initialize", initialize(root));
        assert_eq!(bound["ipc_version"], 3, "{bound}");
        assert!(bound.get("kind").is_none());
        assert_eq!(bound["identity"]["device_id"], DEVICE_ID);
        device.identity = bound["identity"].clone();
        device
    }

    /// One control frame: `initialize` or an observation method. The reply
    /// is matched by the frame's own id.
    fn call(&mut self, method: &str, params: Value) -> Value {
        let id = format!("ctl-{}", uuid());
        let body = serde_json::to_vec(&json!({"id": id, "method": method, "params": params})).unwrap();
        self.send(&body);
        let reply = receive(&mut self.output);
        assert_eq!(reply["id"], id, "{reply}");
        assert!(reply.get("error").is_none(), "{method} was refused: {reply}");
        reply["result"].clone()
    }

    /// One `dispatch` frame carrying a envelope, and its receipt.
    ///
    /// Every operation but a plain `capabilities` carries the caller's own
    /// admission fields — the clock id, the sample id, and a deadline derived
    /// from the sample's own `device_sent_at` with the Device's own label
    /// arithmetic — exactly as the SDK's `makeAdmissionFields` produces them.
    /// Without them the Device refuses the request as unverifiable, so the
    /// sample is taken from a real `capabilities` receipt the caller obtained
    /// before its first admitted operation.
    fn dispatch(&mut self, caller: &str, operation: &str, params: Value) -> Value {
        let id = format!("req-{}", uuid());
        let mut envelope = envelope(caller, &id, operation, params);
        envelope["runtime_instance_id"] = self.identity["runtime_instance_id"].clone();
        if operation != "capabilities" {
            let sample = self.sample(caller);
            envelope["admission_clock_id"] = sample["clock_id"].clone();
            envelope["admission_sample_id"] = sample["sample_id"].clone();
            let deadline = anywhere_device_executor::http::admission_deadline(
                sample["device_sent_at"].as_str().unwrap(),
                30_000,
            )
            .expect("the Device's own label parses");
            envelope["admission_deadline_at"] = json!(deadline);
        }
        let body = serde_json::to_vec(&json!({"id": id, "method": "dispatch", "params": envelope})).unwrap();
        self.send(&body);
        let reply = receive(&mut self.output);
        assert_eq!(reply["id"], id, "{reply}");
        assert!(reply.get("error").is_none(), "{operation} was not dispatched: {reply}");
        reply["result"].clone()
    }

    /// The caller's admission sample, from a `capabilities` receipt issued to
    /// that caller when it has none yet. The sample is bound to the caller's
    /// identity, so it is asked for under the caller's own authorization.
    fn sample(&mut self, caller: &str) -> Value {
        if !self.samples.contains_key(caller) {
            let facts = completed(&self.dispatch(caller, "capabilities", json!({})));
            let clock = facts["admission_clock"].clone();
            assert!(clock["clock_id"].is_string(), "{clock}");
            assert!(clock["sample_id"].is_string(), "{clock}");
            assert!(clock["device_sent_at"].is_string(), "{clock}");
            self.samples.insert(caller.to_owned(), clock);
        }
        self.samples[caller].clone()
    }

    /// Run one operation to a completed result.
    fn run(&mut self, caller: &str, operation: &str, params: Value) -> Value {
        completed(&self.dispatch(caller, operation, params))
    }

    fn send(&mut self, body: &[u8]) {
        let mut input = self.input.as_mut().unwrap();
        frame(&mut input, body);
    }

    /// Close the private stream and wait for the Device to end on its own,
    /// which it must do within the reclamation bound and report as clean.
    fn finish(mut self) -> bool {
        drop(self.input.take());
        let ended = wait_for(REAP, || self.child.try_wait().unwrap().is_some());
        ended && matches!(self.child.try_wait().unwrap(), Some(status) if status.success())
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn uuid() -> String {
    let mut nonce = [0; 8];
    getrandom::fill(&mut nonce).unwrap();
    format!("{:016x}", u64::from_be_bytes(nonce))
}

// ---- The process table, asked directly ----

fn wait_for(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    condition()
}

/// The PowerShell that prints a marker and exits 0. Written the way DV-21
/// runs it: `-NonInteractive -Command` with the text the request carries.
fn marker(text: &str) -> String {
    format!("Write-Output '{text}'")
}

/// The PowerShell that prints one line, then idles until it is stopped.
fn linger(first: &str) -> String {
    format!("Write-Output '{first}'; Start-Sleep -Seconds 600")
}

// ---- The tests ----

/// The Run is promised only when it can be served: `initialize` answers
/// `kind: "run"`, and `capabilities` reports the Shell the probe selected,
/// no sandbox, and the operations the host put in scope.
///
/// @proves DV-02, DV-23
#[test]
// @scenario windows-device-shell@9eccc62aac11e19f
fn a_reverse_run_is_promised_with_the_real_shell_and_no_sandbox() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({}));
    assert!(facts.get("kind").is_none());
    let shell = facts["shell"].as_str().unwrap();
    assert!(
        shell.ends_with("powershell.exe") || shell.ends_with("pwsh.exe"),
        "DV-21 must have selected a PowerShell, got {shell}"
    );
    assert!(Path::new(shell).is_absolute(), "{shell}");
    assert_eq!(facts["sandbox"], "none", "{facts}");
    assert!(!facts["sandbox_reason"].as_str().unwrap().is_empty());
    assert!(facts.get("terminal_input_dedupe_window").is_none(), "{facts}");
    let info = &facts;
    assert_eq!(info["shell"], facts["shell"]);
    assert_eq!(info["shell_syntax"], facts["shell_syntax"]);
    assert!(!info["shell_syntax"].as_str().unwrap().is_empty());
    let log = device.dispatch(CALLER_A, "exec.log", json!({
        "original_request_id": "exec-with-no-observer",
        "output_observation_key": "0".repeat(64),
        "offset": 0,
        "max_bytes": 4096,
        "wait_ms": 0,
    }));
    assert_eq!(completed(&log)["status"], "unavailable");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

/// A real PowerShell command runs in the working directory the request
/// named, and the receipt reports what it printed and how it ended.
///
/// @proves DV-21
#[test]
fn a_powershell_command_runs_in_the_named_directory() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let started = Instant::now();
    let result = device.run(
        CALLER_A,
        "exec",
        exec_params(&root, &format!("Write-Output 'anywhere-reverse-exec'; (Get-Location).Path")),
    );
    assert!(started.elapsed() < PROMPT, "exec must not hang");
    assert_eq!(result["outcome"], "completed", "{result}");
    assert_eq!(result["exit_code"], 0, "{result}");
    assert_eq!(result["backgrounded"], false);
    let output = result["output"].as_str().unwrap();
    assert!(output.contains("anywhere-reverse-exec"), "{output}");
    assert!(output.contains(&root.path.to_string_lossy().to_string()), "{output}");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

/// @proves DV-21
#[test]
// @scenario windows-private-temporary@1991b7c07e98c4ff
// @scenario windows-device-shell@9eccc62aac11e19f
fn native_stdout_is_available_to_a_powershell_pipeline() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox": true}));
    assert_eq!(facts["sandbox"], "windows-acl-write", "{facts}");
    let command = r"& (Join-Path $env:SystemRoot 'System32\cmd.exe') /d /c 'echo ANYWHERE_NATIVE_STDOUT' | ForEach-Object { $_.Trim() }";
    let shell = facts["shell"].as_str().unwrap();
    let child_code = concat!(
        "$utf8 = [Text.UTF8Encoding]::new($false); ",
        "[Console]::InputEncoding = $utf8; [Console]::OutputEncoding = $utf8; ",
        "$line = [Console]::ReadLine(); [Console]::WriteLine($line)",
    );
    let encoded = STANDARD.encode(child_code.encode_utf16().flat_map(u16::to_le_bytes).collect::<Vec<_>>());
    let message = "中文 PowerShell Unicode pipeline round trip";
    let roundtrip = format!("'{message}' | & '{}' -NoLogo -NoProfile -NonInteractive -EncodedCommand {encoded}",
        shell.replace('\'', "''"));
    for sandboxed in [false, true] {
        let mut params = exec_params(&root, command);
        if sandboxed {
            params["policy"] = json!({
                "apply_sandbox": true,
                "outside_sandbox": false,
                "sandbox_paths": {"writable": [facts["directories"]["tmp"]]},
            });
        }
        let mut unicode = params.clone();
        unicode["command"] = json!(roundtrip);
        unicode["env"] = json!({"MSYSTEM":"MINGW64"});
        let result = device.run(CALLER_A, "exec", params);
        assert_eq!(result["exit_code"], 0, "sandboxed={sandboxed}: {result}");
        assert_eq!(result["output"].as_str().unwrap().trim(), "ANYWHERE_NATIVE_STDOUT");
        let result = device.run(CALLER_A, "exec", unicode);
        assert_eq!(result["exit_code"], 0, "sandboxed={sandboxed}: {result}");
        assert_eq!(result["output"].as_str().unwrap().trim(), message);
    }
    assert!(device.finish());
}

/// A sandboxed request is refused on a host that verifies none, and the
/// refusal is the Device's own verdict — never a silent unsandboxed run.
///
/// @proves DV-09
#[test]
// @scenario windows-sandbox-launch@209621cbf9727117
fn a_sandboxed_request_is_refused_not_downgraded() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let mut params = exec_params(&root, &marker("must-not-run"));
    params["policy"] = json!({"apply_sandbox": true, "outside_sandbox": false});
    rejected(&device.dispatch(CALLER_A, "exec", params), "DEVICE_UNSUPPORTED");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

/// An explicit probe measures the native restricted token and publishes the
/// full write-only capability. A read of existing facts doesn't probe.
#[test]
// @scenario rust-windows-sandbox-multiple-roots@310ae5990c117de3
fn a_native_probe_reports_the_complete_windows_sandbox_fact() {
    let root = Root::new();
    let mut device = Device::start(&root);
    assert_eq!(device.run(CALLER_A, "capabilities", json!({}))["sandbox"], "none");
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox":true}));
    assert_eq!(facts["sandbox"], "windows-acl-write", "{facts}");
    assert_eq!(facts["sandbox_features"], json!({
        "read_deny":false, "write_deny":false, "multiple_write_roots":true, "enforcement":"partial"
    }));
    assert_eq!(device.run(CALLER_A, "capabilities", json!({}))["sandbox_features"], facts["sandbox_features"]);
    assert!(device.finish());
}

#[test]
// @scenario rust-windows-sandbox-multiple-roots@310ae5990c117de3
// @scenario windows-sandbox-policy@5aa011810180c2d4
// @scenario windows-sandbox-launch@209621cbf9727117
fn a_probed_windows_sandbox_applies_to_foreground_and_background_commands() {
    let root = Root::new();
    for name in ["a", "b"] {
        std::fs::create_dir(root.path.join(name)).unwrap();
    }
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox": true}));
    assert_eq!(facts["sandbox"], "windows-acl-write", "{facts}");
    let tmp = facts["directories"]["tmp"].as_str().unwrap();
    let policy = |paths: Value| json!({
        "apply_sandbox":true, "outside_sandbox":false, "sandbox_paths":paths,
    });
    let request = |text, paths: Value| {
        let mut params = exec_params(&root, text);
        params["policy"] = policy(paths);
        params
    };
    let refused = device.dispatch(CALLER_A, "exec", request(
        "Set-Content rejected.txt ran", json!({"write_denied":["b"],"writable":["a"]})
    ));
    rejected(&refused, "DEVICE_UNSUPPORTED");
    assert!(!root.path.join("rejected.txt").exists());
    let result = device.run(CALLER_A, "exec", request(
        r"Set-Content -LiteralPath a\first.txt -Value first -ErrorAction Stop; Set-Content -LiteralPath b\first.txt -Value first -ErrorAction Stop",
        json!({"writable":["a","b",tmp]})
    ));
    assert_eq!(result["exit_code"], 0, "{result}");
    assert!(root.path.join(r"a\first.txt").is_file(), "{result}");
    assert!(root.path.join(r"b\first.txt").is_file(), "{result}");

    let mut params = start_params(&root,
        r"while (!(Test-Path -LiteralPath a\background-go)) { Start-Sleep -Milliseconds 20 }; Set-Content -LiteralPath a\next.txt -Value next -ErrorAction Stop; Get-Content -LiteralPath b\first.txt; Set-Content -LiteralPath b\next.txt -Value denied -ErrorAction Stop");
    params["policy"] = policy(json!({"writable":["a",tmp],"read_denied":["b"]}));
    let started = device.run(CALLER_A, "exec", params);
    std::fs::write(root.path.join(r"a\background-go"), b"").unwrap();
    let id = started["process_id"].as_str().unwrap();
    assert!(wait_for(PROMPT, || device.run(CALLER_A, "process.status", json!({"process_id":id}))["state"] != "running"));
    let log = device.run(CALLER_A, "process.log", json!({"process_id":id,"offset":0,"max_bytes":4096,"wait_ms":0,"follow":false}));
    let output = STANDARD.decode(log["data_b64"].as_str().unwrap()).unwrap();
    assert!(String::from_utf8_lossy(&output).contains("first"), "{log}");
    assert!(root.path.join(r"a\next.txt").is_file(), "{log}");
    assert!(!root.path.join(r"b\next.txt").exists(), "{log}");
    assert!(device.finish());
}

#[test]
fn a_restricted_background_process_retains_termination_after_its_leader_exits() {
    let root = Root::new();
    std::fs::write(root.path.join("restricted-child.cmd"), concat!(
        "@echo off\r\n",
        ">child-is-alive.txt echo child\r\n",
        "\"%SystemRoot%\\System32\\PING.exe\" -n 31 127.0.0.1 >nul\r\n",
    )).unwrap();
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox":true}));
    assert_eq!(facts["sandbox"], "windows-acl-write");
    let command = "while (!(Test-Path -LiteralPath background-go)) { Start-Sleep -Milliseconds 20 }; Write-Output ('fixture-leader=' + $PID); Start-Process -FilePath $env:COMSPEC -ArgumentList '/d','/c','restricted-child.cmd' -WorkingDirectory (Get-Location).Path -NoNewWindow -ErrorAction Stop; exit 0";
    let mut params = start_params(&root, command);
    params["policy"] = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":[".",facts["directories"]["tmp"]]}});
    let started = device.run(CALLER_A, "exec", params);
    std::fs::write(root.path.join("background-go"), b"").unwrap();
    let id = started["process_id"].as_str().unwrap();
    let alive = wait_for(Duration::from_secs(10), || root.path.join("child-is-alive.txt").is_file());
    let log = device.run(CALLER_A, "process.log", json!({"process_id":id,"offset":0,"max_bytes":4096,"wait_ms":2000,"follow":false}));
    let output = String::from_utf8(STANDARD.decode(log["data_b64"].as_str().unwrap()).unwrap()).unwrap();
    assert!(alive, "the restricted descendant never marked readiness: {output}");
    let leader: u32 = output.lines().find_map(|line| line.strip_prefix("fixture-leader="))
        .expect("PowerShell reported the leader PID").parse().unwrap();
    let tasklist = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join(r"System32\tasklist.exe");
    assert!(wait_for(Duration::from_secs(10), || {
        let result = Command::new(&tasklist).args(["/NH", "/FO", "CSV", "/FI", &format!("PID eq {leader}")]).output().unwrap();
        assert!(result.status.success());
        !String::from_utf8_lossy(&result.stdout).contains(&format!("\",\"{leader}\",\""))
    }), "the leader must exit before the caller tries to terminate the tree");
    // Observe for longer than the former post-leader drain window: publishing
    // an exit during this window would strand a still-running descendant.
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        let status = device.run(CALLER_A, "process.status", json!({"process_id":id}));
        assert_eq!(status["state"], "running", "{status}");
        std::thread::sleep(Duration::from_millis(50));
    }
    let stopped = device.run(CALLER_A, "process.terminate", json!({"process_id":id}));
    assert_eq!(stopped["status"], "stopped", "{stopped}");
    assert_eq!(stopped["terminated"], true);
    assert!(device.finish());
}

#[test]
// @scenario windows-sandbox-launch@209621cbf9727117
fn a_restricted_launch_validates_original_root_spellings_before_granting() {
    let root = Root::new();
    let first = root.path.join("中文 allowed");
    let second = root.path.join("quoted's path");
    let target = root.path.join("target");
    let nested = target.join("nested");
    for path in [&first, &second, &target, &nested] {
        std::fs::create_dir(path).unwrap();
    }
    let system = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
    let junction = Command::new(system.join("cmd.exe"))
        .current_dir(&root.path)
        .args(["/d", "/c", "mklink", "/J", "linked", "target"])
        .output().unwrap();
    assert!(junction.status.success(), "{junction:?}");
    let read_acl = |path: &Path| {
        let result = Command::new(system.join("icacls.exe")).arg(path).output().unwrap();
        assert!(result.status.success(), "{result:?}");
        result.stdout
    };
    let first_acl = read_acl(&first);
    let linked_acl = read_acl(&target);
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox": true}));
    assert_eq!(facts["sandbox"], "windows-acl-write", "{facts}");
    let temp = facts["directories"]["tmp"].as_str().unwrap();
    let drive = root.path.ancestors().last().unwrap().to_str().unwrap();
    let rejected_roots = [r"linked", r"linked\nested", r"linked\..\target", "tar*", drive, r"\\localhost\synthetic-sandbox-share\"];
    for invalid in rejected_roots {
        let mut params = exec_params(&root, "Set-Content launched.txt unexpected -ErrorAction Stop");
        params["policy"] = json!({"apply_sandbox":true,"outside_sandbox":false,
            "sandbox_paths":{"writable":[first,invalid,temp]}});
        let refusal = device.dispatch(CALLER_A, "exec", params);
        assert_eq!(refusal["state"], "rejected", "{invalid}: {refusal}");
        assert_eq!(refusal["result_certainty"], "not_executed", "{invalid}: {refusal}");
        assert!(!root.path.join("launched.txt").exists(), "{invalid}");
        assert_eq!(read_acl(&first), first_acl, "{invalid}");
        assert_eq!(read_acl(&target), linked_acl, "{invalid}");
    }

    // The native launcher must reject a declared root that names a junction
    // before applying any grant, including when the policy uses dot.
    let mut alias = exec_params(&root, "Set-Content launched.txt unexpected -ErrorAction Stop");
    alias["root"] = json!(root.path.join("linked"));
    alias["policy"] = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":[first,".",temp]}});
    let refusal = device.dispatch(CALLER_A, "exec", alias);
    assert_eq!(refusal["state"], "rejected", "{refusal}");
    assert_eq!(refusal["result_certainty"], "not_executed", "{refusal}");
    assert!(!root.path.join("launched.txt").exists());
    assert_eq!(read_acl(&first), first_acl);
    assert_eq!(read_acl(&target), linked_acl);

    let mut valid = exec_params(&root, concat!(
        "Set-Content -LiteralPath '中文 allowed/one.txt' -Value '你好' -ErrorAction Stop; ",
        "Set-Content -LiteralPath 'quoted''s path/two.txt' -Value 'second' -ErrorAction Stop; ",
        "Write-Output '中文 launcher fixture'",
    ));
    valid["policy"] = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":[first,second,temp]}});
    let executed = device.run(CALLER_A, "exec", valid);
    assert_eq!(executed["exit_code"], 0, "{executed}");
    assert!(executed["output"].as_str().unwrap().contains("中文 launcher fixture"));
    assert!(first.join("one.txt").is_file());
    assert_eq!(std::fs::read_to_string(second.join("two.txt")).unwrap().trim(), "second");
    let notice = Command::new(BINARY).arg("sandbox-notice").output().unwrap();
    assert!(notice.status.success());
    assert_eq!(String::from_utf8(notice.stdout).unwrap(), include_str!("../../device-job-windows/NOTICE"));
    assert!(device.finish());
}

#[test]
// @scenario windows-private-temporary@1991b7c07e98c4ff
fn each_windows_device_owns_its_private_temp_and_each_command_needs_write_authority() {
    struct TempMarker(PathBuf);
    impl Drop for TempMarker {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(self.0.join("private-marker.txt"));
            let _ = std::fs::remove_dir(&self.0);
        }
    }

    let root = Root::new();
    let alternate_root = root.path.join("nested-view");
    let user_temp = root.path.join("caller-temp");
    for folder in [&alternate_root, &user_temp] {
        std::fs::create_dir(folder).unwrap();
    }
    let mut first = Device::start(&root);
    let mut second = Device::start(&root);
    let facts = first.run(CALLER_A, "capabilities", json!({"probe_sandbox":true}));
    assert_eq!(facts["sandbox"], "windows-acl-write", "{facts}");
    let temp = PathBuf::from(facts["directories"]["tmp"].as_str().unwrap());
    let second_facts = second.run(CALLER_A, "capabilities", json!({}));
    let second_temp = PathBuf::from(second_facts["directories"]["tmp"].as_str().unwrap());
    assert!(temp.is_absolute() && second_temp.is_absolute());
    assert_ne!(temp, second_temp);
    assert_ne!(temp, std::env::temp_dir());
    assert_ne!(second_temp, std::env::temp_dir());
    assert!(temp.is_dir() && second_temp.is_dir());

    let policy = |writable: Value| json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":writable}});
    let mut defaults = exec_params(&root, concat!(
        "Write-Output $env:TEMP; Write-Output $env:TMP; ",
        "Write-Output $env:ANYWHERE_FIXTURE_MESSAGE; ",
        "Set-Content -LiteralPath (Join-Path $env:TEMP 'private-marker.txt') -Value fixture -ErrorAction Stop",
    ));
    defaults["root"] = json!(alternate_root);
    defaults["cwd"] = json!(alternate_root);
    defaults["env"] = json!({"ANYWHERE_FIXTURE_MESSAGE":"中文 临时目录"});
    defaults["policy"] = policy(json!([temp]));
    let marker = TempMarker(temp.clone());
    let default = first.run(CALLER_A, "exec", defaults);
    assert_eq!(default["exit_code"], 0, "{default}");
    assert_eq!(default["output"].as_str().unwrap().lines().map(str::trim).collect::<Vec<_>>(),
        [temp.to_str().unwrap(), temp.to_str().unwrap(), "中文 临时目录"]);
    assert_eq!(std::fs::read_to_string(temp.join("private-marker.txt")).unwrap().trim(), "fixture");

    let override_command = concat!(
        "Write-Output $env:TEMP; Write-Output $env:TMP; ",
        "Set-Content -LiteralPath (Join-Path $env:TMP 'caller-marker.txt') -Value fixture -ErrorAction Stop",
    );
    let mut overridden = exec_params(&root, override_command);
    overridden["env"] = json!({"TEMP":user_temp,"tmp":user_temp});
    overridden["policy"] = policy(json!([user_temp]));
    let granted = first.run(CALLER_A, "exec", overridden.clone());
    assert_eq!(granted["exit_code"], 0, "{granted}");
    assert_eq!(granted["output"].as_str().unwrap().lines().map(str::trim).collect::<Vec<_>>(),
        [user_temp.to_str().unwrap(), user_temp.to_str().unwrap()]);
    let caller_marker = user_temp.join("caller-marker.txt");
    std::fs::remove_file(&caller_marker).unwrap();
    overridden["policy"] = policy(json!([]));
    let denied = first.run(CALLER_A, "exec", overridden);
    assert_ne!(denied["exit_code"], 0, "{denied}");
    assert!(!caller_marker.exists());

    let mut overwrite = exec_params(&root, "Set-Content -LiteralPath (Join-Path $env:TEMP 'private-marker.txt') -Value denied -ErrorAction Stop");
    overwrite["policy"] = policy(json!([user_temp]));
    let narrowed = first.run(CALLER_A, "exec", overwrite);
    assert_ne!(narrowed["exit_code"], 0, "{narrowed}");
    assert_eq!(std::fs::read_to_string(temp.join("private-marker.txt")).unwrap().trim(), "fixture");

    let mut collides = exec_params(&root, "Set-Content untrusted-env-ran.txt denied -ErrorAction Stop");
    collides["env"] = json!({"PSModulePath":user_temp});
    collides["policy"] = policy(json!([root.path,temp]));
    rejected(&first.dispatch(CALLER_A, "exec", collides), "INVALID_ARGUMENT");
    assert!(!root.path.join("untrusted-env-ran.txt").exists());

    assert!(second.finish());
    assert!(!second_temp.exists(), "the closed Device retires its empty private temp");
    assert!(first.finish());
    assert!(temp.join("private-marker.txt").is_file(), "the closed Device preserves a nonempty temp");
    drop(marker);
}

fn process_is_live(pid: u32) -> bool {
    let tasklist = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join(r"System32\tasklist.exe");
    let output = Command::new(tasklist)
        .args(["/NH", "/FO", "CSV", "/FI", &format!("PID eq {pid}")])
        .output().unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8_lossy(&output.stdout).contains(&format!("\",\"{pid}\",\""))
}

// @scenario windows-sandbox-lifecycle@2c13e37220a8ccc1
#[test]
fn restricted_reverse_lifecycle_delivers_stdin_eof_and_stops_a_foreground_timeout() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox":true}));
    assert_eq!(facts["sandbox"], "windows-acl-write");
    let policy = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":[root.path,facts["directories"]["tmp"]]}});
    let read_eof = "$line = [Console]::ReadLine(); if ($null -ne $line) { exit 2 }; Write-Output 'fixture-stdin-eof'; ";
    let mut params = exec_params(&root, read_eof);
    params["policy"] = policy.clone();
    params["timeout_ms"] = json!(5000);
    let end = device.run(CALLER_A, "exec", params);
    assert_eq!(end["exit_code"], 0, "{end}");
    assert!(end["output"].as_str().unwrap().contains("fixture-stdin-eof"), "{end}");

    let command = format!("{read_eof} Set-Content timeout.pid $PID -ErrorAction Stop; Start-Sleep -Seconds 45");
    let mut params = exec_params(&root, &command);
    params["policy"] = policy;
    params["timeout_ms"] = json!(3000);
    let end = device.run(CALLER_A, "exec", params);
    assert_eq!(end["timed_out"], true, "{end}");
    assert_eq!(end["backgrounded"], false, "{end}");
    assert!(end["output"].as_str().unwrap().contains("fixture-stdin-eof"), "{end}");
    let pid = std::fs::read_to_string(root.path.join("timeout.pid")).unwrap().trim().parse().unwrap();
    assert!(!process_is_live(pid), "the timed-out command must have exited when the reply arrives");
    assert!(device.finish());
}

// @scenario windows-sandbox-lifecycle@2c13e37220a8ccc1
#[test]
fn restricted_reverse_lifecycle_reaps_only_managed_processes_on_device_eof() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let facts = device.run(CALLER_A, "capabilities", json!({"probe_sandbox":true}));
    assert_eq!(facts["sandbox"], "windows-acl-write");
    let policy = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":[root.path,facts["directories"]["tmp"]]}});
    let command = |name| format!(concat!(
        "$line = [Console]::ReadLine(); if ($null -ne $line) {{ exit 2 }}; ",
        "Set-Content {}.pid $PID -ErrorAction Stop; ",
        "$deadline = (Get-Date).AddSeconds(45); ",
        "while (!(Test-Path release.txt) -and (Get-Date) -lt $deadline) {{ Start-Sleep -Milliseconds 50 }}",
    ), name);
    let read_pid = |name| {
        let mut pid = None;
        assert!(wait_for(PROMPT, || {
            pid = std::fs::read_to_string(root.path.join(format!("{name}.pid"))).ok()
                .filter(|text| text.ends_with('\n')).and_then(|text| text.trim().parse().ok());
            pid.is_some()
        }), "{name} did not receive stdin EOF and become ready");
        pid.unwrap()
    };
    let start_managed = |device: &mut Device, name| {
        let mut params = exec_params(&root, &command(name));
        params["policy"] = policy.clone();
        params["timeout_ms"] = json!(300);
        params["background_on_budget"] = json!(true);
        let moved = device.run(CALLER_A, "exec", params);
        assert_eq!(moved["outcome"], "backgrounded", "{moved}");
        assert_eq!(moved["reason"], "budget", "{moved}");
        (moved["process_id"].as_str().unwrap().to_owned(), read_pid(name))
    };
    let (stopping, stopped_pid) = start_managed(&mut device, "explicit-stop");
    let stopped = device.run(CALLER_A, "process.terminate", json!({"process_id":stopping}));
    assert_eq!(stopped["status"], "stopped", "{stopped}");
    let ended = device.run(CALLER_A, "process.wait", json!({"process_id":stopping}));
    assert_eq!(ended["terminated"], true, "{ended}");
    assert_eq!(device.run(CALLER_A, "process.wait", json!({"process_id":stopping})), ended);
    let repeated = device.run(CALLER_A, "process.terminate", json!({"process_id":stopping}));
    assert_eq!(repeated["status"], "already_ended", "{repeated}");
    assert!(!process_is_live(stopped_pid));

    let (managed, managed_pid) = start_managed(&mut device, "managed");
    let follow = device.run(CALLER_A, "process.log", log_follow(&managed, 0));
    let stream = follow["stream_id"].as_str().unwrap();
    let cancelled = device.call("observe_cancel", json!({"stream_id":stream,"authorization":authorization(CALLER_A)}));
    assert_eq!(cancelled, json!({"ok":true}));
    assert!(process_is_live(managed_pid), "cancelling observation must preserve the process");
    assert!(device.finish());
    assert!(!process_is_live(managed_pid), "Device EOF must reap the managed process");
}

/// A background process is started, then followed: `process.log` with
/// `follow` opens an observation bound to the caller, `observe_next`
/// delivers its data, and the end comes once the process has been stopped
/// and confirmed gone.
///
/// @proves DV-32, DV-07
#[test]
fn a_background_process_is_followed_to_its_end() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let started = device.run(CALLER_A, "exec", start_params(&root, &linger("anywhere-bg-first")));
    let id = started["process_id"].as_str().unwrap().to_owned();
    assert!(id.starts_with("lp-"), "{started}");

    let opened = device.run(CALLER_A, "process.log", log_follow(&id, 0));
    assert_eq!(opened["mode"], "follow", "{opened}");
    let stream = opened["stream_id"].as_str().unwrap().to_owned();
    assert!(stream.starts_with("proc-observation-"), "{stream}");

    let authorized = authorization(CALLER_A);
    assert_eq!(device.call("observe_authorize", json!({"stream_id": stream, "authorization": authorized})), json!({"ok": true}));

    // Data first, then — once the process is stopped and confirmed gone —
    // the end. The Device may deliver the first line in one or more events.
    let mut saw_data = false;
    let mut saw_end = false;
    let deadline = Instant::now() + PROMPT;
    let mut terminated = false;
    while Instant::now() < deadline && !saw_end {
        let pulled = device.call("observe_next", json!({"stream_id": stream, "authorization": authorized}));
        let Some(event) = pulled["event"].as_object() else { continue };
        match event["kind"].as_str().unwrap() {
            "data" => {
                saw_data = true;
                let bytes = STANDARD.decode(event["data_b64"].as_str().unwrap()).unwrap();
                assert!(String::from_utf8_lossy(&bytes).contains("anywhere-bg-first"), "{event:?}");
            }
            "gap" => {}
            "end" => saw_end = true,
            other => panic!("unexpected event kind {other}: {event:?}"),
        }
        if saw_data && !terminated {
            let stopped = device.run(CALLER_A, "process.terminate", json!({"process_id": id}));
            assert_eq!(stopped["status"], "stopped", "{stopped}");
            assert_eq!(stopped["terminated"], true, "{stopped}");
            terminated = true;
        }
    }
    assert!(saw_data, "the first line must arrive");
    assert!(saw_end, "the end must arrive after the stop");
    // The owner still reads the record after the end, and the end it reads
    // is the stop it asked for. The receipt names no pid, so liveness is
    // not asked of the process table here: the terminate receipt's `stopped`
    // is the Device's own confirmation that the tree is gone.
    let status = device.run(CALLER_A, "process.status", json!({"process_id": id}));
    assert_eq!(status["state"], "stopped", "{status}");
    assert_eq!(status["terminated"], true, "{status}");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

/// Every process belongs to the caller that started it. Another caller of
/// the same product — another authorization context — is answered
/// `PROCESS_NOT_FOUND` for status, log, wait and terminate, exactly as an
/// unknown id is; its `observe_authorize` and `observe_cancel` reach nothing
/// of the first caller's.
///
/// @proves DV-28, DV-32
#[test]
fn a_process_belongs_to_the_caller_that_started_it() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let started = device.run(CALLER_A, "exec", start_params(&root, &linger("anywhere-owned")));
    let id = started["process_id"].as_str().unwrap().to_owned();
    let opened = device.run(CALLER_A, "process.log", log_follow(&id, 0));
    let stream = opened["stream_id"].as_str().unwrap().to_owned();

    // The owner reads it.
    let status = device.run(CALLER_A, "process.status", json!({"process_id": id}));
    assert_eq!(status["state"], "running", "{status}");

    // Another caller of the same product is told the process was not found —
    // the same answer an unknown id gets, so nothing about it is revealed.
    for operation in ["process.status", "process.wait", "process.log", "process.terminate"] {
        let params = if operation == "process.log" {
            json!({"process_id": id, "offset": 0, "max_bytes": 16, "wait_ms": 0, "follow": false})
        } else {
            json!({"process_id": id})
        };
        let theirs = device.dispatch(CALLER_B, operation, params.clone());
        rejected(&theirs, "PROCESS_NOT_FOUND");
        // The same request for an id that was never issued: the two answers
        // must be the same in code and detail, so the refusal reveals nothing.
        let mut unknown_params = params;
        unknown_params["process_id"] = json!("lp-00000000000000000000000000000000");
        let unknown = device.dispatch(CALLER_B, operation, unknown_params);
        rejected(&unknown, "PROCESS_NOT_FOUND");
        assert_eq!(theirs["error"]["code"], unknown["error"]["code"], "{operation}");
        assert_eq!(theirs["error"]["detail"], unknown["error"]["detail"], "{operation}");
    }
    // Another caller's observation of it is not authorized, and its cancel
    // reaches nothing. A refusal on an observation method is the control
    // frame's own `error` member, not a receipt.
    let foreign = authorization(CALLER_B);
    let refused = device.call_raw("observe_authorize", json!({"stream_id": stream, "authorization": foreign}));
    assert_eq!(refused["error"]["code"], "PERMISSION_DENIED", "{refused}");
    assert!(refused.get("result").is_none(), "{refused}");
    let refused = device.call_raw("observe_cancel", json!({"stream_id": stream, "authorization": foreign}));
    assert_eq!(refused["error"]["code"], "PERMISSION_DENIED", "{refused}");
    // The owner's own authorization still holds, and the owner — with
    // the private observation control — retires its own observation.
    assert_eq!(
        device.call("observe_authorize", json!({"stream_id": stream, "authorization": authorization(CALLER_A)})),
        json!({"ok": true})
    );
    assert_eq!(
        device.call("observe_cancel", json!({"stream_id": stream, "authorization": authorization(CALLER_A)})),
        json!({"ok": true})
    );
    // Retired: the owner's own authorization no longer finds it either.
    let gone = device.call_raw("observe_authorize", json!({"stream_id": stream, "authorization": authorization(CALLER_A)}));
    assert_eq!(gone["error"]["code"], "PERMISSION_DENIED", "{gone}");

    let stopped = device.run(CALLER_A, "process.terminate", json!({"process_id": id}));
    assert_eq!(stopped["status"], "stopped", "{stopped}");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

/// A command moved to the background keeps its caller: an `exec` that spent
/// its budget under `background_on_budget` is handed over as a process that
/// belongs to the caller that ran it, and to no one else.
///
/// @proves DV-07, DV-28
#[test]
fn a_command_moved_to_the_background_keeps_its_caller() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let mut params = exec_params(&root, "Start-Sleep -Seconds 600");
    params["timeout_ms"] = json!(1500);
    params["background_on_budget"] = json!(true);
    let moved = device.run(CALLER_A, "exec", params);
    assert_eq!(moved["outcome"], "backgrounded", "{moved}");
    assert_eq!(moved["reason"], "budget", "{moved}");
    let id = moved["process_id"].as_str().unwrap().to_owned();

    let status = device.run(CALLER_A, "process.status", json!({"process_id": id}));
    assert_eq!(status["state"], "running", "{status}");
    rejected(&device.dispatch(CALLER_B, "process.status", json!({"process_id": id})), "PROCESS_NOT_FOUND");
    rejected(&device.dispatch(CALLER_B, "process.terminate", json!({"process_id": id})), "PROCESS_NOT_FOUND");

    let stopped = device.run(CALLER_A, "process.terminate", json!({"process_id": id}));
    assert_eq!(stopped["status"], "stopped", "{stopped}");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

// @proves DV-07 DV-19
#[test]
fn windows_reclaims_the_promoted_job_when_the_device_process_exits() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let mut params = exec_params(&root, concat!(
        "Set-Content managed.pid $PID -ErrorAction Stop; ",
        "$deadline = (Get-Date).AddSeconds(45); ",
        "while (!(Test-Path release.txt) -and (Get-Date) -lt $deadline) { Start-Sleep -Milliseconds 50 }",
    ));
    params["timeout_ms"] = json!(300);
    params["background_on_budget"] = json!(true);
    let moved = device.run(CALLER_A, "exec", params);
    assert_eq!(moved["outcome"], "backgrounded", "{moved}");
    let mut pid = None;
    assert!(wait_for(PROMPT, || {
        pid = std::fs::read_to_string(root.path.join("managed.pid")).ok()
            .and_then(|text| text.trim().parse().ok());
        pid.is_some()
    }), "the promoted command must have started");
    let pid = pid.unwrap();
    assert!(process_is_live(pid));

    // Terminate only our fixture Device, bypassing its graceful shutdown.
    // Keep the script bounded and release it even when reclamation fails.
    device.child.kill().unwrap();
    device.child.wait().unwrap();
    let reclaimed = wait_for(REAP, || !process_is_live(pid));
    std::fs::write(root.path.join("release.txt"), b"").unwrap();
    assert!(reclaimed, "closing the Device's Job handle must reclaim the promoted command");
}

/// The host's own cleanup — `observe_detach`, with no caller to verify —
/// retires the observation the lane opened and reports `ok`; a second detach
/// of the same stream is still `ok` (nothing of anyone's is touched).
///
/// @proves DV-28
#[test]
fn the_host_cleanup_detaches_the_lanes_observation() {
    let root = Root::new();
    let mut device = Device::start(&root);
    let started = device.run(CALLER_A, "exec", start_params(&root, &linger("anywhere-detach")));
    let id = started["process_id"].as_str().unwrap().to_owned();
    let opened = device.run(CALLER_A, "process.log", log_follow(&id, 0));
    let stream = opened["stream_id"].as_str().unwrap().to_owned();
    assert_eq!(device.call("observe_detach", json!({"stream_id": stream})), json!({"ok": true}));
    assert_eq!(device.call("observe_detach", json!({"stream_id": stream})), json!({"ok": true}));
    let stopped = device.run(CALLER_A, "process.terminate", json!({"process_id": id}));
    assert_eq!(stopped["status"], "stopped", "{stopped}");
    assert!(device.finish(), "the Device must end cleanly on host EOF");
}

impl Device {
    /// One observation method whose reply may be a refusal: the envelope's
    /// `error` is returned as-is, so a test can read its code.
    fn call_raw(&mut self, method: &str, params: Value) -> Value {
        let id = format!("ctl-{}", uuid());
        let body = serde_json::to_vec(&json!({"id": id, "method": method, "params": params})).unwrap();
        self.send(&body);
        let reply = receive(&mut self.output);
        assert_eq!(reply["id"], id, "{reply}");
        reply
    }
}
