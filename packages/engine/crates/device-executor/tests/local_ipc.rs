use anywhere_device_executor::local_ipc::PROTOCOL_VERSION;
use std::{
    fs,
    io::{self, Cursor, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use anywhere_device_executor::local_ipc::{
    LocalDevice, MAX_FILE_BYTES, MAX_FILE_WRITE_BYTES, MAX_FRAME_BYTES, SessionError,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[path = "local_ipc/asset_publication.rs"]
mod asset_publication;
#[cfg(target_os = "macos")]
#[path = "local_ipc/background.rs"]
mod background;
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "local_ipc/mcp.rs"]
mod mcp;
#[cfg(target_os = "macos")]
#[path = "local_ipc/processes.rs"]
mod processes;
#[cfg(target_os = "macos")]
#[path = "local_ipc/sandbox_macos.rs"]
mod sandbox_macos;
#[cfg(target_os = "macos")]
#[path = "local_ipc/terminal_follow.rs"]
mod terminal_follow;
#[cfg(target_os = "macos")]
#[path = "local_ipc/terminal_prompt.rs"]
mod terminal_prompt;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[path = "local_ipc/yield_control.rs"]
mod yield_control;

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[path = "local_ipc/chunked_append.rs"]
mod chunked_append;

#[cfg(windows)]
#[path = "local_ipc/windows_files.rs"]
mod windows_files;

#[cfg(unix)]
#[path = "local_ipc/filesystem_posix.rs"]
mod filesystem_posix;

fn device_binary() -> PathBuf {
    let Some(path) = std::env::var_os("ANYWHERE_TEST_DEVICE_BIN") else {
        return PathBuf::from(env!("CARGO_BIN_EXE_anywhere-device"));
    };
    let path = PathBuf::from(path);
    assert!(path.is_absolute(), "ANYWHERE_TEST_DEVICE_BIN must be absolute");
    path
}

fn child() -> Command {
    let mut command = Command::new(device_binary());
    command
        .arg("local-ipc")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    command
}

/// Serialize device launches across the whole test process. On macOS the
/// standard library creates a `Stdio::piped()` pipe with `pipe(2)` and then
/// sets `FIOCLEX` in a separate call (this host has no `pipe2`), so a second
/// test thread that forks a device in between inherits the still-inheritable
/// ends. A descendant that keeps such an end open (a backgrounded `sleep`
/// outlives its launcher by design) then holds the write end of another
/// test's device-stdin pipe and delays that session's EOF by its own
/// lifetime, which is exactly the ~10s stall this fixture used to flake on.
/// One process-wide spawn lock removes the concurrent-fork window.
pub(crate) fn spawn_locked(command: &mut Command) -> Child {
    static SPAWN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = SPAWN_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    command.spawn().unwrap()
}

struct Process {
    child: Child,
    input: Option<ChildStdin>,
    output: ChildStdout,
    ready: Value,
}

impl Process {
    fn start() -> Self {
        Self::from_command(child())
    }

    fn from_command(mut command: Command) -> Self {
        // Avoid a burst of dozens of PowerShell/ConPTY probes during fixture
        // startup. Requests within and across ready bindings still overlap.
        #[cfg(windows)]
        let _starting = {
            static STARTING: std::sync::Mutex<()> = std::sync::Mutex::new(());
            STARTING.lock().unwrap_or_else(|error| error.into_inner())
        };
        let mut child = spawn_locked(&mut command);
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
        self.exchange_with_page(id, operation, params, None)
    }

    fn exchange_with_page(
        &mut self,
        id: &str,
        operation: &str,
        params: Value,
        page: Option<Value>,
    ) -> Value {
        let mut request = request(
            self.ready["runtime_instance_id"].as_str().unwrap(),
            id,
            operation,
            params,
        );
        if let Some(page) = page {
            request["page"] = page;
        }
        self.send_raw(&serde_json::to_vec(&request).unwrap());
        let response = receive(&mut self.output);
        assert!(response.get("device_id").is_none());
        assert_eq!(
            response["runtime_instance_id"],
            self.ready["runtime_instance_id"]
        );
        assert_eq!(response["request_id"], id);
        assert_eq!(response["operation"], operation);
        response
    }

    fn file_mutation(&mut self, id: &str, action: &str, mut params: Value) -> Value {
        let root = params.as_object_mut().unwrap().remove("root").unwrap();
        params["action"] = json!(action);
        self.exchange(id, "exec", json!({"root": root, "file_mutation": params}))
    }

    fn send_raw(&mut self, body: &[u8]) {
        frame(self.input.as_mut().unwrap(), body);
    }

    fn finish(mut self, success: bool) {
        drop(self.input.take());
        assert_eq!(self.child.wait().unwrap().success(), success);
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn frame(mut output: impl Write, body: &[u8]) {
    output
        .write_all(&(body.len() as u32).to_be_bytes())
        .unwrap();
    output.write_all(body).unwrap();
    output.flush().unwrap();
}

fn receive(input: impl Read) -> Value {
    try_receive(input).unwrap()
}

fn try_receive(mut input: impl Read) -> io::Result<Value> {
    let mut prefix = [0; 4];
    input.read_exact(&mut prefix)?;
    let size = u32::from_be_bytes(prefix) as usize;
    assert!((1..=MAX_FRAME_BYTES).contains(&size));
    let mut body = vec![0; size];
    input.read_exact(&mut body)?;
    serde_json::from_slice(&body).map_err(io::Error::other)
}

/// The five-key identity projection every ordinary v2 request copies from the
/// producer's own validated auth context. The Device does not re-verify it, but
/// it must be present and shaped as the contract declares.
fn identity() -> Value {
    json!({"kind": "agent_session", "product_id": "prod", "session_id": "sess",
           "agent_id": "main", "authorization_context_id": null})
}

/// One ordinary frame. `observation.next` keeps the narrow `local-observation`
/// frame and is therefore the one operation this helper sends without an
/// identity, so call sites do not have to remember the exception.
fn request(runtime: &str, id: &str, operation: &str, params: Value) -> Value {
    let mut frame = json!({
        "protocol_version": PROTOCOL_VERSION, "runtime_instance_id": runtime,
        "request_id": id, "operation": operation, "params": params,
    });
    if !matches!(operation, "observation.next" | "observation.close") {
        frame["auth_identity"] = identity();
    }
    frame
}

fn write_params(root: &Path, path: &str, data_b64: &str) -> Value {
    json!({"root": root, "path": path, "data_b64": data_b64})
}

fn assert_outcome(reply: &Value, state: &str, certainty: &str, code: Option<&str>) {
    assert_eq!(reply["state"], state, "{reply}");
    assert_eq!(reply["result_certainty"], certainty);
    assert_eq!(reply["error"]["code"].as_str(), code);
    assert_eq!(reply.get("result").is_some(), state == "completed");
    if state != "completed" {
        assert!(reply.get("page").is_none());
    }
}

#[test]
fn rejects_removed_startup_policy_arguments() {
    for flag in ["--access", "--host-policy-file"] {
        let failure = child().args([flag, "fixture"]).output().unwrap();
        assert!(!failure.status.success());
        assert!(failure.stdout.is_empty());
    }
}

// @scenario execution-outcome-edges@e2b51916ca5de7d8
#[test]
// @scenario device-capability-gates@abe5ffed9399ebab
fn announces_the_identity_and_local_environment_facts() {
    let proc = Process::start();
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../device-protocol/contracts/manifest.json"
    ))
    .unwrap();
    assert_eq!(proc.ready["type"], "ready");
    // Pairing is decided by the two versions and nothing else (DV-26): each is the
    // manifest's own value, and the ready frame carries no digest of any contract.
    assert_eq!(proc.ready["ipc_version"], manifest["local_ipc_version"]);
    assert_eq!(proc.ready["ipc_version"], anywhere_device_executor::local_ipc::IPC_VERSION);
    assert_eq!(manifest["protocol_version"], PROTOCOL_VERSION);
    assert_eq!(proc.ready["protocol_version"], manifest["protocol_version"]);
    for digest in ["contract_digest", "local_frame_digest"] {
        assert!(proc.ready.get(digest).is_none(), "the ready frame names {digest}: {}", proc.ready);
    }
    assert_eq!(proc.ready["runtime_version"], env!("CARGO_PKG_VERSION"));
    assert!(proc.ready.get("device_id").is_none());
    assert_eq!(
        proc.ready["runtime_instance_id"].as_str().unwrap().len(),
        32
    );
    assert!(proc.ready.get("operations").is_none());
    let terminals_follow = proc.ready["terminal_follow"].as_bool().unwrap();
    if cfg!(target_os = "macos") {
        assert!(terminals_follow, "the macOS terminal probe must pass");
    }
    if proc.ready.get("shell").is_some() {
        let shell = proc.ready["shell"].as_str().expect("exec requires a Shell path");
        let syntax = proc.ready["shell_syntax"].as_str().expect("exec requires Shell syntax");
        #[cfg(unix)]
        {
            assert_eq!(shell, "/bin/sh");
            assert_eq!(syntax, "Native /bin/sh syntax; command arguments are passed with -c.");
        }
        #[cfg(windows)]
        {
            let interpreter = std::path::Path::new(shell).file_name().unwrap().to_str().unwrap();
            assert!(matches!(interpreter.to_ascii_lowercase().as_str(), "powershell.exe" | "pwsh.exe"));
            assert!(syntax.contains("PowerShell"));
        }
    } else {
        assert!(proc.ready.get("shell").is_none());
        assert!(proc.ready.get("shell_syntax").is_none());
    }
    // The sandbox is a measured host fact, independent of the Shell (DV-09).
    let sandbox = proc.ready["sandbox"].as_str().unwrap();
    match std::env::consts::OS {
        "macos" => assert_eq!(sandbox, "seatbelt"),
        "linux" => {
            assert!(matches!(sandbox, "bubblewrap" | "none"));
            if std::env::var_os("ANYWHERE_TEST_REQUIRE_BUBBLEWRAP").as_deref() == Some(std::ffi::OsStr::new("1")) {
                assert_eq!(sandbox, "bubblewrap", "{}", proc.ready["sandbox_reason"]);
            }
        }
        _ => assert_eq!(sandbox, "none"),
    }
    if sandbox == "none" {
        assert!(!proc.ready["sandbox_reason"].as_str().unwrap().is_empty());
    }
    assert_eq!(proc.ready["request_dedupe"], false);
    assert!(proc.ready.get("file_edit_safety").is_none());
    assert!(proc.ready.get("host_policy_sha256").is_none());
    assert_eq!(proc.ready["file_stat_hash"], true);
    assert_eq!(proc.ready["file_create_new"], true);
    // The chunked-append mode (DV-52) is served by this binding, and the
    // ready frame says so because the frame contract requires the key: a
    // caller reads the fact and never infers it.
    assert_eq!(proc.ready["file_append"], true);
    {
        let frame: Value = serde_json::from_str(include_str!(
            "../../../../device-protocol/contracts/device-local-frame.schema.json"
        ))
        .unwrap();
        let required = frame["$defs"]["local_ready"]["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| key.as_str().unwrap())
            .collect::<Vec<_>>();
        assert!(required.contains(&"file_append"), "the frame contract must require file_append");
        // Every key the frame contract requires of a ready frame is present
        // in the one the device sent, so a new required fact cannot ship
        // unannounced.
        for key in required {
            assert!(proc.ready.get(key).is_some_and(|value| !value.is_null()), "ready frame lacks required key {key}");
        }
    }
    assert_eq!(proc.ready["max_file_bytes"], MAX_FILE_BYTES);
    assert_eq!(proc.ready["max_file_write_bytes"], MAX_FILE_WRITE_BYTES);
    assert_eq!(proc.ready["max_frame_bytes"], MAX_FRAME_BYTES);
    assert!(proc.ready.get("admission_clock").is_none());
    let old_runtime = proc.ready["runtime_instance_id"].clone();
    let terminals_follow = proc.ready["terminal_follow"].as_bool().unwrap();
    proc.finish(true);

    let mut replacement = Process::start();
    assert!(replacement.ready.get("device_id").is_none());
    assert!(replacement.ready["runtime_instance_id"] != old_runtime);
    assert_eq!(
        replacement.ready["terminal_follow"], terminals_follow,
        "the probe is a fact about the host, not about one process"
    );
    let unsupported = [("exec", replacement.ready.get("shell").is_none()), ("terminal.open", !terminals_follow)];
    let unsupported = unsupported.into_iter().filter_map(|(operation, missing)| missing.then_some(operation));
    for operation in unsupported {
        let reply = replacement.exchange("unsupported", operation, json!({}));
        assert_outcome(
            &reply,
            "rejected",
            "not_executed",
            Some("DEVICE_UNSUPPORTED"),
        );
    }
    replacement.finish(true);
}

#[test]
fn retired_file_only_launch_flag_is_rejected_before_ready() {
    let output = child().arg("--file-only").output().unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
}

#[test]
fn uses_rust_for_stat_read_atomic_publication_and_create_new() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let mut proc = Process::start();
    let file = root.join("folder/fixture.bin");
    let params = json!({"root": root, "path": "folder/fixture.bin"});
    let absent = proc.exchange("missing", "file.stat", params.clone());
    assert_outcome(&absent, "completed", "known", None);
    assert_eq!(absent["result"]["exists"], false);

    let mut create = write_params(&root, "folder/fixture.bin", "YWJj");
    create["create_new"] = json!(true);
    let reply = proc.exchange("create", "file.write", create.clone());
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(reply["result"]["ok"], true);
    assert_eq!(reply["result"]["size"], 3);
    assert_eq!(
        reply["result"]["content_hash"],
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(fs::read(&file).unwrap(), b"abc");
    let first_timestamp = &reply["result"]["modified_at"];
    assert!(first_timestamp.as_str().unwrap().ends_with('Z'));
    let mut hash_params = params;
    hash_params["with_hash"] = json!(true);
    let stat = proc.exchange("stat", "file.stat", hash_params);
    assert_outcome(&stat, "completed", "known", None);
    assert_eq!(
        stat["result"]["content_hash"],
        reply["result"]["content_hash"]
    );
    assert_eq!(stat["result"]["type"], "file");
    assert_eq!(stat["result"]["size"], 3);
    assert_eq!(stat["result"]["modified_at"], *first_timestamp);
    let reported = stat["result"]["resolved_path"].as_str().unwrap();
    assert_eq!(fs::canonicalize(reported).unwrap(), fs::canonicalize(&file).unwrap());
    #[cfg(windows)]
    assert!(!reported.starts_with(r"\\?\"));

    let reply = proc.exchange(
        "read",
        "file.read",
        json!({"root": root, "path": "folder/fixture.bin", "offset": 1, "length": 2}),
    );
    assert_eq!(
        reply["result"],
        json!({"delivery":"inline", "size":3, "byte_length":2, "offset":1, "next_offset":3, "eof":true, "data_b64":"YmM="})
    );
    let directory_stat = proc.exchange("dir", "file.stat", json!({"root": root, "path": "folder"}));
    assert_eq!(directory_stat["result"]["type"], "dir");

    create["data_b64"] = json!("eA==");
    let conflict = proc.exchange("conflict", "file.write", create);
    assert_outcome(&conflict, "failed", "not_executed", Some("FILE_CONFLICT"));
    assert_eq!(fs::read(&file).unwrap(), b"abc");
    let reply = proc.exchange(
        "overwrite",
        "file.write",
        write_params(&root, "folder/fixture.bin", "eA=="),
    );
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(fs::read(&file).unwrap(), b"x");
    proc.finish(true);
}

#[test]
fn rejects_wrong_identity_and_unimplemented_or_invalid_parameters() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let mut proc = Process::start();
    let valid = write_params(&root, "fixture.bin", "eA==");
    let runtime = proc.ready["runtime_instance_id"]
        .as_str()
        .unwrap()
        .to_owned();
    // A frame that states another protocol version is refused, and the refusal is by name:
    // above the Device's own version it is "incompatible", below it "too old". The frame contract
    // pins `protocol_version` to one constant, so the version comparison in
    // `local_ipc::validate_local_identity` is only reached by a frame that already passed shape
    // validation on every other field; the cases below are derived from the constant so they
    // stay true when the version rises, and the "too old" side is sent only when a well-formed
    // version exists below it.
    let too_old = PROTOCOL_VERSION.checked_sub(1).filter(|version| *version > 0);
    let mut wrong_versions = vec![("protocol_version", json!(PROTOCOL_VERSION + 1), "DEVICE_PROTOCOL_INCOMPATIBLE")];
    if let Some(older) = too_old {
        wrong_versions.push(("protocol_version", json!(older), "DEVICE_PROTOCOL_TOO_OLD"));
    }
    for (field, value, code) in wrong_versions.into_iter().chain([
        (
            "runtime_instance_id",
            json!("other"),
            "RUNTIME_INSTANCE_MISMATCH",
        ),
    ]) {
        let mut wire = request(&runtime, "invalid", "file.write", valid.clone());
        wire[field] = value;
        proc.send_raw(&serde_json::to_vec(&wire).unwrap());
        assert_outcome(
            &receive(&mut proc.output),
            "rejected",
            "not_executed",
            Some(code),
        );
    }
    for (params, code) in [
        (json!([&root, "fixture.bin", "eA=="]), "INVALID_ARGUMENT"),
        (
            json!({"root": root, "path": "fixture.bin", "data_b64": "a?=="}),
            "INVALID_ARGUMENT",
        ),
        (
            json!({"root": root, "path": "fixture.bin", "data_b64": "eA==", "access": "full_access"}),
            "INVALID_ARGUMENT",
        ),
        (
            json!({"root": root, "path": "fixture.bin", "data_b64": "eA==", "create_new": null}),
            "INVALID_ARGUMENT",
        ),
        (
            json!({"root": root, "path": "fixture.bin", "data_b64": "eA==", "expected_hash": "a".repeat(64)}),
            "INVALID_ARGUMENT",
        ),
    ] {
        let reply = proc.exchange("invalid", "file.write", params);
        assert_outcome(&reply, "rejected", "not_executed", Some(code));
    }
    let wire = request(&runtime, "duplicate", "file.write", valid).to_string();
    let duplicate = wire.replacen(
        "\"data_b64\":\"eA==\"",
        "\"data_b64\":\"eA==\",\"data_b64\":\"eA==\"",
        1,
    );
    assert!(wire != duplicate);
    proc.send_raw(duplicate.as_bytes());
    assert_outcome(
        &receive(&mut proc.output),
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    for range in [
        json!({"offset":9007199254740992_u64, "length":0}),
        json!({"offset":0, "length":null}),
        json!({"offset":0, "length":3, "snapshot":true}),
    ] {
        let mut params = json!({"root":root, "path":"fixture.bin"});
        params
            .as_object_mut()
            .unwrap()
            .extend(range.as_object().unwrap().clone());
        let reply = proc.exchange("invalid", "file.read", params);
        assert_outcome(&reply, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    }
    let stat_hash = proc.exchange(
        "stat-hash",
        "file.stat",
        json!({"root": root, "path": "fixture.bin", "with_hash": true}),
    );
    assert_outcome(&stat_hash, "completed", "known", None);
    assert_eq!(stat_hash["result"]["exists"], false);
    assert!(stat_hash["result"].get("content_hash").is_none());
    assert!(!root.join("fixture.bin").exists());
    proc.finish(true);
}

#[test]
fn rejects_invalid_framing_without_admitting_more_requests() {
    let mut proc = Process::start();
    proc.input
        .as_mut()
        .unwrap()
        .write_all(&((MAX_FRAME_BYTES + 1) as u32).to_be_bytes())
        .unwrap();
    let reply = receive(&mut proc.output);
    assert_eq!(reply["type"], "protocol_error");
    assert_eq!(reply["error"]["code"], "RESOURCE_EXHAUSTED");
    proc.finish(false);

    for body in [
        b"[]".as_slice(),
        b"{\"request_id\":\"\xff\"}",
        b"{\"request_id\":\"fixture\",\"request_id\":\"duplicate\"}",
    ] {
        let mut proc = Process::start();
        proc.send_raw(body);
        let reply = receive(&mut proc.output);
        assert_eq!(reply["type"], "protocol_error");
        assert_eq!(reply["error"]["code"], "INVALID_ARGUMENT");
        proc.finish(false);
    }
}

#[test]
fn file_batches_are_bounded_and_produce_a_real_range_receipt() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let mut proc = Process::start();
    let mut bytes = vec![0xa5; MAX_FILE_WRITE_BYTES];
    let accepted = proc.exchange(
        "max",
        "file.write",
        write_params(&root, "max.bin", &STANDARD.encode(&bytes)),
    );
    assert_outcome(&accepted, "completed", "known", None);
    assert_eq!(accepted["result"]["size"], MAX_FILE_WRITE_BYTES);
    assert!(fs::read(root.join("max.bin")).unwrap() == bytes);
    let accepted_base64 = bytes.len().div_ceil(3) * 4;
    bytes.push(b'z');
    assert_eq!(bytes.len().div_ceil(3) * 4, accepted_base64);
    let rejected = proc.exchange(
        "too-large",
        "file.write",
        write_params(&root, "must-not-exist", &STANDARD.encode(&bytes)),
    );
    assert_outcome(
        &rejected,
        "rejected",
        "not_executed",
        Some("RESOURCE_EXHAUSTED"),
    );
    assert!(!root.join("must-not-exist").exists());

    let first = proc.exchange(
        "read-max",
        "file.read",
        json!({"root": root, "path": "max.bin", "offset": 0, "length": MAX_FILE_BYTES + 10}),
    );
    assert_outcome(&first, "completed", "known", None);
    let range = &first["result"];
    assert_eq!(range["size"], MAX_FILE_WRITE_BYTES);
    assert_eq!(range["byte_length"], MAX_FILE_BYTES);
    assert_eq!(range["next_offset"], MAX_FILE_BYTES);
    assert_eq!(range["eof"], false);
    let actual = STANDARD
        .decode(range["data_b64"].as_str().unwrap())
        .unwrap();
    assert!(actual == bytes[..MAX_FILE_BYTES]);
    let last = proc.exchange(
        "read-end",
        "file.read",
        json!({"root": root, "path": "max.bin", "offset": MAX_FILE_WRITE_BYTES - 1}),
    );
    assert_outcome(&last, "completed", "known", None);
    assert_eq!(last["result"]["byte_length"], 1);
    assert_eq!(last["result"]["next_offset"], MAX_FILE_WRITE_BYTES);
    assert_eq!(last["result"]["eof"], true);
    assert_eq!(last["result"]["data_b64"], "pQ==");
    proc.finish(true);
}

// @scenario device-protected-edit@1b41637b709ecc4e
// @scenario execution-outcome-edges@e2b51916ca5de7d8
#[test]
fn a_lost_write_reply_is_unknown_and_stops_the_channel() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let device = LocalDevice::new().unwrap();
    let instance = device.runtime_instance_id();
    let mut input = Vec::new();
    for name in ["published", "second"] {
        let req = request(
            instance,
            name,
            "file.write",
            write_params(&root, name, "eA=="),
        );
        frame(&mut input, &serde_json::to_vec(&req).unwrap());
    }

    #[derive(Default)]
    struct Pipe {
        ready_bytes: Vec<u8>,
        sent_ready: bool,
    }
    impl Write for Pipe {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.sent_ready {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            self.ready_bytes.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.sent_ready = true;
            Ok(())
        }
    }

    let mut pipe = Pipe::default();
    let error = device.serve(Cursor::new(input), &mut pipe).unwrap_err();
    assert_eq!(receive(Cursor::new(pipe.ready_bytes))["type"], "ready");
    assert_eq!(error, SessionError::ReplyLost);
    assert_eq!(error.code(), "RESULT_UNKNOWN");
    assert_eq!(fs::read(root.join("published")).unwrap(), b"x");
    assert!(!root.join("second").exists());
}

#[test]
fn directory_pages_are_bounded_one_use_and_bound_to_the_original_path() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let directory = root.join("directory");
    fs::create_dir_all(directory.join("group")).unwrap();
    fs::write(directory.join("alpha"), b"a").unwrap();
    fs::write(directory.join("beta"), b"ab").unwrap();
    fs::create_dir(root.join("other")).unwrap();
    let mut proc = Process::start();
    let params = json!({"root": root, "path": "directory"});

    let single = proc.exchange("single", "file.list", params.clone());
    assert_outcome(&single, "completed", "known", None);
    assert!(single.get("page").is_none());
    assert_eq!(single["result"].as_object().unwrap().len(), 1);
    assert_eq!(single["result"]["entries"][0]["name"], "alpha");
    assert_eq!(single["result"]["entries"][0]["type"], "file");
    assert_eq!(single["result"]["entries"][0]["size"], 1);
    assert_eq!(single["result"]["entries"][2]["type"], "dir");
    assert!(
        single["result"]["entries"][0]["modified_at"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );

    let first = proc.exchange_with_page(
        "first",
        "file.list",
        params.clone(),
        Some(json!({"limit": 2})),
    );
    assert_outcome(&first, "completed", "known", None);
    assert_eq!(first["result"]["entries"].as_array().unwrap().len(), 2);
    let cursor = first["page"]["next_cursor"].as_str().unwrap();
    assert_eq!(cursor.len(), 32);
    assert!(
        cursor
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );

    let wrong = proc.exchange_with_page(
        "wrong-path",
        "file.list",
        json!({"root": root, "path": "other"}),
        Some(json!({"cursor": cursor})),
    );
    assert_outcome(&wrong, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    let mut other = Process::start();
    let wrong_instance = other.exchange_with_page(
        "wrong-instance",
        "file.list",
        params.clone(),
        Some(json!({"cursor": cursor})),
    );
    assert_outcome(
        &wrong_instance,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    other.finish(true);
    let last = proc.exchange_with_page(
        "last",
        "file.list",
        params.clone(),
        Some(json!({"cursor": cursor})),
    );
    assert_outcome(&last, "completed", "known", None);
    assert_eq!(last["page"], json!({"next_cursor": null}));
    assert_eq!(last["result"]["entries"].as_array().unwrap().len(), 1);
    let mut entries = first["result"]["entries"].as_array().unwrap().clone();
    entries.extend_from_slice(last["result"]["entries"].as_array().unwrap());
    entries.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    assert_eq!(json!(entries), single["result"]["entries"]);

    let replay = proc.exchange_with_page(
        "replay",
        "file.list",
        params.clone(),
        Some(json!({"cursor": cursor})),
    );
    assert_outcome(
        &replay,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    for invalid in [
        Value::Null,
        json!({"limit": 0}),
        json!({"limit": 257}),
        json!({"cursor": "oversized".repeat(32)}),
        json!({"cursor": null}),
        json!({"extra": true}),
    ] {
        let reply = proc.exchange_with_page("invalid", "file.list", params.clone(), Some(invalid));
        assert_outcome(&reply, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    }
    let wrong_op = proc.exchange_with_page("wrong-operation", "file.stat", params, Some(json!({})));
    assert_outcome(
        &wrong_op,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    let file = proc.exchange(
        "not-dir",
        "file.list",
        json!({"root": root, "path": "directory/alpha"}),
    );
    assert_outcome(&file, "failed", "not_executed", Some("NOT_A_DIRECTORY"));
    proc.finish(true);
}

#[test]
fn directory_overflow_requires_paging_and_independent_cursors_coexist() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    for index in 0..257 {
        fs::write(root.join(index.to_string()), []).unwrap();
    }
    let mut proc = Process::start();
    let params = json!({"root": root, "path": "."});
    let overflow = proc.exchange("over-limit", "file.list", params.clone());
    assert_outcome(
        &overflow,
        "rejected",
        "not_executed",
        Some("RESOURCE_EXHAUSTED"),
    );
    let mut cursors = std::collections::HashSet::new();
    let mut first_cursor = None;
    for index in 0..12 {
        let page = proc.exchange_with_page(
            &format!("listing-{index}"),
            "file.list",
            params.clone(),
            Some(json!({"limit": 256})),
        );
        assert_outcome(&page, "completed", "known", None);
        assert_eq!(page["result"]["entries"].as_array().unwrap().len(), 256);
        let cursor = page["page"]["next_cursor"].as_str().unwrap();
        assert!(cursors.insert(cursor.to_owned()));
        first_cursor.get_or_insert_with(|| cursor.to_owned());
    }
    let final_page = proc.exchange_with_page(
        "last",
        "file.list",
        params.clone(),
        Some(json!({"cursor": first_cursor.unwrap()})),
    );
    assert_outcome(&final_page, "completed", "known", None);
    assert_eq!(final_page["result"]["entries"].as_array().unwrap().len(), 1);
    assert_eq!(final_page["page"]["next_cursor"], Value::Null);
    let new_page = proc.exchange_with_page("new", "file.list", params, Some(json!({})));
    assert_outcome(&new_page, "completed", "known", None);
    assert_eq!(new_page["result"]["entries"].as_array().unwrap().len(), 128);
    proc.finish(true);
}

#[test]
fn creates_and_deletes_only_the_requested_fixture_tree() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let mut proc = Process::start();
    let make = json!({"root": root, "path": "folder/subfolder"});
    for id in ["mkdir", "mkdir-again"] {
        let result = proc.file_mutation(id, "mkdir", make.clone());
        assert_outcome(&result, "completed", "known", None);
        assert_eq!(result["result"], json!({"ok": true}));
        assert!(root.join("folder/subfolder").is_dir());
    }
    let entry = root.join("folder/subfolder/fixture.bin");
    fs::write(&entry, b"fixture").unwrap();
    let conflict = proc.file_mutation(
        "occupied",
        "mkdir",
        json!({"root": root, "path": entry}),
    );
    assert_outcome(&conflict, "failed", "not_executed", Some("PATH_EXISTS"));
    assert_eq!(fs::read(&entry).unwrap(), b"fixture");

    let other = root.join("other");
    fs::write(&other, b"untouched").unwrap();
    for gone in [true, false] {
        let result = proc.file_mutation(
            "delete",
            "delete",
            json!({"root": root, "path": "folder"}),
        );
        assert_outcome(&result, "completed", "known", None);
        assert_eq!(result["result"], json!({"deleted": gone}));
        assert!(!root.join("folder").exists());
        assert_eq!(fs::read(&other).unwrap(), b"untouched");
    }
    proc.finish(true);
}

/// The Local command slice on both hosts, driven only through policies a host
/// without a sandbox can honor. It states what is true on every host that
/// declares `exec`: a plain command runs, a sandbox request is refused before
/// anything is spawned, a background process completes, and a host EOF still
/// reaches an in-flight command. PTY-dependent behaviour is covered by the
/// macOS-only modules.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "local_ipc/commands.rs"]
mod commands;

/// The v2 request shape, exercised on the real stdio binary: an ordinary
/// request must carry the five-key identity, the demand frame must not, and a
/// frame that fails the gate must leave no trace on the disk.
///
/// A frame that fails the shape gate closes the channel with a
/// `protocol_error`, exactly as the v1 reader did for any other invalid
/// envelope. It is not a per-operation rejection: no operation was admitted.
#[test]
fn v2_request_shape_is_the_contract_and_a_refused_frame_writes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let target = root.join("published.bin");
    let params = write_params(&root, "published.bin", "c2lkZSBlZmZlY3Q=");

    // Control: the same write with a valid identity really publishes, so the
    // absence below is a fact about the gate and not about the operation.
    {
        let mut proc = Process::start();
        let reply = proc.exchange("valid", "file.write", params.clone());
        assert_outcome(&reply, "completed", "known", None);
        assert_eq!(fs::read(&target).unwrap(), b"side effect");
        proc.finish(true);
    }
    fs::remove_file(&target).unwrap();

    let runtime = "00000000000000000000000000000000";
    let mut missing = request(runtime, "missing", "file.write", params.clone());
    missing.as_object_mut().unwrap().remove("auth_identity");
    let mut six_keys = request(runtime, "six", "file.write", params.clone());
    six_keys["auth_identity"]["product_auth_version"] = json!(3);
    let mut session_with_context = request(runtime, "context", "file.write", params.clone());
    session_with_context["auth_identity"]["authorization_context_id"] = json!("ctx");
    let mut session_with_null_product = request(runtime, "null-product", "file.write", params.clone());
    session_with_null_product["auth_identity"]["product_id"] = Value::Null;
    let mut unknown_kind = request(runtime, "kind", "file.write", params.clone());
    unknown_kind["auth_identity"]["kind"] = json!("user");
    let mut with_clock = request(runtime, "clock", "file.write", params.clone());
    with_clock["admission_clock_id"] = json!("clock-a");
    let mut with_authorization = request(runtime, "authz", "file.write", params.clone());
    with_authorization["authorization"] = json!({"kind": "agent_session"});

    for frame in [
        missing,
        six_keys,
        session_with_context,
        session_with_null_product,
        unknown_kind,
        with_clock,
        with_authorization,
    ] {
        let mut proc = Process::start();
        let wire = request(
            proc.ready["runtime_instance_id"].as_str().unwrap(),
            "bad",
            "file.write",
            params.clone(),
        );
        // Merge the mutation onto a frame that uses the real instance id.
        let mut frame = frame.clone();
        frame["runtime_instance_id"] = wire["runtime_instance_id"].clone();
        proc.send_raw(&serde_json::to_vec(&frame).unwrap());
        let reply = receive(&mut proc.output);
        assert_eq!(reply["type"], "protocol_error", "{frame} -> {reply}");
        assert_eq!(reply["error"]["code"], "INVALID_ARGUMENT", "{frame}");
        assert!(!target.exists(), "a refused frame published a file: {frame}");
        proc.finish(false);
    }
}

/// The `observation.next` demand keeps the narrow `local-observation` frame:
/// it must not carry `auth_identity`, and an ordinary request must.
#[test]
fn v2_observation_next_keeps_its_own_frame_without_an_identity() {
    // The demand without an identity is admitted by the frame gate and only
    // then refused by the observation lane for an unknown stream.
    let mut proc = Process::start();
    let mut demand = request("unused", "wait", "observation.next", json!({"stream_id": "unknown"}));
    // `request` already omits the identity for this operation.
    assert!(demand.get("auth_identity").is_none());
    demand["runtime_instance_id"] = proc.ready["runtime_instance_id"].clone();
    proc.send_raw(&serde_json::to_vec(&demand).unwrap());
    let reply = receive(&mut proc.output);
    assert!(reply.get("type").is_none(), "the demand frame was refused as a frame: {reply}");
    assert_eq!(reply["state"], "rejected", "{reply}");
    assert_eq!(reply["operation"], "observation.next");

    // The same demand with an identity is not this frame.
    let mut proc = Process::start();
    let mut with_identity = request("unused", "wait", "observation.next", json!({"stream_id": "unknown"}));
    with_identity["runtime_instance_id"] = proc.ready["runtime_instance_id"].clone();
    with_identity["auth_identity"] = identity();
    proc.send_raw(&serde_json::to_vec(&with_identity).unwrap());
    let reply = receive(&mut proc.output);
    assert_eq!(reply["type"], "protocol_error", "{reply}");
    assert_eq!(reply["error"]["code"], "INVALID_ARGUMENT");
    proc.finish(false);
}

/// The identity gate must depend on the decoded identifier, not on how the
/// producer spelled it: `"\u0070rod"` is `prod`. The frame is refused for shape
/// reasons only, so an escaped-but-shape-correct identity must be served and an
/// escaped-but-shape-wrong one must be refused; neither may depend on escapes.
#[test]
fn escaped_identifiers_are_decoded_before_the_shape_gate() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let mut proc = Process::start();
    let runtime = proc.ready["runtime_instance_id"].as_str().unwrap();

    // Escaped, shape-correct: served.
    let accepted = format!(
        concat!(
            r#"{{"protocol_version":{protocol_version},"runtime_instance_id":"{runtime}","#,
            r#""request_id":"escaped","operation":"file.write","#,
            r#""auth_identity":{{"kind":"agent_s\u0065ssion","product_id":"\u0070rod","#,
            r#""session_id":"s\u0065ss","agent_id":"ma\u0069n","authorization_context_id":null}},"#,
            r#""params":{{"root":{root},"path":"escaped.bin","data_b64":"ZQ=="}}}}"#,
        ),
        runtime = runtime,
        protocol_version = PROTOCOL_VERSION,
        root = serde_json::to_string(&root).unwrap(),
    );
    proc.send_raw(accepted.as_bytes());
    let reply = receive(&mut proc.output);
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(fs::read(root.join("escaped.bin")).unwrap(), b"e");
    proc.finish(true);

    // Escaped, shape-wrong (`agent_session` with a context id): refused as a
    // frame, exactly as the plain spelling would be.
    let mut proc = Process::start();
    let runtime = proc.ready["runtime_instance_id"].as_str().unwrap();
    let refused = format!(
        concat!(
            r#"{{"protocol_version":{protocol_version},"runtime_instance_id":"{runtime}","#,
            r#""request_id":"escaped-bad","operation":"file.stat","#,
            r#""auth_identity":{{"kind":"agent_session","product_id":"\u0070rod","#,
            r#""session_id":"sess","agent_id":"main","authorization_context_id":"\u0063tx"}},"#,
            r#""params":{{"root":"/tmp","path":"x"}}}}"#,
        ),
        runtime = runtime,
        protocol_version = PROTOCOL_VERSION,
    );
    proc.send_raw(refused.as_bytes());
    let reply = receive(&mut proc.output);
    assert_eq!(reply["type"], "protocol_error", "{reply}");
    assert_eq!(reply["error"]["code"], "INVALID_ARGUMENT");
    proc.finish(false);
}

/// The evidence boundary for strict decoding on this channel.
///
/// Both layers refuse a repeated member name, but for different reasons and
/// with different coverage. The frame envelope refuses it because the derived
/// `Deserialize` reports duplicates for its declared keys. The frame layer does
/// **not** inspect `params`: it only checks that it is an object and hands the
/// raw bytes on. What closes a duplicate inside `params` today is the operation
/// handler's own derived `Deserialize`, which is why the measured outcome below
/// is `INVALID_ARGUMENT` rather than last-wins.
///
/// The remaining gap is narrower and only for a **free-form** member: a route
/// that decodes params into a plain `serde_json::Value` (for example `mcp.env`)
/// would keep last-wins inside that member, where the HTTP request's
/// `strict_json` would refuse. That is the evidence boundary a strict-decode
/// batch has to close; it is not claimed as covered here.
#[test]
fn strict_decoding_covers_the_envelope_but_not_yet_params() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();

    // A repeated top-level member closes the channel.
    let mut proc = Process::start();
    let runtime = proc.ready["runtime_instance_id"].as_str().unwrap().to_owned();
    let duplicate_key = format!(
        concat!(
            r#"{{"protocol_version":{protocol_version},"runtime_instance_id":"{runtime}","#,
            r#""request_id":"a","request_id":"b","operation":"file.stat","#,
            r#""auth_identity":{{"kind":"direct_device","product_id":null,"session_id":null,"#,
            r#""agent_id":null,"authorization_context_id":"ctx"}},"#,
            r#""params":{{"root":"/tmp","path":"x"}}}}"#,
        ),
        runtime = runtime,
        protocol_version = PROTOCOL_VERSION,
    );
    proc.send_raw(duplicate_key.as_bytes());
    let reply = receive(&mut proc.output);
    assert_eq!(reply["type"], "protocol_error", "{reply}");
    assert_eq!(reply["error"]["code"], "INVALID_ARGUMENT");
    proc.finish(false);

    // A repeated member inside `params` reaches the handler, which is
    // last-wins: the write lands under the second `path`.
    let mut proc = Process::start();
    let runtime = proc.ready["runtime_instance_id"].as_str().unwrap();
    let duplicate_param = format!(
        concat!(
            r#"{{"protocol_version":{protocol_version},"runtime_instance_id":"{runtime}","#,
            r#""request_id":"dup","operation":"file.write","#,
            r#""auth_identity":{{"kind":"direct_device","product_id":null,"session_id":null,"#,
            r#""agent_id":null,"authorization_context_id":"ctx"}},"#,
            r#""params":{{"root":{root},"path":"first.bin","path":"second.bin","data_b64":"ZQ=="}}}}"#,
        ),
        runtime = runtime,
        protocol_version = PROTOCOL_VERSION,
        root = serde_json::to_string(&root).unwrap(),
    );
    proc.send_raw(duplicate_param.as_bytes());
    let reply = receive(&mut proc.output);
    // Measured: the operation handler also decodes `params` with a derived
    // `Deserialize`, so the repeated name is refused there as well, and neither
    // path is created. The frame layer alone would have let it through; the
    // operation layer is what closes it, and no free-form `Value` member is
    // involved on this route.
    assert_outcome(&reply, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    assert!(!root.join("first.bin").exists());
    assert!(!root.join("second.bin").exists());
    proc.finish(true);
}

// @scenario local-runtime-only-identity@ccfd2683b4b73bf0
#[test]
fn local_channel_needs_only_the_runtime_and_rejects_stale_or_named_writes() {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    let mut command = Command::new(device_binary());
    command.arg("local-ipc").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
    let mut process = Process::from_command(command);
    assert!(process.ready.get("device_id").is_none());
    let mut write = request("old-instance", "old-call", "file.write", write_params(&root, "blocked", "eA=="));
    assert!(write.get("device_id").is_none());
    process.send_raw(&serde_json::to_vec(&write).unwrap());
    let reply = receive(&mut process.output);
    assert_outcome(&reply, "rejected", "not_executed", Some("RUNTIME_INSTANCE_MISMATCH"));
    assert!(reply.get("device_id").is_none());
    write["runtime_instance_id"] = process.ready["runtime_instance_id"].clone();
    write["device_id"] = json!("old-reference");
    process.send_raw(&serde_json::to_vec(&write).unwrap());
    assert_eq!(receive(&mut process.output)["type"], "protocol_error");
    process.finish(false);
    assert!(!root.join("blocked").exists());
}
