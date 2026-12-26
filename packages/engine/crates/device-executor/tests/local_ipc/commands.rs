use anywhere_device_executor::local_ipc::PROTOCOL_VERSION;
use std::{
    fs,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::{Process, assert_outcome, identity};
#[cfg(target_os = "linux")]
#[path = "commands_linux.rs"]
mod linux;

const PLAIN: &str = r#"{"apply_sandbox":false,"outside_sandbox":false}"#;

fn root() -> (tempfile::TempDir, PathBuf) {
    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    (fixture, root)
}

fn exec(root: &std::path::Path, command: &str, policy: Value) -> Value {
    json!({
        "root": root, "cwd": root, "command": command, "policy": policy,
        "timeout_ms": 10_000, "max_output_bytes": 8192, "background_on_budget": false,
    })
}

fn start(root: &std::path::Path, command: &str) -> Value {
    json!({
        "root": root, "cwd": root, "command": command, "policy": plain(),
        "timeout_ms": 15, "max_output_bytes": 0, "background_on_budget": true,
    })
}

fn plain() -> Value {
    serde_json::from_str(PLAIN).unwrap()
}

fn wait_until(mut probe: impl FnMut() -> Option<Value>) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "fixture process did not settle");
        thread::sleep(Duration::from_millis(20));
    }
}

// A command without a sandbox policy does not consult the mechanism: it
// runs under the host account and its file effects are real (DV-09).
#[test]
fn plain_exec_runs_without_consulting_the_sandbox() {
    let (_fixture, root) = root();
    let mut proc = Process::start();
    let reply = proc.exchange("plain", "exec", exec(&root, "printf plain > plain", plain()));
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(
        reply["result"],
        json!({"outcome":"completed","exit_code":0,"output":"","truncated":false,"timed_out":false,"backgrounded":false})
    );
    assert_eq!(fs::read(root.join("plain")).unwrap(), b"plain");
    let failed = proc.exchange("status", "exec", exec(&root, "exit 7", plain()));
    assert_eq!(failed["result"]["exit_code"], 7);
    assert_eq!(failed["result"]["outcome"], "failed");
    proc.finish(true);
}

// A background process is enrolled, observable and finishable through the
// same registry on both hosts.
#[test]
fn background_process_reports_its_log_state_and_exit() {
    let (_fixture, root) = root();
    let mut proc = Process::start();
    let started = proc.exchange("start", "exec", start(&root, "printf hello; sleep 30"));
    assert_outcome(&started, "completed", "known", None);
    let id = started["result"]["process_id"].as_str().unwrap().to_owned();
    let running = proc.exchange("status", "process.status", json!({"process_id": id}));
    assert_eq!(running["result"]["state"], "running");
    let logged = proc.exchange(
        "log",
        "process.log",
        json!({"process_id": id, "offset": 0, "max_bytes": 4096, "wait_ms": 5000, "follow": false}),
    );
    assert_outcome(&logged, "completed", "known", None);
    assert_eq!(logged["result"]["mode"], "snapshot");
    let terminated = proc.exchange("terminate", "process.terminate", json!({"process_id": id}));
    assert_outcome(&terminated, "completed", "known", None);
    let ended = wait_until(|| {
        let reply = proc.exchange("status", "process.status", json!({"process_id": id}));
        (reply["result"]["state"] != "running").then_some(reply)
    });
    assert_eq!(ended["result"]["state"], "stopped");
    assert!(ended["result"]["exit_code"].as_i64().is_some());
    proc.finish(true);
}

// Host EOF interrupts an in-flight foreground command: the private
// channel is not held hostage by a long `exec`, and the exit stays clean.
// The command announces that it is running before the host closes stdin,
// so the test never closes the channel against a command that has not
// started.
#[test]
fn host_eof_interrupts_an_inflight_exec() {
    let (_fixture, root) = root();
    let mut proc = Process::start();
    let marker = root.join("started");
    let mut params = exec(&root, &format!(": > started; sleep 30"), plain());
    params["timeout_ms"] = json!(60_000);
    proc.send_raw(
        &serde_json::to_vec(&json!({
            "protocol_version": PROTOCOL_VERSION,
            "runtime_instance_id": proc.ready["runtime_instance_id"],
            "request_id": "long", "operation": "exec", "auth_identity": identity(),
            "params": params,
        }))
        .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker.exists() {
        assert!(Instant::now() < deadline, "the command did not start");
        thread::sleep(Duration::from_millis(20));
    }
    proc.finish(true);
}
