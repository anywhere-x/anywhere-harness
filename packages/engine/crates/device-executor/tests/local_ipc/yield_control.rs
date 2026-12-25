//! Exercise foreground control through the actual Device stdin/stdout pipes.
// @scenario bash-inbox-yield@f15ce22422724ea0

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

#[cfg(unix)]
use rustix::event::{PollFd, PollFlags, Timespec, poll};
#[cfg(windows)]
use std::{os::windows::io::AsHandle, process::ChildStdout, sync::mpsc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Process, assert_outcome, request};
#[cfg(unix)]
use super::receive;

#[cfg(unix)]
const GATE: &str = "i=0; while [ ! -f release ] && [ \"$i\" -lt 1500 ]; do /bin/sleep 0.02; i=$((i+1)); done; test -f release || exit 17";
#[cfg(windows)]
const GATE: &str = "for ($i=0; $i -lt 1500 -and !(Test-Path release); $i++) { Start-Sleep -Milliseconds 20 }; if (!(Test-Path release)) { exit 17 }";
const WRITE_MARKER: &str = if cfg!(windows) { "Set-Content ran ran" } else { "printf ran > ran" };
const PLAIN: &str = r#"{"apply_sandbox":false,"outside_sandbox":false}"#;

struct Fixture {
    _directory: tempfile::TempDir,
    root: PathBuf,
    device: Process,
    #[cfg(windows)]
    output: mpsc::Receiver<Value>,
    replies: BTreeMap<String, Value>,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(directory.path()).unwrap();
        let device = Process::start();
        #[cfg(windows)]
        let output = {
            let pipe = ChildStdout::from(device.output.as_handle().try_clone_to_owned().unwrap());
            let (send, receive_frames) = mpsc::channel();
            thread::spawn(move || {
                let mut pipe = pipe;
                while let Ok(reply) = super::try_receive(&mut pipe) {
                    if send.send(reply).is_err() { break; }
                }
            });
            receive_frames
        };
        Self {
            _directory: directory,
            root,
            device,
            #[cfg(windows)]
            output,
            replies: BTreeMap::new(),
        }
    }

    fn request(&self, id: &str, operation: &str, params: Value) -> Value {
        request(self.device.ready["runtime_instance_id"].as_str().unwrap(), id, operation, params)
    }

    fn send(&mut self, request: &Value) {
        self.device.send_raw(&serde_json::to_vec(request).unwrap());
    }

    fn wait(&mut self, id: &str) -> Value {
        if let Some(reply) = self.replies.remove(id) {
            return reply;
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            #[cfg(unix)]
            let reply = {
                let mut descriptors = [PollFd::new(&self.device.output, PollFlags::IN)];
                let timeout = Timespec {
                    tv_sec: remaining.as_secs() as _,
                    tv_nsec: remaining.subsec_nanos().into(),
                };
                assert_eq!(poll(&mut descriptors, Some(&timeout)).unwrap(), 1,
                    "no Device reply for {id} before the fixture deadline");
                receive(&mut self.device.output)
            };
            #[cfg(windows)]
            let reply = self.output.recv_timeout(remaining)
                .unwrap_or_else(|error| panic!("no Device reply for {id}: {error}"));
            let actual = reply["request_id"].as_str().unwrap();
            if actual == id {
                return reply;
            }
            let previous = self.replies.insert(actual.to_owned(), reply);
            assert!(previous.is_none(), "correlated request ended twice");
        }
    }

    fn start(&mut self, milliseconds: u32, handoff: bool) -> Value {
        let command = if cfg!(windows) {
            format!("Set-Content started $PID; [Console]::Write('head'); {GATE}; [Console]::Write('tail')")
        } else {
            format!("printf '%s\\n' \"$$\" > started; printf head; {GATE}; printf tail")
        };
        let params = json!({"root":self.root,"cwd":self.root,
            "command":command,
            "timeout_ms":milliseconds,"max_output_bytes":8192,"background_on_budget":handoff,
            "output_observation_key":"7".repeat(64),"policy":serde_json::from_str::<Value>(PLAIN).unwrap()});
        let request = self.request("exec", "exec", params);
        self.send(&request);
        wait_until_written(&self.root.join("started"));
        request
    }

    fn yield_request(&self, original: &Value, id: &str, grace: u64) -> Value {
        self.request(id, "exec.yield", json!({
            "original_request_id":original["request_id"],
            "request_fingerprint":fingerprint(original),
            "yield_grace_ms":grace,
        }))
    }

    fn release(&self) {
        fs::write(self.root.join("release"), b"").unwrap();
    }
}

fn wait_until_written(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if fs::read(path).is_ok_and(|bytes| bytes.ends_with(b"\n")) {
            return;
        }
        assert!(Instant::now() < deadline, "fixture did not start");
        thread::sleep(Duration::from_millis(10));
    }
}

fn fingerprint(request: &Value) -> String {
    let canonical = serde_json_canonicalizer::to_vec(&json!({
        "protocol_version":request["protocol_version"],
        "runtime_instance_id":request["runtime_instance_id"],"request_id":request["request_id"],
        "operation":request["operation"],"params":request["params"],"auth_identity":request["auth_identity"],
        "admission_clock_id":null,"admission_sample_id":null,"admission_deadline_at":null,
    })).unwrap();
    format!("{:x}", Sha256::digest(canonical))
}

fn assert_control_ack(receipt: &Value, status: &str) {
    assert_outcome(receipt, "completed", "known", None);
    assert_eq!(receipt["result"], json!({
        "original_request_id":"exec","requested_reason":"inbox","status":status,
    }));
}

fn assert_natural_exit(receipt: &Value) {
    assert_outcome(receipt, "completed", "known", None);
    assert_eq!(receipt["result"], json!({
        "outcome":"completed","exit_code":0,"output":"headtail","backgrounded":false,
        "timed_out":false,"truncated":false,
    }));
}

#[test]
fn foreground_control_and_output_require_the_original_caller() {
    let mut fixture = Fixture::new();
    let original = fixture.start(20_000, true);
    let mut wrong = fixture.yield_request(&original, "mismatch", 0);
    wrong["params"]["request_fingerprint"] = json!("0".repeat(64));
    fixture.send(&wrong);
    assert_outcome(&fixture.wait("mismatch"), "rejected", "not_executed", Some("REQUEST_CONFLICT"));

    let mut other = fixture.yield_request(&original, "foreign", 0);
    other["auth_identity"]["agent_id"] = json!("other");
    fixture.send(&other);
    assert_control_ack(&fixture.wait("foreign"), "not_found");

    let mut output = fixture.request("foreign-log", "exec.log", json!({
        "original_request_id":"exec","output_observation_key":"7".repeat(64),
        "offset":0,"max_bytes":64,"wait_ms":0,
    }));
    output["auth_identity"]["agent_id"] = json!("other");
    fixture.send(&output);
    let foreign = fixture.wait("foreign-log");
    assert_outcome(&foreign, "completed", "known", None);
    assert_eq!(foreign["result"]["status"], "unavailable");
    assert_eq!(foreign["result"]["data_b64"], "");
    output["auth_identity"] = original["auth_identity"].clone();
    output["request_id"] = json!("owner-log");
    fixture.send(&output);
    let owner = fixture.wait("owner-log");
    assert_outcome(&owner, "completed", "known", None);
    assert_eq!(owner["result"]["status"], "active");

    fixture.release();
    assert_natural_exit(&fixture.wait("exec"));
    let retired = fixture.yield_request(&original, "retired", 0);
    fixture.send(&retired);
    assert_control_ack(&fixture.wait("retired"), "not_found");
    fixture.device.finish(true);
}

#[test]
fn control_overtakes_a_foreground_exec_and_a_parked_observation() {
    let mut fixture = Fixture::new();
    let start = fixture.request("quiet", "exec", json!({
        "root":fixture.root,"cwd":fixture.root,"command":format!("{GATE}; {}", if cfg!(windows) { "Write-Output quiet" } else { "printf quiet" }),
        "policy":serde_json::from_str::<Value>(PLAIN).unwrap(),
        "timeout_ms":15,"max_output_bytes":0,"background_on_budget":true,
    }));
    fixture.send(&start);
    let quiet = fixture.wait("quiet");
    assert_outcome(&quiet, "completed", "known", None);
    let original = fixture.start(20_000, true);
    let observe = fixture.request("observe", "process.log", json!({
        "process_id":quiet["result"]["process_id"],"offset":0,"max_bytes":64,
        "wait_ms":5000,"follow":false,
    }));
    fixture.send(&observe);
    let control = fixture.yield_request(&original, "yield", 0);
    fixture.send(&control);
    assert_control_ack(&fixture.wait("yield"), "yield_requested");
    assert!(!fixture.replies.contains_key("observe"), "observation ended before control");
    let ended = fixture.wait("exec");
    assert_outcome(&ended, "completed", "known", None);
    assert_eq!(ended["result"]["outcome"], "backgrounded");
    assert_eq!(ended["result"]["reason"], "inbox");
    assert!(ended["result"]["process_id"].as_str().is_some_and(|id| !id.is_empty()));
    fixture.release();
    let observation = fixture.wait("observe");
    assert_outcome(&observation, "completed", "known", None);
    assert_eq!(observation["result"]["process_id"], quiet["result"]["process_id"]);
    fixture.device.finish(true);
}

#[test]
fn a_command_released_after_the_control_ack_exits_within_grace() {
    let mut fixture = Fixture::new();
    let original = fixture.start(20_000, true);
    let control = fixture.yield_request(&original, "yield", 5_000);
    fixture.send(&control);
    assert_control_ack(&fixture.wait("yield"), "yield_requested");
    fixture.release();
    assert_natural_exit(&fixture.wait("exec"));
    fixture.device.finish(true);
}

#[test]
fn the_shorter_budget_decides_the_reason_when_yield_grace_is_longer() {
    let mut fixture = Fixture::new();
    let original = fixture.start(2_000, true);
    let control = fixture.yield_request(&original, "yield", 5_000);
    fixture.send(&control);
    assert_control_ack(&fixture.wait("yield"), "yield_requested");
    let ended = fixture.wait("exec");
    assert_outcome(&ended, "completed", "known", None);
    assert_eq!(ended["result"]["outcome"], "backgrounded");
    assert_eq!(ended["result"]["reason"], "budget");
    fixture.release();
    fixture.device.finish(true);
}

#[test]
fn a_malformed_control_or_exec_without_handoff_never_delivers_a_yield() {
    let mut fixture = Fixture::new();
    let original = fixture.start(20_000, false);
    let invalid = fixture.yield_request(&original, "invalid", 5_001);
    fixture.send(&invalid);
    assert_outcome(&fixture.wait("invalid"), "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    let refused = fixture.yield_request(&original, "not-opted-in", 0);
    fixture.send(&refused);
    assert_outcome(&fixture.wait("not-opted-in"), "rejected", "not_executed", Some("DEVICE_UNSUPPORTED"));
    fixture.release();
    assert_natural_exit(&fixture.wait("exec"));
    fixture.device.finish(true);
}

#[test]
fn duplicate_exec_params_are_refused_before_the_command_writes() {
    let mut fixture = Fixture::new();
    let original = fixture.request("duplicate", "exec", json!({
        "root":fixture.root,"cwd":fixture.root,"command":WRITE_MARKER,
        "timeout_ms":1_000,"max_output_bytes":64,"background_on_budget":true,
        "policy":serde_json::from_str::<Value>(PLAIN).unwrap(),
    }));
    let body = serde_json::to_string(&original).unwrap().replacen(
        &format!(r#""command":"{WRITE_MARKER}""#), &format!(r#""command":"exit 3","command":"{WRITE_MARKER}""#), 1,
    );
    fixture.device.send_raw(body.as_bytes());
    assert_outcome(&fixture.wait("duplicate"), "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    assert!(!fixture.root.join("ran").exists());
    fixture.device.finish(true);
}
