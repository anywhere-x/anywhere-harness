//! DV-07, DV-17, DV-18, DV-19, BP-09 and BP-12 through the real private stdio binding.
// @scenario process-log-archive@2de0fbd22a10729b
// @scenario bash-foreground-budget-device@4fbc4f71fe170f6e
// @scenario process-log-digest-v11@0424a81b37698bf1
// @scenario device-exec-cwd-and-limits@4b3c5b122aed97fc
// @scenario device-restart-state@87310e5022752a19
// @scenario process-disconnect-budget@7949ef896850a9d0
// @scenario process-waiter-inmemory@c712f98a3e537724
// @scenario private-ipc-capacity-recovery@caf78b1c3d5735da

use std::{
    fs::{self, File, FileTimes},
    io::{Read, Write},
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::Stdio,
    thread,
    time::{Duration, Instant, SystemTime},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::{
    io::Errno,
    process::{Pid, getpgid, getsid, test_kill_process_group},
};
use serde_json::{Value, json};

use super::{Process, assert_outcome, receive, request};

fn root() -> (tempfile::TempDir, PathBuf) {
    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    (fixture, root)
}

fn start(root: &Path, command: &str) -> Value {
    json!({"root":root,"cwd":root,"command":command,
        "policy":{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["."]}}})
}

fn promotion(root: &Path, command: &str, milliseconds: u32, limit: usize) -> Value {
    let mut params = start(root, command);
    params["timeout_ms"] = json!(milliseconds);
    params["max_output_bytes"] = json!(limit);
    params["background_on_budget"] = json!(true);
    params
}

fn log(id: &str, offset: u64, max_bytes: usize, wait_ms: u32) -> Value {
    json!({"process_id":id,"offset":offset,"max_bytes":max_bytes,"wait_ms":wait_ms,"follow":false})
}

fn result(process: &mut Process, operation: &str, params: Value) -> Value {
    let reply = process.exchange("fixture-call", operation, params);
    assert_outcome(&reply, "completed", "known", None);
    reply["result"].clone()
}

fn bytes(value: &Value) -> Vec<u8> {
    STANDARD
        .decode(value["data_b64"].as_str().unwrap())
        .unwrap()
}

fn spin<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "fixture did not reach expected state"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn marker_pid(root: &Path, name: &str) -> Pid {
    spin(|| {
        let text = fs::read_to_string(root.join(name)).ok()?;
        if !text.ends_with('\n') {
            return None;
        }
        Pid::from_raw(text.trim().parse().ok()?)
    })
}

const GATE: &str = "i=0; while [ ! -f go ] && [ \"$i\" -lt 300 ]; do /bin/sleep 0.03; i=$((i+1)); done; test -f go || exit 17; ";

#[test]
fn foreground_execs_and_file_operations_share_the_private_pipe() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let runtime = device.ready["runtime_instance_id"].as_str().unwrap().to_owned();
    let command = format!("printf ready > started; {GATE} printf first");
    let exec = |command: &str| json!({
        "root": root, "cwd": root, "command": command,
        "policy": {"apply_sandbox": false, "outside_sandbox": false},
        "timeout_ms": 20_000, "max_output_bytes": 4096, "background_on_budget": false
    });
    let send = |device: &mut Process, value: Value| {
        device.send_raw(&serde_json::to_vec(&value).unwrap());
    };
    send(&mut device, request(&runtime, "first-exec", "exec", exec(&command)));
    spin(|| root.join("started").is_file().then_some(()));

    let mut other = request(&runtime, "other-exec", "exec", exec("printf second"));
    other["auth_identity"]["session_id"] = json!("second-session");
    send(&mut device, other);
    send(&mut device, request(&runtime, "list", "file.list", json!({"root":root,"path":"."})));
    send(&mut device, request(&runtime, "write", "file.write", json!({
        "root": root, "path": "go-payload", "data_b64": "cGF5bG9hZA=="
    })));
    let mut seen = std::collections::HashSet::new();
    for _ in 0..3 {
        let reply = receive(&mut device.output);
        assert_outcome(&reply, "completed", "known", None);
        let id = reply["request_id"].as_str().unwrap();
        assert!(matches!(id, "other-exec" | "list" | "write"), "{reply}");
        assert!(seen.insert(id.to_owned()), "{reply}");
    }
    let read = result(&mut device, "file.read", json!({
        "root": root, "path": "go-payload", "offset": 0, "length": 128
    }));
    assert_eq!(bytes(&read), b"payload");
    fs::write(root.join("go"), b"").unwrap();
    let reply = receive(&mut device.output);
    assert_eq!(reply["request_id"], "first-exec");
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(reply["result"]["exit_code"], 0);
    device.finish(true);
}

#[test]
// @scenario engine-local-runtime@c2143f38976671a6
fn budget_handoff_preserves_the_pid_prefix_sandbox_and_output_positions() {
    let (_fixture, root) = root();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let mut device = Process::start();
    let immediate = result(
        &mut device,
        "exec",
        promotion(&root, "printf quick", 900, 5),
    );
    assert_eq!(
        immediate,
        json!({"outcome":"completed","output":"quick","exit_code":0,
        "truncated":false,"timed_out":false,"backgrounded":false})
    );
    assert!(!root.join("process-logs").exists());

    let cmd = format!(
        "printf '%s\\n' \"$$\" >> starts; printf before; {GATE} \
        ! (printf bad > ../outside) 2>/dev/null || exit 8; \
        printf '%s\\n' \"$$\" > finished; printf after >&2; exit 7"
    );
    let mut params = promotion(&root, &cmd, 650, 3);
    params["cwd"] = json!(work);
    params["policy"]["sandbox_paths"]["writable"] = json!(["work"]);
    let first = result(&mut device, "exec", params);
    assert_eq!(first["outcome"], "backgrounded");
    assert_eq!(first["backgrounded"], true);
    assert_eq!(first["timed_out"], false);
    assert_eq!(first["exit_code"], Value::Null);
    assert_eq!(first["reason"], "budget");
    assert_eq!(first["output"], "bef");
    assert_eq!(first["truncated"], true);
    let id = first["process_id"].as_str().unwrap();
    let path = Path::new(first["log_path"].as_str().unwrap());
    assert_eq!(path.parent().unwrap(), root.join("process-logs"));
    assert_eq!(fs::read(path).unwrap(), b"before");
    let pid = marker_pid(&work, "starts");
    assert_eq!(getpgid(Some(pid)), Ok(pid));
    assert_eq!(getsid(Some(pid)), Ok(pid));

    let initial = result(&mut device, "process.log", log(id, 0, 64, 0));
    assert_eq!(bytes(&initial), b"before");
    assert_eq!(initial["base_offset"], 0);
    assert_eq!(initial["next_offset"], 6);
    assert_eq!(initial["exited"], false);
    let start = Instant::now();
    let empty = result(&mut device, "process.log", log(id, 6, 64, 180));
    assert!(start.elapsed() >= Duration::from_millis(160));
    assert_eq!(empty["next_offset"], 6);
    assert_eq!(empty["exited"], false);
    assert!(bytes(&empty).is_empty());

    let start = Instant::now();
    // Send the observation first, then let the writer publish. The read parks
    // until the write appears, so no fixed delay is needed to order them; the
    // assertions below still require the parked read to see the new bytes.
    device.send_raw(&serde_json::to_vec(&request(
        device.ready["runtime_instance_id"].as_str().unwrap(),
        "wait-publish",
        "process.log",
        log(id, 6, 2, 3000),
    )).unwrap());
    let after = thread::scope(|scope| {
        scope.spawn(|| {
            fs::write(work.join("go"), b"").unwrap();
        });
        let reply = receive(&mut device.output);
        assert_eq!(reply["request_id"], "wait-publish");
        assert_outcome(&reply, "completed", "known", None);
        reply["result"].clone()
    });
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(after["base_offset"], 6);
    assert_eq!(after["next_offset"], 8);
    assert_eq!(bytes(&after), b"af");
    assert_eq!(after["exited"], false);

    let ended = result(&mut device, "process.wait", json!({"process_id":id}));
    assert_eq!(ended["exit_code"], 7);
    assert_eq!(ended["terminated"], false);
    assert_eq!(ended["log_path"], first["log_path"]);
    assert!(ended["duration_ms"].as_f64().unwrap() >= 650.0);
    let status = result(&mut device, "process.status", json!({"process_id":id}));
    assert_eq!(status["state"], "exited");
    assert_eq!(status["finished_at"], ended["finished_at"]);
    assert_eq!(status["duration_ms"], ended["duration_ms"]);
    let last = result(&mut device, "process.log", log(id, 8, 256, 3000));
    assert_eq!(bytes(&last), b"ter");
    assert_eq!(last["next_offset"], 11);
    assert_eq!(last["exited"], true);
    assert_eq!(last["log_complete"], true);
    assert_eq!(fs::read(path).unwrap(), b"beforeafter");
    assert_eq!(
        fs::read(work.join("starts")).unwrap(),
        fs::read(work.join("finished")).unwrap()
    );
    assert!(!root.join("outside").exists());
    device.finish(true);
}

// @scenario process-log-truncated-stream-coordinates@c21e8c50e9121781
#[test]
fn exact_log_cap_preserves_file_bytes_and_original_stream_coordinates() {
    const CAP: usize = 2 * 1024 * 1024;
    const HEAD: usize = 256 * 1024;
    const TAIL: usize = 1024 * 1024;
    const END: &[u8] = b"done";
    const FIRST_MARKER: &[u8] = b"\n[... 786432 bytes omitted ...]\n";
    const SECOND_OUTPUT: usize = CAP - HEAD - TAIL - FIRST_MARKER.len();

    let (_fixture, root) = root();
    let mut output = vec![b'H'; HEAD];
    output.resize(CAP - TAIL, b'M');
    output.resize(CAP - 1, b'T');
    fs::write(root.join("output"), &output).unwrap();
    fs::write(root.join("more"), vec![b'B'; SECOND_OUTPUT]).unwrap();
    let cap_gate = GATE.replace("go", "reach-cap");
    let second_gate = GATE.replace("go", "second-cap");
    let exit_gate = GATE.replace("go", "finish-output");
    let command = format!(
        "/bin/cat output || exit 18; {cap_gate} printf X; \
         {second_gate} /bin/cat more || exit 19; {exit_gate} printf done"
    );

    let mut device = Process::start();
    let opened = result(&mut device, "exec", promotion(&root, &command, 15, 0));
    let id = opened["process_id"].as_str().unwrap();
    let path = Path::new(opened["log_path"].as_str().unwrap());
    let status = |device: &mut Process| result(device, "process.status", json!({"process_id":id}));
    let read = |device: &mut Process, offset, limit, base: usize, expected: &[u8]| {
        let chunk = result(device, "process.log", log(id, offset, limit, 0));
        assert_eq!(chunk["base_offset"], base);
        assert_eq!(chunk["next_offset"], base + expected.len());
        assert!(
            bytes(&chunk) == expected,
            "wrong bytes at original offset {base}"
        );
        chunk
    };

    let before = spin(|| {
        let row = status(&mut device);
        (row["next_offset"] == CAP - 1 && fs::metadata(path).unwrap().len() == (CAP - 1) as u64)
            .then_some(row)
    });
    assert_eq!(before["state"], "running");
    assert_eq!(before["log_complete"], true);
    assert_eq!(before["base_offset"], CAP - 1 - TAIL);
    assert!(
        fs::read(path).unwrap() == output,
        "log changed below the cap"
    );
    let before_read = read(&mut device, 0, 8, CAP - 1 - TAIL, b"MTTTTTTT");
    assert_eq!(before_read["log_complete"], true);
    assert_eq!(before_read["exited"], false);

    fs::write(root.join("reach-cap"), b"").unwrap();
    let capped = spin(|| {
        let row = status(&mut device);
        (row["next_offset"] == CAP && row["log_complete"] == false).then_some(row)
    });
    assert_eq!(capped["state"], "running");
    assert_eq!(capped["base_offset"], CAP - TAIL);
    output.push(b'X');
    let marker = FIRST_MARKER;
    let disk = fs::read(path).unwrap();
    assert!(disk.len() <= CAP);
    assert_eq!(disk.len(), HEAD + marker.len() + TAIL);
    assert!(
        disk[..HEAD] == output[..HEAD],
        "file did not preserve the first 256 KiB"
    );
    assert_eq!(&disk[HEAD..HEAD + marker.len()], marker);
    assert!(
        disk[HEAD + marker.len()..] == output[CAP - TAIL..],
        "file did not preserve the last 1 MiB"
    );
    let capped_read = read(&mut device, 0, 8, CAP - TAIL, b"TTTTTTTT");
    assert_eq!(capped_read["log_complete"], false);
    assert_eq!(capped_read["exited"], false);

    fs::write(root.join("second-cap"), b"").unwrap();
    output.resize(CAP + SECOND_OUTPUT, b'B');
    let second_marker = b"\n[... 786400 bytes omitted ...]\n";
    let second_disk = spin(|| {
        let row = status(&mut device);
        let bytes = fs::read(path).unwrap();
        (row["next_offset"] == output.len()
            && bytes.len() <= HEAD + TAIL + 64
            && bytes.last() == Some(&b'B'))
        .then_some(bytes)
    });
    assert_eq!(
        &second_disk[HEAD..HEAD + second_marker.len()],
        second_marker
    );
    assert!(second_disk[..HEAD] == output[..HEAD]);
    assert!(second_disk[HEAD + second_marker.len()..] == output[output.len() - TAIL..]);
    let second = status(&mut device);
    assert_eq!(second["next_offset"], output.len());
    let tail_start = output.len() - TAIL;
    assert_eq!(second["base_offset"], tail_start);
    assert_eq!(second["log_complete"], false);

    fs::write(root.join("finish-output"), b"").unwrap();
    let ended = result(&mut device, "process.wait", json!({"process_id":id}));
    assert_eq!(ended["exit_code"], 0);
    output.extend_from_slice(END);
    let last = output.len();
    let before_retirement = status(&mut device);
    assert_eq!(before_retirement["state"], "exited");
    assert_eq!(before_retirement["next_offset"], last);
    assert_eq!(before_retirement["base_offset"], last - TAIL);
    assert_eq!(before_retirement["log_complete"], false);
    let final_disk = fs::read(path).unwrap();
    assert!(final_disk.len() <= CAP);
    assert_eq!(final_disk.len(), second_disk.len() + END.len());
    assert!(final_disk[..second_disk.len()] == second_disk);
    assert_eq!(&final_disk[second_disk.len()..], END);
    let ending = last - 8;
    let live_end = read(&mut device, ending as u64, 8, ending, &output[ending..]);
    assert_eq!(live_end["exited"], true);
    assert_eq!(live_end["log_complete"], false);

    let retired = spin(|| {
        let row = status(&mut device);
        (row["base_offset"] == 0).then_some(row)
    });
    assert_eq!(retired["next_offset"], last);
    assert_eq!(retired["log_complete"], false);
    assert_eq!(
        read(&mut device, ending as u64, 8, ending, &output[ending..]),
        live_end
    );
    let head = read(&mut device, 0, HEAD, 0, &output[..HEAD]);
    assert_eq!(head["log_complete"], false);
    let crossing = read(
        &mut device,
        (HEAD - 4) as u64,
        8,
        HEAD - 4,
        &output[HEAD - 4..HEAD],
    );
    assert_eq!(crossing["log_complete"], false);
    let mut cursor = crossing["next_offset"].as_u64().unwrap();
    for base in (tail_start..last).step_by(HEAD) {
        let chunk = read(
            &mut device,
            cursor,
            HEAD,
            base,
            &output[base..(base + HEAD).min(last)],
        );
        assert_eq!(chunk["log_complete"], false);
        cursor = chunk["next_offset"].as_u64().unwrap();
    }
    let eof = read(&mut device, cursor, 8, last, b"");
    assert_eq!(eof["exited"], true);
    assert_eq!(eof["log_complete"], false);
    device.finish(true);
}

#[test]
fn sustained_output_drains_and_disk_retirement_preserves_raw_byte_coordinates() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let row = result(
        &mut device,
        "exec",
        promotion(
            &root,
            &format!("{GATE} printf HEAD; /bin/dd if=/dev/zero bs=65536 count=96 2>/dev/null; printf TAIL >&2"),
            15, 0,
        ),
    );
    let id = row["process_id"].as_str().unwrap();
    let log_path = row["log_path"].as_str().unwrap();
    fs::write(root.join("go"), b"").unwrap();
    let last = 6 * MIB + 8;
    let ended = result(&mut device, "process.wait", json!({"process_id":id}));
    assert_eq!(ended["exit_code"], 0);
    let first = result(&mut device, "process.log", log(id, 0, 3, 0));
    assert_eq!(first["base_offset"], last - 1024 * 1024);
    assert_eq!(first["next_offset"], last - 1024 * 1024 + 3);
    assert_eq!(first["exited"], false);
    assert_eq!(first["log_complete"], false);
    let disk = fs::read(log_path).unwrap();
    assert!(disk.len() <= 2 * 1024 * 1024);
    assert!(disk.starts_with(b"HEAD"));
    assert!(disk.ends_with(b"TAIL"));
    assert!(
        disk.windows(b"bytes omitted".len())
            .any(|window| window == b"bytes omitted")
    );

    let reply = device.exchange("future", "process.log", log(id, last + 1, 256, 0));
    assert_outcome(&reply, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
    let archive = spin(|| {
        let status = result(&mut device, "process.status", json!({"process_id":id}));
        (status["base_offset"] == 0).then_some(status)
    });
    assert_eq!(archive["next_offset"], last);
    assert_eq!(archive["duration_ms"], ended["duration_ms"]);
    let head = result(&mut device, "process.log", log(id, 0, 256 * 1024, 0));
    assert_eq!(head["next_offset"], 256 * 1024);
    assert!(bytes(&head).starts_with(b"HEAD"));
    let after_gap = result(&mut device, "process.log", log(id, 256 * 1024, 64, 0));
    assert!(after_gap["base_offset"].as_u64().unwrap() > 256 * 1024);
    assert_eq!(bytes(&after_gap), vec![0; 64]);
    let tail = result(&mut device, "process.log", log(id, last - 4, 64, 0));
    assert_eq!(tail["next_offset"], last);
    assert_eq!(bytes(&tail), b"TAIL");
    assert_eq!(tail["exited"], true);
    let mut edited = disk;
    edited[0] = b'X';
    fs::write(log_path, edited).unwrap();
    assert_outcome(
        &device.exchange("changed", "process.log", log(id, 0, 64, 0)),
        "rejected",
        "not_executed",
        Some("PROCESS_NOT_FOUND"),
    );
    device.finish(true);
}

#[test]
fn promotion_publishes_a_compacted_prefix_before_the_process_can_exit() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let command = format!(
        "printf HEAD; /bin/dd if=/dev/zero bs=65536 count=48 2>/dev/null || exit 18; \
         printf BEFORE >&2; {GATE} printf AFTER >&2"
    );
    let opened = result(&mut device, "exec", promotion(&root, &command, 2_000, 4));
    assert_eq!(opened["outcome"], "backgrounded");
    assert_eq!(opened["output"], "HEAD");
    let id = opened["process_id"].as_str().unwrap();
    let path = Path::new(opened["log_path"].as_str().unwrap());
    assert_eq!(path.parent(), Some(root.join("process-logs").as_path()));
    let filename = path.file_stem().unwrap().to_str().unwrap();
    let timestamp = filename.strip_prefix(&format!("{id}-")).unwrap();
    assert!(timestamp.parse::<u64>().unwrap() > 0);

    let initial = fs::read(path).unwrap();
    let marker = format!("\n[... {} bytes omitted ...]\n", 3 * MIB + 10 - MIB / 4 - MIB);
    let head = (MIB / 4) as usize;
    assert_eq!(initial.len(), head + marker.len() + MIB as usize);
    assert_eq!(&initial[..4], b"HEAD");
    assert!(initial[4..head].iter().all(|&byte| byte == 0));
    assert_eq!(&initial[head..head + marker.len()], marker.as_bytes());
    assert!(initial.ends_with(b"BEFORE"));

    fs::write(root.join("go"), b"").unwrap();
    let ended = result(&mut device, "process.wait", json!({"process_id":id}));
    assert_eq!(ended["exit_code"], 0);
    assert_eq!(ended["log_path"], opened["log_path"]);
    let final_log = fs::read(path).unwrap();
    assert_eq!(&final_log[..initial.len()], initial);
    assert_eq!(&final_log[initial.len()..], b"AFTER");
    device.finish(true);
}

// @proves DV-07 DV-28 DV-32
#[test]
// @scenario execution-workers-local-runtime@3557ec24cfc5b7d0
fn process_log_follow_reads_one_native_cursor_and_cancel_preserves_the_job() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let command = format!("printf ready; {GATE} printf done; exit 9");
    let started = result(&mut device, "exec", promotion(&root, &command, 600, 128));
    let process_id = started["process_id"].as_str().unwrap();
    let attach = |device: &mut Process, offset| {
        let mut params = log(process_id, offset, 1, 0);
        params["follow"] = json!(true);
        let opened = result(device, "process.log", params);
        assert_eq!(opened["mode"], "follow");
        assert_eq!(opened["process_id"], process_id);
        opened["stream_id"].as_str().unwrap().to_owned()
    };
    let stream = attach(&mut device, 0);
    let next = |device: &mut Process, stream: &str| {
        let event = result(device, "observation.next", json!({"stream_id":stream}));
        assert_eq!(event["event"]["stream_id"], stream);
        event["event"].clone()
    };
    for (index, expected) in b"ready".iter().enumerate() {
        let event = next(&mut device, &stream);
        assert_eq!(event["kind"], "data");
        assert_eq!(event["seq"], (index + 1).to_string());
        assert_eq!(event["base_offset"], index);
        assert_eq!(event["next_offset"], index + 1);
        assert_eq!(bytes(&event), [*expected]);
    }
    let cancel = result(&mut device, "observation.close", json!({"stream_id":stream}));
    assert_eq!(cancel, json!({"stream_id":stream,"observation":"cancelled","resource_effect":"none"}));
    assert_eq!(result(&mut device, "process.status", json!({"process_id":process_id}))["state"], "running");
    let resumed = attach(&mut device, 5);
    assert_ne!(resumed, stream);
    fs::write(root.join("go"), b"").unwrap();
    for (index, expected) in b"done".iter().enumerate() {
        let event = next(&mut device, &resumed);
        assert_eq!(event["seq"], (index + 1).to_string());
        assert_eq!(event["base_offset"], index + 5);
        assert_eq!(bytes(&event), [*expected]);
    }
    let end = next(&mut device, &resumed);
    assert_eq!(end["kind"], "end");
    assert_eq!(end["exit_code"], 9);
    device.finish(true);
}

#[test]
fn termination_waits_for_the_owned_group_and_cannot_target_a_different_runtime() {
    let (_fixture, root) = root();
    let mut launcher = super::child();
    launcher.stderr(Stdio::piped());
    let mut device = Process::from_command(launcher);
    let cmd = "printf '%s\\n' \"$$\" > leader; \
        (trap '' TERM; printf ready > term-ready; exec /bin/sleep 12) & descendant=$!; \
        printf '%s\\n' \"$descendant\" > descendant; wait \"$descendant\"";
    let row = result(&mut device, "exec", promotion(&root, cmd, 550, 100));
    let id = row["process_id"].as_str().unwrap();
    let leader = marker_pid(&root, "leader");
    let descendant = marker_pid(&root, "descendant");
    spin(|| root.join("term-ready").is_file().then_some(()));
    assert_eq!(getpgid(Some(descendant)), Ok(leader));
    let runtime = device.ready["runtime_instance_id"].as_str().unwrap();
    let mut foreign = Process::start();
    let unknown = foreign.exchange("unknown", "process.terminate", json!({"process_id":id}));
    assert_outcome(
        &unknown,
        "rejected",
        "not_executed",
        Some("PROCESS_NOT_FOUND"),
    );
    let stale = foreign.exchange("stale", "process.status",
        json!({"process_id":id,"original_runtime_instance_id":runtime}));
    assert_outcome(
        &stale,
        "rejected",
        "not_executed",
        Some("RUNTIME_INSTANCE_MISMATCH"),
    );
    let wrong = foreign.exchange("foreign", "process.status",
        json!({"process_id":id,"original_device_id":"other-device","original_runtime_instance_id":runtime}));
    assert_outcome(
        &wrong,
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    foreign.finish(true);
    assert_eq!(getpgid(Some(descendant)), Ok(leader));

    let receipt_started = Instant::now();
    let stopped = result(&mut device, "process.terminate", json!({"process_id":id}));
    if stopped["status"] != "stopped" {
        let listed = std::process::Command::new("/bin/ps")
            .args([
                "-p",
                &format!("{},{}", leader.as_raw_pid(), descendant.as_raw_pid()),
                "-o",
                "pid=,pgid=,ppid=,stat=",
            ])
            .output()
            .unwrap();
        let presence = test_kill_process_group(leader);
        let mut diagnostics = String::new();
        let mut stderr = device.child.stderr.take().unwrap();
        drop(device.input.take());
        device.child.wait().unwrap();
        stderr.read_to_string(&mut diagnostics).unwrap();
        panic!(
            "after {:?}: {stopped}; group presence {presence:?}; fixture process table: {}; diagnostic: {diagnostics}",
            receipt_started.elapsed(),
            String::from_utf8_lossy(&listed.stdout)
        );
    }
    assert_eq!(stopped["terminated"], true);
    assert_eq!(stopped["exit_code"], 137);
    assert_eq!(test_kill_process_group(leader), Err(Errno::SRCH));
    assert_eq!(getpgid(Some(descendant)), Err(Errno::SRCH));
    let repeated = result(&mut device, "process.terminate", json!({"process_id":id}));
    assert_eq!(repeated["status"], "already_ended");
    assert_eq!(repeated["terminated"], true);
    let facts = result(&mut device, "process.wait", json!({"process_id":id}));
    assert_eq!(facts["exit_code"], 137);
    assert_eq!(facts["terminated"], true);
    device.finish(true);
}

#[test]
fn eof_cancels_observation_and_only_stops_a_managed_launch() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let command = format!(
        "/bin/sh -c 'exec >/dev/null 2>&1; printf \"%s\\n\" \"$$\" > direct-pid; {GATE} printf kept > direct-done'"
    );
    let mut independent = promotion(&root, &format!("{command} &"), 5_000, 64);
    independent["background_on_budget"] = json!(false);
    let direct = result(&mut device, "exec", independent);
    let direct_pid = marker_pid(&root, "direct-pid");
    assert!(getpgid(Some(direct_pid)).is_ok());
    let managed = result(
        &mut device,
        "exec",
        promotion(
            &root,
            "printf \"%s\\n\" \"$$\" > managed-pid; exec /bin/sleep 12",
            550,
            64,
        ),
    );
    let managed_pid = marker_pid(&root, "managed-pid");
    let runtime = device.ready["runtime_instance_id"].as_str().unwrap();
    let wire = request(
        runtime,
        "wait-output",
        "process.log",
        log(managed["process_id"].as_str().unwrap(), 0, 64, 30_000),
    );
    device.send_raw(&serde_json::to_vec(&wire).unwrap());
    // The request frame is flushed before EOF, and the Device dequeues frames
    // in order: this observation is accepted before the EOF branch runs, so no
    // delay is needed to order them. The reply is still the drain path's own
    // `DEVICE_UNAVAILABLE`, which is what the assertions below require.
    let elapsed = Instant::now();
    drop(device.input.take());
    let reply = receive(&mut device.output);
    assert_eq!(reply["request_id"], "wait-output");
    assert_outcome(
        &reply,
        "rejected",
        "not_executed",
        Some("DEVICE_UNAVAILABLE"),
    );
    let launch = spin(|| device.child.try_wait().unwrap());
    assert!(launch.success());
    assert!(elapsed.elapsed() < Duration::from_secs(5));
    assert_eq!(test_kill_process_group(managed_pid), Err(Errno::SRCH));
    assert!(getpgid(Some(direct_pid)).is_ok());
    assert_eq!(direct["backgrounded"], false);
    fs::write(root.join("go"), b"").unwrap();
    spin(|| (fs::read(root.join("direct-done")).ok().as_deref() == Some(b"kept")).then_some(()));
}

#[test]
fn log_directory_symlink_cannot_redirect_cleanup_or_publication() {
    let (_fixture, root) = root();
    let target = tempfile::tempdir().unwrap();
    let foreign = target.path().join("unchanged.log");
    fs::write(&foreign, b"fixture").unwrap();
    symlink(target.path(), root.join("process-logs")).unwrap();
    let mut device = Process::start();
    let row = result(&mut device, "exec", promotion(&root, &format!("{GATE} printf memory"), 15, 0));
    fs::write(root.join("go"), b"").unwrap();
    assert_eq!(row["log_path"], "");
    let id = row["process_id"].as_str().unwrap();
    let finished = result(&mut device, "process.wait", json!({"process_id":id}));
    assert_eq!(finished["exit_code"], 0);
    let live = result(&mut device, "process.log", log(id, 0, 64, 0));
    assert_eq!(bytes(&live), b"memory");
    assert_eq!(live["log_complete"], false);
    assert_eq!(fs::read_dir(target.path()).unwrap().count(), 1);
    assert_eq!(fs::read(foreign).unwrap(), b"fixture");
    device.finish(true);
}

const MIB: u64 = 1024 * 1024;
const HOUR: Duration = Duration::from_secs(60 * 60);
const SEVEN_DAYS: Duration = Duration::from_secs(7 * 24 * 60 * 60);

fn log_fixture(path: &Path, prefix: &[u8], size: u64, modified: SystemTime) {
    let mut file = File::create(path).unwrap();
    file.write_all(prefix).unwrap();
    file.set_len(size).unwrap();
    file.set_times(FileTimes::new().set_modified(modified))
        .unwrap();
}

fn file_read(root: &Path, path: &Path, length: usize) -> Value {
    json!({"root":root,"path":path,"offset":0,"length":length})
}

fn open_empty_log(device: &mut Process, root: &Path) {
    let gate = root.join("empty-log-ready");
    let command = format!("{} exit 0", GATE.replace("go", "empty-log-ready"));
    let opened = result(device, "exec", promotion(root, &command, 15, 0));
    fs::write(&gate, b"").unwrap();
    let path = Path::new(opened["log_path"].as_str().unwrap());
    assert_eq!(path.parent().unwrap(), root.join("process-logs"));
    let ended = result(
        device,
        "process.wait",
        json!({"process_id":opened["process_id"]}),
    );
    assert_eq!(ended["exit_code"], 0);
    assert_eq!(fs::metadata(path).unwrap().len(), 0);
    fs::remove_file(gate).unwrap();
}

// @scenario process-log-retention-on-open@993134fbe1947a0c
#[test]
fn log_retention_checks_both_sides_of_seven_days_before_counting_volume() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let command = format!("printf before; {GATE} printf after");
    let active = result(&mut device, "exec", promotion(&root, &command, 15, 0));
    let original = Path::new(active["log_path"].as_str().unwrap());
    spin(|| (fs::read(original).ok().as_deref() == Some(b"before")).then_some(()));
    let dir = original.parent().unwrap();
    let now = SystemTime::now();
    let old = now - SEVEN_DAYS - HOUR;
    let fresh = now - SEVEN_DAYS + HOUR;
    let moved = dir.join("moved.log");
    fs::rename(original, &moved).unwrap();
    fs::write(original, b"replacement").unwrap();
    File::open(&moved)
        .unwrap()
        .set_times(FileTimes::new().set_modified(old))
        .unwrap();
    let expired = dir.join("expired.log");
    log_fixture(&expired, b"old", 3, old);
    let older = dir.join("older.log");
    log_fixture(&older, b"older", 32 * MIB, old - HOUR);
    let retained = dir.join("retained.log");
    log_fixture(&retained, b"new", 180 * MIB, fresh);
    let keep = dir.join("keep.txt");
    log_fixture(&keep, b"keep", 4, old);
    let alias = dir.join("alias.log");
    symlink(&keep, &alias).unwrap();
    let before = result(&mut device, "file.read", file_read(&root, &expired, 3));
    assert_eq!(bytes(&before), b"old");

    open_empty_log(&mut device, &root);
    for path in [&expired, &older] {
        let missing = device.exchange("expired-read", "file.read", file_read(&root, path, 3));
        assert_outcome(&missing, "failed", "not_executed", Some("PATH_NOT_FOUND"));
    }
    let saved = result(&mut device, "file.read", file_read(&root, &retained, 3));
    assert_eq!(bytes(&saved), b"new");
    assert_eq!(fs::metadata(&retained).unwrap().len(), 180 * MIB);
    assert_eq!(fs::read(keep).unwrap(), b"keep");
    assert!(fs::symlink_metadata(alias).unwrap().is_symlink());
    assert_eq!(fs::read(&moved).unwrap(), b"before");
    fs::write(root.join("go"), b"").unwrap();
    let waiter = result(
        &mut device,
        "process.wait",
        json!({"process_id":active["process_id"]}),
    );
    assert_eq!(waiter["exit_code"], 0);
    assert_eq!(fs::read(moved).unwrap(), b"beforeafter");
    assert_eq!(fs::read(original).unwrap(), b"replacement");
    device.finish(true);
}

// @scenario process-log-volume-oldest-first@dfb7d6f9b768ef2a
#[test]
fn log_retention_evicts_oldest_inactive_log_only_when_volume_exceeds_200_mib() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    let command = format!("printf before; {GATE} printf after");
    let active = result(&mut device, "exec", promotion(&root, &command, 15, 0));
    let writer = Path::new(active["log_path"].as_str().unwrap());
    spin(|| (fs::read(writer).ok().as_deref() == Some(b"before")).then_some(()));
    let dir = writer.parent().unwrap();
    let now = SystemTime::now();
    File::open(writer)
        .unwrap()
        .set_times(FileTimes::new().set_modified(now - 4 * HOUR))
        .unwrap();
    let oldest = dir.join("z-oldest.log");
    let middle = dir.join("a-middle.log");
    let newest = dir.join("b-newest.log");
    log_fixture(&oldest, b"old", 32 * MIB, now - 3 * HOUR);
    log_fixture(&middle, b"middle", 16 * MIB, now - 2 * HOUR);
    log_fixture(&newest, b"newest", 152 * MIB - 6, now - HOUR);

    open_empty_log(&mut device, &root);
    for path in [&oldest, &middle, &newest] {
        assert!(path.is_file(), "{path:?} was evicted at exactly 200 MiB");
    }

    log_fixture(&newest, b"newest", 176 * MIB, now - HOUR);
    open_empty_log(&mut device, &root);
    let missing = device.exchange("evicted-read", "file.read", file_read(&root, &oldest, 3));
    assert_outcome(&missing, "failed", "not_executed", Some("PATH_NOT_FOUND"));
    for (path, prefix, size) in [
        (&middle, b"middle", 16 * MIB),
        (&newest, b"newest", 176 * MIB),
    ] {
        let saved = result(
            &mut device,
            "file.read",
            file_read(&root, path, prefix.len()),
        );
        assert_eq!(bytes(&saved), prefix);
        assert_eq!(fs::metadata(path).unwrap().len(), size);
    }
    assert_eq!(fs::read(writer).unwrap(), b"before");
    fs::write(root.join("go"), b"").unwrap();
    let ended = result(
        &mut device,
        "process.wait",
        json!({"process_id":active["process_id"]}),
    );
    assert_eq!(ended["exit_code"], 0);
    assert_eq!(fs::read(writer).unwrap(), b"beforeafter");
    device.finish(true);
}

// @scenario process-log-retention-on-open@993134fbe1947a0c
#[test]
fn log_retention_and_publication_follow_each_request_root_independently() {
    let (_fixture, base) = root();
    let a = base.join("data-a");
    let b = base.join("data-b");
    let work = base.join("work");
    fs::create_dir(&work).unwrap();
    fs::write(work.join("cwd-marker"), b"").unwrap();
    let old = SystemTime::now() - SEVEN_DAYS - HOUR;
    for root in [&a, &b] {
        let directory = root.join("process-logs");
        fs::create_dir_all(&directory).unwrap();
        log_fixture(&directory.join("expired.log"), b"old", 3, old);
        for artifact in ["tool-results/result.txt", ".anywhere/compaction/context.md"] {
            let path = root.join(artifact);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            log_fixture(&path, b"kept", 4, old);
        }
    }
    log_fixture(&work.join("workspace.log"), b"work", 4, old);
    let mut device = Process::start();
    let mut paths = Vec::new();
    for (root, output) in [(&a, b"alpha"), (&b, b"bravo")] {
        let label = std::str::from_utf8(output).unwrap();
        let gate = work.join("go");
        if gate.exists() {
            fs::remove_file(&gate).unwrap();
        }
        let command = format!("{GATE} test -f cwd-marker && printf {label}");
        let mut params = promotion(&work, &command, 15, 0);
        params["root"] = json!(root);
        params["policy"]["sandbox_paths"]["writable"] = json!([work]);
        let started = result(&mut device, "exec", params);
        fs::write(gate, b"").unwrap();
        let ended = result(
            &mut device,
            "process.wait",
            json!({"process_id":started["process_id"]}),
        );
        assert_eq!(ended["exit_code"], 0);
        assert_eq!(ended["log_path"], started["log_path"]);
        let path = PathBuf::from(started["log_path"].as_str().unwrap());
        assert_eq!(path.parent().unwrap(), root.join("process-logs"));
        assert_eq!(fs::read(&path).unwrap(), output);
        let expired = root.join("process-logs/expired.log");
        assert_outcome(
            &device.exchange("root-expired", "file.read", file_read(root, &expired, 3)),
            "failed",
            "not_executed",
            Some("PATH_NOT_FOUND"),
        );
        if root == &a {
            assert_eq!(
                fs::read(b.join("process-logs/expired.log")).unwrap(),
                b"old"
            );
            assert_eq!(fs::read_dir(b.join("process-logs")).unwrap().count(), 1);
        }
        paths.push(path);
    }
    assert_eq!(fs::read(&paths[0]).unwrap(), b"alpha");
    assert_eq!(fs::read(&paths[1]).unwrap(), b"bravo");
    for root in [&a, &b] {
        assert_eq!(fs::read_dir(root.join("process-logs")).unwrap().count(), 1);
        for artifact in ["tool-results/result.txt", ".anywhere/compaction/context.md"] {
            assert_eq!(fs::read(root.join(artifact)).unwrap(), b"kept");
        }
    }
    assert_eq!(fs::read(work.join("workspace.log")).unwrap(), b"work");
    assert!(!work.join("process-logs").exists());
    device.finish(true);
}

#[test]
fn a_reaped_leader_cannot_authorize_a_cleanup_signal_by_historical_group_id() {
    let (_fixture, root) = root();
    let mut launcher = super::child();
    launcher.stderr(Stdio::piped());
    let mut device = Process::from_command(launcher);
    let leader_gate = GATE.replace("go", "leader_go");
    let command = format!(
        "(trap '' TERM HUP; printf ready > marker; {GATE} printf self-exit > survived) \
        </dev/null >/dev/null 2>&1 & descendant=$!; \
        printf '%s\\n' \"$descendant\" > descendant; printf '%s\\n' \"$$\" > leader; \
        {leader_gate} exit 0"
    );
    let active = result(&mut device, "exec", promotion(&root, &command, 550, 0));
    let leader = marker_pid(&root, "leader");
    let descendant = marker_pid(&root, "descendant");
    spin(|| root.join("marker").is_file().then_some(()));
    assert_eq!(getpgid(Some(descendant)), Ok(leader));
    fs::write(root.join("leader_go"), b"").unwrap();
    let waiter = result(
        &mut device,
        "process.wait",
        json!({"process_id":active["process_id"]}),
    );
    assert_eq!(waiter["exit_code"], 0);
    assert_eq!(waiter["terminated"], false);
    assert_eq!(getpgid(Some(leader)), Err(Errno::SRCH));
    assert_eq!(getpgid(Some(descendant)), Ok(leader));
    let mut stderr = device.child.stderr.take().unwrap();
    device.finish(false);
    let mut text = String::new();
    stderr.read_to_string(&mut text).unwrap();
    let report = text
        .lines()
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .unwrap();
    assert_eq!(
        report,
        json!({"kind":"runtime_cleanup", "cleanup_status":"cleanup_unverified",
        "reason":"group_ownership_unverifiable", "unverified_groups":1, "signals_sent":0})
    );
    assert_eq!(getpgid(Some(descendant)), Ok(leader));
    fs::write(root.join("go"), b"").unwrap();
    spin(|| (fs::read(root.join("survived")).ok().as_deref() == Some(b"self-exit")).then_some(()));
}

// @scenario process-device-crash-restart@901fe66b01f1b8da
#[test]
fn device_crash_keeps_the_streamed_log_and_forgets_the_process_id() {
    let (_fixture, root) = root();
    let mut device = Process::start();
    // The first line is written and flushed before the process keeps running;
    // the gate holds it open so the crash lands while it is still running.
    let command = "printf 'streamed-before-crash\\n'; i=0; while [ \"$i\" -lt 300 ]; do /bin/sleep 0.03; i=$((i+1)); done";
    let opened = result(&mut device, "exec", promotion(&root, command, 15, 0));
    let id = opened["process_id"].as_str().unwrap().to_owned();
    let path = PathBuf::from(opened["log_path"].as_str().unwrap());
    let original_runtime = device.ready["runtime_instance_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(path.parent().unwrap(), root.join("process-logs"));
    let written = b"streamed-before-crash\n";
    spin(|| (fs::read(&path).ok().as_deref() == Some(written)).then_some(()));
    assert_eq!(
        result(&mut device, "process.status", json!({"process_id":id}))["state"],
        "running"
    );

    // Crash: the device process is killed outright, without the EOF shutdown path.
    device.child.kill().unwrap();
    device.child.wait().unwrap();
    drop(device.input.take());
    assert_eq!(
        fs::read(&path).unwrap(),
        written,
        "the crash must keep the streamed log"
    );
    let listed = fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert!(
        listed
            .iter()
            .any(|name| name.starts_with(&format!("{id}-"))),
        "the log must stay findable by process id prefix: {listed:?}"
    );

    // Restart against the same data root: a new Runtime with an empty process table.
    let mut replacement = Process::start();
    let restarted = replacement.ready["runtime_instance_id"].as_str().unwrap();
    assert_ne!(restarted, original_runtime, "a restart is a new Runtime");
    for (label, operation, params) in [
        ("status", "process.status", json!({"process_id":id})),
        ("log", "process.log", log(&id, 0, 64, 0)),
        ("wait", "process.wait", json!({"process_id":id})),
        ("terminate", "process.terminate", json!({"process_id":id})),
    ] {
        let reply = replacement.exchange(label, operation, params);
        assert_outcome(
            &reply,
            "rejected",
            "not_executed",
            Some("PROCESS_NOT_FOUND"),
        );
    }
    let stale = replacement.exchange("stale", "process.status", json!({
        "process_id":id,  "original_runtime_instance_id":original_runtime,
    }));
    assert_outcome(
        &stale,
        "rejected",
        "not_executed",
        Some("RUNTIME_INSTANCE_MISMATCH"),
    );

    // The archived file is untouched by the restart and still readable by path.
    assert_eq!(fs::read(&path).unwrap(), written);
    let read = result(
        &mut replacement,
        "file.read",
        json!({
            "root": root, "path": path, "offset": 0, "length": 64,
        }),
    );
    assert_eq!(bytes(&read), written);
    replacement.finish(true);
}

/// Regression for the macOS pipe-inheritance race: the standard library
/// builds a `Stdio::piped()` pipe with `pipe(2)` and only then marks it
/// close-on-exec, so a concurrent launch on another thread used to inherit
/// the still-inheritable ends. A backgrounded child that kept such an end
/// open held the write side of a *different* session's stdin pipe and
/// delayed its EOF by its own lifetime (observed: the ~9s gate loop and the
/// 12s managed sleep, stalling `read(0)` for 10-11s). The spawn locks in
/// the fixture and in the Device serialize pipe creation against forks.
///
/// This test launches many devices in parallel, each keeping a long-lived
/// background descendant, then closes every session's stdin at once. Every
/// device must observe EOF and exit well inside the gate window; without
/// the locks at least one session's EOF is held back by another session's
/// descendant and this times out.
#[test]
fn parallel_sessions_do_not_inherit_each_others_stdin_pipe() {
    const SESSIONS: usize = 16;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(SESSIONS));
    let mut workers = Vec::new();
    for _ in 0..SESSIONS {
        let barrier = std::sync::Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            let (_fixture, root) = root();
            let mut device = Process::start();
            // A background descendant that outlives its launcher by ~9s,
            // exactly the lifetime that used to hold a foreign pipe end.
            let command = format!(
                "exec >/dev/null 2>&1; printf '%s\\n' \"$$\" > direct-pid; {GATE} printf kept > direct-done"
            );
            result(&mut device, "exec", promotion(&root, &command, 15, 0));
            // The gate keeps the descendant alive for ~9s, the lifetime that
            // used to hold a foreign pipe end past the session's stdin close.
            barrier.wait();
            let elapsed = Instant::now();
            drop(device.input.take());
            // EOF turns into a clean device exit. A leaked write end would
            // keep read(0) blocked until the descendant exits.
            spin(|| device.child.try_wait().unwrap());
            assert!(
                elapsed.elapsed() < Duration::from_secs(5),
                "device session saw a foreign-held stdin pipe"
            );
            assert!(device.child.wait().unwrap().success());
        }));
    }
    for worker in workers {
        worker.join().unwrap();
    }
}
