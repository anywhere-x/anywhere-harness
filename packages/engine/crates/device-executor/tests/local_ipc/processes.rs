use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::Command,
    thread,
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::{
    io::Errno,
    process::{Pid, getpgid, getuid},
};
use serde_json::{Value, json};

use super::{Process, assert_outcome, child, receive, request};

fn policy(writable: &[&str]) -> Value {
    json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":writable}})
}

fn exec(root: &Path, command: &str) -> Value {
    json!({
        "root":root,"cwd":root,"command":command,"policy":policy(&["."]),
        "timeout_ms":5000,"max_output_bytes":8192,"background_on_budget":false,
    })
}

fn terminal(root: &Path, command: &str) -> Value {
    json!({"root":root,"cwd":root,"command":command,"policy":policy(&["."]),"cols":80,"rows":24})
}

fn temp_root() -> (tempfile::TempDir, PathBuf) {
    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    (fixture, root)
}

// @scenario sandbox-literal-data-root@4b4456b50abb5d5f
#[test]
fn exec_enforces_seatbelt_paths_and_preserves_the_account_cwd_and_literal_environment() {
    let (_fixture, root) = temp_root();
    let allowed = root.join("allowed\" \\ (folder)");
    let read_denied = allowed.join("unreadable");
    let write_denied = allowed.join("unchanged");
    fs::create_dir(&allowed).unwrap();
    fs::write(&read_denied, b"opaque fixture").unwrap();
    fs::write(&write_denied, b"original").unwrap();
    symlink(&read_denied, allowed.join("alias")).unwrap();
    let mut command = child();
    command.env("FIXTURE_HOST_ONLY", "synthetic-parent-value");
    let mut process = Process::from_command(command);
    assert_eq!(process.ready["sandbox"], "seatbelt");
    let script = concat!(
        "test ! -t 0 && ! IFS= read -r line && ",
        "test \"$(/usr/bin/id -u)\" = \"$FIXTURE_UID\" && ",
        "test -z \"${FIXTURE_HOST_ONLY+x}\" && ",
        "test \"$(pwd -P)\" = \"$PWD\" && ",
        "printf '%s' \"$FIXTURE_INPUT\" > accepted && ",
        "! (printf outside > ../forbidden) 2>/dev/null && ",
        "! (cat unreadable) 2>/dev/null && ",
        "! (cat alias) 2>/dev/null && ",
        "! (printf overwrite > unchanged) 2>/dev/null && ",
        "printf out; printf err >&2; exit 7"
    );
    let mut params = exec(&root, script);
    params["cwd"] = json!(allowed);
    params["env"] = json!({"FIXTURE_INPUT":"$literal `value`", "FIXTURE_UID":getuid().as_raw().to_string(), "PWD":"/"});
    params["policy"]["sandbox_paths"] =
        json!({"writable":[allowed], "read_denied":[read_denied], "write_denied":[write_denied]});
    let result = process.exchange("restricted", "exec", params);
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(
        result["result"],
        json!({"outcome":"failed","exit_code":7,"output":"outerr","truncated":false,"timed_out":false,"backgrounded":false})
    );
    assert_eq!(
        fs::read(allowed.join("accepted")).unwrap(),
        b"$literal `value`"
    );
    assert_eq!(fs::read(write_denied).unwrap(), b"original");
    assert!(!root.join("forbidden").exists());
    process.finish(true);
}

// The first case above proves fork inheritance with `( … )` subshells. This
// one adds the pieces it does not state, on the same installed Seatbelt device:
// an exec'd child (a separate `/bin/sh`, not a subshell) inherits the profile,
// so it can neither write outside the writable root nor read an explicit
// read-deny path; a permitted read still works, so the deny — not path
// resolution — is what blocks the opaque file; and the data root itself carries
// a quote and a backslash, so it is path data and never shell syntax.
// Every check lives in the one launched command, so its exit code and stdout
// are the conclusion for that single launch, and the side effects are then
// verified against it on disk.
// @scenario sandbox-literal-data-root@4b4456b50abb5d5f
// @scenario sandbox-background-child-inherits-scope@181e52d5127a8891
// @scenario sandbox-writable-scope@2100ed423a4144e2
#[test]
fn seatbelt_profile_is_inherited_by_an_exec_child_and_the_odd_root_is_data() {
    let (_fixture, base) = temp_root();
    let root = base.join("root \"q\" \\ b");
    fs::create_dir(&root).unwrap();
    let permitted = root.join("permitted");
    let opaque = root.join("opaque");
    fs::write(&permitted, b"readable").unwrap();
    fs::write(&opaque, b"secret").unwrap();
    let mut process = Process::start();
    assert_eq!(process.ready["sandbox"], "seatbelt");
    let script = concat!(
        "test \"$(cat permitted)\" = readable && ",
        "{ /bin/sh -c 'test \"$(cat permitted)\" = readable && ",
        "printf child > child-allowed && ",
        "! (printf child > ../escape) 2>/dev/null && ",
        "! cat opaque 2>/dev/null' & child=$!; wait \"$child\"; } && ",
        "! (printf parent > ../escape) 2>/dev/null && ",
        "printf ok"
    );
    let mut params = exec(&root, script);
    params["policy"]["sandbox_paths"] = json!({"writable":[root], "read_denied":[opaque]});
    let result = process.exchange("inherit", "exec", params);
    assert_outcome(&result, "completed", "known", None);
    assert_eq!(
        result["result"],
        json!({"outcome":"completed","exit_code":0,"output":"ok","truncated":false,"timed_out":false,"backgrounded":false})
    );
    assert_eq!(fs::read(root.join("child-allowed")).unwrap(), b"child");
    assert!(
        !base.join("escape").exists(),
        "a child wrote outside the writable root"
    );
    assert_eq!(fs::read(&opaque).unwrap(), b"secret");
    process.finish(true);
}

// A synthetic `~/.ssh` inside a throwaway fixture: the "home" is an isolated
// directory named by the request's own environment, never the account's real
// home, and `id_rsa` is an ordinary readable file holding no credential.
// With `~/.ssh` in `read_denied`, reading `id_rsa` is refused by Seatbelt
// while an un-named sibling in the same home stays readable, so the explicit
// deny — not path resolution — is what blocks it. Dropping only that one
// rule and re-running the same sandboxed command on the same device makes
// the very same file readable again: the sandbox adds no credential denial
// of its own (DV-10).
// @scenario sandbox-explicit-deny-and-writable-roots@545f98662bd3840b
// @scenario sandbox-writable-scope@2100ed423a4144e2
#[test]
fn a_synthetic_ssh_key_is_unreadable_only_while_explicitly_read_denied() {
    let (_fixture, base) = temp_root();
    let root = base.join("data-root");
    let home = base.join("isolated-home");
    let ssh = home.join(".ssh");
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(&ssh).unwrap();
    fs::write(ssh.join("id_rsa"), b"synthetic fixture, not a key").unwrap();
    fs::write(home.join("notes.txt"), b"un-named neighbour").unwrap();
    let mut process = Process::start();
    assert_eq!(process.ready["sandbox"], "seatbelt");
    // The un-named sibling must be readable, then the key read decides the
    // exit code: 23 only when the key is refused. `cd` is not involved, so
    // a refused read cannot be confused with a missing directory.
    let script = concat!(
        "test \"$(cat \"$FIXTURE_HOME/notes.txt\")\" = \"un-named neighbour\" || exit 24; ",
        "if cat \"$FIXTURE_HOME/.ssh/id_rsa\" >/dev/null 2>&1; then exit 0; else exit 23; fi"
    );
    let mut denied = exec(&root, script);
    denied["env"] = json!({"FIXTURE_HOME": home});
    denied["policy"]["sandbox_paths"] = json!({"writable":[root], "read_denied":[ssh]});
    let reply = process.exchange("denied", "exec", denied);
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(
        reply["result"],
        json!({"outcome":"failed","exit_code":23,"output":"","truncated":false,"timed_out":false,"backgrounded":false})
    );

    // Only the `read_denied` rule is removed; the same sandboxed command on
    // the same device and data root now reads the same file.
    let mut allowed = exec(&root, script);
    allowed["env"] = json!({"FIXTURE_HOME": home});
    let reply = process.exchange("allowed", "exec", allowed);
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(
        reply["result"],
        json!({"outcome":"completed","exit_code":0,"output":"","truncated":false,"timed_out":false,"backgrounded":false})
    );
    assert_eq!(
        fs::read(ssh.join("id_rsa")).unwrap(),
        b"synthetic fixture, not a key"
    );
    process.finish(true);
}

// The writable scope is exactly the directories this request lists, never
// the data root plus a temp directory baked in by the Device. Each run is
// one launched command that checks four directories in turn: it must
// enter the directory first, so "cannot cd" is never mistaken for "write
// refused", then attempt one write and exit with a code naming the
// directory unless the outcome matches what this listing permits. Exit 0
// is therefore the conclusion for that single launch, and the in-scope
// files are then confirmed on disk. Listing the data root alone leaves the
// temp directory closed; listing the temp directory alone closes the data
// root; listing both opens both. The control directory outside both is
// never writable.
// The fourth probe is the explicit write denial: a sub-directory inside the
// data root named in `write_denied` stays refused even while the data root
// is writable, so the explicit denial outranks the write allowance rather
// than being merged into it (DV-10). While the data root itself is not
// writable (`only-tmp`) the denied sub-directory is refused either way, so
// that listing does not distinguish the two and is not used for it.
// @scenario sandbox-explicit-deny-and-writable-roots@545f98662bd3840b
// @scenario sandbox-writable-scope@2100ed423a4144e2
#[test]
fn the_writable_scope_is_exactly_the_listed_data_root_and_temp_directory() {
    let (_fixture, base) = temp_root();
    let root = base.join("data-root");
    let tmp = base.join("declared-tmp");
    let control = base.join("control");
    let denied = root.join("write-denied");
    for directory in [&root, &tmp, &control, &denied] {
        fs::create_dir(directory).unwrap();
    }
    // `enter` must succeed or the whole command fails with 90, distinct from
    // every verdict code. `attempt` is the one write: it records whether the
    // write succeeded without exiting, and `verdict` compares that with what
    // this listing permits. 6x = "should have been writable but was not",
    // 7x = "should have been refused but succeeded".
    let check = |directory: &Path, code: u8, allowed: bool| {
        let enter = format!("cd {} || exit 90", directory.display());
        let attempt = "if printf x 2>/dev/null >probe; then w=yes; else w=no; fi";
        let verdict = if allowed {
            format!("test \"$w\" = yes || exit {code}")
        } else {
            format!("test \"$w\" = no || exit {}", code + 10)
        };
        format!("{enter}; {attempt}; {verdict}")
    };
    let mut process = Process::start();
    assert_eq!(process.ready["sandbox"], "seatbelt");
    for (id, writable, in_root, in_tmp, in_denied) in [
        ("only-root", vec![root.as_path()], true, false, false),
        ("only-tmp", vec![tmp.as_path()], false, true, false),
        ("both", vec![root.as_path(), tmp.as_path()], true, true, false),
    ] {
        let script = format!(
            "{}; {}; {}; {}; printf done",
            check(&root, 60, in_root),
            check(&tmp, 61, in_tmp),
            check(&control, 62, false),
            check(&denied, 63, in_denied)
        );
        let mut params = exec(&root, &script);
        params["policy"]["sandbox_paths"] =
            json!({"writable": writable, "write_denied": [denied]});
        let reply = process.exchange(id, "exec", params);
        assert_outcome(&reply, "completed", "known", None);
        assert_eq!(
            reply["result"],
            json!({"outcome":"completed","exit_code":0,"output":"done","truncated":false,"timed_out":false,"backgrounded":false}),
            "{id}: {reply}"
        );
        assert_eq!(root.join("probe").exists(), in_root, "{id}: data root");
        assert_eq!(tmp.join("probe").exists(), in_tmp, "{id}: temp directory");
        assert!(
            !denied.join("probe").exists(),
            "{id}: explicitly write-denied sub-directory"
        );
        let _ = fs::remove_file(root.join("probe"));
        let _ = fs::remove_file(tmp.join("probe"));
    }
    assert!(!control.join("probe").exists());
    process.finish(true);
}

#[test]
fn exec_checks_the_explicit_policy_and_drains_output_after_reaching_the_prefix_limit() {
    let (_fixture, root) = temp_root();
    let mut process = Process::start();
    let mut plain = exec(&root, "printf plain > plain");
    plain["policy"] = json!({"apply_sandbox":false,"outside_sandbox":false});
    let reply = process.exchange("without-sandbox", "exec", plain);
    assert_eq!(reply["result"]["outcome"], "completed");
    assert_eq!(fs::read(root.join("plain")).unwrap(), b"plain");
    for (override_policy, actual) in [
        (
            json!({"apply_sandbox":false,"outside_sandbox":true}),
            "INVALID_ARGUMENT",
        ),
        (policy(&["*"]), "PERMISSION_DENIED"),
        (policy(&["/"]), "PERMISSION_DENIED"),
    ] {
        let mut params = exec(&root, "printf x > should-not-exist");
        params["policy"] = override_policy;
        let rejected = process.exchange("restricted", "exec", params);
        assert_outcome(&rejected, "rejected", "not_executed", Some(actual));
    }
    let mut bad_env = exec(&root, "exit 0");
    bad_env["env"] = json!({"invalid=name":"value"});
    assert_outcome(
        &process.exchange("bad-env", "exec", bad_env),
        "rejected",
        "not_executed",
        Some("INVALID_ARGUMENT"),
    );
    assert!(!root.join("should-not-exist").exists());

    let mut params = exec(
        &root,
        "printf head; /bin/dd if=/dev/zero bs=65536 count=5 2>/dev/null; printf done > completed",
    );
    params["max_output_bytes"] = json!(4);
    let clipped = process.exchange("limited", "exec", params);
    assert_outcome(&clipped, "completed", "known", None);
    assert_eq!(
        clipped["result"],
        json!({"outcome":"completed","exit_code":0,"output":"head","truncated":true,"timed_out":false,"backgrounded":false})
    );
    assert_eq!(fs::read(root.join("completed")).unwrap(), b"done");
    process.finish(true);
}

// The markers only contain IDs of processes spawned in this request's fixture.
fn sleeping_group(marker: &str) -> String {
    format!(
        "trap '' HUP; /bin/sleep 12 & descendant=$!; printf '%s %s\\n' \"$$\" \"$descendant\" > {marker}; wait \"$descendant\""
    )
}

fn wait_until<T>(mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(outcome) = probe() {
            return outcome;
        }
        assert!(
            Instant::now() < deadline,
            "fixture state did not arrive before its deadline"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn group_ids(root: &Path, marker: &str) -> [Pid; 2] {
    wait_until(|| {
        let text = fs::read_to_string(root.join(marker)).ok()?;
        if !text.ends_with('\n') {
            return None;
        }
        let ids = text
            .split_ascii_whitespace()
            .map(str::parse::<i32>)
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let [leader, descendant] = ids.as_slice() else {
            return None;
        };
        let leader = Pid::from_raw(*leader)?;
        let descendant = Pid::from_raw(*descendant)?;
        assert_eq!(getpgid(Some(leader)), Ok(leader));
        assert_eq!(getpgid(Some(descendant)), Ok(leader));
        Some([leader, descendant])
    })
}

fn group_has_stopped([leader, descendant]: [Pid; 2]) {
    // On Darwin getpgid also returns ESRCH for an unreaped zombie. Query the
    // original leader in the process table to distinguish exit from reaping.
    let entry = Command::new("/bin/ps")
        .args(["-p", &leader.as_raw_pid().to_string(), "-o", "pid="])
        .output()
        .unwrap();
    assert_eq!(entry.status.code(), Some(1));
    assert!(entry.stdout.is_empty());
    wait_until(|| (getpgid(Some(descendant)) == Err(Errno::SRCH)).then_some(()));
}

#[test]
fn process_observation_allows_another_observation_and_command_to_overtake() {
    let (_fixture, root) = temp_root();
    let mut device = Process::start();
    let start = device.exchange("start", "exec", json!({
        "root":root,"cwd":root,"command":"exec /bin/sleep 20","policy":policy(&["."]),
        "timeout_ms":15,"max_output_bytes":0,"background_on_budget":true
    }));
    assert_outcome(&start, "completed", "known", None);
    let id = &start["result"]["process_id"];
    let runtime = device.ready["runtime_instance_id"].as_str().unwrap().to_owned();
    let send = |device: &mut Process, request_id: &str, operation: &str, params| {
        let wire = request(&runtime, request_id, operation, params);
        device.send_raw(&serde_json::to_vec(&wire).unwrap());
    };
    send(&mut device, "log", "process.log", json!({
        "process_id":id,"offset":0,"max_bytes":4096,"wait_ms":30000,"follow":false
    }));
    send(&mut device, "wait", "process.wait", json!({"process_id":id}));
    send(&mut device, "status", "process.status", json!({"process_id":id}));
    send(&mut device, "stat", "file.stat", json!({"root":root,"path":"."}));
    let mut first = [receive(&mut device.output), receive(&mut device.output)];
    first.sort_by(|a,b| a["request_id"].as_str().cmp(&b["request_id"].as_str()));
    assert_eq!(first[0]["request_id"], "stat");
    assert_eq!(first[0]["result"]["exists"], true);
    assert_eq!(first[1]["request_id"], "status");
    assert_eq!(first[1]["result"]["state"], "running");
    for index in 0..20 {
        send(
            &mut device,
            &format!("wait-{index}"),
            "process.wait",
            json!({"process_id":id}),
        );
    }
    send(&mut device, "later-status", "process.status", json!({"process_id":id}));
    let later_status = receive(&mut device.output);
    assert_eq!(later_status["request_id"], "later-status");
    assert_outcome(&later_status, "completed", "known", None);
    assert_eq!(later_status["result"]["state"], "running");

    send(&mut device, "stop", "process.terminate", json!({"process_id":id}));
    let mut last = std::collections::HashMap::new();
    for _ in 0..23 {
        let reply = receive(&mut device.output);
        let request_id = reply["request_id"].as_str().unwrap().to_owned();
        assert!(last.insert(request_id, reply).is_none());
    }
    assert_eq!(last["log"]["result"]["exited"], true);
    assert_eq!(last["stop"]["operation"], "process.terminate");
    assert_eq!(last["wait"]["result"]["terminated"], true);
    for index in 0..20 {
        assert_eq!(last[&format!("wait-{index}")]["result"]["terminated"], true);
    }
    for reply in first.iter().chain(last.values()) {
        assert!(reply.get("device_id").is_none());
        assert_eq!(reply["runtime_instance_id"], runtime);
        assert_outcome(reply, "completed", "known", None);
    }
    device.finish(true);
}

fn dispatch_exec(proc: &mut Process, params: Value) {
    let wire = request(
        proc.ready["runtime_instance_id"].as_str().unwrap(),
        "group",
        "exec",
        params,
    );
    proc.send_raw(&serde_json::to_vec(&wire).unwrap());
}

#[test]
// @scenario device-entry-exec@7ff12d29bae8b99a
fn foreground_timeout_stops_the_original_group_before_returning() {
    let (_fixture, root) = temp_root();
    let mut process = Process::start();
    let mut params = exec(&root, &sleeping_group("timeout-pids"));
    params["timeout_ms"] = json!(1500);
    dispatch_exec(&mut process, params);
    let ids = group_ids(&root, "timeout-pids");
    let reply = receive(&mut process.output);
    assert_eq!(reply["request_id"], "group");
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(reply["result"]["outcome"], "failed");
    assert_eq!(reply["result"]["timed_out"], true);
    assert_eq!(reply["result"]["exit_code"], 137);
    group_has_stopped(ids);
    process.finish(true);
}

#[test]
// @scenario device-endpoint-unknown-copy@6d4d64b0e29e93e4
fn host_eof_interrupts_inflight_exec_and_preserves_unknown_result() {
    let (_fixture, root) = temp_root();
    let mut process = Process::start();
    dispatch_exec(&mut process, exec(&root, &sleeping_group("eof-pids")));
    let ids = group_ids(&root, "eof-pids");
    let started = Instant::now();
    drop(process.input.take());
    let reply = receive(&mut process.output);
    assert_eq!(reply["request_id"], "group");
    assert_outcome(&reply, "failed", "unknown", Some("RESULT_UNKNOWN"));
    assert!(wait_until(|| process.child.try_wait().unwrap()).success());
    assert!(started.elapsed() < Duration::from_secs(6));
    group_has_stopped(ids);
}

// @scenario macos-local-terminal-login-shell@f87c8e6c6f2e7f34
// @scenario engine-local-runtime@f4384a2c6fe13323
// @proves CF-13
// CF-13: the Engine declares no interpreter or Node extension of its own; a
// terminal on the local machine is the device executor's capability, opened
// and driven here over the Device's own IPC as a POSIX PTY, with no engine
// and no extension in the path.
#[test]
fn terminal_default_login_shell_uses_the_account_and_stays_in_the_owned_group() {
    let (_fixture, root) = temp_root();
    let cwd = root.join("selected workspace");
    let home = cwd.join("startup");
    fs::create_dir_all(&home).unwrap();
    let account = Command::new("/usr/bin/dscacheutil")
        .args(["-q", "user", "-a", "uid", &getuid().as_raw().to_string()])
        .output()
        .unwrap();
    assert!(account.status.success());
    let account = String::from_utf8(account.stdout).unwrap();
    let expected = account
        .lines()
        .find_map(|line| {
            line.strip_prefix("shell: ")
                .filter(|shell| !shell.is_empty())
        })
        .unwrap_or("/bin/sh");
    let startup = "export FIXTURE_LOGIN=loaded\nprintf allowed > startup-allowed\n(printf outside > ../startup-outside) 2>/dev/null || :\n";
    for file in [".zprofile", ".bash_profile", ".profile"] {
        fs::write(home.join(file), startup).unwrap();
    }
    fs::write(home.join(".zshrc"), "export FIXTURE_ZSHRC=loaded\n").unwrap();
    let mut host = child();
    host.env("SHELL", "/bin/false");
    let mut device = Process::from_command(host);
    assert_eq!(device.ready["shell"], "/bin/sh");
    let params = json!({
        "root": root, "cwd": cwd, "cols": 80, "rows": 24, "policy": policy(&["selected workspace"]),
        "env": {"HOME": home, "ZDOTDIR": home, "PWD": "/", "FIXTURE_PTY_ENV": "from-request"},
    });
    let opened = device.exchange("login", "terminal.open", params.clone());
    if matches!(expected, "/bin/zsh" | "/bin/bash" | "/bin/sh") {
        assert_outcome(&opened, "completed", "known", None);
        let id = opened["result"]["terminal_id"].as_str().unwrap();
        let command = format!(
            "{}{}{}\n",
            "case $- in *i*) ;; *) exit 10;; esac\n",
            "printf '%s\\n' \"$SHELL\" \"$(pwd -P)\" \"$PWD\" \"$FIXTURE_LOGIN\" \"$FIXTURE_ZSHRC\" \"$FIXTURE_PTY_ENV\" > facts\n\
             printf allowed > command-allowed; (printf outside > ../command-outside) 2>/dev/null\n",
            sleeping_group("group"),
        );
        let input = device.exchange(
            "input",
            "terminal.input",
            json!({
                "terminal_id": id, "input_id": "inspect", "data_b64": STANDARD.encode(command),
            }),
        );
        assert_outcome(&input, "completed", "known", None);
        let group = group_ids(&cwd, "group");
        let process = Command::new("/bin/ps")
            .args(["-p", &group[0].as_raw_pid().to_string(), "-o", "comm="])
            .output()
            .unwrap();
        assert!(process.status.success());
        let executable = String::from_utf8(process.stdout).unwrap();
        assert_eq!(
            Path::new(executable.trim()).file_name(),
            Path::new(expected).file_name()
        );
        let facts = fs::read_to_string(cwd.join("facts")).unwrap();
        let zshrc = if expected == "/bin/zsh" { "loaded" } else { "" };
        assert_eq!(
            facts,
            format!(
                "{expected}\n{cwd}\n{cwd}\nloaded\n{zshrc}\nfrom-request\n",
                cwd = cwd.display()
            )
        );
        for name in ["startup-allowed", "command-allowed"] {
            assert_eq!(fs::read(cwd.join(name)).unwrap(), b"allowed");
        }
        for name in ["startup-outside", "command-outside"] {
            assert!(!root.join(name).exists());
        }
        let close = device.exchange("close", "terminal.close", json!({"terminal_id": id}));
        assert_outcome(&close, "completed", "known", None);
        assert_eq!(close["result"]["state"], "closed");
        group_has_stopped(group);
    } else {
        assert_outcome(
            &opened,
            "rejected",
            "not_executed",
            Some("DEVICE_UNSUPPORTED"),
        );
    }

    let script = "test \"$0\" = /bin/sh && test \"$SHELL\" = /bin/sh";
    let mut explicit = params;
    explicit["command"] = json!(script);
    let reply = device.exchange("explicit", "terminal.open", explicit);
    assert_outcome(&reply, "completed", "known", None);
    let id = reply["result"]["terminal_id"].as_str().unwrap();
    let status = wait_until(|| {
        let reply = device.exchange("status", "terminal.status", json!({"terminal_id": id}));
        assert_outcome(&reply, "completed", "known", None);
        (reply["result"]["state"] != "running").then(|| reply["result"].clone())
    });
    assert_eq!(status["exit_code"], 0);
    let reply = device.exchange("exec", "exec", exec(&root, script));
    assert_outcome(&reply, "completed", "known", None);
    assert_eq!(reply["result"]["exit_code"], 0);
    device.finish(true);
}

#[test]
fn terminal_runs_with_a_real_controlling_tty_and_applies_ordered_resize() {
    let (_fixture, root) = temp_root();
    let mut process = Process::start();
    let params = terminal(
        &root,
        concat!(
            "test -t 0 && test -t 1 && test -t 2 && : </dev/tty && ",
            "IFS= read -r line && printf '%s-' \"$line\" && stty size"
        ),
    );
    let reply = process.exchange("open", "terminal.open", params);
    assert_outcome(&reply, "completed", "known", None);
    let id = reply["result"]["terminal_id"].as_str().unwrap();
    assert!(reply["result"].get("device_id").is_none());
    let resize =
        |seq, cols, rows| json!({"terminal_id":id,"resize_seq":seq,"cols":cols,"rows":rows});
    let applied = process.exchange("resize", "terminal.resize", resize("2", 91, 33));
    assert_eq!(
        applied["result"],
        json!({"terminal_id":id,"resize_seq":"2","cols":91,"rows":33,"applied":true})
    );
    let stale = process.exchange("late", "terminal.resize", resize("1", 92, 34));
    assert_eq!(
        stale["result"],
        json!({"terminal_id":id,"resize_seq":"2","cols":91,"rows":33,"applied":false})
    );
    let input =
        json!({"terminal_id":id,"input_id":"read-once","data_b64":STANDARD.encode(b"fixture\n")});
    for duplicate in [false, true] {
        let replied = process.exchange("input", "terminal.input", input.clone());
        assert_outcome(&replied, "completed", "known", None);
        assert_eq!(replied["result"]["duplicate"], duplicate);
    }
    let mut conflict = input;
    conflict["data_b64"] = json!(STANDARD.encode(b"different\n"));
    assert_outcome(
        &process.exchange("conflict", "terminal.input", conflict),
        "rejected",
        "not_executed",
        Some("REQUEST_CONFLICT"),
    );
    let status = wait_until(|| {
        let result = process.exchange("status", "terminal.status", json!({"terminal_id":id}));
        assert_outcome(&result, "completed", "known", None);
        (result["result"]["state"] != "running").then(|| result["result"].clone())
    });
    assert_eq!(
        status,
        json!({"terminal_id":id,"state":"exited","cols":91,"rows":33,"exit_code":0})
    );
    let output = process.exchange(
        "output",
        "terminal.output",
        json!({"terminal_id":id,"offset":0,"follow":false}),
    );
    assert_outcome(&output, "completed", "known", None);
    assert_eq!(output["result"]["mode"], "snapshot");
    assert_eq!(output["result"]["terminal_id"], id);
    let events = output["result"]["events"].as_array().unwrap();
    let bytes = STANDARD
        .decode(events[0]["data_b64"].as_str().unwrap())
        .unwrap();
    assert!(bytes.ends_with(b"fixture-33 91\r\n"));
    assert_eq!(events[0]["next_offset"], bytes.len());
    assert_eq!(events[1]["kind"], "end");
    assert_eq!(events[1]["exit_code"], 0);
    let follow = process.exchange(
        "follow",
        "terminal.output",
        json!({"terminal_id":id,"offset":bytes.len(),"follow":true}),
    );
    assert_outcome(&follow, "completed", "known", None);
    let stream = &follow["result"]["stream_id"];
    let next = process.exchange("observe", "observation.next", json!({"stream_id":stream}));
    assert_outcome(&next, "completed", "known", None);
    assert_eq!(next["result"]["event"], json!({
        "stream_id":stream,"seq":"1","kind":"end","state":"exited","exit_code":0
    }));
    process.finish(true);
}

#[test]
fn closing_a_terminal_and_host_eof_reap_owned_running_groups() {
    let (_fixture, root) = temp_root();
    let mut process = Process::start();
    let mut open = |marker| {
        let reply = process.exchange(
            "open",
            "terminal.open",
            terminal(&root, &sleeping_group(marker)),
        );
        assert_outcome(&reply, "completed", "known", None);
        (
            reply["result"]["terminal_id"].as_str().unwrap().to_owned(),
            group_ids(&root, marker),
        )
    };
    let (explicit_id, explicit_group) = open("pty-explicit-close");
    let (first_id, first_group) = open("pty-eof-first");
    let (second_id, second_group) = open("pty-eof-second");
    assert_ne!(first_id, second_id);
    assert_ne!(first_group[0], second_group[0]);

    let close = process.exchange(
        "close",
        "terminal.close",
        json!({"terminal_id":explicit_id}),
    );
    assert_outcome(&close, "completed", "known", None);
    assert_eq!(close["result"]["state"], "closed");
    assert_eq!(getpgid(Some(explicit_group[1])), Err(Errno::SRCH));
    group_has_stopped(explicit_group);

    for id in [first_id, second_id] {
        let status = process.exchange("status", "terminal.status", json!({"terminal_id":id}));
        assert_outcome(&status, "completed", "known", None);
        assert_eq!(status["result"]["state"], "running");
    }
    let started = Instant::now();
    drop(process.input.take());
    assert!(wait_until(|| process.child.try_wait().unwrap()).success());
    assert!(started.elapsed() < Duration::from_secs(6));
    group_has_stopped(first_group);
    group_has_stopped(second_group);
}
