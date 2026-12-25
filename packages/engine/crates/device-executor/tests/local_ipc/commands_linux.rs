use std::{fs, thread, time::{Duration, Instant}};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use super::{Process, assert_outcome, exec, plain, root, start};

fn restricted() -> Value {
    json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["."]}})
}

// Same bounded wait as `wait_until`, for a probe that also records what
// it last saw. On expiry the panic carries that recording so a failure on
// a remote host is diagnosable from the log alone. The recording is only
// ever text this test itself produced from the terminal's own output, and
// is capped so the diagnostic stays short.
fn settle_or_report(
    latest: &mut String,
    mut probe: impl FnMut(&mut String) -> Option<String>,
) -> String {
    const DIAGNOSTIC_BYTES: usize = 512;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(value) = probe(latest) {
            return value;
        }
        if Instant::now() >= deadline {
            let shown: String = latest.chars().take(DIAGNOSTIC_BYTES).collect();
            panic!(
                "fixture process did not settle; last terminal output was {shown:?}{}",
                if latest.chars().count() > DIAGNOSTIC_BYTES { "…" } else { "" }
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

// @proves DV-09 DV-10 DV-11 DV-13
#[test]
fn foreground_and_background_launches_honor_the_measured_linux_sandbox() {
    let (_fixture, root) = root();
    let mut proc = Process::start();
    let writable = root.join("writable");
    fs::create_dir(&writable).unwrap();
    let read_only = writable.join("read-only");
    let hidden = writable.join("hidden");
    fs::write(&read_only, b"visible").unwrap();
    fs::create_dir(&hidden).unwrap();
    fs::write(hidden.join("sample"), b"masked").unwrap();
    let policy = json!({
        "apply_sandbox": true,
        "outside_sandbox": false,
        "sandbox_paths": {
            "writable": ["writable"],
            "write_denied": ["writable/read-only"],
            "read_denied": ["writable/hidden"],
        }
    });
    let foreground = proc.exchange("restricted", "exec", exec(&root,
        concat!(
            "set -eu; ",
            "if (: > escaped) 2>/dev/null; then exit 20; fi; ",
            "test \"$(cat writable/read-only)\" = visible; ",
            "if (: > writable/read-only) 2>/dev/null; then exit 21; fi; ",
            "test ! -e writable/hidden/sample; ",
            "if (: > writable/hidden/new) 2>/dev/null; then exit 22; fi; ",
            "printf x > writable/foreground"
        ), policy.clone()));
    let mut params = start(&root, "while [ ! -f writable/release ]; do /bin/sleep 0.02; done; if (: > escaped) 2>/dev/null; then exit 21; fi; printf y > writable/background");
    params["policy"] = policy;
    let background = proc.exchange("start", "exec", params);
    let bubblewrap = proc.ready["sandbox"] == "bubblewrap";
    if bubblewrap {
        assert_outcome(&foreground, "completed", "known", None);
        assert_eq!(foreground["result"]["exit_code"], 0);
        assert_eq!(fs::read(writable.join("foreground")).unwrap(), b"x");
        assert_outcome(&background, "completed", "known", None);
        fs::write(writable.join("release"), b"").unwrap();
        let id = background["result"]["process_id"].as_str().unwrap();
        let ended = proc.exchange("wait", "process.wait", json!({"process_id": id}));
        assert_outcome(&ended, "completed", "known", None);
        assert_eq!(ended["result"]["exit_code"], 0);
        assert_eq!(fs::read(writable.join("background")).unwrap(), b"y");
    } else {
        assert_eq!(proc.ready["sandbox"], "none");
        assert_outcome(&foreground, "rejected", "not_executed", Some("DEVICE_UNSUPPORTED"));
        assert_outcome(&background, "rejected", "not_executed", Some("DEVICE_UNSUPPORTED"));
        assert!(!writable.join("foreground").exists());
        assert!(!writable.join("background").exists());
    }
    let escape = proc.exchange(
        "escape", "exec",
        exec(&root, "printf x > escaped", json!({"apply_sandbox":true,"outside_sandbox":true})),
    );
    let error = if bubblewrap { "PERMISSION_DENIED" } else { "DEVICE_UNSUPPORTED" };
    assert_outcome(&escape, "rejected", "not_executed", Some(error));
    assert!(!root.join("escaped").exists());
    assert_eq!(fs::read(&read_only).unwrap(), b"visible");
    assert_eq!(fs::read(hidden.join("sample")).unwrap(), b"masked");
    assert!(!hidden.join("new").exists());
    proc.finish(true);
}

// Terminals on this host are a fact the device reports, never a fact the
// platform implies. This case reads what the probe established and holds
// the declaration to it: on a host whose probe passed, a terminal is
// really opened, fed, resized, observed and closed; on a host where it
// did not, nothing terminal is declared and a terminal request is
// refused before dispatch. Neither branch assumes a capability.
//
#[test]
fn terminals_follow_the_hosts_own_probe() {
    let (_fixture, root) = root();
    let mut proc = Process::start();
    if proc.ready["terminal_follow"] == true {
        live_terminal_is_served_without_a_sandbox_policy(&mut proc, &root);
        terminal_with_a_sandbox_policy_is_refused_before_spawn(&mut proc, &root);
    } else {
        let opened = proc.exchange(
            "open",
            "terminal.open",
            json!({"root": root, "cwd": root, "cols": 80, "rows": 24, "policy": plain()}),
        );
        assert_outcome(&opened, "rejected", "not_executed", Some("DEVICE_UNSUPPORTED"));
    }
    proc.finish(true);
}

// The whole terminal chain on a host that declared it: an unsandboxed
// command gets a real controlling terminal, an ordered resize reaches the
// kernel, its output is readable by snapshot and by a follow observation,
// input is echoed by the terminal and read by the command once, and close
// reports the exit.
//
// The command blocks in `read` before it reports the size, and the input
// is written only after the resize was applied. The input is therefore the
// sync boundary: `stty size` cannot run until the resize is already in
// effect. Nothing here depends on timing. `terminal.open` returning does
// not mean the command has started (the launcher signals readiness before
// it execs), so a command that read the size first would race the resize.
fn live_terminal_is_served_without_a_sandbox_policy(proc: &mut Process, root: &std::path::Path) {
    let opened = proc.exchange(
        "open",
        "terminal.open",
        json!({
            "root": root, "cwd": root, "cols": 80, "rows": 24,
            "command": concat!(
                "test -t 0 && test -t 1 && test -t 2 && : </dev/tty && ",
                "IFS= read -r value && printf '[%s]' \"$value\" && stty size && printf ready"
            ),
            "policy": plain(),
        }),
    );
    assert_outcome(&opened, "completed", "known", None);
    let terminal = opened["result"]["terminal_id"].as_str().unwrap().to_owned();
    assert_eq!(opened["result"]["state"], "running");
    assert_eq!(opened["result"]["cols"], 80);
    assert_eq!(opened["result"]["rows"], 24);

    let resized = proc.exchange(
        "resize",
        "terminal.resize",
        json!({"terminal_id": terminal, "cols": 81, "rows": 25, "resize_seq": "1"}),
    );
    assert_outcome(&resized, "completed", "known", None);
    assert_eq!(resized["result"]["applied"], true);
    assert_eq!(resized["result"]["cols"], 81);
    assert_eq!(resized["result"]["rows"], 25);
    // A late or repeated sequence never moves the geometry backwards.
    let stale = proc.exchange(
        "stale",
        "terminal.resize",
        json!({"terminal_id": terminal, "cols": 10, "rows": 10, "resize_seq": "0"}),
    );
    assert_outcome(&stale, "completed", "known", None);
    assert_eq!(stale["result"]["applied"], false);
    assert_eq!(stale["result"]["cols"], 81);

    let followed = proc.exchange(
        "follow",
        "terminal.output",
        json!({"terminal_id": terminal, "offset": 0, "follow": true}),
    );
    assert_outcome(&followed, "completed", "known", None);
    assert_eq!(followed["result"]["mode"], "follow");
    let stream = followed["result"]["stream_id"].as_str().unwrap().to_owned();

    let input = json!({
        "terminal_id": terminal, "input_id": "line",
        "data_b64": STANDARD.encode(b"value\n"),
    });
    let accepted = proc.exchange("input", "terminal.input", input.clone());
    assert_outcome(&accepted, "completed", "known", None);
    assert_eq!(accepted["result"]["accepted"], true);
    assert_eq!(accepted["result"]["duplicate"], false);
    // The same input identity with the same bytes is one delivery.
    let repeated = proc.exchange("repeat", "terminal.input", input);
    assert_outcome(&repeated, "completed", "known", None);
    assert_eq!(repeated["result"]["duplicate"], true);

    // Wait for the command to finish, then hold the whole output to every
    // fact at once: the controlling terminal checks passed, the terminal
    // echoed the input (`value\r\n`, produced by the line discipline), the
    // command read it once (`[value]`), the size was read after the
    // resize (`25 81`), and the command reached its end (`ready`).
    let mut latest = String::new();
    let snapshot = settle_or_report(
        &mut latest,
        |latest| {
            let reply = proc.exchange("snapshot", "terminal.output", json!({
                "terminal_id": terminal, "offset": 0, "follow": false,
            }));
            assert_outcome(&reply, "completed", "known", None);
            let events = reply["result"]["events"]
                .as_array()
                .unwrap();
            let text: String = events
                .iter()
                .filter(|event| event["kind"] == "data")
                .map(|event| {
                    String::from_utf8_lossy(
                        &STANDARD.decode(event["data_b64"].as_str().unwrap()).unwrap(),
                    )
                    .into_owned()
                })
                .collect();
            *latest = text.clone();
            events.last()
                .filter(|event| event["kind"] == "end")
                .map(|event| {
                    assert_eq!(event["state"], "exited");
                    assert_eq!(event["exit_code"], 0);
                    text
                })
        },
    );
    assert!(snapshot.contains("ready"), "{snapshot:?}");
    assert!(snapshot.contains("25 81"), "{snapshot:?}");
    assert!(snapshot.contains("[value]"), "{snapshot:?}");
    assert!(
        snapshot.contains("value\r\n"),
        "the terminal echoes the input through its line discipline: {snapshot:?}"
    );

    let cancelled = proc.exchange("cancel", "observation.close", json!({"stream_id": stream}));
    assert_outcome(&cancelled, "completed", "known", None);
    assert!(
        matches!(cancelled["result"]["observation"].as_str(), Some("cancelled" | "not_found")),
        "the observation is retired and nothing else is touched"
    );
    assert_eq!(cancelled["result"]["resource_effect"], "none");

    let closed = proc.exchange("close", "terminal.close", json!({"terminal_id": terminal}));
    assert_outcome(&closed, "completed", "known", None);
    assert_eq!(closed["result"]["state"], "exited");
    let status = proc.exchange("status", "terminal.status", json!({"terminal_id": terminal}));
    assert_eq!(status["result"]["state"], "exited");
    assert_eq!(status["result"]["exit_code"], 0);
}

// The Linux PTY cannot verify restricted execution yet. Its capability
// for interactive operation alone must never allow a restricted request
// to run bare (DV-11).
fn terminal_with_a_sandbox_policy_is_refused_before_spawn(proc: &mut Process, root: &std::path::Path) {
    let marker = root.join("escaped");
    let refused = proc.exchange(
        "restricted",
        "terminal.open",
        json!({
            "root": root, "cwd": root, "cols": 80, "rows": 24,
            "command": ": > escaped; sleep 30",
            "policy": restricted(),
        }),
    );
    assert_outcome(&refused, "rejected", "not_executed", Some("DEVICE_UNSUPPORTED"));
    assert!(!marker.exists(), "a refused terminal never ran its command");
}
