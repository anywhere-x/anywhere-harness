//! Interactive terminal prompt and start-up environment on the private Local
//! binding, on the real binary. The successor of the Node device's
//! `terminal-prompt` end-to-end cases, reduced to what the Rust Device
//! actually does and what the spec asks of it: it launches the account's
//! login shell in login + interactive mode from the request's `cwd`
//! (`04-device/devices.md`), supplies no prompt settings of its own, and
//! hands the shell a cleared environment plus the request's `env`, so the
//! user's rc files are the one authority over the prompt
//! (`05-sdk/devices.md`: "Shell 启动文件仍可按 Shell 自身规则设置提示符").
//!
//! Every value the shell reports is written to a file under the fixture and
//! read back, never parsed out of PTY echo. Nothing here depends on timing:
//! each wait ends on a durable fact (a byte the terminal wrote, a file that
//! exists) with a bounded poll.
//!
//! macOS only, honestly: the login shell is taken from the account database,
//! and a zsh login shell is what the prompt cases observe. On a host whose
//! account does not log in with zsh the prompt cases are not claimed.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command as StdCommand,
    thread,
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use super::{Process, assert_outcome, child};

const PLAIN: &str = r#"{"apply_sandbox":false,"outside_sandbox":false}"#;
/// A comfortable bound for a login shell to start, run its rc files and
/// render one prompt; the normal path takes well under a second.
const SETTLE: Duration = Duration::from_secs(20);
/// Values this fixture puts into the device process's own environment. They
/// are chosen so that if any of them reached a shell, the report would say
/// so: a bind address for `HOST`, a prompt for `PS1`, a marker for
/// `PROMPT_EOL_MARK`, and an arbitrary variable for "anything else".
const DEVICE_HOST: &str = "127.0.0.1";
const DEVICE_PS1: &str = "DEVICE_PROCESS_PROMPT> ";
const DEVICE_EOL: &str = "DEVICE_EOL";
const DEVICE_SNAPSHOT: &str = "device-process-value";

fn plain() -> Value {
    serde_json::from_str(PLAIN).unwrap()
}

/// A fixture root with an isolated home directory and its rc file, so the
/// account's real rc files never run and the prompt is exactly what the
/// case wrote.
struct Fixture {
    /// Held, never read: it is what keeps the temporary root on disk for as
    /// long as the fixture lives, and removes it when the fixture drops.
    _directory: tempfile::TempDir,
    root: PathBuf,
    home: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(directory.path()).unwrap();
        let home = root.join("home");
        fs::create_dir(&home).unwrap();
        Self {
            _directory: directory,
            root,
            home,
        }
    }

    fn zshrc(&self, body: &str) {
        fs::write(self.home.join(".zshrc"), body).unwrap();
    }

    fn fact_path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }
}

/// The request environment that makes the isolated rc file the one that runs.
fn isolated_home(fixture: &Fixture) -> Value {
    json!({"HOME": fixture.home, "ZDOTDIR": fixture.home})
}

/// The command every case feeds a shell: write the value of each named
/// variable to a file, one per line, with `unset` standing in for a variable
/// the shell does not have. `${X-unset}` is POSIX parameter expansion, so
/// the same text serves zsh and `/bin/sh`.
fn report(fixture: &Fixture, name: &str, variables: &[&str]) -> String {
    let path = fixture.fact_path(name);
    let path = path.to_str().unwrap();
    let quoted = variables
        .iter()
        .map(|variable| format!("\"${{{variable}-unset}}\""))
        .collect::<Vec<_>>()
        .join(" ");
    format!("printf '%s\\n' {quoted} > '{path}'")
}

/// Read a report file once the shell has written all of its lines.
fn facts(fixture: &Fixture, name: &str, lines: usize) -> Vec<String> {
    let path = fixture.fact_path(name);
    let deadline = Instant::now() + SETTLE;
    loop {
        if let Ok(text) = fs::read_to_string(&path)
            && text.ends_with('\n')
            && text.lines().count() == lines
        {
            return text.lines().map(str::to_owned).collect();
        }
        assert!(
            Instant::now() < deadline,
            "the shell did not report {name}; last content: {:?}",
            fs::read_to_string(&path).unwrap_or_default()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Everything the terminal has written so far, re-read from offset 0.
fn output(proc: &mut Process, terminal: &str) -> String {
    let reply = proc.exchange(
        "output",
        "terminal.output",
        json!({"terminal_id": terminal, "offset": 0, "follow": false}),
    );
    assert_outcome(&reply, "completed", "known", None);
    reply["result"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["kind"] == "data")
        .map(|event| {
            String::from_utf8_lossy(
                &STANDARD
                    .decode(event["data_b64"].as_str().unwrap())
                    .unwrap(),
            )
            .into_owned()
        })
        .collect()
}

/// Wait until the terminal's output satisfies `ready`, and return it.
fn until(proc: &mut Process, terminal: &str, what: &str, ready: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + SETTLE;
    loop {
        let text = output(proc, terminal);
        if ready(&text) {
            return text;
        }
        assert!(
            Instant::now() < deadline,
            "the terminal did not reach {what}; last output: {text:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Strip the ANSI escapes zsh's prompt and line editor emit, leaving the
/// printable text of what was rendered.
fn printable(text: &str) -> String {
    let mut out = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            // CSI sequences: `ESC [ ... final-byte`; also the two-character
            // `ESC K` (erase to end of line).
            match chars.peek() {
                Some('[') => {
                    chars.next();
                    while let Some(&n) = chars.peek() {
                        chars.next();
                        if ('@'..='~').contains(&n) {
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => (),
            }
            continue;
        }
        out.push(c);
    }
    out
}

/// Start the device with the fixture's marker values in its own environment.
/// The device is the only process that sees them; they are this test's own
/// variables and nothing else is affected.
fn device_with_marker_environment() -> Process {
    // `Command::env` returns `&mut Self`, so the chain is applied to the owned
    // value and the owned value is what `from_command` receives.
    let mut command = child();
    command
        .env("HOST", DEVICE_HOST)
        .env("PS1", DEVICE_PS1)
        .env("PROMPT_EOL_MARK", DEVICE_EOL)
        .env("AW_RUNTIME_SNAPSHOT", DEVICE_SNAPSHOT);
    Process::from_command(command)
}

fn open_terminal(proc: &mut Process, fixture: &Fixture, env: Value) -> String {
    let opened = proc.exchange(
        "open",
        "terminal.open",
        json!({"root": fixture.root, "cwd": fixture.root, "cols": 100, "rows": 24, "env": env, "policy": plain()}),
    );
    assert_outcome(&opened, "completed", "known", None);
    assert_eq!(opened["result"]["state"], "running");
    opened["result"]["terminal_id"].as_str().unwrap().to_owned()
}

fn feed(proc: &mut Process, terminal: &str, id: &str, line: &str) {
    let accepted = proc.exchange(
        id,
        "terminal.input",
        json!({"terminal_id": terminal, "input_id": id, "data_b64": STANDARD.encode(format!("{line}\r"))}),
    );
    assert_outcome(&accepted, "completed", "known", None);
    assert_eq!(accepted["result"]["accepted"], true);
}

fn close(proc: &mut Process, terminal: &str) {
    let closed = proc.exchange("close", "terminal.close", json!({"terminal_id": terminal}));
    assert_outcome(&closed, "completed", "known", None);
}

/// Whether this host's account logs in with zsh, which the prompt cases
/// observe. Read from the same directory service the device itself consults
/// (`Shell::account`), so the case states the account's fact and not a guess.
fn account_logs_in_with_zsh() -> bool {
    let Ok(lookup) = StdCommand::new("/usr/bin/dscacheutil")
        .args([
            "-q",
            "user",
            "-a",
            "uid",
            &rustix::process::getuid().as_raw().to_string(),
        ])
        .output()
    else {
        return false;
    };
    lookup.status.success() && String::from_utf8_lossy(&lookup.stdout).contains("shell: /bin/zsh")
}

/// The account's login shell is zsh on this host, or the prompt cases below
/// are not claimed here. A different login shell is not a failure of the
/// device; it is a fact about the account, and the case says so and stops.
macro_rules! require_zsh_login {
    () => {
        if !account_logs_in_with_zsh() {
            eprintln!("skipping: the account does not log in with zsh on this host");
            return;
        }
    };
}

// The interactive terminal is the account's login shell in login +
// interactive mode. The user's rc file is the one authority over the prompt:
// its PS1 renders, and its PROMPT_EOL_MARK is the line-end marker. Nothing of
// the device process's own environment reaches the shell, so a bind address
// or a prompt the device happened to carry never becomes the shell's.
#[test]
fn interactive_terminal_renders_the_users_prompt_and_inherits_no_device_environment() {
    require_zsh_login!();
    let fixture = Fixture::new();
    fixture.zshrc("PS1='RC_READY %# '\nPROMPT_EOL_MARK='RC_EOL'\n");
    let mut proc = device_with_marker_environment();
    assert_eq!(
        proc.ready["terminal_follow"], true,
        "this host serves terminals"
    );

    let terminal = open_terminal(&mut proc, &fixture, isolated_home(&fixture));
    let prompt = until(&mut proc, &terminal, "the first prompt", |text| {
        text.contains("RC_READY")
    });
    assert!(
        prompt.contains("RC_EOL"),
        "the rc file's line-end marker renders: {prompt:?}"
    );
    assert!(
        !prompt.contains(DEVICE_PS1.trim_end()),
        "the device process's own PS1 is not the prompt: {prompt:?}"
    );
    feed(
        &mut proc,
        &terminal,
        "report",
        &report(
            &fixture,
            "environment.txt",
            &[
                "HOST",
                "PS1",
                "PROMPT_EOL_MARK",
                "AW_RUNTIME_SNAPSHOT",
                "HOME",
                "PWD",
            ],
        ),
    );
    let reported = facts(&fixture, "environment.txt", 6);
    // `HOST` is whatever zsh derives from the OS hostname, never the
    // binding address the device process carried.
    assert_ne!(
        reported[0], DEVICE_HOST,
        "a server bind address must not become the shell's host: {reported:?}"
    );
    assert_eq!(
        reported[1], "RC_READY %# ",
        "the rc file's PS1 is the prompt: {reported:?}"
    );
    assert_eq!(
        reported[2], "RC_EOL",
        "the rc file's line-end marker is the shell's: {reported:?}"
    );
    assert_eq!(
        reported[3], "unset",
        "the device process's environment is not inherited: {reported:?}"
    );
    assert_eq!(
        reported[4],
        fixture.home.to_str().unwrap(),
        "the explicit HOME is what the shell got"
    );
    // `PWD` is the device's, from the request's `cwd`, not the caller's.
    assert_eq!(reported[5], fixture.root.to_str().unwrap());
    close(&mut proc, &terminal);
    proc.finish(true);
}

// An explicit variable in the request does reach the shell, and the rc file
// still wins over it for the prompt: the request's HOST is the shell's HOST,
// while the rc file's PS1 overrides the request's PS1.
#[test]
fn explicit_request_environment_reaches_the_shell_and_the_rc_file_keeps_the_prompt() {
    require_zsh_login!();
    let fixture = Fixture::new();
    fixture.zshrc("PS1='RC_READY %# '\nPROMPT_EOL_MARK='RC_EOL'\n");
    let mut proc = device_with_marker_environment();
    let terminal = open_terminal(
        &mut proc,
        &fixture,
        json!({
            "HOME": fixture.home, "ZDOTDIR": fixture.home,
            "HOST": "chosen-device.example", "PS1": "REQUEST_PROMPT> ",
        }),
    );
    let prompt = until(&mut proc, &terminal, "the first prompt", |text| {
        text.contains("RC_READY")
    });
    assert!(
        !prompt.contains("REQUEST_PROMPT"),
        "the rc file's PS1 overrides the request's: {prompt:?}"
    );
    feed(
        &mut proc,
        &terminal,
        "report",
        &report(&fixture, "explicit.txt", &["HOST", "PS1"]),
    );
    let reported = facts(&fixture, "explicit.txt", 2);
    assert_eq!(
        reported[0], "chosen-device.example",
        "an explicit HOST reaches the shell"
    );
    assert_eq!(reported[1], "RC_READY %# ", "the rc file keeps the prompt");
    close(&mut proc, &terminal);
    proc.finish(true);
}

// The prompt tracks the working directory, and a directory whose name has
// spaces and non-ASCII characters survives the round trip through the PTY.
#[test]
fn prompt_tracks_a_working_directory_with_spaces_and_non_ascii() {
    require_zsh_login!();
    let fixture = Fixture::new();
    fixture.zshrc("PS1='RC_READY %~ %# '\nPROMPT_EOL_MARK=''\n");
    let child_dir = fixture.root.join("目录 with spaces");
    fs::create_dir(&child_dir).unwrap();
    let mut proc = device_with_marker_environment();
    let terminal = open_terminal(&mut proc, &fixture, isolated_home(&fixture));
    until(&mut proc, &terminal, "the first prompt", |text| {
        text.contains("RC_READY")
    });
    feed(
        &mut proc,
        &terminal,
        "cd",
        &format!("cd '{}'", child_dir.display()),
    );
    until(
        &mut proc,
        &terminal,
        "the prompt in the child directory",
        |text| printable(text).contains("目录 with spaces"),
    );
    feed(
        &mut proc,
        &terminal,
        "report",
        &report(&fixture, "cwd.txt", &["PWD"]),
    );
    let reported = facts(&fixture, "cwd.txt", 1);
    let canonical = fs::canonicalize(&child_dir).unwrap();
    assert!(
        Path::new(&reported[0]) == canonical || Path::new(&reported[0]) == child_dir,
        "the shell's working directory is the one it was told to enter: {:?}",
        reported[0]
    );
    close(&mut proc, &terminal);
    proc.finish(true);
}

// A terminal opened with an explicit command, and a plain `exec`, get the
// same cleared environment: nothing of the device process reaches the
// command, and an explicit variable in the request does.
#[test]
fn command_terminals_and_exec_inherit_nothing_of_the_device_environment() {
    let fixture = Fixture::new();
    let mut proc = device_with_marker_environment();
    let report_path = fixture.fact_path("command.txt");
    let command = format!(
        "printf '%s\\n' \"${{HOST-unset}}\" \"${{AW_RUNTIME_SNAPSHOT-unset}}\" \"${{PS1-unset}}\" > '{}'",
        report_path.display()
    );
    let opened = proc.exchange(
        "open",
        "terminal.open",
        json!({"root": fixture.root, "cwd": fixture.root, "cols": 100, "rows": 24, "command": command, "policy": plain()}),
    );
    assert_outcome(&opened, "completed", "known", None);
    let terminal = opened["result"]["terminal_id"].as_str().unwrap().to_owned();
    let reported = facts(&fixture, "command.txt", 3);
    assert_eq!(
        reported,
        ["unset", "unset", "unset"],
        "a command terminal inherits nothing of the device process"
    );
    let closed = proc.exchange("close", "terminal.close", json!({"terminal_id": terminal}));
    assert_outcome(&closed, "completed", "known", None);

    let mut exec = |command: &str, env: Option<Value>| {
        let mut params = json!({
            "root": fixture.root, "cwd": fixture.root, "command": command,
            "timeout_ms": 10_000, "max_output_bytes": 4096, "background_on_budget": false,
            "policy": plain(),
        });
        if let Some(env) = env {
            params["env"] = env;
        }
        let reply = proc.exchange("exec", "exec", params);
        assert_outcome(&reply, "completed", "known", None);
        assert_eq!(reply["result"]["exit_code"], 0);
        reply["result"]["output"].as_str().unwrap().to_owned()
    };
    let inherited = exec(
        "printf '%s|%s|%s' \"${HOST-unset}\" \"${AW_RUNTIME_SNAPSHOT-unset}\" \"${PS1-unset}\"",
        None,
    );
    assert_eq!(
        inherited, "unset|unset|unset",
        "exec inherits nothing of the device process"
    );
    let explicit = exec(
        "printf '%s|%s' \"$AW_RUNTIME_SNAPSHOT\" \"${HOST-unset}\"",
        Some(json!({"AW_RUNTIME_SNAPSHOT": "explicit"})),
    );
    assert_eq!(
        explicit, "explicit|unset",
        "an explicit variable reaches the command and the rest is still cleared"
    );
    proc.finish(true);
}

// An environment that is not a map of valid names to strings is refused
// before anything is spawned, on both launch paths, as a known not-executed
// rejection: a non-string value, a name carrying `=`, a value carrying NUL,
// and a non-object.
#[test]
fn an_invalid_environment_is_refused_before_anything_is_spawned() {
    let fixture = Fixture::new();
    let mut proc = Process::start();
    for env in [
        json!({"HOST": 7}),
        json!({"A=B": "v"}),
        json!({"X": "a\0b"}),
        json!(["HOME"]),
        Value::Null,
    ] {
        let opened = proc.exchange(
            "invalid",
            "terminal.open",
            json!({"root": fixture.root, "cwd": fixture.root, "cols": 100, "rows": 24, "env": env, "policy": plain()}),
        );
        assert_outcome(
            &opened,
            "rejected",
            "not_executed",
            Some("INVALID_ARGUMENT"),
        );
    }
    for env in [
        json!({"A=B": "v"}),
        json!({"X": "a\0b"}),
        json!({"HOST": 7}),
    ] {
        let marker = fixture.fact_path("must-not-exist");
        let reply = proc.exchange(
            "invalid",
            "exec",
            json!({
                "root": fixture.root, "cwd": fixture.root,
                "command": format!(": > '{}'", marker.display()),
                "env": env, "timeout_ms": 10_000, "max_output_bytes": 64,
                "background_on_budget": false, "policy": plain(),
            }),
        );
        assert_outcome(&reply, "rejected", "not_executed", Some("INVALID_ARGUMENT"));
        assert!(!marker.exists(), "a refused launch ran its command");
    }
    proc.finish(true);
}
