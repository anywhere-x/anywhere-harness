//! On-host tests for the bidirectional launch, `job::launch_with_stdio`.
//! Compiled only for Windows, and meaningful only when run on a real Windows
//! host. They are the acceptance conditions the STDIO MCP migration rests on:
//! a child the Device *talks to* over its pipes, not one whose output is
//! drained once.
//!
//! Each test names the promise it checks, in the order the documentation of
//! `launch_with_stdio` states them:
//!
//! 1. **A line written is a line read back** — the child reads stdin, echoes
//!    it to stdout, and the caller reads the echo without ever blocking.
//! 2. **The pipe stays open across turns** — one launch serves several
//!    request/reply exchanges; it is a session, not a one-shot.
//! 3. **Nothing to read returns at once** — a silent child does not park the
//!    caller: `read_ready` answers `0` immediately.
//! 4. **EOF is the caller's to give** — until `close_stdin` the child's read
//!    waits; after it the child sees EOF and finishes on its own.
//! 5. **Termination reaches the whole tree** — a leader that started a
//!    grandchild is stopped together with it, and the Job is confirmed empty.
//! 6. **A launch that cannot start leaves nothing behind** — the error names
//!    the step and no process exists.
//! 7. **The old launch keeps its contract** — `launch` still hands back a
//!    child whose stdin is already at EOF; the two launches share one
//!    `CreateProcessW` and that must not have blurred the difference.
//!
//! The interpreter is the one DV-21 really selects on this host, pulled in
//! by `#[path]` exactly as `on_host.rs` does; a host with no usable
//! PowerShell fails here, with no fallback. Liveness is asked of a handle,
//! never of a PID string.

#![cfg(windows)]
#![deny(unsafe_code)]

use anywhere_device_job_windows::{
    LaunchError, Program, launch, launch_with_stdio, launch_with_stdio_stderr_discarded,
};
// The two ends of a bidirectional launch. Named apart from
// `std::process::Stdio`, which the interpreter probe below uses.
use anywhere_device_job_windows::Stdio as Pipes;

// The same two pure modules `on_host.rs` pulls in. The rules are strings and
// lists with no platform API, so they compile into this test without pulling
// any Device code along.
#[path = "../../device-executor/src/local_ipc/powershell_rules.rs"]
#[allow(dead_code)]
mod powershell_rules;

use powershell_rules::{PROBE_MARKER, candidates, helper_environment, launch_arguments, probe_directory, select};

use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

/// How long to wait for a reply that should arrive promptly.
const PROMPT: Duration = Duration::from_secs(20);
/// How long `terminate` gets before it reports the tree unconfirmed.
const TERMINATE_LIMIT: Duration = Duration::from_secs(10);
/// Bound on one interpreter probe. The Node implementation gives it 3 seconds.
const PROBE_LIMIT: Duration = Duration::from_secs(3);
/// An upper bound on how long a `read_ready` against a silent pipe may take.
/// It is a guard against a regression to blocking I/O, not a timing target.
const BOUNDED: Duration = Duration::from_millis(500);
/// How long a child whose stdin is still open must keep waiting on it. The
/// child is watched across the whole window, not looked at once at its end.
const SILENCE: Duration = Duration::from_millis(300);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir();
        for _ in 0..128 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("anywhere-job-stdio-test-{}-{id}", std::process::id()));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(std::fs::canonicalize(path).unwrap()),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("fixture: {e}"),
            }
        }
        panic!("no fixture")
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn inherited() -> std::collections::BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            let value = value.into_string().ok()?;
            Some((name.to_ascii_uppercase(), value))
        })
        .collect()
}

/// Run one program with `arguments`, in `directory`, with only `environment`.
/// Bounded, and killed at the deadline: a probe is over in milliseconds.
fn probe_run(
    program: &str,
    arguments: &[String],
    directory: Option<&str>,
    environment: &std::collections::BTreeMap<String, String>,
) -> std::io::Result<(Option<i32>, Vec<u8>)> {
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env_clear()
        .envs(environment)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(directory) = directory {
        command.current_dir(directory);
    }
    let mut child = command.spawn()?;
    let mut stdout = child.stdout.take().expect("stdout is piped");
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + PROBE_LIMIT;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok((None, Vec::new()));
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let bytes = reader.join().unwrap_or_default();
    Ok((status.code(), bytes))
}

/// The interpreter DV-21 selects on this host, by really probing every
/// candidate in order — the same seam `on_host.rs` uses.
fn powershell() -> PathBuf {
    let env = inherited();
    let helper = helper_environment(&env).expect("SystemRoot is not trusted on this host");
    let get = |name: &str| env.get(name).map(String::as_str);
    let candidates = candidates(
        get("PROGRAMFILES"),
        get("SYSTEMROOT"),
        get("PATH").unwrap_or(""),
    );
    let arguments = launch_arguments(Some(&format!("Write-Output '{PROBE_MARKER}'"))).unwrap();
    let mut seen = Vec::new();
    let selected = select(&candidates, |program, observe| {
        let directory = probe_directory(program);
        let (status, bytes) = match probe_run(program, &arguments, directory.as_deref(), &helper) {
            Ok(result) => result,
            Err(error) => {
                seen.push(format!("{program}: could not start ({error})"));
                observe(None, "");
                return;
            }
        };
        let output = String::from_utf8_lossy(&bytes).into_owned();
        seen.push(format!("{program}: status={status:?} stdout={output:?}"));
        observe(status, &output);
    });
    match selected {
        Ok(selected) => PathBuf::from(selected.shell),
        Err(_) => panic!(
            "no usable PowerShell; probed {} candidate(s): {}",
            seen.len(),
            seen.join(" | ")
        ),
    }
}

/// A program description that runs one PowerShell command in the trusted
/// environment DV-21 builds: uppercase, sorted names, nothing inherited.
fn program<'a>(shell: &'a Path, directory: &'a Path, command: &str) -> Program<'a> {
    let helper =
        helper_environment(&inherited()).expect("SystemRoot is not trusted on this host");
    let mut environment: Vec<(String, String)> = helper.into_iter().collect();
    environment.sort_by(|a, b| a.0.cmp(&b.0));
    Program {
        program: shell,
        arguments: vec![
            "-NoLogo".into(),
            "-NoProfile".into(),
            "-NonInteractive".into(),
            "-Command".into(),
            command.into(),
        ],
        directory,
        environment,
    }
}

/// Wait until `condition` holds or `limit` passes. Polls; never sleeps a
/// fixed time and then looks once.
fn wait_for(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while !condition() {
        if Instant::now() > deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

/// The negative of `wait_for`: the leader must still be running at every
/// point of `window`. Polls `leader_exited` across the whole window rather
/// than sleeping a fixed time and looking once, so a slow machine only
/// widens the window during which an early exit would be caught. Returns the
/// exit code if the leader left inside the window, `None` if it never did.
fn stays_alive_for(window: Duration, mut leader_exited: impl FnMut() -> Option<u32>) -> Option<u32> {
    let deadline = Instant::now() + window;
    loop {
        if let Some(code) = leader_exited() {
            return Some(code);
        }
        if Instant::now() > deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Write one line to the child's stdin and flush it. The write is a plain
/// blocking write; a line is far smaller than any pipe buffer, so it returns
/// at once.
fn send_line(io: &mut Pipes, line: &str) {
    let stdin = io.stdin().expect("stdin is open");
    stdin.write_all(line.as_bytes()).expect("write to stdin");
    stdin.write_all(b"\n").expect("write newline");
    stdin.flush().expect("flush stdin");
}

/// Read until `buf` holds at least one full line, using only the bounded
/// reader. Returns the first line without its newline, or `None` if the child
/// went away or `limit` passed first. Never blocks on the pipe.
fn read_line(io: &mut Pipes, limit: Duration) -> Option<String> {
    let deadline = Instant::now() + limit;
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(position) = bytes.iter().position(|b| *b == b'\n') {
            bytes.truncate(position);
            while bytes.last().is_some_and(|b| *b == b'\r') {
                bytes.pop();
            }
            return String::from_utf8(bytes).ok();
        }
        if Instant::now() > deadline {
            return None;
        }
        match io.read_ready(&mut chunk) {
            // Nothing waiting: yield briefly, then look again. The child is
            // not blocked on us and we are not blocked on it.
            Ok(0) => std::thread::sleep(Duration::from_millis(10)),
            Ok(count) => bytes.extend_from_slice(&chunk[..count]),
            Err(error) => {
                // A broken pipe after the child exited is how EOF looks here.
                if bytes.is_empty() {
                    return None;
                }
                panic!("read_ready: {error} with {} bytes buffered", bytes.len());
            }
        }
    }
}

/// Unwrap the refusal of a launch. Both `Started` and `StartedStdio` hold
/// handles and files, which have no `Debug`, so the error is matched by hand
/// rather than with `unwrap_err`; one helper serves both launches.
fn refused<T>(result: Result<T, LaunchError>) -> LaunchError {
    match result {
        Ok(_) => panic!("this program description must be refused, not launched"),
        Err(error) => error,
    }
}

#[test]
fn a_line_written_is_a_line_read_back() {
    // Promise 1. The child echoes each line it reads, prefixed so that the
    // reply cannot be the echo of the typed input. The caller writes one line
    // and reads exactly that reply back, through the bounded reader only.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio(&program(
        &shell,
        fixture.path(),
        "while ($null -ne ($line = [Console]::In.ReadLine())) { [Console]::Out.WriteLine('reply:' + $line) }",
    ))
    .unwrap();
    assert!(started.io.stdin_open(), "a fresh launch hands the caller an open stdin");
    send_line(&mut started.io, "first-turn");
    let reply = read_line(&mut started.io, PROMPT).unwrap_or_else(|| {
        panic!("no reply to the first line; leader exited={}", started.tree.leader_exited())
    });
    assert_eq!(reply, "reply:first-turn");
    // End the session and confirm the child leaves on its own.
    started.io.close_stdin();
    assert!(!started.io.stdin_open(), "close_stdin closes the write end");
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "child did not exit after EOF");
    assert_eq!(started.tree.exit_code(), Some(0), "a clean EOF is a clean exit");
    assert!(wait_for(PROMPT, || started.tree.tree_gone().unwrap()), "Job did not empty after EOF");
}

#[test]
fn the_pipe_stays_open_across_turns() {
    // Promise 2. Several exchanges on one launch: this is a session, not a
    // one-shot. Each reply must be the answer to the line just written, in
    // order, so a crossed or drained pipe would show up as a wrong reply.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio(&program(
        &shell,
        fixture.path(),
        "while ($null -ne ($line = [Console]::In.ReadLine())) { [Console]::Out.WriteLine('n=' + $line.Length + ';' + $line) }",
    ))
    .unwrap();
    for turn in ["one", "turn-two", "a-third-turn"] {
        send_line(&mut started.io, turn);
        let reply = read_line(&mut started.io, PROMPT)
            .unwrap_or_else(|| panic!("no reply for {turn:?}; leader exited={}", started.tree.leader_exited()));
        assert_eq!(reply, format!("n={};{turn}", turn.len()), "turn {turn:?}");
        assert!(!started.tree.leader_exited(), "the peer left between turns: {turn:?}");
    }
    started.io.close_stdin();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    assert_eq!(started.tree.exit_code(), Some(0));
}

#[test]
fn nothing_to_read_returns_at_once() {
    // Promise 3. A child that says nothing must not park the caller. Before
    // any line is sent there is nothing on the pipe; `read_ready` must answer
    // `0` well inside the guard, and `readable` must agree, repeatedly.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio(&program(
        &shell,
        fixture.path(),
        "while ($null -ne ($line = [Console]::In.ReadLine())) { Start-Sleep -Milliseconds 50; [Console]::Out.WriteLine('late:' + $line) }",
    ))
    .unwrap();
    let mut buffer = [0u8; 1024];
    for _ in 0..5 {
        let began = Instant::now();
        let count = started.io.read_ready(&mut buffer).expect("read_ready on an idle pipe");
        let took = began.elapsed();
        assert_eq!(count, 0, "an idle pipe yielded bytes");
        assert!(took < BOUNDED, "read_ready took {took:?} against a silent pipe");
        let waiting = started.io.readable().expect("readable on an idle pipe");
        assert_eq!(waiting, 0);
    }
    // The child is alive and waiting for input the whole time.
    assert!(!started.tree.leader_exited(), "a child waiting on stdin must stay alive");
    // And it still answers once spoken to: silence was not a dead pipe.
    send_line(&mut started.io, "after-silence");
    assert_eq!(read_line(&mut started.io, PROMPT).as_deref(), Some("late:after-silence"));
    started.io.close_stdin();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
}

#[test]
fn eof_is_the_callers_to_give() {
    // Promise 4. Until the caller closes stdin the child's read waits — a
    // child that reads stdin does NOT see EOF at launch. After `close_stdin`
    // the child's loop ends and it reports how many lines it saw.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio(&program(
        &shell,
        fixture.path(),
        "$n = 0; while ($null -ne [Console]::In.ReadLine()) { $n++ }; [Console]::Out.WriteLine(\"lines=$n\"); exit 0",
    ))
    .unwrap();
    // The reader loop must still be blocked on its first read: with stdin
    // open, the child has work to wait for.
    assert!(wait_for(PROMPT, || started.tree.active().unwrap() >= 1));
    assert!(
        stays_alive_for(SILENCE, || started.tree.leader_exited().then(|| started.tree.exit_code()).flatten()).is_none(),
        "the child saw EOF before the caller gave it"
    );
    let mut buffer = [0u8; 1024];
    assert_eq!(started.io.read_ready(&mut buffer).unwrap(), 0, "the child printed before EOF");
    // Give it two lines, then EOF.
    send_line(&mut started.io, "one");
    send_line(&mut started.io, "two");
    started.io.close_stdin();
    assert_eq!(read_line(&mut started.io, PROMPT).as_deref(), Some("lines=2"));
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    assert_eq!(started.tree.exit_code(), Some(0));
    // A second close is harmless: there is nothing left to close.
    started.io.close_stdin();
    assert!(started.io.stdin().is_none());
}

#[test]
fn termination_reaches_the_whole_tree_of_a_bidirectional_launch() {
    // Promise 5. The bidirectional launch is the same launch as far as
    // ownership goes: a leader that started a grandchild is stopped together
    // with it, and the Job is confirmed empty afterwards.
    let fixture = Fixture::new();
    let shell = powershell();
    let stamp = fixture.path().join("grandchild-alive.txt");
    let grandchild = fixture.path().join("grandchild.ps1");
    std::fs::write(
        &grandchild,
        format!(
            "$null = [System.IO.File]::WriteAllText('{}', 'alive'); Start-Sleep -Seconds 120",
            stamp.display()
        ),
    )
    .unwrap();
    // The leader starts the grandchild and then reads stdin forever, so it
    // stays alive and in the Job as well.
    let command = format!(
        "Start-Process -FilePath '{}' -ArgumentList '-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File','{}' -WindowStyle Hidden; while ($null -ne [Console]::In.ReadLine()) {{ }}",
        shell.display(),
        grandchild.display()
    );
    let mut started = launch_with_stdio(&program(&shell, fixture.path(), &command)).unwrap();
    assert!(!started.tree.is_enrolled(), "a fresh bidirectional launch must not be enrolled");
    assert!(wait_for(PROMPT, || stamp.is_file()), "grandchild never started");
    assert!(started.tree.active().unwrap() >= 2, "leader and grandchild are not both in the Job");
    let view = started.tree.leader_view().unwrap();
    started.tree.enroll().unwrap();
    started.tree.terminate(TERMINATE_LIMIT).expect("terminate must confirm");
    assert!(view.exited(), "the leader is gone once terminate returned Ok");
    assert_eq!(started.tree.active().unwrap(), 0, "Job still holds a process after terminate");
    assert!(started.tree.tree_gone().unwrap());
}

#[test]
fn a_launch_that_cannot_start_leaves_nothing_behind() {
    // Promise 6. The description is valid (absolute program, absolute
    // directory) but the program does not exist. Nothing may be running, and
    // the error must name the step that failed. The same description is
    // refused identically by both launches, since they share one
    // `CreateProcessW`.
    let fixture = Fixture::new();
    let shell = powershell();
    let missing = fixture.path().join("no-such-program.exe");
    assert!(missing.is_absolute());
    let description = program(&missing, fixture.path(), "exit 0");
    let error = refused(launch_with_stdio(&description));
    assert_eq!(error.step(), "create_process", "a missing program fails at CreateProcessW");
    let error = refused(launch(&description));
    assert_eq!(error.step(), "create_process");
    // Validation still runs first, before any pipe or Job exists.
    let error = refused(launch_with_stdio(&program(Path::new("powershell.exe"), fixture.path(), "exit 0")));
    assert_eq!(error.step(), "program_not_absolute");
    let error = refused(launch_with_stdio(&program(&shell, Path::new("relative"), "exit 0")));
    assert_eq!(error.step(), "directory_not_absolute");
    // A NUL inside the program path would truncate it at the kernel boundary.
    let smuggled = PathBuf::from(format!("{}\0.evil", shell.display()));
    let error = refused(launch_with_stdio(&program(&smuggled, fixture.path(), "exit 0")));
    assert_eq!(error.step(), "nul_in_path");
}

#[test]
fn the_old_launch_keeps_its_stdin_eof_contract() {
    // Promise 7. The two launches share one `CreateProcessW`; the difference
    // between them is only what happens to the parent's write end of stdin.
    // That difference is a contract and this pins it from both sides: `launch`
    // still gives EOF at once, `launch_with_stdio` still does not.
    let fixture = Fixture::new();
    let shell = powershell();
    let command = "$line = [Console]::In.ReadLine(); Write-Output ('read:' + ($null -eq $line)); exit 0";
    let mut plain = launch(&program(&shell, fixture.path(), command)).unwrap();
    let mut out = Vec::new();
    let _ = plain.output.read_to_end(&mut out);
    assert!(wait_for(PROMPT, || plain.tree.leader_exited()), "launch: command blocked on stdin");
    assert_eq!(String::from_utf8_lossy(&out).trim(), "read:True", "launch no longer gives EOF on stdin");

    let mut talking = launch_with_stdio(&program(&shell, fixture.path(), command)).unwrap();
    assert!(
        stays_alive_for(SILENCE, || talking.tree.leader_exited().then(|| talking.tree.exit_code()).flatten()).is_none(),
        "launch_with_stdio gave EOF without the caller closing stdin"
    );
    talking.io.close_stdin();
    assert!(wait_for(PROMPT, || talking.tree.leader_exited()), "launch_with_stdio: command blocked after EOF");
    assert_eq!(read_line(&mut talking.io, PROMPT).as_deref(), Some("read:True"));
    assert_eq!(talking.tree.exit_code(), Some(0));
}

#[test]
fn only_the_two_standard_handles_are_inherited_by_a_bidirectional_child() {
    // The handle allowlist is the same two entries as for `launch`: the child's
    // stdin and its stdout/stderr. A child that is talked to must not inherit
    // the parent's *write* end of its own stdin — otherwise it would never see
    // EOF, because it would hold a writer open itself. The strongest black-box
    // statement: after the caller closes its end, the child does see EOF, so
    // no other writer exists. This is covered by `eof_is_the_callers_to_give`
    // for one reader; here it is checked with the child's own handle count as
    // a sanity bound, mirroring `only_two_handles_are_passed_to_the_child`.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio(&program(
        &shell,
        fixture.path(),
        "[Console]::Out.WriteLine((Get-Process -Id $PID).HandleCount); while ($null -ne [Console]::In.ReadLine()) { }",
    ))
    .unwrap();
    let count: usize = read_line(&mut started.io, PROMPT)
        .expect("the child reports its handle count")
        .trim()
        .parse()
        .unwrap_or(usize::MAX);
    assert!(count < 2000, "child holds {count} handles");
    started.io.close_stdin();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "the child held a second writer of its own stdin");
}

/// The child both tests below run: it writes one diagnostic line to stderr,
/// then one JSON frame to stdout, then answers each stdin line with a JSON
/// frame and exits cleanly on EOF. This is the shape of a real STDIO MCP
/// server that happens to emit a warning on startup.
const DIAGNOSTIC_PEER: &str = "[Console]::Error.WriteLine('DeprecationWarning: something in stderr'); \
    [Console]::Out.WriteLine('{\"jsonrpc\":\"2.0\",\"method\":\"ready\"}'); \
    while ($null -ne ($line = [Console]::In.ReadLine())) { [Console]::Out.WriteLine('{\"jsonrpc\":\"2.0\",\"id\":' + $line + ',\"result\":{}}') }";

/// Every line read from a stream that carries JSON frames must be one JSON
/// object: a single line, opening with `{` and closing with `}`. This crate
/// carries no JSON parser (and adds no dependency for a test), so the check
/// is the shape a frame must have and the one a diagnostic never has. The
/// Device's MCP owner parses each line strictly on top of this.
fn assert_json_lines(io: &mut Pipes, count: usize) -> Vec<String> {
    (0..count)
        .map(|_| {
            let line = read_line(io, PROMPT).expect("a frame arrives");
            assert!(
                line.starts_with('{') && line.ends_with('}'),
                "protocol stream carried a non-frame line {line:?}"
            );
            line
        })
        .collect()
}

/// With a merged stderr, a diagnostic line **does** reach the caller on the
/// same stream as the frames. This is the existing contract of `launch` and
/// `launch_with_stdio`, and it is pinned here so the discarded form below can
/// be read as the difference, not as a change.
#[test]
fn a_merged_stderr_carries_diagnostics_on_the_output_stream() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started =
        launch_with_stdio(&program(&shell, fixture.path(), DIAGNOSTIC_PEER)).unwrap();
    let first = read_line(&mut started.io, PROMPT).expect("the child's first line");
    assert!(
        first.starts_with("DeprecationWarning"),
        "a merged stderr delivers the diagnostic on the output stream: {first:?}"
    );
    started.io.close_stdin();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
}

/// With a discarded stderr, the diagnostic never reaches the caller: every
/// line on the output stream is a JSON frame, across the whole session. This
/// is what a protocol peer needs, and what the Device's STDIO MCP owner
/// relies on when it validates its stream strictly.
#[test]
fn a_discarded_stderr_keeps_diagnostics_out_of_the_protocol_stream() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio_stderr_discarded(&program(
        &shell,
        fixture.path(),
        DIAGNOSTIC_PEER,
    ))
    .unwrap();
    assert_eq!(
        assert_json_lines(&mut started.io, 1),
        [r#"{"jsonrpc":"2.0","method":"ready"}"#],
        "the first line is the frame, not the diagnostic"
    );
    // The session continues normally after the discarded diagnostic.
    for id in 1..=3 {
        send_line(&mut started.io, &id.to_string());
        assert_json_lines(&mut started.io, 1);
    }
    started.io.close_stdin();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "the peer did not end on EOF");
    assert_eq!(started.tree.exit_code(), Some(0));
    assert!(wait_for(PROMPT, || started.tree.tree_gone().unwrap()), "Job did not empty after EOF");
}

/// A discarded stderr still inherits only what the launch names. The child's
/// handle count stays a small number, and — the fact that matters for a
/// protocol peer — it holds no second writer of its own stdin, so the
/// caller's `close_stdin` really is EOF for it.
#[test]
fn a_discarded_stderr_adds_no_second_writer_of_the_child_stdin() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch_with_stdio_stderr_discarded(&program(
        &shell,
        fixture.path(),
        "[Console]::Out.WriteLine((Get-Process -Id $PID).HandleCount); while ($null -ne [Console]::In.ReadLine()) { }",
    ))
    .unwrap();
    let count: usize = read_line(&mut started.io, PROMPT)
        .expect("the child reports its handle count")
        .trim()
        .parse()
        .unwrap_or(usize::MAX);
    assert!(count < 2000, "child holds {count} handles");
    started.io.close_stdin();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "the child held a second writer of its own stdin");
    assert_eq!(started.tree.exit_code(), Some(0));
}
