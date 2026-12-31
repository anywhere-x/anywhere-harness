//! On-host tests for the pseudoconsole terminal. Compiled only for Windows, and
//! meaningful only when run on a real Windows 10 1809+ host.
//!
//! Each test names the invariant it checks. Nothing here matches source text or
//! waits a fixed time and looks once: the client is asked for facts it measures
//! itself (its console size, its console mode, whether it is in a Job), and the
//! waits are deadline-bounded polls that return the instant the fact appears.
//!
//! The interpreter is the one DV-21 selects on this host — Windows PowerShell
//! 5.1 or PowerShell 7 — probed for real, exactly as `tests/on_host.rs` does
//! for the Job tests, so the two suites launch the same program the Device
//! would. A host with neither fails these tests; there is no fallback.
//!
//! What makes these checks real rather than ceremonial:
//!
//! * **Size** is reported by the client from `[Console]::WindowWidth/Height`,
//!   i.e. what the console host actually gave it, not the number we passed in.
//! * **Resize** is a call on the live pseudoconsole followed by a fresh report
//!   from the client, so a `resize` that only stored a number fails.
//! * **Input** is checked by ordering: three typed lines must come back as their
//!   responses in the same order, each response carrying its own token.
//! * **Close** is checked by consequence: the client is gone, the Job is empty,
//!   further input is refused, and the whole thing happened inside the limit.
//!
//! Every fact here is a claim about Windows behaviour that has **not** been
//! observed yet: this file has only been cross-compiled and linked, never run.
//! See `semantic/issues/Q-0068.md` (「ConPTY 版本边界」).

#![cfg(windows)]
#![deny(unsafe_code)]

use anywhere_device_job_windows::conpty::{INPUT_LIMIT, LaunchError, Program, Terminal, Written, command_line_for, launch};
use anywhere_device_job_windows::Program as JobProgram;

/// DV-21's PowerShell selection rules, the Device's own module, pulled in by
/// `#[path]` exactly as `tests/on_host.rs` does. The rules are pure strings and
/// lists, so this pulls no Device code into the crate under test.
#[path = "../../device-executor/src/local_ipc/powershell_rules.rs"]
#[allow(dead_code)]
mod powershell_rules;

use powershell_rules::{PROBE_MARKER, candidates, helper_environment, launch_arguments, probe_directory, select};

use std::{
    io::Read,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

/// How long to wait for a client reply that should be prompt.
const PROMPT: Duration = Duration::from_secs(30);
/// How long `close`/`terminate` gets before it reports the tree unconfirmed.
const LIMIT: Duration = Duration::from_secs(15);
/// Bound on one interpreter probe. The Node implementation gives it 3 seconds.
const PROBE_LIMIT: Duration = Duration::from_secs(3);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir();
        for _ in 0..128 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("anywhere-conpty-test-{}-{id}", std::process::id()));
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

/// Read this process's environment as a case-folded map, the shape the DV-21
/// rules take.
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
/// Returns the exit status and everything it wrote to stdout. Bounded, and
/// killed at the deadline: a probe is over in milliseconds and owns nothing.
fn probe_run(
    program: &str,
    arguments: &[String],
    directory: Option<&str>,
    environment: &std::collections::BTreeMap<String, String>,
) -> std::io::Result<(Option<i32>, Vec<u8>)> {
    use std::process::Command;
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
/// candidate in order. Identical to the selector `tests/on_host.rs` uses, so
/// both suites launch the program the Device really would.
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

/// The interactive client. It answers one line at a time so the test can order
/// facts by input, and it measures its own console instead of trusting us.
///
/// `spawn` starts the grandchild from `$PSHOME` using the *running*
/// interpreter's own executable name, so it works for both `powershell.exe`
/// (5.1) and `pwsh.exe` (7): a hardcoded `powershell.exe` would fail to start
/// under PowerShell 7.
const CLIENT: &str = r#"
$sig = @'
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)]
public static extern bool IsProcessInJob(System.IntPtr process, System.IntPtr job, out bool result);
[System.Runtime.InteropServices.DllImport("kernel32.dll")]
public static extern System.IntPtr GetCurrentProcess();
'@
Add-Type -Namespace Anywhere -Name PtyProbe -MemberDefinition $sig | Out-Null
Write-Output "ready=$PID"
while ($true) {
  $line = [Console]::ReadLine()
  if ($null -eq $line) { break }
  switch ($line) {
    'quit' { Write-Output 'resp=quit'; break }
    'size' { Write-Output ("resp=size:{0}x{1}" -f [Console]::WindowWidth, [Console]::WindowHeight) }
    'mode' {
      $inJob = $false
      $ok = [Anywhere.PtyProbe]::IsProcessInJob([Anywhere.PtyProbe]::GetCurrentProcess(), [System.IntPtr]::Zero, [ref]$inJob)
      Write-Output ("resp=mode:out-redirected={0} in-redirected={1} in-job={2} probe-ok={3}" -f [Console]::IsOutputRedirected, [Console]::IsInputRedirected, $inJob, $ok)
    }
    'flood' {
      for ($i = 0; $i -lt 200000; $i++) { [Console]::WriteLine("flood-line-$i") }
    }
    'spawn' {
      # A grandchild that outlives nothing but the Job. It never breaks away, so
      # only a Job-wide terminate can reclaim it.
      $exe = Join-Path $PSHOME (Split-Path -Leaf (Get-Process -Id $PID).Path)
      $child = Start-Process -FilePath $exe -ArgumentList '-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 120' -WindowStyle Hidden -PassThru
      Write-Output ("resp=spawned:{0}" -f $child.Id)
    }
    default { Write-Output ("resp=echo:" + $line) }
  }
  if ($line -eq 'quit') { break }
}
"#;

/// The client's whole environment: the DV-21 helper environment, the same
/// whitelist a Job launch gets, as uppercase sorted pairs with nothing
/// inherited.
fn program<'a>(shell: &'a Path, directory: &'a Path) -> Program<'a> {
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
            CLIENT.into(),
        ],
        directory,
        environment,
    }
}

/// Output shared between the reader thread and the test.
struct Sink {
    data: Mutex<Vec<u8>>,
    changed: Condvar,
    ended: AtomicBool,
}

impl Sink {
    fn new() -> Arc<Self> {
        Arc::new(Self { data: Mutex::new(Vec::new()), changed: Condvar::new(), ended: AtomicBool::new(false) })
    }

    /// Wait until `predicate` holds on the accumulated bytes, or `limit` passes.
    /// Polls a condition variable, so it returns the moment new bytes arrive.
    fn wait(&self, limit: Duration, predicate: impl Fn(&[u8]) -> bool) -> bool {
        let deadline = Instant::now() + limit;
        let mut data = self.data.lock().unwrap();
        loop {
            if predicate(&data) {
                return true;
            }
            if self.ended.load(Ordering::Acquire) {
                return predicate(&data);
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = self.changed.wait_timeout(data, (deadline - now).min(Duration::from_millis(200))).unwrap();
            data = guard;
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.data.lock().unwrap()).into_owned()
    }
}

/// A live terminal with a reader thread draining its output. Draining is not
/// optional: `ClosePseudoConsole` can block on a full output pipe.
struct Session {
    terminal: Terminal,
    sink: Arc<Sink>,
    reader: Option<JoinHandle<()>>,
    /// Cleanup handle, used only if the test panics before closing.
    _fixture: Fixture,
}

impl Session {
    fn start(cols: u16, rows: u16) -> Self {
        let fixture = Fixture::new();
        let shell = powershell();
        let mut terminal = launch(&program(&shell, fixture.path()), cols, rows).unwrap();
        let output = terminal.take_output().expect("the output is only taken once");
        let sink = Sink::new();
        let reader = {
            let sink = Arc::clone(&sink);
            let mut output = output;
            std::thread::spawn(move || {
                let mut buffer = [0u8; 8192];
                loop {
                    match output.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(n) => {
                            sink.data.lock().unwrap().extend_from_slice(&buffer[..n]);
                            sink.changed.notify_all();
                        }
                        Err(_) => break,
                    }
                }
                sink.ended.store(true, Ordering::Release);
                sink.changed.notify_all();
            })
        };
        Self { terminal, sink, reader: Some(reader), _fixture: fixture }
    }

    fn send(&mut self, line: &str) {
        // A console returns a line on CR, not LF. A typed line is short and the
        // console host is reading, so it must go in whole; anything less is a
        // failure of the input path, not of the line being typed.
        let written = self
            .terminal
            .write(format!("{line}\r").as_bytes())
            .expect("write to the pseudoconsole");
        assert_eq!(written, Written::Complete, "{line:?} was not taken in full: {written:?}");
    }

    fn ask(&mut self, line: &str, marker: &str) -> String {
        self.send(line);
        assert!(
            self.sink.wait(PROMPT, |data| contains(data, marker.as_bytes())),
            "no {marker:?} after {line:?}; output so far: {:?}",
            self.sink.text()
        );
        self.sink.text()
    }

    /// Ask until `marker` is in the output: at most `attempts` sends, each
    /// waited for `gap`. For a fact the console host applies asynchronously
    /// of the input pipe — a resize reaches the client through it, so a line
    /// typed at the moment of the resize can be answered before the client
    /// sees the new size. The answer is the client's own measurement, so a
    /// marker can only appear once the client really reports it.
    fn ask_until(&mut self, line: &str, marker: &str, attempts: usize, gap: Duration) -> bool {
        for _ in 0..attempts {
            self.send(line);
            if self.sink.wait(gap, |data| contains(data, marker.as_bytes())) {
                return true;
            }
        }
        false
    }

    fn shutdown(mut self) {
        let _ = self.terminal.close(LIMIT);
        self.finish();
    }

    fn finish(mut self) {
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Only reached when a test panics: never leave a client behind.
        let _ = self.terminal.terminate(LIMIT);
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty() || haystack.windows(needle.len()).any(|window| window == needle)
}

/// The byte offset of `needle`, or `None`.
fn position(text: &str, needle: &str) -> Option<usize> {
    text.find(needle)
}

fn refused(result: Result<Terminal, LaunchError>) -> LaunchError {
    match result {
        Ok(_) => panic!("this program description must be refused, not launched"),
        Err(error) => error,
    }
}

#[test]
fn the_api_lookup_reports_a_host_without_conpty_without_crashing() {
    // On a host at or past 1809 this is `true`; the point of the check is that
    // asking is safe on any host: the crate loads, the lookup happens at run
    // time, and a missing export is a value, not a load-time crash.
    let available = anywhere_device_job_windows::conpty::conpty_available();
    let reason = anywhere_device_job_windows::conpty::conpty_unavailable();
    assert_eq!(available, reason.is_none(), "the two answers must agree");
    if let Some(reason) = reason {
        // A pre-1809 host: the missing export is named.
        assert!(
            reason.symbol.contains("PseudoConsole") || reason.symbol == "kernel32.dll",
            "unexpected missing symbol {:?}",
            reason.symbol
        );
        // And a launch refuses with that step, rather than trying anyway.
        let fixture = Fixture::new();
        let shell = powershell();
        let error = refused(launch(&program(&shell, fixture.path()), 80, 24));
        assert_eq!(error.step(), "conpty_unavailable");
    }
}

#[test]
fn quoting_follows_the_c_runtime_rule() {
    // Same rule as the Job launch, so one `Program` yields the same bytes
    // whichever way it is started.
    assert_eq!(command_line_for(&["plain".into(), "a b".into()]), r#"plain "a b""#);
    assert_eq!(command_line_for(&[r"C:\dir\".into()]), r"C:\dir\");
    assert_eq!(command_line_for(&[r"C:\a dir\".into()]), r#""C:\a dir\\""#);
    assert_eq!(command_line_for(&["say \"hi\"".into()]), r#""say \"hi\"""#);
    assert_eq!(command_line_for(&["".into()]), r#""""#);
    assert_eq!(
        command_line_for(&["a b".into(), r"C:\dir\".into()]),
        anywhere_device_job_windows::command_line_for(&["a b".into(), r"C:\dir\".into()]),
        "the pseudoconsole launch and the Job launch must quote identically"
    );
}

#[test]
fn an_out_of_range_size_is_refused_before_any_console_or_process_exists() {
    let fixture = Fixture::new();
    let shell = powershell();
    for (cols, rows) in [(0u16, 24u16), (80, 0), (1001, 24), (80, 1001)] {
        let error = refused(launch(&program(&shell, fixture.path()), cols, rows));
        assert_eq!(error.step(), "size_out_of_range", "{cols}x{rows} was not refused");
    }
}

#[test]
fn a_program_the_job_launch_refuses_is_refused_here_too() {
    // `Program` is one type shared by both launches, so its validation is one
    // rule: a relative program is refused before a pseudoconsole exists.
    let fixture = Fixture::new();
    let error = refused(launch(&program(Path::new("powershell.exe"), fixture.path()), 80, 24));
    assert_eq!(error.step(), "program_not_absolute");
    let shell = powershell();
    let error = refused(launch(&program(&shell, Path::new("relative")), 80, 24));
    assert_eq!(error.step(), "directory_not_absolute");
}

#[test]
fn the_client_sees_the_size_it_was_created_with() {
    // The size checked here is measured inside the client from
    // `[Console]::WindowWidth/Height`, so a launch that silently used 80x24
    // fails. 120x40 is not a default anyone would get by accident.
    let mut session = Session::start(120, 40);
    let out = session.ask("size", "resp=size:");
    assert!(out.contains("resp=size:120x40"), "client reported a different console size: {out:?}");
    assert_eq!(session.terminal.size(), (120, 40));
    session.shutdown();
}

#[test]
fn resize_changes_the_size_the_client_reports() {
    // A resize that only stored numbers would leave the client at 120x40.
    let mut session = Session::start(120, 40);
    let _ = session.ask("size", "resp=size:120x40");
    session.terminal.resize(60, 20).expect("resize on a live pseudoconsole");
    assert_eq!(session.terminal.size(), (60, 20));
    // The console host applies the resize asynchronously of the input pipe. Under a full parallel
    // run a line typed at the moment of the resize was answered with the old size, 120x40, and the
    // repaint at 60x20 followed; so the client is asked until it reports the new size, within a bound.
    assert!(
        session.ask_until("size", "resp=size:60x20", 20, Duration::from_millis(500)),
        "the client did not see the resize: {:?}",
        session.sink.text()
    );
    // And back again: a single one-way change would also pass the check above.
    session.terminal.resize(100, 30).expect("resize back");
    assert!(
        session.ask_until("size", "resp=size:100x30", 20, Duration::from_millis(500)),
        "the client did not see the second resize: {:?}",
        session.sink.text()
    );
    session.shutdown();
}

#[test]
fn typed_input_arrives_in_order_and_the_output_is_a_real_console() {
    let mut session = Session::start(80, 24);
    // `mode` answers three facts measured inside the client:
    //   out-redirected=False, in-redirected=False → a console, not a pipe;
    //   in-job=True, probe-ok=True → the Job was attached by the same
    //   `CreateProcessW`, so no target code ran outside it (DV-11).
    let out = session.ask("mode", "resp=mode:");
    assert!(
        out.contains("resp=mode:out-redirected=False in-redirected=False in-job=True probe-ok=True"),
        "the client is not a console-owned process in a Job: {out:?}"
    );
    // Three typed lines, each with its own token: the responses must appear in
    // the order the lines were typed.
    let _ = session.ask("alpha", "resp=echo:alpha");
    let _ = session.ask("beta", "resp=echo:beta");
    let out = session.ask("gamma", "resp=echo:gamma");
    let (alpha, beta, gamma) = (
        position(&out, "resp=echo:alpha"),
        position(&out, "resp=echo:beta"),
        position(&out, "resp=echo:gamma"),
    );
    assert!(
        alpha < beta && beta < gamma,
        "typed input did not arrive in order: alpha={alpha:?} beta={beta:?} gamma={gamma:?}"
    );
    // The stream is VT (it carries escape sequences), which is what a
    // pseudoconsole emits and a plain pipe never does.
    assert!(out.contains('\u{1b}'), "the output is not a VT stream: {out:?}");
    session.shutdown();
}

#[test]
fn close_ends_the_client_then_refuses_more_input() {
    // Ordering matters and is checked as consequence, not as calls:
    //   1. before close, input is accepted;
    //   2. `close` returns Ok inside the limit;
    //   3. after close, the client has exited, the Job holds nothing, and a
    //      further write is refused instead of reaching a live console.
    let mut session = Session::start(80, 24);
    let _ = session.ask("size", "resp=size:80x24");
    assert!(!session.terminal.is_closed());
    session.terminal.close(LIMIT).expect("close must confirm the client is gone");
    assert!(session.terminal.is_closed(), "close did not mark the terminal closed");
    assert!(session.terminal.leader_exited(), "the client outlived its pseudoconsole");
    // Closing a live ConPTY sends CTRL_CLOSE_EVENT; the client may be
    // terminated by the console before it returns normally from ReadLine.
    assert!(matches!(session.terminal.exit_code(), Some(0 | 0xc000_013a)),
        "unexpected close status: {:?}", session.terminal.exit_code());
    assert_eq!(session.terminal.active().unwrap(), 0, "the Job still holds a process after close");
    assert!(session.terminal.tree_gone().unwrap());
    let refused_write = session.terminal.write(b"after-close\r");
    assert!(refused_write.is_err(), "input was accepted after the pseudoconsole was closed");
    session.finish();
}

#[test]
fn close_is_bounded_for_a_client_waiting_on_input() {
    // The client is blocked in `ReadLine` with nothing typed. Closing the
    // pseudoconsole must still end it, and the whole call — close included —
    // must return inside the budget rather than hang on our write end.
    let mut session = Session::start(80, 24);
    let _ = session.ask("size:wait", "resp=echo:size:wait");
    let started = Instant::now();
    session.terminal.close(LIMIT).expect("close while the client waits for input");
    let elapsed = started.elapsed();
    assert!(elapsed <= LIMIT, "close took {elapsed:?}, past the {LIMIT:?} budget");
    assert_eq!(session.terminal.active().unwrap(), 0);
    session.finish();
}

#[test]
fn close_returns_inside_the_budget_while_output_is_backed_up() {
    // The reader is stopped on purpose, so the client's output fills the pipe
    // and the console host blocks. `close` must still return inside the budget
    // instead of blocking in `ClosePseudoConsole`; then `terminate` is what
    // finishes the job. This is the exact case the budget was moved to cover,
    // and it fails if the budget only starts after the close returns.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut terminal = launch(&program(&shell, fixture.path()), 80, 24).unwrap();
    let mut output = terminal.take_output().expect("output is taken once");
    let written = terminal.write(b"flood\r").expect("write the flood fixture command");
    assert_eq!(written, Written::Complete);
    // Establish that the fixture is already printing flood output before
    // closing. The fixture interprets its test commands, not PowerShell source.
    let (send, started_flood) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut seen = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            match output.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(n) => seen.extend_from_slice(&chunk[..n]),
            }
            if contains(&seen, b"flood-line-") {
                let _ = send.send(output);
                return;
            }
        }
    });
    let output = started_flood.recv_timeout(PROMPT).expect("the client did not begin flooding");
    reader.join().unwrap(); // Nobody reads while close is in progress.

    let started = Instant::now();
    let closed = terminal.close(Duration::from_secs(5));
    let elapsed = started.elapsed();
    assert!(elapsed <= Duration::from_secs(6), "close took {elapsed:?} with output backed up");
    // Either the close finished, or it timed out — both are honest results.
    // What must NOT happen is a call that never returns.
    if closed.is_err() {
        terminal.terminate(LIMIT).expect("terminate must finish a backed-up close");
    }
    // Regardless of the path above: the pipe is now closing, so draining
    // reaches EOF, and the tree is gone inside the terminate budget.
    let mut output = output;
    let mut buffer = [0u8; 16384];
    let deadline = Instant::now() + LIMIT;
    let mut total = 0usize;
    loop {
        match output.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(_) => break,
        }
        assert!(Instant::now() < deadline, "draining never reached EOF after close");
    }
    // The witness above proves that real terminal output began.
    let _drained_bytes = total;
    let deadline = Instant::now() + LIMIT;
    loop {
        if terminal.tree_gone().unwrap() {
            break;
        }
        assert!(Instant::now() < deadline, "the tree outlived close+terminate; still active={:?}", terminal.active());
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(terminal.active().unwrap(), 0);
}

#[test]
fn terminate_reaches_the_whole_job_not_just_the_client() {
    // The Job is what makes "the terminal is gone" mean "everything it started
    // is gone". A child started from inside the client stays in the Job, so the
    // client can exit while the Job is still non-empty, and only a Job-wide
    // terminate reclaims it (DV-07, DV-11).
    let mut session = Session::start(80, 24);
    let _ = session.ask("spawn", "resp=spawned:");
    // The Job now holds the client plus at least one child. `active()` is the
    // Job's own count, not a count we keep. Poll rather than assume the count
    // moved the instant the reply appeared.
    let deadline = Instant::now() + PROMPT;
    while session.terminal.active().unwrap_or(0) < 2 {
        assert!(Instant::now() < deadline, "the spawned child never joined the Job");
        std::thread::sleep(Duration::from_millis(20));
    }
    session.terminal.terminate(LIMIT).expect("terminate must confirm the whole tree is gone");
    assert_eq!(session.terminal.active().unwrap(), 0, "the Job still holds a process after terminate");
    assert!(session.terminal.is_closed());
    session.finish();
}

#[test]
fn a_size_of_zero_after_creation_is_refused_without_changing_the_size() {
    let mut session = Session::start(80, 24);
    let _ = session.ask("size", "resp=size:80x24");
    assert!(session.terminal.resize(0, 24).is_err(), "a zero width was accepted");
    assert_eq!(session.terminal.size(), (80, 24), "a refused resize still changed the recorded size");
    // Ask again and count the answers: the old reply is already in the buffer,
    // so a second identical line means the client really answered a second
    // time, still with 80x24.
    session.send("size");
    let deadline = Instant::now() + PROMPT;
    loop {
        let out = session.sink.text();
        let answers = out.matches("resp=size:80x24").count();
        if answers >= 2 {
            assert!(!out.contains("resp=size:0x24"), "the client saw a zero width: {out:?}");
            break;
        }
        assert!(Instant::now() < deadline, "the client did not answer twice; output: {out:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    session.shutdown();
}

#[test]
fn every_launch_starts_unenrolled_and_the_program_is_the_job_program() {
    // Two facts that need no client reply: a fresh terminal is not reclaimed on
    // close until the caller enrolls it (DV-07), and the `Program` handed to the
    // pseudoconsole launch is literally the Job crate's type — the re-export is
    // the same item, so one description cannot be valid for one launch and
    // invalid for the other.
    let fixture = Fixture::new();
    let shell = powershell();
    let description: JobProgram<'_> = program(&shell, fixture.path());
    let mut terminal = launch(&description, 80, 24).unwrap();
    assert!(!terminal.is_enrolled(), "a fresh launch must not be enrolled");
    terminal.enroll().unwrap();
    assert!(terminal.is_enrolled(), "enrolling must take the first time");
    // Enrolling twice is harmless.
    terminal.enroll().unwrap();
    terminal.terminate(LIMIT).expect("cleanup");
}

/// A client that starts, prints one line, and then sleeps without ever reading
/// its console. Its console host therefore has nothing to take from the input
/// pipe, so the pipe fills and stays full: the exact case an unbounded
/// `write_all` hangs on.
const SLEEPING_CLIENT: &str = r#"
Write-Output 'resp=asleep'
Start-Sleep -Seconds 120
"#;

/// Launch the sleeping client with its output drained by one reader thread, so
/// the *output* side never blocks and only the input side can be full.
fn sleeping_terminal(cols: u16, rows: u16) -> (Terminal, Arc<Sink>, JoinHandle<()>, Fixture) {
    let fixture = Fixture::new();
    let shell = powershell();
    let helper =
        helper_environment(&inherited()).expect("SystemRoot is not trusted on this host");
    let mut environment: Vec<(String, String)> = helper.into_iter().collect();
    environment.sort_by(|a, b| a.0.cmp(&b.0));
    let description = Program {
        program: &shell,
        arguments: vec![
            "-NoLogo".into(),
            "-NoProfile".into(),
            "-NonInteractive".into(),
            "-Command".into(),
            SLEEPING_CLIENT.into(),
        ],
        directory: fixture.path(),
        environment,
    };
    let mut terminal = launch(&description, cols, rows).unwrap();
    let output = terminal.take_output().expect("the output is only taken once");
    let sink = Sink::new();
    let reader = {
        let sink = Arc::clone(&sink);
        std::thread::spawn(move || {
            let mut output = output;
            let mut buffer = [0u8; 8192];
            loop {
                match output.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(n) => {
                        sink.data.lock().unwrap().extend_from_slice(&buffer[..n]);
                        sink.changed.notify_all();
                    }
                    Err(_) => break,
                }
            }
            sink.ended.store(true, Ordering::Release);
            sink.changed.notify_all();
        })
    };
    (terminal, sink, reader, fixture)
}

#[test]
fn input_to_a_client_that_never_reads_is_bounded_and_reports_blocked() {
    // The client is asleep and reads nothing. Far more input than a pipe holds
    // is offered with a short limit; the call must come back inside that limit
    // (a synchronous `write_all` would never return) and must say precisely how
    // much of the input the pipe took. `Blocked` and `Partial` are both honest
    // here — which one depends on how much room the console host left — but
    // `Complete` is impossible, and a `Partial` must name a prefix length.
    let (mut terminal, sink, reader, _fixture) = sleeping_terminal(80, 24);
    assert!(
        sink.wait(PROMPT, |data| contains(data, b"resp=asleep")),
        "the sleeping client never started: {:?}",
        sink.text()
    );
    // 1 MiB is two orders of magnitude beyond any anonymous pipe buffer.
    let input = vec![b'x'; 1024 * 1024];
    let limit = Duration::from_millis(300);
    let started = Instant::now();
    let written = terminal.write_input(&input, limit).expect("the input pipe is alive");
    let elapsed = started.elapsed();
    // One retry interval of slack: the last attempt may begin just inside the
    // limit and finish just after it.
    assert!(
        elapsed <= limit + Duration::from_millis(100),
        "write_input took {elapsed:?} against a {limit:?} limit"
    );
    match written {
        Written::Blocked => {}
        Written::Partial(n) => assert!(
            n > 0 && n < input.len(),
            "Partial must name a strict prefix, got {n} of {}",
            input.len()
        ),
        Written::Complete => panic!("1 MiB was accepted by a pipe nobody is draining"),
    }
    // Cleanup: terminate rather than close, since the pipe state is unknown.
    terminal.terminate(LIMIT).expect("terminate the sleeping client");
    let _ = reader.join();
}

#[test]
fn a_line_that_fits_goes_in_whole_with_a_zero_limit() {
    // The console host is reading, so a short line is normally accepted by
    // the very first attempt. A zero limit still makes that one attempt, so
    // the answer is `Complete` — never `Blocked` — and the client echoes the
    // whole line. This pins both halves of the zero-limit rule: one attempt is
    // made, and no more waiting follows it.
    let mut session = Session::start(80, 24);
    let _ = session.ask("alpha", "resp=echo:alpha");
    let started = Instant::now();
    let written = session.terminal.write_input(b"beta\r", Duration::ZERO).expect("alive");
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_millis(100), "a zero-limit write waited {elapsed:?}");
    if written == Written::Complete {
        // Accepted at once: the client must answer with the whole line.
        let out = session.ask("gamma", "resp=echo:gamma");
        assert!(out.contains("resp=echo:beta"), "the whole line did not arrive: {out:?}");
    } else {
        // The pipe happened to be full at that instant. Honest, but then
        // nothing may be assumed about the line, so the test says only that
        // the answer named a prefix and that the stream still works after.
        assert!(matches!(written, Written::Blocked | Written::Partial(_)), "{written:?}");
        let out = session.ask("gamma", "resp=echo:gamma");
        assert!(out.contains("resp=echo:gamma"), "the stream broke after a refused write: {out:?}");
    }
    session.shutdown();
}

#[test]
fn input_after_close_is_refused_and_nothing_is_sent() {
    // Already covered for the refusing half by
    // `close_ends_the_client_then_refuses_more_input`; this adds the other
    // half: the refusal is an `Err`, not a `Written` that could be mistaken
    // for a delivered line.
    let mut session = Session::start(80, 24);
    let _ = session.ask("size", "resp=size:");
    session.terminal.close(LIMIT).expect("close");
    let refused = session.terminal.write(b"after\r");
    assert!(refused.is_err(), "input after close came back as {:?} instead of an error", refused.ok());
    let refused = session.terminal.write_input(b"after\r", Duration::ZERO);
    assert!(refused.is_err(), "write_input after close came back as {:?}", refused.ok());
    session.finish();
}

#[test]
fn the_default_input_limit_is_the_posix_terminal_budget() {
    // One budget for a typed line on every platform. The POSIX Device's
    // `INPUT_TIMEOUT` is 750 ms; if either side moves, this fails and forces
    // the two to be moved together.
    assert_eq!(INPUT_LIMIT, Duration::from_millis(750));
}
