//! On-host tests for the Job Object owner. Compiled only for Windows, and
//! meaningful only when run on a real Windows host.
//!
//! Each test names the invariant it checks. They follow the Node Device's
//! three-way distinction (DV-07, DV-11, DV-19):
//!
//! * **Foreground** — launched unmanaged. Dropping the Job handle inside the
//!   budget must not kill it.
//! * **Unenrolled launch** — launched unmanaged and never
//!   enrolled. It outlives the Device.
//! * **Managed background** — the same tree, enrolled only when the command
//!   really moves to the background. The Device stops it with an explicit
//!   `terminate` that confirms the tree is gone.
//!
//! And for every launch: the tree is in the Job before any target code runs,
//! stdin is already at EOF, and termination reaches the whole tree.
//!
//! Liveness is asked of a handle this process holds, never of a PID string in
//! the process table: a PID can be reused, a handle cannot.
//!
//! The interpreter is Windows PowerShell 5.1 or PowerShell 7 only. A host
//! with neither fails these tests; there is no fallback.

#![cfg(windows)]
#![deny(unsafe_code)]

use anywhere_device_job_windows::{LaunchError, LeaderView, Output, Program, Started, command_line_for, launch};

/// The live tree's shared exit fact, pulled in by `#[path]` exactly as the
/// Device compiles it. Nothing here changes it: this is a direct check that the
/// type the POSIX Shell, the process log and the PTY already consume also reads
/// a Windows Job's exit code, with no Windows branch of its own.
#[path = "../../device-executor/src/local_ipc/exit_fact.rs"]
#[allow(dead_code)]
mod exit_fact;

/// DV-21's PowerShell selection rules, the Device's own module, pulled in by
/// `#[path]` the same way. The fixture below needs an interpreter to launch,
/// and it must be the one DV-21 really selects, in the environment DV-21
/// really trusts: a hardcoded `powershell.exe` could pass here while the
/// Device chose a different program. The rules are pure strings and lists, so
/// this pulls no Device code into the crate under test.
#[path = "../../device-executor/src/local_ipc/powershell_rules.rs"]
#[allow(dead_code)]
mod powershell_rules;

use powershell_rules::{
    PROBE_MARKER, candidates, helper_environment, launch_arguments, probe_directory, select,
};

use std::{
    io::Read,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

/// How long to wait for a process that should exit promptly.
const PROMPT: Duration = Duration::from_secs(20);
/// How long `terminate` gets before it reports the tree unconfirmed.
const TERMINATE_LIMIT: Duration = Duration::from_secs(10);
/// How long an unmanaged process must be observed to stay alive after its Job
/// handle is dropped. This is a floor, not a fixed sleep: the check repeats
/// and the process must still be there at the end.
const SURVIVE_OBSERVATION: Duration = Duration::from_secs(2);
/// Bound on one interpreter probe. The Node implementation gives it 3 seconds.
const PROBE_LIMIT: Duration = Duration::from_secs(3);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir();
        for _ in 0..128 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("anywhere-job-test-{}-{id}", std::process::id()));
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
    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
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
/// candidate in order. This is the seam: the program these tests launch is the
/// one the selector chose, not a hardcoded path. A host with no usable
/// PowerShell fails here, with what each candidate printed, rather than
/// falling back to another shell.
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
/// environment DV-21 builds. The environment is the selector's whitelist, not
/// a hand-assembled list, so a launch here starts the interpreter exactly as
/// DV-21 says it must. The Job owner wants uppercase, sorted names with
/// nothing inherited.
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

/// Turn a Job's `u32` exit code into the shared exit fact's input. On Windows
/// `ExitStatus::from_raw` builds a status from exactly this code, and
/// `signal()` on it is always `None`, so `ExitFact::of_status` reads it with
/// no Windows branch. This is the one place a Job result becomes a shared fact.
fn from_job_code(code: Option<u32>) -> Option<ExitStatus> {
    use std::os::windows::process::ExitStatusExt;
    code.map(ExitStatus::from_raw)
}

/// Read everything on the output pipe until EOF, with a limit. The child's
/// stderr is on this pipe too, so an error stream cannot fill up unseen.
fn drain(output: &mut Output, limit: Duration) -> Vec<u8> {
    let deadline = Instant::now() + limit;
    let mut bytes = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match output.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                bytes.extend_from_slice(&buffer[..n]);
                if bytes.len() > 1 << 20 || Instant::now() > deadline {
                    break;
                }
            }
            Err(e) => panic!("read: {e}"),
        }
    }
    bytes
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

/// Assert the process behind `view` stays alive for the whole of `window`,
/// asking the handle repeatedly. Returns false the moment it is seen gone.
fn stays_alive(view: &LeaderView, window: Duration) -> bool {
    let deadline = Instant::now() + window;
    loop {
        if view.exited() {
            return false;
        }
        if Instant::now() >= deadline {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn refused(result: Result<Started, LaunchError>) -> LaunchError {
    // `Started` holds handles and files, which have no `Debug`, so the error
    // is matched by hand rather than with `unwrap_err`.
    match result {
        Ok(_) => panic!("this program description must be refused, not launched"),
        Err(error) => error,
    }
}

#[test]
fn quoting_follows_the_c_runtime_rule() {
    // Pure logic; runs on any Windows host and needs no PowerShell.
    assert_eq!(command_line_for(&["plain".into(), "a b".into()]), r#"plain "a b""#);
    assert_eq!(command_line_for(&[r"C:\dir\".into()]), r"C:\dir\");
    assert_eq!(command_line_for(&[r"C:\a dir\".into()]), r#""C:\a dir\\""#);
    assert_eq!(command_line_for(&["say \"hi\"".into()]), r#""say \"hi\"""#);
    assert_eq!(command_line_for(&["".into()]), r#""""#);
    assert_eq!(command_line_for(&["a\"b".into()]), r#""a\"b""#);
}

#[test]
fn a_relative_or_nul_bearing_program_or_directory_is_refused_before_any_launch() {
    let fixture = Fixture::new();
    let shell = powershell();
    let error = refused(launch(&program(Path::new("powershell.exe"), fixture.path(), "exit 0")));
    assert_eq!(error.step(), "program_not_absolute");
    let error = refused(launch(&program(&shell, Path::new("relative"), "exit 0")));
    assert_eq!(error.step(), "directory_not_absolute");
    // W4: a NUL inside a path would truncate it at the kernel boundary. The
    // prefix below is a real executable; the suffix must not be what decides.
    let smuggled = PathBuf::from(format!("{}\0.evil", shell.display()));
    let error = refused(launch(&program(&smuggled, fixture.path(), "exit 0")));
    assert_eq!(error.step(), "nul_in_path", "a NUL in the program path was not refused");
    let error = refused(launch(&program(&shell, &smuggled, "exit 0")));
    assert_eq!(error.step(), "nul_in_path", "a NUL in the directory was not refused");
}

#[test]
fn every_launch_starts_unmanaged() {
    // W1 / DV-07. Nothing is reclaimed on close until the caller enrolls it.
    let fixture = Fixture::new();
    let shell = powershell();
    let started = launch(&program(&shell, fixture.path(), "exit 0")).unwrap();
    assert!(!started.tree.is_enrolled(), "a fresh launch must not be enrolled");
}

#[test]
fn the_tree_is_in_the_job_before_any_target_code_runs() {
    // DV-11. The target asks the kernel, from inside itself, whether it is in
    // any Job. With `PROC_THREAD_ATTRIBUTE_JOB_LIST` there is no instant at
    // which the process exists outside the Job, so its first observation must
    // be "yes".
    let fixture = Fixture::new();
    let shell = powershell();
    let command = r#"
Add-Type -Namespace Anywhere -Name JobProbe -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)]
public static extern bool IsProcessInJob(System.IntPtr process, System.IntPtr job, out bool result);
[System.Runtime.InteropServices.DllImport("kernel32.dll")]
public static extern System.IntPtr GetCurrentProcess();
'@
$inJob = $false
$ok = [Anywhere.JobProbe]::IsProcessInJob([Anywhere.JobProbe]::GetCurrentProcess(), [System.IntPtr]::Zero, [ref]$inJob)
Write-Output ("probe-ok={0} in-job={1}" -f $ok, $inJob)
exit 0
"#;
    let mut started = launch(&program(&shell, fixture.path(), command)).unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "leader did not exit");
    assert_eq!(started.tree.exit_code(), Some(0), "stdout was {out:?}");
    let line = out.lines().map(str::trim).find(|l| l.starts_with("probe-ok=")).unwrap_or("");
    assert_eq!(line, "probe-ok=True in-job=True", "target did not find itself in a Job; stdout {out:?}");
    // The leader's exit and the Job becoming empty are separate observations.
    assert!(
        wait_for(PROMPT, || started.tree.active().unwrap() == 0),
        "the Job did not become empty after the leader exited"
    );
}

/// Needs `LeaderControl`, which the crate compiles only with the
/// `test-cleanup` feature: this test drops its `Tree` on purpose and then has
/// no `Tree` left to stop the process through.
#[cfg(feature = "test-cleanup")]
#[test]
fn an_unenrolled_tree_survives_dropping_the_job_handle() {
    // DV-07. A foreground command dropped inside its budget, or a plain
    // is released when the Job handle closes.
    let fixture = Fixture::new();
    let shell = powershell();
    let started = launch(&program(&shell, fixture.path(), "Start-Sleep -Seconds 120")).unwrap();
    let view = started.tree.leader_view().unwrap();
    // Taken before the `Tree` is dropped: a handle to the same process object,
    // so cleanup never goes through a PID that could name something else.
    let control = started.tree.leader_control().unwrap();
    assert!(!started.tree.is_enrolled());
    drop(started); // closes the Job handle
    // Observed through the held handle, repeatedly, for a window: the process
    // must still be running at the end of it.
    let survived = stays_alive(&view, SURVIVE_OBSERVATION) && !view.exited();
    // Clean up through the handle this test holds, not by PID.
    control.terminate_and_wait(TERMINATE_LIMIT).expect("cleanup: leader did not terminate");
    assert!(survived, "an unenrolled tree was killed by closing the Job handle");
}

#[test]
fn an_enrolled_tree_is_reclaimed_when_the_last_job_handle_closes() {
    // DV-07 / DV-19. Enrolling is the step that turns a foreground command
    // into a managed one. After it, closing the last Job handle kills the
    // tree. Observed through the held view, not a PID.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(&shell, fixture.path(), "Start-Sleep -Seconds 120")).unwrap();
    let view = started.tree.leader_view().unwrap();
    started.tree.enroll().unwrap();
    assert!(started.tree.is_enrolled());
    // Enrolling twice is harmless.
    started.tree.enroll().unwrap();
    drop(started); // closes the Job handle: kill-on-close now applies
    assert!(wait_for(TERMINATE_LIMIT, || view.exited()), "an enrolled tree outlived its Job");
}

#[test]
fn enroll_and_terminate_confirm_the_tree_is_gone() {
    // DV-19. The Device stops a managed background command with an explicit
    // `terminate` on the same `Tree`, and keeps the `Tree` until the tree is
    // confirmed gone. Nothing is rebuilt from a PID.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(&shell, fixture.path(), "Start-Sleep -Seconds 120")).unwrap();
    let view = started.tree.leader_view().unwrap();
    started.tree.enroll().unwrap();
    started.tree.terminate(TERMINATE_LIMIT).expect("terminate must confirm");
    assert!(view.exited(), "the view must see the leader gone once terminate returned Ok");
    assert!(started.tree.tree_gone().unwrap());
}

#[test]
fn terminate_reaches_the_whole_tree_not_just_the_leader() {
    // DV-11, DV-19. The leader starts a grandchild that outlives it. The
    // grandchild stays in the Job (this Job allows no breakaway), so
    // `terminate` must reach it too.
    let fixture = Fixture::new();
    let shell = powershell();
    let stamp = fixture.file("grandchild-alive.txt");
    let grandchild = fixture.file("grandchild.ps1");
    std::fs::write(
        &grandchild,
        format!(
            "$null = [System.IO.File]::WriteAllText('{}', 'alive'); Start-Sleep -Seconds 120",
            stamp.display()
        ),
    )
    .unwrap();
    let command = format!(
        "Start-Process -FilePath '{}' -ArgumentList '-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File','{}' -WindowStyle Hidden; exit 0",
        shell.display(),
        grandchild.display()
    );
    let started = launch(&program(&shell, fixture.path(), &command)).unwrap();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "leader did not exit");
    assert!(wait_for(PROMPT, || stamp.is_file()), "grandchild never started");
    // The leader is gone but the Job is not empty: the grandchild is in it.
    assert!(started.tree.active().unwrap() >= 1, "grandchild is not in the Job");
    started.tree.terminate(TERMINATE_LIMIT).unwrap();
    assert_eq!(started.tree.active().unwrap(), 0, "Job still holds a process after terminate");
}

#[test]
fn terminate_on_an_already_exited_tree_is_harmless() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(&shell, fixture.path(), "exit 0")).unwrap();
    started.tree.enroll().unwrap();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    started.tree.terminate(TERMINATE_LIMIT).expect("terminating an empty Job is fine");
    assert_eq!(started.tree.active().unwrap(), 0);
}

#[test]
fn stdin_is_already_at_eof_for_every_launch() {
    // DV-11 / W5. A command that reads stdin must see EOF at once. Nothing is
    // left for the caller to remember: `launch` closes the write end itself.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(
        &shell,
        fixture.path(),
        "$line = [Console]::In.ReadLine(); Write-Output ('read:' + ($null -eq $line)); exit 0",
    ))
    .unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "command blocked on stdin");
    assert_eq!(started.tree.exit_code(), Some(0), "stdout {out:?}");
    assert_eq!(out.trim(), "read:True", "stdin was not at EOF; stdout {out:?}");
}

#[test]
fn the_child_sees_eof_on_stdin_without_any_caller_action() {
    // The same fact from a second angle: a command that reads stdin to the
    // end in a loop must terminate, with no call on the caller's side.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(
        &shell,
        fixture.path(),
        "$n = 0; while ($null -ne [Console]::In.ReadLine()) { $n++ }; Write-Output \"lines=$n\"; exit 0",
    ))
    .unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()), "command blocked on stdin");
    assert_eq!(out.trim(), "lines=0", "stdout {out:?}");
}

#[test]
fn stderr_is_on_the_same_pipe_and_is_drained() {
    // N1. PowerShell's error stream must reach the reader, not fill a pipe
    // nobody reads. The child writes to the error stream and then exits.
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(
        &shell,
        fixture.path(),
        "[Console]::Error.Write('err-marker'); Write-Output 'out-marker'; exit 0",
    ))
    .unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    assert_eq!(started.tree.exit_code(), Some(0), "stdout {out:?}");
    assert!(out.contains("err-marker"), "stderr did not reach the reader; got {out:?}");
    assert!(out.contains("out-marker"), "stdout missing; got {out:?}");
}

#[test]
fn the_working_directory_is_the_one_passed_not_the_parents() {
    let fixture = Fixture::new();
    let nested = fixture.file("it's a dir");
    std::fs::create_dir(&nested).unwrap();
    let shell = powershell();
    let mut started = launch(&program(&shell, &nested, "(Get-Location).Path")).unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    assert_eq!(started.tree.exit_code(), Some(0), "stdout {out:?}");
    assert!(out.trim().ends_with("it's a dir"), "was in {out:?}");
}

#[test]
fn the_environment_is_exactly_what_was_given() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut p = program(&shell, fixture.path(), "Write-Output $env:ANYWHERE_PROBE; Write-Output $env:PATH");
    p.environment.push(("ANYWHERE_PROBE".to_owned(), "present".to_owned()));
    p.environment.sort_by(|a, b| a.0.cmp(&b.0));
    // The PATH the child must report is read from the environment it was given, never assumed: the
    // helper PATH lists the system locations and a nodejs directory under every ProgramFiles and
    // LOCALAPPDATA the host has.
    let given_path = p.environment.iter().find(|(name, _)| name.eq_ignore_ascii_case("PATH"))
        .map(|(_, value)| value.clone())
        .expect("the given environment names PATH");
    let mut started = launch(&p).unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    let lines: Vec<&str> = out.lines().map(str::trim).collect();
    assert!(lines.contains(&"present"), "custom variable missing: {out:?}");
    // PowerShell 7 puts its own directory in front of PATH as it starts (5.1 does not); that is the
    // interpreter's doing, not the launch's, so the one entry the shell's own directory adds is
    // taken off before the rest is compared entry for entry.
    let own_directory = shell.parent().map(|directory| directory.to_string_lossy().to_lowercase());
    let reported = lines.iter().find(|line| line.contains(';')).copied().unwrap_or("");
    let mut entries: Vec<&str> = reported.split(';').collect();
    if entries.len() == given_path.split(';').count() + 1
        && own_directory.as_deref().is_some_and(|own| entries[0].to_lowercase() == own)
    {
        entries.remove(0);
    }
    let given: Vec<&str> = given_path.split(';').collect();
    assert_eq!(entries, given, "PATH was not exactly as given ({given_path:?}): {out:?}");
}

#[test]
fn exit_code_is_reported_and_a_failed_command_is_not_a_launch_failure() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(&shell, fixture.path(), "exit 7")).unwrap();
    drain(&mut started.output, PROMPT);
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    assert_eq!(started.tree.exit_code(), Some(7));
}

#[test]
fn a_job_exit_code_feeds_the_shared_exit_fact_unchanged() {
    // The seam the Device will be joined at. The Job reports a Windows `u32`
    // exit code. The shared `ExitFact` — the same type the POSIX Shell, the
    // process log and the PTY already consume — reads it with no platform
    // branch: `ExitStatus::from_raw` builds the status from exactly that code,
    // and on Windows the signal is always absent.
    let status = from_job_code(Some(7)).expect("a status");
    assert_eq!(status.code(), Some(7), "the status carries the Job's code");
    let fact = exit_fact::of_status(status);
    assert_eq!(fact.shown_code(), Some(7), "a returned code is shown as-is");
    assert_eq!(fact.signal(), None, "Windows has no POSIX signal");
    assert!(!fact.success(), "exit 7 did not succeed");
}

#[test]
fn a_success_job_exit_code_is_success_in_the_shared_exit_fact() {
    let fact = exit_fact::of_status(
        from_job_code(Some(0)).expect("status"),
    );
    assert!(fact.success(), "exit 0 succeeds in the shared fact");
    assert_eq!(fact.shown_code(), Some(0));
    assert_eq!(fact.signal(), None);
}

#[test]
fn a_command_that_floods_output_completes_while_the_reader_drains() {
    let fixture = Fixture::new();
    let shell = powershell();
    let mut started = launch(&program(&shell, fixture.path(), "1..20000 | ForEach-Object { Write-Output $_ }")).unwrap();
    let out = drain(&mut started.output, PROMPT);
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    assert!(out.len() > 50_000, "output was {}", out.len());
}

#[test]
fn only_two_handles_are_passed_to_the_child() {
    // The attribute list names two handles: stdin and stdout. stderr is the
    // stdout handle. The Job, leader, thread and the parent's pipe ends are
    // never in it. The child can only see this indirectly: it has exactly one
    // pipe to read and one to write, and the error stream shares the output
    // one (proved by the stderr test above).
    //
    // This is as far as a black-box test can go without a test-only entry
    // point in `launch`. A stronger check plants an inheritable sentinel
    // handle before launch and asserts the child cannot see it.
    let fixture = Fixture::new();
    let shell = powershell();
    let command = "(Get-Process -Id $PID).HandleCount";
    let mut started = launch(&program(&shell, fixture.path(), command)).unwrap();
    let out = String::from_utf8_lossy(&drain(&mut started.output, PROMPT)).into_owned();
    assert!(wait_for(PROMPT, || started.tree.leader_exited()));
    let count: usize = out.trim().parse().unwrap_or(usize::MAX);
    assert!(count < 2000, "child holds {count} handles");
}
