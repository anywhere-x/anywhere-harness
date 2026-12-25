//! The launcher receives child environment through a private pipe. The sandbox
//! executable and the setup process see only a trusted environment.

use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    io::{self, BufRead, PipeReader, Read, Write},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    time::{Duration, Instant, SystemTime},
};

use rustix::{
    event::PollFlags,
    fs::{Mode, OFlags},
    process::{ioctl_tiocsctty, setsid},
};
use serde::{Deserialize, Serialize};

use super::{
    Fault, files,
    job::{self, Job},
    sandbox::{SEATBELT, SHELL},
};

// The Linux boundary policy, declared beneath the launcher because the launch
// seam is its only consumer and the shared `mod` file is not this batch's to
// edit. `sandbox.rs` and `shell_linux_probe.rs` therefore name the plan type
// `launch::sandbox_linux::Plan`.
//
// Compiled on both hosts: it is plain `std` + `serde`, and compiling it on
// the macOS build host is what lets its 43 policy tests and the launcher's
// classification tests actually run instead of being skipped by a `cfg`.
// A skipped test is the shape of "not executed, counted as passed".
#[path = "sandbox_linux.rs"]
pub(super) mod sandbox_linux;

// The Linux half of the launcher: Bubblewrap stage 1 and the three-state
// startup classification. Gated **per function** inside the file, not here:
// the plan wire form, the startup reader and the classification are plain
// POSIX and their tests run on macOS; only `memfd_create`, the descriptor
// hand-off and the `exec` are Linux-only. The Seatbelt path below is
// unchanged on macOS.
#[path = "launch_linux.rs"]
pub(super) mod linux;

const SESSION_LAUNCHER: &str = "__local-session-launcher";
const PTY_LAUNCHER: &str = "__local-pty-launcher";
const SHELL_LAUNCHER: &str = "__local-shell-launcher";
const READY: &[u8] = b"anywhere-device-local-child-ready\0";
const MAX_BOOTSTRAP: usize = 160 * 1024;
const START_LIMIT: Duration = Duration::from_secs(3);

#[cfg(test)]
#[path = "terminal_launch_tests.rs"]
mod tests;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bootstrap {
    pub(super) target: Target,
    pub(super) env: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
pub(super) enum Target {
    Command(String),
    LoginShell(String),
}

pub(super) struct Started {
    pub(super) job: Job,
    pub(super) output: PipeReader,
    pub(super) wall_start: SystemTime,
    pub(super) monotonic_start: Instant,
}

pub(super) fn start(
    cwd: &Path,
    profile: Option<&str>,
    pty_slave: Option<&Path>,
    bootstrap: &Bootstrap,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    start_inner(cwd, profile, pty_slave, bootstrap, &|| Ok(()), cancelled)
}

pub(super) fn start_admitted(
    cwd: &Path,
    profile: Option<&str>,
    bootstrap: &Bootstrap,
    recheck_admission: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    start_inner(cwd, profile, None, bootstrap, recheck_admission, cancelled)
}

pub(super) fn start_terminal_admitted(
    cwd: &Path,
    profile: Option<&str>,
    pty_slave: &Path,
    bootstrap: &Bootstrap,
    recheck_admission: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    start_inner(
        cwd,
        profile,
        Some(pty_slave),
        bootstrap,
        recheck_admission,
        cancelled,
    )
}

/// Linux only: start a command under a Bubblewrap plan built by
/// [`sandbox_linux::plan`].
///
/// Same chain as [`start_admitted`]: the stage-1 launcher is this executable,
/// the bootstrap travels over a private pipe with its closing brace withheld
/// until admission is re-checked, and the group is reaped by the same bounded
/// `Job`. The plan travels as one argv element; the seccomp descriptor is
/// created inside stage 1 and never exists in this process.
///
/// There is no PTY form: a restricted terminal is not verified on Linux
/// (DV-11) and this batch does not connect one.
#[cfg(target_os = "linux")]
pub(super) fn start_linux(
    cwd: &Path,
    plan: &sandbox_linux::Plan,
    bootstrap: &Bootstrap,
    recheck_admission: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    // The launcher is this executable as the kernel resolved it. Stage 1
    // compares it with its own `current_exe()`; Bubblewrap execs it inside
    // the sandbox, so a boundary that hid it would already have been refused
    // by the policy.
    let launcher = std::env::current_exe().map_err(|_| start_failed())?;
    // A plan that cannot be encoded stops the launch. It must never degrade
    // into an unsandboxed one (DV-09, DV-13).
    let encoded = linux::Wire::encode(plan, &launcher).map_err(|_| start_failed())?;
    spawn_and_confirm(
        cwd,
        Encoded::Linux(encoded),
        bootstrap,
        recheck_admission,
        cancelled,
    )
}

/// What the stage-1 launcher is told to do before the command runs, in the
/// form it travels through argv.
enum Encoded {
    /// No sandbox policy: exec the launcher directly.
    None,
    /// macOS: the Seatbelt profile text.
    Profile(String),
    /// Linux: one JSON object describing the Bubblewrap plan.
    #[cfg(target_os = "linux")]
    Linux(std::ffi::OsString),
}

impl Encoded {
    fn push_to(self, command: &mut Command) {
        match self {
            Self::None => (),
            Self::Profile(profile) => {
                command.arg(profile);
            }
            #[cfg(target_os = "linux")]
            Self::Linux(encoded) => {
                command.arg(encoded);
            }
        }
    }

    /// Whether a sandbox diagnostic can appear on this pipe at all. Only a
    /// Bubblewrap launch produces one, so only there do the three states of
    /// [`linux::Startup`] exist; everywhere else the two-state rule stands.
    #[cfg(target_os = "linux")]
    fn is_sandboxed(&self) -> bool {
        matches!(self, Self::Linux(_))
    }
}

fn start_inner(
    cwd: &Path,
    profile: Option<&str>,
    pty_slave: Option<&Path>,
    bootstrap: &Bootstrap,
    recheck_admission: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    let encoded = match profile {
        None => Encoded::None,
        // Owned, not borrowed: the value has to live until `spawn` returns,
        // and this removes a lifetime that would otherwise thread through
        // the shared core.
        Some(profile) => Encoded::Profile(profile.to_owned()),
    };
    spawn_and_confirm_with_slave(
        cwd,
        encoded,
        pty_slave,
        bootstrap,
        recheck_admission,
        cancelled,
    )
}

#[cfg(target_os = "linux")]
fn spawn_and_confirm(
    cwd: &Path,
    encoded: Encoded,
    bootstrap: &Bootstrap,
    recheck_admission: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    spawn_and_confirm_with_slave(cwd, encoded, None, bootstrap, recheck_admission, cancelled)
}

/// The one launch path. Everything that differs between hosts or policies is
/// carried by `encoded`; the chain below it is the same for all of them.
fn spawn_and_confirm_with_slave(
    cwd: &Path,
    encoded: Encoded,
    pty_slave: Option<&Path>,
    bootstrap: &Bootstrap,
    recheck_admission: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    let executable = std::env::current_exe().map_err(|_| start_failed())?;
    let encoded_bootstrap = serde_json::to_vec(bootstrap).map_err(|_| start_failed())?;
    if encoded_bootstrap.len() > MAX_BOOTSTRAP {
        return Err(Fault::rejected(
            "RESOURCE_EXHAUSTED",
            "Local command setup exceeds its limit",
        ));
    }
    if cancelled() {
        return Err(start_failed());
    }
    let mut command = if let Some(slave) = pty_slave {
        // This process establishes a session and a controlling terminal before
        // it can receive the payload that authorizes launching the command.
        let mut command = Command::new(&executable);
        command.arg(PTY_LAUNCHER).arg(slave);
        command
    } else {
        let mut command = Command::new(&executable);
        command.arg(SESSION_LAUNCHER);
        command
    };
    // Read before the plan is moved into argv. Only a Bubblewrap launch
    // produces a sandbox diagnostic, so only there does the three-state
    // classification exist; everywhere else the two-state rule stands.
    #[cfg(target_os = "linux")]
    let sandboxed = encoded.is_sandboxed();
    #[cfg(not(target_os = "linux"))]
    let sandboxed = false;
    encoded.push_to(&mut command);
    let (mut output, writer) = io::pipe().map_err(|_| start_failed())?;
    let errors = writer.try_clone().map_err(|_| start_failed())?;
    job::nonblocking(&output).map_err(|_| start_failed())?;
    let monotonic_start = Instant::now();
    let wall_start = SystemTime::now();
    let child = {
        command
            .env_clear()
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(writer)
            .stderr(errors);
        job::spawn_locked(&mut command).map_err(|error| match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied => files::file_error(error),
            _ => start_failed(),
        })?
    };
    // Command retains its stdio writers for possible further calls to spawn.
    drop(command);
    let mut child = child;
    let input = child.stdin.take();
    let mut job = Job::new(child, false);
    let deadline = Instant::now() + START_LIMIT;
    job.wait_for_group(deadline, cancelled)
        .map_err(|_| start_failed())?;
    let mut input = input.ok_or_else(start_failed)?;
    job::nonblocking(&input).map_err(|_| start_failed())?;
    send_bootstrap(
        &mut input,
        &encoded_bootstrap,
        deadline,
        recheck_admission,
        cancelled,
    )?;
    drop(input);
    // Linux + Bubblewrap is the only launch whose startup window has three
    // outcomes. Every other launch, on both hosts, keeps the two-state rule:
    // the marker arrived, or the launcher is known not to have run the command.
    #[cfg(target_os = "linux")]
    if sandboxed {
        return match linux::startup_state(&mut output, READY, deadline, cancelled) {
            linux::Startup::Ready => Ok(Started {
                job,
                output,
                wall_start,
                monotonic_start,
            }),
            // A sandbox that did not start is not an unknown outcome: nothing
            // ran, and the reason is a device fact, not a command result.
            linux::Startup::Refused(fault) => Err(fault),
            linux::Startup::NotStarted(fault) => Err(fault),
            linux::Startup::Unconfirmed(fault) => Err(fault),
        };
    }
    let _ = sandboxed;
    match wait_ready(&mut output, deadline, cancelled) {
        Ok(true) => Ok(Started {
            job,
            output,
            wall_start,
            monotonic_start,
        }),
        Ok(false) => Err(start_failed()),
        Err(_) => Err(unknown("Local command startup result is unconfirmed")),
    }
}

fn send_bootstrap(
    input: &mut (impl Write + std::os::fd::AsFd),
    encoded: &[u8],
    deadline: Instant,
    recheck: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<(), Fault> {
    // Withhold the closing brace and the frame delimiter until admission is
    // rechecked. The JSON serializer escapes newlines inside strings.
    let (&closing_brace, payload) = encoded.split_last().ok_or_else(start_failed)?;
    write_setup(input, payload, deadline, &|| Ok(()), cancelled)?;
    // Waiting for pipe capacity can cross the original admission deadline.
    // Check just before committing, including after each Interrupted/WouldBlock.
    write_setup(
        input,
        &[closing_brace, b'\n'],
        deadline,
        recheck,
        cancelled,
    )
}

fn write_setup(
    input: &mut (impl Write + std::os::fd::AsFd),
    mut bytes: &[u8],
    deadline: Instant,
    recheck: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<(), Fault> {
    while !bytes.is_empty() {
        job::check_deadline(deadline, cancelled).map_err(|_| start_failed())?;
        recheck()?;
        match input.write(bytes) {
            Ok(0) => return Err(start_failed()),
            Ok(count) => bytes = &bytes[count..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                job::wait_io(input, PollFlags::OUT, deadline).map_err(|_| start_failed())?;
            }
            Err(_) => return Err(start_failed()),
        }
    }
    Ok(())
}

fn wait_ready(
    output: &mut PipeReader,
    deadline: Instant,
    cancelled: &dyn Fn() -> bool,
) -> io::Result<bool> {
    let mut marker = [0; READY.len()];
    let mut offset = 0;
    loop {
        job::check_deadline(deadline, cancelled)?;
        match output.read(&mut marker[offset..]) {
            Ok(0) => return Ok(false),
            Ok(count) => {
                offset += count;
                if marker[..offset] != READY[..offset] {
                    return Ok(false);
                }
                if offset == READY.len() {
                    return Ok(true);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                job::wait_io(output, PollFlags::IN, deadline)?;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Invoked only by the owned child executable. The helper exits with a fixed
/// status on setup failure. The original process waits for the readiness marker.
pub(super) fn internal_child(mut args: impl Iterator<Item = OsString>) -> Option<ExitCode> {
    let mode = args.next()?;
    match mode.to_str()? {
        SESSION_LAUNCHER => {
            let profile = args.next().map(OsString::into_string).transpose();
            if let (Ok(profile), None) = (profile, args.next()) {
                let _ = establish_session(profile.as_deref());
            }
        }
        PTY_LAUNCHER => {
            let slave = args.next().map(PathBuf::from);
            let profile = args.next().map(OsString::into_string).transpose();
            if let (Some(slave), Ok(profile), None) = (slave, profile, args.next()) {
                let _ = establish_terminal(&slave, profile.as_deref());
            }
        }
        SHELL_LAUNCHER => {
            let slave = args.next().map(PathBuf::from);
            if args.next().is_none() {
                let _ = replace_with_shell(slave.as_deref());
            }
        }
        _ => return None,
    }
    Some(ExitCode::from(126))
}

fn establish_session(profile: Option<&str>) -> io::Result<()> {
    setsid()?;
    // Linux: the argument, when present, is a Bubblewrap plan rather than a
    // profile. Stage 1 re-checks the binary identity, creates the seccomp
    // descriptor here, and execs Bubblewrap; it is the only place that
    // descriptor exists.
    #[cfg(target_os = "linux")]
    {
        return match profile {
            Some(plan) => linux::establish_session(&OsString::from(plan), None),
            // No plan: the unsandboxed hop, exactly as on macOS.
            None => Err(target_command(&std::env::current_exe()?, None, None)
                .env_clear()
                .exec()),
        };
    }
    #[cfg(not(target_os = "linux"))]
    Err(target_command(&std::env::current_exe()?, profile, None)
        .env_clear()
        .exec())
}

fn establish_terminal(slave: &Path, profile: Option<&str>) -> io::Result<()> {
    setsid()?;
    let fd = open_slave(slave)?;
    ioctl_tiocsctty(&fd)?;
    // Linux: a restricted terminal is not verified (DV-11) and this batch
    // does not connect one. Reaching here with a plan is a wiring fault, so
    // refuse instead of starting an unrestricted terminal.
    #[cfg(target_os = "linux")]
    if profile.is_some() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // Keep both the private boot channel and the controlling terminal through exec.
    let error = target_command(&std::env::current_exe()?, profile, Some(slave))
        .env_clear()
        .exec();
    Err(error)
}

fn target_command(executable: &Path, profile: Option<&str>, slave: Option<&Path>) -> Command {
    let mut command = match profile {
        Some(profile) => {
            let mut launcher = Command::new(SEATBELT);
            launcher.arg("-p").arg(profile).arg(executable);
            launcher
        }
        None => Command::new(executable),
    };
    command.arg(SHELL_LAUNCHER);
    if let Some(slave) = slave {
        command.arg(slave);
    }
    command
}

fn replace_with_shell(slave: Option<&Path>) -> io::Result<()> {
    let bootstrap = read_bootstrap(io::stdin().lock())?;
    let mut command = match bootstrap.target {
        Target::Command(text) => {
            let mut command = Command::new(SHELL);
            command.arg("-c").arg(text);
            command
        }
        Target::LoginShell(shell) if slave.is_some() => {
            let mut command = Command::new(shell);
            // Keep ordinary descendants in the process group owned by the Device.
            command.args(["-il", "+m"]);
            command
        }
        Target::LoginShell(_) => return Err(io::ErrorKind::InvalidData.into()),
    };
    command.env_clear().envs(&bootstrap.env);
    if let Some(slave) = slave {
        let fd = open_slave(slave)?;
        command
            .stdin(fd.try_clone()?)
            .stdout(fd.try_clone()?)
            .stderr(fd);
    } else {
        command.stdin(Stdio::null());
    }
    let mut marker = io::stdout().lock();
    marker.write_all(READY)?;
    marker.flush()?;
    drop(marker);
    Err(command.exec())
}

fn read_bootstrap(input: impl BufRead) -> io::Result<Bootstrap> {
    let mut encoded = Vec::new();
    // Another concurrently spawned process can temporarily hold a copy of
    // the pipe writer. A complete frame can be read without waiting for EOF.
    input.take((MAX_BOOTSTRAP + 1) as u64).read_until(b'\n', &mut encoded)?;
    if encoded.pop() != Some(b'\n') {
        return Err(io::ErrorKind::InvalidData.into());
    }
    serde_json::from_slice(&encoded).map_err(io::Error::other)
}

/// Open the user side of a PTY this process allocated. The path is the one
/// `ptsname` returned for the master, so only that host's own naming is
/// accepted: Darwin's `/dev/ttys*` directly under `/dev`, or Linux's devpts
/// entry `/dev/pts/<number>`. Nothing else is opened, and the opened object
/// must itself be a terminal.
fn open_slave(path: &Path) -> io::Result<File> {
    if !path.is_absolute() || !is_pty_slave_path(path) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let fd = rustix::fs::open(
        path,
        OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    if !rustix::termios::isatty(&fd) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(File::from(fd))
}

/// The path shapes a PTY user side can have on this host. Darwin clones
/// `/dev/ptmx` into an entry directly under `/dev`; Linux's `devpts` mounts
/// the same master multiplexer's slaves at `/dev/pts/<N>`, where `N` is the
/// pty number `ptsname` reports.
///
/// Darwin's rule compares `Path::parent`, which is lexical: it drops `.`
/// components and repeated separators, so `/dev/./ttys001` and
/// `/dev//ttys001` name the same entry as `/dev/ttys001`. That has always
/// been admitted and is kept as is. Linux matches the path text
/// `/dev/pts/<N>`, where `N` is the pty number in the spelling `ptsname`
/// produces: `"0"`, or a run of ASCII digits whose first digit is not `0`.
/// The helper only ever receives that canonical name, so no other spelling
/// of a number (`00`, `01`) is admitted.
fn is_pty_slave_path(path: &Path) -> bool {
    #[cfg(target_os = "macos")]
    {
        path.parent() == Some(Path::new("/dev"))
    }
    #[cfg(target_os = "linux")]
    {
        path.to_str().is_some_and(|text| {
            text.strip_prefix("/dev/pts/")
                .is_some_and(canonical_pty_number)
        })
    }
}

/// The digits of a pty number as `ptsname` spells it: `0`, or a non-empty
/// run of ASCII digits with no leading zero.
#[cfg(target_os = "linux")]
fn canonical_pty_number(digits: &str) -> bool {
    digits == "0"
        || (digits.as_bytes().first().is_some_and(|b| b.is_ascii_digit() && *b != b'0')
            && digits.bytes().all(|b| b.is_ascii_digit()))
}

pub(super) fn open_pty_slave(path: &Path) -> io::Result<fs::File> {
    open_slave(path)
}

fn start_failed() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "Local command could not start")
}

pub(super) fn unknown(detail: &'static str) -> Fault {
    Fault::failed("RESULT_UNKNOWN", detail, true)
}
