use std::{path::Path, time::Duration};

use anywhere_device_job_windows::{self as job, Program};

use super::super::{files, powershell_rules::terminal_arguments};
use super::{
    Ceiling, Policy, Refusal, TERMINATE_LIMIT, admit_command, admit_environment, environment,
    interpreter::Selected,
};

/// The v11 `terminal.open` params, exactly as the contract declares them:
/// `root`, `cwd`, `cols`, `rows`, `policy` required; `command` and `env`
/// optional. Parsed only so a request can be refused before anything exists;
/// the launch itself is driven by [`TerminalRequest`], which has no policy
/// left in it.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenParams {
    root: String,
    cwd: String,
    #[serde(default, deserialize_with = "files::present")]
    command: Option<String>,
    #[serde(default)]
    env: std::collections::BTreeMap<String, String>,
    policy: Policy,
    cols: u16,
    rows: u16,
}

/// One admitted `terminal.open`, reduced to what the launch needs.
///
/// `policy` is gone on purpose: by the time this exists, the policy has
/// already been admitted (see [`Policy::windows_scope`]), so no
/// code path can reach the launch with a policy still to be honoured. `cwd`
/// is the device path as the caller gave it; it is resolved against `root`
/// inside the launch, never concatenated onto a command.
#[derive(Clone, Debug)]
pub struct TerminalRequest {
    /// The working directory, as an absolute device path.
    pub cwd: String,
    /// `None` is a login terminal; `Some` is one explicit command.
    pub command: Option<String>,
    /// The caller's environment additions. A name that collides with a
    /// trusted name is refused, not applied.
    pub environment: Vec<(String, String)>,
    pub cols: u16,
    pub rows: u16,
}

/// A started terminal, handed to whoever will own it.
///
/// There is exactly one reader end and one writer, and both move out here:
/// the registry (`windows_terminal`) that takes this owns `terminal` (input,
/// resize, terminate) and drains `output` on its own thread until the client
/// is gone. That draining is not optional — `Terminal::close` blocks while
/// the output pipe is full — so an owner that cannot drain must `terminate`,
/// never `close`.
pub struct Opened {
    /// The client tree, already enrolled: if this Device dies, the Job's
    /// `KILL_ON_JOB_CLOSE` reclaims it.
    pub terminal: job::Terminal,
    /// The readable end of the client's output. Taken once; the `Terminal`
    /// no longer holds a reader.
    pub output: std::fs::File,
    pub cols: u16,
    pub rows: u16,
}

/// Both axes the contract admits for `terminal.open` and `terminal.resize`:
/// `1..=1000`. The rule is the registry's own (`terminal_registry::dimensions`),
/// read here rather than restated, so a request the registry admits is never
/// refused by the launch and one it refuses never reaches
/// `CreatePseudoConsole`. `conpty::launch` keeps a third copy across the crate
/// boundary, where the registry is not in scope.
pub(super) fn size_in_contract(cols: u16, rows: u16) -> bool {
    super::super::terminal_registry::dimensions(cols, rows).is_ok()
}

/// How long a launch that cannot be enrolled gets to confirm the tree is
/// gone before the outcome is reported as unknown. The same bound `exec`
/// gives `terminate`.
const RECLAIM_LIMIT: Duration = TERMINATE_LIMIT;

/// Parse and launch one `terminal.open`: a login shell or one explicit
/// command, attached to a pseudoconsole of `cols` x `rows`, already inside
/// its Job and already enrolled.
///
/// The chain is the one `execute` uses, in the same order, with the two
/// places a terminal differs:
///
/// 1. the frame is parsed against the contract's shape, and every member is
///    checked against the caller's limits — nothing exists yet;
/// 2. the sandbox policy is validated against the verified mechanism;
///    restricted clients use the same prepared token and roots as exec;
/// 3. the size is checked against the contract — still nothing exists;
/// 4. **the admission hook runs**, synchronously, as the last thing before
///    the one call that can create a process, so a revoked caller never
///    starts a terminal, and a cancelled one does not either;
/// 5. `conpty::launch` — the client is created attached to the pseudoconsole
///    *and* inside its Job by the same `CreateProcessW`, so no code of the
///    caller's runs outside the Job (DV-07, DV-11);
/// 6. `enroll` — a terminal is long-lived, so unlike a foreground `exec`
///    its tree is reclaimed when the last Job handle closes. An enrollment
///    that cannot be confirmed reclaims the tree instead of handing out a
///    terminal this Device could not reclaim.
///
/// Every `Err` carries `Certainty::NotExecuted` except one: a client that
/// started, could not be enrolled, and whose reclamation was not confirmed
/// is `RESULT_UNKNOWN`, because something may still be running.
///
/// `cancelled` is consulted exactly once, between validation and the launch.
/// It is not polled afterwards: once the client exists the `Terminal` is the
/// authority on its life, and a caller that no longer wants it `terminate`s.
pub fn open_terminal(
    selected: &Selected,
    sandbox_verified: bool,
    raw: &serde_json::value::RawValue,
    ceiling: &Ceiling,
    recheck_admission: &dyn Fn() -> Result<(), super::Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Opened, super::Fault> {
    let params: OpenParams = files::parse(raw)?;
    // Validate policy before resolving paths, using the same verified
    // mechanism and scope rules as exec.
    let scope = params.policy.windows_scope(&params.root, sandbox_verified)?;
    if !size_in_contract(params.cols, params.rows) {
        return Err(files::invalid(
            "Local terminal dimensions are outside 1 through 1000",
        ));
    }
    // `terminal_open_params.cwd` is an `absolute_path`; a relative one is not
    // a device path and is refused as such, the same answer the POSIX
    // terminal's `Shell::prepare` gives, rather than being joined onto the
    // root as a work path. The order is the POSIX one: the shape of `cwd` is
    // judged before anything is resolved.
    if !Path::new(&params.cwd).is_absolute() {
        return Err(files::invalid(
            "Local command cwd must be an absolute device path",
        ));
    }
    let cwd = files::target(&params.root, &params.cwd)?;
    let request = TerminalRequest {
        cwd: cwd
            .to_str()
            .ok_or_else(|| files::invalid("Local terminal cwd is not UTF-8"))?
            .to_owned(),
        command: params.command,
        environment: params.env.into_iter().collect(),
        cols: params.cols,
        rows: params.rows,
    };
    open_scoped(selected, &request, ceiling, recheck_admission, cancelled, scope)
}

/// Launch one already-parsed terminal request. Split from [`open_terminal`]
/// so a probe or a test can drive the launch with a request it built itself,
/// and still go through the same validation, the same admission hook and the
/// same launch — there is no second way to start a terminal.
pub fn open_admitted(
    selected: &Selected,
    request: &TerminalRequest,
    ceiling: &Ceiling,
    recheck_admission: &dyn Fn() -> Result<(), super::Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Opened, super::Fault> {
    open_scoped(selected, request, ceiling, recheck_admission, cancelled, super::super::sandbox::windows::Scope::Bare)
}

fn open_scoped(
    selected: &Selected, request: &TerminalRequest, ceiling: &Ceiling,
    recheck_admission: &dyn Fn() -> Result<(), super::Fault>, cancelled: &dyn Fn() -> bool,
    scope: super::super::sandbox::windows::Scope,
) -> Result<Opened, super::Fault> {
    if !size_in_contract(request.cols, request.rows) {
        return Err(files::invalid(
            "Local terminal dimensions are outside 1 through 1000",
        ));
    }
    if !Path::new(&request.cwd).is_absolute() {
        return Err(files::invalid(
            "Local command cwd must be an absolute device path",
        ));
    }
    admit_command(request.command.as_deref(), ceiling).map_err(command_refusal)?;
    admit_environment(&request.environment, ceiling, &selected.environment)
        .map_err(environment_refusal)?;
    // The working directory must exist and be a directory before a client is
    // created in it: `CreateProcessW` would fail with a Win32 error that says
    // nothing useful, and `-ErrorAction Stop` on `Set-Location` would end an
    // interactive shell before its first prompt.
    let cwd = std::fs::canonicalize(&request.cwd)
        .map_err(|_| files::file_error(std::io::Error::from(std::io::ErrorKind::NotFound)))?;
    if !cwd.is_dir() {
        return Err(super::Fault::rejected(
            "NOT_A_DIRECTORY",
            "Local command cwd is not a directory",
        ));
    }
    // Give PowerShell the DOS spelling after verifying the actual directory.
    let shell_cwd = super::powershell_directory(&cwd)?;
    // Admission is re-checked immediately before the spawn, after all local
    // validation and before anything is created — the same position it has
    // in `WindowsShell::execute`.
    recheck_admission()?;
    if cancelled() {
        return Err(super::Fault::rejected(
            "DEVICE_UNAVAILABLE",
            "Local terminal was cancelled",
        ));
    }
    let arguments = terminal_arguments(request.command.as_deref())
        .map_err(|_| files::invalid("Invalid Local command text"))?;
    let merged = environment(&selected.environment, &request.environment);
    let program = Program {
        program: Path::new(&selected.program),
        arguments,
        directory: Path::new(&shell_cwd),
        environment: merged,
    };
    let mut terminal = super::super::sandbox::windows::launch_terminal(
        &program, scope, request.cols, request.rows, recheck_admission, cancelled,
    )?;
    // The client is running and in its Job. Make the Job reclaim it when the
    // last handle closes; an enrollment that cannot be confirmed leaves a
    // terminal this Device could not reclaim, so it is taken back instead.
    if let Err(_) = terminal.enroll() {
        return Err(reclaim(&mut terminal));
    }
    // `take_output` is `Some` exactly once and nothing has taken it, so this
    // cannot fail; if it ever did, the terminal would be dropped with its
    // reader still held and `Drop`'s synchronous close could block.
    let Some(output) = terminal.take_output() else {
        return Err(reclaim(&mut terminal));
    };
    Ok(Opened {
        terminal,
        output,
        cols: request.cols,
        rows: request.rows,
    })
}

/// Terminate a client that was started but cannot be handed out, and report
/// what was actually observed. A confirmed reclamation is `NotExecuted` for
/// the caller (it never held a terminal); an unconfirmed one is `RESULT_UNKNOWN`.
///
/// Why it could not be handed out is not part of the answer: the caller never
/// held a terminal either way, and what it must know is whether anything is
/// still running.
///
/// The output reader is still held by the `Terminal` here, and nothing has
/// been written yet, so `terminate` — a Job kill before any close — is the
/// right call rather than `close`.
fn reclaim(terminal: &mut job::Terminal) -> super::Fault {
    match terminal.terminate(RECLAIM_LIMIT) {
        Ok(()) => super::Fault::rejected(
            "DEVICE_UNAVAILABLE",
            "Local terminal could not be made reclaimable",
        ),
        Err(_) => super::Fault::failed(
            "RESULT_UNKNOWN",
            "Local terminal startup and process cleanup are unconfirmed",
            true,
        ),
    }
}

/// The one answer an invalid command text gets, the same on both hosts.
fn command_refusal(_: Refusal) -> super::Fault {
    files::invalid("Invalid Local command text")
}

/// The one answer an invalid environment gets, the same on both hosts.
fn environment_refusal(_: Refusal) -> super::Fault {
    files::invalid("Invalid Local command environment")
}
