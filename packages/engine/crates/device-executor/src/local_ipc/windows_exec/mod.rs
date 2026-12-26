//! The one foreground, non-interactive exec seam between the live tree's
//! `RunCommands` and the Windows Job owner.
//!
//! # What this is, and what it is not
//!
//! The live tree runs a foreground command through `Shell::execute`:
//! validate the parameters, start once, read output until the child exits or
//! the budget runs out, then answer with the shared `ExitFact` and a fixed
//! result shape. Every one of those four steps is the same on Windows; only
//! the *start* differs, because Windows has no `__local-session-launcher`
//! trampoline and starts the interpreter straight into a Job.
//!
//! So this module does not build a second executor. It calls the same three
//! things the live tree calls, in the same order:
//!
//! * DV-21's `launch_arguments`, so the interpreter is launched exactly as
//!   the selector would launch it;
//! * `job::launch`, so the tree is in its Job before any target code runs;
//! * the live tree's `exit_fact::of_status`, through
//!   `powershell_bridge::from_job_code`, so the ending is the same fact the
//!   POSIX Shell, the process log and the PTY already read.
//!
//! What it deliberately leaves to the live tree: turning the result into
//! `serde_json::Value`. This crate pulls in no `serde_json`, so the seam
//! reports fields whose names match the `exec` result keys one for one, and
//! the live tree does the `json!` when it is wired up.
//!
//! # Bounds come from the caller, not from here
//!
//! The live tree's limits (`MAX_TIMEOUT_MS`, `MAX_COMMAND_BYTES`,
//! `MAX_ENV_BYTES`, `MAX_ENV_VARIABLES`, `MAX_FILE_BYTES`) are private
//! constants. Copying their numbers here would create a second place that
//! decides what is allowed, and the two could drift apart while both still
//! pass. `Ceiling` is therefore a parameter: the live tree passes its own
//! constants in, and this module only checks the caller's request against
//! them.
//!
//! # Where this still differs from the POSIX Shell, stated plainly
//!
//! * **The exit code of a timed-out command.** POSIX kills the group with
//!   `SIGKILL`, so `ExitFact` shows `128 + 9 = 137`. The Job is terminated
//!   with `TerminateJobObject(.., 1)`, so the leader's code is `1`. The two
//!   are not the same number and this module does not pretend they are.
//!   The contract for "did it time out" is `timed_out` — a fact about the
//!   budget — together with a deterministic `outcome`, not any code. The code
//!   is reported as observed; **no layer above may compare an internal ending
//!   code across operating systems.**
//! * **A code the host reports above `i32::MAX`.** Windows exit codes are
//!   `u32`, and `std::process::ExitStatus::code()` renders one through `i32`,
//!   so `0xFFFF_FFFF` reads as `-1`. That is what the host reports and it is
//!   kept as-is rather than folded into a POSIX-style number; nothing above
//!   compares it, so the sign is not load-bearing. A terminated tree reports
//!   the code `1` this seam gave it, not a POSIX `137`.
//! * **The caller's `environment`.** POSIX sends it through the trampoline to
//!   a child that has already dropped privilege. Here there is no trampoline,
//!   so the only route is the `CreateProcessW` environment block, which the
//!   interpreter's own startup also reads. A caller variable that collides
//!   with a trusted name (`PATH`, `SystemRoot`, …) would change how the
//!   interpreter resolves itself, so it is refused rather than applied. This
//!   follows DV-21: the interpreter is fixed to the probed absolute path for
//!   the device lifetime and is not redirected by a per-command `PATH`
//!   override; DV-13 keeps the caller's environment from replacing the trusted
//!   launcher environment, so colliding variables are refused, not applied.
//! * **Output draining.** POSIX drains with a bounded number of non-blocking
//!   reads. The pipe read here is ordinary blocking `std::io`, so one reader
//!   thread keeps the pipe empty under a shared, byte-capped buffer. After the
//!   leader exits the loop waits at most `DRAIN_GRACE` for the reader to report
//!   EOF. A descendant that escaped the tree while still holding the output
//!   pipe does not block the result: the thread is detached and ends when that
//!   writer closes or its lock fails.
//!
//! No `unsafe` here: everything below is the Job crate's public safe API and
//! the DV-21 rules' pure functions. The one `unsafe` surface the Device touches
//! is `anywhere-device-job-windows`, a separate crate whose whole reason to
//! exist is to hold it; this module only calls its safe wrappers.

use std::{
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use super::{Fault, exec_control::{Call, Executions}, exit_fact, files, sandbox::{Policy, windows::Sandbox}};

mod foreground;
mod interpreter;
mod terminal;

#[cfg(test)]
mod tests;

/// On-host tests for `open_terminal`, run by the native Windows suite.
///
/// Each test asks the client for a fact it measures itself and polls with a
/// deadline; none matches source text or sleeps a fixed time and looks once.
/// The interpreter is whatever `select()` probes on this host — PowerShell 7
/// or Windows PowerShell 5.1 — never a hardcoded path, so the suite launches
/// the program the Device really would.
///
/// The remaining native boundaries (N2 environment, N3 size, N5 UTF-8, N7
/// 5.1 ConstrainedLanguage) are recorded as **not yet written** in the
/// harness document rather than pinned by a test whose assertions have not
/// been reasoned through; see §4 there.
#[cfg(test)]
mod on_host;

use foreground::Failed;
pub(super) use foreground::{Captured, Handed};
pub(super) use interpreter::Selected;
use interpreter::select;
pub(super) use terminal::{Opened, TerminalRequest, open_admitted, open_terminal};

/// How long `terminate` gets to confirm the tree is gone. The same order as
/// the POSIX `STOP_LIMIT`.
const TERMINATE_LIMIT: Duration = Duration::from_secs(2);

/// How often the loop looks at exit, budget and cancellation.
const TICK: Duration = Duration::from_millis(5);

/// The fault a run that produced no `Foreground` answers with. The three
/// outcomes of [`Failed`] carry three different certainties, and each keeps
/// its own here — they are deliberately not collapsed into one string:
///
/// * `Refused` and `NotStarted` created nothing and ran nothing, so both are
///   rejections, which are known not to have executed.
/// * `Unconfirmed` means **something ran** and the result is not known. That
///   is a `failed` outcome with `unknown` certainty, never a rejection: a
///   rejection carries `not_executed` (EX-04), and `RESULT_UNKNOWN` must not
///   appear beside it. A caller that read "not executed" could safely resend
///   the command, and would run twice what already ran once.
///
/// Stated as a function, not inline at the one call site, so a test can
/// drive it with no PowerShell.
fn failed_fault(failure: Failed) -> Fault {
    match failure {
        Failed::Refused(_) => files::invalid("Invalid Local command text"),
        Failed::NotStarted(fault) => fault,
        Failed::Unconfirmed(_) => Fault::failed(
            "RESULT_UNKNOWN",
            "Local command result or cleanup is unconfirmed",
            true,
        ),
    }
}

/// One foreground, non-interactive request, in the live tree's `exec` terms.
///
/// Field names follow the `ExecParams` the live tree already accepts:
/// `cwd`, `command`, `timeout_ms`, `max_output_bytes`, `env`. Nothing else is
/// carried, because nothing else is in scope for this seam.
#[derive(Clone, Debug)]
pub struct Exec {
    /// The working directory, as an absolute device path. It is passed as its
    /// own parameter and never concatenated onto the command.
    pub cwd: String,
    /// The command text, run in `-NonInteractive -Command`.
    pub command: String,
    /// The budget. When it runs out the whole tree is terminated and the
    /// result says `timed_out`.
    pub timeout: Duration,
    /// How many output bytes are kept. Bytes past it set `truncated`.
    pub max_output_bytes: usize,
    /// The caller's environment additions. A name that collides with a
    /// trusted name is refused, not applied.
    pub environment: Vec<(String, String)>,
}

/// The live tree's own limits, passed in so this module never decides one
/// itself. Every value here is the live tree's private constant.
#[derive(Clone, Copy, Debug)]
pub struct Ceiling {
    /// `MAX_TIMEOUT_MS` as a `Duration`.
    pub timeout: Duration,
    /// `MAX_COMMAND_BYTES`.
    pub command_bytes: usize,
    /// `MAX_ENV_BYTES`.
    pub environment_bytes: usize,
    /// `MAX_ENV_VARIABLES`.
    pub environment_variables: usize,
    /// `MAX_FILE_BYTES`.
    pub output_bytes: usize,
}

/// A request that cannot be started at all. Nothing was created; the caller
/// maps this to `INVALID_ARGUMENT` with certainty "not executed".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    EmptyCommand,
    CommandHasNul,
    CommandTooLong,
    CwdNotAbsolute,
    EnvironmentMalformed,
    TooManyVariables,
    EnvironmentTooLarge,
    EnvironmentCollidesWithTrusted,
    OutputLimitTooLarge,
    TimeoutOutOfRange,
}

impl Refusal {
    /// A fixed word for the step that refused, so a caller can assert on it
    /// without matching on prose.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn step(self) -> &'static str {
        match self {
            Self::EmptyCommand => "empty_command",
            Self::CommandHasNul => "nul_in_command",
            Self::CommandTooLong => "command_too_long",
            Self::CwdNotAbsolute => "cwd_not_absolute",
            Self::EnvironmentMalformed => "environment_malformed",
            Self::TooManyVariables => "too_many_variables",
            Self::EnvironmentTooLarge => "environment_too_large",
            Self::EnvironmentCollidesWithTrusted => "environment_collides_with_trusted",
            Self::OutputLimitTooLarge => "output_limit_too_large",
            Self::TimeoutOutOfRange => "timeout_out_of_range",
        }
    }
}

/// Check the caller's environment additions against the caller's own limits
/// and the trusted whitelist. Shared by `exec` and `terminal.open`: both go
/// through the one `CreateProcessW` environment block, so both must refuse a
/// variable that would shadow a name the interpreter's own startup reads.
pub(super) fn admit_environment(
    additions: &[(String, String)],
    ceiling: &Ceiling,
    trusted: &[(String, String)],
) -> Result<(), Refusal> {
    // The live tree refuses at `>=` its variable limit (`env.len() >=
    // MAX_ENV_VARIABLES`), i.e. it allows 255 entries, not 256. Match it
    // exactly so the two do not disagree at the boundary.
    if additions.len() >= ceiling.environment_variables {
        return Err(Refusal::TooManyVariables);
    }
    let mut bytes = 0usize;
    let mut supplied = std::collections::BTreeSet::new();
    for (name, value) in additions {
        if name.is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
            return Err(Refusal::EnvironmentMalformed);
        }
        bytes += name.len() + value.len();
        if bytes > ceiling.environment_bytes {
            return Err(Refusal::EnvironmentTooLarge);
        }
        // A caller variable may not shadow a name the interpreter's own
        // startup reads. The environment block is case-insensitive, so the
        // comparison folds both sides.
        let folded = name.to_ascii_uppercase();
        if !supplied.insert(folded.clone()) {
            return Err(Refusal::EnvironmentMalformed);
        }
        // TEMP/TMP are explicit targets' overrides, applied in the child
        // environment only. They never add a write root (DV-41).
        if !matches!(folded.as_str(), "TEMP" | "TMP") && trusted
            .iter()
            .any(|(known, _)| known.to_ascii_uppercase() == folded)
        {
            return Err(Refusal::EnvironmentCollidesWithTrusted);
        }
    }
    Ok(())
}

/// Check one command text against the caller's own limit. `None` is the login
/// terminal, which carries no command at all.
pub(super) fn admit_command(command: Option<&str>, ceiling: &Ceiling) -> Result<(), Refusal> {
    let Some(command) = command else {
        return Ok(());
    };
    if command.trim().is_empty() {
        return Err(Refusal::EmptyCommand);
    }
    if command.contains('\0') {
        return Err(Refusal::CommandHasNul);
    }
    if command.len() > ceiling.command_bytes {
        return Err(Refusal::CommandTooLong);
    }
    Ok(())
}

/// Check a request against the caller's own limits, before anything exists.
fn admit(exec: &Exec, ceiling: &Ceiling, trusted: &[(String, String)]) -> Result<(), Refusal> {
    if !Path::new(&exec.cwd).is_absolute() {
        return Err(Refusal::CwdNotAbsolute);
    }
    admit_command(Some(exec.command.as_str()), ceiling)?;
    if exec.timeout.is_zero() || exec.timeout > ceiling.timeout {
        return Err(Refusal::TimeoutOutOfRange);
    }
    if exec.max_output_bytes > ceiling.output_bytes {
        return Err(Refusal::OutputLimitTooLarge);
    }
    admit_environment(&exec.environment, ceiling, trusted)
}

/// The child's whole environment: the trusted whitelist, then every caller
/// variable that passed `admit`. Names stay uppercase and sorted, which is the
/// shape `job::launch` documents.
pub(super) fn environment(
    trusted: &[(String, String)],
    additions: &[(String, String)],
) -> Vec<(String, String)> {
    let mut merged: Vec<(String, String)> = trusted.to_vec();
    for (name, value) in additions {
        if let Some((_, existing)) = merged.iter_mut().find(|(key, _)| key.eq_ignore_ascii_case(name)) {
            *existing = value.clone();
        } else {
            merged.push((name.clone(), value.clone()));
        }
    }
    // PowerShell needs PATHEXT to recognize native executables in pipelines.
    // Supply a default in the target environment and honor explicit overrides.
    if !merged.iter().any(|(name, _)| name.eq_ignore_ascii_case("PATHEXT")) {
        merged.push(("PATHEXT".to_owned(), ".COM;.EXE;.BAT;.CMD".to_owned()));
    }
    merged.sort_by(|a, b| a.0.cmp(&b.0));
    merged
}

/// PowerShell 5.1's filesystem provider expects the DOS spelling of an
/// ordinary drive path returned by file.stat, not the verbatim prefix.
pub(super) fn powershell_directory(cwd: &Path) -> Result<String, Fault> {
    let text = cwd.to_str().ok_or_else(|| files::invalid("Local command cwd is not UTF-8"))?;
    let dos = text.strip_prefix(r"\\?\").filter(|path| {
        matches!(path.as_bytes(), [drive, b':', b'\\', ..] if drive.is_ascii_alphabetic())
    });
    Ok(dos.unwrap_or(text).to_owned())
}

/// The Device-side command host for Windows.
///
/// It holds the interpreter `select` actually accepted — an absolute path fixed
/// for the Device's life — plus its trusted environment, and serves strictly
/// foreground, bounded `exec`. The reported shell fact is that same absolute
/// path, so what the Device says it runs and what it launches cannot diverge.
///
/// The terminal registry is not held here: it is built beside this host by
/// `commands` when the real terminal probe passes, and borrows the same fixed
/// interpreter through [`WindowsShell::selected`], so a terminal and an `exec`
/// on one host can never run two different programs.
pub(super) struct WindowsShell {
    selected: Selected,
    pub(super) sandbox: Sandbox,
    pub(super) executions: Executions,
}

/// The longest `shell` text the ready frame can carry.
///
/// `local_ready.shell` is `device-operations.schema.json#/$defs/id`, which is
/// `minLength: 1, maxLength: 256`, and the Node SDK applies the same 256
/// bound to it. A value past it is not a long-but-valid answer: the SDK rejects
/// the whole ready frame, so a device that declared `exec` beside an over-long
/// path could never pair. Both sides count code points.
///
/// `shell_syntax` is deliberately **not** covered by this constant: DV-21's
/// statement is a sentence, and its ceiling is declared once in the generated
/// schema and read by both sides (`local_ipc::shell_syntax_max`). Two different
/// numbers, two different owners.
const MAX_DECLARED_PROGRAM_CHARS: usize = 256;

/// Whether this exact text fits `bound` and can travel in a frame at all.
///
/// DV-21 requires the reported program to be the launched program. There is no
/// shorter form to fall back to — a name like `powershell` would break that
/// requirement — so a value the frame cannot carry makes the whole declaration
/// impossible, not merely terse. The host then reports no shell and serves no
/// `exec`, which is a truthful state rather than a frame the peer must discard.
///
/// A NUL never travels, whatever the bound. The count is code points, the unit
/// both the schema's `maxLength` and the SDK's `[...text].length` use.
fn declarable(text: &str, bound: usize) -> bool {
    !text.is_empty() && !text.contains('\0') && text.chars().count() <= bound
}

impl WindowsShell {
    /// Build the host by really probing every DV-21 candidate. `None` means no
    /// usable PowerShell; the host then declares no command operation, which is
    /// the correct state — there is no `cmd.exe` fallback.
    ///
    /// A selected path or syntax that the ready frame cannot carry is also
    /// `None`: the probe did pass, but no `exec` may be declared beside a value
    /// the peer would reject. Re-probing a shorter candidate is deliberately not
    /// done — that would silently reorder DV-21's candidate priority.
    ///
    /// `syntax_max` is the schema's `shell_syntax.maxLength`, passed in so this
    /// module holds no copy of it.
    pub(super) fn probe(syntax_max: usize) -> Option<Self> {
        let mut selected = select()?;
        let sandbox = Sandbox::new(&mut selected.environment);
        (declarable(&selected.program, MAX_DECLARED_PROGRAM_CHARS)
            && declarable(selected.syntax, syntax_max))
            .then_some(Self { selected, sandbox, executions: Executions::default() })
    }

    /// The fixed absolute interpreter path DV-21 selected, with its syntax.
    pub(super) fn shell_fact(&self) -> (&str, &'static str) {
        (self.selected.program.as_str(), self.selected.syntax)
    }

    /// The interpreter and trusted environment a terminal must be launched
    /// with on this host: the very `Selected` `exec` runs. The terminal
    /// registry borrows it; it does not keep a copy.
    pub(super) fn selected(&self) -> &Selected {
        &self.selected
    }

    /// The operations this host serves **on its own**: `exec` only. Whether
    /// `terminal.*` is declared is not this host's
    /// answer — `commands` declares them when the real terminal probe passed
    /// and a registry exists to serve them, never because the platform could.
    pub(super) fn operations() -> impl Iterator<Item = &'static str> {
        ["exec", "exec.log", "exec.yield"].into_iter()
    }

    pub(super) fn handles(operation: &str) -> bool {
        operation == "exec"
    }

    /// The bounds one command is checked against. The same numbers the POSIX
    /// Shell enforces; stated once here so the two hosts cannot disagree.
    pub(super) fn ceiling() -> Ceiling {
        Ceiling {
            timeout: Duration::from_millis(600_000),
            command_bytes: 64 * 1024,
            environment_bytes: 64 * 1024,
            environment_variables: 256,
            output_bytes: 16 * 1024 * 1024,
        }
    }

    /// Run one foreground `exec`. The live `shell_facts`/`operations` decide
    /// what is declared; this decides what is served, and it serves only the
    /// request the POSIX Shell would also accept.
    ///
    /// `processes` is the background process owner, present only after the
    /// real DV-07 probe passed. It is consulted exactly when the caller asked
    /// to keep a command past its budget (`background_on_budget`): then a
    /// spent budget hands the still-running tree to the owner instead of
    /// stopping it, and the answer is the POSIX `backgrounded` shape.
    ///
    /// `handover` is what that hand-over needs from the binding: the closed
    /// flag, and the caller the handed-over process keeps belonging to. The
    /// private Local binding hands over under no transport subject.
    pub(super) fn execute(
        &self,
        params: &serde_json::value::RawValue,
        ceiling: &Ceiling,
        processes: Option<&super::windows_process::Processes>,
        handover: super::windows_process::Handover<'_>,
        recheck_admission: &dyn Fn() -> Result<(), super::Fault>,
        cancelled: &dyn Fn() -> bool,
        control: Option<(Call<'_>, Option<&str>)>,
    ) -> Result<serde_json::Value, super::Fault> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct ExecParams {
            root: String,
            cwd: String,
            command: String,
            timeout_ms: u64,
            max_output_bytes: usize,
            #[serde(default)]
            background_on_budget: bool,
            // Required by the contract (`exec_params.required` includes
            // `policy`), so it is not defaulted: a frame without one is not a
            // `exec` and is refused as malformed rather than run bare.
            policy: Policy,
            #[serde(default)]
            env: std::collections::BTreeMap<String, String>,
            #[serde(default)]
            note: Option<String>,
            #[serde(default, deserialize_with = "files::present")]
            output_observation_key: Option<String>,
        }
        let params: ExecParams = files::parse(params)?;
        if !(1..=600_000).contains(&params.timeout_ms)
            || params.max_output_bytes > 16 * 1024 * 1024
            || params.note.as_deref().is_some_and(|note| note.chars().nth(1024).is_some())
            || params.output_observation_key.as_deref().is_some_and(|key| !files::valid_digest(key))
        {
            return Err(files::invalid(
                "Local command parameters are outside the contract bounds",
            ));
        }
        let scope = params.policy.windows_scope(&params.root, self.sandbox.verified())?;
        // A background move needs the owner; without one the request is
        // refused before anything is spawned rather than run as a plain
        // foreground command the caller did not ask for.
        if params.background_on_budget && processes.is_none() {
            return Err(super::Fault::rejected(
                "DEVICE_UNSUPPORTED",
                "Moving a Windows Local command to the background is not implemented",
            ));
        }
        let cwd = files::target(&params.root, &params.cwd)?;
        if params.command.trim().is_empty()
            || params.command.contains('\0')
            || params.command.len() > ceiling.command_bytes
        {
            return Err(files::invalid("Invalid Local command text"));
        }
        let exec = Exec {
            cwd: powershell_directory(&cwd)?,
            command: params.command,
            timeout: Duration::from_millis(params.timeout_ms),
            max_output_bytes: params.max_output_bytes,
            environment: params.env.into_iter().collect(),
        };
        // Record the launch clocks here: the background owner reports
        // `started_at`/`duration_ms` from the moment the tree was launched,
        // not from the moment it moved to the background.
        let wall_start = SystemTime::now();
        let monotonic_start = Instant::now();
        let execution = control.map(|(call, fingerprint)| {
            self.executions.register(call, fingerprint, params.background_on_budget, params.output_observation_key)
        }).transpose()?;
        let handed = self
            .selected
            .run_or_hand_over(&exec, ceiling, cancelled, params.background_on_budget, execution.as_ref(), |program| {
                super::sandbox::windows::launch(program, scope, recheck_admission, cancelled)
            })
            .map_err(failed_fault)?;
        let foreground = match handed {
            Handed::Foreground(foreground) => foreground,
            Handed::Budget {
                ref prefix, truncated, reason, ..
            } => {
                // The budget ran out and the tree is still running. Hand it
                // to the background owner, which makes it managed (DV-07):
                // this Runtime now owes its reclamation. The answer is the
                // POSIX `backgrounded` shape, carrying the prefix the
                // foreground read, so a caller reads the same frame on both
                // hosts.
                //
                // The prefix has two readers — this answer and the owner's
                // log, which starts at the position the caller has already
                // read — so the answer copies it; it is bounded by the
                // foreground's own output limit.
                let text = String::from_utf8_lossy(&prefix).into_owned();
                let processes = processes
                    .expect("a background move was admitted only with an owner");
                let id = processes.promote(handed, wall_start, monotonic_start, handover)?;
                let output = &text[..text.floor_char_boundary(text.len().min(params.max_output_bytes))];
                return Ok(serde_json::json!({
                    "outcome": "backgrounded",
                    "exit_code": serde_json::Value::Null,
                    "output": output,
                    "truncated": truncated || output.len() != text.len(),
                    "timed_out": false,
                    "backgrounded": true,
                    "reason": reason,
                    "process_id": id,
                    "log_path": "",
                }));
            }
        };
        let text = foreground.text();
        let output = &text[..text.floor_char_boundary(text.len().min(params.max_output_bytes))];
        Ok(serde_json::json!({
            "outcome": foreground.outcome(),
            "exit_code": foreground.ending.shown_code(),
            "output": output,
            "truncated": foreground.truncated || output.len() != text.len(),
            "timed_out": foreground.timed_out,
            "backgrounded": false,
        }))
    }

    /// Start one `terminal.open` on this host: a login shell or one explicit
    /// command on a pseudoconsole, in a Job, enrolled.
    ///
    /// This is the launch half of `terminal.open` and nothing more. It does
    /// not allocate a `terminal_id`, keep a record, or answer any later
    /// `terminal.*` operation; the registry in `windows_terminal` is what
    /// does, and it reaches this launch through the free function with the
    /// `Selected` it borrows from this host. This method is that same launch
    /// reached through the host, kept so a test can drive the host itself.
    ///
    /// `recheck_admission` is the synchronous admission hook: it runs after
    /// every local check and immediately before the one call that can create
    /// a process, so a caller whose admission was revoked while the request
    /// waited never starts a terminal.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn open_terminal(
        &self,
        raw: &serde_json::value::RawValue,
        ceiling: &Ceiling,
        recheck_admission: &dyn Fn() -> Result<(), super::Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Opened, super::Fault> {
        terminal::open_terminal(&self.selected, self.sandbox.verified(), raw, ceiling, recheck_admission, cancelled)
    }
}
