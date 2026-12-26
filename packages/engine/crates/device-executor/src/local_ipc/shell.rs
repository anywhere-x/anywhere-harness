use std::{
    collections::BTreeMap,
    fmt, fs, io,
    io::Read,
    os::fd::AsFd,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
#[cfg(target_os = "macos")]
use std::{os::unix::process::CommandExt, process::{Command, Stdio}};

use rustix::{
    event::PollFlags,
    process::{geteuid, getuid},
};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use serde_json::{Value, json, value::RawValue};

use super::{
    Fault, MAX_FILE_BYTES, MAX_FRAME_BYTES,
    exec_control::Executions,
    exit_fact::ExitFact,
    files,
    job::{self, Job},
    launch::{self, Bootstrap, Target},
    process::{Call, ForegroundOutput, Processes},
    sandbox::{self, Account, Policy},
};

#[cfg(target_os = "linux")]
#[path = "shell_linux_probe.rs"]
mod linux_probe;
#[cfg(test)]
#[path = "shell_tests.rs"]
mod tests;

const MAX_COMMAND_BYTES: usize = 64 * 1024;
const MAX_ENV_BYTES: usize = 64 * 1024;
const MAX_ENV_VARIABLES: usize = 256;
const MAX_TIMEOUT_MS: u64 = 600_000;
const PROBE_TIME: Duration = Duration::from_secs(3);
const CAPTURE_BUFFER_BYTES: usize = 8192;

pub(super) struct Shell {
    account: Account,
    /// The sandbox mechanism, verified independently of the plain Shell.
    /// On Linux it is the one fact an explicit `probe_sandbox` request may
    /// re-measure (DV-09); on macOS it is the start-up fact and never changes,
    /// because the restricted terminal Ready rests on that measurement.
    sandbox: SandboxState,
}

/// The command sandbox mechanism as this host can actually apply it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Sandbox {
    /// `sandbox-exec` accepted the restricted profile and ran a command.
    Seatbelt,
    #[cfg(target_os = "macos")]
    SeatbeltUnavailable(&'static str),
    #[cfg(target_os = "linux")]
    Bubblewrap(String),
    #[cfg(target_os = "linux")]
    BubblewrapUnavailable(&'static str),
    Unavailable,
}

/// How the Shell holds [`Sandbox`]. Both hosts expose the same two reads, so
/// a launch or a receipt never depends on which host it is: `get` is the
/// current fact, and only the Linux explicit probe replaces it.
#[cfg(not(target_os = "linux"))]
struct SandboxState(Sandbox);

#[cfg(not(target_os = "linux"))]
impl SandboxState {
    fn new(sandbox: Sandbox) -> Self {
        Self(sandbox)
    }

    /// The start-up fact. It is the same for the life of the Shell.
    fn get(&self) -> Sandbox {
        self.0.clone()
    }
}

/// On Linux the Shell is shared behind an `Arc` by every HTTP binding, so the
/// explicit probe replaces the fact through interior mutability rather than
/// a `&mut` that no caller has.
///
/// Two independent pieces, on purpose. The `Mutex` guards the fact and is
/// held only for the instant of a read or a write. The flag is the probe
/// gate: one explicit probe in flight per Shell. A plain read never touches
/// the flag, so it cannot be delayed by a probe that is still running, and a
/// second explicit probe that finds the gate taken returns at once with the
/// fact as it stands instead of queueing behind the first.
#[cfg(target_os = "linux")]
struct SandboxState {
    fact: std::sync::Mutex<Sandbox>,
    probing: std::sync::atomic::AtomicBool,
}

#[cfg(target_os = "linux")]
impl SandboxState {
    fn new(sandbox: Sandbox) -> Self {
        Self {
            fact: std::sync::Mutex::new(sandbox),
            probing: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn get(&self) -> Sandbox {
        self.fact
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Replace the fact with what the explicit probe just measured.
    fn set(&self, sandbox: Sandbox) {
        *self
            .fact
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = sandbox;
    }

    /// Take the probe gate. `false` means a probe is already in flight and
    /// this caller must not start another.
    fn enter_probe(&self) -> bool {
        self.probing
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::Acquire,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_ok()
    }

    fn leave_probe(&self) {
        self.probing.store(false, std::sync::atomic::Ordering::Release);
    }
}

impl Sandbox {
    pub(super) fn fact(&self) -> (&'static str, &'static str) {
        match self {
            Self::Seatbelt => ("seatbelt", ""),
            #[cfg(target_os = "macos")]
            Self::SeatbeltUnavailable(reason) => ("none", reason),
            #[cfg(target_os = "linux")]
            Self::Bubblewrap(_) => ("bubblewrap", ""),
            #[cfg(target_os = "linux")]
            Self::BubblewrapUnavailable(reason) => ("none", reason),
            Self::Unavailable => (
                "none",
                "No verified Local command sandbox is available on this host",
            ),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecParams {
    root: String,
    cwd: String,
    command: String,
    timeout_ms: u64,
    max_output_bytes: usize,
    background_on_budget: bool,
    #[serde(default, deserialize_with = "files::present")]
    output_observation_key: Option<String>,
    #[serde(default, deserialize_with = "files::present")]
    note: Option<String>,
    #[serde(default)]
    env: Environment,
    policy: Policy,
}

#[derive(Default)]
pub(super) struct Environment(BTreeMap<String, String>);

impl<'de> Deserialize<'de> for Environment {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EnvironmentVisitor;
        impl<'de> Visitor<'de> for EnvironmentVisitor {
            type Value = Environment;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of distinct valid environment names to strings")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut entries: M) -> Result<Environment, M::Error> {
                let mut env = BTreeMap::new();
                let mut bytes = 0;
                while let Some((name, value)) = entries.next_entry::<String, String>()? {
                    bytes += name.len() + value.len();
                    if name.is_empty()
                        || name.contains(['=', '\0'])
                        || value.contains('\0')
                        || env.len() >= MAX_ENV_VARIABLES
                        || bytes > MAX_ENV_BYTES
                        || env.insert(name, value).is_some()
                    {
                        return Err(de::Error::custom("Invalid Local command environment"));
                    }
                }
                Ok(Environment(env))
            }
        }
        deserializer.deserialize_map(EnvironmentVisitor)
    }
}

/// Everything one launch is prepared from. `sandbox_denials` are the host's
/// protected trees (see [`run::Invocation::sandbox_denials`]): they ride
/// beside the request and are applied by the profile, never parsed from it.
pub(super) struct CommandParams<'a> {
    pub(super) root: String,
    pub(super) cwd: String,
    pub(super) command: Option<String>,
    pub(super) policy: Policy,
    pub(super) env: Environment,
    pub(super) sandbox_denials: &'a [PathBuf],
}

impl Shell {
    /// The account the device process really runs as. A setuid or setgid
    /// process is not probed: its file access is not the account's own.
    pub(super) fn account(cancelled: &dyn Fn() -> bool) -> Option<Account> {
        let uid = getuid();
        if uid != geteuid() {
            return None;
        }
        #[cfg(target_os = "macos")]
        {
            let mut lookup = Command::new("/usr/bin/dscacheutil");
            lookup.args(["-q", "user", "-a", "uid", &uid.as_raw().to_string()]);
            let lookup = capture_probe(lookup, 4096, cancelled).ok()?;
            if !lookup.status.success() || lookup.truncated {
                return None;
            }
            Account::from_lookup(&lookup.bytes)
        }
        #[cfg(target_os = "linux")]
        {
            // Read the local account database directly, bounded, through the
            // same account parser. The entry must be the single one holding
            // this uid. Accounts served only by a remote NSS provider (LDAP,
            // SSSD) are not found, so the Shell is reported unavailable rather
            // than guessed. Nothing here grants access or changes identity.
            let _ = cancelled;
            let passwd = read_passwd()?;
            account_from_passwd(&passwd, uid.as_raw())
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            let _ = cancelled;
            None
        }
    }

    /// The plain Shell exists when `/bin/sh` and the account environment can
    /// be launched at all. It does not depend on the sandbox mechanism.
    /// The production Shell: the plain launch is verified, then the sandbox
    /// mechanism is measured at start-up. This stays the default so that no
    /// binding loses its restricted runs before its callers are ready to ask
    /// for the explicit probe.
    pub(super) fn probe(cancelled: &dyn Fn() -> bool) -> Option<Self> {
        let account = Self::plain_shell(cancelled)?;
        // Measure the actual restricted launch independently of the plain Shell.
        let sandbox = Self::verify_sandbox(&account, cancelled);
        Some(Self::with_sandbox(account, sandbox))
    }

    /// Verify that `/bin/sh` and the account environment launch at all. No
    /// sandbox policy, so the mechanism is not consulted.
    fn plain_shell(cancelled: &dyn Fn() -> bool) -> Option<Account> {
        let account = Self::account(cancelled)?;
        // Plain launch: no sandbox policy, so the mechanism is not consulted.
        let plain = serde_json::from_str(r#"{"apply_sandbox":false,"outside_sandbox":false}"#)
            .ok()?;
        let params = CommandParams {
            root: "/".into(),
            cwd: "/".into(),
            command: Some("exit 0".into()),
            policy: plain,
            env: Environment::default(),
            sandbox_denials: &[],
        };
        let probe = Self::with_sandbox(account.clone(), Sandbox::Unavailable);
        let (cwd, profile, bootstrap) = probe.prepare(params, None).ok()?;
        debug_assert!(profile.is_none());
        let launch::Started {
            mut job,
            mut output,
            ..
        } = launch::start(&cwd, None, None, &bootstrap, cancelled).ok()?;
        let capture = capture(
            &mut job,
            &mut output,
            0,
            Instant::now() + PROBE_TIME,
            cancelled,
            None,
        )
        .ok()?;
        if capture.timed_out || !capture.status.success() {
            return None;
        }
        Some(account)
    }

    #[cfg(target_os = "linux")]
    fn verify_sandbox(account: &Account, cancelled: &dyn Fn() -> bool) -> Sandbox {
        linux_probe::verify(account, cancelled)
    }

    /// Independently verify that the restricted launch works on this host.
    #[cfg(target_os = "macos")]
    fn verify_sandbox(account: &Account, cancelled: &dyn Fn() -> bool) -> Sandbox {
        {
            if !Path::new(sandbox::SEATBELT).is_file() {
                return Sandbox::SeatbeltUnavailable("The Seatbelt sandbox launcher is missing or inaccessible");
            }
            let unverified = Sandbox::SeatbeltUnavailable("The Seatbelt sandbox verification failed");
            let Ok(policy) =
                serde_json::from_str(r#"{"apply_sandbox":true,"outside_sandbox":false}"#)
            else {
                return unverified;
            };
            let params = CommandParams {
                root: "/".into(),
                cwd: "/".into(),
                command: Some("exit 0".into()),
                policy,
                env: Environment::default(),
                sandbox_denials: &[],
            };
            let probe = Self::with_sandbox(account.clone(), Sandbox::Unavailable);
            let Ok((cwd, profile, bootstrap)) = probe.prepare_unchecked(params, None) else {
                return unverified;
            };
            let Some(profile) = profile.as_deref() else {
                return unverified;
            };
            let launch::Started {
                mut job,
                mut output,
                ..
            } = match launch::start(&cwd, Some(profile), None, &bootstrap, cancelled) {
                Ok(started) => started,
                Err(_) => return unverified,
            };
            let Ok(capture) = capture(
                &mut job,
                &mut output,
                0,
                Instant::now() + PROBE_TIME,
                cancelled,
                None,
            ) else {
                return unverified;
            };
            (!capture.timed_out && capture.status.success())
                .then_some(Sandbox::Seatbelt)
                .unwrap_or(unverified)
        }
    }

    /// Build a Shell whose sandbox mechanism is already known. Tests use this
    /// to state the host fact directly instead of depending on the machine
    /// they run on.
    fn with_sandbox(account: Account, sandbox: Sandbox) -> Self {
        Self {
            account,
            sandbox: SandboxState::new(sandbox),
        }
    }

    /// The sandbox mechanism this Shell was verified against, as the Ready
    /// receipt reports it: `(sandbox, sandbox_reason)`.
    pub(super) fn sandbox_fact(&self) -> (&'static str, &'static str) {
        self.sandbox.get().fact()
    }

    /// An explicit request to verify the command sandbox mechanism (Device
    /// `capabilities.params.probe_sandbox: true`, DV-09). Returns the
    /// verified `(sandbox, sandbox_reason)`, the same pair the receipts carry.
    ///
    /// Nothing calls this on its own: the only caller is the binding that
    /// received the explicit parameter, after its own admission. A plain
    /// `capabilities` read, a file operation or an MCP call never reaches it.
    ///
    /// Linux: a request may arrive long after start-up, so the executable the
    /// fact rests on is looked at again. An unchanged identity returns the
    /// measured fact; a changed one is measured again rather than trusted,
    /// and a failure becomes `none` with its reason. A Shell whose earlier
    /// measurement failed (`BubblewrapUnavailable`) is measured here. At most
    /// one probe runs per Shell at a time: a second explicit request that
    /// finds one in flight returns the fact as it stands, at once. macOS: the
    /// mechanism was measured at start-up and the restricted terminal Ready
    /// rests on that measurement, so the fact is returned as it is and
    /// nothing is re-run.
    pub(super) fn probe_sandbox(
        &self,
        cancelled: &dyn Fn() -> bool,
    ) -> (&'static str, &'static str) {
        #[cfg(target_os = "linux")]
        {
            // The gate is taken before anything slow. Not taken: a probe is
            // in flight, and this caller reports the standing fact rather
            // than wait for it.
            if !self.sandbox.enter_probe() {
                return self.sandbox_fact();
            }
            // Releases the gate on every path out of this block, including a
            // cancelled or failed measurement, so one bad probe can never
            // leave the Shell refusing to measure again.
            struct Gate<'a>(&'a SandboxState);
            impl Drop for Gate<'_> {
                fn drop(&mut self) {
                    self.0.leave_probe();
                }
            }
            let _gate = Gate(&self.sandbox);
            let current = self.sandbox.get();
            let measured = match linux_probe::revalidate(&self.account, &current, cancelled) {
                Some(sandbox) => sandbox,
                None => current,
            };
            self.sandbox.set(measured.clone());
            measured.fact()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = cancelled;
            self.sandbox_fact()
        }
    }

    pub(super) fn execute(
        &self,
        raw: &RawValue,
        processes: &Processes,
        call: Call<'_>,
        foreground: (Call<'_>, &Executions, Option<&str>),
        sandbox_denials: &[PathBuf],
        recheck_admission: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let params: ExecParams = files::parse(raw)?;
        if !(1..=MAX_TIMEOUT_MS).contains(&params.timeout_ms)
            || params.max_output_bytes > MAX_FILE_BYTES
            || !valid_note(params.note.as_deref())
            || params.output_observation_key.as_deref().is_some_and(|key| !files::valid_digest(key))
        {
            return Err(files::invalid(
                "Local command parameters are outside the contract bounds",
            ));
        }
        let (foreground_call, controls, fingerprint) = foreground;
        let execution = (fingerprint.is_some() || params.output_observation_key.is_some())
            .then(|| controls.register(foreground_call, fingerprint, params.background_on_budget, params.output_observation_key))
            .transpose()?;
        let enrollment = params
            .background_on_budget
            .then(|| processes.prepare(call, &params.root))
            .transpose()?;
        let started = self.launch_command(
            CommandParams {
                root: params.root,
                cwd: params.cwd,
                command: Some(params.command),
                policy: params.policy,
                env: params.env,
                sandbox_denials,
            },
            recheck_admission,
            cancelled,
        )?;
        let budget = Duration::from_millis(params.timeout_ms);
        if let Some(enrollment) = enrollment {
            return processes.foreground(
                enrollment,
                started,
                budget,
                params.max_output_bytes,
                execution.as_ref(),
                cancelled,
            );
        }
        let launch::Started {
            mut job,
            mut output,
            ..
        } = started;
        let capture = capture(
            &mut job,
            &mut output,
            params.max_output_bytes,
            Instant::now() + budget,
            cancelled,
            execution.as_ref().and_then(|execution| execution.output()),
        )
        .map_err(|_| launch::unknown("Local command result or cleanup is unconfirmed"))?;
        let text = String::from_utf8_lossy(&capture.bytes);
        let limit = json_output_limit(&text, params.max_output_bytes);
        Ok(json!({
            "outcome": if capture.status.success() && !capture.timed_out { "completed" } else { "failed" },
            // The same narrow exit fact the process log and the PTY read.
            // `timed_out` is a fact about the budget, not a claim that the
            // stop succeeded; the ending itself is what `shown_code` reads.
            "exit_code": capture.status.shown_code(),
            "output": &text[..limit],
            "truncated": capture.truncated || limit != text.len(),
            "timed_out": capture.timed_out,
            "backgrounded": false,
        }))
    }

    fn launch_command(
        &self,
        params: CommandParams<'_>,
        recheck_admission: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<launch::Started, Fault> {
        #[cfg(target_os = "linux")]
        if params.policy.requested()
            && let Sandbox::Bubblewrap(verified) = self.sandbox.get()
        {
            let requested = Path::new(&params.cwd);
            if !requested.is_absolute() {
                return Err(files::invalid("Local command cwd must be an absolute device path"));
            }
            let cwd = Self::canonical_directory(&files::target(&params.root, &params.cwd)?)?;
            let executable = std::env::current_exe().map_err(|_| {
                Fault::rejected("DEVICE_UNSUPPORTED", "The Device could not locate its Bubblewrap command launcher")
            })?;
            let plan = params.policy.linux_plan(&params.root, &cwd, executable, params.sandbox_denials)?;
            if plan.identity != verified {
                return Err(Fault::rejected("DEVICE_UNSUPPORTED", "The verified Bubblewrap executable changed"));
            }
            let bootstrap = self.bootstrap(&cwd, params.command, params.env, false)?;
            return launch::start_linux(&cwd, &plan, &bootstrap, recheck_admission, cancelled);
        }
        let (cwd, profile, bootstrap) = self.prepare(params, None)?;
        launch::start_admitted(&cwd, profile.as_deref(), &bootstrap, recheck_admission, cancelled)
    }

    pub(super) fn prepare(
        &self,
        params: CommandParams<'_>,
        slave: Option<&Path>,
    ) -> Result<(PathBuf, Option<String>, Bootstrap), Fault> {
        let (cwd, profile, bootstrap) = self.prepare_inner(params, slave)?;
        // The policy asks for the sandbox and this host has no verified
        // mechanism. Refuse before anything is spawned; the command is never
        // run without its sandbox (DV-09, DV-13).
        if profile.is_some() {
            let sandbox = self.sandbox.get();
            if sandbox != Sandbox::Seatbelt {
                let (_, reason) = sandbox.fact();
                // A Linux PTY may have Bubblewrap available without a verified sandboxed PTY.
                let reason = if reason.is_empty() {
                    "This command launch does not support the verified sandbox mechanism"
                } else {
                    reason
                };
                return Err(Fault::rejected("DEVICE_UNSUPPORTED", reason));
            }
        }
        Ok((cwd, profile, bootstrap))
    }

    /// Use the Seatbelt profile to measure the mechanism before it has been verified.
    #[cfg(any(target_os = "macos", test))]
    fn prepare_unchecked(
        &self,
        params: CommandParams<'_>,
        slave: Option<&Path>,
    ) -> Result<(PathBuf, Option<String>, Bootstrap), Fault> {
        self.prepare_inner(params, slave)
    }

    fn prepare_inner(
        &self,
        params: CommandParams<'_>,
        slave: Option<&Path>,
    ) -> Result<(PathBuf, Option<String>, Bootstrap), Fault> {
        if !Path::new(&params.cwd).is_absolute() {
            return Err(files::invalid(
                "Local command cwd must be an absolute device path",
            ));
        }
        let cwd = files::target(&params.root, &params.cwd)?;
        let profile = sandbox::profile(&params.root, params.policy, slave, params.sandbox_denials)?;
        let cwd = Self::canonical_directory(&cwd)?;
        let bootstrap = self.bootstrap(&cwd, params.command, params.env, slave.is_some())?;
        Ok((cwd, profile, bootstrap))
    }

    fn canonical_directory(path: &Path) -> Result<PathBuf, Fault> {
        let directory = fs::canonicalize(path).map_err(files::file_error)?;
        if !directory.is_dir() {
            return Err(Fault::rejected("NOT_A_DIRECTORY", "Local command cwd is not a directory"));
        }
        Ok(directory)
    }

    fn bootstrap(
        &self,
        cwd: &Path,
        command: Option<String>,
        environment: Environment,
        terminal: bool,
    ) -> Result<Bootstrap, Fault> {
        if command.as_ref().is_some_and(|text| {
            text.trim().is_empty() || text.contains('\0') || text.len() > MAX_COMMAND_BYTES
        }) {
            return Err(files::invalid("Invalid Local command text"));
        }
        let (program, target) = match command {
            Some(text) => (sandbox::SHELL, Target::Command(text)),
            None if terminal => {
                let login_shell = self.account.login_shell()?;
                (login_shell, Target::LoginShell(login_shell.to_owned()))
            }
            None => return Err(files::invalid("A Local command is required without a terminal")),
        };
        let mut env = self.account.environment(cwd, program);
        env.extend(environment.0.into_iter().filter(|(key, _)| key != "PWD"));
        Ok(Bootstrap { target, env })
    }
}

struct Capture {
    status: ExitFact,
    timed_out: bool,
    bytes: Vec<u8>,
    truncated: bool,
}

#[cfg(target_os = "linux")]
const PASSWD_BYTES: u64 = 1024 * 1024;

/// The local account database, read once and bounded. `open_regular_file`
/// refuses anything but a regular file, so a FIFO or device at that path
/// cannot block the probe.
#[cfg(target_os = "linux")]
fn read_passwd() -> Option<Vec<u8>> {
    let (file, _) = crate::open_regular_file(Path::new("/etc/passwd")).ok()?;
    let mut bytes = Vec::new();
    file.take(PASSWD_BYTES + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= PASSWD_BYTES).then_some(bytes)
}

/// Resolve `uid` to its single `passwd` entry and hand it to the shared
/// account parser, so both hosts validate home, name and shell identically.
/// Duplicate uids are ambiguous and yield no account.
///
/// Compiled wherever the Shell is, so the resolution rules are tested on
/// the macOS host as well; only `read_passwd` is Linux-only.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[cfg_attr(
    all(not(target_os = "linux"), not(test)),
    expect(dead_code, reason = "exercised by shell tests only")
)]
fn account_from_passwd(passwd: &[u8], uid: u32) -> Option<Account> {
    let text = std::str::from_utf8(passwd).ok()?;
    let mut entry = None;
    for line in text.lines() {
        let fields: Vec<_> = line.split(':').collect();
        if fields.len() != 7 || fields[2].parse::<u32>().ok() != Some(uid) {
            continue;
        }
        if entry.is_some() {
            return None;
        }
        entry = Some(fields);
    }
    let fields = entry?;
    let name = fields[0];
    if name.is_empty() || name.contains(['\0', '\n', '\r']) {
        return None;
    }
    // Same record shape as the macOS directory lookup. Fields that contain a
    // newline cannot be represented, so the entry is refused, not repaired.
    let shell = fields[6];
    if shell.contains(['\0', '\n', '\r']) || fields[5].contains(['\0', '\n', '\r']) {
        return None;
    }
    let lookup = format!("name: {name}\ndir: {}\nshell: {shell}\n", fields[5]);
    Account::from_lookup(lookup.as_bytes())
}

#[cfg(target_os = "macos")]
fn capture_probe(
    mut command: Command,
    limit: usize,
    cancelled: &dyn Fn() -> bool,
) -> io::Result<Capture> {
    command
        .env_clear()
        .current_dir("/")
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = job::spawn_locked(&mut command)?;
    let output = child.stdout.take();
    let mut job = Job::new(child, true);
    let mut output = output.ok_or(io::ErrorKind::BrokenPipe)?;
    job::nonblocking(&output)?;
    capture(
        &mut job,
        &mut output,
        limit,
        Instant::now() + PROBE_TIME,
        cancelled,
        None,
    )
}

fn capture(
    job: &mut Job,
    output: &mut (impl Read + AsFd),
    limit: usize,
    deadline: Instant,
    cancelled: &dyn Fn() -> bool,
    observation: Option<&ForegroundOutput>,
) -> io::Result<Capture> {
    let mut bytes = Vec::new();
    let mut truncated = false;
    let mut append = |chunk: &[u8]| {
        if let Some(observation) = observation {
            observation.append(chunk)?;
        }
        let keep = chunk.len().min(limit - bytes.len());
        bytes.extend_from_slice(&chunk[..keep]);
        truncated |= keep < chunk.len();
        Ok::<_, io::Error>(())
    };
    let mut chunk = [0; CAPTURE_BUFFER_BYTES];
    let mut eof = false;
    let (status, timed_out) = loop {
        if cancelled() {
            job.stop()?;
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        if job.exited()? {
            // The foreground job completed. Keep descendants it deliberately
            // left behind and drain only the bytes already available.
            let status = job.reap()?;
            if drain_final(output, &mut append)? { truncated = true; }
            break (status, false);
        }
        if Instant::now() >= deadline {
            let status = job.stop()?;
            if drain_final(output, &mut append)? { truncated = true; }
            break (status, true);
        }
        if eof {
            job::pause(deadline)?;
            continue;
        }
        match output.read(&mut chunk) {
            Ok(0) => eof = true,
            Ok(count) => append(&chunk[..count])?,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                job::wait_io(output, PollFlags::IN, deadline)?
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    };
    Ok(Capture {
        status,
        timed_out,
        bytes,
        truncated,
    })
}

fn drain_final(
    output: &mut impl Read,
    append: &mut impl FnMut(&[u8]) -> io::Result<()>,
) -> io::Result<bool> {
    let mut chunk = [0; CAPTURE_BUFFER_BYTES];
    // A deliberately detached service may still inherit stdout. Bound the
    // drain even when that service continuously supplies more bytes.
    for _ in 0..256 {
        match output.read(&mut chunk) {
            Ok(0) => return Ok(false),
            Ok(count) => append(&chunk[..count])?,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

fn valid_note(note: Option<&str>) -> bool {
    note.is_none_or(|note| note.chars().nth(1024).is_none())
}

pub(super) fn json_output_limit(value: &str, max_raw: usize) -> usize {
    let mut encoded = 0;
    let max_wire = MAX_FRAME_BYTES - 4096;
    for (index, character) in value.char_indices() {
        encoded += match character {
            '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' | '"' | '\\' => 2,
            '\0'..='\u{1f}' => 6,
            _ => character.len_utf8(),
        };
        if encoded > max_wire || index + character.len_utf8() > max_raw {
            return index;
        }
    }
    value.len()
}
