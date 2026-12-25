//! The first internal consumer of [`super::unit_facts`]: ONE read-only
//! `systemctl show` of a managed unit, over the account's verified user
//! bus, returning what the manager said as bounded facts.
//!
//! This is the Rust form of the `system(['show', …], true)` call inside the
//! released `exactUnit` (`ssh-device-persistent-runtime.ts`), and nothing
//! more. It adds **no** start, stop, reload, enable or disable: `show` is the
//! one verb here, and the only thing that leaves this process is a fixed
//! argument vector naming a unit this installation generated.
//!
//! # What this module does and does not establish
//!
//! It establishes **what the manager says** about one managed unit:
//!
//! * the reply text itself, kept whole so a transaction can run
//!   [`super::unit_facts`] over it with the placement it will supply;
//! * the two paths the manager reports (`FragmentPath`, `WorkingDirectory`)
//!   as bounded, opaque path facts;
//! * the four facts that depend on the reply ALONE — `active`, `failed`,
//!   `transitioning`, `external_stops` — decoded by the released rules;
//! * whether the tool exited zero, kept beside the reply.
//!
//! It does **not** establish that the unit is the installation's, that its
//! file matches the source, that its fragment or working directory is where
//! the placement says, or anything about enablement. Those are file facts:
//! the released `exactUnit` reads them from disk through `matchesManagedPath`
//! and the enablement checks, and a transaction must supply them as a
//! `Placement` to [`super::unit_facts`]. This module therefore never returns
//! a `Facts` with `loaded: true`, and never claims to have verified — or even
//! to have seen — the whole installation.
//!
//! # How the tool is run
//!
//! Through the one bounded runner the SSH listener's registry already uses
//! (`crate::http::ssh_systemd_registry`): a fixed `PATH`, `env_clear`, the
//! account's own runtime directory and bus address fixed for its UID, at
//! most [`MAX_SHOW_BYTES`] of reply, a hard deadline ([`SHOW_LIMIT`]), and
//! the tool stopped when it exceeds either. Nothing in this module spawns,
//! polls or waits a process; it hands the runner a program name and a fixed
//! argument vector.
//!
//! # A non-zero exit is a fact, kept beside the reply
//!
//! The released `system()` is called with `inspect = true` for `show`: a
//! non-zero exit does not fail the call, the reply text is still read, and
//! `exactUnit` learns `LoadState=not-found` from it. So this module reads
//! the reply whatever the exit was and reports the exit beside it
//! ([`Shown::exited_zero`]). What a non-zero exit MEANS is not decided here
//! and is not guessed: this host has no systemd to ask, so the only "missing"
//! state this module names is the one the released program acts on —
//! `LoadState=not-found` with no `FragmentPath` — and it reports that as
//! [`Shown::load_state`] for the transaction to map. Everything else is
//! reported as what it is, never as "actionable".
//!
//! # No caller-controlled text reaches argv
//!
//! The unit name is the only variable, and it must be a name this
//! installation generated — the registry's `managed_unit` rule — AND match
//! the `Role` asked for. The property list is the released sixteen, joined
//! here. There is no free-text argument, so there is no command injection
//! surface and no way to ask about a unit outside the installation.
//!
//! # The transaction is its caller
//!
//! No `dispatch` of its own: `transaction::switch` and
//! `systemd_facts::placement::verify` supply the placement and the
//! enablement facts described above, through [`Runner`] and [`show`].

use std::{ffi::OsString, path::PathBuf};

use super::{Role, STATE_PROPERTIES, STOP_PROPERTIES, external};
#[cfg(test)]
use super::{ENABLEMENT, MISMATCH};
use crate::http::ssh_systemd_registry;

/// The tool the released program runs for `show`. Found in the runner's
/// fixed `PATH` and nowhere else.
pub(crate) const SYSTEMCTL: &str = "systemctl";
/// The released `system()` bound on a reply, and the registry's own.
pub(crate) const MAX_SHOW_BYTES: u64 = 64 * 1024;
/// The registry's bound on a path it will hold.
pub(crate) const MAX_PATH_BYTES: usize = 4096;
/// How long one `show` may take: the registry's long-tool limit, fixed.
pub const SHOW_LIMIT: std::time::Duration = std::time::Duration::from_secs(8);
/// 43: the manager did not answer. The released `fail(43)` of
/// `loadedWants`, when `systemctl` exits non-zero for a target's `Wants`.
#[cfg(test)]
pub(crate) const MANAGER: u8 = 43;

/// Every way one `show` cannot establish the facts. No variant carries data
/// about the unit: a caller learns why nothing is known, never what was
/// found instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotShown {
    /// The name is not one this installation generated, or is not the unit
    /// the `Role` asks for. Nothing was run.
    NotManaged,
    /// The tool is not installed in the fixed path.
    ToolMissing,
    /// It did not finish in time or wrote more than a reply may hold, so it
    /// was stopped and its partial reply discarded. The unit may be
    /// perfectly healthy; nothing is known.
    ToolFailed,
    /// The reply could not be decoded (not UTF-8, or a path that breaks a
    /// bound).
    Unusable,
}

/// What one `show` established about a managed unit: the manager's reply,
/// kept whole, with its paths bounded and the reply-only facts decoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Shown {
    /// The reply text exactly as the tool wrote it. A transaction runs
    /// [`super::unit_facts`] over this with the `Placement` it supplies.
    pub(crate) reply: Vec<u8>,
    /// `FragmentPath` as the manager reported it: an absolute path, at most
    /// [`MAX_PATH_BYTES`], no NUL. `None` when the manager reported none.
    /// Whether it IS the installation's unit file is for the transaction to
    /// decide (`FileFacts::fragment_is_managed`).
    pub(crate) fragment_path: Option<PathBuf>,
    /// `WorkingDirectory` under the same bounds. `None` for a unit that has
    /// none (the timer). Whether it IS the placement's state directory is
    /// for the transaction to decide (`FileFacts::working_directory_is_state`).
    pub(crate) working_directory: Option<PathBuf>,
    /// `LoadState`, as the manager's word: `loaded`, `not-found`, `masked`,
    /// `error`, `bad-setting`, `invalid` or `None` when absent.
    pub(crate) load_state: Option<String>,
    /// Whether `systemctl` exited 0. Kept beside the reply so a caller that
    /// acts on the facts knows the tool did not answer cleanly.
    pub(crate) exited_zero: bool,
    // ---- The four facts that depend on the reply alone -------------------
    pub(crate) active: bool,
    pub(crate) failed: bool,
    /// `activating`, `deactivating` or `reloading`.
    pub(crate) transitioning: bool,
    /// Some unit a stop would reach is not one this installation manages.
    /// The one fact about the installation's neighbours the manager alone
    /// can give — and the reason `show` must never be read as "safe to stop".
    pub(crate) external_stops: bool,
}

/// The outcome of the tool: its exit status and whatever it wrote, kept
/// apart so a non-zero exit never hides a readable reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Exited {
    /// Whether the tool exited 0. `false` is a fact the caller keeps, not a
    /// reason to discard the reply: see the module comment.
    pub(crate) success: bool,
    pub(crate) reply: Vec<u8>,
}

/// The runner one `show` goes through. The production implementation is the
/// registry's; a test supplies its own so no test runs `systemctl`.
///
/// The trait is the whole of this module's dependence on processes: a program
/// name, a fixed argument vector, a byte bound and an environment in; the
/// exit status and the reply out. It is visible only inside `systemd_facts`.
pub(crate) trait Runner {
    /// Run one tool under the fixed environment and stop it at `limit_time`
    /// or `limit` bytes. `Err` is only "could not answer" (missing, stopped,
    /// over the bound); a non-zero exit is `Ok` with `success: false`.
    fn run(
        &self,
        program: &str,
        arguments: &[&str],
        limit: u64,
        environment: &[(OsString, OsString)],
        limit_time: std::time::Duration,
    ) -> Result<Exited, NotShown>;
}

/// The registry's runner behind [`Runner`]: the one bounded subprocess path
/// in this crate's HTTP binding, with its fixed `PATH`, `env_clear`, byte
/// bound, deadline and stop. Visible only inside `systemd_facts`.
pub(crate) struct Registry;

impl Runner for Registry {
    fn run(
        &self,
        program: &str,
        arguments: &[&str],
        limit: u64,
        environment: &[(OsString, OsString)],
        limit_time: std::time::Duration,
    ) -> Result<Exited, NotShown> {
        ssh_systemd_registry::run_tool_status(program, arguments, limit, environment, limit_time)
            .map(|(success, reply)| Exited { success, reply })
            .map_err(|error| match error {
                ssh_systemd_registry::ToolError::Missing => NotShown::ToolMissing,
                ssh_systemd_registry::ToolError::Failed => NotShown::ToolFailed,
            })
    }
}

/// The argument vector of one `show`: the released sixteen properties, the
/// unit name, and nothing else. Returned separately so a test can pin it.
pub(crate) fn arguments(name: &str) -> Vec<String> {
    let mut properties = STATE_PROPERTIES.to_vec();
    properties.extend(STOP_PROPERTIES);
    vec![
        "--user".to_owned(),
        "show".to_owned(),
        format!("--property={}", properties.join(",")),
        "--".to_owned(),
        name.to_owned(),
    ]
}

/// Whether `name` is a unit this installation generated AND the one `role`
/// asks for. The name is the only variable in the argument vector, so this
/// is the whole of the input validation.
pub(crate) fn accepts(name: &str, role: Role) -> bool {
    let suffix = match role {
        Role::Service => ".service",
        Role::Renew => "-tls.service",
        Role::Timer => "-tls.timer",
    };
    ssh_systemd_registry::managed_unit(name.as_bytes())
        && name.strip_suffix(suffix).is_some_and(|stem| {
            stem.strip_prefix("anywhere-device-")
                .is_some_and(|hex| hex.len() == 64)
        })
}

/// The two targets a managed unit is enabled under: the released
/// `runtimeTarget(placement, name)`, as a closed set. The service is wanted
/// by `default.target`, the timer by `timers.target`; the renew service is
/// wanted by neither (it is `static`), so it has no `Target` at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    Default,
    Timers,
}

impl Target {
    /// The unit name the manager is asked about, exactly as the released
    /// program spells it in `loadedWants`.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Default => "default.target",
            Self::Timers => "timers.target",
        }
    }

    /// The directory under the unit directory that holds the enablement
    /// links of this target: `<target>.wants`.
    pub(crate) fn wants_directory(self) -> &'static str {
        match self {
            Self::Default => "default.target.wants",
            Self::Timers => "timers.target.wants",
        }
    }

    /// The target a managed unit is enabled under. `None` for the renew
    /// service, which the released `runtimeTarget` answers with `''` — the
    /// same closed mapping, so no caller can name any other target.
    pub(crate) fn of(name: &str, service: &str, timer: &str) -> Option<Self> {
        match name {
            _ if name == service => Some(Self::Default),
            _ if name == timer => Some(Self::Timers),
            _ => None,
        }
    }
}

/// The argument vector of the released `loadedWants`: the manager's `Wants`
/// for one target, as bare values, and nothing else. Returned separately so
/// a test can pin it, and built from a closed set so no caller-controlled
/// text reaches argv.
pub(crate) fn wants_arguments(target: Target) -> Vec<String> {
    vec![
        "--user".to_owned(),
        "show".to_owned(),
        "--property=Wants".to_owned(),
        "--value".to_owned(),
        "--".to_owned(),
        target.name().to_owned(),
    ]
}

/// The released `loadedWants(target, name)`: whether the manager's LOADED
/// `Wants` for `target` contains `name`.
///
/// This is the second read-only question the enablement step asks, and it
/// differs from [`show`] in what it does with the answer: the released
/// program runs `system(['show', …], true)` — a non-zero exit does not
/// fail the call — and THEN requires `result.ok`, failing 43 when the
/// manager did not answer. So here a non-zero exit is not a fact kept
/// beside the reply; it is [`NotAsked::Manager`], because the released
/// rule has no use for a `Wants` value the manager did not stand behind.
///
/// The reply is split on whitespace and `name` is looked for whole — the
/// released rule, safe because a generated unit name contains no quoting or
/// whitespace. `name` must be a generated managed unit (`managed_unit`),
/// which is the only validation the argument needs: it never reaches argv.
/// The target is of the closed [`Target`] set, so argv is fixed.
pub(crate) fn wants(
    runner: &impl Runner,
    uid: u32,
    target: Target,
    name: &str,
) -> Result<bool, NotAsked> {
    if !ssh_systemd_registry::managed_unit(name.as_bytes()) {
        return Err(NotAsked::NotManaged);
    }
    let arguments = wants_arguments(target);
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let environment = ssh_systemd_registry::bus_env(uid);
    let exited = runner
        .run(
            SYSTEMCTL,
            &arguments,
            MAX_SHOW_BYTES,
            &environment,
            SHOW_LIMIT,
        )
        .map_err(|error| match error {
            NotShown::NotManaged => NotAsked::NotManaged,
            NotShown::ToolMissing => NotAsked::ToolMissing,
            NotShown::ToolFailed => NotAsked::ToolFailed,
            NotShown::Unusable => NotAsked::Unusable,
        })?;
    if !exited.success {
        return Err(NotAsked::Manager);
    }
    let text = std::str::from_utf8(&exited.reply).map_err(|_| NotAsked::Unusable)?;
    Ok(text.split_whitespace().any(|unit| unit == name))
}

/// Every way [`wants`] cannot answer. The manager's `Wants` is a question
/// the enablement rule asks AFTER the unit itself has been established, so
/// its refusals are kept apart from [`NotShown`]: a caller never mistakes
/// "the manager did not answer about the target" for "the unit is not the
/// managed one". No variant carries data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotAsked {
    /// `name` is not one this installation generated. Nothing was run.
    NotManaged,
    /// The tool is not installed in the fixed path.
    ToolMissing,
    /// It did not finish in time or wrote more than a reply may hold.
    ToolFailed,
    /// The reply could not be decoded.
    Unusable,
    /// The manager did not answer the question: `systemctl` exited non-zero.
    /// The released `fail(43)`.
    Manager,
}

impl NotAsked {
    /// The released status a caller already maps. `43` for the two ways the
    /// manager did not answer ([`Self::Manager`], and a tool that could not
    /// run at all); the enablement status for a reply that is not text, as
    /// [`NotShown`] reports it, so a caller that only branches on 46 never
    /// mistakes it for a unit verdict.
    #[cfg(test)]
    pub(crate) fn status(self) -> u8 {
        match self {
            Self::Manager | Self::ToolMissing | Self::ToolFailed => MANAGER,
            Self::NotManaged => MISMATCH,
            Self::Unusable => ENABLEMENT,
        }
    }
}

/// The one `show`. `runner` is the registry's in production and a test's
/// double in tests; `uid` fixes the bus environment; `name` must be a
/// generated managed unit matching `role`. `managed` is `serviceOrder`, for
/// the external-stop rule.
pub(crate) fn show(
    runner: &impl Runner,
    uid: u32,
    name: &str,
    role: Role,
    managed: &[&str],
) -> Result<Shown, NotShown> {
    if !accepts(name, role) {
        return Err(NotShown::NotManaged);
    }
    let arguments = arguments(name);
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let environment = ssh_systemd_registry::bus_env(uid);
    let exited = runner.run(
        SYSTEMCTL,
        &arguments,
        MAX_SHOW_BYTES,
        &environment,
        SHOW_LIMIT,
    )?;
    let text = std::str::from_utf8(&exited.reply).map_err(|_| NotShown::Unusable)?;
    // Everything that borrows from the reply is reduced to owned values
    // first, so the reply itself can then move into the result whole.
    let (fragment_path, working_directory) = paths(text)?;
    let load_state = property(text, "LoadState").map(str::to_owned);
    let active_state = match property(text, "ActiveState") {
        Some("active") => (true, false, false),
        Some("failed") => (false, true, false),
        Some("activating" | "deactivating" | "reloading") => (false, false, true),
        _ => (false, false, false),
    };
    let external_stops = STOP_PROPERTIES
        .iter()
        .any(|key| property(text, key).is_some_and(|value| external(value, managed)));
    let Exited { success, reply } = exited;
    Ok(Shown {
        reply,
        fragment_path,
        working_directory,
        load_state,
        exited_zero: success,
        active: active_state.0,
        failed: active_state.1,
        transitioning: active_state.2,
        external_stops,
    })
}

/// The value of `key` in a `KEY=VALUE` reply, with the released rule for a
/// line that carries no `=` (it is the pair `['', '']` and names nothing) and
/// for a duplicate key (the last one wins). `None` when the key is absent.
fn property<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    text.split('\n')
        .filter_map(|line| line.split_once('='))
        .fold(None, |last, (k, v)| (k == key).then_some(v).or(last))
}

/// A path the manager reported, held to the bounds a path fact may have:
/// absolute, at most [`MAX_PATH_BYTES`] bytes, no NUL. `None` for an empty
/// report (a unit with no fragment or no working directory); a report that
/// breaks a bound is refused, not truncated.
fn bounded_path(reported: &str) -> Result<Option<PathBuf>, NotShown> {
    if reported.is_empty() {
        return Ok(None);
    }
    let path = PathBuf::from(reported);
    if !path.is_absolute()
        || reported.len() > MAX_PATH_BYTES
        || reported.bytes().any(|byte| byte == 0)
    {
        return Err(NotShown::Unusable);
    }
    Ok(Some(path))
}

/// Decode the manager's path facts. `systemctl show` may prefix a working
/// directory with `!`, including the default user home. Validate the path
/// but do not treat a marked directory as an explicit installation anchor.
fn paths(text: &str) -> Result<(Option<PathBuf>, Option<PathBuf>), NotShown> {
    let fragment = bounded_path(property(text, "FragmentPath").unwrap_or(""))?;
    let reported = property(text, "WorkingDirectory").unwrap_or("");
    let working_directory = if let Some(path) = reported.strip_prefix('!') {
        bounded_path(path)?.ok_or(NotShown::Unusable)?;
        None
    } else {
        bounded_path(reported)?
    };
    Ok((fragment, working_directory))
}

#[cfg(test)]
mod tests;
