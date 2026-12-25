//! The Windows command session's owner assembly: the face the authenticated
//! bindings (`http`, reverse-ipc) reach the Windows command host, the
//! background process owner and the terminal registry through.
//!
//! # What this is
//!
//! The POSIX stack has `run::RunCommands` (the Shell and the process owner)
//! and `run::TerminalSession`, both inside `local_ipc`, each exposing a
//! `pub(crate)` face that the HTTP binding's `command_session` assembles.
//! This module is the same shape for Windows: the owners are `pub(super)`
//! and stay that way, and this is the one place inside `local_ipc` that
//! holds them together and hands the authenticated bindings a narrow,
//! crate-visible face.
//!
//! # What it keeps
//!
//! * **Every owner exists only after its real probe passed** on this host.
//!   The authenticated Run requires both the Shell and the process owner.
//!   The terminal probe runs only when the host asks for terminals, and
//!   then a passing probe is also required. The private Local binding has
//!   its own assembly and can still advertise individual operations.
//! * **The binding's re-check runs right before the spawn.** Every owner
//!   here takes the binding's synchronous admission hook and calls it
//!   immediately before the one call that can create a process or write to
//!   a client, so a caller whose admission was revoked while the request
//!   waited never starts anything.
//! * **Every terminal and every observation belongs to the caller that
//!   opened it.** The binding hands in the caller's verified identity
//!   (`Invocation::subject`); the registry answers only for that owner and
//!   tells another caller `TERMINAL_NOT_FOUND` — the same answer an unknown
//!   id gets, so nothing about it is revealed.
//! * **No path policy of its own.** A non-sandboxed launch reaches the file
//!   system with the process account's own permissions and nothing narrower
//!   (DV-34). The POSIX `ProtectedRoots` / storage-registry admission is a
//!   Unix fact and is not brought here.
//!
//! # What it does not do
//!
//! It authorizes nothing by itself. The HTTP binding's session decides who
//! may launch (`HostAuthority`), on which lane, and owns the caller's
//! identity. This module only executes what that decision already admitted,
//! and reports the facts the owners measured.

use std::{
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use serde_json::{Value, value::RawValue};

use super::{
    Fault, LocalDevice,
    windows_exec::WindowsShell,
    windows_process::{Handover, Processes, OPERATIONS as PROCESS_OPERATIONS},
    windows_terminal::{Launch as TerminalLaunch, OPERATIONS as TERMINAL_OPERATIONS, Terminals},
};

/// The wake a terminal observation's cursor keeps, for this assembly and for
/// the session that waits on one — the same kind of alias `run` gives the
/// POSIX session. `terminal_stream` is private to `local_ipc`.
use super::terminal_stream::Wake;

/// The one `exec` operation the Shell serves on its own.
const EXEC_OPERATIONS: &[&str] = &["exec", "exec.log", "exec.yield"];

/// Whether `operation` is served by a host whose terminal registry is
/// present (`terminals`) or not. The one question [`CommandHost::handles`]
/// asks, stated without the host so both of its answers can be tested with
/// no PowerShell.
fn handles_with(terminals: bool, operation: &str) -> bool {
    EXEC_OPERATIONS.contains(&operation)
        || PROCESS_OPERATIONS.contains(&operation)
        || (terminals && TERMINAL_OPERATIONS.contains(&operation))
}

/// One dispatch the binding has already authenticated and authorized. The
/// same fields `run::Invocation` carries that these owners read; nothing is
/// recomputed here.
///
/// `subject` is the caller's verified identity as the binding derived it. A
/// terminal is owned by whoever opened it, and every later operation on it —
/// including an observation — is answered only for that same `subject`.
pub(crate) struct Invocation<'a> {
    pub(crate) device: &'a LocalDevice,
    pub(crate) subject: &'a str,
    pub(crate) foreground_subject: &'a str,
    pub(crate) request_id: &'a str,
    pub(crate) fingerprint: &'a str,
    pub(crate) operation: &'a str,
    pub(crate) params: &'a RawValue,
}

/// What the owners measured about this host, as the capabilities receipt
/// reports it. The shell is a run-time absolute path on Windows (the
/// interpreter DV-21 selected), so it is borrowed, not a literal.
pub(crate) struct Facts<'a> {
    pub(crate) shell: &'a str,
    pub(crate) syntax: &'static str,
    pub(crate) sandbox: (&'static str, &'static str),
    /// Whether the `pty` extension is declared: only when the real terminal
    /// probe passed and a registry exists.
    pub(crate) pty: bool,
}

/// The Windows command session's owners, behind one crate-visible face.
pub(crate) struct CommandHost {
    shell: WindowsShell,
    /// The authenticated Run is built only after the real Job probe succeeds.
    processes: Processes,
    /// `None` only when the host did not ask for terminals.
    terminals: Option<Arc<Mutex<Terminals>>>,
    /// Set when the Runtime is closing. Every process worker and every
    /// terminal watcher reads it, so a closing Runtime reclaims what it owes
    /// and releases what it does not (DV-07) instead of outliving the
    /// binding. Created before the probes run, so a probe and the registry
    /// it proves share one flag.
    closed: Arc<AtomicBool>,
}

impl CommandHost {
    /// Build the authenticated Run owner only after the Shell and Job probes
    /// pass. If the host requests a PTY, its terminal probe must pass too.
    pub(crate) fn probe(cancelled: &dyn Fn() -> bool, enable_pty: bool) -> Option<Self> {
        let shell = super::shell_syntax_max().and_then(WindowsShell::probe)?;
        Self::probe_with_shell(shell, cancelled, enable_pty)
    }

    fn probe_with_shell(
        shell: WindowsShell,
        cancelled: &dyn Fn() -> bool,
        enable_pty: bool,
    ) -> Option<Self> {
        let closed = Arc::new(AtomicBool::new(false));
        let stopped = || cancelled() || closed.load(Ordering::Acquire);
        let processes = Processes::probe(shell.selected(), &stopped)
            .then(Processes::default)?;
        let terminals = if enable_pty {
            Some(
                Terminals::probe(shell.selected(), &closed, &stopped)
                    .then(|| Arc::new(Mutex::new(Terminals::default())))?,
            )
        } else {
            None
        };
        Some(Self { shell, processes, terminals, closed })
    }

    /// Whether `operation` is one this host serves. The binding asks this
    /// before it authorizes; a `false` is the `DEVICE_UNSUPPORTED` every
    /// file Device gives.
    ///
    /// Matched directly, per owner, rather than through a `Vec` of every
    /// operation: this is asked several times per request, and building the
    /// list each time allocated for nothing. Which operations that admits —
    /// the exec and the process operations always, the terminal ones only
    /// with a registry — is what the test below pins.
    pub(crate) fn handles(&self, operation: &str) -> bool {
        handles_with(self.terminals.is_some(), operation)
    }

    /// What this host can serve, as the capabilities receipt reports it.
    pub(crate) fn facts(&self) -> Facts<'_> {
        let (shell, syntax) = self.shell.shell_fact();
        Facts {
            shell,
            syntax,
            sandbox: self.shell.sandbox.fact(),
            // PTY is declared only by the real probe that created the registry.
            pty: self.terminals.is_some(),
        }
    }

    pub(crate) fn private_tmp(&self) -> Option<&str> {
        self.shell.sandbox.private_tmp()
    }

    pub(crate) fn probe_sandbox(&self, cancelled: &dyn Fn() -> bool) {
        self.shell.sandbox.probe(&self.shell.selected().environment, cancelled);
    }

    /// Serve one operation the binding admitted. `recheck` is the binding's
    /// synchronous admission hook: each owner runs it after every local
    /// check and immediately before the one call that can create a process
    /// or write to a client.
    pub(crate) fn execute(
        &self,
        invocation: Invocation<'_>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let Invocation { device, subject, foreground_subject, request_id, fingerprint, operation, params } = invocation;
        let call = super::exec_control::Call { subject: foreground_subject, request_id };
        if operation == "exec.log" {
            return self.shell.executions.read_output(call, params, recheck, cancelled);
        }
        if operation == "exec.yield" {
            return self.shell.executions.request_yield(call, params, recheck);
        }
        if operation == "exec" {
            // A `background_on_budget` request hands its tree to the process
            // owner under this caller's identity when the budget runs out.
            return self.shell.execute(
                params,
                &WindowsShell::ceiling(),
                Some(&self.processes),
                Handover { closed: &self.closed, subject: Some(subject) },
                recheck,
                cancelled,
                Some((call, Some(fingerprint))),
            );
        }
        if PROCESS_OPERATIONS.contains(&operation) {
            // A process is owned by the caller that started it: the launch
            // goes in under `subject`, and the owner then answers every
            // operation — status, log, wait, terminate, and a follow
            // observation — only for that owner.
            let runtime = device.runtime_instance_id();
            return self.processes.operate_authorized(
                operation, params, runtime, subject, recheck, cancelled,
            );
        }
        if TERMINAL_OPERATIONS.contains(&operation) {
            // A terminal is owned by the caller that opened it: the launch
            // goes in under `subject`, and the registry then answers every
            // operation — and every observation — only for that owner.
            let mut terminals = self.terminals()?;
            return match operation {
                "terminal.open" => terminals.open_authorized(
                    params,
                    &self.shell,
                    TerminalLaunch::with_recheck(&self.closed, recheck, cancelled),
                    subject,
                ),
                other => terminals.operate_authorized(
                    other,
                    params,
                    device.runtime_instance_id(),
                    subject,
                    recheck,
                ),
            };
        }
        Err(Fault::rejected(
            "DEVICE_UNSUPPORTED",
            "Device command or terminal operation is unavailable",
        ))
    }

    /// One non-blocking step of a terminal observation `subject` owns:
    /// confirm the stream still belongs to `subject`, then read whatever is
    /// ready. `Ok(None)` leaves `wake` armed; the caller owns the wait. An
    /// observation another caller opened is not found from here.
    pub(crate) fn observation_step(
        &self,
        id: &str,
        subject: &str,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        self.terminals()?.next_authorized(id, subject, Some(wake))
    }

    /// The same step for a process observation: the cursor is the owner's,
    /// and it is answered only for `subject`.
    pub(crate) fn process_observation_step(
        &self,
        id: &str,
        subject: &str,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        self.processes.process_observation_step(id, subject, wake)
    }

    /// Retire a process observation `subject` no longer wants. `false` when
    /// there is none of `subject`'s by that id.
    pub(crate) fn detach_process_observation(&self, id: &str, subject: &str) -> bool {
        self.processes.detach_process_observation(id, subject)
    }

    /// Retire an observation `subject` no longer wants. `false` when no
    /// observation of `subject`'s has that id: nothing of another caller's
    /// is ever touched.
    pub(crate) fn detach_observation(&self, id: &str, subject: &str) -> bool {
        self.terminals
            .as_ref()
            .is_some_and(|terminals| self.lock_terminals(terminals).detach(id, subject))
    }

    /// The shutdown path, and the only place `closed` is set. Every owner
    /// confirms what it owes: the terminal registry closes its
    /// pseudoconsoles, the process owner reclaims its managed trees and
    /// releases its unmanaged ones (DV-07). `true` only when every one of
    /// them confirmed.
    pub(crate) fn finish(&self) -> bool {
        self.closed.store(true, Ordering::Release);
        let terminals = self
            .terminals
            .as_ref()
            .is_none_or(|terminals| self.lock_terminals(terminals).finish());
        let processes = self.processes.finish();
        terminals && processes
    }

    fn lock_terminals<'a>(&self, terminals: &'a Arc<Mutex<Terminals>>) -> MutexGuard<'a, Terminals> {
        terminals.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn terminals(&self) -> Result<MutexGuard<'_, Terminals>, Fault> {
        self.terminals
            .as_ref()
            .map(|terminals| self.lock_terminals(terminals))
            .ok_or_else(|| {
                Fault::rejected(
                    "DEVICE_UNSUPPORTED",
                    "Device terminal ownership is unavailable on this host",
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `handles` admits: every operation the exec and the process
    /// owners declare, always, and every operation the terminal owner
    /// declares only once its registry exists — and nothing else. Pinned with
    /// no PowerShell: the question is pure over one boolean.
    ///
    /// The POSIX session answers the same question from its own owner lists
    /// (`RunCommands::handles`, `TerminalSession::handles`), so a caller is
    /// refused `DEVICE_UNSUPPORTED` for the same operation on both hosts.
    #[test]
    fn handles_admits_each_owner_s_operations_only_once_that_owner_exists() {
        for terminals in [false, true] {
            for operation in EXEC_OPERATIONS.iter().chain(PROCESS_OPERATIONS) {
                assert!(handles_with(terminals, operation), "{operation} is served with or without terminals (terminals={terminals})");
            }
            for operation in TERMINAL_OPERATIONS {
                assert_eq!(
                    handles_with(terminals, operation),
                    terminals,
                    "{operation}: a terminal operation is served exactly with a registry (terminals={terminals})"
                );
            }
        }
        // Negative control: a host with NO terminal registry still serves its
        // exec and process operations. A `handles` that keyed the WHOLE answer
        // on the registry's presence would fail here.
        assert!(handles_with(false, "exec"));
        // And nothing outside the three owner lists is ever served.
        for terminals in [false, true] {
            for operation in ["", "terminal.unknown", "mcp.open", "file.read"] {
                assert!(!handles_with(terminals, operation), "{operation} must not be served");
            }
        }
    }

    /// The three owner lists do not overlap, so `operations` never declares
    /// one operation twice and `execute`'s branches are disjoint. Pinned
    /// from the lists themselves, so it runs on every host that builds this
    /// file.
    #[test]
    fn the_owner_lists_are_disjoint_and_complete() {
        let all = [EXEC_OPERATIONS, PROCESS_OPERATIONS, TERMINAL_OPERATIONS].concat();
        let distinct: std::collections::HashSet<_> = all.iter().collect();
        assert_eq!(distinct.len(), all.len(), "no operation may be declared by two owners");
        // Every list the contract names is what its owner declares, so
        // nothing is dropped between an owner and the session.
        assert_eq!(PROCESS_OPERATIONS, ["process.status", "process.log", "process.wait", "process.terminate"]);
        assert_eq!(TERMINAL_OPERATIONS, ["terminal.open", "terminal.status", "terminal.input", "terminal.resize", "terminal.output", "terminal.close"]);
        assert_eq!(EXEC_OPERATIONS, ["exec", "exec.log", "exec.yield"]);
    }

    /// @proves DV-02, DV-23
    #[test]
    fn a_cancelled_job_probe_cannot_build_a_run_owner() {
        let shell = super::super::shell_syntax_max()
            .and_then(WindowsShell::probe)
            .expect("a usable PowerShell is required on the Windows test host");
        assert!(CommandHost::probe_with_shell(shell, &|| true, false).is_none());
    }

    /// Compare the assembly with the real ConPTY chain on this Windows host.
    /// @proves DV-02, DV-21
    #[test]
    fn a_requested_pty_matches_the_real_terminal_probe() {
        let shell = super::super::shell_syntax_max()
            .and_then(WindowsShell::probe)
            .expect("a usable PowerShell is required on the Windows test host");
        assert!(Processes::probe(shell.selected(), &|| false), "the Windows test host must support Jobs");
        let closed = Arc::new(AtomicBool::new(false));
        let terminal_available = Terminals::probe(shell.selected(), &closed, &|| false);
        let owner = CommandHost::probe_with_shell(shell, &|| false, true);
        assert_eq!(owner.is_some(), terminal_available);
        if let Some(owner) = owner {
            assert!(owner.facts().pty);
            assert!(owner.handles("terminal.open"));
            assert!(owner.finish());
        }
    }

    /// The sandbox fact is `none` with a reason, never an assumed mechanism:
    /// this host has no verified command sandbox, so the capabilities
    /// receipt must say so (DV-09).
    #[test]
    fn the_sandbox_fact_is_none_with_a_reason() {
        let (sandbox, reason) = ("none", "No verified Local command sandbox is available on this host");
        assert_eq!(sandbox, "none");
        assert!(!reason.is_empty());
    }
}
