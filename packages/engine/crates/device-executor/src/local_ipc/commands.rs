use std::sync::{Arc, atomic::AtomicBool};
#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
use std::time::{Duration, Instant};

use serde_json::{Value, value::RawValue};

use super::{Caller, Fault, LocalDevice, files};

#[cfg(any(target_os = "macos", target_os = "linux"))]
use super::run::{Invocation, RunCommands};

/// The Windows foreground command host. Present on Windows only after a real
/// interpreter probe passed on this host; a host with no usable PowerShell has
/// none and declares no command operation.
#[cfg(target_os = "windows")]
use super::windows_exec::WindowsShell;
/// The Windows terminal registry, built beside the command host only when the
/// real terminal probe passed on this host.
#[cfg(target_os = "windows")]
use super::windows_terminal::Terminals as WindowsTerminals;
/// The Windows background process owner, built beside the command host only
/// when the real DV-07 probe passed on this host.
#[cfg(target_os = "windows")]
use super::windows_process::Processes as WindowsProcesses;

/// Command execution for the private Local binding. The handshake reports
/// the verified Shell and terminal facts. Individual launches apply the
/// requested policy against the host's execution and sandbox support.
#[derive(Default)]
pub(super) struct Commands {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    run: Option<Arc<RunCommands>>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    terminals: Option<super::terminal::Terminals>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    closed: Arc<AtomicBool>,
    /// The Windows command host, created only when the interpreter probe
    /// passed on this host. No probe, no `exec`.
    #[cfg(target_os = "windows")]
    windows: Option<Arc<WindowsShell>>,
    /// The Windows terminal registry, created only when the real terminal
    /// probe passed on this host — which requires the command host first,
    /// since a terminal runs the interpreter that host selected. No passing
    /// probe, no `terminal.*`.
    #[cfg(target_os = "windows")]
    terminals: Option<WindowsTerminals>,
    /// The Windows background process owner, created only when the real
    /// DV-07 probe passed on this host — which requires the command host
    /// first, since a background process runs the interpreter that host
    /// selected. No passing probe, no `process.*`.
    #[cfg(target_os = "windows")]
    processes: Option<Arc<WindowsProcesses>>,
    /// Set when the host's input ended, so every terminal's watcher closes
    /// its pseudoconsole instead of outliving the binding. The same flag the
    /// POSIX registry's watcher reads.
    #[cfg(target_os = "windows")]
    closed: Arc<AtomicBool>,
}

impl Commands {
    pub(super) fn probe(closed: Arc<AtomicBool>, cancelled: &(dyn Fn() -> bool + Sync)) -> Self {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            let deadline = Instant::now() + Duration::from_secs(3);
            let cancelled = || cancelled() || Instant::now() >= deadline;
            let run = RunCommands::probe(&cancelled).map(Arc::new);
            // The same probe on both hosts: a registry exists only after a
            // terminal was really allocated, launched, resized, fed and read
            // to its exit on this host. Nothing is declared by platform.
            let terminals = run
                .as_ref()
                .filter(|run| super::terminal::Terminals::probe(run.shell(), &closed, &cancelled))
                .map(|_| super::terminal::Terminals::default());
            Self {
                run,
                terminals,
                closed,
            }
        }
        #[cfg(target_os = "windows")]
        {
            // The probe is what decides whether this host serves `exec`; the
            // platform alone declares nothing. The syntax ceiling comes from
            // the generated schema: without a usable declaration the host
            // cannot honestly declare `exec`, so it declares none.
            let windows = super::shell_syntax_max().and_then(WindowsShell::probe);
            // The PTY and background probes own independent processes and
            // registries. Wait for both before declaring the operations they proved.
            let (terminals, processes) = windows.as_ref().map_or((false, false), |shell| {
                // Interpreter selection has its own timeout per candidate. Reserve the
                // complete verification window for the two real Windows lifecycle probes.
                let deadline = Instant::now() + Duration::from_secs(3);
                let cancelled = || cancelled() || Instant::now() >= deadline;
                let terminal_probe = || WindowsTerminals::probe(shell.selected(), &closed, &cancelled);
                let process_probe = || WindowsProcesses::probe(shell.selected(), &cancelled);
                std::thread::scope(|scope| {
                    match std::thread::Builder::new().spawn_scoped(scope, process_probe) {
                        Ok(worker) => (terminal_probe(), worker.join().expect("Windows background probe panicked")),
                        Err(_) => (terminal_probe(), process_probe()),
                    }
                })
            });
            Self {
                windows: windows.map(Arc::new),
                terminals: terminals.then(WindowsTerminals::default),
                processes: processes.then(|| Arc::new(WindowsProcesses::default())),
                closed,
            }
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        {
            let _ = (closed, cancelled);
            Self::default()
        }
    }

    #[cfg(target_os = "windows")]
    pub(super) fn private_tmp(&self) -> Option<&str> {
        self.windows.as_ref()?.sandbox.private_tmp()
    }

    pub(super) fn sandbox_capabilities(&self, raw: &RawValue, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            #[serde(default)]
            probe_sandbox: bool,
        }
        let params: Params = super::files::parse(raw)?;
        #[cfg(target_os = "windows")]
        if let Some(shell) = self.windows.as_ref() {
            if params.probe_sandbox {
                shell.sandbox.probe(&shell.selected().environment, cancelled);
            }
            let (kind, reason) = shell.sandbox.fact();
            let mut result = serde_json::json!({"sandbox": kind, "sandbox_reason": reason});
            if let Some(features) = super::sandbox::windows::features(kind) {
                result["sandbox_features"] = features;
            }
            return Ok(result);
        }
        let _ = (params.probe_sandbox, cancelled);
        let (kind, reason) = self.sandbox();
        Ok(serde_json::json!({"sandbox": kind, "sandbox_reason": reason}))
    }

    pub(super) fn sandbox(&self) -> (&'static str, &'static str) {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(run) = self.run.as_ref() {
            // The mechanism is a fact about the host, reported independently of
            // the Shell: a missing mechanism keeps the Shell and says so.
            return run.shell().sandbox_fact();
        }
        (
            "none",
            "No verified Local command sandbox is available on this host",
        )
    }

    pub(super) fn execute(
        &mut self,
        device: &LocalDevice,
        request_id: &str,
        operation: &str,
        params: &RawValue,
        caller: Option<&Caller>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(run) = self.run.as_ref() {
            if RunCommands::handles(operation) {
                // Over the private wire every ordinary frame carries a verified
                // identity, so both the foreground subject and (for `exec` /
                // `exec.log`) the original fingerprint are known: those
                // operations are matched to one record by the same pair. An
                // internal caller with no frame (a direct `serve`) keeps the
                // binding's own instance identity and no fingerprint, exactly as
                // before — nothing new is required of it.
                let (subject, fingerprint) = match caller {
                    Some(caller) => (caller.subject.as_str(), caller.fingerprint.as_deref()),
                    None => (device.runtime_instance_id(), None),
                };
                return run.execute(
                    Invocation {
                        device,
                        request_id,
                        fingerprint,
                        // A process log follow is pulled through the
                        // `observation.next` demand lane, which only the
                        // terminal-capable host wires up.
                        follow: cfg!(target_os = "macos"),
                        subject: device.runtime_instance_id(),
                        foreground_subject: subject,
                        operation,
                        params,
                        // The ordinary local IPC configures no host directory
                        // policy, so nothing is denied beyond the request.
                        sandbox_denials: &[],
                    },
                    &|| Ok(()),
                    cancelled,
                );
            }
            if let Some(terminals) = self.terminals.as_mut() {
                return if operation == "terminal.open" {
                    terminals.open(
                        params,
                        run.shell(),
                        &self.closed,
                        cancelled,
                    )
                } else {
                    terminals.operate(
                        operation,
                        params,
                        &device.runtime_instance_id,
                    )
                };
            }
        }
        #[cfg(target_os = "windows")]
        {
            if let Some(shell) = self.windows.as_ref()
                && WindowsShell::handles(operation)
            {
                // `exec` re-checks admission through the same callback shape
                // the POSIX Shell uses, immediately before the spawn. The
                // background owner goes in too: a `background_on_budget`
                // request hands its tree to it when the budget runs out.
                let ceiling = WindowsShell::ceiling();
                // The private Local binding hands a command over under no
                // transport subject: its processes belong to no network caller.
                let launch = super::windows_process::Launch::local(&self.closed, cancelled);
                return shell.execute(
                    params,
                    &ceiling,
                    self.processes.as_deref(),
                    launch.handover(),
                    &|| Ok(()),
                    cancelled,
                    caller.map(|caller| (
                        super::exec_control::Call { subject: &caller.subject, request_id },
                        caller.fingerprint.as_deref(),
                    )),
                );
            }
            // Terminals are served only by a registry, which exists only after
            // the real probe passed. The same two hooks the POSIX registry
            // gets: the binding's closed flag for the watcher, and the
            // request's cancellation right before the launch. The private
            // binding configures no host directory policy, so its recheck
            // admits.
            if super::windows_terminal::OPERATIONS.contains(&operation)
                && let (Some(terminals), Some(shell)) = (self.terminals.as_mut(), self.windows.as_ref())
            {
                return if operation == "terminal.open" {
                    terminals.open(
                        params,
                        shell,
                        super::windows_terminal::Launch::local(&self.closed, cancelled),
                    )
                } else {
                    terminals.operate(
                        operation,
                        params,
                        &device.runtime_instance_id,
                    )
                };
            }
            if super::windows_process::OPERATIONS.contains(&operation)
                && let Some(processes) = self.processes.as_deref()
            {
                return processes.operate(
                    operation, params, &device.runtime_instance_id, cancelled,
                );
            }
            // Two cases reach the refusal below, and it answers both: a
            // process operation on a host where the DV-07 probe did not pass
            // (no owner was built, so the host declares no process
            // operation), and an operation that is not served here at all —
            // which says nothing about what the host can observe.
        }
        let _ = (caller, device, request_id, operation, params, cancelled);
        Err(files::unsupported(
            "Device command or terminal operation is unavailable",
        ))
    }

    /// Foreground execs and process observations run on
    /// dedicated workers, so the host's EOF and later requests stay audible
    /// while a command is active.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(super) fn process_observation(
        &self,
        wake: super::observation_lane::Wake,
    ) -> super::process_observation::Lane {
        super::process_observation::Lane::new(self.run.clone(), wake)
    }

    #[cfg(target_os = "windows")]
    pub(super) fn process_observation(
        &self,
        wake: super::observation_lane::Wake,
    ) -> super::process_observation::Lane {
        let run = self.windows.clone().map(|shell| (shell, self.processes.clone()));
        super::process_observation::Lane::new(run, wake)
    }

    pub(super) fn terminal_follow(&self) -> bool {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        return self.terminals.is_some();
        #[cfg(target_os = "windows")]
        return self.terminals.is_some();
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        false
    }

    /// The `observation.next` demand lane serves terminal follow only.
    pub(super) fn has_observation_lane(&self) -> bool {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        return self.run.is_some();
        #[cfg(target_os = "windows")]
        return self.terminals.is_some();
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        false
    }

    pub(super) fn close_observation(&mut self, stream_id: &str, subject: &str) -> bool {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if self.run.as_ref().is_some_and(|run| run.detach_process_observation(stream_id, subject)) {
            return true;
        }
        let _ = (stream_id, subject);
        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
        if let Some(terminals) = self.terminals.as_mut() {
            return terminals.close_observation(stream_id);
        }
        false
    }

    pub(super) fn observation_next(
        &mut self,
        stream_id: &str,
        subject: &str,
        wake: Option<&super::observation_lane::Wake>,
    ) -> Result<Option<Value>, Fault> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            if let Some(result) = self.run.as_ref().and_then(|run| run.observation_next(stream_id, subject, wake)) {
                return result;
            }
            if let Some(terminals) = self.terminals.as_mut() {
                return terminals.next(stream_id, wake);
            }
        }
        #[cfg(target_os = "windows")]
        if let Some(terminals) = self.terminals.as_mut() {
            // The private Local binding has one caller namespace, so the
            // subject the lane passes is not what locates the observation;
            // the registry's own check decides.
            let _ = subject;
            return terminals.next(stream_id, wake);
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        let _ = (stream_id, subject, wake);
        #[cfg(target_os = "windows")]
        let _ = subject;
        Err(Fault::rejected("PROCESS_NOT_FOUND", "Local Device observation was not found"))
    }

    /// The shell this host actually runs commands with, and its syntax.
    ///
    /// DV-21 makes `shell` a statement of fact: the program reported here is
    /// the program a launch uses. POSIX starts `/bin/sh`, a constant. Windows
    /// has no such constant — the interpreter is whichever absolute path the
    /// probe accepted — so the value is borrowed from the host that was built
    /// around that probe rather than written as a literal. A host with no
    /// passing probe has no `WindowsShell` at all and reports nothing, which
    /// is also the state where no `exec` is declared.
    pub(super) fn shell_facts(&self) -> (Option<&str>, Option<&'static str>) {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if self.run.is_some() {
            return (
                Some(super::sandbox::SHELL),
                Some("Native /bin/sh syntax; command arguments are passed with -c."),
            );
        }
        #[cfg(target_os = "windows")]
        if let Some(shell) = self.windows.as_ref() {
            let (program, syntax) = shell.shell_fact();
            return (Some(program), Some(syntax));
        }
        (None, None)
    }

    pub(super) fn finish(&mut self) -> bool {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            let terminals = self
                .terminals
                .as_mut()
                .is_none_or(super::terminal::Terminals::finish);
            self.run.as_deref().is_none_or(RunCommands::finish) && terminals
        }
        #[cfg(target_os = "windows")]
        {
            // `exec` is strictly foreground here and leaves nothing behind,
            // so the terminal registry and the background process owner are
            // what have anything to verify. The owner's `finish` is where a
            // managed tree — a foreground command that moved to the
            // background — is reclaimed on the Runtime's way out (DV-07).
            let terminals = self
                .terminals
                .as_mut()
                .is_none_or(WindowsTerminals::finish);
            let processes = self
                .processes
                .as_deref()
                .is_none_or(WindowsProcesses::finish);
            terminals && processes
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        true
    }
}

pub(super) fn is_command(operation: &str) -> bool {
    matches!(
        operation,
        "exec"
            | "process.status"
            | "process.log"
            | "process.wait"
            | "process.terminate"
            | "terminal.open"
            | "terminal.status"
            | "terminal.input"
            | "terminal.resize"
            | "terminal.output"
            | "terminal.close"
    )
}
