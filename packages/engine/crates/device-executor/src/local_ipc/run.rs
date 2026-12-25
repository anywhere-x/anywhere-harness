//! Shell and process lifecycle owned by a single Device Runtime.
//!
//! A binding supplies the verified caller and admission check. Both bindings
//! use the same launcher, byte capture, and process owner. The stack builds
//! on macOS and Linux; which sandbox a host can apply stays a Shell fact.

use serde_json::{Value, value::RawValue};

use super::{
    Certainty, Fault, LocalDevice, Outcome, exec_control::Executions, files,
    process::{self, Call, Processes, Streams},
    shell::Shell,
};

pub(crate) struct Invocation<'a> {
    pub(crate) device: &'a LocalDevice,
    pub(crate) request_id: &'a str,
    pub(crate) fingerprint: Option<&'a str>,
    pub(crate) follow: bool,
    pub(crate) subject: &'a str,
    pub(crate) foreground_subject: &'a str,
    pub(crate) operation: &'a str,
    pub(crate) params: &'a RawValue,
    /// The host's own protected trees, absolute and already resolved. Not a
    /// protocol field: never read from `params`, never echoed back. A binding
    /// that has no host policy passes `&[]`, which leaves every launch exactly
    /// as before. They are applied only when the request itself asks for the
    /// restricted sandbox (see [`super::sandbox::profile`]).
    pub(crate) sandbox_denials: &'a [std::path::PathBuf],
}

pub(crate) struct RunCommands {
    shell: Shell,
    processes: Processes,
    executions: Executions,
    streams: Streams,
}

impl RunCommands {
    pub(crate) fn probe(cancelled: &dyn Fn() -> bool) -> Option<Self> {
        Some(Self {
            shell: Shell::probe(cancelled)?,
            processes: Processes::default(),
            executions: Executions::default(),
            streams: Streams::default(),
        })
    }

    pub(super) fn shell(&self) -> &Shell {
        &self.shell
    }

    /// The verified sandbox mechanism of this host, as the Ready and
    /// capabilities receipts report it: `(sandbox, sandbox_reason)`.
    pub(crate) fn sandbox_fact(&self) -> (&'static str, &'static str) {
        self.shell.sandbox_fact()
    }

    /// The explicit `capabilities.params.probe_sandbox: true` request
    /// (DV-09). See [`Shell::probe_sandbox`]; the returned pair is the
    /// verified `(sandbox, sandbox_reason)` and becomes the fact later
    /// launches are checked against.
    pub(crate) fn probe_sandbox(
        &self,
        cancelled: &dyn Fn() -> bool,
    ) -> (&'static str, &'static str) {
        self.shell.probe_sandbox(cancelled)
    }

    /// The operations this side of the private channel really serves.
    ///
    /// `exec.yield` is here because an ordinary private frame carries a
    /// verified identity, so a yield can be scoped to the caller's own exec and
    /// matched to the original fingerprint its params name. Declaration and
    /// behaviour are one decision (DV-02).
    pub(crate) fn operations() -> impl Iterator<Item = &'static str> {
        ["exec", "exec.log", "exec.yield"].into_iter().chain(process::OPERATIONS.iter().copied())
    }

    pub(crate) fn handles(operation: &str) -> bool {
        Self::operations().any(|name| name == operation)
    }

    pub(crate) fn execute(
        &self,
        invocation: Invocation<'_>,
        recheck_admission: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let call = Call {
            runtime_instance_id: invocation.device.runtime_instance_id(),
            subject: invocation.subject,
            request_id: invocation.request_id,
        };
        let foreground = Call {
            subject: invocation.foreground_subject,
            ..call
        };
        match invocation.operation {
            "exec" => self.shell.execute(
                invocation.params,
                &self.processes,
                call,
                (foreground, &self.executions, invocation.fingerprint),
                invocation.sandbox_denials,
                recheck_admission,
                cancelled,
            ),
            "exec.log" => self.executions.read_output(foreground, invocation.params, recheck_admission, cancelled),
            // A yield is located by the id and fingerprint its own params
            // carry, so it needs no fingerprint of its own; the subject is the
            // verified projection and is what scopes it to the caller's exec.
            "exec.yield" => {
                self.executions.request_yield(foreground, invocation.params, recheck_admission)
            }
            operation if process::OPERATIONS.contains(&operation) => self.processes.operate(
                operation,
                invocation.params,
                call,
                invocation.follow.then_some(&self.streams),
                recheck_admission,
                cancelled,
            ),
            _ => Err(files::unsupported(
                "Device shell or process operation is unavailable",
            )),
        }
    }

    pub(crate) fn dispatch(
        &self,
        invocation: Invocation<'_>,
        recheck_admission: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        match self.execute(invocation, recheck_admission, cancelled) {
            Ok(result) => Outcome::Completed {
                result,
                result_certainty: Certainty::Known,
                page: None,
            },
            Err(fault) => fault.into(),
        }
    }

    pub(super) fn observation_next(
        &self,
        id: &str,
        subject: &str,
        wake: Option<&super::observation_lane::Wake>,
    ) -> Option<Result<Option<Value>, Fault>> {
        self.streams.next(id, subject, wake)
    }

    pub(crate) fn finish(&self) -> bool {
        self.streams.clear();
        self.processes.finish()
    }

    pub(crate) fn next_process_observation(&self, id: &str, subject: &str, wake: &Wake) -> Result<Option<Value>, Fault> {
        self.observation_next(id, subject, Some(wake))
            .ok_or_else(|| Fault::rejected("PROCESS_NOT_FOUND", "Device process observation was not found"))?
    }

    pub(crate) fn detach_process_observation(&self, id: &str, subject: &str) -> bool {
        self.streams.cancel(id, subject).is_some()
    }
}

/// The one wake handle of this crate. `observation_lane::Wake` is the single
/// declaration; this names it beside `RunCommands` for the callers that hold
/// one without reaching into `observation_lane`. The two are the SAME type —
/// a terminal cursor and a process cursor hand each other's handle back.
pub(crate) type Wake = super::observation_lane::Wake;

/// One authenticated terminal registry per network Device Runtime. It is
/// created only when the real PTY probe passes on this host.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) struct TerminalSession {
    terminals: std::sync::Mutex<super::terminal::Terminals>,
    closed: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl TerminalSession {
    pub(crate) fn probe(run: &RunCommands, cancelled: &dyn Fn() -> bool) -> Option<Self> {
        let closed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        super::terminal::Terminals::probe(run.shell(), &closed, cancelled).then(|| Self {
            terminals: std::sync::Mutex::default(),
            closed,
        })
    }

    pub(crate) fn handles(operation: &str) -> bool {
        super::terminal::OPERATIONS.contains(&operation)
    }

    pub(crate) fn dispatch(
        &self,
        run: &RunCommands,
        call: Invocation<'_>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let mut terminals = self.terminals.lock().unwrap();
        if call.operation == "terminal.open" {
            return terminals.open_authorized(call.params, run.shell(),
                &self.closed, call.subject, call.sandbox_denials, recheck, cancelled);
        }
        terminals.operate_authorized(call.operation, call.params,
            call.device.runtime_instance_id(), call.subject, recheck)
    }

    pub(crate) fn next(&self, id: &str, subject: &str, wake: &Wake) -> Result<Option<Value>, Fault> {
        self.terminals.lock().unwrap().next_authorized(id, subject, Some(wake))
    }

    pub(crate) fn detach(&self, id: &str, subject: &str) -> bool {
        self.terminals.lock().unwrap().detach(id, subject)
    }

    pub(crate) fn finish(&self) -> bool {
        self.closed.store(true, std::sync::atomic::Ordering::Release);
        self.terminals.lock().unwrap().finish()
    }
}

pub(crate) const SHELL: &str = super::sandbox::SHELL;
pub(crate) const SHELL_SYNTAX: &str = "Native /bin/sh syntax; command arguments are passed with -c.";
