//! Native command lifetime shared by authenticated v11 bindings.
//!
//! The Shell, process owner, terminals and managed MCP build on macOS and
//! Linux through the same code. Each host states its own facts: whether a
//! sandbox mechanism is verified, and whether a PTY really allocates and runs
//! (probed at start-up, never assumed). A session declares only what its host
//! passed.
//!
//! Every session carries an explicit [`Authority`]: who decided that this
//! host may launch commands without a sandbox. A public endpoint must build
//! its session with a host-supplied [`HostAuthority`]. The fixture session
//! ([`Session::probe`]) has no such decision and is only for the private test
//! binding.

use std::{path::PathBuf, time::{Duration, Instant}};

use serde_json::{Value, value::RawValue};

use super::{Lane, StartupError, wire::Envelope};
use crate::local_ipc::{Fault, LocalDevice, Outcome};
use crate::local_ipc::{
    mcp,
    run::{Invocation, RunCommands, TerminalSession, Wake},
};

#[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
mod fixture;
#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod authority_tests;

const PROBE_LIMIT: Duration = Duration::from_secs(6);

/// Who authorized this session to launch commands at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Authority {
    /// The private test binding. No host decision stands behind it, so it
    /// must never be reachable from a public endpoint.
    Fixture,
    /// A host profile supplied at start-up.
    Host(super::command_session_shared::HostAuthority),
}

pub(super) struct McpAuthority {
    pub(super) namespace: String,
    pub(super) authorization_domain: Option<String>,
}

pub(super) struct Session {
    owner: RunCommands,
    authority: Authority,
    reverse: Option<ReverseResources>,
    #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
    fixture_mcp: Option<fixture::FixtureMcp>,
}

/// What a host asks a Run session to carry, how it put managed STDIO MCP in
/// scope, and who may retire an observation: the shared definitions, so a
/// POSIX and a Windows Run profile are the same value and a state that cannot
/// exist cannot be written down. Only the pool a state builds into differs by
/// host, and that stays here.
pub(super) use super::command_session_shared::{HostAuthority, ObservationOwner, RunProfile};

/// The resources a reverse-WS host asks for. Each is either verified on this
/// host at start-up or absent; the session then declares only what exists.
struct ReverseResources {
    /// Present only when the real PTY probe passed on this host.
    terminals: Option<TerminalSession>,
    mcp: mcp::McpPool,
    observations: super::command_session_shared::Observations,
}

impl Session {
    /// The private test binding's session. It carries no host authority.
    pub(super) fn probe() -> Result<Self, StartupError> {
        let deadline = Instant::now() + PROBE_LIMIT;
        let owner = RunCommands::probe(&|| Instant::now() >= deadline).ok_or(StartupError::Unavailable)?;
        let session = Self::with_resources(owner, None, Authority::Fixture);
        // The private Shell fixture's MCP resources are macOS-only, so Linux
        // builds that feature without the fixture session.
        #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
        let session = Self { fixture_mcp: fixture::FixtureMcp::from_host()?, ..session };
        Ok(session)
    }

    /// The reverse-WS host's session: the Shell and process owner under an
    /// explicit launch authority, plus the terminals and managed MCP the host
    /// asked for. Terminals are declared only if the real PTY probe passes on
    /// this host; asking for them and not getting one is a start-up failure,
    /// never a silent downgrade.
    pub(super) fn reverse(
        enable_pty: bool, authority: HostAuthority,
    ) -> Result<Self, Fault> {
        Self::with_run(RunProfile { enable_pty }, authority)
    }

    /// One Run build shared by every authenticated binding. The public HTTP
    /// listener and the reverse-WS host differ only in where `profile` and
    /// `authority` come from; neither supplies a second implementation.
    pub(super) fn with_run(profile: RunProfile, authority: HostAuthority) -> Result<Self, Fault> {
        let deadline = Instant::now() + PROBE_LIMIT;
        let cancelled = || Instant::now() >= deadline;
        let owner = RunCommands::probe(&cancelled).ok_or_else(unsupported)?;
        let RunProfile { enable_pty } = profile;
        let terminals = if enable_pty {
            Some(TerminalSession::probe(&owner, &cancelled).ok_or_else(unsupported)?)
        } else {
            None
        };
        let mcp = mcp::McpPool::managed()?;
        Ok(Self::with_resources(owner, Some(ReverseResources {
            terminals, mcp, observations: super::command_session_shared::Observations::default(),
        }), Authority::Host(authority)))
    }

    fn with_resources(owner: RunCommands, reverse: Option<ReverseResources>, authority: Authority) -> Self {
        Self {
            owner,
            authority,
            reverse,
            #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
            fixture_mcp: None,
        }
    }

    /// The launch decision for a command, made before anything is spawned.
    ///
    /// A request that asks for the sandbox is always inside scope: the Shell
    /// then refuses it on a host without a verified mechanism (DV-09). A
    /// request that does not ask for the sandbox needs the host to have put
    /// unsandboxed launches in scope. The fixture session exists only in the
    /// private test binding's own binary and keeps its historical behaviour.
    fn authorize_launch(
        &self,
        operation: &str,
        params: &serde_json::Map<String, Value>,
    ) -> Result<(), Fault> {
        match self.authority {
            Authority::Fixture => Ok(()),
            Authority::Host(authority) => authority.authorize_launch(operation, params),
        }
    }

    /// Which lane this session serves. A fixture session exists only for the
    /// private test binding and must never answer a public route; a host
    /// session exists only for the public routes. The lane is read from the
    /// authority itself, so it cannot disagree with who authorized the session.
    pub(super) fn is_fixture(&self) -> bool {
        matches!(self.authority, Authority::Fixture)
    }

    pub(super) fn handles(&self, operation: &str) -> bool {
        #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
        if self.fixture_mcp.is_some() && mcp::OPERATIONS.contains(&operation) {
            return true;
        }
        if self.reverse.as_ref().is_some_and(|resources| {
            mcp::OPERATIONS.contains(&operation)
                || (resources.terminals.is_some() && TerminalSession::handles(operation))
        }) {
            return true;
        }
        operation == "exec.yield" || RunCommands::handles(operation)
    }

    /// What this host can serve, as the capabilities receipt reports it:
    /// `(shell, syntax, (sandbox, sandbox_reason), pty)`.
    pub(super) fn facts(&self) -> Option<(&'static str, &'static str, (&'static str, &'static str), bool)> {
        Some((
            crate::local_ipc::run::SHELL,
            crate::local_ipc::run::SHELL_SYNTAX,
            // The sandbox is a host fact reported independently of the Shell.
            self.owner.sandbox_fact(),
            // PTY is declared only by the real probe that created the registry.
            self.reverse.as_ref().is_some_and(|resources| resources.terminals.is_some()),
        ))
    }

    pub(super) fn probe_sandbox(&self, cancelled: &dyn Fn() -> bool) {
        self.owner.probe_sandbox(cancelled);
    }


    pub(super) fn dispatch(
        &self,
        device: &LocalDevice,
        request: &Envelope,
        fingerprint: &str,
        params: &RawValue,
        subject: &str,
        lane: Lane,
        mcp_authority: Option<&McpAuthority>,
        sandbox_denials: &[PathBuf],
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        let foreground_subject = if matches!(request.operation.as_str(), "exec" | "exec.log" | "exec.yield") {
            match serde_json::to_string(&(subject, request.authorization.context_projection())) {
                Ok(identity) => identity,
                Err(_) => return Fault::rejected("INVALID_ARGUMENT", "Invalid Device caller identity").into(),
            }
        } else {
            String::new()
        };
        // The host's launch decision comes first, before the operation
        // is matched to any resource: nothing is spawned outside scope.
        if let Err(fault) = self.authorize_launch(&request.operation, &request.params) {
            return fault.into();
        }
        let call = Invocation {
            device, request_id: &request.request_id, fingerprint: Some(fingerprint),
            follow: self.follows_processes(), subject, foreground_subject: &foreground_subject,
            operation: &request.operation, params, sandbox_denials,
        };
        #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
        if mcp::OPERATIONS.contains(&call.operation) && let Some(fixture) = &self.fixture_mcp {
            let namespace = mcp_authority.map(|authority| authority.namespace.as_str());
            return completed(fixture.dispatch(call, request, namespace, recheck, cancelled));
        }
        if let Some(resources) = &self.reverse {
            return completed(self.dispatch_reverse(resources, call, request, lane, mcp_authority, recheck, cancelled));
        }
        self.owner.dispatch(call, recheck, cancelled)
    }

    /// Process log follow is wired through the reverse binding's observation
    /// registry. A session without one serves snapshots only.
    fn follows_processes(&self) -> bool {
        self.reverse.is_some()
    }

    fn dispatch_reverse(
        &self,
        resources: &ReverseResources,
        call: Invocation<'_>,
        request: &Envelope,
        lane: Lane,
        mcp_authority: Option<&McpAuthority>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        // The host's launch decision has already been made by `dispatch`.
        let operation = call.operation;
        let terminal = operation.starts_with("terminal.");
        let subject = call.subject;
        if mcp::OPERATIONS.contains(&operation) {
            let authority = mcp_authority.ok_or_else(denied)?;
            return resources.mcp.dispatch(
                mcp::Invocation {
                    runtime_instance_id: call.device.runtime_instance_id(),
                    request_id: call.request_id,
                    namespace: &authority.namespace,
                    authorization_domain: authority.authorization_domain.as_deref(),
                    operation,
                    params: call.params,
                },
                recheck,
                cancelled,
            );
        }
        let result = if terminal {
            resources.terminals.as_ref().ok_or_else(unsupported)?.dispatch(&self.owner, call, recheck, cancelled)?
        } else {
            self.owner.execute(call, recheck, cancelled)?
        };
        if let Some(id) = result.get("stream_id").and_then(Value::as_str)
            && result.get("mode").and_then(Value::as_str) == Some("follow")
            && !resources.observations.insert(id, super::command_session_shared::Observation {
                subject: subject.to_owned(),
                terminal,
                lane,
            })
        {
            let stale = super::command_session_shared::Observation {
                subject: subject.to_owned(),
                terminal,
                lane,
            };
            self.detach_native(resources, id, &stale);
            return Err(Fault::rejected("REQUEST_CONFLICT", "Device observation identity is already in use"));
        }
        Ok(result)
    }

    pub(super) fn authorize_observation(&self, id: &str, subject: &str) -> Result<(), Fault> {
        self.reverse.as_ref().ok_or_else(unsupported)?.observations.authorize(id, subject)
    }

    /// The one read of an observation: a terminal cursor or a process cursor,
    /// chosen by the record the shared registry holds. `subject` is the
    /// caller's verified identity, always the record's own owner when the
    /// registry admitted the step.
    fn read_observation(
        &self,
        record: &super::command_session_shared::Observation,
        id: &str,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        let subject = record.subject.as_str();
        if record.terminal {
            self.reverse.as_ref().and_then(|resources| resources.terminals.as_ref())
                .ok_or_else(unsupported)?.next(id, subject, wake)
        } else {
            self.owner.next_process_observation(id, subject, wake)
        }
    }

    /// One non-blocking step of an observation: re-check the caller, confirm
    /// the stream still belongs to it, and read whatever is ready. The
    /// re-check order is the shared registry's; the read is this host's.
    ///
    /// `Ok(None)` means "nothing yet"; `Ok(Some(event))` is one `stream_event`
    /// to hand to the caller. Every error retires nothing by itself: the
    /// caller decides from the fault whether the observation is over.
    fn poll_observation(
        &self,
        id: &str,
        subject: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        self.reverse.as_ref().ok_or_else(unsupported)?.observations.step(
            id,
            subject,
            recheck,
            wake,
            &|record, id, wake| self.read_observation(record, id, wake),
        )
    }

    /// The reverse-WS host's pull: wait up to [`OBSERVATION_WAIT`] for one
    /// event, and answer `{"event": null}` when none arrived. The wait is
    /// bounded and re-checks the caller before and after it, so a revoked
    /// authority ends the observation within that bound (DV-28).
    pub(super) fn observation_next(&self, id: &str, subject: &str, recheck: &dyn Fn() -> Result<(), Fault>) -> Result<Value, Fault> {
        self.reverse.as_ref().ok_or_else(unsupported)?.observations.next(
            id,
            subject,
            recheck,
            &|record, id, wake| self.read_observation(record, id, wake),
        )
    }

    /// One step for a caller that waits asynchronously: the same poll, with a
    /// wake the caller supplies. The caller owns the wait; the Device owns the
    /// authorization and the read. `Ok(None)` leaves the wake armed.
    pub(super) fn observation_step(
        &self,
        id: &str,
        subject: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        self.poll_observation(id, subject, recheck, wake)
    }

    /// The bound an idle observation re-checks its caller within. Well under
    /// the authorization contract's 5 s ceiling, and the only wait the Device
    /// imposes on its own.
    pub(super) const OBSERVATION_WAIT: Duration = super::command_session_shared::OBSERVATION_WAIT;

    /// Retire an observation. Who may retire it is stated by `owner`:
    ///
    /// * [`ObservationOwner::Subject`] — the caller that opened it, verified
    ///   against the registry. The cancel path and the HTTP stream's own
    ///   end.
    /// * [`ObservationOwner::Lane`] — the lane's own unauthenticated cleanup.
    ///   It reaches every observation that lane opened and none the other
    ///   lane did, so a host retiring its bridge cannot end a stream the
    ///   other transport's caller is still reading.
    pub(super) fn detach_observation(&self, id: &str, owner: ObservationOwner<'_>) -> bool {
        let Some(resources) = &self.reverse else { return false; };
        let Some(record) = resources.observations.detach(id, owner) else {
            return false;
        };
        self.detach_native(resources, id, &record);
        true
    }

    fn detach_native(&self, resources: &ReverseResources, id: &str, record: &super::command_session_shared::Observation) {
        if record.terminal {
            if let Some(terminals) = &resources.terminals {
                terminals.detach(id, &record.subject);
            }
        } else {
            self.owner.detach_process_observation(id, &record.subject);
        }
    }


    pub(super) fn finish(&self) -> bool {
        let mut finished = true;
        #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
        if let Some(fixture) = &self.fixture_mcp {
            finished &= fixture.finish();
        }
        if let Some(resources) = &self.reverse {
            resources.observations.clear();
            finished &= resources.terminals.as_ref().is_none_or(TerminalSession::finish);
            finished &= resources.mcp.finish();
        }
        finished & self.owner.finish()
    }
}

use super::command_session_shared::{completed, denied, unsupported};
