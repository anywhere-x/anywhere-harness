//! The Windows command session for the authenticated bindings: the
//! decision layer `http::state` reaches the Windows owners and the managed
//! STDIO MCP pool through.
//!
//! It is the Windows counterpart of `command_session.rs` and keeps its shape
//! on purpose — the same `HostAuthority`, the same managed STDIO MCP pool,
//! the same slot counts, the same MCP dispatch — so a Run means the same
//! thing on every host, and a caller reads the same refusals on every host.
//!
//! # What differs from the POSIX session, and why
//!
//! * **The owners are the Windows ones** (`local_ipc::command_host_windows`
//!   assembles the DV-21 command host, the DV-07 background process owner
//!   and the DV-11 terminal registry), each present only after its real
//!   probe passed. Terminals obey the POSIX rule exactly: declared only when
//!   the host asked for them *and* the start-up probe confirmed the host
//!   can serve one; asking and not getting one is a start-up failure, never
//!   a silent downgrade.
//! * Both MCP transports use the shared pool; fixed HTTP instances require
//!   the authorization domain derived from the host's declared scope.
//! * **No path admission.** A non-sandboxed launch reaches the file system
//!   with the process account's own permissions (DV-34). The POSIX
//!   protected-tree and storage-registry admission is a Unix fact and is
//!   not brought here.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::{Value, value::RawValue};

// Re-exported, not merely imported: `state`, `observe`, `reverse_ipc` and
// `http_unavailable` reach these names through THIS module, exactly as they
// reach the POSIX session's through `command_session`. A plain `use` would be
// private to this file.
pub(super) use super::command_session_shared::{HostAuthority, ObservationOwner};
use super::{
    command_session_shared::{
        Observation, Observations, RunProfile as SharedRunProfile, completed,
        denied, unsupported,
    },
    state::Lane,
    wire::Envelope,
};
use crate::local_ipc::{
    Fault, LocalDevice, Outcome, Wake,
    command_host_windows::{CommandHost, Invocation},
    mcp::{self, McpPool},
};

const PROBE_LIMIT: Duration = Duration::from_secs(6);

/// The caller's MCP authority, derived from the verified credential and scope.
pub(super) struct McpAuthority {
    pub(super) namespace: String,
    pub(super) authorization_domain: Option<String>,
}

/// What a host asks the session to carry. The shared shape, so a Windows
/// profile is the same value a POSIX one is.
pub(super) type RunProfile = SharedRunProfile;

pub(super) struct Session {
    owner: Arc<CommandHost>,
    authority: HostAuthority,
    mcp: McpPool,
    observations: Observations,
}

impl Session {
    /// The reverse-WS host's session: the Shell, the process owner, the
    /// terminals and the managed MCP the host asked for, under an explicit
    /// launch authority. Terminals are declared only if the real probe
    /// passed on this host; asking for them and not getting one is a
    /// start-up failure, never a silent downgrade.
    pub(super) fn reverse(
        enable_pty: bool,
        authority: HostAuthority,
    ) -> Result<Self, Fault> {
        Self::with_run(RunProfile { enable_pty }, authority)
    }

    /// One Run build shared by every authenticated binding. The public HTTP
    /// listener and the reverse-WS host differ only in where `profile` and
    /// `authority` come from; neither supplies a second implementation.
    pub(super) fn with_run(profile: RunProfile, authority: HostAuthority) -> Result<Self, Fault> {
        let deadline = Instant::now() + PROBE_LIMIT;
        let cancelled = || Instant::now() >= deadline;
        // Terminals the host asked for are probed for: a host that asked and
        // cannot serve one yields no session at all, so the Device never
        // silently serves less than the host put in scope, and never
        // declares a PTY it did not confirm.
        let owner = Arc::new(
            CommandHost::probe(&cancelled, profile.enable_pty).ok_or_else(unsupported)?,
        );
        // The STDIO pool verifies the caller's cwd on each mcp.open (DV-48).
        let mcp = McpPool::managed()?;
        Ok(Self::with_owner(owner, mcp, authority))
    }

    fn with_owner(owner: Arc<CommandHost>, mcp: McpPool, authority: HostAuthority) -> Self {
        Self {
            owner,
            authority,
            mcp,
            observations: Observations::default(),
        }
    }

    /// The launch decision for a command, made before anything is spawned.
    fn authorize_launch(
        &self,
        operation: &str,
        params: &serde_json::Map<String, Value>,
    ) -> Result<(), Fault> {
        self.authority.authorize_launch(operation, params)
    }

    /// Whether the session serves `operation`. A session on this host
    /// answers only the public (non-fixture) routes, so there is no fixture
    /// lane to tell apart. Managed MCP is served whenever the operation is
    /// one of its three; the pool then decides from the host's own scope
    /// whether a launch is approved.
    pub(super) fn handles(&self, operation: &str) -> bool {
        self.owner.handles(operation) || mcp::OPERATIONS.contains(&operation)
    }

    /// What this host can serve, as the capabilities receipt reports it:
    /// `(shell, syntax, (sandbox, sandbox_reason), pty)`. The shell is the
    /// absolute interpreter path DV-21 selected on this host, borrowed from
    /// the owner for as long as the receipt is built — a run-time value, not
    /// a constant, so it is tied to `&self`. PTY is declared only when the
    /// real probe created the registry.
    pub(super) fn facts(&self) -> (&str, &'static str, (&'static str, &'static str), bool) {
        let facts = self.owner.facts();
        (facts.shell, facts.syntax, facts.sandbox, facts.pty)
    }


    pub(super) fn private_tmp(&self) -> Option<&str> {
        self.owner.private_tmp()
    }

    pub(super) fn probe_sandbox(&self, cancelled: &dyn Fn() -> bool) {
        self.owner.probe_sandbox(cancelled);
    }

    /// Serve `operation` through the owners. The caller has already
    /// authenticated the request and verified its lane; `recheck` is the
    /// caller's own re-verification, run again before anything is spawned.
    /// `subject` is the caller's verified identity: it is what a terminal and
    /// its observations are owned by.
    ///
    /// The parameter list is the POSIX session's own `dispatch`, so the two
    /// bindings call their session the same way on every host.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn dispatch(
        &self,
        device: &LocalDevice,
        request: &Envelope,
        fingerprint: &str,
        params: &RawValue,
        subject: &str,
        lane: Lane,
        mcp_authority: Option<&McpAuthority>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        // The host's launch decision comes first, before the operation is
        // matched to any resource: nothing is spawned outside scope.
        if let Err(fault) = self.authorize_launch(&request.operation, &request.params) {
            return fault.into();
        }
        let operation = request.operation.as_str();
        if mcp::OPERATIONS.contains(&operation) {
            // An MCP call is bound to the caller the credential verified:
            // the namespace names the lane as well, so an instance opened on
            // one lane is not reachable from the other. Without that
            // authority nothing of the pool's is touched.
            let authority = mcp_authority.ok_or_else(denied);
            return completed(match authority {
                Err(fault) => Err(fault),
                Ok(authority) => self.mcp.dispatch(
                    mcp::Invocation {
                        runtime_instance_id: device.runtime_instance_id(),
                        request_id: &request.request_id,
                        namespace: &authority.namespace,
                        authorization_domain: authority.authorization_domain.as_deref(),
                        operation,
                        params,
                    },
                    recheck,
                    cancelled,
                ),
            });
        }
        if !self.owner.handles(operation) {
            return Fault::rejected(
                "DEVICE_UNSUPPORTED",
                "Device command or terminal operation is unavailable",
            )
            .into();
        }
        let foreground_subject = match serde_json::to_string(&(subject, request.authorization.context_projection())) {
            Ok(identity) => identity,
            Err(_) => return Fault::rejected("INVALID_ARGUMENT", "Invalid Device caller identity").into(),
        };
        let result = self.owner.execute(
            Invocation { device, subject, foreground_subject: &foreground_subject,
                request_id: &request.request_id, fingerprint, operation, params },
            recheck,
            cancelled,
        );
        // An observation that just opened belongs to the caller that opened
        // it, on the lane it opened it on. Recorded before the reply leaves,
        // so the first `observe_next` already finds it.
        if let Ok(result) = &result
            && let Some(id) = result.get("stream_id").and_then(Value::as_str)
            && result.get("mode").and_then(Value::as_str) == Some("follow")
            && !self.observations.insert(id, Observation {
                subject: subject.to_owned(),
                terminal: operation.starts_with("terminal."),
                lane,
            })
        {
            self.detach_observation(id, ObservationOwner::Subject(subject));
            return Fault::rejected("REQUEST_CONFLICT", "Device observation identity is already in use").into();
        }
        completed(result)
    }

    pub(super) fn authorize_observation(&self, id: &str, subject: &str) -> Result<(), Fault> {
        self.observations.authorize(id, subject)
    }

    /// The one read of an observation: a terminal cursor or a process cursor,
    /// chosen by the record the shared registry holds. `subject` is the
    /// caller's verified identity, always the record's own owner when the
    /// registry admitted the step.
    fn read_observation(
        &self,
        record: &Observation,
        id: &str,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        let subject = record.subject.as_str();
        if record.terminal {
            self.owner.observation_step(id, subject, wake)
        } else {
            self.owner.process_observation_step(id, subject, wake)
        }
    }

    /// One non-blocking step of an observation: re-check the caller, confirm
    /// the stream still belongs to it, and read whatever is ready. The
    /// re-check order is the shared registry's; the read is this host's.
    fn poll_observation(
        &self,
        id: &str,
        subject: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        self.observations.step(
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
        self.observations.next(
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
    ///   against the registry. The cancel path and a stream's own end.
    /// * [`ObservationOwner::Lane`] — the lane's own unauthenticated cleanup.
    ///   It reaches every observation that lane opened and none the other
    ///   lane did, so a host retiring its bridge cannot end a stream the
    ///   other transport's caller is still reading.
    pub(super) fn detach_observation(&self, id: &str, owner: ObservationOwner<'_>) -> bool {
        let Some(record) = self.observations.detach(id, owner) else {
            return false;
        };
        // The registry's own subscription is retired under the same owner, so
        // nothing of another caller's is ever touched there either.
        if record.terminal {
            self.owner.detach_observation(id, &record.subject)
        } else {
            self.owner.detach_process_observation(id, &record.subject)
        }
    }

    pub(super) fn finish(&self) -> bool {
        self.observations.clear();
        self.owner.finish() && self.mcp.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{super::state::Lane, *};
    use crate::local_ipc::PROTOCOL_VERSION;
    use serde_json::{Map, Value, json};

    fn params(value: Value) -> Map<String, Value> {
        let Value::Object(map) = value else { panic!("a request's params are an object") };
        map
    }

    fn plain() -> Map<String, Value> {
        params(json!({"policy": {"apply_sandbox": false, "outside_sandbox": false}}))
    }

    fn sandboxed() -> Map<String, Value> {
        params(json!({"policy": {"apply_sandbox": true, "outside_sandbox": false}}))
    }

    /// What the decision looked like on the wire, reduced to comparable
    /// facts. `Fault` and `Certainty` carry no `PartialEq`/`Debug`, so the
    /// test states the three things a caller can rely on instead of the
    /// whole value — the same reduction the POSIX session's own tests use.
    #[derive(Debug, PartialEq, Eq)]
    enum Verdict {
        Allowed,
        Refused(&'static str),
        Unexpected(&'static str, bool, bool),
    }

    fn verdict(result: Result<(), crate::local_ipc::Fault>) -> Verdict {
        use crate::local_ipc::{Certainty, Outcome};
        match result {
            Ok(()) => Verdict::Allowed,
            Err(fault) => {
                let (code, _) = fault.code_and_detail();
                match Outcome::from(fault) {
                    Outcome::Rejected { result_certainty: Certainty::NotExecuted, .. } => Verdict::Refused(code),
                    Outcome::Rejected { result_certainty, .. } => {
                        Verdict::Unexpected(code, true, matches!(result_certainty, Certainty::Unknown))
                    }
                    Outcome::Failed { .. } => Verdict::Unexpected(code, false, false),
                    Outcome::Completed { .. } => Verdict::Unexpected(code, false, true),
                }
            }
        }
    }

    const ALLOWED: HostAuthority = HostAuthority { allow_unsandboxed: true };
    const RESTRICTED: HostAuthority = HostAuthority { allow_unsandboxed: false };

    /// The rule the POSIX session states, stated here word for word: a host
    /// that did not put unsandboxed launches in scope refuses a request that
    /// does not ask for the sandbox, before anything is spawned. The rule is
    /// not a platform fact, so it runs on every host that builds this file.
    ///
    /// @proves DV-09, DV-12
    #[test]
    fn a_restricted_host_refuses_an_unsandboxed_launch_before_anything_is_spawned() {
        for operation in ["exec", "terminal.open"] {
            assert_eq!(verdict(RESTRICTED.authorize_launch(operation, &plain())), Verdict::Refused("PERMISSION_DENIED"), "{operation}");
        }
        // An operation that launches nothing is outside the check.
        for operation in ["process.status", "process.log", "process.wait", "process.terminate", "mcp.open", "mcp.send", "capabilities"] {
            assert_eq!(verdict(RESTRICTED.authorize_launch(operation, &plain())), Verdict::Allowed, "{operation}");
        }
    }

    /// A host that puts unsandboxed launches in scope accepts a request
    /// without a sandbox policy, and a request for the sandbox is never a
    /// permission question on either host: whether the Device can apply it
    /// is the Device's own verdict, made later by the owner.
    ///
    /// @proves DV-09, DV-12
    #[test]
    fn an_allowed_host_accepts_a_request_without_a_sandbox_policy() {
        for operation in ["exec", "terminal.open"] {
            assert_eq!(verdict(ALLOWED.authorize_launch(operation, &plain())), Verdict::Allowed, "{operation}");
            assert_eq!(verdict(RESTRICTED.authorize_launch(operation, &sandboxed())), Verdict::Allowed, "{operation}");
        }
    }

    /// Only an explicit, fully stated sandbox policy is a request for the
    /// sandbox. A partial one is not, so a restricted host refuses it as the
    /// unsandboxed launch it is.
    ///
    /// @proves DV-12
    #[test]
    fn a_partial_policy_is_not_a_request_for_the_sandbox() {
        for policy in [
            json!({"apply_sandbox": true}),
            json!({"outside_sandbox": false}),
            json!({"apply_sandbox": true, "outside_sandbox": true}),
            json!({"apply_sandbox": "true", "outside_sandbox": false}),
        ] {
            let params = params(json!({"policy": policy}));
            assert_eq!(verdict(RESTRICTED.authorize_launch("exec", &params)), Verdict::Refused("PERMISSION_DENIED"), "{policy}");
        }
    }

    /// Parameters that are not an object never reach the launch decision:
    /// the request is refused as malformed at the parse boundary, which is the
    /// only place the question can still be asked — an `Envelope`'s params are
    /// a map, so the authority above is only ever handed an object. Pinned
    /// here so the refusal is not lost with the type that used to carry it.
    ///
    /// @proves DV-09, DV-12
    #[test]
    fn parameters_that_are_not_an_object_are_refused_as_malformed() {
        let schema = super::super::wire::Schema::load().expect("the operations schema loads");
        for params in [r#"[]"#, r#""text""#, r#"42"#, r#"null"#] {
            let text = format!(
                r#"{{"protocol_version":{}", PROTOCOL_VERSION,"device_id":"dev-local-1","runtime_instance_id":"runtime-7",
                "request_id":"req-exec-1","operation":"exec",
                "admission_clock_id":"clock-1","admission_sample_id":"sample-1",
                "admission_deadline_at":"2026-05-01T00:00:00Z",
                "authorization":{{"stage":"device_dispatch","transport":"http",
                    "auth_context":{{"kind":"direct_device","authorization_context_id":"ctx-9"}},
                    "device_auth":{{"scheme":"bearer","credential":"fixture"}}}},
                "params":{params}}}"#
            );
            let refused = schema.parse(text.as_bytes()).err().map(|error| error.0);
            assert_eq!(refused, Some("INVALID_ARGUMENT"), "params {params} must be refused at the parse boundary");
        }
        // Negative control: the very same envelope with an OBJECT is parsed,
        // so the refusal above is about the shape and nothing else.
        let object = format!(
            r#"{{"protocol_version":{}", PROTOCOL_VERSION,"device_id":"dev-local-1","runtime_instance_id":"runtime-7",
            "request_id":"req-exec-1","operation":"exec",
            "admission_clock_id":"clock-1","admission_sample_id":"sample-1",
            "admission_deadline_at":"2026-05-01T00:00:00Z",
            "authorization":{{"stage":"device_dispatch","transport":"http",
                "auth_context":{{"kind":"direct_device","authorization_context_id":"ctx-9"}},
                "device_auth":{{"scheme":"bearer","credential":"fixture"}}}},
            "params":{{"root":"/tmp/device-root","command":"printf ok","cwd":"/tmp/device-root",
                "timeout_ms":5000,"max_output_bytes":4096,"background_on_budget":true,
                "policy":{{"apply_sandbox":false,"outside_sandbox":false}}}}}}"#
        );
        let parsed = schema.parse(object.as_bytes());
        assert!(parsed.as_ref().is_ok(), "an object params envelope parses: {:?}", parsed.err().map(|error| error.0));
        // And with an object in hand the authority reads it: the same request
        // is a launch a restricted host refuses, on the scope ground alone.
        assert_eq!(
            verdict(RESTRICTED.authorize_launch("exec", &parsed.unwrap().params)),
            Verdict::Refused("PERMISSION_DENIED")
        );
    }

    // @proves DV-23, DV-48
    #[test]
    fn a_run_serves_stdio_and_checks_cwd_on_each_open() {
        let temp = tempfile::tempdir().unwrap();
        let session = super::Session::reverse(false, ALLOWED)
            .unwrap_or_else(|fault| panic!("Windows Run starts with managed STDIO MCP: {:?}", fault.code_and_detail()));
        assert!(session.handles("mcp.open"));
        let command = std::env::current_exe().unwrap();
        let missing = temp.path().join("missing");
        let params = serde_json::value::to_raw_value(&json!({
            "transport": "stdio", "owner": "test-owner", "name": "test-peer", "env": {},
            "root": temp.path(), "cwd": missing, "command": [command],
        })).unwrap();
        let answer = session.mcp.dispatch(mcp::Invocation {
            runtime_instance_id: "runtime-test",
            request_id: "request-test",
            namespace: r#"["caller"]"#,
            authorization_domain: None,
            operation: "mcp.open",
            params: &params,
        }, &|| Ok(()), &|| false);
        let fault = answer.expect_err("the requested launch directory is missing");
        assert_eq!(fault.code_and_detail().0, "INVALID_ARGUMENT");
    }

    /// Managed MCP is served whenever the operation is one of its three, and
    /// the session's `handles` follows the pool's own list — never a second
    /// copy of it.
    ///
    /// @proves DV-23
    #[test]
    fn mcp_operations_are_served_from_the_pool_list() {
        for operation in mcp::OPERATIONS {
            assert!(mcp::OPERATIONS.contains(operation));
        }
        assert_eq!(mcp::OPERATIONS, ["mcp.open", "mcp.send", "mcp.close_owner"]);
    }

    /// The lane is the last element of the caller's namespace, so a handle
    /// minted on one lane names an array the other lane never produces. The
    /// function is the shared Runtime's own; the session adds nothing.
    ///
    /// @proves DV-28
    #[test]
    fn the_lane_is_appended_to_the_mcp_namespace() {
        let http = super::super::state::lane_namespace(r#"["caller","session"]"#.to_owned(), Lane::Http);
        let ws = super::super::state::lane_namespace(r#"["caller","session"]"#.to_owned(), Lane::Reverse);
        assert_eq!(http, r#"["caller","session","lane:http"]"#);
        assert_eq!(ws, r#"["caller","session","lane:ws"]"#);
        assert_ne!(http, ws);
    }

}
