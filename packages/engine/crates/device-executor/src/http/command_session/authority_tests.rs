//! The host's launch authority for one session, decided before anything is
//! spawned. These tests drive the decision directly: no process is started,
//! so they state the rule on every host that builds the command stack.

use serde_json::{Map, Value, json};

use super::HostAuthority;

const ALLOWED: HostAuthority = HostAuthority { allow_unsandboxed: true };
const RESTRICTED: HostAuthority = HostAuthority { allow_unsandboxed: false };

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

/// What the decision looked like on the wire, reduced to comparable facts.
/// `Fault` and `Certainty` carry no `PartialEq`/`Debug`, so the test states
/// the three things a caller can rely on instead of the whole value.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Allowed,
    /// A rejection that is known not to have executed anything.
    Refused(&'static str),
    /// Anything else: a failure, or a certainty other than not-executed.
    Unexpected(&'static str, bool, bool),
}

fn verdict(result: Result<(), crate::local_ipc::Fault>) -> Verdict {
    match result {
        Ok(()) => Verdict::Allowed,
        Err(fault) => {
            let (code, _) = fault.code_and_detail();
            let outcome = crate::local_ipc::Outcome::from(fault);
            match outcome {
                crate::local_ipc::Outcome::Rejected { result_certainty, .. } => match result_certainty {
                    crate::local_ipc::Certainty::NotExecuted => Verdict::Refused(code),
                    certainty => Verdict::Unexpected(code, true, matches!(certainty, crate::local_ipc::Certainty::Unknown)),
                },
                crate::local_ipc::Outcome::Failed { .. } => Verdict::Unexpected(code, false, false),
                crate::local_ipc::Outcome::Completed { .. } => Verdict::Unexpected(code, false, true),
            }
        }
    }
}

const REFUSED_PERMISSION: Verdict = Verdict::Refused("PERMISSION_DENIED");

// A host that puts unsandboxed launches in scope accepts a request without a
// sandbox policy: the command runs under the host account (DV-09, DV-12).
#[test]
fn allowed_host_accepts_a_request_without_a_sandbox_policy() {
    for operation in ["exec", "terminal.open"] {
        assert_eq!(verdict(ALLOWED.authorize_launch(operation, &plain())), Verdict::Allowed, "{operation}");
    }
    // A sandboxed request is inside scope on any host.
    assert_eq!(verdict(ALLOWED.authorize_launch("exec", &sandboxed())), Verdict::Allowed);
}

// A host that did not put unsandboxed launches in scope refuses a request
// without a sandbox policy before anything is spawned. The refusal is a
// rejection known not to have executed, never a fallback to running it.
#[test]
fn restricted_host_refuses_a_request_without_a_sandbox_policy() {
    for operation in ["exec", "terminal.open"] {
        assert_eq!(
            verdict(RESTRICTED.authorize_launch(operation, &plain())),
            REFUSED_PERMISSION,
            "{operation}"
        );
    }
}

// Only an explicit, fully stated sandbox policy is a request for the sandbox.
// A partial or absent policy is not one, and an escape is not either.
#[test]
fn partial_or_absent_policy_is_not_a_request_for_the_sandbox() {
    for (label, value) in [
        ("no policy", json!({"command": "exit 0"})),
        ("empty policy", json!({"policy": {}})),
        ("apply only", json!({"policy": {"apply_sandbox": true}})),
        ("outside only", json!({"policy": {"outside_sandbox": false}})),
        ("escape", json!({"policy": {"apply_sandbox": true, "outside_sandbox": true}})),
        ("wrong type", json!({"policy": {"apply_sandbox": "true", "outside_sandbox": false}})),
    ] {
        assert_eq!(
            verdict(RESTRICTED.authorize_launch("exec", &params(value))),
            REFUSED_PERMISSION,
            "{label}"
        );
    }
    // The fully stated policy passes the host on either host.
    for authority in [ALLOWED, RESTRICTED] {
        for operation in ["exec", "terminal.open"] {
            assert_eq!(
                verdict(authority.authorize_launch(operation, &sandboxed())),
                Verdict::Allowed,
                "{operation} with a fully stated sandbox policy must pass the host"
            );
        }
    }
}

// A request that asks for the sandbox passes the host on every host. Whether
// the Device can apply it is then the Device's own verdict, not a permission
// question: on `sandbox: none` the Shell refuses it with DEVICE_UNSUPPORTED
// before spawning (DV-09). This test pins the host half of that split; the
// Device half is covered by the Shell tests.
#[test]
fn sandboxed_request_is_the_devices_decision_not_the_hosts() {
    assert_eq!(verdict(RESTRICTED.authorize_launch("exec", &sandboxed())), Verdict::Allowed);
    // Params that carry no policy state no request for the sandbox, so a
    // restricted host still refuses before anything is spawned. (The HTTP
    // binding rejects a non-object params before this point, so this entry
    // only ever sees an object.)
    let absent = params(json!({"command": "exit 0"}));
    assert_eq!(verdict(RESTRICTED.authorize_launch("exec", &absent)), REFUSED_PERMISSION);
}

// Operations that launch nothing are outside this check on every host: the
// authority decides launches, not observation or control.
#[test]
fn operations_that_launch_nothing_are_outside_the_check() {
    for operation in [
        "exec.log", "exec.yield", "process.status", "process.log", "process.wait", "process.terminate",
        "terminal.status", "terminal.input", "terminal.resize", "terminal.output", "terminal.close",
        "file.read", "file.write",
    ] {
        assert_eq!(verdict(RESTRICTED.authorize_launch(operation, &plain())), Verdict::Allowed, "{operation}");
    }
}

// The authority is a plain value the host supplies. Nothing in it is derived
// from the request, so two sessions with different scopes are distinct.
#[test]
fn authority_is_supplied_by_the_host_and_comparable() {
    assert_ne!(ALLOWED, RESTRICTED);
    assert_eq!(HostAuthority { allow_unsandboxed: false }, RESTRICTED);
}
