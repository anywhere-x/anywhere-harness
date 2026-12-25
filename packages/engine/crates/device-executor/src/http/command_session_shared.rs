//! What the POSIX and the Windows command sessions answer *identically*.
//!
//! A Run means the same thing on every host, and a caller reads the same
//! refusals on every host. Three pieces of that are not platform facts at all,
//! and each was written twice — once in `command_session.rs` and once in
//! `command_session_windows.rs` — where the two copies could drift apart
//! silently:
//!
//! * **The launch authority** ([`HostAuthority`]): who decided this host may
//!   launch commands without a sandbox, and the one decision it makes per
//!   request. A request's own `policy` decides whether it asks for the sandbox
//!   (DV-09, DV-12); the host decides whether an unsandboxed launch is inside
//!   its scope. `Policy::asks_for_sandbox()` states the first reading once,
//!   so the authority here and the command-path/sandbox readers cannot
//!   disagree about what "asks for the sandbox" means.
//! * **Managed STDIO MCP is served by every Device** from the verified
//!   request `cwd` (DV-02, DV-48). A caller holding this scope can already run
//!   arbitrary commands, so no host-side launch approval is judged here.
//! * **The observation registry** ([`Observations`]): which caller opened a
//!   stream, on which lane, and the bounded pull that re-checks the caller
//!   before and after each read (DV-28, DV-32). The *read* is the owner's
//!   (a terminal cursor or a process cursor); the bookkeeping and the
//!   re-check order are the contract's, and are here once.
//!
//! Everything that differs between the hosts — the owners, the pool, the
//! platform's launch and probe — stays in its own file.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::Value;

use super::state::Lane;
use crate::local_ipc::{Certainty, Fault, Outcome, sandbox::Policy};

/// The bound an idle observation re-checks its caller within. Well under the
/// authorization contract's 5 s ceiling, and the only wait the Device imposes
/// on its own.
pub(super) const OBSERVATION_WAIT: Duration = Duration::from_millis(750);

/// A deployment can explicitly restrict outbound MCP, independent of the bearer.
pub(super) const fn default_http_mcp() -> bool {
    true
}

/// The host's launch authority for one session. It is supplied by whoever
/// starts the Device, never by a request: a request's own `policy` still
/// decides whether it asks for the sandbox (DV-09, DV-12).
///
/// Standalone launches accept the caller's policy. An explicitly restricted
/// deployment may still require a sandbox, regardless of the bearer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HostAuthority {
    /// Whether an unsandboxed launch (`apply_sandbox: false`) is inside this
    /// host's scope. With `false`, only a request that asks for the sandbox
    /// and stays inside it may launch.
    pub(super) allow_unsandboxed: bool,
}

impl HostAuthority {
    /// The launch decision for a command, made before anything is spawned.
    ///
    /// A request that asks for the sandbox and stays inside it is always
    /// inside scope: whether the Device can apply it is then the Device's own
    /// verdict (`DEVICE_UNSUPPORTED` on a host that verifies no sandbox,
    /// DV-09), not a permission question. A request that does not ask for the
    /// sandbox needs `allow_unsandboxed`. Operations that launch nothing are
    /// outside this check.
    pub(super) fn authorize_launch(
        self,
        operation: &str,
        params: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), Fault> {
        if !matches!(operation, "exec" | "terminal.open") {
            return Ok(());
        }
        if Policy::asks_for_sandbox(params) || self.allow_unsandboxed {
            Ok(())
        } else {
            Err(Fault::rejected(
                "PERMISSION_DENIED",
                "Unsandboxed execution is outside Device scope",
            ))
        }
    }
}

/// What a host asks the session to carry. Supplied at start-up by whoever
/// starts the Device; a request can never widen it.
pub(super) struct RunProfile {
    /// Whether the host asked for terminals. When it did, the start-up
    /// measures whether this host can serve one, and the session is refused
    /// if it cannot — the Device never declares a PTY it did not confirm, and
    /// never silently serves less than the host put in scope.
    pub(super) enable_pty: bool,
}

/// Who is allowed to retire an observation. One value instead of an
/// `Option<&str>`, so "anyone" is a state that cannot be written down.
#[derive(Clone, Copy)]
pub(super) enum ObservationOwner<'a> {
    /// The caller that opened it, verified against the registry.
    Subject(&'a str),
    /// A lane's own unauthenticated cleanup. It reaches every observation
    /// that lane opened and none the other lane did, so a host retiring its
    /// bridge cannot end a stream the other transport's caller is reading.
    Lane(Lane),
}

/// One open observation: who opened it, on which lane, and whether it watches
/// a terminal or a background process. The two owners keep their own cursor;
/// the session routes by `terminal`.
#[derive(Clone)]
pub(super) struct Observation {
    pub(super) subject: String,
    pub(super) terminal: bool,
    pub(super) lane: Lane,
}

/// Every observation one session opened: `stream_id` → who opened it. Both
/// lanes of one Device share the registry, and the lane fact on top of the
/// owner's own binding is the one place a lane's cleanup reads.
#[derive(Default)]
pub(super) struct Observations(Mutex<HashMap<String, Observation>>);

impl Observations {
    /// Record a stream that just opened. `false` when that id is already in
    /// use — the caller then retires the stale native subscription first, so
    /// the answer is `REQUEST_CONFLICT` and nothing of another caller's is
    /// left half-registered.
    pub(super) fn insert(&self, id: &str, record: Observation) -> bool {
        let mut observations = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if observations.contains_key(id) {
            return false;
        }
        observations.insert(id.to_owned(), record);
        true
    }

    fn get(&self, id: &str, subject: &str) -> Result<Observation, Fault> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(id)
            .filter(|record| record.subject == subject)
            .cloned()
            .ok_or_else(denied)
    }

    pub(super) fn authorize(&self, id: &str, subject: &str) -> Result<(), Fault> {
        self.get(id, subject).map(|_| ())
    }

    /// One non-blocking step of an observation: re-check the caller, confirm
    /// the stream still belongs to it, and read whatever is ready through
    /// `read`. When nothing is ready the owner keeps `wake` and calls it once
    /// more output exists, so a caller can wait on its own terms without
    /// polling.
    ///
    /// `Ok(None)` means "nothing yet"; `Ok(Some(event))` is one `stream_event`
    /// to hand to the caller. Every error retires nothing by itself: the
    /// caller decides from the fault whether the observation is over.
    fn poll(
        &self,
        id: &str,
        subject: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        wake: &super::state::Wake,
        read: &dyn Fn(&Observation, &str, &super::state::Wake) -> Result<Option<Value>, Fault>,
    ) -> Result<Option<Value>, Fault> {
        recheck()?;
        let record = self.get(id, subject)?;
        let event = read(&record, id, wake)?;
        match event {
            Some(event) => {
                recheck()?;
                self.authorize(id, subject)?;
                Ok(Some(event))
            }
            None => Ok(None),
        }
    }

    /// The reverse-WS host's pull: wait up to [`OBSERVATION_WAIT`] for one
    /// event, and answer `{"event": null}` when none arrived. The wait is
    /// bounded and re-checks the caller before and after it, so a revoked
    /// authority ends the observation within that bound (DV-28).
    pub(super) fn next(
        &self,
        id: &str,
        subject: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        read: &dyn Fn(&Observation, &str, &super::state::Wake) -> Result<Option<Value>, Fault>,
    ) -> Result<Value, Fault> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let wake: super::state::Wake = Arc::new(move || {
            let _ = sender.try_send(());
        });
        let deadline = Instant::now() + OBSERVATION_WAIT;
        loop {
            if let Some(event) = self.poll(id, subject, recheck, &wake, read)? {
                return Ok(serde_json::json!({"event":event}));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() || receiver.recv_timeout(remaining).is_err() {
                recheck()?;
                self.authorize(id, subject)?;
                return Ok(serde_json::json!({"event":null}));
            }
        }
    }

    /// One step for a caller that waits asynchronously: the same poll, with a
    /// wake the caller supplies. The caller owns the wait; the Device owns the
    /// authorization and the read. `Ok(None)` leaves the wake armed.
    pub(super) fn step(
        &self,
        id: &str,
        subject: &str,
        recheck: &dyn Fn() -> Result<(), Fault>,
        wake: &super::state::Wake,
        read: &dyn Fn(&Observation, &str, &super::state::Wake) -> Result<Option<Value>, Fault>,
    ) -> Result<Option<Value>, Fault> {
        self.poll(id, subject, recheck, wake, read)
    }

    /// Retire an observation when `owner` may. Returns the record that was
    /// removed, or `None` when the id is not this owner's — another caller's
    /// stream is answered exactly as an unknown one, never touched.
    pub(super) fn detach(&self, id: &str, owner: ObservationOwner<'_>) -> Option<Observation> {
        let mut observations = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let allowed = observations.get(id).is_some_and(|record| match owner {
            ObservationOwner::Subject(subject) => record.subject == subject,
            ObservationOwner::Lane(lane) => record.lane == lane,
        });
        if !allowed {
            return None;
        }
        observations.remove(id)
    }

    pub(super) fn clear(&self) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }
}

pub(super) fn unsupported() -> Fault {
    Fault::rejected("DEVICE_UNSUPPORTED", "A verified Device run profile is unavailable")
}

pub(super) fn denied() -> Fault {
    Fault::rejected("PERMISSION_DENIED", "Device resource does not belong to this authority")
}

pub(super) fn completed(result: Result<Value, Fault>) -> Outcome {
    match result {
        Ok(result) => Outcome::Completed { result, result_certainty: Certainty::Known, page: None },
        Err(fault) => fault.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(text: &str) -> serde_json::Map<String, serde_json::Value> {
        let serde_json::Value::Object(map) = serde_json::from_str(text).unwrap() else {
            panic!("a request's params are an object")
        };
        map
    }

    /// The one reading of "the request asks for the sandbox": an explicit
    /// `policy.apply_sandbox: true` outside `outside_sandbox`. Every caller
    /// that asked this question separately reads it here now, so a request
    /// cannot be a sandbox request to one reader and not to another. A
    /// malformed policy still counts, so its paths are still read and refused.
    #[test]
    fn asks_for_sandbox_is_the_one_reading_of_a_sandbox_request() {
        let requested = |text: &str| Policy::asks_for_sandbox(&params(text));
        assert!(requested(r#"{"policy":{"apply_sandbox":true,"outside_sandbox":false}}"#));
        assert!(!requested(r#"{"policy":{"apply_sandbox":false,"outside_sandbox":false}}"#));
        assert!(!requested(r#"{"policy":{"apply_sandbox":true,"outside_sandbox":true}}"#));
        assert!(!requested(r#"{"command":"exit 0"}"#));
        assert!(!requested(r#"{"policy":{}}"#));
        // A policy whose booleans are the wrong TYPE is still a request: the
        // admission below must still read (and refuse) its paths.
        assert!(requested(r#"{"policy":{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":[7]}}}"#));
    }

    #[test]
    fn an_observation_is_retired_only_for_an_owner_that_may_retire_it() {
        let observations = Observations::default();
        let record = Observation { subject: "alice".into(), terminal: false, lane: Lane::Http };
        assert!(observations.insert("s1", record));
        assert!(!observations.insert("s1", Observation { subject: "bob".into(), terminal: false, lane: Lane::Reverse }),
            "a live stream id is never silently re-registered");
        assert!(observations.authorize("s1", "alice").is_ok());
        assert!(observations.authorize("s1", "bob").is_err());
        assert!(observations.detach("s1", ObservationOwner::Subject("bob")).is_none());
        assert!(observations.detach("s1", ObservationOwner::Lane(Lane::Reverse)).is_none());
        assert!(observations.detach("s1", ObservationOwner::Lane(Lane::Http)).is_some());
        assert!(observations.authorize("s1", "alice").is_err(), "retired means gone");
    }
}