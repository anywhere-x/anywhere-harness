//! Deterministic stop points for the P0 terminal fault scenarios.
//!
//! Compiled only with the non-default `exact-fault-hooks` feature: the whole
//! module is gated in `lib.rs`, so a default build contains neither the
//! protocol, the env names, nor a single socket call. Every call site is
//! `#[cfg(feature = "exact-fault-hooks")]` as well.
//!
//! # What it is for
//!
//! Two scenario documents require the node to die at an exact cut point on
//! **this generation's main-agent text close** -- the plain-text reply that
//! ends the Run in one batch (`model.call` + `step.ended` + `run.ended`):
//!
//! - `semantic/scenarios/p0-terminal-before-commit-takeover.md`: every closing
//!   row is written inside the transaction and the lease has been re-checked,
//!   but `COMMIT` has not run.
//! - `semantic/scenarios/p0-terminal-after-commit-notification-loss.md`:
//!   `COMMIT` returned, the observation notification has not been published.
//!
//! External evidence (a reader holding SQLite's SHARED lock, a hot journal)
//! can only prove that *some* writer exists; it cannot prove the writer has
//! finished its last write. These hooks are that proof, from inside.
//!
//! # Scope
//!
//! Both call sites are further restricted to the text close: the Store gates
//! on `closes_text_step()` and the server on a batch that ends the Run with a
//! model call. Stop closes, failed-start closes, tool closes and exact
//! replays never reach a hook, so they are never paused.
//!
//! # Protocol
//!
//! `ANYWHERE_ENGINE_EXACT_FAULT` names a loopback endpoint, `127.0.0.1:<port>`,
//! where the test process listens. Unset, nothing happens. Set, the hook is
//! armed by the `target` file in the directory `ANYWHERE_ENGINE_EXACT_FAULT_DIR`:
//!
//! ```text
//! <session_id>\n<agent_id>\n<cut>\n
//! ```
//!
//! Reading a file is allowed under the read-only filesystem a cluster node is
//! deployed on; *writing* one is not, so the signal itself never touches the
//! filesystem. The hook pauses only that one agent at that one named cut
//! (`before-commit` or `before-publish`). Every other session, and that session
//! at its other cut, passes through untouched -- the closing path visits
//! `before-commit` first and `before-publish` second, and a test names the one
//! it wants. A missing or malformed `target` disables every cut: pausing the
//! wrong session, or at the wrong cut, would be a fault in the wrong place.
//!
//! When the engine reaches the named cut it opens **one** TCP connection to
//! the endpoint and sends `ARRIVED <cut>\n`. The test replies `RELEASE\n` to
//! let it continue, or closes the socket / says nothing and kills the process
//! while it is parked. The hook blocks -- on the calling thread -- reading the
//! reply, bounded by `ANYWHERE_ENGINE_EXACT_FAULT_WAIT_SECS` (default 60) and
//! by a hard socket timeout, so a test that died without answering fails the
//! engine loudly instead of hanging it forever. It never resumes on its own:
//! silently continuing would turn the cut into a different fault than the one
//! under test. A test that parks the writer at `before-commit` must keep the
//! wait below the lease term and assert the lease is still live at the cut, so
//! the parked writer holds a *valid* lease and the later takeover is a
//! recovery, not an expiry race.
//!
//! # Boundaries
//!
//! * **Test feature only.** Every line below the docs is compiled out unless
//!   `exact-fault-hooks` is on; a default build contains neither the env names
//!   nor a single socket call.
//! * **Loopback only.** The endpoint must parse to `127.0.0.1:<port>`; any
//!   other host, or a non-numeric port, disarms the hook. Nothing but the
//!   fixed `ARRIVED`/`RELEASE` lines ever crosses the socket.
//! * **Only the named target.** The session/agent/cut filter is unchanged.
//! * **Bounded.** One connection, one exchange, a hard I/O timeout, and the
//!   overall wait cap. The upper bound on a configured wait keeps a typo from
//!   pinning a process for a day.

use std::{
    fs,
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    path::PathBuf,
    sync::OnceLock,
    time::{Duration, Instant},
};

/// One exact stop point on the closing path, and the file stem used on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// The closing transaction has executed every row and re-checked the
    /// lease; `COMMIT` has not been issued.
    BeforeCommit,
    /// `COMMIT` returned and the Store handed over its receipt; no observation
    /// notification for this commit has been published yet.
    BeforePublish,
    /// A batch carrying the environment boundary notice (`BoundaryNotice`
    /// with `source=environment`) has written its rows and re-checked the
    /// lease; `COMMIT` has not run. The step's `step.started` is still in the
    /// Runtime's ride-along buffer, so the notice is the only durable fact of
    /// this step so far.
    BeforeBoundaryNoticeCommit,
    /// That boundary batch's `COMMIT` returned; nothing has been announced.
    /// The notice is durable and the step's own rows are not.
    AfterBoundaryNotice,
    /// Combined dispatch batch (`model.call` with `tool.dispatched`) has
    /// written its rows and re-checked the lease; `COMMIT` has not run.
    BeforeCombinedCommit,
    /// That combined batch's `COMMIT` returned; nothing has been announced.
    BeforeCombinedPublish,
    /// A suspending commit that releases the lease has written its rows;
    /// `COMMIT` has not run.
    BeforeReleaseCommit,
    /// That releasing commit's `COMMIT` returned; nothing has been announced.
    BeforeReleasePublish,
}

impl Cut {
    fn stem(self) -> &'static str {
        match self {
            Self::BeforeCommit => "before-commit",
            Self::BeforePublish => "before-publish",
            Self::BeforeBoundaryNoticeCommit => "before-boundary-notice-commit",
            Self::AfterBoundaryNotice => "after-boundary-notice",
            Self::BeforeCombinedCommit => "before-combined-commit",
            Self::BeforeCombinedPublish => "before-combined-publish",
            Self::BeforeReleaseCommit => "before-release-commit",
            Self::BeforeReleasePublish => "before-release-publish",
        }
    }

    fn from_stem(stem: &str) -> Option<Self> {
        [
            Self::BeforeCommit,
            Self::BeforePublish,
            Self::BeforeBoundaryNoticeCommit,
            Self::AfterBoundaryNotice,
            Self::BeforeCombinedCommit,
            Self::BeforeCombinedPublish,
            Self::BeforeReleaseCommit,
            Self::BeforeReleasePublish,
        ]
            .into_iter()
            .find(|cut| cut.stem() == stem)
    }
}

const TARGET_FILE: &str = "target";
const ENDPOINT_ENV: &str = "ANYWHERE_ENGINE_EXACT_FAULT";
const TARGET_DIR_ENV: &str = "ANYWHERE_ENGINE_EXACT_FAULT_DIR";
const WAIT_ENV: &str = "ANYWHERE_ENGINE_EXACT_FAULT_WAIT_SECS";
const DEFAULT_WAIT: Duration = Duration::from_secs(60);
/// Upper bound on a configured wait, so a typo cannot pin a process for a day.
const MAX_WAIT: Duration = Duration::from_secs(600);
/// Hard bound on each socket read/write, so a half-open peer cannot pin a thread.
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const LOOPBACK: Ipv4Addr = Ipv4Addr::LOCALHOST;
const ARRIVED_PREFIX: &str = "ARRIVED ";
const RELEASE_LINE: &str = "RELEASE\n";

struct Gate {
    endpoint: SocketAddr,
    session_id: String,
    agent_id: String,
    cut: Cut,
    wait: Duration,
}

/// `Some(None)` = feature built, environment not set: inert for this process.
static GATE: OnceLock<Option<Gate>> = OnceLock::new();

fn gate() -> Option<&'static Gate> {
    GATE.get_or_init(|| {
        // Loopback only: anything that is not exactly 127.0.0.1:<port> disarms.
        let endpoint: SocketAddr = std::env::var_os(ENDPOINT_ENV)?
            .into_string()
            .ok()?
            .parse()
            .ok()?;
        if endpoint.ip() != LOOPBACK || endpoint.port() == 0 {
            return None;
        }
        // The target file is written by the test before the engine starts.
        // Reading it is allowed on a read-only filesystem.
        let directory: PathBuf = std::env::var_os(TARGET_DIR_ENV)?.into();
        let target = fs::read_to_string(directory.join(TARGET_FILE)).ok()?;
        let mut lines = target.lines().map(str::trim);
        let (session_id, agent_id, cut) = (lines.next()?, lines.next()?, lines.next()?);
        if session_id.is_empty() || agent_id.is_empty() {
            return None;
        }
        let wait = std::env::var_os(WAIT_ENV)
            .and_then(|value| value.into_string().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .map_or(DEFAULT_WAIT, |secs| Duration::from_secs(secs).min(MAX_WAIT));
        Some(Gate {
            endpoint,
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
            cut: Cut::from_stem(cut)?,
            wait,
        })
    })
    .as_ref()
}

/// Which before-commit cut this batch is, if any. Text close stays the
/// original cut. A combined dispatch and a lease-releasing suspend are the
/// other two, and they do not overlap with a text close.
pub fn commit_cut(closes_text: bool, combined_dispatch: bool, release_lease: bool) -> Option<Cut> {
    if closes_text {
        Some(Cut::BeforeCommit)
    } else if release_lease {
        Some(Cut::BeforeReleaseCommit)
    } else if combined_dispatch {
        Some(Cut::BeforeCombinedCommit)
    } else {
        None
    }
}

/// Whether a commit request carries the environment boundary notice: the one
/// `BoundaryNotice` row whose declared `source` is `environment` (R-11). Only
/// that row selects the boundary-notice cuts; a batch with any other row kind
/// alone does not.
pub fn is_boundary_notice(rows: &[crate::store::RunCommitRow]) -> bool {
    rows.iter().any(|row| {
        row.kind == crate::store::RunRowKind::BoundaryNotice
            && row.content.get("source").and_then(|value| value.as_str())
                == Some(crate::store::ENVIRONMENT_SOURCE)
    })
}

/// [`is_boundary_notice`] for a request the Store has already prepared: the
/// same row identity, read off the prepared row. A provider holds prepared
/// rows, the observation layer holds the caller's rows; both must select the
/// same batch or the before- and after-commit cuts would name different facts.
pub(crate) fn is_prepared_boundary_notice(rows: &[crate::store::commit::PreparedRow]) -> bool {
    rows.iter().any(|row| {
        row.kind == crate::store::RunRowKind::BoundaryNotice
            && row.content.get("source").and_then(|value| value.as_str())
                == Some(crate::store::ENVIRONMENT_SOURCE)
    })
}

/// Block at `cut` when this session is the configured target *and* `cut` is
/// the one named cut, else return.
///
/// Compiled out entirely unless the `exact-fault-hooks` feature is on. Call
/// sites must sit exactly between "everything before is done" and "the
/// irreversible step", and must hold no lock another engine task needs.
#[inline]
pub fn pause(cut: Cut, session_id: &str, agent_id: &str) {
    let Some(gate) = gate().filter(|gate| {
        gate.cut == cut && gate.session_id == session_id && gate.agent_id == agent_id
    }) else {
        return;
    };
    let stem = cut.stem();
    // The arrival line is the synchronisation signal: once the test has read
    // it, the engine is known to be past every earlier step. A test that needs
    // the engine to continue answers RELEASE; one that needs it to die kills
    // it while it is parked here. Everything is bounded: connect, write, and
    // the read of the reply all time out, and the overall wait is capped.
    let mut socket =
        TcpStream::connect_timeout(&gate.endpoint, IO_TIMEOUT).unwrap_or_else(|error| {
            panic!("exact-fault hook cannot reach the test channel at {stem}: {error}")
        });
    socket.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
    socket
        .write_all([ARRIVED_PREFIX, stem, "\n"].concat().as_bytes())
        .unwrap_or_else(|error| {
            panic!("exact-fault hook cannot signal arrival at {stem}: {error}")
        });
    let mut reply = String::new();
    let deadline = Instant::now() + gate.wait;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "exact-fault hook timed out at {stem} after {:?} without a release",
            gate.wait
        );
        socket
            .set_read_timeout(Some(remaining.min(IO_TIMEOUT)))
            .unwrap();
        let mut byte = [0_u8; 1];
        match socket.read(&mut byte) {
            Ok(0) => panic!("exact-fault hook lost the test channel at {stem} before a release"),
            Ok(_) => {
                reply.push(byte[0] as char);
                if reply.ends_with('\n') {
                    break;
                }
                if reply.len() > 64 {
                    panic!("exact-fault hook received a malformed reply at {stem}");
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(error) => {
                panic!("exact-fault hook cannot read the test channel at {stem}: {error}")
            }
        }
    }
    assert!(
        reply.trim_end() == RELEASE_LINE.trim_end(),
        "exact-fault hook received an unexpected reply at {stem}"
    );
}
