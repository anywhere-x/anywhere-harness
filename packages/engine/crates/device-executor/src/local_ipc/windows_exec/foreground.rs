use std::{
    io::{self, Read},
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use anywhere_device_job_windows::{self as job, Program};

use super::super::{exec_control::{Execution, windows::ForegroundOutput}, powershell_rules::launch_arguments};
use super::{Ceiling, Exec, Refusal, TERMINATE_LIMIT, TICK, admit, environment, exit_fact::ExitFact};

/// How long buffered output may still arrive after the leader has exited.
/// A bound, not a fixed wait: the loop returns the moment the pipe closes.
const DRAIN_GRACE: Duration = Duration::from_millis(200);

/// The live tree's `ExitFact`, projected for a public signature.
///
/// `ExitFact` itself is crate-visible, so it may not appear in this module's
/// public return type. These three accessors are exactly its three, in the
/// same order and with the same meaning — including `128 + signal` never
/// arising on Windows, where `signal` is always `None`.
///
/// # Reading `shown_code`
///
/// The code is reported exactly as the host gave it. It is **not** a value to
/// compare across operating systems: a POSIX timeout shows `137`, a Windows
/// Job termination shows the code this seam set. Whether a run timed out is a
/// separate, deterministic fact (`Foreground::timed_out`), and `outcome` folds
/// the two so a caller never has to interpret an internal ending code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ending {
    fact: Option<ExitFact>,
}

impl Ending {
    fn of(fact: ExitFact) -> Self {
        Self { fact: Some(fact) }
    }

    /// An ending the device could not observe: the tree was terminated but no
    /// exit code could be read. Never reported as success.
    ///
    /// `pub(super)` so `windows_exec::tests` (a sibling of this module) can
    /// state the rule it carries; `outcome` below is the production reader.
    pub(super) fn unreported() -> Self {
        Self { fact: None }
    }

    /// The code the public frames show as `exit_code`.
    pub fn shown_code(self) -> Option<i32> {
        self.fact.and_then(ExitFact::shown_code)
    }

    /// The POSIX signal that ended the process. Always `None` on Windows.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn signal(self) -> Option<i32> {
        self.fact.and_then(ExitFact::signal)
    }

    /// Whether the process returned a success status.
    pub fn success(self) -> bool {
        self.fact.is_some_and(ExitFact::success)
    }
}

/// The finished foreground command, with the live tree's `exec` result keys.
#[derive(Clone, Debug)]
pub struct Foreground {
    /// The shared exit fact.
    pub ending: Ending,
    /// The output kept, up to the request's limit.
    pub output: Vec<u8>,
    /// Whether any output byte was dropped by the limit.
    pub truncated: bool,
    /// Whether the budget ran out. A fact about the budget, not a claim that
    /// the stop succeeded — the ending is what shows that.
    pub timed_out: bool,
}

impl Foreground {
    /// The `outcome` the live tree's `exec` result reports: `completed` only
    /// when the process succeeded and the budget was not exhausted.
    pub fn outcome(&self) -> &'static str {
        if self.ending.success() && !self.timed_out {
            "completed"
        } else {
            "failed"
        }
    }

    /// The live tree's `backgrounded` key. Always `false` here: this seam only
    /// serves the strictly foreground, non-interactive case, so the live tree
    /// never hands a run to it when `background_on_budget` could apply.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn backgrounded(&self) -> bool {
        false
    }

    /// The output as text, as the live tree renders `output`.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.output).into_owned()
    }
}

/// Why a run produced no `Foreground`. The three cases carry different
/// certainty, so they are not collapsed into one string.
pub enum Failed {
    /// The request is structurally unacceptable; nothing was created.
    Refused(Refusal),
    /// The start itself failed; nothing ran.
    NotStarted(super::Fault),
    /// Something ran and the result is not known.
    Unconfirmed(&'static str),
}

impl Failed {}

/// Output collected so far, shared between the reader thread and the poll
/// loop. One mutex, held only for a single append.
#[derive(Default)]
pub(super) struct Capture {
    pub(super) bytes: Vec<u8>,
    pub(super) truncated: bool,
    /// Set by the reader when the pipe reached EOF or the read failed, so the
    /// loop can tell "no more output is coming" from "nothing yet".
    pub(super) ended: bool,
    /// Set once a hand-over happens: the foreground limit no longer applies
    /// (the foreground is done with this output), and the reader keeps the
    /// newest [`HANDED_BYTES`] instead — the background owner's own window,
    /// so no byte the owner would have kept is dropped on its behalf.
    handed_over: bool,
}

/// How many of the newest bytes the reader keeps once a tree was handed over.
/// The background process owner's window; the two must move together.
const HANDED_BYTES: usize = 1024 * 1024;

impl Capture {
    pub(super) fn append(&mut self, chunk: &[u8], limit: usize) {
        if self.handed_over {
            self.bytes.extend_from_slice(chunk);
            let excess = self.bytes.len().saturating_sub(HANDED_BYTES);
            if excess > 0 {
                self.bytes.drain(..excess);
            }
            return;
        }
        let room = limit.saturating_sub(self.bytes.len());
        if chunk.len() > room {
            self.truncated = true;
            self.bytes.extend_from_slice(&chunk[..room]);
        } else {
            self.bytes.extend_from_slice(chunk);
        }
    }
}

/// Read the output pipe until it closes, appending under the byte limit.
///
/// Runs on one thread so a flooding child never blocks on a full pipe. The
/// thread is detached: a descendant may still hold the pipe after the leader
/// exits, and the parent must never join it. When the parent drops its last
/// `Arc`, the thread's next lock fails and the thread ends.
fn pump(mut output: job::Output, capture: Arc<Mutex<Capture>>, limit: usize, observation: Option<Arc<ForegroundOutput>>) {
    let mut chunk = [0u8; 8192];
    loop {
        match output.read(&mut chunk) {
            Ok(0) => break,
            Ok(count) => {
                match capture.lock() {
                    Ok(mut guard) => guard.append(&chunk[..count], limit),
                    Err(_) => break,
                }
                if let Some(observation) = &observation {
                    let _ = observation.append(&chunk[..count]);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    if let Ok(mut guard) = capture.lock() {
        guard.ended = true;
    }
}

/// Turn "the leader has ended" into the shared fact. A leader whose code
/// cannot be read is an unreported ending, never a success.
///
/// On Windows `ExitStatus::from_raw` builds a status from exactly the Job's
/// `u32` code, and `signal()` on it is always `None`, so the shared
/// `exit_fact::of_status` reads it with no Windows branch: the same path the
/// POSIX Shell, process log and PTY already use.
pub(super) fn ending_of(code: Option<u32>) -> Ending {
    use std::os::windows::process::ExitStatusExt;
    code.map(|code| Ending::of(super::exit_fact::of_status(std::process::ExitStatus::from_raw(code))))
        .unwrap_or_else(Ending::unreported)
}

/// Terminate the whole tree and confirm it is gone. An unconfirmed stop is
/// reported as such; it is never folded into a result.
fn stop(tree: &job::Tree) -> Result<(), Failed> {
    tree.terminate(TERMINATE_LIMIT)
        .map_err(|error| match error {
            job::Unconfirmed::CallFailed { step, .. } => Failed::Unconfirmed(step),
            job::Unconfirmed::TimedOut => Failed::Unconfirmed("terminate_timed_out"),
        })
}

/// What [`run_or_hand_over`] ends with.
pub enum Handed {
    /// The command ended in the foreground: it exited, or its budget ran out
    /// and it was stopped.
    Foreground(Foreground),
    /// The budget ran out with `keep_on_budget` set: the tree is **still
    /// running and un-enrolled**, and its `Tree` together with the reader's
    /// shared output buffer are handed to the caller. The caller now owns the
    /// tree's life: it enrolls it (DV-07) or reclaims it, and must do one.
    /// `captured` is what the foreground read before its budget ran out —
    /// the prefix the caller is told about, as POSIX reports it.
    Budget {
        tree: job::Tree,
        captured: Captured,
        prefix: Vec<u8>,
        truncated: bool,
        reason: &'static str,
    },
}

/// The foreground reader's shared output, handed over with a tree the caller
/// keeps past its budget. The reader keeps appending to it until the pipe
/// ends; the owner that takes the tree over reads what has arrived so far
/// and keeps reading, through [`Captured::take_new`].
#[derive(Clone)]
pub struct Captured {
    buffer: Arc<Mutex<Capture>>,
}

impl Captured {
    /// Take over the reader's buffer for a handed-over tree. From here the
    /// reader keeps the newest bytes rather than enforcing the foreground
    /// limit; the bytes the foreground already read are cleared, since the
    /// foreground reported them itself.
    fn hand_over(buffer: &Arc<Mutex<Capture>>) -> (Self, Vec<u8>, bool) {
        let mut guard = buffer.lock().unwrap_or_else(|error| error.into_inner());
        guard.handed_over = true;
        let prefix = std::mem::take(&mut guard.bytes);
        let truncated = guard.truncated;
        drop(guard);
        (Self { buffer: Arc::clone(buffer) }, prefix, truncated)
    }

    /// The bytes captured since the last call, and whether the reader has
    /// reached the end of the pipe.
    pub fn take_new(&self) -> (Vec<u8>, bool) {
        match self.buffer.lock() {
            Ok(mut guard) => (std::mem::take(&mut guard.bytes), guard.ended),
            Err(_) => (Vec::new(), true),
        }
    }
}

/// Run one foreground command; on a spent budget either stop the tree
/// (`keep_on_budget == false`) or hand it over
/// still running (`true`), so the caller can move it to the background
/// instead of ending it.
///
/// The hand-over is the one path where a `Tree` leaves this module alive. It
/// is returned, not dropped: a `Tree` has no `Drop`, so the caller is the one
/// who decides between enrollment and reclamation, and nothing is left
/// running by omission.
#[allow(clippy::type_complexity)]
pub fn run_or_hand_over(
    program: &Path,
    trusted: &[(String, String)],
    exec: &Exec,
    ceiling: &Ceiling,
    cancelled: &dyn Fn() -> bool,
    keep_on_budget: bool,
    execution: Option<&Execution<'_>>,
    launch: impl FnOnce(&Program<'_>) -> Result<job::Started, super::Fault>,
) -> Result<Handed, Failed> {
    admit(exec, ceiling, trusted).map_err(Failed::Refused)?;
    let arguments = launch_arguments(Some(&exec.command))
        .map_err(|_| Failed::Refused(Refusal::EmptyCommand))?;
    let merged = environment(trusted, &exec.environment);
    let cwd = Path::new(&exec.cwd);
    let program = Program {
        program,
        arguments,
        directory: cwd,
        environment: merged,
    };

    let job::Started { tree, output } = launch(&program).map_err(Failed::NotStarted)?;

    // From here every exit path keeps or reclaims the tree explicitly:
    // `job::Tree` has no `Drop`, so letting it fall out of scope would leave a
    // live command behind. The paths are: the leader ended (leave the tree as
    // the command left it, matching the POSIX capture loop), the budget ran
    // out (terminate the whole tree, or hand it over still running), or the
    // caller cancelled (terminate).
    //
    // One reader thread keeps the pipe drained so a flooding child never
    // blocks on a full pipe; the POSIX capture loop avoids the same hazard
    // with non-blocking reads. Output arrives under a shared, bounded buffer.
    //
    // The reader starts before the loop on every path: a child that fills the
    // pipe with nobody reading it blocks on the write and never reaches its
    // own exit or the budget. On a hand-over the pipe therefore cannot be
    // handed over unread — the caller receives the reader's shared buffer
    // instead, and keeps reading from it (see [`Handed::Budget`]).
    let limit = exec.max_output_bytes;
    let capture = Arc::new(Mutex::new(Capture::default()));
    {
        let capture = Arc::clone(&capture);
        // Detached on purpose: the handle is never joined. A descendant may
        // hold the pipe after the leader exits, and the Device must not wait
        // on that. The reader ends when the writer closes or its lock fails.
        let observation = execution.and_then(Execution::shared_output);
        thread::spawn(move || pump(output, capture, limit, observation));
    }

    let deadline = Instant::now() + exec.timeout;
    let reason = loop {
        if cancelled() {
            // The tree is stopped before reporting; the shared capture is
            // dropped by the return, which is all a blocked reader needs.
            stop(&tree)?;
            return Err(Failed::Unconfirmed("cancelled_before_exit"));
        }
        let finished = if tree.requires_tree_completion() {
            match tree.tree_gone() {
                Ok(finished) => finished,
                Err(_) => {
                    let _ = stop(&tree);
                    return Err(Failed::Unconfirmed("sandbox_job_state_unavailable"));
                }
            }
        } else {
            tree.leader_exited()
        };
        if finished {
            break None;
        }
        let (limit, reason) = match execution.and_then(Execution::deadline) {
            Some(inbox) if inbox < deadline => (inbox, "inbox"),
            _ => (deadline, "budget"),
        };
        if Instant::now() >= limit {
            break Some(reason);
        }
        thread::sleep(TICK);
    };
    let timed_out = reason.is_some();

    if let Some(reason) = reason.filter(|_| keep_on_budget) {
        // The budget ran out and the caller asked to keep the command: hand
        // the tree over as it is. The leader is known not to have exited (the
        // loop just saw so) and the reader is still draining the pipe into
        // the shared buffer. Both go to the caller, who now owns the tree's
        // life. The bytes the foreground read so far are handed over as the
        // caller-visible prefix and cleared from the reader's buffer, which
        // from here keeps the background owner's window instead of the
        // foreground's limit.
        let (captured, prefix, truncated) = Captured::hand_over(&capture);
        return Ok(Handed::Budget {
            tree,
            captured,
            prefix,
            truncated,
            reason,
        });
    }
    if timed_out {
        // The budget ran out: stop the whole tree, then read the ending it
        // settled on. A stop that could not be confirmed leaves the result
        // unknown.
        stop(&tree)?;
    } else {
        // The leader ended. Give buffered output a bounded chance to arrive,
        // then stop looking: a descendant may still hold the pipe.
        let until = Instant::now() + DRAIN_GRACE;
        while !is_ended(&capture) && Instant::now() < until {
            thread::sleep(TICK);
        }
    }

    let ending = ending_of(tree.exit_code());
    let Capture {
        bytes, truncated, ..
    } = Arc::try_unwrap(capture)
        .map(|mutex| mutex.into_inner().unwrap_or_default())
        .unwrap_or_else(|shared| {
            let mut guard = shared.lock().expect("capture mutex");
            std::mem::take(&mut *guard)
        });

    Ok(Handed::Foreground(Foreground {
        ending,
        output: bytes,
        truncated,
        timed_out,
    }))
}

fn is_ended(capture: &Mutex<Capture>) -> bool {
    capture.lock().map(|guard| guard.ended).unwrap_or(true)
}
