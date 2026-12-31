//! The Windows owner of commands promoted to the background by `exec`.
//!
//! # What this is
//!
//! The POSIX owner (`process.rs`) owns every background process the private
//! Local binding started: it hands out the `process_id`, keeps the last part
//! of the output, answers `status`, `log`, `wait` and `terminate` for it, and
//! decides — from the one fact it was given at enrollment, **managed or not**
//! — whether a Runtime shutdown reclaims the tree (DV-07). This module is the
//! same owner over a Windows Job. The contract answers are the same shapes
//! with the same texts, so a caller cannot tell from a frame which host
//! answered — except where the host's own facts differ, listed under "What
//! differs" below.
//!
//! # Shared, not copied
//!
//! * **The launch.** `device-job-windows::job::launch`, the one
//!   `CreateProcessW` the Device reaches: the tree is in its Job before any
//!   caller code runs, stdin is already at EOF, and stdout carries stderr.
//!   The interpreter and its trusted environment are the ones
//!   `windows_exec::Selected` probed, so a background process and a
//!   foreground `exec` on one host can never run two different programs.
//! * **The ending.** `exit_fact::of_status(ExitStatus::from_raw(code))`, the
//!   same fact the POSIX process log, the PTY and the Windows `exec` read.
//! * **The bounds.** Each number below is the POSIX owner's own number,
//!   restated here because `process.rs` does not compile on Windows. The two
//!   must move together; a test pins them.
//!
//! # Managed, stated once
//!
//! The Device owns reclamation for commands handed off when their budget
//! expires or an inbox message requests a yield (DV-07). The startup probe
//! also enrolls its own short-lived test command to verify this registry.
//!
//! # What differs from POSIX, stated plainly
//!
//! * **No disk log.** POSIX writes a byte-addressable disk copy under
//!   `<root>/process-logs` and reports its path as `log_path`. That writer
//!   (`process_log.rs`) is built on `openat`, `O_EXCL` and inode identity,
//!   none of which exist here, and porting it is not this batch's. Output is
//!   kept in memory only (the last 1 MiB) and `log_path` is reported as the
//!   empty string — the same answer the POSIX owner gives when it cannot open
//!   a log, so a caller already handles it. `log_complete` is `false` for the
//!   same reason: there is no complete disk copy to vouch for.
//! * **The exit code of a stopped tree.** POSIX kills the group and shows
//!   `137`. Here it is the code the Job termination sets (`1`), shown as
//!   observed and not a number to compare across operating systems; the
//!   `terminated` flag is what says the Device stopped it.
//! * **A natural exit is found by polling**, every 15 ms, rather than by a
//!   wait that returns when the child ends. A `status` asked inside that
//!   window still says `running`, as it can on POSIX inside its own tick.
//! * **A descendant that keeps writing after the leader exits** does not hold
//!   the result: the output is closed `DRAIN` after the leader's exit, and
//!   the reader thread is detached. POSIX drains the same way.
//! * **A managed tree whose leader left a descendant ends `lost`**, with no
//!   exit code. POSIX ends it `exited` with the leader's code and only marks
//!   the group unverified for shutdown, its record carrying that mark apart
//!   from the end; here the end is the one fact a record has, so the mark is
//!   the end. Both hosts report the shutdown cleanup as unverified, and
//!   neither kills the descendant.
//!
//! No `unsafe` here: everything is the Job crate's public safe API.

use std::{
    collections::HashMap,
    io::{Read, Write},
    os::windows::process::ExitStatusExt,
    path::Path,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use anywhere_device_job_windows as job;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use super::{
    Fault, files,
    process_end::{
        End, EndState, check_observation, epoch_seconds, invalid_cursor, not_found,
        termination_fields,
    },
    terminal_stream::Wake,
    valid_id,
    windows_exec::{Captured, Handed, Selected, WindowsShell},
};

/// Every process operation the private Local binding serves once the command
/// host exists. The same list the POSIX owner declares.
pub(super) const OPERATIONS: &[&str] = &[
    "process.status",
    "process.log",
    "process.wait",
    "process.terminate",
];

// The owner's bounds. Each is the POSIX owner's own number, restated here
// because `process.rs` does not compile on Windows; the two must move
// together.
/// Background processes one Device keeps records for at once.
/// How many bytes of one process's output are kept in memory.
const LIVE_BYTES: usize = 1024 * 1024;
/// The largest one `process.log` read.
const MAX_READ: usize = 256 * 1024;
/// The longest one `process.log` may wait for output.
const MAX_WAIT_MS: u64 = 30_000;
/// How often a worker looks at the leader's exit.
const TICK: Duration = Duration::from_millis(15);
/// How long buffered output may still arrive after the leader has exited.
const DRAIN: Duration = Duration::from_millis(350);
/// How long a terminate gets to confirm the whole tree is gone.
const STOP_LIMIT: Duration = Duration::from_secs(2);
/// How long `terminate` waits for the worker to publish the end.
const STOP_REPLY_LIMIT: Duration = Duration::from_secs(4);
/// How long shutdown gives every managed tree to confirm it is gone.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(4);
/// How long the pump gets to reach EOF after the tree is gone.
const PUMP_LIMIT: Duration = Duration::from_secs(2);
/// How long the DV-07 probe may take.
const PROBE_LIMIT: Duration = Duration::from_secs(30);
/// The reader chunk. A larger read only holds the view lock longer.
const CHUNK: usize = 16 * 1024;

type Recheck<'a> = &'a dyn Fn() -> Result<(), Fault>;

/// The private Local binding consults no host directory policy, so nothing is
/// denied beyond the request. Kept as a value so every operation has the
/// `recheck` step at the same place the POSIX owner has it.
const LOCAL_RECHECK: Recheck<'static> = &|| Ok(());

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(test)]
struct StartParams {
    root: String,
    cwd: String,
    command: String,
    #[serde(default, deserialize_with = "files::present")]
    note: Option<String>,
    #[serde(default)]
    env: std::collections::BTreeMap<String, String>,
    policy: Policy,
}

#[cfg(test)]
use super::{sandbox::Policy, windows_exec::Ceiling};
use super::sandbox::windows::{self as windows_sandbox, Scope};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProcessParams {
    process_id: String,
    #[serde(default, deserialize_with = "files::present")]
    original_runtime_instance_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogParams {
    process_id: String,
    offset: u64,
    max_bytes: usize,
    wait_ms: u64,
    follow: bool,
}

/// Who a hand-over to the background owner belongs to: the binding's closed
/// flag and the caller the handed-over process keeps belonging to. Split out
/// of [`Launch`] because the Windows `exec` host hands a tree over without
/// launching it, and needs only these two — never the launch's own
/// admission hook.
#[derive(Clone, Copy)]
pub(super) struct Handover<'a> {
    pub(super) closed: &'a Arc<AtomicBool>,
    pub(super) subject: Option<&'a str>,
}

/// What a launch needs from the binding beyond the request: the flag that
/// says the host's input ended, the synchronous admission hook, the
/// request's cancellation, and who the caller is. The same four the Windows
/// terminal registry carries beside its own launch.
///
/// `subject` is the caller's verified identity as a transport-authenticated
/// binding derived it, or `None` for the private Local binding. The process
/// is owned by whoever started it; every later operation on it is answered
/// only for that same owner.
pub(super) struct Launch<'a> {
    pub(super) closed: &'a Arc<AtomicBool>,
    pub(super) recheck: Recheck<'a>,
    pub(super) cancelled: &'a dyn Fn() -> bool,
    pub(super) subject: Option<&'a str>,
}

impl Launch<'_> {
    /// The private Local binding's launch: it configures no host directory
    /// policy, so its recheck admits, and its processes belong to no
    /// transport subject.
    pub(super) fn local<'a>(
        closed: &'a Arc<AtomicBool>,
        cancelled: &'a dyn Fn() -> bool,
    ) -> Launch<'a> {
        Launch {
            closed,
            recheck: LOCAL_RECHECK,
            cancelled,
            subject: None,
        }
    }

    /// What a foreground `exec` that may hand its tree over to the
    /// background owner needs from this launch: the closed flag and the
    /// owner, and nothing of the launch's own admission.
    pub(super) fn handover(&self) -> Handover<'_> {
        Handover { closed: self.closed, subject: self.subject }
    }
}

/// One process observation: a cursor over a process's output, owned by the
/// caller that opened it. The POSIX `process_stream::Cursor`, over the
/// Windows owner's own output window.
///
/// Cancelling a cursor does not change the process owner or touch the tree.
struct Cursor {
    id: String,
    owner: String,
    /// The record this cursor reads. Shared with the registry, so the
    /// registry may retire its own reference and the cursor still reads.
    target: Arc<Record>,
    offset: u64,
    max_bytes: usize,
    seq: u64,
}

/// Every process observation the owner serves, keyed by `stream_id`.
#[derive(Default)]
pub(super) struct Streams(Mutex<HashMap<String, Cursor>>);

/// Background processes one Device keeps observation cursors for at once.
/// The POSIX owner's own figure.
/// The largest one event a cursor hands the caller. The POSIX figure.
const EVENT_BYTES: usize = 16 * 1024;

#[derive(Default)]
pub(super) struct Processes {
    registry: Mutex<Registry>,
    /// Every observation cursor opened on this owner's processes. Held here,
    /// beside the records, so a cursor outlives the registry's own reference
    /// to its record and is cleared with the owner.
    streams: Streams,
}

#[derive(Default)]
struct Registry {
    records: HashMap<String, Arc<Record>>,
    /// Managed trees whose reclamation shutdown could not confirm.
    unverified: u64,
    closed: bool,
}

/// One owned tree and everything the contract says about it. Shared between
/// the registry and the operations that answer for it, so a long `wait`
/// never holds the registry lock.
struct Record {
    view: Mutex<View>,
    changed: Condvar,
    /// The one fact enrollment decides: whether the Device owes reclamation.
    managed: bool,
    wall_start: f64,
    monotonic_start: Instant,
    /// Set by `terminate` and by shutdown; read by the worker every tick.
    stop: Arc<AtomicBool>,
    /// Set when the host's input ended; read by the worker every tick.
    closing: Arc<AtomicBool>,
    worker: Mutex<Option<JoinHandle<()>>>,
    /// Who started this process: the caller's verified identity as a
    /// transport-authenticated binding derived it, or `None` for the private
    /// Local binding. Every later operation is answered only for the same
    /// owner; another caller is told the process was not found, never that
    /// it exists.
    subject: Option<Box<str>>,
}

#[derive(Default)]
struct View {
    bytes: Vec<u8>,
    next_offset: u64,
    end: Option<End>,
    waiters: HashMap<String, Wake>,
}

impl View {
    fn base(&self) -> u64 {
        self.next_offset.saturating_sub(self.bytes.len() as u64)
    }

    fn append(&mut self, chunk: &[u8]) -> Option<HashMap<String, Wake>> {
        if self.end.is_some() {
            return None;
        }
        self.next_offset = self.next_offset.saturating_add(chunk.len() as u64);
        self.bytes.extend_from_slice(chunk);
        let excess = self.bytes.len().saturating_sub(LIVE_BYTES);
        if excess > 0 {
            self.bytes.drain(..excess);
        }
        Some(std::mem::take(&mut self.waiters))
    }
}

/// One launched tree, handed to [`Processes::enroll`] by whoever launched it.
pub(super) struct Started {
    pub(super) tree: job::Tree,
    /// Where the output comes from: a pipe this owner reads, or a buffer the
    /// foreground `exec`'s reader is already filling.
    pub(super) output: Output,
    pub(super) prefix: Vec<u8>,
    pub(super) wall_start: SystemTime,
    pub(super) monotonic_start: Instant,
}

/// The two places a background process's output can come from. Sealed here so
/// the two lifetimes cannot be mixed: a pipe has exactly one reader, and a
/// handed-over tree's pipe already has one.
pub(super) enum Output {
    /// The pipe of a tree this owner launched; this owner starts its reader.
    Pipe(job::Output),
    /// The shared buffer of a foreground reader that is still draining the
    /// pipe of a tree handed over past its budget. This owner never touches
    /// the pipe; it reads what the reader has appended.
    Handed(Captured),
}

impl Record {
    fn lock(&self) -> MutexGuard<'_, View> {
        self.view.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn wait<'a>(
        &'a self,
        view: MutexGuard<'a, View>,
        deadline: Option<Instant>,
    ) -> MutexGuard<'a, View> {
        let wait = deadline.map_or(TICK, |deadline| {
            deadline.saturating_duration_since(Instant::now()).min(TICK)
        });
        self.changed
            .wait_timeout(view, wait)
            .unwrap_or_else(|error| error.into_inner())
            .0
    }

    fn worker(&self) -> MutexGuard<'_, Option<JoinHandle<()>>> {
        self.worker
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Publish the end once, and wake every waiter. A second call changes
    /// nothing: the first ending is the fact.
    fn finish(&self, state: EndState, code: Option<i32>, observed: Option<(SystemTime, Instant)>) {
        let waiters = {
            let mut view = self.lock();
            if view.end.is_none() {
                view.end = Some(End {
                    state,
                    code,
                    observed,
                    retired: Instant::now(),
                });
            }
            std::mem::take(&mut view.waiters)
        };
        wake_all(waiters);
    }
}

impl Streams {
    /// Open one observation on `record`'s output, owned by `owner`. The
    /// cursor starts at `params.offset`; an offset past the output is
    /// refused before anything is registered.
    fn open(&self, owner: Option<&str>, params: LogParams, target: Arc<Record>) -> Result<Value, Fault> {
        let next = target.lock().next_offset;
        if params.offset > next {
            return Err(invalid_cursor());
        }
        let owner = owner.ok_or_else(|| files::unsupported(
            "Process follow is unavailable on this Device binding",
        ))?;
        let mut streams = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| unavailable())?;
        let id = format!("proc-observation-{:032x}", u128::from_be_bytes(nonce));
        if streams.contains_key(&id) {
            return Err(unavailable());
        }
        let base = target.lock().base();
        streams.insert(id.clone(), Cursor {
            id: id.clone(),
            owner: owner.to_owned(),
            target,
            offset: params.offset,
            max_bytes: params.max_bytes.min(EVENT_BYTES),
            seq: 0,
        });
        Ok(json!({"mode":"follow", "process_id":params.process_id, "stream_id":id,
            "base_offset":base.max(params.offset), "next_offset":next}))
    }

    /// One step of the cursor `id`, when it is `owner`'s. `None` when there is
    /// no such observation of `owner`'s; `Some(Ok(None))` when nothing is
    /// ready yet and the wake is armed.
    fn next(&self, id: &str, owner: &str, wake: Option<&Wake>) -> Option<Result<Option<Value>, Fault>> {
        let mut streams = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let cursor = streams.get_mut(id).filter(|cursor| cursor.owner == owner)?;
        match cursor.read(wake) {
            Ok(Some(event)) => {
                if event["kind"] == "end" {
                    streams.remove(id);
                }
                Some(Ok(Some(event)))
            }
            Ok(None) => Some(Ok(None)),
            Err(fault) => {
                streams.remove(id);
                Some(Err(fault))
            }
        }
    }

    /// Retire the cursor `id` when it is `owner`'s. The process is untouched.
    fn cancel(&self, id: &str, owner: &str) -> Option<Value> {
        let mut streams = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        streams.get(id).filter(|cursor| cursor.owner == owner)?;
        streams.remove(id);
        Some(json!({"stream_id":id,"observation":"cancelled","resource_effect":"none"}))
    }

    fn clear(&self) {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clear();
    }
}

impl Cursor {
    /// Read one event's worth from the target's output window. The waiter is
    /// armed under the output lock, so a publication either precedes this
    /// sample or wakes this exact cursor; a cursor that has data to read, or
    /// one whose process has ended, takes its waiter out again.
    fn read(&mut self, wake: Option<&Wake>) -> Result<Option<Value>, Fault> {
        let mut view = self.target.lock();
        let chunk = read_window(&view, self.offset, self.max_bytes)?;
        if chunk.base == self.offset
            && chunk.bytes.is_empty()
            && view.end.is_none()
            && let Some(wake) = wake
        {
            view.waiters.insert(self.id.clone(), Arc::clone(wake));
        } else {
            view.waiters.remove(&self.id);
        }
        let end = view.end;
        drop(view);
        Ok(self.event(chunk, end))
    }

    /// The one event this read produced: a gap when the window has moved
    /// past the cursor, data when there are bytes, and the end when the
    /// output is exhausted and the process has ended.
    fn event(&mut self, chunk: Chunk, end: Option<End>) -> Option<Value> {
        let seq = (self.seq + 1).to_string();
        let id = &self.id;
        let event = if self.offset < chunk.base {
            self.offset = chunk.base;
            json!({"stream_id":id,"seq":seq,"kind":"gap","base_offset":chunk.base,"next_offset":chunk.base})
        } else if !chunk.bytes.is_empty() {
            self.offset = chunk.next();
            json!({"stream_id":id,"seq":seq,"kind":"data","base_offset":chunk.base,
                "next_offset":self.offset,"data_b64":STANDARD.encode(&chunk.bytes)})
        } else {
            let end = end?;
            json!({"stream_id":id,"seq":seq,"kind":"end","state":end.state.label(),"exit_code":end.code})
        };
        self.seq += 1;
        Some(event)
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        self.target.lock().waiters.remove(&self.id);
    }
}

fn unavailable() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "Process observation identity is unavailable")
}

impl Processes {
    /// Establish that this host can run a background process through the
    /// whole chain (DV-07 on Windows): start a tree in a Job, read its output,
    /// and see it exit with its own code. Every step is a real call; a host
    /// where any one fails serves no process operation. The probe's command
    /// ends at once and leaves nothing behind, and its record is unmanaged,
    /// so the Job is not asked to be empty: that question is the managed
    /// record's (`drive`), and the probe's tree holds nothing to find.
    pub(super) fn probe(
        selected: &Selected,
        cancelled: &dyn Fn() -> bool,
    ) -> bool {
        let request = StartRequest {
            cwd: probe_cwd(selected),
            command: "Write-Output 'anywhere-process-probe'".to_owned(),
            environment: Vec::new(),
        };
        let Ok(started) = launch(selected, &request, Scope::Bare, LOCAL_RECHECK, cancelled) else {
            return false;
        };
        // The `Tree` goes to the worker with the record and is read nowhere
        // else: the record the owner keeps holds no handle, by design, so the
        // probe reads the end — the leader's exit and its code, which is all
        // the worker asks of an unmanaged tree — from the record.
        let probe_gone = Arc::new(AtomicBool::new(false));
        let processes = Processes::default();
        let Ok(id) = processes.enroll(started, false, &probe_gone, None) else {
            return false;
        };
        let record = {
            let registry = processes.lock();
            registry.records.get(&id).cloned()
        };
        let Some(record) = record else {
            return false;
        };
        let deadline = Instant::now() + PROBE_LIMIT;
        let (state, code, bytes) = loop {
            let end = record.lock().end;
            if let Some(end) = end {
                let view = record.lock();
                break (end.state, end.code, view.bytes.clone());
            }
            if Instant::now() >= deadline || cancelled() {
                let _ = processes.finish();
                return false;
            }
            thread::sleep(TICK);
        };
        // An ended unmanaged tree is released by `finish`, which confirms
        // nothing about it, so `cleaned` holds by construction here. The
        // probe's record is bare and unmanaged: its worker published `Exited`
        // on the leader's exit alone and never asked the Job, which only a
        // managed record does (`drive`). The probe's command starts nothing,
        // so the leader's exit is its tree's end; the Job-empty question for
        // a managed tree is covered by the on-host tests instead.
        let cleaned = processes.finish();
        state == EndState::Exited
            && code == Some(0)
            && String::from_utf8_lossy(&bytes).contains("anywhere-process-probe")
            && cleaned
    }

    /// Open one background process on the host's fixed interpreter. `shell`
    /// is the command host the registry was built beside: it supplies both the
    /// `Selected` the launch runs and the bounds the request is checked
    /// against, so a background process is bounded and launched exactly as an
    /// `exec`.
    #[cfg(test)]
    fn start(
        &self,
        raw: &RawValue,
        shell: &WindowsShell,
        host: Launch<'_>,
    ) -> Result<Value, Fault> {
        let Launch {
            closed,
            recheck,
            cancelled,
            subject,
        } = host;
        let params: StartParams = files::parse(raw)?;
        if params.note.as_deref().is_some_and(|note| note.chars().nth(1024).is_some()) {
            return Err(files::invalid(
                "Local process note is outside the contract bounds",
            ));
        }
        let scope = params.policy.windows_scope(&params.root, shell.sandbox.verified())?;
        let request = StartRequest {
            cwd: canonical_cwd(&params.root, &params.cwd)?,
            command: params.command,
            environment: params.env.into_iter().collect(),
        };
        admit(&request, &WindowsShell::ceiling(), &shell.selected().environment)?;
        if self.lock().closed {
            return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Device Runtime is closing"));
        }
        let started = launch(shell.selected(), &request, scope, recheck, cancelled)?;
        let id = self.enroll(started, false, closed, subject)?;
        Ok(json!({"process_id": id, "log_path": ""}))
    }

    /// Take a tree a foreground `exec` is moving to the background. Same
    /// enrollment as `start`, except that this tree is managed (DV-07): the
    /// Runtime that started it owes its reclamation. The prefix is the output
    /// the foreground already reported to its caller; the background log
    /// starts at the position that caller has already read, exactly as the
    /// POSIX handoff preserves its output positions.
    ///
    /// `subject` is the caller whose `exec` this was: the process keeps
    /// belonging to the caller that ran it, so its log, wait and terminate
    /// answer for that same one.
    pub(super) fn promote(
        &self,
        handed: Handed,
        wall_start: SystemTime,
        monotonic_start: Instant,
        handover: Handover<'_>,
    ) -> Result<String, Fault> {
        let Handed::Budget {
            tree,
            captured,
            prefix,
            ..
        } = handed
        else {
            return Err(unconfirmed("Local process enrollment or cleanup is unconfirmed"));
        };
        let started = Started {
            tree,
            output: Output::Handed(captured),
            prefix,
            wall_start,
            monotonic_start,
        };
        self.enroll(started, true, handover.closed, handover.subject)
    }

    fn enroll(
        &self,
        started: Started,
        managed: bool,
        closed: &Arc<AtomicBool>,
        subject: Option<&str>,
    ) -> Result<String, Fault> {
        let Started {
            tree,
            output,
            prefix,
            wall_start,
            monotonic_start,
        } = started;
        {
            let mut registry = self.lock();
            registry.prune();
            if registry.closed {
                drop(registry);
                return Err(reclaim_fault(&tree));
            }
        }
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| launch_failed())?;
        let id = format!("lp-{:032x}", u128::from_be_bytes(nonce));
        let record = Arc::new(Record {
            view: Mutex::new(View {
                next_offset: prefix.len() as u64,
                bytes: prefix,
                end: None,
                waiters: HashMap::new(),
            }),
            changed: Condvar::new(),
            managed,
            wall_start: epoch_seconds(wall_start),
            monotonic_start,
            stop: Arc::new(AtomicBool::new(false)),
            closing: Arc::clone(closed),
            worker: Mutex::new(None),
            subject: subject.map(Box::from),
        });
        let worker = spawn_worker(tree, output, Arc::clone(&record))?;
        *record.worker() = Some(worker);
        self.lock().records.insert(id.clone(), record);
        Ok(id)
    }

    /// Serve one operation on the private Local binding's processes: owned by
    /// no transport subject, and following is not served there (the Local
    /// channel has no observation lane for processes).
    pub(super) fn operate(
        &self,
        operation: &str,
        raw: &RawValue,
        runtime: &str,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        self.operate_inner(operation, raw, runtime, None, LOCAL_RECHECK, cancelled)
    }

    /// Serve one operation on a process `subject` owns, for a
    /// transport-authenticated binding. A process another caller started is
    /// not found from here — the same answer an unknown id gets — and a
    /// `follow` request opens an observation owned by that same caller.
    /// `recheck` runs after every local check and before anything is read,
    /// written or stopped.
    ///
    /// The parameter list is the POSIX owner's own `operate` plus the
    /// binding's re-check, so both hosts answer a process operation the same
    /// way.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn operate_authorized(
        &self,
        operation: &str,
        raw: &RawValue,
        runtime: &str,
        subject: &str,
        recheck: Recheck<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        self.operate_inner(operation, raw, runtime, Some(subject), recheck, cancelled)
    }

    /// `subject` is who the operation is for: `None` is the private Local
    /// binding, which owns no transport subject and reads no observation.
    #[allow(clippy::too_many_arguments)]
    fn operate_inner(
        &self,
        operation: &str,
        raw: &RawValue,
        runtime: &str,
        subject: Option<&str>,
        recheck: Recheck<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        if operation == "process.log" {
            let params: LogParams = files::parse(raw)?;
            if !(1..=MAX_READ).contains(&params.max_bytes) || params.wait_ms > MAX_WAIT_MS {
                return Err(files::invalid(
                    "Device process log request is outside the contract bounds",
                ));
            }
            let record = self.lookup(&params.process_id, subject)?;
            recheck()?;
            if params.follow {
                // The observation is owned by whoever owns the process. The
                // Local binding owns no transport subject, so it opens none.
                return self.streams.open(subject, params, record);
            }
            let deadline = Instant::now() + Duration::from_millis(params.wait_ms);
            let mut view = record.lock();
            while params.offset == view.next_offset
                && view.end.is_none()
                && Instant::now() < deadline
            {
                check_observation(cancelled)?;
                view = record.wait(view, Some(deadline));
            }
            check_observation(cancelled)?;
            let chunk = read_window(&view, params.offset, params.max_bytes)?;
            return Ok(log_fields(&params.process_id, chunk, &view));
        }
        let params: ProcessParams = files::parse(raw)?;
        super::check_original_runtime(params.original_runtime_instance_id.as_deref(), runtime)?;
        let record = self.lookup(&params.process_id, subject)?;
        recheck()?;
        match operation {
            "process.status" => {
                let view = record.lock();
                Ok(status_fields(&params.process_id, &view, &record))
            }
            "process.wait" => {
                let mut view = record.lock();
                loop {
                    check_observation(cancelled)?;
                    if let Some(end) = view.end {
                        return Ok(wait_fields(&params.process_id, Some(end), &record));
                    }
                    view = record.wait(view, None);
                }
            }
            "process.terminate" => {
                check_observation(cancelled)?;
                let mut view = record.lock();
                if let Some(end) = view.end {
                    return Ok(termination_fields(&params.process_id, Some(end), false));
                }
                record.stop.store(true, Ordering::Release);
                let deadline = Instant::now() + STOP_REPLY_LIMIT;
                while view.end.is_none() && Instant::now() < deadline {
                    if cancelled() {
                        return Err(unconfirmed(
                            "Local process termination acknowledgement was interrupted",
                        ));
                    }
                    view = record.wait(view, Some(deadline));
                }
                Ok(termination_fields(&params.process_id, view.end, true))
            }
            _ => Err(files::unsupported(
                "Local process operation is unavailable",
            )),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The record `id` names, when it is `subject`'s. Another caller's
    /// process is answered exactly as an unknown id: `PROCESS_NOT_FOUND`,
    /// never a hint that the id exists.
    fn lookup(&self, id: &str, subject: Option<&str>) -> Result<Arc<Record>, Fault> {
        if !valid_id(id) {
            return Err(files::invalid("Invalid Device process identity"));
        }
        let registry = self.lock();
        if registry.closed {
            return Err(Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device process owner closed",
            ));
        }
        registry
            .records
            .get(id)
            .filter(|record| record.subject.as_deref() == subject)
            .cloned()
            .ok_or_else(not_found)
    }

    /// One step of a process observation `subject` owns: read whatever is
    /// ready from the cursor, arming `wake` under the output lock when
    /// nothing is. `Ok(None)` leaves the wake armed; the caller owns the
    /// wait. An observation another caller opened is not found from here.
    pub(super) fn process_observation_step(
        &self,
        id: &str,
        subject: &str,
        wake: &Wake,
    ) -> Result<Option<Value>, Fault> {
        self.streams
            .next(id, subject, Some(wake))
            .unwrap_or_else(|| Err(Fault::rejected("PROCESS_NOT_FOUND", "Device process observation was not found")))
    }

    /// Retire a process observation `subject` owns, if there is one. `false`
    /// when there is not: nothing of another caller's is ever touched.
    pub(super) fn detach_process_observation(&self, id: &str, subject: &str) -> bool {
        self.streams.cancel(id, subject).is_some()
    }

    /// Every managed tree is stopped and its end awaited within a bound; an
    /// unmanaged tree is released: its worker sees `closing`, drops the
    /// un-enrolled `Tree`, and leaves the process running (DV-07). Returns
    /// whether every managed tree was confirmed gone.
    pub(super) fn finish(&self) -> bool {
        // Every observation cursor goes with the owner; a cursor's own drop
        // takes its waiter out of the record's set.
        self.streams.clear();
        let records: Vec<Arc<Record>> = {
            let mut registry = self.lock();
            registry.closed = true;
            registry.records.values().cloned().collect()
        };
        for record in &records {
            if record.managed {
                record.stop.store(true, Ordering::Release);
            }
        }
        let deadline = Instant::now() + SHUTDOWN_LIMIT;
        let mut verified = true;
        for record in &records {
            if !record.managed {
                continue;
            }
            let mut worker = record.worker();
            let Some(handle) = worker.take() else {
                continue;
            };
            // The worker publishes the end, then returns; the publication is
            // what is bounded here, and the join after it is prompt.
            loop {
                if record.lock().end.is_some() || Instant::now() >= deadline {
                    break;
                }
                thread::sleep(TICK);
            }
            let ended = record.lock().end;
            // A managed tree is confirmed gone when its worker published an
            // end it saw: `Stopped` by the stop above, or `Exited`, which
            // `drive` publishes for a managed record only after the Job
            // answered that it is empty. Only a `Lost` end — one the worker
            // could not confirm, a descendant the leader left included — or a
            // worker that never returned leaves the group unverified, as on
            // POSIX, where a managed group that is not absent after the reap
            // counts the same way.
            if ended.is_none_or(|end| !matches!(end.state, EndState::Stopped | EndState::Exited)) || handle.join().is_err() {
                verified = false;
            }
        }
        let mut registry = self.lock();
        registry.records.clear();
        if verified {
            return true;
        }
        registry.unverified = registry.unverified.saturating_add(1);
        let report = json!({
            "kind":"runtime_cleanup",
            "cleanup_status":"cleanup_unverified",
            "reason":"group_ownership_unverifiable",
            "unverified_groups":registry.unverified,
            "signals_sent":0,
        });
        let _ = writeln!(std::io::stderr().lock(), "{report}");
        false
    }
}

impl Registry {
    /// Drop ended records once their retention has passed. The ended record
    /// a waiter still holds stays readable through its `Arc`; only the
    /// registry's own reference goes.
    fn prune(&mut self) {
        self.records.retain(|_, record| {
            record.lock().end.is_none_or(|end| end.retired.elapsed() < RETIRE_AFTER)
        });
    }
}

impl Drop for Processes {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

/// Everything one launch is prepared from, after the frame was validated.
struct StartRequest {
    cwd: String,
    command: String,
    environment: Vec<(String, String)>,
}

/// The interpreter's own directory when DV-21's rules name one, as the
/// `exec` probe does; otherwise the account's temporary directory.
fn probe_cwd(selected: &Selected) -> String {
    super::powershell_rules::probe_directory(&selected.program)
        .or_else(|| std::env::temp_dir().into_os_string().into_string().ok())
        .unwrap_or_else(|| r"C:\".to_owned())
}

/// Check a request against the caller's own limits, before anything exists.
#[cfg(test)]
fn admit(
    request: &StartRequest,
    ceiling: &Ceiling,
    trusted: &[(String, String)],
) -> Result<(), Fault> {
    super::windows_exec::admit_command(Some(request.command.as_str()), ceiling)
        .map_err(|_| files::invalid("Invalid Local command text"))?;
    super::windows_exec::admit_environment(&request.environment, ceiling, trusted)
        .map_err(|_| files::invalid("Invalid Local command environment"))
}

#[cfg(test)]
fn canonical_cwd(root: &str, cwd: &str) -> Result<String, Fault> {
    if !Path::new(cwd).is_absolute() {
        return Err(files::invalid(
            "Local command cwd must be an absolute device path",
        ));
    }
    let cwd = files::target(root, cwd)?;
    let cwd = std::fs::canonicalize(&cwd)
        .map_err(|_| files::file_error(std::io::Error::from(std::io::ErrorKind::NotFound)))?;
    if !cwd.is_dir() {
        return Err(Fault::rejected(
            "NOT_A_DIRECTORY",
            "Local command cwd is not a directory",
        ));
    }
    super::windows_exec::powershell_directory(&cwd)
}

/// Launch a command for the process owner probe and its fixtures.
fn launch(
    selected: &Selected,
    request: &StartRequest,
    scope: Scope,
    recheck: Recheck<'_>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Started, Fault> {
    let arguments = super::powershell_rules::launch_arguments(Some(&request.command))
        .map_err(|_| files::invalid("Invalid Local command text"))?;
    let merged = super::windows_exec::environment(&selected.environment, &request.environment);
    let program = job::Program {
        program: Path::new(&selected.program),
        arguments,
        directory: Path::new(&request.cwd),
        environment: merged,
    };
    let job::Started { tree, output } = windows_sandbox::launch(&program, scope, recheck, cancelled)?;
    Ok(Started {
        tree,
        output: Output::Pipe(output),
        prefix: Vec::new(),
        wall_start: SystemTime::now(),
        monotonic_start: Instant::now(),
    })
}

/// Start the worker that owns the tree. If the thread cannot be started the
/// tree is taken back before the error is returned, through the `Tree` itself,
/// so nothing unrecorded is left running.
///
/// A `Tree` has no `Drop`, so a spawn failure that moved it into the closure
/// would leave the tree owned by nobody and still running. The tree is
/// therefore handed over through a one-slot buffer the worker drains first;
/// on a failed spawn it is still in the buffer, and is reclaimed here.
fn spawn_worker(
    tree: job::Tree,
    output: Output,
    record: Arc<Record>,
) -> Result<JoinHandle<()>, Fault> {
    let slot = Arc::new(Mutex::new(Some((tree, output))));
    let taken = Arc::clone(&slot);
    let spawned = thread::Builder::new()
        .name("local-device-process".into())
        .spawn(move || {
            let handed = taken
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
                .expect("the tree is handed over exactly once");
            drive(handed.0, handed.1, record);
        });
    match spawned {
        Ok(worker) => Ok(worker),
        Err(_) => {
            // The closure never ran, so the tree is still in the slot: take
            // it back and confirm it is gone before answering.
            let mut slot = slot.lock().unwrap_or_else(|error| error.into_inner());
            match slot.take() {
                Some((tree, _)) => Err(reclaim_fault(&tree)),
                None => Err(unconfirmed("Local process enrollment or cleanup is unconfirmed")),
            }
        }
    }
}

/// Watch one tree and own its ending.
///
/// Until the leader exits, a stop is asked, or the host closes, the tree is
/// only looked at. Then one of four endings is published, and it is the
/// worker's own call that decides which:
///
/// * a stop was asked — `terminate` the whole tree; a confirmed stop is
///   `Stopped`, an unconfirmed one is `Lost`, never a stop;
/// * the leader exited — wait `DRAIN` for buffered output, then `Exited`
///   with the leader's own code, but for a managed record only after the Job
///   answered that it is empty: an unmanaged bare tree takes the leader's
///   exit for the answer and asks nothing, and a restricted launch already
///   waited for the whole tree. A managed tree the Job still holds ends
///   `Lost`, which shutdown counts as unverified; the descendants the leader
///   left are not killed on this path, exactly as POSIX leaves them;
/// * the host closed an unmanaged tree — release it (DV-07) and end without
///   publishing an exit the caller never learns;
/// * the host closed a managed tree — that is a stop, and `Stopped` is the
///   ending only if the tree was confirmed gone.
fn drive(tree: job::Tree, output: Output, record: Arc<Record>) {
    let (pumped, pumped_done) = std::sync::mpsc::channel();
    let pump_record = Arc::clone(&record);
    let pump = match output {
        // A pipe this owner launched: it starts the one reader the pipe has.
        Output::Pipe(output) => thread::Builder::new()
            .name("local-process-pump".into())
            .spawn({
                let record = Arc::clone(&pump_record);
                move || pump(output.stdout, record, pumped)
            }),
        // A handed-over tree: its pipe already has a reader (the foreground
        // `exec`'s). This owner only relays what that reader appends.
        Output::Handed(captured) => thread::Builder::new()
            .name("local-process-relay".into())
            .spawn(move || relay(captured, pump_record, pumped)),
    };
    if pump.is_err() {
        // Nothing would drain the child (or relay its output), so it would
        // block on a full pipe or its output would never be seen.
        reclaim(&tree);
        record.finish(EndState::Lost, None, None);
        return;
    }
    let mut exited_at: Option<(SystemTime, Instant)> = None;
    loop {
        if record.stop.load(Ordering::Acquire) {
            // The stop's own result decides the reason: a tree confirmed gone
            // is `Stopped`; one that could not be confirmed is `Lost`, never
            // a stop the caller might read as a clean one.
            let stopped = tree.terminate(STOP_LIMIT).is_ok() && tree_gone(&tree);
            let (state, code) = if stopped {
                (EndState::Stopped, shown_code(tree.exit_code()))
            } else {
                (EndState::Lost, None)
            };
            record.finish(state, code, Some((SystemTime::now(), Instant::now())));
            return;
        }
        if record.closing.load(Ordering::Acquire) && !record.managed {
            // The Runtime that started an unmanaged process is going away.
            // Release the tree: never enrolled, so dropping the Job handle
            // reclaims nothing and the process keeps running (DV-07). No exit
            // is published for it: the caller's Runtime is gone.
            drop(tree);
            let _ = pumped_done.recv_timeout(PUMP_LIMIT);
            record.finish(EndState::Lost, None, None);
            return;
        }
        if exited_at.is_none() {
            let finished = if tree.requires_tree_completion() {
                match tree.tree_gone() {
                    Ok(finished) => finished,
                    Err(_) => {
                        let _ = reclaim(&tree);
                        record.finish(EndState::Lost, None, None);
                        return;
                    }
                }
            } else {
                tree.leader_exited()
            };
            if finished {
                exited_at = Some((SystemTime::now(), Instant::now()));
            }
        }
        if exited_at.is_some_and(|(_, clock)| clock.elapsed() >= DRAIN) {
            // The leader ended on its own and the buffered output had its
            // `DRAIN`. What that proves about the TREE is the record's to say.
            // A managed tree is one shutdown must account for, so the Job is
            // asked whether it is empty before `Exited` is published: a
            // descendant the leader left — or a Job that cannot be asked —
            // keeps the answer `Lost`, which `finish` counts as unverified,
            // as POSIX counts a managed group that is not absent after the
            // reap. Nothing is killed here: a natural exit leaves the leader's
            // descendants on POSIX too. An unmanaged bare tree publishes on
            // the leader's exit alone; a restricted launch already waited for
            // the whole tree at detection (`requires_tree_completion`).
            let confirmed = !record.managed || tree_gone(&tree);
            let (state, code) = if confirmed {
                (EndState::Exited, shown_code(tree.exit_code()))
            } else {
                (EndState::Lost, None)
            };
            record.finish(state, code, exited_at);
            return;
        }
        thread::sleep(TICK);
    }
}

/// Read the output pipe into the record until the pipe ends. Runs on its own
/// thread and takes the view lock only for one append, so nothing a caller
/// does can stop the child from being drained.
fn pump(mut reader: std::fs::File, record: Arc<Record>, done: std::sync::mpsc::Sender<()>) {
    let mut chunk = [0u8; CHUNK];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(count) => {
                let waiters = record.lock().append(&chunk[..count]);
                match waiters {
                    Some(waiters) => wake_all(waiters),
                    None => break,
                }
            }
        }
    }
    let _ = done.send(());
}

/// Relay a handed-over tree's output: the foreground reader owns the pipe, so
/// this only moves what it has appended into the record, until it reports the
/// pipe has ended. Polls, because the buffer has no notification of its own;
/// the tick is the owner's.
fn relay(captured: Captured, record: Arc<Record>, done: std::sync::mpsc::Sender<()>) {
    loop {
        let (bytes, ended) = captured.take_new();
        if !bytes.is_empty() {
            match record.lock().append(&bytes) {
                Some(waiters) => wake_all(waiters),
                None => break,
            }
        }
        if ended {
            break;
        }
        thread::sleep(TICK);
    }
    let _ = done.send(());
}

/// Whether the whole tree is gone: the leader has exited and the Job holds
/// no process. Asked of the `Tree` the worker still holds, never of a PID.
fn tree_gone(tree: &job::Tree) -> bool {
    tree.tree_gone().unwrap_or(false)
}

/// Terminate a tree that was started but cannot be recorded, and report what
/// was actually observed: a confirmed reclamation is a refusal with certainty
/// "not executed", an unconfirmed one an unknown result.
///
/// `tree` is the value that holds the right to terminate; nothing else does,
/// so the reclamation is addressed to it and to nothing standing in for it.
fn reclaim(tree: &job::Tree) -> bool {
    tree.terminate(STOP_LIMIT).is_ok() && tree_gone(tree)
}

fn reclaim_fault(tree: &job::Tree) -> Fault {
    if reclaim(tree) {
        Fault::rejected("DEVICE_UNAVAILABLE", "Device process capacity is exhausted")
    } else {
        unconfirmed("Local process enrollment or cleanup is unconfirmed")
    }
}

/// The code the public frames show for a Windows exit code: read through the
/// shared `exit_fact`, so a process's `exit_code` is the same fact the
/// POSIX process log, the PTY and `exec` already report.
fn shown_code(code: Option<u32>) -> Option<i32> {
    code.map(|code| {
        super::exit_fact::of_status(std::process::ExitStatus::from_raw(code)).shown_code()
    })
    .unwrap_or(None)
}

fn read_window(view: &View, offset: u64, max_bytes: usize) -> Result<Chunk, Fault> {
    if offset > view.next_offset {
        return Err(invalid_cursor());
    }
    let base = offset.max(view.base());
    let start = (base - view.base()) as usize;
    let end = view.bytes.len().min(start + max_bytes);
    Ok(Chunk {
        base,
        bytes: view.bytes[start..end].to_vec(),
    })
}

struct Chunk {
    base: u64,
    bytes: Vec<u8>,
}

impl Chunk {
    fn next(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }
}

fn log_fields(id: &str, chunk: Chunk, view: &View) -> Value {
    let at_end = chunk.next() == view.next_offset;
    json!({
        "mode":"snapshot", "process_id":id, "base_offset":chunk.base,
        "next_offset":chunk.next(), "data_b64":STANDARD.encode(&chunk.bytes),
        "exited":at_end && view.end.is_some(),
        "log_complete":false,
    })
}

/// `process.status` over this owner's view: the shared field set, with the
/// Windows record's own timing and an empty log path (this host writes none).
fn status_fields(id: &str, view: &View, record: &Record) -> Value {
    let end = view.end;
    let timing = end.map_or((None, None), |end| end.timing(record.monotonic_start));
    super::process_end::status_fields(
        id,
        end,
        "",
        record.wall_start,
        timing,
        (view.base(), view.next_offset, false),
    )
}

fn wait_fields(id: &str, end: Option<End>, record: &Record) -> Value {
    let timing = end.map_or((None, None), |end| end.timing(record.monotonic_start));
    super::process_end::wait_fields(id, end, "", record.wall_start, timing)
}

fn wake_all(waiters: HashMap<String, Wake>) {
    for wake in waiters.into_values() {
        wake();
    }
}


fn unconfirmed(detail: &'static str) -> Fault {
    Fault::failed("RESULT_UNKNOWN", detail, true)
}

fn launch_failed() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "Local process could not start")
}

/// How long an ended record is kept before it is pruned.
const RETIRE_AFTER: Duration = Duration::from_secs(4);

#[cfg(test)]
mod tests {
    //! The owner's own answers, on paths that need no PowerShell. Each one
    //! runs against an empty registry or a pure function, so a Windows host
    //! can run them without the interpreter DV-21 selects; the paths that
    //! need a real Job are in `on_host` below.

    use super::*;

    fn raw(text: &str) -> Box<RawValue> {
        serde_json::from_str(text).expect("json")
    }

    fn answer(result: Result<Value, Fault>) -> (&'static str, &'static str) {
        match result {
            Err(fault) => fault.code_and_detail(),
            Ok(_) => panic!("the request was served, not refused"),
        }
    }

    fn operate(registry: &mut Processes, operation: &str, params: &str) -> Result<Value, Fault> {
        registry.operate(operation, &raw(params), "run-1", &|| false)
    }

    /// `unwrap` for a `Result<_, Fault>`: `Fault` carries no `Debug` on
    /// purpose (its text could echo a request), so a failure is reported by
    /// the code and detail a caller would read.
    fn ok<T>(result: Result<T, Fault>) -> T {
        match result {
            Ok(value) => value,
            Err(fault) => panic!("refused: {:?}", fault.code_and_detail()),
        }
    }

    /// Every operation the owner serves is one the binding routes as a
    /// command, and the list is the POSIX owner's.
    #[test]
    fn the_served_operations_are_the_posix_owner_s() {
        assert_eq!(
            OPERATIONS,
            [
                "process.status",
                "process.log",
                "process.wait",
                "process.terminate",
            ]
        );
        for operation in OPERATIONS {
            assert!(
                super::super::commands::is_command(operation),
                "{operation} must be routed as a command"
            );
        }
    }

    /// The owner's numbers are the POSIX owner's numbers, restated here
    /// because `process.rs` does not compile on Windows. If either moves,
    /// this is where the two are seen to disagree.
    #[test]
    fn the_bounds_are_the_posix_owner_s_bounds() {
        assert_eq!(LIVE_BYTES, 1024 * 1024);
        assert_eq!(MAX_READ, 256 * 1024);
        assert_eq!(MAX_WAIT_MS, 30_000);
        assert_eq!(TICK, Duration::from_millis(15));
        assert_eq!(DRAIN, Duration::from_millis(350));
        assert_eq!(STOP_REPLY_LIMIT, Duration::from_secs(4));
        assert_eq!(SHUTDOWN_LIMIT, Duration::from_secs(4));
        assert_eq!(RETIRE_AFTER, Duration::from_secs(4));
    }

    /// A registry that never started a process answers every operation with
    /// the POSIX owner's own refusal for an unknown id.
    #[test]
    fn an_empty_registry_answers_every_operation_with_not_found() {
        let mut registry = Processes::default();
        let id = r#"{"process_id":"lp-unknown"}"#;
        for operation in ["process.status", "process.wait", "process.terminate"] {
            assert_eq!(
                answer(operate(&mut registry, operation, id)),
                ("PROCESS_NOT_FOUND", "Local process was not found"),
                "{operation}"
            );
        }
        assert_eq!(
            answer(operate(
                &mut registry,
                "process.log",
                r#"{"process_id":"lp-unknown","offset":0,"max_bytes":1,"wait_ms":0,"follow":false}"#
            ))
            .0,
            "PROCESS_NOT_FOUND"
        );
    }

    /// A malformed id is refused as invalid before any record is looked up.
    #[test]
    fn a_malformed_identity_is_invalid_before_any_lookup() {
        let mut registry = Processes::default();
        for id in ["", "lp-\0", &"x".repeat(257)] {
            let params = format!(r#"{{"process_id":{}}}"#, serde_json::to_string(id).unwrap());
            assert_eq!(
                answer(operate(&mut registry, "process.status", &params)).0,
                "INVALID_ARGUMENT",
                "id {id:?}"
            );
        }
    }

    #[test]
    fn original_runtime_is_judged_like_posix() {
        let mut registry = Processes::default();
        let base = r#"{"process_id":"lp-unknown""#;
        assert_eq!(
            answer(operate(
                &mut registry,
                "process.status",
                &format!(r#"{base},"original_device_id":"dev-2","original_runtime_instance_id":"run-1"}}"#)
            ))
            .0,
            "INVALID_ARGUMENT"
        );
        assert_eq!(
            answer(operate(
                &mut registry,
                "process.status",
                &format!(r#"{base},"original_runtime_instance_id":"run-2"}}"#)
            ))
            .0,
            "RUNTIME_INSTANCE_MISMATCH"
        );
        assert_eq!(
            answer(operate(
                &mut registry,
                "process.status",
                &format!(r#"{base},"original_device_id":"dev-1"}}"#)
            ))
            .0,
            "INVALID_ARGUMENT"
        );
    }

    /// A frame outside the contract's shape is malformed, never served, and
    /// the log bounds are the contract's own.
    #[test]
    fn a_frame_outside_the_contract_shape_is_malformed() {
        let mut registry = Processes::default();
        assert_eq!(
            answer(operate(&mut registry, "process.status", r#"{"process_id":"t","extra":1}"#)).0,
            "INVALID_ARGUMENT"
        );
        let log = |tail: &str| format!(r#"{{"process_id":"lp-unknown"{tail}}}"#);
        assert_eq!(
            answer(operate(&mut registry, "process.log", &log(r#","offset":0,"max_bytes":0,"wait_ms":0,"follow":false"#))),
            ("INVALID_ARGUMENT", "Device process log request is outside the contract bounds")
        );
        assert_eq!(
            answer(operate(&mut registry, "process.log", &log(r#","offset":0,"max_bytes":262145,"wait_ms":0,"follow":false"#))).0,
            "INVALID_ARGUMENT"
        );
        assert_eq!(
            answer(operate(&mut registry, "process.log", &log(r#","offset":0,"max_bytes":1,"wait_ms":30001,"follow":false"#))).0,
            "INVALID_ARGUMENT"
        );
    }

    /// The policy rule is the one `exec` and the terminal already apply: a
    /// request for a sandbox is unsupported and never downgraded.
    #[test]
    fn the_policy_rule_refuses_a_sandbox_and_a_contradiction() {
        let refused = |policy: &str| {
            serde_json::from_str::<Policy>(policy)
                .expect("a well-formed policy")
                .windows_scope(r"C:\", false)
                .err()
                .map(|fault| fault.code_and_detail())
        };
        assert_eq!(
            refused(r#"{"apply_sandbox":false,"outside_sandbox":false}"#),
            None
        );
        assert_eq!(
            refused(r#"{"apply_sandbox":true,"outside_sandbox":false}"#),
            Some((
                "DEVICE_UNSUPPORTED",
                "The Local sandbox mechanism is unavailable for the requested command policy"
            ))
        );
        assert_eq!(
            refused(r#"{"apply_sandbox":false,"outside_sandbox":true}"#),
            Some(("INVALID_ARGUMENT", "Sandbox policy requires apply_sandbox"))
        );
        assert_eq!(
            refused(
                r#"{"apply_sandbox":false,"outside_sandbox":false,"sandbox_paths":{"writable":[]}}"#
            ),
            Some(("INVALID_ARGUMENT", "Sandbox policy requires apply_sandbox"))
        );
    }

    /// A `writable` scope of `*` asks for the whole host to be writable. That
    /// is a policy the Device refuses before launch, not a malformed element,
    /// so the code is the POSIX `profile`'s own — `PERMISSION_DENIED`, the
    /// same answer on every host (DV-41) — and the admission here is the one
    /// a verified sandbox hands out, because an unverified one answers
    /// `DEVICE_UNSUPPORTED` before the scope is read (the test above). An
    /// element that is merely not a usable path stays `INVALID_ARGUMENT`, so
    /// the two refusals never blur into one code.
    ///
    /// @proves DV-41
    #[test]
    fn a_writable_star_is_refused_with_the_posix_code_and_a_bad_element_stays_invalid() {
        let policy = |writable: &str| {
            serde_json::from_str::<Policy>(&format!(
                r#"{{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{{"writable":{writable}}}}}"#
            ))
            .expect("a well-formed policy")
        };
        let refused = |writable: &str| {
            policy(writable)
                .windows_scope(r"C:\", true)
                .err()
                .map(|fault| fault.code_and_detail())
        };
        // The POSIX shape (`tests/local_ipc/processes.rs`): one table of
        // scope and answer.
        for (writable, expected) in [
            (r#"["*"]"#, "PERMISSION_DENIED"),
            // The star is found wherever it sits among real roots.
            (r#"[".","*"]"#, "PERMISSION_DENIED"),
            (r#"["*","."]"#, "PERMISSION_DENIED"),
            // Not a usable path: malformed, as before.
            (r#"[""]"#, "INVALID_ARGUMENT"),
            (r#"["/"]"#, "INVALID_ARGUMENT"),
        ] {
            assert_eq!(
                refused(writable).map(|(code, _)| code),
                Some(expected),
                "{writable}"
            );
        }
        assert_eq!(
            refused(r#"["*"]"#),
            Some((
                "PERMISSION_DENIED",
                "A restricted command cannot grant the host root for writing",
            ))
        );
        // The same admission still accepts an explicit root: the star, not
        // the scope, is what is refused.
        assert!(matches!(
            policy(r#"["."]"#).windows_scope(r"C:\", true),
            Ok(Scope::Restricted(_))
        ));
    }

    /// The exit code a process reports is read through the shared
    /// `exit_fact`, so it is the same number `exec` reports for the same
    /// Windows code.
    #[test]
    fn the_exit_code_is_the_shared_exit_fact() {
        assert_eq!(shown_code(None), None);
        for code in [0u32, 1, 7, 127, 255] {
            assert_eq!(shown_code(Some(code)), Some(code as i32), "exit {code}");
        }
        assert_eq!(shown_code(Some(u32::MAX)), Some(-1));
    }

    /// The retained window keeps the newest bytes and reports the absolute
    /// cursor, so a reader past the window gets a gap-like empty base, never
    /// another process's bytes.
    #[test]
    fn the_window_keeps_the_newest_bytes_and_the_absolute_cursor() {
        let mut view = View::default();
        view.append(b"abc").unwrap();
        assert_eq!((view.base(), view.next_offset), (0, 3));
        let big = vec![0x42u8; LIVE_BYTES + 10];
        view.append(&big).unwrap();
        assert_eq!(view.next_offset, 3 + LIVE_BYTES as u64 + 10);
        assert_eq!(view.base(), 13);
        assert_eq!(view.bytes.len(), LIVE_BYTES);
        assert!(view.bytes.iter().all(|byte| *byte == 0x42));
        let chunk = ok(read_window(&view, 0, 16));
        assert_eq!(chunk.base, 13);
        assert_eq!(chunk.bytes.len(), 16);
        let chunk = ok(read_window(&view, view.next_offset, 16));
        assert_eq!((chunk.base, chunk.bytes.len()), (view.next_offset, 0));
        assert!(read_window(&view, view.next_offset + 1, 1).is_err());
        // After an end is published the window is closed to further bytes.
        view.end = Some(End {
            state: EndState::Exited,
            code: Some(0),
            observed: None,
            retired: Instant::now(),
        });
        assert!(view.append(b"late").is_none());
        assert_eq!(view.next_offset, 13 + LIVE_BYTES as u64);
    }

    /// The terminate receipt folds the ending exactly as the POSIX owner
    /// does: a stop this call asked for and that landed is `stopped`; any
    /// already-published end is `already_ended`; an end not yet seen is
    /// `stopping`.
    #[test]
    fn the_terminate_receipt_folds_the_ending_like_posix() {
        let end = |state| {
            Some(End {
                state,
                code: Some(1),
                observed: None,
                retired: Instant::now(),
            })
        };
        assert_eq!(termination_fields("p", end(EndState::Stopped), true)["status"], "stopped");
        assert_eq!(termination_fields("p", end(EndState::Stopped), false)["status"], "already_ended");
        assert_eq!(termination_fields("p", end(EndState::Exited), true)["status"], "already_ended");
        assert_eq!(termination_fields("p", end(EndState::Lost), true)["status"], "stopping");
        assert_eq!(termination_fields("p", None, true)["status"], "stopping");
        assert_eq!(termination_fields("p", end(EndState::Stopped), true)["terminated"], true);
        assert_eq!(termination_fields("p", end(EndState::Exited), true)["terminated"], false);
    }

    /// The status, wait and log answers carry the contract's members, with
    /// the empty `log_path` and `log_complete: false` the module documents.
    #[test]
    fn the_answers_carry_the_contract_s_members() {
        let mut view = View::default();
        view.append(b"abc").unwrap();
        let record = Record {
            view: Mutex::new(View::default()),
            changed: Condvar::new(),
            managed: false,
            wall_start: 1.0,
            monotonic_start: Instant::now(),
            stop: Arc::new(AtomicBool::new(false)),
            closing: Arc::new(AtomicBool::new(false)),
            worker: Mutex::new(None),
            subject: None,
        };
        let status = status_fields("p", &view, &record);
        assert_eq!(status["state"], "running");
        assert_eq!(status["exit_code"], Value::Null);
        assert_eq!(status["terminated"], false);
        assert_eq!((status["base_offset"].as_u64(), status["next_offset"].as_u64()), (Some(0), Some(3)));
        assert_eq!(status["log_path"], "");
        assert_eq!(status["log_complete"], false);
        let log = log_fields("p", ok(read_window(&view, 1, 1)), &view);
        assert_eq!(log["mode"], "snapshot");
        assert_eq!((log["base_offset"].as_u64(), log["next_offset"].as_u64()), (Some(1), Some(2)));
        assert_eq!(log["data_b64"], "Yg==");
        assert_eq!((log["exited"].as_bool(), log["log_complete"].as_bool()), (Some(false), Some(false)));
    }

    /// A record built without a Job, as the tests above build one, under an
    /// owner. `output` is appended first so a cursor has something to read.
    fn owned_record(subject: Option<&str>, output: &[u8], ended: bool) -> Arc<Record> {
        let mut view = View::default();
        if !output.is_empty() {
            let _ = view.append(output);
        }
        if ended {
            view.end = Some(End {
                state: EndState::Exited,
                code: Some(0),
                observed: None,
                retired: Instant::now(),
            });
        }
        Arc::new(Record {
            view: Mutex::new(view),
            changed: Condvar::new(),
            managed: false,
            wall_start: 1.0,
            monotonic_start: Instant::now(),
            stop: Arc::new(AtomicBool::new(false)),
            closing: Arc::new(AtomicBool::new(false)),
            worker: Mutex::new(None),
            subject: subject.map(Box::from),
        })
    }

    fn log_params(id: &str, offset: u64, follow: bool) -> LogParams {
        LogParams { process_id: id.to_owned(), offset, max_bytes: 4096, wait_ms: 0, follow }
    }

    fn answer_of(result: Result<Value, Fault>) -> (&'static str, &'static str) {
        match result {
            Err(fault) => fault.code_and_detail(),
            Ok(_) => panic!("the request was served, not refused"),
        }
    }

    /// One cursor step flattened to the event a test reads: `None` when the
    /// cursor is not this caller's or nothing is ready, `Some(event)`
    /// otherwise. `Fault` carries no `Debug`, so a fault is reported by its
    /// code.
    fn step(streams: &Streams, id: &str, owner: &str, wake: &Wake) -> Option<Value> {
        match streams.next(id, owner, Some(wake)) {
            None => None,
            Some(Ok(event)) => event,
            Some(Err(fault)) => panic!("cursor refused: {:?}", fault.code_and_detail()),
        }
    }

    /// A process observation is opened only for the caller that owns the
    /// process. Another caller's id is answered exactly as an unknown one
    /// is, so nothing about the process is revealed; the Local binding,
    /// which owns no transport subject, cannot open one at all.
    ///
    /// @proves DV-32
    #[test]
    fn a_follow_observation_is_opened_only_for_the_process_owner() {
        let streams = Streams::default();
        let mine = owned_record(Some("caller-a"), b"hello", false);
        let opened = ok(streams.open(Some("caller-a"), log_params("lp-1", 0, true), Arc::clone(&mine)));
        assert_eq!(opened["mode"], "follow");
        let id = opened["stream_id"].as_str().unwrap().to_owned();
        assert!(id.starts_with("proc-observation-"), "{id}");
        assert_eq!((opened["base_offset"].as_u64(), opened["next_offset"].as_u64()), (Some(0), Some(5)));

        // Another caller's cursor is not found from here — and nothing of
        // the first caller's is touched by asking.
        let wake: Wake = Arc::new(|| {});
        assert!(step(&streams, &id, "caller-b", &wake).is_none());
        assert!(streams.cancel(&id, "caller-b").is_none());
        assert!(step(&streams, &id, "caller-a", &wake).is_some(), "the owner's cursor is intact");

        // The Local binding opens no observation: it has no lane to read one on.
        let local = owned_record(None, b"hello", false);
        assert_eq!(
            answer_of(streams.open(None, log_params("lp-2", 0, true), local)).0,
            "DEVICE_UNSUPPORTED"
        );
    }

    /// The cursor reads a gap when the window has moved past it, data while
    /// there are bytes, and the end once the output is exhausted and the
    /// process has ended — in that order, each with its own `seq`. Cancelling
    /// it never touches the process.
    ///
    /// @proves DV-32
    #[test]
    fn a_cursor_reads_gap_then_data_then_end_and_cancel_leaves_the_process_alone() {
        // The window keeps the newest LIVE_BYTES; fill it so the cursor's
        // offset is behind the window's base.
        let big = vec![0x41u8; LIVE_BYTES + 10];
        let record = owned_record(Some("caller-a"), &big, true);
        let streams = Streams::default();
        let opened = ok(streams.open(Some("caller-a"), log_params("lp-1", 0, true), Arc::clone(&record)));
        let id = opened["stream_id"].as_str().unwrap().to_owned();
        let base = record.lock().base();
        assert!(base > 0, "the window must have moved for a gap to exist");

        let wake: Wake = Arc::new(|| {});
        let gap = step(&streams, &id, "caller-a", &wake).expect("the first step has an event");
        assert_eq!((gap["kind"].as_str(), gap["seq"].as_str()), (Some("gap"), Some("1")));
        assert_eq!(gap["next_offset"].as_u64(), Some(base));
        // Data follows in bounded events, each advancing the cursor, and the
        // end closes the sequence.
        let mut events = Vec::new();
        while let Some(event) = step(&streams, &id, "caller-a", &wake) {
            let kind = event["kind"].as_str().unwrap().to_owned();
            let len = STANDARD.decode(event["data_b64"].as_str().unwrap_or("")).unwrap().len();
            events.push((kind, len));
        }
        assert!(events.iter().all(|(kind, len)| (kind == "data" && *len <= EVENT_BYTES) || kind == "end"), "{events:?}");
        assert_eq!(events.last().map(|(kind, _)| kind.as_str()), Some("end"), "the end closes the sequence");
        let total: usize = events.iter().filter(|(kind, _)| kind == "data").map(|(_, len)| len).sum();
        assert_eq!(total, LIVE_BYTES + 10 - base as usize, "every byte still in the window is delivered");
        // The cursor is gone with the end.
        assert!(step(&streams, &id, "caller-a", &wake).is_none(), "an ended cursor is retired");
        // The process itself is untouched: its record still reads as ended
        // with the same code, and its waiter set no longer names the cursor.
        assert!(record.lock().end.is_some());
        assert!(!record.lock().waiters.contains_key(&id));
    }

    /// An observation past the output is refused before anything is
    /// registered. Independent cursors can be opened concurrently.
    #[test]
    fn a_cursor_past_the_output_is_refused_and_independent_cursors_are_admitted() {
        let record = owned_record(Some("caller-a"), b"abc", false);
        let streams = Streams::default();
        assert_eq!(
            answer_of(streams.open(Some("caller-a"), log_params("lp-1", 4, true), Arc::clone(&record))).0,
            "INVALID_ARGUMENT"
        );
        let mut last = None;
        for _ in 0..20 {
            last = Some(ok(streams.open(Some("caller-a"), log_params("lp-1", 0, true), Arc::clone(&record)))["stream_id"]
                .as_str().unwrap().to_owned());
        }
        let last = last.unwrap();
        assert!(streams.cancel(&last, "caller-b").is_none());
        assert!(streams.cancel(&last, "caller-a").is_some());
        ok(streams.open(Some("caller-a"), log_params("lp-1", 0, true), Arc::clone(&record)));
    }
}

/// On-host tests for the owner, run by the native Windows suite.
#[cfg(test)]
mod on_host {
    use super::*;

    /// How long a reply that should be prompt gets.
    const PROMPT: Duration = Duration::from_secs(30);

    /// The command host the registry is built beside, produced the way the
    /// binding produces it: by the real interpreter probe.
    fn host() -> WindowsShell {
        WindowsShell::probe(super::super::shell_syntax_max().unwrap_or(0))
            .unwrap_or_else(|| panic!("no declarable PowerShell on this host"))
    }

    fn start_params(cwd: &str, command: &str) -> Box<RawValue> {
        raw(&format!(
            r#"{{"root":"C:\\","cwd":{},"command":{},"policy":{{"apply_sandbox":false,"outside_sandbox":false}}}}"#,
            serde_json::to_string(cwd).unwrap(),
            serde_json::to_string(command).unwrap(),
        ))
    }

    fn raw(text: &str) -> Box<RawValue> {
        serde_json::from_str(text).expect("json")
    }

    fn cwd() -> String {
        std::env::temp_dir()
            .canonicalize()
            .expect("canonical temp")
            .to_str()
            .expect("UTF-8 temp")
            .to_owned()
    }

    fn log(id: &str, offset: u64, wait_ms: u64) -> Box<RawValue> {
        raw(&format!(
            r#"{{"process_id":{},"offset":{offset},"max_bytes":4096,"wait_ms":{wait_ms},"follow":false}}"#,
            serde_json::to_string(id).unwrap()
        ))
    }

    fn serve(registry: &mut Processes, operation: &str, params: &RawValue) -> Value {
        registry
            .operate(operation, params, "run-host", &|| false)
            .unwrap_or_else(|fault| {
                let (code, detail) = fault.code_and_detail();
                panic!("{operation}: {code} {detail}")
            })
    }

    /// `unwrap` for a `Result<_, Fault>`: `Fault` carries no `Debug` on
    /// purpose, so a failure is reported by its code and detail.
    fn ok<T>(result: Result<T, Fault>) -> T {
        match result {
            Ok(value) => value,
            Err(fault) => panic!("refused: {:?}", fault.code_and_detail()),
        }
    }

    fn start(registry: &mut Processes, host: &WindowsShell, closed: &Arc<AtomicBool>, command: &str) -> String {
        let cancelled = || false;
        let started = registry
            .start(&start_params(&cwd(), command), host, Launch::local(closed, &cancelled))
            .unwrap_or_else(|fault| {
                let (code, detail) = fault.code_and_detail();
                panic!("fixture launch: {code} {detail}")
            });
        assert_eq!(started["log_path"], "");
        started["process_id"].as_str().unwrap().to_owned()
    }

    /// Poll until the owner reports an end for `id`, or `PROMPT` passes.
    fn wait_end(registry: &mut Processes, id: &str) -> Value {
        let deadline = Instant::now() + PROMPT;
        loop {
            let status = serve(registry, "process.status", &raw(&format!(r#"{{"process_id":{}}}"#, serde_json::to_string(id).unwrap())));
            if status["state"] != "running" {
                return status;
            }
            assert!(Instant::now() < deadline, "no end inside {PROMPT:?}");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The whole served chain on one process: start, read output while it
    /// runs, wait for its own exit code, and read the log to its end.
    ///
    /// @proves DV-07
    #[test]
    fn a_process_is_served_through_the_whole_chain() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let mut registry = Processes::default();
        let id = start(
            &mut registry,
            &host,
            &closed,
            "Write-Output 'resp=started'; Start-Sleep -Milliseconds 600; Write-Output 'resp=done'; exit 7",
        );
        let running = serve(&mut registry, "process.status", &raw(&format!(r#"{{"process_id":"{id}"}}"#)));
        assert_eq!(running["state"], "running");
        let early = serve(&mut registry, "process.log", &log(&id, 0, 5000));
        let bytes = STANDARD.decode(early["data_b64"].as_str().unwrap()).unwrap();
        assert!(bytes.windows(12).any(|window| window == b"resp=started"), "{:?}", String::from_utf8_lossy(&bytes));
        assert_eq!(early["exited"], false);
        let ended = wait_end(&mut registry, &id);
        assert_eq!(ended["state"], "exited");
        assert_eq!(ended["exit_code"], 7);
        assert_eq!(ended["terminated"], false);
        let waited = serve(&mut registry, "process.wait", &raw(&format!(r#"{{"process_id":"{id}"}}"#)));
        assert_eq!(waited["exit_code"], 7);
        assert!(waited["duration_ms"].as_f64().unwrap() >= 500.0);
        let last = serve(&mut registry, "process.log", &log(&id, 0, 0));
        let bytes = STANDARD.decode(last["data_b64"].as_str().unwrap()).unwrap();
        let text = String::from_utf8_lossy(&bytes).into_owned();
        assert!(text.contains("resp=done"), "{text:?}");
        assert_eq!(last["exited"], true);
        assert!(registry.finish(), "finish must confirm the cleanup");
    }

    /// `process.terminate` stops the whole tree: the leader and a descendant
    /// it started are both gone, the receipt says `stopped`, and a second
    /// call says `already_ended`.
    ///
    /// @proves DV-07, DV-19
    #[test]
    fn terminate_stops_the_whole_tree_and_reports_stopped() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let mut registry = Processes::default();
        let id = start(
            &mut registry,
            &host,
            &closed,
            "Start-Process -FilePath 'cmd.exe' -ArgumentList '/c','ping -n 60 127.0.0.1' -WindowStyle Hidden; Write-Output 'resp=child'; Start-Sleep -Seconds 60",
        );
        let ready = serve(&mut registry, "process.log", &log(&id, 0, 10000));
        let bytes = STANDARD.decode(ready["data_b64"].as_str().unwrap()).unwrap();
        assert!(bytes.windows(10).any(|window| window == b"resp=child"), "{:?}", String::from_utf8_lossy(&bytes));
        let stopped = serve(&mut registry, "process.terminate", &raw(&format!(r#"{{"process_id":"{id}"}}"#)));
        assert_eq!(stopped["status"], "stopped");
        assert_eq!(stopped["terminated"], true);
        let ended = wait_end(&mut registry, &id);
        assert_eq!(ended["state"], "stopped");
        let again = serve(&mut registry, "process.terminate", &raw(&format!(r#"{{"process_id":"{id}"}}"#)));
        assert_eq!(again["status"], "already_ended");
        assert!(registry.finish(), "finish must confirm the cleanup");
    }

    /// The host closing its input releases an unmanaged fixture process
    /// (DV-07): the process is not killed, and `finish` confirms nothing was
    /// left for it to reclaim.
    ///
    /// @proves DV-07
    #[test]
    fn the_host_closing_releases_an_unmanaged_process() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let mut registry = Processes::default();
        let id = start(&mut registry, &host, &closed, "Start-Sleep -Seconds 60");
        let record = ok(registry.lookup(&id, None));
        closed.store(true, Ordering::Release);
        assert!(registry.finish(), "an unmanaged tree is released, nothing to confirm");
        // The worker let the tree go: the process is still alive.
        assert!(!record.stop.load(Ordering::Acquire));
    }

    /// Shutdown reclaims a managed tree (a foreground command that moved to
    /// the background), and reports the one ending a stop gives.
    ///
    /// @proves DV-07
    #[test]
    fn shutdown_reclaims_a_managed_tree() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let request = StartRequest {
            cwd: cwd(),
            command: "Start-Sleep -Seconds 60".to_owned(),
            environment: Vec::new(),
        };
        let started = ok(launch(host.selected(), &request, Scope::Bare, LOCAL_RECHECK, &|| false));
        let registry = Processes::default();
        // A managed tree is what a foreground `exec` hands over past its
        // budget; `promote` is that hand-over's constructor and ends in this
        // same enrollment with `managed: true`. A launch of this owner's own
        // is enrolled the same way, so the path under test — every managed
        // tree reclaimed at the end — is the one a hand-over reaches.
        let id = ok(registry.enroll(
            Started {
                tree: started.tree,
                output: started.output,
                prefix: started.prefix,
                wall_start: started.wall_start,
                monotonic_start: started.monotonic_start,
            },
            true,
            &closed,
            None,
        ));
        assert!(registry.finish(), "finish must confirm the managed tree is gone");
        assert!(id.starts_with("lp-"));
    }

    /// Shutdown finds a managed tree that already ended on its own — a
    /// background process that finished its work before the host closed — and
    /// confirms it gone: the worker watched the exit and published it, which is
    /// the confirmation, exactly as a finished worker is on POSIX.
    ///
    /// @proves DV-07
    #[test]
    fn shutdown_confirms_a_managed_tree_that_already_exited() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let request = StartRequest {
            cwd: cwd(),
            command: "Write-Output 'resp=done'; exit 0".to_owned(),
            environment: Vec::new(),
        };
        let started = ok(launch(host.selected(), &request, Scope::Bare, LOCAL_RECHECK, &|| false));
        let mut registry = Processes::default();
        let id = ok(registry.enroll(
            Started {
                tree: started.tree,
                output: started.output,
                prefix: started.prefix,
                wall_start: started.wall_start,
                monotonic_start: started.monotonic_start,
            },
            true,
            &closed,
            None,
        ));
        let ended = wait_end(&mut registry, &id);
        assert_eq!(ended["state"], "exited", "the tree ended on its own before the shutdown");
        assert_eq!(ended["exit_code"], 0);
        assert!(registry.finish(), "finish must confirm the cleanup of a tree that already exited");
    }

    /// The other half of `shutdown_confirms_a_managed_tree_that_already_exited`:
    /// the leader of a managed tree exited on its own but left a descendant in
    /// the Job. The leader's exit is then not the tree's end: the ending is
    /// `lost`, never `exited` with the leader's code, and shutdown reports the
    /// tree unverified instead of `complete`, as POSIX counts a managed group
    /// that is not absent after the reap. The descendant is not killed by that
    /// fact — a natural exit leaves the leader's descendants on both hosts —
    /// so the fixture sleeps only long enough to be found when asked.
    ///
    /// @proves DV-07
    #[test]
    fn shutdown_reports_a_managed_tree_whose_leader_left_a_descendant_unverified() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        // A PowerShell single-quoted literal: the only escape is a doubled
        // quote, so no path can end the literal early.
        let literal = |text: &str| format!("'{}'", text.replace('\'', "''"));
        // The descendant runs the interpreter DV-21 selected on this host and
        // announces itself, from inside the Job, by a file the leader never
        // touches. The leader starts it and exits at once.
        let fixture = tempfile::tempdir().expect("fixture directory");
        let stamp = fixture.path().join("descendant-alive.txt");
        let script = fixture.path().join("descendant.ps1");
        let stamp_text = stamp.to_string_lossy().into_owned();
        let script_text = script.to_string_lossy().into_owned();
        std::fs::write(
            &script,
            format!(
                "$null = [System.IO.File]::WriteAllText({}, 'alive'); Start-Sleep -Seconds 20",
                literal(&stamp_text)
            ),
        )
        .expect("fixture script");
        let request = StartRequest {
            cwd: cwd(),
            command: format!(
                "Start-Process -FilePath {} -ArgumentList '-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',{} -WindowStyle Hidden; exit 0",
                literal(host.selected().program.as_str()),
                literal(&script_text)
            ),
            environment: Vec::new(),
        };
        let started = ok(launch(host.selected(), &request, Scope::Bare, LOCAL_RECHECK, &|| false));
        // The descendant exists before the record is enrolled, so the worker
        // cannot reach its question ahead of the fixture.
        let deadline = Instant::now() + PROMPT;
        while !stamp.is_file() {
            assert!(Instant::now() < deadline, "the descendant never started");
            thread::sleep(Duration::from_millis(20));
        }
        let mut registry = Processes::default();
        // Managed is what a foreground `exec` hands over past its budget: the
        // same enrollment `promote` ends in.
        let id = ok(registry.enroll(
            Started {
                tree: started.tree,
                output: started.output,
                prefix: started.prefix,
                wall_start: started.wall_start,
                monotonic_start: started.monotonic_start,
            },
            true,
            &closed,
            None,
        ));
        let ended = wait_end(&mut registry, &id);
        assert_eq!(ended["state"], "lost", "the leader exited, but the Job still holds its descendant");
        assert_eq!(ended["exit_code"], Value::Null, "a lost ending carries no code");
        assert_eq!(ended["terminated"], false, "nothing stopped it");
        assert!(
            !registry.finish(),
            "finish must report a tree the Job still holds as unverified, never as complete"
        );
    }
}
