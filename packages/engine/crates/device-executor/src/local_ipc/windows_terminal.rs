//! The Windows terminal registry: the owner of what `open_terminal` starts.
//!
//! # What this is
//!
//! The POSIX registry (`terminal.rs`) owns every terminal the private Local
//! binding opened: it hands out the `terminal_id`, answers `status`, `input`,
//! `resize`, `output` and `close` for it, keeps the last 1 MiB of output, and
//! runs one thread per terminal that drains the PTY and reports how the
//! client ended. This module is the same registry over a pseudoconsole. The
//! contract answers are the same shapes with the same texts, so a caller
//! cannot tell from a frame which host answered — except where the host's own
//! facts differ, and those are listed under "What differs" below.
//!
//! # What is shared, and what is not
//!
//! * **Shared, not copied.** Byte retention, the gap events and the one-event
//!   `observation.next` demands come from `terminal_stream` (DV-32), which has
//!   no platform API. A Windows terminal's output is retained and delivered by
//!   the code a POSIX one's is. The launch is `windows_exec::open_terminal`:
//!   the same fixed interpreter and trusted environment `exec` uses.
//! * **Written here.** The ownership of a `conpty::Terminal`, its two threads,
//!   and the mapping of its answers onto the contract.
//!
//! # Two threads per terminal, and why the draining one never takes a lock
//!
//! POSIX drains with non-blocking reads on the thread that also watches the
//! exit. Windows cannot: the readable end of the pseudoconsole is a blocking
//! pipe, and `ResizePseudoConsole` has no timeout (see `conpty.rs`).
//!
//! * `local-terminal-pump` only reads the output pipe into `Output`, until
//!   EOF. It takes no lock, ever.
//! * `local-terminal` watches the exit with `try_lock` on the terminal, so it
//!   never waits for a `resize` or an `input` in progress and never stops the
//!   pump. Once the client exited or the device asked for a stop, it takes the
//!   lock, closes (or terminates) the pseudoconsole within a bound, reads the
//!   exit code, drops the `Terminal`, waits a bounded time for the pump to
//!   reach EOF, and only then publishes the end.
//!
//! The reason is one dependency: `ResizePseudoConsole` finishes only while the
//! console host can write, and the console host can write only while someone
//! reads the output pipe. So the reader must be independent of whoever calls
//! `resize`. With that, a `resize` called from the dispatcher is held up at
//! most as long as the console host needs to drain, and the dispatcher's own
//! `input`/`resize`/`close` calls are serialised on one lock with each other
//! and with the registry's close — so `Resize` and `Close` are never concurrent
//! on one pseudoconsole.
//!
//! These are design intents. None of them has been observed on a Windows host;
//! the acceptance conditions they rest on, and their evidence state, are the
//! 「Windows 终端注册表」 row of `semantic/issues/Q-0068.md`.
//!
//! # What differs from POSIX, stated plainly
//!
//! * **`resize` has no time limit of its own.** A failure is reported as
//!   `RESULT_UNKNOWN` and changes nothing, exactly as POSIX reports it; but a
//!   `ResizePseudoConsole` that does not return holds the frame that called
//!   it, and with it the private channel, until it does.
//! * **The exit code of a closed terminal.** POSIX kills the group and shows
//!   `137`. Here the code is whatever the host reports for a client ended by
//!   `ClosePseudoConsole` or `TerminateJobObject`; it is shown as observed and
//!   is not a number to compare across operating systems.
//! * **A natural exit is found by polling**, every 15 ms, rather than by a
//!   wait that returns when the child ends. A `status` asked inside that
//!   window still says `running`, as it can on POSIX inside its own tick.
//!
//! No `unsafe` here: everything is the Job crate's public safe API.

use std::{
    fs::File,
    io::Read,
    os::windows::process::ExitStatusExt,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use anywhere_device_job_windows::conpty::{self, Terminal, Written};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json, value::RawValue};

use super::{
    Fault,
    terminal_registry::{
        Client, InputReceipts, Record, Registry, Recheck, launch_failed, state_invalid, unconfirmed,
    },
    terminal_stream::{End, Observations, Output, Wake},
    windows_exec::{Opened, Selected, TerminalRequest, WindowsShell, open_admitted},
};

/// Every terminal operation the private Local binding serves once a registry
/// exists. The same list the POSIX registry declares.
pub(super) const OPERATIONS: &[&str] = &[
    "terminal.open",
    "terminal.status",
    "terminal.input",
    "terminal.resize",
    "terminal.output",
    "terminal.close",
];

/// How long the DV-11 probe may take.
const PROBE_LIMIT: Duration = Duration::from_secs(3);

/// How long one typed line is offered to the input pipe. The Job crate's own
/// figure, which is the POSIX `INPUT_TIMEOUT`, so a line gets one budget on
/// both hosts.
const INPUT_TIMEOUT: Duration = conpty::INPUT_LIMIT;
/// How often the exit is looked at.
const TICK: Duration = Duration::from_millis(15);
/// How long closing the pseudoconsole gets to confirm the tree is gone.
const CLOSE_LIMIT: Duration = Duration::from_secs(2);
/// How long the pump gets to reach EOF after the `Terminal` is dropped.
const PUMP_LIMIT: Duration = Duration::from_secs(2);

type Control = Arc<Mutex<Option<Terminal>>>;

/// The private Local binding consults no host directory policy, so nothing is
/// denied beyond the request. Kept as a value so every operation has the
/// `recheck` step at the same place the POSIX registry has it.
const LOCAL_RECHECK: Recheck<'static> = &|| Ok(());

/// The Windows terminal registry: the shared `Registry` over this host's
/// client. Everything after `open` — `status`, `input`, `resize`, `output`,
/// `close`, the observations, the retirement and the ownership rule — is
/// `terminal_registry`'s; this file states the launch and the three calls in
/// `Client`, and nothing else may answer differently from the POSIX registry.
pub(super) type Terminals = Registry<Control>;

/// What a launch needs from the binding beyond the request: the flag that
/// says the host's input ended, the synchronous admission hook, and the
/// request's cancellation. The POSIX registry carries the same three beside
/// its `Authority`; here they are one value so `open` keeps one shape.
pub(super) struct Launch<'a> {
    closed: &'a Arc<AtomicBool>,
    recheck: Recheck<'a>,
    cancelled: &'a dyn Fn() -> bool,
}

impl Launch<'_> {
    /// The private Local binding's launch: it configures no host directory
    /// policy, so its recheck admits.
    pub(super) fn local<'a>(
        closed: &'a Arc<AtomicBool>,
        cancelled: &'a dyn Fn() -> bool,
    ) -> Launch<'a> {
        Launch {
            closed,
            recheck: LOCAL_RECHECK,
            cancelled,
        }
    }

    /// A transport-authenticated binding's launch: it carries the binding's
    /// own synchronous admission hook, which the launch runs after every
    /// local check and immediately before the one call that can create the
    /// client — so a caller whose admission was revoked while the request
    /// waited never starts a terminal.
    pub(super) fn with_recheck<'a>(
        closed: &'a Arc<AtomicBool>,
        recheck: Recheck<'a>,
        cancelled: &'a dyn Fn() -> bool,
    ) -> Launch<'a> {
        Launch {
            closed,
            recheck,
            cancelled,
        }
    }
}

impl Terminals {
    /// Establish that this host can run a terminal through the whole chain
    /// (DV-11): create a pseudoconsole, launch the interpreter the host
    /// really uses, type a line and read its answer back, resize and read the
    /// new size from the client, then close and see the tree gone. Every step
    /// is a real call; a host where any one fails serves no terminal.
    ///
    /// The line typed is built so that its answer cannot be the echo of the
    /// input: the client concatenates two halves, and only the result is
    /// looked for.
    pub(super) fn probe(
        selected: &Selected,
        closed: &Arc<AtomicBool>,
        cancelled: &dyn Fn() -> bool,
    ) -> bool {
        // The interpreter's own directory when DV-21's rules name one, as
        // the `exec` probe does; otherwise the account's temporary directory,
        // which always exists.
        let cwd = super::powershell_rules::probe_directory(&selected.program)
            .or_else(|| std::env::temp_dir().into_os_string().into_string().ok());
        let Some(cwd) = cwd else {
            return false;
        };
        let request = TerminalRequest {
            cwd,
            command: None,
            environment: Vec::new(),
            cols: 80,
            rows: 24,
        };
        let stopped = || cancelled() || closed.load(Ordering::Acquire);
        let Ok(opened) =
            open_admitted(selected, &request, &WindowsShell::ceiling(), LOCAL_RECHECK, &stopped)
        else {
            return false;
        };
        let Opened {
            mut terminal,
            output,
            ..
        } = opened;
        let retained = Arc::new(Output::default());
        let drained = match pump_start(output, Arc::clone(&retained)) {
            Ok(drained) => drained,
            Err(_) => {
                let _ = terminal.terminate(CLOSE_LIMIT);
                return false;
            }
        };
        let chain = probe_chain(&mut terminal, &retained, &stopped);
        // Close is the bounded call; a close that cannot confirm the tree is
        // gone is recovered with `terminate`. Either way the probe is over.
        let gone = (terminal.close(PROBE_LIMIT).is_ok() || terminal.terminate(CLOSE_LIMIT).is_ok())
            && terminal.tree_gone().unwrap_or(false);
        let _ = drained.recv_timeout(PUMP_LIMIT);
        chain && gone
    }

    /// Open one terminal on the host's fixed interpreter. `shell` is the
    /// command host the registry was built beside: it supplies both the
    /// `Selected` the launch runs and the `Ceiling` the request is checked
    /// against, so a terminal is bounded and launched exactly as an `exec`.
    pub(super) fn open(
        &mut self,
        raw: &RawValue,
        shell: &WindowsShell,
        launch: Launch<'_>,
    ) -> Result<Value, Fault> {
        self.open_inner(raw, shell, launch, None)
    }

    /// Open one terminal owned by `subject`: the caller a transport-authenticated
    /// binding verified. Every later operation on it — including its
    /// observations — is answered only for that same owner. The admission hook
    /// is the launch's own `recheck`, which `open_terminal` runs right before
    /// the one call that can create a client, so there is no second copy of it
    /// to pass (and none to disagree with).
    pub(super) fn open_authorized(
        &mut self,
        raw: &RawValue,
        shell: &WindowsShell,
        launch: Launch<'_>,
        subject: &str,
    ) -> Result<Value, Fault> {
        self.open_inner(raw, shell, launch, Some(subject))
    }

    fn open_inner(
        &mut self,
        raw: &RawValue,
        shell: &WindowsShell,
        launch: Launch<'_>,
        subject: Option<&str>,
    ) -> Result<Value, Fault> {
        let Launch {
            closed,
            recheck,
            cancelled,
        } = launch;
        self.prune();
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| launch_failed())?;
        let id = format!("term-{:032x}", u128::from_be_bytes(nonce));
        if self.records.contains_key(&id) {
            return Err(launch_failed());
        }
        let opened = shell.open_terminal(
            raw,
            &WindowsShell::ceiling(),
            recheck,
            cancelled,
        )?;
        let (cols, rows) = (opened.cols, opened.rows);
        let record = Record::start(opened, closed, subject)?;
        self.records.insert(id.clone(), record);
        Ok(json!({"terminal_id": id, "state": "running", "cols": cols, "rows": rows}))
    }
}

impl Record<Control> {
    /// Take ownership of a started terminal: start its pump and its watcher.
    /// On any failure the client is reclaimed before the error is returned,
    /// so nothing this registry did not record is left running.
    fn start(
        opened: Opened,
        closed: &Arc<AtomicBool>,
        subject: Option<&str>,
    ) -> Result<Self, Fault> {
        let Opened {
            terminal,
            output,
            cols,
            rows,
        } = opened;
        let shared = Arc::new(Output::default());
        let control = Arc::new(Mutex::new(Some(terminal)));
        let stop = Arc::new(AtomicBool::new(false));
        // The pump goes first and holds only the pipe. If it cannot start
        // nothing would ever drain the client, so it is taken back and
        // reclaimed right away.
        let drained = pump_start(output, Arc::clone(&shared)).map_err(|_| take_back(&control))?;
        let worker = thread::Builder::new()
            .name("local-terminal".into())
            .spawn({
                let control = Arc::clone(&control);
                let output = Arc::clone(&shared);
                let stop = Arc::clone(&stop);
                let host_closed = Arc::clone(closed);
                move || drive(control, output, stop, host_closed, drained)
            })
            .map_err(|_| {
                // Nothing would ever close this terminal. Take it back and
                // reclaim it; the pump ends when the pipe does.
                take_back(&control)
            })?;
        Ok(Self {
            control,
            stop,
            output: shared,
            worker: Some(worker),
            cols,
            rows,
            resize_sequence: "0".into(),
            input_receipts: InputReceipts::default(),
            subject: subject.map(Box::from),
        })
    }
}

/// Hold the terminal for one operation. `Err` only when the lock is held by a
/// panicked thread; an ended terminal is `Ok(None)`.
fn locked(control: &Control) -> Result<MutexGuard<'_, Option<Terminal>>, Fault> {
    control
        .lock()
        .map_err(|_| unconfirmed("Local terminal lock is unusable"))
}

impl Client for Control {
    /// The three outcomes of a bounded write, mapped onto the shared
    /// `Ok(true)` / `Ok(false)` / `Err`:
    ///
    /// * every byte accepted — delivered;
    /// * a prefix accepted, the pipe then stayed full — part of the line is in
    ///   the stream and the rest must not be sent again on its own;
    /// * nothing accepted, or no input end left — the stream is unchanged.
    fn deliver(&self, input: &[u8]) -> Result<bool, Fault> {
        let mut guard = locked(self)?;
        let terminal = guard.as_mut().ok_or_else(state_invalid)?;
        match terminal.write_input(input, INPUT_TIMEOUT) {
            Ok(Written::Complete) => Ok(true),
            Ok(Written::Partial(_)) => Ok(false),
            Ok(Written::Blocked) => Err(input_refused()),
            Err(_) => Err(input_refused()),
        }
    }

    /// `ResizePseudoConsole` has no timeout. While it runs the pump keeps the
    /// output pipe empty, so the console host is never held by a full pipe on
    /// this terminal's account (see the module documentation). A failure is
    /// reported as unconfirmed and leaves the recorded size and sequence
    /// untouched.
    fn set_size(&self, cols: u16, rows: u16) -> Result<(), Fault> {
        locked(self)?
            .as_mut()
            .ok_or_else(state_invalid)?
            .resize(cols, rows)
            .map_err(|_| unconfirmed("Local terminal resize is unconfirmed"))
    }

    fn running(&self) -> Result<(), Fault> {
        locked(self)?.is_some().then_some(()).ok_or_else(state_invalid)
    }
}

/// Terminate a client that was started but cannot be handed out, and report
/// what was actually observed: a confirmed reclamation is a refusal with
/// certainty "not executed", an unconfirmed one an unknown result.
fn reclaim(terminal: &mut Terminal) -> Fault {
    match terminal.terminate(CLOSE_LIMIT) {
        Ok(()) => Fault::rejected(
            "DEVICE_UNAVAILABLE",
            "Local terminal could not be made reclaimable",
        ),
        Err(_) => unconfirmed("Local terminal startup and process cleanup are unconfirmed"),
    }
}

/// Take the terminal back out of a control nobody else holds yet and reclaim
/// it. Only `Record::start` calls this, before the control is shared with any
/// thread, so the lock cannot be contended; a poisoned lock or an empty
/// control is reported as an unknown result rather than assumed clean.
fn take_back(control: &Control) -> Fault {
    control
        .lock()
        .ok()
        .and_then(|mut guard| guard.take())
        .map(|mut terminal| reclaim(&mut terminal))
        .unwrap_or_else(|| unconfirmed("Local terminal startup and process cleanup are unconfirmed"))
}

/// How the watcher left its loop.
enum Leaving {
    /// The client's leader exited on its own.
    Exited,
    /// The device asked for the terminal to be closed.
    Stopped,
}

/// Watch one terminal and own its ending.
///
/// Until the client exits or a stop is asked, the terminal is only looked at
/// through `try_lock`, so a `resize` or an `input` holding the lock never
/// stops this loop — and the pump, which takes no lock at all, is never
/// stopped either. After that the lock is taken for good: `close` (or, when
/// that cannot be confirmed, `terminate`) runs inside it, so it is serial
/// with any `resize` on the same pseudoconsole.
fn drive(
    control: Control,
    output: Arc<Output>,
    stop: Arc<AtomicBool>,
    host_closed: Arc<AtomicBool>,
    drained: mpsc::Receiver<()>,
) {
    let leaving = loop {
        if control
            .try_lock()
            .is_ok_and(|guard| guard.as_ref().is_some_and(Terminal::leader_exited))
        {
            break Leaving::Exited;
        }
        if stop.load(Ordering::Acquire) || host_closed.load(Ordering::Acquire) {
            break Leaving::Stopped;
        }
        thread::sleep(TICK);
    };
    let mut taken = control
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    let mut end = match (leaving, taken.as_mut()) {
        (Leaving::Exited, Some(terminal)) => {
            // The exit is already a fact; closing only reclaims what is left.
            let code = shown_code(terminal.exit_code());
            if terminal.close(CLOSE_LIMIT).is_err() {
                let _ = terminal.terminate(CLOSE_LIMIT);
            }
            End::Exited(code)
        }
        (Leaving::Stopped, Some(terminal)) => {
            // The device closed this terminal, so the ending is a stop, from
            // the stop's own result.
            let closed = terminal.close(CLOSE_LIMIT).or_else(|_| terminal.terminate(CLOSE_LIMIT));
            closed.map(|_| End::Closed(shown_code(terminal.exit_code()))).unwrap_or(End::Unconfirmed)
        }
        (_, None) => End::Unconfirmed,
    };
    // Dropping the `Terminal` closes the Job handle. The tree is enrolled, so
    // whatever the close left is reclaimed by the kernel, and the console
    // host — which is not in the Job — can now exit and end the pipe. The
    // drop does not wait: `close_by` has already marked the terminal closed,
    // so this never reaches the unbounded synchronous close in `Drop`.
    drop(taken);
    // The end is published only after the pump has appended everything the
    // pipe held, so no `data` can follow an `end` for a follower.
    if drained.recv_timeout(PUMP_LIMIT).is_err() {
        end = End::Unconfirmed;
    }
    output.finish(end);
}

/// Read the pseudoconsole's output into `output` until the pipe ends.
///
/// Runs on its own thread and takes no lock, so nothing a caller does to the
/// terminal can stop the console host from being drained.
fn pump(mut output: File, into: Arc<Output>, done: mpsc::Sender<()>) {
    let mut chunk = [0u8; 8192];
    loop {
        match output.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(count) => {
                if !into.append(&chunk[..count]) {
                    break;
                }
            }
        }
    }
    let _ = done.send(());
}

/// Start a pump for `output`, returning the channel that closes when it has
/// read the pipe to its end.
fn pump_start(output: File, into: Arc<Output>) -> std::io::Result<mpsc::Receiver<()>> {
    let (done, receiver) = mpsc::channel();
    thread::Builder::new()
        .name("local-terminal-pump".into())
        .spawn(move || pump(output, into, done))?;
    Ok(receiver)
}

/// The code the public frames show for a Windows exit code: read through the
/// shared `exit_fact`, so a terminal's `exit_code` is the same fact the
/// POSIX PTY, the process log and `exec` already report.
fn shown_code(code: Option<u32>) -> Option<i32> {
    code.map(|code| {
        super::exit_fact::of_status(std::process::ExitStatus::from_raw(code)).shown_code()
    })
    .unwrap_or(None)
}

/// Run the probe's chain on an open login terminal. Each step is a real
/// call on the path a served terminal uses.
fn probe_chain(terminal: &mut Terminal, retained: &Arc<Output>, stopped: &dyn Fn() -> bool) -> bool {
    // The answer is built from two halves, so the echo of the typed line —
    // which contains the source, not the result — cannot satisfy the check.
    let typed = "$a = 'anywhere-' + 'probe'; Write-Output ($a + '-ran')\r";
    if !matches!(terminal.write(typed.as_bytes()), Ok(Written::Complete)) {
        return false;
    }
    let marker = b"anywhere-probe-ran";
    // The answer is read through the observation demands a follower uses, so
    // the probe covers the delivery path the binding will declare.
    let mut observations = Observations::default();
    let Ok(opened) = observations.open("probe", 0, Arc::clone(retained), None) else {
        return false;
    };
    let stream = opened["stream_id"].as_str().unwrap_or_default().to_owned();
    if stream.is_empty() {
        return false;
    }
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let wake: Wake = Arc::new(move || {
        let _ = send.try_send(());
    });
    let deadline = Instant::now() + PROBE_LIMIT;
    let mut seen = Vec::new();
    let mut answered = false;
    while !stopped() && Instant::now() < deadline {
        let event = match observations.next(&stream, None, Some(&wake)) {
            Ok(Some(event)) => event,
            Ok(None) => {
                let _ = receive.recv_timeout(deadline.saturating_duration_since(Instant::now()));
                continue;
            }
            Err(_) => return false,
        };
        if event["kind"] == "data" {
            let Some(data) = event["data_b64"].as_str().and_then(|data| STANDARD.decode(data).ok()) else {
                return false;
            };
            seen.extend(data);
            if contains(&seen, marker) {
                answered = true;
                break;
            }
        } else if event["kind"] == "end" {
            // The client ended before it answered: a login shell must stay.
            return false;
        }
    }
    if !answered {
        return false;
    }
    // Resize, and have the client report the size it now sees: the probe
    // must observe the resize reach the client, not merely the call return.
    if terminal.resize(81, 25).is_err() || terminal.size() != (81, 25) {
        return false;
    }
    let typed = "Write-Output ('size=' + [Console]::WindowWidth + 'x' + [Console]::WindowHeight)\r";
    if !matches!(terminal.write(typed.as_bytes()), Ok(Written::Complete)) {
        return false;
    }
    let deadline = Instant::now() + PROBE_LIMIT;
    let mut seen = Vec::new();
    while !stopped() && Instant::now() < deadline {
        let event = match observations.next(&stream, None, Some(&wake)) {
            Ok(Some(event)) => event,
            Ok(None) => {
                let _ = receive.recv_timeout(deadline.saturating_duration_since(Instant::now()));
                continue;
            }
            Err(_) => return false,
        };
        if event["kind"] == "data" {
            let Some(data) = event["data_b64"].as_str().and_then(|data| STANDARD.decode(data).ok()) else {
                return false;
            };
            seen.extend(data);
            if contains(&seen, b"size=81x25") {
                // The client saw the new size; the probe's terminal must not
                // have ended on its own.
                return !terminal.leader_exited();
            }
        } else if event["kind"] == "end" {
            return false;
        }
    }
    false
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty() || haystack.windows(needle.len()).any(|window| window == needle)
}

fn input_refused() -> Fault {
    Fault::failed(
        "DEVICE_UNAVAILABLE",
        "Local terminal could not receive input",
        false,
    )
}

#[cfg(test)]
mod tests {
    //! The registry's own answers, on paths that need no PowerShell. Each
    //! one runs against an empty registry or a pure function, so a Windows
    //! host can run them without the interpreter DV-21 selects; the paths
    //! that need a real pseudoconsole are in `on_host` below.
    //!
    //! Nothing here has ever been run: the crate is cross-compiled only. See
    //! `semantic/issues/Q-0068.md` (「Windows 终端注册表」).

    use super::*;

    /// `Fault` carries no `Debug`, and this batch does not touch its
    /// definition: a refusal is reported by its code and detail, which is
    /// what a reader of the failure actually needs.
    pub(super) trait OrPanic<T> {
        fn or_panic(self, what: &str) -> T;
    }

    impl<T> OrPanic<T> for Result<T, Fault> {
        fn or_panic(self, what: &str) -> T {
            match self {
                Ok(value) => value,
                Err(fault) => {
                    let (code, detail) = fault.code_and_detail();
                    panic!("{what}: {code} {detail}")
                }
            }
        }
    }

    /// The code and detail of a refusal. A success is the failure of the
    /// test: the request was expected to be refused.
    fn answer(result: Result<Value, Fault>) -> (&'static str, &'static str) {
        match result {
            Err(fault) => fault.code_and_detail(),
            Ok(_) => panic!("the request was served, not refused"),
        }
    }

    // The retirement bounds are the shared registry's, read by `prune_ended`
    // there; the test below pins them from this side.
    use crate::local_ipc::terminal_registry;
    use terminal_registry::{InputParams, MAX_RETIRED_TERMINALS, RETENTION};

    /// A record that needs no pseudoconsole: no client, no worker. It is
    /// enough for the paths that are decided by the receipt ledger alone,
    /// which return before the client is ever asked for.
    fn clientless_record(subject: Option<&str>) -> Record<Control> {
        Record {
            control: Arc::new(Mutex::new(None)),
            stop: Arc::new(AtomicBool::new(false)),
            output: Arc::new(Output::default()),
            worker: None,
            cols: 80,
            rows: 24,
            resize_sequence: "0".into(),
            input_receipts: InputReceipts::default(),
            subject: subject.map(Box::from),
        }
    }

    /// A retried input whose earlier write was only partly delivered is the
    /// one answer this registry gives that is NOT a rejection: part of the
    /// bytes is already in the stream, so the Device cannot claim nothing
    /// happened. The frame is `failed` with `unknown` certainty — never
    /// `rejected`/`not_executed`, which would tell the caller a resend is
    /// safe and duplicate the prefix (EX-04).
    ///
    /// This is the Windows registry's half of the proof; the POSIX registry
    /// carries the mirror test, and both read the one shared fault. The path
    /// is decided by the receipt ledger before any client call, so it runs
    /// with no pseudoconsole.
    ///
    /// @proves EX-04 DV-32
    #[test]
    fn an_input_retried_after_an_unconfirmed_write_is_failed_with_unknown_certainty() {
        use super::super::{Certainty, Outcome};
        let mut registry = Terminals::default();
        // What `input` records when the pipe accepted a prefix and then
        // stayed full (`write_input` → `Written::Partial` → `Ok(false)`).
        let (digest, _bytes) = terminal_registry::input_bytes(&InputParams {
            terminal_id: "term-fixture".into(),
            input_id: "half".into(),
            data_b64: STANDARD.encode(b"hello"),
        })
        .or_panic("a well-formed input decodes");
        let mut record = clientless_record(None);
        record.input_receipts.remember("half", digest, false);
        registry.records.insert("term-fixture".into(), record);
        // `Fault` carries no `Debug`, so the refusal is matched rather than
        // unwrapped.
        let fault = match operate(
            &mut registry,
            "terminal.input",
            r#"{"terminal_id":"term-fixture","input_id":"half","data_b64":"aGVsbG8="}"#,
        ) {
            Err(fault) => fault,
            Ok(_) => panic!("the retry must not be answered as delivered"),
        };
        assert_eq!(fault.code_and_detail().0, "RESULT_UNKNOWN");
        assert!(!fault.rejected, "an unconfirmed input is never a rejection (EX-04)");
        assert!(matches!(fault.certainty, Certainty::Unknown));
        // The frame a caller reads on the private channel.
        let frame = serde_json::to_value(Outcome::from(fault)).unwrap();
        assert_eq!(frame["state"], "failed");
        assert_ne!(frame["state"], "rejected");
        assert_eq!(frame["error"]["code"], "RESULT_UNKNOWN");
        assert_eq!(frame["result_certainty"], "unknown");
        assert_ne!(frame["result_certainty"], "not_executed");
    }

    fn raw(text: &str) -> Box<RawValue> {
        serde_json::from_str(text).expect("json")
    }

    fn operate(registry: &mut Terminals, operation: &str, params: &str) -> Result<Value, Fault> {
        registry.operate(operation, &raw(params), "run-1")
    }

    /// Every operation the registry serves is the one the POSIX registry
    /// serves, and `commands::is_command` already knows each of them: a
    /// frame can only reach the registry through that list.
    #[test]
    fn the_served_operations_are_the_command_slice_the_binding_routes() {
        assert_eq!(
            OPERATIONS,
            [
                "terminal.open",
                "terminal.status",
                "terminal.input",
                "terminal.resize",
                "terminal.output",
                "terminal.close",
            ]
        );
        for operation in OPERATIONS {
            assert!(
                super::super::commands::is_command(operation),
                "{operation} must be routed as a command"
            );
        }
    }

    /// The registry's numbers are the shared registry's numbers, which the
    /// POSIX registry also reads: both come from `terminal_registry` now, so
    /// the two hosts cannot disagree by construction. This pins the shared
    /// values and the one number that is still this file's (the probe window).
    #[test]
    fn the_bounds_are_the_shared_registry_s_bounds() {
        assert_eq!(MAX_RETIRED_TERMINALS, 8);
        assert_eq!(RETENTION, Duration::from_secs(300));
        assert_eq!(terminal_registry::INPUT_BYTES, 64 * 1024);
        assert_eq!(terminal_registry::INPUT_DEDUPE, 4096);
        assert_eq!(PROBE_LIMIT, Duration::from_secs(3));
        // One typed line gets the POSIX budget on both hosts: 750 ms.
        assert_eq!(INPUT_TIMEOUT, Duration::from_millis(750));
        assert_eq!(INPUT_TIMEOUT, conpty::INPUT_LIMIT);
    }

    /// A registry that never opened a terminal answers every operation with
    /// the POSIX registry's own refusal for an unknown id. Nothing is
    /// "not supported" once the registry exists: the operation is served,
    /// the id is simply not there.
    #[test]
    fn an_empty_registry_answers_every_operation_with_not_found() {
        let mut registry = Terminals::default();
        let id = r#"{"terminal_id":"term-unknown"}"#;
        for (operation, params) in [
            ("terminal.status", id),
            ("terminal.input", r#"{"terminal_id":"term-unknown","input_id":"in-1","data_b64":"YQ=="}"#),
            ("terminal.resize", r#"{"terminal_id":"term-unknown","resize_seq":"1","cols":80,"rows":24}"#),
            ("terminal.output", r#"{"terminal_id":"term-unknown","offset":0,"follow":false}"#),
            ("terminal.close", id),
        ] {
            assert_eq!(
                answer(operate(&mut registry, operation, params)),
                ("TERMINAL_NOT_FOUND", "Local terminal was not found"),
                "{operation}"
            );
        }
        assert!(!registry.close_observation("obs-unknown"));
        // An operation outside the registry's list is unsupported, the same
        // answer the binding gives for anything it does not serve.
        assert_eq!(
            answer(operate(&mut registry, "terminal.unknown", id)).0,
            "DEVICE_UNSUPPORTED"
        );
    }

    /// A malformed id is refused as invalid before any record is looked up,
    /// on every operation that carries one — the POSIX `get` rule.
    #[test]
    fn a_malformed_identity_is_invalid_before_any_lookup() {
        let mut registry = Terminals::default();
        for id in ["", "term-\0", &"x".repeat(257)] {
            let params = format!(r#"{{"terminal_id":{}}}"#, serde_json::to_string(id).unwrap());
            assert_eq!(
                answer(operate(&mut registry, "terminal.status", &params)).0,
                "INVALID_ARGUMENT",
                "id {id:?}"
            );
        }
    }

    /// The status frame's paired identities are judged exactly as the POSIX
    /// registry judges them (DV-53): neither member is an ordinary lookup, a
    /// matching pair passes through to the lookup, another well-formed
    /// Runtime instance is answered with the `runtime_ended` fact instead of
    /// a refusal, and an unpaired member is malformed. The stable device id
    /// is judged before this registry, by the transport.
    #[test]
    fn status_judges_the_original_runtime_like_posix() {
        let mut registry = Terminals::default();
        let base = r#"{"terminal_id":"term-unknown""#;
        // Neither member: the lookup runs, and finds nothing.
        assert_eq!(
            answer(operate(&mut registry, "terminal.status", &format!("{base}}}"))).0,
            "TERMINAL_NOT_FOUND"
        );
        // This very instance: the lookup runs.
        assert_eq!(
            answer(operate(
                &mut registry,
                "terminal.status",
                &format!(r#"{base},"original_runtime_instance_id":"run-1"}}"#)
            ))
            .0,
            "TERMINAL_NOT_FOUND"
        );
        // Another instance: the original handle is unrecoverable, and that
        // is stated as a fact naming the original identities. `Fault` carries
        // no `Debug`, so the fact is matched rather than unwrapped.
        let answered = operate(
            &mut registry,
            "terminal.status",
            &format!(r#"{base},"original_runtime_instance_id":"run-2"}}"#),
        );
        assert_eq!(
            answered.as_ref().ok(),
            Some(&json!({"terminal_id":"term-unknown","runtime_instance_id":"run-2","state":"lost","reason":"runtime_ended"})),
            "another instance's original handle is answered with the runtime_ended fact: {}",
            answered.as_ref().err().map(|fault| fault.code_and_detail().0).unwrap_or("<no fault>")
        );
        // One member without the other is malformed.
        assert_eq!(
            answer(operate(
                &mut registry,
                "terminal.status",
                &format!(r#"{base},"original_device_id":"dev-1"}}"#)
            ))
            .0,
            "INVALID_ARGUMENT"
        );
    }

    /// A frame outside the contract's shape is malformed, never served.
    #[test]
    fn a_frame_outside_the_contract_shape_is_malformed() {
        let mut registry = Terminals::default();
        for (operation, params) in [
            // An unknown member travels nowhere.
            ("terminal.status", r#"{"terminal_id":"t","extra":1}"#),
            // `follow` is required on `terminal.output`.
            ("terminal.output", r#"{"terminal_id":"t","offset":0}"#),
            // `resize_seq` is required on `terminal.resize`.
            ("terminal.resize", r#"{"terminal_id":"t","cols":80,"rows":24}"#),
            // `offset` is a non-negative integer.
            ("terminal.output", r#"{"terminal_id":"t","offset":-1,"follow":true}"#),
            // `cols` is bounded by the contract.
            ("terminal.resize", r#"{"terminal_id":"t","resize_seq":"1","cols":0,"rows":24}"#),
        ] {
            assert_eq!(
                answer(operate(&mut registry, operation, params)).0,
                "INVALID_ARGUMENT",
                "{operation} {params}"
            );
        }
    }

    /// The input frame is judged in the POSIX order: identity, then the
    /// encoded length, then the base64, then the decoded length. A bad
    /// `input_id` is refused before a byte is decoded.
    #[test]
    fn an_input_frame_is_judged_in_the_posix_order() {
        let mut registry = Terminals::default();
        let with = |id: &str, data: &str| {
            format!(
                r#"{{"terminal_id":"term-unknown","input_id":{id},"data_b64":{data}}}"#,
                id = serde_json::to_string(id).unwrap(),
                data = serde_json::to_string(data).unwrap(),
            )
        };
        // Identity first, whatever the bytes.
        assert_eq!(
            answer(operate(&mut registry, "terminal.input", &with("", "!!!!"))).0,
            "INVALID_ARGUMENT"
        );
        // Then the encoded bound, before the bytes are decoded.
        let oversized = "A".repeat(terminal_registry::INPUT_BYTES.div_ceil(3) * 4 + 1);
        assert_eq!(
            answer(operate(&mut registry, "terminal.input", &with("in-1", &oversized))),
            ("RESOURCE_EXHAUSTED", "Local terminal input exceeds its limit")
        );
        // Then the base64 itself.
        assert_eq!(
            answer(operate(&mut registry, "terminal.input", &with("in-1", "not base64!"))),
            ("INVALID_ARGUMENT", "Invalid standard base64 terminal input")
        );
        // A well-formed frame reaches the lookup.
        assert_eq!(
            answer(operate(&mut registry, "terminal.input", &with("in-1", "YQ=="))).0,
            "TERMINAL_NOT_FOUND"
        );
    }

    /// The exit code a terminal reports is read through the shared
    /// `exit_fact`, so it is the same number `exec` reports for the same
    /// Windows code — including the host's `u32` rendered through `i32`.
    #[test]
    fn the_exit_code_is_the_shared_exit_fact() {
        assert_eq!(shown_code(None), None);
        for code in [0u32, 1, 7, 127, 255] {
            assert_eq!(shown_code(Some(code)), Some(code as i32), "exit {code}");
        }
        // The host's report is kept as-is, not folded into a POSIX shape.
        assert_eq!(shown_code(Some(u32::MAX)), Some(-1));
    }

    /// The marker search is a byte search, so a UTF-8 answer split across
    /// two pipe reads is still found once both halves have arrived.
    #[test]
    fn the_marker_search_spans_pipe_read_boundaries() {
        assert!(contains(b"abc", b""));
        assert!(contains(b"anywhere-probe-ran", b"probe-ran"));
        assert!(!contains(b"anywhere-probe", b"probe-ran"));
        let (head, tail) = "size=81x25".as_bytes().split_at(6);
        let mut seen = Vec::new();
        seen.extend_from_slice(head);
        assert!(!contains(&seen, b"size=81x25"));
        seen.extend_from_slice(tail);
        assert!(contains(&seen, b"size=81x25"));
    }

    /// The private Local binding's launch admits every request: it configures
    /// no host directory policy, so its recheck is the identity.
    #[test]
    fn the_local_launch_admits() {
        let closed = Arc::new(AtomicBool::new(false));
        let cancelled = || false;
        let launch = Launch::local(&closed, &cancelled);
        assert!((launch.recheck)().is_ok());
        assert!(!(launch.cancelled)());
        assert!(!launch.closed.load(Ordering::Acquire));
    }

    /// The dimensions bound is the contract's, on both axes, and the same
    /// text the POSIX registry and `open_terminal` give.
    #[test]
    fn the_dimension_bound_is_the_contract_s() {
        for (cols, rows) in [(0u16, 24u16), (80, 0), (1001, 24), (80, 1001)] {
            assert_eq!(
                terminal_registry::dimensions(cols, rows).err().map(|fault| fault.code_and_detail()),
                Some((
                    "INVALID_ARGUMENT",
                    "Local terminal dimensions are outside 1 through 1000"
                )),
                "{cols}x{rows}"
            );
        }
        for (cols, rows) in [(1u16, 1u16), (80, 24), (1000, 1000)] {
            assert!(terminal_registry::dimensions(cols, rows).is_ok(), "{cols}x{rows}");
        }
    }
}

/// On-host tests for the registry, run by the native Windows suite.
///
/// Each test polls with a deadline for a fact the client or the registry
/// itself reports; none sleeps a fixed time and looks once.
#[cfg(test)]
mod on_host {
    use super::*;
    use super::tests::OrPanic;
    use std::time::Instant;

    /// How long a reply that should be prompt gets.
    const PROMPT: Duration = Duration::from_secs(30);

    /// The command host the registry is built beside, produced the way the
    /// binding produces it: by the real interpreter probe.
    fn host() -> WindowsShell {
        WindowsShell::probe(super::super::shell_syntax_max().unwrap_or(0))
            .unwrap_or_else(|| panic!("no declarable PowerShell on this host"))
    }

    /// A registry with one open login terminal, through the same `open` the
    /// binding calls. A host where the launch fails fails the test with that
    /// reason.
    fn opened(cols: u16, rows: u16) -> (Terminals, String, Arc<AtomicBool>) {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let mut registry = Terminals::default();
        let cwd = super::super::powershell_rules::probe_directory(&host.selected().program)
            .or_else(|| std::env::temp_dir().into_os_string().into_string().ok())
            .expect("a UTF-8 directory");
        let params = raw(&format!(
            r#"{{"root":"C:\\","cwd":{},"cols":{cols},"rows":{rows},"policy":{{"apply_sandbox":false,"outside_sandbox":false}}}}"#,
            serde_json::to_string(&cwd).unwrap()
        ));
        let cancelled = || false;
        let result = registry
            .open(
                &params,
                &host,
                Launch::local(&closed, &cancelled),
            )
            .or_panic("the terminal must open");
        assert_eq!(result["state"], "running");
        assert!(result.get("device_id").is_none());
        assert_eq!((result["cols"].as_u64(), result["rows"].as_u64()), (Some(cols as u64), Some(rows as u64)));
        let id = result["terminal_id"].as_str().unwrap().to_owned();
        (registry, id, closed)
    }

    fn raw(text: &str) -> Box<RawValue> {
        serde_json::from_str(text).expect("json")
    }

    /// Type one line and wait until `marker` appears in the terminal's
    /// output, read through the snapshot path. Returns the decoded bytes.
    fn until(
        registry: &mut Terminals,
        id: &str,
        marker: &[u8],
    ) -> Vec<u8> {
        let deadline = Instant::now() + PROMPT;
        let mut offset = 0u64;
        let mut seen = Vec::new();
        loop {
            let snapshot = registry
                .operate(
                    "terminal.output",
                    &raw(&format!(r#"{{"terminal_id":{id},"offset":{offset},"follow":false}}"#, id = serde_json::to_string(id).unwrap())),
                    "run-host",
                )
                .or_panic("snapshot");
            for event in snapshot["events"].as_array().into_iter().flatten() {
                match event["kind"].as_str() {
                    Some("data") => {
                        seen.extend(
                            STANDARD
                                .decode(event["data_b64"].as_str().unwrap())
                                .unwrap(),
                        );
                        offset = event["next_offset"].as_u64().unwrap();
                    }
                    Some("end") => panic!("the terminal ended before answering: {:?}", seen),
                    _ => (),
                }
            }
            if contains(&seen, marker) {
                return seen;
            }
            assert!(Instant::now() < deadline, "no answer inside {PROMPT:?}: {:?}", seen);
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn status(registry: &mut Terminals, id: &str) -> Value {
        registry
            .operate(
                "terminal.status",
                &raw(&format!(r#"{{"terminal_id":{}}}"#, serde_json::to_string(id).unwrap())),
                "run-host",
            )
            .or_panic("status")
    }

    fn close(registry: &mut Terminals, id: &str) -> Value {
        registry
            .operate(
                "terminal.close",
                &raw(&format!(r#"{{"terminal_id":{}}}"#, serde_json::to_string(id).unwrap())),
                "run-host",
            )
            .or_panic("close")
    }

    /// The whole served chain on one terminal: open, type, read, de-duplicate
    /// input, resize and read the new size from the client, follow, cancel the
    /// follow without touching the terminal, close, and see the ended state.
    ///
    /// @proves DV-11, DV-32
    #[test]
    fn a_terminal_is_served_through_the_whole_chain() {
        let (mut registry, id, _closed) = opened(120, 40);
        // Type a line whose answer is not its own echo.
        let line = "$a = 'anywhere-' + 'chain'; Write-Output ($a + '-ran')\r";
        let input = |input_id: &str| {
            raw(&format!(
                r#"{{"terminal_id":{},"input_id":{},"data_b64":"{}"}}"#,
                serde_json::to_string(&id).unwrap(),
                serde_json::to_string(input_id).unwrap(),
                STANDARD.encode(line.as_bytes())
            ))
        };
        let first = registry
            .operate("terminal.input", &input("in-1"), "run-host")
            .or_panic("input");
        assert_eq!(first, json!({"terminal_id": id, "input_id": "in-1", "accepted": true, "duplicate": false}));
        // The same identity with the same bytes is a duplicate, and types nothing.
        let again = registry
            .operate("terminal.input", &input("in-1"), "run-host")
            .or_panic("duplicate input");
        assert_eq!(again["duplicate"], true);
        let seen = until(&mut registry, &id, b"anywhere-chain-ran");
        assert_eq!(seen.windows(b"anywhere-chain-ran".len()).filter(|w| *w == b"anywhere-chain-ran").count(), 1, "a duplicate must not run the line twice");
        // Still running, with the size it was opened with.
        let running = status(&mut registry, &id);
        assert_eq!(running["state"], "running");
        assert_eq!((running["cols"].as_u64(), running["rows"].as_u64()), (Some(120), Some(40)));

        // Resize: the registry records it, and the client reports the new size.
        let resize = registry
            .operate(
                "terminal.resize",
                &raw(&format!(r#"{{"terminal_id":{},"resize_seq":"1","cols":100,"rows":30}}"#, serde_json::to_string(&id).unwrap())),
                "run-host",
            )
            .or_panic("resize");
        assert_eq!(resize, json!({"terminal_id": id, "resize_seq": "1", "cols": 100, "rows": 30, "applied": true}));
        registry
            .operate(
                "terminal.input",
                &raw(&format!(
                    r#"{{"terminal_id":{},"input_id":"in-2","data_b64":"{}"}}"#,
                    serde_json::to_string(&id).unwrap(),
                    STANDARD.encode(b"Write-Output ('size=' + [Console]::WindowWidth + 'x' + [Console]::WindowHeight)\r")
                )),
                "run-host",
            )
            .or_panic("size input");
        until(&mut registry, &id, b"size=100x30");
        // A stale sequence changes nothing and says so.
        let stale = registry
            .operate(
                "terminal.resize",
                &raw(&format!(r#"{{"terminal_id":{},"resize_seq":"0","cols":10,"rows":10}}"#, serde_json::to_string(&id).unwrap())),
                "run-host",
            )
            .or_panic("stale resize");
        assert_eq!((stale["applied"].as_bool(), stale["cols"].as_u64()), (Some(false), Some(100)));

        // Follow: a stream is opened, then cancelled. Cancelling the
        // observation does not touch the terminal (DV-32).
        let follow = registry
            .operate(
                "terminal.output",
                &raw(&format!(r#"{{"terminal_id":{},"offset":0,"follow":true}}"#, serde_json::to_string(&id).unwrap())),
                "run-host",
            )
            .or_panic("follow");
        assert_eq!(follow["mode"], "follow");
        let stream = follow["stream_id"].as_str().unwrap().to_owned();
        assert!(registry.close_observation(&stream));
        assert_eq!(status(&mut registry, &id)["state"], "running", "cancelling a follow must not end the terminal");
        // The cancelled stream is gone from the demand lane.
        assert_eq!(
            registry.next(&stream, None).err().map(|fault| fault.code_and_detail().0),
            Some("TERMINAL_NOT_FOUND")
        );

        // Close: the registry answers with the ended state, and the status
        // agrees afterwards.
        let closed = close(&mut registry, &id);
        assert_eq!(closed["state"], "closed");
        assert_eq!(status(&mut registry, &id)["state"], "closed");
        // Input to an ended terminal is refused as a state error, not found.
        assert_eq!(
            registry
                .operate("terminal.input", &input("in-9"), "run-host")
                .err()
                .map(|fault| fault.code_and_detail().0),
            Some("TERMINAL_STATE_INVALID")
        );
        assert!(registry.finish(), "finish must confirm the cleanup");
    }

    /// A client that exits on its own is reported `exited` with its own exit
    /// code, and the output it wrote before ending is still readable.
    #[test]
    fn a_client_that_exits_is_reported_exited_with_its_code() {
        let closed = Arc::new(AtomicBool::new(false));
        let host = host();
        let mut registry = Terminals::default();
        let cwd = super::super::powershell_rules::probe_directory(&host.selected().program)
            .or_else(|| std::env::temp_dir().into_os_string().into_string().ok())
            .expect("a UTF-8 directory");
        let params = raw(&format!(
            r#"{{"root":"C:\\","cwd":{},"cols":80,"rows":24,"policy":{{"apply_sandbox":false,"outside_sandbox":false}},"command":"Write-Output 'bye'; exit 7"}}"#,
            serde_json::to_string(&cwd).unwrap()
        ));
        let cancelled = || false;
        let opened = registry
            .open(&params, &host, Launch::local(&closed, &cancelled))
            .or_panic("the terminal must open");
        let id = opened["terminal_id"].as_str().unwrap().to_owned();
        until(&mut registry, &id, b"bye");
        // Poll the status until the watcher has published the end.
        let deadline = Instant::now() + PROMPT;
        loop {
            let status = status(&mut registry, &id);
            if status["state"] == "exited" {
                assert_eq!(status["exit_code"], 7);
                break;
            }
            assert_ne!(status["state"], "closed", "the device did not close it");
            assert_ne!(status["state"], "failed", "the exit could not be confirmed");
            assert!(Instant::now() < deadline, "the exit was not published inside {PROMPT:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(registry.finish(), "finish must confirm the cleanup");
    }

    /// W-R1 — a `resize` answered while the client is flooding output. The
    /// pump keeps the output pipe empty, so the console host is never held
    /// by a full pipe and `ResizePseudoConsole` returns. This is the
    /// acceptance condition for the registry.
    #[test]
    fn a_resize_is_answered_while_the_client_floods_output() {
        let (mut registry, id, _closed) = opened(80, 24);
        registry
            .operate(
                "terminal.input",
                &raw(&format!(
                    r#"{{"terminal_id":{},"input_id":"in-flood","data_b64":"{}"}}"#,
                    serde_json::to_string(&id).unwrap(),
                    STANDARD.encode(b"1..20000 | ForEach-Object { Write-Output ('line ' + $_) }\r")
                )),
                "run-host",
            )
            .or_panic("flood input");
        // Resize while the flood is running. The frame must come back.
        let started = Instant::now();
        let resize = registry
            .operate(
                "terminal.resize",
                &raw(&format!(r#"{{"terminal_id":{},"resize_seq":"1","cols":90,"rows":30}}"#, serde_json::to_string(&id).unwrap())),
                "run-host",
            )
            .or_panic("resize must be answered while output floods");
        assert_eq!(resize["applied"], true);
        assert!(started.elapsed() < Duration::from_secs(10), "the resize took {:?}", started.elapsed());
        close(&mut registry, &id);
        assert!(registry.finish(), "finish must confirm the cleanup");
    }

    /// W-R2 — the host's input ending closes an idle login terminal through
    /// the `closed` flag, without a `terminal.close` frame: the watcher sees
    /// the flag, and `finish` confirms the tree is gone.
    #[test]
    fn the_host_closing_its_input_ends_an_idle_terminal() {
        let (mut registry, id, closed) = opened(80, 24);
        // Let the shell reach its prompt, so the terminal is really idle.
        until(&mut registry, &id, b"PS ");
        closed.store(true, Ordering::Release);
        assert!(registry.finish(), "finish must confirm the cleanup");
        let ended = registry
            .operate("terminal.status", &raw(&format!(r#"{{"terminal_id":"{id}"}}"#)), "run-host")
            .or_panic("status after finish");
        assert_eq!(ended["state"], "closed");
    }
}
