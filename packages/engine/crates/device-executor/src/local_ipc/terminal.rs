use std::{
    ffi::OsString,
    fs::File,
    io::{self, Read, Write},
    os::unix::ffi::OsStringExt,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::{
    event::PollFlags,
    fs::{Mode, OFlags, open},
    pty::{grantpt, ptsname, unlockpt},
    termios::{Winsize, tcsetwinsize},
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use super::{
    Fault, files,
    job::{self, Job},
    launch,
    sandbox::Policy,
    shell::{CommandParams, Environment, Shell},
    terminal_registry::{
        self, Authority, Client, InputReceipts, LOCAL, Record, Registry, Recheck, unconfirmed,
    },
    terminal_stream::{End, Observations, Output, Wake},
};

const PROBE_LIMIT: Duration = Duration::from_secs(3);
const INPUT_TIMEOUT: Duration = Duration::from_millis(750);

pub(super) const OPERATIONS: &[&str] = &[
    "terminal.open",
    "terminal.status",
    "terminal.input",
    "terminal.resize",
    "terminal.output",
    "terminal.close",
];

/// The one policy the terminal probe asks for, chosen per host so the probe
/// exercises exactly what the host will later be declared to serve.
#[cfg(target_os = "macos")]
const PROBE_POLICY: &str = r#"{"apply_sandbox":true,"outside_sandbox":false}"#;
#[cfg(target_os = "linux")]
const PROBE_POLICY: &str = r#"{"apply_sandbox":false,"outside_sandbox":false}"#;

/// The POSIX terminal registry: the shared `Registry` over this host's
/// client. Everything after `open` — `status`, `input`, `resize`, `output`,
/// `close`, the observations and the retirement — is `terminal_registry`'s;
/// this file states the launch and the three calls in `Client`.
pub(super) type Terminals = Registry<Control>;

/// This host's client: the PTY master, or nothing once the drive thread has
/// closed it.
type Control = Arc<Mutex<Option<Arc<File>>>>;

#[cfg(test)]
#[path = "terminal_tests.rs"]
mod tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenParams {
    root: String,
    cwd: String,
    #[serde(default, deserialize_with = "files::present")]
    command: Option<String>,
    #[serde(default)]
    env: Environment,
    policy: Policy,
    cols: u16,
    rows: u16,
}

impl Terminals {
    /// Establish that this host can run a terminal through the whole chain:
    /// allocate, launch, resize, feed input and read the exit. The probe asks
    /// only for a policy the host can honor. macOS has the verified Seatbelt
    /// mechanism, so it proves the restricted terminal (DV-11: a restricted
    /// PTY is declared only after its own creation and I/O chain passes).
    /// On Linux, Bubblewrap currently serves non-interactive commands. The
    /// terminal probe checks the unsandboxed PTY and rejects restricted PTY
    /// requests before allocation (DV-11).
    pub(super) fn probe(
        shell: &Shell,
        closed: &Arc<AtomicBool>,
        cancelled: &dyn Fn() -> bool,
    ) -> bool {
        let Ok(policy) = serde_json::from_str(PROBE_POLICY) else {
            return false;
        };
        let params = OpenParams {
            root: "/".into(),
            cwd: "/".into(),
            command: Some(
                concat!(
                    "test -t 0 && test -t 1 && test -t 2 && : </dev/tty && ",
                    "IFS= read -r marker && test \"$marker\" = start && stty size && printf ready"
                )
                .into(),
            ),
            env: Environment::default(),
            policy,
            cols: 80,
            rows: 24,
        };
        let Ok(record) = Record::open(shell, params, closed, &[], LOCAL, cancelled) else {
            return false;
        };
        let mut observations = Observations::default();
        let Ok(opened) = observations.open("probe", 0, Arc::clone(&record.output), None) else {
            return false;
        };
        let stream = opened["stream_id"].as_str().unwrap();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let wake: Wake = Arc::new(move || {
            let _ = send.try_send(());
        });
        if !matches!(
            observations.next(stream, LOCAL.subject, Some(&wake)),
            Ok(None)
        ) || record.control.set_size(81, 25).is_err()
            || !matches!(record.control.deliver(b"start\n"), Ok(true))
        {
            return false;
        }
        let deadline = Instant::now() + PROBE_LIMIT;
        let mut bytes = Vec::new();
        while job::check_deadline(deadline, cancelled).is_ok() {
            match observations.next(stream, LOCAL.subject, Some(&wake)) {
                Ok(Some(event)) if event["kind"] == "data" => {
                    let Ok(data) = STANDARD.decode(event["data_b64"].as_str().unwrap()) else {
                        return false;
                    };
                    bytes.extend(data);
                }
                Ok(Some(event)) => {
                    return event["kind"] == "end"
                        && event["state"] == "exited"
                        && event["exit_code"] == 0
                        && bytes.ends_with(b"25 81\r\nready");
                }
                Ok(None) => {
                    let _ =
                        receive.recv_timeout(deadline.saturating_duration_since(Instant::now()));
                }
                Err(_) => return false,
            }
        }
        false
    }

    pub(super) fn open(
        &mut self,
        raw: &RawValue,
        shell: &Shell,
        closed: &Arc<AtomicBool>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        self.open_inner(raw, shell, closed, &[], LOCAL, cancelled)
    }

    pub(super) fn open_authorized(
        &mut self,
        raw: &RawValue,
        shell: &Shell,
        closed: &Arc<AtomicBool>,
        subject: &str,
        sandbox_denials: &[PathBuf],
        recheck: Recheck<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        self.open_inner(
            raw,
            shell,
            closed,
            sandbox_denials,
            Authority {
                subject: Some(subject),
                recheck,
            },
            cancelled,
        )
    }

    fn open_inner(
        &mut self,
        raw: &RawValue,
        shell: &Shell,
        closed: &Arc<AtomicBool>,
        sandbox_denials: &[PathBuf],
        authority: Authority<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let params: OpenParams = files::parse(raw)?;
        self.prune();
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| launch_failed())?;
        let id = format!("term-{:032x}", u128::from_be_bytes(nonce));
        if self.records.contains_key(&id) {
            return Err(launch_failed());
        }
        let (cols, rows) = (params.cols, params.rows);
        let record = Record::open(shell, params, closed, sandbox_denials, authority, cancelled)?;
        self.records.insert(id.clone(), record);
        Ok(
            json!({"terminal_id": id, "state": "running", "cols": cols, "rows": rows}),
        )
    }
}

impl Record<Control> {
    fn open(
        shell: &Shell,
        p: OpenParams,
        closed: &Arc<AtomicBool>,
        sandbox_denials: &[PathBuf],
        Authority { subject, recheck }: Authority<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Self, Fault> {
        terminal_registry::dimensions(p.cols, p.rows)?;
        #[cfg(target_os = "linux")]
        if p.policy.requested() {
            return Err(files::unsupported("Restricted Local terminals are not verified on this host"));
        }
        let allocation = allocate(p.cols, p.rows).map_err(|_| launch_failed())?;
        let cmd = CommandParams {
            root: p.root,
            cwd: p.cwd,
            command: p.command,
            policy: p.policy,
            env: p.env,
            sandbox_denials,
        };
        let (cwd, profile, bootstrap) = shell.prepare(cmd, Some(&allocation.slave))?;
        let descriptor = allocation.master.try_clone().map_err(|_| launch_failed())?;
        let control = Arc::new(Mutex::new(Some(Arc::new(descriptor))));
        let started = launch::start_terminal_admitted(
            &cwd,
            profile.as_deref(),
            &allocation.slave,
            &bootstrap,
            recheck,
            &|| cancelled() || closed.load(Ordering::Acquire),
        )?;
        drop(allocation.guard);
        drop(started.output);
        let output = Arc::new(Output::default());
        let stop = Arc::new(AtomicBool::new(false));
        let worker_output = Arc::clone(&output);
        let worker_stop = Arc::clone(&stop);
        let worker_control = Arc::clone(&control);
        let host_closed = Arc::clone(closed);
        let worker = thread::Builder::new()
            .name("local-terminal".into())
            .spawn(move || {
                drive(
                    started.job,
                    allocation.master,
                    worker_control,
                    worker_output,
                    worker_stop,
                    host_closed,
                );
            })
            .map_err(|_| {
                launch::unknown("Local terminal startup and process cleanup are unconfirmed")
            })?;
        Ok(Self {
            subject: subject.map(Box::from),
            control,
            stop,
            output,
            worker: Some(worker),
            cols: p.cols,
            rows: p.rows,
            resize_sequence: "0".into(),
            input_receipts: InputReceipts::default(),
        })
    }
}

/// The client handle a call reaches the master through: the cloned descriptor,
/// or the state refusal once the drive thread has closed it.
fn master(control: &Control) -> Result<Arc<File>, Fault> {
    control
        .lock()
        .unwrap()
        .as_ref()
        .cloned()
        .ok_or_else(terminal_registry::state_invalid)
}

impl Client for Control {
    /// Offer the whole of `input` to the master, bounded by `INPUT_TIMEOUT`.
    /// A prefix accepted and then a full pipe is `Ok(false)`; nothing accepted
    /// is the refusal, because the stream is unchanged.
    fn deliver(&self, input: &[u8]) -> Result<bool, Fault> {
        let descriptor = master(self)?;
        let mut control = descriptor.as_ref();
        let mut remaining = input;
        let deadline = Instant::now() + INPUT_TIMEOUT;
        while !remaining.is_empty() {
            if Instant::now() >= deadline {
                break;
            }
            match control.write(remaining) {
                Ok(0) => break,
                Ok(count) => remaining = &remaining[count..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if job::wait_io(control, PollFlags::OUT, deadline).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        if remaining.is_empty() {
            return Ok(true);
        }
        if remaining.len() != input.len() {
            return Ok(false);
        }
        Err(Fault::failed(
            "DEVICE_UNAVAILABLE",
            "Local terminal could not receive input",
            false,
        ))
    }

    fn set_size(&self, cols: u16, rows: u16) -> Result<(), Fault> {
        set_size(master(self)?.as_ref(), cols, rows)
            .map_err(|_| unconfirmed("Local terminal resize is unconfirmed"))
    }

    fn running(&self) -> Result<(), Fault> {
        master(self).map(|_| ())
    }
}
struct Allocation {
    master: File,
    slave: PathBuf,
    guard: File,
}

fn allocate(cols: u16, rows: u16) -> io::Result<Allocation> {
    // Both hosts multiplex PTYs through the same clone device: every open
    // allocates a fresh pair, and the user side's name comes from `ptsname`
    // (`/dev/ttys<N>` on Darwin, `/dev/pts/<N>` on Linux). Close-on-exec is
    // requested in the same syscall, so a command launched concurrently can
    // never inherit another PTY's master. On Linux `grantpt` is a no-op: the
    // devpts owner and mode are set by the kernel at allocation.
    let master = open(
        "/dev/ptmx",
        OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    grantpt(&master)?;
    unlockpt(&master)?;
    job::nonblocking(&master)?;
    let slave = PathBuf::from(OsString::from_vec(
        ptsname(&master, Vec::new())?.into_bytes(),
    ));
    let guard = launch::open_pty_slave(&slave)?;
    // The slave must already be open before the terminal is given geometry.
    set_size(&guard, cols, rows)?;
    Ok(Allocation {
        master: File::from(master),
        slave,
        guard,
    })
}

fn set_size(fd: impl std::os::fd::AsFd, cols: u16, rows: u16) -> io::Result<()> {
    tcsetwinsize(
        fd,
        Winsize {
            ws_row: rows,
            ws_col: cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        },
    )?;
    Ok(())
}

fn drive(
    mut job: Job,
    mut master: File,
    control: Control,
    output: Arc<Output>,
    stop: Arc<AtomicBool>,
    host_closed: Arc<AtomicBool>,
) {
    let mut closing_group = None;
    let mut end = loop {
        match job.exited() {
            // The exit is a fact about the leader, read through waitid before
            // anything is reaped. A host may report EPERM while only the
            // unreaped leader remains; reaping that original child is what
            // establishes a natural exit.
            Ok(true) => {
                break job
                    .reap()
                    // A natural exit: the reason (exited, not closed) is
                    // carried by the `End` variant, not by the fact.
                    .map(|status| End::Exited(status.shown_code()))
                    .unwrap_or(End::Unconfirmed);
            }
            Err(_) => break End::Unconfirmed,
            Ok(false) => (),
        }
        if stop.load(Ordering::Acquire) || host_closed.load(Ordering::Acquire) {
            closing_group = job.observe_group();
            break job
                .stop()
                .map(|status| {
                    // The device closed this terminal, so the ending is
                    // described as a stop, from the stop call's own result.
                    End::Closed(status.shown_code())
                })
                .unwrap_or(End::Unconfirmed);
        }
        // Only `waitid` ends this loop. Whatever the master reports once the
        // user side is gone (Darwin raises EIO; the Linux behaviour is not yet
        // measured on a real host) is treated the same way: no bytes are
        // assumed, and the loop waits for the exit fact. A read error is
        // therefore never interpreted as "the process ended".
        let drained = drain(&mut master, &output);
        let tick = Instant::now() + Duration::from_millis(15);
        let waiting = match drained {
            Ok(true) => continue,
            Ok(false) => job::wait_io(&master, PollFlags::IN, tick),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => break End::Unconfirmed,
            Err(_) => job::pause(tick),
        };
        if waiting.is_err() {
            break End::Unconfirmed;
        }
    };
    drop(job);
    // After reaping, drain the available tail before announcing the end. A
    // descendant holding the slave open cannot keep the Runtime in this loop.
    for _ in 0..16 {
        match drain(&mut master, &output) {
            Ok(true) => (),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                end = End::Unconfirmed;
                break;
            }
            _ => break,
        }
    }
    drop(control.lock().unwrap().take());
    drop(master);
    // The observation only tests for disappearance. The owner has already
    // reaped the leader, relinquishing any right to signal this group.
    if matches!(end, End::Closed(_))
        && closing_group.is_none_or(|group| !group.absent(Duration::from_millis(750)))
    {
        end = End::Unconfirmed;
    }
    output.finish(end);
}

fn drain(master: &mut File, output: &Output) -> io::Result<bool> {
    let mut bytes = [0; 8192];
    for _ in 0..16 {
        match master.read(&mut bytes) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(count) => {
                if !output.append(&bytes[..count]) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

use terminal_registry::launch_failed;
