//! The Windows pipe end one STDIO MCP instance uses, behind the names the
//! shared owner (`instance.rs`, `rpc.rs`) shares with the POSIX file.
//!
//! # Why this file exists
//!
//! The POSIX owner makes both pipes non-blocking and waits on them with
//! `poll`. A Windows anonymous pipe has neither: no `O_NONBLOCK`, and no
//! query for free buffer space on the write side. What it does have is
//! `PeekNamedPipe` on the read side, exposed by the Job crate as
//! `Stdio::readable` / `Stdio::read_ready` — a read that never blocks,
//! because it asks the pipe how many bytes are already there and reads only
//! that many.
//!
//! # Reading: the same promise by another route
//!
//! `Stdio::read_ready` answers `Ok(0)` for two different situations: nothing
//! on the pipe *yet*, and every writer gone. The shared reader turns `Ok(0)`
//! into "end of stream", so the two must not be confused here. [`Output`]
//! keeps them apart: when the Job holds no process any more there is no
//! writer left that could ever put another byte on the pipe, and only then
//! does `read` report `Ok(0)`. "Nothing yet" is reported as `WouldBlock`,
//! which is what the POSIX pipe says in the same situation, so the reader
//! takes the same bounded wait on both hosts.
//!
//! # Writing
//!
//! The write half is where Windows genuinely differs, and `input_windows.rs`
//! handles it: the blocking write runs on a thread of the instance's own so
//! the owner's deadline stays the owner's. Waiting for the pipe to take more
//! bytes has no Windows equivalent, so [`wait_output`] is a plain bounded
//! pause: the owner re-asks the writer thread's progress after it.
//!
//! # Ownership
//!
//! The peer is the Runtime's own process, not a user's background command:
//! it is enrolled in its Job at start, so the kernel reclaims it when the
//! Device's last Job handle closes, even if the Device itself is killed.
//! [`Peer::stop`] still ends it explicitly, and confirms that the whole tree
//! is gone.
//!
//! # What is deliberately not here
//!
//! No `unsafe`. Everything is the Job crate's safe API. The one place the
//! Device would need it — asking a pipe for its pending byte count — is
//! already `Stdio::readable`, behind that crate's audited boundary.

use std::{
    io::{self, Read},
    time::{Duration, Instant},
};

use anywhere_device_job_windows::{Stdio, Tree, launch_with_stdio_stderr_discarded};

use super::Launch;
use super::input_windows;

pub(super) use input_windows::Input;

/// What holds the original child: the Job and the leader, and the right to
/// stop the whole tree.
pub(super) type Owner = Tree;

/// One wait between two attempts. Bounded so the owner re-checks its own
/// deadline and the instance's state between attempts.
pub(super) const TICK: Duration = Duration::from_millis(15);

/// How long to wait for the whole tree to be gone after it was terminated.
/// The same bound the Windows command host gives its own stop.
const STOP_LIMIT: Duration = Duration::from_secs(2);

/// One started STDIO peer on Windows: the Job that owns the tree, and the
/// parent's two ends of its pipes.
pub(super) struct Peer {
    io: Option<Stdio>,
    owner: Owner,
}

impl Peer {
    /// Start the peer: created already inside its Job, with its stderr sent
    /// to the null device so nothing it writes there can reach the protocol
    /// stream. The Job is enrolled at once — the peer is the Runtime's own —
    /// and a Job that cannot be enrolled leaves nothing running.
    pub(super) fn start(launch: &Launch) -> Result<Self, ()> {
        let program = launch.program().ok_or(())?;
        let started = launch_with_stdio_stderr_discarded(&program).map_err(|_| ())?;
        let anywhere_device_job_windows::StartedStdio { tree, io } = started;
        let mut peer = Self {
            io: Some(io),
            owner: tree,
        };
        if peer.owner.enroll().is_err() {
            let _ = peer.owner.terminate(STOP_LIMIT);
            return Err(());
        }
        Ok(peer)
    }

    /// Take the child's stdin, once: handed to a writer thread of this
    /// instance's own, which from here on holds the only write end.
    /// `None` when the launch left none, or the thread could not be started.
    pub(super) fn take_input(&mut self) -> Option<Input> {
        let io = self.io.as_mut()?;
        let stdin = io.stdin()?.try_clone().ok()?;
        // The parent's own write end goes first, so the clone the thread
        // holds is the only one left: when the thread drops it, the peer's
        // stdin is at EOF, not merely quiet.
        io.close_stdin();
        Input::start(stdin).ok()
    }

    /// The child's stdout, borrowed for as long as the owner reads it.
    /// `None` when the launch left none.
    pub(super) fn output(&mut self) -> Option<Output<'_>> {
        Some(Output {
            io: self.io.as_mut()?,
            owner: &self.owner,
        })
    }

    /// Stop the peer: the whole tree, confirmed gone. The answer is whether
    /// that was confirmed, never whether it was merely attempted.
    pub(super) fn stop(self) -> bool {
        self.owner.terminate(STOP_LIMIT).is_ok()
            && matches!(self.owner.tree_gone(), Ok(true))
    }
}

/// The peer's stdout, read without ever blocking.
pub(super) struct Output<'a> {
    io: &'a mut Stdio,
    owner: &'a Owner,
}

impl Read for Output<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = self.io.read_ready(buf)?;
        if count != 0 || buf.is_empty() {
            return Ok(count);
        }
        // Nothing waiting. That is the end only when no writer is left: the
        // leader has exited and the Job holds no process that could hold the
        // write end.
        match self.owner.tree_gone() {
            Ok(true) => Ok(0),
            // Still a writer, or the Job cannot be asked: report "not yet"
            // and let the owner's own deadline end the wait, rather than
            // claim an end unobserved.
            Ok(false) | Err(_) => Err(io::ErrorKind::WouldBlock.into()),
        }
    }
}

impl Output<'_> {
    /// Whether the peer's leader has exited. Does not wait.
    pub(super) fn exited(&self) -> io::Result<bool> {
        Ok(self.owner.leader_exited())
    }
}

/// Whether the frame `bytes` may already be on the wire although the owner's
/// `write` has not yet been credited with any of it: here, whether it is the
/// frame the writer thread holds. A thread blocked in the middle of a frame
/// the peer will not read is exactly the case the owner cannot see in a
/// byte count.
pub(super) fn dispatched(input: &Input, bytes: &[u8]) -> bool {
    input.dispatched(bytes)
}

/// Nothing to prepare: a Windows anonymous pipe has no non-blocking mode.
/// The owner's reads never block ([`Output`]) and its writes run on the
/// writer thread (`input_windows.rs`).
pub(super) fn prepare(_input: &Input, _output: &Output<'_>) -> io::Result<()> {
    Ok(())
}

/// Whether the owner may go on: neither cancelled nor past `deadline`. The
/// same three answers `local_ipc::job::check_deadline` gives on POSIX, which
/// the shared owner matches on.
pub(super) fn check_deadline(deadline: Instant, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
    if cancelled() {
        Err(io::ErrorKind::ConnectionAborted.into())
    } else if Instant::now() >= deadline {
        Err(io::ErrorKind::TimedOut.into())
    } else {
        Ok(())
    }
}

/// Wait one tick, bounded by `deadline`, so a polling loop re-checks its
/// state. `poll` with no descriptor, as the POSIX owner does.
pub(super) fn pause(deadline: Instant) -> io::Result<()> {
    let duration = deadline
        .saturating_duration_since(Instant::now())
        .min(TICK);
    std::thread::sleep(duration);
    Ok(())
}

/// Wait for the peer's stdout to have bytes. A Windows anonymous pipe has no
/// readiness notification that is safe to reach from here, so this is a
/// plain bounded pause: the reader calls `read` again after it.
pub(super) fn wait_input(_output: &Output<'_>, deadline: Instant) -> io::Result<()> {
    pause(deadline)
}

/// Wait for the peer's stdin to be able to take more bytes. There is no query
/// for a Windows pipe's free buffer space; the owner asks the writer thread's
/// progress again after this pause.
pub(super) fn wait_output(_input: &Input, deadline: Instant) -> io::Result<()> {
    pause(deadline)
}
