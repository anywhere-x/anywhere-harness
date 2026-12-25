//! The POSIX pipe end one STDIO MCP instance uses, behind the names the
//! shared owner (`instance.rs`, `rpc.rs`) shares with the Windows file.
//!
//! Every function here is the existing `local_ipc::job` primitive under the
//! name the shared owner calls, so the owner reads the same on both hosts
//! and only this file differs. Nothing in it is new behaviour: the process
//! group, the non-blocking flag and the bounded `poll` are the ones the
//! STDIO owner has always used, moved here unchanged.
//!
//! * [`Input`] / [`Output`] are the child's stdin and stdout, made
//!   non-blocking by [`prepare`].
//! * [`Peer`] is the started child together with the [`Job`] that owns its
//!   process group: the only thing the shared owner holds for the peer's
//!   life, from launch to the final stop.

use std::{
    io::{self, Read},
    process::{ChildStdin, ChildStdout},
    time::{Duration, Instant},
};

use rustix::event::PollFlags;

use super::Launch;
use super::super::job::{self, Job};

pub(super) type Input = ChildStdin;
type ChildOutput = ChildStdout;
pub(super) type Owner = Job;

/// How long to wait for the rest of the process group to be gone after the
/// leader was stopped.
const GROUP_CHECK: Duration = Duration::from_millis(750);

/// One started STDIO peer on POSIX: the child's two pipe ends and the Job
/// that owns it.
pub(super) struct Peer {
    input: Option<Input>,
    output: Option<ChildOutput>,
    owner: Owner,
}

impl Peer {
    /// Start the peer in a process group of its own. Nothing is made
    /// non-blocking here: the owner does that once it holds both ends, so a
    /// failure there is reported the way it always was.
    pub(super) fn start(launch: &Launch) -> Result<Self, ()> {
        use std::os::unix::process::CommandExt;

        let mut command = launch.command();
        command.process_group(0);
        let mut child = job::spawn_locked(&mut command).map_err(|_| ())?;
        let input = child.stdin.take();
        let output = child.stdout.take();
        Ok(Self {
            input,
            output,
            owner: Job::new(child, true),
        })
    }

    /// Take the child's stdin, once. `None` when the launch left none.
    pub(super) fn take_input(&mut self) -> Option<Input> {
        self.input.take()
    }

    /// The child's stdout, borrowed for as long as the owner reads it.
    /// `None` when the launch left none.
    pub(super) fn output(&mut self) -> Option<Output<'_>> {
        Some(Output {
            pipe: self.output.as_mut()?,
            owner: &self.owner,
        })
    }

    /// Stop the peer: the whole process group, confirmed gone. The answer is
    /// whether that was confirmed, never whether it was merely attempted.
    pub(super) fn stop(mut self) -> bool {
        stop_job(&mut self.owner)
    }
}

/// The peer's stdout, read without blocking.
pub(super) struct Output<'a> {
    pipe: &'a mut ChildOutput,
    owner: &'a Owner,
}

impl Read for Output<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.pipe.read(buf)
    }
}

impl Output<'_> {
    /// Whether the peer's leader has exited. Does not wait.
    pub(super) fn exited(&self) -> io::Result<bool> {
        self.owner.exited()
    }
}

/// Whether the frame `bytes` may already be on the wire although the owner's
/// `write` has not yet been credited with any of it.
///
/// On POSIX it never is: the pipe is non-blocking, so `write` credits exactly
/// what it put on the wire, and an owner that has been credited nothing has
/// sent nothing. Windows, where the blocking write runs on a thread, answers
/// this differently.
pub(super) fn dispatched(_input: &Input, _bytes: &[u8]) -> bool {
    false
}

/// Make both ends of the peer's pipes non-blocking, so a read or write that
/// cannot proceed reports `WouldBlock` instead of parking the caller.
pub(super) fn prepare(input: &Input, output: &Output<'_>) -> io::Result<()> {
    job::nonblocking(input)?;
    job::nonblocking(&*output.pipe)
}

/// Whether the owner may go on: neither cancelled nor past `deadline`.
pub(super) fn check_deadline(deadline: Instant, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
    job::check_deadline(deadline, cancelled)
}

/// Wait one tick, bounded by `deadline`, so a poll loop re-checks its state.
pub(super) fn pause(deadline: Instant) -> io::Result<()> {
    job::pause(deadline)
}

/// Wait, bounded by `deadline`, until the peer's stdout has bytes to read.
pub(super) fn wait_input(output: &Output<'_>, deadline: Instant) -> io::Result<()> {
    job::wait_io(&*output.pipe, PollFlags::IN, deadline)
}

/// Wait, bounded by `deadline`, until the peer's stdin can take more bytes.
pub(super) fn wait_output(input: &Input, deadline: Instant) -> io::Result<()> {
    job::wait_io(input, PollFlags::OUT, deadline)
}

fn stop_job(job: &mut Job) -> bool {
    let group = job.observe_group();
    job.stop().is_ok() && group.is_none_or(|group| group.absent(GROUP_CHECK))
}
