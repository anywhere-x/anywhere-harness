//! Own the original child until it is safe to release its process-group identity.

use std::{
    io,
    os::fd::AsFd,
    process::Child,
    time::{Duration, Instant},
};

use super::exit_fact;

use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    io::Errno,
    process::{
        Pid, Signal, WaitId, WaitIdOptions, getpgid, getpgrp, getsid, kill_process_group,
        test_kill_process_group, waitid,
    },
};

const WAIT_TICK: Duration = Duration::from_millis(15);
const STOP_LIMIT: Duration = Duration::from_secs(2);

/// Serialize `Command::spawn` inside this process. On macOS the standard
/// library builds a `Stdio::piped()` pipe with `pipe(2)` followed by a
/// separate `FIOCLEX` (there is no `pipe2` on this host), so a second thread
/// that forks in between inherits the still-inheritable pipe ends. Children
/// that keep such an end open (a backgrounded `sleep` is the observed case)
/// hold the far side of an unrelated session's stdin pipe and delay its EOF
/// by their whole lifetime. Taking one lock around every spawn removes the
/// concurrent-fork window; Linux is unaffected but shares the call path.
pub(super) fn spawn_locked(command: &mut std::process::Command) -> io::Result<Child> {
    static SPAWN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = SPAWN_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    command.spawn()
}

pub(super) struct Job {
    child: Child,
    pid: Pid,
    owns_group: bool,
    reaped: bool,
    stop_attempted: bool,
}

impl Job {
    pub(super) fn new(child: Child, owns_group: bool) -> Self {
        let pid = Pid::from_child(&child);
        Self {
            child,
            pid,
            owns_group,
            reaped: false,
            stop_attempted: false,
        }
    }

    pub(super) fn wait_for_group(
        &mut self,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> io::Result<()> {
        loop {
            check_deadline(deadline, cancelled)?;
            if self.exited()? {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            if getpgid(Some(self.pid)) == Ok(self.pid)
                && getsid(Some(self.pid)) == Ok(self.pid)
                && getpgrp() != self.pid
            {
                self.owns_group = true;
                return Ok(());
            }
            pause(deadline)?;
        }
    }

    pub(super) fn observe_group(&self) -> Option<GroupObservation> {
        (!self.reaped && self.owns_group).then_some(GroupObservation(self.pid))
    }

    /// Relinquish an explicitly started, unmanaged process on Runtime shutdown.
    /// The caller closes the output descriptor and the host is exiting.
    pub(super) fn release(mut self) {
        if matches!(self.exited(), Ok(true)) {
            let _ = self.reap();
        }
        self.stop_attempted = true;
    }

    pub(super) fn exited(&self) -> io::Result<bool> {
        loop {
            match waitid(
                WaitId::Pid(self.pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ) {
                Ok(status) => return Ok(status.is_some()),
                Err(Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// After WNOWAIT observes exit, reaping relinquishes all group signal
    /// rights and turns the status into the shared fact at once. No
    /// `ExitStatus` leaves this module.
    pub(super) fn reap(&mut self) -> io::Result<ExitFact> {
        self.reaped = true;
        self.child.wait().map(exit_fact::of_status)
    }

    pub(super) fn stop(&mut self) -> io::Result<ExitFact> {
        if let Err(error) = self.request_stop() {
            if !self.reaped && matches!(self.exited(), Ok(true)) {
                let _ = self.reap();
            }
            return Err(error);
        }
        let deadline = Instant::now() + STOP_LIMIT;
        loop {
            if self.exited()? {
                return self.reap();
            }
            check_deadline(deadline, &|| false)?;
            pause(deadline)?;
        }
    }

    /// Signal only while this object still owns the unreaped leader. The
    /// caller keeps observing the child even after the receipt budget expires.
    pub(super) fn request_stop(&mut self) -> io::Result<bool> {
        if self.reaped || std::mem::replace(&mut self.stop_attempted, true) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        // ECHILD also catches a host configuration that reaps behind our back.
        let exited = self.exited()?;
        if self.owns_group {
            if self.pid == getpgrp() {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            return match kill_process_group(self.pid, Signal::KILL) {
                Ok(()) => Ok(true),
                Err(Errno::SRCH) => Ok(false),
                Err(Errno::PERM) if exited => Ok(false),
                #[cfg(target_os = "macos")]
                Err(Errno::PERM) => self.confirm_exit_after_group_denial(),
                Err(error) => Err(error.into()),
            };
        }
        if exited {
            return Ok(false);
        }
        self.child.kill()?;
        Ok(true)
    }

    #[cfg(target_os = "macos")]
    fn confirm_exit_after_group_denial(&self) -> io::Result<bool> {
        // Darwin can deny the group signal during exit, before waitid
        // publishes the original leader's exit. Keep it unreaped while
        // checking for that fact. A live leader retains the original error.
        let deadline = Instant::now() + Duration::from_millis(250);
        loop {
            if self.exited()? {
                return Ok(false);
            }
            if Instant::now() >= deadline {
                return Err(Errno::PERM.into());
            }
            pause(deadline)?;
        }
    }
}

/// Existence evidence only. Holding this value confers no signal authority.
#[derive(Clone, Copy)]
pub(super) struct GroupObservation(Pid);

impl GroupObservation {
    pub(super) fn absent(self, budget: Duration) -> bool {
        let deadline = Instant::now() + budget;
        loop {
            match test_kill_process_group(self.0) {
                Err(Errno::SRCH) => return true,
                // Darwin may report EPERM during group exit before reporting
                // ESRCH. Neither EPERM nor a successful probe proves absence.
                Ok(()) | Err(Errno::INTR | Errno::PERM) if Instant::now() < deadline => (),
                _ => return false,
            }
            if pause(deadline).is_err() {
                return false;
            }
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        if !self.reaped && !self.stop_attempted {
            let _ = self.stop();
        }
    }
}

/// The shared exit fact this module turns a reaped status into.
pub(super) use super::exit_fact::ExitFact;

pub(super) fn nonblocking(fd: impl AsFd) -> io::Result<()> {
    let flags = fcntl_getfl(&fd)?;
    fcntl_setfl(&fd, flags | OFlags::NONBLOCK)?;
    Ok(())
}

pub(super) fn check_deadline(deadline: Instant, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
    if cancelled() {
        Err(io::ErrorKind::ConnectionAborted.into())
    } else if Instant::now() >= deadline {
        Err(io::ErrorKind::TimedOut.into())
    } else {
        Ok(())
    }
}

pub(super) fn pause(deadline: Instant) -> io::Result<()> {
    let duration = deadline
        .saturating_duration_since(Instant::now())
        .min(WAIT_TICK);
    wait_poll(&mut [], duration)
}

pub(super) fn wait_io(fd: &impl AsFd, interest: PollFlags, deadline: Instant) -> io::Result<()> {
    let duration = deadline
        .saturating_duration_since(Instant::now())
        .min(WAIT_TICK);
    wait_poll(&mut [PollFd::new(fd, interest)], duration)
}

fn wait_poll(fds: &mut [PollFd<'_>], duration: Duration) -> io::Result<()> {
    let timeout = Timespec {
        tv_sec: duration.as_secs() as _,
        tv_nsec: duration.subsec_nanos().into(),
    };
    match poll(fds, Some(&timeout)) {
        Ok(_) | Err(Errno::INTR) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
