//! The write end of one STDIO MCP peer's stdin on Windows, made to behave
//! like the non-blocking POSIX pipe the shared owner (`instance.rs`) writes
//! to.
//!
//! # The problem
//!
//! The owner writes a frame with a deadline: it calls `write`, and when the
//! pipe reports `WouldBlock` it waits a bounded tick and tries again, so a
//! peer that stops draining its stdin never parks the Device. On Windows an
//! anonymous pipe has no non-blocking mode and no query for free buffer
//! space; `write` is an ordinary blocking call. A stuck peer would park the
//! owner's thread inside `write` forever.
//!
//! # The shape
//!
//! So the blocking call is moved to a thread of this instance's own — one
//! writer thread per peer, holding the only handle to the peer's stdin.
//! The owner never touches the handle. A frame is handed over exactly once;
//! after that every `write` the owner makes for that frame only waits, with
//! the owner's own deadline, for the thread's progress on it. A deadline that
//! passes is reported as `WouldBlock`, exactly as the POSIX pipe would, and
//! the owner's existing loop decides what that means (try again, or abandon).
//!
//! # A frame is identified by its bytes
//!
//! The owner's loop retries the *same* frame until it is written, and may
//! give up on one frame and present a *different* one next (a best-effort
//! cancellation after an abandoned request). So the thread's report must be
//! tied to the frame it is about, not merely to "something is in flight":
//! `write` for bytes that are not the frame in flight first waits for that
//! frame's report, then answers `WouldBlock` so the owner retries with its
//! own deadline and state checks. That way a report of completion is never
//! credited to a frame that was not sent.
//!
//! # A stuck write is ended by stopping the peer, never by waiting
//!
//! A thread blocked in `write` cannot be interrupted from outside, and this
//! module does not try. When the owner gives up on a write — its deadline
//! passed, or the caller cancelled — it stops the instance. The owner's
//! reader thread then terminates the peer's Job; the peer's stdin read end
//! closes with it, and the blocked `write` fails at once with a broken pipe.
//! The thread sees that and ends. Nothing waits on the thread.
//!
//! # What is not promised
//!
//! That a stuck thread ends by a given time: it ends when the peer's stdin
//! closes, which the owner's stop brings about. The instance is never reused
//! after a write that was abandoned.

use std::{
    fs::File,
    io::{self, Write},
    sync::mpsc,
    thread,
};

/// What the writer thread reports about the one frame it is writing.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Progress {
    /// The whole frame is on the wire.
    Done,
    /// The pipe failed. Whether any prefix is on the wire is not known.
    Broken,
}

/// The owner's handle to the writer thread. Dropping it closes the frame
/// channel, which ends the thread once it has written what it holds; the
/// thread then drops the handle, and that is the peer's stdin EOF.
pub(super) struct Input {
    frames: mpsc::Sender<Box<[u8]>>,
    progress: mpsc::Receiver<Progress>,
    /// The frame handed over and not yet reported finished. It is what the
    /// next report is about, and what a later `write` is compared with.
    in_flight: Option<Box<[u8]>>,
}

impl Input {
    /// Start the writer thread for `stdin`. The thread owns the handle from
    /// here on; the caller does not use it again.
    pub(super) fn start(stdin: File) -> io::Result<Self> {
        let (frames, frame_rx) = mpsc::channel();
        let (progress, progress_rx) = mpsc::channel();
        thread::Builder::new()
            .name("device-mcp-writer".into())
            .spawn(move || writer(stdin, frame_rx, progress))?;
        Ok(Self {
            frames,
            progress: progress_rx,
            in_flight: None,
        })
    }

    /// Take one report if it has arrived. `Pending` leaves the frame in
    /// flight; the caller keeps it and asks again.
    fn collect(&mut self) -> Collected {
        // A bounded look, never a blocking one: the owner's loop calls again
        // after its own tick, re-checking its deadline and the instance's
        // state in between.
        match self.progress.recv_timeout(super::pipe::TICK) {
            Ok(Progress::Done) => Collected::Done,
            Ok(Progress::Broken) => Collected::Broken,
            Err(mpsc::RecvTimeoutError::Timeout) => Collected::Pending,
            Err(mpsc::RecvTimeoutError::Disconnected) => Collected::Broken,
        }
    }

    /// Whether `bytes` is the frame handed to the writer thread and not yet
    /// reported finished.
    ///
    /// This is the fact the owner cannot get from `write`'s return value
    /// alone: once a frame is handed over, the thread may be blocked in the
    /// middle of it for as long as the peer declines to read, and how much
    /// of it is on the wire is not knowable from here. The owner asks this
    /// when its deadline passes, to tell "nothing was sent" from "sent, and
    /// I cannot say how much" — which decides whether the instance is
    /// stopped or left whole.
    pub(super) fn dispatched(&self, bytes: &[u8]) -> bool {
        self.in_flight.as_deref() == Some(bytes)
    }
}

/// What one bounded look at the progress channel found.
enum Collected {
    /// The frame in flight was written whole.
    Done,
    /// Nothing yet about the frame.
    Pending,
    /// The pipe failed on the frame.
    Broken,
}

impl Write for Input {
    /// The owner's non-blocking contract, kept: hand `bytes` over the first
    /// time and wait for them, bounded by the caller's deadline as the owner
    /// re-issues the call. This `write` never blocks for longer than one
    /// tick: it reports whether the frame in flight is done, and `WouldBlock`
    /// while it is not.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.in_flight.as_deref() != Some(bytes) {
            // Not the frame in flight. If one is, its pending report belongs
            // to it: wait for that report rather than crediting it to `bytes`.
            if let Some(pending) = self.in_flight.take() {
                match self.collect() {
                    Collected::Done => {}
                    Collected::Pending => {
                        self.in_flight = Some(pending);
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                    Collected::Broken => return Err(io::ErrorKind::BrokenPipe.into()),
                }
            }
            let frame: Box<[u8]> = bytes.into();
            self.frames
                .send(Box::clone(&frame))
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            self.in_flight = Some(frame);
        }
        match self.collect() {
            Collected::Done => {
                self.in_flight = None;
                Ok(bytes.len())
            }
            Collected::Pending => Err(io::ErrorKind::WouldBlock.into()),
            Collected::Broken => {
                self.in_flight = None;
                Err(io::ErrorKind::BrokenPipe.into())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The thread: take frames in order, write each one blocking to completion,
/// report `Done`, and go on to the next. A failed write is reported once and
/// the thread ends: the pipe is no longer a trustworthy frame boundary.
fn writer(mut stdin: File, frames: mpsc::Receiver<Box<[u8]>>, progress: mpsc::Sender<Progress>) {
    for frame in frames {
        let mut offset = 0;
        while offset < frame.len() {
            match stdin.write(&frame[offset..]) {
                // A write that takes nothing is a pipe that will take no more.
                Ok(0) => {
                    let _ = progress.send(Progress::Broken);
                    return;
                }
                Ok(count) => offset += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                Err(_) => {
                    let _ = progress.send(Progress::Broken);
                    return;
                }
            }
        }
        if progress.send(Progress::Done).is_err() {
            return;
        }
    }
    // The owner dropped its sender: this is the peer's stdin EOF.
    let _ = stdin.flush();
    drop(stdin);
}
