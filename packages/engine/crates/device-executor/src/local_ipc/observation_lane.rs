//! Local-only demand transport. The command dispatcher never waits on PTY data.

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use serde::Deserialize;
use serde_json::json;

use super::{
    Certainty, Fault, Outcome, Request, SessionError, commands::Commands, files,
    read_frame, valid_id,
};

pub(super) const NEXT: &str = "observation.next";
pub(super) const CLOSE: &str = "observation.close";
pub(super) const MAX_REQUEST_BYTES: usize = 8192;
const WAIT: Duration = Duration::from_secs(15);

/// The one wake handle of this crate, and its single declaration. Declared
/// `pub(crate)` because the authenticated bindings' sessions wait on it from
/// outside `local_ipc` (`http::state` re-exports it on every host); `run` and
/// `terminal_stream` name it again for their own callers, and every one of
/// those is THIS type — a terminal cursor and a process cursor hand each
/// other's handle back, on either host.
pub(crate) type Wake = Arc<dyn Fn() + Send + Sync>;

pub(super) enum Incoming {
    Frame(Vec<u8>),
    Eof,
    Observation,
}

pub(super) struct Inbox {
    receiver: mpsc::Receiver<Result<Queued, SessionError>>,
    wake_queued: Arc<AtomicBool>,
    pub(super) wake: Wake,
}

enum Queued {
    Frame(Vec<u8>),
    Eof,
    Wake,
}

impl Inbox {
    pub(super) fn start(closed: Arc<AtomicBool>) -> Result<Self, SessionError> {
        let (send, receiver) = mpsc::channel();
        let notify = send.clone();
        let wake_queued = Arc::new(AtomicBool::new(false));
        let producer_wake_queued = Arc::clone(&wake_queued);
        let wake: Wake = Arc::new(move || {
            if !producer_wake_queued.swap(true, Ordering::AcqRel)
                && notify.send(Ok(Queued::Wake)).is_err()
            {
                producer_wake_queued.store(false, Ordering::Release);
            }
        });
        std::thread::Builder::new()
            .name("local-device-requests".into())
            .spawn(move || {
                let mut input = io::stdin().lock();
                let termination = loop {
                    match read_frame(&mut input) {
                        Ok(Some(bytes)) => {
                            if send.send(Ok(Queued::Frame(bytes))).is_err() {
                                return;
                            }
                        }
                        Ok(None) => break Ok(Queued::Eof),
                        Err(error) => break Err(error),
                    }
                };
                closed.store(true, Ordering::Release);
                let _ = send.send(termination);
            })
            .map_err(|_| SessionError::StartupUnavailable)?;
        Ok(Self {
            receiver,
            wake_queued,
            wake,
        })
    }

    pub(super) fn receive(&self, timeout: Option<Duration>) -> Result<Incoming, SessionError> {
        let queued = if let Some(timeout) = timeout {
            match self.receiver.recv_timeout(timeout) {
                Ok(queued) => queued?,
                Err(mpsc::RecvTimeoutError::Timeout) => return Ok(Incoming::Observation),
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(SessionError::ReadFailed),
            }
        } else {
            self.receiver
                .recv()
                .map_err(|_| SessionError::ReadFailed)??
        };
        Ok(match queued {
            Queued::Frame(bytes) => Incoming::Frame(bytes),
            Queued::Eof => Incoming::Eof,
            Queued::Wake => {
                self.wake_queued.store(false, Ordering::Release);
                Incoming::Observation
            }
        })
    }
}

pub(super) struct Lane {
    pending: Vec<Demand>,
    wake: Wake,
    check_again: bool,
}

struct Demand {
    stream_id: String,
    request_id: String,
    deadline: Instant,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    stream_id: String,
}

fn stream_id(request: &Request<'_>, size: usize) -> Result<String, Fault> {
    if size > MAX_REQUEST_BYTES || request.page.is_some() {
        return Err(files::invalid("Invalid Local observation envelope"));
    }
    let Params { stream_id } = files::parse(request.params)?;
    if !valid_id(&stream_id) {
        return Err(files::invalid("Invalid Local observation identity"));
    }
    Ok(stream_id)
}

pub(super) fn close(commands: &mut Commands, request: &Request<'_>, size: usize, subject: &str) -> Outcome {
    match stream_id(request, size) {
        Ok(id) => {
            let closed = commands.close_observation(&id, subject);
            Outcome::Completed {
                result: json!({"stream_id": id,
                    "observation": if closed { "cancelled" } else { "not_found" },
                    "resource_effect": "none"}),
                result_certainty: Certainty::Known,
                page: None,
            }
        }
        Err(fault) => fault.into(),
    }
}

impl Lane {
    pub(super) fn new(wake: Wake) -> Self {
        Self {
            pending: Vec::new(),
            wake,
            check_again: false,
        }
    }

    // The dispatcher has already authenticated the enclosing device and Runtime.
    pub(super) fn accept(&mut self, request: &Request<'_>, size: usize) -> Result<(), Fault> {
        let stream_id = stream_id(request, size)?;
        if self
            .pending
            .iter()
            .any(|demand| demand.stream_id == stream_id || demand.request_id == request.request_id)
        {
            return Err(Fault::rejected(
                "REQUEST_CONFLICT",
                "A Local observation demand is already pending",
            ));
        }
        self.pending.push(Demand {
            stream_id,
            request_id: request.request_id.clone(),
            deadline: Instant::now() + WAIT,
        });
        Ok(())
    }

    pub(super) fn timeout(&self) -> Option<Duration> {
        if self.check_again && !self.pending.is_empty() {
            return Some(Duration::ZERO);
        }
        self.pending
            .first()
            .map(|demand| demand.deadline.saturating_duration_since(Instant::now()))
    }

    // Flush at most one reply before giving queued commands priority again.
    pub(super) fn ready(&mut self, commands: &mut Commands, subject: &str) -> Option<(String, Outcome)> {
        self.check_again = false;
        for (index, demand) in self.pending.iter().enumerate() {
            let expired = Instant::now() >= demand.deadline;
            let outcome =
                match commands.observation_next(&demand.stream_id, subject, (!expired).then_some(&self.wake)) {
                    Ok(None) if !expired => continue,
                    Ok(event) => Outcome::Completed {
                        result: json!({"event":event}),
                        result_certainty: Certainty::Known,
                        page: None,
                    },
                    Err(error) => error.into(),
                };
            self.check_again = true;
            return Some((self.pending.remove(index).request_id, outcome));
        }
        None
    }
}
