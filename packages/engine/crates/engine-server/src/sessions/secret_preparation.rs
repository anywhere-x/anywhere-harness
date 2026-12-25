use std::sync::Arc;

use tokio::{
    sync::{Semaphore, TryAcquireError, watch},
    time::{Duration, Instant, sleep_until},
};

use super::SessionError;

// Each waiter retains one parsed request. SK-10 leaves ordinary JSON unbounded in bytes.
const GENERAL_WAITERS: usize = 128;
const COMPACT_REQUEST_BYTES: usize = 64 * 1024;
const WAIT_BUDGET: Duration = Duration::from_secs(2);

pub(crate) struct SecretPreparation {
    waiting: Semaphore,
    compact: Semaphore,
}

impl SecretPreparation {
    pub(crate) fn new(max_active_runs: usize) -> Self {
        Self {
            waiting: Semaphore::new(GENERAL_WAITERS),
            compact: Semaphore::new(max_active_runs.saturating_sub(GENERAL_WAITERS)),
        }
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        active: &Arc<Semaphore>,
        shutdown: &watch::Receiver<bool>,
        request_bytes: usize,
        prepare: impl FnOnce() -> Result<T, SessionError> + Send + 'static,
    ) -> Result<T, SessionError> {
        let deadline = Instant::now() + WAIT_BUDGET;
        if *shutdown.borrow() {
            return Err(SessionError::Unavailable);
        }
        let slot = match active.clone().try_acquire_owned() {
            Ok(slot) => slot,
            Err(TryAcquireError::Closed) => return Err(SessionError::Unavailable),
            Err(TryAcquireError::NoPermits) => {
                // Extra positions retain only small submissions (at most 24 MiB of wire
                // data at the node limit). Both classes join the same FIFO for execution.
                let _waiting = match self.waiting.try_acquire() {
                    Ok(permit) => permit,
                    Err(TryAcquireError::NoPermits) if request_bytes <= COMPACT_REQUEST_BYTES => {
                        self.compact.try_acquire().map_err(|_| SessionError::Unavailable)?
                    }
                    Err(_) => return Err(SessionError::Unavailable),
                };
                let mut stopping = shutdown.clone();
                tokio::select! {
                    biased;
                    () = crate::shutdown::wait(&mut stopping) => return Err(SessionError::Unavailable),
                    () = sleep_until(deadline) => return Err(SessionError::Unavailable),
                    slot = active.clone().acquire_owned() => slot.map_err(|_| SessionError::Unavailable)?,
                }
            }
        };
        if *shutdown.borrow() || Instant::now() >= deadline {
            return Err(SessionError::Unavailable);
        }
        tokio::task::spawn_blocking(move || {
            // The request can be cancelled while the blocking closure still owns the permit.
            let _slot = slot;
            prepare()
        })
        .await
        .map_err(|_| SessionError::Unavailable)?
    }
}

#[cfg(test)]
#[path = "../../tests/session_secret_preparation/queue.rs"]
mod tests;
