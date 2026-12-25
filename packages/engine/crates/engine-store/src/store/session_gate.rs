//! Process-local admission serialization for session transactions.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

type SessionKey = (String, String);
type SessionLane = AsyncMutex<()>;

/// Serializes transactions for each `(product_id, session_id)` pair.
#[derive(Clone, Default)]
pub struct SessionAdmissionGate {
    lanes: Arc<Mutex<HashMap<SessionKey, Weak<SessionLane>>>>,
}

impl SessionAdmissionGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquires the session permit. Keep the returned permit alive until the
    /// transaction future completes.
    pub async fn acquire(&self, product_id: &str, session_id: &str) -> SessionAdmissionPermit {
        let lane = {
            let mut lanes = self.lanes.lock().unwrap();
            lanes.retain(|_, lane| lane.strong_count() != 0);
            let key = (product_id.to_owned(), session_id.to_owned());
            match lanes.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    if let Some(lane) = entry.get().upgrade() {
                        lane
                    } else {
                        let lane = Arc::new(SessionLane::new(()));
                        entry.insert(Arc::downgrade(&lane));
                        lane
                    }
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let lane = Arc::new(SessionLane::new(()));
                    entry.insert(Arc::downgrade(&lane));
                    lane
                }
            }
        };
        SessionAdmissionPermit {
            _guard: lane.lock_owned().await,
        }
    }

    /// Conservative session-only admission for delivery claims, whose durable
    /// candidate contract intentionally carries no product id. It shares the
    /// same lane with commits that use this method.
    pub async fn acquire_session(&self, session_id: &str) -> SessionAdmissionPermit {
        self.acquire("", session_id).await
    }
}

/// A session admission permit that releases its session lane on drop.
#[must_use = "keep the permit alive until the transaction future completes"]
pub struct SessionAdmissionPermit {
    _guard: OwnedMutexGuard<()>,
}

#[cfg(test)]
mod tests {
    use super::SessionAdmissionGate;
    use tokio::sync::oneshot;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn same_session_key_is_serial() {
        let gate = SessionAdmissionGate::new();
        let first = gate.acquire_session("session").await;
        let (started_tx, started_rx) = oneshot::channel();
        let (acquired_tx, mut acquired_rx) = oneshot::channel();
        let waiting_gate = gate.clone();
        let waiting = tokio::spawn(async move {
            started_tx.send(()).unwrap();
            let _permit = waiting_gate.acquire_session("session").await;
            acquired_tx.send(()).unwrap();
        });
        started_rx.await.unwrap();
        assert!(acquired_rx.try_recv().is_err());
        drop(first);
        acquired_rx.await.unwrap();
        waiting.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn different_session_keys_can_run_in_parallel() {
        let gate = SessionAdmissionGate::new();
        let first = gate.acquire_session("session-a").await;
        let (acquired_tx, acquired_rx) = oneshot::channel();
        let waiting_gate = gate.clone();
        let waiting = tokio::spawn(async move {
            let _permit = waiting_gate.acquire_session("session-b").await;
            acquired_tx.send(()).unwrap();
        });
        acquired_rx.await.unwrap();
        drop(first);
        waiting.await.unwrap();
    }
}
