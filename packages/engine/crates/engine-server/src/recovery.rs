//! L-11/N-11/N-12 process assembly for the local, exclusively guarded SQLite deployment.

use std::{fmt, future::Future, sync::Arc, time::Duration};

use anywhere_engine_store::providers::sqlite::recovery::SqliteLeaseRecovery;
use tokio::{sync::watch, task::JoinHandle, time::timeout};

use crate::{
    process_log::ProcessLog,
    shutdown,
    storage::{StorageLocation, StorageLock},
};

const DRAIN_BUDGET: Duration = Duration::from_secs(5);

async fn drain_on_shutdown(
    recovery: impl Future<Output = Result<bool, RecoveryError>>,
    mut stopping: watch::Receiver<bool>,
    log: &ProcessLog,
) -> Result<bool, RecoveryError> {
    tokio::pin!(recovery);
    tokio::select! {
        biased;
        result = &mut recovery => return result,
        () = shutdown::wait(&mut stopping) => {},
    }
    match timeout(DRAIN_BUDGET, &mut recovery).await {
        Ok(result) => result,
        Err(_) => {
            let diagnostic = "Startup recovery shutdown incomplete: waiting for storage to finish";
            eprintln!("{diagnostic}");
            log.mirror(diagnostic);
            // Dropping the future could leave its blocking SQLite operation running.
            recovery.await?;
            Err(RecoveryError::ShutdownIncomplete)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Pending,
    Open,
    Closed,
}

/// Advancement and readiness consume the same startup result.
#[derive(Clone)]
pub(crate) struct RecoveryBarrier(watch::Receiver<State>);

impl RecoveryBarrier {
    /// Ordinary expiry-only scheduling needs no startup fencing scan.
    pub(crate) fn expired_only() -> Self {
        let (_, barrier) = watch::channel(State::Open);
        Self(barrier)
    }

    pub(crate) fn is_open(&self) -> bool {
        *self.0.borrow() == State::Open
    }

    pub(crate) async fn wait(&self) -> bool {
        let mut state = self.0.clone();
        state
            .wait_for(|state| *state != State::Pending)
            .await
            .is_ok_and(|state| *state == State::Open)
    }
}

/// Constructed only with the actual storage guard and a new exclusive node lock.
/// Assembly keeps this owner until HTTP, advancement, and the Tokio runtime have exited.
pub(crate) struct LocalRecovery {
    // Drop the node lock before StorageLocation removes its temporary directory.
    _node_lock: StorageLock,
    storage: Arc<StorageLocation>,
    node_id: Arc<str>,
}

impl LocalRecovery {
    pub(crate) fn acquire(storage: Arc<StorageLocation>, node_id: Arc<str>) -> Result<Self, &'static str> {
        let node_lock = storage.lock_node(&node_id)?;
        Ok(Self {
            _node_lock: node_lock,
            storage,
            node_id,
        })
    }

    /// Starts after the guarded business Store has initialized the database. Join the task
    /// during shutdown so in-flight storage completes while both lock handles remain held.
    pub(crate) fn spawn(
        self: &Arc<Self>,
        stopping: watch::Receiver<bool>,
        stop: watch::Sender<bool>,
        log: Arc<ProcessLog>,
    ) -> (RecoveryBarrier, JoinHandle<Result<(), RecoveryError>>) {
        let (publish, barrier) = watch::channel(State::Pending);
        let owner = self.clone();
        let task = tokio::spawn(async move {
            let recovered = drain_on_shutdown(owner.fence(&stopping), stopping.clone(), &log).await;
            {
                // Borrow-and-publish keeps a simultaneous drain ordered with this decision.
                let stopping = stopping.borrow();
                publish.send_replace(match recovered {
                    Ok(true) if !*stopping => State::Open,
                    _ => State::Closed,
                });
            }
            if recovered.is_err() {
                stop.send_replace(true);
            }
            recovered.map(|_| ())
        });
        (RecoveryBarrier(barrier), task)
    }

    async fn fence(&self, stopping: &watch::Receiver<bool>) -> Result<bool, RecoveryError> {
        if *stopping.borrow() {
            return Ok(false);
        }
        let storage = self.storage.clone();
        tokio::task::spawn_blocking(move || storage.verify_database())
            .await
            .map_err(|_| RecoveryError::StorageLocation)?
            .map_err(|_| RecoveryError::StorageLocation)?;
        if *stopping.borrow() {
            return Ok(false);
        }
        let recovery = SqliteLeaseRecovery::open(&self.storage.path, &self.node_id)
            .await
            .map_err(|_| RecoveryError::Open)?;
        let mut cursor = None;
        loop {
            if *stopping.borrow() {
                return Ok(false);
            }
            let page = recovery
                .old_page(cursor)
                .await
                .map_err(|_| RecoveryError::Read)?;
            if *stopping.borrow() {
                return Ok(false);
            }
            cursor = page.next_cursor();
            if !page.is_empty() {
                recovery
                    .revoke_page(page)
                    .await
                    .map_err(|_| RecoveryError::Revoke)?;
            }
            if cursor.is_none() {
                return Ok(!*stopping.borrow());
            }
        }
    }
}

#[derive(Debug)]
pub(crate) enum RecoveryError {
    StorageLocation,
    Open,
    Read,
    Revoke,
    ShutdownIncomplete,
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::StorageLocation => "cannot verify local SQLite recovery location",
            Self::Open => "cannot open SQLite recovery connection",
            Self::Read => "cannot read old SQLite leases",
            Self::Revoke => "cannot revoke old SQLite leases",
            Self::ShutdownIncomplete => "startup recovery shutdown incomplete",
        })
    }
}

impl std::error::Error for RecoveryError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn recovery_deadline_reports_failure_while_the_guard_stays_held() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let node = "n-00000000000000000000000000000001";
        let storage = Arc::new(StorageLocation::prepare(&path).unwrap());
        let guard = LocalRecovery::acquire(storage, Arc::from(node)).unwrap();
        let log = ProcessLog::open(Some(directory.path()), node).unwrap();
        let log_path = directory.path().join(format!("engine-{node}.log"));
        let (stop, stopping) = watch::channel(false);
        let (finish, wait) = tokio::sync::oneshot::channel();
        let mut recovery = Box::pin(drain_on_shutdown(async move {
            let _guard = guard;
            wait.await.unwrap();
            Ok(false)
        }, stopping, &log));

        assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(recovery.as_mut().poll(cx))).await.is_pending());
        tokio::time::advance(DRAIN_BUDGET).await;
        assert!(std::fs::read_to_string(&log_path).unwrap().is_empty());
        stop.send_replace(true);
        assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(recovery.as_mut().poll(cx))).await.is_pending());
        tokio::time::advance(DRAIN_BUDGET + Duration::from_millis(1)).await;
        assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(recovery.as_mut().poll(cx))).await.is_pending());
        assert!(std::fs::read_to_string(&log_path).unwrap().contains("Startup recovery shutdown incomplete"));
        assert!(StorageLocation::prepare(&path).is_err());

        finish.send(()).unwrap();
        assert_eq!(recovery.await.unwrap_err().to_string(), "startup recovery shutdown incomplete");
        assert!(StorageLocation::prepare(&path).is_ok());
    }

    // @scenario node-lock-identity@90b5121d1edffddf
    #[tokio::test]
    async fn already_stopping_closes_the_barrier_and_never_opens_storage() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("local.db");
        let storage = Arc::new(StorageLocation::prepare(&path).unwrap());
        let id: Arc<str> = "n-00000000000000000000000000000001".into();
        let authority = Arc::new(LocalRecovery::acquire(storage.clone(), id.clone()).unwrap());
        assert!(
            matches!(storage.lock_node(&id), Err(error) if error.contains("already held"))
        );
        assert!(RecoveryBarrier::expired_only().wait().await);
        let (stopping, receiver) = watch::channel(true);
        let log = Arc::new(ProcessLog::open(None, &id).unwrap());
        let (barrier, recovery) = authority.spawn(receiver, stopping, log);
        assert!(!barrier.wait().await);
        recovery.await.unwrap().unwrap();
        assert!(!path.exists());
        drop(authority);
        assert!(storage.lock_node(&id).is_ok());
    }
}
