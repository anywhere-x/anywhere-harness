//! Bounded, read-only operational probes for an initialized SQLite provider.

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{Connection, InterruptHandle, OpenFlags};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    task::spawn_blocking,
    time::{Instant, timeout_at},
};

use super::SqliteProvider;

const HEALTH_BUDGET: Duration = Duration::from_millis(100);
const READINESS_BUDGET: Duration = Duration::from_secs(2);

/// Create once for the same database path passed to `SqliteProvider::open`.
/// Both endpoints share one in-flight slot, held by the blocking operation until it really exits.
pub struct SqliteProbes {
    path: PathBuf,
    slot: Arc<Semaphore>,
    health_budget: Duration,
    readiness_budget: Duration,
}

impl SqliteProbes {
    pub fn new(path: PathBuf) -> Self {
        Self::with_budgets(path, HEALTH_BUDGET, READINESS_BUDGET)
    }

    /// Module-private on purpose: the budgets are the contract. A blocked check fails within
    /// `HEALTH_BUDGET` / `READINESS_BUDGET`, `new` is the only constructor an assembler reaches, and
    /// only the test below may widen them. It does so where what is under test is that a probe
    /// recovers once the Store's lock is released, and the production budget is the host's load to
    /// meet (under a full parallel run on Windows a probe did not open the file within 100 ms for
    /// five seconds straight, 2026-12-31).
    fn with_budgets(path: PathBuf, health_budget: Duration, readiness_budget: Duration) -> Self {
        Self {
            path,
            slot: Arc::new(Semaphore::new(1)),
            health_budget,
            readiness_budget,
        }
    }

    pub async fn health(&self, provider: &SqliteProvider) -> bool {
        #[cfg(feature = "database-contract-tests")]
        statement_counts::report();
        let deadline = Instant::now() + self.health_budget;
        let Ok(slot) = self.slot.clone().try_acquire_owned() else {
            return false;
        };
        // Check the real Store's connection is available. Do not hold its lock across the probe.
        match timeout_at(deadline, provider.admissions.store.lock()).await {
            Ok(store) if store.connection().is_ok() => {}
            _ => return false,
        }
        self.probe(slot, deadline).await
    }

    pub async fn readiness(&self) -> bool {
        let deadline = Instant::now() + self.readiness_budget;
        let Ok(slot) = self.slot.clone().try_acquire_owned() else {
            return false;
        };
        // A readiness check never waits for a business connection.
        self.probe(slot, deadline).await
    }

    /// After HTTP admission stops, join any canceled request's native work before dropping storage.
    pub async fn wait_idle(&self) {
        let _slot = self.slot.acquire().await;
    }

    async fn probe(&self, slot: OwnedSemaphorePermit, deadline: Instant) -> bool {
        let path = self.path.clone();
        let cancel = CancelProbe::default();
        let state = cancel.0.clone();
        let mut task = spawn_blocking(move || {
            let _slot = slot;
            if Instant::now() >= deadline {
                return false;
            }
            let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
            let Ok(connection) = Connection::open_with_flags(path, flags) else {
                return false;
            };
            {
                let mut state = state.lock().expect("probe state mutex poisoned");
                if state.canceled || Instant::now() >= deadline {
                    return false;
                }
                state.interrupt = Some(connection.get_interrupt_handle());
            }
            // The dedicated connection never sleeps on a SQLite lock. Reading the schema
            // touches the actual file, which a bare constant expression need not do.
            connection.busy_timeout(Duration::ZERO).is_ok()
                && connection
                    .query_row(
                        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'journal'",
                        [],
                        |row| row.get::<_, i32>(0),
                    )
                    .is_ok_and(|value| value == 1)
                && Instant::now() < deadline
        });
        match timeout_at(deadline, &mut task).await {
            Ok(result) => result.unwrap_or(false),
            Err(_) => {
                // If queued, do not start it. If running, CancelProbe interrupts SQLite.
                task.abort();
                false
            }
        }
    }
}

#[derive(Default)]
struct ProbeState {
    canceled: bool,
    interrupt: Option<InterruptHandle>,
}

#[derive(Default)]
struct CancelProbe(Arc<Mutex<ProbeState>>);

impl Drop for CancelProbe {
    fn drop(&mut self) {
        let mut state = self.0.lock().expect("probe state mutex poisoned");
        state.canceled = true;
        if let Some(interrupt) = state.interrupt.take() {
            interrupt.interrupt();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::{Future, poll_fn},
        num::NonZeroU16,
        task::Poll,
    };

    use super::*;

    // @scenario readiness-database-isolation@fa13afd20e841fad
    #[tokio::test]
    async fn health_is_bounded_and_readiness_has_an_independent_connection() {
        let cwd = tempfile::tempdir().unwrap();
        let path = cwd.path().join("engine.db");
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let probes = SqliteProbes::new(path.clone());
        let business_lock = provider.admissions.store.lock().await;
        assert!(probes.readiness().await);

        let health = probes.health(&provider);
        tokio::pin!(health);
        poll_fn(|cx| {
            assert!(health.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(
            !probes.readiness().await,
            "the other probe owns the single in-flight slot"
        );
        assert!(
            !tokio::time::timeout(Duration::from_secs(1), health)
                .await
                .unwrap()
        );

        drop(business_lock);
        // After the fault is cleared it recovers. Whether an idle database is probed within the
        // production budget is the host's load to meet (under a full parallel run on Windows the
        // blocking task did not open the file within 100 ms for five seconds straight, 2026-12-31);
        // recovery itself is asked with a budget that load cannot refuse.
        let patient = SqliteProbes::with_budgets(path, Duration::from_secs(10), READINESS_BUDGET);
        assert!(patient.health(&provider).await, "health did not recover after the business lock's release");
    }
}

// One process per isolated step benchmark. The operational probe itself uses its
// own uninstrumented connection. Never print SQL, bind values or file paths.
#[cfg(feature = "database-contract-tests")]
pub(super) mod statement_counts {
    use std::sync::{Mutex, OnceLock};

    use rusqlite::{Connection, trace::{TraceEvent, TraceEventCodes}};

    static COUNTS: OnceLock<Mutex<[u64; 5]>> = OnceLock::new();

    fn record(counts: &mut [u64; 5], sql: &str) {
        counts[0] += 1;
        match sql.split_ascii_whitespace().next().unwrap_or("").to_ascii_uppercase().as_str() {
            "SELECT" => counts[1] += 1,
            "INSERT" | "UPDATE" | "DELETE" | "REPLACE" => counts[2] += 1,
            "COMMIT" | "END" => counts[3] += 1,
            "WITH" => counts[4] += 1,
            _ => {}
        }
    }

    pub(in crate::providers::sqlite) fn attach(connection: &mut Connection) -> rusqlite::Result<()> {
        if std::env::var_os("ANYWHERE_TEST_SQLITE_STEP_COUNTS").as_deref() != Some(std::ffi::OsStr::new("1")) {
            return Ok(());
        }
        let counts = COUNTS.get_or_init(Mutex::default);
        connection.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(move |event: TraceEvent<'_>| {
            if let TraceEvent::Profile(statement, _) = event {
                let sql = statement.sql();
                record(&mut counts.lock().expect("step counter"), &sql);
            }
        }))
    }

    pub(super) fn report() {
        if let Some(counts) = COUNTS.get() {
            let sample = *counts.lock().expect("step counter");
            eprintln!("ENGINE_BENCH_SQLITE_V1 {sample:?}");
        }
    }

    #[test]
    fn counts_each_execution_once_including_transaction_control() {
        let mut counts = [0; 5];
        for statement in ["BEGIN", "select 1", "UPDATE t SET i=1", "WITH c AS (...) SELECT ...", "COMMIT"] {
            record(&mut counts, statement);
        }
        assert_eq!(counts, [5, 1, 1, 1, 1]);
    }
}
