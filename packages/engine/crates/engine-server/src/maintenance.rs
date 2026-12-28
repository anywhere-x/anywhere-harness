//! Periodic convergence from Store facts. Maintenance does not hold execution rights.

pub(crate) mod background_process;
mod blocking;
mod delivery;

pub(crate) use delivery::{DeliveryWake, PumpPeriods, start_delivery_pump};

use std::{panic::AssertUnwindSafe, time::Duration};

use anywhere_engine_runtime::run_state::RunIdentity;
use futures_util::FutureExt;
use anywhere_engine_store::store::{
    ArchiveStore, RunObservationClosure, RunObservationStore, RunObservationTarget,
    background_process::{
        BackgroundProcessIdentity, BackgroundProcessStore, BackgroundSettlementOutcome,
    },
};
use background_process::{BackgroundProcesses, ProcessDevice};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

pub(crate) use blocking::{InboxWaitObserver, publish_block_resolution, start_block_patrol, start_inbox_wait_observer};

use crate::{
    bus_publication::Publications,
    committed_docs::CommitCue,
    message_bus::{HINT_CAPACITY, Hint, LiveBinding, MAX_LIVE_SCAN_PAGE, RetirementCue, SharedMessageBus, Target},
    recovery::RecoveryBarrier,
    shutdown,
};

const ARCHIVE_SWEEP_INTERVAL: Duration = Duration::from_secs(30);
const LIVE_SWEEP_INTERVAL: Duration = Duration::from_secs(15);
const PROCESS_PATROL_INTERVAL: Duration = Duration::from_secs(5);
const PAGE_INTERVAL: Duration = Duration::from_secs(1);
const RETIREMENT_BUDGET: Duration = Duration::from_secs(5);

pub(crate) fn start_background_processes<S: BackgroundProcessStore + 'static, D: ProcessDevice>(
    store: S,
    device: D,
    publications: Publications,
    recovery: RecoveryBarrier,
    stopping: watch::Receiver<bool>,
) -> (BackgroundProcesses<S, D>, JoinHandle<()>) {
    let manager = BackgroundProcesses::new(store, device, move |identity, outcome| {
        publish_process_settlement(&publications, identity, outcome);
    });
    let worker = manager.start_patrol(
        async move { recovery.wait().await },
        PROCESS_PATROL_INTERVAL,
        stopping,
    );
    (manager, worker)
}

fn publish_process_settlement(
    publications: &Publications,
    identity: &BackgroundProcessIdentity,
    outcome: BackgroundSettlementOutcome,
) {
    let BackgroundSettlementOutcome::Settled { product_id, projection, wake, directory_revision, .. } = outcome else {
        return;
    };
    publications.process_directory_changed(&product_id, &identity.key.session_id, Some(directory_revision));
    if let Some(cue) = CommitCue::new(projection.previous, projection.committed) {
        publications.committed(Target { product_id: &product_id, session_id: &identity.key.session_id, agent_id: &identity.key.agent_id }, cue);
    }
    if let Some(wake) = wake {
        publications.hint(Hint::Wake { product_id: wake.product_id, session_id: wake.session_id, agent_id: wake.agent_id });
    } else {
        publications.observe_inbox(Target { product_id: &product_id, session_id: &identity.key.session_id, agent_id: &identity.key.agent_id });
    }
}

#[cfg(test)]
mod process_publication_tests {
    use std::{num::NonZeroU16, sync::Arc};

    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::background_process::BackgroundProcess,
    };
    use serde_json::json;

    use super::{
        background_process::{AuthenticatedDevice, ObservationUnavailable, ProcessReceipt, ProcessRequest, RpcSlot},
        *,
    };
    use crate::{message_bus::{MessageBus, ObservationRead, ObservationRecord}, realtime::LocalObservation};

    struct FixtureDevice;

    impl ProcessDevice for FixtureDevice {
        async fn request(
            &self,
            registered: &BackgroundProcess,
            _binding: Option<&AuthenticatedDevice>,
            request: ProcessRequest,
            _slot: RpcSlot,
        ) -> Result<ProcessReceipt, ObservationUnavailable> {
            assert_eq!(request, ProcessRequest::Status);
            let retired = registered.identity.key.session_id == "quiet";
            let route = AuthenticatedDevice {
                device_id: "device".into(),
                stable_device_id: "stable".into(),
                runtime_instance_id: if retired { "successor" } else { "original" }.into(),
            };
            if retired {
                ProcessReceipt::completed(route, request, json!({
                    "process_id": "proc", "device_id": "stable", "runtime_instance_id": "original",
                    "reason": "runtime_ended", "wake": false,
                }))
            } else {
                ProcessReceipt::failed(route, "PROCESS_NOT_FOUND")
            }
        }
    }

    #[tokio::test]
    async fn process_patrol_publishes_both_commits_and_only_the_declared_wake() {
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("process-patrol.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product', 'fixture', 'synthetic', '2026-01-01T00:00:00Z');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('quiet', 'main', 'product', 'created', 'idle', 0, 4, 4, 0),
                    ('wake', 'main', 'product', 'created', 'idle', 0, 4, 4, 0);
             INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id,
                stable_device_id, runtime_instance_id, workspace_id, note, registered_at)
             SELECT product_id, session_id, agent_id, 'proc', 'full/call', 'device', 'stable', 'original',
                'workspace', 'fixture', 1 FROM view_agent;",
        ).unwrap();
        let (stop, stopping) = watch::channel(false);
        let bus = Arc::new(LocalObservation::new());
        let (publications, publisher) = Publications::start(store.clone(), bus.clone(), stopping.clone());
        let mut quiet = bus.subscribe(Target { product_id: "product", session_id: "quiet", agent_id: "main" }).await.unwrap();
        let mut wake = bus.subscribe(Target { product_id: "product", session_id: "wake", agent_id: "main" }).await.unwrap();
        let mut hints = bus.subscribe_hints().await.unwrap();
        let (manager, worker) = start_background_processes(
            store, FixtureDevice, publications, RecoveryBarrier::expired_only(), stopping,
        );
        let budget = Duration::from_secs(5);
        for (session, subscription) in [("quiet", &mut quiet), ("wake", &mut wake)] {
            let event = timeout(budget, subscription.reader.next(&subscription.start)).await.unwrap().unwrap();
            let ObservationRead::Event { event: ObservationRecord::DocsBatch(docs), .. } = event else {
                panic!("expected committed documents for {session}");
            };
            assert_eq!(docs.scope().session_id, session);
            assert_eq!(docs.coverage().from_rev, 4);
            assert_eq!(docs.coverage().to_rev, 5);
        }
        assert!(matches!(
            timeout(budget, hints.next()).await.unwrap().unwrap(),
            Some(Hint::Wake { product_id, session_id, agent_id })
                if product_id == "product" && session_id == "wake" && agent_id == "main",
        ));
        assert!(timeout(Duration::from_millis(100), hints.next()).await.is_err());
        stop.send_replace(true);
        timeout(budget, worker).await.unwrap().unwrap();
        manager.drained().await;
        publisher.join().await.unwrap();
    }
}

pub(crate) fn start_archive_expiry<S: ArchiveStore + 'static>(
    store: S,
    recovery: RecoveryBarrier,
    stopping: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(sweep_archives(store, recovery, stopping))
}

async fn sweep_archives(
    store: impl ArchiveStore,
    recovery: RecoveryBarrier,
    mut stopping: watch::Receiver<bool>,
) {
    if std::env::var_os("ANYWHERE_DISABLE_ARCHIVE_PATROL").is_some() {
        return;
    }
    let ready = tokio::select! {
        biased;
        () = shutdown::wait(&mut stopping) => false,
        ready = recovery.wait() => ready,
    };
    if !ready {
        return;
    }
    let mut cursor = None;
    let mut delay = ARCHIVE_SWEEP_INTERVAL;
    loop {
        tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => return,
            () = sleep(delay) => {},
        }
        match AssertUnwindSafe(store.purge_expired_archives(cursor.as_ref())).catch_unwind().await {
            Ok(Ok(page)) => {
                if page.failed_sessions > 0 {
                    eprintln!("[archive-patrol] {} session purges failed", page.failed_sessions);
                }
                cursor = page.next_cursor;
                delay = if cursor.is_some() { PAGE_INTERVAL } else { ARCHIVE_SWEEP_INTERVAL };
            }
            Ok(Err(_)) => {
                // Retain a progressed cursor on a temporary provider failure.
                eprintln!("[archive-patrol] could not read the next expiry page");
                delay = ARCHIVE_SWEEP_INTERVAL;
            }
            Err(_) => {
                eprintln!("[archive-patrol] provider panicked while reading the next expiry page");
                cursor = None;
                delay = ARCHIVE_SWEEP_INTERVAL;
            }
        }
        if *stopping.borrow() {
            return;
        }
        // Await the full operation so shutdown joins even an entered SQLite batch.
        match AssertUnwindSafe(store.reclaim_storage()).catch_unwind().await {
            Ok(Ok(_)) => {}
            Ok(Err(_)) => eprintln!("[archive-patrol] storage reclamation batch failed"),
            Err(_) => eprintln!("[archive-patrol] provider panicked during storage reclamation"),
        }
    }
}

#[cfg(test)]
mod archive_expiry_tests {
    use std::{num::NonZeroU16, sync::atomic::{AtomicUsize, Ordering}};

    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{ArchiveExpiryCursor, ArchivePurge, StoreError},
    };
    use rusqlite::Connection;
    use tokio::sync::{Semaphore, mpsc};
    use tokio::time::{advance, resume};

    use super::*;

    // @scenario sqlite-storage-reclamation@ab980afd221065ed
    // @scenario storage-reclamation@d3e0572aa3fbe5ab
    #[tokio::test(start_paused = true)]
    async fn archive_patrol_reclaims_one_bounded_sqlite_batch() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let db = Connection::open(path).unwrap();
        db.execute_batch(
            "CREATE TABLE scratch (payload BLOB);
             INSERT INTO scratch VALUES (zeroblob(2500000));
             DROP TABLE scratch;",
        ).unwrap();
        let pages = || db.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u32>(0)).unwrap();
        let before = pages();
        assert!(before > 256);

        let (stop, stopping) = watch::channel(false);
        let worker = start_archive_expiry(store, RecoveryBarrier::expired_only(), stopping);
        tokio::task::yield_now().await;
        advance(ARCHIVE_SWEEP_INTERVAL).await;
        resume();

        let after = timeout(Duration::from_secs(3), async {
            loop {
                let after = pages();
                if after < before {
                    break after;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await;
        stop.send_replace(true);
        timeout(Duration::from_secs(3), worker).await.unwrap().unwrap();
        assert_eq!(before - after.expect("archive patrol did not reclaim free pages"), 256);
    }

    struct ReclamationFixture {
        batches: AtomicUsize,
        entered: mpsc::UnboundedSender<usize>,
        release: std::sync::Arc<Semaphore>,
    }

    impl ArchiveStore for ReclamationFixture {
        async fn purge_expired_archives(&self, _: Option<&ArchiveExpiryCursor>) -> Result<ArchivePurge, StoreError> {
            // Even a failed object sweep should allow that round's storage maintenance.
            Err(StoreError::AtCapacity)
        }

        async fn reclaim_storage(&self) -> Result<(u32, u32), StoreError> {
            let batch = self.batches.fetch_add(1, Ordering::Relaxed);
            self.entered.send(batch).unwrap();
            if batch == 0 {
                return Err(StoreError::AtCapacity);
            }
            let _permit = self.release.acquire().await.unwrap();
            Ok((0, 0))
        }
    }

    // @scenario sqlite-storage-reclamation@ab980afd221065ed
    // @scenario storage-reclamation@d3e0572aa3fbe5ab
    #[tokio::test(start_paused = true)]
    async fn archive_patrol_retries_maintenance_and_joins_an_entered_batch_on_stop() {
        let (entered, mut batches) = mpsc::unbounded_channel();
        let release = std::sync::Arc::new(Semaphore::new(0));
        let (stop, stopping) = watch::channel(false);
        let worker = start_archive_expiry(
            ReclamationFixture { batches: AtomicUsize::new(0), entered, release: release.clone() },
            RecoveryBarrier::expired_only(),
            stopping,
        );
        let wait = ARCHIVE_SWEEP_INTERVAL * 2;
        assert_eq!(timeout(wait, batches.recv()).await.unwrap(), Some(0));
        assert_eq!(timeout(wait, batches.recv()).await.unwrap(), Some(1));
        stop.send_replace(true);
        tokio::task::yield_now().await;
        assert!(!worker.is_finished());
        release.add_permits(1);
        timeout(Duration::from_secs(3), worker).await.unwrap().unwrap();
        assert_eq!(batches.recv().await, None);
    }
}

/// A fast advisory cue. The nonempty directory is the fallback when a cue is lost.
#[derive(Clone)]
pub(crate) struct ProgressRetirements(mpsc::Sender<RetirementRequest>);

struct RetirementRequest {
    run: RunIdentity,
    through_step: Option<u64>,
    binding: Option<LiveBinding>,
}

impl ProgressRetirements {
    /// Test fixture: a retirement queue nobody drains. Only the notify tests need it.
    #[cfg(test)]
    pub(crate) fn detached() -> Self {
        Self(tokio::sync::mpsc::channel(crate::message_bus::HINT_CAPACITY).0)
    }

    pub(crate) fn request(&self, run: RunIdentity) {
        self.request_through(run, None, None);
    }

    pub(crate) fn request_through(
        &self,
        run: RunIdentity,
        through_step: Option<u64>,
        binding: Option<LiveBinding>,
    ) {
        let _ = self.0.try_send(RetirementRequest { run, through_step, binding });
    }
}

pub(crate) fn start_progress_retirement<S: RunObservationStore + 'static>(
    store: S,
    bus: SharedMessageBus,
    mut stopping: watch::Receiver<bool>,
) -> (ProgressRetirements, JoinHandle<()>) {
    let (sender, mut hints) = mpsc::channel::<RetirementRequest>(HINT_CAPACITY);
    let worker = tokio::spawn(async move {
        let process_hints = async {
            while let Some(RetirementRequest { run, through_step, binding }) = hints.recv().await {
                retire_run(&store, &bus, RunObservationTarget {
                    product_id: &run.product_id, session_id: &run.session_id, agent_id: &run.agent_id, run_id: &run.run_id,
                }, through_step, binding.as_ref()).await;
            }
        };
        let maintenance = async {
            tokio::join!(process_hints, sweep_live(&store, &bus));
        };
        tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => {},
            () = maintenance => {},
        }
    });
    (ProgressRetirements(sender), worker)
}

async fn sweep_live(store: &impl RunObservationStore, bus: &SharedMessageBus) {
    loop {
        sleep(LIVE_SWEEP_INTERVAL).await;
        let Ok(Some(until)) = bus.live_scan_boundary().await else { continue };
        let mut after = None;
        while let Ok(page) = bus.live_scan_page(after.as_ref(), &until, MAX_LIVE_SCAN_PAGE).await {
            if page.is_empty() {
                break;
            }
            for candidate in page {
                retire_run(store, bus, RunObservationTarget {
                    product_id: &candidate.product_id,
                    session_id: &candidate.session_id,
                    agent_id: &candidate.agent_id,
                    run_id: &candidate.run_id,
                }, None, None).await;
                after = Some(candidate.scan_key);
            }
            if after.as_ref() == Some(&until) {
                break;
            }
            sleep(PAGE_INTERVAL).await;
        }
    }
}

async fn retire_run(
    store: &impl RunObservationStore,
    bus: &SharedMessageBus,
    run: RunObservationTarget<'_>,
    step_limit: Option<u64>,
    expected_binding: Option<&LiveBinding>,
) {
    let retire = async {
        let target = Target { product_id: run.product_id, session_id: run.session_id, agent_id: run.agent_id };
        let Ok(Some(fence)) = bus.capture_live_retirement(target, run.run_id).await else { return };
        if expected_binding.is_some_and(|binding| binding != &fence.binding) {
            return;
        }
        let cue = match store.run_observation_closure(run).await {
            Ok(Some(RunObservationClosure::Ended { revision })) => match step_limit {
                Some(through_step) => RetirementCue::ModelCommitted { revision, through_step },
                None => RetirementCue::Committed(revision),
            },
            Ok(Some(RunObservationClosure::Archived)) if step_limit.is_none() => RetirementCue::Archived,
            Ok(Some(RunObservationClosure::ModelCommitted { revision, through_step })) => {
                RetirementCue::ModelCommitted {
                    revision,
                    through_step: step_limit.map_or(through_step, |limit| through_step.min(limit)),
                }
            }
            _ => return,
        };
        let _ = bus.retire_terminal_live(&fence, cue).await;
    };
    let _ = timeout(RETIREMENT_BUDGET, retire).await;
}
