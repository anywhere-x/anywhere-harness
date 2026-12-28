// @scenario blocking-watch-resume@8db7d3a64bcdfde5
// @scenario ai-review-external-writeback@a40a29319a291f60
// @proves A-06 A-07 BP-08 D-04 D-05 IB-07 W-02 W-04 W-06 W-09

use std::{num::NonZeroU16, time::Duration};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, ApprovalAnswer, ApprovalConfig, ApprovalConfigScope, BlockPatrolChange,
        BlockPatrolCursor, BlockPatrolKind, BlockPatrolPage, BlockResolution, BlockRun, BlockStart,
        BlockTarget, InboxWaitStatus, LeaseStore, LeaseToken, NewSession, PreparedUserMessage,
        ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, RunWriteGuard, SessionAdmission, StoreError, SuspendOutcome,
        ScheduledAdmissionStore, WaitAnswer, WaitStart, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::{sync::{Notify, mpsc}, time::{pause, resume, timeout}};

use crate::{
    bus_publication::PublicationWorkers,
    message_bus::{Hint, HintReader, MessageBus},
    realtime::LocalObservation,
};

use super::*;

const MAIN: &str = "m";
const RUN: &str = "original-run";
const WAIT: &str = "mailbox";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "inbox-observer-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const BUDGET: Duration = Duration::from_secs(30);

struct Fixture {
    store: SqliteProvider,
    sql: Connection,
    _root: tempfile::TempDir,
}

struct Run {
    session: String,
    lease: LeaseToken,
    version: RunVersion,
}

impl Run {
    fn scope(&self) -> BlockRun<'_> {
        BlockRun { session_id: &self.session, agent_id: MAIN, run_id: RUN, lease: &self.lease }
    }
}

impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("inbox-observer.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
        let sql = Connection::open(path).unwrap();
        sql.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, 'Inbox fixture', 'synthetic', '2026-01-01')",
            [PRODUCT.product_id],
        ).unwrap();
        Self { store, sql, _root: root }
    }

    async fn send(&self, session: &str, request_id: &str) {
        let config = json!({
            "agent": {"model_policy": {"model_id": "fixture"}},
            "models": [{"id": "fixture", "name": "fixture", "provider": "openai-responses",
                "base_url": "https://model.example.com/v1", "context_window_tokens": 64000,
                "api_key": {"$secret": {"kid": "fixture", "nonce": "fixture", "ct": "opaque"}}}],
            "permission": {"preset": "readonly"},
        });
        self.store.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: session, agent_id: MAIN, request_id,
            body: "Input stays in the Inbox", title: None, metadata: None,
            config: &pending_config(config.as_object().unwrap()),
        }).await.unwrap();
    }

    async fn start(&self, request_id: &str) -> Run {
        let SessionAdmission::Created(session) = self.store.create_session_current(
            NewSession {
                product: PRODUCT, request_id, main_agent_id: MAIN, metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create a distinct session") };
        self.send(&session, "initial").await;
        let lease = self.store.acquire_lease(&session, MAIN, "fixture-worker").await.unwrap().unwrap().token;
        let version = self.store.open_run(&session, MAIN, RUN, &lease).await.unwrap().unwrap().snapshot.version;
        let mut run = Run { session, lease, version };
        run.version = self.commit(&run, &[
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome":"completed", "attempts":1, "retries":[], "message": {
                    "role":"assistant", "content":"", "tool_calls":[{"id":WAIT,"name":"WaitMailbox","arguments":{}}],
                },
            })),
            row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":WAIT,"arguments":{},"allow_basis":{}})),
        ]).await;
        run
    }

    async fn commit(&self, run: &Run, rows: &[RunCommitRow]) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self.store.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &run.session, agent_id: MAIN, run_id: RUN, lease: &run.lease,
            expected: run.version, rows,
        }).await.unwrap() else { panic!("fixture commit must append") };
        version
    }

    async fn open_wait(&self, run: &mut Run, deadline: f64) {
        let block = BlockStart::Wait(WaitStart::Inbox { deadline });
        run.version = self.commit(run, &[block.row(&block.id(RUN, WAIT), WAIT).unwrap()]).await;
    }

    async fn park(&self, request_id: &str, deadline: f64) -> Run {
        let mut run = self.start(request_id).await;
        self.open_wait(&mut run, deadline).await;
        assert_eq!(self.store.suspend_run(run.scope()).await.unwrap(), SuspendOutcome::Parked);
        run
    }

    fn ends(&self, run: &Run) -> Vec<Value> {
        self.sql.prepare_cached(
            "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
              AND run_id = ?3 AND type = 'wait.ended' ORDER BY seq",
        ).unwrap().query_map(params![run.session, MAIN, RUN], |row| row.get::<_, String>(0))
            .unwrap().map(|row| serde_json::from_str(&row.unwrap()).unwrap()).collect()
    }

    fn assert_resolved(&self, run: &Run, inbox_count: i64) {
        let ends = self.ends(run);
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0]["block_id"], BlockStart::Wait(WaitStart::Inbox { deadline: 1.0 }).id(RUN, WAIT));
        assert_eq!(ends[0]["result"], json!({"awaiting":"inbox"}));
        assert_eq!(self.sql.query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2",
            params![run.session, MAIN], |row| row.get::<_, i64>(0),
        ).unwrap(), inbox_count);
    }

    fn seed_quiet_input(&self, run: &Run, request_id: &str, kind: &str, origin: Value) {
        self.seed_input(run, request_id, kind, origin, 0);
    }

    fn seed_waking_input(&self, run: &Run, request_id: &str, kind: &str, origin: Value) {
        self.seed_input(run, request_id, kind, origin, 1);
    }

    fn seed_input(&self, run: &Run, request_id: &str, kind: &str, origin: Value, wake: i64) {
        self.sql.execute(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, origin, product_id)
             VALUES (?1, ?2, ?3, ?4, 'Fixture', 'Synthetic', ?7, '{}', ?3, '{}', ?5, ?6)",
            params![run.session, MAIN, request_id, kind, origin.to_string(), PRODUCT.product_id, wake],
        ).unwrap();
    }
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: source_key.to_owned(), content: content.as_object().unwrap().clone() }
}

struct RunningObserver {
    cues: InboxWaitObserver,
    hints: Box<dyn HintReader>,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    publishers: PublicationWorkers,
}

impl RunningObserver {
    async fn start(fixture: &Fixture) -> Self {
        let bus = Arc::new(LocalObservation::new());
        let hints = bus.subscribe_hints().await.unwrap();
        let (stop, stopping) = watch::channel(false);
        let (publications, publishers) = Publications::start(fixture.store.clone(), bus, stopping.clone());
        let (cues, task) = start_inbox_wait_observer(
            fixture.store.clone(), publications, RecoveryBarrier::expired_only(), stopping, None, false,
        );
        Self { cues, hints, stop, task, publishers }
    }

    fn cue(&self, run: &Run) {
        self.cues.enqueue(Target { product_id: PRODUCT.product_id, session_id: &run.session, agent_id: MAIN });
    }

    async fn assert_wake(&mut self, run: &Run) {
        assert!(matches!(
            timeout(BUDGET, self.hints.next()).await.unwrap().unwrap(),
            Some(Hint::Wake { product_id, session_id, agent_id })
                if product_id == PRODUCT.product_id && session_id == run.session && agent_id == MAIN,
        ));
    }

    async fn barrier(&mut self, fixture: &Fixture, request_id: &str, deadline: f64) {
        // This distinct target goes behind previous cues. Its wake is emitted
        // only after the observer has finished probing those earlier targets.
        let gate = fixture.park(request_id, deadline).await;
        fixture.send(&gate.session, "ready").await;
        self.cue(&gate);
        self.assert_wake(&gate).await;
    }

    async fn stop(self) {
        self.stop.send_replace(true);
        timeout(BUDGET, self.task).await.unwrap().unwrap();
        self.publishers.join().await.unwrap();
    }
}

// @scenario subagent-result-immediate-resume@1c6600bef9f8e968
#[tokio::test]
async fn queued_input_at_31_and_32_resolves_before_the_next_patrol_tick() {
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let mut runs = Vec::new();
    for index in 0..33 {
        runs.push(fixture.park(&format!("session-{index:02}"), deadline).await);
    }
    runs.sort_unstable_by(|a, b| a.session.cmp(&b.session));
    let first = fixture.store.patrol_blocks(BlockPatrolKind::Inbox, 64, None).await.unwrap();
    assert!(first.changes.is_empty());
    let cursor = first.next.unwrap();
    assert_eq!(cursor.session_id, runs[31].session);

    // Gate the writes on the first page having already passed its tail, and
    // keep the next two ticks withheld until after observing the fast wakeups.
    for run in &runs[30..] {
        fixture.send(&run.session, "ready").await;
        assert!(fixture.ends(run).is_empty());
    }
    let mut observer = RunningObserver::start(&fixture).await;
    for run in &runs[31..] {
        observer.cue(run);
    }
    for run in &runs[31..] {
        observer.assert_wake(run).await;
        fixture.assert_resolved(run, 1);
    }

    // The cue at 30 was lost. The current scan still cannot see behind 31.
    assert!(fixture.ends(&runs[30]).is_empty());
    let second = fixture.store.patrol_blocks(BlockPatrolKind::Inbox, 64, Some(&cursor)).await.unwrap();
    assert!(second.changes.is_empty() && second.next.is_none());
    let repair = fixture.store.patrol_blocks(BlockPatrolKind::Inbox, 64, second.next.as_ref()).await.unwrap();
    assert_eq!(repair.changes.len(), 1);
    assert_eq!(repair.changes[0].session_id, runs[30].session);
    assert!(repair.changes[0].wake);
    fixture.assert_resolved(&runs[30], 1);
    observer.stop().await;
}

#[tokio::test]
async fn wait_start_and_park_cues_close_the_race_with_preflight() {
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let mut observer = RunningObserver::start(&fixture).await;
    for (suffix, before_park) in [("inline", true), ("parked", false)] {
        let mut run = fixture.start(suffix).await;
        fixture.sql.execute(
            "INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id, note, registered_at)
             VALUES (?3, ?1, ?2, 'existing', 'call', 'device', 'Possible source', 1)",
            params![run.session, MAIN, PRODUCT.product_id],
        ).unwrap();
        assert_eq!(fixture.store.inbox_wait_status(run.scope()).await.unwrap(), InboxWaitStatus::Waitable);
        fixture.send(&run.session, "after-preflight").await;
        observer.cue(&run);
        observer.barrier(&fixture, &format!("{suffix}-before-start"), deadline).await;
        assert!(fixture.ends(&run).is_empty());

        // The ordinary message revision arrived after the preflight. Restore
        // the latest committed revision without consuming the pending message.
        run.version = fixture.store.read_run_snapshot(&run.session, MAIN, RUN, &run.lease)
            .await.unwrap().version;
        fixture.open_wait(&mut run, deadline).await;
        if before_park {
            observer.cue(&run); // wait.started committed
            observer.barrier(&fixture, "before-park", deadline).await;
            let SuspendOutcome::WakeInline(version) = fixture.store.suspend_run(run.scope()).await.unwrap()
            else { panic!("answer before park must preserve the lease") };
            assert_eq!(version.journal_seq, run.version.journal_seq + 1);
        } else {
            // This time the wait-start cue is lost. The park boundary offers
            // an independent cue after releasing ownership.
            assert_eq!(fixture.store.suspend_run(run.scope()).await.unwrap(), SuspendOutcome::Parked);
            observer.cue(&run);
            observer.assert_wake(&run).await;
        }
        fixture.assert_resolved(&run, 1);
    }
    observer.stop().await;
}

// @scenario wake-inbox-selection@c66f78e062b933eb
// @scenario subagent-result-immediate-resume@1c6600bef9f8e968
#[tokio::test]
async fn a_delayed_cue_ignores_every_row_without_the_wake_flag_but_sees_a_waking_report() {
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let run = fixture.park("quiet-input", deadline).await;
    fixture.send(&run.session, "withdraw-me").await;
    assert!(matches!(fixture.store.withdraw_pending_input(WithdrawPendingInput {
        product: PRODUCT, session_id: &run.session, input_request_id: "withdraw-me",
        expected_arrival: None,
    }).await.unwrap(), WithdrawPendingOutcome::Withdrawn { agent_id, .. } if agent_id == MAIN));

    let mut observer = RunningObserver::start(&fixture).await;
    observer.cue(&run);
    observer.barrier(&fixture, "withdrawal-gate", deadline).await;
    assert!(fixture.ends(&run).is_empty());

    fixture.seed_quiet_input(&run, "runtime-ended", "background_process", json!({
        "reason":"runtime_ended", "process_id":"old-process", "device_id":"device", "call_id":"old-call",
        "outcome":"lost", "stable_device_id":"device", "runtime_instance_id":"old-runtime",
    }));
    observer.cue(&run);
    observer.barrier(&fixture, "quiet-gate", deadline).await;
    assert!(fixture.ends(&run).is_empty());

    // A-06 / W-06: the wake flag has one meaning whether the agent is idle or
    // suspended. A delivery without it releases nothing whatever its kind.
    fixture.seed_quiet_input(&run, "quiet-progress", "subagent_message", json!({"agent_id":"child"}));
    observer.cue(&run);
    observer.barrier(&fixture, "quiet-progress-gate", deadline).await;
    assert!(fixture.ends(&run).is_empty());
    fixture.seed_quiet_input(&run, "quiet-result", "subagent_result", json!({"agent_id":"child"}));
    observer.cue(&run);
    observer.barrier(&fixture, "quiet-result-gate", deadline).await;
    assert!(fixture.ends(&run).is_empty());
    fixture.seed_quiet_input(&run, "quiet-notice", "background_process", json!({
        "process_id":"live-process", "device_id":"device", "call_id":"live-call", "outcome":"completed",
    }));
    observer.cue(&run);
    observer.barrier(&fixture, "quiet-notice-gate", deadline).await;
    assert!(fixture.ends(&run).is_empty());

    // The same report carrying the wake flag ends the wait; every quiet row
    // stays in the inbox for the ordinary step boundary to read in.
    fixture.seed_waking_input(&run, "progress", "subagent_message", json!({"agent_id":"child"}));
    observer.cue(&run);
    observer.assert_wake(&run).await;
    fixture.assert_resolved(&run, 5);
    observer.stop().await;
}

struct GatedStore {
    inner: SqliteProvider,
    first_session: String,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    patrol_receipt: Option<mpsc::Sender<bool>>,
}

impl BlockingStore for GatedStore {
    async fn resolve_inbox_wait(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<BlockPatrolChange>, StoreError> {
        if session_id != self.first_session {
            return self.inner.resolve_inbox_wait(product_id, session_id, agent_id).await;
        }
        // Model the SQLite executor: once submitted, the gated work owns its
        // execution independently, even if the await on its receipt is dropped.
        let (product_id, session_id, agent_id) = (product_id.to_owned(), session_id.to_owned(), agent_id.to_owned());
        let (store, entered, release) = (self.inner.clone(), self.entered.clone(), self.release.clone());
        tokio::spawn(async move {
            entered.notify_one();
            release.notified().await;
            store.resolve_inbox_wait(&product_id, &session_id, &agent_id).await
        }).await.unwrap()
    }

    async fn approval_config(&self, _: ApprovalConfigScope<'_>) -> Result<ApprovalConfig, StoreError> {
        unreachable!("observer requests only Inbox resolution")
    }

    async fn approve(&self, _: BlockTarget<'_>, _: ApprovalAnswer) -> Result<BlockResolution, StoreError> {
        unreachable!("observer requests only Inbox resolution")
    }

    async fn resolve(&self, _: BlockTarget<'_>, _: WaitAnswer) -> Result<BlockResolution, StoreError> {
        unreachable!("observer requests only Inbox resolution")
    }

    async fn block_clock(&self) -> Result<f64, StoreError> {
        unreachable!("observer requests only Inbox resolution")
    }

    async fn suspend_run_guarded(&self, _: BlockRun<'_>, _: RunWriteGuard) -> Result<SuspendOutcome, StoreError> {
        unreachable!("observer requests only Inbox resolution")
    }

    async fn patrol_blocks(
        &self, kind: BlockPatrolKind, limit: usize, after: Option<&BlockPatrolCursor>,
    ) -> Result<BlockPatrolPage, StoreError> {
        let page = self.inner.patrol_blocks(kind, limit, after).await;
        if kind == BlockPatrolKind::Inbox && let Some(receipt) = &self.patrol_receipt {
            let _ = receipt.try_send(page.is_ok());
        }
        page
    }
}

// @scenario subagent-result-immediate-resume@1c6600bef9f8e968
#[tokio::test]
async fn an_unrelated_mailbox_resumes_while_another_resolution_is_blocked() {
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let first = fixture.park("blocked", deadline).await;
    let second = fixture.park("independent", deadline).await;
    for run in [&first, &second] {
        fixture.send(&run.session, "ready").await;
    }
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let store = GatedStore {
        inner: fixture.store.clone(), first_session: first.session.clone(),
        entered: entered.clone(), release: release.clone(), patrol_receipt: None,
    };
    let (stop, stopping) = watch::channel(false);
    let bus = Arc::new(LocalObservation::new());
    let mut hints = bus.subscribe_hints().await.unwrap();
    let (publications, publishers) = Publications::start(fixture.store.clone(), bus, stopping.clone());
    let (cues, task) = start_inbox_wait_observer(
        store, publications, RecoveryBarrier::expired_only(), stopping, None, true,
    );
    cues.enqueue(Target { product_id: PRODUCT.product_id, session_id: &first.session, agent_id: MAIN });
    timeout(BUDGET, entered.notified()).await.unwrap();
    cues.enqueue(Target { product_id: PRODUCT.product_id, session_id: &second.session, agent_id: MAIN });
    let wake = timeout(Duration::from_secs(5), hints.next()).await;
    release.notify_one();
    assert!(matches!(wake.unwrap().unwrap(), Some(Hint::Wake { session_id, .. }) if session_id == second.session));
    stop.send_replace(true);
    timeout(BUDGET, task).await.unwrap().unwrap();
    publishers.join().await.unwrap();
    fixture.assert_resolved(&first, 1);
    fixture.assert_resolved(&second, 1);
}

#[tokio::test]
async fn shutdown_joins_entered_inbox_resolution_before_discarding_queued_cues() {
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let first = fixture.park("entered", deadline).await;
    let queued = fixture.park("queued", deadline).await;
    for run in [&first, &queued] {
        fixture.send(&run.session, "ready").await;
    }
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let store = GatedStore {
        inner: fixture.store.clone(), first_session: first.session.clone(),
        entered: entered.clone(), release: release.clone(), patrol_receipt: None,
    };
    let (stop, stopping) = watch::channel(false);
    let (publications, publishers) = Publications::start(
        fixture.store.clone(), Arc::new(LocalObservation::new()), stopping.clone(),
    );
    let (cues, mut task) = start_inbox_wait_observer(
        store, publications, RecoveryBarrier::expired_only(), stopping, None, false,
    );
    cues.enqueue(Target { product_id: PRODUCT.product_id, session_id: &first.session, agent_id: MAIN });
    timeout(BUDGET, entered.notified()).await.unwrap();
    cues.enqueue(Target { product_id: PRODUCT.product_id, session_id: &queued.session, agent_id: MAIN });
    // Advance only virtual time to give shutdown a deterministic chance to
    // compete with the pending receipt before opening the transaction gate.
    pause();
    stop.send_replace(true);
    let premature_join = timeout(Duration::from_secs(1), &mut task).await;
    resume();
    release.notify_one();
    assert!(premature_join.is_err(), "shutdown detached an accepted Inbox resolution");
    timeout(BUDGET, task).await.unwrap().unwrap();
    fixture.assert_resolved(&first, 1);
    assert!(fixture.ends(&queued).is_empty(), "shutdown accepted the next queued cue");
    publishers.join().await.unwrap();
}

// @proves P-04
#[tokio::test]
async fn a_failed_candidate_preserves_wakes_from_the_same_patrol_page() {
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let mut runs = Vec::new();
    for request in ["page-a", "page-b", "page-c"] {
        let run = fixture.park(request, deadline).await;
        fixture.send(&run.session, "ready").await;
        runs.push(run);
    }
    runs.sort_unstable_by(|a, b| a.session.cmp(&b.session));
    fixture.sql.execute_batch(
        "CREATE TABLE fixture_failed_candidate (session_id TEXT PRIMARY KEY);
         CREATE TRIGGER fixture_failed_resolution BEFORE INSERT ON journal
         WHEN NEW.type = 'wait.ended' AND EXISTS (
             SELECT 1 FROM fixture_failed_candidate WHERE session_id = NEW.session_id
         ) BEGIN SELECT RAISE(ABORT, 'fixture resolution rejected'); END;",
    ).unwrap();
    fixture.sql.execute("INSERT INTO fixture_failed_candidate VALUES (?1)", [&runs[1].session]).unwrap();

    let (report, mut receipt) = mpsc::channel(1);
    let store = GatedStore {
        inner: fixture.store.clone(), first_session: String::new(),
        entered: Arc::new(Notify::new()), release: Arc::new(Notify::new()),
        patrol_receipt: Some(report),
    };
    let bus = Arc::new(LocalObservation::new());
    let mut hints = bus.subscribe_hints().await.unwrap();
    let (stop, stopping) = watch::channel(false);
    let (publications, publishers) = Publications::start(fixture.store.clone(), bus, stopping.clone());
    let task = super::super::start_block_patrol(
        store, publications, RecoveryBarrier::expired_only(), stopping, None,
    );
    let page = timeout(BUDGET, receipt.recv()).await.unwrap().unwrap();
    fixture.assert_resolved(&runs[0], 1);
    assert!(page, "the first commit survived, but patrol discarded its Wake receipt");
    for index in [0, 2] {
        assert!(matches!(timeout(BUDGET, hints.next()).await.unwrap().unwrap(),
            Some(Hint::Wake { product_id, session_id, agent_id })
                if product_id == PRODUCT.product_id && session_id == runs[index].session && agent_id == MAIN));
        fixture.assert_resolved(&runs[index], 1);
    }
    assert!(fixture.ends(&runs[1]).is_empty());
    stop.send_replace(true);
    timeout(BUDGET, task).await.unwrap().unwrap();
    publishers.join().await.unwrap();

    fixture.sql.execute("DELETE FROM fixture_failed_candidate", []).unwrap();
    let repair = fixture.store.patrol_blocks(BlockPatrolKind::Inbox, 32, None).await.unwrap();
    assert_eq!(repair.changes.len(), 1);
    assert_eq!(repair.changes[0].session_id, runs[1].session);
    fixture.assert_resolved(&runs[1], 1);
}

#[test]
fn queue_merges_pending_cues_allows_a_cue_during_a_probe_and_bounds_overflow() {
    let (intake, mut cues) = InboxWaitObserver::channel(1);
    intake.enqueue(Target { product_id: PRODUCT.product_id, session_id: "first", agent_id: MAIN });
    intake.enqueue(Target { product_id: PRODUCT.product_id, session_id: "first", agent_id: MAIN });
    intake.enqueue(Target { product_id: PRODUCT.product_id, session_id: "overflow", agent_id: MAIN });
    let active = cues.try_recv().unwrap();
    assert_eq!(active.session_id, "first");
    assert!(cues.try_recv().is_err());
    intake.take(&active);
    intake.enqueue(Target { product_id: PRODUCT.product_id, session_id: "first", agent_id: MAIN });
    let follow_up = cues.try_recv().unwrap();
    assert!(follow_up == active);
    assert!(cues.try_recv().is_err());
}

use pending_fixture_config::pending_config;

#[path = "../../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
