use std::{num::NonZeroU16, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        ApprovalAnswer, ApprovalEnd, ApprovalReviewer, ApprovedAction, BlockEnd,
        BlockInvalidArgument, BlockPatrolKind, BlockResolution, BlockRun, BlockStart, BlockTarget,
        BlockingStore, CommittedToolState, CreateSessionWithBackground, CreationBackground, ExternalWaitBlock,
        LeaseStatus, LeaseStore, LeaseToken, MessageAdmission, NewSession, OpenedRun, OpenedRunKind,
        PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore,
        RunIntakeStore, RunRowKind, RunVersion, ScheduledAdmissionStore, SessionAdmission, StopAgent,
        StopOutcome, StopStore, StoreError, SuspendOutcome, WaitAnswer, WaitEnd, WaitResult, WaitStart,
        WakeStore,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};

const AGENT: &str = "m";
const RUN: &str = "blocking-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "product",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// A complete next-generation declaration: the catalogue and agent the resolver
/// requires, plus the top-level `workspace` this contract tracks verbatim.
fn declaration(workspace: &str) -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
        "workspace": workspace,
    })
    .as_object()
    .unwrap()
    .clone()
}

/// Create one session through the current entry and return its fresh ID.
async fn create(path: &std::path::Path, request_id: &str) -> (String, ()) {
    let SessionAdmission::Created(session) = SqliteProvider::open(path, NonZeroU16::new(8).unwrap())
        .await
        .unwrap()
        .create_session_current(
            NewSession { product: PRODUCT, request_id, main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session")
    };
    (session, ())
}

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
}

impl Fixture {
    /// Create the session the way `POST /sessions/create` does, then queue the
    /// first input the way `POST /sessions/inputs/submit` does.
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("blocking.db");
        drop(SqliteStore::open(&path).unwrap());
        let seed = Connection::open(&path).unwrap();
        for product in [PRODUCT.product_id, "other"] {
            seed.execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z')",
                [product],
            ).unwrap();
        }
        let (session, _) = create(&path, "create-blocking").await;
        let fixture = Self { _directory: directory, path, session };
        fixture.send("initial", "first message", "original").await;
        fixture
    }

    fn observer(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }

    async fn provider(&self) -> SqliteProvider {
        SqliteProvider::open(&self.path, NonZeroU16::new(8).unwrap()).await.unwrap()
    }

    /// Submit one product input. Its declaration names the workspace this
    /// contract tracks at the top level, where the resolver keeps it verbatim.
    async fn send(&self, id: &str, body: &str, workspace: &str) {
        let config = declaration(workspace);
        let (_, scheduled) = SqliteProvider::open(&self.path, NonZeroU16::new(8).unwrap())
            .await
            .unwrap()
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT, session_id: &self.session, agent_id: "", request_id: id, body,
                title: None, config: &config, metadata: None,
            })
            .await
            .unwrap();
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "fixture input `{id}` must be delivered once, got {:?}",
            scheduled.admission
        );
    }

    async fn lease(&self, provider: &SqliteProvider) -> LeaseToken {
        provider.acquire_lease(&self.session, AGENT, "worker").await.unwrap().unwrap().token
    }

    async fn start(&self, provider: &SqliteProvider, calls: &[&str]) -> (LeaseToken, RunVersion) {
        let lease = self.lease(provider).await;
        let run = provider.open_run(&self.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        assert_eq!(run.kind, OpenedRunKind::Started);
        let tools: Vec<_> = calls.iter().map(|id| json!({"id": id, "name": "Read", "arguments": {"path": "original"}})).collect();
        let version = self.append(provider, &lease, run.snapshot.version, &[
            row(RunRowKind::StepStarted, "step-1", json!({})),
            row(RunRowKind::ModelCall, "model-1", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": tools},
            })),
        ]).await;
        (lease, version)
    }

    async fn resume(&self, provider: &SqliteProvider, lease: &LeaseToken) -> OpenedRun {
        let run = provider.open_run(&self.session, AGENT, "different-run", lease).await.unwrap().unwrap();
        assert_eq!(run.kind, OpenedRunKind::Resumed);
        assert_eq!(run.run_id, RUN);
        run
    }

    async fn append(&self, provider: &SqliteProvider, lease: &LeaseToken, expected: RunVersion, rows: &[RunCommitRow]) -> RunVersion {
        version(self.commit(provider, lease, expected, rows).await.unwrap())
    }

    async fn commit(&self, provider: &SqliteProvider, lease: &LeaseToken, expected: RunVersion, rows: &[RunCommitRow]) -> Result<RunCommitOutcome, StoreError> {
        provider.commit_run(RunCommit { product_id: PRODUCT.product_id, session_id: &self.session, agent_id: AGENT, run_id: RUN, lease, expected, rows }).await
    }

    fn target<'a>(&'a self, block_id: &'a str) -> BlockTarget<'a> {
        BlockTarget { product: PRODUCT, session_id: &self.session, agent_id: AGENT, block_id }
    }

    fn claim<'a>(&'a self, lease: &'a LeaseToken) -> BlockRun<'a> {
        BlockRun { session_id: &self.session, agent_id: AGENT, run_id: RUN, lease }
    }

    fn stop(&self) -> StopAgent<'_> {
        StopAgent { product: PRODUCT, session_id: &self.session, agent_id: AGENT, holder: "stopping-node" }
    }

    fn journal_after(&self, sequence: u64) -> Vec<(String, Value)> {
        self.observer().prepare("SELECT type, content FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq > ?3 ORDER BY seq").unwrap()
            .query_map(params![self.session, AGENT, i64::try_from(sequence).unwrap()], |row| Ok((row.get(0)?, row.get::<_, String>(1)?))).unwrap()
            .map(|row| { let (kind, content) = row.unwrap(); (kind, serde_json::from_str(&content).unwrap()) }).collect()
    }
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    let Value::Object(content) = content else { panic!("row should be an object") };
    RunCommitRow { kind, source_key: source_key.to_owned(), content }
}

fn dispatch(call: &str) -> RunCommitRow {
    row(RunRowKind::ToolDispatched, &format!("dispatch-{call}"), json!({
        "call_id": call, "arguments": {"path": "original"}, "allow_basis": {"reason": "fixture"},
    }))
}

fn approval(reviewer: ApprovalReviewer, deadline: f64) -> BlockStart {
    BlockStart::Approval {
        action: ApprovedAction {
            name: "Read".into(), title: "read the approved file".into(),
            arguments: Map::from_iter([("path".into(), json!("rewritten"))]),
            resolved_paths: None,
            resolved_file: Some(Map::from_iter([("resolved_path".into(), json!("/original/rewritten"))])),
            bash_execution: None,
            device_directories: Some(Map::from_iter([("device".into(), json!({"workspace": "/original"}))])),
            mcp_execution: None,
        },
        reason: Map::from_iter([("reason".into(), json!("ask permission"))]),
        reviewer,
        deadline,
    }
}

fn external(deadline: Option<f64>) -> BlockStart {
    BlockStart::Wait(WaitStart::External {
        block: ExternalWaitBlock { kind: "question".into(), payload: Map::from_iter([("question".into(), json!("Pick one"))]), timeout_result: None },
        deadline,
    })
}

fn version(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else { panic!("expected a committed batch") };
    version
}

// @scenario wake-decision@43beb1696f54a838
#[tokio::test]
// @scenario approval-before-dispatch@2464a66b9deab261
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
async fn parked_approval_and_wait_resume_the_same_open_step_from_committed_facts() {
    let fixture = Fixture::new().await;
    let first = fixture.provider().await;
    let (lease, model) = fixture.start(&first, &["call"]).await;
    let request = approval(ApprovalReviewer::User, first.block_clock().await.unwrap() + 60.0);
    let id = request.id(RUN, "call");
    let started = fixture.append(&first, &lease, model, &[request.row(&id, "call").unwrap()]).await;
    let approved_dispatch = |block_id: &str| row(
        RunRowKind::ToolDispatched, "dispatch-call",
        json!({"call_id":"call","block_id":block_id}),
    );
    assert!(matches!(fixture.commit(&first, &lease, started, &[approved_dispatch(&id)]).await, Err(StoreError::RequestConflict)));
    assert!(matches!(fixture.commit(&first, &lease, started, &[dispatch("call")]).await, Err(StoreError::RequestConflict)));
    assert_eq!(first.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
    assert_eq!(first.lease_status(&fixture.session, AGENT, &lease).await.unwrap(), LeaseStatus::Lost);
    assert!(first.wake_target(&fixture.session, AGENT).await.unwrap().is_none());
    assert!(first.runnable_page(8, None).await.unwrap().targets.is_empty());
    drop(first);

    let second = fixture.provider().await;
    fixture.send("during-approval", "later input", "new-space").await;
    let stale_candidate = fixture.lease(&second).await;
    assert!(second.open_run(&fixture.session, AGENT, "unwanted-run", &stale_candidate).await.unwrap().is_none());
    let result = second.approve(fixture.target(&id), ApprovalAnswer::Approved).await.unwrap();
    let BlockResolution::Resolved { version: answered, wake: true } = result else { panic!("expected a ready Run after approval") };
    assert!(matches!(fixture.commit(&second, &lease, answered, &[dispatch("call")]).await, Err(StoreError::LeaseDenied)));
    let lease = fixture.lease(&second).await;
    let resumed = fixture.resume(&second, &lease).await;
    assert_eq!(resumed.snapshot.version, answered);
    assert_eq!(resumed.snapshot.config["workspace"], "original");
    let tools = &resumed.snapshot.open_step.as_ref().unwrap().tools;
    let CommittedToolState::Blocked { block } = &tools[0].state else { panic!("expected an approval checkpoint") };
    assert_eq!(block.start, request);
    assert_eq!(block.started_seq, started.journal_seq);
    assert!(matches!(block.end, Some(BlockEnd::Approval(ApprovalEnd::Approved { .. }))));
    assert!(matches!(fixture.commit(&second, &lease, answered, &[dispatch("call")]).await, Err(StoreError::RequestConflict)));
    assert!(matches!(fixture.commit(&second, &lease, answered, &[approved_dispatch("wrong-block")]).await, Err(StoreError::RequestConflict)));
    let dispatched = fixture.append(&second, &lease, answered, &[approved_dispatch(&id)]).await;
    let wait = external(None);
    let wait_id = wait.id(RUN, "call");
    fixture.append(&second, &lease, dispatched, &[wait.row(&wait_id, "call").unwrap()]).await;
    assert_eq!(second.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
    assert!(second.patrol_blocks(BlockPatrolKind::Deadline, 8, None).await.unwrap().changes.is_empty());
    drop(second);

    let third = fixture.provider().await;
    assert_eq!(third.resolve(fixture.target(&wait_id), WaitAnswer::Resolved { content: "用户选了 B".into() }).await.unwrap(),
        BlockResolution::Resolved { version: RunVersion { revision: dispatched.revision + 2, journal_seq: dispatched.journal_seq + 2 }, wake: true });
    assert_eq!(third.resolve(fixture.target(&wait_id), WaitAnswer::Cancelled).await.unwrap(), BlockResolution::AlreadyResolved);
    let lease = fixture.lease(&third).await;
    let resumed = fixture.resume(&third, &lease).await;
    assert_eq!(resumed.snapshot.step, 1);
    let step = resumed.snapshot.open_step.unwrap();
    assert!(step.completed_tools.is_empty());
    let CommittedToolState::Blocked { block } = &step.tools[0].state else { panic!("expected a wait checkpoint") };
    assert_eq!(block.end, Some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::External { content: "用户选了 B".into() }))));
    let journal = fixture.journal_after(model.journal_seq);
    assert_eq!(journal.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), ["approval.started", "approval.ended", "tool.dispatched", "wait.started", "wait.ended"]);
    assert_eq!(journal[2].1, json!({"call_id":"call","block_id":id}));
}

// @proves D-06 T-23
#[tokio::test]
// @scenario approval-before-dispatch@2464a66b9deab261
async fn a_missing_approved_action_cannot_fall_back_to_the_model_proposal() {
    let fixture = Fixture::new().await;
    let first = fixture.provider().await;
    let (lease, model) = fixture.start(&first, &["call"]).await;
    let ask = approval(ApprovalReviewer::User, first.block_clock().await.unwrap() + 60.0);
    let start = ask.row("b-missing", "call").unwrap();
    fixture.append(&first, &lease, model, &[start]).await;
    assert_eq!(
        first.suspend_run(fixture.claim(&lease)).await.unwrap(),
        SuspendOutcome::Parked,
    );
    let approved = first
        .approve(fixture.target("b-missing"), ApprovalAnswer::Approved)
        .await
        .unwrap();
    let BlockResolution::Resolved { version, wake: true } = approved else {
        panic!("expected a committed answer")
    };
    drop(first);

    // Leave the checkpoint and its answer intact but take away the frozen action.
    assert_eq!(
        fixture.observer().execute(
            "DELETE FROM view_run_step WHERE session_id = ?1 AND agent_id = ?2 AND source_key = ?3",
            params![fixture.session, AGENT, "block-start:b-missing"],
        ).unwrap(),
        1,
    );
    let successor = fixture.provider().await;
    let lease = fixture.lease(&successor).await;
    assert!(matches!(
        successor.open_run(&fixture.session, AGENT, "different-run", &lease).await,
        Err(StoreError::InconsistentState),
    ));
    assert!(fixture.journal_after(version.journal_seq).is_empty());
}

#[tokio::test]
async fn stop_cancels_blocks_before_tool_step_and_run_end_then_fences_the_previous_lease() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let stopper = fixture.provider().await;
    let (lease, model) = fixture.start(&worker, &["ask", "waiting", "never", "approved"]).await;
    let now = worker.block_clock().await.unwrap();
    let start = approval(ApprovalReviewer::User, now + 60.0);
    let opened = fixture.append(&worker, &lease, model, &[
        start.row("b-ask", "ask").unwrap(),
        dispatch("waiting"),
        external(None).row("b-wait", "waiting").unwrap(),
        start.row("b-approved", "approved").unwrap(),
    ]).await;
    let BlockResolution::Resolved { version: answered, wake: false } = stopper.approve(fixture.target("b-approved"), ApprovalAnswer::Approved).await.unwrap() else { panic!("expected approval before stop") };
    assert_eq!(answered.journal_seq, opened.journal_seq + 1);
    assert_eq!(worker.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
    let terminal = stopper.stop_agent(fixture.stop()).await.unwrap();
    let StopOutcome::Accepted { run_id, version, wake: false, result_delivery_queued: false, .. } = terminal else { panic!("expected stop") };
    assert_eq!(run_id, RUN);
    assert_eq!(version.journal_seq, answered.journal_seq + 8);
    let closed = fixture.journal_after(answered.journal_seq);
    assert_eq!(closed.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), [
        "approval.ended", "wait.ended", "tool.ended", "tool.ended", "tool.ended", "tool.ended", "step.ended", "run.ended",
    ]);
    assert_eq!(closed[0].1, json!({"block_id": "b-ask", "call_id": "ask", "outcome": "cancelled"}));
    assert_eq!(closed[1].1, json!({"block_id": "b-wait", "call_id": "waiting", "outcome": "cancelled"}));
    assert_eq!(closed[2].1["outcome"], "denied");
    assert_eq!(closed[3].1["interruption"], "unknown");
    assert_eq!(closed[4].1["interruption"], "not_started");
    assert_eq!(closed[5].1["interruption"], "not_started");
    assert_eq!(closed[7].1["outcome"], "interrupted");
    let inspection = fixture.observer();
    inspection.execute_batch("ALTER TABLE journal RENAME TO unavailable_journal").unwrap();
    let duplicate_approval = worker.approve(fixture.target("b-ask"), ApprovalAnswer::Approved).await;
    let duplicate_wait = worker.resolve(fixture.target("b-wait"), WaitAnswer::Resolved { content: "late".into() }).await;
    let wrong_answer = worker.approve(fixture.target("b-wait"), ApprovalAnswer::Approved).await;
    inspection.execute_batch("ALTER TABLE unavailable_journal RENAME TO journal").unwrap();
    assert_eq!(duplicate_approval.unwrap(), BlockResolution::AlreadyResolved);
    assert_eq!(duplicate_wait.unwrap(), BlockResolution::AlreadyResolved);
    assert!(matches!(wrong_answer.unwrap(), BlockResolution::InvalidArgument(_)));
    assert_eq!(stopper.stop_agent(fixture.stop()).await.unwrap(), StopOutcome::Idle);
    assert!(matches!(fixture.commit(&worker, &lease, version, &[dispatch("approved")]).await, Err(StoreError::LeaseDenied)));
    assert!(fixture.journal_after(version.journal_seq).is_empty());
}

// @scenario product-callback-races@e202266f73a798f3
// @proves D-05 S-05
#[tokio::test]
// @scenario approval-deny-timeout@2fe3936acfa5d279
// @scenario inbox-races@343c43aef07d87e4
async fn simultaneous_approval_and_stop_commit_one_end_across_connections() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let stopper = fixture.provider().await;
    let (lease, model) = fixture.start(&worker, &["call"]).await;
    let ask = approval(ApprovalReviewer::User, worker.block_clock().await.unwrap() + 60.0);
    let started = fixture.append(&worker, &lease, model, &[ask.row("b-race", "call").unwrap()]).await;
    assert_eq!(worker.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
    let (reply, stop) = tokio::join!(
        worker.approve(fixture.target("b-race"), ApprovalAnswer::Approved),
        stopper.stop_agent(fixture.stop()),
    );
    assert!(matches!(stop.unwrap(), StopOutcome::Accepted { .. }));
    let rows = fixture.journal_after(started.journal_seq);
    assert_eq!(rows.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), [
        "approval.ended", "tool.ended", "step.ended", "run.ended",
    ]);
    match reply.unwrap() {
        BlockResolution::Resolved { wake: true, .. } => {
            assert_eq!(rows[0].1["outcome"], "approved");
            assert_eq!(rows[1].1["interruption"], "not_started");
        }
        BlockResolution::AlreadyResolved => {
            assert_eq!(rows[0].1["outcome"], "cancelled");
            assert_eq!(rows[1].1["outcome"], "denied");
        }
        settlement => panic!("wrong settlement: {settlement:?}"),
    }
}

// @scenario wake-inbox-selection@c66f78e062b933eb
// @scenario wake-decision@43beb1696f54a838
// @scenario blocking-closure@5306e5df9c958fae
// @proves A-03 A-06 D-05 W-06
#[tokio::test]
// @scenario inbox-read-wake@74efb011ea85bbd1
async fn point_inbox_wait_uses_separate_commits_and_leaves_due_wait_to_deadline_patrol() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let observer = fixture.provider().await;
    let (lease, model) = fixture.start(&worker, &["expired", "first", "second"]).await;
    let deadline = worker.block_clock().await.unwrap() + 600.0;
    let future = BlockStart::Wait(WaitStart::Inbox { deadline });
    let expired = BlockStart::Wait(WaitStart::Inbox { deadline: 1.0 });
    let started = fixture.append(&worker, &lease, model, &[
        dispatch("expired"), expired.row("b-expired", "expired").unwrap(),
        dispatch("first"), future.row("b-first", "first").unwrap(),
        dispatch("second"), future.row("b-second", "second").unwrap(),
    ]).await;
    assert_eq!(worker.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
    assert!(observer.resolve_inbox_wait(PRODUCT.product_id, &fixture.session, AGENT).await.unwrap().is_none());
    fixture.send("after-park", "not a tool result", "later").await;
    let first = observer.resolve_inbox_wait(PRODUCT.product_id, &fixture.session, AGENT).await.unwrap().unwrap();
    let second = observer.resolve_inbox_wait(PRODUCT.product_id, &fixture.session, AGENT).await.unwrap().unwrap();
    assert!(!first.wake && !second.wake);
    assert_eq!(second.version.revision, first.version.revision + 1);
    assert_eq!(second.version.journal_seq, first.version.journal_seq + 1);
    assert!(observer.resolve_inbox_wait(PRODUCT.product_id, &fixture.session, AGENT).await.unwrap().is_none());
    assert!(observer.patrol_blocks(BlockPatrolKind::Inbox, 32, None).await.unwrap().changes.is_empty());
    let due = observer.patrol_blocks(BlockPatrolKind::Deadline, 32, None).await.unwrap();
    assert_eq!(due.changes.len(), 1);
    assert!(due.changes[0].wake);
    let ends = fixture.journal_after(started.journal_seq);
    assert_eq!(ends.iter().map(|(kind, body)| (kind.as_str(), body["outcome"].as_str().unwrap())).collect::<Vec<_>>(),
        [("wait.ended", "resolved"), ("wait.ended", "resolved"), ("wait.ended", "timed_out")]);
    let pending: String = fixture.observer().query_row(
        "SELECT body FROM inbox WHERE session_id = ?1 AND agent_id = ?2",
        params![fixture.session, AGENT], |row| row.get(0),
    ).unwrap();
    assert_eq!(pending, "not a tool result");
}

// @scenario wake-inbox-selection@c66f78e062b933eb
// @scenario wake-decision@43beb1696f54a838
// @scenario startup-history-bounded@7858309bde68d74f
// @proves P-02 P-04 W-06 D-05
#[tokio::test]
async fn inbox_patrol_keeps_committed_changes_and_advances_past_a_failed_candidate() {
    let mut fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let deadline = worker.block_clock().await.unwrap() + 600.0;
    let wait = BlockStart::Wait(WaitStart::Inbox { deadline });
    let mut runs = Vec::new();
    for index in 0..4 {
        if index != 0 {
            let (session, _) = create(&fixture.path, &format!("page-failure-{index}")).await;
            fixture.session = session;
            fixture.send("initial", "first message", "original").await;
        }
        let (lease, model) = fixture.start(&worker, &["mail"]).await;
        let started = fixture.append(&worker, &lease, model, &[
            dispatch("mail"), wait.row("b-page", "mail").unwrap(),
        ]).await;
        assert_eq!(worker.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
        fixture.send("ready", "unread body", "later").await;
        runs.push((fixture.session.clone(), started.journal_seq));
    }
    runs.sort_unstable();
    let inspect = fixture.observer();
    inspect.execute_batch(
        "CREATE TABLE fixture_failed_candidate (session_id TEXT PRIMARY KEY);
         CREATE TRIGGER fixture_failed_resolution BEFORE INSERT ON journal
         WHEN NEW.type = 'wait.ended' AND EXISTS (
             SELECT 1 FROM fixture_failed_candidate WHERE session_id = NEW.session_id
         ) BEGIN SELECT RAISE(ABORT, 'fixture resolution rejected'); END;",
    ).unwrap();
    inspect.execute("INSERT INTO fixture_failed_candidate VALUES (?1)", [&runs[1].0]).unwrap();

    let page = worker.patrol_blocks(BlockPatrolKind::Inbox, 3, None).await;
    fixture.session = runs[0].0.clone();
    let ends = fixture.journal_after(runs[0].1);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].0, "wait.ended");
    let page = page.expect("a later candidate failure must preserve earlier receipts");
    assert_eq!(page.changes.iter().map(|change| change.session_id.as_str()).collect::<Vec<_>>(),
        [runs[0].0.as_str(), runs[2].0.as_str()]);
    assert!(page.changes.iter().all(|change| change.wake));
    let cursor = page.next.unwrap();
    assert_eq!(cursor.session_id, runs[2].0);
    fixture.session = runs[1].0.clone();
    assert!(fixture.journal_after(runs[1].1).is_empty());
    let tail = worker.patrol_blocks(BlockPatrolKind::Inbox, 3, Some(&cursor)).await.unwrap();
    assert!(tail.next.is_none());
    assert_eq!(tail.changes.len(), 1);
    assert_eq!(tail.changes[0].session_id, runs[3].0);
    inspect.execute("DELETE FROM fixture_failed_candidate", []).unwrap();
    let wrapped = worker.patrol_blocks(BlockPatrolKind::Inbox, 3, tail.next.as_ref()).await.unwrap();
    assert_eq!(wrapped.changes.len(), 1);
    assert_eq!(wrapped.changes[0].session_id, runs[1].0);
    assert!(wrapped.changes[0].wake);
}

// @scenario question-answer-body@ae60c4bff8932b50
// @scenario blocking-closure@5306e5df9c958fae
#[tokio::test]
async fn answer_edges_and_patrol_preserve_typed_conclusions_and_recheck_authorization() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, model) = fixture.start(&worker, &["ai", "mail", "question"]).await;
    let now = worker.block_clock().await.unwrap();
    let started = fixture.append(&worker, &lease, model, &[
        approval(ApprovalReviewer::Ai, 1.0).row("b-ai", "ai").unwrap(),
        dispatch("mail"),
        BlockStart::Wait(WaitStart::Inbox { deadline: now + 60.0 }).row("b-mail", "mail").unwrap(),
        dispatch("question"),
        external(None).row("b-question", "question").unwrap(),
    ]).await;
    assert_eq!(worker.approve(fixture.target("b-ai"), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::AiApproval));
    assert_eq!(worker.approve(fixture.target("b-question"), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::NotApproval));
    assert_eq!(worker.resolve(fixture.target("b-mail"), WaitAnswer::Cancelled).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::NotToolWait));
    assert_eq!(worker.resolve(fixture.target("b-ai"), WaitAnswer::Cancelled).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::NotToolWait));
    assert_eq!(worker.resolve(fixture.target("b-unknown"), WaitAnswer::Cancelled).await.unwrap(), BlockResolution::NotFound);
    let wrong_owner = BlockTarget { product: ProductSource { product_id: "other", ..PRODUCT }, ..fixture.target("b-question") };
    assert!(matches!(worker.resolve(wrong_owner, WaitAnswer::Cancelled).await, Err(StoreError::Forbidden)));
    fixture.observer().execute("UPDATE products SET product_auth_version = 2 WHERE id = ?1", [PRODUCT.product_id]).unwrap();
    assert!(matches!(worker.resolve(fixture.target("b-question"), WaitAnswer::Cancelled).await, Err(StoreError::UnverifiedProduct)));
    assert!(fixture.journal_after(started.journal_seq).is_empty());

    let inbox = worker.patrol_blocks(BlockPatrolKind::Inbox, 1, None).await.unwrap();
    assert!(inbox.changes.is_empty());
    assert!(inbox.next.is_some());
    assert!(worker.patrol_blocks(BlockPatrolKind::Inbox, 1, inbox.next.as_ref()).await.unwrap().next.is_none());
    let deadlines = worker.patrol_blocks(BlockPatrolKind::Deadline, 1, None).await.unwrap();
    assert_eq!(deadlines.changes.len(), 1);
    assert!(!deadlines.changes[0].wake);
    assert_eq!(worker.approve(BlockTarget { product: ProductSource { product_auth_version: 2, ..PRODUCT }, ..fixture.target("b-ai") }, ApprovalAnswer::Approved).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::AiApproval));
    fixture.observer().execute("UPDATE products SET product_auth_version = 1 WHERE id = ?1", [PRODUCT.product_id]).unwrap();
    fixture.send("while-waiting", "still only in the inbox", "later").await;
    let inbox = worker.patrol_blocks(BlockPatrolKind::Inbox, 1, None).await.unwrap();
    assert_eq!(inbox.changes.len(), 1);
    assert!(!inbox.changes[0].wake);
    let BlockResolution::Resolved { version, wake: false } = worker.resolve(fixture.target("b-question"), WaitAnswer::Cancelled).await.unwrap() else { panic!("the current lease should see the answer inline") };
    assert_eq!(worker.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::WakeInline(version));
    assert!(matches!(worker.lease_status(&fixture.session, AGENT, &lease).await.unwrap(), LeaseStatus::Held { .. }));
    let ends = fixture.journal_after(started.journal_seq);
    assert_eq!(ends[0].1["outcome"], "timed_out");
    assert_eq!(ends[1].1["result"], json!({"awaiting": "inbox"}));
    assert_eq!(ends[2].1["outcome"], "cancelled");
    assert_eq!(worker.resolve(fixture.target("b-question"), WaitAnswer::Cancelled).await.unwrap(), BlockResolution::AlreadyResolved);
}

// DV-18. The Bash probe checks the current Run's inbox after model dispatch.
// Received inputs may make it yield. Live producers only make WaitMailbox waitable.
// @proves DV-18
// @scenario bash-inbox-yield@9cdf159fe66ec94d
#[tokio::test]
async fn inbox_wait_status_is_ready_exactly_for_yieldable_input_while_a_tool_runs() {
    use anywhere_engine_store::store::InboxWaitStatus;

    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, model) = fixture.start(&worker, &["bash"]).await;
    fixture.append(&worker, &lease, model, &[dispatch("bash")]).await;
    let probe = || fixture.claim(&lease);

    // A dispatched tool keeps the open model pointer: the real Bash step state.
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource);
    let open: Option<i64> = fixture.observer().query_row(
        "SELECT open_model_seq FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
        params![fixture.session, AGENT], |row| row.get(0),
    ).unwrap();
    assert!(open.is_some(), "a dispatched tool must not close the open model pointer");

    // A live producer without a message must not make the foreground yield.
    fixture.observer().execute(
        "INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id,
            stable_device_id, runtime_instance_id, workspace_id, note, registered_at)
         VALUES (?3, ?1, ?2, 'p-live', 'bash-call', 'resolved', 'stable', 'runtime', 'current', 'still running', 1)",
        params![fixture.session, AGENT, PRODUCT.product_id],
    ).unwrap();
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Waitable);

    let insert_notice = |key: &str, kind: &str, wake: i64, origin: Option<&str>| {
        fixture.observer().execute(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, origin, product_id)
             VALUES (?1, ?2, ?3, ?4, 'fixture', 'fixture', ?5, '{}', ?3, '{}', ?6, ?7)",
            params![fixture.session, AGENT, key, kind, wake, origin, PRODUCT.product_id],
        ).unwrap();
    };
    let remove_input = |key: &str| {
        fixture.observer().execute("DELETE FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND source_key = ?3",
            params![fixture.session, AGENT, key]).unwrap();
    };

    // runtime_ended is a wake=false row like any other: it releases nothing.
    let quiet = r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"lost","reason":"runtime_ended","stable_device_id":"stable","runtime_instance_id":"runtime"}"#;
    insert_notice("quiet", "background_process", 0, Some(quiet));
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Waitable);

    assert!(!worker.has_inbox_yield_input(probe()).await.unwrap());
    insert_notice("hook-notice", "system_notice", 0, None);
    for (owner, eligible) in [("other-run", false), (probe().run_id, true)] {
        fixture.observer().execute(
            "UPDATE inbox SET hook_run_id = ?3 WHERE session_id = ?1 AND agent_id = ?2 AND source_key = 'hook-notice'",
            params![fixture.session, AGENT, owner],
        ).unwrap();
        assert_eq!(worker.has_inbox_yield_input(probe()).await.unwrap(), eligible);
        assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Waitable);
    }
    remove_input("hook-notice");

    // A-06 / DV-18: the wake flag has one meaning whether the agent is idle or
    // suspended. Only a delivery carrying it releases the wait and yields; a
    // delivery without it does neither, whatever its kind, and stays for intake
    // at a normal step boundary. runtime_ended is one such row, not a special case.
    for (key, kind, wake, origin, releases) in [
        ("plain-notice", "background_process", 1,
            Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"completed"}"#), true),
        ("child-result", "subagent_result", 1, Some(r#"{"agent_id":"child"}"#), true),
        ("child-message", "subagent_message", 1, Some(r#"{"agent_id":"child"}"#), true),
        ("quiet-notice", "background_process", 0,
            Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"failed"}"#), false),
        ("quiet-message", "subagent_message", 0, Some(r#"{"agent_id":"child"}"#), false),
        ("quiet-result", "subagent_result", 0, Some(r#"{"agent_id":"child"}"#), false),
    ] {
        insert_notice(key, kind, wake, origin);
        let expected = if releases { InboxWaitStatus::Ready } else { InboxWaitStatus::Waitable };
        assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), expected, "{key}");
        assert_eq!(worker.has_inbox_yield_input(probe()).await.unwrap(), releases, "{key}");
        // The row is left in place for the step boundary either way.
        assert_eq!(fixture.observer().query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND source_key = ?3",
            params![fixture.session, AGENT, key], |row| row.get::<_, i64>(0)).unwrap(), 1, "{key}");
        remove_input(key);
        assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Waitable, "{key} removed");
        assert!(!worker.has_inbox_yield_input(probe()).await.unwrap(), "{key} removed");
    }

    // A message is enough on its own once no producer is left.
    fixture.observer().execute("DELETE FROM background_process WHERE session_id = ?1", [&fixture.session]).unwrap();
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource);
    fixture.send("user-arrives", "a new user message", "later").await;
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Ready);
    let pending: i64 = fixture.observer().query_row(
        "SELECT count(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2",
        params![fixture.session, AGENT], |row| row.get(0),
    ).unwrap();
    assert_eq!(pending, 2, "the probe must leave every message in the inbox");
    assert!(fixture.journal_after(model.journal_seq).iter().all(|(kind, _)| kind != "input.received"));

    // Identity: another Run is refused, and a released lease is denied.
    assert!(matches!(worker.inbox_wait_status(BlockRun { run_id: "other-run", ..probe() }).await,
        Err(StoreError::RequestConflict)));
    assert!(worker.release_lease(&fixture.session, AGENT, &lease).await.unwrap());
    assert!(matches!(worker.inbox_wait_status(probe()).await, Err(StoreError::LeaseDenied)));
}


// A-07③ + D-07. A subagent that is idle counts as a waitable source exactly
// when its inbox holds a *wakeable* task, and "wakeable" is D-07's predicate,
// the same one every provider's idle wake uses: the row carries the wake flag,
// and a machine delivery (a result or a message handed back) counts when the
// child's last run completed. A user message counts whatever the last outcome.
// The wait criterion and the wake criterion are one predicate on every
// provider, so an idle child holding only a waking machine delivery makes the
// parent's wait begin instead of being skipped for "no waitable source".
// @proves A-07 D-07
#[tokio::test]
async fn idle_child_with_a_waking_machine_delivery_is_a_waitable_source() {
    use anywhere_engine_store::store::InboxWaitStatus;

    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, _) = fixture.start(&worker, &["wait-call"]).await;
    let probe = || fixture.claim(&lease);
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource);

    let seed = fixture.observer();
    seed.execute(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state,
             status, folded_through, rev, agent_rev, inbox_rev, last_outcome)
         VALUES (?1, 'child', ?2, ?3, 'created', 'idle', 1, 1, 1, 0, 'completed')",
        params![fixture.session, PRODUCT.product_id, AGENT],
    ).unwrap();
    let insert = |key: &str, kind: &str, wake: i64| {
        seed.execute(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                 config, request_id, source_principal, origin, product_id)
             VALUES (?1, 'child', ?2, ?3, 'fixture', 'fixture', ?4, '{}', ?2, '{}', '{\"agent_id\":\"m\"}', ?5)",
            params![fixture.session, key, kind, wake, PRODUCT.product_id],
        ).unwrap();
    };
    let remove = |key: &str| {
        seed.execute("DELETE FROM inbox WHERE session_id = ?1 AND agent_id = 'child' AND source_key = ?2",
            params![fixture.session, key]).unwrap();
    };

    // A waking machine delivery is a wakeable task: the parent's wait begins.
    for (key, kind) in [("child-result", "subagent_result"), ("child-message", "subagent_message")] {
        insert(key, kind, 0);
        assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource, "{key} without the wake flag");
        seed.execute("UPDATE inbox SET wake = 1 WHERE session_id = ?1 AND agent_id = 'child' AND source_key = ?2",
            params![fixture.session, key]).unwrap();
        assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Waitable, "{key} with the wake flag");
        remove(key);
        assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource, "{key} removed");
    }
    // D-07: after an abnormal end only a user message wakes, so the same
    // machine delivery is no longer a wakeable task and the wait is skipped.
    seed.execute(
        "UPDATE view_agent SET last_outcome = 'failed' WHERE session_id = ?1 AND agent_id = 'child'",
        params![fixture.session],
    ).unwrap();
    insert("child-result", "subagent_result", 1);
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource,
        "a machine delivery does not wake a child whose last run failed");
    insert("child-user", "user_message", 1);
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::Waitable,
        "a user message wakes whatever the last outcome");
    remove("child-user");
    remove("child-result");
    assert_eq!(worker.inbox_wait_status(probe()).await.unwrap(), InboxWaitStatus::NoSource);
}

// ---- Subject span: what the subject itself recorded between two positions ----
// The Runtime's block-answer refresh may only extend its view across rows of
// this subject that are block answers. Other subjects may hold any number of
// positions in between; a fact of this subject that is not an answer (a stop,
// a step end) must never be mistaken for "nothing happened".

/// Open a step with one approval block awaiting an answer while the claim
/// keeps its lease, as the Runtime does while it waits; returns the lease and
/// the version the block's start row left the subject on.
async fn awaiting_approval(
    fixture: &Fixture,
    provider: &SqliteProvider,
) -> (LeaseToken, RunVersion, String) {
    let (lease, model) = fixture.start(provider, &["call"]).await;
    let request = approval(
        ApprovalReviewer::User,
        provider.block_clock().await.unwrap() + 60.0,
    );
    let id = request.id(RUN, "call");
    let opened = fixture
        .append(
            provider,
            &lease,
            model,
            &[request.row(&id, "call").unwrap()],
        )
        .await;
    (lease, opened, id)
}

async fn span_with(
    provider: &SqliteProvider,
    fixture: &Fixture,
    lease: &LeaseToken,
    known: u64,
) -> anywhere_engine_store::store::SubjectSpan {
    provider
        .read_subject_span(PRODUCT.product_id, &fixture.session, AGENT, RUN, lease, known)
        .await
        .unwrap()
}

// @proves C-02 R-01
#[tokio::test]
async fn subject_span_lists_two_separate_answers_of_one_step_across_two_refreshes() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, opened, first_id) = awaiting_approval(&fixture, &worker).await;
    let answerer = fixture.provider().await;
    // First answer. The claim still holds the Run, so nothing needs waking.
    assert!(matches!(
        answerer
            .approve(fixture.target(&first_id), ApprovalAnswer::Approved)
            .await
            .unwrap(),
        BlockResolution::Resolved { wake: false, .. }
    ));
    let first = span_with(&worker, &fixture, &lease, opened.journal_seq).await;
    let answers = first.answers.as_ref().unwrap();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].block_id, first_id);
    assert_eq!(first.version.journal_seq, opened.journal_seq + 1);
    // The same step opens a second block; the subject's position moves past it.
    // Parking finds the answer already there and keeps the claim in place,
    // naming the position the claim must continue from.
    let SuspendOutcome::WakeInline(after_answer) =
        worker.suspend_run(fixture.claim(&lease)).await.unwrap()
    else {
        panic!("the answer keeps the claim in place");
    };
    assert_eq!(after_answer, first.version);
    // The claim reloads the step as the Runtime's refresh does, then continues.
    let resumed = fixture.resume(&worker, &lease).await;
    assert_eq!(resumed.snapshot.version, after_answer);
    let CommittedToolState::Blocked { block } =
        &resumed.snapshot.open_step.as_ref().unwrap().tools[0].state
    else {
        panic!("expected the approved block checkpoint");
    };
    let BlockStart::Approval { action, .. } = &block.start else {
        unreachable!()
    };
    let mut fields = action.dispatch_fields();
    fields.insert(
        "allow_basis".into(),
        json!({"basis": "approved", "block_id": first_id}),
    );
    fields.insert("call_id".into(), json!("call"));
    let dispatched = fixture
        .append(
            &worker,
            &lease,
            after_answer,
            &[RunCommitRow {
                kind: RunRowKind::ToolDispatched,
                source_key: "dispatch-call".into(),
                content: fields,
            }],
        )
        .await;
    let wait = external(None);
    let wait_id = wait.id(RUN, "call");
    let second_open = fixture
        .append(
            &worker,
            &lease,
            dispatched,
            &[wait.row(&wait_id, "call").unwrap()],
        )
        .await;
    assert!(matches!(
        answerer
            .resolve(
                fixture.target(&wait_id),
                WaitAnswer::Resolved {
                    content: "B".into()
                }
            )
            .await
            .unwrap(),
        BlockResolution::Resolved { wake: false, .. }
    ));
    // Dispatch and the new wait prevent advancing from before the first answer.
    let both = span_with(&worker, &fixture, &lease, opened.journal_seq).await;
    assert!(both.answers.is_none());
    let second = span_with(&worker, &fixture, &lease, second_open.journal_seq).await;
    let answers = second.answers.unwrap();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].block_id, wait_id);
    assert_eq!(second.version.journal_seq, second_open.journal_seq + 1);
}

// @proves S-02 C-02 L-09
#[tokio::test]
async fn subject_span_cannot_be_read_once_a_stop_wrote_the_subjects_non_answer_facts() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, opened, _) = awaiting_approval(&fixture, &worker).await;
    let stopper = fixture.provider().await;
    // The Run is stopped while the block is open: the Store writes the
    // cancelled answer and then tool, step and Run ends, all as this subject,
    // and fences this claim's lease in the same transaction.
    assert!(matches!(
        stopper.stop_agent(fixture.stop()).await.unwrap(),
        StopOutcome::Accepted { .. }
    ));
    assert_eq!(
        stopper
            .lease_status(&fixture.session, AGENT, &lease)
            .await
            .unwrap(),
        LeaseStatus::Lost
    );
    // The claim can no longer read a span: a stop is never mistaken for an
    // answer the view may extend across.
    let refused = worker
        .read_subject_span(PRODUCT.product_id, &fixture.session, AGENT, RUN, &lease, opened.journal_seq)
        .await;
    assert!(
        matches!(refused, Err(StoreError::LeaseDenied)),
        "got {refused:?}"
    );
}

// @proves L-04 S-02
#[tokio::test]
async fn subject_span_refuses_a_lost_lease_and_a_position_the_subject_never_held() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, opened, _) = awaiting_approval(&fixture, &worker).await;
    // No answer yet: the span is empty and the version has not moved.
    let none = span_with(&worker, &fixture, &lease, opened.journal_seq).await;
    assert!(none.answers.unwrap().is_empty());
    assert_eq!(none.version, opened);
    // A claim whose lease is gone reads nothing.
    assert!(
        worker
            .release_lease(&fixture.session, AGENT, &lease)
            .await
            .unwrap()
    );
    let stale = worker
        .read_subject_span(PRODUCT.product_id, &fixture.session, AGENT, RUN, &lease, opened.journal_seq)
        .await;
    assert!(matches!(stale, Err(StoreError::LeaseDenied)));
}

// @proves C-02 R-01 S-02
#[tokio::test]
async fn a_span_matches_the_snapshot_position_and_never_skips_the_subjects_own_rows() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let (lease, opened, approval_id) = awaiting_approval(&fixture, &worker).await;
    let answerer = fixture.provider().await;
    assert!(matches!(
        answerer
            .approve(fixture.target(&approval_id), ApprovalAnswer::Approved)
            .await
            .unwrap(),
        BlockResolution::Resolved { .. }
    ));

    // A span read and a snapshot read of the same position agree: the span ends
    // on the subject's last row and on the snapshot's version alike.
    let first = span_with(&worker, &fixture, &lease, opened.journal_seq).await;
    let snapshot = worker
        .read_run_snapshot(&fixture.session, AGENT, RUN, &lease)
        .await
        .unwrap();
    assert_eq!(first.version, snapshot.version);
    assert_eq!(
        first.answers.as_ref().and_then(|answers| answers.last()).map(|row| row.seq),
        Some(first.version.journal_seq)
    );
    let answers = first
        .answers.as_ref()
        .expect("the answer is the subject's only new row");
    assert_eq!(
        answers
            .iter()
            .map(|row| row.block_id.as_str())
            .collect::<Vec<_>>(),
        [approval_id.as_str()]
    );

    // The claim applies the answer: its position is now the answer's row. A span
    // read from there no longer contains the applied answer.
    let applied = first.version.journal_seq;
    let after_apply = span_with(&worker, &fixture, &lease, applied).await;
    assert!(
        after_apply.answers.unwrap().is_empty(),
        "an applied answer is not reported again"
    );
    assert_eq!(after_apply.version, first.version);

    // The claim goes on: it dispatches the approved action and opens a second
    // block in the same step. Both rows are its own non-answer facts.
    let resumed = fixture.resume(&worker, &lease).await;
    let CommittedToolState::Blocked { block } =
        &resumed.snapshot.open_step.as_ref().unwrap().tools[0].state
    else {
        panic!("expected the approved block checkpoint");
    };
    let BlockStart::Approval { action, .. } = &block.start else {
        unreachable!()
    };
    let mut fields = action.dispatch_fields();
    fields.insert(
        "allow_basis".into(),
        json!({"basis": "approved", "block_id": approval_id}),
    );
    fields.insert("call_id".into(), json!("call"));
    let dispatched = fixture
        .append(
            &worker,
            &lease,
            first.version,
            &[RunCommitRow {
                kind: RunRowKind::ToolDispatched,
                source_key: "dispatch-call".into(),
                content: fields,
            }],
        )
        .await;
    let wait = external(None);
    let wait_id = wait.id(RUN, "call");
    let second_open = fixture
        .append(
            &worker,
            &lease,
            dispatched,
            &[wait.row(&wait_id, "call").unwrap()],
        )
        .await;

    // The second answer lands. From the position the claim last knew (the
    // second block's start row) the span is exactly that answer, and the
    // version still matches a snapshot read of the same moment.
    assert!(matches!(
        answerer
            .resolve(
                fixture.target(&wait_id),
                WaitAnswer::Resolved {
                    content: "B".into()
                }
            )
            .await
            .unwrap(),
        BlockResolution::Resolved { .. }
    ));
    let second = span_with(&worker, &fixture, &lease, second_open.journal_seq).await;
    assert_eq!(
        second.version,
        worker
            .read_run_snapshot(&fixture.session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .version
    );
    let answers = second.answers.unwrap();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].block_id, wait_id);

    // From a stale position that never took the dispatch in, the version
    // matches too, but the span holds the claim's own dispatch and block
    // start: the matching version must not let the view skip over them.
    let stale = span_with(&worker, &fixture, &lease, applied).await;
    assert_eq!(stale.version, second.version);
    assert!(stale.answers.is_none());
}
