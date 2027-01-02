#![cfg(feature = "database-contract-tests")]

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ApprovalAnswer, ApprovalEnd, ApprovalReviewer, ApprovedAction, BlockEnd,
        BlockInvalidArgument, BlockPatrolKind, BlockResolution, BlockRun, BlockStart, BlockTarget,
        BlockingStore, CommittedToolState, CompactionOperation, CompactionScope, CompactionStore,
        CompactionTrigger,
        CreateSessionWithBackground, CreationBackground, ExternalWaitBlock,
        InboxWaitStatus, LeaseStatus, LeaseStore, LeaseToken, MessageAdmission, NewSession,
        OpenedRunKind, PreparedUserMessage,
        ProductSource, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard,
        SessionAdmission, SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget,
        ScheduledAdmissionStore, StopAgent, StopOutcome, StopStore, StoreError, SuspendOutcome, WaitAnswer,
        WaitEnd, WaitResult, WaitStart, WakeStore,
        observe::ObserveStore,
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "block-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "main";
const RUN: &str = "block-run";

struct Fixture {
    session_id: String,
    first: MysqlProvider,
    second: MysqlProvider,
    inspect: MySqlConnection,
    options: MySqlConnectOptions,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let budget = Duration::from_secs(10);
        let first = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, budget).await.unwrap();
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, budget).await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        for product in [PRODUCT.product_id, "other"] {
            query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, ?, 'test', 'test')")
                .bind(product).bind(product).execute(&mut inspect).await.unwrap();
        }
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session_id) = first.create_session_current(
            NewSession { product: PRODUCT, request_id: "create-block", main_agent_id: MAIN, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("expected a fresh session") };
        let fixture = Self { session_id, first, second, inspect, options };
        fixture.send("initial", "original").await;
        fixture
    }

    /// Queue one input through the current entry. The public entry addresses
    /// the session: the main agent is located inside the write transaction.
    async fn send(&self, request_id: &str, workspace: &str) {
        let config = fixture_config(workspace);
        let (located, scheduled) = self
            .second
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session_id,
                agent_id: "",
                request_id,
                body: request_id,
                title: None,
                config: &config,
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(located, MAIN, "the main agent is located inside the write");
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the input {request_id:?} is a new delivery, got {:?}",
            scheduled.admission
        );
    }

    async fn lease(&self, provider: &MysqlProvider) -> LeaseToken {
        provider.acquire_lease(&self.session_id, MAIN, "fixture-worker")
            .await.unwrap().unwrap().token
    }

    async fn start(&self, calls: &[&str]) -> (LeaseToken, RunVersion) {
        self.start_with_content(calls, "").await
    }

    async fn start_with_content(&self, calls: &[&str], text: &str) -> (LeaseToken, RunVersion) {
        let lease = self.lease(&self.first).await;
        let run = self.first.open_run(&self.session_id, MAIN, RUN, &lease).await.unwrap().unwrap();
        assert_eq!(run.kind, OpenedRunKind::Started);
        let proposals: Vec<_> = calls.iter().map(|id| json!({
            "id": id, "name": "Read", "arguments": {"path": "original"},
        })).collect();
        let version = self.append(&lease, run.snapshot.version, &[
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": text, "tool_calls": proposals},
            })),
        ]).await;
        (lease, version)
    }

    fn batch<'a>(&'a self, lease: &'a LeaseToken, expected: RunVersion, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
        RunCommit { product_id: PRODUCT.product_id, session_id: &self.session_id, agent_id: MAIN, run_id: RUN, lease, expected, rows }
    }

    async fn append(&self, lease: &LeaseToken, expected: RunVersion, rows: &[RunCommitRow]) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self.first.commit_run(self.batch(lease, expected, rows))
            .await.unwrap() else { panic!("expected a new journal batch") };
        version
    }

    fn claim<'a>(&'a self, lease: &'a LeaseToken) -> BlockRun<'a> {
        BlockRun { session_id: &self.session_id, agent_id: MAIN, run_id: RUN, lease }
    }

    fn target<'a>(&'a self, block_id: &'a str) -> BlockTarget<'a> {
        BlockTarget { product: PRODUCT, session_id: &self.session_id, agent_id: MAIN, block_id }
    }

    fn stop(&self) -> StopAgent<'_> {
        StopAgent { product: PRODUCT, session_id: &self.session_id, agent_id: MAIN, holder: "fixture-stop" }
    }

    async fn journal_after(&mut self, seq: u64) -> Vec<(String, Value)> {
        query_as::<_, (String, String)>(
            "SELECT type COLLATE utf8mb4_0900_ai_ci, content FROM journal
             WHERE session_id = ? AND agent_id = ? AND seq > ? ORDER BY seq",
        ).bind(&self.session_id).bind(MAIN).bind(i64::try_from(seq).unwrap())
            .fetch_all(&mut self.inspect).await.unwrap().into_iter()
            .map(|(kind, raw)| (kind, serde_json::from_str(&raw).unwrap())).collect()
    }
}

async fn with_mysql<F, Fut>(test: F)
where
    F: FnOnce(Fixture) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL test connection required").parse().expect("invalid MySQL test DSN");
    let options = options.disable_statement_logging();
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))").fetch_one(&mut setup).await.unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_block_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut setup).await.unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move { test(Fixture::new(options).await).await }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut setup).await.unwrap();
    result.unwrap();
}

/// The fixture's configuration: a complete next-generation declaration — the
/// policy names the one catalogue entry, and `agent.context` declares the
/// window — with the caller's own top-level key `workspace`. A session's first
/// product input is the one that declares its configuration.
fn fixture_config(workspace: &str) -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
            "context": {"window": 100, "trigger_ratio": 0.8},
        },
        "permission": {"preset": "readonly"},
        "workspace": workspace,
    })
    .as_object()
    .unwrap()
    .clone()
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: content.as_object().unwrap().clone() }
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
        reason: Map::new(), reviewer, deadline,
    }
}

fn external() -> BlockStart {
    BlockStart::Wait(WaitStart::External {
        block: ExternalWaitBlock { kind: "question".into(), payload: Map::new(), timeout_result: None },
        deadline: None,
    })
}

fn dispatch(call: &str) -> RunCommitRow {
    row(RunRowKind::ToolDispatched, &format!("dispatch-{call}"), json!({
        "call_id": call, "arguments": {"path": "original"}, "allow_basis": {},
    }))
}

// @proves A-01 A-03 D-04 D-05 W-04
#[tokio::test]
async fn approved_action_and_external_wait_resume_from_the_same_open_step() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["call"]).await;
        let start = approval(ApprovalReviewer::User, fixture.first.block_clock().await.unwrap() + 60.0);
        let id = start.id(RUN, "call");
        let mut wrong = start.row(&id, "call").unwrap();
        wrong.content.get_mut("action").unwrap()["name"] = json!("read");
        assert!(matches!(fixture.first.commit_run(fixture.batch(&lease, model, &[wrong])).await,
            Err(StoreError::RequestConflict)));
        let started = fixture.append(&lease, model, &[start.row(&id, "call").unwrap()]).await;
        let forged = row(RunRowKind::ApprovalEnded, &id, json!({
            "block_id": id, "call_id": "call", "outcome": "approved",
        }));
        for row in [forged, dispatch("call")] {
            assert!(matches!(fixture.first.commit_run(fixture.batch(&lease, started, &[row])).await,
                Err(StoreError::RequestConflict)));
        }
        assert_eq!(fixture.first.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
        assert_eq!(fixture.second.lease_status(&fixture.session_id, MAIN, &lease).await.unwrap(), LeaseStatus::Lost);
        fixture.send("during-approval", "newer").await;
        assert!(fixture.second.wake_target(&fixture.session_id, MAIN).await.unwrap().is_none());
        assert!(fixture.second.runnable_page(8, None).await.unwrap().targets.is_empty());
        assert!(fixture.second.runnable_agents(8).await.unwrap().is_empty());
        let parked = fixture.second.agents(PRODUCT, &fixture.session_id).await.unwrap();
        assert!(parked[0].summary.suspended);
        let stale = fixture.lease(&fixture.second).await;
        assert!(fixture.second.open_run(&fixture.session_id, MAIN, "another-run", &stale).await.unwrap().is_none());
        let BlockResolution::Resolved { version: answer, wake: true } = fixture.second.approve(fixture.target(&id), ApprovalAnswer::Approved).await.unwrap()
        else { panic!("expected a parked Run to become runnable") };
        assert_eq!(fixture.second.approve(fixture.target(&id), ApprovalAnswer::Rejected { reason: None }).await.unwrap(), BlockResolution::AlreadyResolved);
        let token = fixture.lease(&fixture.second).await;
        let resumed = fixture.second.open_run(&fixture.session_id, MAIN, "unused", &token).await.unwrap().unwrap();
        assert_eq!((resumed.kind, resumed.run_id.as_str(), resumed.snapshot.version), (OpenedRunKind::Resumed, RUN, answer));
        assert_eq!(resumed.snapshot.config["workspace"], "original");
        let CommittedToolState::Blocked { block } = &resumed.snapshot.open_step.as_ref().unwrap().tools[0].state
        else { panic!("expected the approval checkpoint") };
        assert_eq!(block.start, start);
        assert!(matches!(block.end, Some(BlockEnd::Approval(ApprovalEnd::Approved { .. }))));
        assert!(matches!(fixture.second.commit_run(fixture.batch(&token, answer, &[dispatch("call")])).await,
            Err(StoreError::RequestConflict)));
        let BlockStart::Approval { action, .. } = &block.start else { unreachable!() };
        let mut fields = action.dispatch_fields();
        fields.insert("allow_basis".into(), json!({"basis": "approved", "block_id": id}));
        fields.insert("call_id".into(), json!("call"));
        let wait = external();
        let wait_id = wait.id(RUN, "call");
        let waited = fixture.append(&token, answer, &[
            row(RunRowKind::ToolDispatched, "dispatch", Value::Object(fields)),
            wait.row(&wait_id, "call").unwrap(),
        ]).await;
        assert_eq!(fixture.first.suspend_run(fixture.claim(&token)).await.unwrap(), SuspendOutcome::Parked);
        let content = "用户选了 B".to_owned();
        let target = SessionBlockTarget { config_update: None, product: PRODUCT, session_id: &fixture.session_id, block_id: &wait_id };
        let SessionBlockResolution::Recorded { agent_id, version, wake: true } = fixture.second.respond_to_session_block(
            target, SessionBlockAnswer::ToolResult(WaitAnswer::Resolved { content: content.clone() }),
        ).await.unwrap()
        else { panic!("expected external resolution to wake the Run") };
        assert_eq!(agent_id, MAIN);
        assert!(matches!(fixture.first.respond_to_session_block(
            target, SessionBlockAnswer::ToolResult(WaitAnswer::Cancelled),
        ).await.unwrap(), SessionBlockResolution::NotFound));
        assert_eq!(version.journal_seq, waited.journal_seq + 1);
        let token = fixture.lease(&fixture.first).await;
        let restored = fixture.first.read_run_snapshot(&fixture.session_id, MAIN, RUN, &token).await.unwrap();
        let CommittedToolState::Blocked { block } = &restored.open_step.as_ref().unwrap().tools[0].state
        else { panic!("expected the wait checkpoint") };
        assert_eq!(block.end, Some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::External { content }))));
        assert_eq!(fixture.journal_after(model.journal_seq).await.into_iter().map(|(kind, _)| kind).collect::<Vec<_>>(),
            ["approval.started", "approval.ended", "tool.dispatched", "wait.started", "wait.ended"]);
    }).await;
}

// @proves A-03 D-05 SK-09 W-04
#[tokio::test]
async fn rejection_and_exact_retry_have_one_durable_winner() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["call"]).await;
        let start = approval(ApprovalReviewer::User, fixture.first.block_clock().await.unwrap() + 60.0);
        let started = fixture.append(&lease, model, &[start.row("b-deny", "call").unwrap()]).await;
        let target = fixture.target("b-deny");
        assert!(matches!(fixture.first.approve(BlockTarget { product: ProductSource { product_id: "other", ..PRODUCT }, ..target }, ApprovalAnswer::Approved).await, Err(StoreError::Forbidden)));
        assert!(matches!(fixture.first.approve(BlockTarget { product: ProductSource { expires_at: 0.0, ..PRODUCT }, ..target }, ApprovalAnswer::Approved).await, Err(StoreError::UnverifiedProduct)));
        let answer = ApprovalAnswer::Rejected { reason: Some("拒绝".into()) };
        let (first, second) = tokio::join!(fixture.first.approve(target, answer.clone()), fixture.second.approve(target, answer));
        let version = match (first.unwrap(), second.unwrap()) {
            (BlockResolution::Resolved { version, wake: false }, BlockResolution::AlreadyResolved)
            | (BlockResolution::AlreadyResolved, BlockResolution::Resolved { version, wake: false }) => version,
            values => panic!("expected one durable rejection: {values:?}"),
        };
        assert_eq!(fixture.first.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::WakeInline(version));
        assert!(matches!(fixture.first.commit_run(fixture.batch(&lease, version, &[dispatch("call")])).await, Err(StoreError::RequestConflict)));
        let rows = fixture.journal_after(started.journal_seq).await;
        assert_eq!(rows, [("approval.ended".into(), json!({"block_id": "b-deny", "call_id": "call", "outcome": "rejected", "reason": "拒绝"}))]);
    }).await;
}

// @proves A-06 A-07
#[tokio::test]
async fn inbox_wait_prefers_received_input_and_limits_producers_to_registered_direct_children() {
    with_mysql(async |mut fixture| {
        let (lease, version) = fixture.start(&["wait-call"]).await;
        let session = fixture.session_id.clone();
        let scope = BlockRun { session_id: &session, agent_id: MAIN, run_id: RUN, lease: &lease };
        let reader = fixture.second.clone();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource);

        // A real persisted registration is sufficient, without a child or delivery.
        query("INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id, note, registered_at, product_id)
               VALUES (?, ?, 'process', 'call', 'device', 'fixture', 1, ?)")
            .bind(&session).bind(MAIN).bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable);
        assert_eq!(query("DELETE FROM background_process WHERE session_id = ? AND agent_id = ? AND process_id = 'process'")
            .bind(&session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap().rows_affected(), 1);
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource);

        // Seed the child directory and mailbox records in this isolated schema.
        for (agent, parent, creation, status) in [
            ("child", MAIN, "created", "idle"),
            ("unregistered", MAIN, "dispatched", "running"),
            ("grandchild", "child", "created", "running"),
        ] {
            query(
                "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                     creation_state, status, folded_through, rev, agent_rev, inbox_rev)
                 VALUES (?, ?, ?, ?, ?, ?, 1, 1, 1, 0)",
            )
            .bind(&session).bind(agent).bind(PRODUCT.product_id).bind(parent)
            .bind(creation).bind(status).execute(&mut fixture.inspect).await.unwrap();
        }
        for (agent, kind) in [(MAIN, "system_notice"), ("child", "user_message")] {
            query(
                "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                     config, request_id, source_principal, product_id)
                 VALUES (?, ?, 'fixture', ?, 'test', 'test', 0, '{}', 'fixture', '{}', ?)",
            )
            .bind(&session).bind(agent).bind(kind).bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();
        }
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource);
        query("UPDATE inbox SET wake = 1 WHERE session_id = ? AND agent_id = 'child'")
            .bind(&session).execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable);
        query("DELETE FROM inbox WHERE session_id = ? AND agent_id = 'child'")
            .bind(&session).execute(&mut fixture.inspect).await.unwrap();
        query("UPDATE view_agent SET status = 'running' WHERE session_id = ? AND agent_id = 'child'")
            .bind(&session).execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable);

        fixture.send("parent-ready", "original").await;
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Ready);
        let ready: i64 = query_scalar(
            "SELECT COUNT(*) FROM inbox WHERE session_id = ? AND agent_id = ? AND kind = 'user_message'",
        )
        .bind(&session).bind(MAIN).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(ready, 1);
        assert!(fixture.journal_after(version.journal_seq).await.is_empty());
    }).await;
}

// @proves A-06 A-07 L-05
// A-07③ + D-07, the MySQL twin of `idle_child_with_a_waking_machine_delivery_is_a_waitable_source`
// in `tests/blocking.rs`: an idle child counts as a waitable source exactly when
// its inbox holds a wakeable task, and "wakeable" is the same `idle_wake_input`
// predicate the idle wake uses — the wake flag, and a machine delivery only
// when the child's last run completed.
// @proves A-07 D-07
#[tokio::test]
async fn idle_child_with_a_waking_machine_delivery_is_a_waitable_source() {
    with_mysql(async |mut fixture| {
        let (lease, _) = fixture.start(&["wait-call"]).await;
        let session = fixture.session_id.clone();
        let scope = BlockRun { session_id: &session, agent_id: MAIN, run_id: RUN, lease: &lease };
        let reader = fixture.second.clone();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource);

        async fn insert(fixture: &mut Fixture, session: &str, key: &str, kind: &str, wake: i64) {
            query(
                "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                     config, request_id, source_principal, origin)
                 VALUES (?, ?, 'child', ?, ?, 'fixture', 'fixture', ?, '{}', ?, '{}', '{\"agent_id\":\"main\"}')",
            )
            .bind(PRODUCT.product_id).bind(session).bind(key).bind(kind).bind(wake).bind(key)
            .execute(&mut fixture.inspect).await.unwrap();
        }
        query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, creation_state,
                 status, folded_through, rev, agent_rev, inbox_rev, last_outcome)
             VALUES (?, ?, 'child', ?, 'created', 'idle', 1, 1, 1, 0, 'completed')",
        )
        .bind(PRODUCT.product_id).bind(&session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
        for (key, kind) in [("child-result", "subagent_result"), ("child-message", "subagent_message")] {
            insert(&mut fixture, &session, key, kind, 0).await;
            assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource, "{key} without the wake flag");
            query("UPDATE inbox SET wake = 1 WHERE session_id = ? AND agent_id = 'child' AND source_key = ?")
                .bind(&session).bind(key).execute(&mut fixture.inspect).await.unwrap();
            assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable, "{key} with the wake flag");
            query("DELETE FROM inbox WHERE session_id = ? AND agent_id = 'child' AND source_key = ?")
                .bind(&session).bind(key).execute(&mut fixture.inspect).await.unwrap();
            assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource, "{key} removed");
        }
        // D-07: after an abnormal end only a user message wakes.
        query("UPDATE view_agent SET last_outcome = 'failed' WHERE session_id = ? AND agent_id = 'child'")
            .bind(&session).execute(&mut fixture.inspect).await.unwrap();
        insert(&mut fixture, &session, "child-result", "subagent_result", 1).await;
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource,
            "a machine delivery does not wake a child whose last run failed");
        insert(&mut fixture, &session, "child-user", "user_message", 1).await;
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable,
            "a user message wakes whatever the last outcome");
    }).await;
}

#[tokio::test]
async fn inbox_wait_requires_the_exact_run_and_a_live_step_claim() {
    with_mysql(async |mut fixture| {
        let lease = fixture.lease(&fixture.first).await;
        let session = fixture.session_id.clone();
        let reader = fixture.second.clone();
        let scope = BlockRun { session_id: &session, agent_id: MAIN, run_id: RUN, lease: &lease };
        // The run is not the current one yet, so the claim is refused (A-06).
        assert!(matches!(reader.inbox_wait_status(scope).await, Err(StoreError::RequestConflict)));
        let opened = fixture.first.open_run(&session, MAIN, RUN, &lease).await.unwrap().unwrap();
        fixture.send("parent-ready", "original").await;
        // C-05: model.call rides with the wait, so this read does not require a
        // durable open model step. A different run and a dead lease still fail.
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Ready);
        fixture.append(&lease, opened.snapshot.version, &[
            row(RunRowKind::StepStarted, "preflight-step", json!({})),
            row(RunRowKind::ModelCall, "preflight-model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": []},
            })),
        ]).await;
        assert!(matches!(reader.inbox_wait_status(BlockRun { run_id: "other-run", ..scope }).await,
            Err(StoreError::RequestConflict)));
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Ready);
        query("UPDATE lease SET expires_at = 1 WHERE session_id = ? AND agent_id = ?")
            .bind(&session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(reader.inbox_wait_status(scope).await, Err(StoreError::LeaseDenied)));
        let replacement = fixture.lease(&reader).await;
        assert!(matches!(reader.inbox_wait_status(scope).await, Err(StoreError::LeaseDenied)));
        assert_eq!(reader.inbox_wait_status(BlockRun { lease: &replacement, ..scope }).await.unwrap(),
            InboxWaitStatus::Ready);
    }).await;
}

#[tokio::test]
async fn comparison_clock_expires_a_block_and_keeps_the_end_fact_on_the_database_clock() {
    with_mysql(async |mut fixture| {
        let (lease, version) = fixture.start(&["clock-approval"]).await;
        let deadline = fixture.first.block_clock().await.unwrap() + 120.0;
        let start = approval(ApprovalReviewer::User, deadline)
            .row("clock-block", "clock-approval").unwrap();
        fixture.append(&lease, version, &[start]).await;
        assert!(fixture.second.patrol_blocks(BlockPatrolKind::Deadline, 1, None)
            .await.unwrap().changes.is_empty());

        let shifted = MysqlProvider::connect_with_test_clock_offset(
            fixture.options, NonZeroU32::MIN, Duration::from_secs(10), 180.0,
        ).await.unwrap();
        let page = shifted.patrol_blocks(BlockPatrolKind::Deadline, 1, None).await.unwrap();
        assert_eq!(page.changes.len(), 1);
        let ended: f64 = query_scalar(
            "SELECT occurred_at FROM journal WHERE session_id = ? AND type = 'approval.ended'",
        ).bind(&fixture.session_id).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(ended < deadline);
    }).await;
}

// @proves A-03 D-05 D-06 W-06
#[tokio::test]
async fn patrol_resolves_only_database_clock_deadlines_and_eligible_inbox_waits() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["ai", "mail", "tool"]).await;
        let now = fixture.first.block_clock().await.unwrap();
        let started = fixture.append(&lease, model, &[
            approval(ApprovalReviewer::Ai, 1.0).row("b-ai", "ai").unwrap(),
            dispatch("mail"), BlockStart::Wait(WaitStart::Inbox { deadline: now + 60.0 }).row("b-mail", "mail").unwrap(),
            dispatch("tool"), external().row("b-tool", "tool").unwrap(),
        ]).await;
        assert_eq!(fixture.first.approve(fixture.target("b-ai"), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::AiApproval));
        assert_eq!(fixture.first.resolve(fixture.target("b-mail"), WaitAnswer::Cancelled).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::NotToolWait));
        let empty = fixture.second.patrol_blocks(BlockPatrolKind::Inbox, 1, None).await.unwrap();
        assert!(empty.changes.is_empty());
        assert!(empty.next.is_some());
        let after = fixture.second.patrol_blocks(BlockPatrolKind::Inbox, 1, empty.next.as_ref()).await.unwrap();
        assert!(after.changes.is_empty() && after.next.is_none());
        let timed = fixture.second.patrol_blocks(BlockPatrolKind::Deadline, 1, None).await.unwrap();
        assert_eq!(timed.changes.len(), 1);
        assert!(!timed.changes[0].wake);
        let after = fixture.second.patrol_blocks(BlockPatrolKind::Deadline, 1, timed.next.as_ref()).await.unwrap();
        assert!(after.changes.is_empty() && after.next.is_none());
        fixture.send("while-waiting", "later").await;
        let inbox = fixture.second.patrol_blocks(BlockPatrolKind::Inbox, 1, None).await.unwrap();
        assert_eq!(inbox.changes.len(), 1);
        assert!(!inbox.changes[0].wake);
        assert!(matches!(fixture.second.resolve(fixture.target("b-tool"), WaitAnswer::TimedOut).await.unwrap(), BlockResolution::Resolved { wake: false, .. }));
        let rows = fixture.journal_after(started.journal_seq).await;
        assert_eq!(rows.iter().map(|(_, content)| &content["outcome"]).collect::<Vec<_>>(), [&json!("timed_out"), &json!("resolved"), &json!("timed_out")]);
        assert_eq!(rows[1].1["result"], json!({"awaiting": "inbox"}));
        let count: i64 = query_scalar("SELECT COUNT(*) FROM inbox WHERE session_id = ?")
            .bind(&fixture.session_id).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(count, 1);
    }).await;
}

// @proves A-03 A-06 D-05 W-04 W-06
#[tokio::test]
async fn point_observers_resolve_one_current_wait_and_leave_due_wait_for_expiry() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["due", "ready"]).await;
        let deadline = fixture.first.block_clock().await.unwrap() + 600.0;
        let started = fixture.append(&lease, model, &[
            dispatch("due"), BlockStart::Wait(WaitStart::Inbox { deadline: 1.0 }).row("b-due", "due").unwrap(),
            dispatch("ready"), BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-ready", "ready").unwrap(),
        ]).await;
        assert_eq!(fixture.first.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
        let session = fixture.session_id.clone();
        assert!(fixture.second.resolve_inbox_wait(PRODUCT.product_id, &session, MAIN).await.unwrap().is_none());
        fixture.send("ready-while-parked", "later").await;
        let (left, right) = tokio::join!(
            fixture.first.resolve_inbox_wait(PRODUCT.product_id, &session, MAIN),
            fixture.second.resolve_inbox_wait(PRODUCT.product_id, &session, MAIN),
        );
        let change = match (left.unwrap(), right.unwrap()) {
            (Some(change), None) | (None, Some(change)) => change,
            other => panic!("one observer must resolve the original wait: {other:?}"),
        };
        assert!(!change.wake);
        assert_eq!(change.version.journal_seq, started.journal_seq + 1);
        let timed = fixture.second.patrol_blocks(BlockPatrolKind::Deadline, 32, None).await.unwrap();
        assert!(timed.changes[0].wake);
        let ends = fixture.journal_after(started.journal_seq).await;
        assert_eq!(ends.len(), 2);
        assert_eq!(ends[0].1["result"], json!({"awaiting":"inbox"}));
        assert_eq!(ends[1].1["outcome"], "timed_out");
        let pending: i64 = query_scalar("SELECT COUNT(*) FROM inbox WHERE session_id = ?")
            .bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(pending, 1);
    }).await;
}

// @proves P-02 P-04 W-06 D-05
#[tokio::test]
async fn inbox_patrol_keeps_committed_changes_and_advances_past_a_failed_candidate() {
    with_mysql(async |mut f| {
        let deadline = f.first.block_clock().await.unwrap() + 600.0;
        let wait = BlockStart::Wait(WaitStart::Inbox { deadline });
        let mut runs = Vec::new();
        for index in 0..4 {
            if index != 0 {
                let request_id = format!("page-failure-{index}");
                let SessionAdmission::Created(session) = f.first.create_session_current(
                    NewSession { product: PRODUCT, request_id: &request_id, main_agent_id: MAIN, metadata: None },
                    CreationBackground::default(),
                ).await.unwrap() else { panic!("expected a new session") };
                f.session_id = session;
                f.send("initial", "original").await;
            }
            let (lease, model) = f.start(&["mail"]).await;
            let started = f.append(&lease, model, &[
                dispatch("mail"), wait.row("b-page", "mail").unwrap(),
            ]).await;
            assert_eq!(f.first.suspend_run(f.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
            f.send("ready", "later").await;
            runs.push((f.session_id.clone(), started.journal_seq));
        }
        runs.sort_unstable();
        f.inspect.execute(raw_sql(
            "CREATE TABLE fixture_failed_candidate (session_id VARCHAR(190) PRIMARY KEY)
               DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
             CREATE TRIGGER fixture_failed_resolution BEFORE INSERT ON journal FOR EACH ROW
             BEGIN IF NEW.type = 'wait.ended' AND EXISTS (
                 SELECT 1 FROM fixture_failed_candidate WHERE session_id = NEW.session_id
             ) THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture resolution rejected';
             END IF; END",
        )).await.unwrap();
        query("INSERT INTO fixture_failed_candidate (session_id) VALUES (?)")
            .bind(&runs[1].0).execute(&mut f.inspect).await.unwrap();

        let page = f.second.patrol_blocks(BlockPatrolKind::Inbox, 3, None).await;
        f.session_id = runs[0].0.clone();
        let ends = f.journal_after(runs[0].1).await;
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].0, "wait.ended");
        let page = page.expect("a later candidate failure must preserve earlier receipts");
        assert_eq!(page.changes.iter().map(|change| change.session_id.as_str()).collect::<Vec<_>>(),
            [runs[0].0.as_str(), runs[2].0.as_str()]);
        assert!(page.changes.iter().all(|change| change.wake));
        let cursor = page.next.unwrap();
        assert_eq!(cursor.session_id, runs[2].0);
        f.session_id = runs[1].0.clone();
        assert!(f.journal_after(runs[1].1).await.is_empty());
        let tail = f.second.patrol_blocks(BlockPatrolKind::Inbox, 3, Some(&cursor)).await.unwrap();
        assert!(tail.next.is_none());
        assert_eq!(tail.changes.len(), 1);
        assert_eq!(tail.changes[0].session_id, runs[3].0);
        query("DELETE FROM fixture_failed_candidate").execute(&mut f.inspect).await.unwrap();
        let wrapped = f.second.patrol_blocks(BlockPatrolKind::Inbox, 3, tail.next.as_ref()).await.unwrap();
        assert_eq!(wrapped.changes.len(), 1);
        assert_eq!(wrapped.changes[0].session_id, runs[1].0);
        assert!(wrapped.changes[0].wake);
    }).await;
}

// @proves A-05 D-05 S-05
#[tokio::test]
async fn stop_cancels_pending_blocks_before_tools_and_fences_the_previous_lease() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["approval", "wait", "never", "answered"]).await;
        let ask = approval(ApprovalReviewer::User, fixture.first.block_clock().await.unwrap() + 60.0);
        let started = fixture.append(&lease, model, &[
            ask.row("b-approval", "approval").unwrap(),
            dispatch("wait"), external().row("b-wait", "wait").unwrap(),
            ask.row("b-answered", "answered").unwrap(),
        ]).await;
        let BlockResolution::Resolved { version: answered, wake: false } = fixture.second.approve(fixture.target("b-answered"), ApprovalAnswer::Approved).await.unwrap()
        else { panic!("expected an answered call before Stop") };
        assert_eq!(answered.journal_seq, started.journal_seq + 1);
        assert_eq!(fixture.first.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
        let StopOutcome::Accepted { run_id, version, wake: false, result_delivery_queued: false, .. } = fixture.second.stop_agent(fixture.stop()).await.unwrap()
        else { panic!("expected the parked Run to stop") };
        assert_eq!(run_id, RUN);
        let rows = fixture.journal_after(answered.journal_seq).await;
        assert_eq!(rows.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(),
            ["approval.ended", "wait.ended", "tool.ended", "tool.ended", "tool.ended", "tool.ended", "step.ended", "run.ended"]);
        assert_eq!(rows[0].1["outcome"], "cancelled");
        assert_eq!(rows[1].1["outcome"], "cancelled");
        assert_eq!(rows[2].1["outcome"], "denied");
        assert_eq!(rows[2].1["stopped_by"], "user");
        assert_eq!(rows[3].1["interruption"], "unknown");
        assert_eq!(rows[4].1["interruption"], "not_started");
        assert_eq!(rows[5].1["interruption"], "not_started");
        fixture.inspect.execute("RENAME TABLE journal TO unavailable_journal").await.unwrap();
        let repeated_approval = fixture.first.approve(fixture.target("b-approval"), ApprovalAnswer::Approved).await;
        let repeated_wait = fixture.first.resolve(fixture.target("b-wait"), WaitAnswer::Cancelled).await;
        fixture.inspect.execute("RENAME TABLE unavailable_journal TO journal").await.unwrap();
        assert_eq!(repeated_approval.unwrap(), BlockResolution::AlreadyResolved);
        assert_eq!(repeated_wait.unwrap(), BlockResolution::AlreadyResolved);
        assert_eq!(fixture.second.stop_agent(fixture.stop()).await.unwrap(), StopOutcome::Idle);
        assert!(matches!(fixture.first.commit_run(fixture.batch(&lease, version, &[dispatch("answered")])).await, Err(StoreError::LeaseDenied)));
        assert!(fixture.journal_after(version.journal_seq).await.is_empty());
    }).await;
}

// @proves CP-09 S-05
#[tokio::test]
async fn stop_interrupts_registered_compaction_and_rolls_it_back_with_terminal_failure() {
    with_mysql(async |mut fixture| {
        let session = fixture.session_id.clone();
        let lease = fixture.lease(&fixture.first).await;
        let opened = fixture.first.open_run(&session, MAIN, RUN, &lease).await.unwrap().unwrap();
        let version = opened.snapshot.version;
        let scope = CompactionScope {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: MAIN, run_id: RUN, lease: &lease, expected: version, step: 0,
        };
        let operation = CompactionOperation {
            operation_id: opened.snapshot.compaction.operation_id(RUN, 0).unwrap(),
            trigger: CompactionTrigger::Predictive,
            intent_through: None,
            hook_notes: Vec::new(),
            hook_applied: Vec::new(),
        };
        fixture.first.begin_compaction(scope, &operation, RunWriteGuard::unrestricted()).await.unwrap();
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER fail_terminal BEFORE INSERT ON journal FOR EACH ROW
             BEGIN IF NEW.type = 'run.ended' THEN
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture terminal rejection';
             END IF; END",
        )).await.unwrap();
        assert!(matches!(fixture.second.stop_agent(fixture.stop()).await, Err(StoreError::Backend(_))));
        assert!(fixture.journal_after(version.journal_seq).await.is_empty());
        assert!(fixture.first.confirm_compaction_started(scope, &operation).await.unwrap());
        assert!(matches!(fixture.first.lease_status(&session, MAIN, &lease).await.unwrap(), LeaseStatus::Held { .. }));
        fixture.inspect.execute(raw_sql("DROP TRIGGER fail_terminal")).await.unwrap();

        let StopOutcome::Accepted { run_id, version: closed, wake: false, result_delivery_queued: false, .. } = fixture.second.stop_agent(fixture.stop()).await.unwrap()
        else { panic!("expected the original Run to close") };
        assert_eq!(run_id, RUN);
        assert_eq!(closed, RunVersion { revision: version.revision + 1, journal_seq: version.journal_seq + 2 });
        let rows = fixture.journal_after(version.journal_seq).await;
        assert_eq!(rows.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), ["context.compaction", "run.ended"]);
        assert_eq!(rows[0].1["operation_id"], operation.operation_id);
        assert_eq!(rows[0].1["outcome"], "interrupted");
        assert_eq!(rows[1].1["outcome"], "interrupted");
        assert_eq!(fixture.first.lease_status(&session, MAIN, &lease).await.unwrap(), LeaseStatus::Lost);
        assert!(matches!(fixture.first.confirm_compaction_started(scope, &operation).await, Err(StoreError::LeaseDenied)));
    }).await;
}

// @proves D-05 S-05
#[tokio::test]
async fn concurrent_stop_and_approval_commit_one_end() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["call"]).await;
        let ask = approval(ApprovalReviewer::User, fixture.first.block_clock().await.unwrap() + 60.0);
        let started = fixture.append(&lease, model, &[ask.row("b-race", "call").unwrap()]).await;
        assert_eq!(fixture.first.suspend_run(fixture.claim(&lease)).await.unwrap(), SuspendOutcome::Parked);
        let (answer, stopped) = tokio::join!(
            fixture.first.approve(fixture.target("b-race"), ApprovalAnswer::Approved),
            fixture.second.stop_agent(fixture.stop()),
        );
        assert!(matches!(stopped.unwrap(), StopOutcome::Accepted { .. }));
        let rows = fixture.journal_after(started.journal_seq).await;
        assert_eq!(rows.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(),
            ["approval.ended", "tool.ended", "step.ended", "run.ended"]);
        match answer.unwrap() {
            BlockResolution::Resolved { wake: true, .. } => {
                assert_eq!(rows[0].1["outcome"], "approved");
                assert_eq!(rows[1].1["interruption"], "not_started");
            }
            BlockResolution::AlreadyResolved => {
                assert_eq!(rows[0].1["outcome"], "cancelled");
                assert_eq!(rows[1].1["outcome"], "denied");
            }
            other => panic!("unexpected settlement: {other:?}"),
        }
    }).await;
}

// DV-18. A long-running Bash probes the inbox through `inbox_wait_status` and
// yields the foreground only on `Ready`. The probe runs while a tool is
// dispatched, so that exact step state must be readable, and `Ready` must
// depend on received input alone, never on live producers.
// @proves DV-18
#[tokio::test]
async fn inbox_wait_status_is_ready_exactly_for_yieldable_input_while_a_tool_runs() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["bash"]).await;
        let dispatched = fixture.append(&lease, model, &[dispatch("bash")]).await;
        let session = fixture.session_id.clone();
        let reader = fixture.second.clone();
        let scope = BlockRun { session_id: &session, agent_id: MAIN, run_id: RUN, lease: &lease };
        let open: Option<i64> = query_scalar("SELECT open_model_seq FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&session).bind(MAIN).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(open.is_some(), "a dispatched tool must not close the open model pointer");
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource);

        // A live producer without a message must not make the foreground yield.
        query("INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
                stable_device_id, runtime_instance_id, workspace_id, note, registered_at, product_id)
             VALUES (?, ?, 'p-live', 'bash-call', 'resolved', 'stable', 'runtime', 'current', 'still running', 1, ?)")
            .bind(&session).bind(MAIN).bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable);

        let insert_input = async |inspect: &mut MySqlConnection, key: &str, kind: &str,
                                  wake: i8, origin: Option<&str>| {
            query("INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                    config, request_id, source_principal, origin, product_id)
                 VALUES (?, ?, ?, ?, 'fixture', 'fixture', ?, '{}', ?, '{}', ?, ?)")
                .bind(&session).bind(MAIN).bind(key).bind(kind).bind(wake).bind(key).bind(origin).bind(PRODUCT.product_id)
                .execute(inspect).await.unwrap();
        };
        let remove_input = async |inspect: &mut MySqlConnection, key: &str| {
            query("DELETE FROM inbox WHERE session_id = ? AND agent_id = ? AND source_key = ?")
                .bind(&session).bind(MAIN).bind(key).execute(inspect).await.unwrap();
        };

        // runtime_ended is a wake=0 row like any other: it releases nothing.
        let quiet = r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"lost","reason":"runtime_ended","stable_device_id":"stable","runtime_instance_id":"runtime"}"#;
        insert_input(&mut fixture.inspect, "quiet", "background_process", 0, Some(quiet)).await;
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable);
        assert!(!reader.has_inbox_yield_input(scope).await.unwrap(), "runtime_ended must not yield");

        assert!(!reader.has_inbox_yield_input(scope).await.unwrap());
        insert_input(&mut fixture.inspect, "hook-notice", "system_notice", 0, None).await;
        for (owner, eligible) in [("other-run", false), (RUN, true)] {
            query("UPDATE inbox SET hook_run_id = ? WHERE session_id = ? AND agent_id = ? AND source_key = 'hook-notice'")
                .bind(owner).bind(&session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
            assert_eq!(reader.has_inbox_yield_input(scope).await.unwrap(), eligible);
            assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable);
        }
        remove_input(&mut fixture.inspect, "hook-notice").await;

        // A-06 / DV-18: only a row carrying the wake flag releases the wait and
        // yields. A row without it does neither, whatever its kind, and stays for
        // intake at a normal step boundary. runtime_ended is one such row, not a
        // special case.
        for (key, kind, wake, origin, releases) in [
            ("plain-notice", "background_process", 1,
                Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"completed"}"#), true),
            ("child-result", "subagent_result", 1, Some(r#"{"agent_id":"child"}"#), true),
            ("child-message", "subagent_message", 1, Some(r#"{"agent_id":"child"}"#), true),
            ("quiet-notice", "background_process", 0,
                Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"failed"}"#), false),
            ("quiet-message", "subagent_message", 0, Some(r#"{"agent_id":"child"}"#), false),
            ("quiet-result", "subagent_result", 0, Some(r#"{"agent_id":"child"}"#), false),
            ("runtime-ended", "background_process", 0,
                Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"lost","reason":"runtime_ended","stable_device_id":"stable","runtime_instance_id":"runtime"}"#), false),
        ] {
            insert_input(&mut fixture.inspect, key, kind, wake, origin).await;
            let expected = if releases { InboxWaitStatus::Ready } else { InboxWaitStatus::Waitable };
            assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), expected, "{key}");
            assert_eq!(reader.has_inbox_yield_input(scope).await.unwrap(), releases, "{key}");
            // The row is left in place for the step boundary either way.
            let left: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = ? AND agent_id = ? AND source_key = ?")
                .bind(&session).bind(MAIN).bind(key).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(left, 1, "{key}");
            remove_input(&mut fixture.inspect, key).await;
            assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Waitable, "{key} removed");
            assert!(!reader.has_inbox_yield_input(scope).await.unwrap(), "{key} removed");
        }

        // A message is enough on its own once no producer is left.
        query("DELETE FROM background_process WHERE session_id = ?").bind(&session)
            .execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::NoSource);
        fixture.send("user-arrives", "later").await;
        assert_eq!(reader.inbox_wait_status(scope).await.unwrap(), InboxWaitStatus::Ready);
        let pending: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = ? AND agent_id = ?")
            .bind(&session).bind(MAIN).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(pending, 2, "the probe must leave every message in the inbox");
        assert!(fixture.journal_after(dispatched.journal_seq).await.iter().all(|(kind, _)| kind != "input.received"));

        // Identity: another Run is refused, and a released lease is denied.
        assert!(matches!(reader.inbox_wait_status(BlockRun { run_id: "other-run", ..scope }).await,
            Err(StoreError::RequestConflict)));
        assert!(fixture.first.release_lease(&session, MAIN, &lease).await.unwrap());
        assert!(matches!(reader.inbox_wait_status(scope).await, Err(StoreError::LeaseDenied)));
    }).await;
}

// @proves C-02 R-01 S-02
#[tokio::test]
async fn subject_span_matches_the_snapshot_position_and_stays_exact_across_a_gap() {
    for inline in [true, false] {
        check_span_gap(inline).await;
    }
}

async fn check_span_gap(inline: bool) {
    with_mysql(move |mut f| async move {
        let text = if inline { String::new() } else { "x".repeat(40 * 1024) };
        let (lease, base) = f.start_with_content(&["wait"], &text).await;
        f.append(&lease, base, &[dispatch("wait"), external().row("b-span", "wait").unwrap()]).await;
        let known = f.first.read_run_snapshot(&f.session_id, MAIN, RUN, &lease).await.unwrap().version.journal_seq;

        // The answer lands while the claim holds the lease: the span read from
        // the position the claim last knew is exactly that answer and ends on
        // the position a snapshot read reports.
        assert!(matches!(f.second.resolve(f.target("b-span"), WaitAnswer::Resolved { content: "done".into() }).await.unwrap(),
            BlockResolution::Resolved { wake: false, .. }));
        let answered = f.first.read_run_snapshot(&f.session_id, MAIN, RUN, &lease).await.unwrap().version.journal_seq;
        let span = f.first.read_subject_span(PRODUCT.product_id, &f.session_id, MAIN, RUN, &lease, known).await.unwrap();
        assert_eq!(span.version.journal_seq, answered);
        let answers = span.answers.unwrap();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].kind, RunRowKind::WaitEnded);
        assert_eq!(answers[0].block_id, "b-span");
        // An applied answer is not reported again.
        assert!(f.first.read_subject_span(PRODUCT.product_id, &f.session_id, MAIN, RUN, &lease, answered).await.unwrap().answers.unwrap().is_empty());

        // Session-level numbering: move the answer one position up and let
        // another subject take the position it left. The open-step projection
        // names the answer row too; both move together as the Store writes them.
        let moved = answered + 1;
        let m = i64::try_from(moved).unwrap();
        let a = i64::try_from(answered).unwrap();
        let mut write = f.inspect.begin().await.unwrap();
        assert_eq!(query("UPDATE journal SET seq = ?, commit_first_seq = CASE WHEN commit_first_seq = ? THEN ? ELSE commit_first_seq END
                           WHERE session_id = ? AND agent_id = ? AND seq = ?")
            .bind(m).bind(a).bind(m).bind(&f.session_id).bind(MAIN).bind(a)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        if inline {
            let raw: String = query_scalar("SELECT step_recovery FROM view_agent
                WHERE product_id = ? AND session_id = ? AND agent_id = ?")
                .bind(PRODUCT.product_id).bind(&f.session_id).bind(MAIN)
                .fetch_one(&mut *write).await.unwrap();
            let mut facts: Vec<Value> = serde_json::from_str(&raw).unwrap();
            let moved_rows: Vec<_> = facts.iter_mut().filter(|row| row[0] == a).collect();
            assert_eq!(moved_rows.len(), 1);
            for row in moved_rows { row[0] = json!(m); }
            assert_eq!(query("UPDATE view_agent SET step_recovery = ?
                               WHERE product_id = ? AND session_id = ? AND agent_id = ?")
                .bind(serde_json::to_string(&facts).unwrap()).bind(PRODUCT.product_id)
                .bind(&f.session_id).bind(MAIN)
                .execute(&mut *write).await.unwrap().rows_affected(), 1);
        } else {
            assert_eq!(query("UPDATE view_run_step SET seq = ?
                               WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?")
                .bind(m).bind(PRODUCT.product_id).bind(&f.session_id).bind(MAIN).bind(a)
                .execute(&mut *write).await.unwrap().rows_affected(), 1);
        }
        assert_eq!(query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
                           SELECT session_id, 'other-agent', ?, type, occurred_at, format_version, content, content_digest, product_id
                           FROM journal WHERE session_id = ? AND agent_id = ? AND seq = 1")
            .bind(a).bind(&f.session_id).bind(MAIN)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        assert_eq!(query("UPDATE view_agent SET folded_through = ?, journal_head = ?,
                               open_tools = JSON_SET(open_tools, '$[0].block.ended.seq', CAST(? AS JSON))
                           WHERE session_id = ? AND agent_id = ? AND journal_head = ?")
            .bind(m).bind(m).bind(m).bind(&f.session_id).bind(MAIN).bind(a)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        write.commit().await.unwrap();

        // The subject's position moved by two while it recorded one row; the
        // other position belongs to another subject and is not in the span.
        let span = f.first.read_subject_span(PRODUCT.product_id, &f.session_id, MAIN, RUN, &lease, known).await.unwrap();
        assert_eq!(span.version.journal_seq, moved);
        assert_eq!(span.version, f.first.read_run_snapshot(&f.session_id, MAIN, RUN, &lease).await.unwrap().version);
        let answers = span.answers.unwrap();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].seq, moved);
        let other: i64 = query_scalar("SELECT count(*) FROM journal WHERE session_id = ? AND agent_id = 'other-agent' AND seq = ?")
            .bind(&f.session_id).bind(a).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(other, 1);

        // A claim whose lease was released reads nothing.
        assert!(f.first.release_lease(&f.session_id, MAIN, &lease).await.unwrap());
        assert!(matches!(f.first.read_subject_span(PRODUCT.product_id, &f.session_id, MAIN, RUN, &lease, known).await, Err(StoreError::LeaseDenied)));
    }).await;
}

#[tokio::test]
async fn approval_spill_rejects_a_missing_dispatched_tool_fact() {
    with_mysql(async |mut fixture| {
        let (lease, model) = fixture.start(&["A", "B"]).await;
        let dispatched = fixture.append(&lease, model, &[dispatch("A")]).await;
        let read_inline = "SELECT step_recovery FROM view_agent
                           WHERE product_id = ? AND session_id = ? AND agent_id = ?";
        let write_inline = "UPDATE view_agent SET step_recovery = ?
                            WHERE product_id = ? AND session_id = ? AND agent_id = ?";
        let original: String = query_scalar(read_inline)
            .bind(PRODUCT.product_id).bind(&fixture.session_id).bind(MAIN)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let mut facts: Vec<Value> = serde_json::from_str(&original).unwrap();
        let original_count = facts.len();
        // The A dispatch was the only fact in the preceding commit.
        facts.retain(|fact| !(fact[0].as_u64() == Some(dispatched.journal_seq)
            && fact[2] == "tool.dispatched"));
        assert_eq!(facts.len() + 1, original_count);
        let damaged = serde_json::to_string(&facts).unwrap();
        assert_eq!(query(write_inline).bind(&damaged)
            .bind(PRODUCT.product_id).bind(&fixture.session_id).bind(MAIN)
            .execute(&mut fixture.inspect).await.unwrap().rows_affected(), 1);

        let start = approval(ApprovalReviewer::User, fixture.first.block_clock().await.unwrap() + 60.0);
        let block_id = start.id(RUN, "B");
        let rows = [start.row(&block_id, "B").unwrap()];
        let rejected = fixture.first.commit_run(fixture.batch(&lease, dispatched, &rows)).await;
        let journal = fixture.journal_after(dispatched.journal_seq).await;
        let spill_rows: i64 = query_scalar(
            "SELECT COUNT(*) FROM view_run_step WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(PRODUCT.product_id).bind(&fixture.session_id).bind(MAIN)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(matches!(&rejected, Err(StoreError::InconsistentState)) && journal.is_empty() && spill_rows == 0,
            "missing A dispatch must reject B approval and roll back, got {rejected:?}, journal={journal:?}, spill_rows={spill_rows}");
        let after_rejection: String = query_scalar(read_inline)
            .bind(PRODUCT.product_id).bind(&fixture.session_id).bind(MAIN)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(after_rejection, damaged);

        assert_eq!(query(write_inline).bind(&original)
            .bind(PRODUCT.product_id).bind(&fixture.session_id).bind(MAIN)
            .execute(&mut fixture.inspect).await.unwrap().rows_affected(), 1);
        let approved = fixture.append(&lease, dispatched, &rows).await;
        assert_eq!(approved.journal_seq, dispatched.journal_seq + 1);
        let journal = fixture.journal_after(dispatched.journal_seq).await;
        assert_eq!(journal.len(), 1);
        assert_eq!(journal[0].0, "approval.started");
        assert_eq!(journal[0].1["call_id"], "B");
        let snapshot = fixture.first.read_run_snapshot(&fixture.session_id, MAIN, RUN, &lease)
            .await.unwrap();
        assert_eq!(snapshot.version, approved);
        let step = snapshot.open_step.unwrap();
        assert_eq!(step.tools[0].call_id, "A");
        assert!(matches!(&step.tools[0].state, CommittedToolState::Dispatched { .. }));
        assert_eq!(step.tools[1].call_id, "B");
        assert!(matches!(&step.tools[1].state, CommittedToolState::Blocked { .. }));
    }).await;
}
