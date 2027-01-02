#[path = "support/execution_ai_review.rs"]
mod ai_review;
#[path = "support/execution_tool_state.rs"]
mod tool_state;
#[path = "support/model_native_http.rs"]
mod model_native_http;

use std::future::{Future, pending, poll_fn};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::num::{NonZeroU16, NonZeroU64};
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc, Condvar, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::task::Poll;
use std::time::Duration;

use anywhere_engine_core::{
    AssistantMessage, Message, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus,
    Value as CoreValue,
};
use anywhere_engine_runtime::execution::{
    AdvanceOutcome, AdvanceTarget, COMMIT_WINDOW, ModelExchange, ResponsesRunModel, RunModel,
    RunTools, Terminal, RunHints, StopHint, ToolAuthorization, ToolCompletion, advance,
    advance_with_stop_hints, check_commit_window,
};
use anywhere_engine_runtime::model_http::{ResponsesClient, ResponsesTool};
use anywhere_engine_runtime::model_port::ModelPolicy;
use anywhere_engine_runtime::run_state::{
    EffectiveConfig, IntakeError, RunIdentity, RunState, RunStateError,
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        ApprovalAnswer, BlockPatrolCursor, BlockPatrolKind, BlockPatrolPage,
        ScheduledAdmissionStore,
        BlockResolution, BlockRun, BlockTarget, BlockingStore, BoundaryIntake, CompactionArchive,
        CompactionOperation, CompactionReceipt, CompactionResult, CompactionScope, CompactionStore,
        CompactionTrigger, DeliveryCommitStore,
        InboxWaitStatus, LeaseClaim, LeaseGrant, LeaseReadPurpose, LeaseStatus, LeaseStore, LeaseToken, NewSession, OpenedRun,
        PendingStop, PreparedUserMessage, ProductSource, ReplayReceipt, RunClaimStore, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunSnapshot,
        RunVersion, RunWriteGuard, SessionAdmission, StepIntake, StopAgent, StopOutcome, StopStore,
        StoreError, SubjectSpan, SuspendOutcome, WaitAnswer,
    },
};
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use tokio::sync::{Notify, watch};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "execution-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct Fixture {
    root: tempfile::TempDir,
    db: Connection,
    store: SqliteProvider,
    session: String,
}

impl Fixture {
    async fn start(config: &Value) -> Self {
        Self::start_request(config, "initial", "read the fixture", None).await
    }

    async fn start_request(
        config: &Value,
        request_id: &str,
        body: &str,
        title: Option<&str>,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("engine.db");
        let store = provider(&path).await;
        let db = Connection::open(path).unwrap();
        db.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
            [PRODUCT.product_id],
        ).unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a new session");
        };
        send_message(&store, &session, request_id, body, title, config).await;
        Self {
            root,
            db,
            store,
            session,
        }
    }

    fn target(&self) -> AdvanceTarget<'_> {
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: "m",
            proposed_run_id: "r-original",
            holder: "first-node",
        }
    }

    fn facts(&self) -> Vec<(String, Option<u64>, Value)> {
        self.db
            .prepare("SELECT type, step, content FROM journal ORDER BY seq")
            .unwrap()
            .query_map([], |row| {
                let content: String = row.get(2)?;
                let step: Option<i64> = row.get(1)?;
                Ok((
                    row.get(0)?,
                    step.map(|value| u64::try_from(value).unwrap()),
                    serde_json::from_str(&content).unwrap(),
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    fn column(&self, sql: &str) -> i64 {
        self.db.query_row(sql, [], |row| row.get(0)).unwrap()
    }
}

async fn provider(path: &Path) -> SqliteProvider {
    SqliteProvider::open(path, NonZeroU16::new(16).unwrap())
        .await
        .unwrap()
}

async fn send(store: &SqliteProvider, session: &str, request_id: &str, config: &Value) {
    send_message(store, session, request_id, "read the fixture", None, config).await;
}

async fn send_message(
    store: &SqliteProvider,
    session: &str,
    request_id: &str,
    body: &str,
    title: Option<&str>,
    config: &Value,
) {
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: session,
            agent_id: "m",
            request_id,
            body,
            title,
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
}

struct Mock {
    child: Child,
    url: String,
}

impl Mock {
    async fn start() -> Self {
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../mock-model/src/server.mjs");
        let mut child = Command::new("node")
            .arg(script)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut mock = Self {
            child,
            url: String::new(),
        };
        let line = tokio::task::spawn_blocking(move || {
            BufReader::new(stdout)
                .lines()
                .next()
                .expect("Mock readiness line")
                .unwrap()
        });
        mock.url = tokio::time::timeout(Duration::from_secs(10), line)
            .await
            .unwrap()
            .unwrap();
        assert!(mock.url.starts_with("http://127.0.0.1:") && mock.url.ends_with("/v1"));
        mock
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct DeviceFixture(PathBuf);

impl RunTools for DeviceFixture {
    fn prepare<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async move {
            assert!(matches!(call.name.as_str(), "Bash" | "Read"));
            Ok(allow_fixture())
        })
    }

    fn execute<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            let content = match call.name.as_str() {
                "Bash" => {
                    assert_eq!(call.arguments["command"], CoreValue::String("ls".into()));
                    // The fixture models this operation. It never executes model-supplied commands.
                    "a.py".to_owned()
                }
                "Read" => {
                    assert_eq!(call.arguments["path"], CoreValue::String("a.py".into()));
                    let path = self.0.join("a.py");
                    let bytes = tokio::task::spawn_blocking(move || {
                        anywhere_device_executor::read_range(&path, 0, 1024)
                    })
                    .await
                    .unwrap()
                    .unwrap();
                    String::from_utf8(bytes).unwrap()
                }
                _ => unreachable!(),
            };
            ToolCompletion::Result(ToolMessage::new(call, content, ToolStatus::Completed))
        })
    }
}

fn allow_fixture() -> ToolAuthorization {
    ToolAuthorization::Allow {
        basis: Map::from_iter([("source".into(), json!("fixture_policy"))]),
    }
}

fn assert_initial_environment(context: &[Message]) {
    let [Message::User(user), Message::SystemReminder(model), Message::SystemReminder(permission), Message::SystemReminder(workspace)] = context else {
        panic!("expected the original business input followed by the three environment reminders");
    };
    assert_eq!(user.content, "read the fixture");
    assert_eq!(model.kind, "model_init");
    assert_eq!(permission.kind, "permission_init");
    assert_eq!(workspace.kind, "workspace_init");
}

// @scenario model-response-forwarding@28a32f56d7cb23ae
// @scenario boundary-injection@af67b7f30b8e4674
// @proves R-01 R-02 R-03 R-06 C-01 C-05 T-24
#[tokio::test]
// @scenario environment-notice@d9a6a1f8e98c05af
async fn mock_tool_loop_commits_a_terminal_and_recovers_messages_from_sqlite() {
    let mock = Mock::start().await;
    let config = json!({"model": {"id":"test-id", "name":"one-model", "provider":"openai-responses",
        "base_url": mock.url, "max_retries":0, "extra_headers":{"x-mock-scenario":"tool-loop"},
        "response_header_forwarding":{"x-mock-next-turn":"x-mock-turn"}}});
    let fixture = Fixture::start(&config).await;
    std::fs::write(fixture.root.path().join("a.py"), "fixture content\n").unwrap();
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
        Ok([("Bash", "command", true), ("Read", "path", false)].into_iter().map(|(name, parameter, side_effect)| ResponsesTool {
            custom_grammar: None,
            name: name.into(), description: "test fixture".into(), side_effect, inbox_wait_only: false, title: None,
            parameters: json!({"type": "object", "properties": {(parameter): {"type":"string"}}, "required":[parameter]}),
        }).collect::<Vec<_>>())
    });
    let tools = DeviceFixture(fixture.root.path().to_owned());
    let store = ProbeStore::new(&fixture);
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        advance(&store, fixture.target(), &model, &tools, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 0);
    assert_eq!(store.approval_reads.load(Ordering::SeqCst), 0);
    // Three immediate model calls reuse their successful step intakes. The
    // two tool dispatches follow their own `tool.dispatched` commit, whose
    // receipt declares the credential held (L-04): inside the 1-second
    // freshness (L-03) that sample is the pre-dispatch confirmation, so no
    // dispatch makes a separate lease-status read.
    assert_eq!(store.step_intakes.load(Ordering::SeqCst), 3);
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 0);
    // CP-13: no compaction intent was ever declared, so the dedicated
    // manual-compaction read is never made — not once per step.
    assert_eq!(store.compaction_reads.load(Ordering::SeqCst), 0);
    assert_eq!(store.archive_reads.load(Ordering::SeqCst), 0, "empty session directory needs no separate checkout");
    assert!(matches!(
        result,
        AdvanceOutcome::Finished {
            terminal: Terminal::ModelCompleted,
            ..
        }
    ));
    let facts = fixture.facts();
    let keys = facts
        .iter()
        .map(|(kind, step, _)| (kind.as_str(), *step))
        .collect::<Vec<_>>();
    assert_eq!(
        keys,
        [
            ("session.created", None),
            ("run.started", None),
            ("input.received", Some(0)),
            ("tools.resolved", Some(0)),
            ("input.received", Some(0)),
            ("step.started", Some(1)),
            ("model.call", Some(1)),
            ("tool.dispatched", Some(1)),
            ("tool.ended", Some(1)),
            ("step.ended", Some(1)),
            ("step.started", Some(2)),
            ("model.call", Some(2)),
            ("tool.dispatched", Some(2)),
            ("tool.ended", Some(2)),
            ("step.ended", Some(2)),
            ("step.started", Some(3)),
            ("model.call", Some(3)),
            ("step.ended", Some(3)),
            ("run.ended", None),
        ]
    );
    let inbox = &facts[2].2;
    assert_eq!(inbox["source"], "inbox");
    assert_eq!(inbox["kind"], "user_message");
    assert_eq!(inbox["request_id"], "initial");
    assert_eq!(inbox["messages"][0]["content"], "read the fixture");
    assert_eq!(facts[3].2, json!({"mode":"initial","sources":[]}));
    let environment = &facts[4].2;
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE source_key = 'environment:r-original:0'"),
        1,
    );
    assert_eq!(environment["source"], "environment");
    assert_eq!(environment["kind"], "system_notice");
    let reminders: Vec<_> = environment["messages"].as_array().unwrap().iter().map(|message| {
        assert_eq!(message["role"], "system-reminder");
        message["kind"].as_str().unwrap()
    }).collect();
    assert_eq!(reminders, ["model_init", "permission_init", "workspace_init"]);
    assert_eq!(facts[13].2["message"]["content"], "fixture content\n");
    assert_eq!(facts[16].2["message"]["content"], "both tools finished");
    assert_eq!(facts[16].2["usage"]["total_tokens"], 38);
    assert_eq!(facts[18].2["stop_reason"]["kind"], "model_completed");
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM view_agent WHERE status = 'idle'"),
        1
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE content LIKE '%tool-loop.%'"),
        0
    );

    let reopened = provider(&fixture.root.path().join("engine.db")).await;
    send(&reopened, &fixture.session, "subsequent", &config).await;
    let lease = reopened
        .acquire_lease(&fixture.session, "m", "restart")
        .await
        .unwrap()
        .unwrap();
    let loaded = RunState::open_from_store(
        &reopened,
        PRODUCT.product_id,
        &fixture.session,
        "m",
        "reopened-run",
        &lease.token,
    )
    .await
    .unwrap()
    .unwrap();
    let history = &loaded.state.committed().context;
    assert_initial_environment(&history[..4]);
    assert!(history.iter().any(|message| matches!(message, Message::Assistant(reply) if reply.content == "both tools finished")));
    assert!(history.iter().any(
        |message| matches!(message, Message::Tool(result) if result.content == "fixture content\n")
    ));
}

// Step 0.4: every `lease_status` read declares its purpose. In this loop the
// two dispatch confirmations follow their own `tool.dispatched` commit, whose
// receipt declares the credential held (L-04), so inside the 1-second
// freshness (L-03) the sample is the confirmation and nothing reads.
#[tokio::test]
async fn lease_status_reads_declare_their_purpose_for_the_bench_trace() {
    let mock = Mock::start().await;
    let config = json!({"model": {"id":"test-id", "name":"one-model", "provider":"openai-responses",
        "base_url": mock.url, "max_retries":0, "extra_headers":{"x-mock-scenario":"tool-loop"},
        "response_header_forwarding":{"x-mock-next-turn":"x-mock-turn"}}});
    let fixture = Fixture::start(&config).await;
    std::fs::write(fixture.root.path().join("a.py"), "fixture content\n").unwrap();
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
        Ok([("Bash", "command", true), ("Read", "path", false)].into_iter().map(|(name, parameter, side_effect)| ResponsesTool {
            custom_grammar: None,
            name: name.into(), description: "test fixture".into(), side_effect, inbox_wait_only: false, title: None,
            parameters: json!({"type": "object", "properties": {(parameter): {"type":"string"}}, "required":[parameter]}),
        }).collect::<Vec<_>>())
    });
    let tools = DeviceFixture(fixture.root.path().to_owned());
    let store = ProbeStore::new(&fixture);
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        advance(&store, fixture.target(), &model, &tools, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    let purposes = store.lease_read_purposes.lock().unwrap().clone();
    assert!(
        purposes.is_empty(),
        "a dispatch confirmation right after its commit uses the receipt's sample: {purposes:?}"
    );
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 0);
}

// @proves C-03 C-05
// @scenario step-close-batch@8d444be358451b7e
#[tokio::test]
async fn a_step_close_commits_its_tool_results_and_step_end_in_one_batch() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let store = ProbeStore::new(&fixture);
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let result = tokio::time::timeout(
        LIMIT,
        advance(&store, fixture.target(), &model, &tool, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    assert_eq!(model.0.load(Ordering::SeqCst), 2);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    // Batching moves only commit boundaries: the row order is the one-run
    // sequence, read back from the journal.
    let facts = fixture.facts();
    let kinds = facts
        .iter()
        .map(|(kind, _, _)| kind.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            "session.created",
            "run.started",
            "input.received",
            "tools.resolved",
            "input.received",
            "step.started",
            "model.call",
            "tool.dispatched",
            "tool.ended",
            "step.ended",
            "step.started",
            "model.call",
            "step.ended",
            "run.ended",
        ]
    );
    // The terminal receipt anchors the whole text-only step, including its reply.
    let first_kind: String = fixture.db.query_row(
        "SELECT first.type FROM journal AS terminal JOIN journal AS first
           ON first.session_id = terminal.session_id AND first.agent_id = terminal.agent_id
          AND first.seq = terminal.commit_first_seq
         WHERE terminal.type = 'run.ended'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(first_kind, "step.started", "the terminal batch must include the final reply");
    // Tool results ride with the first step close. The second step writes its
    // reply and terminal together.
    assert_eq!(
        store.merged_closes.load(Ordering::SeqCst),
        1,
        "the step close must carry its buffered tool results"
    );
    assert_eq!(
        store.tool_last_commits.load(Ordering::SeqCst),
        0,
        "a tool result must not commit on its own (C-05)"
    );
    assert_eq!(
        store.commits.load(Ordering::SeqCst),
        4,
        "the model answer shares the dispatch commit, the tool result shares the step close, and tools.resolved shares the step boundary (T-07)"
    );
}

// @proves C-05 C-07 S-02
// @scenario step-close-batch@8d444be358451b7e
#[tokio::test]
async fn sqlite_crash_before_the_step_close_leaves_the_buffered_result_unknown() {
    const CRASH_DB: &str = "ANYWHERE_TEST_EXECUTION_CLOSE_CRASH_DB";
    const CRASH_SESSION: &str = "ANYWHERE_TEST_EXECUTION_CLOSE_CRASH_SESSION";
    const CRASH_STATUS: i32 = 74;
    if let Some(path) = std::env::var_os(CRASH_DB) {
        let path = PathBuf::from(path);
        let session = std::env::var(CRASH_SESSION).unwrap();
        let sql = provider(&path).await;
        // Park the step-close batch: the buffered tool result is inside it.
        let gate = CommitGate::new(RunRowKind::StepEnded, GateAt::BeforeSql);
        let store = ProbeStore {
            gate: Some(&gate),
            ..ProbeStore::from_sql(&sql, path)
        };
        let target = AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: "m",
            holder: "crashing-node",
            proposed_run_id: "r-original",
        };
        let tool = ReceiptTool::default();
        let mut driver = pin!(advance(&store, target, &RecoveryModel, &tool, pending()));
        until_gate(&gate.entered, driver.as_mut()).await;
        // End the entire process at the crash boundary without Rust destructors.
        std::process::exit(CRASH_STATUS);
    }

    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "sqlite_crash_before_the_step_close_leaves_the_buffered_result_unknown",
        ])
        .env(CRASH_DB, &path)
        .env(CRASH_SESSION, &fixture.session)
        .spawn()
        .unwrap();
    let status = tokio::time::timeout(LIMIT, async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if status.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    assert_eq!(status.unwrap().code(), Some(CRASH_STATUS));
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    // The result rode in the crashed process's buffer (C-07): nothing landed.
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended'"),
        0
    );
    let replacement = provider(&path).await;
    expire(&fixture);
    let tool = ReceiptTool::default();
    let recovered = tokio::time::timeout(
        LIMIT,
        advance(
            &replacement,
            AdvanceTarget {
                holder: "replacement",
                proposed_run_id: "never-started",
                ..fixture.target()
            },
            &RecoveryModel,
            &tool,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_recovered(&fixture, recovered);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
}

struct CrashTool {
    dispatched: Notify,
    executions: AtomicUsize,
}

impl RunTools for CrashTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(allow_fixture()) })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            self.executions.fetch_add(1, Ordering::SeqCst);
            self.dispatched.notify_one();
            pending().await
        })
    }
}

struct RecoveryModel;

impl RunModel for RecoveryModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let mut reply = AssistantMessage {
                finished_reason: "stop".into(),
                ..AssistantMessage::default()
            };
            match context.last() {
                Some(Message::Tool(result)) if result.outcome == ToolStatus::Interrupted => {
                    reply.content = "observed unknown result".into();
                }
                _ => {
                    assert_initial_environment(context);
                    reply.finished_reason = "tool_calls".into();
                    reply.tool_calls.push(ToolCall {
                        id: "side-effect-1".into(),
                        name: "FixtureEffect".into(),
                        ..ToolCall::default()
                    });
                }
            }
            ModelExchange {
                outcome: Ok(reply),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

// @scenario run-ended-notice@f72d2cd8973bf9c3
#[tokio::test]
async fn a_failed_run_reminds_the_next_model_request_and_a_clean_run_does_not() {
    // The first run dials a closed port with no retries: it must fail fast and
    // commit its terminal with the failure reminder.
    let dead = json!({"model": {"id":"dead-id", "name":"one-model", "provider":"openai-responses",
        "base_url":"http://127.0.0.1:9/", "max_retries":0, "timeout_s":5, "output_idle_timeout_s":5}});
    let fixture = Fixture::start(&dead).await;
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
        Ok(Vec::new())
    });
    let tools = DeviceFixture(fixture.root.path().to_owned());
    let store = ProbeStore::new(&fixture);
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        advance(&store, fixture.target(), &model, &tools, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        result,
        AdvanceOutcome::Finished { terminal: Terminal::Failed, .. }
    ));
    let facts = fixture.facts();
    let ended = facts
        .iter()
        .find(|(kind, _, _)| kind == "run.ended")
        .expect("the failed run commits its terminal row");
    let failed_call = facts
        .iter()
        .find(|(kind, _, _)| kind == "model.call")
        .expect("the failed call records the model error");
    let reason = failed_call.2["reason"].as_str().unwrap();
    assert!(!reason.is_empty());
    let stop_text = format!("Failure reason: {reason}");
    assert_eq!(
        ended.2["stop_reason"],
        json!({"kind": "failed", "text": stop_text})
    );
    assert_eq!(ended.2["message"]["kind"], "run_failed");
    assert_eq!(ended.2["message"]["title"], "Previous Run Failed");
    assert_eq!(
        ended.2["message"]["content"],
        format!("The previous run failed and did not complete. {stop_text}")
    );

    // The second run uses a working model and must see exactly one reminder,
    // placed after the first message and before the second one.
    let mock = Mock::start().await;
    let live = json!({"model": {"id":"live-id", "name":"one-model", "provider":"openai-responses",
        "base_url": mock.url, "max_retries":0, "timeout_s":60, "output_idle_timeout_s":60,
        "extra_headers":{"x-mock-scenario":"one-run-basic"}}});
    send(&fixture.store, &fixture.session, "second", &live).await;
    let grant = fixture
        .store
        .acquire_lease(&fixture.session, "m", "second-node")
        .await
        .unwrap()
        .unwrap();
    let opened = fixture
        .store
        .open_run(&fixture.session, "m", "r-next", &grant.token)
        .await
        .unwrap()
        .unwrap();
    let context = opened.snapshot.context;
    let position = |needle: &str| {
        context
            .iter()
            .position(|message| message.to_string().contains(needle))
            .unwrap_or_else(|| panic!("context is missing {needle}: {context:?}"))
    };
    let reminder_at = position("\"kind\":\"run_failed\"");
    let user_positions: Vec<usize> = context
        .iter()
        .enumerate()
        .filter(|(_, message)| {
            message["role"] == "user" && message["content"] == "read the fixture"
        })
        .map(|(index, _)| index)
        .collect();
    assert_eq!(user_positions.len(), 2, "both admitted messages are in the context");
    assert_eq!(
        context
            .iter()
            .filter(|message| message["kind"] == "run_failed")
            .count(),
        1,
        "exactly one failure reminder reaches the next model request"
    );
    assert!(
        reminder_at > user_positions[0] && reminder_at < user_positions[1],
        "the reminder sits between the first and the second message"
    );
    assert!(
        fixture
            .store
            .release_lease(&fixture.session, "m", &grant.token)
            .await
            .unwrap(),
        "the inspection claim returns the execution right to the runtime"
    );

    let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
        Ok(Vec::new())
    });
    let target = AdvanceTarget {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: "m",
        proposed_run_id: "r-next",
        holder: "second-node",
    };
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        advance(&store, target, &model, &tools, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(
            result,
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ),
        "second run outcome: {result:?}"
    );
    let terminals: Vec<Value> = fixture
        .facts()
        .into_iter()
        .filter(|(kind, _, _)| kind == "run.ended")
        .map(|(_, _, content)| content)
        .collect();
    assert_eq!(terminals.len(), 2, "one terminal row per run");
    assert_eq!(
        terminals[1]["stop_reason"],
        json!({"kind": "model_completed", "text": "The model finished its response."})
    );
    assert!(
        terminals[1].get("message").is_none(),
        "a completed run adds no second reminder"
    );

    // After the clean run the following open sees no failure reminder at all.
    send(&fixture.store, &fixture.session, "third", &live).await;
    let grant = fixture
        .store
        .acquire_lease(&fixture.session, "m", "third-node")
        .await
        .unwrap()
        .unwrap();
    let opened = fixture
        .store
        .open_run(&fixture.session, "m", "r-third", &grant.token)
        .await
        .unwrap()
        .unwrap();
    let reminders = opened
        .snapshot
        .context
        .iter()
        .filter(|message| message["kind"] == "run_failed")
        .count();
    assert_eq!(
        reminders, 1,
        "the clean run adds no second reminder; the original one stays in place"
    );
}

// @scenario http-device-loop-progress@627aef6a18f9ca9f
// @proves S-02 S-07 L-05 L-09 R-06
// @scenario execution-outcome-edges@e2b51916ca5de7d8
#[tokio::test]
async fn shutdown_hands_off_a_dispatched_tool_and_never_repeats_the_side_effect() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let tool = CrashTool {
        dispatched: Notify::new(),
        executions: AtomicUsize::new(0),
    };
    let first = tokio::time::timeout(
        Duration::from_secs(10),
        advance(
            &fixture.store,
            fixture.target(),
            &RecoveryModel,
            &tool,
            tool.dispatched.notified(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(first, AdvanceOutcome::HandedOff);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('run.ended', 'tool.ended')"),
        0
    );
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);

    let replacement = provider(&fixture.root.path().join("engine.db")).await;
    let second = tokio::time::timeout(
        Duration::from_secs(10),
        advance(
            &replacement,
            AdvanceTarget {
                holder: "second-node",
                proposed_run_id: "not-a-new-run",
                ..fixture.target()
            },
            &RecoveryModel,
            &tool,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(second, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    assert_eq!(tool.executions.load(Ordering::SeqCst), 1);
    let facts = fixture.facts();
    let (kind, step, result) = facts
        .iter()
        .find(|(kind, _, _)| kind == "tool.ended")
        .unwrap();
    assert_eq!((kind.as_str(), *step), ("tool.ended", Some(1)));
    assert_eq!(result["error"]["code"], "RESULT_UNKNOWN");
    assert_eq!(result["interruption"], "unknown");
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"),
        2
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE run_id = 'not-a-new-run'"),
        0
    );
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
}

#[derive(Clone, Copy)]
enum GateAt {
    BeforeSql,
    RetryBeforeSql,
    FailBeforeSql,
    DuringSql,
    DuringCommit,
    /// The test connection already holds `BEGIN IMMEDIATE`. The worker blocks
    /// in that native lock, then the guard runs.
    DuringBeginImmediate,
    BeforeReceipt,
    LoseReceipt,
    BeforeReloadReceipt,
    RetryReload,
    /// Commit the matched batch, then hold it while it is durable and its
    /// submission receipt is still owed, so the test can change what the Store
    /// will see before the Run hears of it; then hand the Run the receipt the
    /// confirming read returns, as after a lost submission receipt.
    CommittedThenReplay,
    /// The matched batch is refused before SQL because the lease is gone.
    LeaseDeniedBeforeSql,
}

struct CommitGate {
    kind: RunRowKind,
    at: GateAt,
    source_key: OnceLock<String>,
    entered: Notify,
    resume: Notify,
    attempts: AtomicUsize,
    confirmations: AtomicUsize,
}

impl CommitGate {
    fn new(kind: RunRowKind, at: GateAt) -> Self {
        Self {
            kind,
            at,
            source_key: OnceLock::new(),
            entered: Notify::new(),
            resume: Notify::new(),
            attempts: AtomicUsize::new(0),
            confirmations: AtomicUsize::new(0),
        }
    }

    fn matches(&self, request: RunCommit<'_>) -> bool {
        // A model answer now rides inside the next commit, so it is not always
        // the last row. Match the requested kind wherever it sits in the batch.
        let Some(row) = request.rows.iter().rev().find(|row| row.kind == self.kind) else {
            return false;
        };
        self.source_key.get_or_init(|| row.source_key.clone()) == &row.source_key
    }

    async fn hold(&self) {
        self.entered.notify_one();
        self.resume.notified().await;
    }
}

#[derive(Clone, Copy)]
enum ReplayFault {
    Rollback,
    LostReceipt,
    Capacity { model: usize, tool: usize },
    /// Every model-step commit fails with a sourced `Backend` error until the
    /// commit window is spent, as a real permanent database failure would.
    CommitBackend { model: usize },
}

struct DraftAttempt {
    previous: RunVersion,
    lease: LeaseToken,
    rows: Vec<RunCommitRow>,
    submissions: Vec<tokio::time::Instant>,
}

/// The model answer rides in the dispatch batch. The step close is still the
/// tool-result batch. The text terminal ends with `run.ended` and is neither.
fn batch_role(rows: &[RunCommitRow]) -> Option<RunRowKind> {
    let last = rows.last()?.kind;
    if last == RunRowKind::StepEnded {
        Some(RunRowKind::StepEnded)
    } else if last != RunRowKind::RunEnded && rows.iter().any(|row| row.kind == RunRowKind::ModelCall) {
        Some(RunRowKind::ModelCall)
    } else {
        None
    }
}

struct ReplayProbe {
    fault: ReplayFault,
    model: Mutex<Option<DraftAttempt>>,
    tool: Mutex<Option<DraftAttempt>>,
    confirmations: AtomicUsize,
}

impl ReplayProbe {
    fn new(fault: ReplayFault) -> Self {
        Self {
            fault,
            model: Mutex::new(None),
            tool: Mutex::new(None),
            confirmations: AtomicUsize::new(0),
        }
    }

    fn submission(&self, request: RunCommit<'_>) -> Option<usize> {
        let draft = match batch_role(request.rows)? {
            RunRowKind::ModelCall => &self.model,
            // The step close carries the buffered tool results (C-05): the
            // close batch is the runtime's per-tool commit.
            RunRowKind::StepEnded => &self.tool,
            _ => return None,
        };
        let mut draft = draft.lock().unwrap();
        let draft = draft.get_or_insert_with(|| DraftAttempt {
            previous: request.expected,
            lease: request.lease.clone(),
            rows: request.rows.to_vec(),
            submissions: Vec::new(),
        });
        if draft.rows.last().unwrap().source_key != request.rows.last().unwrap().source_key {
            return None;
        }
        assert_eq!(draft.previous, request.expected);
        assert_eq!(&draft.lease, request.lease);
        assert!(
            draft.rows == request.rows,
            "the draft changed on re-submission"
        );
        draft.submissions.push(tokio::time::Instant::now());
        Some(draft.submissions.len())
    }
}

#[derive(Clone, Copy)]
enum RenewFault {
    RetryableOnce,
    LoseReceipts,
    /// The renewal succeeds and answers Held with a remainder inside the
    /// 10-second margin (L-03), as a lease about to lapse would.
    HeldInsideMargin,
}

/// Text carried by the controlled commit failure; a returned error whose
/// source says this came from the commit, not from the release.
const COMMIT_SOURCE: &str = "controlled commit failure";
/// Text carried by the controlled release failure.
const RELEASE_SOURCE: &str = "controlled release failure";

#[derive(Default)]
struct ReleaseFault;

/// How a probe distorts the subject span it hands the Run, to prove the
/// refresh refuses a span that is not exactly the answers.
#[derive(Clone, Copy)]
enum SpanFault {
    /// A fact of the subject itself that the view never took in.
    ExtraOwnRow,
    /// A position the snapshot does not stand on.
    VersionBehind,
}

#[derive(Clone, Copy, Default)]
enum DispatchStatusFault {
    #[default]
    QueueFull,
    DatabaseBusy,
}

#[derive(Default)]
struct DispatchStatusGate {
    fault: DispatchStatusFault,
    token: OnceLock<LeaseToken>,
    first_failure: Notify,
    return_error: Notify,
}

#[derive(Default)]
struct ParkGate {
    entered: Notify,
    release: Notify,
    lease: OnceLock<LeaseToken>,
}

struct OpenGate {
    lose_receipt: bool,
    committed: Notify,
    reply: Notify,
}

#[derive(Default)]
struct ClaimQueue {
    entered: Notify,
    proceed: Notify,
}

struct ProbeStore<'a> {
    sql: &'a SqliteProvider,
    path: PathBuf,
    gate: Option<&'a CommitGate>,
    lose_delivery_receipt: Option<&'a AtomicUsize>,
    open_gate: Option<&'a OpenGate>,
    claim_queue: Option<&'a ClaimQueue>,
    park_gate: Option<&'a ParkGate>,
    dispatch_status: Option<&'a DispatchStatusGate>,
    replay: Option<&'a ReplayProbe>,
    grant_remaining: Option<f64>,
    renew_fault: Option<RenewFault>,
    renew_replied: Notify,
    renew_lost: Notify,
    renew_attempts: AtomicUsize,
    status_checked: Notify,
    status_queries: AtomicUsize,
    /// `has_pending_stop` reads the Store answered for a stop hint that named
    /// a delivery (L-06): one per hint round that carried a delivery id.
    pending_stop_queries: AtomicUsize,
    /// Purpose declared by the caller for each `lease_status` read (step 0.4).
    lease_read_purposes: Mutex<Vec<Option<LeaseReadPurpose>>>,
    step_intakes: AtomicUsize,
    /// Dedicated manual-compaction reads (CP-13). CP-13 removes these from the
    /// common path: a Run with no compaction intent must make none of them.
    compaction_reads: AtomicUsize,
    archive_reads: AtomicUsize,
    releases: AtomicUsize,
    snapshots: AtomicUsize,
    reloads: AtomicUsize,
    approval_reads: AtomicUsize,
    terminal_confirmed: AtomicUsize,
    commits: AtomicUsize,
    /// Commits whose last row is `tool.ended` — the per-row tool commit the
    /// step-close batching must eliminate (C-05).
    tool_last_commits: AtomicUsize,
    /// Step-close commits that carry at least one buffered `tool.ended`.
    merged_closes: AtomicUsize,
    /// Makes `release_lease` answer a controlled failure whose source text
    /// names it, so a test can tell a release failure from a commit failure.
    release_fault: Option<&'a ReleaseFault>,
    spans: AtomicUsize,
    span_fault: Option<&'a SpanFault>,
    /// Moves the preceding row a replayed receipt names by this many rows
    /// (0: as the Store declared it; negative: towards the subject's first
    /// row), so a test can hand the Run a receipt whose preceding row is not
    /// the one its view stands on.
    replay_preceding_shift: i64,
    /// Hand the Run fresh commit receipts without their execution-authority
    /// sample, as a provider that fills none does (see `without_lease_samples`).
    strip_lease_sample: bool,
}

impl<'a> ProbeStore<'a> {
    fn new(fixture: &'a Fixture) -> Self {
        Self::from_sql(&fixture.store, fixture.root.path().join("engine.db"))
    }

    /// A receipt whose transaction declared no execution-authority sample
    /// (L-04: `None` is a declared outcome, not an error). With this set the
    /// Run receives exactly the receipts a provider that fills no sample
    /// issues, so a pre-dispatch confirmation has nothing fresh to stand on
    /// and reads the credential itself.
    fn without_lease_samples(mut self) -> Self {
        self.strip_lease_sample = true;
        self
    }

    fn strip_sample(&self, mut outcome: RunCommitOutcome) -> RunCommitOutcome {
        if self.strip_lease_sample
            && let RunCommitOutcome::Committed { lease_remaining_seconds, .. } = &mut outcome
        {
            *lease_remaining_seconds = None;
        }
        outcome
    }

    /// Count one fenced commit and how it relates to the step-close batching:
    /// a per-row `tool.ended` commit (must disappear, C-05) versus a close
    /// batch that carries buffered tool results (C-03).
    fn classify(&self, request: RunCommit<'_>) {
        self.commits.fetch_add(1, Ordering::SeqCst);
        let last = request.rows.last().map(|row| row.kind);
        let has_tool_end = request
            .rows
            .iter()
            .any(|row| row.kind == RunRowKind::ToolEnded);
        if last == Some(RunRowKind::ToolEnded) {
            self.tool_last_commits.fetch_add(1, Ordering::SeqCst);
        }
        if last == Some(RunRowKind::StepEnded) && has_tool_end {
            self.merged_closes.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A confirmed receipt with its preceding row moved, as a Store looking
    /// at a different boundary would report one. The Store itself never
    /// issues such a receipt; this exists to prove the Run refuses it.
    fn skew_preceding(&self, mut receipt: ReplayReceipt) -> ReplayReceipt {
        let shift = self.replay_preceding_shift;
        if shift != 0 {
            let named = receipt.preceding.map_or(0, |seq| seq.get());
            let moved = if shift < 0 {
                named.saturating_sub(u64::try_from(-shift).unwrap())
            } else {
                named.saturating_add(u64::try_from(shift).unwrap())
            };
            receipt.preceding = Some(NonZeroU64::new(moved).expect("a moved preceding row"));
        }
        receipt
    }

    fn from_sql(sql: &'a SqliteProvider, path: PathBuf) -> Self {
        Self {
            sql,
            path,
            gate: None,
            lose_delivery_receipt: None,
            open_gate: None,
            claim_queue: None,
            park_gate: None,
            dispatch_status: None,
            replay: None,
            grant_remaining: None,
            renew_fault: None,
            renew_replied: Notify::new(),
            renew_lost: Notify::new(),
            renew_attempts: AtomicUsize::new(0),
            status_checked: Notify::new(),
            status_queries: AtomicUsize::new(0),
            pending_stop_queries: AtomicUsize::new(0),
            lease_read_purposes: Mutex::new(Vec::new()),
            step_intakes: AtomicUsize::new(0),
            compaction_reads: AtomicUsize::new(0),
            archive_reads: AtomicUsize::new(0),
            releases: AtomicUsize::new(0),
            snapshots: AtomicUsize::new(0),
            reloads: AtomicUsize::new(0),
            approval_reads: AtomicUsize::new(0),
            terminal_confirmed: AtomicUsize::new(0),
            commits: AtomicUsize::new(0),
            tool_last_commits: AtomicUsize::new(0),
            merged_closes: AtomicUsize::new(0),
            release_fault: None,
            replay_preceding_shift: 0,
            strip_lease_sample: false,
            spans: AtomicUsize::new(0),
            span_fault: None,
        }
    }
}

impl LeaseStore for ProbeStore<'_> {
    async fn acquire_lease(
        &self,
        session: &str,
        agent: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        if let Some(queue) = self.claim_queue {
            queue.entered.notify_one();
            queue.proceed.notified().await;
        }
        let mut grant = self.sql.acquire_lease(session, agent, holder).await?;
        if let (Some(grant), Some(remaining)) = (grant.as_mut(), self.grant_remaining) {
            grant.remaining_seconds = grant.remaining_seconds.min(remaining);
        }
        Ok(grant)
    }

    async fn renew_lease(
        &self,
        session: &str,
        agent: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        let attempt = self.renew_attempts.fetch_add(1, Ordering::SeqCst);
        if matches!(self.renew_fault, Some(RenewFault::RetryableOnce)) && attempt == 0 {
            self.renew_replied.notify_one();
            return Err(StoreError::Retryable(Box::new(io::Error::other(
                "injected renewal contention",
            ))));
        }
        let status = self.sql.renew_lease(session, agent, token).await?;
        self.renew_replied.notify_one();
        if status == LeaseStatus::Lost {
            self.renew_lost.notify_one();
        }
        if matches!(self.renew_fault, Some(RenewFault::LoseReceipts)) {
            assert!(matches!(status, LeaseStatus::Held { .. }));
            return Err(ambiguous_receipt());
        }
        if matches!(self.renew_fault, Some(RenewFault::HeldInsideMargin)) {
            let LeaseStatus::Held { .. } = status else {
                panic!("the renewal must succeed before it can answer a short remainder");
            };
            return Ok(LeaseStatus::Held { remaining_seconds: 8.0 });
        }
        Ok(status)
    }

    async fn lease_status(
        &self,
        session: &str,
        agent: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        self.lease_read_purposes.lock().unwrap().push(
            anywhere_engine_store::store::current_lease_read_purpose(),
        );
        let attempt = self.status_queries.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = self.dispatch_status {
            assert_eq!(gate.token.get_or_init(|| token.clone()), token);
            if attempt == 0 {
                let barrier = Connection::open(&self.path).unwrap();
                barrier.execute_batch("BEGIN EXCLUSIVE").unwrap();
                let result = match gate.fault {
                    DispatchStatusFault::QueueFull => {
                        let mut blocked = pin!(self.sql.lease_status(session, agent, token));
                        assert_pending(blocked.as_mut()).await;
                        let result = self.sql.lease_status(session, agent, token).await;
                        assert!(matches!(result, Err(StoreError::AtCapacity)));
                        barrier.execute_batch("ROLLBACK").unwrap();
                        assert!(matches!(blocked.await.unwrap(), LeaseStatus::Held { .. }));
                        result
                    }
                    DispatchStatusFault::DatabaseBusy => {
                        // The lease queue is idle. This read reaches SQLite and
                        // waits out the connection's native busy timeout.
                        let result = self.sql.lease_status(session, agent, token).await;
                        assert!(
                            matches!(&result, Err(StoreError::Retryable(cause))
                                if cause.downcast_ref::<rusqlite::Error>().and_then(rusqlite::Error::sqlite_error_code)
                                    == Some(rusqlite::ErrorCode::DatabaseBusy)),
                            "expected SQLite BUSY as Retryable, got {result:?}"
                        );
                        barrier.execute_batch("ROLLBACK").unwrap();
                        result
                    }
                };
                gate.first_failure.notify_one();
                gate.return_error.notified().await;
                return result;
            }
        }
        let status = self.sql.lease_status(session, agent, token).await;
        self.status_checked.notify_one();
        status
    }

    async fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        self.pending_stop_queries.fetch_add(1, Ordering::SeqCst);
        self.sql.has_pending_stop(hint).await
    }

    async fn release_lease(
        &self,
        session: &str,
        agent: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.releases.fetch_add(1, Ordering::SeqCst);
        if self.release_fault.is_some() {
            return Err(StoreError::Backend(Box::new(io::Error::other(RELEASE_SOURCE))));
        }
        self.sql.release_lease(session, agent, token).await
    }
}

impl RunClaimStore for ProbeStore<'_> {
    async fn claim_lease(
        &self,
        product: &str,
        session: &str,
        agent: &str,
        holder: &str,
    ) -> Result<LeaseClaim, StoreError> {
        // Same coordination hooks as `acquire_lease`, then the real product-checked
        // claim so the Runtime tests exercise the Store's ownership verification.
        if let Some(queue) = self.claim_queue {
            queue.entered.notify_one();
            queue.proceed.notified().await;
        }
        let mut claim = self.sql.claim_lease(product, session, agent, holder).await?;
        if let (LeaseClaim::Granted(grant), Some(remaining)) = (&mut claim, self.grant_remaining) {
            grant.remaining_seconds = grant.remaining_seconds.min(remaining);
        }
        Ok(claim)
    }
}

impl RunIntakeStore for ProbeStore<'_> {
    async fn open_run(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
    ) -> Result<Option<OpenedRun>, StoreError> {
        self.open_run_guarded(session, agent, run, token, RunWriteGuard::unrestricted())
            .await
    }

    async fn open_run_guarded(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<Option<OpenedRun>, StoreError> {
        self.snapshots.fetch_add(1, Ordering::SeqCst);
        let mut opened = self.sql.open_run_guarded(session, agent, run, token, guard).await?;
        if let Some(gate) = self.open_gate {
            assert!(opened.is_some());
            gate.committed.notify_one();
            gate.reply.notified().await;
            if gate.lose_receipt {
                return Err(ambiguous_receipt());
            }
        }
        if self.claim_queue.is_some() {
            // Model an exact DB clock sample at the beginning of the new Run.
            opened.as_mut().unwrap().snapshot.elapsed_wall_seconds = 0.0;
        }
        Ok(opened)
    }

    async fn open_run_in_mode(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
        mode: anywhere_engine_store::store::OpenRunMode,
        guard: RunWriteGuard,
    ) -> Result<anywhere_engine_store::store::RunOpening, StoreError> {
        if !matches!(mode, anywhere_engine_store::store::OpenRunMode::Direct) {
            return self.sql.open_run_in_mode(session, agent, run, token, mode, guard).await;
        }
        Ok(anywhere_engine_store::store::RunOpening::Opened(
            self.open_run_guarded(session, agent, run, token, guard).await?,
        ))
    }

    async fn read_run_snapshot(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        let attempt = self.reloads.fetch_add(1, Ordering::SeqCst);
        let read = || self.sql.read_run_snapshot(session, agent, run, token);
        if attempt == 0
            && let Some(gate) = self.gate
        {
            match gate.at {
                GateAt::BeforeReloadReceipt => {
                    let snapshot = read().await?;
                    gate.hold().await;
                    return Ok(snapshot);
                }
                GateAt::RetryReload => {
                    let barrier = Connection::open(&self.path).unwrap();
                    barrier.execute_batch("BEGIN EXCLUSIVE").unwrap();
                    let failed = if gate.kind == RunRowKind::ModelCall {
                        // The blocked reader owns the only observation slot.
                        let mut blocked = pin!(read());
                        assert_pending(blocked.as_mut()).await;
                        let failed = read().await;
                        assert!(matches!(&failed, Err(StoreError::AtCapacity)));
                        barrier.execute_batch("ROLLBACK").unwrap();
                        blocked.await.unwrap();
                        failed
                    } else {
                        let failed = read().await;
                        assert!(matches!(&failed, Err(StoreError::Retryable(cause))
                            if cause.downcast_ref::<rusqlite::Error>().and_then(rusqlite::Error::sqlite_error_code)
                                == Some(rusqlite::ErrorCode::DatabaseBusy)));
                        barrier.execute_batch("ROLLBACK").unwrap();
                        failed
                    };
                    gate.hold().await;
                    return failed;
                }
                _ => (),
            }
        }
        read().await
    }

    async fn read_subject_span(
        &self,
        product_id: &str,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
        known: u64,
    ) -> Result<SubjectSpan, StoreError> {
        self.spans.fetch_add(1, Ordering::SeqCst);
        let mut span = self
            .sql
            .read_subject_span(product_id, session, agent, run, token, known)
            .await?;
        // Simulate an intervening non-answer fact or a different snapshot version.
        if let Some(extra) = &self.span_fault {
            match extra {
                SpanFault::ExtraOwnRow => span.answers = None,
                SpanFault::VersionBehind => span.version.journal_seq -= 1,
            }
        }
        Ok(span)
    }

    async fn intake_step(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
    ) -> Result<StepIntake, StoreError> {
        self.intake_step_guarded(session, agent, run, token, RunWriteGuard::unrestricted())
            .await
    }

    async fn intake_step_guarded(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        self.step_intakes.fetch_add(1, Ordering::SeqCst);
        self.sql
            .intake_step_guarded(session, agent, run, token, guard)
            .await
    }

    async fn peek_step_boundary_with_states(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
        step: u64,
        hook_states: Option<std::collections::BTreeMap<String, Map<String, Value>>>,
    ) -> Result<anywhere_engine_store::store::BoundarySnapshot, StoreError> {
        self.sql.peek_step_boundary_with_states(session, agent, run, token, step, hook_states).await
    }

    async fn intake_frozen_step(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        token: &LeaseToken,
        step: u64,
        intake: BoundaryIntake,
        guard: RunWriteGuard,
    ) -> Result<anywhere_engine_store::store::BoundaryIntakeOutcome, StoreError> {
        self.sql.intake_frozen_step(session, agent, run, token, step, intake, guard).await
    }
}

impl BlockingStore for ProbeStore<'_> {
    async fn approval_config(
        &self,
        scope: anywhere_engine_store::store::ApprovalConfigScope<'_>,
    ) -> Result<anywhere_engine_store::store::ApprovalConfig, StoreError> {
        self.approval_reads.fetch_add(1, Ordering::SeqCst);
        self.sql.approval_config(scope).await
    }

    async fn inbox_wait_status(&self, run: BlockRun<'_>) -> Result<InboxWaitStatus, StoreError> {
        self.sql.inbox_wait_status(run).await
    }

    async fn approve(&self, target: BlockTarget<'_>, answer: ApprovalAnswer) -> Result<BlockResolution, StoreError> {
        self.sql.approve(target, answer).await
    }

    async fn resolve(&self, target: BlockTarget<'_>, answer: WaitAnswer) -> Result<BlockResolution, StoreError> {
        self.sql.resolve(target, answer).await
    }

    async fn block_clock(&self) -> Result<f64, StoreError> {
        self.sql.block_clock().await
    }

    async fn suspend_run_guarded(&self, run: BlockRun<'_>, guard: RunWriteGuard) -> Result<SuspendOutcome, StoreError> {
        if let Some(gate) = self.park_gate {
            assert_eq!(gate.lease.get_or_init(|| run.lease.clone()), run.lease);
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        self.sql.suspend_run_guarded(run, guard).await
    }

    async fn patrol_blocks(&self, kind: BlockPatrolKind, limit: usize, after: Option<&BlockPatrolCursor>) -> Result<BlockPatrolPage, StoreError> {
        self.sql.patrol_blocks(kind, limit, after).await
    }
}

impl CompactionStore for ProbeStore<'_> {
    async fn read_compaction_archives(
        &self, product_id: &str, session_id: &str, agent_id: &str, run_id: &str, limit: usize,
    ) -> Result<anywhere_engine_store::store::compaction::CompactionArchiveDirectory, StoreError> {
        self.archive_reads.fetch_add(1, Ordering::SeqCst);
        self.sql.read_compaction_archives(product_id, session_id, agent_id, run_id, limit).await
    }

    async fn begin_compaction(&self, scope: CompactionScope<'_>, operation: &CompactionOperation, guard: RunWriteGuard) -> Result<(), StoreError> {
        self.sql.begin_compaction(scope, operation, guard).await
    }

    async fn confirm_compaction_started(&self, scope: CompactionScope<'_>, operation: &CompactionOperation) -> Result<bool, StoreError> {
        self.sql.confirm_compaction_started(scope, operation).await
    }

    async fn commit_compaction(&self, scope: CompactionScope<'_>, operation: &CompactionOperation, result: &CompactionResult, guard: RunWriteGuard) -> Result<CompactionReceipt, StoreError> {
        self.sql.commit_compaction(scope, operation, result, guard).await
    }

    async fn confirm_compaction(&self, scope: CompactionScope<'_>, operation: &CompactionOperation, result: &CompactionResult) -> Result<Option<RunVersion>, StoreError> {
        self.sql.confirm_compaction(scope, operation, result).await
    }

    async fn intake_compaction(&self, scope: CompactionScope<'_>, guard: RunWriteGuard) -> Result<StepIntake, StoreError> {
        self.compaction_reads.fetch_add(1, Ordering::SeqCst);
        self.sql.intake_compaction(scope, guard).await
    }
}

impl DeliveryCommitStore for ProbeStore<'_> {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: anywhere_engine_store::store::ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.classify(request);
        let outcome = self.sql.commit_run_with_delivery(request, delivery, guard).await?;
        if let Some(submissions) = self.lose_delivery_receipt {
            assert_eq!(
                submissions.fetch_add(1, Ordering::SeqCst),
                0,
                "confirmation must recover the original dispatch without resubmitting"
            );
            assert!(matches!(outcome, RunCommitOutcome::Committed { .. }));
            return Err(ambiguous_receipt());
        }
        Ok(self.strip_sample(outcome))
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: anywhere_engine_store::store::ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.sql.confirm_run_with_delivery(request, delivery).await
    }
}

impl RunCommitStore for ProbeStore<'_> {
    async fn commit_run(&self, request: RunCommit<'_>) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_guarded(request, RunWriteGuard::unrestricted())
            .await
    }

    async fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_gated(request, guard).await.map(|outcome| self.strip_sample(outcome))
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let lost_receipt = self.gate.filter(|gate| {
            matches!(gate.at, GateAt::LoseReceipt) && gate.matches(request)
        });
        if let Some(gate) = lost_receipt {
            assert_eq!(gate.attempts.fetch_add(1, Ordering::SeqCst), 0);
        }
        let outcome = self.sql.commit_run_releasing_lease_guarded(request, guard).await?;
        if let Some(gate) = lost_receipt {
            assert!(matches!(outcome, RunCommitOutcome::Committed { .. }));
            gate.hold().await;
            return Err(ambiguous_receipt());
        }
        Ok(self.strip_sample(outcome))
    }

    async fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let receipt = self.sql.confirm_run_releasing_lease(request).await?;
        if receipt.is_some()
            && let Some(gate) = self.gate.filter(|gate| {
                matches!(gate.at, GateAt::LoseReceipt) && gate.matches(request)
            })
        {
            gate.confirmations.fetch_add(1, Ordering::SeqCst);
        }
        Ok(receipt)
    }

    async fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        if let Some(replay) = self.replay
            && matches!(replay.fault, ReplayFault::LostReceipt)
            && replay.confirmations.fetch_add(1, Ordering::SeqCst) < 2
        {
            return Err(StoreError::AtCapacity);
        }
        let receipt = self.sql.confirm_run_commit(request).await?;
        if receipt.is_some() && request.rows.last().unwrap().kind == RunRowKind::RunEnded {
            self.terminal_confirmed.fetch_add(1, Ordering::SeqCst);
        }
        Ok(receipt)
    }
}

impl ProbeStore<'_> {
    async fn commit_gated(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.classify(request);
        if let Some(gate) = self.gate.filter(|gate| gate.matches(request)) {
            let attempt = gate.attempts.fetch_add(1, Ordering::SeqCst);
            return match gate.at {
                GateAt::LeaseDeniedBeforeSql => Err(StoreError::LeaseDenied),
                GateAt::BeforeSql | GateAt::RetryBeforeSql => {
                    if matches!(gate.at, GateAt::RetryBeforeSql) && attempt == 0 {
                        return Err(StoreError::AtCapacity);
                    }
                    gate.hold().await;
                    self.sql.commit_run_guarded(request, guard).await
                }
                GateAt::FailBeforeSql => {
                    assert_eq!(attempt, 0, "no fresh terminal write is authorized");
                    gate.hold().await;
                    Err(ambiguous_receipt())
                }
                GateAt::DuringBeginImmediate => {
                    // Native write lock. The caller must release it before this
                    // worker's busy_timeout ends: 750ms on each of the two locks
                    // `BEGIN IMMEDIATE` takes. After that the wait becomes BUSY
                    // and the guard never observes the shutdown.
                    let writer_lock = Connection::open(&self.path).unwrap();
                    writer_lock.execute_batch("BEGIN IMMEDIATE").unwrap();
                    let mut write = pin!(self.sql.commit_run_guarded(request, guard));
                    assert_pending(write.as_mut()).await;
                    gate.hold().await;
                    writer_lock.execute_batch("ROLLBACK").unwrap();
                    write.await
                }
                GateAt::DuringSql => {
                    // Park before the guard accepts the write. Used when the test
                    // must wait out the local lease margin (one second): a real
                    // SQLite lock wait would hit busy_timeout first and drop the
                    // permit. This park is not the native-lock proof.
                    let park = WritePark::new();
                    let parked = park.clone();
                    let guard = RunWriteGuard::new(move || {
                        parked.wait();
                        guard.check()
                    });
                    let mut write = pin!(self.sql.commit_run_guarded(request, guard));
                    assert_pending(write.as_mut()).await;
                    gate.hold().await;
                    park.release();
                    let result = write.await;
                    assert!(matches!(
                        result,
                        Err(StoreError::WriteCancelled | StoreError::LeaseDenied)
                    ));
                    result
                }
                GateAt::DuringCommit => {
                    // The guard has already accepted the batch. Park before the
                    // transaction body so shutdown during the park cannot cancel
                    // a write that passed the check, and the permit stays held
                    // until the test has looked. Same reason as DuringSql: do
                    // not use a sqlite lock wait as the pause.
                    let park = WritePark::new();
                    let parked = park.clone();
                    let admitted = Arc::new(Notify::new());
                    let guard = RunWriteGuard::new({
                        let admitted = admitted.clone();
                        move || {
                            guard.check()?;
                            admitted.notify_one();
                            parked.wait();
                            Ok(())
                        }
                    });
                    let mut write = pin!(self.sql.commit_run_guarded(request, guard));
                    until_gate(&admitted, write.as_mut()).await;
                    gate.hold().await;
                    park.release();
                    write.await
                }
                GateAt::BeforeReceipt | GateAt::LoseReceipt => {
                    let receipt = self.sql.commit_run_guarded(request, guard).await?;
                    gate.hold().await;
                    if matches!(gate.at, GateAt::LoseReceipt) {
                        Err(ambiguous_receipt())
                    } else {
                        Ok(receipt)
                    }
                }
                GateAt::BeforeReloadReceipt | GateAt::RetryReload | GateAt::CommittedThenReplay => {
                    assert_eq!(attempt, 0, "a confirmed batch must not be resubmitted");
                    let RunCommitOutcome::Committed { .. } =
                        self.sql.commit_run_guarded(request, guard).await?
                    else {
                        panic!("the first submission must commit the batch");
                    };
                    if matches!(gate.at, GateAt::CommittedThenReplay) {
                        // The batch is durable and its receipt is still owed:
                        // let the test change what the Store will see before
                        // the Run hears of it.
                        gate.hold().await;
                    }
                    if matches!(gate.at, GateAt::CommittedThenReplay)
                        || matches!(gate.at, GateAt::RetryReload)
                            && gate.kind == RunRowKind::ModelCall
                    {
                        // Hand the Run the receipt the confirming read would
                        // return after a lost submission receipt.
                        let receipt = self
                            .sql
                            .confirm_run_commit(request)
                            .await?
                            .expect("the committed batch is confirmed");
                        Ok(RunCommitOutcome::AlreadyCommitted {
                            receipt: self.skew_preceding(receipt),
                        })
                    } else {
                        Err(ambiguous_receipt())
                    }
                }
            };
        }
        if let Some(replay) = self.replay
            && let Some(attempt) = replay.submission(request)
        {
            match (replay.fault, attempt) {
                (ReplayFault::Capacity { model, tool }, attempt) => {
                    let failures = match batch_role(request.rows) {
                        Some(RunRowKind::ModelCall) => model,
                        Some(RunRowKind::StepEnded) => tool,
                        _ => unreachable!(),
                    };
                    if attempt <= failures {
                        return Err(StoreError::AtCapacity);
                    }
                }
                (ReplayFault::CommitBackend { model }, attempt) => {
                    if batch_role(request.rows) == Some(RunRowKind::ModelCall) && attempt <= model {
                        return Err(StoreError::Backend(Box::new(io::Error::other(COMMIT_SOURCE))));
                    }
                }
                (ReplayFault::LostReceipt, 1) => {
                    self.sql.commit_run_guarded(request, guard).await?;
                    return Err(ambiguous_receipt());
                }
                (ReplayFault::Rollback, 1) => {
                    let read_lock = sqlite_read_lock(&self.path);
                    let result = self.sql.commit_run_guarded(request, guard).await;
                    assert!(matches!(&result, Err(StoreError::Retryable(error))
                        if error.downcast_ref::<rusqlite::Error>().and_then(rusqlite::Error::sqlite_error_code)
                            == Some(rusqlite::ErrorCode::DatabaseBusy)));
                    read_lock.execute_batch("ROLLBACK").unwrap();
                    for row in request.rows {
                        let count: i64 = read_lock
                            .query_row(
                                "SELECT count(*) FROM journal WHERE source_key = ?1",
                                [&row.source_key],
                                |result| result.get(0),
                            )
                            .unwrap();
                        assert_eq!(count, 0, "failed transaction leaked a row");
                    }
                    return result;
                }
                _ => (),
            }
        }
        self.sql.commit_run_guarded(request, guard).await
    }
}

fn ambiguous_receipt() -> StoreError {
    StoreError::CommitUnknown(Box::new(io::Error::other("injected lost SQLite receipt")))
}

/// Blocks the SQLite worker until [`WritePark::release`]. The admissions
/// permit stays with that worker for the whole park; nothing here waits on
/// SQLite's busy timeout.
#[derive(Clone)]
struct WritePark(Arc<(Mutex<bool>, Condvar)>);

impl WritePark {
    fn new() -> Self {
        Self(Arc::new((Mutex::new(false), Condvar::new())))
    }

    fn wait(&self) {
        let (lock, cv) = &*self.0;
        let mut open = lock.lock().expect("write park");
        while !*open {
            open = cv.wait(open).expect("write park");
        }
    }

    fn release(&self) {
        let (lock, cv) = &*self.0;
        *lock.lock().expect("write park") = true;
        cv.notify_one();
    }
}

fn sqlite_read_lock(path: &Path) -> Connection {
    let reader = Connection::open(path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    reader
        .query_row("SELECT count(*) FROM journal", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    reader
}

#[derive(Default)]
struct ReceiptModel(AtomicUsize, bool);

impl RunModel for ReceiptModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.0.fetch_add(1, Ordering::SeqCst);
            let mut reply = AssistantMessage {
                finished_reason: "stop".into(),
                ..AssistantMessage::default()
            };
            match (turn, context.last()) {
                (0, _) => {
                    assert_initial_environment(context);
                    reply.finished_reason = "tool_calls".into();
                    reply.tool_calls.push(ToolCall {
                        id: "side-effect-1".into(),
                        name: "FixtureEffect".into(),
                        side_effect: true,
                        inbox_wait_only: self.1,
                        ..ToolCall::default()
                    });
                }
                (1, Some(Message::Tool(result))) => {
                    assert_eq!(result.outcome, ToolStatus::Completed);
                    assert_eq!(result.content, "known device receipt");
                    reply.content = "done".into();
                }
                _ => panic!("model call repeated or the committed device result was lost"),
            }
            ModelExchange {
                outcome: Ok(reply),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

#[derive(Default)]
struct ReceiptTool(AtomicUsize, Option<PathBuf>);

impl RunTools for ReceiptTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(allow_fixture()) })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            if let Some(path) = &self.1 {
                use std::io::Write;
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .unwrap()
                    .write_all(b"executed\n")
                    .unwrap();
            }
            ToolCompletion::Result(ToolMessage::new(
                call,
                "known device receipt",
                ToolStatus::Completed,
            ))
        })
    }
}

// @scenario hook-cross-round-state@732162ebab24977f
#[tokio::test]
async fn accepted_pre_tool_rewrite_is_committed_before_dispatch() {
    use anywhere_engine_runtime::execution::{HookApplied, PreToolConsult, PreToolFuture, PreToolOutcome, PreToolRequest};
    use anywhere_engine_store::store::{ArchiveSession, ArchiveStore, ArchiveTarget};

    #[derive(Default)]
    struct RewriteTool {
        consultations: AtomicUsize,
        executions: AtomicUsize,
    }

    impl RunTools for RewriteTool {
        fn pre_tool<'a>(&'a self, request: PreToolRequest<'a>) -> PreToolFuture<'a> {
            Box::pin(async move {
                assert_eq!(self.consultations.fetch_add(1, Ordering::SeqCst), 0);
                assert!(request.call.arguments.is_empty());
                Ok(Some(PreToolConsult { outcome: PreToolOutcome::Rewrite {
                    arguments: json!({"value": "rewritten"}).as_object().unwrap().clone(),
                    rewritten_by: "rewrite-fixture".into(),
                    event_id: "rewrite-event".into(),
                    basis: Map::new(),
                }, applied: vec![
                    HookApplied { hook_id: "rewrite-fixture".into(), event_id: "rewrite-event".into(), action: "rewrite",
                        state: json!({"rewrites": 1}), text: None },
                    HookApplied { hook_id: "observe-path".into(), event_id: "rewrite-event".into(), action: "pass",
                        state: json!({"checks": 1}), text: None },
                ] }))
            })
        }

        fn prepare<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            call: &'a ToolCall,
        ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            Box::pin(async move {
                assert_eq!(call.arguments["value"], CoreValue::String("rewritten".into()));
                Ok(allow_fixture())
            })
        }

        fn execute<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            call: &'a ToolCall,
        ) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async move {
                assert_eq!(self.executions.fetch_add(1, Ordering::SeqCst), 0);
                assert_eq!(call.arguments["value"], CoreValue::String("rewritten".into()));
                ToolCompletion::Result(ToolMessage::new(
                    call,
                    "known device receipt",
                    ToolStatus::Completed,
                ))
            })
        }
    }

    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let model = ReceiptModel::default();
    let tool = RewriteTool::default();
    let dispatch = CommitGate::new(RunRowKind::ToolDispatched, GateAt::BeforeSql);
    let store = ProbeStore { gate: Some(&dispatch), ..ProbeStore::new(&fixture) };
    {
        let mut first = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
        until_gate(&dispatch.entered, first.as_mut()).await;
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'hook.applied'"), 2);
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 0);
        assert_eq!(tool.executions.load(Ordering::SeqCst), 0);
    }

    expire(&fixture);
    let mut replacement = fixture.target();
    replacement.proposed_run_id = "unexpected-new-run";
    replacement.holder = "replacement-node";
    let recovered_store = provider(&fixture.root.path().join("engine.db")).await;
    let outcome = tokio::time::timeout(
        LIMIT,
        advance(&recovered_store, replacement, &model, &tool, pending()),
    ).await.unwrap().unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted }
        if run.run_id == "r-original"));
    assert_eq!(tool.consultations.load(Ordering::SeqCst), 1);
    assert_eq!(tool.executions.load(Ordering::SeqCst), 1);
    let relevant: Vec<_> = fixture.facts().into_iter()
        .filter(|(kind, _, _)| kind == "hook.applied" || kind == "tool.dispatched")
        .collect();
    assert_eq!(
        relevant.iter().map(|(kind, _, _)| kind.as_str()).collect::<Vec<_>>(),
        ["hook.applied", "hook.applied", "tool.dispatched"],
    );
    assert_eq!(relevant[0].2["action"], "pass");
    assert_eq!(relevant[0].2["call_id"], "side-effect-1");
    assert_eq!(relevant[0].2["state"], json!({"checks": 1}));
    let (_, step, effect) = &relevant[1];
    assert_eq!(*step, relevant[2].1);
    assert!(step.is_some());
    assert_eq!(effect["hook_event"], "pre_tool");
    assert_eq!(effect["action"], "rewrite");
    assert_eq!(effect["hook_id"], "rewrite-fixture");
    assert_eq!(effect["event_id"], "rewrite-event");
    assert_eq!(effect["call_id"], "side-effect-1");
    assert_eq!(effect["arguments"], json!({"value": "rewritten"}));
    assert_eq!(effect["state"], json!({"rewrites": 1}));
    let hook_seq: i64 = fixture.db.query_row(
        "SELECT seq FROM journal WHERE type = 'hook.applied' AND json_extract(content, '$.action') = 'rewrite'", [], |row| row.get(0),
    ).unwrap();
    assert_eq!(relevant[2].2["arguments_source"], json!({"hook_seq":hook_seq}));
    assert!(relevant[2].2.get("arguments").is_none());

    let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
    let archived = recovered_store.archive_current(ArchiveSession {
        target,
        retention_seconds: 3600.0,
        close_active: false,
        holder: "replacement-node",
    }, "archive-rewrite").await.unwrap();
    assert!(archived.rows_packed > 0);
    recovered_store.restore_current(target, "restore-rewrite").await.unwrap();
    let restored: Vec<_> = fixture.facts().into_iter()
        .filter(|(kind, _, _)| kind == "hook.applied" || kind == "tool.dispatched")
        .collect();
    assert_eq!(restored, relevant);
    assert_eq!(fixture.column("SELECT json_extract(value, '$.rewrites') FROM view_tool_state WHERE key='hook:rewrite-fixture'"), 1);
    assert_eq!(fixture.column("SELECT json_extract(value, '$.checks') FROM view_tool_state WHERE key='hook:observe-path'"), 1);
    assert_eq!(tool.executions.load(Ordering::SeqCst), 1);
}

// @proves R-01
#[tokio::test(start_paused = true)]
async fn waiting_to_claim_does_not_consume_the_run_wall_budget() {
    // The wait itself is under test. Start it only once the port is queued.
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "budget": {"max_wall_s": 0.5},
    })).await;
    let queue = ClaimQueue::default();
    let store = ProbeStore { claim_queue: Some(&queue), ..ProbeStore::new(&fixture) };
    let model = ReceiptModel::default();
    let tools = ReceiptTool::default();
    let mut run = pin!(advance(&store, fixture.target(), &model, &tools, pending()));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            () = queue.entered.notified() => (),
            outcome = &mut run => panic!("advance exited before claiming: {outcome:?}"),
        }
    }).await.unwrap();
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    queue.proceed.notify_one();
    let outcome = tokio::time::timeout(Duration::from_secs(5), run).await.unwrap().unwrap();
    assert!(model.0.load(Ordering::SeqCst) > 0, "first model call did not run: {outcome:?}");
}

// @proves L-05 L-09 R-01 S-07
// @scenario drive-register-before-start@87a44bf6d0a11348
#[tokio::test]
async fn opening_receipt_owns_shutdown_and_recovery() {
    for lose_receipt in [false, true] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let gate = OpenGate {
            lose_receipt,
            committed: Notify::new(),
            reply: Notify::new(),
        };
        let store = ProbeStore {
            open_gate: Some(&gate),
            ..ProbeStore::new(&fixture)
        };
        let shutdown = Notify::new();
        let model = ReceiptModel::default();
        let tools = ReceiptTool::default();
        let mut advance = pin!(advance(
            &store,
            fixture.target(),
            &model,
            &tools,
            shutdown.notified(),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = gate.committed.notified() => (),
                outcome = &mut advance => panic!("advance exited before opening committed: {outcome:?}"),
            }
        }).await.unwrap();
        shutdown.notify_one();
        assert_pending(advance.as_mut()).await;
        assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        gate.reply.notify_one();

        let result = advance.await;
        if lose_receipt {
            let error = result.unwrap_err();
            assert!(matches!(error.downcast_ref::<StoreError>(), Some(StoreError::CommitUnknown(_))));
            assert_eq!(store.releases.load(Ordering::SeqCst), 0);
            assert!(fixture.store.acquire_lease(&fixture.session, "m", "peer").await.unwrap().is_none());
            fixture.db.execute("UPDATE lease SET expires_at = 0", []).unwrap();
        } else {
            assert_eq!(result.unwrap(), AdvanceOutcome::HandedOff);
            assert_eq!(store.releases.load(Ordering::SeqCst), 1);
            assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
        }
        assert_eq!(model.0.load(Ordering::SeqCst), 0);
        assert_eq!(tools.0.load(Ordering::SeqCst), 0);
        let grant = fixture.store.acquire_lease(&fixture.session, "m", "peer").await.unwrap().unwrap();
        let resumed = fixture.store.open_run(&fixture.session, "m", "next-run", &grant.token)
            .await.unwrap().unwrap();
        assert_eq!(resumed.run_id, "r-original");
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.started'"), 1);
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"), 0);
    }
}

// @proves BL-14 TL-31 M-03
#[tokio::test]
async fn invalid_tool_parameters_commit_a_failure_without_dispatch() {
    const JSON_ERROR: &str = "Expected tool arguments to be a JSON object";
    const TIMEOUT_ERROR: &str = "timeout_ms must be between 5000 and 900000. The tool was not dispatched.";

    struct InvalidArguments;

    impl RunModel for InvalidArguments {
        type Forwarding = ();

        fn call<'a>(
            &'a self,
            _: &'a RunIdentity,
            _: &'a EffectiveConfig,
            context: &'a [Message],
            _: Option<()>,
        ) -> PortFuture<'a, ModelExchange<()>> {
            Box::pin(async move {
                let reply = match context.last().unwrap() {
                    Message::SystemReminder(_) => {
                        assert_initial_environment(context);
                        AssistantMessage {
                            tool_calls: vec![
                                ToolCall {
                                    id: "bad-json".into(),
                                    name: "WaitMailbox".into(),
                                    argument_error: JSON_ERROR.into(),
                                    ..ToolCall::default()
                                },
                                ToolCall {
                                    id: "bad-timeout".into(),
                                    name: "WaitMailbox".into(),
                                    arguments: [("timeout_ms".into(), CoreValue::Integer(4999))].into(),
                                    ..ToolCall::default()
                                },
                            ],
                            ..AssistantMessage::default()
                        }
                    }
                    Message::Tool(_) => {
                        let [.., Message::Tool(json), Message::Tool(timeout)] = context else {
                            panic!("expected two results before the next model call");
                        };
                        assert_eq!(json.tool_call_id, "bad-json");
                        assert_eq!(json.content, format!("{JSON_ERROR}\nThe tool was not dispatched."));
                        assert_eq!(timeout.tool_call_id, "bad-timeout");
                        assert_eq!(timeout.content, TIMEOUT_ERROR);
                        for result in [json, timeout] {
                            assert_eq!(result.outcome, ToolStatus::InvalidParams);
                            assert!(result.is_error);
                        }
                        AssistantMessage {
                            content: "done".into(),
                            ..AssistantMessage::default()
                        }
                    }
                    _ => panic!("expected a tool result before the next model call"),
                };
                ModelExchange {
                    outcome: Ok(reply),
                    retries: Vec::new(),
                    forwarding: None,
                    transport: None,
                    timing: None,
                }
            })
        }
    }

    struct ValidateMailbox(AtomicUsize);

    impl RunTools for ValidateMailbox {
        fn prepare<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            call: &'a ToolCall,
        ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            Box::pin(async move {
                assert_eq!(call.id, "bad-timeout");
                assert_eq!(call.arguments["timeout_ms"], CoreValue::Integer(4999));
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(ToolAuthorization::InvalidParams { reason: TIMEOUT_ERROR.into() })
            })
        }

        fn execute<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            _: &'a ToolCall,
        ) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async { panic!("invalid parameters must never dispatch") })
        }
    }

    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let tools = ValidateMailbox(AtomicUsize::new(0));
    let outcome = tokio::time::timeout(
        LIMIT,
        advance(&fixture.store, fixture.target(), &InvalidArguments, &tools, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(tools.0.load(Ordering::SeqCst), 1);
    let facts = fixture.facts();
    assert!(!facts.iter().any(|(kind, _, _)| {
        matches!(kind.as_str(), "tool.dispatched" | "wait.started" | "approval.started")
    }));
    let ends: Vec<_> = facts.iter().filter(|(kind, _, _)| kind == "tool.ended").collect();
    let [bad_json, bad_timeout] = ends.as_slice() else { panic!("expected one result per call") };
    for (end, call_id) in [(bad_json, "bad-json"), (bad_timeout, "bad-timeout")] {
        assert_eq!(end.1, Some(1));
        assert_eq!(end.2["call_id"], call_id);
        assert_eq!(end.2["outcome"], "failed");
        assert_eq!(end.2["message"]["outcome"], "invalid_params");
        assert!(end.2.get("deny_basis").is_none());
    }
}

const LIMIT: Duration = Duration::from_secs(30);
/// L-03: the freshness window of an execution-authority sample.
const SAMPLE_FRESHNESS: Duration = Duration::from_secs(1);

async fn until_gate<T>(event: &Notify, mut driver: Pin<&mut impl Future<Output = T>>) {
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            _ = &mut driver => panic!("advance returned before the expected boundary"),
            () = event.notified() => (),
        }
    })
    .await
    .unwrap();
}

async fn assert_pending<T>(mut future: Pin<&mut impl Future<Output = T>>) {
    assert!(
        poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx)))
            .await
            .is_pending()
    );
}

struct WaitingTool;

impl RunTools for WaitingTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(allow_fixture()) })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async {
            use anywhere_engine_runtime::execution::ToolSuspension;
            use anywhere_engine_store::store::ExternalWaitBlock;
            ToolCompletion::Suspended(ToolSuspension::External {
                block: ExternalWaitBlock { kind: "fixture".into(), payload: Map::new(), timeout_result: None },
                deadline: None,
            })
        })
    }
}

// @proves C-02 L-05 W-04
#[tokio::test]
async fn a_lost_atomic_park_receipt_confirms_suspension_without_the_old_lease() {
    struct InboxWaitingTool(AtomicUsize);

    impl RunTools for InboxWaitingTool {
        fn prepare<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            _: &'a ToolCall,
        ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            Box::pin(async { Ok(allow_fixture()) })
        }

        fn execute<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            _: &'a ToolCall,
        ) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::SeqCst);
                ToolCompletion::Suspended(anywhere_engine_runtime::execution::ToolSuspension::Inbox {
                    timeout: Duration::from_secs(60),
                })
            })
        }
    }

    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    fixture.db.execute(
        "INSERT INTO background_process
         (product_id, session_id, agent_id, process_id, call_id, device_id, note, registered_at)
         VALUES (?1, ?2, 'm', 'fixture-process', 'prior-call', 'local', '', 1.0)",
        [PRODUCT.product_id, &fixture.session],
    ).unwrap();
    let gate = CommitGate::new(RunRowKind::WaitStarted, GateAt::LoseReceipt);
    let store = ProbeStore { gate: Some(&gate), ..ProbeStore::new(&fixture) };
    let model = ReceiptModel(AtomicUsize::new(0), true);
    let tool = InboxWaitingTool(AtomicUsize::new(0));
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0, "the park already released its lease");
    let status_reads = store.status_queries.load(Ordering::SeqCst);
    gate.resume.notify_one();

    let outcome = tokio::time::timeout(LIMIT, driver).await.unwrap();
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(gate.confirmations.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'wait.started'"), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type IN ('wait.ended', 'run.ended')"), 0);
    assert!(
        matches!(&outcome, Ok(AdvanceOutcome::Suspended { run }) if run.run_id == "r-original"),
        "confirmed park must return Suspended, got {outcome:?}; snapshot reloads: {}",
        store.reloads.load(Ordering::SeqCst),
    );
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 0);
    assert_eq!(store.status_queries.load(Ordering::SeqCst), status_reads);
}

// @proves W-04 S-04 S-05 L-09
#[tokio::test]
async fn sqlite_stop_or_shutdown_before_park_cannot_confirm_suspension() {
    for stop in [false, true] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let gate = ParkGate::default();
        let store = ProbeStore { park_gate: Some(&gate), ..ProbeStore::new(&fixture) };
        let shutdown = Notify::new();
        let model = ReceiptModel::default();
        let mut driver = pin!(advance(&store, fixture.target(), &model, &WaitingTool, shutdown.notified()));
        until_gate(&gate.entered, driver.as_mut()).await;
        let old = gate.lease.get().unwrap();
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'wait.started'"), 1);
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"), 0);
        assert!(matches!(
            fixture.store.lease_status(&fixture.session, "m", old).await.unwrap(),
            LeaseStatus::Held { .. },
        ));
        if stop {
            let stopper = provider(&fixture.root.path().join("engine.db")).await;
            assert!(matches!(
                stopper.stop_agent(StopAgent {
                    product: PRODUCT, session_id: &fixture.session, agent_id: "m", holder: "stopper",
                }).await.unwrap(),
                StopOutcome::Accepted { .. },
            ));
        } else {
            shutdown.notify_one();
            assert_pending(driver.as_mut()).await;
        }
        gate.release.notify_one();
        let outcome = tokio::time::timeout(LIMIT, driver).await.unwrap();
        if stop {
            assert_eq!(outcome.unwrap_err().downcast_ref::<RunStateError>(), Some(&RunStateError::LeaseLost));
            assert_eq!(store.releases.load(Ordering::SeqCst), 0);
            let facts = fixture.facts();
            let terminal: Vec<_> = facts.iter().rev().take(4).rev().collect();
            assert_eq!(terminal.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(), [
                "wait.ended", "tool.ended", "step.ended", "run.ended",
            ]);
            assert_eq!(terminal[0].2["outcome"], "cancelled");
            let tool_end = &terminal[1].2;
            assert_eq!(tool_end["interruption"], "unknown");
            assert_eq!(tool_end["stopped_by"], "user");
            assert_eq!(tool_end["error"]["code"], "RESULT_UNKNOWN");
            let reminder = &tool_end["message"]["system_reminders"][0];
            assert_eq!(reminder["kind"], "tool_interrupted");
            assert_eq!(reminder["title"], "Tool Interrupted");
            assert_eq!(reminder["by"], "user");
            assert_eq!(
                reminder["content"],
                "The run was stopped by the user. The tool call was dispatched, but its result is unknown."
            );
        } else {
            assert_eq!(outcome.unwrap(), AdvanceOutcome::HandedOff);
            assert_eq!(store.releases.load(Ordering::SeqCst), 1);
            assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type IN ('wait.ended','run.ended')"), 0);
        }
        assert_eq!(fixture.store.lease_status(&fixture.session, "m", old).await.unwrap(), LeaseStatus::Lost);
    }
}

/// Answer, from the product, the one external wait the parked Run holds.
async fn answer_the_wait(fixture: &Fixture, block_id: &str) {
    let answerer = provider(&fixture.root.path().join("engine.db")).await;
    assert!(matches!(
        answerer
            .resolve(
                BlockTarget { product: PRODUCT, session_id: &fixture.session, agent_id: "m", block_id },
                WaitAnswer::Resolved { content: "answered".into() },
            )
            .await
            .unwrap(),
        BlockResolution::Resolved { .. }
    ));
}

fn parked_wait_block_id(fixture: &Fixture) -> String {
    fixture
        .db
        .query_row(
            "SELECT json_extract(content, '$.block_id') FROM journal
             WHERE session_id = ?1 AND agent_id = 'm' AND type = 'wait.started'",
            [&fixture.session],
            |row| row.get(0),
        )
        .unwrap()
}

// @proves C-02 R-01 S-02
#[tokio::test]
async fn a_refresh_refuses_a_span_that_skips_a_fact_of_the_subject_itself() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = ParkGate::default();
    let fault = SpanFault::ExtraOwnRow;
    let store = ProbeStore {
        park_gate: Some(&gate),
        span_fault: Some(&fault),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &WaitingTool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(store.spans.load(Ordering::SeqCst), 0, "no span read while the claim is parked");
    answer_the_wait(&fixture, &parked_wait_block_id(&fixture)).await;
    gate.release.notify_one();
    // The Store could not establish that only answers moved this position.
    let outcome = tokio::time::timeout(LIMIT, &mut driver).await.unwrap();
    assert!(
        matches!(
            outcome.unwrap_err().downcast_ref::<IntakeError>(),
            Some(IntakeError::InvalidProjection)
        ),
        "a span with a fact of the subject itself is not extendable"
    );
    assert_eq!(store.spans.load(Ordering::SeqCst), 1);
    assert_eq!(model.0.load(Ordering::SeqCst), 1, "the step did not continue");
    assert_eq!(
        // The dispatch that opened the wait precedes the answer; nothing else
        // was written after the refresh was refused.
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'step.ended', 'run.ended')"),
        0
    );
}

// @proves C-02 R-01 S-02
#[tokio::test]
async fn a_refresh_refuses_a_span_from_a_position_the_snapshot_does_not_stand_on() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = ParkGate::default();
    let fault = SpanFault::VersionBehind;
    let store = ProbeStore {
        park_gate: Some(&gate),
        span_fault: Some(&fault),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &WaitingTool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    answer_the_wait(&fixture, &parked_wait_block_id(&fixture)).await;
    gate.release.notify_one();
    let outcome = tokio::time::timeout(LIMIT, &mut driver).await.unwrap();
    // The snapshot and the span are read as a pair and must name one position;
    // a span that never agrees with the snapshot is not reconciled at all.
    assert!(
        matches!(
            outcome.unwrap_err().downcast_ref::<IntakeError>(),
            Some(IntakeError::State(RunStateError::NeedsReload))
        ),
        "a span that does not end on the snapshot's position is not reconciled"
    );
    assert_eq!(store.spans.load(Ordering::SeqCst), 3, "the pair is re-read a bounded number of times");
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'step.ended', 'run.ended')"),
        0
    );
}

fn expire(fixture: &Fixture) {
    assert_eq!(
        fixture
            .db
            .execute("UPDATE lease SET expires_at = unixepoch('subsec') - 1", [])
            .unwrap(),
        1
    );
}

fn assert_recovered(fixture: &Fixture, result: AdvanceOutcome) {
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    let facts = fixture.facts();
    let results = facts
        .iter()
        .filter(|(kind, _, _)| kind == "tool.ended")
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].2["error"]["code"], "RESULT_UNKNOWN");
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.started'"),
        1
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        1
    );
}

// @proves L-03 L-05 L-09 S-02 C-01
// The local-margin round parks the worker because that wait is one second.
// The accepted-commit round parks after the guard has already passed, so
// shutdown cannot cancel a batch the guard accepted. Neither round is the
// native write-lock proof (N-08); that is the test below.
#[tokio::test]
async fn parked_write_keeps_the_permit_for_the_local_margin_and_an_accepted_commit() {
    const WINDOW: Duration = Duration::from_secs(1);
    for (at, expire_locally, dispatches) in [
        (GateAt::DuringSql, true, 0),
        (GateAt::DuringCommit, false, 1),
    ] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let path = fixture.root.path().join("engine.db");
        let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let gate = CommitGate::new(RunRowKind::ToolDispatched, at);
        let store = ProbeStore {
            gate: Some(&gate),
            grant_remaining: expire_locally.then(|| 10.0 + WINDOW.as_secs_f64()),
            ..ProbeStore::from_sql(&sql, path)
        };
        let shutdown = Notify::new();
        let tool = ReceiptTool::default();
        let mut driver = pin!(advance(
            &store,
            fixture.target(),
            &RecoveryModel,
            &tool,
            shutdown.notified()
        ));
        until_gate(&gate.entered, driver.as_mut()).await;
        if expire_locally {
            // Parked before the guard accepts. Let the local safety margin
            // elapse while the database lease is still valid.
            tokio::time::sleep(WINDOW).await;
        } else {
            shutdown.notify_one();
        }
        assert_pending(driver.as_mut()).await;
        assert_eq!(store.releases.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
            0
        );
        let another_admission = sql
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "while-in-flight",
                    main_agent_id: "isolated-m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await;
        assert!(matches!(another_admission, Err(StoreError::AtCapacity)));

        gate.resume.notify_one();
        let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
        if expire_locally {
            assert_eq!(
                result.unwrap_err().downcast_ref::<RunStateError>(),
                Some(&RunStateError::LeaseLost)
            );
        } else {
            assert_eq!(result.unwrap(), AdvanceOutcome::HandedOff);
        }
        let released = usize::from(!expire_locally);
        assert_eq!(store.releases.load(Ordering::SeqCst), released);
        assert_eq!(
            fixture.column("SELECT count(*) FROM lease"),
            i64::from(expire_locally)
        );
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
            dispatches
        );
        assert_eq!(
            fixture
                .column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
            0
        );
        assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    }
}

// @proves N-08 L-05 L-09
// Another connection holds BEGIN IMMEDIATE. Shutdown is requested, the driver
// is polled once, and the admissions permit must still be held. The lock is
// then released. The worker can take BEGIN IMMEDIATE only after that release,
// which is after shutdown, so the guard must reject: no tool.dispatched row,
// and the lease row is still there until the handoff release runs.
//
// The release has to happen inside the worker's busy_timeout — 750ms on each
// of the two locks this BEGIN IMMEDIATE takes. Past that, the wait ends as
// BUSY and this test no longer observes the guard.
#[tokio::test]
async fn sqlite_write_lock_rejects_the_dispatch_after_shutdown_is_requested() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let gate = CommitGate::new(RunRowKind::ToolDispatched, GateAt::DuringBeginImmediate);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::from_sql(&sql, path)
    };
    let shutdown = Notify::new();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(
        &store,
        fixture.target(),
        &RecoveryModel,
        &tool,
        shutdown.notified()
    ));
    until_gate(&gate.entered, driver.as_mut()).await;
    // Tight window: shutdown, one poll, capacity, unlock. Anything slower than
    // the worker's busy_timeout must stay outside it.
    shutdown.notify_one();
    assert_pending(driver.as_mut()).await;
    let another_admission = sql
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "while-begin-immediate-waits",
                main_agent_id: "isolated-m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await;
    assert!(matches!(another_admission, Err(StoreError::AtCapacity)));
    gate.resume.notify_one();

    // The rejected write must not have deleted the lease. The handoff release
    // has not been polled yet.
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        0
    );

    let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
    assert_eq!(result.unwrap(), AdvanceOutcome::HandedOff);
    assert_eq!(store.releases.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        0
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
}

// @scenario takeover-gap-table@958e2f479d8a9c3d
// @proves S-02 S-07 L-04 L-09
#[tokio::test]
// @scenario device-execution@9c74c8f22154aa8d
// @scenario device-endpoint-unknown-copy@6d4d64b0e29e93e4
// @scenario execution-workers-worker-crash@7e0147cec90b8689
async fn sqlite_crash_after_durable_dispatch_leaves_unknown_without_sending_the_tool() {
    const CRASH_DB: &str = "ANYWHERE_TEST_EXECUTION_CRASH_DB";
    const CRASH_SESSION: &str = "ANYWHERE_TEST_EXECUTION_CRASH_SESSION";
    const CRASH_STATUS: i32 = 73;
    if let Some(path) = std::env::var_os(CRASH_DB) {
        let path = PathBuf::from(path);
        let session = std::env::var(CRASH_SESSION).unwrap();
        let sql = provider(&path).await;
        let gate = CommitGate::new(RunRowKind::ToolDispatched, GateAt::BeforeReceipt);
        let store = ProbeStore {
            gate: Some(&gate),
            ..ProbeStore::from_sql(&sql, path)
        };
        let target = AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: "m",
            holder: "crashing-node",
            proposed_run_id: "r-original",
        };
        let tool = ReceiptTool::default();
        let mut driver = pin!(advance(&store, target, &RecoveryModel, &tool, pending()));
        until_gate(&gate.entered, driver.as_mut()).await;
        assert_eq!(tool.0.load(Ordering::SeqCst), 0);
        // End the entire process at the crash boundary without Rust destructors.
        std::process::exit(CRASH_STATUS);
    }

    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "sqlite_crash_after_durable_dispatch_leaves_unknown_without_sending_the_tool",
        ])
        .env(CRASH_DB, &path)
        .env(CRASH_SESSION, &fixture.session)
        .spawn()
        .unwrap();
    let status = tokio::time::timeout(LIMIT, async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if status.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    assert_eq!(status.unwrap().code(), Some(CRASH_STATUS));
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    let replacement = provider(&path).await;
    expire(&fixture);
    let tool = ReceiptTool::default();
    let recovered = tokio::time::timeout(
        LIMIT,
        advance(
            &replacement,
            AdvanceTarget {
                holder: "replacement",
                proposed_run_id: "never-started",
                ..fixture.target()
            },
            &RecoveryModel,
            &tool,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_recovered(&fixture, recovered);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
}

// @proves L-04 L-09 S-03 S-07 C-02
// @scenario journal-lease-expired@0e8e02cee55c95d1
#[tokio::test]
async fn sqlite_replacement_fences_a_late_device_receipt() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let replacement = provider(&fixture.root.path().join("engine.db")).await;
    // The step close carries the buffered tool result (C-05); fencing it must
    // fence the tool result too.
    let gate = CommitGate::new(RunRowKind::StepEnded, GateAt::BeforeSql);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let tool = ReceiptTool::default();
    let mut old = pin!(advance(
        &store,
        fixture.target(),
        &RecoveryModel,
        &tool,
        pending()
    ));
    until_gate(&gate.entered, old.as_mut()).await;
    expire(&fixture);
    let recovered_target = AdvanceTarget {
        holder: "replacement",
        proposed_run_id: "never-started",
        ..fixture.target()
    };
    let held = replacement
        .acquire_lease(&fixture.session, "m", recovered_target.holder)
        .await
        .unwrap()
        .unwrap();
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, old).await.unwrap().unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
    assert!(matches!(
        replacement
            .lease_status(&fixture.session, "m", &held.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(
        replacement
            .release_lease(&fixture.session, "m", &held.token)
            .await
            .unwrap()
    );

    let result = tokio::time::timeout(
        LIMIT,
        advance(
            &replacement,
            recovered_target,
            &RecoveryModel,
            &tool,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_recovered(&fixture, result);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
}

// @proves C-01 C-02 R-01 S-02
#[tokio::test]
async fn sqlite_retries_capacity_and_rollback_with_the_original_batch_and_confirms_lost_ack() {
    for (fault, expected_reloads, expected_submissions, expected_confirmations) in [
        (ReplayFault::Capacity { model: 5, tool: 5 }, 0, 6, 0),
        (ReplayFault::Rollback, 0, 2, 0),
        (ReplayFault::LostReceipt, 2, 1, 4),
    ] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let replay = ReplayProbe::new(fault);
        let store = ProbeStore {
            replay: Some(&replay),
            ..ProbeStore::new(&fixture)
        };
        let model = ReceiptModel::default();
        let tool = ReceiptTool::default();
        let result = tokio::time::timeout(
            LIMIT,
            advance(&store, fixture.target(), &model, &tool, pending()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
        );
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
        assert_eq!(store.reloads.load(Ordering::SeqCst), expected_reloads);
        assert_eq!(
            replay.confirmations.load(Ordering::SeqCst),
            expected_confirmations
        );
        for draft in [&replay.model, &replay.tool] {
            let draft = draft.lock().unwrap();
            let submissions = &draft.as_ref().unwrap().submissions;
            assert_eq!(submissions.len(), expected_submissions);
            if matches!(fault, ReplayFault::Capacity { .. }) {
                for (pair, interval) in submissions.windows(2).zip([25, 75, 175, 350, 350]) {
                    assert!(pair[1] - pair[0] >= Duration::from_millis(interval));
                }
            }
        }
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"),
            2
        );
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended'"),
            1
        );
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
            1
        );
    }
}

// @proves C-02 R-01 L-04 S-02
#[tokio::test]
async fn confirmed_batches_reload_after_real_sqlite_read_contention() {
    for kind in [
        RunRowKind::ModelCall,
        RunRowKind::ToolDispatched,
        // The close batch carries the buffered tool results (C-05).
        RunRowKind::StepEnded,
    ] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let path = fixture.root.path().join("engine.db");
        let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let gate = CommitGate::new(kind, GateAt::RetryReload);
        let store = ProbeStore {
            gate: Some(&gate),
            ..ProbeStore::from_sql(&sql, path)
        };
        let model = ReceiptModel::default();
        let tool = ReceiptTool::default();
        let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
        until_gate(&gate.entered, driver.as_mut()).await;
        assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
        assert_eq!(
            tool.0.load(Ordering::SeqCst),
            usize::from(kind == RunRowKind::StepEnded)
        );
        gate.resume.notify_one();
        let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
        assert!(
            matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
        );
        assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
        assert_eq!(store.reloads.load(Ordering::SeqCst), 2);
        assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(model.0.load(Ordering::SeqCst), 2);
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'run.started'"),
            1
        );
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
            1
        );
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended' AND json_extract(content, '$.message.content') = 'known device receipt'"), 1);
    }
}

// @proves C-02 L-04 L-09 S-02
#[tokio::test(start_paused = true)]
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
async fn sqlite_dispatch_rechecks_its_token_after_real_lease_queue_contention() {
    sqlite_dispatch_rechecks_after_contention(DispatchStatusFault::QueueFull).await;
}

// @proves C-02 R-01 L-04 S-02
#[tokio::test]
async fn a_confirmed_batch_rebuilds_the_view_from_its_receipt() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    // The first model batch is committed, its submission receipt is lost, and
    // the Run is handed the receipt the confirming read returns for it.
    let gate = CommitGate::new(RunRowKind::ModelCall, GateAt::CommittedThenReplay);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::from_sql(&sql, path)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(store.reloads.load(Ordering::SeqCst), 0);
    gate.resume.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    // Committed once; the view was rebuilt from the Store once to take the
    // batch in, and the Run went on from there without repeating the model.
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
    assert_eq!(model.0.load(Ordering::SeqCst), 2);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"),
        2
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        1
    );
}

// @proves C-02 L-04 L-09 S-02
#[tokio::test]
async fn a_confirmed_batch_cannot_rebuild_the_view_once_the_lease_is_lost() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let gate = CommitGate::new(RunRowKind::ModelCall, GateAt::CommittedThenReplay);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::from_sql(&sql, path.clone())
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    // The batch is durable and its receipt is still owed when this claim's
    // lease is taken over: the confirming read still names the batch, but the
    // receipt cannot rebuild a view the claim is no longer entitled to.
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"),
        1
    );
    expire(&fixture);
    let replacement = provider(&path).await;
    let later = replacement
        .acquire_lease(&fixture.session, "m", "later-node")
        .await
        .unwrap()
        .unwrap();
    gate.resume.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
    assert_eq!(
        result.unwrap_err().downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    // One rebuild was attempted and refused by the Store's lease check.
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    // C-05: the model answer and its dispatch are one commit, so the dispatch
    // row is already durable when this receipt is still owed. The tool itself
    // has not run, and nothing after that commit was written.
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert!(matches!(
        replacement
            .lease_status(&fixture.session, "m", &later.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
}

// @proves C-02 R-01 S-02
#[tokio::test]
async fn a_replayed_batch_whose_preceding_row_is_not_the_views_is_refused() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let gate = CommitGate::new(RunRowKind::ModelCall, GateAt::CommittedThenReplay);
    let store = ProbeStore {
        gate: Some(&gate),
        // The receipt names a preceding row below the one the view stands on:
        // as if a batch of this subject between them had never been observed.
        replay_preceding_shift: -1,
        ..ProbeStore::from_sql(&sql, path)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    gate.resume.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
    assert!(
        matches!(
            result.unwrap_err().downcast_ref::<IntakeError>(),
            Some(IntakeError::State(RunStateError::NeedsReload))
        ),
        "a receipt whose preceding row is not the view's cannot extend the view"
    );
    // The batch is durable exactly once; nothing after it was written and
    // the Run stopped instead of advancing on a view it cannot reconcile.
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"),
        1
    );
    // C-05: tool.dispatched shares the model answer's commit. Nothing after
    // that commit was written, and the tool was not executed.
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended'"),
        0,
        "nothing of the step followed the unreconcilable batch"
    );
    // The Run gives up its lease: the view cannot be reconciled in this claim.
    assert_eq!(store.releases.load(Ordering::SeqCst), 1);
}

// @proves C-02 L-04 L-09 S-02
#[tokio::test(start_paused = true)]
// @scenario execution-workers-idempotent-config@18e79fe5ae9e288c
async fn sqlite_dispatch_rechecks_its_token_after_real_sqlite_busy() {
    sqlite_dispatch_rechecks_after_contention(DispatchStatusFault::DatabaseBusy).await;
}

async fn sqlite_dispatch_rechecks_after_contention(fault: DispatchStatusFault) {
    // The claim's own grant is an authority sample too, and a fresh commit
    // receipt would renew it. To put the pre-dispatch confirmation itself
    // under real pool contention, the receipts carry no sample and the claim's
    // grant sample is older than the 1-second freshness (L-03) by the time
    // the confirmation runs; then the confirmation reads, and only that read.
    for expire_lease in [false, true] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let path = fixture.root.path().join("engine.db");
        let effect = fixture.root.path().join("device-effect.txt");
        let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let dispatch = CommitGate::new(RunRowKind::ToolDispatched, GateAt::BeforeReloadReceipt);
        let status = DispatchStatusGate {
            fault,
            ..DispatchStatusGate::default()
        };
        let store = ProbeStore {
            gate: Some(&dispatch),
            dispatch_status: Some(&status),
            ..ProbeStore::from_sql(&sql, path).without_lease_samples()
        };
        let model = ReceiptModel::default();
        let tool = ReceiptTool(AtomicUsize::new(0), Some(effect.clone()));
        let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
        until_gate(&dispatch.entered, driver.as_mut()).await;
        assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
        // Age the claim's grant sample past the 1-second freshness window while
        // the dispatch receipt is still owed; the receipt then renews nothing.
        tokio::time::advance(SAMPLE_FRESHNESS + Duration::from_millis(100)).await;
        dispatch.resume.notify_one();
        until_gate(&status.first_failure, driver.as_mut()).await;
        assert_eq!(store.status_queries.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
            1
        );
        assert!(!effect.exists());

        if expire_lease {
            expire(&fixture);
        }
        let next = if expire_lease && matches!(fault, DispatchStatusFault::QueueFull) {
            Some(
                fixture
                    .store
                    .acquire_lease(&fixture.session, "m", "replacement")
                    .await
                    .unwrap()
                    .unwrap(),
            )
        } else {
            None
        };
        let observed = fixture
            .store
            .lease_status(&fixture.session, "m", status.token.get().unwrap())
            .await
            .unwrap();
        assert_eq!(observed == LeaseStatus::Lost, expire_lease);
        status.return_error.notify_one();
        let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
        if expire_lease {
            assert_eq!(
                result.unwrap_err().downcast_ref(),
                Some(&RunStateError::LeaseLost)
            );
            if let Some(next) = next {
                assert!(matches!(
                    fixture
                        .store
                        .lease_status(&fixture.session, "m", &next.token)
                        .await
                        .unwrap(),
                    LeaseStatus::Held { .. }
                ));
            }
            assert_eq!(model.0.load(Ordering::SeqCst), 1);
            assert_eq!(tool.0.load(Ordering::SeqCst), 0);
            assert!(!effect.exists());
            assert_eq!(
                fixture.column(
                    "SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"
                ),
                0
            );
        } else {
            assert!(
                matches!(&result, Ok(AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted }) if run.run_id == "r-original"),
                "expected the original Run to finish, got {result:?}"
            );
            assert_eq!(model.0.load(Ordering::SeqCst), 2);
            assert_eq!(tool.0.load(Ordering::SeqCst), 1);
            assert_eq!(std::fs::read(&effect).unwrap(), b"executed\n");
            assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended' AND json_extract(content, '$.message.content') = 'known device receipt'"), 1);
        }
        assert_eq!(dispatch.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
        assert_eq!(store.status_queries.load(Ordering::SeqCst), 2);
        assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    }
}

// @proves C-02 L-04 L-05 S-02
#[tokio::test(start_paused = true)]
// @scenario execution-workers-shutdown@3bfb546dbac2d32b
async fn sqlite_dispatch_authority_stops_on_shutdown_and_the_original_deadline() {
    for shutdown_run in [true, false] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let path = fixture.root.path().join("engine.db");
        let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let dispatch = CommitGate::new(RunRowKind::ToolDispatched, GateAt::BeforeReloadReceipt);
        let status = DispatchStatusGate::default();
        // No execution-authority sample in the receipts, and the claim's grant
        // sample is aged past its freshness below: the dispatch confirmation
        // reads the credential itself, and that read is what the original
        // batch deadline has to bound.
        let store = ProbeStore {
            gate: Some(&dispatch),
            dispatch_status: Some(&status),
            ..ProbeStore::from_sql(&sql, path).without_lease_samples()
        };
        let tool = ReceiptTool::default();
        let shutdown = Notify::new();
        let mut driver = pin!(advance(
            &store,
            fixture.target(),
            &RecoveryModel,
            &tool,
            shutdown.notified()
        ));
        until_gate(&dispatch.entered, driver.as_mut()).await;
        if !shutdown_run {
            // Spend part of the dispatch window after SQLite produced the snapshot.
            tokio::time::sleep(Duration::from_millis(1500)).await;
        } else {
            // Age the claim's grant sample past the freshness window so the
            // dispatch confirmation is a real read, without spending much of
            // the batch window: shutdown, not the deadline, must end this one.
            tokio::time::advance(SAMPLE_FRESHNESS + Duration::from_millis(100)).await;
        }
        dispatch.resume.notify_one();
        until_gate(&status.first_failure, driver.as_mut()).await;
        if shutdown_run {
            status.return_error.notify_one();
            assert_pending(driver.as_mut()).await;
            shutdown.notify_one();
        }
        // There is less than 2 s left in the batch window. A fresh 3 s probe
        // would still be waiting here. Leave the pending probe gated on expiry.
        let result = tokio::time::timeout(Duration::from_secs(2), driver)
            .await
            .unwrap();
        if shutdown_run {
            assert_eq!(result.unwrap(), AdvanceOutcome::HandedOff);
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(error.downcast_ref(), Some(StoreError::Retryable(cause))
                if cause.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::TimedOut))
            );
        }
        assert_eq!(store.status_queries.load(Ordering::SeqCst), 1);
        assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
        assert_eq!(dispatch.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(store.releases.load(Ordering::SeqCst), 1);
        assert_eq!(tool.0.load(Ordering::SeqCst), 0);
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
            1
        );
        assert_eq!(
            fixture
                .column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
            0
        );
    }
}

// @proves C-02 L-04 L-09 S-02
#[tokio::test]
async fn sqlite_revocation_between_reload_attempts_prevents_the_device_send() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::ToolDispatched, GateAt::RetryReload);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let replacement = provider(&store.path).await;
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(
        &store,
        fixture.target(),
        &RecoveryModel,
        &tool,
        pending()
    ));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    expire(&fixture);
    let grant = replacement
        .acquire_lease(&fixture.session, "m", "replacement")
        .await
        .unwrap()
        .unwrap();
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, driver)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    assert!(matches!(
        replacement
            .lease_status(&fixture.session, "m", &grant.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 2);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
}

// @proves C-02 L-05 S-02
#[tokio::test]
// @scenario execution-workers-parent-loss@939f19a53c46182f
async fn shutdown_cancels_a_pending_confirmed_dispatch_reload() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::ToolDispatched, GateAt::BeforeReloadReceipt);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let shutdown = Notify::new();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(
        &store,
        fixture.target(),
        &RecoveryModel,
        &tool,
        shutdown.notified()
    ));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    shutdown.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(2), driver)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, AdvanceOutcome::HandedOff);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
    assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
}

// @proves C-02 L-04 S-07
#[tokio::test]
async fn sqlite_snapshot_reload_rejects_an_ended_run_and_preserves_pending_input() {
    let config = json!({"model":{"name":"fixture"}});
    let fixture = Fixture::start(&config).await;
    let old = fixture
        .store
        .acquire_lease(&fixture.session, "m", "old")
        .await
        .unwrap()
        .unwrap();
    let opened = fixture
        .store
        .open_run(&fixture.session, "m", "r-original", &old.token)
        .await
        .unwrap()
        .unwrap();
    let stopped = commit_user_stop(&fixture, &fixture.store).await;
    assert_eq!(opened.run_id, stopped.run_id);
    send(&fixture.store, &fixture.session, "wake-next", &config).await;
    let new = fixture
        .store
        .acquire_lease(&fixture.session, "m", "new")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        fixture
            .store
            .read_run_snapshot(&fixture.session, "m", &opened.run_id, &old.token)
            .await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        fixture
            .store
            .read_run_snapshot(&fixture.session, "m", &opened.run_id, &new.token)
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.started'"),
        1
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        1
    );
    assert_eq!(fixture.column("SELECT count(*) FROM inbox"), 1);
    assert!(matches!(
        fixture
            .store
            .lease_status(&fixture.session, "m", &new.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
}

// @proves C-02 L-05 S-02
#[tokio::test(start_paused = true)]
async fn a_late_nonterminal_receipt_cannot_start_a_new_snapshot_window() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::ToolDispatched, GateAt::LoseReceipt);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(
        &store,
        fixture.target(),
        &RecoveryModel,
        &tool,
        pending()
    ));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    // Wait for the original submit window while a durable receipt is in flight.
    // The window's length is the Runtime's own `COMMIT_WINDOW`, and the check
    // below proves through the Runtime's own predicate that it has elapsed.
    let write_by = tokio::time::Instant::now() + COMMIT_WINDOW;
    tokio::time::sleep(COMMIT_WINDOW + Duration::from_millis(200)).await;
    assert!(
        check_commit_window(write_by).is_err(),
        "the commit window must have elapsed before the receipt is released"
    );
    assert_pending(driver.as_mut()).await;
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, driver)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref(),
        Some(IntakeError::Storage(StoreError::Retryable(_)))
    ));
    assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 0);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    assert_eq!(store.releases.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
}

// @proves C-02 L-05 S-02 S-07
#[tokio::test]
async fn sustained_capacity_exhausts_the_commit_window_with_no_extra_port_calls() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let replay = ReplayProbe::new(ReplayFault::Capacity {
        model: 0,
        tool: usize::MAX,
    });
    let store = ProbeStore {
        replay: Some(&replay),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let error = tokio::time::timeout(
        Duration::from_secs(8),
        advance(&store, fixture.target(), &model, &tool, pending()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(
        error.downcast_ref(),
        Some(IntakeError::Storage(StoreError::AtCapacity))
    ));
    let draft = replay.tool.lock().unwrap();
    let submissions = &draft.as_ref().unwrap().submissions;
    assert!(submissions.len() > 5);
    assert!(submissions[0].elapsed() >= Duration::from_millis(2950));
    assert!(submissions.last().unwrap().duration_since(submissions[0]) < Duration::from_secs(3));
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 1);
    assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
        1
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
    assert_eq!(
        fixture.column(
            "SELECT count(*) FROM view_agent WHERE run_id = 'r-original' AND status = 'running'"
        ),
        1
    );
}

// N-09: when the retry budget runs out, the owner returns the last database
// failure itself. The Run is claimed and opened first; then another connection
// holds SQLite's write lock (`BEGIN IMMEDIATE`) across the whole commit window,
// so every commit attempt is refused by the native BUSY code and the runtime's
// bounded retry loop exhausts. What comes back is that original driver failure
// behind `Retryable`, not a synthetic deadline error standing in for it; the
// attempts are bounded and no fact lands.
//
// The lock is taken only after the Run is opened, so the claim's own lease
// writes are not what is being exercised here.
// @proves N-09
// @scenario store-error-classification-parity@faeba4885be84a2e
#[tokio::test]
async fn an_exhausted_real_sqlite_write_lock_returns_the_last_database_failure() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let gate = OpenGate {
        lose_receipt: false,
        committed: Notify::new(),
        reply: Notify::new(),
    };
    let store = ProbeStore {
        open_gate: Some(&gate),
        ..ProbeStore::from_sql(&sql, path)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.committed, driver.as_mut()).await;
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
    assert_eq!(model.0.load(Ordering::SeqCst), 0);
    let before = fixture.column("SELECT count(*) FROM journal");

    let holder = Connection::open(&store.path).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();
    let started = tokio::time::Instant::now();
    gate.reply.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
    let elapsed = started.elapsed();
    holder.execute_batch("ROLLBACK").unwrap();
    let error = result.expect_err("the lock is held for the whole commit window");

    assert!(
        matches!(error.downcast_ref(), Some(IntakeError::Storage(StoreError::Retryable(cause)))
            if cause.downcast_ref::<rusqlite::Error>()
                .and_then(rusqlite::Error::sqlite_error_code) == Some(rusqlite::ErrorCode::DatabaseBusy)),
        "exhaustion must return the last native database failure, got {error:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(2950),
        "the whole commit window is spent retrying, took {elapsed:?}"
    );
    assert!(
        store.commits.load(Ordering::SeqCst) > 1,
        "the owner retries the same batch, got {} attempts",
        store.commits.load(Ordering::SeqCst)
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal"),
        before,
        "an exhausted batch lands no fact"
    );
    assert_eq!(
        model.0.load(Ordering::SeqCst),
        0,
        "the lock is held before the first step can be committed, so the model is never called"
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
}

// N-09: the closing release never stands in for the Run's own failure. The
// commit fails with a controlled error whose source names it; the release
// then fails with a differently named one. What `advance` returns is the
// commit's failure. The release was still attempted exactly once.
// @proves N-09
// @scenario store-error-classification-parity@faeba4885be84a2e
#[tokio::test]
async fn a_failed_commit_outranks_a_failed_closing_release() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let replay = ReplayProbe::new(ReplayFault::CommitBackend { model: usize::MAX });
    let release = ReleaseFault;
    let store = ProbeStore {
        replay: Some(&replay),
        release_fault: Some(&release),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let error = tokio::time::timeout(LIMIT, advance(&store, fixture.target(), &model, &tool, pending()))
        .await
        .unwrap()
        .expect_err("the commit keeps failing");

    let storage = error.downcast_ref::<IntakeError>().expect("a storage failure");
    let IntakeError::Storage(StoreError::Backend(cause)) = storage else {
        panic!("expected the commit's Backend failure, got {storage:?}")
    };
    assert!(
        cause.to_string().contains(COMMIT_SOURCE),
        "the Run's own commit failure must surface, got {error:?}"
    );
    assert!(
        !error.to_string().contains(RELEASE_SOURCE),
        "the release failure must not stand in for the commit failure, got {error:?}"
    );
    assert_eq!(store.releases.load(Ordering::SeqCst), 1, "the release is still attempted once");
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        0,
        "the failed Run left no terminal fact"
    );
}

// N-09: when the node hands the Run off, the closing release is the only thing
// left to do, so its failure is the outcome: `advance` reports the release's
// own error instead of a clean hand-off, and a credential left behind is
// never reported as released. (A Run that reaches its terminal commit deletes
// its lease inside that commit and never reaches the release.)
// @proves N-09
// @scenario store-error-classification-parity@faeba4885be84a2e
#[tokio::test]
async fn a_handed_off_run_reports_a_failed_closing_release() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let dispatch = CommitGate::new(RunRowKind::ToolDispatched, GateAt::BeforeReloadReceipt);
    let release = ReleaseFault;
    let store = ProbeStore {
        gate: Some(&dispatch),
        release_fault: Some(&release),
        ..ProbeStore::from_sql(&sql, path)
    };
    let tool = ReceiptTool::default();
    let handoff = Notify::new();
    let mut driver = pin!(advance(
        &store,
        fixture.target(),
        &RecoveryModel,
        &tool,
        handoff.notified()
    ));
    until_gate(&dispatch.entered, driver.as_mut()).await;
    handoff.notify_one();
    let error = tokio::time::timeout(LIMIT, driver)
        .await
        .unwrap()
        .expect_err("the hand-off's release fails");

    let storage = error.downcast_ref::<StoreError>().expect("the release's storage failure");
    let StoreError::Backend(cause) = storage else {
        panic!("expected the release's Backend failure, got {storage:?}")
    };
    assert!(
        cause.to_string().contains(RELEASE_SOURCE),
        "a handed-off Run must surface the failed release, got {error:?}"
    );
    assert_eq!(store.releases.load(Ordering::SeqCst), 1, "the release was attempted once");
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0,
        "the handed-off Run left no tool result or terminal fact"
    );
}

// @proves C-02 L-04 L-05
// Real clock on purpose. The batch deadline is a tokio `Instant`, but the
// lease row is real database state: it carries `unixepoch('subsec')` from the
// system clock. Under `start_paused` the 3 s sleep advances only virtual time,
// so the whole case finishes in ~0.03 s of wall time (observed) and the 30 s
// lease can never approach expiry — the check below would hold no matter what
// the Runtime did. Waiting on the real clock, as HEAD did, spends the retry's
// window for real so the assertion keeps its meaning: the window has expired
// while the original lease is still held.
#[tokio::test]
async fn a_queued_retry_cannot_enter_sqlite_after_its_commit_window() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    // The close batch carries the buffered tool result (C-05).
    let gate = CommitGate::new(RunRowKind::StepEnded, GateAt::RetryBeforeSql);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 2);
    // This retry has reached the port. Let its batch deadline expire before the
    // provider acquires its write lock, while the original lease is still held.
    // The window's length is the Runtime's own `COMMIT_WINDOW`; the check proves
    // through the Runtime's own predicate that it has elapsed on the real clock.
    let write_by = tokio::time::Instant::now() + COMMIT_WINDOW;
    tokio::time::sleep(COMMIT_WINDOW + Duration::from_millis(200)).await;
    assert!(
        check_commit_window(write_by).is_err(),
        "the commit window must have elapsed while the original lease is still held"
    );
    assert_pending(driver.as_mut()).await;
    assert_eq!(
        fixture.column("SELECT count(*) FROM lease WHERE expires_at > unixepoch('subsec')"),
        1
    );
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, driver)
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error.downcast_ref(), Some(IntakeError::Storage(StoreError::Retryable(cause)))
        if cause.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::TimedOut))
    );
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
        0
    );
}

// @proves C-01 L-05 N-08
// @scenario drive-register-before-start@87a44bf6d0a11348
#[tokio::test]
async fn shutdown_joins_a_terminal_commit_blocked_by_a_sqlite_reader() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let path = fixture.root.path().join("engine.db");
    let sql = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let gate = CommitGate::new(RunRowKind::RunEnded, GateAt::BeforeSql);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::from_sql(&sql, path)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let shutdown = Notify::new();
    let mut driver = pin!(advance(
        &store,
        fixture.target(),
        &model,
        &tool,
        shutdown.notified()
    ));
    until_gate(&gate.entered, driver.as_mut()).await;
    let reader = sqlite_read_lock(&store.path);
    let contender = Connection::open(&store.path).unwrap();
    contender.busy_timeout(Duration::ZERO).unwrap();
    gate.resume.notify_one();

    // BEGIN IMMEDIATE permits fresh readers. Once COMMIT requests the exclusive
    // lock, a new reader gets SQLITE_BUSY until this read snapshot is released.
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::select! {
            biased;
            result = &mut driver => panic!("advance returned before COMMIT was blocked: {result:?}"),
            () = async {
                loop {
                    match contender.query_row("SELECT count(*) FROM journal", [], |row| row.get::<_, i64>(0)) {
                        Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => break,
                        Err(error) => panic!("could not inspect SQLite locking: {error}"),
                        Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                    }
                }
            } => (),
        }
    }).await.unwrap();

    shutdown.notify_one();
    assert_pending(driver.as_mut()).await;
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    let count = |sql| {
        reader
            .query_row(sql, [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(count("SELECT count(*) FROM lease"), 1);
    assert_eq!(
        count("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        0
    );
    assert!(matches!(
        sql.create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "during-terminal-commit",
                main_agent_id: "isolated-m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await,
        Err(StoreError::AtCapacity)
    ));
    reader.execute_batch("ROLLBACK").unwrap();

    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended' AND json_extract(content, '$.stop_reason.kind') = 'model_completed'"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM view_agent WHERE status = 'idle'"),
        1
    );
}

// @proves L-03 L-05 L-09 C-01
// The deleted lease row makes the production renewal SQL answer Lost on the
// next RENEW_INTERVAL tick. That tick is a tokio::time deadline, so driving the
// Tokio clock skips only the wall-clock wait; the row deletion by the terminal
// commit and the Lost verdict from real SQLite are unchanged.
#[tokio::test(start_paused = true)]
async fn terminal_receipt_wins_over_renewal_that_observed_its_deleted_lease() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::RunEnded, GateAt::BeforeReceipt);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        1
    );
    until_gate(&store.renew_lost, driver.as_mut()).await;
    gate.resume.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(matches!(
        result,
        AdvanceOutcome::Finished {
            terminal: Terminal::ModelCompleted,
            ..
        }
    ));
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
}

// @proves L-03 L-05 L-09 C-01 C-02
// Same deleted-row -> Lost path as above; the later node's acquisition below is
// a real SQLite write that must succeed against the committed terminal state.
#[tokio::test(start_paused = true)]
async fn lost_terminal_receipt_is_confirmed_without_a_write_after_renewal_loses() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::RunEnded, GateAt::LoseReceipt);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        1
    );
    until_gate(&store.renew_lost, driver.as_mut()).await;
    let replacement = provider(&store.path).await;
    let later = replacement
        .acquire_lease(&fixture.session, "m", "later-node")
        .await
        .unwrap()
        .unwrap();
    gate.resume.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    assert_eq!(store.terminal_confirmed.load(Ordering::SeqCst), 1);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        1
    );
    assert!(matches!(
        replacement
            .lease_status(&fixture.session, "m", &later.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
}

// @proves L-04 L-09 C-02 S-02 S-07
#[tokio::test]
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
// The replacement takes the lease after `tool.dispatched` is durable and
// before the device send. The receipt of that commit declared the credential
// held (L-04), and inside the 1-second freshness (L-03) that sample is the
// pre-dispatch confirmation: the tool is dispatched once and no lease is read.
// The stale owner's authority ends at its next commit, which the Store's
// in-transaction check refuses (L-04); it writes no result and releases
// nothing that belongs to the replacement.
async fn sqlite_checks_current_token_between_dispatch_receipt_and_device_send() {
    for at in [GateAt::BeforeReceipt, GateAt::BeforeReloadReceipt] {
        let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
        let gate = CommitGate::new(RunRowKind::ToolDispatched, at);
        let store = ProbeStore {
            gate: Some(&gate),
            ..ProbeStore::new(&fixture)
        };
        let replacement = provider(&store.path).await;
        let tool = ReceiptTool::default();
        let mut old = pin!(advance(
            &store,
            fixture.target(),
            &RecoveryModel,
            &tool,
            pending()
        ));
        until_gate(&gate.entered, old.as_mut()).await;
        assert_eq!(
            fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"),
            1
        );
        expire(&fixture);
        let holder = replacement
            .acquire_lease(&fixture.session, "m", "replacement")
            .await
            .unwrap()
            .unwrap();
        gate.resume.notify_one();
        let error = tokio::time::timeout(LIMIT, old).await.unwrap().unwrap_err();
        assert_eq!(
            error.downcast_ref::<RunStateError>(),
            Some(&RunStateError::LeaseLost)
        );
        assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 0);
        // The fresh receipt sample stood in for the pre-dispatch confirmation.
        assert_eq!(store.status_queries.load(Ordering::SeqCst), 0);
        assert_eq!(store.releases.load(Ordering::SeqCst), 0);
        // Dispatched exactly once: the in-memory fixture tool has no external
        // effect, and the refused commit ends the stale owner's step.
        assert_eq!(tool.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture
                .column("SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'run.ended')"),
            0
        );
        assert!(matches!(
            replacement
                .lease_status(&fixture.session, "m", &holder.token)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
    }
}

// @proves L-03 L-09 C-02
#[tokio::test(start_paused = true)]
async fn expired_local_safety_window_never_resubmits_an_unconfirmed_terminal() {
    const WINDOW: Duration = Duration::from_secs(5);
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::RunEnded, GateAt::FailBeforeSql);
    let store = ProbeStore {
        gate: Some(&gate),
        grant_remaining: Some(10.0 + WINDOW.as_secs_f64()),
        ..ProbeStore::new(&fixture)
    };
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    // Let the conservative local window lapse while SQLite still holds the token.
    tokio::time::sleep(WINDOW).await;
    assert_pending(driver.as_mut()).await;
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, driver)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    assert_eq!(store.terminal_confirmed.load(Ordering::SeqCst), 0);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"),
        0
    );
    assert_eq!(fixture.column("SELECT count(*) FROM lease WHERE holder = 'first-node' AND expires_at > unixepoch('subsec')"), 1);
}

#[derive(Default)]
struct LingerModel {
    started: Notify,
    finish: Notify,
    dropped: AtomicBool,
    run: Mutex<Option<RunIdentity>>,
}

struct MarkDropped<'a>(&'a AtomicBool);

impl Drop for MarkDropped<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl RunModel for LingerModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        run: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let _in_flight = MarkDropped(&self.dropped);
            *self.run.lock().unwrap() = Some(run.clone());
            self.started.notify_one();
            self.finish.notified().await;
            ModelExchange {
                outcome: Ok(AssistantMessage {
                    content: "still allowed".into(),
                    finished_reason: "stop".into(),
                    ..AssistantMessage::default()
                }),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

async fn seed_original_run(fixture: &Fixture) {
    let lease = fixture
        .store
        .acquire_lease(&fixture.session, "m", "startup")
        .await
        .unwrap()
        .unwrap();
    let opened = fixture
        .store
        .open_run(&fixture.session, "m", "r-original", &lease.token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.run_id, "r-original");
    assert!(
        fixture
            .store
            .release_lease(&fixture.session, "m", &lease.token)
            .await
            .unwrap()
    );
}

async fn commit_user_stop(fixture: &Fixture, sql: &SqliteProvider) -> RunIdentity {
    let StopOutcome::Accepted { run_id, .. } = sql
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: "m",
            holder: "stopping-node",
        })
        .await
        .unwrap()
    else {
        panic!("the StopStore must close the active Run")
    };
    RunIdentity {
        product_id: PRODUCT.product_id.to_owned(),
        session_id: fixture.session.clone(),
        agent_id: "m".into(),
        run_id,
    }
}

// @scenario stop-ownership-races@75e70e09f20a0f52
// @proves L-06 L-09 MB-07
#[tokio::test]
async fn stale_and_unconfirmed_stop_hints_preserve_a_live_model() {
    let config = json!({"model":{"name":"fixture"}});
    let fixture = Fixture::start(&config).await;
    seed_original_run(&fixture).await;
    let stopping_node = provider(&fixture.root.path().join("engine.db")).await;
    let stale = commit_user_stop(&fixture, &stopping_node).await;
    send(
        &fixture.store,
        &fixture.session,
        "next-user-message",
        &config,
    )
    .await;
    let store = ProbeStore::new(&fixture);
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let (hints, rx) = watch::channel(None);
    let target = AdvanceTarget {
        proposed_run_id: "r-next",
        ..fixture.target()
    };
    let mut driver = pin!(advance_with_stop_hints(
        &store,
        target,
        &model,
        &tool,
        pending(),
        rx
    ));
    until_gate(&model.started, driver.as_mut()).await;
    let active = model.run.lock().unwrap().clone().unwrap();
    assert_eq!(active.run_id, "r-next");

    for unrelated in [
        stale,
        RunIdentity {
            agent_id: "some-other-agent".into(),
            ..active.clone()
        },
    ] {
        hints.send_replace(Some(StopHint { run: unrelated, delivery_id: None }));
        assert_pending(driver.as_mut()).await;
        assert_eq!(store.status_queries.load(Ordering::SeqCst), 0);
    }
    hints.send_replace(Some(StopHint { run: active, delivery_id: None }));
    until_gate(&store.status_checked, driver.as_mut()).await;
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 1);
    assert!(!model.dropped.load(Ordering::SeqCst));
    drop(hints);
    model.finish.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-next")
    );
}

// @scenario stop-ownership-races@75e70e09f20a0f52
// @proves L-03 L-06 L-09 MB-07 S-05
#[tokio::test]
async fn committed_stop_hint_cancels_the_actual_resumed_run_before_renewal() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    seed_original_run(&fixture).await;
    let stopping_node = provider(&fixture.root.path().join("engine.db")).await;
    let store = ProbeStore::new(&fixture);
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let target = AdvanceTarget {
        proposed_run_id: "not-the-persisted-run",
        ..fixture.target()
    };
    let (hints, rx) = watch::channel(None);
    let mut driver = pin!(advance_with_stop_hints(
        &store,
        target,
        &model,
        &tool,
        pending(),
        rx
    ));
    until_gate(&model.started, driver.as_mut()).await;
    assert_eq!(
        model.run.lock().unwrap().as_ref().unwrap().run_id,
        "r-original"
    );
    let stopped = commit_user_stop(&fixture, &stopping_node).await;
    assert_eq!(stopped, model.run.lock().unwrap().clone().unwrap());
    assert!(!model.dropped.load(Ordering::SeqCst));
    hints.send_replace(Some(StopHint { run: stopped, delivery_id: None }));
    let error = tokio::time::timeout(Duration::from_secs(3), driver)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    assert!(model.dropped.load(Ordering::SeqCst));
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 1);
    // Step 0.4: a stop-hint check is independent — no adjacent commit covers it.
    assert_eq!(
        *store.lease_read_purposes.lock().unwrap(),
        [Some(LeaseReadPurpose::Independent)],
    );
    assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 0);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"),
        0
    );
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended' AND json_extract(content, '$.stop_reason.kind') = 'user_stopped'"), 1);
}

// A stop hint that lands before the Run is bound — the dispatcher's `Opening`
// state parks it in the watch slot — is still the first thing the bound Run
// checks: the slot holds the latest value, so `mark_changed` after binding
// releases that value to the first round rather than consuming it. The hint
// names this Run, its lease is intact, so the Run continues and pays exactly
// one independent lease read for it.
// @proves L-06 S-05
#[tokio::test]
async fn a_stop_hint_parked_before_the_run_is_bound_is_checked_once_on_binding() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    seed_original_run(&fixture).await;
    let store = ProbeStore::new(&fixture);
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let target = AdvanceTarget {
        proposed_run_id: "not-the-persisted-run",
        ..fixture.target()
    };
    let (hints, rx) = watch::channel(None);
    // The hint arrives while no Run is bound yet: it names the Run the claim
    // is about to resume, and it is in the slot before `advance` is first polled.
    let resumed = RunIdentity {
        product_id: PRODUCT.product_id.to_owned(),
        session_id: fixture.session.clone(),
        agent_id: "m".into(),
        run_id: "r-original".into(),
    };
    hints.send_replace(Some(StopHint { run: resumed.clone(), delivery_id: None }));
    let mut driver = pin!(advance_with_stop_hints(
        &store,
        target,
        &model,
        &tool,
        pending(),
        rx
    ));
    until_gate(&model.started, driver.as_mut()).await;
    assert_eq!(
        model.run.lock().unwrap().as_ref().unwrap().run_id,
        "r-original",
        "the claim resumed the Run the parked hint names"
    );
    // The parked hint is checked on binding, independently of the model call:
    // by the time the first model request is in flight that round is over.
    until_gate(&store.status_checked, driver.as_mut()).await;
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 1);
    assert_eq!(
        *store.lease_read_purposes.lock().unwrap(),
        [Some(LeaseReadPurpose::Independent)],
    );
    // Step 0.4: the read is independent. The lease holds, so nothing stops.
    assert_pending(driver.as_mut()).await;
    assert!(!model.dropped.load(Ordering::SeqCst));
    // A second hint for the same Run is a second round, not a replay of the first.
    hints.send_replace(Some(StopHint { run: resumed, delivery_id: None }));
    until_gate(&store.status_checked, driver.as_mut()).await;
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 2);
    drop(hints);
    model.finish.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
}

// The same parked hint, now naming a delivery: the binding round asks the
// Store whether that stop is still pending (L-06), once, before the model
// request is in flight — so a stop committed while the Run was unbound is
// honoured by the Run that resumes, not only by the lease it holds.
// @proves L-06 S-05
#[tokio::test]
async fn a_parked_stop_hint_naming_a_delivery_reads_the_pending_stop_on_binding() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    seed_original_run(&fixture).await;
    let store = ProbeStore::new(&fixture);
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let target = AdvanceTarget {
        proposed_run_id: "not-the-persisted-run",
        ..fixture.target()
    };
    let (hints, rx) = watch::channel(None);
    let resumed = RunIdentity {
        product_id: PRODUCT.product_id.to_owned(),
        session_id: fixture.session.clone(),
        agent_id: "m".into(),
        run_id: "r-original".into(),
    };
    hints.send_replace(Some(StopHint { run: resumed, delivery_id: Some("delivery-parked".into()) }));
    let mut driver = pin!(advance_with_stop_hints(
        &store,
        target,
        &model,
        &tool,
        pending(),
        rx
    ));
    until_gate(&model.started, driver.as_mut()).await;
    until_gate(&store.status_checked, driver.as_mut()).await;
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 1);
    // The pending-stop read follows the lease read inside the same round, so it
    // lands a poll after `status_checked`: wait on the condition, not a delay.
    tokio::time::timeout(LIMIT, async {
        while store.pending_stop_queries.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the parked delivery is asked of the Store once the Run is bound");
    assert_eq!(store.pending_stop_queries.load(Ordering::SeqCst), 1);
    // No stop is pending for this delivery, so the Run continues.
    assert_pending(driver.as_mut()).await;
    assert!(!model.dropped.load(Ordering::SeqCst));
    drop(hints);
    model.finish.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
}

// @scenario lease-recovery-clock@f0488277854984c9
// @proves L-10
#[tokio::test]
async fn reconnect_rechecks_lease_before_renewal_in_each_opening_state() {
    for waiting_for_hook in [false, true] {
        let mut config = json!({"model":{"name":"fixture"}});
        if waiting_for_hook {
            config["hooks"] = json!({"step_boundary": [{"hooks": [{"id": "startup-hook"}]}]});
        }
        let fixture = Fixture::start(&config).await;
        let store = ProbeStore::new(&fixture);
        let model = LingerModel::default();
        let tools = LingerStartupHook {
            enabled: waiting_for_hook,
            started: Notify::new(),
            dropped: AtomicBool::new(false),
        };
        let (_stops, stops) = watch::channel(None);
        let (recheck, lease_rechecks) = watch::channel(());
        let mut driver = pin!(advance_with_stop_hints(
            &store,
            fixture.target(),
            &model,
            &tools,
            pending(),
            RunHints::new(stops, lease_rechecks),
        ));
        let (started, dropped) = if waiting_for_hook {
            (&tools.started, &tools.dropped)
        } else {
            (&model.started, &model.dropped)
        };
        until_gate(started, driver.as_mut()).await;
        let baseline = store.status_queries.load(Ordering::SeqCst);
        let journal_size = fixture.column("SELECT count(*) FROM journal");
        fixture.db.execute("UPDATE lease SET expires_at = 0", []).unwrap();
        let successor = fixture.store.acquire_lease(&fixture.session, "m", "successor")
            .await.unwrap().unwrap();
        recheck.send_replace(());
        let error = tokio::time::timeout(Duration::from_secs(5), driver)
            .await
            .expect("reconnect must stop the previous owner before its first renewal")
            .unwrap_err();
        assert_eq!(error.downcast_ref::<RunStateError>(), Some(&RunStateError::LeaseLost));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(store.status_queries.load(Ordering::SeqCst), baseline + 1);
        // Step 0.4: a reconnect recheck is independent of any commit receipt.
        assert_eq!(
            store.lease_read_purposes.lock().unwrap().last().copied(),
            Some(Some(LeaseReadPurpose::Independent)),
        );
        assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(store.releases.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.column("SELECT count(*) FROM journal"), journal_size);
        assert!(matches!(
            fixture.store.lease_status(&fixture.session, "m", &successor.token).await.unwrap(),
            LeaseStatus::Held { .. }
        ));
    }
}

struct LingerStartupHook {
    enabled: bool,
    started: Notify,
    dropped: AtomicBool,
}

impl RunTools for LingerStartupHook {
    fn step_boundary_enabled(&self) -> bool {
        self.enabled
    }

    fn step_boundary<'a>(
        &'a self,
        request: anywhere_engine_runtime::execution::StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::StepBoundaryOutcome, PortError>> {
        Box::pin(async move {
            assert_eq!(request.point, "exec_start");
            let _in_flight = MarkDropped(&self.dropped);
            self.started.notify_one();
            pending().await
        })
    }

    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("the fixture must not prepare a tool")
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("the fixture must not execute a tool")
    }
}

// @proves L-02 L-03 L-09
// The renewal schedule and the original safety window are both tokio::time
// deadlines (RENEW_INTERVAL and MARGIN in execution/lease.rs). Driving the
// Tokio clock keeps every production constant and branch; only the wall-clock
// wait for those deadlines is skipped.
#[tokio::test(start_paused = true)]
async fn retryable_renewal_can_recover_a_held_receipt() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let store = ProbeStore {
        grant_remaining: Some(23.0),
        renew_fault: Some(RenewFault::RetryableOnce),
        ..ProbeStore::new(&fixture)
    };
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&model.started, driver.as_mut()).await;
    // Passing the original safety window proves Held, rather than just waiting
    // for the retry, kept the same Run alive.
    let after_original_window = tokio::time::Instant::now() + Duration::from_secs(13);
    until_gate(&store.renew_replied, driver.as_mut()).await;
    until_gate(&store.renew_replied, driver.as_mut()).await;
    assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 2);
    tokio::time::sleep_until(after_original_window).await;
    assert_pending(driver.as_mut()).await;
    assert!(!model.dropped.load(Ordering::SeqCst));
    model.finish.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(
        matches!(result, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
}

// @proves L-03 L-09
#[tokio::test(start_paused = true)]
async fn ambiguous_renewals_leave_the_original_safety_deadline_in_force() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let store = ProbeStore {
        grant_remaining: Some(23.0),
        renew_fault: Some(RenewFault::LoseReceipts),
        ..ProbeStore::new(&fixture)
    };
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&model.started, driver.as_mut()).await;
    until_gate(&store.renew_replied, driver.as_mut()).await;
    until_gate(&store.renew_replied, driver.as_mut()).await;
    let error = tokio::time::timeout(Duration::from_secs(6), driver)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    assert!(model.dropped.load(Ordering::SeqCst));
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('model.call', 'run.ended')"),
        0
    );
    assert_eq!(fixture.column("SELECT count(*) FROM lease WHERE holder = 'first-node' AND expires_at > unixepoch('subsec') + 20"), 1);
    assert_eq!(
        fixture.column(
            "SELECT count(*) FROM view_agent WHERE run_id = 'r-original' AND status = 'running'"
        ),
        1
    );
}

// @proves L-03 L-09
// The renewal backstop of the receipt sample's freshness window (L-03): once
// a renewal answers Held with a remainder inside the 10-second margin, the
// claim has no conservative deadline, stops as lost (L-09) without writing a
// row or releasing the credential, and the sample it recorded is unusable.
#[tokio::test(start_paused = true)]
async fn a_renewal_held_inside_the_margin_stops_the_claim() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let store = ProbeStore {
        renew_fault: Some(RenewFault::HeldInsideMargin),
        ..ProbeStore::new(&fixture)
    };
    let model = LingerModel::default();
    let tool = ReceiptTool::default();
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&model.started, driver.as_mut()).await;
    // The renewal's answer and the stop it causes are the same moment: the
    // claim has no conservative deadline as soon as it records the answer, so
    // the driver ends on that answer. Waiting on the reply and on the driver
    // would race, so wait for the driver and pin the renewal count below.
    let error = tokio::time::timeout(LIMIT, driver)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    assert!(model.dropped.load(Ordering::SeqCst));
    assert_eq!(store.renew_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('model.call', 'run.ended')"),
        0
    );
    // The lease row is the database's to expire; the stopped owner removed nothing.
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 1);
}

struct StartupHookFailure;

impl RunTools for StartupHookFailure {
    fn step_boundary_enabled(&self) -> bool {
        true
    }

    fn step_boundary<'a>(
        &'a self,
        request: anywhere_engine_runtime::execution::StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::StepBoundaryOutcome, PortError>> {
        Box::pin(async move {
            assert_eq!(request.point, "exec_start");
            Ok(Err(anywhere_engine_runtime::execution::StepBoundaryFailure {
                handler_id: "startup-hook".into(),
                reason: "fixture timeout",
            }))
        })
    }

    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("the failed startup must not prepare a tool")
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("the failed startup must not execute a tool")
    }
}

// @scenario hook-step-injection@aca9fc6d48f6c6f1
// @proves T-10 HK-06
// A step-boundary hook that declares `fail` at an ordinary step boundary runs
// after the previous step already closed, so the Store writes `run.ended`
// itself. The Runtime must adopt that terminal without writing a second one,
// and the recorded reason is the hook's own failure text.
#[tokio::test]
async fn ordinary_step_boundary_failure_ends_the_run_once_with_the_hook_reason() {
    struct BoundaryFailure;

    impl RunTools for BoundaryFailure {
        fn step_boundary_enabled(&self) -> bool {
            true
        }

        fn step_boundary<'a>(
            &'a self,
            request: anywhere_engine_runtime::execution::StepBoundaryRequest<'a>,
        ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::StepBoundaryOutcome, PortError>> {
            Box::pin(async move {
                if request.point == "step:1" {
                    return Ok(Err(anywhere_engine_runtime::execution::StepBoundaryFailure {
                        handler_id: "boundary-hook".into(),
                        reason: "fixture timeout",
                    }));
                }
                Ok(Ok(Vec::new()))
            })
        }

        fn prepare<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            _: &'a ToolCall,
        ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            Box::pin(async move { Ok(allow_fixture()) })
        }

        fn execute<'a>(
            &'a self,
            _: &'a EffectiveConfig,
            call: &'a ToolCall,
        ) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async move {
                ToolCompletion::Result(ToolMessage::new(
                    call,
                    "known device receipt",
                    ToolStatus::Completed,
                ))
            })
        }
    }

    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "hooks": {"step_boundary": [{"hooks": [{"id": "boundary-hook"}]}]},
    })).await;
    let model = ReceiptModel::default();
    let outcome = advance(&fixture.store, fixture.target(), &model, &BoundaryFailure, pending())
        .await
        .unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::Failed, .. }));
    let facts = fixture.facts();
    // Step 1 closed normally before the boundary ran; the failure is the Run's.
    assert_eq!(facts.iter().map(|(kind, _, _)| kind.as_str()).collect::<Vec<_>>(), [
        "session.created", "run.started", "input.received", "tools.resolved", "input.received",
        "step.started", "model.call", "tool.dispatched", "tool.ended", "step.ended", "run.ended",
    ]);
    let (_, step, ended) = facts.last().unwrap();
    assert_eq!((ended["outcome"].as_str().unwrap(), *step), ("failed", None::<u64>));
    assert!(ended["stop_reason"]["text"].as_str().unwrap().contains("fixture timeout"));
    // Exactly one terminal, and no half-open step is left behind.
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    let after = advance(
        &fixture.store,
        AdvanceTarget { holder: "successor", proposed_run_id: "r-fresh", ..fixture.target() },
        &model,
        &BoundaryFailure,
        pending(),
    ).await.unwrap();
    assert!(matches!(after, AdvanceOutcome::Idle));
    assert_eq!(fixture.facts(), facts, "an ended Run is never advanced or re-terminated");
}

// @scenario hook-step-injection@aca9fc6d48f6c6f1
#[tokio::test]
// @scenario hook-start-abort-boundaries@6bd4d1fe2fc94ad0
async fn startup_hook_failure_rolls_back_start_if_terminal_write_fails() {
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "hooks": {"step_boundary": [{"hooks": [{"id": "startup-hook"}]}]},
    })).await;
    fixture.db.execute_batch(
        "CREATE TRIGGER fail_terminal BEFORE INSERT ON journal WHEN NEW.type = 'run.ended'
         BEGIN SELECT RAISE(ABORT, 'fixture terminal fault'); END;",
    ).unwrap();

    let model = ReceiptModel::default();
    let result = advance(&fixture.store, fixture.target(), &model, &StartupHookFailure, pending()).await;
    let error = result.expect_err("the terminal transaction should fail");
    let mut cause = Some(error.as_ref() as &dyn std::error::Error);
    assert!(std::iter::from_fn(|| {
        let current = cause?;
        cause = current.source();
        Some(current.to_string())
    }).any(|message| message.contains("fixture terminal fault")), "{error:?}");
    assert_eq!(model.0.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type IN ('run.started', 'input.received', 'run.ended')"), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM inbox WHERE request_id = 'initial'"), 1);

    fixture.db.execute_batch("DROP TRIGGER fail_terminal").unwrap();
    let outcome = advance(
        &fixture.store,
        AdvanceTarget { holder: "successor", ..fixture.target() },
        &model,
        &StartupHookFailure,
        pending(),
    ).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::Failed, .. }));
    assert_eq!(model.0.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM inbox"), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
    let facts = fixture.facts();
    assert_eq!(facts.iter().map(|(kind, _, _)| kind.as_str()).collect::<Vec<_>>(),
        ["session.created", "run.started", "input.received", "run.ended"]);
    assert_eq!(facts[3].2["outcome"], "failed");
    assert!(facts[3].2["stop_reason"]["text"].as_str().unwrap().contains("fixture timeout"));

    let outcome = advance(
        &fixture.store,
        AdvanceTarget { holder: "fresh-node", proposed_run_id: "r-fresh", ..fixture.target() },
        &model,
        &StartupHookFailure,
        pending(),
    ).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Idle));
    assert_eq!(fixture.facts(), facts);
}

// @scenario hook-compaction-and-stop@8a8a0a7263b68770
// @proves HK-14 K-14
#[derive(Default)]
struct VetoStopTools {
    consultations: AtomicUsize,
}

impl RunTools for VetoStopTools {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("a final-answer run must not prepare tools")
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("a final-answer run must not execute tools")
    }

    fn stop_gate<'a>(
        &'a self, request: anywhere_engine_runtime::execution::StopGateRequest<'a>,
    ) -> anywhere_engine_runtime::execution::StopGatePort<'a> {
        self.consultations.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            assert_eq!(request.reason, "model_completed");
            let key = format!("hook:gate:{}:{}", request.run.run_id, request.step);
            let text = match request.step {
                1 => "the tests have not run yet, run them first",
                2 => "the second answer still owes the tests",
                other => panic!("a stop gate at step {other} must not consult the hook again"),
            };
            if request.pending.contains(&key) {
                return Ok(Ok(anywhere_engine_runtime::execution::StopGateReply::Held));
            }
            Ok(Ok(anywhere_engine_runtime::execution::StopGateReply::Veto(
                anywhere_engine_runtime::execution::StopVeto {
                    source_key: key, text: text.into(),
                    on_failure: anywhere_engine_runtime::execution::StopFailurePolicy::Pass,
                },
            )))
        })
    }
}

struct FinalAnswerModel(AtomicUsize);

impl RunModel for FinalAnswerModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.0.fetch_add(1, Ordering::SeqCst);
            let vetoed = context.iter().any(|message| match message {
                Message::SystemReminder(notice) => notice.title == "End Vetoed",
                _ => false,
            });
            assert_eq!(vetoed, turn > 0, "only continuation turns see the vetoed notice");
            let last = context.last();
            if turn > 0 {
                match last {
                    Some(Message::SystemReminder(notice)) => {
                        assert_eq!(notice.kind, "system_notice");
                        assert!(!notice.content.is_empty());
                    }
                    other => panic!("the continuation reason must be read last, got {other:?}"),
                }
            }
            ModelExchange {
                outcome: Ok(AssistantMessage {
                    content: format!("final answer {turn}"),
                    finished_reason: "stop".into(),
                    ..AssistantMessage::default()
                }),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

#[tokio::test]
// @scenario core-recovery-config@03a7a0c54a0a2c11
// @scenario hook-stop-pending-timeout@e088ffbce62fc002
async fn stop_hook_veto_continues_the_run_and_the_hard_limit_ends_without_consulting() {
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "budget": {"max_steps": 3},
        "hooks": {"stop": [{"hooks": [{"id": "gate"}]}]},
    })).await;
    let model = FinalAnswerModel(AtomicUsize::new(0));
    let tools = VetoStopTools::default();
    let outcome = advance(&fixture.store, fixture.target(), &model, &tools, pending()).await.unwrap();
    assert!(matches!(
        outcome,
        AdvanceOutcome::Finished { terminal: Terminal::MaxStepsReached, .. }
    ));
    // Two vetoes were consulted and answered; the max-steps end is not vetoable
    // and must not reach the hook again.
    assert_eq!(tools.consultations.load(Ordering::SeqCst), 2);
    let facts = fixture.facts();
    let (kind, _, ended) = facts.last().unwrap();
    assert_eq!(kind, "run.ended");
    assert_eq!(ended["outcome"], "completed");
    let reason = "The step limit was reached before the task was completed.";
    assert_eq!(
        ended["stop_reason"],
        json!({"kind": "max_steps_reached", "text": reason})
    );
    assert_eq!(ended["message"]["kind"], "run_truncated");
    assert_eq!(ended["message"]["title"], "Previous Run Truncated");
    assert_eq!(
        ended["message"]["content"],
        format!("The previous run was truncated. {reason}")
    );
    let notices: Vec<String> = fixture.db.prepare(
        "SELECT source_key FROM journal WHERE type='input.received' AND source_key LIKE 'hook:%' ORDER BY seq",
    ).unwrap().query_map([], |row| row.get(0)).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(notices.len(), 2, "each veto wrote exactly one notice row");
    assert_eq!(fixture.column("SELECT count(*) FROM inbox"), 0, "every notice was read before the terminal");
}

/// HK-14: "each veto goes one more step, and the ending after the limit is
/// reached is non-vetoable". A stop handler that vetoes every ending cannot
/// keep the Run alive until the step budget runs out: once this Run has used
/// its vetoes, the next ending passes without another consultation.
struct AlwaysVetoTools {
    consultations: AtomicUsize,
}

impl RunTools for AlwaysVetoTools {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("a final-answer run must not prepare tools")
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("a final-answer run must not execute tools")
    }

    fn stop_gate<'a>(
        &'a self, request: anywhere_engine_runtime::execution::StopGateRequest<'a>,
    ) -> anywhere_engine_runtime::execution::StopGatePort<'a> {
        self.consultations.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let key = format!("hook:gate:{}:{}", request.run.run_id, request.step);
            if request.pending.contains(&key) {
                return Ok(Ok(anywhere_engine_runtime::execution::StopGateReply::Held));
            }
            Ok(Ok(anywhere_engine_runtime::execution::StopGateReply::Veto(
                anywhere_engine_runtime::execution::StopVeto {
                    source_key: key,
                    text: "keep going".into(),
                    on_failure: anywhere_engine_runtime::execution::StopFailurePolicy::Pass,
                },
            )))
        })
    }
}

struct PlainAnswerModel(AtomicUsize);

impl RunModel for PlainAnswerModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            ModelExchange {
                outcome: Ok(AssistantMessage {
                    content: "final answer".into(),
                    finished_reason: "stop".into(),
                    ..AssistantMessage::default()
                }),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

// @proves HK-14 K-14
#[tokio::test]
async fn consecutive_stop_vetoes_end_at_the_limit_without_consulting_again() {
    use anywhere_engine_runtime::execution::STOP_VETO_LIMIT;
    // A budget far above the veto limit, so the step cap cannot be what ends this Run.
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "budget": {"max_steps": 500},
        "hooks": {"stop": [{"hooks": [{"id": "gate"}]}]},
    })).await;
    let model = PlainAnswerModel(AtomicUsize::new(0));
    let tools = AlwaysVetoTools { consultations: AtomicUsize::new(0) };
    let outcome = advance(&fixture.store, fixture.target(), &model, &tools, pending()).await.unwrap();
    let AdvanceOutcome::Finished { terminal, .. } = outcome else {
        panic!("the veto limit must end the Run")
    };
    assert_eq!(terminal, Terminal::ModelCompleted, "the limit itself releases the ending");
    // The model is asked once more than the vetoes: the ending after the last
    // veto is the one that passes.
    assert_eq!(model.0.load(Ordering::SeqCst), STOP_VETO_LIMIT + 1, "each veto went one more step");
    assert_eq!(tools.consultations.load(Ordering::SeqCst), STOP_VETO_LIMIT,
        "the ending after the limit is non-vetoable and is not consulted");
    let facts = fixture.facts();
    let (_, _, ended) = facts.last().unwrap();
    assert_eq!(ended["outcome"], "completed");
    // A plain completion, not the budget: the limit released the ending itself.
    assert_eq!(ended["stop_reason"]["kind"], "model_completed");
    assert!(ended.get("message").is_none(), "an ordinary completion carries no reminder");
}

// @scenario hook-terminal-ownership@80c8a15f9b6460cf
#[tokio::test]
async fn the_stop_gate_notice_write_is_idempotent_and_the_terminal_commit_retires_its_unread_rows() {
    let config = json!({"model": {"name": "fixture"}});
    let fixture = Fixture::start(&config).await;
    send(&fixture.store, &fixture.session, "initial", &config).await;
    let grant = fixture.store.acquire_lease(&fixture.session, "m", "gate-test").await.unwrap().unwrap();
    fixture.store.open_run(&fixture.session, "m", "r-gate", &grant.token).await.unwrap().unwrap();
    let snapshot = fixture.store.read_run_snapshot(&fixture.session, "m", "r-gate", &grant.token).await.unwrap();

    // The stop gate writes its veto notice for the current run under its lease.
    let notice = anywhere_engine_store::store::HookNotice {
        run_id: "r-gate",
        source_key: "hook:gate:r-gate:0",
        title: "End Vetoed",
        body: "the tests have not run yet, run them first",
    };
    assert!(fixture.store.write_hook_notice(&fixture.session, "m", &notice, &grant.token).await.unwrap());
    // The same source key never writes twice: first write wins.
    assert!(!fixture.store.write_hook_notice(&fixture.session, "m", &notice, &grant.token).await.unwrap());
    let notices = fixture.store.hook_notice_state(&fixture.session, "m", "r-gate", &grant.token).await.unwrap();
    assert!(notices.pending.contains("hook:gate:r-gate:0"));
    assert!(!notices.committed.contains("hook:gate:r-gate:0"), "a written notice is not folded into the journal yet");
    assert_eq!(fixture.column("SELECT count(*) FROM inbox WHERE hook_run_id='r-gate'"), 1);

    // The terminal commit retires the unread notice in the same transaction.
    let ended = RunCommitRow {
        kind: RunRowKind::RunEnded,
        source_key: "gate-end".into(),
        content: json!({"outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "The model finished its response."}})
            .as_object().unwrap().clone(),
    };
    let committed = fixture.store.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: "m",
        run_id: "r-gate",
        lease: &grant.token,
        expected: snapshot.version,
        rows: &[ended],
    }).await.unwrap();
    assert!(matches!(committed, RunCommitOutcome::Committed { .. }));
    assert_eq!(fixture.column("SELECT count(*) FROM inbox WHERE hook_run_id='r-gate'"), 0);

    // A notice can no longer be written into an ended run.
    assert!(fixture.store.write_hook_notice(&fixture.session, "m", &notice, &grant.token).await.is_err());
}

// @scenario adjudicate-crash-reread@a58a04f8c2aa54b0
// @proves HK-07 HK-10
#[derive(Default)]
struct FaultyStartConsult {
    calls: AtomicUsize,
}

impl RunTools for FaultyStartConsult {
    fn step_boundary_enabled(&self) -> bool {
        true
    }

    fn step_boundary<'a>(
        &'a self,
        request: anywhere_engine_runtime::execution::StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::StepBoundaryOutcome, PortError>> {
        Box::pin(async move {
            if request.point != "exec_start" {
                return Ok(Ok(Vec::new()));
            }
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request.snapshot.pending.len(), 1, "the same waking message is judged again");
            if call == 0 {
                // The first conclusion is consulted but never reaches the journal:
                // the node dies before the start transaction commits.
                return Ok(Err(anywhere_engine_runtime::execution::StepBoundaryFailure {
                    handler_id: "context".into(),
                    reason: "fixture node death",
                }));
            }
            Ok(Ok(vec![anywhere_engine_store::store::BoundaryInjection {
                source_key: format!("hook:context:{}:exec_start", request.run.run_id),
                title: "Project status".into(),
                body: "the second conclusion wins".into(),
            }]))
        })
    }

    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("a final-answer run must not prepare tools")
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("a final-answer run must not execute tools")
    }
}

#[derive(Default)]
struct StatefulBoundary {
    starts: AtomicUsize,
    read_backs: AtomicUsize,
}

impl RunTools for StatefulBoundary {
    fn step_boundary_enabled(&self) -> bool { true }

    fn step_boundary_with_state<'a>(
        &'a self,
        request: anywhere_engine_runtime::execution::StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::BoundaryOutcome, PortError>> {
        use anywhere_engine_runtime::execution::BoundaryConsult;
        use anywhere_engine_store::store::HookAppliedDraft;
        Box::pin(async move {
            if request.point == "exec_start" {
                assert!(request.snapshot.hook_states.is_empty());
                self.starts.fetch_add(1, Ordering::SeqCst);
                Ok(Ok(BoundaryConsult {
                    injections: Vec::new(),
                    applied: vec![HookAppliedDraft {
                        hook_id: "tracker".into(),
                        hook_event: "step_boundary".into(),
                        event_id: "initial-state".into(),
                        action: "pass".into(),
                        boundary_id: "exec_start".into(),
                        title: None,
                        text: None,
                        state: Some(json!({"revision": 12})),
                    }],
                }))
            } else {
                assert_eq!(request.snapshot.hook_states["tracker"]["revision"], 12);
                self.read_backs.fetch_add(1, Ordering::SeqCst);
                Ok(Ok(BoundaryConsult::default()))
            }
        })
    }

    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
        -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("this model does not call tools")
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
        -> PortFuture<'a, ToolCompletion> {
        panic!("this model does not call tools")
    }
}

// @scenario hook-cross-round-state@732162ebab24977f
#[tokio::test]
async fn step_boundary_state_commits_with_input_and_survives_takeover() {
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "hooks": {"step_boundary": [{"hooks": [{"id": "tracker"}]}]},
    })).await;
    let tools = StatefulBoundary::default();
    let first_model = LingerModel::default();
    let mut driver = pin!(advance(&fixture.store, fixture.target(), &first_model, &tools, pending()));
    until_gate(&first_model.started, driver.as_mut()).await;
    assert_eq!(tools.starts.load(Ordering::SeqCst), 1);
    assert_eq!(tools.read_backs.load(Ordering::SeqCst), 1);
    let facts = fixture.facts();
    let applied = facts.iter().position(|row| row.0 == "hook.applied").unwrap();
    assert_eq!(facts[applied - 1].0, "input.received");
    assert_eq!(facts[applied].2["state"], json!({"revision": 12}));

    fixture.db.execute("UPDATE lease SET expires_at = 0", []).unwrap();
    let model = PlainFinalModel(AtomicUsize::new(0));
    let outcome = advance(&fixture.store, AdvanceTarget { holder: "successor", ..fixture.target() },
        &model, &tools, pending()).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(tools.starts.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'hook.applied'"), 1);
    assert_eq!(fixture.column("SELECT json_extract(value, '$.revision') FROM view_tool_state WHERE key = 'hook:tracker'"), 12);
}

// Step 0.4: a step-boundary confirmation has no adjacent commit of this Run
// before it, so its lease read is labeled independent.
#[tokio::test]
async fn step_boundary_lease_confirmation_is_labeled_independent() {
    struct PassBoundary;
    impl RunTools for PassBoundary {
        fn step_boundary_enabled(&self) -> bool { true }
        fn step_boundary<'a>(
            &'a self,
            _: anywhere_engine_runtime::execution::StepBoundaryRequest<'a>,
        ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::StepBoundaryOutcome, PortError>> {
            Box::pin(async move { Ok(Ok(Vec::new())) })
        }
        fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
            -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            Box::pin(async move { Ok(allow_fixture()) })
        }
        fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall)
            -> PortFuture<'a, ToolCompletion> {
            Box::pin(async move {
                ToolCompletion::Result(ToolMessage::new(call, "known device receipt", ToolStatus::Completed))
            })
        }
    }
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "hooks": {"step_boundary": [{"hooks": [{"id": "tracker"}]}]},
    })).await;
    let store = ProbeStore::new(&fixture);
    let model = ReceiptModel::default();
    let outcome = advance(&store, fixture.target(), &model, &PassBoundary, pending()).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    let purposes = store.lease_read_purposes.lock().unwrap().clone();
    assert!(!purposes.is_empty(), "the boundary confirmation read the lease");
    assert_eq!(purposes[0], Some(LeaseReadPurpose::Independent));
    // Every boundary consultation (exec_start plus each step boundary) is
    // independent: no adjacent commit of this Run covers it. The tool-dispatch
    // confirmation that follows is receipt-coverable, so the preceding commit's
    // sample stands in for it inside the freshness window (L-03/L-04) and it
    // reads nothing; only independent reads remain, each with its label.
    assert!(
        !purposes.contains(&Some(LeaseReadPurpose::ReceiptCoverable)),
        "a dispatch confirmation right after its commit needs no read: {purposes:?}"
    );
    assert!(purposes.iter().all(|purpose| purpose.is_some()), "{purposes:?}");
}

struct StatefulStop;

impl RunTools for StatefulStop {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
        -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("this model does not call tools")
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
        -> PortFuture<'a, ToolCompletion> {
        panic!("this model does not call tools")
    }

    fn stop_gate<'a>(&'a self, request: anywhere_engine_runtime::execution::StopGateRequest<'a>)
        -> anywhere_engine_runtime::execution::StopGatePort<'a> {
        use anywhere_engine_runtime::execution::{HookApplied, StopFailurePolicy, StopGateReply, StopVeto};
        Box::pin(async move {
            if request.step == 1 {
                assert!(request.hook_states.is_empty());
                let text = "one more turn".to_owned();
                Ok(Ok(StopGateReply::VetoWithState(StopVeto {
                    source_key: format!("hook:gate:{}:{}", request.run.run_id, request.step),
                    text: text.clone(), on_failure: StopFailurePolicy::Fail,
                }, vec![HookApplied {
                    hook_id: "gate".into(), event_id: "stop-1".into(), action: "veto",
                    text: Some(text), state: json!({"vetoes": 1}),
                }])))
            } else {
                assert_eq!(request.step, 2);
                assert_eq!(request.hook_states["gate"]["vetoes"], 1);
                Ok(Ok(StopGateReply::PassWithState(vec![HookApplied {
                    hook_id: "gate".into(), event_id: "stop-2".into(), action: "pass",
                    text: None, state: Value::Null,
                }])))
            }
        })
    }
}

// @scenario hook-cross-round-state@732162ebab24977f
#[tokio::test]
async fn stop_veto_and_pass_commit_their_state_with_their_effects() {
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "hooks": {"stop": [{"hooks": [{"id": "gate"}]}]},
    })).await;
    // The state-bearing veto row must see the inbox write in its transaction.
    fixture.db.execute_batch("CREATE TRIGGER veto_requires_notice BEFORE INSERT ON journal
        WHEN NEW.type = 'hook.applied' AND json_extract(NEW.content, '$.action') = 'veto'
        AND NOT EXISTS (SELECT 1 FROM inbox WHERE hook_run_id = NEW.run_id AND title = 'End Vetoed')
        BEGIN SELECT RAISE(ABORT, 'veto notice not in transaction'); END;").unwrap();
    let model = FinalAnswerModel(AtomicUsize::new(0));
    let result = advance(&fixture.store, fixture.target(), &model, &StatefulStop, pending()).await.unwrap();
    assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    let facts = fixture.facts();
    let veto = facts.iter().position(|row| row.0 == "hook.applied").unwrap();
    assert_eq!(facts[veto].2["action"], "veto");
    assert_eq!(facts[veto].2["state"], json!({"vetoes": 1}));
    let pass = facts.iter().rposition(|row| row.0 == "hook.applied").unwrap();
    assert_eq!(facts[pass].2["action"], "pass");
    assert_eq!(facts[pass].2.get("state"), Some(&Value::Null));
    assert_eq!(facts[pass + 1].0, "step.ended");
    assert_eq!(facts[pass + 2].0, "run.ended");
    // C-05: the terminal commit also carries the ride-along step.started and
    // model.call, ahead of the pass hook, step.ended and run.ended.
    assert_eq!(fixture.column("SELECT seq - commit_first_seq FROM journal WHERE type = 'run.ended'"), 4);
    assert_eq!(fixture.column("SELECT count(*) FROM view_tool_state WHERE key = 'hook:gate'"), 0);
}

#[derive(Default)]
struct StatefulCompaction(AtomicUsize);

impl RunTools for StatefulCompaction {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
        -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("this model does not call tools")
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall)
        -> PortFuture<'a, ToolCompletion> {
        panic!("this model does not call tools")
    }

    fn pre_compact<'a>(&'a self, request: anywhere_engine_runtime::execution::PreCompactRequest<'a>)
        -> Option<PortFuture<'a, Result<anywhere_engine_runtime::execution::PreCompactOutcome, PortError>>> {
        use anywhere_engine_runtime::execution::PreCompactOutcome;
        use anywhere_engine_store::store::compaction::{CompactionHookAction, CompactionHookState};
        Some(Box::pin(async move {
            assert!(request.hook_states.is_empty());
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(PreCompactOutcome::ContinueWithState(Vec::new(), vec![CompactionHookState {
                hook_id: "summary".into(), event_id: format!("event:{}", request.compaction_key),
                action: CompactionHookAction::Pass, state: json!({"attempts": 1}),
            }]))
        }))
    }

    fn stop_gate<'a>(&'a self, request: anywhere_engine_runtime::execution::StopGateRequest<'a>)
        -> anywhere_engine_runtime::execution::StopGatePort<'a> {
        Box::pin(async move {
            assert_eq!(request.hook_states["summary"]["attempts"], 1);
            Ok(Ok(anywhere_engine_runtime::execution::StopGateReply::Pass))
        })
    }
}

// @scenario hook-cross-round-state@732162ebab24977f
#[tokio::test]
async fn pre_compact_pass_state_is_part_of_the_compaction_batch_and_resident() {
    let seed = json!({"model": {"name": "fixture"}});
    let fixture = Fixture::start(&seed).await;
    let model = PlainFinalModel(AtomicUsize::new(0));
    advance(&fixture.store, fixture.target(), &model, &ReceiptTool::default(), pending()).await.unwrap();
    send(&fixture.store, &fixture.session, "compact-next", &json!({
        "model": {"name": "fixture"}, "context": {"window": 10, "trigger_ratio": 0.5},
        "hooks": {"stop": [{"hooks": [{"id": "gate"}]}]},
    })).await;
    let tools = StatefulCompaction::default();
    let result = advance(&fixture.store, AdvanceTarget { proposed_run_id: "r-compact", ..fixture.target() },
        &model, &tools, pending()).await.unwrap();
    assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(tools.0.load(Ordering::SeqCst), 1);
    let rows = fixture.facts();
    let applied = rows.iter().position(|row| row.0 == "hook.applied").unwrap();
    assert_eq!(rows[applied].2["action"], "pass");
    assert_eq!(rows[applied].2["state"], json!({"attempts": 1}));
    assert_eq!(rows[applied + 1].0, "context.compaction");
    assert_eq!(rows[applied].2["operation_id"], rows[applied + 1].2["operation_id"]);
    assert_eq!(fixture.column("SELECT seq - commit_first_seq FROM journal WHERE type = 'context.compaction'"), 1);
    assert_eq!(fixture.column("SELECT json_extract(value, '$.attempts') FROM view_tool_state WHERE key = 'hook:summary'"), 1);
}

struct PlainFinalModel(AtomicUsize);

impl RunModel for PlainFinalModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.0.fetch_add(1, Ordering::SeqCst);
            ModelExchange {
                outcome: Ok(AssistantMessage {
                    content: format!("final answer {turn}"),
                    finished_reason: "stop".into(),
                    ..AssistantMessage::default()
                }),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

// @proves C-01 C-03 L-04 L-05 S-05
#[tokio::test]
async fn sqlite_stop_and_text_completion_cannot_close_the_same_run_twice() {
    for stop_first in [true, false] {
        let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
        let pause = if stop_first { GateAt::BeforeSql } else { GateAt::BeforeReceipt };
        let gate = CommitGate::new(RunRowKind::RunEnded, pause);
        let store = ProbeStore { gate: Some(&gate), ..ProbeStore::new(&fixture) };
        let model = PlainFinalModel(AtomicUsize::new(0));
        let tools = ReceiptTool::default();
        let mut driver = pin!(advance(&store, fixture.target(), &model, &tools, pending()));
        until_gate(&gate.entered, driver.as_mut()).await;
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"), i64::from(!stop_first));
        let stopper = provider(&store.path).await;
        let stop = stopper.stop_agent(StopAgent {
            product: PRODUCT, session_id: &fixture.session, agent_id: "m", holder: "stopping-node",
        }).await.unwrap();
        gate.resume.notify_one();
        let result = tokio::time::timeout(LIMIT, driver).await.unwrap();
        let reason = if stop_first {
            assert!(matches!(stop, StopOutcome::Accepted { .. }));
            assert_eq!(result.unwrap_err().downcast_ref(), Some(&RunStateError::LeaseLost));
            "user_stopped"
        } else {
            assert!(matches!(stop, StopOutcome::Idle));
            assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
            "model_completed"
        };
        let facts = fixture.facts();
        let terminals: Vec<_> = facts.iter().filter(|row| row.0 == "run.ended").collect();
        assert_eq!(terminals.len(), 1);
        let ended = &terminals[0].2;
        assert_eq!(ended["stop_reason"]["kind"], reason);
        if stop_first {
            assert_eq!(ended["stop_reason"]["text"], "The run was stopped by the user.");
            assert_eq!(ended["message"]["kind"], "run_interrupted");
            assert_eq!(ended["message"]["title"], "Previous Run Interrupted");
            assert_eq!(ended["message"]["by"], "user");
            assert_eq!(
                ended["message"]["content"],
                "The previous run was stopped by the user."
            );
        }
        assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0);
        assert_eq!(model.0.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
// @scenario hook-step-injection@aca9fc6d48f6c6f1
async fn a_conclusion_that_never_committed_is_consulted_again_by_the_taking_over_node() {
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "hooks": {"step_boundary": [{"hooks": [{"id": "context"}]}]},
    })).await;
    fixture.db.execute_batch(
        "CREATE TRIGGER fail_first_terminal BEFORE INSERT ON journal WHEN NEW.type = 'run.ended'
         BEGIN SELECT RAISE(ABORT, 'fixture node death'); END;",
    ).unwrap();
    let model = PlainFinalModel(AtomicUsize::new(0));
    let tools = FaultyStartConsult::default();
    let error = advance(&fixture.store, fixture.target(), &model, &tools, pending())
        .await
        .unwrap_err();
    let mut chain = String::new();
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
    while let Some(current) = cause {
        chain.push_str(&current.to_string());
        chain.push_str("; ");
        cause = current.source();
    }
    assert!(chain.contains("fixture node death"), "{error:?}");
    // The uncommitted conclusion left no durable facts and the node was asked once.
    assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type IN ('run.started', 'input.received', 'run.ended')"),
        0
    );
    assert_eq!(fixture.column("SELECT count(*) FROM inbox"), 1);

    // The taking-over node judges again: the hook is asked a second time and only
    // this round's conclusion is durable.
    fixture.db.execute_batch("DROP TRIGGER fail_first_terminal").unwrap();
    let outcome = advance(
        &fixture.store,
        AdvanceTarget { holder: "successor", ..fixture.target() },
        &model,
        &tools,
        pending(),
    ).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(tools.calls.load(Ordering::SeqCst), 2);
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
    let notices: Vec<String> = fixture.db.prepare(
        "SELECT content FROM journal WHERE type='input.received' AND source_key LIKE 'hook:%' ORDER BY seq",
    ).unwrap().query_map([], |row| row.get::<_, String>(0))
        .unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(notices.len(), 1, "only the second conclusion reached the journal");
    assert!(notices[0].contains("the second conclusion wins"));
    assert!(!notices[0].contains("fixture node death"));
}

// @scenario hook-step-injection@aca9fc6d48f6c6f1
// @scenario folded-context-body-release@10aeae6eca2cd4fe
#[tokio::test]
async fn a_boundary_reports_compaction_until_the_next_committed_input() {
    let config = json!({"model": {"name": "fixture"}});
    let fixture = Fixture::start(&config).await;
    let store = &fixture.store;
    let session = &fixture.session;
    let run_id = "r-compacted";
    let grant = store.acquire_lease(session, "m", "before-compaction").await.unwrap().unwrap();
    store.open_run(session, "m", run_id, &grant.token).await.unwrap().unwrap();
    send(store, session, "retained", &config).await;
    store.intake_step(session, "m", run_id, &grant.token).await.unwrap();
    let before = store.read_run_snapshot(session, "m", run_id, &grant.token).await.unwrap();
    assert_eq!(before.context.len(), 2);
    let retained = before.context.last().unwrap().clone();
    let scope = CompactionScope {
        product_id: PRODUCT.product_id,
        session_id: session,
        agent_id: "m",
        run_id,
        lease: &grant.token,
        expected: before.version,
        step: before.step,
    };
    let boundary = store.peek_step_boundary(session, "m", run_id, &grant.token, before.step).await.unwrap();
    assert!(!boundary.compacted);
    let operation = CompactionOperation {
        operation_id: before.compaction.operation_id(run_id, before.step).unwrap(),
        trigger: CompactionTrigger::Predictive,
        intent_through: None,
        hook_notes: Vec::new(),
        hook_applied: Vec::new(),
    };
    let result = CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut: *before.context_coordinates.last().unwrap(),
        summary: "Compacted fixture input".into(),
        message: json!({"role":"system-reminder","kind":"context_compacted","title":"Context Compacted",
            "content":"Earlier input was summarized", "timestamp":0.0,"metadata":{}}),
        archive: CompactionArchive {
            device_id: "fixture".into(),
            path: "/isolated/.anywhere/compaction/context.md".into(),
        },
        model: None,
        usage: None,
    };
    store.begin_compaction(scope, &operation, RunWriteGuard::unrestricted()).await.unwrap();
    store.commit_compaction(scope, &operation, &result, RunWriteGuard::unrestricted()).await.unwrap();
    assert_eq!(
        fixture.column("SELECT count(*) FROM view_context WHERE state = 'folded' AND message IS NULL"),
        1,
    );
    assert!(store.release_lease(session, "m", &grant.token).await.unwrap());

    let successor = store.acquire_lease(session, "m", "after-compaction").await.unwrap().unwrap();
    let after = store.read_run_snapshot(session, "m", run_id, &successor.token).await.unwrap();
    assert!(after.context.contains(&retained));
    assert!(!after.context.contains(&before.context[0]));
    send(store, session, "new-input", &config).await;
    let boundary = store.peek_step_boundary(session, "m", run_id, &successor.token, after.step).await.unwrap();
    assert!(boundary.compacted);
    assert_eq!(boundary.pending.len(), 1);
    store.intake_frozen_step(
        session, "m", run_id, &successor.token, after.step,
        BoundaryIntake {
            arrivals: boundary.pending.iter().map(|input| input.arrival).collect(),
            injections: Vec::new(),
            applied: Vec::new(),
            terminal: None,
        },
        RunWriteGuard::unrestricted(),
    ).await.unwrap();
    let boundary = store.peek_step_boundary(session, "m", run_id, &successor.token, after.step).await.unwrap();
    assert!(!boundary.compacted);
    assert!(boundary.pending.is_empty());
}

/// A target naming a product the agent does not belong to is refused by the
/// Store before any lease is written. The Runtime maps that to `Idle`: no Run is
/// opened, no model is called, no lease is taken or released, and it is not an
/// error the dispatcher would count as a failure.
#[tokio::test]
async fn a_target_under_the_wrong_product_claims_nothing_and_opens_no_run() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let store = ProbeStore::new(&fixture);
    let model = ReceiptModel::default();
    let tool = ReceiptTool::default();
    let before = fixture.facts();
    let outcome = tokio::time::timeout(
        LIMIT,
        advance(
            &store,
            AdvanceTarget { product_id: "other-product", holder: "intruder", proposed_run_id: "r-trespass", ..fixture.target() },
            &model,
            &tool,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Idle), "{outcome:?}");
    assert_eq!(fixture.column("SELECT count(*) FROM lease"), 0, "no lease was taken");
    assert_eq!(fixture.facts(), before, "no journal fact was written");
    assert_eq!(model.0.load(Ordering::SeqCst), 0, "the model was never called");

    // The same agent under its own product is admitted as usual afterwards.
    let outcome = tokio::time::timeout(
        LIMIT,
        advance(&store, fixture.target(), &model, &tool, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(outcome, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "r-original")
    );
}


/// CP-02: a model double that counts how often the Runtime projects the context
/// to decide on predictive compaction.
#[derive(Default)]
struct CountingModel {
    calls: AtomicUsize,
    estimates: AtomicUsize,
}

impl RunModel for CountingModel {
    type Forwarding = ();

    fn estimate_context_tokens(
        &self,
        _run: &RunIdentity,
        _config: &EffectiveConfig,
        _context: &[Message],
    ) -> Option<u64> {
        self.estimates.fetch_add(1, Ordering::SeqCst);
        // Far below any trigger: the estimate decides, and never compacts.
        Some(1)
    }

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.calls.fetch_add(1, Ordering::SeqCst);
            let mut reply = AssistantMessage {
                finished_reason: "stop".into(),
                ..AssistantMessage::default()
            };
            match (turn, context.last()) {
                (0, _) => {
                    reply.finished_reason = "tool_calls".into();
                    reply.tool_calls.push(ToolCall {
                        id: "side-effect-1".into(),
                        name: "FixtureEffect".into(),
                        side_effect: true,
                        ..ToolCall::default()
                    });
                }
                (1, Some(Message::Tool(result))) => {
                    assert_eq!(result.outcome, ToolStatus::Completed);
                    reply.content = "done".into();
                }
                _ => panic!("model call repeated"),
            }
            ModelExchange {
                outcome: Ok(reply),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

// @proves CP-02
// Two steps. Only the first step has no usage baseline, so the context is
// projected exactly once. After the first model call the Store declares the
// context's usage, and every later boundary reads that baseline instead of
// projecting the request again (CP-02: the estimate reads the usage baseline
// and projects the request only while that baseline is invalid).
#[tokio::test]
async fn predictive_projects_the_context_only_until_the_store_declares_usage() {
    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let store = ProbeStore::new(&fixture);
    let model = CountingModel::default();
    advance(&store, fixture.target(), &model, &ReceiptTool::default(), pending())
        .await
        .unwrap();
    assert_eq!(model.calls.load(Ordering::SeqCst), 2, "two steps ran");
    assert_eq!(
        model.estimates.load(Ordering::SeqCst),
        1,
        "one projection before the Store's usage baseline exists, none after"
    );
}

/// One Store commit is the closed span `[commit_first_seq, seq]` on its last row.
/// Earlier rows of that commit leave `commit_first_seq` empty.
fn journal_commit_groups(db: &Connection) -> Vec<Vec<String>> {
    let mut statement = db
        .prepare("SELECT seq, type, commit_first_seq FROM journal ORDER BY seq")
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<i64>>(2)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    commit_groups(&rows)
}

fn commit_groups(rows: &[(i64, String, Option<i64>)]) -> Vec<Vec<String>> {
    let mut groups = Vec::new();
    let mut index = 0;
    while index < rows.len() {
        let Some(offset) = rows[index..].iter().position(|(_, _, first)| first.is_some()) else {
            groups.extend(rows[index..].iter().map(|(_, kind, _)| vec![kind.clone()]));
            break;
        };
        let anchor = index + offset;
        let start = rows[anchor].2.expect("anchor names its first row");
        let start_at = rows
            .iter()
            .position(|(seq, _, _)| *seq == start)
            .unwrap_or_else(|| panic!("commit_first_seq {start} does not match a journal row"));
        if start_at > index {
            groups.extend(rows[index..start_at].iter().map(|(_, kind, _)| vec![kind.clone()]));
        }
        groups.push(
            rows[start_at..=anchor]
                .iter()
                .map(|(_, kind, _)| kind.clone())
                .collect(),
        );
        index = anchor + 1;
    }
    groups
}

fn has_sequence(group: &[String], sequence: &[&str]) -> bool {
    group.windows(sequence.len()).any(|window| {
        window.iter().zip(sequence).all(|(row, expected)| row == expected)
    })
}

fn group_with<'a>(groups: &'a [Vec<String>], kind: &str, nth: usize) -> &'a [String] {
    groups
        .iter()
        .filter(|group| group.iter().any(|row| row == kind))
        .nth(nth)
        .unwrap_or_else(|| panic!("missing {kind} #{nth} in {groups:?}"))
}

struct ScriptedModel {
    calls: AtomicUsize,
    tool_name: Option<&'static str>,
    final_text: &'static str,
}

impl RunModel for ScriptedModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.calls.fetch_add(1, Ordering::SeqCst);
            let mut reply = AssistantMessage {
                finished_reason: "stop".into(),
                ..AssistantMessage::default()
            };
            if turn == 0 && let Some(name) = self.tool_name {
                reply.finished_reason = "tool_calls".into();
                reply.content = "先读一下".into();
                reply.reasoning = "需要文件".into();
                reply.tool_calls.push(ToolCall {
                    id: "call-1".into(),
                    name: name.into(),
                    side_effect: true,
                    ..ToolCall::default()
                });
            } else {
                reply.content = self.final_text.into();
            }
            ModelExchange {
                outcome: Ok(reply),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

struct ExternalRead(AtomicUsize);

impl RunTools for ExternalRead {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(allow_fixture()) })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            ToolCompletion::Result(ToolMessage::new(call, "file body", ToolStatus::Completed))
        })
    }
}

// @scenario one-run@2d73abece65a1a46
#[tokio::test]
async fn one_run_groups_the_model_answer_with_the_next_commit() {
    let fixture = Fixture::start_request(
        &json!({"model": {"name": "fixture"}}),
        "R-1",
        "看日志",
        Some("看日志"),
    )
    .await;
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("Read"),
        final_text: "看完了",
    };
    let tool = ExternalRead(AtomicUsize::new(0));
    let result = tokio::time::timeout(
        LIMIT,
        advance(&fixture.store, fixture.target(), &model, &tool, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        result,
        AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
    ));
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    let groups = journal_commit_groups(&fixture.db);
    let dispatched = group_with(&groups, "tool.dispatched", 0);
    assert!(
        has_sequence(dispatched, &["step.started", "model.call", "tool.dispatched"]),
        "第一步的 step.started、model.call、tool.dispatched 应同一次提交: {groups:?}"
    );
    let closed = group_with(&groups, "tool.ended", 0);
    assert!(
        has_sequence(closed, &["tool.ended", "step.ended"]),
        "tool.ended 与 step.ended 应同一次提交: {groups:?}"
    );
    let terminal = group_with(&groups, "run.ended", 0);
    assert!(
        has_sequence(terminal, &["step.started", "model.call", "step.ended", "run.ended"]),
        "纯文本末步应一次终局提交: {groups:?}"
    );
    let resolved = group_with(&groups, "tools.resolved", 0);
    assert!(
        has_sequence(resolved, &["tools.resolved", "input.received"]),
        "initial tools.resolved 紧接步边界时应同一提交且排在注入行之前: {groups:?}"
    );
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended'"),
        1
    );
    let (status, title, outcome): (String, Option<String>, Option<String>) = fixture
        .db
        .query_row(
            "SELECT status, last_title, last_outcome FROM view_agent WHERE agent_id = 'm'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(status, "idle");
    assert_eq!(title.as_deref(), Some("看日志"));
    assert_eq!(outcome.as_deref(), Some("completed"));
}

struct HoldingPreTool {
    entered: Notify,
    release: Notify,
    deny: bool,
    executions: AtomicUsize,
}

impl RunTools for HoldingPreTool {
    fn pre_tool<'a>(
        &'a self,
        _request: anywhere_engine_runtime::execution::PreToolRequest<'a>,
    ) -> anywhere_engine_runtime::execution::PreToolFuture<'a> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            if self.deny {
                Ok(Some(anywhere_engine_runtime::execution::PreToolConsult {
                    outcome: anywhere_engine_runtime::execution::PreToolOutcome::Deny {
                        basis: Map::new(),
                        text: "hook denied".into(),
                    },
                    applied: Vec::new(),
                }))
            } else {
                Ok(None)
            }
        })
    }

    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(allow_fixture()) })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            self.executions.fetch_add(1, Ordering::SeqCst);
            ToolCompletion::Result(ToolMessage::new(call, "file body", ToolStatus::Completed))
        })
    }
}

// @scenario slow-pre-tool-before-commit@905d424927c9b161
#[tokio::test]
async fn pre_tool_hook_sees_no_persisted_model_answer() {
    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("Read"),
        final_text: "看完了",
    };
    let tool = HoldingPreTool {
        entered: Notify::new(),
        release: Notify::new(),
        deny: false,
        executions: AtomicUsize::new(0),
    };
    let mut driver = pin!(advance(&fixture.store, fixture.target(), &model, &tool, pending()));
    until_gate(&tool.entered, driver.as_mut()).await;
    let groups = journal_commit_groups(&fixture.db);
    assert!(
        !groups.iter().any(|group| group.iter().any(|kind| kind == "model.call" || kind == "step.started")),
        "调用前钩子返回前，step.started 与 model.call 不得落库: {groups:?}"
    );
    assert_eq!(tool.executions.load(Ordering::SeqCst), 0);
    tool.release.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    let groups = journal_commit_groups(&fixture.db);
    let dispatched = group_with(&groups, "tool.dispatched", 0);
    assert!(
        has_sequence(dispatched, &["step.started", "model.call", "tool.dispatched"]),
        "放行后 step.started、model.call、tool.dispatched 应同一次提交: {groups:?}"
    );
    assert_eq!(tool.executions.load(Ordering::SeqCst), 1);
}

// @scenario slow-pre-tool-before-commit@905d424927c9b161
#[tokio::test]
async fn denied_pre_tool_commits_the_model_answer_with_the_denial() {
    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("Read"),
        final_text: "不再调用",
    };
    let tool = HoldingPreTool {
        entered: Notify::new(),
        release: Notify::new(),
        deny: true,
        executions: AtomicUsize::new(0),
    };
    let mut driver = pin!(advance(&fixture.store, fixture.target(), &model, &tool, pending()));
    until_gate(&tool.entered, driver.as_mut()).await;
    tool.release.notify_one();
    let result = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap();
    assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(tool.executions.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.column(
            "SELECT count(*) FROM journal WHERE type = 'tool.ended' AND json_extract(content, '$.outcome') = 'denied'"
        ),
        1
    );
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 0);
    let groups = journal_commit_groups(&fixture.db);
    let answered = group_with(&groups, "model.call", 0);
    assert!(
        answered.iter().any(|kind| kind == "tool.ended"),
        "拒绝后完成态 model.call 应与 tool.ended(denied) 同一次提交: {groups:?}"
    );
}

// @scenario model-answered-uncommitted-crash@900e52e50cd9ece3
#[tokio::test]
async fn model_answered_uncommitted_crash_is_reasked() {
    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("Read"),
        final_text: "看完了",
    };
    let tool = HoldingPreTool {
        entered: Notify::new(),
        release: Notify::new(),
        deny: false,
        executions: AtomicUsize::new(0),
    };
    {
        let mut driver = pin!(advance(&fixture.store, fixture.target(), &model, &tool, pending()));
        until_gate(&tool.entered, driver.as_mut()).await;
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"), 0);
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'step.started'"), 0);
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"), 0);
    }
    expire(&fixture);
    let resumed = tokio::time::timeout(
        LIMIT,
        advance(&fixture.store, fixture.target(), &model, &ExternalRead(AtomicUsize::new(0)), pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(resumed, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(model.calls.load(Ordering::SeqCst), 2, "接手从上一个提交点重问");
    let content: String = fixture
        .db
        .query_row(
            "SELECT json_extract(content, '$.message.content') FROM journal WHERE type = 'model.call'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(content, "看完了");
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 0);
}

// @proves C-02 C-05 L-09
#[tokio::test]
async fn a_lost_lease_discards_the_buffered_model_answer() {
    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::ModelCall, GateAt::LeaseDeniedBeforeSql);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("Read"),
        final_text: "不会再到",
    };
    let error = tokio::time::timeout(
        LIMIT,
        advance(&store, fixture.target(), &model, &ExternalRead(AtomicUsize::new(0)), pending()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&RunStateError::LeaseLost));
    assert_eq!(model.calls.load(Ordering::SeqCst), 1, "失权后不重问");
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'step.started'"), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'run.ended'"), 0);
}

// @scenario stop-before-model-persisted@f2500edbc242a58c
#[tokio::test]
// stop.md: when the stop node is not the buffer holder and the live document is
// empty, no `model.call` is written (no empty `model.call(interrupted)`).
async fn stop_on_another_node_with_no_live_output_writes_no_model_call() {
    let fixture = Fixture::start(&json!({"model": {"name": "fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::ModelCall, GateAt::BeforeSql);
    let store = ProbeStore {
        gate: Some(&gate),
        ..ProbeStore::new(&fixture)
    };
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("Read"),
        final_text: "不会再到",
    };
    let tool = ExternalRead(AtomicUsize::new(0));
    let mut driver = pin!(advance(&store, fixture.target(), &model, &tool, pending()));
    until_gate(&gate.entered, driver.as_mut()).await;
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'model.call'"), 0);
    let stopper = provider(&fixture.root.path().join("engine.db")).await;
    let stop = stopper
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: "m",
            holder: "other-node",
        })
        .await
        .unwrap();
    assert!(matches!(stop, StopOutcome::Accepted { .. }));
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&RunStateError::LeaseLost));
    assert_eq!(tool.0.load(Ordering::SeqCst), 0);
    let groups = journal_commit_groups(&fixture.db);
    assert!(
        groups.iter().all(|group| group.iter().all(|kind| kind != "model.call")),
        "另一节点 live 全空时不写 model.call，包括空正文的 interrupted: {groups:?}"
    );
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended'"), 0);
    assert_eq!(
        fixture.column(
            "SELECT count(*) FROM journal WHERE type = 'run.ended' AND json_extract(content, '$.stop_reason.kind') = 'user_stopped'"
        ),
        1
    );
}

// @proves CF-01 R-02 PV-11
#[tokio::test]
async fn a_null_retry_or_idle_timeout_option_is_dropped_at_intake_and_falls_back_to_the_default() {
    // The store derives the Runtime configuration with `catalog_config::resolve`, whose
    // model derivation copies a member only when it is not `null` — the same rule the
    // intake validator's `declared()` applies. A `null` `max_retries` / `output_idle_timeout_s`
    // therefore never reaches `EffectiveModel::parse`: the step sees the option as
    // undeclared and uses the engine default. Nothing is rejected at load or before the
    // call; the socket dials, and R-02 runs whichever budget is in effect.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    // A TCP read can stop before the end of the headers or the JSON body.
    // Closing with unread bytes can turn the intended 429 into a connection
    // reset on Windows. Count only complete requests.
    let (hits_tx, hits_rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        for stream in listener.incoming().take(12) {
            let mut stream = stream.unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut request = BufReader::new(&stream);
            let mut length = None;
            loop {
                let mut line = String::new();
                assert_ne!(request.read_line(&mut line).unwrap(), 0, "incomplete headers");
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = Some(value.trim().parse::<u64>().unwrap());
                }
            }
            let length = length.expect("request body length");
            assert_eq!(io::copy(&mut request.take(length), &mut io::sink()).unwrap(), length);
            hits_tx.send(()).unwrap();
            stream.write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            ).unwrap();
        }
    });
    // (key set to null, the other budget fields left declared, attempts the default budget runs)
    for (key, attempts) in [("max_retries", 11), ("output_idle_timeout_s", 1)] {
        let mut model_config = json!({
            "name":"fixture-model", "provider":"openai-responses", "base_url": base_url,
            "max_retries": 0, "timeout_s": 10, "output_idle_timeout_s": 10,
        });
        model_config[key] = Value::Null;
        let fixture = Fixture::start(&json!({"model": model_config})).await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(Vec::new())
        });
        let outcome = advance(&fixture.store, fixture.target(), &model, &ReceiptTool::default(), pending())
            .await
            .unwrap();
        assert!(
            matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::Failed, .. }),
            "{key}"
        );
        let calls: Vec<Value> = fixture
            .facts()
            .into_iter()
            .filter(|(kind, _, _)| kind == "model.call")
            .map(|(_, _, content)| content)
            .collect();
        let [call] = calls.as_slice() else {
            panic!("{key}: expected exactly one model.call")
        };
        // `max_retries: null` was dropped, so the default 10 ran instead of the declared 0.
        // `output_idle_timeout_s: null` was dropped too; the declared `max_retries: 0` held.
        assert_eq!(call["attempts"], attempts, "{key}: {call}");
        assert_eq!(call["retries"].as_array().map(Vec::len), Some(attempts - 1), "{key}: {call}");
        // The provider was dialled and answered; this is not a configuration rejection.
        assert_eq!(call["failure_kind"], "retryable", "{key}: {call}");
        assert!(call["reason"].as_str().is_some_and(|reason| reason.contains("429")), "{key}: {call}");
    }
    // Every attempt reached the provider: 11 + 1 requests, none refused before the call.
    assert_eq!(hits_rx.try_iter().count(), 12);
}

struct DispatchDeliveryTool;

impl RunTools for DispatchDeliveryTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async move {
            let mut result = ToolMessage::new(
                call,
                r#"{"agent_id":"child","status":"dispatched"}"#,
                ToolStatus::Completed,
            );
            result.metadata.insert(
                "child_agent_id".into(),
                anywhere_engine_core::Value::String("child".into()),
            );
            Ok(ToolAuthorization::Delivery {
                basis: Map::new(),
                action: anywhere_engine_store::store::ToolDeliveryAction::CreateSubagent(
                    anywhere_engine_store::store::ChildDispatch {
                        definition_name: "reader".into(),
                        agent_name: None,
                        title: Some("读日志".into()),
                        task: "读日志".into(),
                        config: json!({"skills": [{"name": "sample"}]}).as_object().unwrap().clone(),
                        permission: anywhere_engine_store::store::ChildPermission::Inherit,
                        background: Vec::new(),
                        workspaces: None,
                    },
                ),
                result,
            })
        })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async { panic!("a delivery is not handed to an executor") })
    }
}

// @scenario dispatch-subagent-with-step-end@74be28e7e5fbf14f
#[tokio::test]
async fn unique_subagent_dispatch_shares_the_step_close_commit() {
    let fixture = Fixture::start(&json!({
        "model": {"name": "fixture"},
        "subagents": [{"name": "reader"}],
    }))
    .await;
    let model = ScriptedModel {
        calls: AtomicUsize::new(0),
        tool_name: Some("DispatchSubagent"),
        final_text: "已派出",
    };
    let result = tokio::time::timeout(
        LIMIT,
        advance(&fixture.store, fixture.target(), &model, &DispatchDeliveryTool, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(
        fixture.column(
            "SELECT count(*) FROM view_agent WHERE parent_agent_id = 'm' AND creation_state = 'dispatched'"
        ),
        1
    );
    assert_eq!(fixture.column("SELECT count(*) FROM delivery_outbox"), 1);
    assert_eq!(
        fixture.column("SELECT count(*) FROM journal WHERE agent_id != 'm' AND type = 'session.created'"),
        0
    );
    let groups = journal_commit_groups(&fixture.db);
    let dispatched = group_with(&groups, "tool.dispatched", 0);
    assert!(
        ["step.started", "model.call", "tool.dispatched", "tool.ended", "step.ended"]
            .iter()
            .all(|kind| dispatched.contains(&(*kind).to_string())),
        "唯一派遣应随步收尾同一次提交: {groups:?}"
    );
}

// @scenario responses-continuation@62e077b875bac4d2
#[tokio::test]
async fn committed_subagent_dispatch_with_a_lost_receipt_replays_native_reply() {
    use model_native_http::{PROTOCOLS, assert_native, assert_no_native, serve};

    for (provider, path) in PROTOCOLS {
        let (base_url, worker) = serve(provider, path, "DispatchSubagent", &[Some("a-first"), None]);
        let fixture = Fixture::start(&json!({
            "model": {"name":"fixture", "provider":provider, "base_url":base_url, "max_retries":0},
            "subagents": [{"name": "reader"}],
        }))
        .await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(vec![ResponsesTool {
                custom_grammar: None,
                name: "DispatchSubagent".into(),
                description: "Dispatch a fixture subagent".into(),
                parameters: json!({"type":"object"}),
                side_effect: false,
                inbox_wait_only: false,
                title: None,
            }])
        });
        let submissions = AtomicUsize::new(0);
        let store = ProbeStore {
            lose_delivery_receipt: Some(&submissions),
            ..ProbeStore::new(&fixture)
        };
        let result = tokio::time::timeout(
            LIMIT,
            advance(&store, fixture.target(), &model, &DispatchDeliveryTool, pending()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(result, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
        assert_eq!(submissions.load(Ordering::SeqCst), 1);
        assert_eq!(store.reloads.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.column("SELECT count(*) FROM delivery_outbox"), 1);
        assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.dispatched'"), 1);

        let requests = worker.join().unwrap();
        assert_no_native(&requests[0]);
        assert_native(provider, &requests[1], "a-first", "same-call");
    }
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
