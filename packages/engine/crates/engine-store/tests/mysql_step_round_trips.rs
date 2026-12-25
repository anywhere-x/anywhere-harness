//! W17a audit: the same workflow Run as `postgres_step_round_trips`, on
//! MySQL, for the side-by-side account.
//!
//! A count is statement events the server recorded for this test's own
//! connections (`performance_schema.events_statements_history_long`), `BEGIN`
//! and `COMMIT` included, with driver prepare/close/ping excluded. The MySQL
//! driver sends no pipeline either, so one event is one round trip.
//!
//! The row shapes are the same calls in the same order; only the numbers
//! differ, and those differences are what this audit reports.

#![cfg(feature = "database-contract-tests")]

use std::{env, num::NonZeroU32, time::{Duration, Instant}};

use anywhere_engine_store::{
    bench_sql,
    providers::mysql::MysqlProvider,
    store::{
        BlockingStore, ChildDispatch, ChildPermission, ClaimedRun, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect, LeaseToken, MessageAdmission,
        NewSession, OpenedRunKind, PreparedUserMessage, ProductSource, RunClaimStore, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, StoreError, ToolDelivery, ToolDeliveryAction,
        child_agent_id_for, environment_source_key,
        observe::{OutputMask, OutputMaskFactory},
    },
};
use serde_json::{Value, json};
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
    product_id: "step-round-trips",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "parent-run";
const CHILD_RUN: &str = "child-run";
/// The wait's block id: built here so no credential-shaped literal is in source.
const BLOCK: &str = "bench-wait-block";

/// Timing replays per call. Each replay is one writer on its own session.
const REPLAYS: usize = 10;

// The account this audit measured on HEAD ac08b7b0, filled from the test's
// own first run (PostgreSQL 16.9 / MySQL 9.7.4) and locked since.
// Filled from the first run of this test; see the report in .w17a-logs.
//
// W18 is the control for this file, not a change to it. PostgreSQL's intake
// stopped writing one `view_timeline` statement per fact (13 → 12 and
// 15 → 13 there); MySQL's intake already wrote its cards in one multi-row
// INSERT (`run.rs::insert_timeline_cards`), so the two intake calls keep the
// account measured on ac08b7b0. A move here is a regression of that shape,
// not an improvement to record.
const EXPECTED: &[(&str, i64)] = &[
    ("admit", 6),
    ("claim_and_open_run:first", 17),
    ("intake_step:empty", 1),
    ("commit:boundary-notice", 8),
    ("commit:write-dispatch(model)", 8),
    ("commit:tool-close", 9),
    ("commit:child-dispatch(delivery)", 15),
    ("commit:wait-park(release)", 9),
    ("claim_and_open_run:resume", 8),
    ("intake_step:result", 12),
    ("commit:answer(model,terminal)", 11),
    ("delivery:dispatch-claim", 6),
    ("delivery:dispatch-apply", 13),
    ("delivery:result-claim", 6),
    ("delivery:result-apply", 10),
    ("delivery:resolve_inbox_wait", 10),
    ("child:claim_run_with_boundary", 16),
    ("child:commit:read-dispatch(model)", 9),
    ("child:commit:tool-close", 10),
    ("child:commit:answer(model,terminal)", 15),
];

fn declaration() -> Value {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read", "Write"],
        },
        "permission": {"preset": "readonly"},
        "subagents": [{ "name": "review", "label": "Draft review", "description": "Read the draft and report the review." }],
    })
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.to_owned(), content: content.as_object().unwrap().clone() }
}

fn model_call(key: &str, text: &str, calls: Value) -> RunCommitRow {
    row(RunRowKind::ModelCall, key, json!({
        "outcome": "completed", "attempts": 1, "retries": [],
        "message": {"role": "assistant", "content": text, "tool_calls": calls},
    }))
}

/// One measured Store call: what it sent, how long it took, its bench phases.
#[derive(Default)]
struct Call {
    label: &'static str,
    /// Every distinct statement with the number of times this call sent it.
    statements: Vec<(i64, String)>,
    total: i64,
    wall_ns: u128,
    phases: Vec<(String, u64, u64)>,
}

impl Call {
    fn class(&self, needle: &str) -> i64 {
        self.statements.iter().filter(|(_, sql)| sql.contains(needle)).map(|(n, _)| *n).sum()
    }

    fn is(&self, sql: &str, word: &str) -> bool {
        sql.trim_end_matches(';').eq_ignore_ascii_case(word)
    }

    /// The transaction envelope and its fences: START TRANSACTION, COMMIT, a
    /// named session lock, and a statement whose only job is a guard read.
    fn fixed(&self) -> i64 {
        self.statements.iter().filter(|(_, sql)| {
            self.is(sql, "START TRANSACTION") || self.is(sql, "COMMIT") || self.is(sql, "ROLLBACK")
                || sql.contains("GET_LOCK(") || sql.starts_with("SELECT /*+ JOIN_FIXED_ORDER() */ arch.archived")
        }).map(|(n, _)| *n).sum()
    }

    /// Statements that change nothing durable.
    fn reads(&self) -> i64 {
        self.statements.iter().filter(|(_, sql)| {
            !self.write(sql) && !self.is(sql, "START TRANSACTION") && !self.is(sql, "COMMIT")
                && !sql.contains("GET_LOCK(") && !sql.starts_with("SELECT /*+ JOIN_FIXED_ORDER() */ arch.archived")
        }).map(|(n, _)| *n).sum()
    }

    fn write(&self, sql: &str) -> bool {
        let head = sql.trim_start();
        head.starts_with("INSERT") || head.starts_with("UPDATE") || head.starts_with("DELETE")
    }

    /// Business writes: statements that change durable facts.
    fn business(&self) -> i64 {
        self.statements.iter().filter(|(_, sql)| self.write(sql)).map(|(n, _)| *n).sum()
    }

    fn line(&self, index: usize) -> String {
        let phases: Vec<String> = self.phases.iter().map(|(phase, count, ns)| {
            format!("{phase}x{count}={:.3}", *ns as f64 / 1e6)
        }).collect();
        format!(
            "{index:>2} {:<22} stmts={:>2} fixed={:>2} business={:>2} reads={:>2} wall={:.3}ms  [{}]",
            self.label, self.total, self.fixed(), self.business(), self.reads(),
            self.wall_ns as f64 / 1e6, phases.join(" "),
        )
    }
}

struct Fixture {
    worker: MysqlProvider,
    inspect: MySqlConnection,
}

/// Everything the later half of the parent Run needs from the first half.
struct Parent {
    session: String,
    child: String,
}

/// The statement events this test's connections sent to the server, newest
/// last, with what the server ran inside triggers and routines left out.
///
/// A round trip is a statement the client sent: one prepared execute
/// (`statement/com/Execute`), or the text of `BEGIN`/`COMMIT`. Events named
/// `statement/sp/...` and the repeated statements a trigger runs are the
/// server's own work inside one client statement; counting them would count
/// one round trip several times over. This is the per-event view of what the
/// existing `mysql_claim_round_trips` test sums by thread.
async fn history(inspect: &mut MySqlConnection) -> Vec<(String, i64)> {
    let rows: Vec<(String, String)> = query_as(
        "SELECT h.EVENT_NAME, COALESCE(h.SQL_TEXT, '') FROM performance_schema.events_statements_history_long AS h
         JOIN performance_schema.threads AS t ON t.THREAD_ID = h.THREAD_ID
         WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
         ORDER BY h.TIMER_START",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    let mut out: Vec<(String, i64)> = Vec::new();
    for (event, text) in rows {
        let sql = match event.as_str() {
            "statement/sql/begin" => "START TRANSACTION".to_owned(),
            "statement/sql/commit" => "COMMIT".to_owned(),
            "statement/sql/rollback" => "ROLLBACK".to_owned(),
            "statement/com/Execute" => text.split_whitespace().collect::<Vec<_>>().join(" "),
            // Prepare, close, ping and reset are driver housekeeping, and
            // `statement/sp/*` is work the server does inside one statement.
            _ => continue,
        };
        match out.last_mut() {
            Some((seen, n)) if *seen == sql => *n += 1,
            _ => out.push((sql, 1)),
        }
    }
    out
}

fn measured<'a, T: Send + 'a>(
    label: &'static str,
    fixture: &'a mut Fixture,
    call: impl FnOnce(&'a MysqlProvider) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>,
) -> impl std::future::Future<Output = (T, Call)> + Send + 'a {
    // Debug builds stack every nested SQL future of an unboxed call; the
    // provider boxes its transaction body for the same reason. So does this.
    let Fixture { worker, inspect } = fixture;
    measured_inner(label, inspect, worker, call(worker))
}

async fn measured_inner<'a, T: Send + 'a>(
    label: &'static str,
    inspect: &'a mut MySqlConnection,
    worker: &'a MysqlProvider,
    call: std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>,
) -> (T, Call) {
    let before = history(inspect).await.len();
    let started = Instant::now();
    let (result, phases, _batch) = bench_sql::capture(call).await;
    let wall = started.elapsed();
    // The pool may still be returning a connection after COMMIT, and a
    // connection returning to the pool can run a trailing statement. Wait
    // until the pool reports idle, as the existing MySQL round-trip tests do,
    // then read what landed. `worker` is the provider this call ran on.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !worker.test_pool_is_idle() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("all fixture checkouts returned to their pools");
    let mut out = Call { label, wall_ns: wall.as_nanos(), ..Call::default() };
    for (sql, calls) in history(inspect).await.into_iter().skip(before) {
        out.statements.push((calls, sql));
        out.total += calls;
    }
    for sample in phases {
        let value = serde_json::to_value(sample).unwrap();
        out.phases.push((
            value["phase"].as_str().unwrap_or("?").to_owned(),
            value["count"].as_u64().unwrap_or(0),
            value["elapsed_ns"].as_u64().unwrap_or(0),
        ));
    }
    (result, out)
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require ANYWHERE_TEST_MYSQL_URL")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    enable_statement_consumers(&mut setup).await;
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))").fetch_one(&mut setup).await.unwrap();
    let database = format!("step_trips_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut setup).await.unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        // One connection: each call is the only writer of this test.
        let worker = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap()
            .with_output_mask_factory(OutputMaskFactory::new(|config| {
                config.get("model_output_redaction")?.as_array()?
                    .iter().any(|word| word == "fixture-hidden")
                    .then(|| OutputMask::new(|text| text.replace("fixture-hidden", "[redacted]")))
            }));
        worker.initialize_schema().await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        test(Fixture { worker, inspect }).await;
    }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut setup).await.unwrap();
    result.unwrap();
}

async fn enable_statement_consumers(conn: &mut MySqlConnection) {
    query("UPDATE performance_schema.setup_consumers SET ENABLED = 'YES'
           WHERE NAME IN ('global_instrumentation', 'thread_instrumentation', 'events_statements_current',
                           'events_statements_history', 'events_statements_history_long')")
        .execute(&mut *conn).await.unwrap();
    let enabled: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM performance_schema.setup_consumers
         WHERE NAME LIKE 'events_statements_%' AND ENABLED = 'YES'")
        .fetch_one(&mut *conn).await.unwrap();
    assert!(enabled >= 3, "statement consumers must be enabled, got {enabled}");
}

async fn create(worker: &MysqlProvider) -> String {
    // Every replay is a new session of the same product; the creation request
    // id is what makes two sessions distinct (SK-03).
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let request_id = format!("create-{}", NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    let SessionAdmission::Created(session) = worker.create_session_current(
        NewSession { product: PRODUCT, request_id: &request_id, main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fixture must create an agent") };
    session
}

fn version(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a commit, got {outcome:?}")
    };
    version
}

fn opened(outcome: Result<ClaimedRun, StoreError>, kind: OpenedRunKind) -> (LeaseToken, RunVersion) {
    let opened = outcome.unwrap();
    let ClaimedRun::Opened { grant, run } = opened else { panic!("the Run must open as {kind:?}, got {opened:?}") };
    assert_eq!(run.kind, kind);
    (grant.token, run.snapshot.version)
}

/// A commit through the ordinary guarded entry (`write.rs:760`).
async fn commit(
    worker: &MysqlProvider, session: &str, agent: &str, run: &str, token: &LeaseToken,
    expected: RunVersion, rows: &[RunCommitRow],
) -> Result<RunCommitOutcome, StoreError> {
    let result = worker.commit_run(request(session, agent, run, token, expected, rows)).await;
    if let Err(error) = &result {
        eprintln!("commit refused: rows={:?} expected={expected:?} error={error:?}", rows.iter().map(|row| row.kind.name()).collect::<Vec<_>>());
    }
    result
}

fn request<'a>(
    session: &'a str, agent: &'a str, run: &'a str, token: &'a LeaseToken, expected: RunVersion, rows: &'a [RunCommitRow],
) -> RunCommit<'a> {
    RunCommit { product_id: PRODUCT.product_id, session_id: session, agent_id: agent, run_id: run, lease: token, expected, rows }
}

/// A CF-19 environment reminder injected at a step boundary (R-11 names the
/// row by the step it belongs to).
fn environment_notice(step: u64) -> RunCommitRow {
    row(RunRowKind::BoundaryNotice, &environment_source_key(RUN, step), json!({
        "kind":"system_notice", "source":"environment", "title":"Environment Notice",
        "messages":[{"role":"system-reminder", "kind":"workspace_init",
            "title":"Current Workspace", "content":format!("workspace-{step}")}],
        "tool_state_update":{"environment":{"version":1,"workspaces":{},"ordinal":step}}
    }))
}

/// Calls 1..10 of the parent, in the order `--workload workflow` issues them.
/// The names are the row shapes: the engine-server trace labels
/// (`commit_other` / `commit_model` / `commit_model_terminal`) only cover the
/// guarded entry, and this audit also counts the two entries the trace does
/// not sample (`commit_run_with_delivery`, `commit_run_releasing_lease`).
fn parent_first_half<'a>(
    fixture: &'a mut Fixture, calls: &'a mut Vec<Call>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Parent> + Send + 'a>> {
    Box::pin(parent_first_half_inner(fixture, calls))
}

async fn parent_first_half_inner(fixture: &mut Fixture, calls: &mut Vec<Call>) -> Parent {
    let session = create(&fixture.worker).await;
    let declared = declaration();

    // 1. admit
    let (scheduled, call) = measured("admit", fixture, |w| Box::pin(w.submit_pending_message(PreparedUserMessage {
        agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
        session_id: &session, request_id: "start", body: "write the draft, have a subagent read it, finish", title: None, metadata: None,
    }))).await;
    assert!(matches!(scheduled.unwrap().1.admission, MessageAdmission::Delivered(_)));
    calls.push(call);

    // 2. claim_and_open_run: first start
    let (outcome, call) = measured("claim_and_open_run:first", fixture, |w| Box::pin(w.claim_run_with_boundary(
        PRODUCT.product_id, &session, AGENT, RUN, "parent-node", true, RunWriteGuard::unrestricted(),
    ))).await;
    calls.push(call);
    let (token, opened_at) = opened(outcome, OpenedRunKind::Started);

    // 3. intake_step at the first boundary: nothing new
    let (intake, call) = measured("intake_step:empty", fixture, |w| Box::pin(w.intake_step(&session, AGENT, RUN, &token))).await;
    calls.push(call);
    let mut current = intake.unwrap().version;
    assert_eq!(current, opened_at, "an empty boundary changes nothing");

    // 4. the initial tools and the step-0 environment notice share one
    //    commit (C-03: `tools.resolved` and the boundary it precedes)
    let notice = [
        row(RunRowKind::ToolsResolved, "initial-tools", json!({"mode":"initial","sources":[]})),
        environment_notice(0),
    ];
    let (outcome, call) = measured("commit:boundary-notice", fixture, |w| Box::pin(commit(w, &session, AGENT, RUN, &token, current, &notice))).await;
    calls.push(call);
    current = version(outcome.unwrap());

    // 5. P1: the model proposes Write, dispatched in the same commit
    let write = [
        row(RunRowKind::StepStarted, "step-1", json!({})),
        model_call("model-1", "", json!([
            {"id": "bench-write", "name": "Write", "arguments": {"path": "draft.txt", "content": "benchmark workflow draft\n"}},
        ])),
        row(RunRowKind::ToolDispatched, "dispatch-1", json!({
            "call_id": "bench-write", "arguments": {"path": "draft.txt"}, "allow_basis": {},
        })),
    ];
    let (outcome, call) = measured("commit:write-dispatch(model)", fixture, |w| Box::pin(commit(w, &session, AGENT, RUN, &token, current, &write))).await;
    calls.push(call);
    current = version(outcome.unwrap());

    // 6. the Write result closes the step
    let close = [
        row(RunRowKind::ToolEnded, "result-1", json!({
            "call_id": "bench-write", "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": "bench-write", "content": "written"},
        })),
        row(RunRowKind::StepEnded, "step-end-1", json!({"outcome": "completed"})),
    ];
    let (outcome, call) = measured("commit:tool-close", fixture, |w| Box::pin(commit(w, &session, AGENT, RUN, &token, current, &close))).await;
    calls.push(call);
    current = version(outcome.unwrap());

    // 7. the step-1 environment notice (the workspace list changed)
    let notice = [environment_notice(1)];
    let (outcome, call) = measured("commit:boundary-notice", fixture, |w| Box::pin(commit(w, &session, AGENT, RUN, &token, current, &notice))).await;
    calls.push(call);
    current = version(outcome.unwrap());

    // 8. intake_step before the dispatch step: nothing new
    let (intake, call) = measured("intake_step:empty", fixture, |w| Box::pin(w.intake_step(&session, AGENT, RUN, &token))).await;
    calls.push(call);
    assert_eq!(intake.unwrap().version, current);

    // 9. P2: DispatchSubagent, through the delivery entry
    let dispatch = [
        row(RunRowKind::StepStarted, "step-2", json!({})),
        model_call("model-2", "", json!([
            {"id": "bench-dispatch", "name": "DispatchSubagent", "arguments": {"template": "review"}},
        ])),
        row(RunRowKind::ToolDispatched, "dispatch-2", json!({
            "call_id": "bench-dispatch", "arguments": {"template": "review"}, "allow_basis": {},
        })),
        row(RunRowKind::ToolEnded, "result-2", json!({
            "call_id": "bench-dispatch", "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": "bench-dispatch", "content": "{\"status\":\"dispatched\"}"},
        })),
        row(RunRowKind::StepEnded, "step-end-2", json!({"outcome": "completed"})),
    ];
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "review".into(),
        agent_name: None,
        title: Some("Review the draft".into()),
        task: "Read draft.txt in the current workspace and report the review".into(),
        config: json!({}).as_object().unwrap().clone(),
        permission: ChildPermission::Inherit,
        background: Vec::new(),
        workspaces: None,
    });
    let (outcome, call) = measured("commit:child-dispatch(delivery)", fixture, |w| Box::pin(w.commit_run_with_delivery(
        request(&session, AGENT, RUN, &token, current, &dispatch),
        ToolDelivery { dispatch_source_key: "dispatch-2", action: &action },
        RunWriteGuard::unrestricted(),
    ))).await;
    calls.push(call);
    current = version(outcome.unwrap());
    let child = child_agent_id_for(&session, "bench-dispatch").unwrap();

    // 10. intake_step before the wait step: nothing new
    let (intake, call) = measured("intake_step:empty", fixture, |w| Box::pin(w.intake_step(&session, AGENT, RUN, &token))).await;
    calls.push(call);
    assert_eq!(intake.unwrap().version, current);

    // 11. P3: WaitMailbox parks the parent and releases the lease
    let park = [
        row(RunRowKind::StepStarted, "step-3", json!({})),
        model_call("model-3", "", json!([
            {"id": "bench-wait", "name": "WaitMailbox", "arguments": {}},
        ])),
        row(RunRowKind::ToolDispatched, "dispatch-3", json!({
            "call_id": "bench-wait", "arguments": {}, "allow_basis": {},
        })),
        row(RunRowKind::WaitStarted, &format!("block-start:{BLOCK}"), json!({
            "awaiting": "inbox", "deadline": 4_000_000_000.0,
            "block_id": BLOCK, "call_id": "bench-wait",
        })),
    ];
    let (outcome, call) = measured("commit:wait-park(release)", fixture, |w| Box::pin(w.commit_run_releasing_lease(
        request(&session, AGENT, RUN, &token, current, &park),
    ))).await;
    calls.push(call);
    assert!(matches!(outcome.unwrap(), RunCommitOutcome::Committed { lease_remaining_seconds: None, .. }));

    Parent { session, child }
}

/// The child's Run: apply the delivery, start, read, answer.
fn child_run<'a>(
    fixture: &'a mut Fixture, parent: &'a Parent, calls: &'a mut Vec<Call>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(child_run_inner(fixture, parent, calls))
}

async fn child_run_inner(fixture: &mut Fixture, parent: &Parent, calls: &mut Vec<Call>) {
    let created = deliver_dispatch(fixture, calls).await;
    assert_eq!(created, parent.child, "the DispatchSubagent delivery creates the child");

    // The scheduler's claim of the child: always a single-member batch.
    let (outcome, call) = measured("child:claim_run_with_boundary", fixture, |w| Box::pin(w.claim_run_with_boundary(
        PRODUCT.product_id, &parent.session, &parent.child, CHILD_RUN, "child-node", true, RunWriteGuard::unrestricted(),
    ))).await;
    calls.push(call);
    let (token, current) = opened(outcome, OpenedRunKind::Started);

    let read = [
        row(RunRowKind::StepStarted, "child-step-1", json!({})),
        model_call("child-model-1", "", json!([
            {"id": "bench-read", "name": "Read", "arguments": {"path": "draft.txt"}},
        ])),
        row(RunRowKind::ToolDispatched, "child-dispatch", json!({
            "call_id": "bench-read", "arguments": {"path": "draft.txt"}, "allow_basis": {},
        })),
    ];
    let (outcome, call) = measured("child:commit:read-dispatch(model)", fixture, |w| Box::pin(commit(
        &w, &parent.session, &parent.child, CHILD_RUN, &token, current, &read,
    ))).await;
    calls.push(call);
    let current = version(outcome.unwrap());
    // The Read result closes the child's first step (ToolClose).
    let close = [
        row(RunRowKind::ToolEnded, "child-result", json!({
            "call_id": "bench-read", "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": "bench-read", "content": "benchmark workflow draft\n"},
        })),
        row(RunRowKind::StepEnded, "child-step-end-1", json!({"outcome": "completed"})),
    ];
    let (outcome, call) = measured("child:commit:tool-close", fixture, |w| Box::pin(commit(
        &w, &parent.session, &parent.child, CHILD_RUN, &token, current, &close,
    ))).await;
    calls.push(call);
    let current = version(outcome.unwrap());

    // The child's answer ends its Run (four rows: a text terminal).
    let answer = [
        row(RunRowKind::StepStarted, "child-step-2", json!({})),
        model_call("child-model-2", "benchmark review complete", json!([])),
        row(RunRowKind::StepEnded, "child-step-end-2", json!({"outcome": "completed"})),
        row(RunRowKind::RunEnded, "child-run-end", json!({
            "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "benchmark review complete"},
        })),
    ];
    let (outcome, call) = measured("child:commit:answer(model,terminal)", fixture, |w| Box::pin(commit(
        &w, &parent.session, &parent.child, CHILD_RUN, &token, current, &answer,
    ))).await;
    calls.push(call);
    version(outcome.unwrap());
}

/// Apply the next due cross-agent delivery, as the delivery pump does after
/// the commit that planned it (O-05). Used twice in this workflow: for the
/// DispatchSubagent delivery (which creates the child) and for the child's
/// result (which wakes the parked parent). W16 owns this path's own round
/// trips; this audit records the two calls and evaluates nothing here.
/// Returns the agent the delivery acted on.
/// The DispatchSubagent delivery: apply creates the child agent.
fn deliver_dispatch<'a>(
    fixture: &'a mut Fixture, calls: &'a mut Vec<Call>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    Box::pin(deliver_next_body(fixture, calls, "delivery:dispatch-claim", "delivery:dispatch-apply"))
}

/// The child's result delivery: apply puts it in the parent's Inbox.
fn deliver_result<'a>(
    fixture: &'a mut Fixture, calls: &'a mut Vec<Call>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    Box::pin(deliver_next_body(fixture, calls, "delivery:result-claim", "delivery:result-apply"))
}

async fn deliver_next_body(
    fixture: &mut Fixture, calls: &mut Vec<Call>, claim_label: &'static str, apply_label: &'static str,
) -> String {
    let boundary = fixture.worker.delivery_scan_boundary().await.unwrap();
    let due = fixture.worker.due_deliveries(boundary, None, 4).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one due delivery, got {}", due.len()) };
    let (claimed, call) = measured(claim_label, fixture, |w| Box::pin(w.claim_delivery(&pending.delivery_id))).await;
    calls.push(call);
    let claim = claimed.unwrap().expect("the due delivery is claimable");
    let (effect, call) = measured(apply_label, fixture, |w| Box::pin(w.apply_delivery(&claim, "delivery-node"))).await;
    calls.push(call);
    let DeliveryEffect::Applied { agent_id: child, .. } = effect.unwrap() else { panic!("the delivery applies") };
    child
}

/// Resolve the parent's Inbox wait after the child's result landed in its
/// Inbox. This is the delivery pump's second write transaction for a delivery
/// that finds a waiter (the first is `apply_delivery`). W16 owns this path.
fn resolve_parent_wait<'a>(
    fixture: &'a mut Fixture, parent: &'a Parent, calls: &'a mut Vec<Call>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let (resolved, call) = measured("delivery:resolve_inbox_wait", fixture, |w| Box::pin(w.resolve_inbox_wait(PRODUCT.product_id, &parent.session, AGENT))).await;
        calls.push(call);
        assert!(resolved.unwrap().is_some(), "the parked parent's Inbox wait resolves");
    })
}

/// Calls 12..16 of the parent: resume on the child's result and answer.
fn parent_second_half<'a>(
    fixture: &'a mut Fixture, parent: &'a Parent, calls: &'a mut Vec<Call>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(parent_second_half_inner(fixture, parent, calls))
}

async fn parent_second_half_inner(fixture: &mut Fixture, parent: &Parent, calls: &mut Vec<Call>) {
    // 12. claim_and_open_run: resume
    let (outcome, call) = measured("claim_and_open_run:resume", fixture, |w| Box::pin(w.claim_run_with_boundary(
        PRODUCT.product_id, &parent.session, AGENT, RUN, "parent-node", true, RunWriteGuard::unrestricted(),
    ))).await;
    calls.push(call);
    let (token, resume_at) = opened(outcome, OpenedRunKind::Resumed);

    // 13. the resume closes the WaitMailbox step first: an open tool call
    //     blocks the step boundary (R-01 reads the Inbox only at a boundary).
    let close = [
        row(RunRowKind::ToolEnded, "result-3", json!({
            "call_id": "bench-wait", "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": "bench-wait",
                        "content": "<tool-result>{\"agent_id\":\"child\",\"text\":\"benchmark review complete\"}</tool-result>"},
        })),
        row(RunRowKind::StepEnded, "step-end-3", json!({"outcome": "completed"})),
    ];
    let (outcome, call) = measured("commit:tool-close", fixture, |w| Box::pin(commit(
        &w, &parent.session, AGENT, RUN, &token, resume_at, &close,
    ))).await;
    calls.push(call);
    version(outcome.unwrap());

    // 14. intake_step reads the child's result
    let (intake, call) = measured("intake_step:result", fixture, |w| Box::pin(w.intake_step(&parent.session, AGENT, RUN, &token))).await;
    calls.push(call);
    let current = intake.unwrap().version;

    // 15. intake_step at the boundary before the final step: nothing new
    let (intake, call) = measured("intake_step:empty", fixture, |w| Box::pin(w.intake_step(&parent.session, AGENT, RUN, &token))).await;
    calls.push(call);
    assert_eq!(intake.unwrap().version, current);

    // 16. P4: the final answer ends the Run
    let answer = [
        row(RunRowKind::StepStarted, "step-4", json!({})),
        model_call("model-4", "benchmark workflow complete", json!([])),
        row(RunRowKind::StepEnded, "step-end-4", json!({"outcome": "completed"})),
        row(RunRowKind::RunEnded, "run-end", json!({
            "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "benchmark workflow complete"},
        })),
    ];
    let (outcome, call) = measured("commit:answer(model,terminal)", fixture, |w| Box::pin(commit(w, &parent.session, AGENT, RUN, &token, current, &answer))).await;
    calls.push(call);
    version(outcome.unwrap());
}

fn shape(calls: &[Call]) -> Vec<(&'static str, i64)> {
    calls.iter().map(|call| (call.label, call.total)).collect()
}

#[tokio::test]
async fn a_workflow_parent_run_costs_the_recorded_statements_per_store_call() {
    isolated(|mut fixture| async move {
        // One untimed run warms the statement cache and planner statistics,
        // then the measured replays start from the state production runs in.
        let mut warm = Vec::new();
        let parent = parent_first_half(&mut fixture, &mut warm).await;
        child_run(&mut fixture, &parent, &mut warm).await;
        deliver_result(&mut fixture, &mut warm).await;
        resolve_parent_wait(&mut fixture, &parent, &mut warm).await;
        parent_second_half(&mut fixture, &parent, &mut warm).await;

        let mut runs: Vec<Vec<Call>> = Vec::new();
        for _ in 0..REPLAYS {
            let mut calls = Vec::new();
            let parent = parent_first_half(&mut fixture, &mut calls).await;
            child_run(&mut fixture, &parent, &mut calls).await;
            deliver_result(&mut fixture, &mut calls).await;
            resolve_parent_wait(&mut fixture, &parent, &mut calls).await;
            parent_second_half(&mut fixture, &parent, &mut calls).await;
            runs.push(calls);
        }
        let first = &runs[0];
        for (index, calls) in runs.iter().enumerate().skip(1) {
            assert_eq!(shape(calls), shape(first), "replay {index} sent a different statement account");
        }

        // Median wall time per call across the replays, with one phase list
        // from the median replay of that call.
        let mut shown: Vec<Call> = Vec::new();
        for (index, call) in first.iter().enumerate() {
            let mut order: Vec<usize> = (0..runs.len()).collect();
            order.sort_unstable_by_key(|run| runs[*run][index].wall_ns);
            let middle = order[order.len() / 2];
            shown.push(Call { wall_ns: runs[middle][index].wall_ns, phases: runs[middle][index].phases.clone(), ..Call::default() });
            shown.last_mut().unwrap().label = call.label;
            shown.last_mut().unwrap().statements = call.statements.clone();
            shown.last_mut().unwrap().total = call.total;
        }

        let mut text = String::from("\nW17a workflow Run, one writer; statements = round trips\n");
        let mut parent_total = 0;
        let mut child_total = 0;
        let mut delivery_total = 0;
        for (index, call) in shown.iter().enumerate() {
            if call.label.starts_with("child:") { child_total += call.total; }
            else if call.label.starts_with("delivery:") { delivery_total += call.total; }
            else { parent_total += call.total; }
            text.push_str(&call.line(index + 1));
            text.push('\n');
        }
        text.push_str(&format!(
            "   parent total = {parent_total} statements; child = {child_total}; delivery (W16, recorded only) = {delivery_total}\n"));
        for call in &shown {
            text.push_str(&format!("   [{}] sent:\n", call.label));
            for (n, sql) in &call.statements {
                text.push_str(&format!("      {n}x {}\n", sql.chars().take(160).collect::<String>()));
            }
        }
        eprintln!("{text}");

        assert_eq!(shown.iter().filter(|call| !call.label.starts_with("child:") && !call.label.starts_with("delivery:")).count(), 16,
            "a workflow parent Run issues these Store calls:\n{text}");
        for (label, want) in EXPECTED {
            let got: Vec<i64> = shown.iter().filter(|call| call.label == *label).map(|call| call.total).collect();
            assert!(!got.is_empty(), "the workflow no longer issues {label}");
            for n in &got {
                assert_eq!(*n, *want, "[{label}] now costs {n} statements, the recorded account is {want}\n{text}");
            }
        }
        assert_eq!(
            shown.len(),
            EXPECTED.iter().map(|(label, _)| shown.iter().filter(|call| call.label == *label).count()).sum::<usize>(),
            "a call the account does not name appeared:\n{text}",
        );
    }).await;
}
