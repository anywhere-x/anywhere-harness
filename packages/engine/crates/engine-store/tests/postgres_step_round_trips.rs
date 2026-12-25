//! W17a audit: the exact statement account of one workflow parent Run on
//! PostgreSQL, at the concurrency where commit grouping does not land.
//!
//! Every Store call the `--workload workflow` parent issues is replayed
//! through the public Store API, in the order the recorded trace shows them.
//! Each call is bracketed by two `pg_stat_statements` snapshots of this
//! test's private database, so the difference is exactly what that call sent.
//! A count is statements the server executed, `BEGIN` and `COMMIT` included:
//! the vendored PostgreSQL driver sends no pipeline (one `Sync` per `run` in
//! `connection/executor.rs`), so one statement is one round trip.
//!
//! The test prints one line per call and asserts the account it measured is
//! the account this audit recorded on HEAD, so a later change that adds or
//! removes a statement has to update this file.

#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::{Duration, Instant}};

use anywhere_engine_store::{
    bench_sql,
    providers::postgres::PostgresProvider,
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
    connection::Connection,
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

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
// W18 (HEAD 069622f2 → the batched intake projection): the single-session
// intake now collects its cards and writes `view_timeline` once per intake
// instead of once per fact, and its review inputs and detail sources the same
// way, through the one `IntakeProjection` the grouped path already used. The
// stored rows are unchanged (`postgres_intake_projection_equivalence`); only
// the statement count moved:
//   claim_and_open_run:first     13 → 12   (view_timeline 2 → 1)
//   child:claim_run_with_boundary 15 → 13  (view_timeline 2 → 1,
//                                           view_subagent_detail_source 2 → 1)
// The parent's `subagent_change_rev` UPDATE and the child's parent `raise` each
// remain one statement of their own: they notify the parent, and merging
// either into the intake writer would give it that writer's precondition
// (the parent's head equals the child's), which the single-session path does
// not have.
const EXPECTED: &[(&str, i64)] = &[
    ("admit", 7),
    ("claim_and_open_run:first", 12),
    ("intake_step:empty", 1),
    ("commit:boundary-notice", 7),
    ("commit:write-dispatch(model)", 6),
    ("commit:tool-close", 8),
    // The locked guard supplies the source; no second lookup before reservation.
    ("commit:child-dispatch(delivery)", 9),
    ("commit:wait-park(release)", 8),
    ("claim_and_open_run:resume", 11),
    ("intake_step:result", 9),
    ("commit:answer(model,terminal)", 9),
    ("delivery:dispatch-claim", 5),
    // Both applies use the route in the claim and still fence it under lock.
    // These are delivery counts, separate from the parent's dispatch commit.
    ("delivery:dispatch-apply", 11),
    ("delivery:result-claim", 5),
    ("delivery:result-apply", 8),
    ("delivery:resolve_inbox_wait", 12),
    ("child:claim_run_with_boundary", 13),
    ("child:commit:read-dispatch(model)", 8),
    ("child:commit:tool-close", 9),
    ("child:commit:answer(model,terminal)", 11),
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

    /// The transaction envelope and its fences: BEGIN, COMMIT, the session
    /// advisory lock, and a statement whose only job is a guard read.
    fn fixed(&self) -> i64 {
        self.statements.iter().filter(|(_, sql)| {
            self.is(sql, "BEGIN") || self.is(sql, "COMMIT") || self.is(sql, "ROLLBACK")
                || sql.contains("pg_advisory_xact_lock") || sql.contains("READ_GUARDS")
        }).map(|(n, _)| *n).sum()
    }

    /// Statements that change nothing durable.
    fn reads(&self) -> i64 {
        self.statements.iter().filter(|(_, sql)| {
            !self.write(sql) && !self.is(sql, "BEGIN") && !self.is(sql, "COMMIT")
                && !sql.contains("pg_advisory_xact_lock") && !sql.contains("READ_GUARDS")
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
    worker: PostgresProvider,
    inspect: PgConnection,
}

/// Everything the later half of the parent Run needs from the first half.
struct Parent {
    session: String,
    child: String,
}

async fn snapshot(inspect: &mut PgConnection) -> Vec<(String, i64)> {
    query_as::<_, (String, i64)>(
        "SELECT query, calls::bigint FROM public.pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND toplevel AND strpos(query, 'pg_stat_statements') = 0
         ORDER BY query",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap()
}

fn measured<'a, T: Send + 'a>(
    label: &'static str,
    inspect: &'a mut PgConnection,
    call: impl std::future::Future<Output = T> + Send + 'a,
) -> impl std::future::Future<Output = (T, Call)> + Send + 'a {
    // Debug builds stack every nested SQL future of an unboxed call; the
    // provider boxes its transaction body for the same reason. So does this.
    measured_inner(label, inspect, Box::pin(call))
}

async fn measured_inner<'a, T: Send + 'a>(
    label: &'static str,
    inspect: &'a mut PgConnection,
    call: std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>,
) -> (T, Call) {
    let before: std::collections::HashMap<String, i64> = snapshot(inspect).await.into_iter().collect();
    let started = Instant::now();
    let (result, phases, _batch) = bench_sql::capture(call).await;
    let wall = started.elapsed();
    let mut out = Call { label, wall_ns: wall.as_nanos(), ..Call::default() };
    for (sql, calls) in snapshot(inspect).await {
        let previous = before.get(&sql).copied().unwrap_or(0);
        if calls > previous {
            out.statements.push((calls - previous, sql));
            out.total += calls - previous;
        }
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
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin).await.unwrap();
    let database = format!("step_trips_{random}");
    admin.execute(format!("CREATE DATABASE {database}").as_str()).await.unwrap();
    let scoped = options.database(&database).options([("search_path", "public")]);
    let result = tokio::spawn(async move {
        let mut setup = PgConnection::connect_with(&scoped).await.unwrap();
        setup.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
        pg_statement_counts::require_statement_capacity(&mut setup).await;
        // One connection. Each call is the only writer of this test, so no
        // two of its commits can ever share a physical batch.
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap()
            .with_output_mask_factory(OutputMaskFactory::new(|config| {
                config.get("model_output_redaction")?.as_array()?
                    .iter().any(|word| word == "fixture-hidden")
                    .then(|| OutputMask::new(|text| text.replace("fixture-hidden", "[redacted]")))
            }));
        worker.initialize_schema().await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        test(Fixture { worker, inspect }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

async fn create(worker: &PostgresProvider) -> String {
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
    worker: &PostgresProvider, session: &str, agent: &str, run: &str, token: &LeaseToken,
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
    let (scheduled, call) = measured("admit", &mut fixture.inspect, fixture.worker.submit_pending_message(PreparedUserMessage {
        agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
        session_id: &session, request_id: "start", body: "write the draft, have a subagent read it, finish", title: None, metadata: None,
    })).await;
    assert!(matches!(scheduled.unwrap().1.admission, MessageAdmission::Delivered(_)));
    calls.push(call);

    // 2. claim_and_open_run: first start
    let (outcome, call) = measured("claim_and_open_run:first", &mut fixture.inspect, fixture.worker.claim_run_with_boundary(
        PRODUCT.product_id, &session, AGENT, RUN, "parent-node", true, RunWriteGuard::unrestricted(),
    )).await;
    calls.push(call);
    let (token, opened_at) = opened(outcome, OpenedRunKind::Started);

    // 3. intake_step at the first boundary: nothing new
    let (intake, call) = measured("intake_step:empty", &mut fixture.inspect, fixture.worker.intake_step(&session, AGENT, RUN, &token)).await;
    calls.push(call);
    let mut current = intake.unwrap().version;
    assert_eq!(current, opened_at, "an empty boundary changes nothing");

    // 4. the initial tools and the step-0 environment notice share one
    //    commit (C-03: `tools.resolved` and the boundary it precedes)
    let notice = [
        row(RunRowKind::ToolsResolved, "initial-tools", json!({"mode":"initial","sources":[]})),
        environment_notice(0),
    ];
    let (outcome, call) = measured("commit:boundary-notice", &mut fixture.inspect, commit(&fixture.worker, &session, AGENT, RUN, &token, current, &notice)).await;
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
    let (outcome, call) = measured("commit:write-dispatch(model)", &mut fixture.inspect, commit(&fixture.worker, &session, AGENT, RUN, &token, current, &write)).await;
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
    let (outcome, call) = measured("commit:tool-close", &mut fixture.inspect, commit(&fixture.worker, &session, AGENT, RUN, &token, current, &close)).await;
    calls.push(call);
    current = version(outcome.unwrap());

    // 7. the step-1 environment notice (the workspace list changed)
    let notice = [environment_notice(1)];
    let (outcome, call) = measured("commit:boundary-notice", &mut fixture.inspect, commit(&fixture.worker, &session, AGENT, RUN, &token, current, &notice)).await;
    calls.push(call);
    current = version(outcome.unwrap());

    // 8. intake_step before the dispatch step: nothing new
    let (intake, call) = measured("intake_step:empty", &mut fixture.inspect, fixture.worker.intake_step(&session, AGENT, RUN, &token)).await;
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
    let (outcome, call) = measured("commit:child-dispatch(delivery)", &mut fixture.inspect, fixture.worker.commit_run_with_delivery(
        request(&session, AGENT, RUN, &token, current, &dispatch),
        ToolDelivery { dispatch_source_key: "dispatch-2", action: &action },
        RunWriteGuard::unrestricted(),
    )).await;
    calls.push(call);
    current = version(outcome.unwrap());
    let child = child_agent_id_for(&session, "bench-dispatch").unwrap();

    // 10. intake_step before the wait step: nothing new
    let (intake, call) = measured("intake_step:empty", &mut fixture.inspect, fixture.worker.intake_step(&session, AGENT, RUN, &token)).await;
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
    let (outcome, call) = measured("commit:wait-park(release)", &mut fixture.inspect, fixture.worker.commit_run_releasing_lease(
        request(&session, AGENT, RUN, &token, current, &park),
    )).await;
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
    let (outcome, call) = measured("child:claim_run_with_boundary", &mut fixture.inspect, fixture.worker.claim_run_with_boundary(
        PRODUCT.product_id, &parent.session, &parent.child, CHILD_RUN, "child-node", true, RunWriteGuard::unrestricted(),
    )).await;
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
    let (outcome, call) = measured("child:commit:read-dispatch(model)", &mut fixture.inspect, commit(
        &fixture.worker, &parent.session, &parent.child, CHILD_RUN, &token, current, &read,
    )).await;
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
    let (outcome, call) = measured("child:commit:tool-close", &mut fixture.inspect, commit(
        &fixture.worker, &parent.session, &parent.child, CHILD_RUN, &token, current, &close,
    )).await;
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
    let (outcome, call) = measured("child:commit:answer(model,terminal)", &mut fixture.inspect, commit(
        &fixture.worker, &parent.session, &parent.child, CHILD_RUN, &token, current, &answer,
    )).await;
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
    let (claimed, call) = measured(claim_label, &mut fixture.inspect, fixture.worker.claim_delivery(&pending.delivery_id)).await;
    calls.push(call);
    let claim = claimed.unwrap().expect("the due delivery is claimable");
    let (effect, call) = measured(apply_label, &mut fixture.inspect, fixture.worker.apply_delivery(&claim, "delivery-node")).await;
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
        let (resolved, call) = measured("delivery:resolve_inbox_wait", &mut fixture.inspect,
            fixture.worker.resolve_inbox_wait(PRODUCT.product_id, &parent.session, AGENT)).await;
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
    let (outcome, call) = measured("claim_and_open_run:resume", &mut fixture.inspect, fixture.worker.claim_run_with_boundary(
        PRODUCT.product_id, &parent.session, AGENT, RUN, "parent-node", true, RunWriteGuard::unrestricted(),
    )).await;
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
    let (outcome, call) = measured("commit:tool-close", &mut fixture.inspect, commit(
        &fixture.worker, &parent.session, AGENT, RUN, &token, resume_at, &close,
    )).await;
    calls.push(call);
    version(outcome.unwrap());

    // 14. intake_step reads the child's result
    let (intake, call) = measured("intake_step:result", &mut fixture.inspect, fixture.worker.intake_step(&parent.session, AGENT, RUN, &token)).await;
    calls.push(call);
    let current = intake.unwrap().version;

    // 15. intake_step at the boundary before the final step: nothing new
    let (intake, call) = measured("intake_step:empty", &mut fixture.inspect, fixture.worker.intake_step(&parent.session, AGENT, RUN, &token)).await;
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
    let (outcome, call) = measured("commit:answer(model,terminal)", &mut fixture.inspect, commit(&fixture.worker, &parent.session, AGENT, RUN, &token, current, &answer)).await;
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
