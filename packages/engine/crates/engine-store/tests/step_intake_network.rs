#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{
    collections::BTreeMap,
    env,
    num::NonZeroU32,
    sync::{Mutex, mpsc},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider},
    store::{
        BlockRun, BlockingStore, BoundaryInjection, BoundaryIntake, BoundaryIntakeOutcome, ClaimedRun, CompactionScope,
        CreateSessionWithBackground, CreationBackground,
        CompactionStore, HookNotice, InboxWaitStatus, LeaseStatus, MessageAdmission,
        LeaseStore, LeaseToken, NewSession, OpenedRun, OpenedRunKind,
        PendingCompactionConfig, PreparedUserMessage, ProductSource, RunClaimStore, RunCommit, RunCommitRow,
        RunCommitStore, RunIntakeStore, RunRowKind,
        RunPurpose, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StepIntake, StopAgent,
        StopOutcome, StopStore, StoreError, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
        compaction::CompactionInput, observe::{ObserveStore, ObserveTarget, TimelineSelection},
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
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration.
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

const AGENT: &str = "m";
const RUN: &str = "current";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "step-intake-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const BUDGET: Duration = Duration::from_secs(10);
const HANDOFF: Duration = Duration::from_secs(3);

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn postgres_intake_respects_committed_snapshot_and_locked_fallback() {
    postgres(Case::Intake).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn mysql_intake_respects_committed_snapshot_and_locked_fallback() {
    mysql(Case::Intake).await;
}

#[tokio::test]
async fn postgres_claim_and_open_uses_one_transaction() {
    postgres(Case::ClaimAndOpen).await;
}

#[tokio::test]
async fn mysql_claim_and_open_uses_one_transaction() {
    mysql(Case::ClaimAndOpen).await;
}

#[tokio::test]
async fn postgres_explicit_compaction_intake() {
    postgres(Case::ExplicitCompaction).await;
}

#[tokio::test]
async fn mysql_explicit_compaction_intake() {
    mysql(Case::ExplicitCompaction).await;
}

/// CP-13. The manual-compaction intake happens only at the end of a settled
/// open step. At step 0 there is no open step, so the intake is a conflict on
/// every provider and the pending intent stays in the inbox.
#[tokio::test]
async fn postgres_manual_compaction_intake_refuses_step_zero() {
    postgres(Case::CompactionProbe).await;
}

#[tokio::test]
async fn mysql_manual_compaction_intake_refuses_step_zero() {
    mysql(Case::CompactionProbe).await;
}

#[tokio::test]
async fn postgres_hook_boundary_tracks_committed_sources() {
    postgres(Case::HookBoundary).await;
}

#[tokio::test]
async fn mysql_hook_boundary_tracks_committed_sources() {
    mysql(Case::HookBoundary).await;
}

/// Every Run-path entry refuses an identifier carrying a control character
/// before it touches the database, with `InvalidIdentity`, and the refusal is
/// the common guard's: the three providers answer the same way.
#[tokio::test]
async fn postgres_run_path_entries_refuse_control_characters_in_identifiers() {
    postgres(Case::Identity).await;
}

#[tokio::test]
async fn mysql_run_path_entries_refuse_control_characters_in_identifiers() {
    mysql(Case::Identity).await;
}

#[tokio::test]
#[ignore = "needs a dedicated PostgreSQL instance with pg_stat_statements.track_utility enabled"]
async fn postgres_profile_empty_step_intake() {
    postgres(Case::Profile).await;
}

#[tokio::test]
#[ignore = "needs a dedicated MySQL instance with Performance Schema statement summaries"]
async fn mysql_profile_empty_step_intake() {
    mysql(Case::Profile).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Intake,
    ClaimAndOpen,
    ExplicitCompaction,
    HookBoundary,
    Identity,
    CompactionProbe,
    Profile,
}

async fn postgres(case: Case) {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("PostgreSQL fixture required")
        .parse()
        .unwrap_or_else(|_| panic!("invalid PostgreSQL options"));
    assert!(options.get_host() == "127.0.0.1" && options.get_socket().is_none());
    let options = options.disable_statement_logging();
    let scope = namespace();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    // A private database keeps this case's statement-cache rows on their own
    // database id, so cleanup can drop them without touching any other test.
    let private = matches!(case, Case::Profile);

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &scope).await;
    let peer_name = format!("{scope}_peer");
    let worker_name = format!("{scope}_run");
    let test = tokio::spawn(async move {
        let worker = PostgresProvider::connect(
            scoped.clone().application_name(&worker_name),
            NonZeroU32::MIN,
            BUDGET,
        )
        .await
        .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = PostgresProvider::connect(
            scoped.clone().application_name(&peer_name),
            NonZeroU32::MIN,
            BUDGET,
        )
        .await
        .unwrap();
        let mut connection = PgConnection::connect_with(&scoped).await.unwrap();
        if private {
            connection
                .execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                .await
                .unwrap();
        }
        connection
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('step-intake-fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
            )
            .await
            .unwrap();
        let control = Control::Postgres {
            connection,
            peer_name,
            worker_name,
        };
        run_case(worker, peer, control, case).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &scope, true).await;
    test.unwrap();
}

async fn mysql(case: Case) {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("MySQL fixture required")
        .parse()
        .unwrap_or_else(|_| panic!("invalid MySQL options"));
    assert!(options.get_host() == "127.0.0.1" && options.get_socket().is_none());
    let options = options.disable_statement_logging();
    let scope = namespace();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    admin
        .execute(raw_sql(&format!("CREATE DATABASE {scope}")))
        .await
        .unwrap();
    let scoped = options.database(&scope);
    let schema = scope.clone();
    let test = tokio::spawn(async move {
        let worker = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut connection = MySqlConnection::connect_with(&scoped).await.unwrap();
        connection
            .execute(raw_sql(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('step-intake-fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
            ))
            .await
            .unwrap();
        let control = Control::Mysql { connection, schema };
        run_case(worker, peer, control, case).await;
    })
    .await;
    admin
        .execute(raw_sql(&format!("DROP DATABASE {scope}")))
        .await
        .unwrap();
    test.unwrap();
}

async fn run_case<S>(worker: S, peer: S, control: Control, case: Case)
where
    S: CreateSessionWithBackground + RunClaimStore + RunCommitStore + StopStore + ScheduledAdmissionStore
        + ObserveStore + CompactionStore + WithdrawStore + BlockingStore + Clone + 'static,
{
    match case {
        Case::ClaimAndOpen => exercise_claim_and_open(worker, peer, control).await,
        Case::ExplicitCompaction => exercise_explicit_compaction(worker, control).await,
        Case::HookBoundary => exercise_hook_boundary(worker, control).await,
        Case::Identity => exercise_identity(worker).await,
        Case::CompactionProbe => exercise_compaction_probe(worker).await,
        Case::Intake | Case::Profile => {
            exercise(worker, peer, control, case == Case::Profile).await
        }
    }
}

async fn exercise_hook_boundary(
    store: impl CreateSessionWithBackground + ScheduledAdmissionStore + RunClaimStore
        + RunCommitStore + RunIntakeStore + ObserveStore + WithdrawStore,
    mut control: Control,
) {
    let SessionAdmission::Created(session) = store.create_session_current(NewSession {
        product: PRODUCT, request_id: "hook-boundary", main_agent_id: AGENT, metadata: None,}, CreationBackground::default()).await.unwrap() else {
        panic!("expected a new session");
    };
    send(&store, &session, "start").await;
    let ClaimedRun::Opened { grant, .. } = store.claim_and_open_run_guarded(
        PRODUCT.product_id, &session, AGENT, RUN, "worker", RunWriteGuard::unrestricted(),
    ).await.unwrap() else {
        panic!("expected a running session");
    };
    let token = &grant.token;
    let notice = HookNotice { run_id: RUN, source_key: "veto", title: "Veto", body: "Check again" };
    assert!(store.write_hook_notice(&session, AGENT, &notice, token).await.unwrap());
    assert!(!store.write_hook_notice(&session, AGENT, &notice, token).await.unwrap());
    let pending = store.hook_notice_state(&session, AGENT, RUN, token).await.unwrap();
    assert!(pending.pending.contains("veto"));
    send(&store, &session, "withdrawn").await;
    // A writer may hold the agent row while a Hook prepares inputs from the
    // last committed snapshot. The read must finish before that lock is released.
    control.reserve_row().await;
    let hook_states = BTreeMap::from([("fixture".to_owned(), declaration())]);
    let stale = timeout(HANDOFF, store.peek_step_boundary_with_states(
        &session, AGENT, RUN, token, 0, Some(hook_states.clone()),
    )).await;
    control.release_row().await;
    let stale = stale.expect("Hook preparation must not wait for the view write lock").unwrap();
    assert_eq!(stale.hook_states, hook_states);
    assert!(stale.pending.iter().any(|input| {
        input.product_input.as_ref().is_some_and(|input| input.request_id == "withdrawn")
    }));
    let withdrawn = store.withdraw_pending_input(WithdrawPendingInput {
        product: PRODUCT, session_id: &session, input_request_id: "withdrawn",
        expected_arrival: None,
    }).await.unwrap();
    assert!(matches!(withdrawn, WithdrawPendingOutcome::Withdrawn { .. }));
    let stale = BoundaryIntake {
        arrivals: stale.pending.iter().map(|input| input.arrival).collect(),
        injections: vec![BoundaryInjection {
            source_key: "stale-inject".into(), title: "Stale".into(), body: "Stale reply".into(),
        }],
        applied: Vec::new(),
        terminal: None,
    };
    assert!(matches!(
        store.intake_frozen_step(&session, AGENT, RUN, token, 0, stale, RunWriteGuard::unrestricted()).await,
        Err(StoreError::BoundaryInputsChanged)
    ));
    let after = store.hook_notice_state(&session, AGENT, RUN, token).await.unwrap();
    assert_eq!(after.pending, pending.pending);
    assert_eq!(after.committed, pending.committed);

    let boundary = store.peek_step_boundary(&session, AGENT, RUN, token, 0).await.unwrap();
    assert!(!boundary.compacted);
    let [veto] = boundary.pending.as_slice() else { panic!("expected the pending veto") };
    // Hook notices have no dedicated receipt on the cloud providers. Add a
    // distinct intake timestamp in the fixture to exercise the projection.
    control.execute(&format!(
        "INSERT INTO inbox_receipt (arrival, received_at) VALUES ({}, 123.5)", veto.arrival,
    )).await;
    let frozen = |arrivals| BoundaryIntake {
        arrivals,
        injections: vec![BoundaryInjection {
            source_key: "inject".into(), title: "Context".into(), body: "Review the fixture".into(),
        }],
        applied: Vec::new(),
        terminal: None,
    };
    let BoundaryIntakeOutcome::Read(receipt) = store.intake_frozen_step(
        &session, AGENT, RUN, token, 0,
        frozen(boundary.pending.iter().map(|input| input.arrival).collect()),
        RunWriteGuard::unrestricted(),
    ).await.unwrap() else { panic!("the boundary reads input") };
    assert_eq!(receipt.messages.len(), 2);
    for (message, coordinate) in receipt.messages.iter().zip(&receipt.message_coordinates) {
        let (occurred_at, content, projected) = control.intake_projection(coordinate.seq, coordinate.idx).await;
        let content: Value = serde_json::from_str(&content).unwrap();
        if content["request_id"] == "veto" {
            assert_eq!(content["messages"][0]["timestamp"], 123.5);
            assert_ne!(occurred_at, 123.5);
        }
        assert_eq!(message["timestamp"], json!(occurred_at));
        assert_eq!(&serde_json::from_str::<Value>(&projected).unwrap(), message);
    }
    let committed = store.hook_notice_state(&session, AGENT, RUN, token).await.unwrap();
    assert!(committed.pending.is_empty());
    assert!(committed.committed.contains("inject") && committed.committed.contains("veto"));
    let boundary = store.peek_step_boundary(&session, AGENT, RUN, token, 0).await.unwrap();
    assert!(boundary.seen_sources.contains("inject"));
    assert!(!store.write_hook_notice(&session, AGENT, &notice, token).await.unwrap());
    let BoundaryIntakeOutcome::Read(replay) = store.intake_frozen_step(
        &session, AGENT, RUN, token, 0, frozen(Default::default()), RunWriteGuard::unrestricted(),
    ).await.unwrap() else { panic!("the boundary reads input") };
    assert_eq!(replay.version, receipt.version);
    assert!(replay.messages.is_empty());

    // SK-03 permits this reuse after intake, even within the same Run.
    send(&store, &session, "start").await;
    let read = store.intake_step(&session, AGENT, RUN, token).await.unwrap();
    let ending = [RunCommitRow {
        kind: RunRowKind::RunEnded,
        source_key: "hook-boundary-end".into(),
        content: json!({"outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Completed"}})
            .as_object().unwrap().clone(),
    }];
    store.commit_run(RunCommit { product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT,
        run_id: RUN, lease: token, expected: read.version, rows: &ending }).await.unwrap();
    let target = ObserveTarget { session_id: &session, agent_id: AGENT };
    let run = store.timeline(PRODUCT, target, TimelineSelection::Run { run_id: RUN }).await.unwrap().into_json();
    let same_request: Vec<_> = run["items"].as_array().unwrap().iter()
        .filter(|item| item["payload"]["request_id"] == "start").collect();
    assert_eq!(same_request.len(), 2);
    let folded = store.timeline(PRODUCT, target, TimelineSelection::Page { runs: 1, before: None, expand_recent: 0 })
        .await.unwrap().into_json();
    let collapsed = folded["runs"][0]["items"].as_array().unwrap();
    assert_eq!(collapsed.len(), 1);
    assert_eq!(collapsed[0]["entry_key"], same_request[0]["entry_key"]);
}

/// The Run path's identity guard, at every entry that names a session, an
/// agent and a Run. One identifier with a control character in each position
/// is refused by every entry, and the refusal is `InvalidIdentity` — never a
/// lookup miss, a lease answer or a conflict, because the guard runs before
/// the database is consulted. The entries are: the boundary peek, the frozen
/// intake, the hook-notice read and write, the notice-source intake, and the
/// inbox-wait status read (A-06/A-07), which the same guard covers.
async fn exercise_identity<S>(store: S)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + RunClaimStore + RunIntakeStore
        + BlockingStore + Clone + 'static,
{
    const CONTROL: &str = "bad\u{0007}id";
    let SessionAdmission::Created(session) = store.create_session_current(NewSession {
        product: PRODUCT, request_id: "identity", main_agent_id: AGENT, metadata: None,}, CreationBackground::default()).await.unwrap() else {
        panic!("expected a new session");
    };
    send(&store, &session, "start").await;
    let ClaimedRun::Opened { grant, .. } = store.claim_and_open_run_guarded(
        PRODUCT.product_id, &session, AGENT, RUN, "worker", RunWriteGuard::unrestricted(),
    ).await.unwrap() else {
        panic!("expected a running session");
    };
    let token = &grant.token;
    let notice = HookNotice { run_id: RUN, source_key: "veto", title: "Veto", body: "Check again" };
    let control_notice = HookNotice { run_id: CONTROL, source_key: "veto", title: "Veto", body: "Check again" };
    let empty = || BoundaryIntake { arrivals: Default::default(), injections: Vec::new(), applied: Vec::new(), terminal: None };

    // Each entry, once per identifier position, so the guard is proved to
    // read every id and not just the first.
    for (session_id, agent_id, run_id) in [
        (CONTROL, AGENT, RUN),
        (&session, CONTROL, RUN),
        (&session, AGENT, CONTROL),
    ] {
        let entry = format!("{session_id:?}/{agent_id:?}/{run_id:?}");
        assert!(matches!(
            store.peek_step_boundary_with_states(session_id, agent_id, run_id, token, 0, None).await,
            Err(StoreError::InvalidIdentity)), "peek_step_boundary_with_states at {entry}");
        assert!(matches!(
            store.peek_step_boundary(session_id, agent_id, run_id, token, 0).await,
            Err(StoreError::InvalidIdentity)), "peek_step_boundary at {entry}");
        assert!(matches!(
            store.intake_frozen_step(session_id, agent_id, run_id, token, 0, empty(), RunWriteGuard::unrestricted()).await,
            Err(StoreError::InvalidIdentity)), "intake_frozen_step at {entry}");
        assert!(matches!(
            store.hook_notice_state(session_id, agent_id, run_id, token).await,
            Err(StoreError::InvalidIdentity)), "hook_notice_state at {entry}");
        let control_run_notice = HookNotice { run_id, ..notice };
        assert!(matches!(
            store.write_hook_notice_with_state(session_id, agent_id, &control_run_notice, token, &[]).await,
            Err(StoreError::InvalidIdentity)), "write_hook_notice_with_state at {entry}");
        assert!(matches!(
            store.write_hook_notice(session_id, agent_id, &control_run_notice, token).await,
            Err(StoreError::InvalidIdentity)), "write_hook_notice at {entry}");
        assert!(matches!(
            store.intake_step_for_notice(session_id, agent_id, run_id, token, PRODUCT.product_id, 1).await,
            Err(StoreError::InvalidIdentity)), "intake_step_for_notice at {entry}");
        assert!(matches!(
            store.intake_step(session_id, agent_id, run_id, token).await,
            Err(StoreError::InvalidIdentity)), "intake_step at {entry}");
        assert!(matches!(
            store.read_run_snapshot(session_id, agent_id, run_id, token).await,
            Err(StoreError::InvalidIdentity)), "read_run_snapshot at {entry}");
        assert!(matches!(
            store.inbox_wait_status(BlockRun { session_id, agent_id, run_id, lease: token }).await,
            Err(StoreError::InvalidIdentity)), "inbox_wait_status at {entry}");
    }
    // The notice's own Run id is an identifier the write names too.
    assert!(matches!(
        store.write_hook_notice(&session, AGENT, &control_notice, token).await,
        Err(StoreError::InvalidIdentity)), "write_hook_notice with a control character in notice.run_id");
    assert!(matches!(
        store.write_hook_notice_with_state(&session, AGENT, &control_notice, token, &[]).await,
        Err(StoreError::InvalidIdentity)), "write_hook_notice_with_state with a control character in notice.run_id");

    // A valid Run is untouched by the refusals above: the same entries answer
    // normally once the identifiers are well-formed.
    let state = store.hook_notice_state(&session, AGENT, RUN, token).await.unwrap();
    // The fixture's own start input is the only committed source; no refusal wrote a notice.
    assert!(state.pending.is_empty());
    assert!(!state.committed.contains("veto"));
    let boundary = store.peek_step_boundary_with_states(&session, AGENT, RUN, token, 0, None).await.unwrap();
    assert!(!boundary.compacted);
    assert!(matches!(store.inbox_wait_status(BlockRun { session_id: &session, agent_id: AGENT, run_id: RUN, lease: token }).await,
        Ok(InboxWaitStatus::NoSource) | Ok(InboxWaitStatus::Ready)));
}

async fn exercise_explicit_compaction<S>(store: S, mut control: Control)
where
    S: CreateSessionWithBackground + RunClaimStore + ScheduledAdmissionStore + ObserveStore + CompactionStore,
{
    let SessionAdmission::Created(session) = store.create_session_current(NewSession {
        product: PRODUCT, request_id: "compact-intake", main_agent_id: AGENT, metadata: None,}, CreationBackground::default()).await.unwrap() else {
        panic!("expected a new session");
    };
    let config = json!({
        "models":[{"id":"compact-model","provider":"openai-responses","name":"fixture",
            "base_url":"https://model.example.com/v1","context_window_tokens":32768,
            "max_tokens":1024,"input_types":["text/plain"]}],
        "agent":{"name":"assistant","model_policy":{"model_id":"compact-model"},"tools":[]},
        "permission":{"preset":"readonly"}
    });
    let instruction = "Preserve identity.\n  Preserve spacing.  ";
    let request = PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: AGENT, request_id: "compact-with-config",
        body: "", title: None, config: config.as_object().unwrap(), metadata: None,
    };
    store.submit_pending_compaction(request, PendingCompactionConfig::Config, Some(instruction))
        .await.unwrap();
    let second = PreparedUserMessage { request_id: "second-compaction", ..request };
    store.submit_pending_compaction(
        second,
        PendingCompactionConfig::Inherited,
        Some("Only the second request"),
    ).await.unwrap();
    let opening = store.session_timeline(PRODUCT, &session, 10, None).await.unwrap().opening.unwrap();
    assert_eq!(opening.inbox.items.iter().map(|item| item.request_id.as_str()).collect::<Vec<_>>(),
        [request.request_id, second.request_id]);
    // The public inbox preview shows the compaction instruction (both entries);
    // the model input only gets the instruction body, never a context message.
    assert_eq!(opening.inbox.items.iter().map(|item| (item.kind.as_str(), item.content.as_str())).collect::<Vec<_>>(),
        [("compact", instruction), ("compact", "Only the second request")]);

    let ClaimedRun::Opened { run, grant } = store.claim_and_open_run_guarded(
        PRODUCT.product_id, &session, AGENT, RUN, "worker", RunWriteGuard::unrestricted(),
    ).await.unwrap() else {
        panic!("expected a compaction-only Run");
    };
    assert!(run.snapshot.context.is_empty());
    assert_eq!(run.snapshot.compaction.purpose, RunPurpose::CompactionOnly);
    assert_eq!(control.intake_content("run.started").await["trigger"],
        json!({"kind":"compact","request_id":request.request_id}));
    let scope = CompactionScope {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
        lease: &grant.token, expected: run.snapshot.version, step: 0,
    };
    assert_eq!(store.read_compaction_input(scope, run.snapshot.compaction.intent_through.unwrap())
        .await.unwrap(), CompactionInput::Explicit {
            request_id: request.request_id.to_owned(), instruction: Some(instruction.to_owned()),
        });
    let opening = store.session_timeline(PRODUCT, &session, 10, None).await.unwrap().opening.unwrap();
    let [queued] = opening.inbox.items.as_slice() else {
        panic!("the second request must stay queued while the first owns the compaction intent");
    };
    assert_eq!(queued.request_id, second.request_id);
}

/// CP-13's manual-compaction intake is defined "at the end of a settled open
/// step". A Run that has only started is at step 0 with no open step: the
/// intake is a `RequestConflict` on every provider, reads nothing and leaves
/// the intent in the inbox for the step that does settle. The three providers
/// reach that answer from the same open-step pointers, not from a step
/// inequality of their own.
async fn exercise_compaction_probe<S>(store: S)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + RunClaimStore + RunIntakeStore
        + CompactionStore + ObserveStore + Clone + 'static,
{
    let SessionAdmission::Created(session) = store.create_session_current(NewSession {
        product: PRODUCT, request_id: "compaction-probe", main_agent_id: AGENT, metadata: None,}, CreationBackground::default()).await.unwrap() else {
        panic!("expected a new session");
    };
    // A Run opened by an ordinary input, with a manual compaction request
    // queued behind it: the Run is at step 0 and the intent is pending.
    send(&store, &session, "start").await;
    let ClaimedRun::Opened { run, grant } = store.claim_and_open_run_guarded(
        PRODUCT.product_id, &session, AGENT, RUN, "worker", RunWriteGuard::unrestricted(),
    ).await.unwrap() else {
        panic!("expected a running session");
    };
    assert_eq!(run.snapshot.step, 0);
    let request = PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: AGENT, request_id: "compact-later",
        body: "", title: None, config: &declaration(), metadata: None,
    };
    store.submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some("Later")).await.unwrap();
    let opening = store.session_timeline(PRODUCT, &session, 10, None).await.unwrap().opening.unwrap();
    let pending: Vec<_> = opening.inbox.items.iter().map(|item| item.request_id.as_str()).collect();
    assert!(pending.contains(&"compact-later"), "{pending:?}");
    // Queuing the intent raises the directory revision; the baseline is taken
    // after it, so the refusal below is shown to move nothing.
    let before = store.read_run_snapshot(&session, AGENT, RUN, &grant.token).await.unwrap();
    assert_eq!(before.version.journal_seq, run.snapshot.version.journal_seq);

    let scope = CompactionScope {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
        lease: &grant.token, expected: before.version, step: 0,
    };
    assert!(matches!(
        store.intake_compaction(scope, RunWriteGuard::unrestricted()).await,
        Err(StoreError::RequestConflict)
    ));
    // Nothing was read: the intent is still queued and the Run's position is the same.
    let after = store.read_run_snapshot(&session, AGENT, RUN, &grant.token).await.unwrap();
    assert_eq!(after.version, before.version);
    assert_eq!(after.step, 0);
    let opening = store.session_timeline(PRODUCT, &session, 10, None).await.unwrap().opening.unwrap();
    let pending: Vec<_> = opening.inbox.items.iter().map(|item| item.request_id.as_str()).collect();
    assert!(pending.contains(&"compact-later"), "{pending:?}");
}

async fn exercise_claim_and_open<S>(worker: S, peer: S, mut control: Control)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + RunClaimStore,
{
    let SessionAdmission::Created(session) = peer
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "claim-start",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session");
    };
    let guard = RunWriteGuard::unrestricted;
    assert!(matches!(
        worker
            .claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, RUN, "worker", guard())
            .await
            .unwrap(),
        ClaimedRun::Idle
    ));
    assert_eq!(control.claim_count("SELECT count(*) FROM lease").await, 0);

    let idle = worker
        .acquire_lease(&session, AGENT, "unopened")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        peer.claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, RUN, "peer", guard())
            .await
            .unwrap(),
        ClaimedRun::Busy
    ));
    control.execute("UPDATE lease SET expires_at = 0").await;
    assert!(matches!(
        peer.claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, RUN, "peer", guard())
            .await
            .unwrap(),
        ClaimedRun::Idle
    ));
    assert!(
        !worker
            .release_lease(&session, AGENT, &idle.token)
            .await
            .unwrap()
    );
    assert_eq!(control.claim_count("SELECT count(*) FROM lease").await, 0);

    send(&peer, &session, "start").await;
    let expired = peer
        .acquire_lease(&session, AGENT, "unopened")
        .await
        .unwrap()
        .unwrap();
    control.execute("UPDATE lease SET expires_at = 0").await;
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let cancel_before_intake = RunWriteGuard::new(move || {
        if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
            Ok(())
        } else {
            Err(StoreError::WriteCancelled)
        }
    });
    assert!(matches!(
        worker
            .claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, RUN, "worker", cancel_before_intake)
            .await,
        Err(StoreError::WriteCancelled)
    ));
    assert_eq!(
        control
            .claim_count("SELECT count(*) FROM lease WHERE holder = 'unopened'")
            .await,
        1
    );
    assert_eq!(
        control
            .claim_count("SELECT count(*) FROM journal WHERE type = 'run.started'")
            .await,
        0
    );
    // The cancelled claim-and-open left the waking input queued. A current
    // product input keeps its request number verbatim in `request_id` (its
    // source key is a random `product-input:` identity).
    assert_eq!(
        control
            .claim_count("SELECT count(*) FROM inbox WHERE request_id = 'start'")
            .await,
        1
    );

    let (receipt, phases, _) = anywhere_engine_store::bench_sql::capture(
        worker.claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, RUN, "worker", guard()),
    )
    .await;
    let ClaimedRun::Opened { grant, run } = receipt.unwrap() else {
        panic!("waking input must start a Run");
    };
    assert_eq!(run.kind, OpenedRunKind::Started);
    assert_eq!(run.run_id, RUN);
    assert_eq!(run.snapshot.context[0]["content"], "start");
    assert_one_transaction(phases);
    assert!(
        !peer
            .release_lease(&session, AGENT, &expired.token)
            .await
            .unwrap()
    );
    assert!(matches!(
        worker
            .lease_status(&session, AGENT, &grant.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));

    send(&peer, &session, "after-open").await;
    assert!(matches!(
        peer.claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, "different", "peer", guard())
            .await
            .unwrap(),
        ClaimedRun::Busy
    ));
    control.execute("UPDATE lease SET expires_at = 0").await;
    if matches!(&control, Control::Mysql { .. }) {
        // MySQL checks the guard before claiming and before reading the active
        // snapshot. Simulate cancellation during that read by rejecting the
        // next check, which must be after the read and before COMMIT.
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let cancelled_during_resume = RunWriteGuard::new(move || {
            if checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 2 {
                Ok(())
            } else {
                Err(StoreError::WriteCancelled)
            }
        });
        let result = peer
            .claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, "different", "peer", cancelled_during_resume)
            .await;
        assert!(matches!(result, Err(StoreError::WriteCancelled)), "{result:?}");
        assert_eq!(
            control.claim_count("SELECT count(*) FROM lease WHERE holder = 'worker' AND expires_at = 0").await,
            1
        );
    }
    let (receipt, phases, _) = anywhere_engine_store::bench_sql::capture(
        peer.claim_and_open_run_guarded(PRODUCT.product_id, &session, AGENT, "different", "peer", guard()),
    )
    .await;
    let ClaimedRun::Opened {
        grant: successor,
        run: resumed,
    } = receipt.unwrap()
    else {
        panic!("expired active Run must resume");
    };
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert_eq!(resumed.run_id, run.run_id);
    assert_eq!(
        resumed.snapshot.version.journal_seq,
        run.snapshot.version.journal_seq
    );
    assert_eq!(resumed.snapshot.config, run.snapshot.config);
    assert_eq!(resumed.snapshot.context, run.snapshot.context);
    assert_eq!(
        resumed.snapshot.context_coordinates,
        run.snapshot.context_coordinates
    );
    assert_one_transaction(phases);
    assert_eq!(
        control
            .claim_count("SELECT count(*) FROM journal WHERE type = 'run.started'")
            .await,
        1
    );
    assert_eq!(
        control
            .claim_count("SELECT count(*) FROM inbox WHERE request_id = 'after-open'")
            .await,
        1
    );
    assert!(
        !worker
            .release_lease(&session, AGENT, &grant.token)
            .await
            .unwrap()
    );
    assert!(matches!(
        worker
            .read_run_snapshot(&session, AGENT, RUN, &grant.token)
            .await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        peer.lease_status(&session, AGENT, &successor.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(
        peer.release_lease(&session, AGENT, &successor.token)
            .await
            .unwrap()
    );
}

fn assert_one_transaction(phases: Vec<anywhere_engine_store::bench_sql::PhaseSample>) {
    let phases = serde_json::to_value(phases).unwrap();
    let counts: Vec<_> = ["checkout", "begin", "commit"]
        .into_iter()
        .map(|name| {
            phases
                .as_array()
                .unwrap()
                .iter()
                .find(|phase| phase["phase"] == name)
                .unwrap()["count"]
                .as_u64()
                .unwrap()
        })
        .collect();
    assert_eq!(counts, [1, 1, 1], "checkout, BEGIN and COMMIT counts");
}

fn namespace() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_NAMESPACE: AtomicU64 = AtomicU64::new(0);
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let serial = NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed);
    format!("step_probe_{:x}_{time:x}_{serial:x}", std::process::id())
}

async fn exercise<S>(worker: S, peer: S, mut control: Control, profile: bool)
where
    S: CreateSessionWithBackground + LeaseStore + RunIntakeStore + StopStore + ScheduledAdmissionStore + Clone + 'static,
{
    let SessionAdmission::Created(session) = peer
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session")
    };
    send(&peer, &session, "start").await;
    let lease = worker
        .acquire_lease(&session, AGENT, "worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = worker
        .open_run(&session, AGENT, RUN, &lease)
        .await
        .unwrap()
        .unwrap();
    if profile {
        measure(&worker, &session, &lease, &opened, &mut control).await;
        return;
    }

    // The real admission holds the session write reservation while a separate
    // SQL connection blocks its view update. It commits before the empty reply.
    control.reserve_row().await;
    let late = spawn_admission(peer.clone(), session.clone(), "late");
    control.wait_for(WaitingFor::Peer).await;
    let (seen, at_guard) = oneshot::channel();
    let (release, resume) = mpsc::channel();
    let seen = Mutex::new(Some(seen));
    let resume = Mutex::new(resume);
    let guard = RunWriteGuard::new(move || {
        seen.lock()
            .unwrap()
            .take()
            .unwrap()
            .send(())
            .map_err(|_| StoreError::WriteCancelled)?;
        tokio::task::block_in_place(|| resume.lock().unwrap().recv_timeout(BUDGET))
            .map_err(|_| StoreError::WriteCancelled)
    });
    let pending = spawn_intake(worker.clone(), session.clone(), lease.clone(), guard);
    let observed = timeout(HANDOFF, at_guard).await;
    control.release_row().await;
    late.await.unwrap();
    if !matches!(observed, Ok(Ok(()))) {
        drop(release);
        let _ = pending.await;
        panic!("empty intake waited for the owner's session write reservation");
    }
    release.send(()).unwrap();
    assert_empty(&pending.await.unwrap().unwrap(), &opened);

    let rejected = worker
        .intake_step_guarded(
            &session,
            AGENT,
            RUN,
            &lease,
            RunWriteGuard::new(|| Err(StoreError::WriteCancelled)),
        )
        .await;
    assert!(matches!(rejected, Err(StoreError::WriteCancelled)));
    let intake = worker
        .intake_step(&session, AGENT, RUN, &lease)
        .await
        .unwrap();
    assert_eq!(
        intake.previous.revision,
        opened.snapshot.version.revision + 1
    );
    assert_eq!(intake.messages.len(), 1);
    assert_eq!(intake.messages[0]["content"], "late");

    // The locked fallback must see the Stop's committed lease revocation, even
    // when the probe runs before Stop can obtain its view row.
    send(&peer, &session, "pending-at-stop").await;
    control.reserve_row().await;
    let stop = tokio::spawn({
        let session = session.clone();
        let peer = peer.clone();
        async move {
            peer.stop_agent(StopAgent {
                product: PRODUCT,
                session_id: &session,
                agent_id: AGENT,
                holder: "stopper",
            })
            .await
            .unwrap()
        }
    });
    control.wait_for(WaitingFor::Peer).await;
    let pending = spawn_intake(
        worker.clone(),
        session.clone(),
        lease.clone(),
        RunWriteGuard::unrestricted(),
    );
    control.wait_for(WaitingFor::Worker).await;
    control.release_row().await;
    assert!(
        matches!(stop.await.unwrap(), StopOutcome::Accepted { run_id, wake: true, .. } if run_id == RUN)
    );
    assert!(matches!(
        pending.await.unwrap(),
        Err(StoreError::LeaseDenied)
    ));
    assert_eq!(control.pending_input().await, 1);
}

/// One product input through the current entry. The public entry addresses the
/// session: the main agent is located inside the write transaction.
async fn send(store: &impl ScheduledAdmissionStore, session: &str, request_id: &str) {
    let (located, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: session,
            agent_id: "",
            request_id,
            body: request_id,
            title: None,
            config: &declaration(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(located, AGENT, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
}

fn spawn_admission<S: ScheduledAdmissionStore + 'static>(
    store: S,
    session: String,
    request_id: &'static str,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move { send(&store, &session, request_id).await })
}

fn spawn_intake<S: RunIntakeStore + 'static>(
    store: S,
    session: String,
    lease: LeaseToken,
    guard: RunWriteGuard,
) -> tokio::task::JoinHandle<Result<StepIntake, StoreError>> {
    tokio::spawn(async move {
        store
            .intake_step_guarded(&session, AGENT, RUN, &lease, guard)
            .await
    })
}

fn assert_empty(receipt: &StepIntake, opened: &OpenedRun) {
    assert_eq!(receipt.previous, opened.snapshot.version);
    assert_eq!(receipt.version, receipt.previous);
    assert_eq!(receipt.config_seq, opened.snapshot.config_seq);
    assert!(receipt.messages.is_empty() && receipt.config.is_none());
}

#[derive(Clone, Copy)]
enum WaitingFor {
    Peer,
    Worker,
}

enum Control {
    Postgres {
        connection: PgConnection,
        peer_name: String,
        worker_name: String,
    },
    Mysql {
        connection: MySqlConnection,
        schema: String,
    },
}

impl Control {
    async fn intake_projection(&mut self, seq: u64, idx: u64) -> (f64, String, String) {
        let sql = format!(
            "SELECT j.occurred_at, j.content, c.message FROM journal j JOIN view_context c
             USING (product_id, session_id, agent_id, seq) WHERE j.seq = {seq} AND c.idx = {idx}",
        );
        match self {
            Self::Postgres { connection, .. } => query_as(&sql).fetch_one(connection).await.unwrap(),
            Self::Mysql { connection, .. } => query_as(&sql).fetch_one(connection).await.unwrap(),
        }
    }

    async fn reserve_row(&mut self) {
        self.execute("BEGIN; SELECT agent_id FROM view_agent FOR UPDATE")
            .await;
    }

    async fn release_row(&mut self) {
        self.execute("COMMIT").await;
    }

    async fn execute(&mut self, sql: &str) {
        match self {
            Self::Postgres { connection, .. } => {
                connection.execute(sql).await.unwrap();
            }
            Self::Mysql { connection, .. } => {
                connection.execute(raw_sql(sql)).await.unwrap();
            }
        }
    }

    async fn wait_for(&mut self, who: WaitingFor) {
        timeout(HANDOFF, async {
            loop {
                let waiting: bool = match self {
                    Self::Postgres {
                        connection,
                        peer_name,
                        worker_name,
                    } => {
                        query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                            .execute(&mut *connection)
                            .await
                            .unwrap();
                        query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                             WHERE application_name = $1 AND wait_event_type = 'Lock')",
                        )
                        .bind(match who {
                            WaitingFor::Peer => &*peer_name,
                            WaitingFor::Worker => &*worker_name,
                        })
                        .fetch_one(connection)
                        .await
                        .unwrap()
                    }
                    Self::Mysql { connection, schema } => {
                        let sql = match who {
                            // Both admission and Stop wait on the row held by this fixture.
                            WaitingFor::Peer => "SELECT EXISTS (
                                SELECT 1 FROM performance_schema.data_lock_waits AS w
                                JOIN performance_schema.data_locks AS l
                                  ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                                JOIN performance_schema.threads AS t ON t.THREAD_ID = w.BLOCKING_THREAD_ID
                                WHERE l.OBJECT_SCHEMA = ? AND l.OBJECT_NAME = 'view_agent'
                                  AND t.PROCESSLIST_ID = CONNECTION_ID())",
                            // The intake fallback queues behind Stop's named lock.
                            WaitingFor::Worker => "SELECT EXISTS (
                                SELECT 1 FROM performance_schema.metadata_locks AS m
                                JOIN performance_schema.threads AS t ON t.THREAD_ID = m.OWNER_THREAD_ID
                                WHERE t.PROCESSLIST_DB = ? AND m.OBJECT_TYPE = 'USER LEVEL LOCK'
                                  AND m.LOCK_STATUS = 'PENDING')",
                        };
                        query_scalar(sql)
                            .bind(&*schema)
                            .fetch_one(connection)
                            .await
                            .unwrap()
                    }
                };
                if waiting {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("business session lock wait was not observed");
    }

    async fn claim_count(&mut self, sql: &str) -> i64 {
        match self {
            Self::Postgres { connection, .. } => {
                query_scalar(sql).fetch_one(connection).await.unwrap()
            }
            Self::Mysql { connection, .. } => {
                query_scalar(sql).fetch_one(connection).await.unwrap()
            }
        }
    }

    async fn intake_content(&mut self, kind: &str) -> Value {
        let raw: String = match self {
            Self::Postgres { connection, .. } => query_scalar("SELECT content FROM journal WHERE type=$1")
                .bind(kind).fetch_one(connection).await.unwrap(),
            Self::Mysql { connection, .. } => query_scalar("SELECT content FROM journal WHERE type=?")
                .bind(kind).fetch_one(connection).await.unwrap(),
        };
        serde_json::from_str(&raw).unwrap()
    }

    async fn pending_input(&mut self) -> i64 {
        // A current product input keeps its request number verbatim in
        // `request_id`; its source key is a random `product-input:` identity.
        let sql = "SELECT count(*) FROM inbox WHERE request_id = 'pending-at-stop'";
        match self {
            Self::Postgres { connection, .. } => {
                query_scalar(sql).fetch_one(connection).await.unwrap()
            }
            Self::Mysql { connection, .. } => {
                query_scalar(sql).fetch_one(connection).await.unwrap()
            }
        }
    }

    async fn stats(&mut self) -> Counters {
        match self {
            Self::Postgres { connection, .. } => {
                let business = i64::try_from(pg_statement_counts::monotonic_total(
                    connection,
                    "intake_calls",
                    "calls",
                    "TRUE",
                ).await).unwrap();
                Counters {
                    business,
                    cleanup: 0,
                    ping: 0,
                }
            }
            Self::Mysql { connection, schema } => {
                let (commands, cleanup, ping): (i64, i64, i64) = query_as(
                    "SELECT CAST(coalesce(sum(IF(EVENT_NAME IN ('statement/sql/select',
                                'statement/sql/begin', 'statement/sql/commit', 'statement/com/Execute'),
                                COUNT_STAR, 0)), 0) AS SIGNED),
                            CAST(coalesce(sum(IF(EVENT_NAME = 'statement/sql/rollback', COUNT_STAR, 0)), 0) AS SIGNED),
                            CAST(coalesce(sum(IF(EVENT_NAME = 'statement/com/Ping', COUNT_STAR, 0)), 0) AS SIGNED)
                     FROM performance_schema.events_statements_summary_by_thread_by_event_name AS e
                     JOIN performance_schema.threads AS t ON t.THREAD_ID = e.THREAD_ID
                     WHERE t.PROCESSLIST_DB = ? AND t.PROCESSLIST_ID <> CONNECTION_ID()",
                ).bind(&*schema).fetch_one(connection).await.unwrap();
                // The dirty checkout issues ROLLBACK and a cleanup SELECT in one command.
                Counters {
                    business: commands - cleanup,
                    cleanup,
                    ping,
                }
            }
        }
    }
}

struct Counters {
    business: i64,
    cleanup: i64,
    ping: i64,
}

async fn measure(
    worker: &impl RunIntakeStore,
    session: &str,
    lease: &LeaseToken,
    opened: &OpenedRun,
    control: &mut Control,
) {
    const CALLS: usize = 500;
    for _ in 0..10 {
        assert_empty(
            &worker
                .intake_step(session, AGENT, RUN, lease)
                .await
                .unwrap(),
            opened,
        );
    }
    sleep(Duration::from_millis(40)).await;
    let before = control.stats().await;
    let mut samples = Vec::with_capacity(CALLS);
    for _ in 0..CALLS {
        let start = Instant::now();
        let receipt = worker
            .intake_step(session, AGENT, RUN, lease)
            .await
            .unwrap();
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
        assert_empty(&receipt, opened);
    }
    sleep(Duration::from_millis(40)).await;
    let after = control.stats().await;
    samples.sort_by(f64::total_cmp);
    let per_call = |count: i64| count as f64 / CALLS as f64;
    println!(
        "{CALLS} empty intakes: business={:.2}/call cleanup={:.2}/call ping={:.2}/call p50={:.3}ms p95={:.3}ms p99={:.3}ms",
        per_call(after.business - before.business),
        per_call(after.cleanup - before.cleanup),
        per_call(after.ping - before.ping),
        samples[249],
        samples[474],
        samples[494]
    );
}
