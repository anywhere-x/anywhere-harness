#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

#[path = "support/postgres_guard.rs"]
mod guard;
#[path = "support/postgres_stop_partial.rs"]
mod stop_partial;
#[path = "support/postgres_wake.rs"]
mod wake_withdraw;
#[path = "support/machine_delivery.rs"]
mod machine_delivery;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget,
        CreateSessionWithBackground, CreationBackground,
        LeaseStatus, LeaseStore, LeaseToken,
        MessageAdmission, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource,
        BlockRun, BlockingStore, InboxWaitStatus,
        RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, ScheduledAdmissionStore, SessionAdmission, StoreError, WakeStore,
        observe::{ObserveAuthorization, ObserveStore, ObserveTarget},
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::{sleep, timeout};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "run-contract",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "postgres-run";

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration.
fn declaration() -> Value {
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
}

/// The same declaration naming another catalogue entry, for an input that is
/// queued but not yet read: what it declares must not become effective.
fn declaration_naming(model_id: &str) -> Value {
    let mut declaration = declaration();
    declaration["models"][0]["id"] = json!(model_id);
    declaration["agent"]["model_policy"]["model_id"] = json!(model_id);
    declaration
}

/// One product input through the current entry (`POST /sessions/inputs/submit`)
/// with a complete declaration. The public entry addresses the session: the
/// main agent is located inside the write transaction.
async fn load(provider: &PostgresProvider, session: &str, request_id: &str) -> MessageAdmission {
    let (agent_id, scheduled) = provider
        .submit_pending_message(PreparedUserMessage {
            agent_id: "",
            config: declaration().as_object().unwrap(),
            ..input(session, request_id, &declaration())
        })
        .await
        .unwrap();
    assert_eq!(agent_id, AGENT, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
    scheduled.admission
}

struct Fixture {
    worker: PostgresProvider,
    peer: PostgresProvider,
    inspect: PgConnection,
    session: String,
    worker_name: String,
    peer_name: String,
    options: PgConnectOptions,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("run_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let worker_name = format!("{schema}-worker");
    let peer_name = format!("{schema}-peer");
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let worker = PostgresProvider::connect(scoped.clone().application_name(&worker_name), NonZeroU32::MIN, budget)
            .await.unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = PostgresProvider::connect(scoped.clone().application_name(&peer_name), NonZeroU32::MIN, budget)
            .await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create an agent"); };
        test(Fixture { worker, peer, inspect, session, worker_name, peer_name, options: scoped }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

fn input<'a>(session: &'a str, id: &'a str, config: &'a Value) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id: session,
        agent_id: AGENT,
        request_id: id,
        body: id,
        title: None,
        config: config.as_object().unwrap(),
        metadata: None,
    }
}

fn request<'a>(
    session_id: &'a str,
    token: &'a LeaseToken,
    expected: RunVersion,
    rows: &'a [RunCommitRow],
) -> RunCommit<'a> {
    RunCommit {
        product_id: PRODUCT.product_id,
        session_id,
        agent_id: AGENT,
        run_id: RUN,
        lease: token,
        expected,
        rows,
    }
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

fn model_batch() -> [RunCommitRow; 2] {
    [
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(
            RunRowKind::ModelCall,
            "model-1",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "opening tools",
                            "tool_calls": [{"id": "tool-a", "name": "test", "arguments": {}}]},
                "transport": {"source": "fixture", "run_id": RUN, "data": "opaque fixture state"},
            }),
        ),
    ]
}

// @proves M-10 R-06 IB-02
#[tokio::test]
async fn postgres_clock_stamping_preserves_verbatim_user_model_and_argument_strings() {
    isolated(|fixture| async move {
        const LITERAL: &str = "__ANYWHERE_JOURNAL_CLOCK__";
        let session = &fixture.session;
        fixture.worker.submit_pending_message(PreparedUserMessage {
            body: LITERAL, ..input(session, "literal", &declaration())
        }).await.unwrap();
        let lease = fixture.worker.acquire_lease(session, AGENT, "holder").await.unwrap().unwrap().token;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let mut batch = model_batch();
        let message = batch[1].content.get_mut("message").unwrap();
        message["content"] = json!(LITERAL);
        message["tool_calls"][0]["arguments"] = json!({
            (LITERAL): LITERAL, "quoted": format!("\"{LITERAL}\""), "nul":"\0", "[\t]": "[\t]",
        });
        let RunCommitOutcome::Committed { delta, .. } = fixture.worker
            .commit_run(request(session, &lease, opened.snapshot.version, &batch)).await.unwrap()
            else { panic!("fresh commit") };
        let restored = fixture.peer.read_run_snapshot(session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(restored.context[0]["content"], LITERAL);
        assert_eq!(restored.context[0], opened.snapshot.context[0]);
        assert_eq!(restored.context[1]["content"], LITERAL);
        assert_eq!(restored.context[1]["tool_calls"][0]["arguments"][LITERAL], LITERAL);
        assert_eq!(restored.context[1]["tool_calls"][0]["arguments"]["[\t]"], "[\t]");
        assert_eq!(restored.context[1], delta.messages[0]);
        assert_eq!(restored.context[1]["timestamp"].as_f64(), Some(delta.occurred_at));
    }).await;
}

// @proves D-07 R-06
#[tokio::test]
async fn a_run_started_by_a_machine_delivery_reads_and_intakes_before_any_configuration() {
    // D-07, shared three-provider contract. When there is no run outcome yet,
    // a machine delivery carrying the wake flag wakes the idle agent and
    // starts its Run. No product input has declared a configuration at that
    // point, so the running row is at `config_seq = 0`: a legal state, and
    // every read that requires the active Run continues on it. (A provider
    // that answered `InconsistentState` here refused a Run it had just
    // started.)
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        seed_machine_delivery(&mut fixture.inspect, session, "scope/main/run/call").await;
        let lease = fixture.worker.acquire_lease(session, AGENT, "worker").await.unwrap().unwrap().token;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &lease).await.unwrap()
            .unwrap_or_else(|| panic!("the waking machine delivery must start a Run"));
        assert_eq!(opened.run_id, RUN);
        assert_eq!(opened.snapshot.config_seq, 0, "no product input declared a configuration yet");
        let stored: i64 = query_scalar("SELECT config_seq FROM view_agent WHERE session_id = $1 AND agent_id = $2")
            .bind(session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(stored, 0);

        let snapshot = fixture.peer.read_run_snapshot(session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(snapshot.version, opened.snapshot.version);
        assert_eq!(snapshot.config_seq, 0);
        // The start consumed the waking delivery as its first intake; the
        // context the Run opened with carries it.
        assert_eq!(snapshot.context, opened.snapshot.context);
        assert!(snapshot.context.iter().any(|message| {
            message["payload"]["origin"]["call_id"] == "scope/main/run/call"
        }), "the waking machine delivery is the Run's first input");
        // The next step boundary reads an empty inbox on the same Run.
        let intake = fixture.peer.intake_step(session, AGENT, RUN, &lease).await.unwrap();
        assert!(intake.messages.is_empty());
        assert_eq!(intake.version, snapshot.version);
        assert!(intake.config.is_none(), "a machine delivery declares no configuration");
        assert_eq!(intake.config_seq, 0);
        // A further machine delivery is read in at the ordinary boundary.
        seed_machine_delivery(&mut fixture.inspect, session, "scope/main/run/second").await;
        let intake = fixture.peer.intake_step(session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(intake.messages[0]["payload"]["origin"]["call_id"], "scope/main/run/second");
        assert_eq!(intake.config_seq, 0);
        // Another Run is a conflict with the request, never a damaged store.
        assert!(matches!(
            fixture.peer.read_run_snapshot(session, AGENT, "another-run", &lease).await,
            Err(StoreError::RequestConflict)
        ));
        let inbox: i64 = query_scalar("SELECT count(*) FROM inbox")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(inbox, 0);
        // The Run at `config_seq = 0` commits and is asked about its inbox like
        // any active Run. The Runtime ends it `failed` before the model is
        // asked (a Run with no configuration is a business failure), so the
        // one commit this Run makes is its terminal; a provider whose seal
        // still required a configuration position refused that terminal.
        let status = fixture.peer.inbox_wait_status(BlockRun { session_id: session, agent_id: AGENT, run_id: RUN, lease: &lease })
            .await
            .unwrap_or_else(|error| panic!("inbox_wait_status on a Run at config_seq = 0: {error}"));
        assert_eq!(status, InboxWaitStatus::NoSource, "nothing further arrived and no producer is pending");
        let failed = row(RunRowKind::RunEnded, "machine-run-end", json!({
            "outcome": "failed", "stop_reason": {"kind": "failed", "text": "Failure reason: no effective configuration"},
            "message": {"role": "system_reminder", "kind": "run_failed", "content": "The previous run failed and did not complete."},
        }));
        // The two intakes above moved the Run; the terminal names its current version.
        let current = fixture.worker.read_run_snapshot(session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(current.config_seq, 0, "a machine delivery declares no configuration");
        let committed = fixture.worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: session, agent_id: AGENT, run_id: RUN,
            lease: &lease, expected: current.version, rows: std::slice::from_ref(&failed),
        }).await.unwrap_or_else(|error| panic!("a Run at config_seq = 0 must be able to end: {error}"));
        assert!(matches!(committed, RunCommitOutcome::Committed { .. }), "{committed:?}");
        let (agent_status, last_outcome): (String, Option<String>) = query_as(
            "SELECT status, last_outcome FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        ).bind(session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(agent_status, "idle", "the failed ending put the agent back to idle");
        assert_eq!(last_outcome.as_deref(), Some("failed"));
    }).await;
}

/// Store one internal-format `background_process` delivery carrying the wake
/// flag the way `internal_inbox::put` does: the producer's own source key and
/// origin, empty configuration and principal, a receipt row, and the agent
/// revision raised by the arrival.
async fn seed_machine_delivery(connection: &mut PgConnection, session: &str, call_id: &str) {
    let delivery = machine_delivery::MachineDelivery::completed(call_id);
    let changed = query(
        "WITH incoming AS (
            INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, requested_wake,
                               config, request_id, source_principal, metadata, origin, product_id)
            VALUES ($1, $2, $3, 'background_process', $4, $5, true, true, '{}', $3, '{}', NULL, $6, $7)
            RETURNING arrival
        ), receipt AS (
            INSERT INTO inbox_receipt (arrival, received_at)
            SELECT arrival, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision FROM incoming
            RETURNING arrival
        )
        UPDATE view_agent SET rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1
        WHERE session_id = $1 AND agent_id = $2 AND product_id = $7",
    )
    .bind(session)
    .bind(AGENT)
    .bind(&delivery.source_key)
    .bind(machine_delivery::TITLE.as_bytes())
    .bind(machine_delivery::BODY.as_bytes())
    .bind(&delivery.origin)
    .bind(PRODUCT.product_id)
    .execute(connection)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1, "the arrival raises the agent revision once");
}

// @proves M-10
#[test]
fn batch_clock_uses_only_declared_timestamp_positions() {
    for role in ["assistant", "user", "system", "summary-info", "tool", "system-reminder"] {
        let mut expected = json!({
            "role":role,"timestamp":123,"content":"[\t]",
            "system_reminders":[
                {"role":"system-reminder","timestamp":9,"content":"__ANYWHERE_JOURNAL_CLOCK__"},
                {"role":"system-reminder","content":"[\t]"},
                {"role":"user","timestamp":66},
                {"role":"assistant","timestamp":77},
                {"role":"system-reminder","system_reminders":[{"role":"system-reminder","timestamp":4}]}
            ]
        });
        let template = anywhere_engine_store::providers::postgres::contract::context_clock_template(&expected).unwrap();
        if role != "user" { expected["timestamp"] = json!(789); }
        for index in [0, 1, 4] {
            expected["system_reminders"][index]["timestamp"] = json!(789);
        }
        let restored: Value = serde_json::from_str(&template.replace("[\t]", "789")).unwrap();
        assert_eq!(restored, expected);
    }
}

#[tokio::test]
async fn comparison_clock_fences_an_expired_run_without_changing_persisted_time() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        load(&fixture.worker, session, "clock-input").await;
        let grant = fixture.worker.acquire_lease(session, AGENT, "worker").await.unwrap().unwrap();
        let opened = fixture.worker.open_run(session, AGENT, RUN, &grant.token).await.unwrap().unwrap();
        let budget = Duration::from_secs(10);
        let fast = PostgresProvider::connect_with_test_clock_offset(
            fixture.options.clone(), NonZeroU32::MIN, budget, 60.0,
        ).await.unwrap();
        assert_eq!(fast.lease_status(session, AGENT, &grant.token).await.unwrap(), LeaseStatus::Lost);
        assert_eq!(fast.renew_lease(session, AGENT, &grant.token).await.unwrap(), LeaseStatus::Lost);
        let rows = model_batch();
        let commit = request(session, &grant.token, opened.snapshot.version, &rows);
        assert!(matches!(fast.commit_run(commit).await, Err(StoreError::LeaseDenied)));
        assert!(fixture.peer.wake_target(session, AGENT).await.unwrap().is_none());
        let wake = fast.wake_target(session, AGENT).await.unwrap().unwrap();
        assert_eq!(wake.session_id, *session);
        assert_eq!(fast.runnable_page(1, None).await.unwrap().targets.len(), 1);
        assert!(matches!(
            fixture.peer.lease_status(session, AGENT, &grant.token).await.unwrap(),
            LeaseStatus::Held { .. }
        ));

        let shifted = PostgresProvider::connect_with_test_clock_offset(
            fixture.options, NonZeroU32::MIN, budget, 10.0,
        ).await.unwrap();
        assert!(matches!(
            shifted.renew_lease(session, AGENT, &grant.token).await.unwrap(),
            LeaseStatus::Held { remaining_seconds } if (19.0..=20.0).contains(&remaining_seconds)
        ));
        let RunCommitOutcome::Committed { delta, .. } = shifted.commit_run(commit).await.unwrap()
        else { panic!("the unexpired claim must commit") };
        let (db_now, expires_at): (f64, f64) = query_as(
            "SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision, expires_at
             FROM lease WHERE session_id = $1 AND agent_id = $2",
        ).bind(session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!((0.0..10.0).contains(&(db_now - delta.occurred_at)));
        assert!((20.0..=30.0).contains(&(expires_at - db_now)));
        assert!(shifted.release_lease(session, AGENT, &grant.token).await.unwrap());
        let next = shifted.acquire_lease(session, AGENT, "shifted-worker").await.unwrap().unwrap();
        assert!((19.0..=20.0).contains(&next.remaining_seconds));
    }).await;
}

#[tokio::test]
async fn a_terminal_commit_declares_no_execution_sample() {
    isolated(|mut fixture| async move {
        let session = fixture.session.clone();
        load(&fixture.worker, &session, "sample-input").await;
        let token = fixture.worker.acquire_lease(&session, AGENT, "worker").await.unwrap().unwrap().token;
        let opened = fixture.worker.open_run(&session, AGENT, RUN, &token).await.unwrap().unwrap();
        let model = [
            row(RunRowKind::StepStarted, "step-1", json!({})),
            row(RunRowKind::ModelCall, "model-1", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "fixture reply", "tool_calls": []},
            })),
        ];
        let open = fixture.worker.commit_run(request(&session, &token, opened.snapshot.version, &model)).await.unwrap();
        let RunCommitOutcome::Committed { lease_remaining_seconds, version, .. } = open else {
            panic!("a non-terminal batch commits")
        };
        let sample = lease_remaining_seconds.expect("a non-terminal batch declares remaining seconds");
        assert!((0.0..=30.0).contains(&sample), "the sample is the live credential's remaining seconds: {sample}");
        let terminal = end_batch();
        let closed = fixture.worker.commit_run(request(&session, &token, version, &terminal)).await.unwrap();
        let RunCommitOutcome::Committed { lease_remaining_seconds, .. } = closed else {
            panic!("the run-ending batch commits")
        };
        assert_eq!(
            lease_remaining_seconds, None,
            "deleting the credential in this transaction declares no execution-right sample"
        );
    }).await;
}

fn end_batch() -> [RunCommitRow; 2] {
    [
        row(
            RunRowKind::StepEnded,
            "step-end-1",
            json!({"outcome": "completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "run-end",
            json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            }),
        ),
    ]
}

fn version(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a commit")
    };
    version
}

/// The observation watermark -- revision and reset revision -- read with the
/// same single-statement `ObserveStore` read the live stream uses, so a
/// replay or a refused stale request that moved it would show here.
async fn watermark(fixture: &Fixture) -> anywhere_engine_store::store::observe::ObservationWatermark {
    fixture
        .worker
        .observation_watermark_with_reset(
            ObserveAuthorization::Request(PRODUCT),
            ObserveTarget { session_id: &fixture.session, agent_id: AGENT },
        )
        .await
        .unwrap()
}

async fn count(connection: &mut PgConnection, statement: &str) -> i64 {
    query_scalar(statement).fetch_one(connection).await.unwrap()
}

// @scenario terminal-takeover@15bc5f21cd337292
#[tokio::test]
async fn postgres_run_snapshot_recovers_the_exact_active_run_without_writes() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let token = fixture
            .worker
            .acquire_lease(session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        assert!(matches!(
            fixture
                .worker
                .read_run_snapshot(session, AGENT, RUN, &token)
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            fixture
                .worker
                .lease_status(session, AGENT, &token)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
        load(&fixture.peer, session, "start").await;
        assert!(matches!(
            fixture
                .worker
                .read_run_snapshot(session, AGENT, RUN, &token)
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            1
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox").await,
            1
        );

        let started = fixture
            .worker
            .open_run(session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        let commit = model_batch();
        let current = version(
            fixture
                .worker
                .commit_run(request(session, &token, started.snapshot.version, &commit))
                .await
                .unwrap(),
        );
        // A second input is queued but not read. It names another model: what
        // a queued input declares must not become the effective configuration.
        let (queued_agent, queued) = fixture
            .peer
            .submit_pending_message(PreparedUserMessage {
                agent_id: "",
                config: declaration_naming("next").as_object().unwrap(),
                ..input(session, "pending", &declaration_naming("next"))
            })
            .await
            .unwrap();
        assert_eq!(queued_agent, AGENT);
        assert!(matches!(queued.admission, MessageAdmission::Delivered(_)));
        assert!(matches!(
            fixture
                .worker
                .read_run_snapshot(session, AGENT, "other-run", &token)
                .await,
            Err(StoreError::RequestConflict)
        ));
        let mut expected = fixture
            .worker
            .open_run(session, AGENT, "ignored-proposal", &token)
            .await
            .unwrap()
            .unwrap()
            .snapshot;
        assert_eq!(expected.version.journal_seq, current.journal_seq);
        assert!(expected.version.revision > current.revision);
        assert!(expected.open_step.is_some());
        assert!(expected.last_model_transport.is_some());
        // The effective model is still the one the read input declared, read
        // through the derived `model` key of the effective configuration.
        assert_eq!(expected.config["model"]["id"], "fixture");

        let mut blocked_writer = fixture.inspect.begin().await.unwrap();
        query("UPDATE lease SET expires_at = 0")
            .execute(&mut *blocked_writer)
            .await
            .unwrap();
        query("UPDATE view_agent SET run_id = 'uncommitted-run', rev = rev + 100")
            .execute(&mut *blocked_writer)
            .await
            .unwrap();
        let loaded = timeout(
            Duration::from_secs(3),
            fixture
                .worker
                .read_run_snapshot(session, AGENT, RUN, &token),
        )
        .await
        .expect("the consistent read must finish while the writer holds row locks")
        .unwrap();
        blocked_writer.rollback().await.unwrap();
        assert!(loaded.elapsed_wall_seconds.is_finite() && loaded.elapsed_wall_seconds >= 0.0);
        expected.elapsed_wall_seconds = loaded.elapsed_wall_seconds;
        assert!(loaded.database_now >= expected.database_now);
        expected.database_now = loaded.database_now;
        assert_eq!(loaded, expected);
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            i64::try_from(current.journal_seq).unwrap()
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox").await,
            1
        );

        query("UPDATE lease SET expires_at = 0")
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        assert!(matches!(
            fixture
                .worker
                .read_run_snapshot(session, AGENT, "other-run", &token)
                .await,
            Err(StoreError::LeaseDenied)
        ));
        let next = fixture
            .peer
            .acquire_lease(session, AGENT, "next-holder")
            .await
            .unwrap()
            .unwrap()
            .token;
        assert!(matches!(
            fixture
                .worker
                .read_run_snapshot(session, AGENT, RUN, &token)
                .await,
            Err(StoreError::LeaseDenied)
        ));
        assert_eq!(
            fixture
                .peer
                .read_run_snapshot(session, AGENT, RUN, &next)
                .await
                .unwrap()
                .version,
            loaded.version
        );
        fixture
            .peer
            .archive_current(ArchiveSession {
                target: ArchiveTarget {
                    product: PRODUCT,
                    session_id: session,
                },
                retention_seconds: 120.0,
                close_active: true,
                holder: "archive-worker",
            }, "archive-postgres-run")
            .await
            .unwrap();
        assert!(matches!(
            fixture
                .worker
                .read_run_snapshot(session, AGENT, RUN, &next)
                .await,
            Err(StoreError::SessionArchived)
        ));
    })
    .await;
}

/// An expired lease that **nobody has taken over** still refuses the original
/// node's closing batch: the credential is refused on its own, not only because
/// a successor replaced it. Journal, views and the stored lease row are left
/// exactly as they were, and the read-only confirmation cannot conclude that
/// the batch had committed.
///
/// Controlled simulation, kept separate from the real-database-clock takeover
/// cases: the fixture sets the row's `expires_at` to 0 to make it due now and
/// stops there -- no successor acquires the lease in this test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_expired_lease_nobody_took_over_refuses_the_old_closing_batch() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        load(&fixture.peer, session, "start").await;
        let old = fixture
            .worker
            .acquire_lease(session, AGENT, "first")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = fixture
            .worker
            .open_run(session, AGENT, RUN, &old)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.kind, OpenedRunKind::Started);
        // The original node's closing batch is this generation's plain-text
        // close -- the completed model reply with no tool calls, the step end
        // and the Run end in one batch (`closes_text_step`). The scenario's
        // closing transaction is exactly this batch.
        let [step_end, run_end] = end_batch();
        let terminal = [
            row(RunRowKind::StepStarted, "step-plain", json!({})),
            row(
                RunRowKind::ModelCall,
                "model-plain",
                json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "fixture reply", "tool_calls": []},
                }),
            ),
            step_end,
            run_end,
        ];
        let version = opened.snapshot.version;
        let journal_before = count(&mut fixture.inspect, "SELECT count(*) FROM journal").await;
        let view_before = count(&mut fixture.inspect, "SELECT count(*) FROM view_timeline").await;
        let lease_before = count(&mut fixture.inspect, "SELECT count(*) FROM lease").await;
        let watermark_before = watermark(&fixture).await;

        // Due now, and nobody claims it.
        query("UPDATE lease SET expires_at = 0")
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(
            fixture
                .peer
                .lease_status(session, AGENT, &old)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );

        // The original node releases its closing batch against the expired
        // credential: refused, and nothing durable moves.
        assert!(matches!(
            fixture
                .worker
                .commit_run(request(session, &old, version, &terminal))
                .await,
            Err(StoreError::LeaseDenied)
        ));
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            journal_before
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM view_timeline").await,
            view_before
        );
        // One session, one agent: the lease table holds exactly this row, and
        // it is still the expired credential -- nobody took over.
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM lease").await,
            lease_before,
            "the expired credential is still the stored one: nobody took over"
        );
        // Its read-only confirmation sees nothing durable for this batch.
        assert_eq!(
            fixture
                .worker
                .confirm_terminal_commit(request(session, &old, version, &terminal))
                .await
                .unwrap(),
            None
        );
        // The observation watermark -- revision and reset revision alike --
        // did not move under the refused expired credential.
        assert_eq!(
            watermark(&fixture).await,
            watermark_before,
            "a refused expired credential does not move the observation watermark"
        );

        // The lawful holder now takes the due lease and closes the same Run.
        let new = fixture
            .peer
            .acquire_lease(session, AGENT, "successor")
            .await
            .unwrap()
            .unwrap()
            .token;
        let resumed = fixture
            .peer
            .open_run(session, AGENT, "ignored", &new)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.run_id, RUN, "the successor resumes the same Run");
        assert_eq!(resumed.snapshot.version, version);
        let RunCommitOutcome::Committed { version: closed, .. } = fixture
            .peer
            .commit_run(request(session, &new, version, &terminal))
            .await
            .unwrap()
        else {
            panic!("the lawful holder's closing batch commits")
        };
        assert_eq!(
            closed,
            RunVersion { revision: version.revision + 1, journal_seq: version.journal_seq + 4 }
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal WHERE type = 'run.ended'").await,
            1,
            "exactly one official ending, written by the lawful holder"
        );
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM lease").await, 0, "the lease is released with the ending");

        // The original node's request is released once more, now that the
        // successor has committed the very same batch. The Store recognises an
        // exact replay before it looks at any credential, so this is not a
        // refusal but the committed ending handed back read-only -- which is
        // the stronger guarantee the scenario asks for: the stale credential
        // cannot change the journal, it can only learn what was committed.
        let journal_after = count(&mut fixture.inspect, "SELECT count(*) FROM journal").await;
        let watermark_after = watermark(&fixture).await;
        let RunCommitOutcome::AlreadyCommitted { receipt } = fixture
            .worker
            .commit_run(request(session, &old, version, &terminal))
            .await
            .unwrap()
        else {
            panic!("the stale credential's exact replay returns the committed ending")
        };
        assert_eq!(receipt.version, closed);
        assert_eq!(receipt.first_seq.get(), version.journal_seq + 1);
        assert_eq!(receipt.preceding, Some(std::num::NonZeroU64::new(version.journal_seq).unwrap()));
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            journal_after,
            "the stale credential's replay changes nothing durable"
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal WHERE type = 'run.ended'").await,
            1,
            "still exactly one official ending"
        );
        assert_eq!(
            watermark(&fixture).await,
            watermark_after,
            "the stale credential's replay does not move the observation watermark"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_run_rolls_back_and_checks_expiration_after_waiting_for_a_row() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        load(&fixture.peer, session, "start").await;
        let old = fixture.worker.acquire_lease(session, AGENT, "first").await.unwrap().unwrap().token;
        fixture.inspect.execute("CREATE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN RAISE EXCEPTION 'run fixture write fault'; END $$;
            CREATE TRIGGER fail_timeline BEFORE INSERT ON view_timeline FOR EACH ROW EXECUTE FUNCTION fail_write();")
            .await.unwrap();
        assert!(matches!(fixture.worker.open_run(session, AGENT, RUN, &old).await, Err(StoreError::Backend(_))));
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM journal").await, 1);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM view_context").await, 0);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM view_timeline").await, 0);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM inbox_receipt").await, 1);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM view_agent WHERE status = 'idle' AND rev = 2").await, 1);
        fixture.inspect.execute("DROP TRIGGER fail_timeline ON view_timeline").await.unwrap();
        // Reuse the still-valid claim after the fault. Hold the lease row on a
        // second connection and expire it before the waiting writer acquires it.
        let opened = fixture.worker.open_run(session, AGENT, RUN, &old).await.unwrap().unwrap();
        let mut lock = fixture.inspect.begin().await.unwrap();
        query("SELECT 1 FROM lease WHERE session_id = $1 AND agent_id = $2 FOR UPDATE")
            .bind(session).bind(AGENT).fetch_one(&mut *lock).await.unwrap();
        let worker = fixture.worker.clone();
        let contender_session = session.clone();
        let contender_lease = old.clone();
        let initial = opened.snapshot.version;
        let waiting = tokio::spawn(async move {
            worker.commit_run(request(&contender_session, &contender_lease, initial, &model_batch())).await
        });
        timeout(Duration::from_secs(5), async {
            loop {
                query("SELECT pg_catalog.pg_stat_clear_snapshot()").execute(&mut *lock).await.unwrap();
                let blocked: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                    WHERE application_name = $1 AND wait_event_type = 'Lock')")
                    .bind(&fixture.worker_name).fetch_one(&mut *lock).await.unwrap();
                if blocked { break; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("run writer must wait for the database lease row");
        query("UPDATE lease SET expires_at = 0 WHERE session_id = $1 AND agent_id = $2")
            .bind(session).bind(AGENT).execute(&mut *lock).await.unwrap();
        lock.commit().await.unwrap();
        assert!(matches!(waiting.await.unwrap(), Err(StoreError::LeaseDenied)));
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM journal WHERE type = 'step.started'").await, 0);
        let new = fixture.peer.acquire_lease(session, AGENT, "takeover").await.unwrap().unwrap().token;
        let model = model_batch();
        let mut wrong_run = model.clone();
        wrong_run[1].content["transport"]["run_id"] = json!("other-run");
        assert!(matches!(fixture.peer.commit_run(request(session, &new, initial, &wrong_run)).await, Err(StoreError::RequestConflict)));
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM journal WHERE type = 'step.started'").await, 0);
        let open = version(fixture.peer.commit_run(request(session, &new, initial, &model)).await.unwrap());
        let tool = row(RunRowKind::ToolEnded, "no-dispatch", json!({
            "call_id": "tool-a", "outcome": "denied", "message": {"role": "tool", "tool_call_id": "tool-a"},
        }));
        let [step_end, run_end] = end_batch();
        let rows = [tool, step_end, run_end];
        fixture.inspect.execute("CREATE TRIGGER fail_release BEFORE DELETE ON lease FOR EACH ROW EXECUTE FUNCTION fail_write()")
            .await.unwrap();
        assert!(matches!(fixture.peer.commit_run(request(session, &new, open, &rows)).await, Err(StoreError::Backend(_))));
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM journal WHERE type IN ('step.ended','run.ended','tool.ended')").await, 0);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM view_context").await, 2);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM view_timeline WHERE kind = 'run' AND ended_at IS NULL").await, 1);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM view_timeline WHERE entry_key = 'tool:tool-a'").await, 1);
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM lease").await, 1);
        fixture.inspect.execute("DROP TRIGGER fail_release ON lease").await.unwrap();
        version(fixture.peer.commit_run(request(session, &new, open, &rows)).await.unwrap());
    }).await;
}
