//! PostgreSQL commit round trips, counted by `pg_stat_statements`.
//!
//! A round trip is one top-level statement the server executed for that batch,
//! including `BEGIN` and `COMMIT`. Counts are this test's private database
//! only: a parameterless `pg_stat_statements_reset` would wipe every other
//! contract test sharing the server, and a server-wide sum would count them.

#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ChildDispatch, ChildPermission, ConfigProvenanceScope, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect, LeaseStore, LeaseToken, NewSession,
        PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore,
        SessionAdmission, StoreError, ToolDelivery, ToolDeliveryAction, environment_source_key,
        observe::{OutputMask, OutputMaskFactory},
        subagent_status::{StatusAccess, StatusData, StatusQuery, StatusRead, SubagentStatusStore},
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "round-trips",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "round-run";
/// Proposal and dispatch share a single timeline insertion. A child dispatch
/// also includes the tool result in that insertion, alongside its outbox write.
const COMBINED_LIMIT: i64 = 7;
const TERMINAL_LIMIT: i64 = 12;
const CHILD_LIMIT: i64 = 10;

fn statement_calls(body: &str, needle: &str) -> i64 {
    body.lines()
        .filter(|line| line.split_once('\t').is_some_and(|(_, query)| query.contains(needle)))
        .map(|line| line.split_once('\t').unwrap().0.parse::<i64>().unwrap_or(0))
        .sum()
}

fn commit_count(report: &str) -> i64 {
    report.lines()
        .filter_map(|line| line.split_once('\t'))
        .filter(|(_, sql)| sql.trim_end_matches(';').eq_ignore_ascii_case("COMMIT"))
        .map(|(calls, _)| calls.parse::<i64>().unwrap())
        .sum()
}

fn declaration(extra: Value) -> Value {
    let mut declaration = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    });
    if let Some(extra) = extra.as_object() {
        declaration.as_object_mut().unwrap().extend(extra.clone());
    }
    declaration
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

fn commit_of<'a>(
    session: &'a str,
    agent: &'a str,
    run: &'a str,
    token: &'a anywhere_engine_store::store::LeaseToken,
    expected: RunVersion,
    rows: &'a [RunCommitRow],
) -> RunCommit<'a> {
    RunCommit {
        product_id: PRODUCT.product_id,
        session_id: session,
        agent_id: agent,
        run_id: run,
        lease: token,
        expected,
        rows,
    }
}

struct Fixture {
    worker: PostgresProvider,
    inspect: PgConnection,
    session: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    isolated_with_mask(true, test).await;
}

async fn isolated_with_mask<F>(masked: bool, test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    // A private database, not a schema of the shared one. Statement statistics
    // are per database, so parallel contract tests cannot land in this count.
    let database = format!("round_trips_{random}");
    admin
        .execute(format!("CREATE DATABASE {database}").as_str())
        .await
        .unwrap();
    let scoped = options
        .database(&database)
        .options([("search_path", "public")]);
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let mut setup = PgConnection::connect_with(&scoped).await.unwrap();
        setup
            .execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            .await
            .unwrap();
        pg_statement_counts::require_statement_capacity(&mut setup).await;
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget)
            .await
            .unwrap();
        let worker = if masked {
            worker.with_output_mask_factory(OutputMaskFactory::new(|config| {
                config.get("model_output_redaction")?.as_array()?
                    .iter().any(|word| word == "fixture-hidden")
                    .then(|| OutputMask::new(|text| text.replace("fixture-hidden", "[redacted]")))
            }))
        } else {
            worker
        };
        worker.initialize_schema().await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        let SessionAdmission::Created(session) = worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create an agent") };
        test(Fixture { worker, inspect, session }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

async fn reset(inspect: &mut PgConnection) {
    // userid 0 and queryid 0 mean "every user" and "every query" inside this
    // database only. The shared server's other databases keep their statistics.
    query(
        "SELECT public.pg_stat_statements_reset(
            0, (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()), 0)",
    )
    .execute(&mut *inspect)
    .await
    .unwrap();
}

async fn statements(inspect: &mut PgConnection) -> (i64, String) {
    let rows: Vec<(i64, String)> = query_as(
        "SELECT calls::bigint, query FROM public.pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND toplevel AND strpos(query, 'pg_stat_statements') = 0
         ORDER BY calls DESC, query",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    let total = rows.iter().map(|(calls, _)| *calls).sum();
    let body = rows
        .iter()
        .map(|(calls, query)| format!("{calls}\t{}", query.replace('\n', " ")))
        .collect::<Vec<_>>()
        .join("\n");
    (total, body)
}

fn version(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a commit, got {outcome:?}")
    };
    version
}

#[tokio::test]
async fn admissions_share_a_transaction_without_mixing_wakes_or_replaying_an_input() {
    isolated(|mut fixture| async move {
        use anywhere_engine_store::store::MessageAdmission;
        let SessionAdmission::Created(peer) = fixture.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "peer", main_agent_id: "peer-main", metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("peer") };
        let sessions = [fixture.session.as_str(), peer.as_str()];
        let declared = declaration(json!({}));
        let submit = |i: usize, request_id: &'static str| fixture.worker.submit_pending_message(PreparedUserMessage {
            agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
            session_id: sessions[i], request_id, body: ["first", "second"][i], title: None, metadata: None,
        });
        reset(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(biased; submit(0,"start"), submit(1,"start"));
        let (count, report) = statements(&mut fixture.inspect).await;
        let mut arrivals = Vec::new();
        for (i, result) in [a,b].into_iter().enumerate() {
            let (agent, receipt) = result.unwrap();
            assert_eq!(agent, [AGENT, "peer-main"][i]);
            let wake = receipt.wake.unwrap();
            assert_eq!(wake.session_id, sessions[i]);
            assert_eq!(wake.agent_id, agent);
            let MessageAdmission::Delivered(input) = receipt.admission else { panic!("new receipt") };
            arrivals.push(input.arrival);
        }
        assert_ne!(arrivals[0], arrivals[1]);
        let (replay, next) = tokio::join!(biased; submit(0,"start"), submit(1,"next"));
        let (_, replay) = replay.unwrap();
        assert!(matches!(replay.admission, MessageAdmission::AlreadyDelivered(input) if input.arrival == arrivals[0]));
        assert!(replay.wake.is_none() && replay.projection.is_none());
        assert!(matches!(next.unwrap().1.admission, MessageAdmission::Delivered(_)));
        let rows: i64 = query_scalar("SELECT count(*) FROM inbox").fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(rows, 3);
        assert_eq!(commit_count(&report), 1, "independent admissions share one commit");
        assert!(count <= 6, "expected a bounded batch, got {count} statements");
    }).await;
}

#[tokio::test]
async fn independent_run_starts_share_one_claim_and_fence_without_retrying_a_refusal() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore};
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    for refusal in [None, Some(1), Some(2)] {
        isolated(move |mut fixture| async move {
            let SessionAdmission::Created(second) = fixture.worker.create_session_current(
                NewSession { product: PRODUCT, request_id: "create-other", main_agent_id: AGENT, metadata: None },
                CreationBackground::default(),
            ).await.unwrap() else { panic!("second session") };
            let sessions = [fixture.session.as_str(), second.as_str()];
            let declared = declaration(json!({}));
            for session in sessions {
                fixture.worker.submit_pending_message(PreparedUserMessage {
                    agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
                    session_id: session, request_id: "start", body: session, title: None, metadata: None,
                }).await.unwrap();
            }
            let start = |i: usize, guard| fixture.worker.claim_run_with_boundary(
                PRODUCT.product_id, sessions[i], AGENT, RUN, "worker", true, guard,
            );
            let attempted = Arc::new(AtomicUsize::new(0));
            let called = attempted.clone();
            let guard = RunWriteGuard::new(move || {
                let count = called.fetch_add(1, Ordering::SeqCst) + 1;
                if refusal == Some(count) {
                    return Err(if count == 1 { StoreError::WriteCancelled } else { StoreError::LeaseDenied });
                }
                Ok(())
            });
            reset(&mut fixture.inspect).await;
            let (a, b) = tokio::join!(biased; start(0, RunWriteGuard::unrestricted()), start(1, guard));
            let (_, report) = statements(&mut fixture.inspect).await;
            for (i, outcome) in [a,b].into_iter().enumerate() {
                if i == 1 && let Some(at) = refusal {
                    assert_eq!(attempted.load(Ordering::SeqCst), at, "a refused guard must not run again");
                    if at == 1 { assert!(matches!(outcome, Err(StoreError::WriteCancelled))); }
                    else { assert!(matches!(outcome, Err(StoreError::LeaseDenied))); }
                    let pending: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id=$1")
                        .bind(sessions[i]).fetch_one(&mut fixture.inspect).await.unwrap();
                    assert_eq!(pending, 1);
                    continue;
                }
                let ClaimedRun::Opened { grant, run } = outcome.unwrap() else { panic!("active Run") };
                let reloaded = fixture.worker.read_run_snapshot(sessions[i], AGENT, RUN, &grant.token).await.unwrap();
                assert_eq!(run.snapshot.context, reloaded.context);
                assert_eq!(run.snapshot.context.len(), 1);
            }
            let leases: i64 = query_scalar("SELECT count(*) FROM lease").fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(leases, if refusal.is_some() { 1 } else { 2 });
            assert_eq!(commit_count(&report), 1, "one commit for the healthy starts");
            // A late refusal rolls back the installed leases before the healthy retry.
            assert_eq!(statement_calls(&report, "INSERT INTO lease"), if refusal == Some(2) { 2 } else { 1 });
        }).await;
    }
}

// @proves R-01 R-06 L-04 SV-10
#[tokio::test]
async fn independent_first_starts_share_the_locked_inputs_and_final_snapshot_check() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore};
    isolated(|mut fixture| async move {
        let mut sessions = Vec::new();
        let declared = declaration(json!({}));
        for i in 0..8 {
            let SessionAdmission::Created(session) = fixture.worker.create_session_current(
                NewSession { product: PRODUCT, request_id: &format!("create-{i}"), main_agent_id: AGENT, metadata: None },
                CreationBackground::default(),
            ).await.unwrap() else { panic!("fresh session") };
            fixture.worker.submit_pending_message(PreparedUserMessage {
                agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
                session_id: &session, request_id: "first", body: &format!("{session}\n雪\0\\\""), title: Some("标题\0\\"), metadata: None,
            }).await.unwrap();
            sessions.push(session);
        }
        let open = |i: usize| fixture.worker.claim_run_with_boundary(
            PRODUCT.product_id, &sessions[i], AGENT, RUN, "node", true, RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let (a,b,c,d,e,f,g,h) = tokio::join!(biased; open(0), open(1), open(2), open(3), open(4), open(5), open(6), open(7));
        let (total, report) = statements(&mut fixture.inspect).await;
        for (session, outcome) in sessions.iter().zip([a,b,c,d,e,f,g,h]) {
            let ClaimedRun::Opened { grant, run } = outcome.unwrap() else { panic!("must start") };
            let snapshot = fixture.worker.read_run_snapshot(session, AGENT, RUN, &grant.token).await.unwrap();
            assert_eq!(run.snapshot.context.len(), 1);
            assert_eq!(run.snapshot.context[0]["content"], format!("{session}\n雪\0\\\""));
            let title: Vec<u8> = query_scalar("SELECT last_title FROM view_agent WHERE product_id=$1 AND session_id=$2 AND agent_id=$3")
                .bind(PRODUCT.product_id).bind(session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(title, "标题\0\\".as_bytes());
            assert_eq!(run.snapshot.context, snapshot.context);
            assert_eq!(run.snapshot.context_coordinates, snapshot.context_coordinates);
            assert_eq!(run.snapshot.compaction, snapshot.compaction);
            assert_eq!(run.snapshot.config, snapshot.config);
            assert_eq!(run.snapshot.tool_state, snapshot.tool_state);
            assert_eq!(run.snapshot.archive_directory_known_empty, snapshot.archive_directory_known_empty);
        }
        assert_eq!(commit_count(&report), 1, "all eight starts commit once");
        assert_eq!(statement_calls(&report, "FOR UPDATE OF i"), 1, "one inbox lock for eight starts: {total}");
        assert_eq!(statement_calls(&report, "FROM view_tool_state"), 1, "one snapshot probe for eight starts");
        assert_eq!(statement_calls(&report, "INSERT INTO view_timeline"), 1, "one card write for eight starts: {total}");
        assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1, "one journal/context write for eight starts: {total}");
        assert_eq!(statement_calls(&report, "INSERT INTO view_input_result"), 1, "one input receipt projection for eight starts");
    }).await;
}

// @proves L-04 R-06 C-02
#[tokio::test]
async fn an_expired_first_start_rolls_back_its_input_and_cards_without_losing_the_peer() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore};
    isolated(|mut fixture| async move {
        let SessionAdmission::Created(other) = fixture.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "create-expiring", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fresh session") };
        let declared = declaration(json!({}));
        for session in [&fixture.session, &other] {
            fixture.worker.submit_pending_message(PreparedUserMessage {
                agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
                session_id: session, request_id: "first", body: session, title: None, metadata: None,
            }).await.unwrap();
        }
        // Expire only the second lease after the timeline insert, without
        // relying on scheduling or on the duration of a real lease.
        fixture.inspect.execute(
            "CREATE TABLE fixture_expiring (session_id text PRIMARY KEY);
             CREATE FUNCTION expire_start() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                UPDATE lease SET expires_at=0 WHERE session_id=NEW.session_id
                  AND product_id=NEW.product_id AND agent_id=NEW.agent_id
                  AND EXISTS (SELECT 1 FROM fixture_expiring e WHERE e.session_id=NEW.session_id);
                RETURN NEW;
             END $$;
             CREATE TRIGGER expire_start AFTER INSERT ON view_timeline
                FOR EACH ROW EXECUTE FUNCTION expire_start();",
        ).await.unwrap();
        query("INSERT INTO fixture_expiring VALUES ($1)").bind(&other).execute(&mut fixture.inspect).await.unwrap();
        let open = |session| fixture.worker.claim_run_with_boundary(
            PRODUCT.product_id, session, AGENT, RUN, "node", true, RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let (good, lost) = tokio::join!(biased; open(&fixture.session), open(&other));
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(statement_calls(&report, "FOR UPDATE OF i"), 3, "group rollback precedes the two individual attempts");
        assert!(matches!(lost, Err(StoreError::LeaseDenied)));
        let ClaimedRun::Opened { grant, run } = good.unwrap() else { panic!("healthy peer starts") };
        let snapshot = fixture.worker.read_run_snapshot(&fixture.session, AGENT, RUN, &grant.token).await.unwrap();
        assert_eq!(run.snapshot.context, snapshot.context);
        let persisted: (i64, i64, i64, i64) = query_as(
            "SELECT (SELECT count(*) FROM inbox WHERE session_id=$1),
                    (SELECT count(*) FROM journal WHERE session_id=$1 AND run_id=$2),
                    (SELECT count(*) FROM view_timeline WHERE session_id=$1 AND run_id=$2),
                    (SELECT count(*) FROM lease WHERE session_id=$1)",
        ).bind(&other).bind(RUN).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(persisted, (1, 0, 0, 0));
        fixture.inspect.execute("DROP TRIGGER expire_start ON view_timeline").await.unwrap();
        let ClaimedRun::Opened { run, .. } = open(&other).await.unwrap() else { panic!("original input retries") };
        assert_eq!(run.snapshot.context.len(), 1);
    }).await;
}

#[tokio::test]
async fn first_start_uses_the_intake_receipt_without_rereading_its_own_context() {
    isolated(|mut fixture| async move {
        use anywhere_engine_store::store::{ClaimedRun, RunClaimStore};
        let declared = declaration(json!({}));
        let session = fixture.session.as_str();
        for request_id in ["first", "second"] {
            fixture.worker.submit_pending_message(PreparedUserMessage {
                agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
                session_id: session, request_id, body: request_id, title: None, metadata: None,
            }).await.unwrap();
        }
        reset(&mut fixture.inspect).await;
        let ClaimedRun::Opened { grant, run } = fixture.worker.claim_and_open_run_guarded(
            PRODUCT.product_id, session, AGENT, RUN, "worker", RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("fresh run") };
        let (count, report) = statements(&mut fixture.inspect).await;
        let snapshot = fixture.worker.read_run_snapshot(session, AGENT, RUN, &grant.token).await.unwrap();
        assert_eq!(run.snapshot.context.len(), 2);
        assert_eq!(run.snapshot.context, snapshot.context);
        assert_eq!(run.snapshot.context_coordinates, snapshot.context_coordinates);
        assert_eq!(run.snapshot.compaction, snapshot.compaction);
        assert_eq!(run.snapshot.tool_state, snapshot.tool_state);
        assert_eq!(run.snapshot.config, snapshot.config);
        assert_eq!(run.snapshot.archive_directory_known_empty, snapshot.archive_directory_known_empty);
        assert_eq!(statement_calls(&report, "SELECT seq, idx, message FROM view_context"), 0,
            "a first start must reuse the timestamped messages it just committed ({count} statements)");
    }).await;
}

#[tokio::test]
async fn concurrent_tool_dispatches_share_one_commit_and_replay_each_session() {
    isolated(|mut fixture| async move {
        let SessionAdmission::Created(second) = fixture.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "create-second", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create the second session") };
        let sessions = [fixture.session.as_str(), second.as_str()];
        let declared = declaration(json!({}));
        let mut opened = Vec::new();
        for session in sessions {
            fixture.worker.submit_pending_message(PreparedUserMessage {
                agent_id: "",
                config: declared.as_object().unwrap(),
                product: PRODUCT,
                session_id: session,
                request_id: "start",
                body: "start",
                title: None,
                metadata: None,
            }).await.unwrap();
            let token = fixture.worker.acquire_lease(session, AGENT, "worker").await.unwrap().unwrap().token;
            let run = fixture.worker.open_run(session, AGENT, RUN, &token).await.unwrap().unwrap();
            opened.push((token, run.snapshot.version));
        }

        // Empty steps have no writes. Each caller must still pass its own
        // producer guard and return its own snapshot, even in one SQL round.
        let intake = |i: usize| fixture.worker.intake_step(sessions[i], AGENT, RUN, &opened[i].0);
        reset(&mut fixture.inspect).await;
        let (first, cancelled, second) = tokio::join!(biased;
            intake(0),
            fixture.worker.intake_step_guarded(sessions[0], AGENT, RUN, &opened[0].0,
                RunWriteGuard::new(|| Err(StoreError::WriteCancelled))),
            intake(1),
        );
        let (total, _) = statements(&mut fixture.inspect).await;
        for (i, result) in [first, second].into_iter().enumerate() {
            let receipt = result.unwrap();
            assert_eq!(receipt.version, opened[i].1);
            assert_eq!(receipt.previous, receipt.version);
            assert!(receipt.messages.is_empty());
        }
        assert!(matches!(cancelled, Err(StoreError::WriteCancelled)));
        assert_eq!(total, 1, "concurrent empty step probes must share one SQL statement");
        let (valid, wrong) = tokio::join!(biased;
            intake(0), fixture.worker.intake_step(sessions[1], AGENT, RUN, &opened[0].0),
        );
        assert_eq!(valid.unwrap().version, opened[0].1);
        assert!(matches!(wrong, Err(StoreError::LeaseDenied)));

        // The two sessions reach their environment checkpoint together. One
        // catalogue produces a warning; the other must not inherit it.
        let boundaries = [0, 1].map(|i| {
            let sources = if i == 0 { json!([{
                "name":"docs", "kind":"mcp", "status":"failed", "reason":"mcp_timeout"
            }]) } else { json!([]) };
            [
                row(RunRowKind::ToolsResolved, "initial-tools", json!({"mode":"initial","sources":sources})),
                row(RunRowKind::BoundaryNotice, &environment_source_key(RUN, 0), json!({
                    "kind":"system_notice", "source":"environment", "title":"Environment Notice",
                    "messages":[{"role":"system-reminder", "kind":"workspace_init",
                        "title":"Current Workspace", "content":format!("workspace-{i}")}],
                    "tool_state_update":{"environment":{"version":1,"workspaces":{},"ordinal":i}}
                })),
            ]
        });
        let versions = {
            let requests = [0, 1].map(|i| commit_of(
                sessions[i], AGENT, RUN, &opened[i].0, opened[i].1, &boundaries[i],
            ));
            reset(&mut fixture.inspect).await;
            let (a, b) = tokio::join!(biased;
                fixture.worker.commit_run(requests[0]), fixture.worker.commit_run(requests[1]),
            );
            let (total, report) = statements(&mut fixture.inspect).await;
            let versions = [version(a.unwrap()), version(b.unwrap())];
            for (i, request) in requests.into_iter().enumerate() {
                let receipt = fixture.worker.confirm_run_commit(request).await.unwrap().unwrap();
                assert_eq!(receipt.version, versions[i]);
                assert_eq!(versions[i].journal_seq, opened[i].1.journal_seq + 2);
                let (value, warnings): (String, i64) = query_as(
                    "SELECT value, (SELECT count(*) FROM view_timeline t
                     WHERE t.product_id = s.product_id AND t.session_id = s.session_id
                       AND t.agent_id = s.agent_id AND t.kind = 'tools.resolved')
                     FROM view_tool_state s WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND key='environment'",
                ).bind(PRODUCT.product_id).bind(sessions[i]).bind(AGENT)
                    .fetch_one(&mut fixture.inspect).await.unwrap();
                assert_eq!(serde_json::from_str::<Value>(&value).unwrap()["ordinal"], json!(i));
                assert_eq!(warnings, i64::from(i == 0));
            }
            assert_eq!(commit_count(&report), 1, "one transaction for both boundaries");
            assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1, "one statement for both boundaries");
            // BEGIN, session locks, guard, journal including both tool states,
            // warning, receipt seal and COMMIT. No per-session reads or writes.
            assert!(total <= 7, "boundary statement budget exceeded: {total}");
            versions
        };
        for (entry, version) in opened.iter_mut().zip(versions) { entry.1 = version; }

        // Reuse source keys across sessions and vary the call IDs to verify
        // that replay is scoped to the exact session and payload.
        let rows = ["tool-a", "tool-b"].map(|call| [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "opening tools",
                            "tool_calls": [{"id": call, "name": "Read", "arguments": {}}]},
            })),
            row(RunRowKind::ToolDispatched, "dispatch", json!({
                "call_id": call, "arguments": {}, "allow_basis": {},
            })),
        ]);
        let requests = [0, 1].map(|i| commit_of(
            sessions[i], AGENT, RUN, &opened[i].0, opened[i].1, &rows[i],
        ));
        reset(&mut fixture.inspect).await;
        // Both futures get polled in the same task before either can finish
        // its database operation. No scheduler sleep or task-start race.
        let (first, second) = tokio::join!(biased;
            fixture.worker.commit_run(requests[0]),
            fixture.worker.commit_run(requests[1]),
        );
        let (_, report) = statements(&mut fixture.inspect).await;

        let mut committed = Vec::new();
        for (i, outcome) in [first, second].into_iter().enumerate() {
            let RunCommitOutcome::Committed { previous, version, lease_remaining_seconds, .. } =
                outcome.unwrap() else { panic!("session {i} must commit its dispatch") };
            committed.push(version);
            assert_eq!(previous, opened[i].1);
            assert_eq!(version.journal_seq, previous.journal_seq + 3);
            assert_eq!(version.revision, previous.revision + 1);
            assert!(lease_remaining_seconds.is_some_and(|remaining| remaining.is_finite() && remaining > 0.0));

            let receipt = fixture.worker.confirm_run_commit(requests[i]).await.unwrap().unwrap();
            assert_eq!(receipt.version, version);
            assert_eq!(receipt.first_seq.get(), previous.journal_seq + 1);
            assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
            assert!(matches!(fixture.worker.commit_run(requests[i]).await,
                Ok(RunCommitOutcome::AlreadyCommitted { receipt: replay }) if replay == receipt));
            let mismatched = commit_of(sessions[i], AGENT, RUN, &opened[i].0, previous, &rows[1 - i]);
            assert!(matches!(fixture.worker.confirm_run_commit(mismatched).await, Err(StoreError::RequestConflict)));
        }

        assert_eq!(commit_count(&report), 1, "one shared COMMIT for two dispatches");
        for insert in ["INSERT INTO journal", "INSERT INTO view_context", "INSERT INTO view_run_step"] {
            assert_eq!(statement_calls(&report, insert), 1, "one grouped statement for {insert}");
        }
        for (i, call) in ["tool-a", "tool-b"].into_iter().enumerate() {
            let snapshot = fixture.worker.read_run_snapshot(sessions[i], AGENT, RUN, &opened[i].0).await.unwrap();
            assert_eq!(snapshot.version, committed[i]);
            assert_eq!(snapshot.context.last().unwrap()["tool_calls"][0]["id"], call);
            assert!(snapshot.open_step.is_some());
        }
        assert_eq!(statement_calls(&report, "INSERT INTO view_timeline"), 1,
            "all new cards in one group must share one insert");
        assert_eq!(statement_calls(&report, "BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE"), 1);

        // A producer refusing its result must never be retried even when its
        // peer needs to fall back to a new, single-session transaction.
        let closes = ["tool-a", "tool-b"].map(|call| [
            row(RunRowKind::ToolEnded, "result", json!({
                "call_id": call, "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": call, "content": "ok"},
            })),
            row(RunRowKind::StepEnded, "end", json!({"outcome": "completed"})),
        ]);
        let close = |i: usize| commit_of(sessions[i], AGENT, RUN, &opened[i].0, committed[i], &closes[i]);
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts = calls.clone();
        let guard = RunWriteGuard::new(move || {
            assert_eq!(attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst), 0);
            Err(StoreError::WriteCancelled)
        });
        reset(&mut fixture.inspect).await;
        let (healthy, refused) = tokio::join!(biased;
            fixture.worker.commit_run(close(0)),
            fixture.worker.commit_run_guarded(close(1), guard),
        );
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(statement_calls(&report, "ROLLBACK"), 1);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(matches!(refused, Err(StoreError::WriteCancelled)));
        assert_eq!(fixture.worker.confirm_run_commit(close(1)).await.unwrap(), None);
        let receipt = fixture.worker.confirm_run_commit(close(0)).await.unwrap().unwrap();
        assert_eq!(receipt.version, version(healthy.unwrap()));

        // The successful close leaves the original dispatch replayable, but
        // a different batch may not reuse a completed tool's identity.
        assert!(matches!(fixture.worker.commit_run(requests[0]).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { .. }));
        let mut repeated = rows[0].clone();
        for row in &mut repeated { row.source_key.push_str("-next"); }
        let next = commit_of(sessions[0], AGENT, RUN, &opened[0].0, receipt.version, &repeated);
        assert!(matches!(fixture.worker.commit_run(next).await, Err(StoreError::RequestConflict)));
        assert!(fixture.worker.confirm_run_commit(next).await.unwrap().is_none());
    }).await;
}

#[tokio::test]
async fn commit_batches_stay_within_the_round_trip_budget() {
    for metered in [false, true] {
        check_commit_budget(metered).await;
    }
}

async fn check_commit_budget(metered: bool) {
    isolated(move |mut fixture| async move {
        let session = fixture.session.clone();
        let declared = declaration(json!({}));
        fixture.worker.submit_pending_message(PreparedUserMessage {
            agent_id: "",
            config: declared.as_object().unwrap(),
            product: PRODUCT,
            session_id: &session,
            request_id: "start",
            body: "start",
            title: None,
            metadata: None,
        }).await.unwrap();
        let token = fixture.worker.acquire_lease(&session, AGENT, "worker").await.unwrap().unwrap().token;
        let opened = fixture.worker.open_run(&session, AGENT, RUN, &token).await.unwrap().unwrap();

        let mut combined = [
            row(RunRowKind::StepStarted, "step-1", json!({})),
            row(RunRowKind::ModelCall, "model-1", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "opening tools",
                            "tool_calls": [{"id": "tool-a", "name": "Read", "arguments": {}}]},
            })),
            row(RunRowKind::ToolDispatched, "dispatch-a", json!({
                "call_id": "tool-a", "arguments": {}, "allow_basis": {},
            })),
        ];
        if metered {
            combined[1].content.insert("usage".into(), json!({"prompt_tokens": 42, "completion_tokens": 7}));
        }
        reset(&mut fixture.inspect).await;
        let after_dispatch = version(fixture.worker.commit_run(commit_of(
            &session, AGENT, RUN, &token, opened.snapshot.version, &combined,
        )).await.unwrap());
        let (combined_trips, combined_sql) = statements(&mut fixture.inspect).await;

        let terminal = [
            row(RunRowKind::ToolEnded, "result-a", json!({
                "call_id": "tool-a", "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": "tool-a", "content": "ok"},
            })),
            row(RunRowKind::StepEnded, "step-end-1", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "run-end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ];
        reset(&mut fixture.inspect).await;
        let closed = fixture.worker.commit_run(commit_of(
            &session, AGENT, RUN, &token, after_dispatch, &terminal,
        )).await.unwrap();
        let (terminal_trips, terminal_sql) = statements(&mut fixture.inspect).await;

        let RunCommitOutcome::Committed { delta, .. } = closed else { panic!("new close") };
        let persisted: Option<i64> = query_scalar("SELECT context_used FROM view_agent WHERE session_id = $1 AND agent_id = $2")
            .bind(&session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(delta.context_used, persisted.map(|n| n as u64));
        if metered {
            assert!(delta.context_used.is_some_and(|used| used > 49), "the tool result extends the last model sample");
            assert_eq!(statement_calls(&terminal_sql, "SELECT config FROM view_agent"), 0,
                "the locked commit head already supplies the configuration for this tool result");
        } else {
            assert_eq!(delta.context_used, None);
        }
        let (child_trips, child_sql) = child_commit(&fixture.worker, &mut fixture.inspect).await;

        let report = format!(
            "合成批 {combined_trips}\n{combined_sql}\n\n终局 {terminal_trips}\n{terminal_sql}\n\n子代理 {child_trips}\n{child_sql}"
        );
        assert_eq!(statement_calls(&combined_sql, "view_timeline"), 1,
            "one projection for proposal + dispatch; combined {combined_trips}, child {child_trips}");
        assert_eq!(statement_calls(&child_sql, "view_timeline"), 1,
            "one projection for proposal + dispatch + result");
        for (name, sql) in [
            ("合成批", combined_sql.as_str()),
            ("终局", terminal_sql.as_str()),
            ("子代理", child_sql.as_str()),
        ] {
            assert_eq!(
                statement_calls(sql, "WITH moved AS"),
                0,
                "{name} still sends move_journal_head\n{report}"
            );
        }
        for (name, sql) in [
            ("合成批", combined_sql.as_str()),
            ("终局", terminal_sql.as_str()),
        ] {
            assert_eq!(
                statement_calls(sql, "view_subagent_detail_source"),
                0,
                "{name} still inserts a subagent detail for the declared main agent\n{report}"
            );
        }
        assert!(
            statement_calls(&child_sql, "delivery_outbox") >= 1,
            "the subagent dispatch commit must write the child delivery\n{report}"
        );
        assert!(combined_trips <= COMBINED_LIMIT, "合成批 took {combined_trips}, budget {COMBINED_LIMIT}\n{report}");
        assert!(terminal_trips <= TERMINAL_LIMIT, "终局 took {terminal_trips}, budget {TERMINAL_LIMIT}\n{report}");
        assert!(child_trips <= CHILD_LIMIT, "子代理一步 took {child_trips}, budget {CHILD_LIMIT}\n{report}");
    }).await;
}

struct ChildSubject {
    session: String,
    child: String,
    parent_token: LeaseToken,
    parent_config_seq: u64,
    token: LeaseToken,
    version: RunVersion,
}

struct DeliveredChild {
    session: String,
    child: String,
    parent_token: LeaseToken,
    parent_config_seq: u64,
    delivery_id: String,
}

fn child_dispatch_rows() -> [RunCommitRow; 5] {
    [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":"", "tool_calls":[
                    {"id":"call-1", "name":"DispatchSubagent", "arguments":{}}
                ]},
            }),
        ),
        row(
            RunRowKind::ToolDispatched,
            "dispatch",
            json!({
                "call_id":"call-1", "arguments":{}, "allow_basis":{},
            }),
        ),
        row(
            RunRowKind::ToolEnded,
            "ended",
            json!({
                "call_id":"call-1", "outcome":"completed",
                "message":{"role":"tool", "tool_call_id":"call-1", "content":"dispatched"},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            "step-end",
            json!({"outcome":"completed"}),
        ),
    ]
}

async fn deliver_child(
    worker: &PostgresProvider,
    inspect: &mut PgConnection,
    session: &str,
    masked: bool,
) -> (DeliveredChild, (i64, String)) {
    let declared = declaration(json!({"subagents":[{"name":"reader","label":"Reader"}]}));
    worker
        .submit_pending_message(PreparedUserMessage {
            agent_id: "",
            config: declared.as_object().unwrap(),
            product: PRODUCT,
            session_id: session,
            request_id: "child-start",
            body: "dispatch a reader",
            title: None,
            metadata: None,
        })
        .await
        .unwrap();
    let token = worker
        .acquire_lease(session, AGENT, "main-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = worker
        .open_run(session, AGENT, "main-run", &token)
        .await
        .unwrap()
        .unwrap();
    let rows = child_dispatch_rows();
    reset(inspect).await;
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(),
        agent_name: None,
        title: Some("Read the fixture".into()),
        task: "Read the fixture".into(),
        config: json!({
            "skills":[{"name":"sample"}],
            "model_output_redaction": if masked { json!(["fixture-hidden"]) } else { json!([]) },
        })
        .as_object()
        .unwrap()
        .clone(),
        permission: ChildPermission::Inherit,
        background: Vec::new(),
        workspaces: None,
    });
    let RunCommitOutcome::Committed { .. } = worker
        .commit_run_with_delivery(
            commit_of(
                session,
                AGENT,
                "main-run",
                &token,
                opened.snapshot.version,
                &rows,
            ),
            ToolDelivery {
                dispatch_source_key: "dispatch",
                action: &action,
            },
            anywhere_engine_store::store::RunWriteGuard::unrestricted(),
        )
        .await
        .unwrap()
    else {
        panic!("dispatch commits")
    };
    let parent_trips = statements(inspect).await;
    let due = worker
        .due_deliveries(worker.delivery_scan_boundary().await.unwrap(), None, 4)
        .await
        .unwrap();
    let [pending] = due.as_slice() else {
        panic!("one child delivery, got {}", due.len())
    };
    let claim = worker
        .claim_delivery(&pending.delivery_id)
        .await
        .unwrap()
        .unwrap();
    let DeliveryEffect::Applied {
        agent_id: child, ..
    } = worker
        .apply_delivery(&claim, "delivery-node")
        .await
        .unwrap()
    else {
        panic!("delivery creates the child")
    };
    (
        DeliveredChild {
            session: session.to_owned(),
            child,
            parent_token: token,
            parent_config_seq: opened.snapshot.config_seq,
            delivery_id: pending.delivery_id.clone(),
        },
        parent_trips,
    )
}

async fn start_child(
    worker: &PostgresProvider,
    inspect: &mut PgConnection,
    session: &str,
    masked: bool,
) -> (ChildSubject, (i64, String)) {
    let (delivered, parent_trips) = deliver_child(worker, inspect, session, masked).await;
    (open_delivered_child(worker, delivered).await, parent_trips)
}

async fn open_delivered_child(worker: &PostgresProvider, delivered: DeliveredChild) -> ChildSubject {
    let DeliveredChild { session, child, parent_token, parent_config_seq, .. } = delivered;
    let token = worker
        .acquire_lease(&session, &child, "child-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = worker
        .open_run(&session, &child, "child-run", &token)
        .await
        .unwrap()
        .unwrap();
    ChildSubject {
        session,
        child,
        parent_token,
        parent_config_seq,
        token,
        version: opened.snapshot.version,
    }
}

async fn child_commit(worker: &PostgresProvider, inspect: &mut PgConnection) -> (i64, String) {
    let SessionAdmission::Created(session) = worker
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "child-create",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("child fixture session")
    };
    let (subject, parent_trips) = start_child(worker, inspect, &session, true).await;
    let ChildSubject { child, token: child_token, version: child_version, .. } = subject;
    let intake = worker
        .intake_step(&session, &child, "child-run", &child_token)
        .await
        .unwrap();
    assert_eq!(intake.version, child_version);
    let large = "quote \" \\ 行\n".repeat(16_384);
    let answer = format!("{large}fixture-hidden");
    let step = [
        row(RunRowKind::StepStarted, "child-start", json!({})),
        row(
            RunRowKind::ModelCall,
            "child-model",
            json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":answer, "tool_calls":[
                    {"id":"child-call", "name":"Read", "arguments":{"path":"fixture-hidden"}},
                ]},
            }),
        ),
        row(RunRowKind::ToolDispatched, "child-dispatch", json!({
            "call_id":"child-call", "arguments":{"path":"fixture-hidden"}, "allow_basis":{},
        })),
        row(RunRowKind::ToolEnded, "child-result", json!({
            "call_id":"child-call", "outcome":"completed",
            "message":{"role":"tool", "tool_call_id":"child-call", "content":large},
        })),
        row(
            RunRowKind::StepEnded,
            "child-end",
            json!({"outcome":"completed"}),
        ),
    ];
    let request = || commit_of(
        &session, &child, "child-run", &child_token, intake.version, &step,
    );
    let parent_before: i64 = query_scalar(
        "SELECT rev FROM view_agent WHERE product_id=$1 AND session_id=$2 AND agent_id=$3",
    ).bind(PRODUCT.product_id).bind(&session).bind(AGENT).fetch_one(&mut *inspect).await.unwrap();
    inspect.execute(
        "ALTER TABLE view_subagent_detail_source ADD CONSTRAINT reject_fixture_detail
         CHECK (type <> 'tool.ended')",
    ).await.unwrap();
    assert!(worker.commit_run(request()).await.is_err());
    let uncommitted: (i64, i64, i64) = query_as(
        "SELECT
            (SELECT count(*) FROM journal WHERE session_id = $1 AND agent_id = $2 AND seq > $3),
            (SELECT count(*) FROM view_timeline WHERE session_id = $1 AND agent_id = $2 AND last_seq > $3),
            (SELECT count(*) FROM view_subagent_detail_source WHERE session_id = $1 AND agent_id = $2 AND seq > $3)",
    ).bind(&session).bind(&child).bind(intake.version.journal_seq as i64)
        .fetch_one(&mut *inspect).await.unwrap();
    assert_eq!(uncommitted, (0, 0, 0), "a detail failure rolls back the whole batch");
    inspect.execute(
        "ALTER TABLE view_subagent_detail_source DROP CONSTRAINT reject_fixture_detail",
    ).await.unwrap();

    reset(inspect).await;
    let outcome = worker.commit_run(request()).await.unwrap();
    let (_, detail_sql) = statements(inspect).await;
    let RunCommitOutcome::Committed {
        parent_revision, ..
    } = &outcome
    else {
        panic!("child commit")
    };
    assert!(
        parent_revision.is_some(),
        "a subagent commit names the parent revision it raised"
    );
    let parent = parent_revision.as_ref().unwrap();
    assert_eq!(parent.agent_id, AGENT);
    assert_eq!(parent.revision, parent_before + 1, "a rolled-back child does not advance its parent");
    let revisions: (i64, i64) = query_as(
        "SELECT main.rev, child.subagent_change_rev FROM view_agent main JOIN view_agent child
         ON main.session_id=child.session_id AND main.product_id=child.product_id AND main.agent_id=child.parent_agent_id
         WHERE main.product_id=$1 AND main.session_id=$2 AND child.agent_id=$3",
    ).bind(PRODUCT.product_id).bind(&session).bind(&child).fetch_one(&mut *inspect).await.unwrap();
    assert_eq!(revisions, (parent.revision, parent.revision));
    assert_eq!(statement_calls(&detail_sql, "UPDATE view_agent"), 1,
        "the journal head and parent revision must advance in one statement");
    let detail: Vec<(i64, String, Value)> = query_as(
        "SELECT seq, type, content::jsonb FROM view_subagent_detail_source
         WHERE session_id = $1 AND agent_id = $2 AND seq > $3 ORDER BY seq",
    )
    .bind(&session)
    .bind(&child)
    .bind(intake.version.journal_seq as i64)
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    let [model, dispatch, result] = detail.as_slice() else {
        panic!("expected three detail rows, got {}", detail.len());
    };
    assert_eq!([model.1.as_str(), dispatch.1.as_str(), result.1.as_str()],
        ["model.call", "tool.dispatched", "tool.ended"]);
    assert_eq!(dispatch.0, model.0 + 1);
    assert_eq!(result.0, dispatch.0 + 1);
    let masked_answer = format!("{large}[redacted]");
    assert!(model.2["message"]["content"].as_str() == Some(masked_answer.as_str()));
    assert_eq!(model.2["message"]["tool_calls"][0]["arguments"]["path"], "[redacted]");
    assert_eq!(dispatch.2["arguments"]["path"], "[redacted]");
    assert!(result.2["message"]["content"].as_str() == Some(large.as_str()));
    assert_eq!(
        statement_calls(&detail_sql, "INSERT INTO view_subagent_detail_source"),
        1,
        "three child details share one INSERT"
    );
    parent_trips
}

async fn independent_delivered_children(fixture: &mut Fixture) -> [DeliveredChild; 2] {
    let first = fixture.session.clone();
    let SessionAdmission::Created(second) = fixture
        .worker
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create-second-child-session",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh session")
    };
    let (first, first_report) =
        deliver_child(&fixture.worker, &mut fixture.inspect, &first, true).await;
    let (second, second_report) =
        deliver_child(&fixture.worker, &mut fixture.inspect, &second, false).await;
    assert_ne!(first.session, second.session);
    for (_, report) in [first_report, second_report] {
        assert_eq!(
            statement_calls(&report, "INSERT INTO view_subagent_detail_source"),
            0,
            "parent dispatch must not write child details"
        );
    }
    [first, second]
}

async fn independent_children(fixture: &mut Fixture) -> [ChildSubject; 2] {
    let [first, second] = independent_delivered_children(fixture).await;
    [
        open_delivered_child(&fixture.worker, first).await,
        open_delivered_child(&fixture.worker, second).await,
    ]
}

// @proves R-01 R-06 L-04 SV-10
#[tokio::test]
async fn wake_for_running_agents_avoids_a_rolled_back_first_start_before_resuming() {
    use anywhere_engine_store::store::{ClaimedRun, OpenedRunKind, RunClaimStore, WakeLookup, WakeStore};
    isolated(|mut fixture| async move {
        let children = independent_children(&mut fixture).await;
        let worker = &fixture.worker;
        for child in &children {
            assert!(worker.release_lease(&child.session, &child.child, &child.token).await.unwrap());
        }
        let lookups = children.each_ref().map(|child| WakeLookup {
            product_id: PRODUCT.product_id, session_id: &child.session, agent_id: &child.child,
        });
        let targets = worker.wake_targets(&lookups).await.unwrap();
        assert_eq!(targets.len(), 2);
        let resume = |i: usize| worker.claim_run_with_boundary(
            PRODUCT.product_id, &children[i].session, &children[i].child, "new-run", "new-node",
            true, RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(biased; resume(0), resume(1));
        let (_, report) = statements(&mut fixture.inspect).await;
        for (i, result) in [a,b].into_iter().enumerate() {
            let ClaimedRun::Opened { grant, run } = result.unwrap() else { panic!("expected a resume") };
            assert_eq!(run.kind, OpenedRunKind::Resumed);
            assert_eq!(run.run_id, "child-run");
            assert_eq!(run.snapshot.version, children[i].version);
            assert_ne!(grant.token, children[i].token);
            assert!(matches!(resume(i).await.unwrap(), ClaimedRun::Busy));
        }
        assert_eq!(commit_count(&report), 2);
        assert_eq!(statement_calls(&report, "INSERT INTO lease"), 2,
            "already running agents should not first try to install an idle group's leases");
    }).await;
}

impl ChildSubject {
    fn request<'a>(&'a self, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
        commit_of(
            &self.session,
            &self.child,
            "child-run",
            &self.token,
            self.version,
            rows,
        )
    }

    async fn status(&self, worker: &PostgresProvider, query: StatusQuery) -> StatusData {
        let StatusRead::Page(page) = worker
            .subagent_status(
                ConfigProvenanceScope {
                    session_id: &self.session,
                    agent_id: AGENT,
                    product_id: PRODUCT.product_id,
                    config_seq: self.parent_config_seq.try_into().unwrap(),
                },
                &self.child,
                StatusAccess::Dispatch {
                    lease: self.parent_token.clone(),
                    query,
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected child status page")
        };
        page.data
    }
}

const DETAIL_INSERT: &str = "INSERT INTO view_subagent_detail_source";

fn detail_dispatch(call: &str) -> [RunCommitRow; 3] {
    let path = format!("{call}/fixture-hidden.txt");
    [
        row(RunRowKind::StepStarted, "details-step", json!({})),
        row(
            RunRowKind::ModelCall,
            "details-model",
            json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":format!("reading {call}: fixture-hidden"),
                           "tool_calls":[{"id":call, "name":"Read", "arguments":{"path":path}}]},
            }),
        ),
        row(
            RunRowKind::ToolDispatched,
            "details-dispatch",
            json!({
                "call_id":call, "arguments":{"path":path}, "allow_basis":{},
            }),
        ),
    ]
}

fn detail_close(call: &str) -> [RunCommitRow; 2] {
    [
        row(
            RunRowKind::ToolEnded,
            "details-close",
            json!({
                "call_id":call, "outcome":"completed",
                "message":{"role":"tool", "tool_call_id":call, "content":format!("result {call}: fixture-hidden")},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            "details-step-end",
            json!({"outcome":"completed"}),
        ),
    ]
}

fn detail_terminal(answer: &str) -> [RunCommitRow; 4] {
    [
        row(RunRowKind::StepStarted, "answer-step", json!({})),
        row(
            RunRowKind::ModelCall,
            "answer-model",
            json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":answer, "tool_calls":[]},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            "answer-step-end",
            json!({"outcome":"completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "answer-run-end",
            json!({
                "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
            }),
        ),
    ]
}

fn assert_text_projection_budget(report: &str) {
    assert_eq!(statement_calls(report, "view_timeline"), 2,
        "a text terminal needs one prior-card read and one card write per batch");
    assert_eq!(statement_calls(report, "INSERT INTO view_timeline"), 1);
    assert_eq!(statement_calls(report, "UPDATE view_timeline"), 1);
}

async fn assert_terminal_card(inspect: &mut PgConnection, request: RunCommit<'_>, last: u64, main: bool) {
    let (seq, end, completed, at, rewind, fork): (i64, i64, bool, bool, Option<i64>, Option<i64>) = query_as(
        "SELECT seq, last_seq, completed, ended_at = (payload::jsonb->>'ended_at')::float8,
                (payload::jsonb->>'rewind_to_seq')::bigint, (payload::jsonb->>'fork_to_seq')::bigint
         FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND agent_id=$3
           AND entry_key=$4 AND run_id=$4 AND kind='run'",
    ).bind(request.product_id).bind(request.session_id).bind(request.agent_id).bind(request.run_id)
        .fetch_one(inspect).await.unwrap();
    assert!(seq <= request.expected.journal_seq as i64);
    assert_eq!((end, completed, at), (last as i64, true, true));
    assert_eq!((rewind, fork), (main.then_some(0), main.then_some(last as i64)));
}

// @proves V-13 V-20 C-02 SA-04
#[tokio::test]
async fn single_text_close_writes_the_answer_and_run_together() {
    isolated(|mut fixture| async move {
        let (child, _) = start_child(&fixture.worker, &mut fixture.inspect, &fixture.session, true).await;
        let rows = detail_terminal("child answer: fixture-hidden");
        let request = child.request(&rows);
        reset(&mut fixture.inspect).await;
        let committed = version(fixture.worker.commit_run(request).await.unwrap());
        let (total, report) = statements(&mut fixture.inspect).await;
        assert_terminal_card(&mut fixture.inspect, request, committed.journal_seq, false).await;
        assert_text_projection_budget(&report);
        let (answer, locator, body): (Vec<u8>, i64, String) = query_as(
            "SELECT a.subagent_result, a.answer_seq, o.content::jsonb->'data'->>'body'
             FROM view_agent a JOIN delivery_outbox o ON o.product_id=a.product_id
               AND o.session_id=a.session_id AND o.source_agent=a.agent_id
             WHERE a.product_id=$1 AND a.session_id=$2 AND a.agent_id=$3 AND o.kind='return_result'",
        ).bind(PRODUCT.product_id).bind(request.session_id).bind(request.agent_id)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(body, "child answer: fixture-hidden");
        assert_eq!(answer, body.as_bytes());
        assert_eq!(locator, committed.journal_seq as i64 - 2);
        assert_eq!(statement_calls(&report, "SELECT last_title, source_principal,"), 0);
        assert_eq!(statement_calls(&report, "UPDATE view_agent SET subagent_result"), 0);
        assert!(total <= 11, "child close took {total} statements");
        assert_eq!(statement_calls(&report, "DELETE FROM inbox"), 0);
    }).await;
}

#[tokio::test]
async fn child_commit_uses_the_session_head_after_the_parent_advances() {
    use anywhere_engine_store::store::{ArchiveSession, ArchiveStore, ArchiveTarget};

    isolated(|mut fixture| async move {
        let (child, _) = start_child(&fixture.worker, &mut fixture.inspect, &fixture.session, false).await;
        let parent = fixture.worker.read_run_snapshot(&child.session, AGENT, "main-run", &child.parent_token)
            .await.unwrap();
        let parent_rows = detail_terminal("parent advanced first");
        let parent = version(fixture.worker.commit_run(commit_of(
            &child.session, AGENT, "main-run", &child.parent_token, parent.version, &parent_rows,
        )).await.unwrap());
        assert!(parent.journal_seq > child.version.journal_seq, "parent advanced past the child's preceding row");

        let rows = detail_terminal("child allocated above the parent");
        let request = child.request(&rows);
        let RunCommitOutcome::Committed { version, delta, .. } = fixture.worker.commit_run(request).await.unwrap()
        else { panic!("child must commit a fresh batch") };
        assert_eq!(delta.first_seq.get(), parent.journal_seq + 1);
        let (head, last): (i64, i64) = query_as(
            "SELECT a.journal_head, (SELECT max(seq) FROM journal AS j
                  WHERE j.product_id = a.product_id AND j.session_id = a.session_id)
             FROM view_agent AS a WHERE a.product_id = $1 AND a.session_id = $2 AND a.agent_id = $3",
        ).bind(PRODUCT.product_id).bind(&child.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((head, last), (version.journal_seq as i64, version.journal_seq as i64));
        assert!(matches!(fixture.worker.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == version && receipt.first_seq == delta.first_seq));

        fixture.worker.archive_current(ArchiveSession {
            target: ArchiveTarget { product: PRODUCT, session_id: &child.session },
            retention_seconds: 120.0,
            close_active: true,
            holder: "archive-worker",
        }, "archive-after-child-commit").await.unwrap();
        assert!(matches!(fixture.worker.commit_run(request).await, Err(StoreError::SessionArchived)));
    }).await;
}

async fn assert_child_details(
    inspect: &mut PgConnection,
    request: RunCommit<'_>,
    first_seq: u64,
    expected: &[(usize, Option<&str>, Value)],
) -> Vec<f64> {
    let stored: Vec<(i64, String, Option<String>, Value, bool, bool, f64)> = query_as(
        "SELECT d.seq, d.type, d.call_id, d.content::jsonb,
                COALESCE(d.run_id = j.run_id AND (d.step IS NOT DISTINCT FROM j.step)
                    AND d.type = j.type AND d.format_version = j.format_version
                    AND (d.call_id IS NOT DISTINCT FROM j.call_id) AND d.occurred_at = j.occurred_at
                    AND d.run_id = $5, false),
                d.content_digest = left(encode(sha256(convert_to(d.content, 'UTF8')), 'hex'), 16),
                d.occurred_at
         FROM view_subagent_detail_source d
         LEFT JOIN journal j USING (product_id, session_id, agent_id, seq)
         WHERE d.product_id=$1 AND d.session_id=$2 AND d.agent_id=$3 AND d.seq>$4
         ORDER BY d.seq",
    )
    .bind(request.product_id)
    .bind(request.session_id)
    .bind(request.agent_id)
    .bind(request.expected.journal_seq as i64)
    .bind(request.run_id)
    .fetch_all(inspect)
    .await
    .unwrap();
    assert_eq!(
        stored.len(),
        expected.len(),
        "detail count for {}",
        request.agent_id
    );
    stored
        .into_iter()
        .zip(expected)
        .map(
            |(
                (seq, kind, call, content, same_fact, digest_ok, time),
                (offset, expected_call, expected_content),
            )| {
                assert_eq!(seq as u64, first_seq + *offset as u64);
                assert_eq!(kind, request.rows[*offset].kind.name());
                assert_eq!(call.as_deref(), *expected_call);
                assert_eq!(&content, expected_content);
                assert!(
                    same_fact,
                    "detail coordinates must match journal for {kind} at {seq}"
                );
                assert!(
                    digest_ok,
                    "digest must cover the stored projection for {kind} at {seq}"
                );
                time
            },
        )
        .collect()
}

async fn commit_child_pair(
    fixture: &mut Fixture,
    requests: [RunCommit<'_>; 2],
) -> [ReplayReceipt; 2] {
    reset(&mut fixture.inspect).await;
    let (first, second) = tokio::join!(biased;
        fixture.worker.commit_run(requests[0]), fixture.worker.commit_run(requests[1]),
    );
    let (total, report) = statements(&mut fixture.inspect).await;
    let versions = [version(first.unwrap()), version(second.unwrap())];
    assert_eq!(
        commit_count(&report),
        1,
        "both children must share one transaction\n{report}"
    );
    assert_eq!(
        statement_calls(&report, DETAIL_INSERT),
        1,
        "both children must share one detail INSERT\n{report}"
    );

    if requests.iter().all(|request| request.rows.last().is_some_and(|row| row.kind == RunRowKind::RunEnded)) {
        let source_reads = statement_calls(&report, "SELECT last_title, source_principal,");
        let answer_updates = statement_calls(&report, "UPDATE view_agent SET subagent_result");
        let inserts = statement_calls(&report, "INSERT INTO delivery_outbox");
        let conflict_reads = statement_calls(&report, "FROM delivery_outbox");
        eprintln!("child terminal pair: total={total}, source_reads={source_reads}, answer_updates={answer_updates}, outbox_inserts={inserts}, conflict_reads={conflict_reads}");
        assert_eq!((inserts, conflict_reads), (1, 0), "{report}");
        assert!(total <= 10, "two child terminals took {total} statements");
        assert_eq!(statement_calls(&report, "DELETE FROM inbox"), 0);
        assert_eq!((source_reads, answer_updates), (0, 0));
        for (request, committed) in requests.iter().zip(&versions) {
            assert_terminal_card(&mut fixture.inspect, *request, committed.journal_seq, false).await;
        }
        assert_text_projection_budget(&report);
    }

    reset(&mut fixture.inspect).await;
    let mut receipts = Vec::new();
    for (request, version) in requests.into_iter().zip(versions) {
        let receipt = fixture
            .worker
            .confirm_run_commit(request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.version, version);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(request.expected.journal_seq));
        assert_eq!(
            version.journal_seq,
            receipt.first_seq.get() + request.rows.len() as u64 - 1
        );
        assert!(matches!(fixture.worker.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt: replay } if replay == receipt));
        receipts.push(receipt);
    }
    let (_, report) = statements(&mut fixture.inspect).await;
    assert_eq!(
        statement_calls(&report, DETAIL_INSERT),
        0,
        "receipt replay must not write details"
    );
    receipts.try_into().unwrap()
}

// A newly populated product has no column statistics before the first
// auto-analyze. Freeze that state in this fixture's private database only.
async fn seed_unrelated_sessions(inspect: &mut PgConnection) {
    inspect.execute("ALTER TABLE view_agent SET (autovacuum_enabled=false);
                     ALTER TABLE view_run_step SET (autovacuum_enabled=false);
                     ALTER TABLE inbox SET (autovacuum_enabled=false)").await.unwrap();
    query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
               run_id, metadata, folded_through, journal_head, rev, agent_rev, inbox_rev)
           SELECT $1, 'peer-' || n, 'main', 'created', 'running', 'peer-run',
                  repeat(' ', 1024) || '{}', 1, 1, 1, 1, 1 FROM generate_series(1,8192) n")
        .bind(PRODUCT.product_id).execute(&mut *inspect).await.unwrap();
    query("INSERT INTO view_run_step (product_id, session_id, agent_id, seq, run_id, type,
               step, source_key, format_version, content, content_digest, occurred_at)
           SELECT $1, 'peer-' || n, 'main', 1, 'peer-run', 'step.started',
                  1, 'start', 1, '{}', 'fixture', 1 FROM generate_series(1,8192) n")
        .bind(PRODUCT.product_id).execute(&mut *inspect).await.unwrap();
    query("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body,
               wake, config, request_id, source_principal, input_format)
           SELECT $1, 'peer-' || n, 'main', 'input', 'user_message', ''::bytea,
                  convert_to(repeat('x',1024),'UTF8'), TRUE, '{}', 'request', '{}', 2
           FROM generate_series(1,8192) n")
        .bind(PRODUCT.product_id).execute(&mut *inspect).await.unwrap();
    inspect.execute("INSERT INTO inbox_receipt (arrival, received_at)
                     SELECT arrival, 1 FROM inbox WHERE session_id LIKE 'peer-%'").await.unwrap();
}

async fn journal_blocks(inspect: &mut PgConnection) -> u64 {
    pg_statement_counts::monotonic_total(
        inspect, "journal_blocks", "shared_blks_hit + shared_blks_read", "query LIKE '%INSERT INTO journal %'",
    ).await
}

async fn operation_blocks(inspect: &mut PgConnection) -> u64 {
    pg_statement_counts::monotonic_total(
        inspect, "operation_blocks", "shared_blks_hit + shared_blks_read", "true",
    ).await
}

// @proves C-03 R-06 SV-10
#[tokio::test]
async fn grouped_child_commits_bound_work_before_product_statistics_are_ready() {
    isolated(|mut fixture| async move {
        let subjects = independent_children(&mut fixture).await;
        let dispatches = ["read-a", "read-b"].map(detail_dispatch);
        let requests = [0, 1].map(|i| subjects[i].request(&dispatches[i]));
        seed_unrelated_sessions(&mut fixture.inspect).await;
        reset(&mut fixture.inspect).await;
        let total_before = operation_blocks(&mut fixture.inspect).await;
        let before = journal_blocks(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(biased;
            fixture.worker.commit_run(requests[0]), fixture.worker.commit_run(requests[1]),
        );
        let blocks = journal_blocks(&mut fixture.inspect).await - before;
        let total = operation_blocks(&mut fixture.inspect).await - total_before;
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(commit_count(&report), 1);
        assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1);
        for (request, outcome) in requests.into_iter().zip([a, b]) {
            let saved = version(outcome.unwrap());
            let replay = fixture.worker.confirm_run_commit(request).await.unwrap().unwrap();
            assert_eq!(saved, replay.version);
        }
        eprintln!("child commit: {blocks} shared blocks, {total} total");
        assert!((1..=768).contains(&blocks), "two commits touched {blocks} blocks");
        assert!(total <= 1536, "two complete commits touched {total} blocks");
    }).await;
}

// @proves C-01 R-06 SV-10
#[tokio::test]
async fn grouped_child_intakes_bound_work_before_product_statistics_are_ready() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore};
    isolated(|mut fixture| async move {
        let children = independent_delivered_children(&mut fixture).await;
        seed_unrelated_sessions(&mut fixture.inspect).await;
        let open = |i: usize| fixture.worker.claim_and_open_run_guarded(
            PRODUCT.product_id, &children[i].session, &children[i].child,
            "child-run", "child-node", RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let total_before = operation_blocks(&mut fixture.inspect).await;
        let before = journal_blocks(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(biased; open(0), open(1));
        let blocks = journal_blocks(&mut fixture.inspect).await - before;
        let total = operation_blocks(&mut fixture.inspect).await - total_before;
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(commit_count(&report), 1);
        assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1);
        for (child, result) in children.iter().zip([a, b]) {
            let ClaimedRun::Opened { grant, run } = result.unwrap() else { panic!("expected a child start") };
            let verified = fixture.worker.read_run_snapshot(
                &child.session, &child.child, "child-run", &grant.token,
            ).await.unwrap();
            assert_eq!(run.snapshot.version, verified.version);
            assert_eq!(run.snapshot.context, verified.context);
        }
        let untouched: i64 = query_scalar("SELECT COUNT(*) FROM inbox i JOIN inbox_receipt USING(arrival)
            WHERE i.product_id=$1 AND i.session_id LIKE 'peer-%' AND i.source_key='input'")
            .bind(PRODUCT.product_id).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(untouched, 8192);
        eprintln!("child intake: {blocks} shared blocks, {total} total");
        assert!((1..=768).contains(&blocks), "two intakes touched {blocks} blocks");
        assert!(total <= 1536, "two complete intakes touched {total} blocks");
    }).await;
}

// @proves R-01 R-06 L-04 SV-10 BL-28
#[tokio::test]
async fn independent_child_first_starts_share_one_detail_insert() {
    use anywhere_engine_store::store::{ClaimedRun, OpenedRunKind, RunClaimStore};

    isolated(|mut fixture| async move {
        let children = independent_delivered_children(&mut fixture).await;
        let runs = ["first-child-a", "first-child-b"];
        let claim = |i: usize| fixture.worker.claim_and_open_run_guarded(
            PRODUCT.product_id,
            &children[i].session,
            &children[i].child,
            runs[i],
            "child-node",
            RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let (first, second) = tokio::join!(biased; claim(0), claim(1));
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(commit_count(&report), 1, "both first starts must share a transaction\n{report}");
        assert_eq!(statement_calls(&report, "FOR UPDATE OF i"), 1, "one grouped inbox lock\n{report}");
        assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1, "one grouped journal write\n{report}");
        assert_eq!(statement_calls(&report, DETAIL_INSERT), 1,
            "both run starts and both consumed inputs must share one detail INSERT\n{report}");

        reset(&mut fixture.inspect).await;
        for (i, outcome) in [first, second].into_iter().enumerate() {
            let ClaimedRun::Opened { grant, run } = outcome.unwrap() else {
                panic!("child {i} starts from the delivered input");
            };
            let child = &children[i];
            assert!(!run.is_main);
            assert_eq!(run.kind, OpenedRunKind::Started);
            assert_eq!(run.run_id, runs[i]);
            let transition = run.start_transition.as_ref().unwrap();
            assert_eq!(transition.parent_revision.as_ref().unwrap().agent_id, AGENT);
            let (before, after) = (transition.previous.journal_seq as i64, run.snapshot.version.journal_seq as i64);

            let details: Vec<(i64, String, Option<String>, Value, Value, bool)> = query_as(
                "SELECT d.seq, d.type, j.source_key, d.content::jsonb, j.content::jsonb,
                        d.type = j.type AND d.run_id = j.run_id AND j.run_id = $5
                        AND (d.step IS NOT DISTINCT FROM j.step) AND d.call_id IS NULL
                        AND j.call_id IS NULL AND d.occurred_at = j.occurred_at
                        AND d.format_version = j.format_version
                        AND d.content_digest = left(encode(sha256(convert_to(d.content, 'UTF8')), 'hex'), 16)
                 FROM view_subagent_detail_source d
                 LEFT JOIN journal j USING (product_id, session_id, agent_id, seq)
                 WHERE d.product_id=$1 AND d.session_id=$2 AND d.agent_id=$3 AND d.seq>$4
                 ORDER BY d.seq",
            ).bind(PRODUCT.product_id).bind(&child.session).bind(&child.child).bind(before)
                .bind(runs[i]).fetch_all(&mut fixture.inspect).await.unwrap();
            let [started, input] = details.as_slice() else {
                panic!("child {i} has {} projected rows; expected run.started and input.received", details.len());
            };
            assert_eq!((started.0, input.0), (after - 1, after));
            assert_eq!((started.1.as_str(), input.1.as_str()), ("run.started", "input.received"));
            assert_eq!(started.2, None);
            assert_eq!(input.2, Some(format!("{}-inbox", child.delivery_id)));
            assert!(started.5 && input.5, "each detail must match the coordinates and clock of its journal fact");
            assert_eq!(started.3, json!({"title":started.4["title"], "trigger":started.4["trigger"]}));
            let messages = json!([{"role":"user", "content":"Read the fixture"}]);
            let mut projected_input = serde_json::Map::new();
            for field in ["kind", "source", "request_id", "title"] {
                if let Some(value) = input.4.get(field) {
                    projected_input.insert(field.to_owned(), value.clone());
                }
            }
            projected_input.insert("messages".into(), messages.clone());
            assert_eq!(input.3, Value::Object(projected_input));
            assert_eq!(input.3["kind"], "user_message");
            assert_eq!(input.4["messages"][0]["role"], messages[0]["role"]);
            assert_eq!(input.4["messages"][0]["content"], messages[0]["content"]);
            assert_eq!(run.snapshot.context.len(), 1);
            assert_eq!(run.snapshot.context[0]["content"], messages[0]["content"]);

            let resumed = fixture.worker.open_run(&child.session, &child.child, runs[i], &grant.token)
                .await.unwrap().unwrap();
            assert_eq!(resumed.kind, OpenedRunKind::Resumed);
            assert!(resumed.start_transition.is_none());
            assert_eq!(resumed.run_id, run.run_id);
            assert_eq!(resumed.snapshot.version, run.snapshot.version);
            assert_eq!(resumed.snapshot.context, run.snapshot.context);
            assert_eq!(resumed.snapshot.context_coordinates, run.snapshot.context_coordinates);
            assert_eq!(resumed.snapshot.config, run.snapshot.config);
            assert_eq!(resumed.snapshot.tool_state, run.snapshot.tool_state);
        }
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(statement_calls(&report, DETAIL_INSERT), 0, "reopening the same run adds no details");
    }).await;
}

// @proves CF-30 BL-28 C-02
#[tokio::test]
async fn independent_children_share_detail_inserts_for_dispatch_close_and_terminal() {
    isolated(|mut fixture| async move {
        let mut subjects = independent_children(&mut fixture).await;
        let calls = ["read-a", "read-b"];
        let visible = ["[redacted]", "fixture-hidden"];
        let dispatches = calls.map(detail_dispatch);
        let closes = calls.map(detail_close);
        let answers = calls.map(|call| format!("answer {call}: fixture-hidden"));
        let terminals = answers.each_ref().map(|answer| detail_terminal(answer));

        let requests = [0, 1].map(|i| subjects[i].request(&dispatches[i]));
        let receipts = commit_child_pair(&mut fixture, requests).await;
        for i in 0..2 {
            let call = calls[i];
            let path = format!("{call}/{}.txt", visible[i]);
            let details = [
                (
                    1,
                    None,
                    json!({"message":{"content":format!("reading {call}: {}",visible[i]),
                    "tool_calls":[{"id":call, "arguments":{"path":path}}]}}),
                ),
                (
                    2,
                    Some(call),
                    json!({"call_id":call,"arguments":{"path":path}}),
                ),
            ];
            let times = assert_child_details(
                &mut fixture.inspect,
                requests[i],
                receipts[i].first_seq.get(),
                &details,
            )
            .await;
            let StatusData::Item(item) = subjects[i]
                .status(
                    &fixture.worker,
                    StatusQuery::Item {
                        run: Some("child-run".into()),
                        key: format!("tool:{call}"),
                    },
                )
                .await
            else {
                panic!("dispatched tool detail")
            };
            assert_eq!(item.run, "child-run");
            assert_eq!(item.coordinate.seq as u64, receipts[i].first_seq.get() + 1);
            assert_eq!(item.last_seq as u64, receipts[i].version.journal_seq);
            assert_eq!(item.fields["call_id"], call);
            assert_eq!(item.fields["arguments"], details[1].2["arguments"]);
            assert_eq!(item.occurred_at, times[1]);
        }
        for (subject, receipt) in subjects.iter_mut().zip(receipts) {
            subject.version = receipt.version;
        }

        let requests = [0, 1].map(|i| subjects[i].request(&closes[i]));
        let receipts = commit_child_pair(&mut fixture, requests).await;
        for i in 0..2 {
            let call = calls[i];
            let times = assert_child_details(
                &mut fixture.inspect,
                requests[i],
                receipts[i].first_seq.get(),
                &[(0, Some(call), Value::Object(closes[i][0].content.clone()))],
            )
            .await;
            let StatusData::Item(item) = subjects[i]
                .status(
                    &fixture.worker,
                    StatusQuery::Item {
                        run: Some("child-run".into()),
                        key: format!("tool:{call}"),
                    },
                )
                .await
            else {
                panic!("completed tool detail")
            };
            assert_eq!(item.last_seq as u64, receipts[i].first_seq.get());
            assert_eq!(item.fields["outcome"], "completed");
            assert_eq!(
                item.fields["message"]["content"],
                format!("result {call}: fixture-hidden")
            );
            assert_eq!(item.occurred_at, times[0]);
        }
        for (subject, receipt) in subjects.iter_mut().zip(receipts) {
            subject.version = receipt.version;
        }

        let requests = [0, 1].map(|i| subjects[i].request(&terminals[i]));
        let receipts = commit_child_pair(&mut fixture, requests).await;
        for i in 0..2 {
            let answer = format!("answer {}: {}", calls[i], visible[i]);
            let times = assert_child_details(
                &mut fixture.inspect,
                requests[i],
                receipts[i].first_seq.get(),
                &[
                    (
                        1,
                        None,
                        json!({"message":{"content":answer, "tool_calls":[]}}),
                    ),
                    (3, None, Value::Object(terminals[i][3].content.clone())),
                ],
            )
            .await;
            let StatusData::Summary {
                run: Some(run),
                report: Some(report),
                ..
            } = subjects[i]
                .status(
                    &fixture.worker,
                    StatusQuery::Summary {
                        run: Some("child-run".into()),
                    },
                )
                .await
            else {
                panic!("completed run and answer details")
            };
            assert_eq!(run.fields["outcome"], "completed");
            assert_eq!(run.last_seq as u64, receipts[i].version.journal_seq);
            assert_eq!(run.occurred_at, times[1]);
            assert_eq!(report.fields["content"], answer);
            assert_eq!(
                report.coordinate.seq as u64,
                receipts[i].first_seq.get() + 1
            );
            assert_eq!(report.occurred_at, times[0]);
        }

        let due = fixture
            .worker
            .due_deliveries(
                fixture.worker.delivery_scan_boundary().await.unwrap(),
                None,
                4,
            )
            .await
            .unwrap();
        assert_eq!(
            due.len(),
            2,
            "each child terminal queues one result, even after replay"
        );
        for pending in due {
            let claim = fixture
                .worker
                .claim_delivery(&pending.delivery_id)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                fixture
                    .worker
                    .apply_delivery(&claim, "delivery-node")
                    .await
                    .unwrap(),
                DeliveryEffect::Applied { .. }
            ));
        }
        for (subject, answer) in subjects.iter().zip(&answers) {
            let intake = fixture
                .worker
                .intake_step(&subject.session, AGENT, "main-run", &subject.parent_token)
                .await
                .unwrap();
            assert_eq!(intake.messages.len(), 1);
            assert_eq!(intake.messages[0]["content"], *answer);
        }

        let parent = &subjects[0];
        let snapshot = fixture
            .worker
            .read_run_snapshot(&parent.session, AGENT, "main-run", &parent.parent_token)
            .await
            .unwrap();
        let mut current = snapshot.version;
        reset(&mut fixture.inspect).await;
        for rows in [
            dispatches[0].as_slice(),
            closes[0].as_slice(),
            terminals[0].as_slice(),
        ] {
            current = version(
                fixture
                    .worker
                    .commit_run(commit_of(
                        &parent.session,
                        AGENT,
                        "main-run",
                        &parent.parent_token,
                        current,
                        rows,
                    ))
                    .await
                    .unwrap(),
            );
        }
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(
            statement_calls(&report, DETAIL_INSERT),
            0,
            "the same dispatch, close and terminal on a main agent must not write child details"
        );
    })
    .await;
}


// @proves SA-04 C-01 C-02 L-04 O-09
#[tokio::test]
async fn grouped_child_terminal_outbox_rolls_back_then_preserves_result_order() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    isolated(|mut fixture| async move {
        let mut subjects = independent_children(&mut fixture).await;
        subjects.sort_by(|a, b| a.session.cmp(&b.session));
        // Both requests need nonempty text to enter the same terminal group.
        let answers = ["first answer: fixture-hidden", "second answer: fixture-hidden"];
        let terminals = answers.map(detail_terminal);
        let requests = [0, 1].map(|i| subjects[i].request(&terminals[i]));
        fixture.inspect.execute(
            "CREATE TABLE fixture_expiring_result (session_id text PRIMARY KEY);
             CREATE FUNCTION expire_result_lease() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 UPDATE lease SET expires_at=0 WHERE product_id=NEW.product_id
                   AND session_id=NEW.session_id AND agent_id=NEW.source_agent
                   AND EXISTS (SELECT 1 FROM fixture_expiring_result e WHERE e.session_id=NEW.session_id);
                 IF EXISTS (SELECT 1 FROM fixture_expiring_result e WHERE e.session_id=NEW.session_id)
                    AND NOT FOUND THEN
                     RAISE EXCEPTION 'fault fixture could not expire the selected lease';
                 END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER expire_result AFTER INSERT ON delivery_outbox
                 FOR EACH ROW EXECUTE FUNCTION expire_result_lease();",
        ).await.unwrap();
        query("INSERT INTO fixture_expiring_result VALUES ($1)").bind(&subjects[1].session)
            .execute(&mut fixture.inspect).await.unwrap();

        // Permit the group to reach its final fence, then refuse single retries
        // so that neither can hide a partial group commit.
        let guard = || {
            let checks = AtomicUsize::new(0);
            RunWriteGuard::new(move || {
                if checks.fetch_add(1, Ordering::SeqCst) == 0 { Ok(()) }
                else { Err(StoreError::WriteCancelled) }
            })
        };
        reset(&mut fixture.inspect).await;
        let (right, left) = tokio::join!(biased;
            fixture.worker.commit_run_guarded(requests[1], guard()),
            fixture.worker.commit_run_guarded(requests[0], guard()),
        );
        let (_, report) = statements(&mut fixture.inspect).await;
        assert!(matches!(left, Err(StoreError::WriteCancelled)), "{left:?}");
        assert!(matches!(right, Err(StoreError::WriteCancelled)), "{right:?}");
        assert_eq!(statement_calls(&report, "INSERT INTO delivery_outbox"), 1, "{report}");
        assert_eq!(statement_calls(&report, "sealed AS"), 1, "{report}");
        assert_eq!(commit_count(&report), 0, "{report}");
        assert_eq!(statement_calls(&report, "ROLLBACK"), 3, "{report}");
        for (subject, request) in subjects.iter().zip(requests) {
            assert!(fixture.worker.confirm_run_commit(request).await.unwrap().is_none());
            let snapshot = fixture.worker.read_run_snapshot(
                &subject.session,
                &subject.child,
                request.run_id,
                &subject.token,
            ).await.unwrap();
            assert_eq!(snapshot.version, request.expected);
        }
        let outbox: i64 = query_scalar("SELECT count(*) FROM delivery_outbox WHERE kind='return_result'")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(outbox, 0, "no result from the rolled-back group may escape");
        let retained_answers: i64 = query_scalar(
            "SELECT count(*) FROM view_agent WHERE parent_agent_id IS NOT NULL
             AND (subagent_result IS NOT NULL OR answer_seq IS NOT NULL)",
        ).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(retained_answers, 0, "neither private candidate nor public locator may escape");

        fixture.inspect.execute("DROP TRIGGER expire_result ON delivery_outbox").await.unwrap();
        commit_child_pair(&mut fixture, [requests[1], requests[0]]).await;
        let rows: Vec<(String, String, String, String)> = query_as(
            "SELECT session_id, source_agent, target_agent, content::jsonb->'data'->>'body'
             FROM delivery_outbox WHERE kind='return_result' ORDER BY recorded_seq",
        ).fetch_all(&mut fixture.inspect).await.unwrap();
        let expected = subjects.iter().zip(answers).map(|(subject, body)| {
            (subject.session.clone(), subject.child.clone(), AGENT.to_owned(), body.to_owned())
        }).collect::<Vec<_>>();
        assert_eq!(rows, expected);
    }).await;
}

// @proves SA-04 C-02
#[tokio::test]
async fn terminal_without_new_answer_returns_the_locked_candidate_once() {
    for (outcome, reason) in [
        ("completed", "model_completed"), ("failed", "failed"), ("interrupted", "user_stopped"),
    ] {
        isolated(move |mut fixture| async move {
            let (mut child, _) = start_child(&fixture.worker, &mut fixture.inspect, &fixture.session, true).await;
            let full = "字".repeat(401);
            let rows = detail_terminal(&full);
            child.version = version(fixture.worker.commit_run(child.request(&rows[..3])).await.unwrap());
            let mut content = json!({
                "outcome": outcome, "stop_reason": {"kind": reason, "text": "fixture terminal"},
            });
            if outcome != "completed" {
                content["message"] = json!({"role":"system_reminder", "kind":reason, "content":"fixture terminal"});
            }
            let terminal = [row(RunRowKind::RunEnded, "end", content)];
            let request = child.request(&terminal);
            let closed = version(fixture.worker.commit_run(request).await.unwrap());
            let RunCommitOutcome::AlreadyCommitted { receipt } =
                fixture.worker.commit_run(request).await.unwrap() else { panic!("expected replay") };
            assert_eq!(receipt.version, closed);
            let results: Vec<(Option<Vec<u8>>, Option<i64>, String)> = query_as(
                "SELECT a.subagent_result, a.answer_seq, o.content::jsonb->'data'->>'body'
                 FROM view_agent a JOIN delivery_outbox o ON o.product_id=a.product_id
                   AND o.session_id=a.session_id AND o.source_agent=a.agent_id
                 WHERE a.product_id=$1 AND a.session_id=$2 AND a.agent_id=$3 AND o.kind='return_result'",
            ).bind(request.product_id).bind(request.session_id).bind(request.agent_id)
                .fetch_all(&mut fixture.inspect).await.unwrap();
            let completed = outcome == "completed";
            assert_eq!(results, [(
                completed.then(|| "字".repeat(400).into_bytes()),
                completed.then_some(child.version.journal_seq as i64 - 1),
                full,
            )]);
        }).await;
    }
}

// @proves SA-04
#[tokio::test]
async fn empty_child_terminal_result_replaces_the_previous_answer() {
    isolated(|mut fixture| async move {
        let first = fixture.session.clone();
        let (child, _) = deliver_child(&fixture.worker, &mut fixture.inspect, &first, true).await;
        let mut subject = open_delivered_child(&fixture.worker, child).await;
        let mut prior = detail_terminal("older answer");
        for row in &mut prior[..3] {
            row.source_key.insert_str(0, "prior-");
        }
        subject.version = version(
            fixture.worker.commit_run(subject.request(&prior[..3])).await.unwrap(),
        );

        let terminal = detail_terminal("");
        fixture.worker.commit_run(subject.request(&terminal)).await.unwrap();
        let body: String = query_scalar(
            "SELECT content::jsonb->'data'->>'body' FROM delivery_outbox WHERE kind='return_result'",
        )
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(body, "");
    })
    .await;
}

// @proves L-04 R-06 C-02
#[tokio::test]
async fn losing_the_last_child_lease_at_detail_insert_rolls_back_the_group_before_retry() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    isolated(|mut fixture| async move {
        let subjects = independent_children(&mut fixture).await;
        let dispatches = ["read-a", "read-b"].map(detail_dispatch);
        let requests = [0, 1].map(|i| subjects[i].request(&dispatches[i]));
        fixture.inspect.execute(
            "CREATE TABLE fixture_expiring_detail (session_id text, agent_id text, PRIMARY KEY (session_id, agent_id));
             CREATE FUNCTION expire_detail_lease() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                UPDATE lease SET expires_at=0 WHERE product_id=NEW.product_id
                  AND session_id=NEW.session_id AND agent_id=NEW.agent_id
                  AND EXISTS (SELECT 1 FROM fixture_expiring_detail e
                      WHERE e.session_id=NEW.session_id AND e.agent_id=NEW.agent_id);
                RETURN NEW;
             END $$;
             CREATE TRIGGER expire_detail AFTER INSERT ON view_subagent_detail_source
                FOR EACH ROW EXECUTE FUNCTION expire_detail_lease();",
        ).await.unwrap();
        query("INSERT INTO fixture_expiring_detail VALUES ($1, $2)")
            .bind(&subjects[1].session).bind(&subjects[1].child)
            .execute(&mut fixture.inspect).await.unwrap();

        // Let both producers authorize the shared write. Refuse automatic
        // individual retries so we can inspect the database after group rollback.
        let checks = [0, 1].map(|_| Arc::new(AtomicUsize::new(0)));
        let guard = |i: usize| {
            let checks = checks[i].clone();
            RunWriteGuard::new(move || {
                if checks.fetch_add(1, Ordering::SeqCst) == 0 { Ok(()) }
                else { Err(StoreError::WriteCancelled) }
            })
        };
        reset(&mut fixture.inspect).await;
        let (first, last) = tokio::join!(biased;
            fixture.worker.commit_run_guarded(requests[0], guard(0)),
            fixture.worker.commit_run_guarded(requests[1], guard(1)),
        );
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(statement_calls(&report, DETAIL_INSERT), 1, "both children reached the shared detail INSERT\n{report}");
        assert_eq!(statement_calls(&report, "sealed AS"), 1, "the final lease seal rejected the group\n{report}");
        assert_eq!(commit_count(&report), 0, "{report}");
        assert_eq!(statement_calls(&report, "ROLLBACK"), 3,
            "the group and both refused fallback attempts must roll back\n{report}");
        assert_eq!(statement_calls(&report, "INSERT INTO view_timeline"), 1,
            "the shared card projection must reach the final seal\n{report}");
        for (i, outcome) in [first, last].into_iter().enumerate() {
            assert!(matches!(outcome, Err(StoreError::WriteCancelled)), "{outcome:?}");
            assert_eq!(checks[i].load(Ordering::SeqCst), 2);
            let request = requests[i];
            assert_eq!(fixture.worker.confirm_run_commit(request).await.unwrap(), None);
            let persisted: (i64, i64, i64, i64) = query_as(
                "SELECT
                    (SELECT count(*) FROM journal WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq>$4),
                    (SELECT count(*) FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND last_seq>$4),
                    (SELECT count(*) FROM view_subagent_detail_source WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq>$4),
                    (SELECT count(*) FROM run_source_identity WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq>$4)",
            ).bind(request.product_id).bind(request.session_id).bind(request.agent_id)
                .bind(request.expected.journal_seq as i64).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(persisted, (0, 0, 0, 0), "group residue for {}", request.agent_id);
        }

        fixture.inspect.execute("DROP TRIGGER expire_detail ON view_subagent_detail_source").await.unwrap();
        for (i, request) in requests.into_iter().enumerate() {
            reset(&mut fixture.inspect).await;
            let committed = version(fixture.worker.commit_run(request).await.unwrap());
            let (_, report) = statements(&mut fixture.inspect).await;
            assert_eq!(commit_count(&report), 1, "independent retry {i}");
            assert_eq!(statement_calls(&report, DETAIL_INSERT), 1, "independent retry {i}");
            let receipt = fixture.worker.confirm_run_commit(request).await.unwrap().unwrap();
            assert_eq!(committed, receipt.version);
            assert_eq!(committed.journal_seq, receipt.first_seq.get() + 2);
            let counts: (i64, i64, i64) = query_as(
                "SELECT
                    (SELECT count(*) FROM journal WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq>$4),
                    (SELECT count(*) FROM view_subagent_detail_source WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq>$4),
                    (SELECT count(*) FROM run_source_identity WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq>$4 AND batch_digest IS NOT NULL)",
            ).bind(request.product_id).bind(request.session_id).bind(request.agent_id)
                .bind(request.expected.journal_seq as i64).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(counts, (3, 2, 1), "each retry publishes exactly one batch");
            let call = ["read-a", "read-b"][i];
            let StatusData::Item(item) = subjects[i].status(&fixture.worker, StatusQuery::Item {
                run: Some("child-run".into()), key: format!("tool:{call}"),
            }).await else { panic!("retried dispatch detail") };
            assert_eq!(item.fields["call_id"], call);
            assert_eq!(item.last_seq as u64, committed.journal_seq);
            assert!(matches!(fixture.worker.commit_run(request).await.unwrap(),
                RunCommitOutcome::AlreadyCommitted { receipt: replay } if replay == receipt));
        }
    }).await;
}

fn wait_rows(block_id: &str) -> Vec<RunCommitRow> {
    vec![
        row(RunRowKind::StepStarted, "step-wait", json!({})),
        row(RunRowKind::ModelCall, "model-wait", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "waiting",
                        "tool_calls": [{"id": "call-w", "name": "WaitMailbox", "arguments": {}}]},
        })),
        row(RunRowKind::ToolDispatched, "dispatch-w", json!({
            "call_id": "call-w", "arguments": {}, "allow_basis": {},
        })),
        row(RunRowKind::WaitStarted, &format!("block-start:{block_id}"), json!({
            "awaiting": "inbox",
            "deadline": 4_000_000_000.0,
            "block_id": block_id,
            "call_id": "call-w",
        })),
    ]
}

// @proves HK-14 C-02 L-04
#[tokio::test]
async fn a_terminal_with_unread_notices_retires_only_its_run_and_rolls_back_on_late_lease_loss() {
    isolated(|mut fixture| async move {
        let (child, _) = start_child(&fixture.worker, &mut fixture.inspect, &fixture.session, true).await;
        let rows = detail_terminal("terminal with notices");
        let request = child.request(&rows);
        let notice = anywhere_engine_store::store::HookNotice {
            run_id: request.run_id, source_key: "current-hook", title: "hook", body: "notice",
        };
        assert!(fixture.worker.write_hook_notice(request.session_id, request.agent_id, &notice, request.lease).await.unwrap());
        query("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind,
                   title, body, wake, config, request_id, source_principal, hook_run_id)
               SELECT product_id, session_id, agent_id, 'other-hook', kind, title, body, wake, config,
                      'other-hook', source_principal, 'another-run' FROM inbox WHERE source_key='current-hook'")
            .execute(&mut fixture.inspect).await.unwrap();
        fixture.inspect.execute(
            "CREATE FUNCTION expire_after_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
               BEGIN UPDATE lease SET expires_at=0 WHERE session_id=OLD.session_id
                 AND agent_id=OLD.agent_id AND product_id=OLD.product_id; RETURN OLD; END $$;
             CREATE TRIGGER expire_retirement AFTER DELETE ON inbox
               FOR EACH ROW EXECUTE FUNCTION expire_after_retirement()").await.unwrap();
        assert!(matches!(fixture.worker.commit_run(request).await, Err(StoreError::LeaseDenied)));
        assert!(fixture.worker.confirm_run_commit(request).await.unwrap().is_none());
        let count: i64 = query_scalar("SELECT count(*) FROM inbox WHERE hook_run_id IS NOT NULL")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(count, 2);
        fixture.inspect.execute("DROP TRIGGER expire_retirement ON inbox").await.unwrap();
        let committed = version(fixture.worker.commit_run(request).await.unwrap());
        let remaining: Vec<String> = query_scalar("SELECT hook_run_id FROM inbox WHERE hook_run_id IS NOT NULL")
            .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(remaining, ["another-run"]);
        let RunCommitOutcome::AlreadyCommitted { receipt } = fixture.worker.commit_run(request).await.unwrap()
            else { panic!("expected replay") };
        assert_eq!(receipt.version, committed);
    }).await;
}

// C-02 / L-04: releasing a credential must not require one transaction per
// session. Both the park and the text close own a replayable, distinct result.
// HK-14: only a terminal retires the current Run's unread hook notices.
#[tokio::test]
async fn grouped_releases_replay_only_their_own_batch_and_drop_both_leases() {
    for (park, both_have_notices) in [(true, true), (false, true), (false, false)] {
        isolated(move |mut fixture| async move {
            let SessionAdmission::Created(second) = fixture.worker.create_session_current(
                NewSession { product: PRODUCT, request_id: "peer", main_agent_id: AGENT, metadata: None },
                CreationBackground::default(),
            ).await.unwrap() else { panic!("second session") };
            let sessions = [fixture.session.as_str(), second.as_str()];
            let declared = declaration(json!({}));
            let mut opened = Vec::new();
            for session in sessions {
                fixture.worker.submit_pending_message(PreparedUserMessage {
                    agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
                    session_id: session, request_id: "start", body: "start", title: None, metadata: None,
                }).await.unwrap();
                let token = fixture.worker.acquire_lease(session, AGENT, "worker").await.unwrap().unwrap().token;
                let run = fixture.worker.open_run(session, AGENT, RUN, &token).await.unwrap().unwrap();
                opened.push((token, run.snapshot.version));
                for owner in [RUN, "other-run"] {
                    if !both_have_notices && session == sessions[0] && owner == RUN {
                        continue;
                    }
                    query("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind,
                              title, body, wake, config, request_id, source_principal, hook_run_id)
                           VALUES ($1, $2, $3, $4, 'system_notice', $5, $5, false, '{}', $4, '{}', $4)")
                        .bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(owner)
                        .bind(b"notice".as_slice()).execute(&mut fixture.inspect).await.unwrap();
                }
            }
            let rows = [0, 1].map(|i| {
                if park {
                    let mut rows = wait_rows("b-0123456789abcdef0123456789abcdef");
                    rows[3].content.insert("deadline".into(), json!(4_000_000_000.0 + f64::from(i)));
                    return rows;
                }
                let text = format!("complete-{i}");
                vec![
                    row(RunRowKind::StepStarted, "start-step", json!({})),
                    row(RunRowKind::ModelCall, "reply", json!({
                        "outcome":"completed", "attempts":1, "retries":[],
                        "message":{"role":"assistant", "content":text, "tool_calls":[]},
                    })),
                    row(RunRowKind::StepEnded, "end-step", json!({"outcome":"completed"})),
                    row(RunRowKind::RunEnded, "end-run", json!({
                        "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":text},
                    })),
                ]
            });
            let requests = [0, 1].map(|i| commit_of(
                sessions[i], AGENT, RUN, &opened[i].0, opened[i].1, &rows[i],
            ));
            let worker = &fixture.worker;
            let commit = |i: usize| {
                let request = requests[i];
                async move {
                    if park { worker.commit_run_releasing_lease(request).await }
                    else { worker.commit_run(request).await }
                }
            };
            reset(&mut fixture.inspect).await;
            let (a, b) = tokio::join!(biased; commit(0), commit(1));
            let (_, report) = statements(&mut fixture.inspect).await;
            for (i, result) in [a, b].into_iter().enumerate() {
                let RunCommitOutcome::Committed { version, lease_remaining_seconds: None, .. } = result.unwrap()
                    else { panic!("release must not return a live credential") };
                let RunCommitOutcome::AlreadyCommitted { receipt } = commit(i).await.unwrap()
                    else { panic!("replay must not write a second batch") };
                assert_eq!(receipt.version, version);
                let other = commit_of(sessions[i], AGENT, RUN, &opened[i].0, opened[i].1, &rows[1-i]);
                let conflict = if park { worker.commit_run_releasing_lease(other).await }
                    else { worker.commit_run(other).await };
                assert!(matches!(conflict, Err(StoreError::RequestConflict)));
                let owners: Vec<String> = query_scalar(
                    "SELECT hook_run_id FROM inbox WHERE product_id=$1 AND session_id=$2 AND agent_id=$3
                     AND hook_run_id IS NOT NULL ORDER BY arrival",
                ).bind(PRODUCT.product_id).bind(sessions[i]).bind(AGENT)
                    .fetch_all(&mut fixture.inspect).await.unwrap();
                assert_eq!(owners, if park { vec![RUN, "other-run"] } else { vec!["other-run"] });
            }
            let leases: i64 = query_scalar("SELECT count(*) FROM lease").fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(leases, 0);
            assert_eq!(commit_count(&report), 1, "park={park}: one shared transaction");
            assert_eq!(statement_calls(&report, "DELETE FROM inbox"), i64::from(!park),
                "an unread notice in the second session alone requires retirement");
            assert_eq!(statement_calls(&report, "DELETE FROM lease"), 1, "one grouped lease fence");
            assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1, "one grouped write, park={park}");
            if park {
                assert_eq!(statement_calls(&report, "INSERT INTO view_timeline"), 1,
                    "both wait requests must share one card write");
                for (i, session) in sessions.iter().enumerate() {
                    let (seq, last, deadline): (i64, i64, f64) = query_as(
                        "SELECT seq, last_seq, (payload::jsonb->'wait_request'->>'deadline')::float8
                         FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND agent_id=$3
                           AND entry_key='tool:call-w' AND run_id=$4",
                    ).bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(RUN)
                        .fetch_one(&mut fixture.inspect).await.unwrap();
                    assert_eq!(last, seq + 2);
                    assert_eq!(deadline, 4_000_000_000.0 + i as f64);
                }
            } else {
                for request in requests {
                    assert_terminal_card(&mut fixture.inspect, request, request.expected.journal_seq + 4, true).await;
                }
                assert_text_projection_budget(&report);
            }
        }).await;
    }
}

#[tokio::test]
async fn releasing_lease_is_a_declared_entry_on_the_same_batch_shape() {
    isolated(|mut fixture| async move {
        let session = fixture.session.clone();
        let declared = declaration(json!({}));
        fixture.worker.submit_pending_message(PreparedUserMessage {
            agent_id: "",
            config: declared.as_object().unwrap(),
            product: PRODUCT,
            session_id: &session,
            request_id: "wait-start",
            body: "wait",
            title: None,
            metadata: None,
        }).await.unwrap();
        let token = fixture.worker.acquire_lease(&session, AGENT, "worker").await.unwrap().unwrap().token;
        let opened = fixture.worker.open_run(&session, AGENT, "wait-run", &token).await.unwrap().unwrap();
        let rows = wait_rows("b-0123456789abcdef0123456789abcdef");
        let outcome = fixture.worker.commit_run_releasing_lease(commit_of(
            &session, AGENT, "wait-run", &token, opened.snapshot.version, &rows,
        )).await.unwrap();
        assert!(matches!(outcome, RunCommitOutcome::Committed { lease_remaining_seconds: None, .. }));
        let original = commit_of(&session, AGENT, "wait-run", &token, opened.snapshot.version, &rows);
        let released = fixture.worker.confirm_run_releasing_lease(original).await.unwrap().unwrap();
        assert!(matches!(fixture.worker.commit_run_releasing_lease(original).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt }) if receipt == released));
        assert!(matches!(fixture.worker.confirm_run_commit(original).await, Err(StoreError::RequestConflict)));
        assert!(matches!(fixture.worker.commit_run(original).await, Err(StoreError::RequestConflict)));
        let leases: i64 = query_scalar("SELECT count(*)::bigint FROM lease")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(leases, 0);
        let span: i64 = query_scalar(
            "SELECT (seq - commit_first_seq)::bigint FROM journal WHERE type = 'wait.started'",
        )
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(span, 3, "step, model, dispatch and wait share one commit");

        let SessionAdmission::Created(kept) = fixture.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "keep-create", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("second session") };
        fixture.worker.submit_pending_message(PreparedUserMessage {
            agent_id: "",
            config: declared.as_object().unwrap(),
            product: PRODUCT,
            session_id: &kept,
            request_id: "keep-start",
            body: "keep",
            title: None,
            metadata: None,
        }).await.unwrap();
        let kept_token = fixture.worker.acquire_lease(&kept, AGENT, "worker").await.unwrap().unwrap().token;
        let kept_open = fixture.worker.open_run(&kept, AGENT, "keep-run", &kept_token).await.unwrap().unwrap();
        let kept_rows = wait_rows("b-fedcba9876543210fedcba9876543210");
        let kept_outcome = fixture.worker.commit_run(commit_of(
            &kept, AGENT, "keep-run", &kept_token, kept_open.snapshot.version, &kept_rows,
        )).await.unwrap();
        assert!(matches!(kept_outcome, RunCommitOutcome::Committed { lease_remaining_seconds: Some(_), .. }));
    }).await;
}

const REVIEW_INSERT: &str = "INSERT INTO view_review_input";
const REVIEW_REQUEST: &str = "review-first";

struct FirstReviewInput {
    session: String,
    run: &'static str,
    body: String,
    source_key: String,
    timestamp: f64,
}

async fn pending_review_pair(fixture: &mut Fixture) -> [FirstReviewInput; 2] {
    use anywhere_engine_store::store::MessageAdmission;

    let SessionAdmission::Created(second) = fixture.worker.create_session_current(
        NewSession { product: PRODUCT, request_id: "review-second", main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh session") };
    let mut inputs = Vec::new();
    for (session, run) in [(fixture.session.clone(), "review-run-a"), (second, "review-run-b")] {
        // The first input uses the default readonly declaration. The second
        // also drives the independent review reader once its approval is pending.
        let config = if run == "review-run-b" {
            declaration(json!({"permission": {
                "attitude": "ai_review",
                "reviewer": {"model": {"id": "fixture", "name": "fixture-model"}, "timeout_s": 60},
            }}))
        } else {
            declaration(json!({}))
        };
        let body = format!("{run}: {}末尾\\路径\t\"完整原文\"", "雪\n".repeat(1500));
        let (_, scheduled) = fixture.worker.submit_pending_message(PreparedUserMessage {
            agent_id: "", config: config.as_object().unwrap(), product: PRODUCT,
            session_id: &session, request_id: REVIEW_REQUEST, body: &body, title: None, metadata: None,
        }).await.unwrap();
        let MessageAdmission::Delivered(receipt) = scheduled.admission else {
            panic!("fresh product input");
        };
        assert!(receipt.received_at.is_finite() && receipt.received_at > 0.0);
        let source_key = query_scalar(
            "SELECT source_key FROM inbox WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND arrival=$4",
        ).bind(PRODUCT.product_id).bind(&session).bind(AGENT).bind(receipt.arrival)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        inputs.push(FirstReviewInput { session, run, body, source_key, timestamp: receipt.received_at });
    }
    inputs.try_into().ok().unwrap()
}

async fn assert_first_review_row(
    inspect: &mut PgConnection, input: &FirstReviewInput, opened: &anywhere_engine_store::store::OpenedRun,
) {
    use anywhere_engine_store::store::OpenedRunKind;

    assert!(opened.is_main);
    assert_eq!(opened.kind, OpenedRunKind::Started);
    assert_eq!(opened.run_id, input.run);
    assert_eq!(opened.snapshot.context.len(), 1);
    let rows: Vec<(i64, String, String, Option<String>, Option<String>, Option<String>, bool)> = query_as(
        "SELECT r.seq, r.run_id, r.content, j.source_key, j.type, j.content,
                r.content_digest = left(encode(sha256(convert_to(r.content, 'UTF8')), 'hex'), 16)
         FROM view_review_input r LEFT JOIN journal j USING (product_id, session_id, agent_id, run_id, seq)
         WHERE r.product_id=$1 AND r.session_id=$2 AND r.agent_id=$3",
    ).bind(PRODUCT.product_id).bind(&input.session).bind(AGENT).fetch_all(inspect).await.unwrap();
    let [(seq, run, projected, source_key, kind, journal, valid_digest)] = rows.as_slice() else {
        panic!("expected one review row for {}, got {}", input.session, rows.len());
    };
    assert_eq!(*seq, opened.snapshot.version.journal_seq as i64);
    assert_eq!(run, input.run);
    assert_eq!(source_key.as_deref(), Some(input.source_key.as_str()));
    assert_eq!(kind.as_deref(), Some("input.received"));
    assert!(*valid_digest);

    let expected_message = json!({
        "role": "user", "origin": "user", "content": input.body, "timestamp": input.timestamp,
    });
    let journal: Value = serde_json::from_str(journal.as_deref().unwrap()).unwrap();
    assert_eq!(journal["kind"], "user_message");
    assert_eq!(journal["messages"].as_array().unwrap().len(), 1);
    for field in ["role", "origin", "content", "timestamp"] {
        assert_eq!(journal["messages"][0][field], expected_message[field]);
        assert_eq!(opened.snapshot.context[0][field], expected_message[field]);
    }
    assert_eq!(serde_json::from_str::<Value>(projected).unwrap(), json!({
        "kind": "user_message", "messages": [expected_message],
    }));
}

async fn first_review_approval(
    worker: &PostgresProvider, input: &FirstReviewInput, lease: &LeaseToken, opened: RunVersion,
) -> anywhere_engine_store::store::ai_review::AiReviewTarget {
    use anywhere_engine_store::store::{
        ApprovalReviewer, ApprovedAction, BlockStart, BlockingStore, ai_review::AiReviewTarget,
    };

    const CALL: &str = "review-call";
    let model = [
        row(RunRowKind::StepStarted, "review-step", json!({})),
        row(RunRowKind::ModelCall, "review-model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "tool_calls": [{"id": CALL, "name": "Read"}]},
        })),
    ];
    let version_before_block = version(worker.commit_run(
        commit_of(&input.session, AGENT, input.run, lease, opened, &model),
    ).await.unwrap());
    let start = BlockStart::Approval {
        action: ApprovedAction {
            name: "Read".into(), title: "Read File".into(),
            arguments: serde_json::Map::from_iter([("path".into(), json!("fixture"))]),
            resolved_paths: None, resolved_file: None, bash_execution: None,
            device_directories: None, mcp_execution: None,
        },
        reason: serde_json::Map::from_iter([
            ("verdict".into(), json!("ask")), ("reason".into(), json!("fixture rule")),
            ("in_sandbox".into(), json!(false)),
        ]),
        reviewer: ApprovalReviewer::Ai,
        deadline: worker.block_clock().await.unwrap() + 60.0,
    };
    let block_id = start.id(input.run, CALL);
    let rows = [start.row(&block_id, CALL).unwrap()];
    let request = commit_of(&input.session, AGENT, input.run, lease, version_before_block, &rows);
    let started = version(worker.commit_run(request).await.unwrap());
    let receipt = worker.confirm_run_commit(request).await.unwrap().unwrap();
    assert_eq!(receipt.version, started);
    assert!(matches!(worker.commit_run(request).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted { receipt: replay } if replay == receipt));
    AiReviewTarget {
        product_id: PRODUCT.product_id.into(), session_id: input.session.clone(),
        agent_id: AGENT.into(), run_id: input.run.into(), block_id, call_id: CALL.into(),
        started_seq: started.journal_seq,
    }
}

#[tokio::test]
async fn independent_main_first_starts_share_one_review_insert() {
    use anywhere_engine_store::store::{
        ClaimedRun, OpenedRunKind, RunClaimStore, ai_review::AiReviewStore,
        observe::{InputReceiptStatus, ObserveStore},
    };

    isolated(|mut fixture| async move {
        let inputs = pending_review_pair(&mut fixture).await;
        let claim = |i: usize| fixture.worker.claim_and_open_run_guarded(
            PRODUCT.product_id, &inputs[i].session, AGENT, inputs[i].run, "review-node",
            RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let (first, second) = tokio::join!(biased; claim(0), claim(1));
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(commit_count(&report), 1, "both first starts must share a transaction\n{report}");
        assert_eq!(statement_calls(&report, "FOR UPDATE OF i"), 1, "one grouped inbox lock\n{report}");
        assert_eq!(statement_calls(&report, REVIEW_INSERT), 1, "two review rows must share one INSERT\n{report}");
        assert_eq!(statement_calls(&report, "INSERT INTO view_input_result"), 1, "one grouped receipt INSERT\n{report}");

        reset(&mut fixture.inspect).await;
        for (i, (input, outcome)) in inputs.iter().zip([first, second]).enumerate() {
            let ClaimedRun::Opened { grant, run } = outcome.unwrap() else { panic!("fresh main run") };
            assert_first_review_row(&mut fixture.inspect, input, &run).await;
            assert_eq!(fixture.worker.session_input_status(PRODUCT, &input.session, REVIEW_REQUEST)
                .await.unwrap(), InputReceiptStatus::Read);
            let replay = fixture.worker.open_run(&input.session, AGENT, input.run, &grant.token)
                .await.unwrap().unwrap();
            assert_eq!(replay.kind, OpenedRunKind::Resumed);
            assert!(replay.start_transition.is_none());
            assert_eq!(replay.run_id, input.run);
            assert_eq!(replay.snapshot.version, run.snapshot.version);
            assert_eq!(replay.snapshot.context, run.snapshot.context);
            if i == 1 {
                let target = first_review_approval(&fixture.worker, input, &grant.token, run.snapshot.version).await;
                let review = fixture.worker.read_ai_review(&target).await.unwrap().unwrap();
                assert_eq!(review.user_messages, [input.body.as_str()]);
            }
            assert_first_review_row(&mut fixture.inspect, input, &run).await;
        }
        let count: i64 = query_scalar("SELECT count(*) FROM view_review_input")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(count, 2);
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(statement_calls(&report, REVIEW_INSERT), 0, "receipt, reopen and approval must not write review inputs\n{report}");
    }).await;
}

// @proves L-04 R-06 C-02
#[tokio::test]
async fn lease_loss_at_first_start_review_insert_rolls_back_the_group_before_retry() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore, observe::{InputReceiptStatus, ObserveStore}};

    isolated(|mut fixture| async move {
        let inputs = pending_review_pair(&mut fixture).await;
        let lost_input = &inputs[1];
        fixture.inspect.execute(
            "CREATE TABLE fixture_expiring_review (session_id text PRIMARY KEY);
             CREATE FUNCTION expire_review_lease() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                UPDATE lease SET expires_at=0 WHERE product_id=NEW.product_id
                  AND session_id=NEW.session_id AND agent_id=NEW.agent_id
                  AND EXISTS (SELECT 1 FROM fixture_expiring_review e WHERE e.session_id=NEW.session_id);
                RETURN NEW;
             END $$;
             CREATE TRIGGER expire_review AFTER INSERT ON view_review_input
                FOR EACH ROW EXECUTE FUNCTION expire_review_lease();",
        ).await.unwrap();
        query("INSERT INTO fixture_expiring_review VALUES ($1)").bind(&lost_input.session)
            .execute(&mut fixture.inspect).await.unwrap();

        let claim = |i: usize| fixture.worker.claim_run_with_boundary(
            PRODUCT.product_id, &inputs[i].session, AGENT, inputs[i].run, "review-node", true,
            RunWriteGuard::unrestricted(),
        );
        reset(&mut fixture.inspect).await;
        let (healthy, lost) = tokio::join!(biased; claim(0), claim(1));
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(statement_calls(&report, "FOR UPDATE OF i"), 3, "group rollback precedes both individual attempts\n{report}");
        assert_eq!(statement_calls(&report, "SELECT r.pos, a.context_archive_seq"), 1, "the grouped final lease check must run\n{report}");
        assert_eq!(statement_calls(&report, REVIEW_INSERT), 3, "one grouped INSERT and one per fallback\n{report}");
        assert_eq!(commit_count(&report), 1, "only the healthy fallback may commit\n{report}");
        assert_eq!(statement_calls(&report, "ROLLBACK"), 2, "the group and lost fallback must roll back\n{report}");
        assert!(matches!(lost, Err(StoreError::LeaseDenied)));
        let ClaimedRun::Opened { run, .. } = healthy.unwrap() else { panic!("healthy fallback opens") };
        assert_first_review_row(&mut fixture.inspect, &inputs[0], &run).await;

        let persisted: (i64, i64, i64, i64, i64, i64, i64) = query_as(
            "SELECT (SELECT count(*) FROM view_review_input WHERE product_id=$1 AND session_id=$2),
                    (SELECT count(*) FROM view_subagent_detail_source WHERE product_id=$1 AND session_id=$2),
                    (SELECT count(*) FROM journal WHERE product_id=$1 AND session_id=$2 AND (run_id=$3 OR source_key=$4)),
                    (SELECT count(*) FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND (run_id=$3 OR request_id=$5)),
                    (SELECT count(*) FROM view_input_result WHERE product_id=$1 AND session_id=$2),
                    (SELECT count(*) FROM lease WHERE product_id=$1 AND session_id=$2),
                    (SELECT count(*) FROM run_source_identity WHERE product_id=$1 AND session_id=$2 AND source_key=$4)",
        ).bind(PRODUCT.product_id).bind(&lost_input.session).bind(lost_input.run).bind(&lost_input.source_key).bind(REVIEW_REQUEST)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(persisted, (0, 0, 0, 0, 0, 0, 0));
        let pending: (String, f64) = query_as(
            "SELECT i.source_key, r.received_at FROM inbox i JOIN inbox_receipt r USING (arrival)
             WHERE i.product_id=$1 AND i.session_id=$2 AND i.agent_id=$3 AND i.request_id=$4",
        ).bind(PRODUCT.product_id).bind(&lost_input.session).bind(AGENT).bind(REVIEW_REQUEST)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(pending, (lost_input.source_key.clone(), lost_input.timestamp));
        assert_eq!(fixture.worker.session_input_status(PRODUCT, &lost_input.session, REVIEW_REQUEST)
            .await.unwrap(), InputReceiptStatus::Queued);

        fixture.inspect.execute("DROP TRIGGER expire_review ON view_review_input").await.unwrap();
        let ClaimedRun::Opened { run, .. } = claim(1).await.unwrap() else { panic!("original input retries") };
        assert_first_review_row(&mut fixture.inspect, lost_input, &run).await;
        assert_eq!(fixture.worker.session_input_status(PRODUCT, &lost_input.session, REVIEW_REQUEST)
            .await.unwrap(), InputReceiptStatus::Read);
    }).await;
}

struct ParentDispatch {
    session: String,
    token: LeaseToken,
    previous: RunVersion,
    rows: [RunCommitRow; 5],
    action: ToolDeliveryAction,
    principal: Option<&'static str>,
}

impl ParentDispatch {
    fn request(&self) -> RunCommit<'_> {
        commit_of(&self.session, AGENT, "main-run", &self.token, self.previous, &self.rows)
    }

    fn delivery(&self) -> ToolDelivery<'_> {
        ToolDelivery { dispatch_source_key: "dispatch", action: &self.action }
    }

    fn child(&self) -> String {
        anywhere_engine_store::store::child_agent_id_for(&self.session, "call-1").unwrap()
    }

    fn delivery_id(&self) -> String {
        anywhere_engine_store::store::delivery_id_for(
            &self.session, AGENT, self.previous.journal_seq + 3,
            anywhere_engine_store::store::DeliveryKind::CreateSubagent,
        )
    }

    fn data(&self) -> &ChildDispatch {
        let ToolDeliveryAction::CreateSubagent(data) = &self.action else { unreachable!() };
        data
    }

    fn content(&self) -> String {
        format!(
            r#"{{"kind":"create_subagent","data":{{"dispatch":{},"parent_call_id":"call-1"}}}}"#,
            serde_json::to_string(self.data()).unwrap()
        )
    }

    async fn commit(&self, worker: &PostgresProvider, guard: RunWriteGuard) -> Result<RunCommitOutcome, StoreError> {
        worker.commit_run_with_delivery(self.request(), self.delivery(), guard).await
    }
}

async fn parent_dispatches(fixture: &mut Fixture) -> [ParentDispatch; 2] {
    let SessionAdmission::Created(peer) = fixture.worker.create_session_current(
        NewSession { product: PRODUCT, request_id: "dispatch-peer", main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("second dispatch session") };
    let mut parents = Vec::new();
    for (session, name, principal) in [
        (fixture.session.clone(), "reader", None),
        (peer, "writer", Some(r#"{ "scope": "fixture" }"#)),
    ] {
        let declaration = declaration(json!({"subagents":[{"name":name,"label":name}]}));
        fixture.worker.submit_pending_message(PreparedUserMessage {
            agent_id: "", config: declaration.as_object().unwrap(), product: PRODUCT,
            session_id: &session, request_id: "dispatch-start", body: "start",
            title: None, metadata: None,
        }).await.unwrap();
        let token = fixture.worker.acquire_lease(&session, AGENT, "main-node").await.unwrap().unwrap().token;
        let run = fixture.worker.open_run(&session, AGENT, "main-run", &token).await.unwrap().unwrap();
        query("UPDATE view_agent SET source_principal=$1 WHERE product_id=$2 AND session_id=$3 AND agent_id=$4")
            .bind(principal).bind(PRODUCT.product_id).bind(&session).bind(AGENT)
            .execute(&mut fixture.inspect).await.unwrap();
        parents.push(ParentDispatch {
            session, token, principal, previous: run.snapshot.version,
            rows: child_dispatch_rows(),
            action: ToolDeliveryAction::CreateSubagent(ChildDispatch {
                definition_name: name.into(), title: Some(format!("{name}\n\0title")), task: name.into(),
                agent_name: None,
                config: json!({"model":{"id":name},"permission":{"preset":"readonly","name":name}})
                    .as_object().unwrap().clone(),
                permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
            }),
        });
    }
    parents.try_into().ok().unwrap()
}

// @proves C-02 C-03 SA-02 SA-03
#[tokio::test]
async fn single_child_dispatch_reuses_its_locked_source() {
    isolated_with_mask(false, |mut fixture| async move {
        let [_, parent] = parent_dispatches(&mut fixture).await;
        assert!(parent.principal.is_some(), "the source must have a principal");

        reset(&mut fixture.inspect).await;
        let committed = version(parent.commit(&fixture.worker, RunWriteGuard::unrestricted()).await.unwrap());
        let (total, report) = statements(&mut fixture.inspect).await;
        assert_eq!(commit_count(&report), 1, "{report}");

        let receipt = fixture.worker.confirm_run_with_delivery(parent.request(), parent.delivery())
            .await.unwrap().unwrap();
        assert_eq!(receipt.version, committed);
        assert!(matches!(parent.commit(&fixture.worker, RunWriteGuard::unrestricted()).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt: replay }) if replay == receipt));

        let child = parent.child();
        let journal: Vec<(String, String)> = query_as(
            "SELECT agent_id, type FROM journal
             WHERE product_id=$1 AND session_id=$2 AND seq>$3 ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&parent.session).bind(parent.previous.journal_seq as i64)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(journal, parent.rows.iter().map(|row| (AGENT.to_owned(), row.kind.name().to_owned())).collect::<Vec<_>>());

        let reservations: Vec<(String, String, String, String, String)> = query_as(
            "SELECT agent_id,parent_agent_id,parent_call_id,definition_name,creation_state FROM view_agent
             WHERE product_id=$1 AND session_id=$2 AND parent_agent_id IS NOT NULL",
        ).bind(PRODUCT.product_id).bind(&parent.session).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(reservations, vec![(child.clone(), AGENT.into(), "call-1".into(),
            parent.data().definition_name.clone(), "dispatched".into())]);

        let deliveries: Vec<(String, String, String, String, Option<String>)> = query_as(
            "SELECT delivery_id,source_agent,target_agent,content,source_principal FROM delivery_outbox
             WHERE product_id=$1 AND session_id=$2",
        ).bind(PRODUCT.product_id).bind(&parent.session).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(deliveries, vec![(parent.delivery_id(), AGENT.into(), child,
            parent.content(), parent.principal.map(str::to_owned))]);

        assert_eq!(statement_calls(&report, "SELECT parent_agent_id, source_principal"), 0,
            "a single dispatch must reuse the locked source ({total} SQL statements)\n{report}");
        // The unoptimized single dispatch executes 10 statements, including
        // BEGIN, COMMIT, and the one redundant source read.
        assert!(total <= 9, "a single dispatch used {total} SQL statements, budget 9\n{report}");
    }).await;
}

#[tokio::test]
async fn concurrent_child_dispatches_batch_reservations_and_outbox_before_apply() {
    // Keep the ordinary mask read disabled so ChildDispatch has to request
    // the full config and principal for its own locked source facts.
    isolated_with_mask(false, |mut fixture| async move {
        let parents = parent_dispatches(&mut fixture).await;
        reset(&mut fixture.inspect).await;
        let (first, second) = tokio::join!(biased;
            parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
            parents[1].commit(&fixture.worker, RunWriteGuard::unrestricted()),
        );
        let (_, report) = statements(&mut fixture.inspect).await;
        assert_eq!(commit_count(&report), 1, "{report}");
        for insert in ["INSERT INTO view_agent", "INSERT INTO delivery_outbox", "INSERT INTO view_timeline"] {
            assert_eq!(statement_calls(&report, insert), 1, "{insert}\n{report}");
        }
        assert_eq!(statement_calls(&report, "SELECT parent_agent_id, source_principal, config"), 0, "{report}");
        assert_eq!(statement_calls(&report, "FROM delivery_outbox"), 0, "{report}");
        for (parent, outcome) in parents.iter().zip([first, second]) {
            let committed = version(outcome.unwrap());
            assert_eq!(committed.revision, parent.previous.revision + 1);
            assert_eq!(committed.journal_seq, parent.previous.journal_seq + 5);
            let card: (i64, i64, i64) = query_as(
                "SELECT seq, last_seq, (payload::jsonb->>'result_seq')::bigint
                 FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND agent_id=$3
                   AND entry_key='tool:call-1' AND run_id=$4",
            ).bind(PRODUCT.product_id).bind(&parent.session).bind(AGENT).bind(parent.request().run_id)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            let end = committed.journal_seq as i64;
            assert_eq!(card, (end - 3, end - 1, end - 1));
            let reservation: (String, String, String, Vec<u8>, String, String, i64) = query_as(
                "SELECT parent_agent_id,parent_call_id,definition_name,task_title,creation_state,status,subagent_change_rev
                 FROM view_agent WHERE product_id=$1 AND session_id=$2 AND agent_id=$3",
            ).bind(PRODUCT.product_id).bind(&parent.session).bind(parent.child())
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(reservation, (AGENT.into(), "call-1".into(), parent.data().definition_name.clone(),
                parent.data().title.as_ref().unwrap().as_bytes().to_vec(), "dispatched".into(),
                "idle".into(), committed.revision as i64));
            let (content, principal): (String, Option<String>) = query_as(
                "SELECT content,source_principal FROM delivery_outbox
                 WHERE product_id=$1 AND delivery_id=$2 AND session_id=$3 AND source_agent=$4 AND target_agent=$5",
            ).bind(PRODUCT.product_id).bind(parent.delivery_id()).bind(&parent.session).bind(AGENT).bind(parent.child())
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(content, parent.content());
            assert_eq!(principal.as_deref(), parent.principal);
            let receipt = fixture.worker.confirm_run_with_delivery(parent.request(), parent.delivery())
                .await.unwrap().unwrap();
            assert_eq!(receipt.version, committed);
            assert!(matches!(parent.commit(&fixture.worker, RunWriteGuard::unrestricted()).await,
                Ok(RunCommitOutcome::AlreadyCommitted { receipt: replay }) if replay == receipt));
            let mut altered = parent.data().clone();
            altered.task.push('!');
            let altered = ToolDeliveryAction::CreateSubagent(altered);
            assert!(matches!(fixture.worker.confirm_run_with_delivery(parent.request(), ToolDelivery {
                dispatch_source_key: "dispatch", action: &altered,
            }).await, Err(StoreError::RequestConflict)));
            let created = || {
                query_scalar::<_, i64>(
                    "SELECT COALESCE(max(seq),0) FROM journal
                     WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND type='session.created'",
                ).bind(PRODUCT.product_id).bind(&parent.session).bind(parent.child())
            };
            assert_eq!(created().fetch_one(&mut fixture.inspect).await.unwrap(), 0);
            let claim = fixture.worker.claim_delivery(&parent.delivery_id()).await.unwrap().unwrap();
            assert!(matches!(fixture.worker.apply_delivery(&claim, "delivery-node").await.unwrap(),
                DeliveryEffect::Applied { agent_id, .. } if agent_id == parent.child()));
            assert_eq!(created().fetch_one(&mut fixture.inspect).await.unwrap(), committed.journal_seq as i64 + 1);
        }
    }).await;
}

#[tokio::test]
async fn grouped_child_dispatch_outbox_replay_and_reservation_conflicts() {
    for (existing_child, same_outbox) in [(false, true), (false, false), (true, true)] {
        isolated(move |mut fixture| async move {
            let parents = parent_dispatches(&mut fixture).await;
            let parent = &parents[1];
            let original: i64 = query_scalar(
                "INSERT INTO delivery_outbox (delivery_id,product_id,session_id,source_agent,target_agent,
                    kind,content,source_principal,recorded_at,next_attempt_at,attempts,claim_token,claim_until)
                 VALUES ($1,$2,$3,$4,$5,'create_subagent',$6,$7,10,20,2,'fixture-claim',30)
                 RETURNING recorded_seq",
            ).bind(parent.delivery_id()).bind(PRODUCT.product_id).bind(&parent.session)
                .bind(AGENT).bind(parent.child()).bind(parent.content())
                .bind(if same_outbox { parent.principal } else { None })
                .fetch_one(&mut fixture.inspect).await.unwrap();
            if existing_child {
                query("INSERT INTO view_agent (product_id,session_id,agent_id,parent_agent_id,parent_call_id,
                    definition_name,task_title,creation_state,status,folded_through,rev,agent_rev,inbox_rev,subagent_change_rev)
                    VALUES ($1,$2,$3,$4,'call-1',$5,$6,'dispatched','idle',0,0,0,0,$7)")
                    .bind(PRODUCT.product_id).bind(&parent.session).bind(parent.child()).bind(AGENT)
                    .bind(&parent.data().definition_name).bind(parent.data().title.as_ref().unwrap().as_bytes())
                    .bind(parent.previous.revision as i64 + 1).execute(&mut fixture.inspect).await.unwrap();
            }
            reset(&mut fixture.inspect).await;
            let (first, second) = tokio::join!(biased;
                parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
                parent.commit(&fixture.worker, RunWriteGuard::unrestricted()),
            );
            let (_, report) = statements(&mut fixture.inspect).await;
            version(first.unwrap());
            if same_outbox && !existing_child {
                version(second.unwrap());
                assert_eq!(statement_calls(&report, "ROLLBACK"), 0, "{report}");
                assert_eq!(statement_calls(&report, "FROM delivery_outbox"), 1, "{report}");
            } else {
                assert!(matches!(second, Err(StoreError::RequestConflict)), "{second:?}");
                assert_eq!(statement_calls(&report, "ROLLBACK"), 2, "{report}");
                assert!(fixture.worker.confirm_run_with_delivery(parent.request(), parent.delivery())
                    .await.unwrap().is_none());
            }
            assert_eq!(commit_count(&report), 1, "{report}");
            let persisted: (i64, f64, f64, i64, String, f64) = query_as(
                "SELECT recorded_seq,recorded_at,next_attempt_at,attempts,claim_token,claim_until
                 FROM delivery_outbox WHERE product_id=$1 AND delivery_id=$2",
            ).bind(PRODUCT.product_id).bind(parent.delivery_id()).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(persisted, (original, 10., 20., 2, "fixture-claim".into(), 30.));
        }).await;
    }
}

#[tokio::test]
async fn late_child_dispatch_lease_loss_rolls_back_before_healthy_retry() {
    isolated(|mut fixture| async move {
        let mut parents = parent_dispatches(&mut fixture).await;
        parents.sort_by(|a, b| a.session.cmp(&b.session));
        let bad = &parents[1];
        fixture.inspect.execute(
            "CREATE TABLE fixture_expiring_dispatch (session_id text PRIMARY KEY);
             CREATE FUNCTION expire_dispatch_lease() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 UPDATE lease SET expires_at=0 WHERE product_id=NEW.product_id
                   AND session_id=NEW.session_id AND agent_id=NEW.source_agent
                   AND EXISTS (SELECT 1 FROM fixture_expiring_dispatch e WHERE e.session_id=NEW.session_id);
                 RETURN NEW;
             END $$;
             CREATE TRIGGER expire_dispatch AFTER INSERT ON delivery_outbox
                FOR EACH ROW EXECUTE FUNCTION expire_dispatch_lease();"
        ).await.unwrap();
        query("INSERT INTO fixture_expiring_dispatch VALUES ($1)").bind(&bad.session)
            .execute(&mut fixture.inspect).await.unwrap();
        reset(&mut fixture.inspect).await;
        let (good, rejected) = tokio::join!(biased;
            parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
            bad.commit(&fixture.worker, RunWriteGuard::unrestricted()),
        );
        let (_, report) = statements(&mut fixture.inspect).await;
        version(good.unwrap());
        assert!(matches!(rejected, Err(StoreError::LeaseDenied)), "{rejected:?}");
        assert_eq!(commit_count(&report), 1, "{report}");
        assert_eq!(statement_calls(&report, "ROLLBACK"), 2, "{report}");
        assert_eq!(statement_calls(&report, "sealed AS"), 1, "{report}");
        assert_eq!(statement_calls(&report, "INSERT INTO delivery_outbox"), 3, "{report}");
        assert!(fixture.worker.confirm_run_with_delivery(bad.request(), bad.delivery()).await.unwrap().is_none());
        let counts: (i64, i64, i64, i64, i64) = query_as(
            "SELECT
                (SELECT count(*) FROM journal WHERE product_id=$1 AND session_id=$2 AND seq>$3),
                (SELECT count(*) FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND last_seq>$3),
                (SELECT count(*) FROM view_agent WHERE product_id=$1 AND session_id=$2 AND parent_agent_id IS NOT NULL),
                (SELECT count(*) FROM delivery_outbox WHERE product_id=$1 AND session_id=$2),
                (SELECT count(*) FROM run_source_identity WHERE product_id=$1 AND session_id=$2 AND seq>$3)",
        ).bind(PRODUCT.product_id).bind(&bad.session).bind(bad.previous.journal_seq as i64)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(counts, (0, 0, 0, 0, 0));
    }).await;
}

#[tokio::test]
async fn grouped_child_dispatch_rejects_invalid_locked_source_facts() {
    let known_config = r#"{"subagents":{"fixture":{"name":"writer"}}}"#;
    for (label, principal, config, expected) in [
        ("malformed principal", Some("{"), Some(known_config), StoreError::InconsistentState),
        ("non-object principal", Some("[]"), Some(known_config), StoreError::InconsistentState),
        ("missing full config", None, None, StoreError::InconsistentState),
        ("malformed full config", None, Some("{"), StoreError::InconsistentState),
        ("renamed definition", None, Some(r#"{"subagents":{"writer":{"name":"renamed"}}}"#), StoreError::RequestConflict),
    ] {
        isolated_with_mask(false, move |mut fixture| async move {
            let parents = parent_dispatches(&mut fixture).await;
            let bad = &parents[1];
            // Change only the persisted facts after launch. The producer's
            // declaration and expected version still describe the original run.
            query("UPDATE view_agent SET source_principal=$1, config=$2, context_used=NULL
                   WHERE product_id=$3 AND session_id=$4 AND agent_id=$5")
                .bind(principal).bind(config).bind(PRODUCT.product_id).bind(&bad.session).bind(AGENT)
                .execute(&mut fixture.inspect).await.unwrap();
            reset(&mut fixture.inspect).await;
            let (good, rejected) = tokio::join!(biased;
                parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
                bad.commit(&fixture.worker, RunWriteGuard::unrestricted()),
            );
            let (_, report) = statements(&mut fixture.inspect).await;
            version(good.unwrap());
            let error = rejected.expect_err(label);
            assert_eq!(std::mem::discriminant(&error), std::mem::discriminant(&expected),
                "{label}: got {error:?}, expected {expected:?}");
            assert_eq!(commit_count(&report), 1, "{label}\n{report}");
            assert_eq!(statement_calls(&report, "ROLLBACK"), 2, "{label}\n{report}");
            assert_eq!(statement_calls(&report, "INSERT INTO journal"), 3, "{label}\n{report}");
            assert_eq!(statement_calls(&report, "INSERT INTO view_agent"), 1, "{label}\n{report}");
            assert_eq!(statement_calls(&report, "INSERT INTO delivery_outbox"), 1, "{label}\n{report}");
            assert_eq!(statement_calls(&report, "sealed AS"), 0, "{label}\n{report}");
            assert!(fixture.worker.confirm_run_with_delivery(bad.request(), bad.delivery()).await.unwrap().is_none());
        }).await;
    }
}

#[tokio::test]
async fn grouped_child_dispatch_reads_concurrent_outbox_winner_after_insert_wait() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    for same_content in [true, false] {
        isolated_with_mask(false, move |mut fixture| async move {
            let parents = parent_dispatches(&mut fixture).await;
            let target = &parents[1];
            let mut winner_content = target.content();
            if !same_content {
                let mut changed: Value = serde_json::from_str(&winner_content).unwrap();
                changed["data"]["dispatch"]["task"] = json!("different task");
                winner_content = changed.to_string();
            }
            let mut holder = fixture.inspect.begin().await.unwrap();
            let winner_seq: i64 = query_scalar(
                "INSERT INTO delivery_outbox (product_id,delivery_id,session_id,source_agent,target_agent,
                    kind,content,source_principal,recorded_at,next_attempt_at,attempts,claim_token,claim_until)
                 VALUES ($1,$2,$3,$4,$5,'create_subagent',$6,$7,10,20,2,'winner',30)
                 RETURNING recorded_seq",
            )
            .bind(PRODUCT.product_id).bind(target.delivery_id()).bind(&target.session)
            .bind(AGENT).bind(target.child()).bind(&winner_content).bind(target.principal)
            .fetch_one(&mut *holder).await.unwrap();
            // Exclude the holder's INSERT from the round-trip counts. Its
            // subsequent COMMIT is included and accounted for below.
            reset(&mut holder).await;

            let checks = [0, 1].map(|_| Arc::new(AtomicUsize::new(0)));
            let guard = |i: usize| {
                let checks = checks[i].clone();
                RunWriteGuard::new(move || {
                    checks.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
            };
            let release_winner = async {
                tokio::time::timeout(Duration::from_secs(2), async {
                    let mut poll = tokio::time::interval(Duration::from_millis(50));
                    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    loop {
                        poll.tick().await;
                        query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                            .execute(&mut *holder).await.unwrap();
                        let blocked: bool = query_scalar(
                            "SELECT EXISTS (
                                 SELECT 1 FROM pg_catalog.pg_stat_activity a
                                 WHERE a.datname=current_database() AND a.pid<>pg_backend_pid()
                                   AND a.state='active' AND a.wait_event_type='Lock'
                                   AND strpos(a.query,$1)>0
                                   AND pg_backend_pid()=ANY(pg_catalog.pg_blocking_pids(a.pid))
                             )",
                        ).bind("INSERT INTO delivery_outbox")
                          .fetch_one(&mut *holder).await.unwrap();
                        if blocked {
                            break;
                        }
                    }
                }).await.expect("the engine outbox INSERT must wait on the winner before it commits");
                assert_eq!(checks.each_ref().map(|count| count.load(Ordering::SeqCst)), [1, 1],
                    "both producers must have authorized the same blocked group");
                holder.commit().await.unwrap();
            };
            let (first, second, ()) = tokio::join!(biased;
                parents[0].commit(&fixture.worker, guard(0)),
                target.commit(&fixture.worker, guard(1)),
                release_winner,
            );

            let (_, report) = statements(&mut fixture.inspect).await;
            version(first.unwrap());
            assert_eq!(commit_count(&report), 2, "holder and one engine COMMIT\n{report}");
            if same_content {
                version(second.unwrap());
                assert_eq!(statement_calls(&report, "INSERT INTO journal"), 1, "{report}");
                assert_eq!(statement_calls(&report, "INSERT INTO delivery_outbox"), 1, "{report}");
                assert_eq!(statement_calls(&report, "FROM delivery_outbox"), 1, "{report}");
                assert_eq!(statement_calls(&report, "sealed AS"), 1, "{report}");
                assert_eq!(statement_calls(&report, "ROLLBACK"), 0, "{report}");
            } else {
                assert!(matches!(second, Err(StoreError::RequestConflict)), "{second:?}");
                assert_eq!(statement_calls(&report, "INSERT INTO journal"), 3, "{report}");
                assert_eq!(statement_calls(&report, "INSERT INTO delivery_outbox"), 3, "{report}");
                assert_eq!(statement_calls(&report, "FROM delivery_outbox"), 2, "{report}");
                assert_eq!(statement_calls(&report, "ROLLBACK"), 2, "{report}");
                assert!(fixture.worker.confirm_run_with_delivery(target.request(), target.delivery())
                    .await.unwrap().is_none());
            }
            let persisted: (i64, String, Option<String>, f64, f64, i64, String, f64) = query_as(
                "SELECT recorded_seq,content,source_principal,recorded_at,next_attempt_at,attempts,claim_token,claim_until
                 FROM delivery_outbox WHERE product_id=$1 AND delivery_id=$2",
            ).bind(PRODUCT.product_id).bind(target.delivery_id())
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(persisted, (
                winner_seq, winner_content, target.principal.map(str::to_owned), 10., 20., 2, "winner".into(), 30.,
            ));
        }).await;
    }
}

#[tokio::test]
async fn child_dispatch_action_config_size_selects_group_without_changing_delivery() {
    use anywhere_engine_store::store::{DeliveryKind, delivery_id_for};

    // Both sizes leave room for journal and envelope overhead on their
    // respective sides of the 24 KiB per-member checkpoint limit.
    for (prompt_bytes, commits, group_seals) in [(20 * 1024, 1, 1), (28 * 1024, 2, 0)] {
        isolated_with_mask(false, move |mut fixture| async move {
            let mut parents = parent_dispatches(&mut fixture).await;
            for parent in &mut parents {
                let ToolDeliveryAction::CreateSubagent(data) = &mut parent.action else {
                    unreachable!("fixture action is a create");
                };
                data.config.insert("system_prompt".into(), json!("x".repeat(prompt_bytes)));
            }
            reset(&mut fixture.inspect).await;
            let (first, second) = tokio::join!(biased;
                parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
                parents[1].commit(&fixture.worker, RunWriteGuard::unrestricted()),
            );
            let (_, report) = statements(&mut fixture.inspect).await;
            assert_eq!(commit_count(&report), commits, "{prompt_bytes} bytes\n{report}");
            assert_eq!(statement_calls(&report, "sealed AS"), group_seals, "{report}");
            assert_eq!(statement_calls(&report, "INSERT INTO delivery_outbox"), commits, "{report}");
            assert_eq!(statement_calls(&report, "ROLLBACK"), 0, "{report}");
            for (parent, outcome) in parents.iter().zip([first, second]) {
                let committed = version(outcome.unwrap());
                let dispatch_seq: i64 = query_scalar(
                    "SELECT seq FROM journal WHERE product_id=$1 AND session_id=$2 AND agent_id=$3
                       AND type='tool.dispatched' AND source_key='dispatch'",
                ).bind(PRODUCT.product_id).bind(&parent.session).bind(AGENT)
                    .fetch_one(&mut fixture.inspect).await.unwrap();
                assert_eq!(dispatch_seq as u64, committed.journal_seq - 2);
                let expected_id = delivery_id_for(&parent.session, AGENT, dispatch_seq as u64, DeliveryKind::CreateSubagent);
                let deliveries: Vec<(String, String, String)> = query_as(
                    "SELECT delivery_id,target_agent,content FROM delivery_outbox
                     WHERE product_id=$1 AND session_id=$2",
                ).bind(PRODUCT.product_id).bind(&parent.session)
                    .fetch_all(&mut fixture.inspect).await.unwrap();
                assert_eq!(deliveries, vec![(expected_id.clone(), parent.child(), parent.content())]);

                let claim = fixture.worker.claim_delivery(&expected_id).await.unwrap().unwrap();
                assert!(matches!(fixture.worker.apply_delivery(&claim, "delivery-node").await.unwrap(),
                    DeliveryEffect::Applied { agent_id, .. } if agent_id == parent.child()));
                let content: String = query_scalar(
                    "SELECT config FROM inbox WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND source_key=$4",
                ).bind(PRODUCT.product_id).bind(&parent.session).bind(parent.child()).bind(format!("{expected_id}-inbox"))
                    .fetch_one(&mut fixture.inspect).await.unwrap();
                let config: Value = serde_json::from_str(&content).unwrap();
                assert_eq!(config["model"]["id"], parent.data().definition_name);
                assert_eq!(config["permission"]["preset"], "readonly");
                assert_eq!(config["permission"]["name"], parent.data().definition_name);
                assert_eq!(config, Value::Object(parent.data().config.clone()));
            }
        }).await;
    }
}
// W10. A commit group's statements are counted by member. Every future here
// is first polled in one task, so the first caller leads and the rest queue
// behind it before its collection window closes (no sleep, no task race).
async fn settle_all<F: std::future::Future>(futures: Vec<F>) -> Vec<F::Output> {
    use std::{future::poll_fn, task::Poll};
    let mut slots: Vec<Option<std::pin::Pin<Box<F>>>> =
        futures.into_iter().map(|f| Some(Box::pin(f))).collect();
    let count = slots.len();
    let mut done: Vec<Option<F::Output>> = (0..count).map(|_| None).collect();
    poll_fn(move |cx| {
        for (slot, out) in slots.iter_mut().zip(&mut done) {
            if let Some(f) = slot.as_mut()
                && let Poll::Ready(v) = f.as_mut().poll(cx)
            {
                *out = Some(v);
                *slot = None;
            }
        }
        if done.iter().all(Option::is_some) {
            Poll::Ready(
                std::mem::take(&mut done)
                    .into_iter()
                    .map(Option::unwrap)
                    .collect(),
            )
        } else {
            Poll::Pending
        }
    })
    .await
}

/// The per-member configuration read of the context meter (`fold_run_usage`).
const METER_CONFIG_READ: &str =
    "SELECT config FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3";
/// The one configuration read a commit group makes for all its members,
/// named by its select list: no other statement selects that pair.
const GROUP_CONFIG_READ: &str = "SELECT wanted.pos, a.config FROM wanted";
const PRIOR_CARD_READ: &str = "SELECT k.pos, t.seq, t.idx, t.run_id, t.last_seq, t.kind, t.payload";
const CARD_WRITE: &str = "WITH patch AS (";
/// One model sample of 42 + 7 tokens, then its tool result and one reminder.
const METER_AFTER_DISPATCH: u64 = 49;
const METER_AFTER_CLOSE: u64 = 54;
const METER_AFTER_BOUNDARY: u64 = 65;

struct GroupedSessions {
    sessions: Vec<String>,
    opened: Vec<(anywhere_engine_store::store::LeaseToken, RunVersion)>,
}

/// `members` sessions of one product, each with a declared configuration and
/// an open Run, as the engine's workflow load leaves them before a checkpoint.
async fn grouped_sessions(fixture: &mut Fixture, members: usize) -> GroupedSessions {
    let mut sessions = vec![fixture.session.clone()];
    for i in 1..members {
        let SessionAdmission::Created(session) = fixture
            .worker
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: &format!("group-create-{i}"),
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("group session {i}")
        };
        sessions.push(session);
    }
    let declared = declaration(json!({"model_output_redaction": ["fixture-hidden"]}));
    let mut opened = Vec::new();
    for session in &sessions {
        fixture
            .worker
            .submit_pending_message(PreparedUserMessage {
                agent_id: "",
                config: declared.as_object().unwrap(),
                product: PRODUCT,
                session_id: session,
                request_id: "start",
                body: "start",
                title: None,
                metadata: None,
            })
            .await
            .unwrap();
        let token = fixture
            .worker
            .acquire_lease(session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let run = fixture
            .worker
            .open_run(session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        opened.push((token, run.snapshot.version));
    }
    GroupedSessions { sessions, opened }
}

/// A step-boundary reminder of the step the agent is in (R-11 names the row
/// by that step), carrying one context message after a model sample.
fn boundary(step: u64, ordinal: usize) -> Vec<RunCommitRow> {
    vec![row(
        RunRowKind::BoundaryNotice,
        &environment_source_key(RUN, step),
        json!({
            "kind":"system_notice", "source":"environment", "title":"Environment Notice",
            "messages":[{"role":"system-reminder", "kind":"workspace_init",
                "title":"Current Workspace", "content":format!("workspace-{ordinal}")}],
            "tool_state_update":{"environment":{"version":1,"workspaces":{},"ordinal":ordinal}}
        }),
    )]
}

fn dispatch(call: &str) -> Vec<RunCommitRow> {
    vec![
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "usage": {"prompt_tokens": 42, "completion_tokens": 7},
                "message": {"role": "assistant", "content": "opening fixture-hidden",
                            "tool_calls": [{"id": call, "name": "Read", "arguments": {}}]},
            }),
        ),
        row(
            RunRowKind::ToolDispatched,
            "dispatch",
            json!({"call_id": call, "arguments": {}, "allow_basis": {}}),
        ),
    ]
}

fn close(call: &str) -> Vec<RunCommitRow> {
    vec![
        row(
            RunRowKind::ToolEnded,
            "result",
            json!({
                "call_id": call, "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": call, "content": "fixture-hidden ok"},
            }),
        ),
        row(RunRowKind::StepEnded, "end", json!({"outcome": "completed"})),
    ]
}

/// One stored card: key, first coordinate, last sequence, revision, Run, step,
/// kind, payload, and whether it is completed.
#[derive(Debug, PartialEq)]
struct StoredCard {
    entry_key: String,
    seq: i64,
    idx: i64,
    last_seq: i64,
    rev: i64,
    run_id: Option<String>,
    step: Option<i64>,
    kind: Option<String>,
    payload: String,
    completed: bool,
}

async fn cards(inspect: &mut PgConnection, session: &str) -> Vec<StoredCard> {
    query_as::<_, (String, i64, i64, i64, i64, Option<String>, Option<i64>, Option<String>, String, bool)>(
        "SELECT entry_key, seq, idx, last_seq, rev, run_id, step, kind, payload, completed
         FROM view_timeline WHERE product_id=$1 AND session_id=$2 AND agent_id=$3
         ORDER BY seq, idx",
    )
    .bind(PRODUCT.product_id)
    .bind(session)
    .bind(AGENT)
    .fetch_all(&mut *inspect)
    .await
    .unwrap()
    .into_iter()
    .map(
        |(entry_key, seq, idx, last_seq, rev, run_id, step, kind, payload, completed)| StoredCard {
            entry_key, seq, idx, last_seq, rev, run_id, step, kind, payload, completed,
        },
    )
    .collect()
}

/// Every session of the group together. The caller holds every session fence,
/// so no later statement can change these rows.
async fn group_cards(fixture: &mut Fixture, sessions: &[String]) -> Vec<Vec<StoredCard>> {
    let mut all = Vec::new();
    for session in sessions {
        all.push(cards(&mut fixture.inspect, session).await);
    }
    all
}

async fn settle_group(
    fixture: &mut Fixture,
    sessions: &[&str],
    opened: &mut [(anywhere_engine_store::store::LeaseToken, RunVersion)],
    rows: &[Vec<RunCommitRow>],
) -> (Vec<Result<RunCommitOutcome, StoreError>>, i64, String) {
    let requests: Vec<_> = (0..sessions.len())
        .map(|i| {
            commit_of(
                sessions[i],
                AGENT,
                RUN,
                &opened[i].0,
                opened[i].1,
                &rows[i],
            )
        })
        .collect();
    reset(&mut fixture.inspect).await;
    let futures: Vec<_> = requests
        .iter()
        .map(|request| fixture.worker.commit_run(*request))
        .collect();
    let outcomes = settle_all(futures).await;
    let (total, report) = statements(&mut fixture.inspect).await;
    (outcomes, total, report)
}

fn committed(outcome: Result<RunCommitOutcome, StoreError>) -> (RunVersion, RunVersion) {
    let RunCommitOutcome::Committed { previous, version, .. } = outcome.unwrap() else {
        panic!("a group member must commit")
    };
    (previous, version)
}

#[tokio::test]
async fn grouped_text_terminals_publish_their_own_committed_intervals() {
    isolated_with_mask(true, |mut fixture| async move {
        let group = grouped_sessions(&mut fixture, 4).await;
        let sessions: Vec<_> = group.sessions.iter().map(String::as_str).collect();
        let mut opened = group.opened;
        let rows: Vec<_> = (0..4).map(|i| {
            let mut rows = detail_terminal(&format!("result-{i} fixture-hidden")).to_vec();
            rows[1].content.insert("usage".into(), json!({"prompt_tokens": 42, "completion_tokens": 7}));
            rows
        }).collect();
        let (outcomes, _, report) = settle_group(&mut fixture, &sessions, &mut opened, &rows).await;
        assert_one_group(&report);
        assert_text_projection_budget(&report);
        for (session, outcome) in sessions.into_iter().zip(&outcomes) {
            assert_direct_group_member(&fixture, session, outcome).await;
        }
    }).await;
}

async fn assert_direct_group_member(
    fixture: &Fixture, session: &str, outcome: &Result<RunCommitOutcome, StoreError>,
) {
    use anywhere_engine_store::store::observe::{ObserveTarget, docs::CommittedDocsStore};
    let Ok(RunCommitOutcome::Committed { previous, version, delta, .. }) = outcome else {
        panic!("expected fresh grouped commit");
    };
    let direct = delta.observation.as_ref().expect("group member uses its own committed projection");
    let read = fixture.worker.committed_docs(PRODUCT.product_id, ObserveTarget {
        session_id: session, agent_id: AGENT,
    }, previous.revision as i64, version.revision as i64).await.unwrap();
    assert!(direct.encode().unwrap() == read.encode().unwrap(),
        "group member differs from its authorized reader");
}

fn assert_one_group(report: &str) {
    assert_eq!(commit_count(report), 1, "the whole group shares one COMMIT\n{report}");
    assert_eq!(statement_calls(report, "INSERT INTO journal"), 1, "one journal statement\n{report}");
    assert_eq!(statement_calls(report, "sealed AS"), 1, "one lease tail check\n{report}");
    assert_eq!(statement_calls(report, "ROLLBACK"), 0, "{report}");
}

/// W10 assertion A. The context meter's configuration is read for the whole
/// group in at most one statement, never once per member.
fn assert_meter_config(report: &str) -> i64 {
    let per_member = statement_calls(report, METER_CONFIG_READ);
    let grouped = statement_calls(report, GROUP_CONFIG_READ);
    assert_eq!(per_member, 0, "no per-member configuration read\n{report}");
    assert!(grouped <= 1, "at most one configuration read for the group, got {grouped}\n{report}");
    grouped
}

/// W10 assertions B and C. `prior_reads` is how many stored cards the lane
/// reads for the whole group (0 for an insert-only lane) and `writes` how many
/// card statements it sends (0 when no member produces a card).
fn assert_projection(report: &str, prior_reads: i64, writes: i64) {
    assert_eq!(statement_calls(report, PRIOR_CARD_READ), prior_reads, "prior-card reads\n{report}");
    assert_eq!(statement_calls(report, CARD_WRITE), writes, "card statements\n{report}");
    assert!(writes <= 1, "one card statement for the whole group\n{report}");
    // One statement carries whichever of the two operations the lane needs.
    assert_eq!(
        statement_calls(report, "INSERT INTO view_timeline") + statement_calls(report, "UPDATE view_timeline"),
        writes,
        "{report}"
    );
}

// @proves C-02 C-03 L-04 CF-30 MB-05 V-20
#[tokio::test]
async fn ordinary_dispatch_returns_the_updated_agent_and_fences_after_all_card_inserts() {
    use anywhere_engine_store::store::observe::{ObserveTarget, docs::CommittedDocsStore};
    isolated(|mut fixture| async move {
        let group = grouped_sessions(&mut fixture, 1).await;
        let session = &group.sessions[0];
        let (token, version) = &group.opened[0];
        let rows = dispatch("fixture-call");
        let request = commit_of(session, AGENT, RUN, token, *version, &rows);
        let before = cards(&mut fixture.inspect, session).await;
        fixture.inspect.execute(
            "CREATE FUNCTION expire_on_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 UPDATE lease SET expires_at=0 WHERE product_id=NEW.product_id
                  AND session_id=NEW.session_id AND agent_id=NEW.agent_id;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER expire_card AFTER INSERT ON view_timeline FOR EACH ROW
               WHEN (NEW.kind='tool.dispatched') EXECUTE FUNCTION expire_on_dispatch();"
        ).await.unwrap();
        assert!(matches!(fixture.worker.commit_run(request).await, Err(StoreError::LeaseDenied)));
        assert!(fixture.worker.confirm_run_commit(request).await.unwrap().is_none());
        assert_eq!(cards(&mut fixture.inspect, session).await, before);
        assert_eq!(fixture.worker.read_run_snapshot(session, AGENT, RUN, token).await.unwrap().version, *version);
        fixture.inspect.execute("DROP TRIGGER expire_card ON view_timeline").await.unwrap();
        reset(&mut fixture.inspect).await;
        let RunCommitOutcome::Committed { previous, version: current, delta, .. } =
            fixture.worker.commit_run(request).await.unwrap() else { panic!("fresh retry") };
        let (total, report) = statements(&mut fixture.inspect).await;
        assert_eq!(previous, *version);
        assert!(delta.active_tool.is_some());
        let direct = delta.observation.expect("direct tool projection");
        let read = fixture.worker.committed_docs(PRODUCT.product_id, ObserveTarget {
            session_id: session, agent_id: AGENT,
        }, previous.revision as i64, current.revision as i64).await.unwrap();
        assert!(direct.encode().unwrap() == read.encode().unwrap(), "dispatch differs from the reader");
        let after = cards(&mut fixture.inspect, session).await;
        assert_eq!(after.len(), before.len() + 2);
        assert!(after[before.len()].payload.contains("[redacted]"));
        let model_time: f64 = query_scalar(
            "SELECT occurred_at FROM journal WHERE session_id=$1 AND seq=$2 AND product_id=$3"
        ).bind(session).bind(after[before.len()].seq).bind(PRODUCT.product_id)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(model_time, delta.occurred_at);
        for card in &after[before.len()..] {
            let payload: Value = serde_json::from_str(&card.payload).unwrap();
            assert_eq!(payload["occurred_at"], json!(model_time));
        }
        assert!(matches!(fixture.worker.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == current));
        assert_eq!(cards(&mut fixture.inspect, session).await, after);
        assert_eq!(commit_count(&report), 1);
        assert_eq!(total, 6, "no independent timeline statement or second agent lookup");
    }).await;
}

// @proves V-13 V-20 SV-01
#[tokio::test]
async fn a_close_without_a_cached_card_preserves_the_proposals_public_coordinate() {
    use anywhere_engine_store::store::observe::{ObserveTarget, docs::CommittedDocsStore};
    isolated(|mut fixture| async move {
        let group = grouped_sessions(&mut fixture, 1).await;
        let session = &group.sessions[0];
        let (lease, initial) = &group.opened[0];
        let start = dispatch("shared-call");
        let previous = version(fixture.worker.commit_run(
            commit_of(session, AGENT, RUN, lease, *initial, &start),
        ).await.unwrap());
        let end = close("shared-call");
        let RunCommitOutcome::Committed { version, delta, .. } = fixture.worker.commit_run(
            commit_of(session, AGENT, RUN, lease, previous, &end),
        ).await.unwrap() else { panic!("fresh close") };
        let direct = delta.observation.unwrap().encode().unwrap();
        let read = fixture.worker.committed_docs(PRODUCT.product_id, ObserveTarget {
            session_id: session, agent_id: AGENT,
        }, previous.revision as i64, version.revision as i64).await.unwrap();
        let doc: Value = serde_json::from_slice(&direct).unwrap();
        let card = &doc["docs"]["timeline"][0];
        assert_eq!((card["seq"].as_i64(), card["idx"].as_i64()), (Some(5), Some(1)));
        assert!(direct == read.encode().unwrap(), "direct close differs from the reader");
    }).await;
}

// @proves R-06 MB-05 V-20 L-04
#[tokio::test]
async fn one_claim_closes_its_confirmed_tool_without_reading_the_card_again() {
    use anywhere_engine_store::store::observe::{ObserveTarget, docs::CommittedDocsStore};
    isolated(|mut fixture| async move {
        let group = grouped_sessions(&mut fixture, 1).await;
        let session = &group.sessions[0];
        let (lease, initial) = &group.opened[0];
        let rows = dispatch("shared-call");
        let start = commit_of(session, AGENT, RUN, lease, *initial, &rows);
        let RunCommitOutcome::Committed { version, delta, .. } = fixture.worker.commit_run(start).await.unwrap()
            else { panic!("dispatch must be fresh") };
        let guard = RunWriteGuard::unrestricted().with_active_tool(delta.active_tool);
        let rows = close("shared-call");
        let finish = commit_of(session, AGENT, RUN, lease, version, &rows);
        let before = cards(&mut fixture.inspect, session).await;
        fixture.inspect.execute(
            "CREATE FUNCTION expire_on_close() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 UPDATE lease SET expires_at=0 WHERE product_id=NEW.product_id
                  AND session_id=NEW.session_id AND agent_id=NEW.agent_id;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER expire_result AFTER UPDATE ON view_timeline FOR EACH ROW
               WHEN (NEW.kind='tool.ended') EXECUTE FUNCTION expire_on_close();"
        ).await.unwrap();
        assert!(matches!(fixture.worker.commit_run_guarded(finish, guard.clone()).await, Err(StoreError::LeaseDenied)));
        assert_eq!(cards(&mut fixture.inspect, session).await, before);
        assert!(fixture.worker.confirm_run_commit(finish).await.unwrap().is_none());
        assert_eq!(fixture.worker.read_run_snapshot(session, AGENT, RUN, lease).await.unwrap().version, version);
        fixture.inspect.execute("DROP TRIGGER expire_result ON view_timeline").await.unwrap();
        fixture.inspect.execute(
            "ALTER TABLE view_timeline SET (autovacuum_enabled = false);
             INSERT INTO view_timeline (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,rev,kind,payload)
             SELECT 'round-trips','other-'||n,'main',5,1,'tool:shared-call',6,4,'tool.dispatched',
                    repeat(' ',1024)||'{}' FROM generate_series(1,4096) n"
        ).await.unwrap();
        reset(&mut fixture.inspect).await;
        let RunCommitOutcome::Committed { version: closed, delta, .. } =
            fixture.worker.commit_run_guarded(finish, guard).await.unwrap() else { panic!("fresh retry") };
        let (total, report) = statements(&mut fixture.inspect).await;
        let direct = delta.observation.expect("direct tool result");
        let blocks: i64 = query_scalar(
            "SELECT sum(shared_blks_hit+shared_blks_read)::bigint FROM pg_stat_statements
             WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
               AND toplevel AND query NOT LIKE '%pg_stat_statements%'"
        ).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(blocks < 384, "a single confirmed result touched {blocks} blocks with unrelated history");
        let read = fixture.worker.committed_docs(PRODUCT.product_id, ObserveTarget {
            session_id: session, agent_id: AGENT,
        }, version.revision as i64, closed.revision as i64).await.unwrap();
        assert!(direct.encode().unwrap() == read.encode().unwrap(), "cached close differs from the reader");
        assert_eq!(statement_calls(&report, "SELECT entry_key, run_id, last_seq, payload, seq, idx, kind FROM view_timeline"), 0,
            "reuse the confirmed dispatch card; {total} statements");
        assert_eq!(total, 6, "a confirmed close uses the updated agent without a second lookup");
        assert_eq!(commit_count(&report), 1);
        assert_eq!(statement_calls(&report, "UPDATE view_timeline"), 1);
        let stored = cards(&mut fixture.inspect, session).await;
        let tool = stored.last().unwrap();
        assert_eq!((tool.seq, tool.idx, tool.last_seq, tool.rev), (5, 1, 7, 5));
        assert_eq!(tool.kind.as_deref(), Some("tool.ended"));
        assert!(tool.payload.contains("fixture-hidden ok"));
        let payload: Value = serde_json::from_str(&tool.payload).unwrap();
        let ended_at: f64 = query_scalar(
            "SELECT occurred_at FROM journal WHERE session_id=$1 AND seq=$2 AND product_id=$3"
        ).bind(session).bind(tool.last_seq).bind(PRODUCT.product_id)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(ended_at, delta.occurred_at);
        assert_eq!(payload["occurred_at"], json!(ended_at));
        assert_eq!(payload["message"]["timestamp"], json!(ended_at));
        assert!(matches!(fixture.worker.commit_run(finish).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == closed));
        assert_eq!(cards(&mut fixture.inspect, session).await, stored);
    }).await;
}

// @proves R-06 MB-05 V-20 L-04
#[tokio::test]
async fn active_tool_does_not_cross_a_session_a_new_revision_or_a_replaced_claim() {
    isolated(|mut fixture| async move {
        let group = grouped_sessions(&mut fixture, 3).await;
        let start = dispatch("shared-call");
        let end = close("shared-call");
        let mut first = None;
        for (i, (session, (lease, initial))) in group.sessions.iter().zip(&group.opened).enumerate() {
            let request = commit_of(session, AGENT, RUN, lease, *initial, &start);
            let RunCommitOutcome::Committed { version, delta, .. } = fixture.worker.commit_run(request).await.unwrap()
                else { panic!("fresh dispatch") };
            let mut guard = RunWriteGuard::unrestricted().with_active_tool(delta.active_tool.clone());
            let mut finish = commit_of(session, AGENT, RUN, lease, version, &end);
            let new_lease;
            if i == 0 {
                first = Some(delta.active_tool.unwrap());
                assert!(fixture.worker.release_lease(session, AGENT, lease).await.unwrap());
                new_lease = fixture.worker.acquire_lease(session, AGENT, "replacement").await.unwrap().unwrap().token;
                assert!(matches!(fixture.worker.commit_run_guarded(finish, guard.clone()).await,
                    Err(StoreError::LeaseDenied)));
                finish.lease = &new_lease;
            } else if i == 1 {
                guard = RunWriteGuard::unrestricted().with_active_tool(first.clone());
            } else {
                let config = declaration(json!({}));
                fixture.worker.submit_pending_message(PreparedUserMessage {
                    agent_id: "", config: config.as_object().unwrap(), product: PRODUCT, session_id: session,
                    request_id: "next", body: "next", title: None, metadata: None,
                }).await.unwrap();
            }
            reset(&mut fixture.inspect).await;
            let (previous, _) = committed(fixture.worker.commit_run_guarded(finish, guard).await);
            let (_, report) = statements(&mut fixture.inspect).await;
            assert_eq!(previous.revision > version.revision, i == 2);
            assert_eq!(statement_calls(&report, "SELECT entry_key, run_id, last_seq, payload, seq, idx, kind FROM view_timeline"), 1);
            assert_eq!(cards(&mut fixture.inspect, session).await.last().unwrap().kind.as_deref(), Some("tool.ended"));
        }
    }).await;
}

// @proves MB-05 V-20 C-02 L-04
#[tokio::test]
async fn a_damaged_dispatch_card_rolls_back_the_whole_cached_close() {
    isolated(|mut fixture| async move {
        let group = grouped_sessions(&mut fixture, 1).await;
        let session = &group.sessions[0];
        let (lease, initial) = &group.opened[0];
        let start = dispatch("shared-call");
        let request = commit_of(session, AGENT, RUN, lease, *initial, &start);
        let RunCommitOutcome::Committed { version, delta, .. } = fixture.worker.commit_run(request).await.unwrap()
            else { panic!("fresh dispatch") };
        let guard = RunWriteGuard::unrestricted().with_active_tool(Some(delta.active_tool.unwrap()));
        let before = cards(&mut fixture.inspect, session).await;
        let end = close("shared-call");
        let finish = commit_of(session, AGENT, RUN, lease, version, &end);
        let replace = "UPDATE view_timeline SET payload=$2 WHERE session_id=$1 AND entry_key='tool:shared-call'";
        query(replace).bind(session).bind("broken").execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(fixture.worker.commit_run_guarded(finish, guard.clone()).await,
            Err(StoreError::InconsistentState)));
        assert_eq!(cards(&mut fixture.inspect, session).await.last().unwrap().payload, "broken");
        assert!(fixture.worker.confirm_run_commit(finish).await.unwrap().is_none());
        query(replace).bind(session).bind(&before.last().unwrap().payload).execute(&mut fixture.inspect).await.unwrap();
        let move_card = "UPDATE view_timeline SET idx=$2 WHERE session_id=$1 AND entry_key='tool:shared-call'";
        query(move_card).bind(session).bind(17_i64).execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(fixture.worker.commit_run_guarded(finish, guard.clone()).await,
            Err(StoreError::InconsistentState)));
        assert!(fixture.worker.confirm_run_commit(finish).await.unwrap().is_none());
        query(move_card).bind(session).bind(before.last().unwrap().idx).execute(&mut fixture.inspect).await.unwrap();
        let (previous, _) = committed(fixture.worker.commit_run_guarded(finish, guard).await);
        assert_eq!(previous, version);
    }).await;
}

// @proves ARC-05 R-06
// W10. One commit group reads what its members need together: the context
// meter's configuration at most once, the prior cards at most once, and it
// writes every card in one statement. No statement is issued per member,
// whichever mask the deployment wired, and each member's stored cards keep
// their own masking, coordinates and meter.
#[tokio::test]
async fn a_commit_group_reads_its_members_configuration_once_and_never_per_member() {
    for masked in [true, false] {
        for members in [2_usize, 8] {
            isolated_with_mask(masked, move |mut fixture| async move {
                let group = grouped_sessions(&mut fixture, members).await;
                let sessions: Vec<&str> = group.sessions.iter().map(String::as_str).collect();
                let mut opened = group.opened;

                // Every session uses the same call id and the same source keys.
                let rows: Vec<_> = (0..members).map(|_| dispatch("shared-call")).collect();
                let before = group_cards(&mut fixture, &group.sessions).await;
                let (outcomes, total, report) =
                    settle_group(&mut fixture, &sessions, &mut opened, &rows).await;
                assert_one_group(&report);
                assert_meter_config(&report);
                assert_projection(&report, 0, 1);
                // BEGIN, fences, guard, journal, cards, seal, COMMIT.
                assert_eq!(total, 7, "a dispatch group adds no statement per member\n{report}");
                for (i, outcome) in outcomes.into_iter().enumerate() {
                    assert_direct_group_member(&fixture, sessions[i], &outcome).await;
                    let (previous, version) = committed(outcome);
                    assert_eq!(previous, opened[i].1);
                    opened[i].1 = version;
                }
                let dispatched = group_cards(&mut fixture, &group.sessions).await;

                // A tool result is a context addition too. Without a wired
                // mask the guard brings no configuration, so the meter used to
                // read it once per member here.
                let rows: Vec<_> = (0..members).map(|_| close("shared-call")).collect();
                let (outcomes, total, report) =
                    settle_group(&mut fixture, &sessions, &mut opened, &rows).await;
                assert_one_group(&report);
                // Assertion A: 0 with a wired mask, one statement (not N) without.
                assert_eq!(assert_meter_config(&report), i64::from(!masked), "{report}");
                assert_projection(&report, 1, 1);
                // BEGIN, fences, guard, the stored proposal read, journal,
                // cards, seal, COMMIT, plus the one grouped configuration read
                // when the guard carried none: the same for two members and
                // for eight. HEAD sent 8 + members without a wired mask.
                assert_eq!(total, 8 + i64::from(!masked), "close group\n{report}");
                for (i, outcome) in outcomes.into_iter().enumerate() {
                    assert_direct_group_member(&fixture, sessions[i], &outcome).await;
                    let (previous, version) = committed(outcome);
                    assert_eq!(previous, opened[i].1);
                    opened[i].1 = version;
                }
                let closed = group_cards(&mut fixture, &group.sessions).await;

                // W10 assertion C. A step-boundary reminder after a model
                // sample needs the model's input shape. It is the shape the
                // workflow load pays per member even with a wired mask: the
                // reminder carries no model output, so the guard never reads
                // the configuration for it.
                let rows: Vec<_> = (0..members).map(|i| boundary(1, i)).collect();
                let (outcomes, total, report) =
                    settle_group(&mut fixture, &sessions, &mut opened, &rows).await;
                assert_one_group(&report);
                // Assertion A: N statements on HEAD, one for the whole group.
                assert_eq!(assert_meter_config(&report), 1, "{report}");
                // The reminder yields no card, so the lane reads and writes none.
                assert_projection(&report, 0, 0);
                // BEGIN, fences, guard, the one grouped read, journal, seal,
                // COMMIT. No card: the reminder declares no warning.
                assert_eq!(total, 7, "boundary group\n{report}");
                let meters: Vec<_> = outcomes
                    .into_iter()
                    .map(|outcome| {
                        let RunCommitOutcome::Committed { delta, .. } = outcome.unwrap() else {
                            panic!("a boundary must commit")
                        };
                        delta.context_used
                    })
                    .collect();

                // Each member's cards are its own: the same call id in N
                // sessions never merges. Model output is masked only when the
                // deployment wired the step's replacer; a tool result is not
                // model output and stays as recorded.
                let hidden = if masked { "[redacted]" } else { "fixture-hidden" };
                for (prior, dispatched, closed) in before.iter().zip(&dispatched).zip(&closed).map(|((a, b), c)| (a, b, c)) {
                    assert_eq!(dispatched.len(), prior.len() + 2, "model card and tool card\n{dispatched:?}");
                    let model = &dispatched[dispatched.len() - 2];
                    assert_eq!(model.entry_key, "card:5");
                    assert_eq!(model.kind.as_deref(), Some("model.call.content"));
                    assert!(model.payload.contains(hidden), "{}", model.payload);
                    assert_eq!((model.seq, model.idx, model.last_seq, model.rev, model.step), (5, 0, 5, 4, Some(1)));
                    assert!(!model.completed);
                    // The proposal and its dispatch fold into one card. It
                    // is the second card of the model sample's own fact (same
                    // first sequence, next index) and already reaches the
                    // dispatch row's sequence.
                    let proposal = &dispatched[dispatched.len() - 1];
                    assert_eq!(proposal.entry_key, "tool:shared-call");
                    assert_eq!(proposal.kind.as_deref(), Some("tool.dispatched"));
                    assert_eq!((proposal.seq, proposal.idx, proposal.last_seq, proposal.rev), (5, 1, 6, 4));
                    assert_eq!(proposal.step, Some(1));
                    // The result merged into the proposal: first coordinate,
                    // Run and step stay; the last sequence and the revision
                    // advance, and the card kind becomes the result's.
                    assert_eq!(closed.len(), dispatched.len());
                    let result = &closed[closed.len() - 1];
                    assert_eq!(result.entry_key, "tool:shared-call");
                    assert_eq!(result.kind.as_deref(), Some("tool.ended"));
                    assert_eq!((result.seq, result.idx, result.run_id.as_deref(), result.step), (5, 1, Some(RUN), Some(1)));
                    assert_eq!((result.last_seq, result.rev), (7, 5));
                    // A tool result is the device's own fact, not model
                    // output (CF-30): its text is stored as recorded whether
                    // or not the deployment masks, as it is on a single commit.
                    assert!(result.payload.contains("fixture-hidden ok"), "{}", result.payload);
                    assert!(!result.payload.contains("redacted"), "{}", result.payload);
                    assert!(!result.completed);
                }
                assert_eq!(meters, vec![Some(METER_AFTER_BOUNDARY); members]);
                let stored: Vec<Option<i64>> = query_scalar(
                    "SELECT context_used FROM view_agent WHERE product_id=$1 AND agent_id=$2 AND session_id = ANY($3) ORDER BY session_id",
                )
                .bind(PRODUCT.product_id)
                .bind(AGENT)
                .bind(sessions.iter().map(|s| s.to_owned()).collect::<Vec<_>>())
                .fetch_all(&mut fixture.inspect)
                .await
                .unwrap();
                assert_eq!(stored, vec![Some(METER_AFTER_BOUNDARY as i64); members]);
            })
            .await;
        }
    }
}

// @proves O-05 O-06 O-07
#[tokio::test]
async fn a_drained_or_backed_off_outbox_needs_no_reservation_transaction() {
    isolated(|mut fixture| async move {
        let parents = parent_dispatches(&mut fixture).await;
        version(parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()).await.unwrap());
        let first = fixture.worker.begin_delivery_scan().await.unwrap().unwrap();
        let page = fixture.worker.delivery_page(first, None, 1).await.unwrap();
        let [(candidate, Some(claim))] = page.as_slice() else { panic!("one claim") };
        assert_eq!(candidate.delivery_id, parents[0].delivery_id());
        assert!(matches!(fixture.worker.apply_delivery(claim, "drain").await.unwrap(), DeliveryEffect::Applied { .. }));
        for phase in ["drained", "backoff"] {
            if phase == "backoff" {
                version(parents[1].commit(&fixture.worker, RunWriteGuard::unrestricted()).await.unwrap());
                assert_eq!(query("UPDATE delivery_outbox SET next_attempt_at=EXTRACT(EPOCH FROM clock_timestamp())+3600")
                    .execute(&mut fixture.inspect).await.unwrap().rows_affected(), 1);
                query("INSERT INTO delivery_outbox (delivery_id, product_id, session_id, source_agent,
                          target_agent, kind, content, recorded_at, next_attempt_at)
                       SELECT 'future-' || n, product_id, session_id, source_agent, target_agent, kind, '{}',
                              recorded_at, next_attempt_at + n FROM delivery_outbox CROSS JOIN generate_series(1,4096) n")
                    .execute(&mut fixture.inspect).await.unwrap();
                fixture.inspect.execute("ANALYZE delivery_outbox").await.unwrap();
                let before = operation_blocks(&mut fixture.inspect).await;
                assert!(fixture.worker.begin_delivery_scan().await.unwrap().is_none());
                let blocks = operation_blocks(&mut fixture.inspect).await - before;
                assert!(blocks < 48, "empty scheduling probe touched {blocks} pages");
            }
            assert!(fixture.worker.delivery_scan_boundary().await.unwrap().recorded_through > 0);
            reset(&mut fixture.inspect).await;
            let boundary = fixture.worker.begin_delivery_scan().await.unwrap();
            if let Some(boundary) = boundary {
                assert!(fixture.worker.delivery_page(boundary, None, 32).await.unwrap().is_empty());
            }
            let (count, sql) = statements(&mut fixture.inspect).await;
            assert_eq!((count, commit_count(&sql)), (1, 0), "{phase}: one read, no speculative reservation");
            assert!(boundary.is_none());
        }
        query("UPDATE delivery_outbox SET next_attempt_at=1 WHERE delivery_id=$1")
            .bind(parents[1].delivery_id()).execute(&mut fixture.inspect).await.unwrap();
        assert!(fixture.worker.delivery_page(first, None, 32).await.unwrap().is_empty());
        let fresh = fixture.worker.begin_delivery_scan().await.unwrap().unwrap();
        assert!(fresh.recorded_through > first.recorded_through);
        let page = fixture.worker.delivery_page(fresh, None, 32).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].0.delivery_id, parents[1].delivery_id());
        assert!(page[0].1.is_some());
        assert!(fixture.worker.delivery_page(fresh, None, 32).await.unwrap().is_empty());
        // An active earlier reservation must not suppress another due row.
        query("INSERT INTO delivery_outbox (delivery_id, product_id, session_id, source_agent,
                target_agent, kind, content, recorded_at, next_attempt_at)
               SELECT 'later', product_id, session_id, source_agent, target_agent, kind, content,
                      recorded_at, 2 FROM delivery_outbox WHERE next_attempt_at=1")
            .execute(&mut fixture.inspect).await.unwrap();
        let another = fixture.worker.begin_delivery_scan().await.unwrap().unwrap();
        let page = fixture.worker.delivery_page(another, None, 32).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].0.delivery_id, "later");
        assert!(page[0].1.is_some());
    }).await;
}

// @proves O-03 O-06
// W15. The pump's reservation already selects the outbox row. The claim it
// returns carries that row's route (product, session and scan sequence), so
// application reaches the session fence without a second read of the row.
// HEAD issued one route read per application before the transaction started.
const ROUTE_READ: &str = "SELECT k.pos, d.product_id, d.session_id, d.recorded_seq";

/// One reserved page, as the pump receives it, for a child creation that
/// `parent_dispatches` left in the outbox.
async fn reserved_creations(
    fixture: &mut Fixture,
    parents: &[ParentDispatch],
) -> Vec<(usize, anywhere_engine_store::store::DeliveryClaim)> {
    let boundary = fixture.worker.delivery_scan_boundary().await.unwrap();
    let page = fixture
        .worker
        .delivery_page(boundary, None, parents.len())
        .await
        .unwrap();
    assert_eq!(page.len(), parents.len(), "every dispatched child is due");
    let mut claims: Vec<_> = page
        .into_iter()
        .map(|(candidate, claim)| {
            let index = parents
                .iter()
                .position(|parent| parent.delivery_id() == candidate.delivery_id)
                .unwrap_or_else(|| panic!("unexpected delivery {}", candidate.delivery_id));
            (index, claim.expect("the page must own its reservation"))
        })
        .collect();
    // The page is ordered by due time, not by the fixture. Pair each claim
    // with its own parent so the applied effect is checked against it.
    claims.sort_by_key(|(index, _)| *index);
    claims
}

#[tokio::test]
async fn a_reserved_claim_carries_its_route_and_applies_without_rereading_the_outbox() {
    use anywhere_engine_store::store::{CrossAgentDeliveryStore, MessageAdmission};
    isolated(|mut fixture| async move {
        let parents = parent_dispatches(&mut fixture).await;
        let commits = tokio::join!(biased;
            parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
            parents[1].commit(&fixture.worker, RunWriteGuard::unrestricted()),
        );
        let (first, second) = commits;
        for outcome in [first, second] {
            version(outcome.unwrap());
        }
        let claims = reserved_creations(&mut fixture, &parents).await;

        // The claim declares the route the reserving statement selected, and it
        // is exactly what the outbox row still says.
        for (index, claim) in &claims {
            let parent = &parents[*index];
            let route = &claim.route;
            let stored: (String, String, i64) = query_as(
                "SELECT product_id, session_id, recorded_seq FROM delivery_outbox WHERE delivery_id=$1",
            )
            .bind(&claim.delivery_id)
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
            assert_eq!(
                (route.product_id.as_str(), route.session_id.as_str(), route.recorded_seq),
                (stored.0.as_str(), stored.1.as_str(), stored.2)
            );
            assert_eq!(route.session_id, parent.session);
            assert_eq!(route.product_id, PRODUCT.product_id);
        }

        // Applying two independent deliveries is one transaction, and none of
        // its statements reads the outbox outside the fenced lock. The fence
        // itself (`lock_deliveries`) joins the locked row by all three route
        // fields, so the route the claim carries is still verified there.
        reset(&mut fixture.inspect).await;
        let (first, second) = tokio::join!(biased;
            fixture.worker.apply_delivery(&claims[0].1, "delivery-node"),
            fixture.worker.apply_delivery(&claims[1].1, "delivery-node"),
        );
        let (total, report) = statements(&mut fixture.inspect).await;
        for (index, outcome) in [first, second].into_iter().enumerate() {
            let DeliveryEffect::Applied { agent_id, inbox: Some(inbox), .. } = outcome.unwrap()
                else { panic!("a reserved delivery applies") };
            assert_eq!(agent_id, parents[index].child());
            assert!(matches!(inbox.admission, MessageAdmission::Delivered(_)));
        }
        for (_, claim) in &claims {
            assert_eq!(fixture.worker.apply_delivery(claim, "again").await.unwrap(), DeliveryEffect::NotClaimed);
        }
        assert_eq!(commit_count(&report), 1, "{report}");
        assert_eq!(statement_calls(&report, ROUTE_READ), 0,
            "a reserved claim must not reread its route before applying\n{report}");
        assert_eq!(total, 10, "BEGIN, fences, group lock, creations, inbox, delete, COMMIT\n{report}");
    }).await;
}

// @proves O-03 O-06
// W15. A claim's route is what the reserving statement declared. The applying
// transaction joins the locked row by every route field together with the
// token, so a forged route matches no row: nothing is applied, the real row
// keeps its reservation, and the genuine claim still applies it once.
#[tokio::test]
async fn a_forged_route_is_refused_and_leaves_the_delivery_for_the_real_claim() {
    use anywhere_engine_store::store::{CrossAgentDeliveryStore, DeliveryEffect};
    isolated(|mut fixture| async move {
        let parents = parent_dispatches(&mut fixture).await;
        let (first, second) = tokio::join!(biased;
            parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
            parents[1].commit(&fixture.worker, RunWriteGuard::unrestricted()),
        );
        version(first.unwrap());
        version(second.unwrap());
        let claims = reserved_creations(&mut fixture, &parents).await;
        let (index, claim) = claims.iter().find(|(index, _)| *index == 1).map(|(i, c)| (*i, c)).unwrap();
        let parent = &parents[index];
        let other = parents[1 - index].session.clone();
        let stored: (String, String, i64, String, f64) = query_as(
            "SELECT product_id, session_id, recorded_seq, claim_token, claim_until FROM delivery_outbox WHERE delivery_id=$1",
        )
        .bind(&claim.delivery_id)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(
            (stored.0.as_str(), stored.1.as_str(), stored.2, stored.3.as_str()),
            (claim.route.product_id.as_str(), claim.route.session_id.as_str(), claim.route.recorded_seq, claim.token.as_str())
        );

        // Each route field is checked on its own: the other two stay true, so
        // only the forged field can be what refuses the claim. The sequence
        // names no row; the product names no row of this row's sequence; the
        // session names the other real session, whose fence is taken before
        // the join finds nothing.
        let mut seq = claim.clone();
        seq.route.recorded_seq += 1;
        let mut product = claim.clone();
        product.route.product_id = "another-product".into();
        let mut session = claim.clone();
        session.route.session_id = other.clone();
        let (a, b, c) = tokio::join!(biased;
            fixture.worker.apply_delivery(&seq, "forger"),
            fixture.worker.apply_delivery(&product, "forger"),
            fixture.worker.apply_delivery(&session, "forger"),
        );
        for (label, outcome) in [("recorded_seq", a), ("product_id", b), ("session_id", c)] {
            assert_eq!(outcome.unwrap(), DeliveryEffect::NotClaimed, "forged {label}");
        }
        let after: (i64, String, f64) = query_as(
            "SELECT count(*), min(claim_token), min(claim_until) FROM delivery_outbox WHERE delivery_id=$1",
        )
        .bind(&claim.delivery_id)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(after, (1, stored.3, stored.4), "a refused route changes nothing about the row");
        let sessions = [parent.session.as_str(), other.as_str()];
        let created: i64 = query_scalar(
            "SELECT count(*) FROM view_agent WHERE session_id = ANY($1) AND parent_agent_id IS NOT NULL AND creation_state = 'created'",
        )
        .bind(sessions)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(created, 0, "a forged route created no child");
        let inbox: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = ANY($1)")
            .bind(sessions)
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(inbox, 0, "a forged route delivered nothing");

        // The genuine claim still owns the row and applies it once.
        let DeliveryEffect::Applied { agent_id, .. } = fixture.worker.apply_delivery(claim, "delivery-node").await.unwrap()
            else { panic!("the genuine claim applies") };
        assert_eq!(agent_id, parent.child());
        assert_eq!(fixture.worker.apply_delivery(claim, "again").await.unwrap(), DeliveryEffect::NotClaimed);
        let left: i64 = query_scalar("SELECT count(*) FROM delivery_outbox")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(left, 1, "only the other session's creation is still due");
    }).await;
}

// @proves O-03 O-06
// W15. A claim that no longer owns its row (another pump replaced its token
// while it waited) takes no part in the group its peer formed, costs that
// peer nothing, and is answered exactly as the single path answers it. HEAD
// reached this by reading the outbox before grouping; the route a claim
// carries makes that read unnecessary, so this is the evidence that the group
// still isolates a superseded claim. The two claims are of different
// sessions: a group never holds two members of one session.
#[tokio::test]
async fn a_superseded_claim_leaves_its_peer_one_transaction_in_the_group() {
    use anywhere_engine_store::store::{CrossAgentDeliveryStore, DeliveryEffect, MessageAdmission};
    isolated(|mut fixture| async move {
        let parents = parent_dispatches(&mut fixture).await;
        let (first, second) = tokio::join!(biased;
            parents[0].commit(&fixture.worker, RunWriteGuard::unrestricted()),
            parents[1].commit(&fixture.worker, RunWriteGuard::unrestricted()),
        );
        version(first.unwrap());
        version(second.unwrap());
        let claims = reserved_creations(&mut fixture, &parents).await;
        // A superseded claim: its row is still there and still claimed, but by
        // a different token. This is what a pump holds when another node's
        // reservation replaced its own while the row waited in the queue.
        let mut superseded = claims[1].1.clone();
        superseded.token.push_str("-replaced");
        let genuine = claims[0].1.clone();

        reset(&mut fixture.inspect).await;
        let (a, lost) = tokio::join!(biased;
            fixture.worker.apply_delivery(&genuine, "one"),
            fixture.worker.apply_delivery(&superseded, "superseded"),
        );
        let (total, report) = statements(&mut fixture.inspect).await;
        assert_eq!(lost.unwrap(), DeliveryEffect::NotClaimed, "a superseded claim owns no row");
        let DeliveryEffect::Applied { agent_id, inbox: Some(inbox), .. } = a.unwrap()
            else { panic!("the genuine claim applies") };
        assert_eq!(agent_id, parents[0].child());
        assert!(matches!(inbox.admission, MessageAdmission::Delivered(_)));
        // The genuine effect committed once. The superseded claim neither
        // rolled that transaction back nor opened one of its own.
        assert_eq!(commit_count(&report), 1, "{report}");
        assert_eq!(statement_calls(&report, "ROLLBACK"), 0, "{report}");
        assert_eq!(statement_calls(&report, ROUTE_READ), 0, "{report}");
        // One group transaction of two members: BEGIN, two session fences, the
        // group lock, creation, inbox, delete, COMMIT; the group lock, creation
        // and inbox statements each name a single row.
        let grouped = statement_calls(&report, "WITH locked AS MATERIALIZED");
        assert_eq!(grouped, 1, "the superseded claim was fenced inside its peer's group\n{report}");
        assert_eq!(statement_calls(&report, "DELETE FROM delivery_outbox WHERE recorded_seq = ANY($1::bigint[])"), 1,
            "the group's delete, not a single-session delete\n{report}");
        assert!(total >= 10 && total <= 12, "{total} statements for a group of one applied and one superseded claim\n{report}");
        let left: Vec<String> = query_scalar("SELECT session_id FROM delivery_outbox")
            .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(left, [parents[1].session.clone()], "only the superseded claim's row is still due");
        // The row the superseded claim named is still owned by its real token.
        assert!(matches!(fixture.worker.apply_delivery(&claims[1].1, "two").await.unwrap(),
            DeliveryEffect::Applied { .. }));
    }).await;
}
