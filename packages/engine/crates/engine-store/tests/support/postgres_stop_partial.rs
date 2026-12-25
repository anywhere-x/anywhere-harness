use std::time::Duration;

use anywhere_engine_store::store::{
    LeaseStatus, LeaseStore, LeaseToken, RunCommit, RunCommitOutcome,
    RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, StopAgent, StopOutcome,
    StopPartialOutput, StopStore, StoreError,
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection, query::query, query_as::query_as, query_scalar::query_scalar,
};
use sqlx_postgres::PgConnection;
use tokio::time::{sleep, timeout};

use super::{AGENT, Fixture, PRODUCT, RUN, isolated, load, model_batch, request, row, version};

const PREFIX: &str = "a partial answer\0正文";
const REASONING: &str = "a partial thought";

fn stop_request(session: &str) -> StopAgent<'_> {
    StopAgent {
        product: PRODUCT,
        session_id: session,
        agent_id: AGENT,
        holder: "stopper",
    }
}

fn partial(run: &str, token: &LeaseToken) -> StopPartialOutput {
    StopPartialOutput {
        run_id: run.to_owned(),
        step: 1,
        attempt: 2,
        lease_witness: token.observation_owner(),
        text: PREFIX.to_owned(),
        reasoning: REASONING.to_owned(),
        has_tool_delta: true,
        source: anywhere_engine_store::store::PartialSource::BufferedModel,
    }
}

async fn enqueue_and_claim(fixture: &Fixture) -> LeaseToken {
    let session = &fixture.session;
    load(&fixture.peer, session, "initial").await;
    fixture
        .worker
        .acquire_lease(session, AGENT, "worker")
        .await
        .unwrap()
        .unwrap()
        .token
}

async fn facts_after(
    connection: &mut PgConnection,
    seq: u64,
) -> Vec<(String, String, Option<i64>, Value)> {
    let rows: Vec<(String, String, Option<i64>, String)> =
        query_as("SELECT type, run_id, step, content FROM journal WHERE seq > $1 ORDER BY seq")
            .bind(i64::try_from(seq).unwrap())
            .fetch_all(connection)
            .await
            .unwrap();
    rows.into_iter()
        .map(|(kind, run, step, content)| {
            (kind, run, step, serde_json::from_str(&content).unwrap())
        })
        .collect()
}

#[tokio::test]
async fn postgres_stop_persists_the_partial_model_and_terminal_atomically() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let token = enqueue_and_claim(&fixture).await;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &token).await.unwrap().unwrap();
        let before = opened.snapshot.version;
        let stop = stop_request(session);
        let output = partial(RUN, &token);
        query("ALTER TABLE journal ADD CONSTRAINT reject_partial_terminal CHECK (type <> 'run.ended')")
            .execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(fixture.peer.stop_agent_with_partial(stop, Some(&output)).await,
            Err(StoreError::Backend(_))));
        assert!(facts_after(&mut fixture.inspect, before.journal_seq).await.is_empty());
        let still_open = fixture.worker.read_run_snapshot(session, AGENT, RUN, &token).await.unwrap();
        assert_eq!(still_open.version, before);
        assert_eq!(still_open.context, opened.snapshot.context);
        query("ALTER TABLE journal DROP CONSTRAINT reject_partial_terminal")
            .execute(&mut fixture.inspect).await.unwrap();

        let expected = RunVersion { journal_seq: before.journal_seq + 4, revision: before.revision + 1 };
        assert_eq!(fixture.peer.stop_agent_with_partial(stop, Some(&output)).await.unwrap(),
            StopOutcome::Accepted { run_id: RUN.to_owned(), version: expected, wake: false, result_delivery_queued: false, session_became_idle: true });
        assert_eq!(fixture.worker.lease_status(session, AGENT, &token).await.unwrap(), LeaseStatus::Lost);
        let facts = facts_after(&mut fixture.inspect, before.journal_seq).await;
        assert_eq!(facts.iter().map(|(kind, run, step, _)| (kind.as_str(), run.as_str(), *step)).collect::<Vec<_>>(),
            [("step.started", RUN, Some(1)), ("model.call", RUN, Some(1)),
             ("step.ended", RUN, Some(1)), ("run.ended", RUN, None)]);
        let model = &facts[1].3;
        assert_eq!(model["outcome"], "interrupted");
        assert_eq!(model["stopped_by"], "user");
        assert_eq!(model["attempts"], 2);
        assert_eq!(model["message"]["content"], PREFIX);
        assert_eq!(model["message"]["reasoning"], REASONING);
        assert_eq!(model["message"]["tool_calls"], json!([]));
        assert!(model["message"].get("system_reminders").is_none());
        assert_eq!(facts[3].3["stop_reason"]["kind"], "user_stopped");
        let projected: String = query_scalar("SELECT message FROM view_context WHERE seq = $1")
            .bind(i64::try_from(before.journal_seq + 2).unwrap())
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let projected: Value = serde_json::from_str(&projected).unwrap();
        assert_eq!(projected["content"], PREFIX);
        assert_eq!(projected["system_reminders"][0]["kind"], "model_interrupted");
        assert_eq!(projected["system_reminders"][0]["by"], "user");
        assert_eq!(fixture.peer.stop_agent_with_partial(stop, Some(&output)).await.unwrap(), StopOutcome::Idle);
        assert!(facts_after(&mut fixture.inspect, expected.journal_seq).await.is_empty());
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_stop_discards_partial_output_if_the_waited_on_lease_was_replaced() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let token = enqueue_and_claim(&fixture).await;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &token).await.unwrap().unwrap();
        let mut held = fixture.inspect.begin().await.unwrap();
        query("UPDATE lease SET token = pg_catalog.gen_random_uuid()::text, holder = 'replacement'")
            .execute(&mut *held).await.unwrap();
        let worker = fixture.worker.clone();
        let target = session.clone();
        let stale = partial(RUN, &token);
        let stopping = tokio::spawn(async move {
            worker.stop_agent_with_partial(stop_request(&target), Some(&stale)).await
        });
        wait_for_lock(&mut held, &fixture.worker_name, false).await;
        held.commit().await.unwrap();

        assert!(matches!(stopping.await.unwrap().unwrap(), StopOutcome::Accepted { run_id, .. } if run_id == RUN));
        let before = opened.snapshot.version;
        let facts = facts_after(&mut fixture.inspect, before.journal_seq).await;
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].0, "run.ended");
        assert!(matches!(fixture.peer.commit_run(request(session, &token, before, &model_batch())).await,
            Err(StoreError::LeaseDenied)));
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_stop_discards_partial_output_when_lease_expires_during_row_lock_wait() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let token = enqueue_and_claim(&fixture).await;
        let opened = fixture
            .worker
            .open_run(session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        query(
            "UPDATE lease SET expires_at = EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + 3
             WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(session)
        .bind(AGENT)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        let mut held = fixture.inspect.begin().await.unwrap();
        // Hold the row without changing its token or expiry during the wait.
        query("SELECT 1 FROM lease WHERE session_id = $1 AND agent_id = $2 FOR UPDATE")
            .bind(session)
            .bind(AGENT)
            .fetch_one(&mut *held)
            .await
            .unwrap();

        let worker = fixture.worker.clone();
        let target = session.clone();
        let output = partial(RUN, &token);
        let stopping = tokio::spawn(async move {
            worker
                .stop_agent_with_partial(stop_request(&target), Some(&output))
                .await
        });
        wait_for_lock(&mut held, &fixture.worker_name, false).await;
        let remaining: f64 = query_scalar(
            "SELECT expires_at - EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision
             FROM lease WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(session)
        .bind(AGENT)
        .fetch_one(&mut *held)
        .await
        .unwrap();
        assert!(remaining > 0.0, "the lease must still be valid when stop reaches the row lock");
        query("SELECT pg_catalog.pg_sleep($1)")
            .bind(remaining + 0.01)
            .execute(&mut *held)
            .await
            .unwrap();
        assert_eq!(
            fixture.peer.lease_status(session, AGENT, &token).await.unwrap(),
            LeaseStatus::Lost
        );
        held.commit().await.unwrap();

        let before = opened.snapshot.version;
        let version = RunVersion {
            journal_seq: before.journal_seq + 1,
            revision: before.revision + 1,
        };
        assert_eq!(
            stopping.await.unwrap().unwrap(),
            StopOutcome::Accepted { run_id: RUN.into(), version, wake: false, result_delivery_queued: false, session_became_idle: true }
        );
        let facts = facts_after(&mut fixture.inspect, before.journal_seq).await;
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].0, "run.ended");
        assert_eq!(facts[0].3["stop_reason"]["kind"], "user_stopped");
        let remaining_leases: i64 =
            query_scalar("SELECT count(*) FROM lease WHERE session_id = $1 AND agent_id = $2")
                .bind(session)
                .bind(AGENT)
                .fetch_one(&mut fixture.inspect)
                .await
                .unwrap();
        assert_eq!(remaining_leases, 0);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_stop_during_run_start_validates_the_run_after_open_commits() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let token = enqueue_and_claim(&fixture).await;
        let stop = stop_request(session);
        assert_eq!(fixture.peer.stop_agent_with_partial(stop, Some(&partial(RUN, &token))).await.unwrap(), StopOutcome::Idle);
        let mut held = fixture.inspect.begin().await.unwrap();
        query("SELECT 1 FROM inbox FOR UPDATE").fetch_one(&mut *held).await.unwrap();

        let worker = fixture.worker.clone();
        let target = session.clone();
        let claim = token.clone();
        let opening = tokio::spawn(async move { worker.open_run(&target, AGENT, RUN, &claim).await });
        wait_for_lock(&mut held, &fixture.worker_name, false).await;
        let peer = fixture.peer.clone();
        let target = session.clone();
        // Even a matching token cannot authorize text from a different Run.
        let stale = partial("earlier-run", &token);
        let stopping = tokio::spawn(async move { peer.stop_agent_with_partial(stop_request(&target), Some(&stale)).await });
        wait_for_lock(&mut held, &fixture.peer_name, true).await;
        held.commit().await.unwrap();

        let opened = opening.await.unwrap().unwrap().unwrap();
        assert_eq!(opened.run_id, RUN);
        assert!(matches!(stopping.await.unwrap().unwrap(), StopOutcome::Accepted { run_id, .. } if run_id == RUN));
        let facts = facts_after(&mut fixture.inspect, opened.snapshot.version.journal_seq).await;
        assert_eq!(facts.len(), 1);
        assert_eq!((&*facts[0].0, &*facts[0].1), ("run.ended", RUN));
    }).await;
}

#[tokio::test]
async fn postgres_stop_keeps_the_committed_model_if_partial_output_arrives_late() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let token = enqueue_and_claim(&fixture).await;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &token).await.unwrap().unwrap();
        let old = partial(RUN, &token);
        let legacy_dispatched_at = 4_000_000_000.0;
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "complete", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "committed answer\0正文",
                    "tool_calls": [{"id": "tool-a", "name": "test", "arguments": {"path": "fixture\0value"}}]},
            })),
            row(RunRowKind::ToolDispatched, "dispatch", json!({
                "call_id": "tool-a", "arguments": {"path": "fixture\0value"},
                "allow_basis": {}, "dispatched_at": legacy_dispatched_at,
            })),
        ];
        let batch = request(session, &token, opened.snapshot.version, &rows);
        let committed = version(fixture.worker.commit_run(batch).await.unwrap());
        assert!(matches!(fixture.peer.stop_agent_with_partial(stop_request(session), Some(&old)).await.unwrap(),
            StopOutcome::Accepted { .. }));
        let facts = facts_after(&mut fixture.inspect, opened.snapshot.version.journal_seq).await;
        assert_eq!(facts.iter().map(|(kind, _, _, _)| kind.as_str()).collect::<Vec<_>>(),
            ["step.started", "model.call", "tool.dispatched", "tool.ended", "step.ended", "run.ended"]);
        assert_eq!(facts[1].3["message"]["content"], "committed answer\0正文");
        assert_eq!(facts[2].3["dispatched_at"], legacy_dispatched_at);
        assert_eq!(facts[3].3["interruption"], "unknown");
        let message = &facts[3].3["message"];
        assert_eq!(message["tool_call_id"], "tool-a");
        assert_eq!(message["tool_name"], "test");
        let ended_at = message["timestamp"].as_f64().unwrap();
        let dispatched_at: f64 = query_scalar(
            "SELECT occurred_at FROM journal WHERE product_id = $1 AND session_id = $2
             AND agent_id = $3 AND run_id = $4 AND seq = $5 AND type = 'tool.dispatched'",
        )
        .bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(RUN)
        .bind(i64::try_from(committed.journal_seq).unwrap())
        .fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(legacy_dispatched_at > ended_at);
        let duration_ms = message["duration_ms"].as_f64().unwrap();
        assert!(duration_ms >= 0.0 && (duration_ms - (ended_at - dispatched_at) * 1_000.0).abs() < 0.001);
        assert!(matches!(fixture.peer.commit_run(batch).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == committed));
        assert_eq!(facts_after(&mut fixture.inspect, committed.journal_seq).await.len(), 3);
    }).await;
}

async fn wait_for_lock(connection: &mut PgConnection, application: &str, advisory: bool) {
    timeout(Duration::from_secs(5), async {
        loop {
            query("SELECT pg_catalog.pg_stat_clear_snapshot()").execute(&mut *connection).await.unwrap();
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = $1
                    AND wait_event_type = 'Lock' AND (NOT $2 OR wait_event = 'advisory'))",
            )
            .bind(application).bind(advisory).fetch_one(&mut *connection).await.unwrap();
            if blocked { break; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("stop fixture must reach the requested PostgreSQL lock");
}
