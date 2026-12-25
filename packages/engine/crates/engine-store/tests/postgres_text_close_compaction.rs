#![cfg(feature = "database-contract-tests")]

//! CP-13 / C-03 on PostgreSQL. The text-only final batch closes the Run in the
//! checkpoint that records its reply, so the commit gate must refuse it while a
//! manual compaction is pending — durably admitted to the inbox, or already
//! read into the Run and not yet finished. A refusal writes nothing and keeps
//! the lease, so the Runtime can fall back to the ordinary close.
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;


#[path = "support/text_close_compaction.rs"]
mod batch;
#[path = "support/resolve_manual_compaction.rs"]
mod manual_compaction;

use std::{env, future::Future, num::NonZeroU32, sync::LazyLock, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        CompactionScope, CompactionStore, LeaseStatus,
        LeaseStore, LeaseToken, MessageAdmission, NewSession, OpenedRunKind, PreparedUserMessage,
        ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore,
        CreateSessionWithBackground, CreationBackground, PendingCompactionConfig,
        RunIntakeStore, RunRowKind, RunSnapshot, RunVersion, RunWriteGuard, ScheduledAdmission,
        ScheduledAdmissionStore, SessionAdmission,
        StoreError,
    },
};
use batch::{model_call, ordinary_close, row, text_close_batch, tooled_close};
use serde_json::{Map, Value, json};
use sqlx_core::transaction::Transaction;
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection, Postgres};
use tokio::time::timeout;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "text-close-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "text-close-run";
const BUDGET: Duration = Duration::from_secs(10);

/// One durable snapshot of everything a terminal batch could change. Two equal
/// fingerprints mean the refused batch wrote no fact and released no lease.
#[derive(Debug, PartialEq)]
struct Facts {
    journal: Vec<(i64, String)>,
    context: i64,
    timeline: i64,
    /// status, run_id, step, rev, folded_through, compaction_count,
    /// compaction_intent_seq, open_model_seq, last_outcome
    agent: (
        String,
        Option<String>,
        i64,
        i64,
        i64,
        i64,
        Option<i64>,
        Option<i64>,
        Option<String>,
    ),
    /// token and whether it is still live
    lease: Vec<(String, bool)>,
    intents: Vec<String>,
}

struct Fixture {
    worker: PostgresProvider,
    peer: PostgresProvider,
    inspect: PgConnection,
    session: String,
    schema: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require a dedicated PostgreSQL endpoint")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("text_close_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn({
        let schema = schema.clone();
        async move {
            let worker = PostgresProvider::connect(
                scoped.clone().application_name(&format!("{schema}-worker")),
                NonZeroU32::MIN,
                BUDGET,
            )
            .await
            .unwrap();
            worker.initialize_schema().await.unwrap();
            let peer = PostgresProvider::connect(
                scoped.clone().application_name(&format!("{schema}-peer")),
                NonZeroU32::MIN,
                BUDGET,
            )
            .await
            .unwrap();
            let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
            query(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                   VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')",
            )
            .bind(PRODUCT.product_id)
            .execute(&mut inspect)
            .await
            .unwrap();
            let SessionAdmission::Created(session) = worker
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
                panic!("fixture must create a main agent");
            };
            test(Fixture {
                worker,
                peer,
                inspect,
                session,
                schema,
            })
            .await;
        }
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

/// The session's configuration, owned so a message can name it from a spawned
/// task: a complete next-generation declaration. The policy names the one
/// catalogue entry; no `context` section is declared, so a tool result needs no
/// model input shape. (The window is then the Runtime default — CF-10; no test
/// here reads it.)
static MODEL_CONFIG: LazyLock<Map<String, Value>> = LazyLock::new(|| {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Main",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
        .as_object()
        .unwrap()
        .clone()
});

/// A message whose only borrow is the session id, so it can move into a task.
fn message<'a>(session: &'a str, id: &'a str) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id: session,
        // The public entry addresses the session: the main agent is located
        // inside the write transaction.
        agent_id: "",
        request_id: id,
        title: None,
        body: "question",
        config: &MODEL_CONFIG,
        metadata: None,
    }
}

impl Fixture {
    fn input<'a>(&'a self, id: &'a str) -> PreparedUserMessage<'a> {
        message(&self.session, id)
    }

    /// Open the Run on one ordinary message. The agent ends between steps.
    async fn start(&self) -> (LeaseToken, RunSnapshot) {
        let (located, scheduled) = self
            .peer
            .submit_pending_message(self.input("open"))
            .await
            .unwrap();
        assert_eq!(located, AGENT);
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the opening input is a new delivery, got {:?}",
            scheduled.admission
        );
        let lease = self
            .worker
            .acquire_lease(&self.session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .worker
            .open_run(&self.session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot)
    }

    async fn commit(
        &self,
        lease: &LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Result<RunCommitOutcome, StoreError> {
        self.worker
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &self.session,
                agent_id: AGENT,
                run_id: RUN,
                lease,
                expected,
                rows,
            })
            .await
    }

    /// A manual compaction request, admitted durably by the independent peer.
    /// A compaction request is an instruction that never enters the model
    /// input (CP-11), so it has a single shape.
    async fn admit_intent(&self, id: &str) {
        let (located, scheduled) = self
            .peer
            .submit_pending_compaction(self.input(id), PendingCompactionConfig::Config, None)
            .await
            .unwrap();
        assert_eq!(located, AGENT, "the main agent is located inside the write");
        let MessageAdmission::Delivered(_) = scheduled.admission
        else {
            panic!("expected a new manual admission");
        };
    }

    async fn facts(&mut self) -> Facts {
        let journal: Vec<(i64, String)> = query_as("SELECT seq, type FROM journal ORDER BY seq")
            .fetch_all(&mut self.inspect)
            .await
            .unwrap();
        let context: i64 = query_scalar("SELECT count(*) FROM view_context")
            .fetch_one(&mut self.inspect)
            .await
            .unwrap();
        let timeline: i64 = query_scalar("SELECT count(*) FROM view_timeline")
            .fetch_one(&mut self.inspect)
            .await
            .unwrap();
        type AgentRow = (
            String,
            Option<String>,
            i64,
            i64,
            i64,
            i64,
            Option<i64>,
            Option<i64>,
            Option<String>,
        );
        let agent: AgentRow = query_as(
            "SELECT status, run_id, step, rev, folded_through, compaction_count, compaction_intent_seq,
                    open_model_seq, last_outcome
               FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(&self.session)
        .bind(AGENT)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap();
        let lease: Vec<(String, bool)> = query_as(
            "SELECT token, expires_at > EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision
               FROM lease WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(&self.session)
        .bind(AGENT)
        .fetch_all(&mut self.inspect)
        .await
        .unwrap();
        let intents: Vec<String> = query_scalar(
            "SELECT request_id FROM inbox
              WHERE session_id = $1 AND agent_id = $2 AND kind = 'user_message' AND compaction_intent
              ORDER BY arrival",
        )
        .bind(&self.session)
        .bind(AGENT)
        .fetch_all(&mut self.inspect)
        .await
        .unwrap();
        Facts {
            journal,
            context,
            timeline,
            agent,
            lease,
            intents,
        }
    }

    async fn snapshot(&self, lease: &LeaseToken) -> RunSnapshot {
        self.peer
            .read_run_snapshot(&self.session, AGENT, RUN, lease)
            .await
            .unwrap()
    }
}

fn committed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a fresh commit");
    };
    version
}

/// What every refusal must leave behind: the exact prior facts, the exact
/// prior lease, and a Run whose committed version is still the one the refused
/// batch named. (An admission raises `rev` on its own, before the refusal, so
/// the committed revision is the one read from the fingerprint, not the one
/// from before the admission.)
async fn assert_refused_without_effect(
    fixture: &mut Fixture,
    lease: &LeaseToken,
    expected: RunVersion,
) {
    let before = fixture.facts().await;
    assert_eq!(before.agent.4, i64::try_from(expected.journal_seq).unwrap());
    assert!(before.agent.3 >= i64::try_from(expected.revision).unwrap());
    assert_eq!(before.lease.len(), 1);
    assert!(matches!(
        fixture
            .worker
            .lease_status(&fixture.session, AGENT, lease)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    let refused = fixture
        .commit(lease, expected, &text_close_batch("fast", "final answer"))
        .await;
    assert!(
        matches!(refused, Err(StoreError::PendingManualCompaction)),
        "{refused:?}"
    );
    assert_eq!(
        fixture.facts().await,
        before,
        "a refusal writes no fact and keeps the lease"
    );
    assert!(matches!(
        fixture
            .worker
            .lease_status(&fixture.session, AGENT, lease)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    // The Run still reads at the committed version: the refusal moved nothing.
    let snapshot = fixture.snapshot(lease).await.version;
    assert_eq!(snapshot.journal_seq, expected.journal_seq);
    assert_eq!(snapshot.revision, before.agent.3 as u64);
}

// @scenario step-close-batch@8d444be358451b7e
// @proves CP-13 C-03 C-02
#[tokio::test]
async fn postgres_text_close_refuses_a_durably_admitted_manual_compaction() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start().await;
        // The model call is in flight when the user asks for a compaction, so
        // the request is durably in the inbox before the final batch arrives.
        fixture.admit_intent("manual").await;
        assert_eq!(fixture.facts().await.intents, ["manual"]);
        assert_refused_without_effect(&mut fixture, &lease, opened.version).await;

        // The Runtime's fallback (C-03): the same reply goes the ordinary way.
        // The reply is recorded on its own, the request is read at the settled
        // step, and the Run then closes through the ordinary terminal batch.
        let settled = committed(
            fixture
                .commit(
                    &lease,
                    opened.version,
                    &[
                        row(RunRowKind::StepStarted, "slow-started", json!({})),
                        model_call("slow", "final answer", vec![]),
                    ],
                )
                .await
                .unwrap(),
        );
        assert_eq!(
            fixture.facts().await.intents,
            ["manual"],
            "the reply alone leaves the request pending"
        );
        let close = ordinary_close("slow");
        let before = fixture.facts().await;
        let refused = fixture.commit(&lease, settled, &close).await;
        assert!(matches!(refused, Err(StoreError::PendingManualCompaction)), "{refused:?}");
        assert_eq!(fixture.facts().await, before);

        let scope = CompactionScope {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &lease,
            expected: settled,
            step: 1,
        };
        let intake = fixture.worker.intake_compaction(scope, RunWriteGuard::unrestricted())
            .await.unwrap();
        let intent = intake.intent_through.expect("the settled step reads the request");
        assert_eq!(intake.version.journal_seq, intent);
        let refused = fixture.commit(&lease, intake.version, &close).await;
        assert!(matches!(refused, Err(StoreError::PendingManualCompaction)), "{refused:?}");
        let resolved = manual_compaction::resolve_manual_compaction(
            &fixture.worker,
            CompactionScope { expected: intake.version, ..scope },
            intent,
        ).await;
        let closed = committed(fixture.commit(&lease, resolved, &close).await.unwrap());
        assert_eq!(closed.journal_seq, resolved.journal_seq + 2);
        let after = fixture.facts().await;
        assert_eq!(
            after.agent.0, "idle",
            "the ordinary close still ends the Run"
        );
        assert!(
            after.lease.is_empty(),
            "the ordinary close releases the lease"
        );
        let kinds: Vec<&str> = after
            .journal
            .iter()
            .map(|(_, kind)| kind.as_str())
            .collect();
        assert_eq!(
            kinds,
            [
                "session.created",
                "run.started",
                "input.received",
                "step.started",
                "model.call",
                "input.received",
                "context.compaction",
                "step.ended",
                "run.ended",
            ],
            "the fallback order: reply, then the request and compaction, then the close"
        );
    })
    .await;
}

// @proves CP-13 C-03
#[tokio::test]
async fn postgres_text_close_refuses_a_manual_compaction_read_into_the_run() {
    isolated(|mut fixture| async move {
        let (lease, _) = fixture.start().await;
        fixture.admit_intent("manual").await;
        // The request was read at `before_model`; the compaction has not
        // produced its outcome, so the intent is still open in the Run.
        let intake = fixture
            .worker
            .intake_step(&fixture.session, AGENT, RUN, &lease)
            .await
            .unwrap();
        let intent = intake
            .intent_through
            .expect("the boundary read takes the request");
        let before = fixture.facts().await;
        assert!(before.intents.is_empty(), "the request left the inbox");
        assert_eq!(
            before.agent.6,
            Some(i64::try_from(intent).unwrap()),
            "and is open in the Run"
        );

        assert_refused_without_effect(&mut fixture, &lease, intake.version).await;
        let after = fixture.facts().await;
        assert_eq!(
            after.agent.6, before.agent.6,
            "the refusal does not clear the open intent"
        );
    })
    .await;
}

// @proves C-03 C-02
#[tokio::test]
async fn postgres_text_close_commits_without_a_pending_manual_compaction() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start().await;
        let closed = committed(
            fixture
                .commit(
                    &lease,
                    opened.version,
                    &text_close_batch("fast", "final answer"),
                )
                .await
                .unwrap(),
        );
        assert_eq!(closed.journal_seq, opened.version.journal_seq + 4);
        assert_eq!(closed.revision, opened.version.revision + 1);
        let after = fixture.facts().await;
        let kinds: Vec<&str> = after
            .journal
            .iter()
            .map(|(_, kind)| kind.as_str())
            .collect();
        assert_eq!(
            kinds,
            [
                "session.created",
                "run.started",
                "input.received",
                "step.started",
                "model.call",
                "step.ended",
                "run.ended"
            ]
        );
        assert_eq!(after.agent.0, "idle");
        // The ended Run stays named on the agent; only the status and outcome move.
        assert_eq!(after.agent.1.as_deref(), Some(RUN));
        assert_eq!(after.agent.8.as_deref(), Some("completed"));
        assert!(
            after.lease.is_empty(),
            "the terminal batch releases the lease in the same transaction"
        );
        assert!(matches!(
            fixture
                .worker
                .lease_status(&fixture.session, AGENT, &lease)
                .await
                .unwrap(),
            LeaseStatus::Lost
        ));

        // An exact retry of the committed batch stays a replay (C-02), even once
        // a new manual request is waiting for the next Run.
        fixture.admit_intent("next-run").await;
        let again = fixture
            .commit(
                &lease,
                opened.version,
                &text_close_batch("fast", "final answer"),
            )
            .await
            .unwrap();
        let RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt { version, .. },
        } = again
        else {
            panic!("the same batch replays exactly")
        };
        assert_eq!(version, closed);
        assert_eq!(
            fixture.facts().await.intents,
            ["next-run"],
            "the replay does not consume the request"
        );
    })
    .await;
}

// @proves C-03 C-05 CP-13
#[tokio::test]
async fn postgres_tooled_close_refuses_a_pending_manual_compaction() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start().await;
        let calls = vec![json!({"id": "close-tool", "name": "fixture", "arguments": {}})];
        let open = committed(
            fixture
                .commit(
                    &lease,
                    opened.version,
                    &[
                        row(RunRowKind::StepStarted, "started", json!({})),
                        model_call("close", "answer", calls),
                    ],
                )
                .await
                .unwrap(),
        );
        fixture.admit_intent("manual").await;
        let before = fixture.facts().await;
        let refused = fixture.commit(&lease, open, &tooled_close("close")).await;
        assert!(matches!(refused, Err(StoreError::PendingManualCompaction)), "{refused:?}");
        assert_eq!(fixture.facts().await, before);
    })
    .await;
}

// @proves C-03 CP-13
#[tokio::test]
async fn postgres_step_end_and_unsuccessful_terminal_allow_a_pending_manual_compaction() {
    for (outcome, reason) in [("failed", "failed"), ("interrupted", "user_stopped")] {
        isolated(move |mut fixture| async move {
            let (lease, opened) = fixture.start().await;
            let settled = committed(
                fixture
                    .commit(
                        &lease,
                        opened.version,
                        &[
                            row(RunRowKind::StepStarted, "started", json!({})),
                            model_call("late", "answer", vec![]),
                        ],
                    )
                    .await
                    .unwrap(),
            );
            fixture.admit_intent("manual").await;
            let stepped = committed(
                fixture
                    .commit(
                        &lease,
                        settled,
                        &[row(
                            RunRowKind::StepEnded,
                            "step-end",
                            json!({"outcome": "completed"}),
                        )],
                    )
                    .await
                    .unwrap(),
            );
            let before = fixture.facts().await;
            assert_eq!(before.agent.0, "running");
            assert_eq!(before.intents, ["manual"]);
            let refused = fixture.commit(&lease, stepped, &[batch::run_ended("late")]).await;
            assert!(matches!(refused, Err(StoreError::PendingManualCompaction)), "{refused:?}");
            assert_eq!(fixture.facts().await, before);

            let terminal = row(RunRowKind::RunEnded, "terminal", json!({
                "outcome": outcome, "stop_reason": {"kind": reason, "text": "fixture terminal"},
                "message": {"role": "system_reminder", "kind": "fixture", "content": "fixture terminal"},
            }));
            let closed = committed(fixture.commit(&lease, stepped, &[terminal]).await.unwrap());
            assert_eq!(closed.journal_seq, stepped.journal_seq + 1);
            let after = fixture.facts().await;
            assert_eq!(after.agent.0, "idle");
            assert!(
                after.lease.is_empty(),
                "the terminal releases the lease"
            );
            assert_eq!(after.agent.8.as_deref(), Some(outcome));
            assert_eq!(after.intents, ["manual"]);
        })
        .await;
    }
}

#[tokio::test]
async fn postgres_terminal_only_failure_closes_and_replays_an_open_step() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start().await;
        let pending_tool = json!({"id": "read", "name": "Read", "arguments": {}});
        let open = committed(fixture.commit(&lease, opened.version, &[
            row(RunRowKind::StepStarted, "started", json!({})),
            model_call("answer", "answer", vec![pending_tool]),
        ]).await.unwrap());
        fixture.admit_intent("manual").await;
        let failed = [row(RunRowKind::RunEnded, "failed", json!({
            "outcome": "failed", "stop_reason": {"kind": "failed", "text": "fixture failure"},
            "message": {"role": "system_reminder", "kind": "run_failed", "content": "fixture failure"},
        }))];
        let before = fixture.facts().await;
        let refused = fixture.commit(&lease, open, &failed).await;
        assert!(matches!(refused, Err(StoreError::RequestConflict)), "{refused:?}");
        assert_eq!(fixture.facts().await, before);
        let tool = row(RunRowKind::ToolEnded, "read-result", json!({
            "call_id": "read", "name": "Read", "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": "read", "content": "done"},
        }));
        let dispatch = row(RunRowKind::ToolDispatched, "read-dispatch", json!({"call_id": "read", "arguments": {}, "allow_basis": {}}));
        let settled = committed(fixture.commit(&lease, open, &[dispatch, tool]).await.unwrap());
        let version = committed(fixture.commit(&lease, settled, &failed).await.unwrap());
        let after = fixture.facts().await;
        assert_eq!(version.journal_seq, settled.journal_seq + 2);
        assert_eq!(after.journal.iter().rev().take(2).map(|(_, kind)| kind.as_str()).collect::<Vec<_>>(), ["run.ended", "step.ended"]);
        assert_eq!(after.agent.0, "idle");
        assert_eq!(after.agent.7, None);
        assert_eq!(after.agent.8.as_deref(), Some("failed"));
        assert!(after.lease.is_empty());
        assert_eq!(after.intents, ["manual"]);

        let RunCommitOutcome::AlreadyCommitted { receipt } = fixture.commit(&lease, settled, &failed).await.unwrap() else {
            panic!("terminal retry must return its original receipt");
        };
        let request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: AGENT,
            run_id: RUN, lease: &lease, expected: settled, rows: &failed,
        };
        assert_eq!(fixture.peer.confirm_run_commit(request).await.unwrap(), Some(receipt));
        let mut changed = failed;
        changed[0].content.insert("stop_reason".into(), json!({"kind": "failed", "text": "other"}));
        assert!(matches!(fixture.commit(&lease, settled, &changed).await, Err(StoreError::RequestConflict)));
        assert_eq!(fixture.facts().await, after);
    }).await;
}

// The session write lock serializes the final batch with a manual admission.
// A third party holds that lock, one writer queues on it, then the other, so
// releasing the lock hands it over in a known order while both were really
// concurrent. `admission_first` picks which writer queued first.
async fn text_close_races_manual_admission(admission_first: bool) {
    isolated(move |mut fixture| async move {
        let (lease, opened) = fixture.start().await;
        let before = fixture.facts().await;
        let batch = text_close_batch("fast", "final answer");
        let worker = fixture.worker.clone();
        let peer = fixture.peer.clone();
        let (batch_session, batch_lease) = (fixture.session.clone(), lease.clone());
        let intent_session = fixture.session.clone();
        let (session_for_lock, schema) = (fixture.session.clone(), fixture.schema.clone());
        let mut hold = fixture.inspect.begin().await.unwrap();
        query("SELECT pg_catalog.pg_advisory_xact_lock(7712002, pg_catalog.hashtext($1))")
            .bind(format!("{schema}:{session_for_lock}"))
            .fetch_one(&mut *hold)
            .await
            .unwrap();
        // Each task owns the session id its request borrows.
        let closing = async move {
            worker
                .commit_run(RunCommit {
                    product_id: PRODUCT.product_id,
                    session_id: &batch_session,
                    agent_id: AGENT,
                    run_id: RUN,
                    lease: &batch_lease,
                    expected: opened.version,
                    rows: &batch,
                })
                .await
        };
        let admitting = async move {
            let (located, scheduled) = peer
                .submit_pending_compaction(message(&intent_session, "manual"), PendingCompactionConfig::Config, None)
                .await?;
            assert_eq!(located, AGENT, "the main agent is located inside the write");
            Ok::<ScheduledAdmission, StoreError>(scheduled)
        };
        // Each writer queues on the advisory lock in turn. Releasing the third
        // party's lock then hands it over in that order.
        let (closed, admitted) = if admission_first {
            let admitting = tokio::spawn(admitting);
            queued_on_session_lock(&mut hold, &schema, 1)
                .await
                .expect("the admission must queue on the session lock");
            let closing = tokio::spawn(closing);
            queued_on_session_lock(&mut hold, &schema, 2)
                .await
                .expect("the final batch must queue behind the admission");
            hold.commit().await.unwrap();
            (closing.await.unwrap(), admitting.await.unwrap().unwrap())
        } else {
            let closing = tokio::spawn(closing);
            queued_on_session_lock(&mut hold, &schema, 1)
                .await
                .expect("the final batch must queue on the session lock");
            let admitting = tokio::spawn(admitting);
            queued_on_session_lock(&mut hold, &schema, 2)
                .await
                .expect("the admission must queue behind the final batch");
            hold.commit().await.unwrap();
            (closing.await.unwrap(), admitting.await.unwrap().unwrap())
        };
        assert!(
            matches!(admitted.admission, MessageAdmission::Delivered(_)),
            "the admission itself always lands"
        );
        let after = fixture.facts().await;
        if admission_first {
            // The request was durable before the gate read: it refused.
            assert!(
                matches!(closed, Err(StoreError::PendingManualCompaction)),
                "an admission that queued first must be seen: {closed:?}"
            );
            assert_eq!(after.journal, before.journal, "a refusal writes no fact");
            // The admission raised `rev` on its own; nothing else moved.
            let mut raised = before.agent.clone();
            raised.3 += 1;
            assert_eq!(after.agent, raised);
            assert_eq!(after.context, before.context);
            assert_eq!(after.timeline, before.timeline);
            assert_eq!(after.lease.len(), 1, "a refusal keeps the lease");
            assert_eq!(after.intents, ["manual"], "the request stays pending");
        } else {
            // The Run ended before the request was admitted. The request is
            // still in the inbox for the next Run; it is never swallowed.
            let version = committed(closed.unwrap());
            assert_eq!(version.journal_seq, opened.version.journal_seq + 4);
            assert_eq!(after.agent.0, "idle");
            assert!(
                after.lease.is_empty(),
                "the terminal batch released the lease"
            );
            assert_eq!(after.intents, ["manual"], "the request stays pending");
        }
    })
    .await;
}

// @proves CP-13 C-03
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_text_close_sees_a_manual_admission_that_queued_first() {
    text_close_races_manual_admission(true).await;
}

// @proves C-03
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_text_close_that_queued_first_leaves_the_manual_request_pending() {
    text_close_races_manual_admission(false).await;
}

/// Poll until exactly `want` provider connections wait on this schema's session
/// advisory lock. The polling runs on the third party's own connection.
async fn queued_on_session_lock(
    hold: &mut Transaction<'_, Postgres>,
    schema: &str,
    want: i64,
) -> Result<(), ()> {
    timeout(BUDGET, async {
        loop {
            query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                .execute(&mut **hold)
                .await
                .unwrap();
            let waiting: i64 = query_scalar(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity
                  WHERE application_name LIKE $1 AND wait_event_type = 'Lock'",
            )
            .bind(format!("{schema}-%"))
            .fetch_one(&mut **hold)
            .await
            .unwrap();
            if waiting == want {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or(Err(()))
}
