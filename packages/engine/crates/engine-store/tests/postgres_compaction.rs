#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget,
        CompactionArchive, CompactionHookNote, CompactionOperation, CompactionOutcome,
        CompactionResult, CompactionScope, CompactionStore, CompactionTrigger, ContextCoordinate,
        CreateSessionWithBackground, CreationBackground, LeaseStatus, LeaseStore, LeaseToken,
        MessageAdmission, NewSession, OpenedRunKind, PendingCompactionConfig, ScheduledAdmissionStore,
        PreparedUserMessage, ProductSource, ReactiveCompaction, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunSnapshot, RunVersion,
        RunWriteGuard, SessionAdmission, StopAgent, StopOutcome, StopStore, StoreError,
        compaction::CompactionInput,
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::timeout;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "compaction-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "compaction-run";

struct Fixture {
    worker: PostgresProvider,
    peer: PostgresProvider,
    inspect: PgConnection,
    session: String,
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
    let schema = format!("compaction_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget)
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
        test(Fixture { worker, peer, inspect, session }).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

impl Fixture {
    fn input<'a>(
        &'a self,
        id: &'a str,
        body: &'a str,
        config: &'a Value,
    ) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: "",
            request_id: id,
            title: None,
            body,
            config: config.as_object().unwrap(),
            metadata: None,
        }
    }

    async fn start(&self) -> (LeaseToken, RunSnapshot) {
        let config = json!({
            "models": [{
                "id": "initial", "name": "fixture-model", "provider": "openai-responses",
                "base_url": "http://127.0.0.1:9/v1",
            }],
            "agent": {
                "name": "assistant", "label": "Fixture",
                "model_policy": {"model_id": "initial"}, "tools": ["Read"],
            },
            "permission": {"preset": "readonly"},
        });
        for (id, body) in [("old", "old\0context"), ("retained", "retained\0context")] {
            let (located, scheduled) = self.worker
                .submit_pending_message(self.input(id, body, &config))
                .await
                .unwrap();
            assert_eq!(located, AGENT);
            assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
        }
        let lease = self
            .worker
            .acquire_lease(&self.session, AGENT, "first")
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
        assert_eq!(opened.snapshot.context.len(), 2);
        (lease, opened.snapshot)
    }

    async fn snapshot(&self, lease: &LeaseToken) -> RunSnapshot {
        self.peer
            .read_run_snapshot(&self.session, AGENT, RUN, lease)
            .await
            .unwrap()
    }

    async fn step(
        &self,
        lease: &LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self
            .worker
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
            .unwrap()
        else {
            panic!("fixture must append a fresh commit");
        };
        version
    }
}

fn scope<'a>(session: &'a str, lease: &'a LeaseToken, expected: RunVersion, step: u64) -> CompactionScope<'a> {
    CompactionScope { product_id: PRODUCT.product_id, session_id: session, agent_id: AGENT, run_id: RUN, lease, expected, step }
}

fn operation(
    step: u64,
    ordinal: u64,
    trigger: CompactionTrigger,
    intent_through: Option<u64>,
) -> CompactionOperation {
    CompactionOperation {
        operation_id: format!("{RUN}:{step}:{ordinal}"),
        trigger,
        intent_through,
        hook_notes: vec![CompactionHookNote {
            id: "fixture-note".into(),
            text: "remember\0this".into(),
        }],
        hook_applied: Vec::new(),
    }
}

fn completed(cut: ContextCoordinate, summary: &str) -> CompactionResult {
    CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut,
        summary: summary.into(),
        message: json!({"role":"system-reminder", "kind":"context_compacted",
            "title":"Context compacted", "content":"Read /.anywhere/compaction/fixture.md"}),
        archive: CompactionArchive {
            device_id: "fixture-device".into(),
            path: "/.anywhere/compaction/fixture.md".into(),
        },
        model: Some("fixture-model".into()),
        usage: Some(json!({"prompt_tokens":20,"completion_tokens":5})),
    }
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn guard() -> RunWriteGuard {
    RunWriteGuard::unrestricted()
}

// @proves R-01 CP-09 CP-12
#[tokio::test]
async fn postgres_recovery_rejects_compaction_outside_the_claimed_journal() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start().await;
        let head = i64::try_from(opened.version.journal_seq).unwrap();
        for (intent, count, rewind) in [
            (Some(head + 1), 0, None),
            (None, head + 1, None),
            (None, 0, Some(head + 1)),
        ] {
            let updated = query("UPDATE view_agent SET compaction_intent_seq=$1, compaction_count=$2,
                    rewind_seq=$3 WHERE product_id=$4 AND session_id=$5 AND agent_id=$6")
                .bind(intent).bind(count).bind(rewind).bind(PRODUCT.product_id)
                .bind(&fixture.session).bind(AGENT).execute(&mut fixture.inspect).await.unwrap();
            assert_eq!(updated.rows_affected(), 1);
            assert!(matches!(fixture.peer.read_run_snapshot(&fixture.session, AGENT, RUN, &lease).await,
                Err(StoreError::InconsistentState)));
            assert!(matches!(fixture.worker.open_run(&fixture.session, AGENT, "new-run", &lease).await,
                Err(StoreError::InconsistentState)));
        }
        query("UPDATE view_agent SET rewind_seq=NULL WHERE product_id=$1 AND session_id=$2 AND agent_id=$3")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).execute(&mut fixture.inspect).await.unwrap();
        let resumed = fixture.worker.open_run(&fixture.session, AGENT, "new-run", &lease).await.unwrap().unwrap();
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.run_id, RUN);
        assert_eq!(resumed.snapshot.version, opened.version);
        assert_eq!(resumed.snapshot.compaction, opened.compaction);
        assert_eq!(resumed.snapshot.context, opened.context);
    }).await;
}

#[tokio::test]
async fn postgres_reads_the_current_compaction_request_after_lease_takeover() {
    isolated(|mut fixture| async move {
        let (lease, _) = fixture.start().await;
        let instruction = "Keep the exact\ninstruction.";
        fixture.peer.submit_pending_compaction(
            fixture.input("manual", "", &json!({})),
            PendingCompactionConfig::Inherited,
            Some(instruction),
        ).await.unwrap();
        let intake = fixture.worker.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        let intent = intake.intent_through.unwrap();
        let original = scope(&fixture.session, &lease, intake.version, 0);
        let explicit = CompactionInput::Explicit { request_id: "manual".into(), instruction: Some(instruction.into()) };
        assert_eq!(
            fixture.worker.read_compaction_input(original, intent).await.unwrap(),
            explicit,
        );

        let input_seq = i64::try_from(intent).unwrap();
        let (original_content, original_digest): (String, String) = query_as(
            "SELECT content, content_digest FROM journal
             WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND seq = $4",
        )
        .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(input_seq)
        .fetch_one(&mut fixture.inspect).await.unwrap();
        let changed = json!({"request_id":"other","input":{"kind":"compact","instruction":"other"}}).to_string();
        assert_eq!(query("UPDATE journal SET content = $1,
                         content_digest = left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 16)
                         WHERE product_id = $2 AND session_id = $3 AND agent_id = $4 AND seq = $5")
            .bind(changed).bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
            .bind(input_seq).execute(&mut fixture.inspect).await.unwrap().rows_affected(), 1);
        assert_eq!(fixture.worker.read_compaction_input(original, intent).await.unwrap(), explicit);

        assert!(matches!(fixture.worker.read_compaction_input(original, intent - 1).await, Err(StoreError::RequestConflict)));
        for invalid in [CompactionScope { run_id: "other-run", ..original }, CompactionScope { step: 1, ..original }] {
            assert!(matches!(fixture.worker.read_compaction_input(invalid, intent).await, Err(StoreError::RequestConflict)));
        }
        for invalid in [CompactionScope { product_id: "other-product", ..original },
                        CompactionScope { session_id: "other-session", ..original },
                        CompactionScope { agent_id: "other-agent", ..original }] {
            assert!(matches!(fixture.worker.read_compaction_input(invalid, intent).await, Err(StoreError::LeaseDenied)));
        }

        query("UPDATE lease SET expires_at = 0").execute(&mut fixture.inspect).await.unwrap();
        let takeover = fixture.peer.acquire_lease(&fixture.session, AGENT, "takeover").await.unwrap().unwrap().token;
        assert!(matches!(fixture.worker.read_compaction_input(original, intent).await, Err(StoreError::LeaseDenied)));
        let resumed = CompactionScope { lease: &takeover, ..original };
        assert_eq!(fixture.peer.read_compaction_input(resumed, intent).await.unwrap(), explicit);

        let operation = operation(0, 1, CompactionTrigger::Manual, Some(intent));
        fixture.peer.begin_compaction(resumed, &operation, guard()).await.unwrap();
        let result = CompactionResult::Failed {
            reason: "device unavailable".into(),
            model: None,
            usage: None,
        };
        let receipt = fixture.peer.commit_compaction(resumed, &operation, &result, guard()).await.unwrap();
        assert_eq!(
            fixture.worker.confirm_compaction(original, &operation, &result).await.unwrap(),
            Some(receipt.version),
        );
        let content: String = query_scalar(
            "SELECT content FROM journal
             WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND seq = $4",
        )
        .bind(PRODUCT.product_id)
        .bind(&fixture.session)
        .bind(AGENT)
        .bind(i64::try_from(receipt.version.journal_seq).unwrap())
        .fetch_one(&mut fixture.inspect).await.unwrap();
        let content: Value = serde_json::from_str(&content).unwrap();
        assert_eq!(content["request_id"], "manual");

        query("UPDATE journal SET content = $1, content_digest = $2
               WHERE product_id = $3 AND session_id = $4 AND agent_id = $5 AND seq = $6")
            .bind(original_content).bind(original_digest).bind(PRODUCT.product_id)
            .bind(&fixture.session).bind(AGENT).bind(input_seq)
            .execute(&mut fixture.inspect).await.unwrap();
        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.peer.archive_current(ArchiveSession {
            target, retention_seconds: 120.0, close_active: true, holder: "archive",
        }, "archive-manual").await.unwrap();
        assert!(matches!(
            fixture.worker.confirm_compaction(original, &operation, &result).await,
            Err(StoreError::SessionArchived)
        ));
        fixture.peer.restore_current(target, "restore-manual").await.unwrap();
        let mut journal_lock = fixture.inspect.begin().await.unwrap();
        journal_lock.execute("LOCK TABLE journal IN ACCESS EXCLUSIVE MODE").await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), fixture.worker.confirm_compaction(original, &operation, &result))
                .await.unwrap().unwrap(),
            Some(receipt.version),
        );
        journal_lock.rollback().await.unwrap();
    }).await;
}

// @proves CP-09 R-01 L-05
#[tokio::test]
async fn postgres_release_keeps_a_registered_compaction_for_the_takeover() {
    // CP-09: a Run that ends while it holds a registered compaction hands the
    // operation to its successor. Releasing the credential expires the claim
    // and leaves the lease row with its registration. The registration names
    // its producer, so the successor does not confirm it as its own; the
    // successor consumes it on the Stop path, which owns the replacement
    // lease and reads the declaration the row kept.
    isolated(|mut fixture| async move {
        let (lease, initial) = fixture.start().await;
        let original = scope(&fixture.session, &lease, initial.version, 0);
        let operation = operation(0, 1, CompactionTrigger::Predictive, None);
        fixture.worker.begin_compaction(original, &operation, guard()).await.unwrap();
        assert!(fixture.worker.confirm_compaction_started(original, &operation).await.unwrap());

        assert!(
            fixture.worker.release_lease(&fixture.session, AGENT, &lease).await.unwrap(),
            "the holder releases a registered claim"
        );
        assert!(!fixture.worker.release_lease(&fixture.session, AGENT, &lease).await.unwrap());
        let registration: Option<Option<String>> = query_scalar(
            "SELECT compaction FROM lease WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
        )
        .bind(&fixture.session).bind(AGENT).bind(PRODUCT.product_id)
        .fetch_optional(&mut fixture.inspect).await.unwrap();
        assert!(
            registration.is_some_and(|value| value.is_some()),
            "the lease row keeps the registration for the takeover"
        );
        assert!(matches!(
            fixture.worker.lease_status(&fixture.session, AGENT, &lease).await.unwrap(),
            LeaseStatus::Lost
        ));

        let takeover = fixture.peer.acquire_lease(&fixture.session, AGENT, "takeover").await.unwrap().unwrap().token;
        let resumed = CompactionScope { lease: &takeover, ..original };
        // The registration names the producer that declared it: the successor
        // is not that producer, and reading it as its own answers `false`.
        assert!(!fixture.peer.confirm_compaction_started(resumed, &operation).await.unwrap());
        // The Stop path owns the replacement lease and consumes the handover
        // the release left on the row.
        let outcome = fixture.peer.stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: AGENT,
            holder: "stopper",
        }).await.unwrap();
        assert!(matches!(outcome, StopOutcome::Accepted { .. }), "{outcome:?}");
        // The Stop consumed the handover: no lease row still carries a
        // registration (the row is either cleared with the Run's end, or
        // released and deleted once it carried nothing).
        // The Stop consumed the handover itself: it committed the interrupted
        // outcome of the registered operation and cleared the registration
        // (`interrupt_compaction_for_stop`). A Stop that merely ended the Run
        // would leave neither the interrupted fact nor clear the row.
        let contents: Vec<String> = query_scalar(
            "SELECT content FROM journal
             WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND run_id = $4
               AND type = 'context.compaction'
             ORDER BY seq",
        )
        .bind(&fixture.session).bind(AGENT).bind(PRODUCT.product_id).bind(RUN)
        .fetch_all(&mut fixture.inspect).await.unwrap();
        let interrupted: Vec<Value> = contents.iter()
            .map(|content| serde_json::from_str(content).unwrap())
            .collect();
        assert_eq!(interrupted.len(), 1, "exactly one compaction outcome: {interrupted:?}");
        assert_eq!(interrupted[0]["outcome"], "interrupted");
        assert_eq!(interrupted[0]["operation_id"], operation.operation_id, "the handed-over operation");
        // The registration is cleared; the Run's release then deleted the row.
        let registered: i64 = query_scalar(
            "SELECT count(*) FROM lease
             WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND compaction IS NOT NULL",
        )
        .bind(&fixture.session).bind(AGENT).bind(PRODUCT.product_id)
        .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(registered, 0, "no lease row still carries the registration");
        let rows: i64 = query_scalar(
            "SELECT count(*) FROM lease WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
        )
        .bind(&fixture.session).bind(AGENT).bind(PRODUCT.product_id)
        .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(rows, 0, "the Run's release deleted the row once it carried nothing");
    }).await;
}

#[tokio::test]
async fn postgres_compaction_confirmation_uses_the_subjects_predecessor() {
    isolated(async |mut fixture| {
        let (lease, initial) = fixture.start().await;
        let original = scope(&fixture.session, &lease, initial.version, 0);
        let operation = operation(0, 1, CompactionTrigger::Predictive, None);
        let result = completed(initial.context_coordinates[1], "fixture summary");
        fixture.worker.begin_compaction(original, &operation, guard()).await.unwrap();
        let other_seq = i64::try_from(original.expected.journal_seq + 1).unwrap();
        let mut fixture_write = fixture.inspect.begin().await.unwrap();
        assert_eq!(query("UPDATE view_agent SET journal_head = $1
                           WHERE product_id = $2 AND session_id = $3 AND agent_id = $4")
            .bind(other_seq).bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
            .execute(&mut *fixture_write).await.unwrap().rows_affected(), 1);
        assert_eq!(query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
                           SELECT session_id, 'other-agent', $1, type, occurred_at, format_version, content, content_digest, product_id
                           FROM journal WHERE session_id = $2 AND agent_id = $3 AND seq = 1")
            .bind(other_seq).bind(&fixture.session).bind(AGENT)
            .execute(&mut *fixture_write).await.unwrap().rows_affected(), 1);
        fixture_write.commit().await.unwrap();

        let receipt = fixture.worker.commit_compaction(original, &operation, &result, guard()).await.unwrap();
        assert!(initial.archive_directory_known_empty);
        assert!(!fixture.snapshot(&lease).await.archive_directory_known_empty);
        let archives = fixture.peer.read_compaction_archives(PRODUCT.product_id, &fixture.session, AGENT, RUN, 50).await.unwrap().entries;
        assert_eq!(archives.len(), 1);
        assert_eq!(archives[0].archive_name, "Fixture compaction");
        assert_eq!(archives[0].archive_uri, "file://fixture-device/.anywhere/compaction/fixture.md");
        assert!(archives[0].occurred_at > 0.0);
        let version = receipt.version;
        assert_eq!(version.journal_seq, original.expected.journal_seq + 2);
        assert_eq!(fixture.peer.confirm_compaction(original, &operation, &result).await.unwrap(), Some(version));
        let wrong = CompactionScope {
            expected: RunVersion { journal_seq: version.journal_seq - 1, ..original.expected },
            ..original
        };
        assert!(matches!(fixture.peer.confirm_compaction(wrong, &operation, &result).await,
            Err(StoreError::RequestConflict)));
    }).await;
}

#[tokio::test]
async fn postgres_compaction_cut_keeps_a_tool_call_with_its_result() {
    isolated(|fixture| async move {
        let (lease, initial) = fixture.start().await;
        let model = row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "tool request",
                    "tool_calls": [{"id": "fixture-tool", "name": "test", "arguments": {}}]},
            }),
        );
        let version = fixture
            .step(&lease, initial.version, &[
                row(RunRowKind::StepStarted, "started", json!({})),
                model,
                row(RunRowKind::ToolDispatched, "dispatch", json!({
                    "call_id": "fixture-tool", "arguments": {}, "allow_basis": {},
                })),
                row(RunRowKind::ToolEnded, "result", json!({
                    "call_id": "fixture-tool", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "fixture-tool", "content": "tool result\0"},
                })),
                row(RunRowKind::StepEnded, "ended", json!({"outcome": "completed"})),
            ])
            .await;
        let before = fixture.snapshot(&lease).await;
        let positions: Vec<_> = before.context_coordinates[2..].to_vec();
        let [call, result] = positions.as_slice() else { panic!("expected one call and one result"); };
        let current = scope(&fixture.session, &lease, version, 1);
        let op = operation(1, 1, CompactionTrigger::Predictive, None);
        fixture.worker.begin_compaction(current, &op, guard()).await.unwrap();
        let split = completed(*result, "would separate call and result");
        assert!(matches!(fixture.worker.commit_compaction(current, &op, &split, guard()).await,
            Err(StoreError::RequestConflict)));
        assert!(fixture.peer.confirm_compaction_started(current, &op).await.unwrap());
        let valid = completed(*call, "keeps call and result together");
        let receipt = fixture.worker.commit_compaction(current, &op, &valid, guard()).await.unwrap();
        assert_eq!(receipt.projection.unwrap().retained, positions);
    }).await;
}

#[tokio::test]
async fn postgres_compaction_failed_reactive_outcome_preserves_context() {
    isolated(|fixture| async move {
        let (lease, initial) = fixture.start().await;
        let overflow = fixture.step(&lease, initial.version, &[
            row(RunRowKind::StepStarted, "started", json!({})),
            row(RunRowKind::ModelCall, "overflow", json!({
                "outcome":"failed", "attempts":1, "retries":[], "failure_kind":"context_overflow",
            })),
            row(RunRowKind::StepEnded, "ended", json!({"outcome":"failed","reason":"too much input"})),
        ]).await;
        let before = fixture.snapshot(&lease).await;
        assert_eq!(before.compaction.reactive, ReactiveCompaction::Pending { step: 1 });
        let current = scope(&fixture.session, &lease, overflow, 1);
        let op = operation(1, 1, CompactionTrigger::Reactive, None);
        fixture.worker.begin_compaction(current, &op, guard()).await.unwrap();
        let failed = CompactionResult::Failed { reason: "device unavailable".into(), model: None, usage: None };
        let receipt = fixture.worker.commit_compaction(current, &op, &failed, guard()).await.unwrap();
        assert!(receipt.projection.is_none());
        assert_eq!(receipt.state.reactive, ReactiveCompaction::Finished { step: 1, outcome: CompactionOutcome::Failed });
        assert_eq!(fixture.peer.confirm_compaction(current, &op, &failed).await.unwrap(), Some(receipt.version));
        let after = fixture.snapshot(&lease).await;
        assert_eq!(after.context, before.context);
        assert_eq!(after.context_coordinates, before.context_coordinates);
        assert_eq!(after.compaction, receipt.state);
    }).await;
}
