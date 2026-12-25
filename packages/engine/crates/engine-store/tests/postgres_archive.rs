#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, io::Read, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, ChildDispatch,
        CreateSessionWithBackground, CreationBackground,
        ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect, DeliveryKind,
        ForkOutcome, LeaseStatus, LeaseStore, LeaseToken, MessageAdmission, NewSession,
        OpenedRun, PreparedUserMessage, ProductSource, QueueSubagentStop, RewindForkStore, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, SessionFork, StoreError, ToolDelivery, ToolDeliveryAction,
        WakeLookup, WakeStore, child_agent_id_for, delivery_id_for,
    },
};
use flate2::bufread::GzDecoder;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::{sleep, timeout};

#[path = "support/archive_compaction.rs"]
mod archive_compaction;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "archive-fixture",
    product_auth_version: 2,
    product_key_version: 3,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const CHILD: &str = "z-child";
const RUN: &str = "main-run";
const CHILD_RUN: &str = "child-run";
const START_TITLE: &str = "start\0中文";
const PENDING_TITLE: &str = "pending\0标题";
const PENDING_BODY: &str = "body\0内容";

struct Fixture {
    worker: PostgresProvider,
    archiver: PostgresProvider,
    inspect: PgConnection,
    session: String,
    worker_name: String,
    archiver_name: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("isolated PostgreSQL test DSN required")
        .parse()
        .expect("invalid PostgreSQL test DSN");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("archive_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let worker_name = format!("{schema}-worker");
    let archiver_name = format!("{schema}-archive");
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let worker = PostgresProvider::connect(
            scoped.clone().application_name(&worker_name), NonZeroU32::MIN, budget,
        ).await.unwrap();
        worker.initialize_schema().await.unwrap();
        let archiver = PostgresProvider::connect(
            scoped.clone().application_name(&archiver_name), NonZeroU32::MIN, budget,
        ).await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
               SELECT id, id, 'fixture', '2026-01-01T00:00:00Z', 2, 3 FROM unnest($1::text[]) AS id")
            .bind([PRODUCT.product_id, "other-product"].as_slice())
            .execute(&mut inspect).await.unwrap();
        let session = create(&worker).await;
        test(Fixture { worker, archiver, inspect, session, worker_name, archiver_name }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

async fn create(provider: &PostgresProvider) -> String {
    let SessionAdmission::Created(session) = provider
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create",
                main_agent_id: AGENT,
                metadata: json!({"tags": ["archive-fixture"]}).as_object(),
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fixture must create a session");
    };
    session
}

impl Fixture {
    async fn archive_blocks(&mut self) -> Vec<(String, Option<f64>, Option<Vec<u8>>)> {
        query_as("SELECT agent_id, retention_until, payload FROM archive_block
                  WHERE session_id = $1 ORDER BY agent_id")
            .bind(&self.session)
            .fetch_all(&mut self.inspect)
            .await
            .unwrap()
    }

    fn target(&self) -> ArchiveTarget<'_> {
        ArchiveTarget {
            product: PRODUCT,
            session_id: &self.session,
        }
    }

    fn request(&self, close_active: bool, retention_seconds: f64) -> ArchiveSession<'_> {
        ArchiveSession {
            target: self.target(),
            close_active,
            retention_seconds,
            holder: "archive-node",
        }
    }

    fn other_owner(&self) -> ArchiveTarget<'_> {
        ArchiveTarget {
            product: ProductSource {
                product_id: "other-product",
                ..PRODUCT
            },
            ..self.target()
        }
    }

    async fn send(&self, id: &str, title: &str, body: &str, config: Value) -> (i64, f64) {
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
        declaration.as_object_mut().unwrap().extend(config.as_object().unwrap().clone());
        let (located, scheduled) = self
            .worker
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: id,
                title: Some(title),
                body,
                config: declaration.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(located, AGENT);
        let MessageAdmission::Delivered(receipt) = scheduled.admission else {
            panic!("fixture must deliver a new message");
        };
        (receipt.arrival, receipt.received_at)
    }

    async fn claim(&self, agent: &str) -> LeaseToken {
        self.worker
            .acquire_lease(&self.session, agent, "worker")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    async fn open(&self, agent: &str, run: &str, token: &LeaseToken) -> OpenedRun {
        self.worker
            .open_run(&self.session, agent, run, token)
            .await
            .unwrap()
            .unwrap()
    }

    async fn add_child(&mut self) {
        let content = json!({
            "product_id": PRODUCT.product_id, "parent_agent_id": AGENT,
            "parent_call_id": "fixture-call", "name": "child-fixture",
        })
        .to_string();
        let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
        let mut transaction = self.inspect.begin().await.unwrap();
        let sequence: i64 = query_scalar(
            "UPDATE view_agent SET journal_head = journal_head + 1
             WHERE session_id = $1 AND parent_agent_id IS NULL RETURNING journal_head",
        )
        .bind(&self.session)
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
              VALUES ($1, $2, $3, 'session.created', EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()), 3, $4, $5, $6)")
            .bind(&self.session).bind(CHILD).bind(sequence).bind(content).bind(&digest[..16])
            .bind(PRODUCT.product_id)
            .execute(&mut *transaction).await.unwrap();
        query("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state,
                  status, folded_through, rev, agent_rev, inbox_rev)
              VALUES ($1, $2, $3, $4, 'created', 'idle', $5, 1, 1, 0)")
            .bind(&self.session).bind(CHILD).bind(PRODUCT.product_id).bind(AGENT).bind(sequence)
            .execute(&mut *transaction).await.unwrap();
        transaction.commit().await.unwrap();
    }

    async fn scalar(&mut self, sql: &str) -> i64 {
        query_scalar(sql)
            .fetch_one(&mut self.inspect)
            .await
            .unwrap()
    }

    async fn hot_rows(&mut self) -> i64 {
        self.scalar(
            "SELECT (SELECT count(*) FROM view_agent) + (SELECT count(*) FROM view_context)
                    + (SELECT count(*) FROM view_timeline) + (SELECT count(*) FROM inbox)
                    + (SELECT count(*) FROM inbox_receipt) + (SELECT count(*) FROM journal)
                    + (SELECT count(*) FROM lease)",
        )
        .await
    }

    async fn payload(&mut self, agent: &str) -> Vec<u8> {
        query_scalar("SELECT payload FROM archive_block WHERE session_id = $1 AND agent_id = $2")
            .bind(&self.session)
            .bind(agent)
            .fetch_one(&mut self.inspect)
            .await
            .unwrap()
    }

    async fn set_payload(&mut self, agent: &str, payload: &[u8]) {
        query("UPDATE archive_block SET payload = $1 WHERE session_id = $2 AND agent_id = $3")
            .bind(payload)
            .bind(&self.session)
            .bind(agent)
            .execute(&mut self.inspect)
            .await
            .unwrap();
    }
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

#[tokio::test]
async fn current_archive_lifecycle_keeps_receipts_across_archive_generations() {
    isolated(|mut fixture| async move {
        let archive_id = "archive-once";
        let restore_id = "restore-once";
        fixture.archiver
            .archive_current(fixture.request(false, 120.0), archive_id)
            .await
            .unwrap();
        fixture.archiver
            .archive_current(fixture.request(false, 120.0), archive_id)
            .await
            .unwrap();
        assert!(matches!(
            fixture.archiver.archive_current(fixture.request(false, 120.0), "different-archive").await,
            Err(ArchiveError::Store(StoreError::InvalidIdentity))
        ));
        fixture.archiver
            .restore_current(fixture.target(), restore_id)
            .await
            .unwrap();
        fixture.archiver
            .archive_current(fixture.request(false, 120.0), archive_id)
            .await
            .unwrap();
        assert!(matches!(
            fixture.archiver.restore_current(fixture.target(), "restore-once ").await,
            Err(ArchiveError::SessionNotFound)
        ));

        let markers: Vec<(i64, String, String)> = query_as(
            "SELECT seq, type, content FROM journal WHERE product_id = $1
               AND session_id = $2 AND type IN ('session.archived', 'session.restored') ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&fixture.session).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(markers.len(), 2);
        assert_eq!(markers[0].1, "session.archived");
        assert_eq!(markers[1].1, "session.restored");
        let archived: Value = serde_json::from_str(&markers[0].2).unwrap();
        let restored: Value = serde_json::from_str(&markers[1].2).unwrap();
        assert_eq!(archived["request_id"], archive_id);
        assert_eq!(restored["request_id"], restore_id);
        assert_eq!(restored["archived_seq"], markers[0].0);

        fixture.archiver
            .archive_current(fixture.request(false, 120.0), "archive-again")
            .await
            .unwrap();
        let packed = fixture.archive_blocks().await;
        fixture.archiver
            .restore_current(fixture.target(), restore_id)
            .await
            .unwrap();
        assert_eq!(fixture.archive_blocks().await, packed);

        fixture.archiver.delete_current(fixture.target(), true).await.unwrap();
        assert!(matches!(
            fixture.archiver.delete_current(fixture.target(), true).await,
            Err(ArchiveError::SessionNotFound)
        ));
        assert!(matches!(
            fixture.archiver.archive_current(fixture.request(false, 120.0), archive_id).await,
            Err(ArchiveError::SessionNotFound)
        ));
    }).await;
}

#[tokio::test]
async fn current_archive_reports_queued_input_without_archiving() {
    isolated(|mut fixture| async move {
        fixture.send("queued", "queued", "queued", json!({})).await;
        let result = fixture.archiver
            .archive_current(fixture.request(false, 120.0), "archive-with-input")
            .await;
        assert!(matches!(
            result,
            Err(ArchiveError::CurrentBlocked {
                activity: "idle",
                pending_block_count: 0,
                queued_input_count: 1,
            })
        ), "{result:?}");
        assert!(fixture.archive_blocks().await.is_empty());
    }).await;
}

// @proves AR-03 CP-10 CP-11 CP-12
#[tokio::test]
async fn pending_manual_compaction_survives_archive() {
    isolated(|fixture| async move {
        archive_compaction::pending_compaction_roundtrip(
            &fixture.worker,
            &fixture.archiver,
            PRODUCT,
            AGENT,
        )
        .await;
    })
    .await;
}

// @proves AR-02 AR-08 AR-12 AR-15 BP-05 IB-03 SA-02
#[tokio::test]
async fn postgres_archive_roundtrips_cross_agent_facts_and_settles_pending_stop() {
    isolated(|mut fixture| async move {
        let session = fixture.session.clone();
        query("INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
                                               stable_device_id, runtime_instance_id, note, registered_at, product_id)
               VALUES ($1, $2, 'process-1', 'launch-call', 'offline-device', 'stable-device',
                       'original-runtime', $3, 1.0, $4)")
            .bind(&session).bind(AGENT).bind(PENDING_BODY.as_bytes())
            .bind(PRODUCT.product_id)
            .execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(fixture.archiver.archive_current(fixture.request(false, 120.0), "check-process").await,
            Err(ArchiveError::CurrentBlocked { activity: "idle", pending_block_count: 0, queued_input_count: 0 })));
        let process: (String, String, Vec<u8>) = query_as("SELECT agent_id, process_id, note FROM background_process")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(process, (AGENT.into(), "process-1".into(), PENDING_BODY.as_bytes().to_vec()));
        fixture.send("dispatch-input", START_TITLE, "start", json!({"subagents": [{"name": "reader"}]})).await;
        let parent_lease = fixture.claim(AGENT).await;
        let opened = fixture.open(AGENT, RUN, &parent_lease).await;
        let rows = [
            row(RunRowKind::StepStarted, "dispatch-step", json!({})),
            row(RunRowKind::ModelCall, "dispatch-model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "first-child", "name": "DispatchSubagent", "arguments": {"name": "reader", "task": "first"}},
                    {"id": "next-child", "name": "DispatchSubagent", "arguments": {"name": "reader", "task": PENDING_BODY, "task_title": PENDING_TITLE}}
                ]}
            })),
        ];
        let start = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: AGENT, run_id: RUN, lease: &parent_lease,
            expected: opened.snapshot.version, rows: &rows,
        };
        let RunCommitOutcome::Committed { version, .. } = fixture.worker.commit_run(start).await.unwrap() else {
            panic!("parent step must commit")
        };
        let action = |title: &str, body: &str| ToolDeliveryAction::CreateSubagent(ChildDispatch {
            // BL-30: the child's own name, verbatim, next to its template.
            definition_name: "reader".into(), agent_name: Some("日志侦探".into()), title: Some(title.into()), task: body.into(),
            config: json!({"model": {"id": "fixture"}}).as_object().unwrap().clone(),
            permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let first_rows = [row(RunRowKind::ToolDispatched, "dispatch-first", json!({
            "call_id": "first-child", "arguments": {}, "allow_basis": {}
        }))];
        let first_action = action("First task", "first");
        let first = ToolDelivery { dispatch_source_key: &first_rows[0].source_key, action: &first_action };
        let first_commit = RunCommit { expected: version, rows: &first_rows, ..start };
        let RunCommitOutcome::Committed { version: first_version, .. } = fixture.worker
            .commit_run_with_delivery(first_commit, first, RunWriteGuard::unrestricted()).await.unwrap() else {
            panic!("first child dispatch must commit")
        };
        let first_id = delivery_id_for(&session, AGENT, first_version.journal_seq, DeliveryKind::CreateSubagent);
        let child = child_agent_id_for(&session, "first-child").unwrap();
        let claim = fixture.worker.claim_delivery(&first_id).await.unwrap().unwrap();
        let DeliveryEffect::Applied { agent_id, inbox: Some(initial), .. } = fixture.worker
            .apply_delivery(&claim, "delivery-node").await.unwrap() else {
            panic!("first child must receive its input")
        };
        assert_eq!(agent_id, child);
        let MessageAdmission::Delivered(original) = initial.admission else {
            panic!("expected the first intake receipt")
        };
        let child_lease = fixture.claim(&child).await;
        fixture.open(&child, CHILD_RUN, &child_lease).await;

        let next_rows = [row(RunRowKind::ToolDispatched, "dispatch-next", json!({
            "call_id": "next-child", "arguments": {}, "allow_basis": {}
        }))];
        let next_action = action(PENDING_TITLE, PENDING_BODY);
        let next = ToolDelivery { dispatch_source_key: &next_rows[0].source_key, action: &next_action };
        let RunCommitOutcome::Committed { version: next_version, .. } = fixture.worker
            .commit_run_with_delivery(RunCommit { expected: first_version, rows: &next_rows, ..start }, next,
                                      RunWriteGuard::unrestricted()).await.unwrap() else {
            panic!("second child dispatch must commit")
        };
        let next_id = delivery_id_for(&session, AGENT, next_version.journal_seq, DeliveryKind::CreateSubagent);
        let next_child = child_agent_id_for(&session, "next-child").unwrap();
        let stop = fixture.worker.enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT, session_id: &session, child_agent_id: &child,
        }).await.unwrap().unwrap();
        let stop_claim = fixture.worker.claim_delivery(&stop).await.unwrap().unwrap();
        assert!(matches!(fixture.archiver.archive_current(fixture.request(false, 120.0), "check-deliveries").await,
            Err(ArchiveError::CurrentBlocked { activity: "running", .. })));
        let pending_deliveries: Vec<String> = query_scalar("SELECT delivery_id FROM delivery_outbox ORDER BY recorded_seq")
            .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(pending_deliveries, [next_id.clone(), stop]);

        // Freeze the producer's exact fact bytes and both digests before packing.
        type SourceFact = (String, i64, String, String, String, String, Option<i64>, Option<i64>);
        const SOURCE: &str = "SELECT agent_id, seq, source_key, content, content_digest, delivery_digest,
                    commit_first_seq, commit_revision FROM journal
                    WHERE session_id = $1 AND delivery_digest IS NOT NULL ORDER BY agent_id, seq";
        let frozen: Vec<SourceFact> = query_as(SOURCE).bind(&session).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(frozen.len(), 3);
        let intake = frozen.iter().find(|fact| fact.0 == child).unwrap();
        let intake: Value = serde_json::from_str(&intake.3).unwrap();
        assert_eq!(intake["messages"][0]["timestamp"], original.received_at);
        assert!(frozen.iter().all(|fact| fact.4.len() == 16 && fact.5.len() == 64));

        fixture.inspect.execute(
            "CREATE FUNCTION reject_delivery_archive() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'fixture archive failure'; END $$;
             CREATE TRIGGER reject_second_block BEFORE INSERT ON archive_block FOR EACH ROW
             WHEN (NEW.agent_id = 'main') EXECUTE FUNCTION reject_delivery_archive();",
        ).await.unwrap();
        assert!(matches!(fixture.archiver.archive_current(fixture.request(true, 120.0), "close-deliveries").await,
                         Err(ArchiveError::Store(StoreError::Backend(_)))));
        assert_eq!(fixture.scalar("SELECT count(*) FROM archive_block").await, 0);
        assert_eq!(fixture.scalar("SELECT count(*) FROM delivery_outbox").await, 2);
        assert_eq!(fixture.scalar("SELECT count(*) FROM background_process").await, 1);
        assert_eq!(fixture.scalar("SELECT count(*) FROM journal WHERE type = 'run.ended'").await, 0);
        assert_eq!(fixture.scalar("SELECT count(*) FROM view_agent WHERE creation_state = 'dispatched'").await, 1);
        assert!(matches!(fixture.worker.lease_status(&session, &child, &child_lease).await.unwrap(), LeaseStatus::Held { .. }));
        fixture.inspect.execute("DROP TRIGGER reject_second_block ON archive_block").await.unwrap();

        let close = fixture.request(true, 120.0);
        let packed = fixture.archiver.archive_current(close, "close-deliveries").await.unwrap();
        let [identity] = packed.abandoned_processes.as_slice() else {
            panic!("expected the identity of the deleted process registration")
        };
        assert_eq!(identity.key.session_id, session);
        assert_eq!(identity.key.agent_id, AGENT);
        assert_eq!(identity.key.process_id, "process-1");
        assert_eq!(identity.call_id, "launch-call");
        assert_eq!(identity.device_id, "offline-device");
        assert_eq!(identity.stable_device_id.as_deref(), Some("stable-device"));
        assert_eq!(identity.runtime_instance_id.as_deref(), Some("original-runtime"));
        assert!(fixture.worker.archive_current(close, "close-deliveries").await.unwrap().abandoned_processes.is_empty());
        assert_eq!(packed.agents.len(), 3);
        assert!(packed.agents.contains(&next_child));
        assert_eq!(packed.stopped.iter().map(|run| (run.agent_id.as_str(), run.run_id.as_str())).collect::<Vec<_>>(),
                   [(&*child, CHILD_RUN), (AGENT, RUN)]);
        assert_eq!(fixture.scalar("SELECT count(*) FROM delivery_outbox").await, 0);
        assert_eq!(fixture.scalar("SELECT count(*) FROM background_process").await, 0);
        assert_eq!(fixture.worker.apply_delivery(&stop_claim, "delivery-node").await.unwrap(), DeliveryEffect::NotClaimed);
        let payload = fixture.payload(&next_child).await;
        assert!(payload.starts_with(b"ACZ1"));
        let mut decoded = Vec::new();
        GzDecoder::new(&payload[8..]).read_to_end(&mut decoded).unwrap();
        let payload: Value = serde_json::from_slice(&decoded).unwrap();
        let archived_input = &payload["inbox"][0];
        assert_eq!(archived_input["source_key"], format!("{next_id}-inbox"));
        assert_eq!(archived_input["origin"], json!({"agent_id": AGENT}).to_string());
        assert_eq!(archived_input["requested_wake"], true);
        assert_eq!(archived_input["wake"], false);

        fixture.archiver.restore_current(fixture.target(), "restore-deliveries").await.unwrap();
        let restored: Vec<SourceFact> = query_as(SOURCE).bind(&session).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(restored, frozen);
        let (parent_call, name, title, agent_name): (String, String, Vec<u8>, Option<String>) = query_as(
            "SELECT parent_call_id, definition_name, task_title, agent_name FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        ).bind(&session).bind(&next_child).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((parent_call.as_str(), name.as_str(), title.as_slice()), ("next-child", "reader", PENDING_TITLE.as_bytes()));
        // BL-30: the name survives the archive and is rebuilt from session.created.
        assert_eq!(agent_name.as_deref(), Some("日志侦探"));
        let quiet: (i64, f64, String, String, bool, bool, Vec<u8>, Vec<u8>) = query_as(
            "SELECT arrival, received_at, source_key, origin, wake, requested_wake, title, body
             FROM inbox JOIN inbox_receipt USING (arrival) WHERE session_id = $1 AND agent_id = $2 AND request_id = $3",
        ).bind(&session).bind(&next_child).bind(&next_id).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(quiet.0, archived_input["arrival"].as_i64().unwrap());
        assert_eq!(quiet.1, archived_input["received_at"].as_f64().unwrap());
        assert_eq!(quiet.2, archived_input["source_key"]);
        assert_eq!(quiet.3, archived_input["origin"]);
        assert_eq!((quiet.4, quiet.5, quiet.6.as_slice(), quiet.7.as_slice()),
                   (false, true, PENDING_TITLE.as_bytes(), PENDING_BODY.as_bytes()));
        let result: (String, bool, bool) = query_as(
            "SELECT origin, wake, requested_wake FROM inbox WHERE session_id = $1 AND agent_id = $2 AND kind = 'subagent_result'",
        ).bind(&session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(result, (json!({"agent_id": child}).to_string(), false, true));
        assert_eq!(fixture.scalar("SELECT count(*) FROM background_process").await, 0);
        assert_eq!(fixture.scalar("SELECT count(*) FROM inbox WHERE kind = 'background_process'").await, 0);
        assert_eq!(fixture.scalar("SELECT count(*) FROM view_agent WHERE processes_rev = rev").await, 3);
        assert!(fixture.archiver.wake_targets(&[
            WakeLookup { product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT },
            WakeLookup { product_id: PRODUCT.product_id, session_id: &session, agent_id: &next_child },
        ]).await.unwrap().is_empty());
        assert_eq!(
            fixture
                .worker
                .confirm_run_with_delivery(first_commit, first)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(first_version)
        );
        let changed = action("First task", "different input");
        assert!(matches!(fixture.worker.confirm_run_with_delivery(first_commit, ToolDelivery { action: &changed, ..first }).await,
                         Err(StoreError::RequestConflict)));

        let end: i64 = query_scalar("SELECT seq FROM journal WHERE session_id = $1 AND agent_id = $2 AND type = 'run.ended'")
            .bind(&session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        let checkpoint = format!("cp-{end}");
        let fork_request = SessionFork {
            product: PRODUCT, source_session_id: &session,
            request_id: "fork-after-archive", checkpoint_id: &checkpoint,
        };
        let ForkOutcome::Forked { session_id: fork, agent_id, .. } = fixture.archiver.fork_session(fork_request)
            .await.unwrap() else { panic!("the restored parent prefix must still fork") };
        let (digest, content, imported): (String, String, bool) = query_as(
            "SELECT delivery_digest, content, imported FROM journal WHERE session_id = $1 AND source_key = 'dispatch-first'",
        ).bind(&fork).fetch_one(&mut fixture.inspect).await.unwrap();
        let original = frozen.iter().find(|fact| fact.2 == "dispatch-first").unwrap();
        assert_eq!((digest.as_str(), &content, imported), (original.5.as_str(), &original.3, true));
        assert_eq!(serde_json::from_str::<Value>(&content).unwrap()["child_agent_id"], child);
        let live_children: i64 = query_scalar("SELECT count(*) FROM view_agent WHERE session_id = $1 AND parent_agent_id IS NOT NULL")
            .bind(&fork).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(live_children, 0);
        let expected = ForkOutcome::AlreadyExists { session_id: fork.clone(), agent_id };
        assert_eq!(fixture.worker.fork_session(fork_request).await.unwrap(), expected);
        let fork_target = ArchiveTarget { product: PRODUCT, session_id: &fork };
        fixture.archiver.archive_current(ArchiveSession {
            target: fork_target, close_active: false, retention_seconds: 120.0, holder: "archive-node",
        }, "archive-fork").await.unwrap();
        assert_eq!(fixture.worker.fork_session(fork_request).await.unwrap(), expected);
        fixture.archiver.restore_current(fork_target, "restore-fork").await.unwrap();
        assert_eq!(fixture.worker.fork_session(fork_request).await.unwrap(), expected);
    }).await;
}

#[tokio::test]
async fn postgres_archive_rolls_back_stop_and_unpack_across_agents() {
    isolated(|mut fixture| async move {
        fixture.send("first", "first", "first", json!({})).await;
        let token = fixture.claim(AGENT).await;
        let opened = fixture.open(AGENT, RUN, &token).await;
        fixture.add_child().await;
        fixture
            .inspect
            .execute(
                "CREATE FUNCTION refuse_archive_test() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'fixture archive failure'; END $$;
             CREATE TRIGGER refuse_child BEFORE INSERT ON archive_block FOR EACH ROW
             WHEN (NEW.agent_id = 'z-child') EXECUTE FUNCTION refuse_archive_test();",
            )
            .await
            .unwrap();
        assert!(matches!(
            fixture
                .archiver
                .archive_current(fixture.request(true, 120.0), "failed-active-archive")
                .await,
            Err(ArchiveError::Store(StoreError::Backend(_)))
        ));
        assert_eq!(
            fixture.scalar("SELECT count(*) FROM archive_block").await,
            0
        );
        assert_eq!(
            fixture
                .scalar(
                    "SELECT count(*) FROM journal WHERE type IN ('run.ended', 'session.archived')"
                )
                .await,
            0
        );
        assert!(matches!(
            fixture
                .worker
                .lease_status(&fixture.session, AGENT, &token)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
        assert_eq!(
            fixture
                .open(AGENT, "ignored-proposal", &token)
                .await
                .snapshot
                .version,
            opened.snapshot.version
        );
        fixture
            .inspect
            .execute("DROP TRIGGER refuse_child ON archive_block")
            .await
            .unwrap();
        fixture
            .archiver
            .archive_current(fixture.request(true, 120.0), "failed-active-archive")
            .await
            .unwrap();
        let intact = fixture.payload(CHILD).await;
        fixture
            .set_payload(CHILD, &intact[..intact.len() - 1])
            .await;
        assert!(matches!(
            fixture.archiver.restore_current(fixture.target(), "restore-corrupted").await,
            Err(ArchiveError::Store(StoreError::InconsistentState))
        ));
        assert_eq!(fixture.hot_rows().await, 0);
        assert_eq!(
            fixture
                .scalar("SELECT count(*) FROM archive_block WHERE payload IS NOT NULL")
                .await,
            2
        );
        fixture.set_payload(CHILD, &intact).await;
        assert_eq!(
            fixture
                .archiver
                .restore_current(fixture.target(), "restore-corrupted")
                .await
                .unwrap(),
            [AGENT, CHILD]
        );
    })
    .await;
}

#[tokio::test]
async fn postgres_archive_restores_legacy_json_and_missing_inbox_receipt() {
    isolated(|mut fixture| async move {
        let pending = fixture.send("legacy", PENDING_TITLE, PENDING_BODY, json!({})).await;
        fixture.add_child().await;
        fixture.archiver.archive_current(fixture.request(true, 120.0), "archive-legacy-fixture").await.unwrap();
        let original = fixture.payload(AGENT).await;
        let mut raw = Vec::new();
        GzDecoder::new(&original[8..]).read_to_end(&mut raw).unwrap();
        let mut payload: Value = serde_json::from_slice(&raw).unwrap();
        let input = payload["inbox"][0].as_object_mut().unwrap();
        for field in ["received_at", "compaction_intent", "into_model_input", "requested_wake"] {
            input.remove(field);
        }
        input.insert("origin".into(), Value::Null);
        input.insert("wake".into(), Value::Bool(true));
        for fact in payload["rows"].as_array_mut().unwrap() {
            let fact = fact.as_object_mut().unwrap();
            for key in ["call_id", "commit_first_seq", "commit_revision", "delivery_digest"] {
                fact.remove(key);
            }
        }
        fixture.set_payload(AGENT, &serde_json::to_vec(&payload).unwrap()).await;
        assert_eq!(fixture.archiver.restore_current(fixture.target(), "restore-legacy").await.unwrap(), [AGENT, CHILD]);
        assert_eq!(fixture.archiver.restore_current(fixture.target(), "restore-legacy").await.unwrap(), [AGENT, CHILD]);
        let (arrival, wake, received_at, body, intent, into_model, origin, requested_wake):
            (i64, bool, Option<f64>, Vec<u8>, bool, bool, Option<String>, Option<bool>) = query_as(
            "SELECT arrival, wake, received_at, body, compaction_intent, into_model_input, origin, requested_wake
             FROM inbox LEFT JOIN inbox_receipt USING (arrival)",
        ).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((arrival, wake, received_at), (pending.0, true, None));
        assert_eq!(body, PENDING_BODY.as_bytes());
        assert_eq!((intent, into_model, origin, requested_wake), (false, true, None, None));
        let child: (String, String, Option<Vec<u8>>) = query_as(
            "SELECT parent_call_id, definition_name, task_title FROM view_agent WHERE agent_id = $1",
        ).bind(CHILD).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(child, ("fixture-call".into(), "child-fixture".into(), None));
        assert_eq!(fixture.scalar("SELECT count(*) FROM journal WHERE delivery_digest IS NOT NULL").await, 0);
    }).await;
}

// @scenario archive-purge-current-identity@f5a07613fcdb6d34
#[tokio::test]
async fn postgres_archive_purge_rolls_back_partial_clear_and_retains_identity() {
    isolated(|mut fixture| async move {
        fixture.add_child().await;
        assert!(matches!(fixture.archiver.restore_current(fixture.target(), "restore-before-archive").await,
            Err(ArchiveError::SessionNotFound)));
        assert!(matches!(fixture.archiver.delete_current(fixture.target(), true).await,
            Err(ArchiveError::SessionNotArchived)));
        let report = fixture.archiver.archive_current(fixture.request(false, f64::EPSILON), "archive-expiring").await.unwrap();
        assert_eq!(report.agents, [AGENT, CHILD]);
        assert!(matches!(fixture.archiver.delete_current(fixture.target(), false).await, Err(ArchiveError::DeleteDisabled)));
        assert!(matches!(fixture.archiver.delete_current(fixture.other_owner(), true).await, Err(ArchiveError::SessionNotFound)));
        query("UPDATE archive_block SET retention_until = retention_until + 3600 WHERE agent_id = $1")
            .bind(CHILD).execute(&mut fixture.inspect).await.unwrap();
        let before_partial = fixture.archive_blocks().await;
        let partial = fixture.archiver.purge_expired_archives(None).await.unwrap();
        assert_eq!((partial.blocks_cleared, partial.failed_sessions), (0, 0));
        assert_eq!(fixture.archive_blocks().await, before_partial);
        query("UPDATE archive_block SET retention_until = $1 WHERE agent_id = $2")
            .bind(report.retention_until.unwrap()).bind(CHILD)
            .execute(&mut fixture.inspect).await.unwrap();
        let before = fixture.archive_blocks().await;
        fixture.inspect.execute(
            "CREATE FUNCTION skip_clear_archive_test() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER refuse_clear BEFORE UPDATE ON archive_block FOR EACH ROW
             WHEN (NEW.payload IS NULL AND OLD.agent_id = 'z-child') EXECUTE FUNCTION skip_clear_archive_test();",
        ).await.unwrap();
        let partial = fixture.archiver.purge_expired_archives(None).await.unwrap();
        assert_eq!((partial.blocks_cleared, partial.failed_sessions), (0, 1));
        assert_eq!(fixture.archive_blocks().await, before);
        fixture.inspect.execute("DROP TRIGGER refuse_clear ON archive_block").await.unwrap();
        let clean = fixture.archiver.purge_expired_archives(None).await.unwrap();
        assert_eq!((clean.blocks_cleared, clean.failed_sessions), (2, 0));
        assert!(clean.next_cursor.is_none());
        assert!(matches!(fixture.archiver.delete_current(fixture.target(), true).await, Err(ArchiveError::SessionNotFound)));
        assert!(matches!(fixture.archiver.archive_current(fixture.request(false, f64::EPSILON), "archive-expiring").await,
            Err(ArchiveError::SessionNotFound)));
        assert_eq!(fixture.scalar("SELECT count(*) FROM archive_block WHERE payload IS NULL AND retention_until IS NULL AND product_id = 'archive-fixture'").await, 2);
        assert!(matches!(fixture.archiver.restore_current(fixture.target(), "restore-after-clear").await,
            Err(ArchiveError::SessionNotFound)));
        // Purge retains the old session identity as a fence. The creation request
        // number is reusable and must allocate a different session ID.
        let SessionAdmission::Created(recreated) = fixture.worker.create_session_current(NewSession {
            product: PRODUCT, request_id: "create", main_agent_id: AGENT,
            metadata: json!({"tags": ["archive-fixture"]}).as_object(),
        }, CreationBackground::default()).await.unwrap() else { panic!("expected a new session after purge") };
        assert_ne!(recreated, fixture.session);
    }).await;
}

#[tokio::test]
async fn postgres_archive_purge_pages_past_a_session_with_a_future_block() {
    isolated(|mut fixture| async move {
        fixture.add_child().await;
        fixture
            .archiver
            .archive_current(fixture.request(false, f64::EPSILON), "archive-after-first-page")
            .await
            .unwrap();
        // Seed an earliest session with more expired rows than fit in one page
        // and one future block. The cleanup scan only reads expiry metadata.
        fixture
            .inspect
            .execute(
                "INSERT INTO archive_block (session_id, agent_id, product_id, payload, retention_until, packed_at)
                 SELECT 'first-session', 'seed-' || lpad(i::text, 3, '0'), 'archive-fixture',
                        pg_catalog.decode('00', 'hex'), CASE WHEN i = 102 THEN 1e15 ELSE 0 END, 0
                 FROM pg_catalog.generate_series(1, 102) AS i",
            )
            .await
            .unwrap();
        let first = fixture.archiver.purge_expired_archives(None).await.unwrap();
        assert_eq!((first.blocks_cleared, first.failed_sessions), (0, 0));
        let cursor = first.next_cursor.expect("expired candidates should fill the first page");
        let second = fixture.archiver.purge_expired_archives(Some(&cursor)).await.unwrap();
        assert_eq!((second.blocks_cleared, second.failed_sessions), (2, 0));
        assert!(second.next_cursor.is_none());
        assert_eq!(fixture.scalar("SELECT count(*) FROM archive_block WHERE payload IS NOT NULL").await, 102);
    }).await;
}

// @scenario archive-purge-current-identity@f5a07613fcdb6d34
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_archive_purge_rechecks_the_deadline_after_a_peer_rearchives() {
    isolated(|mut fixture| async move {
        fixture.add_child().await;
        let (arrival, received_at) = fixture
            .send("pending", PENDING_TITLE, PENDING_BODY, json!({}))
            .await;
        let initial = fixture
            .archiver
            .archive_current(fixture.request(true, f64::EPSILON), "archive-before-scan")
            .await
            .unwrap();
        assert_eq!(initial.agents, [AGENT, CHILD]);
        // A separate earlier candidate holds the already-completed scan in place,
        // leaving the worker free to change the target session through the Store.
        fixture.inspect.execute(
            "INSERT INTO archive_block (session_id, agent_id, product_id, payload, retention_until, packed_at)
             VALUES ('expiry-gate', 'main', 'archive-fixture', pg_catalog.decode('00', 'hex'), 0, 0)",
        ).await.unwrap();
        let session = fixture.session.clone();
        let target = ArchiveTarget {
            product: PRODUCT,
            session_id: &session,
        };
        let mut lock = fixture.inspect.begin().await.unwrap();
        query("SELECT 1 FROM archive_block WHERE session_id = 'expiry-gate' FOR UPDATE")
            .fetch_one(&mut *lock).await.unwrap();
        let archiver = fixture.archiver.clone();
        let purge = tokio::spawn(async move { archiver.purge_expired_archives(None).await });
        wait_for_lock(&mut lock, &fixture.archiver_name).await;

        assert_eq!(
            fixture.worker.restore_current(target, "restore-after-scan").await.unwrap(),
            [AGENT, CHILD]
        );
        let current = fixture
            .worker
            .archive_current(ArchiveSession {
                target,
                close_active: true,
                retention_seconds: 3600.0,
                holder: "archive-node",
            }, "rearchive-after-scan")
            .await
            .unwrap();
        assert!(current.retention_until.unwrap() > initial.retention_until.unwrap());
        lock.commit().await.unwrap();
        let report = purge.await.unwrap().unwrap();
        assert_eq!((report.blocks_cleared, report.failed_sessions), (1, 0));
        let blocks = fixture.archive_blocks().await;
        assert_eq!(
            blocks.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
            [AGENT, CHILD]
        );
        assert!(blocks.iter().all(|row| row.1 == current.retention_until && row.2.is_some()));

        assert_eq!(
            fixture.worker.restore_current(target, "restore-rearchived").await.unwrap(),
            [AGENT, CHILD]
        );
        let input: (i64, f64, Vec<u8>, Vec<u8>) = query_as(
            "SELECT i.arrival, r.received_at, i.title, i.body FROM inbox i
             JOIN inbox_receipt r USING (arrival) WHERE i.session_id = $1 AND i.agent_id = $2",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(
            input,
            (arrival, received_at, PENDING_TITLE.as_bytes().to_vec(), PENDING_BODY.as_bytes().to_vec())
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_archive_restore_loses_to_purge_with_the_session_lock() {
    isolated(|mut fixture| async move {
        fixture.add_child().await;
        fixture
            .archiver
            .archive_current(fixture.request(false, f64::EPSILON), "archive-before-purge")
            .await
            .unwrap();
        let mut lock = fixture.inspect.begin().await.unwrap();
        query("SELECT 1 FROM archive_block WHERE session_id = $1 FOR UPDATE")
            .bind(&fixture.session)
            .fetch_all(&mut *lock)
            .await
            .unwrap();
        let archiver = fixture.archiver.clone();
        let purge = tokio::spawn(async move { archiver.purge_expired_archives(None).await });
        // Purge holds the session lock and waits on the fixture's packed rows.
        wait_for_lock(&mut lock, &fixture.archiver_name).await;
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let restore = tokio::spawn(async move {
            worker
                .restore_current(ArchiveTarget {
                    product: PRODUCT,
                    session_id: &session,
                }, "restore-after-purge-lock")
                .await
        });
        wait_for_lock(&mut lock, &fixture.worker_name).await;
        lock.commit().await.unwrap();
        let report = purge.await.unwrap().unwrap();
        assert_eq!((report.blocks_cleared, report.failed_sessions), (2, 0));
        assert!(matches!(
            restore.await.unwrap(),
            Err(ArchiveError::SessionNotFound)
        ));
        assert_eq!(
            fixture.archive_blocks().await,
            [(AGENT.into(), None, None), (CHILD.into(), None, None)]
        );
        assert_eq!(fixture.scalar("SELECT count(*) FROM journal").await, 0);
        assert_eq!(fixture.scalar("SELECT count(*) FROM inbox").await, 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_archive_purge_rechecks_a_candidate_restored_by_a_peer() {
    isolated(|mut fixture| async move {
        fixture
            .archiver
            .archive_current(fixture.request(false, f64::EPSILON), "archive-before-restore")
            .await
            .unwrap();
        let mut lock = fixture.inspect.begin().await.unwrap();
        query("SELECT 1 FROM archive_block WHERE session_id = $1 FOR UPDATE")
            .bind(&fixture.session)
            .fetch_one(&mut *lock)
            .await
            .unwrap();

        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let restore = tokio::spawn(async move {
            worker
                .restore_current(ArchiveTarget {
                    product: PRODUCT,
                    session_id: &session,
                }, "restore-before-purge-lock")
                .await
        });
        // Restore now owns the session lock and is waiting for this row.
        wait_for_lock(&mut lock, &fixture.worker_name).await;
        let archiver = fixture.archiver.clone();
        let purge = tokio::spawn(async move { archiver.purge_expired_archives(None).await });
        // Purge has scanned the still-visible packed block and is waiting on that session.
        wait_for_lock(&mut lock, &fixture.archiver_name).await;
        lock.commit().await.unwrap();

        assert_eq!(restore.await.unwrap().unwrap(), [AGENT]);
        let report = purge.await.unwrap().unwrap();
        assert_eq!((report.blocks_cleared, report.failed_sessions), (0, 0));
        assert_eq!(
            fixture.scalar("SELECT count(*) FROM archive_block").await,
            0
        );
        assert_eq!(
            fixture
                .scalar("SELECT count(*) FROM journal WHERE type = 'session.restored'")
                .await,
            1
        );
    })
    .await;
}

async fn wait_for_lock(connection: &mut PgConnection, name: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                .execute(&mut *connection)
                .await
                .unwrap();
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                                WHERE application_name = $1 AND wait_event_type = 'Lock')",
            )
            .bind(name)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
            if blocked {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("archive fixture writer must reach the database lock");
}
