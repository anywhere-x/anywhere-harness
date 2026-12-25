#![cfg(feature = "database-contract-tests")]

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, ChildDispatch,
        ChildPermission, CreateSessionWithBackground, CreationBackground, CrossAgentDeliveryStore,
        DeliveryCommitStore, DeliveryEffect, DeliveryKind,
        InboxReceipt, LeaseStatus, LeaseStore, LeaseToken, MessageAdmission, NewSession,
        PreparedUserMessage, ProductSource, QueueSubagentStop, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, StoreError, ToolDelivery, ToolDeliveryAction,
        WakeStore,
        child_agent_id_for, delivery_id_for,
        observe::{ObserveAuthorization, ObserveStore, ObserveTarget},
    },
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

#[path = "support/archive_compaction.rs"]
mod archive_compaction;

const AGENT: &str = "main";
const CHILD: &str = "z-child";
const RUN: &str = "original";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "archive-fixture",
    product_auth_version: 2,
    product_key_version: 3,
    expires_at: f64::MAX,
};
const BUDGET: Duration = Duration::from_secs(10);

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration. `extra` adds top-level declaration keys on top of it.
fn declaration_with(extra: Value) -> Map<String, Value> {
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
    declaration
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().cloned().unwrap_or_default());
    declaration.as_object().unwrap().clone()
}

fn declaration() -> Map<String, Value> {
    declaration_with(json!({}))
}

/// One product input through the current entry (`POST /sessions/inputs/submit`)
/// with a complete declaration. The public entry addresses the session: the
/// main agent is located inside the write transaction. `agent_id` names the
/// agent the caller expects to be located.
async fn submit(provider: &MysqlProvider, message: PreparedUserMessage<'_>, agent_id: &str) -> InboxReceipt {
    let (located, scheduled) = provider.submit_pending_message(PreparedUserMessage { agent_id: "", ..message }).await.unwrap();
    assert_eq!(located, agent_id, "the main agent is located inside the write");
    let MessageAdmission::Delivered(receipt) = scheduled.admission else {
        panic!("the input {:?} is a new delivery, got {:?}", message.request_id, scheduled.admission);
    };
    receipt
}

struct Fixture {
    session: String,
    first: MysqlProvider,
    second: MysqlProvider,
    observer: MySqlConnection,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let first = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut observer = MySqlConnection::connect_with(&options).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
               VALUES ('archive-fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z', 2, 3),
                      ('other-product', 'fixture', 'fixture', '2026-01-01T00:00:00Z', 2, 3)")
            .execute(&mut observer).await.unwrap();
        let metadata = json!({"tags": ["fixture"]});
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = first
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: metadata.as_object(),
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a new session")
        };
        Self {
            session,
            first,
            second,
            observer,
        }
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
            holder: "archiver",
        }
    }

    fn message<'a>(
        &'a self,
        key: &'a str,
        config: &'a Map<String, Value>,
    ) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: AGENT,
            request_id: key,
            body: key,
            config,
            title: None,
            metadata: None,
        }
    }

    /// Queue one input through the current entry with the given declaration.
    async fn send(&self, key: &str, config: &Map<String, Value>) -> InboxReceipt {
        submit(&self.first, self.message(key, config), AGENT).await
    }

    async fn claim(&self, agent: &str) -> LeaseToken {
        self.first
            .acquire_lease(&self.session, agent, "worker")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    async fn add_child(&mut self) {
        let fact = json!({"parent_agent_id": AGENT, "product_id": PRODUCT.product_id}).to_string();
        let digest = format!("{:x}", Sha256::digest(fact.as_bytes()));
        let digest = &digest[..16];
        let mut tx = self.observer.begin().await.unwrap();
        query("UPDATE view_agent SET journal_head = journal_head + 1
               WHERE session_id = ? AND agent_id = ?")
            .bind(&self.session).bind(AGENT).execute(&mut *tx).await.unwrap();
        let seq: i64 = query_scalar("SELECT journal_head FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&self.session).bind(AGENT).fetch_one(&mut *tx).await.unwrap();
        query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
           SELECT session_id, ?, ?, type, occurred_at, format_version, ?, ?, product_id FROM journal
           WHERE session_id = ? AND agent_id = ? AND seq = 1")
            .bind(CHILD).bind(seq).bind(fact).bind(digest).bind(&self.session).bind(AGENT)
            .execute(&mut *tx).await.unwrap();
        query("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state,
               status, folded_through, rev, agent_rev, inbox_rev)
               VALUES (?, ?, ?, ?, 'created', 'idle', ?, 1, 1, 0)")
            .bind(&self.session).bind(CHILD).bind(PRODUCT.product_id).bind(AGENT).bind(seq)
            .execute(&mut *tx).await.unwrap();
        // System inbox facts may have no user admission receipt.
        query("INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, product_id)
               VALUES (?, ?, 'notice', 'system_notice', '', 'notice', 0, '{}', 'notice', '{}', ?)")
            .bind(&self.session).bind(CHILD).bind(PRODUCT.product_id).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    }

    async fn execute(&mut self, sql: &str) {
        self.observer.execute(raw_sql(sql)).await.unwrap();
    }

    async fn count(&mut self, sql: &str) -> i64 {
        query_scalar(sql)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }

    async fn archive_blocks(&mut self) -> Vec<(String, Option<f64>, Option<Vec<u8>>)> {
        query_as(
            "SELECT agent_id COLLATE utf8mb4_0900_ai_ci, retention_until, payload
             FROM archive_block WHERE session_id = ? ORDER BY agent_id",
        )
        .bind(&self.session)
        .fetch_all(&mut self.observer)
        .await
        .unwrap()
    }
}

async fn with_mysql<F, Fut>(test: F)
where
    F: FnOnce(Fixture) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL test connection required")
        .parse()
        .expect("invalid MySQL test connection configuration");
    let options = options.disable_statement_logging();
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_archive_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let options = options.database(&database);
    let run = tokio::spawn(async move { test(Fixture::new(options).await).await }).await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    run.unwrap();
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn dispatched_step() -> [RunCommitRow; 3] {
    [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({"outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "reply", "tool_calls": [
                {"id":"dispatched", "name":"fixture", "arguments": {}},
                {"id":"pending", "name":"fixture", "arguments": {}}]}}),
        ),
        row(
            RunRowKind::ToolDispatched,
            "dispatch",
            json!({"call_id": "dispatched", "arguments": {}, "allow_basis": {}}),
        ),
    ]
}

fn assert_new_commit(result: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = result else {
        panic!("expected a committed batch")
    };
    version
}

#[tokio::test]
async fn current_archive_lifecycle_keeps_receipts_across_archive_generations() {
    with_mysql(|mut fixture| async move {
        let archive_id = "archive-once";
        let restore_id = "restore-once";
        fixture.second
            .archive_current(fixture.request(false, 120.0), archive_id)
            .await
            .unwrap();
        fixture.second
            .archive_current(fixture.request(false, 120.0), archive_id)
            .await
            .unwrap();
        assert!(matches!(
            fixture.second.archive_current(fixture.request(false, 120.0), "different-archive").await,
            Err(ArchiveError::Store(StoreError::InvalidIdentity))
        ));
        fixture.second
            .restore_current(fixture.target(), restore_id)
            .await
            .unwrap();
        fixture.second
            .archive_current(fixture.request(false, 120.0), archive_id)
            .await
            .unwrap();
        assert!(matches!(
            fixture.second.restore_current(fixture.target(), "restore-once ").await,
            Err(ArchiveError::SessionNotFound)
        ));

        let markers: Vec<(i64, String, String)> = query_as(
            "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, content FROM journal WHERE product_id = ?
               AND session_id = ? AND type IN ('session.archived', 'session.restored') ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&fixture.session).fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(markers.len(), 2);
        assert_eq!(markers[0].1, "session.archived");
        assert_eq!(markers[1].1, "session.restored");
        let archived: Value = serde_json::from_str(&markers[0].2).unwrap();
        let restored: Value = serde_json::from_str(&markers[1].2).unwrap();
        assert_eq!(archived["request_id"], archive_id);
        assert_eq!(restored["request_id"], restore_id);
        assert_eq!(restored["archived_seq"], markers[0].0);

        fixture.second
            .archive_current(fixture.request(false, 120.0), "archive-again")
            .await
            .unwrap();
        let packed = fixture.archive_blocks().await;
        fixture.second
            .restore_current(fixture.target(), restore_id)
            .await
            .unwrap();
        assert_eq!(fixture.archive_blocks().await, packed);

        fixture.second.delete_current(fixture.target(), true).await.unwrap();
        assert!(matches!(
            fixture.second.delete_current(fixture.target(), true).await,
            Err(ArchiveError::SessionNotFound)
        ));
        assert!(matches!(
            fixture.second.archive_current(fixture.request(false, 120.0), archive_id).await,
            Err(ArchiveError::SessionNotFound)
        ));
    }).await;
}

#[tokio::test]
async fn current_archive_reports_queued_input_without_archiving() {
    with_mysql(|mut fixture| async move {
        submit(&fixture.first, fixture.message("queued", &declaration()), AGENT).await;
        let result = fixture.second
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
    with_mysql(|fixture| async move {
        archive_compaction::pending_compaction_roundtrip(
            &fixture.first,
            &fixture.second,
            PRODUCT,
            AGENT,
        )
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archives_active_and_idle_agents_atomically_and_restores_original_history() {
    with_mysql(async |mut fixture| {
        let config = Value::Object(declaration_with(json!({"removed": true})));
        let effective = Value::Object(declaration_with(json!({"cleared": null})));
        let pending = Value::Object(declaration());
        let lease = fixture.claim(AGENT).await;
        assert!(matches!(fixture.second.archive_current(fixture.request(false, 120.0), "check-idle-rights").await,
            Err(ArchiveError::CurrentBlocked { activity: "idle", pending_block_count: 0, queued_input_count: 0 })));
        assert!(matches!(fixture.first.lease_status(&fixture.session, AGENT, &lease).await.unwrap(),
            LeaseStatus::Held { .. }));
        fixture.add_child().await;
        let child_lease = fixture.claim(CHILD).await;
        fixture.send("first", config.as_object().unwrap()).await;
        fixture.first.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        fixture.send("effective", effective.as_object().unwrap()).await;
        let previous = fixture.first.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        let session = fixture.session.clone();
        let rows = dispatched_step();
        let model = RunCommit { product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease,
            expected: previous.version, rows: &rows };
        let committed = assert_new_commit(fixture.first.commit_run(model).await.unwrap());
        let queued = fixture.send("queued", pending.as_object().unwrap()).await;
        assert_eq!(fixture.count("SELECT count(*) FROM view_agent WHERE status = 'running'").await, 1);
        assert_eq!(fixture.count("SELECT count(*) FROM lease").await, 2);
        let request = fixture.request(true, 120.0);
        let request_id = "close-active";
        assert!(matches!(
            fixture.second.archive_current(fixture.request(false, 120.0), request_id).await,
            Err(ArchiveError::CurrentBlocked { activity: "running", .. })
        ));
        let other_product = ProductSource { product_id: "other-product", ..PRODUCT };
        assert!(matches!(
            fixture.second.archive_current(ArchiveSession {
                target: ArchiveTarget { product: other_product, ..request.target }, ..request
            }, request_id).await,
            Err(ArchiveError::SessionNotFound)
        ));
        let (first, second) = tokio::join!(
            fixture.first.archive_current(request, request_id),
            fixture.second.archive_current(request, request_id),
        );
        let (first, second) = (first.unwrap(), second.unwrap());
        let (fresh, retry) = if first.rows_packed > 0 { (first, second) } else { (second, first) };
        assert_eq!(fresh.agents, [AGENT, CHILD]);
        assert_eq!(fresh.rows_packed as u64, committed.journal_seq + 6);
        assert_eq!(fresh.stopped.len(), 1);
        assert_eq!((fresh.stopped[0].agent_id.as_str(), fresh.stopped[0].run_id.as_str()), (AGENT, RUN));
        assert_eq!(retry.rows_packed, 0);
        assert!(retry.stopped.is_empty());
        assert_eq!(retry.retention_until, fresh.retention_until);
        assert!(matches!(
            fixture.second.archive_current(fixture.request(false, 120.0), request_id).await,
            Err(ArchiveError::Store(StoreError::RequestConflict))
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE LEFT(payload,4) = 'ACZ1'").await, 2);
        for table in ["journal", "view_agent", "view_context", "view_timeline", "inbox", "inbox_receipt", "lease"] {
            assert_eq!(fixture.count(&format!("SELECT COUNT(*) FROM {table}")).await, 0, "{table}");
        }
        assert!(matches!(fixture.first.acquire_lease(&session, AGENT, "late").await, Err(StoreError::SessionArchived)));

        fixture.execute("CREATE TRIGGER restore_fault BEFORE INSERT ON view_agent FOR EACH ROW
            BEGIN IF NEW.agent_id = 'z-child' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture restore'; END IF; END").await;
        assert!(matches!(fixture.second.restore_current(fixture.target(), "restore-active").await,
            Err(ArchiveError::Store(StoreError::Backend(_)))));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE payload IS NOT NULL").await, 2);
        for table in ["journal", "view_agent", "view_context", "view_timeline", "inbox", "inbox_receipt"] {
            assert_eq!(fixture.count(&format!("SELECT COUNT(*) FROM {table}")).await, 0, "{table}");
        }
        fixture.execute("DROP TRIGGER restore_fault").await;
        let (restored, replay) = tokio::join!(
            fixture.first.restore_current(fixture.target(), "restore-active"),
            fixture.second.restore_current(fixture.target(), "restore-active"),
        );
        assert_eq!(restored.unwrap(), [AGENT, CHILD]);
        assert_eq!(replay.unwrap(), [AGENT, CHILD]);
        let replay = fixture.second
            .archive_current(fixture.request(true, 120.0), request_id)
            .await
            .unwrap();
        assert_eq!(replay.rows_packed, 0);
        assert_eq!(replay.retention_until, fresh.retention_until);
        assert!(matches!(
            fixture.second.archive_current(fixture.request(false, 120.0), request_id).await,
            Err(ArchiveError::Store(StoreError::RequestConflict))
        ));
        let marker: String = query_scalar(
            "SELECT content FROM journal WHERE session_id = ? AND type = 'session.archived' AND agent_id = 'main'",
        ).bind(&session).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&marker).unwrap()["close_active"], true);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_agent WHERE agent_id = 'z-child' AND parent_agent_id = 'main'").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox AS i LEFT JOIN inbox_receipt AS r USING (arrival)
            WHERE i.agent_id = 'z-child' AND r.arrival IS NULL").await, 1);
        assert_eq!(fixture.first.lease_status(&session, CHILD, &child_lease).await.unwrap(), LeaseStatus::Lost);
        assert_eq!(fixture.first.lease_status(&session, AGENT, &lease).await.unwrap(), LeaseStatus::Lost);
        let (head, session_head, revision, config): (i64, i64, i64, String) = query_as(
            "SELECT folded_through, journal_head, rev, config FROM view_agent WHERE agent_id = 'main'",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        let seqs: Vec<i64> = query_scalar("SELECT seq FROM journal ORDER BY seq")
            .fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(seqs, (1..=i64::try_from(fresh.rows_packed).unwrap() + 2).collect::<Vec<_>>());
        assert_eq!(session_head, *seqs.last().unwrap());
        assert_eq!(head, session_head - 1);
        assert!(revision as u64 > committed.revision);
        let watermark = fixture.first.observation_watermark_with_reset(
            ObserveAuthorization::Request(PRODUCT),
            ObserveTarget { session_id: &session, agent_id: AGENT },
        ).await.unwrap();
        assert_eq!((watermark.revision, watermark.timeline_reset_rev), (revision, revision));
        // The restored configuration is the one the read input `effective`
        // established — neither `config` nor the still-queued `pending` —
        // persisted as that declaration plus the next-generation input format
        // marker (`__input_format`, 2 = `PENDING_INPUT_FORMAT` in the store).
        let mut expected_effective = effective.clone();
        expected_effective["__input_format"] = json!(2);
        assert_eq!(serde_json::from_str::<Value>(&config).unwrap(), expected_effective);
        assert_eq!(
            fixture
                .first
                .confirm_run_commit(model)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(committed)
        );
        let restored_receipt: (i64, f64, bool) = query_as(
            "SELECT i.arrival, r.received_at, i.wake FROM inbox AS i JOIN inbox_receipt AS r USING (arrival)
               WHERE i.request_id = 'queued'",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(restored_receipt, (queued.arrival, queued.received_at, false));
        let same_message = fixture.message("queued", pending.as_object().unwrap());
        // The restore brought the first receipt back with its original arrival
        // and time: the same request number, still queued, replays that receipt.
        let (resubmit_agent, resubmit) = fixture.second
            .submit_pending_message(PreparedUserMessage { agent_id: "", ..same_message })
            .await.unwrap();
        assert_eq!(resubmit_agent, AGENT);
        assert_eq!(resubmit.admission, MessageAdmission::AlreadyDelivered(queued));
        assert!(resubmit.projection.is_none());
        // A queued request number replays its first receipt whatever the new
        // submission carries: a different body changes nothing and writes nothing.
        let (altered_agent, altered) = fixture.second
            .submit_pending_message(PreparedUserMessage { agent_id: "", body: "changed", ..same_message })
            .await.unwrap();
        assert_eq!(altered_agent, AGENT);
        assert_eq!(altered.admission, MessageAdmission::AlreadyDelivered(queued));
        assert!(altered.projection.is_none());
        assert!(fixture.first.wake_target(&session, AGENT).await.unwrap().is_none());
        let token = fixture.claim(AGENT).await;
        assert!(fixture.first.open_run(&session, AGENT, "next", &token).await.unwrap().is_none());
        fixture.send("new", pending.as_object().unwrap()).await;
        let token = fixture.claim(AGENT).await;
        let next = fixture.first.open_run(&session, AGENT, "next", &token).await.unwrap().unwrap();
        assert!(next.snapshot.context.iter().any(|message| message["kind"] == "run_interrupted"));
        assert!(next.snapshot.context.iter().any(|message| message["tool_call_id"] == "dispatched" && message["outcome"] == "interrupted"));
        assert!(next.snapshot.context.iter().any(|message| message["content"] == "queued"));
        let same_message = fixture.message("queued", pending.as_object().unwrap());
        // The request number has now been read, so it is free again: the same
        // submission is a new input with a later arrival, not a replay.
        let (again_agent, again) = fixture.second
            .submit_pending_message(PreparedUserMessage { agent_id: "", ..same_message })
            .await.unwrap();
        assert_eq!(again_agent, AGENT);
        let MessageAdmission::Delivered(again_receipt) = again.admission else {
            panic!("a read request number is a new delivery, got {:?}", again.admission)
        };
        assert!(again_receipt.arrival > queued.arrival, "{again_receipt:?} must follow {queued:?}");
    }).await;
}

// @proves AR-02 AR-08 AR-12 AR-15 BP-05 IB-03 SA-02
#[tokio::test]
async fn mysql_archive_preserves_full_delivery_keys_and_quiets_accepted_input() {
    with_mysql(|mut fixture| async move {
        let parent = format!("{}主 ", "m".repeat(176));
        let SessionAdmission::Created(session) = fixture.first.create_session_current(
            NewSession { product: PRODUCT, request_id: "long-parent", main_agent_id: &parent, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create the long parent identity") };
        fixture.session = session.clone();
        // `subagents[]` is a top-level declaration key; the dispatch below
        // selects the definition by name.
        let config = declaration_with(json!({"subagents": [{"name": "reader"}]}));
        submit(&fixture.first, fixture.message("dispatch-input", &config), &parent).await;
        let lease = fixture.claim(&parent).await;
        let opened = fixture.first.open_run(&session, &parent, RUN, &lease).await.unwrap().unwrap();
        let call = format!("{}调用", "c".repeat(158));
        let title = "task\0中文 ";
        let body = "body\0内容 ";
        let rows = [
            row(RunRowKind::StepStarted, "step-long", json!({})),
            row(RunRowKind::ModelCall, "model-long", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": call, "name": "DispatchSubagent", "arguments": {"name": "reader", "task": body, "task_title": title}},
                    {"id": "pending-archive", "name": "DispatchSubagent", "arguments": {"name": "reader", "task": body, "task_title": title}}
                ]}
            })),
        ];
        let start = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: &parent, run_id: RUN, lease: &lease,
            expected: opened.snapshot.version, rows: &rows,
        };
        let version = assert_new_commit(fixture.first.commit_run(start).await.unwrap());
        let rows = [row(RunRowKind::ToolDispatched, "dispatch-long", json!({
            "call_id": call, "arguments": {}, "allow_basis": {}
        }))];
        let request = RunCommit { expected: version, rows: &rows, ..start };
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            // BL-30: the child's own name, verbatim, next to its template.
            definition_name: "reader".into(), agent_name: Some("日志侦探".into()), title: Some(title.into()), task: body.into(),
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action };
        let dispatched = assert_new_commit(fixture.first.commit_run_with_delivery(
            request, delivery, RunWriteGuard::unrestricted(),
        ).await.unwrap());
        let child = child_agent_id_for(&session, &call).unwrap();
        let id = delivery_id_for(&session, &parent, dispatched.journal_seq, DeliveryKind::CreateSubagent);
        assert!(id.chars().count() > 190);
        let claim = fixture.first.claim_delivery(&id).await.unwrap().unwrap();
        assert!(matches!(fixture.second.archive_current(fixture.request(false, 120.0), "check-dispatch").await,
            Err(ArchiveError::CurrentBlocked { activity: "running", .. })));
        let delivery_ids: Vec<String> = query_scalar("SELECT delivery_id COLLATE utf8mb4_0900_ai_ci FROM delivery_outbox")
            .fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(delivery_ids, [id.clone()]);
        let DeliveryEffect::Applied { agent_id, inbox: Some(accepted), .. } = fixture.first
            .apply_delivery(&claim, "delivery-node").await.unwrap() else {
            panic!("fixture must apply the long dispatch")
        };
        assert_eq!(agent_id, child);
        let MessageAdmission::Delivered(receipt) = accepted.admission else {
            panic!("initial delivery must have an inbox receipt")
        };
        query("INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
                                               stable_device_id, runtime_instance_id, note, registered_at, product_id)
               VALUES (?, ?, 'process-1', 'launch-parent', 'offline-device', 'stable-device', 'original-runtime', ?, 1.0, ?),
                      (?, ?, 'process-1', 'launch-child', 'child-device', NULL, NULL, 'legacy', 1.0, ?)")
            .bind(&session).bind(&parent).bind(body).bind(PRODUCT.product_id)
            .bind(&session).bind(&child).bind(PRODUCT.product_id)
            .execute(&mut fixture.observer).await.unwrap();
        assert!(matches!(fixture.second.archive_current(fixture.request(false, 120.0), "check-processes").await,
            Err(ArchiveError::CurrentBlocked { activity: "running", .. })));
        assert_eq!(fixture.count("SELECT count(*) FROM delivery_outbox").await, 0);
        assert_eq!(fixture.count("SELECT count(*) FROM background_process").await, 2);
        let parent_note: String = query_scalar("SELECT note FROM background_process WHERE agent_id = ?")
            .bind(&parent).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(parent_note, body);

        type Pending = (i64, f64, String, String, String, String, String, bool, Option<bool>);
        const INPUT: &str = "SELECT i.arrival, r.received_at, i.source_key COLLATE utf8mb4_0900_ai_ci,
            i.request_id COLLATE utf8mb4_0900_ai_ci, i.origin, i.title, i.body, i.wake, i.requested_wake
            FROM inbox i JOIN inbox_receipt r USING (arrival) WHERE i.session_id = ? AND i.agent_id = ?";
        let frozen: Pending = query_as(INPUT).bind(&session).bind(&child)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!((frozen.0, frozen.1), (receipt.arrival, receipt.received_at));
        assert_eq!((&*frozen.2, &*frozen.3), (format!("{id}-inbox").as_str(), id.as_str()));
        assert_eq!(frozen.4, json!({"agent_id": parent}).to_string());
        assert!(frozen.7);
        const TRIGGER: &str = "SELECT content, content_digest,
                   CONVERT(delivery_digest USING utf8mb4) COLLATE utf8mb4_0900_ai_ci
            FROM journal WHERE session_id = ? AND agent_id = ? AND source_key = 'dispatch-long'";
        let frozen_fact: (String, String, String) = query_as(TRIGGER).bind(&session).bind(&parent)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!((frozen_fact.1.len(), frozen_fact.2.len()), (16, 64));

        let pending_rows = [row(RunRowKind::ToolDispatched, "dispatch-pending", json!({
            "call_id": "pending-archive", "arguments": {}, "allow_basis": {}
        }))];
        let pending = assert_new_commit(fixture.first.commit_run_with_delivery(
            RunCommit { expected: dispatched, rows: &pending_rows, ..request },
            ToolDelivery { dispatch_source_key: &pending_rows[0].source_key, action: &action },
            RunWriteGuard::unrestricted(),
        ).await.unwrap());
        let pending_id = delivery_id_for(&session, &parent, pending.journal_seq, DeliveryKind::CreateSubagent);
        let pending_child = child_agent_id_for(&session, "pending-archive").unwrap();
        fixture.execute("CREATE TRIGGER archive_delivery_fault BEFORE INSERT ON archive_block FOR EACH ROW
            BEGIN IF CHAR_LENGTH(NEW.agent_id) > 100 THEN SIGNAL SQLSTATE '45000'
                  SET MESSAGE_TEXT = 'fixture archive failure'; END IF; END").await;
        assert!(matches!(fixture.second.archive_current(fixture.request(true, 120.0), "close-deliveries").await,
                         Err(ArchiveError::Store(StoreError::Backend(_)))));
        assert_eq!(fixture.count("SELECT count(*) FROM archive_block").await, 0);
        assert_eq!(fixture.count("SELECT count(*) FROM delivery_outbox").await, 1);
        assert_eq!(fixture.count("SELECT count(*) FROM background_process").await, 2);
        assert_eq!(fixture.count("SELECT count(*) FROM view_agent WHERE creation_state = 'dispatched'").await, 1);
        fixture.execute("DROP TRIGGER archive_delivery_fault").await;

        let close = fixture.request(true, 120.0);
        let archived = fixture.second.archive_current(close, "close-deliveries").await.unwrap();
        assert_eq!(archived.abandoned_processes.len(), 2);
        for identity in &archived.abandoned_processes {
            assert_eq!(identity.key.session_id, session);
            assert_eq!(identity.key.process_id, "process-1");
            let actual = (identity.call_id.as_str(), identity.device_id.as_str(),
                identity.stable_device_id.as_deref(), identity.runtime_instance_id.as_deref());
            if identity.key.agent_id == parent {
                assert_eq!(actual, ("launch-parent", "offline-device", Some("stable-device"), Some("original-runtime")));
            } else {
                assert_eq!(identity.key.agent_id, child);
                assert_eq!(actual, ("launch-child", "child-device", None, None));
            }
        }
        assert_ne!(archived.abandoned_processes[0].key, archived.abandoned_processes[1].key);
        assert!(fixture.first.archive_current(close, "close-deliveries").await.unwrap().abandoned_processes.is_empty());
        assert_eq!(archived.stopped.len(), 1);
        assert_eq!(archived.stopped[0].agent_id, parent);
        assert!(archived.agents.contains(&pending_child));
        assert_eq!(fixture.count("SELECT count(*) FROM delivery_outbox").await, 0);
        assert_eq!(fixture.count("SELECT count(*) FROM background_process").await, 0);
        fixture.first.restore_current(fixture.target(), "restore-deliveries").await.unwrap();
        let restored: Pending = query_as(INPUT).bind(&session).bind(&child)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(restored, (frozen.0, frozen.1, frozen.2, frozen.3, frozen.4,
                              title.into(), body.into(), false, Some(true)));
        let settled: Pending = query_as(INPUT).bind(&session).bind(&pending_child)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert!(settled.0 > restored.0);
        assert_eq!((settled.2, settled.3, settled.4, settled.7, settled.8),
                   (format!("{pending_id}-inbox"), pending_id, restored.4, false, Some(true)));
        let (restored_call, name, task, agent_name): (String, String, String, Option<String>) = query_as(
            "SELECT parent_call_id COLLATE utf8mb4_0900_ai_ci, definition_name COLLATE utf8mb4_0900_ai_ci, task_title,
                    agent_name
             FROM view_agent WHERE session_id = ? AND agent_id = ?",
        ).bind(&session).bind(&child).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!((restored_call.as_str(), name.as_str(), task.as_str()), (call.as_str(), "reader", title));
        // BL-30: the name survives the archive and is rebuilt from session.created.
        assert_eq!(agent_name.as_deref(), Some("日志侦探"));
        let restored_fact: (String, String, String) = query_as(TRIGGER).bind(&session).bind(&parent)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(restored_fact, frozen_fact);
        assert!(fixture.second.wake_target(&session, &child).await.unwrap().is_none());
        assert_eq!(
            fixture
                .first
                .confirm_run_with_delivery(request, delivery)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(dispatched)
        );
    }).await;
}

// @proves AR-12 AR-15 O-03 O-04
#[tokio::test]
async fn mysql_archive_settles_the_result_of_an_accepted_child_stop() {
    with_mysql(|mut fixture| async move {
        const CHILD_RUN: &str = "child-run";
        fixture.add_child().await;
        let session = fixture.session.clone();
        query(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, origin, product_id)
             VALUES (?, ?, 'child-task', 'user_message', 'Child task', 'fixture', TRUE,
                     '{}', 'child-task', '{}', ?, ?)",
        )
        .bind(&session)
        .bind(CHILD)
        .bind(json!({"agent_id": AGENT}).to_string())
        .bind(PRODUCT.product_id)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        query(
            "INSERT INTO inbox_receipt (arrival, received_at)
             SELECT arrival, 12.5 FROM inbox WHERE session_id = ? AND agent_id = ?
               AND source_key = 'child-task'",
        )
        .bind(&session)
        .bind(CHILD)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        let lease = fixture.claim(CHILD).await;
        fixture
            .first
            .open_run(&session, CHILD, CHILD_RUN, &lease)
            .await
            .unwrap()
            .expect("the child task must start its Run");
        let stop_id = fixture
            .first
            .enqueue_subagent_stop(QueueSubagentStop {
                product: PRODUCT,
                session_id: &session,
                child_agent_id: CHILD,
            })
            .await
            .unwrap()
            .expect("the running child must have an accepted Stop");
        assert!(matches!(fixture.second.archive_current(fixture.request(false, 120.0), "check-stop").await,
            Err(ArchiveError::CurrentBlocked { activity: "running", .. })));
        let delivery_ids: Vec<String> = query_scalar("SELECT delivery_id COLLATE utf8mb4_0900_ai_ci FROM delivery_outbox")
            .fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(delivery_ids, [stop_id.clone()]);
        assert_eq!(fixture.count("SELECT count(*) FROM inbox WHERE kind = 'subagent_result'").await, 0);
        let archived = fixture
            .second
            .archive_current(fixture.request(true, 120.0), "close-pending-stop")
            .await
            .unwrap();
        let [stopped] = archived.stopped.as_slice() else {
            panic!("archive must report the Run closed by the queued Stop")
        };
        assert_eq!((stopped.agent_id.as_str(), stopped.run_id.as_str()), (CHILD, CHILD_RUN));
        assert_eq!(fixture.count("SELECT count(*) FROM delivery_outbox").await, 0);
        fixture.first.restore_current(fixture.target(), "restore-pending-stop").await.unwrap();
        let (end, source_key, content): (i64, String, String) = query_as(
            "SELECT seq, source_key COLLATE utf8mb4_0900_ai_ci, content FROM journal
             WHERE session_id = ? AND agent_id = ? AND run_id = ? AND type = 'run.ended'",
        )
        .bind(&session)
        .bind(CHILD)
        .bind(CHILD_RUN)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(source_key, stop_id);
        assert_eq!(serde_json::from_str::<Value>(&content).unwrap()["stop_reason"]["kind"], "user_stopped");
        let result_id = delivery_id_for(&session, CHILD, u64::try_from(end).unwrap(), DeliveryKind::ReturnResult);
        let results: Vec<(String, String, bool, Option<bool>)> = query_as(
            "SELECT request_id COLLATE utf8mb4_0900_ai_ci, origin, wake, requested_wake FROM inbox
             WHERE session_id = ? AND agent_id = ? AND kind = 'subagent_result'",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_all(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(results, [(result_id, json!({"agent_id": CHILD}).to_string(), false, Some(true))]);
        assert!(fixture.second.wake_target(&session, AGENT).await.unwrap().is_none());
    }).await;
}

// @scenario archive-purge-current-identity@f5a07613fcdb6d34
#[tokio::test]
async fn archive_and_expiry_roll_back_the_whole_session_on_failure() {
    with_mysql(async |mut fixture| {
        fixture.add_child().await;
        submit(&fixture.first, fixture.message("first", &declaration()), AGENT).await;
        let lease = fixture.claim(AGENT).await;
        let opened = fixture.first.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        fixture.execute("CREATE TRIGGER archive_fault BEFORE INSERT ON archive_block FOR EACH ROW
            BEGIN IF NEW.agent_id = 'z-child' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture pack'; END IF; END").await;
        assert!(matches!(fixture.second.archive_current(fixture.request(true, 120.0), "failed-active-archive").await,
            Err(ArchiveError::Store(StoreError::Backend(_)))));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block").await, 0);
        let main_head: i64 = query_scalar("SELECT MAX(seq) FROM journal WHERE agent_id = 'main'")
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(u64::try_from(main_head).unwrap(), opened.snapshot.version.journal_seq);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_agent WHERE status = 'running'").await, 1);
        assert!(matches!(fixture.first.lease_status(&fixture.session, AGENT, &lease).await.unwrap(), LeaseStatus::Held { .. }));
        fixture.execute("DROP TRIGGER archive_fault").await;
        fixture.second.archive_current(fixture.request(true, f64::EPSILON), "archive-expiring").await.unwrap();
        fixture.execute("UPDATE archive_block SET retention_until = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 3600 WHERE agent_id = 'z-child'").await;
        let before_partial = fixture.archive_blocks().await;
        let partial = fixture.second.purge_expired_archives(None).await.unwrap();
        assert_eq!((partial.blocks_cleared, partial.failed_sessions), (0, 0));
        assert_eq!(fixture.archive_blocks().await, before_partial);
        fixture.execute("UPDATE archive_block SET retention_until = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) - 1E0 WHERE agent_id = 'z-child';
            CREATE TRIGGER purge_fault BEFORE UPDATE ON archive_block FOR EACH ROW
            BEGIN IF NEW.agent_id = 'z-child' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture purge'; END IF; END").await;
        let before_failure = fixture.archive_blocks().await;
        let failed = fixture.second.purge_expired_archives(None).await.unwrap();
        assert_eq!((failed.blocks_cleared, failed.failed_sessions), (0, 1));
        assert_eq!(fixture.archive_blocks().await, before_failure);
        fixture.execute("DROP TRIGGER purge_fault").await;
        let cleared = fixture.second.purge_expired_archives(None).await.unwrap();
        assert_eq!((cleared.blocks_cleared, cleared.failed_sessions), (2, 0));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE payload IS NULL AND retention_until IS NULL").await, 2);
        assert!(matches!(fixture.second.restore_current(fixture.target(), "restore-after-clear").await,
            Err(ArchiveError::SessionNotFound)));
        assert!(matches!(fixture.first.acquire_lease(&fixture.session, AGENT, "late").await, Err(StoreError::SessionArchived)));
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_archive_purge_rechecks_the_deadline_after_a_peer_rearchives() {
    with_mysql(async |mut fixture| {
        fixture.add_child().await;
        let pending = fixture.send("pending", &Map::new()).await;
        let initial = fixture.second.archive_current(fixture.request(true, f64::EPSILON), "archive-before-scan").await.unwrap();
        assert_eq!(initial.agents, [AGENT, CHILD]);
        // The earlier candidate parks the purge after its scan, without locking the target.
        fixture.execute(
            "INSERT INTO archive_block (session_id, agent_id, product_id, payload, retention_until, packed_at)
             VALUES ('expiry-gate', 'main', 'archive-fixture', X'00', 0, 0)",
        ).await;
        fixture.execute("START TRANSACTION").await;
        query("SELECT 1 FROM archive_block
               WHERE product_id = ? AND session_id = 'expiry-gate' AND agent_id = 'main' FOR UPDATE")
            .bind(PRODUCT.product_id)
            .fetch_one(&mut fixture.observer).await.unwrap();
        let archiver = fixture.second.clone();
        let purge = tokio::spawn(async move { archiver.purge_expired_archives(None).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let parked: bool = query_scalar(
                    "SELECT EXISTS (
                        SELECT 1 FROM performance_schema.data_lock_waits AS w
                        JOIN performance_schema.data_locks AS l
                          ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                        WHERE w.BLOCKING_THREAD_ID = PS_CURRENT_THREAD_ID()
                          AND l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'archive_block'
                    )",
                ).fetch_one(&mut fixture.observer).await.unwrap();
                if parked {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("purge must reach the gate after scanning");

        assert_eq!(fixture.first.restore_current(fixture.target(), "restore-after-scan").await.unwrap(), [AGENT, CHILD]);
        let current = fixture.first.archive_current(fixture.request(true, 3600.0), "rearchive-after-scan").await.unwrap();
        assert!(current.retention_until.unwrap() > initial.retention_until.unwrap());
        fixture.execute("COMMIT").await;
        let report = purge.await.unwrap().unwrap();
        assert_eq!((report.blocks_cleared, report.failed_sessions), (1, 0));
        let blocks = fixture.archive_blocks().await;
        assert_eq!(blocks.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(), [AGENT, CHILD]);
        assert!(blocks.iter().all(|row| row.1 == current.retention_until && row.2.is_some()));

        let restore_id = "restore-rearchived";
        let restored = fixture.first.restore_current(fixture.target(), restore_id).await.unwrap();
        assert_eq!(restored, [AGENT, CHILD]);
        assert_eq!(fixture.second.restore_current(fixture.target(), restore_id).await.unwrap(), restored);
        let input: (i64, f64, String) = query_as(
            "SELECT i.arrival, r.received_at, i.body COLLATE utf8mb4_0900_ai_ci
             FROM inbox i JOIN inbox_receipt r USING (arrival) WHERE i.session_id = ? AND i.agent_id = ?",
        ).bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(input, (pending.arrival, pending.received_at, "pending".into()));
    }).await;
}

#[tokio::test]
async fn delete_respects_owner_and_policy_and_expiry_advances_its_bounded_cursor() {
    with_mysql(async |mut fixture| {
        let foreign = ArchiveTarget { product: ProductSource { product_id: "other-product", ..PRODUCT }, ..fixture.target() };
        assert!(matches!(fixture.first.archive_current(ArchiveSession { target: foreign, ..fixture.request(true, 120.0) }, "foreign-archive").await,
            Err(ArchiveError::SessionNotFound)));
        assert!(matches!(fixture.first.delete_current(fixture.target(), true).await, Err(ArchiveError::SessionNotArchived)));
        let packed = fixture.first.archive_current(fixture.request(false, 120.0), "archive-to-delete").await.unwrap();
        assert_eq!(packed.rows_packed, 2);
        assert!(matches!(fixture.second.delete_current(foreign, true).await, Err(ArchiveError::SessionNotFound)));
        assert!(matches!(fixture.second.delete_current(fixture.target(), false).await, Err(ArchiveError::DeleteDisabled)));
        assert_eq!(fixture.second.delete_current(fixture.target(), true).await.unwrap(), [AGENT]);
        assert!(matches!(fixture.second.delete_current(fixture.target(), true).await, Err(ArchiveError::SessionNotFound)));
        assert!(matches!(fixture.first.archive_current(fixture.request(false, 120.0), "archive-to-delete").await,
            Err(ArchiveError::SessionNotFound)));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE product_id = 'archive-fixture' AND payload IS NULL").await, 1);

        fixture.execute("INSERT INTO archive_block (session_id, agent_id, product_id, payload, retention_until, packed_at, rev)
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 101)
            SELECT CONCAT('page-', LPAD(i,3,'0')), 'main', 'archive-fixture', X'00', 1E0, 0E0, 1 FROM n").await;
        let page = fixture.second.purge_expired_archives(None).await.unwrap();
        assert_eq!((page.blocks_cleared, page.failed_sessions), (100, 0));
        let cursor = page.next_cursor.as_ref().expect("a full expiry page has a cursor");
        let tail = fixture.second.purge_expired_archives(Some(cursor)).await.unwrap();
        assert_eq!((tail.blocks_cleared, tail.failed_sessions), (1, 0));
        assert!(tail.next_cursor.is_none());
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE payload IS NULL").await, 102);
    }).await;
}
