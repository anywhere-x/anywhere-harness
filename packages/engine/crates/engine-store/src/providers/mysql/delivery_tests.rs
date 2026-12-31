//! MySQL delivery contracts. Every case owns a fresh schema in a private fixture.

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection}, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar, raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

use crate::store::{
    BackgroundProcessNotice, BackgroundProcessOutcome, BackgroundProcessTiming, ChildDispatch,
    ChildPermission, ChildProgress, CreateSessionWithBackground, CreationBackground,
    CrossAgentDeliveryStore, DeliveryCandidate, DeliveryCommitStore, DeliveryEffect, DeliveryFailure,
    InternalInboxKind, InternalInboxMessage, LeaseStatus, LeaseStore, LeaseToken, MessageAdmission, NewSession,
    PendingStop, PreparedUserMessage, ProductSource, QueueSubagentStop, ReplayReceipt, RunCommit,
    RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
    RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError,
    ToolDelivery, ToolDeliveryAction, WakeStore, child_agent_id_for,
};

use super::super::{MysqlProvider, database::db_now, internal_inbox, run_state::Target};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "delivery-fixture", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
};
const PARENT_RUN: &str = "parent-run";
const CHILD_RUN: &str = "child-run";

struct Fixture {
    db: MysqlProvider,
    inspect: MySqlConnection,
    session: String,
    main: String,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let db = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10)).await.unwrap();
        db.initialize_schema().await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', 'fixture')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        // Delivery ids concatenate the complete sender and session, so this
        // makes the create id and its `-inbox` variant exceed 190 characters.
        let main = "α".repeat(185);
        let SessionAdmission::Created(session) = db.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: &main, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("expected a fresh session") };
        Self { db, inspect, session, main }
    }

    async fn admission(&self) {
        let config = object(json!({
            "models": [{
                "id": "fixed", "name": "fixed", "provider": "openai-responses",
                "base_url": "http://127.0.0.1:9/v1",
            }],
            "agent": {"name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixed"}},
            "subagents": [{"name": "reader"}],
        }));
        let (agent_id, scheduled) = self.db.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &self.session, agent_id: "", request_id: "start",
            body: "begin", title: Some("Start"), config: &config, metadata: None,
        }).await.unwrap();
        assert_eq!(agent_id, self.main);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    }

    async fn open(&self, agent: &str, run: &str) -> (LeaseToken, RunVersion) {
        let lease = self.db.acquire_lease(&self.session, agent, "worker").await.unwrap().unwrap().token;
        let opened = self.db.open_run(&self.session, agent, run, &lease).await.unwrap().unwrap();
        (lease, opened.snapshot.version)
    }

    fn request<'a>(&'a self, agent: &'a str, run: &'a str, lease: &'a LeaseToken,
        expected: RunVersion, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
        RunCommit { product_id: PRODUCT.product_id, session_id: &self.session, agent_id: agent, run_id: run, lease, expected, rows }
    }

    async fn due(&self) -> Vec<DeliveryCandidate> {
        self.db.due_deliveries(self.db.delivery_scan_boundary().await.unwrap(), None, 10).await.unwrap()
    }

    async fn apply(&self, id: &str) -> DeliveryEffect {
        let claim = self.db.claim_delivery(id).await.unwrap().unwrap();
        self.db.apply_delivery(&claim, "pump").await.unwrap()
    }

    async fn dispatch_child(&self) -> (String, LeaseToken, RunVersion) {
        self.admission().await;
        let (lease, version) = self.open(&self.main, PARENT_RUN).await;
        let model = model("parent", Some("create-call"), "");
        let version = committed(self.db.commit_run(self.request(&self.main, PARENT_RUN, &lease, version, &model)).await.unwrap());
        (child_agent_id_for(&self.session, "create-call").unwrap(), lease, version)
    }

    async fn sql(&mut self, sql: &str) {
        self.inspect.execute(raw_sql(sql)).await.unwrap();
    }

    async fn wait_for_row_lock_waiter(&mut self, table: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let parked: bool = query_scalar(
                    "SELECT EXISTS (
                        SELECT 1 FROM performance_schema.data_lock_waits AS w
                        JOIN performance_schema.data_locks AS l
                          ON l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                        WHERE w.BLOCKING_THREAD_ID = PS_CURRENT_THREAD_ID()
                          AND l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = ? AND l.LOCK_TYPE = 'RECORD'
                    )",
                ).bind(table).fetch_one(&mut self.inspect).await.unwrap();
                if parked { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("expected a writer waiting on the fixture's {table} record lock"));
    }

    async fn child_state(&mut self, child: &str) -> Option<String> {
        query_scalar("SELECT creation_state COLLATE utf8mb4_0900_ai_ci FROM view_agent WHERE agent_id = ?")
            .bind(child).fetch_optional(&mut self.inspect).await.unwrap()
    }

    async fn worker_statements(&mut self) -> i64 {
        query_scalar(
            "SELECT CAST(COALESCE(SUM(p.COUNT_EXECUTE), 0) AS SIGNED)
             FROM performance_schema.prepared_statements_instances AS p
             JOIN performance_schema.threads AS t ON t.THREAD_ID = p.OWNER_THREAD_ID
             WHERE t.PROCESSLIST_DB = DATABASE() AND t.THREAD_ID <> PS_CURRENT_THREAD_ID()",
        ).fetch_one(&mut self.inspect).await.unwrap()
    }

    async fn put(&self, message: &InternalInboxMessage) -> Result<crate::store::InternalInboxReceipt, StoreError> {
        let mut conn = self.db.begin_locked(&self.session).await?;
        let target = Target { session_id: &self.session, agent_id: &self.main };
        let receipt = internal_inbox::put_for_product(&mut conn, target, PRODUCT.product_id, message).await?;
        conn.commit().await?;
        Ok(receipt)
    }
}

async fn with_mysql<Fut>(test: impl FnOnce(Fixture) -> Fut + Send + 'static)
where Fut: Future<Output = ()> + Send + 'static {
    let options = env::var("ANYWHERE_TEST_MYSQL_URL").expect("set an isolated loopback MySQL fixture")
        .parse::<MySqlConnectOptions>().expect("invalid isolated fixture options").disable_statement_logging();
    assert_eq!(options.get_host(), "127.0.0.1");
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))").fetch_one(&mut setup).await.unwrap();
    assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_delivery_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut setup).await.unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move { test(Fixture::new(options).await).await }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut setup).await.unwrap();
    result.unwrap();
}

fn object(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

fn fact(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.to_owned(), content: object(content) }
}

fn committed(receipt: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = receipt else { panic!("expected a fresh commit") };
    version
}

fn model(key: &str, call_id: Option<&str>, body: &str) -> [RunCommitRow; 2] {
    let calls: Vec<_> = call_id.into_iter().map(|id| json!({"id":id,"name":"Fixture","arguments":{}})).collect();
    [fact(RunRowKind::StepStarted, &format!("step-{key}"), json!({})),
     fact(RunRowKind::ModelCall, &format!("model-{key}"), json!({"outcome":"completed", "attempts":1,"retries":[],
            "message":{"role":"assistant","content":body,"tool_calls":calls}}))]
}

fn dispatched(call: &str) -> RunCommitRow {
    fact(RunRowKind::ToolDispatched, &format!("dispatch-{call}"), json!({"call_id":call,"arguments":{},"allow_basis":{}}))
}

fn close_tool(call: &str) -> [RunCommitRow; 2] {
    [fact(RunRowKind::ToolEnded, &format!("tool-ended-{call}"), json!({"call_id":call,"outcome":"completed",
        "message":{"role":"tool","content":"accepted","tool_call_id":call,"tool_name":"Fixture","is_error":false}})),
     fact(RunRowKind::StepEnded, &format!("step-ended-{call}"), json!({"outcome":"completed"}))]
}

fn child_action() -> ToolDeliveryAction {
    ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(), title: Some("Task title".into()), task: "Read the fixture".into(),
        agent_name: None,
        config: object(json!({"model":{"name":"fixed"}})), permission: ChildPermission::Inherit,
        background: vec![json!({"role":"user","content":"inherited"})], workspaces: None,
    })
}

#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_is_atomic_at_both_ends_and_fences_old_claims() {
    with_mysql(|mut f| async move {
        let (child, lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        let action = child_action();
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action };
        f.sql("CREATE TRIGGER reject_outbox BEFORE INSERT ON delivery_outbox FOR EACH ROW SIGNAL SQLSTATE '45000'").await;
        assert!(f.db.commit_run_with_delivery(f.request(&f.main, PARENT_RUN, &lease, head, &rows), delivery, RunWriteGuard::unrestricted()).await.is_err());
        assert_eq!(f.db.confirm_run_with_delivery(f.request(&f.main, PARENT_RUN, &lease, head, &rows), delivery).await.unwrap(), None);
        assert!(f.child_state(&child).await.is_none());
        assert!(f.due().await.is_empty());
        f.sql("DROP TRIGGER reject_outbox").await;

        let accepted = committed(f.db.commit_run_with_delivery(f.request(&f.main, PARENT_RUN, &lease, head, &rows),
            delivery, RunWriteGuard::unrestricted()).await.unwrap());
        let id = f.due().await.pop().unwrap().delivery_id;
        assert!(id.chars().count() > 190);
        assert_eq!(f.child_state(&child).await.as_deref(), Some("dispatched"));
        let inflight: i64 = query_scalar("SELECT count(*) FROM delivery_outbox
                         WHERE session_id = ? AND source_agent = ? AND kind = 'create_subagent'")
            .bind(&f.session).bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(inflight, 1, "the dispatched create is the one in-flight A-07 source");
        let claim = f.db.claim_delivery(&id).await.unwrap().unwrap();
        assert!(f.db.claim_delivery(&id).await.unwrap().is_none());
        let parent_rev: i64 = query_scalar("SELECT rev FROM view_agent WHERE agent_id = ?")
            .bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        f.sql("CREATE TABLE child_inbox_write_probe (rev BIGINT, agent_rev BIGINT, inbox_rev BIGINT, marked BIGINT)").await;
        f.sql("CREATE TRIGGER count_child_inbox_writes AFTER UPDATE ON view_agent FOR EACH ROW
               INSERT INTO child_inbox_write_probe
               SELECT NEW.rev, NEW.agent_rev, NEW.inbox_rev, NEW.subagent_change_rev
               WHERE NEW.parent_agent_id IS NOT NULL AND OLD.creation_state = 'created'").await;
        f.sql("CREATE TRIGGER reject_ack BEFORE DELETE ON delivery_outbox FOR EACH ROW SIGNAL SQLSTATE '45000'").await;
        assert!(f.db.apply_delivery(&claim, "pump").await.is_err());
        assert_eq!(f.child_state(&child).await.as_deref(), Some("dispatched"));
        let after_rollback: i64 = query_scalar("SELECT rev FROM view_agent WHERE agent_id = ?")
            .bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(after_rollback, parent_rev);
        let rows_without_effect: bool = query_scalar("SELECT NOT EXISTS(SELECT 1 FROM inbox WHERE agent_id = ?)
                         AND NOT EXISTS(SELECT 1 FROM journal WHERE agent_id = ?)")
            .bind(&child).bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert!(rows_without_effect);
        f.sql("DROP TRIGGER reject_ack").await;
        f.sql("UPDATE delivery_outbox SET claim_until = 0").await;
        let next = f.db.claim_delivery(&id).await.unwrap().unwrap();
        assert_ne!(claim.token, next.token);
        assert!(!f.db.retry_delivery(&claim).await.unwrap());
        assert_eq!(f.db.apply_delivery(&claim, "pump").await.unwrap(), DeliveryEffect::NotClaimed);

        let (conn, stored, _) = f.db.lock_claimed_delivery(&next).await.unwrap().unwrap();
        conn.commit().await.unwrap();
        let message = stored.action().unwrap()
            .message(&stored.delivery_id, &stored.source_agent, stored.principal().unwrap()).unwrap();
        let DeliveryEffect::Applied { agent_id, inbox: Some(receipt), .. } = f.db.apply_delivery(&next, "pump").await.unwrap()
        else { panic!("expected atomic creation and inbox receipt") };
        assert_eq!(agent_id, child);
        assert_eq!(f.db.apply_delivery(&next, "pump").await.unwrap(), DeliveryEffect::NotClaimed);
        let mut replay = f.db.begin_locked(&f.session).await.unwrap();
        let target = Target { session_id: &f.session, agent_id: &child };
        let repeated = internal_inbox::put_for_product(&mut replay, target, PRODUCT.product_id, &message).await.unwrap();
        replay.commit().await.unwrap();
        let MessageAdmission::Delivered(original) = receipt.admission else { panic!("expected new inbox row") };
        assert_eq!(repeated.admission, MessageAdmission::AlreadyDelivered(original));
        assert!(repeated.projection.is_none());
        let writes: Vec<(i64, i64, i64, i64)> = query_as("SELECT rev, agent_rev, inbox_rev, marked FROM child_inbox_write_probe")
            .fetch_all(&mut f.inspect).await.unwrap();
        assert_eq!(writes.len(), 1, "new inbox receipt must update the created child once");
        let projection = receipt.projection.unwrap();
        let child_rev = projection.committed;
        assert_eq!(writes[0], (child_rev, child_rev, child_rev, parent_rev + 1));
        let after_delivery: i64 = query_scalar("SELECT rev FROM view_agent WHERE agent_id = ?")
            .bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(after_delivery, parent_rev + 1);
        assert_eq!(receipt.wake.unwrap().agent_id, child);
        assert!(f.due().await.is_empty());
        let inflight: i64 = query_scalar("SELECT count(*) FROM delivery_outbox
                         WHERE session_id = ? AND source_agent = ? AND kind = 'create_subagent'")
            .bind(&f.session).bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(inflight, 0, "an applied create is no longer a waitable source");
        assert_eq!(
            f.db.confirm_run_with_delivery(
                f.request(&f.main, PARENT_RUN, &lease, head, &rows),
                delivery,
            )
            .await
            .unwrap()
            .map(|receipt| receipt.version),
            Some(accepted)
        );
        let mut changed = child_action();
        if let ToolDeliveryAction::CreateSubagent(data) = &mut changed { data.task = "different task".into(); }
        assert!(matches!(f.db.confirm_run_with_delivery(f.request(&f.main, PARENT_RUN, &lease, head, &rows),
            ToolDelivery { action: &changed, ..delivery }).await, Err(StoreError::RequestConflict)));
        let (request, source, parent, requested): (String, String, String, bool) = query_as(
            "SELECT request_id COLLATE utf8mb4_0900_ai_ci, source_key COLLATE utf8mb4_0900_ai_ci,
             JSON_UNQUOTE(JSON_EXTRACT(origin, '$.agent_id')) COLLATE utf8mb4_0900_ai_ci, requested_wake FROM inbox WHERE agent_id = ?",
        ).bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!((request, source, parent, requested), (id.clone(), format!("{id}-inbox"), f.main.clone(), true));
        let (child_lease, _) = f.open(&child, CHILD_RUN).await;
        assert_eq!(f.db.lease_status(&f.session, &child, &child_lease).await.unwrap() != LeaseStatus::Lost, true);
        let full_request: String = query_scalar("SELECT config_request_id COLLATE utf8mb4_0900_ai_ci FROM view_agent WHERE agent_id = ?")
            .bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(full_request, id);
    }).await;
}

// @proves O-05 O-06 O-09
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_pumps_skip_locked_rows_and_reserve_disjoint_pages() {
    with_mysql(|mut f| async move {
        f.sql("UPDATE delivery_order SET recorded_through = id").await;
        f.sql("INSERT INTO delivery_outbox (recorded_seq, product_id, delivery_id, session_id,
            source_agent, target_agent, kind, content, recorded_at, next_attempt_at)
            SELECT id, 'delivery-fixture', CONCAT('queued-', id), CONCAT('session-', id),
                   'main', 'child', 'resume', '{}', 0, 0 FROM delivery_order WHERE id <= 4").await;
        let boundary = f.db.delivery_scan_boundary().await.unwrap();
        f.sql("START TRANSACTION").await;
        f.sql("SELECT recorded_seq FROM delivery_outbox WHERE recorded_seq = 1 FOR UPDATE").await;
        let first = tokio::time::timeout(Duration::from_secs(5), f.db.delivery_page(boundary, None, 2))
            .await.expect("a blocked head stalled independent sessions").unwrap();
        let second = f.db.delivery_page(boundary, None, 2).await.unwrap();
        f.sql("ROLLBACK").await;
        assert_eq!(first.iter().map(|(row, _)| row.cursor.recorded_seq).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].0.cursor.recorded_seq, 4);
        let mut tokens = std::collections::HashSet::new();
        for (row, claim) in first.iter().chain(&second) {
            let claim = claim.as_ref().expect("the scan must return a committed claim");
            assert_eq!(row.delivery_id, claim.delivery_id);
            assert!(tokens.insert(&claim.token));
            assert!(f.db.claim_delivery_candidate(row).await.unwrap().is_none());
        }
        assert_eq!(f.due().await[0].cursor.recorded_seq, 1);
        f.sql("UPDATE delivery_outbox SET claim_until = 0 WHERE recorded_seq = 2").await;
        assert_eq!(f.db.apply_delivery(first[0].1.as_ref().unwrap(), "late").await.unwrap(), DeliveryEffect::NotClaimed);
    }).await;
}

// @proves O-01 O-05 O-09
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_scan_freezes_each_order_counter_independently() {
    with_mysql(|mut f| async move {
        let (_, lease, head) = f.dispatch_child().await;
        // One counter is ahead. A late commit from a slower counter can have a
        // smaller sequence and an already due timestamp, but belongs to the next scan.
        let lane = super::order_counter(&f.session);
        let other = lane % 32 + 1;
        let advanced = query("UPDATE delivery_order SET recorded_through = id + 320 WHERE id = ?")
            .bind(other).execute(&mut f.inspect).await.unwrap();
        assert_eq!(advanced.rows_affected(), 1);
        let mut boundary = f.db.delivery_scan_boundary().await.unwrap();
        assert_eq!(boundary.recorded_through, other + 320);
        f.sql("START TRANSACTION").await;
        query("SELECT id FROM delivery_order WHERE id = ? FOR UPDATE").bind(other)
            .fetch_one(&mut f.inspect).await.unwrap();
        let rows = [dispatched("create-call")];
        let accepted = tokio::time::timeout(Duration::from_secs(5), f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &child_action() },
            RunWriteGuard::unrestricted(),
        )).await.expect("unrelated counter blocked dispatch");
        f.sql("ROLLBACK").await;
        committed(accepted.unwrap());
        boundary.now = f.db.delivery_scan_boundary().await.unwrap().now;
        assert!(f.db.due_deliveries(boundary, None, 10).await.unwrap().is_empty());
        assert_eq!(f.due().await[0].cursor.recorded_seq, lane);
    }).await;
}

// @proves O-01 O-05
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_does_not_hold_order_while_projecting_dispatch() {
    with_mysql(|mut f| async move {
        let (_, lease, head) = f.dispatch_child().await;
        f.sql("START TRANSACTION").await;
        query_scalar::<_, i64>(
            "SELECT last_seq FROM view_timeline WHERE session_id = ? AND agent_id = ?
               AND entry_key = 'tool:create-call' FOR UPDATE",
        ).bind(&f.session).bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        let peer = f.db.clone();
        let (session, main) = (f.session.clone(), f.main.clone());
        let writer = tokio::spawn(async move {
            let rows = [dispatched("create-call")];
            peer.commit_run_with_delivery(
                RunCommit { product_id: PRODUCT.product_id, session_id: &session, agent_id: &main, run_id: PARENT_RUN, lease: &lease, expected: head, rows: &rows },
                ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &child_action() },
                RunWriteGuard::unrestricted(),
            ).await
        });
        f.wait_for_row_lock_waiter("view_timeline").await;
        let order = query_scalar::<_, i64>("SELECT recorded_through FROM delivery_order WHERE id = ? FOR UPDATE NOWAIT")
            .bind(super::order_counter(&f.session)).fetch_one(&mut f.inspect).await;
        f.sql("ROLLBACK").await;
        let receipt = writer.await.unwrap();
        let before = order.expect("a blocked source projection must leave the session’s order row available");
        committed(receipt.unwrap());
        let due = f.due().await;
        assert_eq!(due.len(), 1);
        assert_eq!(before, 0);
        assert_eq!(due[0].cursor.recorded_seq, super::order_counter(&f.session));
    }).await;
}

// @proves O-01 L-04
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_rechecks_child_lease_after_waiting_on_order() {
    with_mysql(|mut f| async move {
        let (child, parent_lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &parent_lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &child_action() },
            RunWriteGuard::unrestricted(),
        ).await.unwrap();
        f.apply(&f.due().await[0].delivery_id).await;
        let (lease, head) = f.open(&child, CHILD_RUN).await;
        // A direct child commit needs only one write to its locked parent:
        // reserve the journal range and publish the directory version together.
        f.sql("CREATE TABLE parent_write_probe (rev BIGINT, head BIGINT)").await;
        f.sql("CREATE TRIGGER count_parent AFTER UPDATE ON view_agent FOR EACH ROW
               INSERT INTO parent_write_probe SELECT NEW.rev, NEW.journal_head WHERE NEW.parent_agent_id IS NULL").await;
        let rows = model("answer", None, "final answer");
        let head = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &rows)).await.unwrap());
        let writes: Vec<(i64, i64)> = query_as("SELECT rev, head FROM parent_write_probe")
            .fetch_all(&mut f.inspect).await.unwrap();
        assert_eq!(writes.len(), 1, "split parent updates");
        assert_eq!(writes[0].1 as u64, head.journal_seq);
        let marked: i64 = query_scalar("SELECT subagent_change_rev FROM view_agent WHERE agent_id = ?")
            .bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(marked, writes[0].0);
        let rows = [fact(RunRowKind::StepEnded, "answer-end", json!({"outcome":"completed"})),
            fact(RunRowKind::RunEnded, "child-end", json!({"outcome":"completed","stop_reason":{"kind":"model_completed","text":"done"}}))];

        let deadline: f64 = query_scalar(concat!("SELECT ", db_now!(), " + 4.0"))
            .fetch_one(&mut f.inspect).await.unwrap();
        query("UPDATE lease SET expires_at = ? WHERE session_id = ? AND agent_id = ?")
            .bind(deadline).bind(&f.session).bind(&child).execute(&mut f.inspect).await.unwrap();
        f.sql("START TRANSACTION").await;
        let before: i64 = query_scalar("SELECT recorded_through FROM delivery_order WHERE id = ? FOR UPDATE")
            .bind(super::order_counter(&f.session)).fetch_one(&mut f.inspect).await.unwrap();
        let peer = f.db.clone();
        let (session, agent, token, terminal) = (f.session.clone(), child.clone(), lease.clone(), rows.clone());
        let writer = tokio::spawn(async move {
            peer.commit_run(RunCommit { product_id: PRODUCT.product_id, session_id: &session, agent_id: &agent, run_id: CHILD_RUN,
                lease: &token, expected: head, rows: &terminal }).await
        });
        f.wait_for_row_lock_waiter("delivery_order").await;
        let live: bool = query_scalar(concat!("SELECT ? > ", db_now!()))
            .bind(deadline).fetch_one(&mut f.inspect).await.unwrap();
        assert!(live, "the terminal must have reached the contended row before its lease expired");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let expired: bool = query_scalar(concat!("SELECT ? <= ", db_now!()))
                    .bind(deadline).fetch_one(&mut f.inspect).await.unwrap();
                if expired { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("the test lease should expire on the database clock");
        f.sql("ROLLBACK").await;
        let result = writer.await.unwrap();
        assert!(matches!(result, Err(StoreError::LeaseDenied)), "got {result:?}");

        let request = f.request(&child, CHILD_RUN, &lease, head, &rows);
        assert_eq!(f.db.confirm_run_commit(request).await.unwrap(), None);
        assert_eq!(f.db.delivery_scan_boundary().await.unwrap().recorded_through, before);
        assert!(f.due().await.is_empty());
        let (status, seq, retained_lease): (String, i64, bool) = query_as(
            "SELECT a.status COLLATE utf8mb4_0900_ai_ci, a.folded_through,
                    EXISTS (SELECT 1 FROM lease AS l WHERE l.session_id = a.session_id
                              AND l.agent_id = a.agent_id AND l.token = ?)
             FROM view_agent AS a WHERE a.session_id = ? AND a.agent_id = ?",
        ).bind(&lease.0).bind(&f.session).bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!((status.as_str(), seq as u64, retained_lease), ("running", head.journal_seq, true));
    }).await;
}

// @proves O-03 O-06
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_checks_the_claim_after_waiting_on_the_session() {
    with_mysql(|mut f| async move {
        let (child, lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &child_action() },
            RunWriteGuard::unrestricted(),
        ).await.unwrap();
        let candidate = f.due().await.pop().unwrap();
        assert_eq!(candidate.session_id, f.session);
        let id = candidate.delivery_id.clone();

        f.sql("START TRANSACTION").await;
        query_scalar::<_, i64>("SELECT CAST(1 AS SIGNED) FROM view_agent WHERE main_session_id = ? FOR UPDATE")
            .bind(&f.session).fetch_one(&mut f.inspect).await.unwrap();
        // A scan can reserve the outbox row while a writer owns the session.
        // Only application needs to enter that session and recheck the token.
        let boundary = f.db.delivery_scan_boundary().await.unwrap();
        let mut page = tokio::time::timeout(Duration::from_secs(5), f.db.delivery_page(boundary, None, 1))
            .await.expect("the page waited for the session").unwrap();
        let (reserved, claim) = page.pop().expect("the outbox row is due");
        let claim = claim.expect("the page must reserve the row");
        assert_eq!(reserved, candidate);
        assert!(f.db.claim_delivery_candidate(&candidate).await.unwrap().is_none());
        let before = f.worker_statements().await;
        let peer = f.db.clone();
        let waiting = tokio::spawn(async move { peer.apply_delivery(&claim, "blocked-pump").await });
        f.wait_for_row_lock_waiter("view_agent").await;
        f.sql("UPDATE delivery_outbox SET claim_until = 0").await;
        f.sql("COMMIT").await;
        assert_eq!(waiting.await.unwrap().unwrap(), DeliveryEffect::NotClaimed);
        let statements = f.worker_statements().await - before;
        assert!((1..=3).contains(&statements), "expired application executed {statements} prepared statements");
        assert_eq!(f.child_state(&child).await.as_deref(), Some("dispatched"));
        assert_eq!(f.due().await[0].delivery_id, id);
        assert!(matches!(f.apply(&id).await, DeliveryEffect::Applied { ref agent_id, .. } if *agent_id == child));
    }).await;
}

// @proves O-03 O-06
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_page_applies_only_the_live_claim_once() {
    with_mysql(|mut f| async move {
        let (child, lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &child_action() },
            RunWriteGuard::unrestricted(),
        ).await.unwrap();
        let boundary = f.db.delivery_scan_boundary().await.unwrap();
        let (_, claim) = f.db.delivery_page(boundary, None, 1).await.unwrap().pop().unwrap();
        let claim = claim.unwrap();

        let mut wrong_token = claim.clone();
        wrong_token.token = "replaced-claim".into();
        assert_eq!(
            f.db.apply_delivery(&wrong_token, "pump").await.unwrap(),
            DeliveryEffect::NotClaimed,
        );
        assert_eq!(f.child_state(&child).await.as_deref(), Some("dispatched"));

        assert!(matches!(
            f.db.apply_delivery(&claim, "pump").await.unwrap(),
            DeliveryEffect::Applied { agent_id, inbox: Some(_), .. } if agent_id == child
        ));
        assert_eq!(f.child_state(&child).await.as_deref(), Some("created"));
        assert_eq!(
            f.db.apply_delivery(&claim, "pump").await.unwrap(),
            DeliveryEffect::NotClaimed,
        );
    }).await;
}

// @proves O-03 O-06
#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_does_not_wait_for_another_products_main_row() {
    with_mysql(|mut f| async move {
        let (child, lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &child_action() },
            RunWriteGuard::unrestricted(),
        ).await.unwrap();
        let boundary = f.db.delivery_scan_boundary().await.unwrap();
        let (_, claim) = f.db.delivery_page(boundary, None, 1).await.unwrap().pop().unwrap();
        let claim = claim.unwrap();

        query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                     folded_through, journal_head, rev, agent_rev, inbox_rev)
             VALUES ('aaa-other-product', ?, ?, 'created', 'idle', 1, 1, 1, 1, 0)",
        ).bind(&f.session).bind(&f.main).execute(&mut f.inspect).await.unwrap();
        f.sql("START TRANSACTION").await;
        query("SELECT agent_id FROM view_agent FORCE INDEX (view_agent_main)
               WHERE product_id = 'aaa-other-product' AND main_session_id = ? FOR UPDATE")
            .bind(&f.session).fetch_one(&mut f.inspect).await.unwrap();
        let effect = tokio::time::timeout(Duration::from_secs(5), f.db.apply_delivery(&claim, "pump")).await;
        f.sql("ROLLBACK").await;

        assert!(matches!(
            effect.expect("applying the owner's delivery waited for the foreign main row").unwrap(),
            DeliveryEffect::Applied { agent_id, inbox: Some(_), .. } if agent_id == child
        ));
        assert_eq!(f.child_state(&child).await.as_deref(), Some("created"));
    }).await;
}

#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_run_replay_distinguishes_plain_dispatch_from_delivery() {
    with_mysql(|f| async move {
        let (child, parent_lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        let create = child_action();
        f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &parent_lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &create },
            RunWriteGuard::unrestricted(),
        ).await.unwrap();
        let creation = f.due().await.pop().unwrap().delivery_id;
        f.apply(&creation).await;
        let (lease, head) = f.open(&child, CHILD_RUN).await;
        let rows = model("progress", Some("report-call"), "");
        let head = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &rows)).await.unwrap());
        let [tool, step] = close_tool("report-call");
        // The dispatch is not the replay anchor. Message leaves the dispatch body untouched.
        let rows = [dispatched("report-call"), tool, step];
        let request = f.request(&child, CHILD_RUN, &lease, head, &rows);
        let progress = ChildProgress { title: "Progress".into(), body: "checkpoint".into(), wake: false };
        let action = ToolDeliveryAction::SubagentMessage(progress.clone());
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action };
        let accepted = committed(f.db.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await.unwrap());
        let plain_commit = f.db.commit_run(request).await;
        let plain_confirmation = f.db.confirm_run_commit(request).await;
        assert!(
            matches!(plain_commit, Err(StoreError::RequestConflict))
                && matches!(plain_confirmation, Err(StoreError::RequestConflict)),
            "a plain dispatch must not confirm the delivery: {plain_commit:?}, {plain_confirmation:?}",
        );

        let outbox = f.due().await;
        assert_eq!(outbox.len(), 1);
        f.apply(&outbox[0].delivery_id).await;
        assert!(f.due().await.is_empty());
        assert!(matches!(
            f.db.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } } if version == accepted,
        ));
        assert_eq!(
            f.db.confirm_run_with_delivery(request, delivery)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(accepted)
        );
        let changed = ToolDeliveryAction::SubagentMessage(ChildProgress { wake: true, ..progress });
        let changed = ToolDelivery { action: &changed, ..delivery };
        assert!(matches!(f.db.confirm_run_with_delivery(request, changed).await, Err(StoreError::RequestConflict)));
        assert!(matches!(
            f.db.commit_run_with_delivery(request, changed, RunWriteGuard::unrestricted()).await,
            Err(StoreError::RequestConflict),
        ));

        let rows = model("plain", Some("plain-call"), "");
        let head = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, accepted, &rows)).await.unwrap());
        let rows = [dispatched("plain-call")];
        let request = f.request(&child, CHILD_RUN, &lease, head, &rows);
        let ordinary = committed(f.db.commit_run(request).await.unwrap());
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action };
        assert!(matches!(f.db.confirm_run_with_delivery(request, delivery).await, Err(StoreError::RequestConflict)));
        assert!(matches!(
            f.db.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await,
            Err(StoreError::RequestConflict),
        ));
        assert!(matches!(f.db.commit_run(request).await.unwrap(), RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } } if version == ordinary));
        assert_eq!(
            f.db.confirm_run_commit(request)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(ordinary)
        );
        assert!(f.due().await.is_empty());
    }).await;
}

#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_delivery_preserves_fixed_scan_fifo_and_child_terminal_lease() {
    with_mysql(|mut f| async move {
        let (child, parent_lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        let action = child_action();
        let parent_head = committed(f.db.commit_run_with_delivery(f.request(&f.main, PARENT_RUN, &parent_lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action }, RunWriteGuard::unrestricted()).await.unwrap());
        let create = f.due().await.pop().unwrap().delivery_id;
        f.apply(&create).await;
        let (lease, head) = f.open(&child, CHILD_RUN).await;
        let rows = model("progress", Some("report-call"), "not a final answer");
        let head = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &rows)).await.unwrap());
        let rows = [dispatched("report-call")];
        let action = ToolDeliveryAction::SubagentMessage(ChildProgress { title: "Progress".into(), body: "checkpoint".into(), wake: false });
        let head = committed(f.db.commit_run_with_delivery(f.request(&child, CHILD_RUN, &lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action }, RunWriteGuard::unrestricted()).await.unwrap());
        let progress = f.due().await.pop().unwrap().delivery_id;
        let boundary = f.db.delivery_scan_boundary().await.unwrap();
        let rows = close_tool("report-call");
        let head = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &rows)).await.unwrap());
        let rows = model("answer", None, "final answer");
        let head = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &rows)).await.unwrap());
        let terminal_rows = [fact(RunRowKind::StepEnded, "answer-end", json!({"outcome":"completed"})),
            fact(RunRowKind::RunEnded, "child-end", json!({"outcome":"completed","stop_reason":{"kind":"model_completed","text":"done"}}))];
        f.sql("CREATE TRIGGER reject_return BEFORE INSERT ON delivery_outbox FOR EACH ROW SIGNAL SQLSTATE '45000'").await;
        assert!(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &terminal_rows)).await.is_err());
        assert!(matches!(f.db.lease_status(&f.session, &child, &lease).await.unwrap(), LeaseStatus::Held { .. }));
        assert_eq!(f.db.confirm_run_commit(f.request(&child, CHILD_RUN, &lease, head, &terminal_rows)).await.unwrap(), None);
        f.sql("DROP TRIGGER reject_return").await;
        let terminal = committed(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &terminal_rows)).await.unwrap());
        assert_eq!(f.db.lease_status(&f.session, &child, &lease).await.unwrap(), LeaseStatus::Lost);
        assert!(matches!(f.db.commit_run(f.request(&child, CHILD_RUN, &lease, head, &terminal_rows)).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } } if version == terminal));

        let old_scan = f.db.due_deliveries(boundary, None, 10).await.unwrap();
        assert_eq!(old_scan.len(), 1);
        assert_eq!(old_scan[0].delivery_id, progress);
        let fresh = f.db.delivery_scan_boundary().await.unwrap();
        let first = f.db.due_deliveries(fresh, None, 1).await.unwrap();
        let second = f.db.due_deliveries(fresh, Some(first[0].cursor), 1).await.unwrap();
        assert_eq!(first[0].delivery_id, progress);
        let result = &second[0].delivery_id;
        assert_eq!(f.apply(result).await, DeliveryEffect::WaitingForPredecessor);
        let claim = f.db.claim_delivery(&progress).await.unwrap().unwrap();
        f.sql("UPDATE delivery_outbox SET attempts = 15 WHERE kind = 'subagent_message'").await;
        assert!(f.db.retry_delivery(&claim).await.unwrap());
        let faults = f.db.delivery_faults(10).await.unwrap();
        assert_eq!((faults[0].delivery_id.as_str(), faults[0].attempts, faults[0].last_failure),
            (progress.as_str(), 16, Some(DeliveryFailure::DeliveryFailed)));
        let delayed: bool = query_scalar(concat!("SELECT next_attempt_at - ", db_now!(),
            " BETWEEN 290 AND 300 FROM delivery_outbox WHERE kind = 'subagent_message'"))
            .fetch_one(&mut f.inspect).await.unwrap();
        assert!(delayed);
        f.sql("UPDATE delivery_outbox SET next_attempt_at = 0 WHERE kind = 'subagent_message'").await;
        f.apply(&progress).await;
        f.apply(result).await;
        let rows = close_tool("create-call");
        let parent_version = committed(f.db.commit_run(f.request(&f.main, PARENT_RUN, &parent_lease, parent_head, &rows)).await.unwrap());
        let intake = f.db.intake_step(&f.session, &f.main, PARENT_RUN, &parent_lease).await.unwrap();
        assert_eq!(intake.previous, parent_version);
        assert!(intake.config.is_none());
        assert_eq!(intake.messages.len(), 2);
        assert_eq!(intake.messages[0]["content"], "checkpoint");
        assert_eq!(intake.messages[1]["content"], "final answer");
        assert_eq!(intake.messages[1]["payload"]["origin"]["agent_id"], child);

        // Target-specific stop admissions are bound to the captured Run.
        let idle_stop = f.db.enqueue_subagent_stop(QueueSubagentStop { product: PRODUCT,
            session_id: &f.session, child_agent_id: &child }).await.unwrap().unwrap();
        let DeliveryEffect::Applied { stopped_run: None, .. } = f.apply(&idle_stop).await else {
            panic!("an idle stop must not stop another Run")
        };
    }).await;
}

#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_archive_delivery_rounds_settle_an_active_stop_and_its_return() {
    with_mysql(|mut f| async move {
        let (child, parent_lease, head) = f.dispatch_child().await;
        let rows = [dispatched("create-call")];
        let action = child_action();
        f.db.commit_run_with_delivery(
            f.request(&f.main, PARENT_RUN, &parent_lease, head, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action },
            RunWriteGuard::unrestricted(),
        ).await.unwrap();
        let create = f.due().await.pop().unwrap().delivery_id;
        f.apply(&create).await;
        let (child_lease, _) = f.open(&child, CHILD_RUN).await;
        let stop = f.db.enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT, session_id: &f.session, child_agent_id: &child,
        }).await.unwrap().unwrap();
        let hint = PendingStop {
            product_id: PRODUCT.product_id, session_id: &f.session, agent_id: &child,
            run_id: CHILD_RUN, delivery_id: &stop,
        };
        assert!(f.db.has_pending_stop(hint).await.unwrap());
        assert!(!f.db.has_pending_stop(PendingStop { run_id: "old-run", ..hint }).await.unwrap());
        {
            let mut conn = f.db.begin_locked(&f.session).await.unwrap();
            // The stop generates a result inside this transaction. A fresh
            // selection in the next round applies it behind the original batch.
            assert_eq!(super::settle_delivery_for_archive(&mut conn, PRODUCT.product_id, &f.session, "archive").await.unwrap(), 1);
            let kind: String = query_scalar("SELECT kind COLLATE utf8mb4_0900_ai_ci FROM delivery_outbox")
                .fetch_one(&mut *conn).await.unwrap();
            assert_eq!(kind, "return_result");
            assert_eq!(super::settle_delivery_for_archive(&mut conn, PRODUCT.product_id, &f.session, "archive").await.unwrap(), 1);
            conn.commit().await.unwrap();
        }
        assert_eq!(f.db.lease_status(&f.session, &child, &child_lease).await.unwrap(), LeaseStatus::Lost);
        assert!(!f.db.has_pending_stop(hint).await.unwrap());
        assert!(f.due().await.is_empty());
        let (key, run, reason): (String, String, String) = query_as(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci,
                    JSON_UNQUOTE(JSON_EXTRACT(content, '$.stop_reason.kind')) COLLATE utf8mb4_0900_ai_ci
             FROM journal WHERE agent_id = ? AND type = 'run.ended'",
        ).bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!((key.as_str(), run.as_str(), reason.as_str()), (stop.as_str(), CHILD_RUN, "user_stopped"));
        let title: String = query_scalar("SELECT title FROM inbox WHERE agent_id = ? AND kind = 'subagent_result'")
            .bind(&f.main).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(title, "Task title (stopped)");
    }).await;
}

#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn mysql_internal_inbox_reuses_original_receipt_after_quiet_and_consumption() {
    with_mysql(|mut f| async move {
        let key = "call-".to_owned() + &"𐀀 ".repeat(180);
        let notice = BackgroundProcessNotice { process_id: "fixture-process", device_id: "fixture-device", call_id: &key,
            outcome: BackgroundProcessOutcome::Completed, title: "Process finished", body: "message", wake: true,
            timing: BackgroundProcessTiming::default(), runtime_ended: None };
        let input = InternalInboxMessage::background_process(notice).unwrap();
        let MessageAdmission::Delivered(first) = f.put(&input).await.unwrap().admission else { panic!("expected receipt") };
        f.sql("UPDATE inbox SET requested_wake = wake, wake = 0").await;
        let replay = f.put(&input).await.unwrap();
        assert_eq!(replay.admission, MessageAdmission::AlreadyDelivered(first.clone()));
        assert!(replay.projection.is_none() && replay.wake.is_none());
        let conflicting = InternalInboxMessage::background_process(BackgroundProcessNotice { body: "changed", ..notice }).unwrap();
        assert!(matches!(f.put(&conflicting).await, Err(StoreError::RequestConflict)));
        let wrong_sender = InternalInboxMessage { kind: InternalInboxKind::UserMessage, ..input.clone() };
        assert!(matches!(f.put(&wrong_sender).await, Err(StoreError::Forbidden)));

        // A pending receipt takes priority over a conflicting consumed identity.
        f.sql("INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, kind, seq)
               SELECT product_id, session_id, agent_id, source_key, 'run.ended', 1 FROM inbox").await;
        assert_eq!(f.put(&input).await.unwrap().admission, MessageAdmission::AlreadyDelivered(first.clone()));
        f.sql("DELETE FROM inbox_receipt").await;
        assert!(matches!(f.put(&input).await, Err(StoreError::InconsistentState)));
        assert!(matches!(f.put(&conflicting).await, Err(StoreError::RequestConflict)));
        query("INSERT INTO inbox_receipt (arrival, received_at) VALUES (?, ?)")
            .bind(first.arrival).bind(first.received_at).execute(&mut f.inspect).await.unwrap();
        f.sql("DELETE FROM run_source_identity WHERE kind = 'run.ended'").await;

        assert!(f.db.wake_target(&f.session, &f.main).await.unwrap().is_none());
        f.admission().await;
        let _ = f.open(&f.main, PARENT_RUN).await;
        assert_eq!(f.put(&input).await.unwrap().admission, MessageAdmission::AlreadyConsumed { received_at: first.received_at });
        assert!(matches!(f.put(&conflicting).await, Err(StoreError::RequestConflict)));
        let (source, origin, wake): (String, String, bool) = query_as(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci,
             JSON_UNQUOTE(JSON_EXTRACT(content,'$.origin.call_id')) COLLATE utf8mb4_0900_ai_ci,
             JSON_EXTRACT(content,'$.wake') = CAST('true' AS JSON)
             FROM journal WHERE delivery_digest IS NOT NULL AND type = 'input.received'",
        ).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!((source.as_str(), origin.as_str(), wake), (input.source_key(), key.as_str(), true));
    }).await;
}
