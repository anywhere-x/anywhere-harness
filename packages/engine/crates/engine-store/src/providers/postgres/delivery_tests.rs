//! Real PostgreSQL delivery, using independent Store connections and an isolated database.

#[path = "../../../tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::{sleep, timeout};

use crate::store::{
    BackgroundProcessNotice, BackgroundProcessOutcome, BackgroundProcessTiming,
    CreateSessionWithBackground, CreationBackground, CrossAgentDeliveryStore, DeliveryClaim, DeliveryCommitStore, DeliveryEffect,
    InternalInboxMessage, InternalInboxReceipt, LeaseStore, LeaseToken, MessageAdmission,
    NewSession, OpenedRun, PendingStop, PreparedUserMessage, ProductSource, QueueSubagentStop, ReplayReceipt,
    RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
    RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError, StoppedDelivery,
    ToolDelivery, ToolDeliveryAction, WakeStore,
    delivery::{ChildDispatch, ChildPermission, ChildProgress, child_agent_id_for},
};

use super::{PostgresProvider, internal_inbox, run::Target};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "delivery-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "m";
const MAIN_RUN: &str = "main-run";
const CHILD_RUN: &str = "child-run";
const CHILD_CALL: &str = "dispatch-call";

struct Fixture {
    worker: PostgresProvider,
    peer: PostgresProvider,
    inspect: PgConnection,
    options: PgConnectOptions,
    peer_name: String,
    session: String,
}

async fn isolated(test: impl AsyncFnOnce(Fixture)) {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("delivery contracts require an isolated PostgreSQL URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("delivery_contract_{suffix}");

    let options = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let peer_name = format!("{schema}-peer");
    let _cleanup = pg_statement_counts::StatementDatabaseGuard::new(
        env::var("ANYWHERE_TEST_POSTGRES_URL").expect("delivery contracts require an isolated PostgreSQL URL"),
        schema,
    );
    let worker =
        PostgresProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await
            .unwrap();
    worker.initialize_schema().await.unwrap();
    let peer = PostgresProvider::connect(
        options.clone().application_name(&peer_name),
        NonZeroU32::MIN,
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    let mut inspect = PgConnection::connect_with(&options).await.unwrap();
    query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01')")
        .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
    let SessionAdmission::Created(session) = worker
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create",
                main_agent_id: MAIN,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fixture session was not created");
    };
    test(Fixture {
        worker,
        peer,
        inspect,
        options,
        peer_name,
        session,
    })
    .await;
}

impl Fixture {
    async fn send_main(&self) {
        let config = json!({
            "models": [{
                "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
                "base_url": "http://127.0.0.1:9/v1",
            }],
            "agent": {
                "name": "assistant", "label": "Fixture",
                "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
            },
            "permission": {"preset": "readonly"},
            "subagents": [{"name": "reader"}],
        });
        let (located, scheduled) = self
            .worker
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: "start",
                body: "start",
                title: Some("Start"),
                metadata: None,
                config: config.as_object().unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(located, MAIN);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    }

    async fn start(&self, agent: &str, run: &str) -> (LeaseToken, OpenedRun) {
        let lease = self
            .worker
            .acquire_lease(&self.session, agent, "fixture-node")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .worker
            .open_run(&self.session, agent, run, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.is_main, agent == MAIN);
        (lease, opened)
    }

    fn request<'a>(
        &'a self,
        agent: &'a str,
        run: &'a str,
        lease: &'a LeaseToken,
        expected: RunVersion,
        rows: &'a [RunCommitRow],
    ) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: agent,
            run_id: run,
            lease,
            expected,
            rows,
        }
    }

    async fn parent_step(&self) -> (LeaseToken, RunVersion) {
        self.send_main().await;
        let (lease, opened) = self.start(MAIN, MAIN_RUN).await;
        let version = committed(
            self.worker
                .commit_run(self.request(
                    MAIN,
                    MAIN_RUN,
                    &lease,
                    opened.snapshot.version,
                    &model("create", Some(CHILD_CALL), "before dispatch"),
                ))
                .await
                .unwrap(),
        );
        (lease, version)
    }

    async fn dispatch_child(&self) -> (LeaseToken, RunVersion) {
        let (lease, version) = self.parent_step().await;
        let rows = [tool_dispatched(CHILD_CALL)];
        let version = committed(
            self.worker
                .commit_run_with_delivery(
                    self.request(MAIN, MAIN_RUN, &lease, version, &rows),
                    ToolDelivery {
                        dispatch_source_key: &rows[0].source_key,
                        action: &child_action(),
                    },
                    RunWriteGuard::unrestricted(),
                )
                .await
                .unwrap(),
        );
        (lease, version)
    }

    async fn create_child(&self) -> (String, LeaseToken, RunVersion) {
        let (lease, version) = self.dispatch_child().await;
        let due = self.due_ids().await;
        assert_eq!(due.len(), 1);
        let claim = self.peer.claim_delivery(&due[0]).await.unwrap().unwrap();
        assert!(matches!(
            self.peer
                .apply_delivery(&claim, "fixture-peer")
                .await
                .unwrap(),
            DeliveryEffect::Applied { .. }
        ));
        (
            child_agent_id_for(&self.session, CHILD_CALL).unwrap(),
            lease,
            version,
        )
    }

    async fn due_ids(&self) -> Vec<String> {
        self.worker
            .due_deliveries(
                self.worker.delivery_scan_boundary().await.unwrap(),
                None,
                20,
            )
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.delivery_id)
            .collect()
    }

    async fn put(
        &self,
        message: &InternalInboxMessage,
    ) -> Result<InternalInboxReceipt, StoreError> {
        let session = self.session.clone();
        let message = message.clone();
        self.worker
            .write(Some(&self.session), move |connection| {
                Box::pin(async move {
                    internal_inbox::put_for_product(
                        connection,
                        Target {
                            session_id: &session,
                            agent_id: MAIN,
                        },
                        PRODUCT.product_id,
                        &message,
                    )
                    .await
                })
            })
            .await
    }
}

fn fields(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

fn row(kind: RunRowKind, key: &str, value: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.to_owned(),
        content: fields(value),
    }
}

fn committed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("unexpected replay");
    };
    version
}

fn model(key: &str, call_id: Option<&str>, body: &str) -> [RunCommitRow; 2] {
    let calls: Vec<_> = call_id
        .into_iter()
        .map(|id| json!({"id":id,"name":"Fixture","arguments":{}}))
        .collect();
    [
        row(RunRowKind::StepStarted, &format!("step-{key}"), json!({})),
        row(
            RunRowKind::ModelCall,
            &format!("model-{key}"),
            json!({"outcome":"completed", "attempts":1,"retries":[],
        "message":{"role":"assistant","content":body,"tool_calls":calls}}),
        ),
    ]
}

fn tool_dispatched(id: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolDispatched,
        &format!("dispatch-{id}"),
        json!({"call_id":id,"arguments":{},"allow_basis":{}}),
    )
}

fn tool_ended(id: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolEnded,
        &format!("ended-{id}"),
        json!({"call_id":id,"outcome":"completed",
        "message":{"role":"tool","content":"accepted","tool_call_id":id,"tool_name":"Fixture","is_error":false}}),
    )
}

fn step_ended(key: &str) -> RunCommitRow {
    row(RunRowKind::StepEnded, key, json!({"outcome":"completed"}))
}

fn child_action() -> ToolDeliveryAction {
    ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(),
        agent_name: None,
        title: Some("task\0标题".into()),
        task: "child input".into(),
        config: fields(json!({"model": {"name": "fixed"}})),
        permission: ChildPermission::Inherit,
        background: vec![json!({"role": "user", "content": "inherited"})],
        workspaces: None,
    })
}

// @proves C-08
#[tokio::test] // O-01, O-02, O-03, SA-08, SA-14
async fn dispatch_and_effect_rollback_and_confirm_the_original_identity() {
    isolated(async |mut f| {
        let (lease, version) = f.parent_step().await;
        let rows = [tool_dispatched(CHILD_CALL)];
        let original = child_action();
        let request = RunCommit { product_id: PRODUCT.product_id, session_id: &f.session, agent_id: MAIN, run_id: MAIN_RUN,
            lease: &lease, expected: version, rows: &rows };
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &original };
        f.inspect.execute("ALTER TABLE delivery_outbox ADD CONSTRAINT reject_dispatch CHECK (false)").await.unwrap();
        assert!(f.worker.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await.is_err());
        assert_eq!(f.peer.confirm_run_with_delivery(request, delivery).await.unwrap(), None);
        let no_effect: bool = query_scalar("SELECT (SELECT count(*) FROM view_agent) = 1 AND NOT EXISTS (SELECT 1 FROM delivery_outbox)")
            .fetch_one(&mut f.inspect).await.unwrap();
        assert!(no_effect);
        f.inspect.execute("ALTER TABLE delivery_outbox DROP CONSTRAINT reject_dispatch").await.unwrap();

        let accepted = committed(f.worker.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await.unwrap());
        assert_eq!(
            f.peer.confirm_run_with_delivery(request, delivery)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(accepted)
        );
        let mut changed = child_action();
        let ToolDeliveryAction::CreateSubagent(child) = &mut changed else { unreachable!() };
        child.task.push_str(" changed");
        assert!(matches!(f.peer.confirm_run_with_delivery(request, ToolDelivery { action: &changed, ..delivery }).await,
            Err(StoreError::RequestConflict)));
        let inflight: i64 = query_scalar(
            "SELECT count(*) FROM delivery_outbox
             WHERE session_id = $1 AND product_id = $2 AND source_agent = $3 AND kind = 'create_subagent'",
        )
        .bind(&f.session).bind(PRODUCT.product_id).bind(MAIN).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(inflight, 1, "the dispatched create is the one in-flight A-07 source");
        let due = f.due_ids().await;
        assert_eq!(due.len(), 1);
        let claim = f.peer.claim_delivery(&due[0]).await.unwrap().unwrap();
        f.inspect.execute("ALTER TABLE inbox_receipt ADD CONSTRAINT reject_target CHECK (false)").await.unwrap();
        assert!(f.peer.apply_delivery(&claim, "fixture-peer").await.is_err());
        let child = child_agent_id_for(&f.session, CHILD_CALL).unwrap();
        let (state, title, count): (String, Vec<u8>, i64) = query_as(
            "SELECT creation_state, task_title, (SELECT count(*) FROM journal WHERE agent_id = $1)
             FROM view_agent WHERE agent_id = $1",
        ).bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!((state.as_str(), title.as_slice(), count), ("dispatched", "task\0标题".as_bytes(), 0));
        f.inspect.execute("ALTER TABLE inbox_receipt DROP CONSTRAINT reject_target").await.unwrap();
        let DeliveryEffect::Applied { inbox: Some(inbox), agent_id, .. } = f.peer.apply_delivery(&claim, "fixture-peer").await.unwrap()
            else { panic!("child apply did not write the inbox"); };
        assert_eq!(agent_id, child);
        assert!(matches!(inbox.admission, MessageAdmission::Delivered(_)));
        assert_eq!(inbox.wake.unwrap().agent_id, child);
        assert_eq!(f.worker.apply_delivery(&claim, "fixture-node").await.unwrap(), DeliveryEffect::NotClaimed);
        assert!(f.due_ids().await.is_empty());
        let (_, opened) = f.start(&child, CHILD_RUN).await;
        assert_eq!(opened.snapshot.context[0]["content"], "inherited");
        assert_eq!(opened.snapshot.context[1]["content"], "child input");
        let stored: (String, String) = query_as("SELECT source_key, delivery_digest FROM journal WHERE agent_id = $1 AND type = 'input.received'")
            .bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(stored.0, format!("{}-inbox", due[0]));
        assert_eq!(stored.1.len(), 64);
    }).await;
}

// @proves C-08
#[tokio::test] // O-05, O-06, O-07, O-09, SR-01
async fn scan_claims_and_child_result_keep_db_order_and_release_the_lease_atomically() {
    isolated(async |mut f| {
        let (child, _, _) = f.create_child().await;
        let (lease, opened) = f.start(&child, CHILD_RUN).await;
        let version = committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, opened.snapshot.version,
            &model("progress", Some("report-call"), "not a final answer"))).await.unwrap());
        let rows = [tool_dispatched("report-call")];
        let version = committed(f.worker.commit_run_with_delivery(f.request(&child, CHILD_RUN, &lease, version, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key,
                action: &ToolDeliveryAction::SubagentMessage(ChildProgress {
                    title: "Progress".into(), body: "checkpoint".into(), wake: false,
                }) }, RunWriteGuard::unrestricted()).await.unwrap());
        let progress = f.due_ids().await.pop().unwrap();
        let old_scan = f.worker.delivery_scan_boundary().await.unwrap();
        let v = committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, version,
            &[tool_ended("report-call"), step_ended("progress-end")])).await.unwrap());
        let v = committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, v,
            &model("answer", None, "最终\0回答"))).await.unwrap());
        let rows = [step_ended("answer-end"), row(RunRowKind::RunEnded, "child-end",
            json!({"outcome":"completed", "stop_reason":{"kind":"model_completed","text":"done"}}))];
        let terminal = RunCommit { product_id: PRODUCT.product_id, session_id: &f.session, agent_id: &child, run_id: CHILD_RUN,
            lease: &lease, expected: v, rows: &rows };
        f.inspect.execute("ALTER TABLE delivery_outbox ADD CONSTRAINT reject_result CHECK (kind <> 'return_result')").await.unwrap();
        assert!(f.worker.commit_run(terminal).await.is_err());
        let undisturbed: bool = query_scalar(
            "SELECT a.status = 'running' AND l.token = $2 AND NOT EXISTS (
                SELECT 1 FROM journal WHERE agent_id = $1 AND type = 'run.ended')
             FROM view_agent a JOIN lease l USING (session_id, agent_id) WHERE a.agent_id = $1",
        ).bind(&child).bind(&lease.0).fetch_one(&mut f.inspect).await.unwrap();
        assert!(undisturbed);
        f.inspect.execute("ALTER TABLE delivery_outbox DROP CONSTRAINT reject_result").await.unwrap();
        committed(f.worker.commit_run(terminal).await.unwrap());
        let released: bool = query_scalar("SELECT NOT EXISTS (SELECT 1 FROM lease WHERE agent_id = $1)")
            .bind(&child).fetch_one(&mut f.inspect).await.unwrap();
        assert!(released);
        // Give both rows the same due time. The old sequence boundary still excludes the result.
        f.inspect.execute("UPDATE delivery_outbox SET next_attempt_at = 1").await.unwrap();
        let old = f.peer.due_deliveries(old_scan, None, 20).await.unwrap();
        assert_eq!(old.len(), 1);
        assert_eq!(old[0].delivery_id, progress);
        let boundary = f.peer.delivery_scan_boundary().await.unwrap();
        let first_page = f.peer.due_deliveries(boundary, None, 1).await.unwrap();
        assert_eq!(first_page[0].delivery_id, progress);
        let next = f.peer.due_deliveries(boundary, Some(first_page[0].cursor), 1).await.unwrap();
        let result = &next[0].delivery_id;
        let out_of_order = f.peer.claim_delivery(result).await.unwrap().unwrap();
        assert_eq!(f.peer.apply_delivery(&out_of_order, "fixture-peer").await.unwrap(), DeliveryEffect::WaitingForPredecessor);
        assert!(!f.peer.retry_delivery(&out_of_order).await.unwrap());
        let (a, b) = tokio::join!(f.worker.claim_delivery(&progress), f.peer.claim_delivery(&progress));
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(a.is_some(), b.is_some());
        let stale = a.or(b).unwrap();
        expire_while_applying(&mut f, stale.clone()).await;
        let progress_claim = f.worker.claim_delivery(&progress).await.unwrap().unwrap();
        assert_ne!(progress_claim.token, stale.token);
        assert!(matches!(f.worker.apply_delivery(&progress_claim, "fixture-node").await.unwrap(), DeliveryEffect::Applied { .. }));
        let result_claim = f.peer.claim_delivery(result).await.unwrap().unwrap();
        assert!(matches!(f.peer.apply_delivery(&result_claim, "fixture-peer").await.unwrap(), DeliveryEffect::Applied { .. }));
        let input: Vec<(String, Vec<u8>, String, bool)> = query_as(
            "SELECT kind, body, origin, requested_wake FROM inbox WHERE agent_id = 'm' ORDER BY arrival",
        ).fetch_all(&mut f.inspect).await.unwrap();
        assert_eq!(input.len(), 2);
        assert_eq!((&*input[0].0, &*input[0].1, input[0].3), ("subagent_message", &b"checkpoint"[..], false));
        assert_eq!((&*input[1].0, &*input[1].1, input[1].3), ("subagent_result", "最终\0回答".as_bytes(), true));
        assert!(input.iter().all(|(_, _, origin, _)| serde_json::from_str::<Value>(origin).unwrap()["agent_id"] == child));
    }).await;
}

#[tokio::test] // O-01, C-08
async fn dispatch_replay_requires_the_original_delivery_declaration() {
    isolated(async |f| {
        let (child, _, _) = f.create_child().await;
        let (lease, opened) = f.start(&child, CHILD_RUN).await;
        let version = committed(f.worker.commit_run(f.request(
            &child, CHILD_RUN, &lease, opened.snapshot.version,
            &model("declared", Some("declared-call"), "progress"),
        )).await.unwrap());
        let rows = [tool_dispatched("declared-call")];
        let request = f.request(&child, CHILD_RUN, &lease, version, &rows);
        let action = ToolDeliveryAction::SubagentMessage(ChildProgress {
            title: "Progress".into(), body: "checkpoint".into(), wake: false,
        });
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action };
        let v = committed(f.worker.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await.unwrap());
        assert_eq!(
            f.peer.confirm_run_with_delivery(request, delivery)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(v)
        );
        assert!(matches!(f.peer.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } }) if version == v));
        let plain_confirm = f.peer.confirm_run_commit(request).await;
        let plain_commit = f.peer.commit_run(request).await;
        assert!(matches!(plain_confirm, Err(StoreError::RequestConflict))
            && matches!(plain_commit, Err(StoreError::RequestConflict)),
            "missing declaration must conflict on both entry points: confirm={plain_confirm:?}, commit={plain_commit:?}");

        let v = committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, v,
            &[tool_ended("declared-call"), step_ended("declared-end")])).await.unwrap());
        let v = committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, v,
            &model("plain", Some("plain-call"), "ordinary tool"))).await.unwrap());
        let plain_rows = [tool_dispatched("plain-call")];
        let plain = f.request(&child, CHILD_RUN, &lease, v, &plain_rows);
        let plain_version = committed(f.worker.commit_run(plain).await.unwrap());
        assert_eq!(
            f.peer.confirm_run_commit(plain)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(plain_version)
        );
        assert!(matches!(f.peer.commit_run(plain).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } }) if version == plain_version));
        let added = ToolDelivery { dispatch_source_key: &plain_rows[0].source_key, action: &action };
        assert!(matches!(f.peer.confirm_run_with_delivery(plain, added).await, Err(StoreError::RequestConflict)));
        assert!(matches!(f.peer.commit_run_with_delivery(plain, added, RunWriteGuard::unrestricted()).await,
            Err(StoreError::RequestConflict)));
        assert_eq!(f.due_ids().await.len(), 1);
    }).await;
}

async fn expire_while_applying(f: &mut Fixture, claim: DeliveryClaim) {
    let mut observer = PgConnection::connect_with(&f.options).await.unwrap();
    let mut row_lock = f.inspect.begin().await.unwrap();
    query("SELECT delivery_id FROM delivery_outbox WHERE delivery_id = $1 FOR UPDATE")
        .bind(&claim.delivery_id)
        .execute(&mut *row_lock)
        .await
        .unwrap();
    let peer = f.peer.clone();
    let id = claim.delivery_id.clone();
    let task = tokio::spawn(async move { peer.apply_delivery(&claim, "fixture-peer").await });
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock')",
            ).bind(&f.peer_name).fetch_one(&mut observer).await.unwrap();
            if waiting { break; }
            sleep(Duration::from_millis(50)).await;
        }
    }).await.unwrap();
    query("UPDATE delivery_outbox SET claim_until = 0 WHERE delivery_id = $1")
        .bind(&id)
        .execute(&mut *row_lock)
        .await
        .unwrap();
    row_lock.commit().await.unwrap();
    assert_eq!(task.await.unwrap().unwrap(), DeliveryEffect::NotClaimed);
}

#[tokio::test] // D-02, IB-03, BP-03
async fn internal_receipt_survives_lowered_wake_and_preserves_full_source() {
    isolated(async |mut f| {
        let call = "scope/agent/run/".to_owned() + &"aα".repeat(301);
        let notice = BackgroundProcessNotice {
            process_id: "process",
            device_id: "device",
            call_id: &call,
            outcome: BackgroundProcessOutcome::Completed,
            title: "title\0原文",
            body: "body\0原文",
            wake: true,
            timing: BackgroundProcessTiming {
                started_at: Some(3.0),
                finished_at: Some(4.0),
                duration_ms: Some(1234.0),
            },
            runtime_ended: None,
        };
        let message = InternalInboxMessage::background_process(notice).unwrap();
        f.inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").await.unwrap();
        let calls = async |conn: &mut PgConnection| {
            pg_statement_counts::monotonic_total(conn, "internal_admission", "calls", "true").await
        };
        // BEGIN + session fence + one admission snapshot + COMMIT. Only a new
        // input writes the receipt and reads the resulting wake target.
        let before = calls(&mut f.inspect).await;
        let first = f.put(&message).await.unwrap();
        let fresh_calls = calls(&mut f.inspect).await - before;
        let MessageAdmission::Delivered(first_receipt) = first.admission else {
            panic!("missing first receipt");
        };
        assert_eq!(first.wake.unwrap().agent_id, MAIN);
        query("UPDATE inbox SET wake = false WHERE source_key = $1")
            .bind(message.source_key())
            .execute(&mut f.inspect)
            .await
            .unwrap();
        let before = calls(&mut f.inspect).await;
        let pending = f.put(&message).await.unwrap();
        let pending_calls = calls(&mut f.inspect).await - before;
        assert_eq!(
            pending.admission,
            MessageAdmission::AlreadyDelivered(first_receipt)
        );
        assert!(pending.wake.is_none() && pending.projection.is_none());
        assert!(
            f.peer
                .wake_target(&f.session, MAIN)
                .await
                .unwrap()
                .is_none()
        );
        let conflict = InternalInboxMessage::background_process(BackgroundProcessNotice {
            body: "different",
            ..notice
        })
        .unwrap();
        assert!(matches!(
            f.put(&conflict).await,
            Err(StoreError::RequestConflict)
        ));
        f.send_main().await;
        let (_, opened) = f.start(MAIN, MAIN_RUN).await;
        assert_eq!(
            opened.snapshot.context[0]["payload"]["origin"]["call_id"],
            call
        );
        let before = calls(&mut f.inspect).await;
        let consumed = f.put(&message).await.unwrap();
        let consumed_calls = calls(&mut f.inspect).await - before;
        assert_eq!(
            consumed.admission,
            MessageAdmission::AlreadyConsumed {
                received_at: first_receipt.received_at
            }
        );
        assert!(consumed.wake.is_none() && consumed.projection.is_none());
        assert!(matches!(
            f.put(&conflict).await,
            Err(StoreError::RequestConflict)
        ));
        let (source, stored, fingerprint): (String, String, String) = query_as(
            "SELECT source_key, content, delivery_digest FROM journal WHERE source_key = $1",
        )
        .bind(message.source_key())
        .fetch_one(&mut f.inspect)
        .await
        .unwrap();
        let stored: Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(source, message.source_key());
        assert_eq!(fingerprint.len(), 64);
        assert_eq!(stored["origin"]["call_id"], call);
        assert_eq!(stored["wake"], true);
        assert_eq!(stored["messages"][0]["content"], notice.body);
        assert_eq!((fresh_calls, pending_calls, consumed_calls), (6, 4, 4));
        assert_eq!(
            opened.snapshot.config_seq,
            opened.snapshot.version.journal_seq
        );
    })
    .await;
}

// @proves S-05 SV-10 R-06 HK-14
#[tokio::test]
async fn a_mixed_main_and_child_start_keeps_parent_versions_and_following_intake() {
    use crate::store::{ClaimedRun, HookNotice, RunClaimStore, observe::docs::CommittedDocsStore};
    isolated(async |mut f| {
        let (parent_lease, version) = f.parent_step().await;
        let rows = [tool_dispatched(CHILD_CALL)];
        let ToolDeliveryAction::CreateSubagent(mut child) = child_action() else { unreachable!() };
        // This group proves the empty-history path. The ordinary fixture
        // deliberately inherits a message and correctly requires full startup.
        child.background.clear();
        f.worker.commit_run_with_delivery(f.request(MAIN, MAIN_RUN, &parent_lease, version, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &ToolDeliveryAction::CreateSubagent(child) },
            RunWriteGuard::unrestricted()).await.unwrap();
        let due = f.due_ids().await;
        assert_eq!(due.len(), 1);
        let claim = f.peer.claim_delivery(&due[0]).await.unwrap().unwrap();
        let DeliveryEffect::Applied { agent_id: child, .. } = f.peer.apply_delivery(&claim, "peer").await.unwrap()
            else { panic!("child registered") };
        let child_session = f.session.clone();
        let parent_before = f.peer.parent_revision(PRODUCT.product_id, &child_session, &child).await.unwrap().unwrap();
        let SessionAdmission::Created(main_session) = f.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "other-main", main_agent_id: MAIN, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("new independent session") };
        f.session = main_session.clone();
        f.send_main().await;
        f.inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").await.unwrap();
        let calls = async |conn: &mut PgConnection| pg_statement_counts::monotonic_total(
            conn, "mixed_starts", "calls", "query LIKE '%INSERT INTO journal%'",
        ).await;
        let before = calls(&mut f.inspect).await;
        let (main, child_run) = tokio::join!(biased;
            f.worker.claim_run_with_boundary(PRODUCT.product_id, &main_session, MAIN, MAIN_RUN, "node", true, RunWriteGuard::unrestricted()),
            f.worker.claim_run_with_boundary(PRODUCT.product_id, &child_session, &child, CHILD_RUN, "node", true, RunWriteGuard::unrestricted()),
        );
        let after = calls(&mut f.inspect).await;
        assert_eq!(after-before, 1, "main and child use one journal statement");
        let ClaimedRun::Opened { grant: main_lease, run: main } = main.unwrap() else { panic!("main starts") };
        let ClaimedRun::Opened { grant: child_lease, run: child_run } = child_run.unwrap() else { panic!("child starts") };
        assert!(main.is_main && !child_run.is_main);
        let parent = child_run.start_transition.as_ref().unwrap().parent_revision.as_ref().unwrap();
        assert_eq!(parent.revision, parent_before.revision + 1);
        assert_eq!(&f.peer.parent_revision(PRODUCT.product_id, &child_session, &child).await.unwrap().unwrap(), parent);
        for (session, agent, run, lease) in [
            (&main_session, MAIN, main.as_ref(), &main_lease),
            (&child_session, child.as_str(), child_run.as_ref(), &child_lease),
        ] {
            let read = f.peer.read_run_snapshot(session, agent, &run.run_id, &lease.token).await.unwrap();
            assert_eq!(read.context, run.snapshot.context);
            assert_eq!(read.context_coordinates, run.snapshot.context_coordinates);
            assert_eq!(read.config, run.snapshot.config);
            assert_eq!(read.config_seq, run.snapshot.config_seq);
            assert_eq!(read.tool_state, run.snapshot.tool_state);
        }
        f.send_main().await;
        assert!(f.worker.write_hook_notice(&main_session, MAIN, &HookNotice {
            run_id: MAIN_RUN, source_key: "hook-veto", title: "Hook", body: "continue",
        }, &main_lease.token).await.unwrap());
        let intake = f.worker.intake_step(&main_session, MAIN, MAIN_RUN, &main_lease.token).await.unwrap();
        assert_eq!(intake.messages.len(), 2);
        assert_eq!(intake.messages[0]["content"], "start");
        assert!(intake.messages[1].to_string().contains("continue"));
        let resumed = f.peer.read_run_snapshot(&main_session, MAIN, MAIN_RUN, &main_lease.token).await.unwrap();
        assert_eq!(resumed.version, intake.version);
        assert_eq!(&resumed.context[resumed.context.len()-2..], intake.messages.as_slice());
        assert_eq!(&f.peer.parent_revision(PRODUCT.product_id, &child_session, &child).await.unwrap().unwrap(), parent);
    }).await;
}

// @proves IB-04 L-04 R-10
#[tokio::test]
async fn independent_result_intakes_commit_once_and_preserve_refused_input() {
    isolated(async |mut f| {
        f.inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").await.unwrap();
        let mut subjects = Vec::new();
        for i in 0..5 {
            if i != 0 {
                let SessionAdmission::Created(session) = f.worker.create_session_current(
                    NewSession { product: PRODUCT, request_id: &format!("create-{i}"), main_agent_id: MAIN, metadata: None },
                    CreationBackground::default(),
                ).await.unwrap() else { panic!("new session") };
                f.session = session;
            }
            let (child, parent, version) = f.create_child().await;
            committed(f.worker.commit_run(f.request(MAIN, MAIN_RUN, &parent, version,
                &[tool_ended(CHILD_CALL), step_ended("dispatch-end")])).await.unwrap());
            let (lease, opened) = f.start(&child, CHILD_RUN).await;
            let answer = format!("answer-{i}");
            let version = committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, opened.snapshot.version,
                &model("child", None, &answer))).await.unwrap());
            committed(f.worker.commit_run(f.request(&child, CHILD_RUN, &lease, version, &[
                step_ended("child-step"), row(RunRowKind::RunEnded, "child-end", json!({
                    "outcome":"completed", "stop_reason":{"kind":"model_completed","text":"done"},
                })),
            ])).await.unwrap());
            let due = f.due_ids().await;
            assert_eq!(due.len(), 1);
            let claim = f.peer.claim_delivery(&due[0]).await.unwrap().unwrap();
            assert!(matches!(f.peer.apply_delivery(&claim, "peer").await.unwrap(), DeliveryEffect::Applied { .. }));
            let before = f.worker.read_run_snapshot(&f.session, MAIN, MAIN_RUN, &parent).await.unwrap();
            subjects.push((f.session.clone(), parent, answer, before));
        }
        let intake = |i: usize, guard| f.worker.intake_step_guarded(&subjects[i].0, MAIN, MAIN_RUN, &subjects[i].1, guard);
        let commits = async |conn: &mut PgConnection| pg_statement_counts::monotonic_total(
            conn, "results", "calls", "upper(trim(query)) = 'COMMIT'",
        ).await;
        let before = commits(&mut f.inspect).await;
        let (a, b) = tokio::join!(biased; intake(0, RunWriteGuard::unrestricted()), intake(1, RunWriteGuard::unrestricted()));
        let after = commits(&mut f.inspect).await;
        for (i, outcome) in [a,b].into_iter().enumerate() {
            let receipt = outcome.unwrap();
            assert_eq!(receipt.previous, subjects[i].3.version);
            assert_eq!(receipt.messages.len(), 1);
            assert_eq!(receipt.messages[0]["content"], subjects[i].2);
            let reloaded = f.peer.read_run_snapshot(&subjects[i].0, MAIN, MAIN_RUN, &subjects[i].1).await.unwrap();
            assert_eq!(reloaded.version, receipt.version);
            assert_eq!(reloaded.context.last(), receipt.messages.first());
        }
        assert_eq!(after - before, 1, "two independent result intakes must share a commit");

        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let checks = count.clone();
        let refuse = RunWriteGuard::new(move || {
            if checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 { return Err(StoreError::LeaseDenied); }
            Ok(())
        });
        let (good, lost) = tokio::join!(biased; intake(2, RunWriteGuard::unrestricted()), intake(3, refuse));
        assert_eq!(good.unwrap().messages[0]["content"], subjects[2].2);
        assert!(matches!(lost, Err(StoreError::LeaseDenied)));
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        let snapshot = f.peer.read_run_snapshot(&subjects[3].0, MAIN, MAIN_RUN, &subjects[3].1).await.unwrap();
        assert_eq!(snapshot.version, subjects[3].3.version);
        assert_eq!(snapshot.context, subjects[3].3.context);
        // The unlocked probe sees a single result. A different writer already
        // owns the session fence and appends another input before releasing it.
        let (session, token) = (subjects[3].0.clone(), subjects[3].1.clone());
        let (other, other_token) = (subjects[4].0.clone(), subjects[4].1.clone());
        let peer = f.peer.clone();
        let peer_name = f.peer_name.clone();
        let mut inspector = PgConnection::connect_with(&f.options).await.unwrap();
        let task = f.worker.write(Some(&subjects[3].0), move |conn| Box::pin(async move {
            let first = session.clone();
            let task = tokio::spawn(async move {
                tokio::join!(biased;
                    peer.intake_step(&first, MAIN, MAIN_RUN, &token),
                    peer.intake_step(&other, MAIN, MAIN_RUN, &other_token),
                )
            });
            timeout(Duration::from_secs(5), async {
                loop {
                    let waiting: bool = query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event='advisory')",
                    ).bind(&peer_name).fetch_one(&mut inspector).await.unwrap();
                    if waiting { break; }
                    sleep(Duration::from_millis(50)).await;
                }
            }).await.unwrap();
            let notice = InternalInboxMessage::background_process(BackgroundProcessNotice {
                process_id: "process", device_id: "device", call_id: "notice",
                outcome: BackgroundProcessOutcome::Completed, title: "arrived", body: "after-probe", wake: true,
                timing: BackgroundProcessTiming { started_at: Some(3.0), finished_at: Some(4.0), duration_ms: Some(1000.0) },
                runtime_ended: None,
            })?;
            internal_inbox::put_for_product(conn, Target { session_id: &session, agent_id: MAIN },
                PRODUCT.product_id, &notice).await?;
            Ok(task)
        })).await.unwrap();
        let (mixed, other) = task.await.unwrap();
        let mixed = mixed.unwrap();
        assert_eq!(mixed.messages.len(), 2);
        assert_eq!(mixed.messages[0]["content"], subjects[3].2);
        assert_eq!(mixed.messages[1]["content"], "after-probe");
        assert_eq!(other.unwrap().messages[0]["content"], subjects[4].2);
    }).await;
}

// O-03, O-06. The drive order and session lock order may disagree. Never
// publish the receipt of a peer, even when a stale reservation is in the wave.
#[tokio::test]
async fn independent_deliveries_share_the_commit_and_recheck_every_claim() {
    isolated(async |mut f| {
        f.inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").await.unwrap();
        for i in 0..4 {
            if i > 0 {
                let SessionAdmission::Created(session) = f.worker.create_session_current(
                    NewSession { product: PRODUCT, request_id: &format!("create-{i}"), main_agent_id: MAIN, metadata: None },
                    CreationBackground::default(),
                ).await.unwrap() else { panic!("expected another independent session") };
                f.session = session;
            }
            f.dispatch_child().await;
        }
        let boundary = f.peer.delivery_scan_boundary().await.unwrap();
        let mut page = f.peer.delivery_page(boundary, None, 4).await.unwrap();
        assert_eq!(page.len(), 4);
        page.sort_by(|a,b| b.0.session_id.cmp(&a.0.session_id));
        let claim = |i: usize| page[i].1.as_ref().unwrap();
        let mut stale = claim(2).clone();
        stale.token.push_str("-stale");
        let commits = async |conn: &mut PgConnection| pg_statement_counts::monotonic_total(conn, "delivery_commit", "calls", "upper(trim(query)) = 'COMMIT'").await;
        let statements = async |conn: &mut PgConnection| {
            pg_statement_counts::monotonic_total(conn, "delivery_statements", "calls", "true").await
        };
        let start = statements(&mut f.inspect).await;
        let before = commits(&mut f.inspect).await;
        let (a, lost, b) = tokio::join!(biased;
            f.peer.apply_delivery(claim(0), "one"), f.peer.apply_delivery(&stale, "stale"),
            f.peer.apply_delivery(claim(1), "two"),
        );
        let after = commits(&mut f.inspect).await;
        let calls = statements(&mut f.inspect).await - start;
        assert_eq!(lost.unwrap(), DeliveryEffect::NotClaimed);
        for (i, effect) in [a,b].into_iter().enumerate() {
            let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(inbox), .. } = effect.unwrap()
                else { panic!("expected a committed child delivery") };
            assert_eq!(session_id, page[i].0.session_id);
            assert_eq!(agent_id, child_agent_id_for(&session_id, CHILD_CALL).unwrap());
            let MessageAdmission::Delivered(receipt) = inbox.admission else { panic!("not a fresh delivery") };
            let stored: (i64, f64, i64, i64, i64) = query_as(
                "SELECT i.arrival, r.received_at, c.rev, c.subagent_change_rev, m.rev
                 FROM inbox i JOIN inbox_receipt r USING (arrival)
                 JOIN view_agent c USING (product_id, session_id, agent_id)
                 JOIN view_agent m ON m.product_id=c.product_id AND m.session_id=c.session_id AND m.agent_id=c.parent_agent_id
                 WHERE i.product_id=$1 AND i.session_id=$2 AND i.agent_id=$3 AND i.request_id=$4",
            ).bind(PRODUCT.product_id).bind(&session_id).bind(&agent_id).bind(&claim(i).delivery_id)
                .fetch_one(&mut f.inspect).await.unwrap();
            assert_eq!((receipt.arrival, receipt.received_at), (stored.0, stored.1));
            let projection = inbox.projection.unwrap();
            assert_eq!((projection.previous, projection.committed), (1, stored.2));
            assert_eq!(stored.3, stored.4);
            let wake = inbox.wake.unwrap();
            assert_eq!((wake.session_id, wake.agent_id), (session_id, agent_id));
            assert_eq!(f.worker.apply_delivery(claim(i), "again").await.unwrap(), DeliveryEffect::NotClaimed);
        }
        assert_eq!(after - before, 1, "two independent effects require one commit");
        assert!(calls <= 13, "{calls} statements for two independent child deliveries");

        // The session sorted last fails after its peer has already written.
        // No successful receipt may escape the rollback, and the isolated retry
        // must apply the healthy peer once and keep the rejected claim usable.
        let constraint: String = query_scalar(
            "SELECT format('ALTER TABLE inbox ADD CONSTRAINT refuse_one CHECK (session_id <> %L)', $1::text)",
        ).bind(&page[2].0.session_id).fetch_one(&mut f.inspect).await.unwrap();
        f.inspect.execute(constraint.as_str()).await.unwrap();
        let (refused, healthy) = tokio::join!(biased;
            f.peer.apply_delivery(claim(2), "refused"), f.peer.apply_delivery(claim(3), "healthy"),
        );
        assert!(refused.is_err());
        assert!(matches!(healthy.unwrap(), DeliveryEffect::Applied { session_id, .. }
            if session_id == page[3].0.session_id));
        let remaining: Vec<String> = query_scalar("SELECT session_id FROM delivery_outbox")
            .fetch_all(&mut f.inspect).await.unwrap();
        assert_eq!(remaining, [page[2].0.session_id.clone()]);
        f.inspect.execute("ALTER TABLE inbox DROP CONSTRAINT refuse_one").await.unwrap();
        assert!(matches!(f.worker.apply_delivery(claim(2), "fresh").await.unwrap(), DeliveryEffect::Applied { .. }));
        assert_eq!(f.worker.apply_delivery(claim(3), "again").await.unwrap(), DeliveryEffect::NotClaimed);
    }).await;
}

#[tokio::test] // O-05, O-06, O-07
async fn delivery_pages_skip_locks_fence_claims_and_keep_stop_scope() {
    isolated(async |mut f| {
        let (child, _, _) = f.create_child().await;
        let stop = QueueSubagentStop { product: PRODUCT, session_id: &f.session, child_agent_id: &child };
        let idle = f.worker.enqueue_subagent_stop(stop).await.unwrap().unwrap();
        let old = f.worker.delivery_scan_boundary().await.unwrap();
        let _ = f.start(&child, CHILD_RUN).await;
        let active = f.worker.enqueue_subagent_stop(stop).await.unwrap().unwrap();
        let boundary = f.worker.delivery_scan_boundary().await.unwrap();
        let mut held = f.inspect.begin().await.unwrap();
        query("SELECT recorded_seq FROM delivery_outbox WHERE delivery_id=$1 FOR UPDATE")
            .bind(&idle).fetch_one(&mut *held).await.unwrap();
        let page = timeout(Duration::from_secs(5), f.worker.delivery_page(boundary, None, 2))
            .await.expect("a page may not wait for another pump").unwrap();
        assert_eq!(page.len(), 1);
        let (candidate, claim) = page.into_iter().next().unwrap();
        assert_eq!(candidate.delivery_id, active);
        let claim = claim.expect("the page must own its reservation before returning");
        let scope = claim.stop_scope.as_ref().unwrap();
        assert_eq!(scope.agent_id, child);
        assert_eq!(scope.expected_run_id.as_deref(), Some(CHILD_RUN));
        assert!(f.peer.delivery_page(boundary, None, 2).await.unwrap().is_empty());
        held.rollback().await.unwrap();
        let (first, second) = tokio::join!(
            f.worker.delivery_page(old, None, 2), f.peer.delivery_page(old, None, 2),
        );
        let mut both = first.unwrap();
        both.extend(second.unwrap());
        assert_eq!(both.len(), 1);
        let (candidate, prior) = both.pop().unwrap();
        assert_eq!(candidate.delivery_id, idle);
        let prior = prior.unwrap();
        assert!(prior.token != claim.token);
        // A future scan timestamp must not supersede a currently live claim.
        let future = crate::store::DeliveryScanBoundary::single(boundary.now + 90.0, boundary.recorded_through);
        assert!(f.worker.delivery_page(future, None, 2).await.unwrap().is_empty());
        assert_eq!(f.peer.apply_delivery(&claim, "peer").await.unwrap(), DeliveryEffect::WaitingForPredecessor);
        assert!(matches!(f.worker.apply_delivery(&prior, "worker").await.unwrap(),
            DeliveryEffect::Applied { stopped_run: None, .. }));
        assert_eq!(f.peer.apply_delivery(&prior, "peer").await.unwrap(), DeliveryEffect::NotClaimed);
    }).await;
}

#[tokio::test] // SK-05, O-04, O-09
async fn product_stop_targets_the_captured_run_and_creates_one_return() {
    isolated(async |mut f| {
        let (child, _, _) = f.create_child().await;
        let stop = QueueSubagentStop { product: PRODUCT, session_id: &f.session, child_agent_id: &child };
        let idle_id = f.worker.enqueue_subagent_stop(stop).await.unwrap().unwrap();
        let (lease, _) = f.start(&child, CHILD_RUN).await;
        let active_id = f.worker.enqueue_subagent_stop(stop).await.unwrap().unwrap();
        assert_ne!(idle_id, active_id);
        let hint = PendingStop {
            product_id: PRODUCT.product_id, session_id: &f.session, agent_id: &child,
            run_id: CHILD_RUN, delivery_id: &active_id,
        };
        assert!(f.peer.has_pending_stop(hint).await.unwrap());
        assert!(!f.peer.has_pending_stop(PendingStop { delivery_id: &idle_id, ..hint }).await.unwrap());
        assert!(!f.peer.has_pending_stop(PendingStop { run_id: "old-run", ..hint }).await.unwrap());
        assert_eq!(f.peer.enqueue_subagent_stop(stop).await.unwrap().as_deref(), Some(active_id.as_str()));
        let active = f.peer.claim_delivery(&active_id).await.unwrap().unwrap();
        assert_eq!(f.peer.apply_delivery(&active, "fixture-peer").await.unwrap(), DeliveryEffect::WaitingForPredecessor);
        let idle = f.peer.claim_delivery(&idle_id).await.unwrap().unwrap();
        assert!(matches!(f.peer.apply_delivery(&idle, "fixture-peer").await.unwrap(), DeliveryEffect::Applied { stopped_run: None, .. }));
        let active = f.peer.claim_delivery(&active_id).await.unwrap().unwrap();
        assert!(matches!(f.peer.apply_delivery(&active, "fixture-peer").await.unwrap(), DeliveryEffect::Applied {
            stopped_run: Some(StoppedDelivery { run_id, product_id, .. }), ..
        } if run_id == CHILD_RUN && product_id == PRODUCT.product_id));
        assert!(!f.peer.has_pending_stop(hint).await.unwrap());
        let (content, count, stale_lease): (String, i64, bool) = query_as(
            "SELECT content, (SELECT count(*) FROM delivery_outbox WHERE kind = 'return_result'),
             EXISTS (SELECT 1 FROM lease WHERE agent_id = $1 AND token = $2)
             FROM journal WHERE agent_id = $1 AND source_key = $3 AND type = 'run.ended'",
        ).bind(&child).bind(&lease.0).bind(&active_id).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&content).unwrap()["stop_reason"]["kind"], "user_stopped");
        assert_eq!(count, 1);
        assert!(!stale_lease);
    }).await;
}
