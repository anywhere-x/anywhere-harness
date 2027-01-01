use rusqlite::params;
use serde_json::{Map, Value, json};

use crate::store::{
    BackgroundProcessNotice, BackgroundProcessOutcome, BackgroundProcessTiming, ChildDispatch,
    ChildPermission, ChildProgress, DeliveryEffect, DeliveryFailure, LeaseToken, MessageAdmission,
    NewSession, PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome,
    RunCommitRow, RunRowKind, RunVersion, RuntimeEndedNotice, SessionAdmission, StopAgent,
    StopOutcome, StoreError, StoppedDelivery, ToolDelivery, ToolDeliveryAction, child_agent_id_for,
    admission::{CreateSession, CreationBackground, PendingMessage},
};

use super::{
    SqliteStore,
    delivery::has_waitable_delivery,
    delivery_intake::{INBOX_WAIT_CONTENT, apply_child_configuration},
    internal_inbox,
    run::Target,
};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "delivery-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "m";
const FIRST: &str = "first";

/// One product input through the body of the current entry
/// (`POST /sessions/inputs/submit`): the transaction the provider runs on its
/// blocking connection. The public entry addresses the session, so the main
/// agent is located inside the write; its ID comes back and is asserted.
fn submit_main(db: &mut SqliteStore, session: &str, request_id: &str, body: &str, title: Option<&str>) {
    let (agent_id, scheduled) = db
        .submit_pending(PendingMessage::try_from(PreparedUserMessage {
            product: PRODUCT,
            session_id: session,
            agent_id: "",
            request_id,
            body,
            title,
            metadata: None,
            config: &declaration(fields(json!({"subagents": [{"name": "reader"}]}))),
        })
        .unwrap())
        .unwrap();
    assert_eq!(agent_id, MAIN, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
}

/// A complete next-generation declaration: the caller's own top-level keys
/// (the subagent definition a dispatch needs), plus the catalogue and the main
/// agent's declaration that a next-generation input carries.
fn declaration(top_level: Map<String, Value>) -> Map<String, Value> {
    let mut declaration = fields(json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    }));
    declaration.extend(top_level);
    declaration
}

#[tokio::test]
async fn same_number_deliveries_are_claimed_and_removed_independently() {
    use std::num::NonZeroU16;

    use crate::store::CrossAgentDeliveryStore;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("outbox.db");
    let provider = super::SqliteProvider::open(&path, NonZeroU16::MIN)
        .await
        .unwrap();
    let fixture = rusqlite::Connection::open(&path).unwrap();
    let action = crate::store::delivery::AcceptedDelivery::StopSubagent {
        stopped_by: crate::store::delivery::StopSubagentBy::User,
        run_id: None,
        hint_run_id: None,
    };
    for product in ["first-product", "second-product"] {
        fixture.execute(
            "INSERT INTO delivery_outbox
                (product_id, delivery_id, session_id, source_agent, target_agent, kind,
                 content, recorded_at, next_attempt_at)
             VALUES (?1, 'same-delivery', 'same-session', 'main', 'child', 'stop_subagent', ?2, 1, 1)",
            params![product, serde_json::to_string(&action).unwrap()],
        ).unwrap();
    }
    assert!(matches!(
        provider.claim_delivery("same-delivery").await,
        Err(StoreError::InvalidIdentity)
    ));
    let boundary = provider.delivery_scan_boundary().await.unwrap();
    let candidates = provider.due_deliveries(boundary, None, 2).await.unwrap();
    assert_eq!(candidates.len(), 2);
    let second = provider.claim_delivery_candidate(&candidates[1]).await.unwrap().unwrap();
    assert!(matches!(
        provider.apply_delivery(&second, "worker").await.unwrap(),
        DeliveryEffect::Applied { .. }
    ));
    let remaining: String = fixture.query_row("SELECT product_id FROM delivery_outbox", [], |row| row.get(0)).unwrap();
    assert_eq!(remaining, "first-product");
    let first = provider.claim_delivery_candidate(&candidates[0]).await.unwrap().unwrap();
    assert_ne!(first.token, second.token);
    assert!(matches!(
        provider.apply_delivery(&first, "worker").await.unwrap(),
        DeliveryEffect::Applied { .. }
    ));
    assert!(provider.due_deliveries(boundary, None, 2).await.unwrap().is_empty());
}

struct Fixture {
    dir: tempfile::TempDir,
    db: SqliteStore,
    session: String,
}

impl Fixture {
    fn new() -> Self {
        Self::new_with_masks(crate::store::step_mask::MaskState::new())
    }

    fn new_with_masks(masks: crate::store::step_mask::MaskState) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut db = SqliteStore::open_with_masks(&dir.path().join("store.db"), masks).unwrap();
        db.connection().unwrap().execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, 'Fixture', 'fixture', 'fixture')",
            [PRODUCT.product_id],
        ).unwrap();
        // The session is created the way `POST /sessions/create` does: the body
        // of the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = db
            .create_session_current_prepared(CreateSession::current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: MAIN,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .unwrap())
            .unwrap()
        else {
            panic!("fixture session was not created");
        };
        Self { dir, db, session }
    }

    fn peer(&self) -> SqliteStore {
        SqliteStore::open(&self.dir.path().join("store.db")).unwrap()
    }

    fn send_main(&mut self, id: &str) {
        submit_main(&mut self.db, &self.session, id, id, Some(id));
    }

    fn start(&mut self, agent: &str, run: &str) -> (LeaseToken, RunVersion) {
        let lease = self
            .db
            .acquire_lease(&self.session, agent, "fixture-node")
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .db
            .open_run(&self.session, agent, run, &lease)
            .unwrap()
            .unwrap();
        (lease, opened.snapshot.version)
    }

    fn commit(
        &mut self,
        agent: &str,
        run: &str,
        lease: &LeaseToken,
        version: RunVersion,
        rows: &[RunCommitRow],
    ) -> RunVersion {
        committed(
            self.db
                .commit_run(RunCommit {
                    product_id: PRODUCT.product_id,
                    session_id: &self.session,
                    agent_id: agent,
                    run_id: run,
                    lease,
                    expected: version,
                    rows,
                })
                .unwrap(),
        )
    }

    fn due(&self) -> Vec<String> {
        self.db
            .due_deliveries(self.db.delivery_scan_boundary().unwrap(), None, 20)
            .unwrap()
            .into_iter()
            .map(|candidate| candidate.delivery_id)
            .collect()
    }

    fn apply(&mut self, id: &str) -> DeliveryEffect {
        let claim = self.db.claim_delivery(id).unwrap().unwrap();
        self.db.apply_delivery(&claim, "pump-node").unwrap()
    }

    fn dispatch(&mut self) -> (String, LeaseToken, RunVersion) {
        self.send_main(FIRST);
        let (lease, version) = self.start(MAIN, FIRST);
        let version = self.commit(
            MAIN,
            FIRST,
            &lease,
            version,
            &model("dispatch", Some("dispatch-call"), ""),
        );
        let rows = [tool_dispatched("dispatch-call")];
        let version = committed(
            self.db
                .commit_run_with_delivery(
                    RunCommit {
                        product_id: PRODUCT.product_id,
                        session_id: &self.session,
                        agent_id: MAIN,
                        run_id: FIRST,
                        lease: &lease,
                        expected: version,
                        rows: &rows,
                    },
                    ToolDelivery {
                        dispatch_source_key: &rows[0].source_key,
                        action: &child_action(),
                    },
                )
                .unwrap(),
        );
        let child = child_agent_id_for(&self.session, "dispatch-call").unwrap();
        // SA-02: the reserved row carries the declared name before session.created exists.
        let reserved: Option<String> = self.db.connection().unwrap().query_row(
            "SELECT agent_name FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            params![self.session, child], |row| row.get(0),
        ).unwrap();
        assert_eq!(reserved.as_deref(), Some(AGENT_NAME));
        (child, lease, version)
    }

    fn condition(&self, sql: &str, args: impl rusqlite::Params) -> bool {
        self.db
            .connection()
            .unwrap()
            .query_row(sql, args, |row| row.get(0))
            .unwrap()
    }
}

fn row(kind: RunRowKind, key: &str, value: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.to_owned(),
        content: fields(value),
    }
}

fn fields(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

fn committed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("unexpected replay");
    };
    version
}

/// The version an exact replay's receipt names, for the assertions that
/// compare a replay against the version its original commit returned.
fn replayed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt { version, .. },
    } = outcome
    else {
        panic!("expected an exact replay");
    };
    version
}

fn model(key: &str, call_id: Option<&str>, body: &str) -> [RunCommitRow; 2] {
    let calls: Vec<_> = call_id
        .into_iter()
        .map(|id| json!({"id": id, "name": "Fixture", "arguments": {}}))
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

#[test]
fn projected_run_replay_confirms_old_batches_without_reading_the_journal() {
    use std::num::NonZeroU64;

    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    use crate::store::commit::PreparedRunCommit;

    let mut fixture = Fixture::new();
    let (child, lease, preceding) = fixture.dispatch();
    let dispatch = fixture.due().pop().unwrap();
    fixture.apply(&dispatch);
    let (child_lease, child_version) = fixture.start(&child, "child-run");
    fixture.commit(&child, "child-run", &child_lease, child_version, &model("child", None, "child"));
    let creation_source: String = fixture.db.connection().unwrap().query_row(
        "SELECT source_key FROM journal WHERE product_id = ?1 AND session_id = ?2
           AND agent_id = ?3 AND type = 'session.created'",
        params![PRODUCT.product_id, fixture.session, MAIN], |row| row.get(0),
    ).unwrap();
    let rows = [
        tool_ended("dispatch-call"),
        row(RunRowKind::StepEnded, "parent-step-end", json!({"outcome":"completed"})),
        row(RunRowKind::RunEnded, "parent-run-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed","text":"done"},
        })),
    ];
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: MAIN,
        run_id: FIRST,
        lease: &lease,
        expected: preceding,
        rows: &rows,
    };
    let version = committed(fixture.db.commit_run(request).unwrap());
    let first = version.journal_seq - 2;
    assert!(first > preceding.journal_seq + 1, "child facts occupy the intervening positions");
    assert!(!fixture.condition(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = ?2)",
        params![fixture.session, MAIN],
    ));
    let expected = ReplayReceipt {
        version,
        first_seq: NonZeroU64::new(first).unwrap(),
        preceding: NonZeroU64::new(preceding.journal_seq),
    };

    let connection = fixture.db.connection_mut();
    connection.flush_prepared_statement_cache();
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    let confirm = |db: &SqliteStore, rows: &[RunCommitRow]| {
        let probe = RunCommit { rows, ..request };
        db.confirm_run_prepared(&PreparedRunCommit::try_from(probe).unwrap(), None)
    };
    assert_eq!(confirm(&fixture.db, &rows).unwrap(), Some(expected));
    assert!(matches!(fixture.db.commit_run(request).unwrap(),
        RunCommitOutcome::AlreadyCommitted { receipt } if receipt == expected));
    assert!(matches!(confirm(&fixture.db, &rows[..1]), Err(StoreError::RequestConflict)));
    let non_batch = [row(RunRowKind::StepStarted, &creation_source, json!({}))];
    assert!(matches!(confirm(&fixture.db, &non_batch), Err(StoreError::RequestConflict)));
    let unoccupied = [row(RunRowKind::StepStarted, "unused-source", json!({}))];
    assert_eq!(confirm(&fixture.db, &unoccupied).unwrap(), None);
}

// @proves V-26
#[test]
fn completed_tool_call_ids_are_checked_without_reading_the_journal() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let mut fixture = Fixture::new();
    fixture.send_main(FIRST);
    let (lease, version) = fixture.start(MAIN, FIRST);
    let version = fixture.commit(MAIN, FIRST, &lease, version, &model("first", Some("used"), ""));
    let version = fixture.commit(MAIN, FIRST, &lease, version, &[
        tool_dispatched("used"),
        tool_ended("used"),
        row(RunRowKind::StepEnded, "first-step-end", json!({"outcome":"completed"})),
    ]);
    let connection = fixture.db.connection_mut();
    connection.flush_prepared_statement_cache();
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        // The INSERT's partial unique index and the trigger's NEW row.
        AuthAction::Read {
            table_name: "journal",
            column_name: "product_id" | "session_id" | "agent_id" | "source_key" | "imported",
        } => Authorization::Allow,
        AuthAction::Read { table_name: "journal", .. }
            if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    let duplicate = model("second", Some("used"), "");
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: MAIN,
        run_id: FIRST,
        lease: &lease,
        expected: version,
        rows: &duplicate,
    };
    let rejected = fixture.db.commit_run(request).unwrap_err();
    assert!(matches!(rejected, StoreError::RequestConflict), "{rejected:?}");
    let fresh = model("second", Some("new"), "");
    let RunCommitOutcome::Committed { previous, .. } =
        fixture.db.commit_run(RunCommit { rows: &fresh, ..request }).unwrap()
    else {
        panic!("the next model call must commit");
    };
    assert_eq!(previous, version);
}

#[tokio::test]
async fn completed_tool_call_ids_survive_fork_rewind_and_archive_restore() {
    use std::num::NonZeroU16;

    use crate::store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, ForkOutcome, RewindForkStore, SessionFork,
        SessionRewind,
    };

    let mut fixture = Fixture::new();
    fixture.send_main(FIRST);
    let (lease, version) = fixture.start(MAIN, FIRST);
    let version = fixture.commit(MAIN, FIRST, &lease, version, &model("first", Some("used"), ""));
    let terminal = fixture.commit(MAIN, FIRST, &lease, version, &[
        tool_dispatched("used"),
        tool_ended("used"),
        row(RunRowKind::StepEnded, "first-step-end", json!({"outcome":"completed"})),
        row(RunRowKind::RunEnded, "first-run-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed","text":"done"},
        })),
    ]);
    let provider = super::SqliteProvider::open(
        &fixture.dir.path().join("store.db"), NonZeroU16::MIN,
    ).await.unwrap();
    let ForkOutcome::Forked { session_id: forked, .. } = provider.fork_session(SessionFork {
        product: PRODUCT,
        source_session_id: &fixture.session,
        request_id: "fork",
        checkpoint_id: &format!("cp-{}", terminal.journal_seq),
    }).await.unwrap() else {
        panic!("the completed run is a fork boundary");
    };
    let assert_occupied = |db: &mut SqliteStore, session: &str, run: &str| {
        submit_main(db, session, run, "continue", None);
        let lease = db.acquire_lease(session, MAIN, "fixture-node").unwrap().unwrap().token;
        let snapshot = db.open_run(session, MAIN, run, &lease).unwrap().unwrap().snapshot;
        let rows = model("next", Some("used"), "");
        let rejected = db.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: session, agent_id: MAIN, run_id: run,
            lease: &lease, expected: snapshot.version, rows: &rows,
        }).unwrap_err();
        assert!(matches!(rejected, StoreError::RequestConflict), "{rejected:?}");
    };
    assert_occupied(&mut fixture.db, &forked, "after-fork");

    provider.rewind_session(SessionRewind {
        product: PRODUCT, session_id: &fixture.session,
        request_id: "rewind", checkpoint_id: "cp-0",
    }).await.unwrap();
    let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
    provider.archive_current(ArchiveSession {
        target, retention_seconds: 120.0, close_active: false, holder: "fixture-node",
    }, "archive-delivery-identity").await.unwrap();
    provider.restore_current(target, "restore-delivery-identity").await.unwrap();
    assert_occupied(&mut fixture.db, &fixture.session, "after-restore");
}

// @scenario subagent-status-committed-details@2665d913c2b47c56
#[tokio::test]
async fn subagent_status_reads_complete_work_without_journal_access() {
    use std::num::{NonZeroU16, NonZeroU64};

    use crate::store::{
        ConfigProvenanceScope,
        subagent_status::{StatusAccess, StatusData, StatusQuery, StatusRead, SubagentStatusStore},
    };
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let mut fixture = Fixture::new();
    let (child, parent, _) = fixture.dispatch();
    let dispatch = fixture.due().pop().unwrap();
    fixture.apply(&dispatch);
    let run = "child-detail";
    let (lease, version) = fixture.start(&child, run);
    let long = "完整详情\n".repeat(2200);
    let mut rows = model("child", Some("work"), &long).to_vec();
    let args = json!({
        "description":long, "intent":"保留完整参数",
        "api_key":"synthetic-detail-redaction-marker",
    });
    rows[1].content["message"]["tool_calls"][0]["arguments"] = args.clone();
    rows.extend([
        row(RunRowKind::ToolDispatched, "work-dispatch", json!({
            "call_id":"work","name":"Fixture","arguments_source":"model_call","allow_basis":{},
        })),
        row(RunRowKind::ToolEnded, "work-end", json!({
            "call_id":"work","outcome":"completed","message":{
                "role":"tool","tool_call_id":"work","tool_name":"Read","content":long,
                "system_reminders":[{"role":"system-reminder","kind":"file_read_range",
                    "payload":{"offset":0,"next_offset":10,"size":10,"eof":false}}],
            },
        })),
    ]);
    fixture.commit(&child, run, &lease, version, &rows);

    let config_seq: i64 = fixture.db.connection().unwrap().query_row(
        "SELECT config_seq FROM view_agent WHERE product_id=?1 AND session_id=?2 AND agent_id=?3",
        params![PRODUCT.product_id, fixture.session, MAIN], |row| row.get(0),
    ).unwrap();
    let scope = ConfigProvenanceScope {
        session_id: &fixture.session, agent_id: MAIN, product_id: PRODUCT.product_id,
        config_seq: NonZeroU64::new(u64::try_from(config_seq).unwrap()).unwrap(),
    };
    let provider = super::SqliteProvider::open(
        &fixture.dir.path().join("store.db"), NonZeroU16::MIN,
    ).await.unwrap();
    provider.observations.store.lock().await.connection_mut()
        .authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
    let access = |query| StatusAccess::Dispatch { lease: parent.clone(), query };
    let StatusRead::Page(summary) = provider.subagent_status(
        scope, &child, access(StatusQuery::Summary { run: None }),
    ).await.unwrap() else { panic!("expected summary"); };
    let StatusData::Summary { run: Some(overview), report: Some(report), .. } = summary.data
        else { panic!("expected committed work"); };
    assert_eq!(overview.run, run);
    assert_eq!(report.fields["content"], long);
    let StatusRead::Page(history) = provider.subagent_status(
        scope, &child, access(StatusQuery::History { run: None, window: None }),
    ).await.unwrap() else { panic!("expected history"); };
    let StatusData::History { records, .. } = history.data else { panic!("expected records"); };
    assert!(records.iter().any(|row| row.key == "tool:work" && row.run == run));
    let StatusRead::Page(item) = provider.subagent_status(
        scope, &child, access(StatusQuery::Item { run: None, key: "tool:work".into() }),
    ).await.unwrap() else { panic!("expected item"); };
    let StatusData::Item(item) = item.data else { panic!("expected tool detail"); };
    assert_eq!(item.fields["arguments"], args);
    assert_eq!(item.fields["message"]["content"], long);
    assert_eq!(item.fields["message"]["system_reminders"][0]["payload"]["next_offset"], 10);
}

#[tokio::test]
// @scenario subagent-run-result-boundaries@6fb2092b229162c6
async fn child_result_uses_the_latest_answer_without_reading_journal_content() {
    use std::num::NonZeroU16;

    use crate::store::{RunCommitStore, observe::{ObserveStore, SessionHistoryRead, SessionObservationTarget}};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    // The public preview is the model-answer card, masked once at projection
    // with the step's configuration. The term sits at the front so the masked
    // preview differs from the raw private body within the 400-character bound.
    const TERM: &str = "青竹";
    let answer = format!("{TERM}{} 后续原文", "测试".repeat(200));
    // (private body). An empty answer is still the Run's answer: it replaces
    // an earlier one and produces no content card.
    for body in ["", answer.as_str()] {
        let masks = crate::store::step_mask::MaskState::new();
        masks.install(crate::store::OutputMaskFactory::new(|_| {
            Some(crate::store::observe::OutputMask::new(|text| text.replace(TERM, "[redacted]")))
        }));
        let mut fixture = Fixture::new_with_masks(masks);
        let (child, _, _) = fixture.dispatch();
        let dispatch = fixture.due().pop().unwrap();
        fixture.apply(&dispatch);
        let run = "child-result-run";
        let (lease, version) = fixture.start(&child, run);
        let mut first = model("first-answer", None, "earlier answer").to_vec();
        first.push(row(RunRowKind::StepEnded, "first-answer-end", json!({"outcome":"completed"})));
        let version = fixture.commit(&child, run, &lease, version, &first);

        let connection = fixture.db.connection_mut();
        connection.flush_prepared_statement_cache();
        connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. }
                if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
            AuthAction::Read {
                table_name: "journal",
                column_name: "product_id" | "session_id" | "agent_id" | "source_key" | "imported",
            } => Authorization::Allow,
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        let masked_body = body.replace(TERM, "[redacted]");
        let expected_preview = crate::store::observe::result_preview(&masked_body).to_owned();
        let model_call = json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": body, "tool_calls": []},
        });
        let terminal = [
            row(RunRowKind::StepStarted, "last-step", json!({})),
            row(RunRowKind::ModelCall, "last-answer", model_call),
            row(RunRowKind::StepEnded, "last-answer-end", json!({"outcome":"completed"})),
            row(RunRowKind::RunEnded, "result-run-end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
            })),
        ];
        let request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: &child,
            run_id: run, lease: &lease, expected: version, rows: &terminal,
        };
        let closed = committed(fixture.db.commit_run(request).unwrap());
        let reader = super::SqliteProvider::open(&fixture.dir.path().join("store.db"), NonZeroU16::MIN)
            .await.unwrap();
        reader.observations.store.lock().await.connection_mut()
            .authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
                _ => Authorization::Allow,
            })).unwrap();
        let confirmation = reader.confirm_run_commit(request).await.unwrap().unwrap();
        assert_eq!(confirmation.version, closed);
        assert!(matches!(fixture.db.commit_run(request).unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt == confirmation));
        fixture.db.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();

        // The parent's private result keeps the original text whatever the card shows.
        let result = fixture.due().pop().unwrap();
        fixture.apply(&result);
        assert!(fixture.condition(
            "SELECT body = ?2 AND title = 'Task title' FROM inbox
             WHERE agent_id = ?1 AND kind = 'subagent_result'",
            params![MAIN, body],
        ));

        let target = SessionObservationTarget { session_id: &fixture.session, agent_id: Some(MAIN) };
        let SessionHistoryRead::Page { page, .. } = reader
            .session_observation_history(PRODUCT, target, 1, 0, None).await.unwrap() else {
            panic!("expected the parent observation opening");
        };
        let opening = page.opening.unwrap();
        let [row] = opening.subagents.items.as_slice() else { panic!("expected one child"); };
        assert_eq!(row.agent_id, child);
        assert_eq!(row.result_preview, expected_preview);
        // Contrast: the latest answer is published masked, never as the raw
        // private text and never as the earlier candidate.
        if !body.is_empty() {
            assert_ne!(row.result_preview, crate::store::observe::result_preview(body));
            assert!(!row.result_preview.contains(TERM));
            assert_ne!(row.result_preview, "earlier answer");
        }
    }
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

/// The agent name every fixture child is dispatched with (BL-30).
const AGENT_NAME: &str = "日志侦探";

fn child_action() -> ToolDeliveryAction {
    ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(),
        agent_name: Some(AGENT_NAME.into()),
        title: Some("Task title".into()),
        task: "Read the fixture".into(),
        config: fields(json!({"model": {"name":"fixed"}})),
        permission: ChildPermission::Inherit,
        background: vec![json!({"role": "user", "content": "inherited"})],
        workspaces: None,
    })
}

// @proves V-26
#[test]
fn child_creation_retries_use_committed_identity_without_reading_the_journal() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let mut fixture = Fixture::new();
    let (child, _, _) = fixture.dispatch();
    let id = fixture.due().pop().unwrap();
    fixture.db.connection().unwrap().execute(
        "CREATE TEMP TABLE original_create AS SELECT * FROM delivery_outbox WHERE delivery_id = ?1",
        [&id],
    ).unwrap();
    let connection = fixture.db.connection_mut();
    connection.flush_prepared_statement_cache();
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. } if context.accessor.is_none() => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    assert!(connection.prepare("SELECT content FROM journal LIMIT 1").is_err());
    assert!(matches!(fixture.apply(&id), DeliveryEffect::Applied { agent_id, .. } if agent_id == child));
    // Read through an independent connection: the store under test keeps its
    // authorizer, so this inspection never relaxes the "no journal read" check.
    let stored_name = |fixture: &Fixture| -> (String, Option<String>) {
        let ro = fixture.peer();
        ro.connection().unwrap().query_row(
            "SELECT (SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'session.created'),
                    (SELECT agent_name FROM view_agent WHERE session_id = ?1 AND agent_id = ?2)",
            params![fixture.session, child], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap()
    };
    // BL-30 / SA-03: session.created carries the name verbatim and the view row keeps it.
    let (created, named) = stored_name(&fixture);
    let created_value: Value = serde_json::from_str(&created).unwrap();
    assert_eq!(created_value["agent_name"], json!(AGENT_NAME));
    assert_eq!(created_value["name"], "reader");
    assert_eq!(named.as_deref(), Some(AGENT_NAME));

    fixture.db.connection().unwrap().execute(
        "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind,
                                      content, source_principal, recorded_at, next_attempt_at, product_id)
         SELECT delivery_id, session_id, source_agent, target_agent, kind,
                json_set(content, '$.data.dispatch.background[0].content', 'changed background'),
                source_principal, recorded_at, next_attempt_at, product_id FROM original_create",
        [],
    ).unwrap();
    let claim = fixture.db.claim_delivery(&id).unwrap().unwrap();
    let conflicting = fixture.db.apply_delivery(&claim, "pump-node");
    assert!(matches!(conflicting, Err(StoreError::RequestConflict)), "{conflicting:?}");
    // BL-30: the same delivery under another agent name is other content under the
    // same id, so the existing replay rule refuses it and the stored name stands.
    fixture.db.connection().unwrap().execute(
        "UPDATE delivery_outbox SET content = json_set((SELECT content FROM original_create),
            '$.data.dispatch.agent_name', '改名之后') WHERE delivery_id = ?1",
        [&id],
    ).unwrap();
    // The original claim still owns the delivery, exactly as for the first conflict.
    let renamed = fixture.db.apply_delivery(&claim, "pump-node");
    assert!(matches!(renamed, Err(StoreError::RequestConflict)), "{renamed:?}");
    let (created_after, named_after) = stored_name(&fixture);
    assert_eq!(created_after, created, "a refused retry must not rewrite the creation fact");
    assert_eq!(named_after.as_deref(), Some(AGENT_NAME), "a refused retry must not rewrite the name");
    assert!(fixture.condition(
        "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE delivery_id = ?1)",
        [&id],
    ));
    fixture.db.connection().unwrap().execute(
        "UPDATE delivery_outbox SET content = (SELECT content FROM original_create) WHERE delivery_id = ?1",
        [&id],
    ).unwrap();
    assert!(matches!(
        fixture.db.apply_delivery(&claim, "pump-node").unwrap(),
        DeliveryEffect::Applied { agent_id, .. } if agent_id == child
    ));
    assert!(fixture.due().is_empty());
}

#[tokio::test] // C-02, O-01
async fn exact_replay_requires_the_original_delivery_declaration_after_effect() {
    use crate::store::{ChildConfigUpdate, ChildResume, DeliveryCommitStore, RunCommitStore};
    use std::num::NonZeroU16;

    let mut missing_declarations = Vec::new();
    for kind in ["resume", "subagent_message", "stop_subagent"] {
        let mut f = Fixture::new();
        let (child, parent_lease, parent_version) = f.dispatch();
        let create = f.due().pop().unwrap();
        f.apply(&create);
        let session = f.session.clone();
        let (agent, run, lease, version, action) = match kind {
            "subagent_message" => {
                let (lease, version) = f.start(&child, "child-run");
                let action = ToolDeliveryAction::SubagentMessage(ChildProgress {
                    title: "Progress".into(),
                    body: "checkpoint".into(),
                    wake: false,
                });
                (child, "child-run", lease, version, action)
            }
            _ => {
                let version = f.commit(
                    MAIN,
                    FIRST,
                    &parent_lease,
                    parent_version,
                    &[
                        tool_ended("dispatch-call"),
                        row(
                            RunRowKind::StepEnded,
                            "dispatch-step-end",
                            json!({"outcome":"completed"}),
                        ),
                    ],
                );
                let action = if kind == "resume" {
                    ToolDeliveryAction::Resume(ChildResume {
                        child_agent_id: child,
                        title: "Follow-up".into(),
                        body: "Continue the fixture".into(),
                        update: ChildConfigUpdate {
                            changed: Map::new(),
                            removed: vec![],
                            workspace_fallback: None,
                        },
                        permission: ChildPermission::Inherit,
                    })
                } else {
                    ToolDeliveryAction::StopSubagent {
                        child_agent_id: child,
                    }
                };
                (MAIN.to_owned(), FIRST, parent_lease, version, action)
            }
        };
        let version = f.commit(&agent, run, &lease, version, &model(kind, Some(kind), ""));
        let rows = [
            tool_dispatched(kind),
            tool_ended(kind),
            row(
                RunRowKind::StepEnded,
                "delivery-step-end",
                json!({"outcome":"completed"}),
            ),
        ];
        // The batch anchor is step.ended. The declaration belongs to the earlier dispatch.
        let req = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: &agent,
            run_id: run,
            lease: &lease,
            expected: version,
            rows: &rows,
        };
        let delivery = ToolDelivery {
            dispatch_source_key: &rows[0].source_key,
            action: &action,
        };
        let committed = committed(f.db.commit_run_with_delivery(req, delivery).unwrap());
        let accepted = f.due().pop().unwrap();
        f.apply(&accepted);
        assert!(f.due().is_empty());

        let provider = super::SqliteProvider::open(
            &f.dir.path().join("store.db"),
            NonZeroU16::new(4).unwrap(),
        )
        .await
        .unwrap();
        let confirmed = provider.confirm_run_commit(req).await;
        let written = provider.commit_run(req).await;
        if !matches!(confirmed, Err(StoreError::RequestConflict))
            || !matches!(written, Err(StoreError::RequestConflict))
        {
            missing_declarations.push(format!("{kind}: confirm={confirmed:?}, commit={written:?}"));
        }
        assert_eq!(
            provider
                .confirm_run_with_delivery(req, delivery)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(committed)
        );
        assert_eq!(
            replayed(f.db.commit_run_with_delivery(req, delivery).unwrap()),
            committed
        );

        let mut changed = action.clone();
        match &mut changed {
            ToolDeliveryAction::Resume(action) => action.body.push('!'),
            ToolDeliveryAction::SubagentMessage(action) => action.wake = true,
            ToolDeliveryAction::StopSubagent { child_agent_id } => child_agent_id.push('!'),
            _ => unreachable!(),
        }
        let changed = ToolDelivery {
            action: &changed,
            ..delivery
        };
        assert!(matches!(
            provider.confirm_run_with_delivery(req, changed).await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            f.db.commit_run_with_delivery(req, changed),
            Err(StoreError::RequestConflict)
        ));
        assert!(f.due().is_empty());
    }
    assert!(
        missing_declarations.is_empty(),
        "{}",
        missing_declarations.join("\n")
    );
}

#[test] // C-02
fn ordinary_dispatch_replays_with_two_selects_and_no_writes() {
    use crate::store::commit::PreparedRunCommit;
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::num::NonZeroU64;
    use std::sync::{Arc, Mutex};

    let mut f = Fixture::new();
    f.send_main(FIRST);
    let (lease, version) = f.start(MAIN, FIRST);
    let version = f.commit(
        MAIN,
        FIRST,
        &lease,
        version,
        &model("ordinary", Some("ordinary-call"), ""),
    );
    let rows = [
        tool_dispatched("ordinary-call"),
        tool_ended("ordinary-call"),
    ];
    let req = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &f.session,
        agent_id: MAIN,
        run_id: FIRST,
        lease: &lease,
        expected: version,
        rows: &rows,
    };
    let committed = committed(f.db.commit_run(req).unwrap());
    let mut reader = f.peer();
    reader
        .connection()
        .unwrap()
        .pragma_update(None, "query_only", true)
        .unwrap();
    let statements = Arc::new(Mutex::new(Vec::new()));
    let trace = |store: &mut SqliteStore| {
        let events = statements.clone();
        store
            .connection_mut()
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = event {
                        events
                            .lock()
                            .unwrap()
                            .push(sql.split_whitespace().next().unwrap().to_owned());
                    }
                }),
            )
            .unwrap();
    };
    trace(&mut reader);
    trace(&mut f.db);
    // Both paths read the archive fence and the committed source identity.
    let expected_sql = ["BEGIN", "SELECT", "SELECT", "COMMIT"];
    let plain = PreparedRunCommit::try_from(req).unwrap();
    assert_eq!(
        reader.confirm_run_prepared(&plain, None).unwrap(),
        Some(ReplayReceipt {
            version: committed,
            // The two-row batch follows the model batch directly.
            first_seq: NonZeroU64::new(committed.journal_seq - 1).unwrap(),
            preceding: Some(NonZeroU64::new(version.journal_seq).unwrap()),
        })
    );
    assert_eq!(
        std::mem::take(&mut *statements.lock().unwrap()),
        expected_sql
    );
    assert_eq!(replayed(f.db.commit_run(req).unwrap()), committed);
    assert_eq!(
        std::mem::take(&mut *statements.lock().unwrap()),
        expected_sql
    );

    let action = ToolDeliveryAction::SubagentMessage(ChildProgress {
        title: "Another declaration".into(),
        body: "fixture".into(),
        wake: false,
    });
    let delivery = ToolDelivery {
        dispatch_source_key: &rows[0].source_key,
        action: &action,
    };
    assert!(matches!(
        reader.confirm_run_with_delivery(req, delivery),
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        f.db.commit_run_with_delivery(req, delivery),
        Err(StoreError::RequestConflict)
    ));
    assert!(f.due().is_empty());
}

// @scenario delivery-crash-points@c65cf428a73925a5
// @scenario dispatch-subagent@c989245163f8fe31
// @scenario delivery-effect-deletion-atomic@b421ac1a237cf86f
#[test] // O-01, O-02, O-03, O-06, A-07, SA-08
fn trigger_and_effect_survive_each_rollback_and_read_confirmation() {
    let mut f = Fixture::new();
    f.send_main(FIRST);
    let (lease, version) = f.start(MAIN, FIRST);
    let version = f.commit(
        MAIN,
        FIRST,
        &lease,
        version,
        &model("dispatch", Some("dispatch-call"), ""),
    );
    let rows = [tool_dispatched("dispatch-call")];
    let req = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &f.session,
        agent_id: MAIN,
        run_id: FIRST,
        lease: &lease,
        expected: version,
        rows: &rows,
    };
    let action = child_action();
    let declaration = ToolDelivery {
        dispatch_source_key: &rows[0].source_key,
        action: &action,
    };
    let child = child_agent_id_for(&f.session, "dispatch-call").unwrap();
    let ro = f.peer();
    ro.connection()
        .unwrap()
        .pragma_update(None, "query_only", true)
        .unwrap();

    f.db.connection()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER reject_outbox BEFORE INSERT ON delivery_outbox
         BEGIN SELECT RAISE(ABORT, 'synthetic outbox failure'); END;",
        )
        .unwrap();
    assert!(f.db.commit_run_with_delivery(req, declaration).is_err());
    assert_eq!(
        ro.confirm_run_with_delivery(req, declaration).unwrap(),
        None
    );
    assert!(!f.condition(
        "SELECT EXISTS (SELECT 1 FROM view_agent WHERE agent_id = ?1)",
        [&child]
    ));
    assert!(f.due().is_empty());
    f.db.connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_outbox")
        .unwrap();

    let accepted = committed(f.db.commit_run_with_delivery(req, declaration).unwrap());
    let id = f.due().pop().unwrap();
    let target = Target {
        session_id: &f.session,
        agent_id: MAIN,
    };
    assert!(has_waitable_delivery(ro.connection().unwrap(), target, PRODUCT.product_id).unwrap());
    assert_eq!(
        ro.confirm_run_with_delivery(req, declaration)
            .unwrap()
            .map(|receipt| receipt.version),
        Some(accepted)
    );
    assert_eq!(f.due(), [id.clone()]);
    assert!(f.condition(
        "SELECT creation_state = 'dispatched' FROM view_agent WHERE agent_id = ?1",
        [&child]
    ));

    let claim = f.db.claim_delivery(&id).unwrap().unwrap();
    assert!(f.peer().claim_delivery(&id).unwrap().is_none());
    f.db.connection()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER reject_delete BEFORE DELETE ON delivery_outbox
         BEGIN SELECT RAISE(ABORT, 'synthetic delete failure'); END;",
        )
        .unwrap();
    assert!(f.db.apply_delivery(&claim, "pump-node").is_err());
    assert!(!f.condition(
        "SELECT EXISTS (SELECT 1 FROM inbox WHERE agent_id = ?1)",
        [&child]
    ));
    assert!(!f.condition(
        "SELECT EXISTS (SELECT 1 FROM journal WHERE agent_id = ?1)",
        [&child]
    ));
    assert!(f.condition(
        "SELECT creation_state = 'dispatched' FROM view_agent WHERE agent_id = ?1",
        [&child]
    ));
    f.db.connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_delete")
        .unwrap();
    f.db.connection()
        .unwrap()
        .execute(
            "UPDATE delivery_outbox SET claim_until = 0 WHERE delivery_id = ?1",
            [&id],
        )
        .unwrap();
    let next = f.db.claim_delivery(&id).unwrap().unwrap();
    assert_ne!(claim.token, next.token);
    assert!(!f.db.retry_delivery(&claim).unwrap());
    assert_eq!(
        f.db.apply_delivery(&claim, "pump-node").unwrap(),
        DeliveryEffect::NotClaimed
    );
    let DeliveryEffect::Applied {
        inbox: Some(receipt),
        ..
    } = f.db.apply_delivery(&next, "pump-node").unwrap()
    else {
        panic!("missing committed child input");
    };
    assert_eq!(receipt.wake.unwrap().agent_id, child);
    assert!(f.due().is_empty());
    assert!(!has_waitable_delivery(ro.connection().unwrap(), target, PRODUCT.product_id).unwrap());
    assert_eq!(
        ro.confirm_run_with_delivery(req, declaration)
            .unwrap()
            .map(|receipt| receipt.version),
        Some(accepted)
    );
    let mut changed = child_action();
    let ToolDeliveryAction::CreateSubagent(changed) = &mut changed else {
        unreachable!()
    };
    changed.task = "another task".into();
    let changed_action = ToolDeliveryAction::CreateSubagent(changed.clone());
    assert!(matches!(
        ro.confirm_run_with_delivery(
            req,
            ToolDelivery {
                action: &changed_action,
                ..declaration
            }
        ),
        Err(StoreError::RequestConflict)
    ));
    let (trigger, source, origin): (String, String, String) = ro
        .connection()
        .unwrap()
        .query_row(
            "SELECT request_id, source_key, origin ->> '$.agent_id' FROM inbox WHERE agent_id = ?1",
            [&child],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        (trigger, source, origin),
        (id.clone(), format!("{id}-inbox"), MAIN.to_owned())
    );
}

// @scenario delivery-backoff@c201ee2f3cf29f49
#[test] // O-05, O-07, O-09, O-10, SA-04, SA-13
fn progress_precedes_result_after_terminal_rollback_and_backoff() {
    let mut f = Fixture::new();
    let (child, _, _) = f.dispatch();
    let id = f.due().pop().unwrap();
    f.apply(&id);
    let (lease, version) = f.start(&child, "child-first");
    let version = f.commit(
        &child,
        "child-first",
        &lease,
        version,
        &model("progress", Some("report-call"), "not a final answer"),
    );
    let rows = [tool_dispatched("report-call")];
    let version = committed(
        f.db.commit_run_with_delivery(
            RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &f.session,
                agent_id: &child,
                run_id: "child-first",
                lease: &lease,
                expected: version,
                rows: &rows,
            },
            ToolDelivery {
                dispatch_source_key: &rows[0].source_key,
                action: &ToolDeliveryAction::SubagentMessage(ChildProgress {
                    title: "Progress".into(),
                    body: "checkpoint".into(),
                    wake: false,
                }),
            },
        )
        .unwrap(),
    );
    let progress = f.due().pop().unwrap();
    let old_scan = f.db.delivery_scan_boundary().unwrap();
    let version = f.commit(
        &child,
        "child-first",
        &lease,
        version,
        &[
            tool_ended("report-call"),
            row(
                RunRowKind::StepEnded,
                "progress-step-end",
                json!({"outcome":"completed"}),
            ),
        ],
    );
    let version = f.commit(
        &child,
        "child-first",
        &lease,
        version,
        &model("answer", None, "final answer"),
    );
    let rows = [
        row(
            RunRowKind::StepEnded,
            "answer-step-end",
            json!({"outcome":"completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "child-run-end",
            json!({"outcome":"completed", "stop_reason":{"kind":"model_completed","text":"done"}}),
        ),
    ];
    let req = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &f.session,
        agent_id: &child,
        run_id: "child-first",
        lease: &lease,
        expected: version,
        rows: &rows,
    };
    f.db.connection().unwrap().execute_batch(
        "CREATE TEMP TRIGGER reject_return BEFORE INSERT ON delivery_outbox WHEN NEW.kind = 'return_result'
         BEGIN SELECT RAISE(ABORT, 'synthetic result failure'); END;",
    ).unwrap();
    assert!(f.db.commit_run(req).is_err());
    assert!(f.condition(
        "SELECT status = 'running' FROM view_agent WHERE agent_id = ?1",
        [&child]
    ));
    assert!(f.condition(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE agent_id = ?1 AND token = ?2)",
        params![child, lease.0]
    ));
    f.db.connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_return")
        .unwrap();
    let terminal = committed(f.db.commit_run(req).unwrap());
    assert!(
        matches!(f.db.commit_run(req).unwrap(), RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version, .. } } if version == terminal)
    );
    assert!(!f.condition(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE agent_id = ?1)",
        [&child]
    ));
    assert_eq!(f.db.due_deliveries(old_scan, None, 20).unwrap().len(), 1);
    let ids = f.due();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], progress);
    assert_eq!(f.apply(&ids[1]), DeliveryEffect::WaitingForPredecessor);
    let claim = f.db.claim_delivery(&progress).unwrap().unwrap();
    f.db.connection()
        .unwrap()
        .execute(
            "UPDATE delivery_outbox SET attempts = 15 WHERE delivery_id = ?1",
            [&progress],
        )
        .unwrap();
    assert!(f.db.retry_delivery(&claim).unwrap());
    assert_eq!(f.due(), [ids[1].clone()]);
    let fault = f.db.delivery_faults(10).unwrap().pop().unwrap();
    assert_eq!(
        (fault.delivery_id, fault.attempts, fault.last_failure),
        (progress.clone(), 16, Some(DeliveryFailure::DeliveryFailed))
    );
    assert!(f.condition("SELECT next_attempt_at - unixepoch('subsec') BETWEEN 290 AND 300 FROM delivery_outbox WHERE delivery_id = ?1", [&progress]));
    assert_eq!(f.apply(&ids[1]), DeliveryEffect::WaitingForPredecessor);
    f.db.connection()
        .unwrap()
        .execute(
            "UPDATE delivery_outbox SET next_attempt_at = 0 WHERE delivery_id = ?1",
            [&progress],
        )
        .unwrap();
    f.apply(&progress);
    f.apply(&ids[1]);
    let inbox = f.db.connection().unwrap().prepare(
        "SELECT kind, title, body, origin ->> '$.agent_id' FROM inbox WHERE agent_id = 'm' ORDER BY arrival",
    ).unwrap().query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?)))
        .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert_eq!(
        inbox,
        [
            (
                "subagent_message".into(),
                "Progress".into(),
                "checkpoint".into(),
                child.clone()
            ),
            (
                "subagent_result".into(),
                "Task title".into(),
                "final answer".into(),
                child
            ),
        ]
    );
}

// @scenario inbox-delivery-origin@0cb9bf2cfe6234c6
#[test] // BP-03/08, IB-03/04, D-07, W-06
fn process_receipt_keeps_the_full_fact_across_consumption_and_quiet_is_local() {
    let mut f = Fixture::new();
    let call = "scope/agent/run/".to_string() + &"aα".repeat(301);
    let normal = BackgroundProcessNotice {
        process_id: "synthetic-process",
        device_id: "actual-device",
        call_id: &call,
        outcome: BackgroundProcessOutcome::Completed,
        title: "Normal completion",
        body: "device message",
        wake: true,
        timing: BackgroundProcessTiming {
            started_at: Some(3.0),
            finished_at: Some(4.0),
            duration_ms: Some(1234.0),
        },
        runtime_ended: None,
    };
    let message = crate::store::InternalInboxMessage::background_process(normal).unwrap();
    assert!(message.source_key().len() > 190 && message.request_id().contains(&call));
    let session = f.session.clone();
    let target = Target {
        session_id: &session,
        agent_id: MAIN,
    };
    let receipt =
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message))
            .unwrap();
    let MessageAdmission::Delivered(first) = receipt.admission else {
        panic!("missing first receipt")
    };
    assert_eq!(receipt.wake.unwrap().agent_id, MAIN);
    let again =
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message))
            .unwrap();
    assert_eq!(again.admission, MessageAdmission::AlreadyDelivered(first));
    assert!(again.wake.is_none() && again.projection.is_none());
    let wrong = crate::store::InternalInboxMessage::background_process(BackgroundProcessNotice {
        device_id: "another-device",
        ..normal
    })
    .unwrap();
    assert!(matches!(
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &wrong)),
        Err(StoreError::RequestConflict)
    ));
    let (lease, _) = f.start(MAIN, FIRST);
    let consumed =
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message))
            .unwrap();
    assert_eq!(
        consumed.admission,
        MessageAdmission::AlreadyConsumed {
            received_at: first.received_at
        }
    );
    assert!(matches!(
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &wrong)),
        Err(StoreError::RequestConflict)
    ));
    assert!(f.condition("SELECT content ->> '$.origin.call_id' = ?1 AND content ->> '$.messages[0].payload.origin.call_id' = ?1
                          FROM journal WHERE type = 'input.received'", [&call]));
    assert!(f.condition(
        "SELECT payload ->> '$.origin.call_id' = ?1
                              AND payload ->> '$.origin.outcome' = 'completed'
                              AND payload ->> '$.origin.duration_ms' = 1234
                          FROM view_timeline WHERE kind = 'inbox.message'",
        [&call]
    ));

    let quiet = crate::store::InternalInboxMessage::background_process(BackgroundProcessNotice {
        outcome: BackgroundProcessOutcome::Lost,
        wake: false,
        runtime_ended: Some(RuntimeEndedNotice {
            stable_device_id: "logical",
            runtime_instance_id: "instance",
        }),
        ..normal
    })
    .unwrap();
    assert!(
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &quiet))
            .unwrap()
            .wake
            .is_none()
    );
    assert!(!f.condition(INBOX_WAIT_CONTENT, params![f.session, MAIN, PRODUCT.product_id]));
    let delta = f.db.intake_step(&f.session, MAIN, FIRST, &lease).unwrap();
    assert_eq!(
        delta.messages[0]["payload"]["origin"]["reason"],
        "runtime_ended"
    );
    assert!(delta.config.is_none());
    assert!(matches!(
        f.db.stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &f.session,
            agent_id: MAIN,
            holder: "stopper"
        })
        .unwrap(),
        StopOutcome::Accepted { .. }
    ));
    let after_stop =
        crate::store::InternalInboxMessage::background_process(BackgroundProcessNotice {
            process_id: "another",
            ..normal
        })
        .unwrap();
    assert!(
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &after_stop))
            .unwrap()
            .wake
            .is_none()
    );
    assert!(f.db.wake_target(&f.session, MAIN).unwrap().is_none());
    let lease =
        f.db.acquire_lease(&f.session, MAIN, "no-input")
            .unwrap()
            .unwrap()
            .token;
    assert!(
        f.db.open_run(&f.session, MAIN, "skip", &lease)
            .unwrap()
            .is_none()
    );
    f.send_main("explicit-user");
    assert!(f.db.wake_target(&f.session, MAIN).unwrap().is_some());
    f.start(MAIN, "after-stop");
    assert!(f.condition("SELECT content ->> '$.trigger.kind' = 'user_message' AND content ->> '$.trigger.request_id' = 'explicit-user'
                          FROM journal WHERE run_id = 'after-stop' AND type = 'run.started'", []));
}

#[test] // SA-04, S-05, O-01
fn ordinary_stop_commits_the_child_result_with_its_terminal_and_lease_release() {
    use crate::store::{DeliveryKind, LeaseStatus, delivery_id_for};

    let mut f = Fixture::new();
    let (child, parent_lease, _) = f.dispatch();
    let create = f.due().pop().unwrap();
    f.apply(&create);
    let (child_lease, _) = f.start(&child, "stopped-child");
    let session = f.session.clone();
    let stop = StopAgent {
        product: PRODUCT,
        session_id: &session,
        agent_id: &child,
        holder: "ordinary-stop",
    };
    f.db.connection().unwrap().execute_batch(
        "CREATE TEMP TRIGGER reject_stop_result BEFORE INSERT ON delivery_outbox
         WHEN NEW.kind = 'return_result'
         BEGIN SELECT RAISE(ABORT, 'fixture rejects stop result'); END;",
    ).unwrap();
    assert!(f.db.stop_agent(stop).is_err());
    assert!(f.due().is_empty());
    assert!(!f.condition("SELECT EXISTS (SELECT 1 FROM journal WHERE agent_id=?1 AND type='run.ended')", [&child]));
    assert!(matches!(f.db.lease_status(&session, &child, &child_lease).unwrap(), LeaseStatus::Held { .. }));
    f.db.connection().unwrap().execute_batch("DROP TRIGGER reject_stop_result").unwrap();

    let StopOutcome::Accepted { run_id, version, wake: false, result_delivery_queued: true, session_became_idle: false } = f.db.stop_agent(stop).unwrap() else {
        panic!("ordinary stop must return the committed child result declaration");
    };
    assert_eq!(run_id, "stopped-child");
    let result = delivery_id_for(&session, &child, version.journal_seq, DeliveryKind::ReturnResult);
    assert_eq!(f.due(), [result.clone()]);
    assert!(f.condition("SELECT count(*) = 1 AND min(content ->> '$.stop_reason.kind') = 'user_stopped'
                         FROM journal WHERE agent_id=?1 AND run_id=?2 AND type='run.ended'", params![child, run_id]));
    assert_eq!(f.db.lease_status(&session, &child, &child_lease).unwrap(), LeaseStatus::Lost);
    assert!(matches!(f.db.lease_status(&session, MAIN, &parent_lease).unwrap(), LeaseStatus::Held { .. }));
    assert_eq!(f.db.stop_agent(stop).unwrap(), StopOutcome::Idle);
    assert_eq!(f.due(), [result.clone()]);
    f.apply(&result);
    assert!(f.condition("SELECT count(*) = 1 AND min(origin ->> '$.agent_id') = ?2
                         FROM inbox WHERE request_id=?1 AND agent_id=?3 AND kind='subagent_result'", params![result, child, MAIN]));
}

// @scenario stop-idempotent@696060d540b814ce
#[tokio::test] // O-04, O-09, SA-04, A-07
async fn product_stop_and_parent_stop_are_ordered_and_revoke_the_original_lease() {
    use crate::store::{CrossAgentDeliveryStore, LeaseStore, PendingStop, QueueSubagentStop};
    use std::num::NonZeroU16;

    let mut f = Fixture::new();
    let (child, parent_lease, parent_version) = f.dispatch();
    let first = f.due().pop().unwrap();
    f.apply(&first);
    let provider =
        super::SqliteProvider::open(&f.dir.path().join("store.db"), NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
    let session = f.session.clone();
    let stop = QueueSubagentStop {
        product: PRODUCT,
        session_id: &session,
        child_agent_id: &child,
    };
    let idle_stop = provider.enqueue_subagent_stop(stop).await.unwrap().unwrap();
    let (child_lease, child_version) = f.start(&child, "child-run");
    assert!(matches!(
        f.apply(&idle_stop),
        DeliveryEffect::Applied {
            stopped_run: None,
            ..
        }
    ));
    let product_stop = provider.enqueue_subagent_stop(stop).await.unwrap().unwrap();
    assert_ne!(idle_stop, product_stop);
    assert_eq!(
        provider.enqueue_subagent_stop(stop).await.unwrap(),
        Some(product_stop.clone())
    );
    let hint = PendingStop {
        product_id: PRODUCT.product_id,
        session_id: &session,
        agent_id: &child,
        run_id: "child-run",
        delivery_id: &product_stop,
    };
    assert!(provider.has_pending_stop(hint).await.unwrap());
    for mismatch in [
        PendingStop { product_id: "foreign-product", ..hint },
        PendingStop { session_id: "foreign-session", ..hint },
        PendingStop { agent_id: MAIN, ..hint },
        PendingStop { run_id: "foreign-run", ..hint },
        PendingStop { delivery_id: "unknown-delivery", ..hint },
    ] {
        assert!(!provider.has_pending_stop(mismatch).await.unwrap());
    }
    // A-07: a queued stop is durable but is never a waitable source.
    assert!(!has_waitable_delivery(
        f.peer().connection().unwrap(),
        Target { session_id: &f.session, agent_id: &child },
        PRODUCT.product_id,
    )
    .unwrap());
    let parent_version = f.commit(
        MAIN,
        FIRST,
        &parent_lease,
        parent_version,
        &[
            tool_ended("dispatch-call"),
            row(
                RunRowKind::StepEnded,
                "dispatch-step-end",
                json!({"outcome":"completed"}),
            ),
        ],
    );
    let parent_version = f.commit(
        MAIN,
        FIRST,
        &parent_lease,
        parent_version,
        &model("stop", Some("stop-call"), ""),
    );
    let rows = [tool_dispatched("stop-call")];
    f.db.commit_run_with_delivery(
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &f.session,
            agent_id: MAIN,
            run_id: FIRST,
            lease: &parent_lease,
            expected: parent_version,
            rows: &rows,
        },
        ToolDelivery {
            dispatch_source_key: &rows[0].source_key,
            action: &ToolDeliveryAction::StopSubagent {
                child_agent_id: child.clone(),
            },
        },
    )
    .unwrap();
    let ids = f.due();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], product_stop);
    let parent_hint = PendingStop { delivery_id: &ids[1], ..hint };
    assert!(provider.has_pending_stop(parent_hint).await.unwrap());
    assert_eq!(f.apply(&ids[1]), DeliveryEffect::WaitingForPredecessor);
    assert!(provider.has_pending_stop(parent_hint).await.unwrap());
    assert!(
        matches!(f.apply(&product_stop), DeliveryEffect::Applied {
            stopped_run: Some(StoppedDelivery { run_id, product_id, session_became_idle: false, .. }), ..
        } if run_id == "child-run" && product_id == PRODUCT.product_id)
    );
    assert!(!provider.has_pending_stop(hint).await.unwrap());
    assert!(!provider.has_pending_stop(parent_hint).await.unwrap());
    assert!(matches!(
        f.apply(&ids[1]),
        DeliveryEffect::Applied {
            stopped_run: None,
            ..
        }
    ));
    assert_eq!(
        f.due().len(),
        1,
        "exactly one hand-back from the stopped run"
    );
    assert!(f.condition(
        "SELECT content ->> '$.stop_reason.kind' = 'user_stopped'
                          FROM journal WHERE agent_id = ?1 AND type = 'run.ended'",
        [&child]
    ));
    assert!(matches!(
        f.db.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &f.session,
            agent_id: &child,
            run_id: "child-run",
            lease: &child_lease,
            expected: child_version,
            rows: &model("late", None, "unused")
        }),
        Err(StoreError::LeaseDenied)
    ));
}

#[tokio::test]
async fn delivered_stop_reports_the_committed_transition_to_idle() {
    use crate::store::{CrossAgentDeliveryStore, QueueSubagentStop};
    use std::num::NonZeroU16;

    let mut f = Fixture::new();
    let (child, _, _) = f.dispatch();
    let create = f.due().pop().unwrap();
    f.apply(&create);
    f.start(&child, "last-active-run");
    let session = f.session.clone();
    assert!(matches!(
        f.db.stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &session,
            agent_id: MAIN,
            holder: "fixture-stop",
        }).unwrap(),
        StopOutcome::Accepted { session_became_idle: false, .. }
    ));

    let provider = super::SqliteProvider::open(&f.dir.path().join("store.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let delivery_id = provider.enqueue_subagent_stop(QueueSubagentStop {
        product: PRODUCT,
        session_id: &session,
        child_agent_id: &child,
    }).await.unwrap().unwrap();
    let claim = f.db.claim_delivery(&delivery_id).unwrap().unwrap();
    let DeliveryEffect::Applied { stopped_run: Some(stopped), .. } =
        f.db.apply_delivery(&claim, "pump-node").unwrap()
    else {
        panic!("stop delivery must report the committed Run");
    };
    assert_eq!(stopped.product_id, PRODUCT.product_id);
    assert_eq!(stopped.run_id, "last-active-run");
    assert!(stopped.session_became_idle);
    assert!(f.condition(
        "SELECT seq = ?3 FROM journal WHERE agent_id = ?1 AND run_id = ?2 AND type = 'run.ended'",
        params![child, stopped.run_id, i64::try_from(stopped.version.journal_seq).unwrap()],
    ));
    assert_eq!(f.db.apply_delivery(&claim, "pump-node").unwrap(), DeliveryEffect::NotClaimed);
}

// @scenario delivery-effect-deletion-atomic@b421ac1a237cf86f
// @proves V-26
#[tokio::test] // O-03, O-04
async fn residual_stop_delivery_requires_the_terminal_run_to_match() {
    use crate::store::delivery::AcceptedDelivery;
    use crate::store::{
        ChildConfigUpdate, ChildResume, CrossAgentDeliveryStore, QueueSubagentStop,
    };
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::num::NonZeroU16;

    let mut f = Fixture::new();
    let (child, _, _) = f.dispatch();
    let create = f.due().pop().unwrap();
    f.apply(&create);
    f.start(&child, "original-run");
    let provider =
        super::SqliteProvider::open(&f.dir.path().join("store.db"), NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
    let id = provider
        .enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT,
            session_id: &f.session,
            child_agent_id: &child,
        })
        .await
        .unwrap()
        .unwrap();
    f.db.connection().unwrap().execute(
        "CREATE TEMP TABLE original_stop AS SELECT * FROM delivery_outbox WHERE delivery_id = ?1",
        [&id],
    ).unwrap();
    let connection = f.db.connection_mut();
    connection.flush_prepared_statement_cache();
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. }
            if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
        AuthAction::Read {
            table_name: "journal",
            column_name: "product_id" | "session_id" | "agent_id" | "source_key" | "imported",
        } => Authorization::Allow,
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    assert!(
        matches!(f.apply(&id), DeliveryEffect::Applied {
            stopped_run: Some(StoppedDelivery { run_id, product_id, .. }), ..
        } if run_id == "original-run" && product_id == PRODUCT.product_id)
    );

    let followup = AcceptedDelivery::Resume(ChildResume {
        child_agent_id: child.clone(),
        title: "Next task".into(),
        body: "Keep running".into(),
        update: ChildConfigUpdate {
            changed: Map::new(),
            removed: vec![],
            workspace_fallback: None,
        },
        permission: ChildPermission::Inherit,
    })
    .message("synthetic-followup", MAIN, None)
    .unwrap();
    f.db.write(|tx| {
        internal_inbox::put(
            tx,
            Target {
                session_id: &f.session,
                agent_id: &child,
            },
            Some(PRODUCT.product_id),
            &followup,
        )
    })
    .unwrap();
    let (lease, _) = f.start(&child, "successor-run");

    // Simulate a residual row using the same source key and initiator as the
    // durable stop, but claiming a different Run than that terminal fact.
    f.db.connection().unwrap().execute(
        "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind,
                                      content, source_principal, recorded_at, next_attempt_at, product_id)
         SELECT delivery_id, session_id, source_agent, target_agent, kind,
                json_set(content, '$.data.run_id', 'successor-run'), source_principal,
                recorded_at, unixepoch('subsec'), product_id FROM original_stop",
        [],
    ).unwrap();
    let claim = f.db.claim_delivery(&id).unwrap().unwrap();
    let result = f.db.apply_delivery(&claim, "pump-node");
    assert!(
        matches!(result, Err(StoreError::RequestConflict)),
        "{result:?}"
    );
    assert!(f.condition(
        "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE delivery_id = ?1)",
        [&id]
    ));

    f.db.connection().unwrap().execute(
        "UPDATE delivery_outbox SET content = (SELECT content FROM original_stop) WHERE delivery_id = ?1",
        [&id],
    ).unwrap();
    assert!(matches!(
        f.db.apply_delivery(&claim, "pump-node").unwrap(),
        DeliveryEffect::Applied {
            stopped_run: None,
            ..
        }
    ));
    assert!(!f.condition(
        "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE delivery_id = ?1)",
        [&id]
    ));
    assert!(f.condition(
        "SELECT status = 'running' AND run_id = 'successor-run'
         FROM view_agent JOIN lease USING (session_id, agent_id)
         WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3",
        params![f.session, child, lease.0],
    ));
    f.db.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
    assert!(f.condition(
        "SELECT count(*) = 1 AND min(run_id) = 'original-run'
         FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'run.ended'",
        params![f.session, child],
    ));
    assert_eq!(
        f.due().len(),
        1,
        "only the original stop produced a hand-back"
    );
}

#[test] // AR-15, IB-03, IB-04
fn lowering_effective_wake_preserves_the_original_delivery_identity() {
    let mut f = Fixture::new();
    let session = f.session.clone();
    let target = Target {
        session_id: &session,
        agent_id: MAIN,
    };
    let message = crate::store::InternalInboxMessage::background_process(BackgroundProcessNotice {
        process_id: "fixture",
        device_id: "device",
        call_id: "full/start/call",
        outcome: BackgroundProcessOutcome::Completed,
        title: "Fixture",
        body: "Completed",
        wake: true,
        timing: BackgroundProcessTiming::default(),
        runtime_ended: None,
    })
    .unwrap();
    let receipt =
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message))
            .unwrap();
    let MessageAdmission::Delivered(first) = receipt.admission else {
        panic!("missing first receipt")
    };
    f.db.connection()
        .unwrap()
        .execute(
            "UPDATE inbox SET requested_wake = wake, wake = 0 WHERE source_key = ?1",
            [message.source_key()],
        )
        .unwrap();
    assert!(f.db.wake_target(&session, MAIN).unwrap().is_none());
    assert_eq!(
        f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message))
            .unwrap()
            .admission,
        MessageAdmission::AlreadyDelivered(first)
    );
    f.send_main("resume");
    f.start(MAIN, FIRST);
    f.db.connection().unwrap()
        .execute_batch("ALTER TABLE journal RENAME TO unavailable_journal").unwrap();
    let replay = f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message));
    f.db.connection().unwrap()
        .execute_batch("ALTER TABLE unavailable_journal RENAME TO journal").unwrap();
    assert_eq!(
        replay.unwrap().admission,
        MessageAdmission::AlreadyConsumed {
            received_at: first.received_at
        }
    );
    assert!(f.condition(
        "SELECT content ->> '$.wake' FROM journal WHERE source_key = ?1",
        [message.source_key()]
    ));
}

#[tokio::test] // A-06/07, BP-08, W-06, SV-07
async fn protected_mailbox_preflight_prefers_ready_and_uses_the_declared_origin() {
    use crate::store::observe::{ObserveAuthorization, ObserveStore, ObserveTarget};
    use crate::store::{BlockRun, BlockingStore, InboxWaitStatus, InternalInboxMessage};
    use std::num::NonZeroU16;

    let mut f = Fixture::new();
    f.send_main(FIRST);
    let (lease, version) = f.start(MAIN, FIRST);
    f.commit(
        MAIN,
        FIRST,
        &lease,
        version,
        &model("wait", Some("wait-call"), ""),
    );
    let provider =
        super::SqliteProvider::open(&f.dir.path().join("store.db"), NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
    let state = BlockRun {
        session_id: &f.session,
        agent_id: MAIN,
        run_id: FIRST,
        lease: &lease,
    };
    let target = Target {
        session_id: &f.session,
        agent_id: MAIN,
    };
    assert_eq!(
        provider.inbox_wait_status(state).await.unwrap(),
        InboxWaitStatus::NoSource
    );

    let quiet = BackgroundProcessNotice {
        process_id: "old-process",
        device_id: "device",
        call_id: "original/start/call",
        outcome: BackgroundProcessOutcome::Lost,
        title: "Runtime ended",
        body: "Fixture",
        wake: false,
        timing: BackgroundProcessTiming::default(),
        runtime_ended: Some(RuntimeEndedNotice {
            stable_device_id: "device-stable",
            runtime_instance_id: "runtime-old",
        }),
    };
    let message = InternalInboxMessage::background_process(quiet).unwrap();
    f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &message))
        .unwrap();
    assert_eq!(
        provider.inbox_wait_status(state).await.unwrap(),
        InboxWaitStatus::NoSource
    );
    f.db.connection().unwrap().execute(
        "INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id, note, registered_at)
         VALUES (?3, ?1, ?2, 'active-process', 'active/start/call', 'device', 'Fixture', unixepoch('subsec'))",
        params![f.session, MAIN, PRODUCT.product_id],
    ).unwrap();
    assert_eq!(
        provider.inbox_wait_status(state).await.unwrap(),
        InboxWaitStatus::Waitable
    );

    // A-06: the wake flag decides, not the kind. The producer declares an
    // ordinary completion waking (BP-03: everything but runtime_ended is), so the
    // same notice without the flag must leave the wait exactly where it was.
    let quiet_progress = InternalInboxMessage::background_process(BackgroundProcessNotice {
        process_id: "ordinary-process",
        outcome: BackgroundProcessOutcome::Completed,
        runtime_ended: None,
        ..quiet
    })
    .unwrap();
    f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &quiet_progress))
        .unwrap();
    assert_eq!(
        provider.inbox_wait_status(state).await.unwrap(),
        InboxWaitStatus::Waitable,
        "a row without the wake flag releases nothing, whatever its kind"
    );
    // A distinct process: the inbox keys a notice by its process identity.
    let progress = InternalInboxMessage::background_process(BackgroundProcessNotice {
        process_id: "waking-process",
        outcome: BackgroundProcessOutcome::Completed,
        runtime_ended: None,
        wake: true,
        ..quiet
    })
    .unwrap();
    f.db.write(|tx| internal_inbox::put(tx, target, Some(PRODUCT.product_id), &progress))
        .unwrap();
    assert_eq!(
        provider.inbox_wait_status(state).await.unwrap(),
        InboxWaitStatus::Ready
    );
    let docs = provider
        .timeline_changes(
            ObserveAuthorization::Request(PRODUCT),
            ObserveTarget {
                session_id: &f.session,
                agent_id: MAIN,
            },
            None,
        )
        .await
        .unwrap()
        .into_docs_json();
    let inbox = docs["inbox"]["items"].as_array().unwrap();
    assert_eq!(
        inbox.len(),
        3,
        "the source check consumes no row: not the quiet ones it skipped, not the waking one it took"
    );
    assert_eq!(inbox[0]["origin"]["runtime_instance_id"], "runtime-old");
    assert_eq!(inbox[1]["origin"]["call_id"], "original/start/call");
    // The public inbox item does not publish the flag; the flags are read
    // from the store itself, where the producer declared them.
    let wake: Vec<i64> = f.db.connection().unwrap()
        .prepare("SELECT wake FROM inbox WHERE session_id = ?1 AND agent_id = ?2 ORDER BY arrival")
        .unwrap()
        .query_map(params![f.session, MAIN], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(wake, [0, 0, 1], "each row keeps the flag its producer declared");
}

// @scenario workspace-device-removal-fallback@914b67cf862bb3ff
#[test] // SA-05, DV-08
fn followup_resolves_only_a_removed_device_with_frozen_fallback() {
    let declaration = fields(
        json!({"__delta__": true, "removed": [], "changed":{"devices":{"list":[{"id":"usable"}]}},
        "workspace_fallback": {"workspaces": {"active":"frozen", "list":[{"id":"frozen","device":"usable","path":"/frozen"}]},
        "state":{"current_workspace_id":"frozen","list":[{"id":"frozen","cwd":"/frozen/cwd"}]}}}),
    );
    let state = fields(
        json!({"model":{"name":"fixed"}, "workspaces":{"active":"old","list":[
        {"id":"old","device":"removed","path":"/old"}, {"id":"kept","device":"usable","path":"/kept"}]}}),
    );
    let applied = apply_child_configuration(Some(&state), declaration.clone()).unwrap();
    assert_eq!(applied.full["model"], state["model"]);
    assert_eq!(applied.full["workspaces"]["active"], "frozen");
    assert_eq!(applied.full["workspaces"]["list"], json!([
        {"id":"kept","device":"usable","path":"/kept"},
        {"id":"frozen","device":"usable","path":"/frozen"},
    ]));
    assert_eq!(
        applied.fact["workspace_state"]["list"][0]["cwd"],
        "/frozen/cwd"
    );
    let mut moved = state.clone();
    moved["workspaces"]["active"] = json!("kept");
    let preserved = apply_child_configuration(Some(&moved), declaration.clone()).unwrap();
    assert_eq!(preserved.full["workspaces"]["active"], "kept");
    assert!(preserved.tool_state.is_none());

    let mut conflicted = state.clone();
    conflicted["workspaces"]["list"].as_array_mut().unwrap().push(json!({
        "id":"frozen","device":"usable","path":"/child-own-directory",
    }));
    let refused = apply_child_configuration(Some(&conflicted), declaration.clone()).unwrap();
    assert_eq!(refused.full["workspaces"]["active"], "");
    assert_eq!(refused.fact["workspace_fallback_result"]["applied"], false);
    assert_eq!(refused.full["workspaces"]["list"][1]["path"], "/child-own-directory");
    assert!(refused.fact.get("workspace_state").is_none());

    let mut empty = declaration;
    empty["changed"]["devices"]["list"] = json!([]);
    let unavailable = apply_child_configuration(Some(&state), empty).unwrap();
    assert_eq!(unavailable.full["workspaces"], json!({"active":"","list":[]}));
    assert_eq!(unavailable.fact["workspace_fallback_result"]["applied"], false);
    assert_eq!(unavailable.full["model"], state["model"]);
}
