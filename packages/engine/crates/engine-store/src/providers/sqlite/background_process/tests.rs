// @proves BP-01 BP-02 BP-03 BP-05 BP-07 BP-08 BP-11 V-20
// @scenario device-restart-state@87310e5022752a19
// @scenario process-disconnect-budget@7949ef896850a9d0
// @scenario process-waiter-inmemory@c712f98a3e537724
use std::num::NonZeroU16;

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground, LeaseStore, MessageAdmission, NewSession,
    PreparedUserMessage, ReplayReceipt, RunCommit,
    RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, ScheduledAdmissionStore, SessionAdmission,
    background_process::{
        BackgroundProcessDeclaration, BackgroundProcessObservation, BackgroundProcessTerminal,
        BackgroundProcessTiming,
    },
    observe::ObserveAuthorization,
    process_reads::{ProcessDirectoryRead, ProcessDirectoryResult, ProcessReadStore, ProcessState},
};

use super::*;

struct Fixture {
    sql: SqliteStore,
    store: SqliteProvider,
    peer: SqliteProvider,
    _dir: TempDir,
}

impl Fixture {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.db");
        let sql = SqliteStore::open(&path).unwrap();
        sql.connection().unwrap().execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('prod', 'fixture', 'fixture', 'fixture'), ('other', 'fixture', 'fixture', 'fixture');
             INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                 creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('session', 'main', 'prod', NULL, 'created', 'idle', 0, 4, 4, 1),
                    ('session', 'child', 'prod', 'main', 'created', 'idle', 0, 4, 4, 1),
                    ('unrelated', 'main', 'other', NULL, 'created', 'idle', 0, 4, 4, 1);",
        ).unwrap();
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        Self {
            sql,
            store,
            peer,
            _dir: directory,
        }
    }

    fn connection(&self) -> &Connection {
        self.sql.connection().unwrap()
    }

    fn revisions(&self, agent: &str) -> (i64, i64, i64) {
        self.connection()
            .query_row(
                "SELECT rev, processes_rev, inbox_rev FROM view_agent
             WHERE session_id = 'session' AND agent_id = ?1",
                [agent],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    fn count(&self, table: &str) -> i64 {
        self.connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    fn put_start(&mut self, process: &BackgroundProcessStart) {
        self.sql
            .write(|tx| seed_start(tx, process))
            .unwrap();
    }
    fn directory_contents(&self, product: &str, session: &str) -> Vec<(String, bool, Option<String>, i64)> {
        self.connection().prepare(
            "SELECT call_id, registered, outcome, rev FROM view_process_directory
             WHERE product_id = ?1 AND session_id = ?2 ORDER BY start_seq",
        ).unwrap().query_map([product, session], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        }).unwrap().collect::<rusqlite::Result<_>>().unwrap()
    }
}

fn seed_start(tx: &Transaction<'_>, process: &BackgroundProcessStart) -> Result<(), StoreError> {
    let key = &process.identity.key;
    let rev = advance_process_directory(tx, &key.product_id, &key.session_id)?;
    register_background_process(tx, process, rev, 1.0, rev)

}

fn declaration(process_id: &str, call: &str, runtime: &str) -> Value {
    json!({
        "process_id": process_id, "execution_call_id": call, "workspace": "original-workspace",
        "device_id": "device-selected-at-start", "stable_device_id": "stable-device",
        "runtime_instance_id": runtime, "note": "original note",
        "command": "cargo test --workspace", "cwd": "/fixture/work",
        "reason": "inbox", "log_path": "/fixture/log", "started_at": 4.0,
    })
}

fn start(agent: &str, process: &str, call: &str, runtime: &str) -> BackgroundProcessStart {
    BackgroundProcessDeclaration::decode(&declaration(process, call, runtime), "completed")
        .unwrap()
        .registration("prod", "session", agent)
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

fn observation(identity: &BackgroundProcessIdentity) -> BackgroundProcessObservation {
    BackgroundProcessObservation {
        process_id: identity.key.process_id.clone(),
        stable_device_id: identity.stable_device_id.clone().unwrap(),
        runtime_instance_id: identity.runtime_instance_id.clone().unwrap(),
    }
}

fn completed(identity: &BackgroundProcessIdentity) -> BackgroundProcessSettlement {
    BackgroundProcessSettlement {
        expected: identity.clone(),
        terminal: BackgroundProcessTerminal::Exited {
            observation: observation(identity),
            exit_code: Some(0),
            terminated: false,
            timing: BackgroundProcessTiming {
                started_at: Some(4.0),
                finished_at: Some(3.0),
                duration_ms: Some(8.5),
            },
        },
        body: "Exit code 0".into(),
    }
}

fn product(id: &str) -> ProductSource<'_> {
    ProductSource {
        product_id: id,
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: 4_000_000_000.0,
    }
}

/// The complete next-generation declaration every product input in this file
/// carries: the policy names the one catalogue entry. The background process
/// declaration is the Run's own business and does not ride on the input.
fn config_declaration() -> serde_json::Map<String, Value> {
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
    .as_object()
    .unwrap()
    .clone()
}

/// One product input through the current entry (`POST /sessions/inputs/submit`).
async fn submit(store: &SqliteProvider, product: ProductSource<'_>, session: &str, request_id: &str, body: &str) {
    let (agent_id, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product,
            session_id: session,
            // The public entry addresses the session: the main agent is
            // located inside the write transaction.
            agent_id: "",
            request_id,
            body,
            title: None,
            config: &config_declaration(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(agent_id, "main", "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
}

fn guard() -> RunWriteGuard {
    RunWriteGuard::unrestricted()
}

fn forbid_journal_reads(connection: &mut Connection, appends: bool) {
    connection.flush_prepared_statement_cache();
    connection.authorizer(Some(move |context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. }
            if appends && context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
        // SQLite also authorizes the partial unique index during an insert.
        AuthAction::Read {
            table_name: "journal",
            column_name: "product_id" | "session_id" | "agent_id" | "source_key" | "imported",
        } if appends => Authorization::Allow,
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    assert!(connection.prepare("SELECT seq FROM journal").is_err());
}

#[tokio::test]
async fn process_config_uses_the_current_verified_child_configuration() {
    let mut fixture = Fixture::open().await;
    let process = start("child", "p", "session/child/run/original", "runtime-original");
    fixture.put_start(&process);
    let identity = &process.identity;
    let lookup = || fixture.peer.background_process_config(identity);
    assert!(lookup().await.unwrap().is_none());

    let config = json!({
        "devices": {"fixture": {"token": {"sealed": "synthetic"}}},
        "workspaces": {"original-workspace": {"device": "fixture"}},
        "model": {"secret": "must not cross the read port"},
    });
    let source = json!({"product_id":"prod", "product_auth_version":"1", "product_key_version":"1"});
    fixture.connection().execute(
        "UPDATE view_agent SET config_seq = 7, config = ?1, source_principal = ?2
         WHERE session_id = 'session' AND agent_id = 'child'",
        params![config.to_string(), source.to_string()],
    ).unwrap();
    let bound = lookup().await.unwrap().unwrap();
    assert_eq!(bound.config_seq.get(), 7);
    assert_eq!(bound.provenance.product_id, "prod");
    assert_eq!(bound.value.len(), 2);
    assert_eq!(bound.value["devices"], config["devices"]);
    assert_eq!(bound.value["workspaces"], config["workspaces"]);

    fixture.connection().execute_batch(
        "UPDATE view_agent SET config_seq = 0 WHERE session_id = 'session' AND agent_id = 'child';",
    ).unwrap();
    assert!(lookup().await.unwrap().is_none());
    fixture.connection().execute_batch(
        "UPDATE view_agent SET config_seq = 8, source_principal = '{}' WHERE session_id = 'session' AND agent_id = 'child';",
    ).unwrap();
    assert!(lookup().await.unwrap().is_none());
    fixture.connection().execute(
        "UPDATE view_agent SET source_principal = ?1 WHERE session_id = 'session' AND agent_id = 'child'",
        [source.to_string()],
    ).unwrap();
    assert_eq!(lookup().await.unwrap().unwrap().config_seq.get(), 8);

    let mut superseded = identity.clone();
    superseded.call_id.push_str("/different");
    assert!(fixture.peer.background_process_config(&superseded).await.unwrap().is_none());
    fixture.connection().execute_batch(
        "UPDATE products SET product_key_version = 2 WHERE id = 'prod';",
    ).unwrap();
    assert!(lookup().await.unwrap().is_none());
}

#[tokio::test]
async fn registration_and_process_revision_commit_with_the_start_fact() {
    process_directory_survives_archive(false).await;
}

// @proves V-26
#[tokio::test]
async fn archive_rebuilds_process_outcome_before_and_after_inbox_intake() {
    process_directory_survives_archive(true).await;
}

async fn process_directory_survives_archive(settle: bool) {
    let fixture = Fixture::open().await;
    let worker = &fixture.store;
    let SessionAdmission::Created(session) = worker
        .create_session_current(
            NewSession {
                product: product("prod"),
                request_id: "background-real-start",
                main_agent_id: "main",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fixture must create a new session");
    };
    submit(worker, product("prod"), &session, "start-command", "Do the work").await;
    let lease = worker
        .acquire_lease(&session, "main", "owner")
        .await
        .unwrap()
        .unwrap()
        .token;
    let snapshot = worker
        .open_run(&session, "main", "run", &lease)
        .await
        .unwrap()
        .unwrap()
        .snapshot;
    let prelude = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "start", "name": "fixture", "arguments": {}},
                    {"id": "plain", "name": "fixture", "arguments": {}}
                ]}
            }),
        ),
        row(
            RunRowKind::ToolDispatched,
            "dispatch-start",
            json!({
                "call_id": "start", "arguments": {}, "allow_basis": {"kind": "fixture"},
            }),
        ),
        row(
            RunRowKind::ToolDispatched,
            "dispatch-plain",
            json!({
                "call_id": "plain", "arguments": {}, "allow_basis": {"kind": "fixture"},
            }),
        ),
    ];
    let request = RunCommit {
        product_id: "prod",
        session_id: &session,
        agent_id: "main",
        run_id: "run",
        lease: &lease,
        expected: snapshot.version,
        rows: &prelude,
    };
    let RunCommitOutcome::Committed {
        version: before, ..
    } = worker.commit_run(request).await.unwrap()
    else {
        panic!("setup must commit");
    };

    let call = "original/full/call/identity";
    let start = declaration("p-1", call, "runtime");
    let start_message = json!({"role": "tool", "tool_call_id": "start", "content": "Queued"});
    let plain_message =
        json!({"role": "tool", "tool_call_id": "plain", "content": "background_process"});
    let results = [
        row(
            RunRowKind::ToolEnded,
            "plain-ended",
            json!({
                "call_id": "plain", "outcome": "completed", "message": plain_message,
            }),
        ),
        row(
            RunRowKind::ToolEnded,
            "start-ended",
            json!({
                "call_id": "start", "outcome": "completed", "message": start_message,
                "background_process": start,
            }),
        ),
    ];
    let finish = RunCommit {
        expected: before,
        rows: &results,
        ..request
    };
    let db = fixture.connection();
    {
        use super::super::{commit::read_open_pointers, run::read_agent_state};
        use crate::store::commit::{PreparedRunCommit, projection::plan_commit};

        let tx = db.unchecked_transaction().unwrap();
        let target = Target {
            session_id: &session,
            agent_id: "main",
        };
        let state = read_agent_state(&tx, target, finish.product_id).unwrap();
        let open = read_open_pointers(&state).unwrap();
        let prepared = PreparedRunCommit::try_from(finish).unwrap();
        assert!(matches!(
            plan_commit(
                before,
                state.step,
                open,
                state.last_step_end_seq,
                &prepared.rows
            ),
            Err(StoreError::RequestConflict)
        ));
        tx.commit().unwrap();
    }
    let mut invalid = results.clone();
    invalid[1].content["background_process"]["stable_device_id"] = Value::Null;
    assert!(matches!(
        worker
            .commit_run(RunCommit {
                rows: &invalid,
                ..finish
            })
            .await,
        Err(StoreError::RequestConflict)
    ));

    // Lose the original lease after the registration INSERT. The existing
    // commit fence must roll back the Journal, registry and all projections.
    db.execute_batch(
        "CREATE TRIGGER fixture_expire_original_lease AFTER INSERT ON background_process
         BEGIN UPDATE lease SET expires_at = unixepoch('subsec')
            WHERE session_id = NEW.session_id AND agent_id = NEW.agent_id; END;",
    )
    .unwrap();
    assert!(matches!(
        worker.commit_run(finish).await,
        Err(StoreError::LeaseDenied)
    ));
    assert_eq!(fixture.peer.confirm_run_commit(finish).await.unwrap(), None);
    assert_eq!(fixture.count("background_process"), 0);
    assert!(fixture.directory_contents("prod", &session).is_empty());
    assert_eq!(fixture.count("journal WHERE type = 'tool.ended'"), 0);
    db.execute_batch("DROP TRIGGER fixture_expire_original_lease")
        .unwrap();

    for (queue, appends) in [
        (&worker.admissions, true),
        (&worker.leases, false),
        (&fixture.peer.observations, false),
    ] {
        forbid_journal_reads(queue.store.lock().await.connection_mut(), appends);
    }
    let RunCommitOutcome::Committed {
        previous,
        version,
        delta,
        ..
    } = worker.commit_run(finish).await.unwrap()
    else {
        panic!("start must commit once");
    };
    forbid_journal_reads(worker.admissions.store.lock().await.connection_mut(), false);
    assert_eq!(previous, before);
    assert_eq!(version.revision, before.revision + 1);
    let mut plain_message = plain_message;
    let mut start_message = start_message;
    plain_message["timestamp"] = json!(delta.occurred_at);
    start_message["timestamp"] = json!(delta.occurred_at);
    assert_eq!(
        delta.completed_tools,
        [plain_message.clone(), start_message.clone()]
    );
    let key = BackgroundProcessKey {
        product_id: "prod".into(),
        session_id: session.clone(),
        agent_id: "main".into(),
        process_id: "p-1".into(),
    };
    let active = fixture
        .peer
        .background_process(&key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active.identity.call_id, call);
    assert_eq!(active.identity.device_id, "device-selected-at-start");
    assert_eq!(
        active.identity.stable_device_id.as_deref(),
        Some("stable-device")
    );
    assert_eq!(
        active.identity.runtime_instance_id.as_deref(),
        Some("runtime")
    );
    assert_eq!(active.workspace_id.as_deref(), Some("original-workspace"));
    assert_eq!(active.note, "original note");
    assert_eq!(active.command, "cargo test --workspace");
    assert_eq!(active.cwd, "/fixture/work");
    assert_eq!(fixture.count("background_process"), 1);
    assert_eq!(fixture.directory_contents("prod", &session), [(call.into(), true, None, 1)]);
    let auth = ObserveAuthorization::Request(product("prod"));
    let ProcessDirectoryResult::Open { position, registered, history } = fixture.peer.process_directory(
        auth, &session, ProcessDirectoryRead::Open,
    ).await.unwrap() else { panic!("expected the registered process directory"); };
    assert!(history.entries.is_empty());
    let [entry] = registered.entries.as_slice() else { panic!("expected one registered process"); };
    assert_eq!(entry.record.call_id, call);
    assert_eq!(entry.record.entry.command, "cargo test --workspace");
    assert_eq!(entry.record.entry.cwd, "/fixture/work");
    let location: (Option<String>, Option<f64>, bool) = db.query_row(
        "SELECT d.log_path, d.started_at, d.registered_at = j.occurred_at
         FROM view_process_directory AS d JOIN journal AS j
           ON j.product_id = d.product_id AND j.session_id = d.session_id
           AND j.agent_id = d.agent_id AND j.seq = d.start_seq
         WHERE d.session_id = ?1 AND j.type = 'tool.ended'",
        [&session], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(location, (Some("/fixture/log".into()), Some(4.0), true));
    let (rev, processes_rev, valid_time): (i64, i64, bool) = db.query_row(
        "SELECT a.rev, a.processes_rev, b.registered_at > 0 AND b.registered_at <= unixepoch('subsec')
         FROM view_agent AS a JOIN background_process AS b USING (session_id, agent_id) WHERE a.session_id = ?1",
        [&session],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    let committed = i64::try_from(version.revision).unwrap();
    assert_eq!(
        (rev, processes_rev, valid_time),
        (committed, committed, true)
    );
    let resumed = fixture
        .peer
        .open_run(&session, "main", "unused", &lease)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resumed.snapshot.open_step.unwrap().completed_tools,
        [plain_message, start_message]
    );

    let (outcome, committed_revision) = if settle {
        let BackgroundSettlementOutcome::Settled { projection, .. } =
            worker.settle_background_process(completed(&active.identity), guard()).await.unwrap()
        else { panic!("the active process must settle"); };
        (Some("completed".to_owned()), projection.committed)
    } else {
        let abandoned = worker
            .abandon_background_processes(AbandonBackgroundProcesses {
                product: product("prod"),
                session_id: &session,
                processes: &[("main", "p-1")],
            })
            .await
            .unwrap();
        assert_eq!(abandoned.removed, [active.identity]);
        (None, abandoned.projections[0].versions.committed)
    };
    assert!(
        worker
            .release_lease(&session, "main", &lease)
            .await
            .unwrap()
    );
    assert_eq!(
        fixture.peer
            .confirm_run_commit(finish)
            .await
            .unwrap()
            .map(|receipt| receipt.version),
        Some(version)
    );
    assert!(matches!(
        worker.commit_run(finish).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt { version: replayed, .. }
        } if replayed == version
    ));
    invalid[1].content["background_process"] = declaration("p-1", call, "different-runtime");
    let changed = RunCommit {
        rows: &invalid,
        ..finish
    };
    assert!(matches!(
        fixture.peer.confirm_run_commit(changed).await,
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        worker.commit_run(changed).await,
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(fixture.count("background_process"), 0);
    assert_eq!(fixture.directory_contents("prod", &session), [(call.into(), false, outcome.clone(), 2)]);
    assert_eq!(fixture.count("journal WHERE type = 'tool.ended'"), 2);
    let revision: i64 = db
        .query_row(
            "SELECT rev FROM view_agent WHERE session_id = ?1 AND agent_id = 'main'",
            [&session],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(revision, committed_revision);

    let ProcessDirectoryResult::Changes { entries, .. } = fixture.peer.process_directory(
        auth, &session, ProcessDirectoryRead::Changes { generation: position.generation, after: position.revision },
    ).await.unwrap() else { panic!("expected the process directory to advance"); };
    let [entry] = entries.as_slice() else { panic!("expected one closed process"); };
    assert_eq!(entry.record.call_id, call);
    assert_eq!(entry.record.entry.command, "cargo test --workspace");
    assert_eq!(entry.record.entry.cwd, "/fixture/work");
    assert!(!entry.record.registered);
    let expected_state = if settle { ProcessState::Completed } else { ProcessState::Unknown };
    assert_eq!(entry.record.state, expected_state);

    for queue in [&worker.admissions, &worker.leases, &fixture.peer.observations] {
        queue.store.lock().await.connection_mut()
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
    }

    let target = ArchiveTarget { product: product("prod"), session_id: &session };
    let archive = ArchiveSession {
        target, close_active: true, retention_seconds: 120.0, holder: "archive",
    };
    worker.archive_current(archive, "archive-process").await.unwrap();
    assert!(fixture.directory_contents("prod", &session).is_empty());
    fixture.peer.restore_current(target, "restore-process").await.unwrap();
    let restored = || db.query_row(
        "SELECT call_id, registered, outcome, log_path, started_at, finished_at, duration_ms
         FROM view_process_directory
         WHERE product_id = 'prod' AND session_id = ?1 AND process_id = 'p-1'",
        [&session], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?, row.get::<_, Option<f64>>(4)?,
            row.get::<_, Option<f64>>(5)?, row.get::<_, Option<f64>>(6)?,
        )),
    ).unwrap();
    let expected = (
        call.into(), false, outcome, Some("/fixture/log".into()), Some(4.0),
        settle.then_some(3.0), settle.then_some(8.5),
    );
    assert_eq!(restored(), expected);
    assert!(fixture.peer.background_process(&key).await.unwrap().is_none());
    forbid_journal_reads(fixture.peer.observations.store.lock().await.connection_mut(), false);
    let ProcessDirectoryResult::Open { registered, history, .. } = fixture.peer.process_directory(
        ObserveAuthorization::Request(target.product), &session, ProcessDirectoryRead::Open,
    ).await.unwrap() else { panic!("expected directory snapshot"); };
    assert!(registered.entries.is_empty());
    let [entry] = history.entries.as_slice() else { panic!("one restored process"); };
    let record = &entry.record;
    assert_eq!(record.call_id, call);
    assert_eq!(record.entry.command, "cargo test --workspace");
    assert_eq!(record.entry.cwd, "/fixture/work");
    assert!(matches!(
        (settle, record.state),
        (true, ProcessState::Completed) | (false, ProcessState::Unknown)
    ));
    let source = fixture.peer.process_log_source(
        ObserveAuthorization::Request(target.product), &key, Some(call),
    ).await.unwrap().unwrap();
    assert_eq!(source.identity.call_id, call);
    assert_eq!(source.log_path.as_deref(), Some("/fixture/log"));
    if settle {
        assert_eq!(fixture.count("inbox WHERE kind = 'background_process'"), 1);
        submit(worker, target.product, &session, "wake-after-restore", "Continue").await;
        let lease = worker.acquire_lease(&session, "main", "after-restore").await.unwrap().unwrap().token;
        worker.open_run(&session, "main", "after-restore", &lease).await.unwrap().unwrap();
        assert_eq!(fixture.count("inbox WHERE kind = 'background_process'"), 0);
        assert_eq!(restored(), expected);
        worker.archive_current(archive, "archive-consumed-process").await.unwrap();
        fixture.peer.restore_current(target, "restore-consumed-process").await.unwrap();
        assert_eq!(restored(), expected);
    }
}

#[tokio::test]
async fn named_abandonment_keeps_a_registration_owned_by_another_product() {
    let mut fixture = Fixture::open().await;
    fixture.connection().execute(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                 creation_state, status, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('session', 'foreign-child', 'other', 'foreign-main', 'created', 'idle', 0, 4, 4, 1),
                ('session', 'foreign-main', 'other', NULL, 'created', 'idle', 0, 4, 4, 1)",
        [],
    ).unwrap();
    let mut foreign = start("foreign-child", "p", "original-call", "remote-runtime");
    foreign.identity.key.product_id = "other".into();
    fixture.put_start(&foreign);

    let receipt = fixture.store.abandon_background_processes(AbandonBackgroundProcesses {
        product: product("prod"),
        session_id: "session",
        processes: &[("foreign-child", "p")],
    }).await.unwrap();

    assert_eq!(receipt, BackgroundAbandonment::default());
    assert_eq!(fixture.revisions("foreign-child"), (4, 0, 1));
    assert_eq!(
        fixture.peer.background_process(&foreign.identity.key).await.unwrap().unwrap().identity,
        foreign.identity,
    );
}

#[tokio::test]
async fn same_local_process_key_is_independent_between_products() {
    let mut fixture = Fixture::open().await;
    fixture.connection().execute(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                status, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('session', 'main', 'other', 'created', 'idle', 0, 4, 4, 1)",
        [],
    ).unwrap();
    let first = start("main", "shared-process", "same-call", "same-runtime");
    let mut second = start("main", "shared-process", "same-call", "same-runtime");
    second.identity.key.product_id = "other".into();
    fixture.put_start(&first);
    fixture.put_start(&second);

    let page = fixture.store.background_process_page(1, None).await.unwrap();
    assert_eq!(page.processes[0].identity, second.identity);
    let next = fixture.peer.background_process_page(1, page.next_cursor.as_ref()).await.unwrap();
    assert_eq!(next.processes[0].identity, first.identity);

    let settled = fixture.store.settle_background_process(completed(&first.identity), guard()).await.unwrap();
    assert!(matches!(settled, BackgroundSettlementOutcome::Settled { product_id, .. } if product_id == "prod"));
    assert!(fixture.peer.background_process(&first.identity.key).await.unwrap().is_none());
    let retained = fixture.peer.background_process(&second.identity.key).await.unwrap().unwrap();
    assert_eq!(retained.identity, second.identity);
    assert_eq!(fixture.directory_contents("other", "session"), [("same-call".into(), true, None, 1)]);
    assert_eq!(fixture.directory_contents("prod", "session"), [("same-call".into(), false, Some("completed".into()), 2)]);
    let revisions = fixture.connection().prepare(
        "SELECT product_id, rev, processes_rev, inbox_rev FROM view_agent
         WHERE session_id = 'session' AND agent_id = 'main' ORDER BY product_id",
    ).unwrap().query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?))
    }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert_eq!(revisions, [("other".into(), 4, 0, 1), ("prod".into(), 5, 5, 5)]);
}

// @scenario process-late-and-repeat@68f6c2eb11d59216
#[tokio::test]
async fn stale_identity_is_ignored_and_concurrent_settlement_projects_exactly_once() {
    let mut fixture = Fixture::open().await;
    let old = start(
        "main",
        "same-process",
        "session/main/run/call/old",
        "old-runtime",
    );
    let fresh = start(
        "main",
        "same-process",
        "session/main/run/call/new",
        "new-runtime",
    );
    fixture.put_start(&old);
    fixture.put_start(&fresh);
    let identity = &fresh.identity;
    let mut wrong_device = completed(identity);
    wrong_device.expected.device_id = "other-config-device".into();
    let mut wrong_stable = completed(identity);
    wrong_stable.expected.stable_device_id = Some("other-stable".into());
    let mut wrong_receipt = observation(identity);
    wrong_receipt.runtime_instance_id = "old-runtime".into();
    let wrong_runtime = BackgroundProcessSettlement {
        expected: identity.clone(),
        terminal: BackgroundProcessTerminal::NotFound(wrong_receipt),
        body: String::new(),
    };
    for stale in [
        completed(&old.identity),
        wrong_device,
        wrong_stable,
        wrong_runtime,
    ] {
        assert_eq!(
            fixture
                .store
                .settle_background_process(stale, guard())
                .await
                .unwrap(),
            BackgroundSettlementOutcome::Ignored
        );
    }
    assert_eq!(fixture.count("inbox"), 0);
    assert_eq!(fixture.revisions("main"), (4, 0, 1));
    assert_eq!(fixture.directory_contents("prod", "session"), [
        (old.identity.call_id.clone(), false, None, 2),
        (fresh.identity.call_id.clone(), true, None, 2),
    ]);
    fixture.connection().execute_batch(
        "UPDATE view_agent SET status = 'running' WHERE session_id = 'session' AND agent_id = 'main'",
    ).unwrap();

    let (left, right) = tokio::join!(
        fixture
            .store
            .settle_background_process(completed(identity), guard()),
        fixture
            .peer
            .settle_background_process(completed(identity), guard()),
    );
    let (first, second) = (left.unwrap(), right.unwrap());
    let delivered = if first == BackgroundSettlementOutcome::Ignored {
        second
    } else {
        assert_eq!(second, BackgroundSettlementOutcome::Ignored);
        first
    };
    let BackgroundSettlementOutcome::Settled {
        admission: MessageAdmission::Delivered(_),
        projection,
        wake: Some(wake),
        ..
    } = delivered
    else {
        panic!("one committed delivery must return the current wake candidate");
    };
    assert_eq!(
        projection,
        ReceiptVersions {
            previous: 4,
            committed: 5
        }
    );
    assert_eq!(
        (
            wake.session_id.as_str(),
            wake.agent_id.as_str(),
            wake.product_id.as_str()
        ),
        ("session", "main", "prod")
    );
    assert_eq!(fixture.count("background_process"), 0);
    assert_eq!(fixture.directory_contents("prod", "session"), [
        (old.identity.call_id.clone(), false, None, 2),
        (fresh.identity.call_id.clone(), false, Some("completed".into()), 3),
    ]);
    let received_at: f64 = fixture.connection().query_row(
        "SELECT received_at FROM inbox WHERE kind = 'background_process'", [], |row| row.get(0),
    ).unwrap();
    assert!(received_at.is_finite() && received_at > 0.0);
    assert_eq!(fixture.revisions("main"), (5, 5, 5));
    let (source, request, title, origin, wake): (String, String, String, String, bool) = fixture.connection().query_row(
        "SELECT source_key, request_id, title, origin, wake FROM inbox WHERE kind = 'background_process'", [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    ).unwrap();
    assert_eq!(
        source,
        format!(
            "process:{}",
            json!([identity.call_id, "same-process", "completed"])
        )
    );
    assert_eq!(source, request);
    assert_eq!(title, "original note");
    assert!(wake);
    assert_eq!(
        serde_json::from_str::<Value>(&origin).unwrap(),
        json!({
            "process_id": "same-process", "device_id": "device-selected-at-start", "call_id": identity.call_id,
            "outcome": "completed", "started_at": 4.0, "finished_at": 3.0, "duration_ms": 8.5,
        })
    );
}

#[tokio::test]
async fn explicit_runtime_ended_is_quiet_and_delete_failure_rolls_back_the_notice() {
    let mut fixture = Fixture::open().await;
    let process = start("main", "p", "s/a/r/c", "runtime-original");
    fixture.put_start(&process);
    fixture.connection().execute_batch(
        "UPDATE view_agent SET status = 'running' WHERE session_id = 'session' AND agent_id = 'main'",
    ).unwrap();
    let expected = &process.identity;
    let send = || BackgroundProcessSettlement {
        expected: expected.clone(),
        terminal: BackgroundProcessTerminal::RuntimeEnded(observation(expected)),
        body: "原执行环境结束，退出状态不可得".into(),
    };
    let cancelled = RunWriteGuard::new(|| Err(StoreError::WriteCancelled));
    assert!(matches!(
        fixture
            .store
            .settle_background_process(send(), cancelled)
            .await,
        Err(StoreError::WriteCancelled)
    ));
    fixture
        .connection()
        .execute_batch(
            "CREATE TRIGGER fixture_fail_delete BEFORE DELETE ON background_process
         BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
        )
        .unwrap();
    assert!(
        fixture
            .store
            .settle_background_process(send(), guard())
            .await
            .is_err()
    );
    assert_eq!(fixture.count("background_process"), 1);
    assert_eq!(fixture.count("inbox"), 0);
    assert_eq!(fixture.revisions("main"), (4, 0, 1));
    fixture
        .connection()
        .execute_batch("DROP TRIGGER fixture_fail_delete")
        .unwrap();
    assert!(matches!(
        fixture
            .peer
            .settle_background_process(send(), guard())
            .await
            .unwrap(),
        BackgroundSettlementOutcome::Settled { wake: None, .. }
    ));
    let (wake, origin): (bool, String) = fixture
        .connection()
        .query_row("SELECT wake, origin FROM inbox", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert!(!wake);
    assert_eq!(
        serde_json::from_str::<Value>(&origin).unwrap(),
        json!({
            "process_id": "p", "device_id": "device-selected-at-start", "call_id": "s/a/r/c",
            "outcome": "lost", "reason": "runtime_ended", "stable_device_id": "stable-device",
            "runtime_instance_id": "runtime-original",
        })
    );
    assert_eq!(fixture.count("background_process"), 0);
    assert_eq!(fixture.revisions("main"), (5, 5, 5));
}

// @scenario process-late-and-repeat@68f6c2eb11d59216
#[tokio::test]
async fn abandoning_named_processes_is_atomic_and_exact_stop_is_lease_fenced() {
    let mut fixture = Fixture::open().await;
    let parent = start("main", "p1", "s/m/r/c1", "runtime");
    let sibling = start("main", "p2", "s/m/r/c2", "runtime");
    let child = start("child", "p1", "s/c/r/c1", "runtime");
    for process in [&parent, &sibling, &child] {
        fixture.put_start(process);
    }
    let entries = [
        ("child", "p1"),
        ("main", "p1"),
        ("main", "p2"),
        ("main", "p1"),
    ];
    let request = |owner| AbandonBackgroundProcesses {
        product: product(owner),
        session_id: "session",
        processes: &entries,
    };
    assert!(matches!(
        fixture
            .store
            .abandon_background_processes(request("other"))
            .await,
        Err(StoreError::AgentNotFound)
    ));
    fixture.connection().execute_batch(
        "CREATE TRIGGER fixture_fail_main BEFORE DELETE ON background_process WHEN OLD.agent_id = 'main'
         BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
    ).unwrap();
    assert!(
        fixture
            .store
            .abandon_background_processes(request("prod"))
            .await
            .is_err()
    );
    assert_eq!(fixture.count("background_process"), 3);
    assert_eq!(fixture.count("view_process_directory WHERE registered"), 3);
    assert_eq!(fixture.revisions("child"), (4, 0, 1));
    fixture
        .connection()
        .execute_batch("DROP TRIGGER fixture_fail_main")
        .unwrap();

    let removed = fixture
        .store
        .abandon_background_processes(request("prod"))
        .await
        .unwrap();
    assert_eq!(removed.removed.len(), 3);
    assert_eq!(removed.projections.len(), 2);
    assert_eq!(fixture.revisions("main"), (5, 5, 1));
    assert_eq!(fixture.revisions("child"), (5, 5, 1));
    assert_eq!(
        fixture
            .peer
            .abandon_background_processes(request("prod"))
            .await
            .unwrap(),
        BackgroundAbandonment::default()
    );
    assert_eq!(
        fixture
            .peer
            .settle_background_process(completed(&parent.identity), guard())
            .await
            .unwrap(),
        BackgroundSettlementOutcome::Ignored
    );
    assert_eq!(fixture.count("inbox"), 0);
    assert_eq!(fixture.count("journal"), 0);
    assert_eq!(fixture.directory_contents("prod", "session"), [
        (parent.identity.call_id.clone(), false, None, 4),
        (sibling.identity.call_id.clone(), false, None, 4),
        (child.identity.call_id.clone(), false, None, 4),
    ]);

    let new_start = start("main", "p1", "s/m/r/c3", "new-runtime");
    fixture.put_start(&new_start);
    let current_lease = fixture
        .store
        .acquire_lease("session", "main", "node")
        .await
        .unwrap()
        .unwrap()
        .token;
    assert_eq!(
        fixture
            .peer
            .abandon_background_process_exact(&parent.identity, &current_lease)
            .await
            .unwrap(),
        BackgroundAbandonment::default()
    );
    fixture
        .connection()
        .execute_batch("UPDATE lease SET expires_at = unixepoch('subsec')")
        .unwrap();
    assert!(matches!(
        fixture
            .peer
            .abandon_background_process_exact(&new_start.identity, &current_lease)
            .await,
        Err(StoreError::LeaseDenied)
    ));
    let fresh_lease = fixture
        .peer
        .acquire_lease("session", "main", "node")
        .await
        .unwrap()
        .unwrap()
        .token;
    assert_eq!(
        fixture
            .store
            .abandon_background_process_exact(&new_start.identity, &fresh_lease)
            .await
            .unwrap()
            .removed,
        [new_start.identity]
    );
}

#[tokio::test]
async fn abandonment_and_settlement_share_the_same_write_boundary() {
    let mut fixture = Fixture::open().await;
    let process = start("child", "p", "s/c/r/c", "runtime");
    fixture.put_start(&process);
    let (abandoned, settled) = tokio::join!(
        fixture
            .store
            .abandon_background_processes(AbandonBackgroundProcesses {
                product: product("prod"),
                session_id: "session",
                processes: &[("child", "p")],
            }),
        fixture
            .peer
            .settle_background_process(completed(&process.identity), guard()),
    );
    let abandoned = abandoned.unwrap();
    match settled.unwrap() {
        BackgroundSettlementOutcome::Ignored => {
            assert_eq!(abandoned.removed, [process.identity]);
            assert_eq!(fixture.count("inbox"), 0);
            assert_eq!(fixture.revisions("child"), (5, 5, 1));
        }
        BackgroundSettlementOutcome::Settled { .. } => {
            assert_eq!(abandoned, BackgroundAbandonment::default());
            assert_eq!(fixture.count("inbox"), 1);
            assert_eq!(fixture.revisions("child"), (5, 5, 5));
        }
    }
    assert_eq!(fixture.count("background_process"), 0);
}

#[tokio::test]
async fn recovery_pages_continue_past_deleted_keys_and_wrap() {
    let mut fixture = Fixture::open().await;
    fixture
        .sql
        .write(|tx| {
            for serial in 0..120 {
                let process = start(
                    "main",
                    &format!("p{serial:03}"),
                    &format!("call-{serial}"),
                    "runtime",
                );
                seed_start(tx, &process)?;
            }
            Ok(())
        })
        .unwrap();
    let first = fixture
        .store
        .background_process_page(usize::MAX, None)
        .await
        .unwrap();
    assert_eq!(first.processes.len(), 100);
    let cursor = first.next_cursor.unwrap();
    assert_eq!(cursor.process_id, "p099");
    fixture
        .store
        .abandon_background_processes(AbandonBackgroundProcesses {
            product: product("prod"),
            session_id: "session",
            processes: &[("main", "p099")],
        })
        .await
        .unwrap();
    let second = fixture
        .peer
        .background_process_page(usize::MAX, Some(&cursor))
        .await
        .unwrap();
    assert_eq!(second.processes.len(), 20);
    assert_eq!(second.processes[0].identity.key.process_id, "p100");
    assert!(second.next_cursor.is_none());
    let wrapped = fixture
        .peer
        .background_process_page(1, second.next_cursor.as_ref())
        .await
        .unwrap();
    assert_eq!(wrapped.processes[0].identity.key.process_id, "p000");
    let scoped = fixture
        .peer
        .background_processes("prod", "session", "main", 1, Some("p099"))
        .await
        .unwrap();
    assert_eq!(scoped.processes[0].identity.key.process_id, "p100");
    assert!(
        fixture
            .peer
            .background_processes("other", "unrelated", "main", 100, None)
            .await
            .unwrap()
            .processes
            .is_empty()
    );
}

#[tokio::test]
async fn declaration_and_historical_rows_treat_missing_command_and_cwd_as_empty() {
    let mut base = declaration("p-legacy", "call-legacy", "runtime-1");
    let fields = base.as_object_mut().unwrap();
    fields.remove("command");
    fields.remove("cwd");
    let decoded = BackgroundProcessDeclaration::decode(&base, "completed")
        .unwrap()
        .registration("prod", "session", "main");
    assert_eq!(decoded.command, "");
    assert_eq!(decoded.cwd, "");

    for bad_field in ["command", "cwd"] {
        let mut malformed = base.clone();
        malformed[bad_field] = json!(123);
        assert!(matches!(
            BackgroundProcessDeclaration::decode(&malformed, "completed"),
            Err(StoreError::RequestConflict)
        ));
    }

    let fixture = Fixture::open().await;
    fixture
        .connection()
        .execute_batch(
            "INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id,
                 device_id, workspace_id, note, command, cwd, registered_at)
             VALUES ('prod', 'session', 'main', 'p-null', 'call-null', 'dev', 'ws', 'legacy', NULL, NULL, 1.5);
             INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id,
                 device_id, call_id, workspace_id, note, command, cwd, start_seq, registered_at,
                 registered, rev)
             VALUES ('prod', 'session', 'main', 'p-null', 'dev', 'call-null', 'ws', 'legacy',
                 NULL, NULL, 1, 1.5, 1, 1);
             UPDATE view_agent SET process_directory_rev = 1
             WHERE product_id = 'prod' AND session_id = 'session' AND agent_id = 'main';",
        )
        .unwrap();
    let key = BackgroundProcessKey {
        product_id: "prod".into(),
        session_id: "session".into(),
        agent_id: "main".into(),
        process_id: "p-null".into(),
    };
    let row = fixture.peer.background_process(&key).await.unwrap().unwrap();
    assert_eq!(row.command, "");
    assert_eq!(row.cwd, "");
    let ProcessDirectoryResult::Open { registered, .. } = fixture
        .peer
        .process_directory(
            ObserveAuthorization::Request(product("prod")),
            "session",
            ProcessDirectoryRead::Open,
        )
        .await
        .unwrap()
    else {
        panic!("expected open directory");
    };
    let [entry] = registered.entries.as_slice() else {
        panic!("expected one historical registration");
    };
    assert_eq!(entry.record.entry.command, "");
    assert_eq!(entry.record.entry.cwd, "");
}
