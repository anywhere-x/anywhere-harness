#[cfg(feature = "database-contract-tests")]
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, ContextCoordinate, CreateSessionWithBackground,
        CreationBackground, LeaseStore, HookNotice, MessageAdmission, NewSession, OpenedRunKind,
        PreparedUserMessage, ProductSource, ProductStore, ReplayReceipt,
        RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        ScheduledAdmissionStore, SessionAdmission, StoreError, ToolState, environment_source_key,
    },
};
use serde_json::{Value, json};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "environment-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const PUBLIC_KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";
const AGENT: &str = "main";
const RUN: &str = "original-run";
const FAULT: &str = "cf19 projection fault";

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn reminder(kind: &str, title: &str, content: &str) -> Value {
    json!({"role":"system-reminder", "kind":kind, "title":title, "content":content})
}

fn boundary(step: u64, messages: &[Value], snapshot: &Value) -> RunCommitRow {
    row(
        RunRowKind::BoundaryNotice,
        &environment_source_key(RUN, step),
        json!({
            "kind":"system_notice", "source":"environment", "title":"Environment Notice",
            "messages":messages, "tool_state_update":{"environment":snapshot},
        }),
    )
}

fn environment(active: &str) -> Value {
    json!({
        "version":1, "active":active, "current_directory":format!("/root/{active}/src"),
        "workspaces":{
            "a":{"path":"/root/a", "device":{"name":"A device", "description":"first fixture"}},
            "b":{"path":"/root/b", "device":{"name":"B device", "description":"second fixture"}},
        },
    })
}

fn assert_environment(state: &ToolState, expected: &Value, step: u64) {
    let entry = state.get("environment").expect("durable environment snapshot");
    assert_eq!((&entry.value, entry.updated_run.as_str(), entry.updated_step), (expected, RUN, step));
}

/// Submit one product input through the current entry. Its declaration carries
/// the complete model catalogue the resolver requires plus the Device and
/// workspace directories this contract is about; `active` is the selection the
/// input itself declares.
async fn send(store: &impl ScheduledAdmissionStore, session: &str, id: &str, active: &str) -> f64 {
    let config = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "https://model.example.com/v1",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
            "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
        }],
        "agent": {
            "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
        "devices":{"list":[{"id":"device-a","type":"local","root":"/root/a"},{"id":"device-b","type":"local","root":"/root/b"}]},
        "workspaces":{"active":active,"list":[
            {"id":"a","path":"/root/a","device":"device-a"},
            {"id":"b","path":"/root/b","device":"device-b"},
        ]},
    });
    let (_, scheduled) = store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT,
        session_id: session,
        agent_id: "",
        request_id: id,
        body: id,
        title: None,
        config: config.as_object().unwrap(),
        metadata: None,
    }).await.unwrap();
    let MessageAdmission::Delivered(receipt) = scheduled.admission else {
        panic!("fixture input must be delivered once");
    };
    receipt.received_at
}

// @scenario workspace-directory-boundaries@eacb7ce3405df18b
// @proves C-02 V-12 DV-08 CF-21
async fn contract<S>(writer: &S, peer: &S, mut control: Control)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + ArchiveStore + LeaseStore + ProductStore
        + RunCommitStore + RunIntakeStore,
{
    writer.product_put(PRODUCT.product_id, "Environment fixture", PUBLIC_KEY).await.unwrap();
    let SessionAdmission::Created(session) = writer.create_session_current(NewSession {
        product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("fresh test must create a session") };
    send(writer, &session, "initial-input", "a").await;
    let first = writer.acquire_lease(&session, AGENT, "initial-node").await.unwrap().unwrap().token;
    let opened = writer.open_run(&session, AGENT, RUN, &first).await.unwrap().unwrap();
    let initial = &opened.snapshot;
    assert_eq!(initial.step, 0);
    assert_eq!(initial.config["workspaces"]["active"], "a");
    assert!(!initial.environment_notice_committed);
    assert!(!initial.tool_state.contains_key("environment"));

    let a = environment("a");
    let baseline = [
        reminder("model_init", "Current Model", "Fixture model"),
        reminder("permission_init", "Current Permission", "Fixture permission"),
        reminder("workspace_init", "Current Workspace", "Initial workspace A"),
    ];
    let original = [boundary(0, &baseline, &a)];
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &first,
        expected: initial.version, rows: &original,
    };
    let wrong_boundary = [boundary(1, &baseline, &a)];
    assert!(matches!(writer.commit_run(RunCommit { rows: &wrong_boundary, ..request }).await,
        Err(StoreError::RequestConflict)));

    // The tool-state insert fails after the journal and context writes were attempted.
    control.arm().await;
    let error = writer.commit_run(request).await.expect_err("projection trigger must abort");
    control.assert_injected(&error);
    let rolled_back = peer.read_run_snapshot(&session, AGENT, RUN, &first).await.unwrap();
    assert_eq!(rolled_back.version, initial.version);
    assert_eq!(rolled_back.context, initial.context);
    assert_eq!(rolled_back.context_coordinates, initial.context_coordinates);
    assert_eq!(rolled_back.tool_state, initial.tool_state);
    assert!(!rolled_back.environment_notice_committed);
    assert_eq!(peer.confirm_run_commit(request).await.unwrap(), None);
    control.disarm().await;

    let RunCommitOutcome::Committed { previous, version, delta, .. } = writer.commit_run(request).await.unwrap()
    else { panic!("the original batch must be writable after rollback") };
    assert_eq!(previous, initial.version);
    assert_eq!(version.journal_seq, initial.version.journal_seq + 1);
    assert_eq!(delta.step, None);
    assert!(delta.occurred_at > 0.0);
    let baseline = baseline.map(|mut reminder| {
        reminder["timestamp"] = json!(delta.occurred_at);
        reminder
    });
    assert_eq!(delta.messages, baseline);
    let coordinates = (0..3).map(|idx| ContextCoordinate { seq: version.journal_seq, idx }).collect::<Vec<_>>();
    assert_eq!(delta.message_coordinates, coordinates);
    let mut delta_tool_state = ToolState::new();
    assert_eq!(delta.tool_state.len(), 1);
    delta.tool_state.into_iter().for_each(|change| change.apply(&mut delta_tool_state));
    assert_environment(&delta_tool_state, &a, 0);

    // The test observes the write, then simulates losing its receipt and its worker.
    // A later input is queued before the successor takes over the original Run.
    let received_at = send(peer, &session, "next-input", "b").await;
    control.execute("UPDATE lease SET expires_at = 0 WHERE holder = 'initial-node'").await;
    let successor = peer.acquire_lease(&session, AGENT, "successor").await.unwrap().unwrap().token;
    assert!(matches!(writer.read_run_snapshot(&session, AGENT, RUN, &first).await,
        Err(StoreError::LeaseDenied)));
    assert_eq!(
        peer.confirm_run_commit(request)
            .await
            .unwrap()
            .map(|receipt| receipt.version),
        Some(version)
    );
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt {
            version: replayed, ..
        },
    } = peer.commit_run(request).await.unwrap()
    else {
        panic!("the same batch replays exactly")
    };
    assert_eq!(replayed, version);
    let resumed = peer.open_run(&session, AGENT, "unused-new-run", &successor).await.unwrap().unwrap();
    assert_eq!((resumed.kind, resumed.run_id.as_str()), (OpenedRunKind::Resumed, RUN));
    let resumed = resumed.snapshot;
    assert_eq!(resumed.step, 0);
    assert!(resumed.open_step.is_none());
    assert!(resumed.environment_notice_committed);
    assert_eq!(resumed.config["workspaces"]["active"], "a");
    assert_environment(&resumed.tool_state, &a, 0);
    assert_eq!(&resumed.context[initial.context.len()..], &baseline);
    assert_eq!(&resumed.context_coordinates[initial.context_coordinates.len()..], &coordinates);

    assert!(peer.write_hook_notice(&session, AGENT, &HookNotice {
        run_id: RUN, source_key: "hook-time-fixture", title: "Hook", body: "Hook reminder",
    }, &successor).await.unwrap());
    let intake = peer.intake_step(&session, AGENT, RUN, &successor).await.unwrap();
    assert_eq!(intake.messages.len(), 2);
    assert_eq!(intake.messages[0]["content"], "next-input");
    assert_eq!(intake.messages[0]["timestamp"], received_at);
    let occurred_at = control.hook_occurred_at().await;
    assert_eq!(intake.messages[1]["content"], "Hook reminder");
    assert_eq!(intake.messages[1]["timestamp"], occurred_at);
    assert_eq!(intake.config.as_ref().unwrap()["workspaces"]["active"], "b");
    let b = environment("b");
    let switch = [reminder("workspace_switch", "Workspace Switched", "Workspace B")];
    let duplicate = [boundary(0, &switch, &b)];
    let live = RunCommit { expected: intake.version, lease: &successor, ..request };
    assert!(matches!(peer.commit_run(RunCommit { rows: &duplicate, ..live }).await,
        Err(StoreError::RequestConflict)));
    let same_step = peer.read_run_snapshot(&session, AGENT, RUN, &successor).await.unwrap();
    assert_eq!(&same_step.context[resumed.context.len()..], &intake.messages);
    assert!(same_step.environment_notice_committed);
    assert_environment(&same_step.tool_state, &a, 0);

    let step = [
        row(RunRowKind::StepStarted, "step-one", json!({})),
        row(RunRowKind::ModelCall, "model-one", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"step one reply", "tool_calls":[]},
        })),
    ];
    let head = peer.commit_run(RunCommit { rows: &step, ..live }).await.unwrap();
    let RunCommitOutcome::Committed { version: open, .. } = head else { panic!("fresh model step") };
    let next = [boundary(1, &switch, &b)];
    assert!(matches!(peer.commit_run(RunCommit { expected: open, rows: &next, ..live }).await,
        Err(StoreError::RequestConflict)));
    let end = [row(RunRowKind::StepEnded, "end-step-one", json!({"outcome":"completed"}))];
    let RunCommitOutcome::Committed { version: closed, .. } = peer.commit_run(RunCommit {
        expected: open, rows: &end, ..live
    }).await.unwrap() else { panic!("fresh completed step") };
    let after_close = peer.read_run_snapshot(&session, AGENT, RUN, &successor).await.unwrap();
    assert_eq!(after_close.step, 1);
    assert!(!after_close.environment_notice_committed);
    let RunCommitOutcome::Committed { version: switched, delta, .. } = peer.commit_run(RunCommit {
        expected: closed, rows: &next, ..live
    }).await.unwrap() else { panic!("a later step owns a different source key") };
    let switch = switch.map(|mut reminder| {
        reminder["timestamp"] = json!(delta.occurred_at);
        reminder
    });
    assert_eq!(delta.messages, switch);
    let before_archive = peer.read_run_snapshot(&session, AGENT, RUN, &successor).await.unwrap();
    assert_environment(&before_archive.tool_state, &b, 1);
    assert_eq!(&before_archive.context[initial.context.len()..initial.context.len() + 3], &baseline);
    assert_eq!(before_archive.context.last(), switch.last());

    let terminal = [row(RunRowKind::RunEnded, "terminal", json!({
        "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
    }))];
    peer.commit_run(RunCommit { expected: switched, rows: &terminal, ..live }).await.unwrap();
    let target = ArchiveTarget { product: PRODUCT, session_id: &session };
    writer.archive_current(ArchiveSession {
        target, retention_seconds: 3600.0, close_active: false, holder: "archiver",
    }, "archive-environment-boundary").await.unwrap();
    peer.restore_current(target, "restore-environment-boundary").await.unwrap();
    send(writer, &session, "after-archive", "b").await;
    let claim = writer.acquire_lease(&session, AGENT, "restored-node").await.unwrap().unwrap().token;
    let rebuilt = writer.open_run(&session, AGENT, "new-run", &claim).await.unwrap().unwrap().snapshot;
    assert!(!rebuilt.environment_notice_committed);
    assert_eq!(rebuilt.tool_state, before_archive.tool_state);
    assert_eq!(rebuilt.context.len(), before_archive.context.len() + 1);
    assert_eq!(&rebuilt.context[..before_archive.context.len()], &before_archive.context);
    assert_eq!(&rebuilt.context_coordinates[..before_archive.context_coordinates.len()],
        &before_archive.context_coordinates);
}

enum Control {
    Sqlite(rusqlite::Connection),
    #[cfg(feature = "database-contract-tests")]
    Postgres(sqlx_postgres::PgConnection),
    #[cfg(feature = "database-contract-tests")]
    Mysql(sqlx_mysql::MySqlConnection),
}

impl Control {
    async fn hook_occurred_at(&mut self) -> f64 {
        let sql = "SELECT occurred_at FROM journal WHERE source_key = 'hook-time-fixture'";
        match self {
            Self::Sqlite(db) => db.query_row(sql, [], |row| row.get(0)).unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(db) => sqlx_core::query_scalar::query_scalar(sql).fetch_one(db).await.unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(db) => sqlx_core::query_scalar::query_scalar(sql).fetch_one(db).await.unwrap(),
        }
    }

    async fn execute(&mut self, sql: &'static str) {
        match self {
            Self::Sqlite(db) => db.execute_batch(sql).unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(db) => { sqlx_core::query::query(sql).execute(db).await.unwrap(); }
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(db) => { sqlx_core::executor::Executor::execute(db, sql).await.unwrap(); }
        }
    }

    fn assert_injected(&self, error: &StoreError) {
        let StoreError::Backend(source) = error else { panic!("unexpected store error: {error:?}") };
        let marker = match self {
            Self::Sqlite(_) => FAULT,
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(_) => "P0E19",
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(_) => "45019",
        };
        assert!(source.to_string().contains(marker), "unexpected fault: {error:?}");
    }

    async fn arm(&mut self) {
        let statements: &[&str] = match self {
            Self::Sqlite(_) => &["CREATE TRIGGER cf19_abort BEFORE INSERT ON view_tool_state
                BEGIN SELECT RAISE(ABORT, 'cf19 projection fault'); END;"],
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(_) => &[
                "CREATE FUNCTION cf19_abort_insert() RETURNS trigger LANGUAGE plpgsql
                 AS $$ BEGIN RAISE EXCEPTION 'cf19 projection fault' USING ERRCODE = 'P0E19'; END; $$",
                "CREATE TRIGGER cf19_abort BEFORE INSERT ON view_tool_state
                 FOR EACH ROW EXECUTE FUNCTION cf19_abort_insert()",
            ],
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(_) => &["CREATE TRIGGER cf19_abort BEFORE INSERT ON view_tool_state
                FOR EACH ROW SIGNAL SQLSTATE '45019' SET MESSAGE_TEXT = 'cf19 projection fault'"],
        };
        for sql in statements {
            self.execute(sql).await;
        }
    }

    async fn disarm(&mut self) {
        let statements: &[&str] = match self {
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(_) => &["DROP TRIGGER cf19_abort ON view_tool_state", "DROP FUNCTION cf19_abort_insert()"],
            _ => &["DROP TRIGGER cf19_abort"],
        };
        for sql in statements {
            self.execute(sql).await;
        }
    }
}

#[tokio::test]
async fn sqlite_first_boundary_rolls_back_and_resumes_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("environment.db");
    let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    contract(&writer, &peer, Control::Sqlite(rusqlite::Connection::open(path).unwrap())).await;
}

#[cfg(feature = "database-contract-tests")]
mod databases {
    use std::{env, num::NonZeroU32, time::{Duration, SystemTime, UNIX_EPOCH}};

    use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
    use sqlx_core::{connection::Connection, query::query};
    use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
    use sqlx_postgres::{PgConnectOptions, PgConnection};

    use super::{Control, contract};

    const BUDGET: Duration = Duration::from_secs(10);

    fn namespace() -> String {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        format!("cf19_test_{}_{nonce}", std::process::id())
    }

    #[tokio::test]
    async fn postgres_first_boundary_rolls_back_and_resumes_atomically() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PG fixture")
            .parse().unwrap_or_else(|_| panic!("invalid PG fixture options"));
        assert_eq!(options.get_host(), "127.0.0.1");
        assert!(options.get_socket().is_none());
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let schema = namespace();

        let scoped = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
        let result = tokio::spawn(async move {
            let writer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            writer.initialize_schema().await.unwrap();
            let peer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            let db = PgConnection::connect_with(&scoped).await.unwrap();
            contract(&writer, &peer, Control::Postgres(db)).await;
        }).await;
    crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn mysql_first_boundary_rolls_back_and_resumes_atomically() {
        let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL").expect("isolated MySQL fixture")
            .parse().unwrap_or_else(|_| panic!("invalid MySQL fixture options"));
        assert_eq!(options.get_host(), "127.0.0.1");
        assert!(options.get_socket().is_none());
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        let database = namespace();
        query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
        let scoped = options.database(&database);
        let result = tokio::spawn(async move {
            let writer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            writer.initialize_schema().await.unwrap();
            let peer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            let db = MySqlConnection::connect_with(&scoped).await.unwrap();
            contract(&writer, &peer, Control::Mysql(db)).await;
        }).await;
        query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
        result.unwrap();
    }
}
