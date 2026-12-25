#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

// @proves BP-01 BP-02 BP-03 BP-05 BP-07 BP-08 BP-11 V-20 V-26
use std::{
    env,
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider, sqlite::SqliteProvider},
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
        CreationBackground, InboxReceipt, LeaseStore, LeaseToken, MessageAdmission, NewSession,
        PreparedUserMessage, ProductSource, ReceiptVersions, ReplayReceipt, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
        RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError,
        background_process::{
            AbandonBackgroundProcesses, BackgroundProcessIdentity, BackgroundProcessKey,
            BackgroundProcessObservation, BackgroundProcessSettlement, BackgroundProcessStore,
            BackgroundProcessTerminal, BackgroundProcessTiming, BackgroundSettlementOutcome,
        },
        observe::{DebugJournalStore, JournalWindow, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget},
        process_reads::{PROCESS_DIRECTORY_PAGE, ProcessDirectoryEntry, ProcessDirectoryRead,
            ProcessDirectoryResult, ProcessReadStore, ProcessState},
    },
};
use serde_json::{Value, json};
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
use sqlx_postgres::{PgConnectOptions, PgConnection};

const AGENT: &str = "main";
const RUN: &str = "fixture-run";
const BUDGET: Duration = Duration::from_secs(10);
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "bp-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource {
    product_id: "bp-other",
    ..PRODUCT
};
const INSERT_PRODUCTS: &str = "INSERT INTO products (id, name, public_key_pem, created_at) VALUES
    ('bp-fixture', 'fixture', 'synthetic', '2026-01-01T00:00:00Z'),
    ('bp-other', 'fixture', 'synthetic', '2026-01-01T00:00:00Z')";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_background_process_contract() {
    with_postgres(contract).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_background_process_isolates_same_local_ids() {
    with_postgres(same_local_ids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_background_process_directory_and_registration_close_together() {
    with_postgres(|worker, peer, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        let (session, lease, expected) = start_run(&worker, "directory-create").await;
        let rows = [ending("first", Some(("reused", "call-first", "runtime-A")))];
        let request = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &lease,
            expected,
            rows: &rows,
        };
        db.guard_registration(true).await;
        assert!(matches!(
            worker.commit_run(request).await,
            Err(StoreError::LeaseDenied)
        ));
        assert_eq!(db.count("view_process_directory").await, 0);
        db.guard_registration(false).await;
        let first = committed(worker.commit_run(request).await.unwrap());
        let rows = [ending("second", Some(("reused", "call-second", "runtime-B")))];
        let replacement = RunCommit {
            expected: first,
            rows: &rows,
            ..request
        };
        let replaced = committed(worker.commit_run(replacement).await.unwrap());
        assert_eq!(replayed(peer.commit_run(replacement).await.unwrap()), replaced);
        assert_eq!(db.count("view_process_directory").await, 2);
        assert_eq!(db.count("view_process_directory WHERE rev = 2 AND registered").await, 1);
        assert_eq!(db.count("view_process_directory WHERE rev = 2 AND NOT registered").await, 1);

        let key = key_for(&session, "reused");
        let registration = peer.background_process(&key).await.unwrap().unwrap();
        assert_eq!(registration.identity.call_id, "call-second");
        assert!(worker.release_lease(&session, AGENT, &lease).await.unwrap());
        db.execute(
            "CREATE FUNCTION bp_fixture_ignore_directory_update() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RETURN NULL; END; $$;
             CREATE TRIGGER bp_fixture_directory_update BEFORE UPDATE ON view_process_directory
             FOR EACH ROW EXECUTE FUNCTION bp_fixture_ignore_directory_update()",
        ).await;
        assert!(matches!(
            worker.settle_background_process(settlement(&registration.identity, false), guard()).await,
            Err(StoreError::InconsistentState)
        ));
        assert_eq!(peer.background_process(&key).await.unwrap(), Some(registration.clone()));
        assert_eq!(db.count("inbox").await, 0);
        assert_eq!(db.count("view_agent WHERE process_directory_rev = 2").await, 1);
        db.execute("DROP TRIGGER bp_fixture_directory_update ON view_process_directory").await;
        assert!(matches!(
            worker.settle_background_process(settlement(&registration.identity, false), guard()).await.unwrap(),
            BackgroundSettlementOutcome::Settled { .. }
        ));
        assert_eq!(db.count("view_process_directory WHERE rev = 3 AND NOT registered AND outcome = 'completed'").await, 1);
        assert!(peer.background_process(&key).await.unwrap().is_none());
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_background_process_history_survives_archive_and_restore() {
    with_postgres(|worker, peer, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        let (session, lease, expected) = start_run(&worker, "archive-directory-create").await;
        let rows = [
            ending("first", Some(("settled", "call-settled", "runtime-A"))),
            ending("second", Some(("abandoned", "call-abandoned", "runtime-B"))),
        ];
        committed(worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &lease,
            expected,
            rows: &rows,
        }).await.unwrap());
        assert!(worker.release_lease(&session, AGENT, &lease).await.unwrap());
        let key = key_for(&session, "settled");
        let registration = peer.background_process(&key).await.unwrap().unwrap();
        assert!(matches!(
            worker.settle_background_process(settlement(&registration.identity, false), guard()).await.unwrap(),
            BackgroundSettlementOutcome::Settled { .. }
        ));
        let target = ArchiveTarget { product: PRODUCT, session_id: &session };
        let archive = ArchiveSession {
            target, close_active: true, retention_seconds: 120.0, holder: "archive",
        };
        let packed = worker.archive_current(archive, "pack-processes").await.unwrap();
        assert_eq!(packed.abandoned_processes.len(), 1);
        assert_eq!(packed.abandoned_processes[0].key.process_id, "abandoned");
        assert_eq!(db.count("view_process_directory").await, 0);
        peer.restore_current(target, "restore-processes").await.unwrap();
        assert_eq!(db.count("view_process_directory").await, 2);
        assert_eq!(db.count("view_process_directory WHERE registered").await, 0);
        assert_eq!(db.count("view_process_directory WHERE process_id = 'abandoned' AND outcome IS NULL").await, 1);
        assert_eq!(db.count(
            "view_process_directory WHERE call_id = 'call-settled' AND outcome = 'completed'
             AND log_path = '/fixture/log'::bytea AND started_at = 4 AND finished_at = 3 AND duration_ms = 8.5"
        ).await, 1);
        assert_eq!(db.count("inbox WHERE kind = 'background_process'").await, 1);
        assert_eq!(db.count("background_process").await, 0);
        assert_eq!(db.count("view_agent WHERE process_directory_rev = journal_head").await, 1);
    }).await;
}

async fn with_postgres<F>(
    test: impl FnOnce(PostgresProvider, PostgresProvider, Inspect) -> F + Send + 'static,
)
where
    F: Future<Output = ()> + Send + 'static,
{
    postgres_fixture(false, test).await;
}

async fn postgres_fixture<F>(
    measure_reads: bool,
    test: impl FnOnce(PostgresProvider, PostgresProvider, Inspect) -> F + Send + 'static,
)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("set ANYWHERE_TEST_POSTGRES_URL for an isolated PostgreSQL fixture")
        .parse()
        .expect("invalid PostgreSQL fixture options");
    let options = options.disable_statement_logging();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let id: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let namespace = format!("bp_test_{id}");
    // A private database keeps this fixture's statement-cache rows on their own
    // database id, including the cases that do not read pg_stat_statements.

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &namespace).await;
    let result = tokio::spawn(async move {
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        if measure_reads {
            inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
        }
        test(worker, peer, Inspect::Postgres(inspect)).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &namespace, true).await;
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_background_process_contract() {
    with_mysql(contract).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_background_inbox_preflight_preserves_archive_and_agent_priority() {
    with_mysql(|worker, peer, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        let (session, lease, expected) = start_run(&worker, "inbox-preflight").await;
        let rows = [ending("first", Some(("preflight", "call-preflight", "runtime-A")))];
        committed(worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT,
            run_id: RUN, lease: &lease, expected, rows: &rows,
        }).await.unwrap());
        let key = key_for(&session, "preflight");
        let registration = peer.background_process(&key).await.unwrap().unwrap();
        let notice = || settlement(&registration.identity, false);

        db.execute("UPDATE view_agent SET creation_state = 'dispatched'").await;
        db.execute("INSERT INTO archive_block (session_id, agent_id, product_id, packed_at)
                    SELECT session_id, agent_id, product_id, 1 FROM view_agent").await;
        assert!(matches!(worker.settle_background_process(notice(), guard()).await,
            Err(StoreError::SessionArchived)));
        db.execute("DELETE FROM archive_block").await;
        assert!(matches!(worker.settle_background_process(notice(), guard()).await,
            Err(StoreError::AgentNotFound)));
        assert_eq!(db.count("inbox").await, 0);
        assert_eq!(peer.background_process(&key).await.unwrap(), Some(registration.clone()));
        db.execute("UPDATE view_agent SET creation_state = 'created'").await;

        // Retain the producer's row to simulate a retry that arrives after
        // its notice was already written, then after the Run has read it.
        let registration_columns = "product_id, session_id, agent_id, process_id, call_id, device_id,
            stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, registered_at";
        db.execute(&format!("CREATE TEMPORARY TABLE saved_registration AS
            SELECT {registration_columns} FROM background_process")).await;
        let before = mysql_worker_prepared_executions(&mut db).await;
        let BackgroundSettlementOutcome::Settled {
            admission: MessageAdmission::Delivered(receipt), ..
        } = worker.settle_background_process(notice(), guard()).await.unwrap()
        else { panic!("a live destination must accept the notice"); };
        let executions = mysql_worker_prepared_executions(&mut db).await - before;
        eprintln!("MySQL prepared executions for a fresh background settlement: {executions}");
        assert_eq!(executions, 12, "four inbox preflight reads share one database round trip");
        assert!(peer.background_process(&key).await.unwrap().is_none());
        check_origin(&mut db, &registration.identity, false, receipt).await;

        db.execute(&format!("INSERT INTO background_process ({registration_columns})
            SELECT {registration_columns} FROM saved_registration")).await;
        db.execute("INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, kind, seq)
            SELECT product_id, session_id, agent_id, source_key, 'run.ended', 1 FROM inbox").await;
        let wrong_notice = || BackgroundProcessSettlement { body: "changed body".into(), ..notice() };
        let revisions = db.revisions().await;
        // The producer refuses an existing receipt with InconsistentState.
        // An identity mismatch instead comes straight from inbox preflight.
        assert!(matches!(worker.settle_background_process(notice(), guard()).await,
            Err(StoreError::InconsistentState)));
        assert!(matches!(worker.settle_background_process(wrong_notice(), guard()).await,
            Err(StoreError::RequestConflict)));
        assert_eq!(db.revisions().await, revisions);
        db.execute("DELETE FROM run_source_identity WHERE kind = 'run.ended'").await;

        let version = worker.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap().version;
        let mut rows = ["second", "third", "fourth", "plain"].map(|call| ending(call, None)).to_vec();
        rows.push(row(RunRowKind::StepEnded, "closed-step", json!({"outcome":"completed"})));
        committed(worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT,
            run_id: RUN, lease: &lease, expected: version, rows: &rows,
        }).await.unwrap());
        let intake = worker.intake_step(&session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(intake.messages[0]["content"], "fixture terminal");
        assert!(matches!(worker.settle_background_process(notice(), guard()).await,
            Err(StoreError::InconsistentState)));
        assert!(matches!(worker.settle_background_process(wrong_notice(), guard()).await,
            Err(StoreError::RequestConflict)));
        assert_eq!(db.count("inbox").await, 0);
        assert_eq!(peer.background_process(&key).await.unwrap(), Some(registration));
    }).await;
}

async fn mysql_worker_prepared_executions(db: &mut Inspect) -> i64 {
    let Inspect::Mysql(conn) = db else { unreachable!() };
    query_scalar(
        "SELECT CAST(COALESCE(SUM(p.COUNT_EXECUTE), 0) AS SIGNED)
         FROM performance_schema.prepared_statements_instances AS p
         JOIN performance_schema.threads AS t ON t.THREAD_ID = p.OWNER_THREAD_ID
         WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()",
    ).fetch_one(conn).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_background_process_isolates_same_local_ids() {
    with_mysql(same_local_ids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_background_process_reads_use_the_directory() {
    with_postgres(|worker, peer, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        check_process_reads(&worker, &peer).await;
    }).await;
    with_mysql(|worker, peer, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        check_process_reads(&worker, &peer).await;
    }).await;
}

#[tokio::test]
async fn postgres_cold_process_history_keeps_directory_reads_bounded() {
    postgres_fixture(true, check_cold_process_history).await;
}

#[tokio::test]
async fn mysql_cold_process_history_keeps_directory_reads_bounded() {
    with_mysql(check_cold_process_history).await;
}

#[tokio::test]
async fn cold_process_history_keeps_directory_writes_bounded() {
    postgres_fixture(true, |writer, reader, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        check_cold_process_writes(writer, reader, WriteInspect::Network(db)).await;
    }).await;
    with_mysql(|writer, reader, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        check_cold_process_writes(writer, reader, WriteInspect::Network(db)).await;
    }).await;
}

#[tokio::test]
async fn sqlite_cold_process_history_keeps_directory_writes_bounded() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("background-process-writes.db");
    let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let reader = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(INSERT_PRODUCTS).unwrap();
    db.execute_batch("CREATE TABLE fixture_directory_writes (count INTEGER NOT NULL);
        INSERT INTO fixture_directory_writes VALUES (0)").unwrap();
    for event in ["INSERT", "UPDATE", "DELETE"] {
        db.execute_batch(&format!(
            "CREATE TRIGGER fixture_count_{event} AFTER {event} ON view_process_directory
             BEGIN UPDATE fixture_directory_writes SET count = count + 1; END",
        )).unwrap();
    }
    check_cold_process_writes(writer, reader, WriteInspect::Sqlite(db)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_process_directory_tracks_committed_registrations() {
    with_mysql(|worker, peer, mut db| async move {
        db.execute(INSERT_PRODUCTS).await;
        let (session, lease, expected) = start_run(&worker, "directory-create").await;
        let first = [ending("first", Some(("reused", "call-first", "runtime-A")))];
        let request = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &lease,
            expected,
            rows: &first,
        };
        db.guard_registration(true).await;
        assert!(matches!(worker.commit_run(request).await, Err(StoreError::LeaseDenied)));
        assert_eq!(db.count("view_process_directory").await, 0);
        db.guard_registration(false).await;
        let first_version = committed(worker.commit_run(request).await.unwrap());
        assert!(peer.confirm_run_commit(request).await.unwrap().is_some());
        let second = [ending("second", Some(("reused", "call-second", "runtime-B")))];
        committed(worker.commit_run(RunCommit {
            expected: first_version,
            rows: &second,
            ..request
        }).await.unwrap());
        assert_eq!(db.count("view_process_directory").await, 2);
        assert_eq!(db.count("view_process_directory WHERE registered AND rev = 2").await, 1);
        assert_eq!(db.count("view_process_directory WHERE NOT registered AND rev = 2").await, 1);

        let processes = [(AGENT, "reused")];
        let abandon = AbandonBackgroundProcesses {
            product: PRODUCT,
            session_id: &session,
            processes: &processes,
        };
        assert_eq!(peer.abandon_background_processes(abandon).await.unwrap().removed.len(), 1);
        assert_eq!(db.count("view_process_directory WHERE NOT registered AND rev = 3 AND outcome IS NULL").await, 1);
        assert_eq!(db.count("background_process").await, 0);
        let auth = ObserveAuthorization::Request(PRODUCT);
        let ProcessDirectoryResult::Open { position: before_archive, .. } =
            peer.process_directory(auth, &session, ProcessDirectoryRead::Open).await.unwrap()
        else { panic!("expected a directory snapshot"); };
        let target = ArchiveTarget { product: PRODUCT, session_id: &session };
        worker.archive_current(ArchiveSession {
            target,
            close_active: true,
            retention_seconds: 120.0,
            holder: "archive",
        }, "archive-processes").await.unwrap();
        assert_eq!(db.count("view_process_directory").await, 0);
        peer.restore_current(target, "restore-processes").await.unwrap();
        assert!(matches!(peer.process_directory(
            auth,
            &session,
            ProcessDirectoryRead::Changes {
                generation: before_archive.generation, after: before_archive.revision,
            },
        ).await.unwrap(), ProcessDirectoryResult::Reset));
        let (registered, history) = directory_open(&peer, PRODUCT, &session).await.unwrap();
        assert_eq!(history.len(), 2);
        assert!(registered.is_empty());
        let historical = peer.process_log_source(
            ObserveAuthorization::Request(PRODUCT),
            &key_for(&session, "reused"),
            Some("call-first"),
        ).await.unwrap().unwrap();
        assert_eq!(historical.log_path.as_deref(), Some("/fixture/log"));
    }).await;
}

async fn with_mysql<F>(
    test: impl FnOnce(MysqlProvider, MysqlProvider, Inspect) -> F + Send + 'static,
)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set ANYWHERE_TEST_MYSQL_URL for an isolated MySQL fixture")
        .parse()
        .expect("invalid MySQL fixture options");
    let options = options.disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let id: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(id.len() == 24 && id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("bp_test_{}", id.to_ascii_lowercase());
    admin
        .execute(raw_sql(&format!("CREATE DATABASE {database}")))
        .await
        .unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        let worker = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let inspect = MySqlConnection::connect_with(&scoped).await.unwrap();
        test(worker, peer, Inspect::Mysql(inspect)).await;
    })
    .await;
    admin
        .execute(raw_sql(&format!("DROP DATABASE {database}")))
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// @scenario device-execution@e603d3fdeab05c8a
async fn sqlite_background_process_read_contract() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("background-process.db");
    let worker = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    let peer = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch(INSERT_PRODUCTS).unwrap();
    drop(db);
    check_process_reads(&worker, &peer).await;
}

async fn contract<P>(worker: P, peer: P, mut db: Inspect)
where
    P: CreateSessionWithBackground + ScheduledAdmissionStore + RunIntakeStore + RunCommitStore + LeaseStore + BackgroundProcessStore + ProcessReadStore,
{
    let (worker, peer) = (&worker, &peer);
    db.execute(INSERT_PRODUCTS).await;
    let (session, token, before) = start_run(worker, "bp-create").await;
    let process_id = format!("P{}", "🧪".repeat(255));
    let call = format!("{session}/{AGENT}/{RUN}/{}", "原调用".repeat(85));
    let initial = [ending("first", Some((&process_id, &call, "runtime-A")))];
    let original = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: before,
        rows: &initial,
    };
    assert_eq!(peer.confirm_run_commit(original).await.unwrap(), None);
    let unchanged = db.revisions().await;
    assert_eq!(unchanged.0, revision(before));
    assert_eq!(unchanged.1, 0);
    db.guard_registration(true).await;
    assert!(matches!(
        worker.commit_run(original).await,
        Err(StoreError::LeaseDenied)
    ));
    assert_eq!(peer.confirm_run_commit(original).await.unwrap(), None);
    assert_eq!(db.count("background_process").await, 0);
    assert_eq!(db.count("journal WHERE type = 'tool.ended'").await, 0);
    assert_eq!(db.revisions().await, unchanged);
    db.guard_registration(false).await;
    let first = committed(worker.commit_run(original).await.unwrap());
    assert_eq!(first.revision, before.revision + 1);
    let key = key_for(&session, &process_id);
    let old = peer.background_process(&key).await.unwrap().unwrap();
    assert_eq!(old.identity.call_id, call);
    assert_eq!(old.identity.device_id, "resolved-device");
    assert_eq!(
        old.identity.stable_device_id.as_deref(),
        Some("device-stable")
    );
    assert_eq!(
        old.identity.runtime_instance_id.as_deref(),
        Some("runtime-A")
    );
    assert_eq!(old.workspace_id.as_deref(), Some("original-workspace"));
    assert_eq!(old.note, "fixture note");
    assert_eq!(old.command, "sleep 60");
    assert_eq!(old.cwd, "/fixture/work");
    assert!(old.registered_at > 0.0 && old.registered_at <= db.now().await);
    assert_eq!(db.revisions().await.1, revision(first));
    check_process_config(peer, &mut db, &old.identity).await;
    let mut wrong_key = key.clone();
    wrong_key.process_id.replace_range(..1, "p");
    assert!(peer.background_process(&wrong_key).await.unwrap().is_none());

    let next_call = format!("{call}/second");
    let quiet_id = "quiet";
    let abandoned_id = "abandoned";
    let outcomes = [
        ending("second", Some((&process_id, &next_call, "runtime-B"))),
        ending("third", Some((quiet_id, "full/quiet/call", "runtime-Q"))),
        ending(
            "fourth",
            Some((abandoned_id, "full/abandoned/call", "runtime-D")),
        ),
        ending("plain", None),
    ];
    let finish = RunCommit {
        expected: first,
        rows: &outcomes,
        ..original
    };
    let version = committed(worker.commit_run(finish).await.unwrap());
    assert_eq!(version.revision, first.revision + 1);
    assert_eq!(db.count("background_process").await, 3);
    assert_eq!(db.revisions().await.1, revision(version));
    let same_id = peer.background_process(&key).await.unwrap().unwrap();
    assert_eq!(same_id.identity.call_id, next_call);
    assert_eq!(
        same_id.identity.runtime_instance_id.as_deref(),
        Some("runtime-B")
    );
    let resumed = peer
        .open_run(&session, AGENT, "unused", &token)
        .await
        .unwrap()
        .unwrap();
    let completed_tools = resumed.snapshot.open_step.unwrap().completed_tools;
    assert_eq!(completed_tools.len(), 5);
    assert!(completed_tools.iter().all(|message| {
        message["content"] == "background_process" && message.get("background_process").is_none()
    }));
    assert!(worker.release_lease(&session, AGENT, &token).await.unwrap());
    assert_eq!(
        peer.confirm_run_commit(original)
            .await
            .unwrap()
            .map(|receipt| receipt.version),
        Some(first)
    );
    assert_eq!(replayed(worker.commit_run(original).await.unwrap()), first);
    assert_eq!(
        peer.background_process(&key).await.unwrap().unwrap(),
        same_id
    );

    let mut wrong_runtime = observed(&same_id.identity);
    wrong_runtime.runtime_instance_id = "runtime-A".into();
    for stale in [
        settlement(&old.identity, false),
        BackgroundProcessSettlement {
            expected: same_id.identity.clone(),
            terminal: BackgroundProcessTerminal::RuntimeEnded(wrong_runtime),
            body: "fixture stale runtime".into(),
        },
    ] {
        assert_eq!(
            worker
                .settle_background_process(stale, guard())
                .await
                .unwrap(),
            BackgroundSettlementOutcome::Ignored
        );
    }
    let BackgroundSettlementOutcome::Settled {
        admission: MessageAdmission::Delivered(delivered),
        projection,
        wake: Some(wake),
        ..
    } = worker
        .settle_background_process(settlement(&same_id.identity, false), guard())
        .await
        .unwrap()
    else {
        panic!("normal completion must return one delivery and the current runnable agent");
    };
    assert_eq!(wake.session_id, session);
    assert_eq!(projection.previous, revision(version));
    assert_eq!(
        db.revisions().await,
        (
            projection.committed,
            projection.committed,
            projection.committed
        )
    );
    assert!(peer.background_process(&key).await.unwrap().is_none());
    check_origin(&mut db, &same_id.identity, false, delivered).await;

    let quiet_key = key_for(&session, quiet_id);
    let quiet = worker
        .background_process(&quiet_key)
        .await
        .unwrap()
        .unwrap()
        .identity;
    let baseline = db.revisions().await;
    db.guard_deletion(true).await;
    assert!(
        worker
            .settle_background_process(settlement(&quiet, true), guard())
            .await
            .is_err()
    );
    assert!(peer.background_process(&quiet_key).await.unwrap().is_some());
    assert_eq!(db.revisions().await, baseline);
    assert_eq!(db.count("inbox").await, 1);
    assert_eq!(db.count("inbox_receipt").await, 1);
    db.guard_deletion(false).await;
    let cancelled = RunWriteGuard::new(|| Err(StoreError::WriteCancelled));
    assert!(matches!(
        worker
            .settle_background_process(settlement(&quiet, true), cancelled)
            .await,
        Err(StoreError::WriteCancelled)
    ));
    let (a, b) = tokio::join!(
        worker.settle_background_process(settlement(&quiet, true), guard()),
        peer.settle_background_process(settlement(&quiet, true), guard()),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let outcome = if a == BackgroundSettlementOutcome::Ignored {
        b
    } else {
        assert_eq!(b, BackgroundSettlementOutcome::Ignored);
        a
    };
    let BackgroundSettlementOutcome::Settled {
        admission: MessageAdmission::Delivered(delivered),
        projection: ReceiptVersions {
            previous,
            committed,
        },
        wake: None,
        ..
    } = outcome
    else {
        panic!("one Runtime retirement must settle quietly: {outcome:?}");
    };
    assert_eq!(previous, baseline.0);
    assert_eq!(committed, previous + 1);
    assert_eq!(db.count("inbox").await, 2);
    assert_eq!(db.count("inbox_receipt").await, 2);
    check_origin(&mut db, &quiet, true, delivered).await;

    let abandoned = worker
        .abandon_background_processes(AbandonBackgroundProcesses {
            product: PRODUCT,
            session_id: &session,
            processes: &[(AGENT, abandoned_id)],
        })
        .await
        .unwrap();
    assert_eq!(abandoned.removed.len(), 1);
    let unchanged = db.revisions().await;
    assert_eq!(
        peer.confirm_run_commit(finish)
            .await
            .unwrap()
            .map(|receipt| receipt.version),
        Some(version)
    );
    assert_eq!(replayed(worker.commit_run(finish).await.unwrap()), version);
    assert_eq!(db.count("background_process").await, 0);
    assert_eq!(db.revisions().await, unchanged);

    page_and_abandon(worker, peer, &mut db, &session).await;
    check_process_reads(worker, peer).await;
}

async fn same_local_ids<P>(worker: P, peer: P, mut db: Inspect)
where
    P: BackgroundProcessStore + ProcessReadStore,
{
    let session = "shared-session";
    let process = "shared-process";
    db.seed_same_local_ids().await;
    let primary = key_for(session, process);
    let other = BackgroundProcessKey {
        product_id: OTHER.product_id.into(),
        ..primary.clone()
    };
    let first = peer.background_process(&primary).await.unwrap().unwrap();
    let second = peer.background_process(&other).await.unwrap().unwrap();
    assert_eq!(first.identity.key, primary);
    assert_eq!(second.identity.key, other);
    assert_eq!(first.identity.call_id, second.identity.call_id);
    for registration in [&first, &second] {
        let key = &registration.identity.key;
        assert_eq!(registration.note, key.product_id);
        let page = peer
            .background_processes(&key.product_id, &key.session_id, &key.agent_id, 10, None)
            .await
            .unwrap();
        assert_eq!(page.processes, [registration.clone()]);
    }

    db.seed_same_local_process_history().await;
    for (product, registration) in [(PRODUCT, &first), (OTHER, &second)] {
        let (registered, history) = directory_open(&peer, product, session).await.unwrap();
        assert!(history.is_empty());
        assert_eq!(registered.len(), 1);
        assert_eq!(registered[0].registration.as_ref(), Some(registration));
        assert_eq!(registered[0].record.entry.note, product.product_id);

        let log = peer
            .process_log_source(
                ObserveAuthorization::Request(product),
                &registration.identity.key,
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(log.identity, registration.identity);
        let expected_path = format!("/{}/log", product.product_id);
        assert_eq!(log.log_path.as_deref(), Some(expected_path.as_str()));
        assert_eq!(log.config.unwrap().provenance.product_id, product.product_id);
    }

    let page = worker.background_process_page(1, None).await.unwrap();
    assert_eq!(page.processes, [first.clone()]);
    let next = peer
        .background_process_page(1, Some(&page.next_cursor.unwrap()))
        .await
        .unwrap();
    assert_eq!(next.processes, [second.clone()]);

    // Deliberately oppose product and local process ordering. The global
    // patrol must resume in primary-key order across a product boundary.
    db.execute(
        "INSERT INTO background_process
            (product_id, session_id, agent_id, process_id, call_id, device_id, note, registered_at)
         SELECT product_id, session_id, agent_id, 'earlier-process', call_id, device_id, note, registered_at
         FROM background_process WHERE product_id = 'bp-other'",
    ).await;
    let page = worker.background_process_page(1, None).await.unwrap();
    assert_eq!(page.processes, [first.clone()]);
    let next = peer
        .background_process_page(2, page.next_cursor.as_ref())
        .await
        .unwrap();
    let mut earlier = other.clone();
    earlier.process_id = "earlier-process".into();
    assert_eq!(
        next.processes.iter().map(|process| &process.identity.key).collect::<Vec<_>>(),
        [&earlier, &other]
    );
    let end = peer.background_process_page(1, next.next_cursor.as_ref()).await.unwrap();
    assert!(end.processes.is_empty());
    assert!(end.next_cursor.is_none());
    let wrapped = peer.background_process_page(1, end.next_cursor.as_ref()).await.unwrap();
    assert_eq!(wrapped.processes, [first.clone()]);
    db.execute("DELETE FROM background_process WHERE product_id = 'bp-other' AND process_id = 'earlier-process'").await;

    let result = worker
        .settle_background_process(settlement(&first.identity, false), guard())
        .await
        .unwrap();
    let BackgroundSettlementOutcome::Settled {
        product_id,
        projection,
        wake: Some(wake),
        ..
    } = result else {
        panic!("expected a settlement for the first product: {result:?}");
    };
    assert_eq!(product_id, PRODUCT.product_id);
    assert_eq!(wake.product_id, PRODUCT.product_id);
    assert_eq!(projection.previous, 4);
    assert_eq!(projection.committed, 5);
    assert!(peer.background_process(&primary).await.unwrap().is_none());
    assert_eq!(peer.background_process(&other).await.unwrap(), Some(second.clone()));
    assert_eq!(db.product_revisions(OTHER).await, (4, 0, 1));
    assert_eq!(db.count("inbox WHERE product_id = 'bp-fixture'").await, 1);
    assert_eq!(db.count("inbox WHERE product_id = 'bp-other'").await, 0);

    let (registered, history) = directory_open(&peer, PRODUCT, session).await.unwrap();
    assert!(registered.is_empty());
    assert_eq!(history.len(), 1);
    assert!(matches!(history[0].record.state, ProcessState::Completed));
    let (registered, history) = directory_open(&peer, OTHER, session).await.unwrap();
    assert!(history.is_empty());
    assert_eq!(registered.len(), 1);
    assert_eq!(registered[0].registration.as_ref(), Some(&second));
    assert!(matches!(registered[0].record.state, ProcessState::Unknown));

    assert!(matches!(
        peer.settle_background_process(settlement(&second.identity, false), guard()).await.unwrap(),
        BackgroundSettlementOutcome::Settled { product_id, .. } if product_id == OTHER.product_id
    ));
    assert_eq!(db.product_revisions(PRODUCT).await, (5, 5, 5));
    assert_eq!(db.product_revisions(OTHER).await, (5, 5, 5));
    assert_eq!(db.count("inbox WHERE product_id = 'bp-fixture'").await, 1);
    assert_eq!(db.count("inbox WHERE product_id = 'bp-other'").await, 1);
    assert_eq!(db.count("background_process").await, 0);

    db.execute("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
                VALUES ('bp-other', 'shared-session', 'main', 1.0)").await;
    let historical_log = peer
        .process_log_source(ObserveAuthorization::Request(PRODUCT), &primary, Some("shared-call"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(historical_log.log_path.as_deref(), Some("/bp-fixture/log"));
    assert!(historical_log.config.is_some());
}

async fn directory_open(
    store: &impl ProcessReadStore,
    product: ProductSource<'_>,
    session: &str,
) -> Result<(Vec<ProcessDirectoryEntry>, Vec<ProcessDirectoryEntry>), ObserveError> {
    let ProcessDirectoryResult::Open { registered, history, .. } = store.process_directory(
        ObserveAuthorization::Request(product), session, ProcessDirectoryRead::Open,
    ).await? else { panic!("expected directory snapshot"); };
    Ok((registered.entries, history.entries))
}

async fn check_cold_process_history<P>(writer: P, reader: P, mut db: Inspect)
where
    P: CreateSessionWithBackground + ProcessReadStore + ObserveStore + DebugJournalStore,
{
    db.execute(INSERT_PRODUCTS).await;
    let created = writer.create_session_current(NewSession {
        product: PRODUCT,
        request_id: "process-directory-work",
        main_agent_id: AGENT,
        metadata: None,
    }, CreationBackground::default()).await.unwrap();
    let SessionAdmission::Created(session) = created else { panic!("expected a new session") };
    let key = key_for(&session, "fixture-process");
    let auth = ObserveAuthorization::Request(PRODUCT);
    db.execute("UPDATE view_agent SET process_directory_rev = 2
                WHERE product_id = 'bp-fixture' AND parent_agent_id IS NULL").await;
    let mut measurements = Vec::new();

    // Keep both measured pages full and identical while adding 1000 older rows.
    for (first, last) in [(1001, 1136), (1, 1000)] {
        db.seed_cold_processes(&session, first, last, 0).await;
        let journal_before = db.journal_reads().await;
        let before = db.directory_read_work().await;
        let ProcessDirectoryResult::Open { position, registered, history } =
            reader.process_directory(auth, &session, ProcessDirectoryRead::Open).await.unwrap()
        else { panic!("expected an opening page") };
        let after_open = db.directory_read_work().await;
        assert!(registered.entries.is_empty());
        assert_eq!(history.entries.len(), PROCESS_DIRECTORY_PAGE as usize);
        assert_eq!(history.entries[0].record.call_id, "call-1136");
        let before_seq = history.before.unwrap();
        assert_eq!(before_seq, 1073);

        let ProcessDirectoryResult::Page(page) = reader.process_directory(
            auth, &session, ProcessDirectoryRead::Page {
                generation: position.generation, registered: false, before: before_seq,
            },
        ).await.unwrap() else { panic!("expected a history page") };
        let after_page = db.directory_read_work().await;
        assert_eq!(page.entries.len(), PROCESS_DIRECTORY_PAGE as usize);
        assert_eq!(page.entries[0].record.call_id, "call-1072");
        assert_eq!(page.entries.last().unwrap().record.call_id, "call-1009");

        let ProcessDirectoryResult::Changes { position: latest, entries } = reader.process_directory(
            auth, &session, ProcessDirectoryRead::Changes {
                generation: position.generation, after: 1,
            },
        ).await.unwrap() else { panic!("expected a directory change") };
        let after_changes = db.directory_read_work().await;
        let [changed] = entries.as_slice() else { panic!("expected exactly one changed process") };
        assert_eq!(latest.revision, 2);
        assert_eq!(changed.record.call_id, "call-1136");
        assert!(!changed.record.registered);
        assert!(matches!(changed.record.state, ProcessState::Completed));

        let log = reader.process_log_source(auth, &key, Some("call-1001")).await.unwrap().unwrap();
        let after_log = db.directory_read_work().await;
        assert_eq!(log.identity.key, key);
        assert_eq!(log.identity.call_id, "call-1001");
        assert_eq!(log.log_path.as_deref(), Some("/fixture/log-1001"));
        assert_eq!(db.journal_reads().await, journal_before);
        measurements.push([
            after_open - before, after_page - after_open,
            after_changes - after_page, after_log - after_changes,
        ]);
    }
    let (metric, allowance) = match db {
        Inspect::Postgres(_) => ("PostgreSQL shared buffer accesses", 8),
        Inspect::Mysql(_) => ("MySQL index and table row reads", 0),
    };
    let (short, long) = (measurements[0], measurements[1]);
    eprintln!("{metric} on process directory (open, page, changes, log), short {short:?}, long {long:?}");
    if long[1] > short[1] + allowance
        && let Inspect::Mysql(conn) = &mut db
    {
        let plan: String = query_scalar(
            "EXPLAIN ANALYZE
             SELECT b.agent_id, b.process_id, b.call_id, b.device_id, b.stable_device_id,
                    b.runtime_instance_id, b.workspace_id, b.note, b.registered_at, b.registered,
                    b.outcome, b.started_at, b.finished_at, b.duration_ms, b.start_seq, b.rev
             FROM view_process_directory b
             WHERE b.product_id = ? AND b.session_id = ? AND b.registered = ?
               AND b.start_seq < ?
             ORDER BY b.start_seq DESC LIMIT ?",
        ).bind(PRODUCT.product_id).bind(&session).bind(false).bind(1073_i64)
            .bind(PROCESS_DIRECTORY_PAGE + 1).fetch_one(conn).await.unwrap();
        eprintln!("MySQL history page plan:\n{plan}");
    }
    for (short_work, long_work) in short.into_iter().zip(long) {
        assert!(short_work > 0 && long_work > 0, "{metric} must observe each request");
        assert!(
            long_work <= short_work + allowance,
            "{metric} grew with cold process history: {short:?} -> {long:?}",
        );
    }

    let before_debug = db.journal_reads().await;
    let page = reader.journal(
        PRODUCT, ObserveTarget { session_id: &session, agent_id: AGENT },
        JournalWindow { limit: 1, before_seq: None },
    ).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert!(db.journal_reads().await > before_debug, "the fixture must count Debug journal reads");
}

enum WriteInspect {
    Sqlite(rusqlite::Connection),
    Network(Inspect),
}

impl WriteInspect {
    async fn seed_cold_history(&mut self, session: &str, first: i32) {
        const LAST: i32 = 1136;
        const OFFSET: i32 = 10_000;
        match self {
            Self::Network(db) => db.seed_cold_processes(session, first, LAST, OFFSET).await,
            Self::Sqlite(db) => {
                let rows = db.execute(
                    "WITH RECURSIVE numbers(i) AS (VALUES (?4) UNION ALL SELECT i + 1 FROM numbers WHERE i < ?5)
                     INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id,
                         device_id, call_id, note, log_path, start_seq, registered_at, registered, outcome, rev)
                     SELECT ?1, ?2, ?3, 'fixture-process', 'fixture-device', printf('call-%04d', i),
                         'Fixture process', printf('/fixture/log-%04d', i), i + ?6, i, 0, 'completed', 1
                     FROM numbers",
                    rusqlite::params![PRODUCT.product_id, session, AGENT, first, LAST, OFFSET],
                ).unwrap();
                assert_eq!(rows, usize::try_from(LAST - first + 1).unwrap());
            }
        }
    }

    async fn directory_writes(&mut self) -> u64 {
        match self {
            Self::Network(db) => db.directory_writes().await,
            Self::Sqlite(db) => {
                let rows: i64 = db.query_row("SELECT count FROM fixture_directory_writes", [], |row| {
                    row.get(0)
                }).unwrap();
                rows.try_into().unwrap()
            }
        }
    }
}

async fn check_cold_process_writes<P>(writer: P, reader: P, mut db: WriteInspect)
where
    P: CreateSessionWithBackground + ScheduledAdmissionStore + RunIntakeStore + RunCommitStore
        + LeaseStore + BackgroundProcessStore + ProcessReadStore,
{
    for (request_id, first) in [("short-history", 1001), ("long-history", 1)] {
        let (session, token, expected) = start_run(&writer, request_id).await;
        // The seeded rows occupy a separate sequence range from this Run.
        db.seed_cold_history(&session, first).await;
        // Snapshot the live directory position before either operation.
        let auth = ObserveAuthorization::Request(PRODUCT);
        let ProcessDirectoryResult::Position(opened) = reader.process_directory(
            auth, &session, ProcessDirectoryRead::Position,
        ).await.unwrap() else { panic!("expected directory position") };
        let key = key_for(&session, "measured-process");
        let rows = [ending("first", Some((&key.process_id, "measured-call", "runtime-A")))];
        let batch = RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT,
            run_id: RUN, lease: &token, expected, rows: &rows,
        };
        let journal = match &mut db {
            WriteInspect::Network(db) => Some(db.journal_reads().await),
            WriteInspect::Sqlite(_) => None,
        };
        let before = db.directory_writes().await;
        let version = committed(writer.commit_run(batch).await.unwrap());
        let created = db.directory_writes().await;
        assert_eq!(replayed(reader.commit_run(batch).await.unwrap()), version);
        let replay = db.directory_writes().await;
        let process = reader.background_process(&key).await.unwrap().unwrap();
        assert!(writer.release_lease(&session, AGENT, &token).await.unwrap());
        assert!(matches!(
            reader.settle_background_process(settlement(&process.identity, false), guard()).await.unwrap(),
            BackgroundSettlementOutcome::Settled { .. }
        ));
        let settled = db.directory_writes().await;
        let ProcessDirectoryResult::Changes { entries, .. } = reader.process_directory(
            auth, &session, ProcessDirectoryRead::Changes {
                generation: opened.generation, after: opened.revision + 1,
            },
        ).await.unwrap() else { panic!("expected directory changes") };
        let [changed] = entries.as_slice() else { panic!("expected one completed entry") };
        assert_eq!(changed.record.call_id, process.identity.call_id);
        assert!(matches!(changed.record.state, ProcessState::Completed));
        let writes = [created - before, replay - created, settled - replay];
        eprintln!("{request_id} directory rows written for registration, replay, settlement: {writes:?}");
        assert_eq!(writes, [1, 0, 1]);
        if let (WriteInspect::Network(db), Some(journal)) = (&mut db, journal) {
            assert_eq!(db.journal_reads().await, journal);
        }
    }
}

// @proves DO-12 DO-13
async fn check_process_reads<P>(worker: &P, peer: &P)
where
    P: CreateSessionWithBackground + ScheduledAdmissionStore + RunIntakeStore + RunCommitStore + LeaseStore + BackgroundProcessStore + ProcessReadStore,
{
    let (session, token, before) = start_run(worker, "bp-read-create").await;
    let key = key_for(&session, "P🧪");
    let execution_call = format!("{session}/{AGENT}/{RUN}/{}", "原调用".repeat(85));
    let mut result = ending("first", Some((&key.process_id, &execution_call, "runtime-A")));
    let bp = result.content.get_mut("background_process").unwrap();
    bp["note"] = json!("后台进程 🧪");
    bp["command"] = json!("echo 后台 🚀 && sleep 60");
    bp["cwd"] = json!("/工作目录/项目");
    let version = committed(worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: before,
        rows: &[result],
    }).await.unwrap());

    let (registered, history) = directory_open(peer, PRODUCT, &session).await.unwrap();
    assert!(history.is_empty());
    assert_eq!(registered.len(), 1);
    assert!(registered[0].record.registered);
    assert_eq!(registered[0].record.entry.note, "后台进程 🧪");
    assert_eq!(registered[0].record.entry.command, "echo 后台 🚀 && sleep 60");
    assert_eq!(registered[0].record.entry.cwd, "/工作目录/项目");
    assert_eq!(registered[0].record.call_id, execution_call);
    let registration = registered[0].registration.as_ref().unwrap();
    assert_eq!(registration.identity.key, key);
    assert_eq!(registration.identity.call_id, execution_call);
    assert_eq!(registration.command, "echo 后台 🚀 && sleep 60");
    assert_eq!(registration.cwd, "/工作目录/项目");
    let source = peer.process_log_source(
        ObserveAuthorization::Request(PRODUCT),
        &key,
        Some(&execution_call),
    )
        .await.unwrap().unwrap();
    assert_eq!(source.identity, registration.identity);
    assert_eq!(source.workspace_id.as_deref(), Some("original-workspace"));
    assert_eq!(source.log_path.as_deref(), Some("/fixture/log"));
    assert!(source.config.is_some());
    let auth = ObserveAuthorization::Request(PRODUCT);
    let ProcessDirectoryResult::Open { position, registered, history } =
        peer.process_directory(auth, &session, ProcessDirectoryRead::Open).await.unwrap()
    else { panic!("expected a directory snapshot"); };
    assert_eq!(registered.entries.len(), 1);
    assert_eq!(registered.entries[0].record.call_id, execution_call);
    assert!(history.entries.is_empty());

    assert!(matches!(directory_open(peer, OTHER, &session).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))));
    assert!(matches!(peer.process_log_source(ObserveAuthorization::Request(OTHER), &key, Some(&execution_call)).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))));
    let wrong_key = key_for(&session, "p🧪");
    assert!(peer.process_log_source(ObserveAuthorization::Request(PRODUCT), &wrong_key, Some(&execution_call))
        .await.unwrap().is_none());
    assert!(peer.process_log_source(ObserveAuthorization::Request(PRODUCT), &key, Some("first"))
        .await.unwrap().is_none());
    assert!(peer.process_log_source(ObserveAuthorization::Request(PRODUCT), &key, Some("FIRST"))
        .await.unwrap().is_none());

    let replacement_call = format!("{session}/{AGENT}/{RUN}/{}", "新调用".repeat(85));
    let replacement = ending("second", Some((&key.process_id, &replacement_call, "runtime-A")));
    committed(worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: version,
        rows: &[replacement],
    }).await.unwrap());
    let (registered, history) = directory_open(peer, PRODUCT, &session).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(registered.len(), 1);
    let current = registered[0].registration.as_ref().unwrap();
    assert_eq!(current.identity.call_id, replacement_call);
    let ProcessDirectoryResult::Changes { position: latest, entries } = peer.process_directory(
        auth,
        &session,
        ProcessDirectoryRead::Changes { generation: position.generation, after: position.revision },
    ).await.unwrap() else { panic!("expected directory changes"); };
    assert_eq!(latest.revision, position.revision + 1);
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|entry| entry.revision == latest.revision));
    assert!(!entries[0].record.registered);
    assert!(entries[1].record.registered);
    let ProcessDirectoryResult::Page(history) = peer.process_directory(
        auth,
        &session,
        ProcessDirectoryRead::Page {
            generation: position.generation, registered: false, before: entries[1].start_seq,
        },
    ).await.unwrap() else { panic!("expected a directory history page"); };
    assert_eq!(history.entries.len(), 1);
    assert_eq!(history.entries[0].record.call_id, execution_call);
    let current_source = peer.process_log_source(
        ObserveAuthorization::Request(PRODUCT),
        &key,
        Some(&replacement_call),
    )
        .await.unwrap().unwrap();
    assert!(!current_source.handle_replaced);
    let replaced_source = peer.process_log_source(
        ObserveAuthorization::Request(PRODUCT),
        &key,
        Some(&execution_call),
    )
        .await.unwrap().unwrap();
    assert!(replaced_source.handle_replaced);
    assert_eq!(replaced_source.identity.call_id, execution_call);

    assert!(worker.release_lease(&session, AGENT, &token).await.unwrap());
    assert!(matches!(worker.settle_background_process(settlement(&current.identity, false), guard())
        .await.unwrap(), BackgroundSettlementOutcome::Settled { .. }));
    let (registered, history) = directory_open(peer, PRODUCT, &session).await.unwrap();
    assert!(registered.is_empty());
    assert_eq!(history.len(), 2);
    let old_record = &history.iter().find(|entry| entry.record.call_id == execution_call).unwrap().record;
    assert!(!old_record.registered);
    assert!(matches!(old_record.state, ProcessState::Unknown));
    assert_eq!(old_record.entry.command, "echo 后台 🚀 && sleep 60");
    assert_eq!(old_record.entry.cwd, "/工作目录/项目");
    let new_record = &history.iter().find(|entry| entry.record.call_id == replacement_call).unwrap().record;
    assert!(!new_record.registered);
    assert!(matches!(new_record.state, ProcessState::Completed));
    assert_eq!(new_record.entry.command, "sleep 60");
    assert_eq!(new_record.entry.cwd, "/fixture/work");
    let historical = peer.process_log_source(
        ObserveAuthorization::Request(PRODUCT),
        &key,
        Some(&execution_call),
    )
        .await.unwrap().unwrap();
    assert_eq!(historical.identity, source.identity);
    assert_eq!(historical.log_path, source.log_path);
    assert!(historical.handle_replaced);
}

#[tokio::test]
async fn sqlite_imported_process_cannot_supply_registration_or_log_source() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("process-origin.db");
    let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(INSERT_PRODUCTS).unwrap();
    let SessionAdmission::Created(session) = store.create_session_current(NewSession {
        product: PRODUCT, request_id: "fork-target", main_agent_id: AGENT, metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("fixture session must be new") };
    let fact = json!({"call_id": "source-call", "background_process": {
        "process_id": "source-process", "device_id": "source-device", "log_path": "/source/log"
    }}).to_string();
    let digest = format!("{:x}", Sha256::digest(fact.as_bytes()));
    db.execute(
        "INSERT INTO journal (product_id, session_id, agent_id, seq, type, call_id,
                              occurred_at, format_version, content, content_digest, imported)
         VALUES (?1, ?2, ?3, 2, 'tool.ended', 'source-call', 1.0, 3, ?4, ?5, 1)",
        rusqlite::params![PRODUCT.product_id, session, AGENT, fact, &digest[..16]],
    ).unwrap();
    let (registered, history) = directory_open(&store, PRODUCT, &session).await.unwrap();
    assert!(registered.is_empty());
    assert!(history.is_empty());
    let key = key_for(&session, "source-process");
    assert!(store.process_log_source(ObserveAuthorization::Request(PRODUCT), &key, Some("source-call"))
        .await.unwrap().is_none());
}

async fn check_process_config(
    peer: &impl BackgroundProcessStore,
    db: &mut Inspect,
    identity: &BackgroundProcessIdentity,
) {
    let snapshot = peer.background_process_config(identity).await.unwrap().unwrap();
    assert_eq!(snapshot.provenance.product_id, PRODUCT.product_id);
    assert_eq!(snapshot.provenance.product_auth_version, 1);
    assert_eq!(snapshot.provenance.product_key_version, 1);
    assert_eq!(snapshot.value.len(), 2);
    assert_eq!(snapshot.value["devices"]["list"][0]["id"], "resolved-device");
    assert_eq!(snapshot.value["devices"]["list"][0]["token"]["$secret"]["ct"], "fixture");
    assert_eq!(snapshot.value["workspaces"]["active"], "original-workspace");
    assert_eq!(snapshot.value["workspaces"]["list"][0]["device"], "resolved-device");
    for wrong in [
        BackgroundProcessIdentity { call_id: format!("{}/superseded", identity.call_id), ..identity.clone() },
        BackgroundProcessIdentity { device_id: identity.device_id.to_uppercase(), ..identity.clone() },
        BackgroundProcessIdentity { stable_device_id: None, ..identity.clone() },
        BackgroundProcessIdentity { runtime_instance_id: Some("other-runtime".into()), ..identity.clone() },
    ] {
        assert!(peer.background_process_config(&wrong).await.unwrap().is_none());
    }
    for (set, restore) in [
        ("product_auth_version = 2", "product_auth_version = 1"),
        ("product_key_version = 2", "product_key_version = 1"),
        ("status = 'disabled'", "status = 'enabled'"),
    ] {
        db.execute(&format!("UPDATE products SET {set} WHERE id = 'bp-fixture'")).await;
        assert!(peer.background_process_config(identity).await.unwrap().is_none());
        db.execute(&format!("UPDATE products SET {restore} WHERE id = 'bp-fixture'")).await;
    }
    let restored = peer.background_process_config(identity).await.unwrap().unwrap();
    assert_eq!(snapshot.config_seq, restored.config_seq);
    assert_eq!(snapshot.value, restored.value);
}

async fn start_run<P>(provider: &P, request_id: &str) -> (String, LeaseToken, RunVersion)
where
    P: CreateSessionWithBackground + ScheduledAdmissionStore + RunIntakeStore + RunCommitStore + LeaseStore,
{
    let SessionAdmission::Created(session) = provider
        .create_session_current(NewSession {
            product: PRODUCT,
            request_id,
            main_agent_id: AGENT,
            metadata: None,
        }, CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("fixture must create a session");
    };
    let config = json!({
        "devices": {"list": [{
            "id": "resolved-device", "type": "http", "root": "/fixture",
            "base_url": "http://127.0.0.1:9",
            "token": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "fixture"}},
        }]},
        "workspaces": {"active": "original-workspace", "list": [{
            "id": "original-workspace", "device": "resolved-device", "path": "/fixture",
        }]},
        "agent": {"name": AGENT, "model_policy": {"model_id": "fixture-model"}},
        "models": [{
            "id": "fixture-model", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
    });
    let (agent_id, accepted) = provider
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: AGENT,
            request_id: "start",
            body: "fixture",
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(agent_id, AGENT);
    assert!(matches!(accepted.admission, MessageAdmission::Delivered(_)));
    let lease = provider
        .acquire_lease(&session, AGENT, "first-owner")
        .await
        .unwrap()
        .unwrap()
        .token;
    let snapshot = provider
        .open_run(&session, AGENT, RUN, &lease)
        .await
        .unwrap()
        .unwrap()
        .snapshot;
    let calls = ["first", "second", "third", "fourth", "plain"];
    let mut rows = vec![
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [], "message": {
                    "role": "assistant", "content": "", "tool_calls": calls.map(|id| json!({
                        "id": id, "name": "fixture", "arguments": {},
                    })),
                },
            }),
        ),
    ];
    rows.extend(calls.map(|id| {
        row(
            RunRowKind::ToolDispatched,
            &format!("dispatch-{id}"),
            json!({
                "call_id": id, "arguments": {}, "allow_basis": {"kind": "fixture"},
            }),
        )
    }));
    let version = committed(
        provider
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &lease,
                expected: snapshot.version,
                rows: &rows,
            })
            .await
            .unwrap(),
    );
    (session, lease, version)
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn ending(call_id: &str, start: Option<(&str, &str, &str)>) -> RunCommitRow {
    let mut content = json!({
        "call_id": call_id, "outcome": "completed", "message": {
            "role": "tool", "tool_call_id": call_id, "content": "background_process",
        },
    });
    if let Some((process_id, execution_call_id, runtime_instance_id)) = start {
        content["background_process"] = json!({
            "process_id": process_id, "execution_call_id": execution_call_id,
            "workspace": "original-workspace", "device_id": "resolved-device",
            "stable_device_id": "device-stable", "runtime_instance_id": runtime_instance_id,
            "note": "fixture note", "command": "sleep 60", "cwd": "/fixture/work",
            "reason": "inbox", "log_path": "/fixture/log",
        });
    }
    row(RunRowKind::ToolEnded, &format!("end-{call_id}"), content)
}

fn committed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("fixture batch must commit exactly once");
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

fn revision(version: RunVersion) -> i64 {
    i64::try_from(version.revision).unwrap()
}

fn key_for(session: &str, process: &str) -> BackgroundProcessKey {
    BackgroundProcessKey {
        product_id: PRODUCT.product_id.to_owned(),
        session_id: session.into(),
        agent_id: AGENT.into(),
        process_id: process.into(),
    }
}

fn guard() -> RunWriteGuard {
    RunWriteGuard::unrestricted()
}

fn observed(identity: &BackgroundProcessIdentity) -> BackgroundProcessObservation {
    BackgroundProcessObservation {
        process_id: identity.key.process_id.clone(),
        stable_device_id: identity.stable_device_id.clone().unwrap(),
        runtime_instance_id: identity.runtime_instance_id.clone().unwrap(),
    }
}

fn settlement(
    identity: &BackgroundProcessIdentity,
    runtime_ended: bool,
) -> BackgroundProcessSettlement {
    let observation = observed(identity);
    let terminal = if runtime_ended {
        BackgroundProcessTerminal::RuntimeEnded(observation)
    } else {
        BackgroundProcessTerminal::Exited {
            observation,
            exit_code: Some(0),
            terminated: false,
            timing: BackgroundProcessTiming {
                started_at: Some(4.0),
                finished_at: Some(3.0),
                duration_ms: Some(8.5),
            },
        }
    };
    BackgroundProcessSettlement {
        expected: identity.clone(),
        terminal,
        body: "fixture terminal".into(),
    }
}

async fn check_origin(
    db: &mut Inspect,
    id: &BackgroundProcessIdentity,
    quiet: bool,
    receipt: InboxReceipt,
) {
    let outcome = if quiet { "lost" } else { "completed" };
    let request = format!(
        "process:{}",
        json!([id.call_id, id.key.process_id, outcome])
    );
    let (source, wake, origin, arrival, received_at) = db.notice(&request).await;
    assert_eq!(source, request);
    assert_eq!(wake, !quiet);
    assert_eq!(
        receipt,
        InboxReceipt {
            arrival,
            received_at
        }
    );
    assert!(received_at > 0.0 && received_at <= db.now().await);
    let mut expected = json!({
        "process_id": id.key.process_id, "call_id": id.call_id, "device_id": id.device_id, "outcome": outcome,
    });
    if quiet {
        expected["reason"] = json!("runtime_ended");
        expected["stable_device_id"] = json!(id.stable_device_id);
        expected["runtime_instance_id"] = json!(id.runtime_instance_id);
    } else {
        expected["started_at"] = json!(4.0);
        expected["finished_at"] = json!(3.0);
        expected["duration_ms"] = json!(8.5);
    }
    assert_eq!(serde_json::from_str::<Value>(&origin).unwrap(), expected);
}

async fn page_and_abandon<P>(worker: &P, peer: &P, db: &mut Inspect, session: &str)
where
    P: BackgroundProcessStore + LeaseStore,
{
    db.seed_page().await;
    let first = peer
        .background_process_page(usize::MAX, None)
        .await
        .unwrap();
    assert_eq!(first.processes.len(), 100);
    let cursor = first.next_cursor.unwrap();
    assert_eq!(cursor.process_id, "p099");
    let request = AbandonBackgroundProcesses {
        product: PRODUCT,
        session_id: session,
        processes: &[(AGENT, "p099")],
    };
    assert!(matches!(
        worker
            .abandon_background_processes(AbandonBackgroundProcesses {
                product: OTHER,
                ..request
            })
            .await,
        Err(StoreError::AgentNotFound)
    ));
    for product in [
        ProductSource {
            product_auth_version: 2,
            ..PRODUCT
        },
        ProductSource {
            product_key_version: 2,
            ..PRODUCT
        },
        ProductSource {
            expires_at: 0.0,
            ..PRODUCT
        },
    ] {
        assert!(matches!(
            worker
                .abandon_background_processes(AbandonBackgroundProcesses { product, ..request })
                .await,
            Err(StoreError::UnverifiedProduct)
        ));
    }
    let previous = db.revisions().await;
    let removed = worker.abandon_background_processes(request).await.unwrap();
    assert_eq!(removed.removed.len(), 1);
    assert_eq!(
        removed.projections[0].versions,
        ReceiptVersions {
            previous: previous.0,
            committed: previous.0 + 1
        }
    );
    assert!(
        peer.abandon_background_processes(request)
            .await
            .unwrap()
            .removed
            .is_empty()
    );
    let second = peer
        .background_process_page(usize::MAX, Some(&cursor))
        .await
        .unwrap();
    assert_eq!(second.processes.len(), 20);
    assert_eq!(second.processes[0].identity.key.process_id, "p100");
    assert!(second.next_cursor.is_none());
    let scoped = peer
        .background_processes(PRODUCT.product_id, session, AGENT, 1, Some("p099"))
        .await
        .unwrap();
    let subject = &scoped.processes[0].identity;
    assert_eq!(&subject.key, &second.processes[0].identity.key);

    let old = worker
        .acquire_lease(session, AGENT, "old")
        .await
        .unwrap()
        .unwrap()
        .token;
    db.execute("UPDATE lease SET expires_at = 0").await;
    assert!(matches!(
        worker.abandon_background_process_exact(subject, &old).await,
        Err(StoreError::LeaseDenied)
    ));
    let fresh = peer
        .acquire_lease(session, AGENT, "fresh")
        .await
        .unwrap()
        .unwrap()
        .token;
    let mut superseded = subject.clone();
    superseded.call_id = "superseded-call".into();
    assert!(
        worker
            .abandon_background_process_exact(&superseded, &fresh)
            .await
            .unwrap()
            .removed
            .is_empty()
    );
    assert_eq!(
        worker
            .abandon_background_process_exact(subject, &fresh)
            .await
            .unwrap()
            .removed,
        [subject.clone()]
    );
    assert!(
        peer.background_process(&subject.key)
            .await
            .unwrap()
            .is_none()
    );
    let wrap = peer
        .background_process_page(1, second.next_cursor.as_ref())
        .await
        .unwrap();
    assert_eq!(wrap.processes[0].identity.key.process_id, "p000");

    let racing = &second.processes[1].identity;
    let request = AbandonBackgroundProcesses {
        processes: &[(AGENT, racing.key.process_id.as_str())],
        ..request
    };
    let (before, _, inbox_rev) = db.revisions().await;
    let inbox = db.count("inbox").await;
    let journal = db.count("journal").await;
    let (abandoned, settled) = tokio::join!(
        worker.abandon_background_processes(request),
        peer.settle_background_process(settlement(racing, true), guard()),
    );
    let abandoned = abandoned.unwrap();
    let next = before + 1;
    match settled.unwrap() {
        BackgroundSettlementOutcome::Ignored => {
            assert_eq!(abandoned.removed, [racing.clone()]);
            assert_eq!(db.revisions().await, (next, next, inbox_rev));
            assert_eq!(db.count("inbox").await, inbox);
        }
        BackgroundSettlementOutcome::Settled {
            admission: MessageAdmission::Delivered(_),
            wake: None,
            ..
        } => {
            assert_eq!(abandoned, Default::default());
            assert_eq!(db.revisions().await, (next, next, next));
            assert_eq!(db.count("inbox").await, inbox + 1);
        }
        other => panic!("unexpected result of abandonment racing settlement: {other:?}"),
    }
    assert!(
        peer.background_process(&racing.key)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(db.count("journal").await, journal);
}

enum Inspect {
    Postgres(PgConnection),
    Mysql(MySqlConnection),
}

impl Inspect {
    async fn execute(&mut self, sql: &str) {
        match self {
            Self::Postgres(conn) => {
                conn.execute(raw_sql(sql)).await.unwrap();
            }
            Self::Mysql(conn) => {
                conn.execute(raw_sql(sql)).await.unwrap();
            }
        }
    }

    async fn count(&mut self, fixture_scope: &str) -> i64 {
        let sql = format!("SELECT count(*) FROM {fixture_scope}");
        match self {
            Self::Postgres(conn) => query_scalar(&sql).fetch_one(conn).await.unwrap(),
            Self::Mysql(conn) => query_scalar(&sql).fetch_one(conn).await.unwrap(),
        }
    }

    async fn seed_cold_processes(&mut self, session: &str, first: i32, last: i32, sequence_offset: i32) {
        let columns = "product_id, session_id, agent_id, process_id, device_id, call_id,
                       note, log_path, start_seq, registered_at, registered, outcome, rev";
        let written = match self {
            Self::Postgres(conn) => query(&format!(
                "INSERT INTO view_process_directory ({columns})
                 SELECT $1, $2, $3, 'fixture-process', 'fixture-device', 'call-' || lpad(i::text, 4, '0'),
                        'Fixture process'::bytea,
                        pg_catalog.convert_to('/fixture/log-' || lpad(i::text, 4, '0'), 'UTF8'),
                        i + $6::int, i, FALSE, 'completed', CASE WHEN i = 1136 AND $6 = 0 THEN 2 ELSE 1 END
                 FROM generate_series($4::int, $5::int) AS numbers(i)"
            ))
            .bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(first).bind(last).bind(sequence_offset)
            .execute(conn).await.unwrap().rows_affected(),
            Self::Mysql(conn) => {
                let numbers = serde_json::to_string(&(first..=last).collect::<Vec<_>>()).unwrap();
                query(&format!(
                    "INSERT INTO view_process_directory ({columns})
                     SELECT ?, ?, ?, 'fixture-process', 'fixture-device', concat('call-', lpad(i, 4, '0')),
                            'Fixture process', concat('/fixture/log-', lpad(i, 4, '0')),
                            i + ?, i, FALSE, 'completed', CASE WHEN i = 1136 AND ? = 0 THEN 2 ELSE 1 END
                     FROM JSON_TABLE(?, '$[*]' COLUMNS (i INT PATH '$')) AS numbers"
                ))
                .bind(PRODUCT.product_id).bind(session).bind(AGENT)
                .bind(sequence_offset).bind(sequence_offset).bind(numbers)
                .execute(conn).await.unwrap().rows_affected()
            }
        };
        assert_eq!(written, u64::try_from(last - first + 1).unwrap());
        self.execute(match self {
            Self::Postgres(_) => "ANALYZE view_process_directory",
            Self::Mysql(_) => "ANALYZE TABLE view_process_directory",
        }).await;
    }

    async fn directory_read_work(&mut self) -> u64 {
        match self {
            Self::Postgres(conn) => pg_statement_counts::monotonic_total(
                conn,
                "process_directory_buffers",
                "shared_blks_hit + shared_blks_read",
                r"query ~* '^\s*(select|with)\s.+(from|join)\s+view_process_directory\M'",
            ).await,
            Self::Mysql(conn) => query_scalar(
                "SELECT CAST(COALESCE(SUM(COUNT_READ), 0) AS UNSIGNED)
                 FROM performance_schema.table_io_waits_summary_by_index_usage
                 WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_process_directory'",
            ).fetch_one(conn).await.unwrap(),
        }
    }

    async fn journal_reads(&mut self) -> u64 {
        match self {
            Self::Postgres(conn) => pg_statement_counts::monotonic_total(
                conn,
                "process_journal_calls",
                "calls",
                r"query ~* '^\s*(select|with)\s.+(from|join)\s+journal\M'",
            ).await,
            Self::Mysql(conn) => query_scalar(
                "SELECT CAST(COALESCE(SUM(COUNT_READ), 0) AS UNSIGNED)
                 FROM performance_schema.table_io_waits_summary_by_table
                 WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'journal'",
            ).fetch_one(conn).await.unwrap(),
        }
    }

    async fn directory_writes(&mut self) -> u64 {
        match self {
            Self::Postgres(conn) => pg_statement_counts::triggered_directory_writes(conn).await,
            Self::Mysql(conn) => query_scalar(
                "SELECT CAST(COALESCE(SUM(COUNT_WRITE), 0) AS UNSIGNED)
                 FROM performance_schema.table_io_waits_summary_by_table
                 WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_process_directory'",
            ).fetch_one(conn).await.unwrap(),
        }
    }

    async fn revisions(&mut self) -> (i64, i64, i64) {
        let sql =
            "SELECT rev, processes_rev, inbox_rev FROM view_agent WHERE parent_agent_id IS NULL";
        match self {
            Self::Postgres(conn) => query_as(sql).fetch_one(conn).await.unwrap(),
            Self::Mysql(conn) => query_as(sql).fetch_one(conn).await.unwrap(),
        }
    }

    async fn product_revisions(&mut self, product: ProductSource<'_>) -> (i64, i64, i64) {
        match self {
            Self::Postgres(conn) => query_as(
                "SELECT rev, processes_rev, inbox_rev FROM view_agent WHERE product_id = $1",
            )
            .bind(product.product_id)
            .fetch_one(conn)
            .await
            .unwrap(),
            Self::Mysql(conn) => query_as(
                "SELECT rev, processes_rev, inbox_rev FROM view_agent WHERE product_id = ?",
            )
            .bind(product.product_id)
            .fetch_one(conn)
            .await
            .unwrap(),
        }
    }

    async fn seed_same_local_ids(&mut self) {
        self.execute(INSERT_PRODUCTS).await;
        self.execute(
            "INSERT INTO view_agent
                (product_id, session_id, agent_id, creation_state, status,
                 folded_through, rev, agent_rev, inbox_rev)
             SELECT id, 'shared-session', 'main', 'created', 'idle', 0, 4, 4, 1
             FROM products",
        )
        .await;
        let note = match self {
            Self::Postgres(_) => "pg_catalog.convert_to(product_id, 'UTF8')",
            Self::Mysql(_) => "product_id",
        };
        self.execute(&format!(
            "INSERT INTO background_process
                (product_id, session_id, agent_id, process_id, call_id, device_id,
                 stable_device_id, runtime_instance_id, note, registered_at)
             SELECT product_id, session_id, agent_id, 'shared-process', 'shared-call',
                    'device', 'stable', 'shared-runtime', {note}, 1.0
             FROM view_agent"
        ))
        .await;
    }

    async fn seed_same_local_process_history(&mut self) {
        for (product, seq) in [(PRODUCT.product_id, 1), (OTHER.product_id, 3)] {
            let content = json!({
                "call_id": "shared-call",
                "background_process": {
                    "process_id": "shared-process",
                    "execution_call_id": "shared-call",
                    "device_id": "device",
                    "stable_device_id": "stable",
                    "runtime_instance_id": "shared-runtime",
                    "log_path": format!("/{product}/log"),
                }
            });
            self.seed_process_history_fact(product, seq, "tool.ended", "end-shared-call", content)
                .await;
            let source = json!({
                "product_id": product,
                "product_auth_version": "1",
                "product_key_version": "1",
            });
            self.execute(&format!(
                "UPDATE view_agent SET config_seq = 1, config = '{{}}', source_principal = '{source}'
                 WHERE product_id = '{product}'"
            )).await;
            let log_path = match self {
                Self::Postgres(_) => format!("pg_catalog.convert_to('/{product}/log', 'UTF8')"),
                Self::Mysql(_) => format!("'/{product}/log'"),
            };
            self.execute(&format!(
                "INSERT INTO view_process_directory
                    (product_id, session_id, agent_id, process_id, device_id, call_id,
                     stable_device_id, runtime_instance_id, note, log_path, start_seq,
                     registered_at, registered, rev)
                 SELECT product_id, session_id, agent_id, process_id, device_id, call_id,
                        stable_device_id, runtime_instance_id, note, {log_path}, {seq},
                        registered_at, TRUE, 1
                 FROM background_process WHERE product_id = '{product}';
                 UPDATE view_agent SET process_directory_rev = 1 WHERE product_id = '{product}'",
            )).await;
        }
        self.seed_process_history_fact(
            OTHER.product_id, 1, "tool.ended", "copied-start",
            json!({"call_id": "copied-call", "background_process": {
                "process_id": "copied-process", "device_id": "device",
            }}),
        ).await;
        self.seed_process_history_fact(
            OTHER.product_id, 2, "tool.ended", "second-copied-start", json!({"call_id": "other-call"}),
        ).await;
    }

    async fn seed_process_history_fact(
        &mut self,
        product: &str,
        seq: i64,
        kind: &str,
        source: &str,
        content: Value,
    ) {
        let content = content.to_string();
        let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
        self.execute(&format!(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, source_key,
                                  occurred_at, format_version, content, content_digest)
             VALUES ('{product}', 'shared-session', 'main', {seq}, '{kind}', '{source}',
                     1.0, 3, '{content}', '{}')",
            &digest[..16],
        )).await;
    }

    async fn now(&mut self) -> f64 {
        match self {
            Self::Postgres(conn) => query_scalar(
                "SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision",
            )
            .fetch_one(conn)
            .await
            .unwrap(),
            Self::Mysql(conn) => query_scalar("SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 0E0")
                .fetch_one(conn)
                .await
                .unwrap(),
        }
    }

    async fn guard_registration(&mut self, on: bool) {
        let sql = match (&*self, on) {
            (Self::Postgres(_), true) => "CREATE FUNCTION bp_fixture_expire() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN UPDATE lease SET expires_at = 0 WHERE product_id = NEW.product_id
                  AND session_id = NEW.session_id AND agent_id = NEW.agent_id;
                RETURN NEW; END; $$;
                CREATE TRIGGER bp_fixture_registration AFTER INSERT ON background_process
                FOR EACH ROW EXECUTE FUNCTION bp_fixture_expire()",
            (Self::Postgres(_), false) => "DROP TRIGGER bp_fixture_registration ON background_process; DROP FUNCTION bp_fixture_expire()",
            (Self::Mysql(_), true) => "CREATE TRIGGER bp_fixture_registration AFTER INSERT ON background_process FOR EACH ROW
                UPDATE lease SET expires_at = 0 WHERE product_id = NEW.product_id
                  AND session_id = NEW.session_id AND agent_id = NEW.agent_id",
            (Self::Mysql(_), false) => "DROP TRIGGER bp_fixture_registration",
        };
        self.execute(sql).await;
    }

    async fn guard_deletion(&mut self, on: bool) {
        let sql = match (&*self, on) {
            (Self::Postgres(_), true) => {
                "CREATE FUNCTION bp_fixture_deny_delete() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'fixture delete failure'; END; $$;
                CREATE TRIGGER bp_fixture_delete BEFORE DELETE ON background_process
                FOR EACH ROW EXECUTE FUNCTION bp_fixture_deny_delete()"
            }
            (Self::Postgres(_), false) => {
                "DROP TRIGGER bp_fixture_delete ON background_process; DROP FUNCTION bp_fixture_deny_delete()"
            }
            (Self::Mysql(_), true) => {
                "CREATE TRIGGER bp_fixture_delete BEFORE DELETE ON background_process FOR EACH ROW
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture delete failure'"
            }
            (Self::Mysql(_), false) => "DROP TRIGGER bp_fixture_delete",
        };
        self.execute(sql).await;
    }

    async fn notice(&mut self, request_id: &str) -> (String, bool, String, i64, f64) {
        match self {
            Self::Postgres(conn) => query_as(
                "SELECT i.source_key, i.wake, i.origin, i.arrival, r.received_at
                 FROM inbox AS i JOIN inbox_receipt AS r USING (arrival)
                 WHERE i.request_id = $1 AND i.kind = 'background_process'",
            )
            .bind(request_id)
            .fetch_one(conn)
            .await
            .unwrap(),
            Self::Mysql(conn) => query_as(
                "SELECT i.source_key COLLATE utf8mb4_0900_ai_ci, i.wake, i.origin, i.arrival, r.received_at
                 FROM inbox AS i JOIN inbox_receipt AS r USING (arrival)
                 WHERE i.request_id = ? AND i.kind = 'background_process'",
            )
            .bind(request_id)
            .fetch_one(conn)
            .await
            .unwrap(),
        }
    }

    async fn seed_page(&mut self) {
        let sql = match self {
            Self::Postgres(_) => "WITH registered AS (INSERT INTO background_process
                (product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                 runtime_instance_id, workspace_id, note, registered_at)
                SELECT a.product_id, a.session_id, a.agent_id, 'p' || LPAD(n::text, 3, '0'), 'call-' || n,
                       'device', 'stable', 'runtime', 'workspace', 'fixture'::bytea,
                       EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())
                FROM view_agent AS a CROSS JOIN generate_series(0, 119) AS n
                RETURNING *)
                INSERT INTO view_process_directory
                    (product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                     runtime_instance_id, workspace_id, note, registered_at, start_seq, registered, rev)
                SELECT product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                       runtime_instance_id, workspace_id, note, registered_at,
                       1000 + row_number() OVER (ORDER BY process_id), TRUE, 1
                FROM registered",
            Self::Mysql(_) => "INSERT INTO background_process
                (product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                 runtime_instance_id, workspace_id, note, registered_at)
                WITH RECURSIVE fixture_rows(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM fixture_rows WHERE n < 119)
                SELECT a.product_id, a.session_id, a.agent_id, CONCAT('p', LPAD(n, 3, '0')), CONCAT('call-', n),
                       'device', 'stable', 'runtime', 'workspace', 'fixture', UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 0E0
                FROM view_agent AS a CROSS JOIN fixture_rows;
                INSERT INTO view_process_directory
                    (product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                     runtime_instance_id, workspace_id, note, registered_at, start_seq, registered, rev)
                SELECT product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                       runtime_instance_id, workspace_id, note, registered_at,
                       1000 + row_number() OVER (ORDER BY process_id), TRUE, 1
                FROM background_process",
        };
        self.execute(sql).await;
    }
}
