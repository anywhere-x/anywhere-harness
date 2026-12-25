use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use rusqlite::trace::{TraceEvent, TraceEventCodes};

use super::SqliteStore;
use crate::store::{
    MessageAdmission, NewSession, PreparedUserMessage, ProductSource, SessionAdmission,
};

// @scenario storage-reclamation@d5c8436217a35044
// @scenario sqlite-storage-reclamation@54c595f6d2c66d0a
#[test]
fn reclamation_respects_native_transactions_and_recovers_after_a_database_error() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let mut store = SqliteStore::open(&path).unwrap();
    let observer = rusqlite::Connection::open(path).unwrap();
    observer.execute_batch(
        "CREATE TABLE retained (value TEXT);
         INSERT INTO retained VALUES ('committed message');
         CREATE TABLE scratch (payload BLOB);
         INSERT INTO scratch VALUES (zeroblob(2500000));
         DROP TABLE scratch;",
    ).unwrap();
    let free_pages = || {
        observer.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u32>(0)).unwrap()
    };
    let before = free_pages();
    assert!(before > 256);

    let vacuum_calls = Arc::new(AtomicUsize::new(0));
    let seen = vacuum_calls.clone();
    store.connection_mut().trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(move |event: TraceEvent<'_>| {
        if let TraceEvent::Stmt(_, sql) = event
            && sql == "PRAGMA incremental_vacuum(256)"
        {
            seen.fetch_add(1, Ordering::Relaxed);
        }
    })).unwrap();
    for statements in ["BEGIN; SELECT * FROM retained", "BEGIN IMMEDIATE; SAVEPOINT nested"] {
        store.connection().unwrap().execute_batch(statements).unwrap();
        let error = store.reclaim_storage().unwrap_err();
        assert!(std::error::Error::source(&error).unwrap().to_string().contains("no active transaction"));
        assert_eq!(vacuum_calls.load(Ordering::Relaxed), 0);
        store.connection().unwrap().execute_batch("ROLLBACK").unwrap();
    }

    store.connection().unwrap().pragma_update(None, "query_only", true).unwrap();
    assert!(store.reclaim_storage().is_err());
    assert_eq!(free_pages(), before);
    store.connection().unwrap().pragma_update(None, "query_only", false).unwrap();
    let writer = rusqlite::Connection::open(observer.path().unwrap()).unwrap();
    store.connection().unwrap().busy_timeout(std::time::Duration::ZERO).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE; INSERT INTO retained VALUES ('concurrent message');").unwrap();
    assert!(matches!(
        std::error::Error::source(&store.reclaim_storage().unwrap_err())
            .and_then(|error| error.downcast_ref::<rusqlite::Error>())
            .and_then(rusqlite::Error::sqlite_error_code),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    ));
    writer.execute_batch("COMMIT").unwrap();
    assert_eq!(store.reclaim_storage().unwrap(), (before, before - 256));
    assert_eq!(free_pages(), before - 256);
    let retained: Vec<String> = observer.prepare("SELECT value FROM retained ORDER BY rowid").unwrap()
        .query_map([], |row| row.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(retained, ["committed message", "concurrent message"]);
}

// @scenario storage-reclamation@d5c8436217a35044
// @scenario sqlite-storage-reclamation@54c595f6d2c66d0a
#[test]
fn reclamation_keeps_existing_none_mode_and_enables_incremental_for_full_mode() {
    for original in [0, 1] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let before = rusqlite::Connection::open(&path).unwrap();
        before.pragma_update(None, "auto_vacuum", original).unwrap();
        before.execute_batch(
            "VACUUM; CREATE TABLE retained (value INTEGER); INSERT INTO retained VALUES (7);",
        ).unwrap();
        let current_mode = |db: &rusqlite::Connection| {
            db.query_row("PRAGMA auto_vacuum", [], |row| row.get::<_, i32>(0)).unwrap()
        };
        assert_eq!(current_mode(&before), original);
        drop(before);
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(current_mode(store.connection().unwrap()), if original == 0 { 0 } else { 2 });
        let after = rusqlite::Connection::open(path).unwrap();
        assert_eq!(current_mode(&after), if original == 0 { 0 } else { 2 });
        assert_eq!(after.query_row("SELECT value FROM retained", [], |row| row.get::<_, i32>(0)).unwrap(), 7);
    }
}

#[test]
fn previous_schema_version_is_refused_without_modifying_the_database() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    drop(SqliteStore::open(&path).unwrap());
    let database = rusqlite::Connection::open(&path).unwrap();
    let expected: i32 = database.query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
    let found = expected - 1;
    database.pragma_update(None, "user_version", found).unwrap();
    drop(database);

    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        SqliteStore::open(&path),
        Err(crate::store::StoreError::SqliteSchemaVersionMismatch { found: actual, expected: required })
            if actual == found && required == expected
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn a_database_missing_required_provenance_is_refused_at_startup() {
    for column in ["inherited_subagents", "config_sources", "subagent_result"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let database = rusqlite::Connection::open(&path).unwrap();
        database.execute(&format!("ALTER TABLE view_agent DROP COLUMN {column}"), []).unwrap();
        drop(database);

        let before = std::fs::read(&path).unwrap();
        assert!(matches!(
            SqliteStore::open(&path),
            Err(crate::store::StoreError::UnsupportedDatabase)
        ));
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

/// The current entry's (`POST /sessions/inputs/submit`) own statement counts,
/// measured on the transaction body the provider runs on its blocking
/// connection. A product input locates and authorizes the session's main agent
/// and then looks the request number up among the queued inputs: two indexed
/// reads, and the delivery's two writes. A repeat of a queued input number is
/// answered from the same two reads and writes nothing.
#[test]
fn current_message_admission_uses_two_reads_and_a_repeat_writes_nothing() {
    use crate::store::admission::{CreateSession, CreationBackground, PendingMessage};

    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteStore::open(&directory.path().join("engine.db")).unwrap();
    let product = ProductSource {
        product_id: "measure-current-app",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    store
        .connection_mut()
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z')",
            [product.product_id],
        )
        .unwrap();
    let SessionAdmission::Created(session_id) = store
        .create_session_current_prepared(
            CreateSession::current(
                NewSession {
                    product,
                    request_id: "make-session",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .unwrap(),
        )
        .unwrap()
    else {
        panic!("expected a new session");
    };

    let reads = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let (seen_reads, seen_writes) = (reads.clone(), writes.clone());
    store
        .connection_mut()
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Stmt(_, statement) = event {
                    match statement.split_whitespace().next() {
                        Some("SELECT") => {
                            seen_reads.fetch_add(1, Ordering::Relaxed);
                        }
                        Some("INSERT" | "DELETE" | "UPDATE") => {
                            seen_writes.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                }
            }),
        )
        .unwrap();
    let config = serde_json::json!({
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
    let config = config.as_object().unwrap();
    let message = PreparedUserMessage {
        product,
        session_id: &session_id,
        // The public entry addresses the session: the main agent is located
        // inside the write transaction.
        agent_id: "",
        request_id: "input-1",
        body: "fixture",
        title: None,
        config,
        metadata: None,
    };
    let (agent_id, delivered) = store
        .submit_pending(PendingMessage::try_from(message).unwrap())
        .unwrap();
    assert_eq!(agent_id, "m");
    let MessageAdmission::Delivered(receipt) = delivered.admission else {
        panic!("expected new pending message, got {:?}", delivered.admission);
    };
    assert!(delivered.projection.is_some(), "a new delivery advances the documents");
    assert_eq!(reads.swap(0, Ordering::Relaxed), 2);
    assert_eq!(writes.swap(0, Ordering::Relaxed), 2);
    let (agent_id, repeated) = store
        .submit_pending(PendingMessage::try_from(message).unwrap())
        .unwrap();
    assert_eq!(agent_id, "m");
    assert_eq!(repeated.admission, MessageAdmission::AlreadyDelivered(receipt));
    assert!(
        repeated.projection.is_none() && repeated.wake.is_none(),
        "a repeat of a queued input writes nothing and wakes nobody"
    );
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    assert_eq!(writes.load(Ordering::Relaxed), 0);
}

#[test]
fn a_failed_rollback_disposes_the_native_connection() {
    use crate::store::{LeaseStatus, StoreError};
    use rusqlite::{
        Connection,
        hooks::{AuthAction, AuthContext, Authorization, TransactionOperation},
    };

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let mut store = SqliteStore::open(&path).unwrap();
    seed_lease_subject(&path);
    let grant = store
        .acquire_lease("session", "m", "current-owner")
        .unwrap()
        .unwrap();
    store
        .connection_mut()
        .authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Transaction { operation } if operation != TransactionOperation::Begin => {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }))
        .unwrap();
    let result = store.write(|transaction| {
        transaction.execute("INSERT INTO products (id,name,public_key_pem,created_at) VALUES ('lost','lost','fixture','fixture')", [])?;
        Ok(())
    });
    assert!(matches!(result, Err(StoreError::Backend(_))));
    assert!(matches!(
        store.release_lease("session", "m", &grant.token),
        Err(StoreError::ConnectionLost)
    ));
    let observer = Connection::open(&path).unwrap();
    assert_eq!(
        observer
            .query_row("SELECT count(*) FROM products", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let mut reopened = SqliteStore::open(&path).unwrap();
    assert!(matches!(
        reopened.lease_status("session", "m", &grant.token).unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(
        reopened
            .release_lease("session", "m", &grant.token)
            .unwrap()
    );
}

fn seed_lease_subject(path: &std::path::Path) {
    rusqlite::Connection::open(path).unwrap().execute(
        "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                 folded_through, rev, agent_rev, inbox_rev)
         VALUES ('fixture', 'session', 'm', 'created', 'idle', 1, 1, 1, 0)",
        [],
    ).unwrap();
}

async fn pause_lease_reply(
    provider: &super::SqliteProvider,
    acquisition: std::pin::Pin<&mut impl Future>,
) -> tokio::sync::oneshot::Sender<()> {
    use std::{
        sync::Mutex,
        task::{Context, Wake, Waker},
        time::Duration,
    };
    use tokio::{sync::oneshot, time::timeout};

    struct PauseReplyWake(Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>);
    impl Wake for PauseReplyWake {
        fn wake(self: Arc<Self>) {
            if let Some((published, resume)) = self.0.lock().unwrap().take() {
                let _ = published.send(());
                let _ = resume.blocking_recv();
            }
        }
    }

    // Prevent the worker from finishing SQL before the caller registers its waker.
    let (start_sql, ready_to_start) = oneshot::channel();
    let mut ready_to_start = Some(ready_to_start);
    provider
        .leases
        .store
        .lock()
        .await
        .connection_mut()
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                if matches!(event, TraceEvent::Stmt(_, "BEGIN IMMEDIATE"))
                    && let Some(ready) = ready_to_start.take()
                {
                    let _ = ready.blocking_recv();
                }
            }),
        )
        .unwrap();

    let (published, publication) = oneshot::channel();
    let (resume_worker, resume) = oneshot::channel();
    let pause = PauseReplyWake(Mutex::new(Some((published, resume))));
    let waker = Waker::from(Arc::new(pause));
    assert!(
        acquisition
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    start_sql.send(()).unwrap();
    timeout(Duration::from_secs(5), publication)
        .await
        .unwrap()
        .unwrap();
    resume_worker
}

#[tokio::test]
async fn returned_lease_allows_the_next_sql_with_one_slot() {
    use super::SqliteProvider;
    use crate::store::{LeaseStatus, LeaseStore};
    use std::{
        num::NonZeroU16,
        task::{Context, Poll, Waker},
    };

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let provider = SqliteProvider::open(&path, NonZeroU16::MIN)
        .await
        .unwrap();
    seed_lease_subject(&path);
    let mut acquisition = Box::pin(provider.acquire_lease("session", "m", "owner"));
    let resume_worker = pause_lease_reply(&provider, acquisition.as_mut()).await;

    // Poll the caller after publication while the worker is still inside the wake.
    let Poll::Ready(grant) = acquisition
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("the published claim should be ready to return");
    };
    let grant = grant.unwrap().unwrap();
    assert!(matches!(
        provider
            .lease_status("session", "m", &grant.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    resume_worker.send(()).unwrap();
}

#[tokio::test]
async fn cancelling_a_published_lease_returns_it_for_cleanup() {
    use super::SqliteProvider;
    use crate::store::{LeaseStore, StoreError};
    use std::{num::NonZeroU16, time::Duration};
    use tokio::time::timeout;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let provider = SqliteProvider::open(&path, NonZeroU16::MIN)
        .await
        .unwrap();
    seed_lease_subject(&path);
    let mut acquisition = Box::pin(provider.acquire_lease("session", "m", "cancelled-node"));
    let resume_worker = pause_lease_reply(&provider, acquisition.as_mut()).await;
    drop(acquisition);
    assert!(matches!(
        provider.acquire_lease("session", "m", "queued-node").await,
        Err(StoreError::AtCapacity)
    ));
    resume_worker.send(()).unwrap();
    drop(
        timeout(Duration::from_secs(5), provider.leases.store.lock())
            .await
            .unwrap(),
    );
    assert!(
        provider
            .acquire_lease("session", "m", "next-node")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn cancelling_a_running_acquisition_releases_its_unclaimed_lease() {
    use super::SqliteProvider;
    use crate::store::{LeaseStore, StoreError};
    use rusqlite::{Connection, TransactionBehavior};
    use std::{
        future::Future,
        num::NonZeroU16,
        task::{Context, Poll, Waker},
        time::Duration,
    };
    use tokio::{sync::oneshot, time::timeout};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let provider = SqliteProvider::open(&path, NonZeroU16::new(1).unwrap())
        .await
        .unwrap();
    seed_lease_subject(&path);
    let (entered, observed) = oneshot::channel();
    let (cleaning, cleanup_started) = oneshot::channel();
    let (resume_cleanup, ready_to_clean) = oneshot::channel();
    let mut entered = Some(entered);
    let mut cleanup = Some((cleaning, ready_to_clean));
    provider
        .leases
        .store
        .lock()
        .await
        .connection_mut()
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                if matches!(event, TraceEvent::Stmt(_, "BEGIN IMMEDIATE")) {
                    if let Some(signal) = entered.take() {
                        let _ = signal.send(());
                    } else if let Some((signal, resume)) = cleanup.take() {
                        let _ = signal.send(());
                        let _ = resume.blocking_recv();
                    }
                }
            }),
        )
        .unwrap();
    let mut blocker = Connection::open(&path).unwrap();
    let locked = blocker
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let mut acquisition = Box::pin(provider.acquire_lease("session", "m", "cancelled-node"));
    let polled = acquisition
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(polled, Poll::Pending));
    timeout(Duration::from_secs(5), observed)
        .await
        .unwrap()
        .unwrap();
    drop(acquisition);
    assert!(matches!(
        provider.acquire_lease("session", "m", "queued-node").await,
        Err(StoreError::AtCapacity)
    ));
    locked.commit().unwrap();
    timeout(Duration::from_secs(5), cleanup_started)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        provider.acquire_lease("session", "m", "queued-node").await,
        Err(StoreError::AtCapacity)
    ));
    resume_cleanup.send(()).unwrap();
    // The first operation retains its connection until cleanup settles.
    drop(
        timeout(Duration::from_secs(5), provider.leases.store.lock())
            .await
            .unwrap(),
    );
    let grant = provider
        .acquire_lease("session", "m", "next-node")
        .await
        .unwrap();
    assert!(grant.is_some());
}
