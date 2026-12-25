// @proves N-09
// @scenario store-error-classification-parity@c6c5f969b3868a14
//
// The SQLite provider declares error classification; the caller only consumes
// the `StoreError` variant and never interprets the message text. Each test
// drives a real commit entry against a temporary SQLite file.

use std::{
    error::Error,
    future::Future,
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        CreateSessionWithBackground, CreationBackground, MessageAdmission, NewSession,
        PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore,
        SessionAdmission, StoreError,
    },
};
use rusqlite::{Connection, ErrorCode, TransactionBehavior};
use serde_json::{Map, json};

const AGENT: &str = "main";
const RUN: &str = "classification-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "classification-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// Run a synchronous test body on one runtime: session creation and product
/// input only exist behind the asynchronous provider entry, and a test opens
/// its runtime once instead of starting one per call.
fn current<F: Future>(call: impl FnOnce() -> F) -> F::Output {
    tokio::runtime::Runtime::new().unwrap().block_on(call())
}

/// A running agent with the lease credential its Run was opened under.
struct Fixture {
    directory: tempfile::TempDir,
    session: String,
    expected: RunVersion,
    lease: anywhere_engine_store::store::LeaseToken,
}

impl Fixture {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let mut store = SqliteStore::open(&path).unwrap();
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('classification-fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [],
            )
            .unwrap();
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN)
            .await
            .unwrap();
        // The session is created the way `POST /sessions/create` does, through
        // the current entry with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = provider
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
            panic!("fixture should create the agent")
        };
        // The one product input, through `POST /sessions/inputs/submit`, with
        // a complete next-generation declaration.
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
        });
        let (agent_id, scheduled) = provider
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session,
                agent_id: "",
                request_id: "input",
                body: "fixture input",
                title: None,
                config: config.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, AGENT);
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the fixture input is a new delivery, got {:?}",
            scheduled.admission
        );
        let lease = store
            .acquire_lease(&session, AGENT, "fixture-node")
            .unwrap()
            .unwrap()
            .token;
        let opened = store
            .open_run(&session, AGENT, RUN, &lease)
            .unwrap()
            .unwrap();
        Self {
            directory,
            session,
            expected: opened.snapshot.version,
            lease,
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.directory.path().join("engine.db")
    }

    fn connect(&self) -> SqliteStore {
        SqliteStore::open(&self.path()).unwrap()
    }

    fn inspect(&self) -> Connection {
        Connection::open(&self.path()).unwrap()
    }

    fn request<'a>(&'a self, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &self.lease,
            expected: self.expected,
            rows,
        }
    }
}

/// One model step: `step.started` followed by `model.call`, the batch shape
/// every ordinary Run commit uses.
fn model_step(prefix: &str) -> [RunCommitRow; 2] {
    [
        RunCommitRow {
            kind: RunRowKind::StepStarted,
            source_key: format!("{prefix}-started"),
            content: Map::new(),
        },
        RunCommitRow {
            kind: RunRowKind::ModelCall,
            source_key: format!("{prefix}-model"),
            content: json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "fixture", "tool_calls": []},
            })
            .as_object()
            .unwrap()
            .clone(),
        },
    ]
}

fn count(connection: &Connection, query: &str) -> i64 {
    connection.query_row(query, [], |row| row.get(0)).unwrap()
}

/// The structured primary code the driver exposes for the failure behind a
/// storage error, or `None` when the driver exposes no structured code.
fn sqlite_code(error: &StoreError) -> Option<ErrorCode> {
    error
        .source()
        .and_then(|source| source.downcast_ref::<rusqlite::Error>())
        .and_then(rusqlite::Error::sqlite_error_code)
}

/// Whether the original driver failure is still the cause of a storage error.
fn caused_by_sqlite(error: &StoreError) -> bool {
    error
        .source()
        .and_then(|source| source.downcast_ref::<rusqlite::Error>())
        .is_some()
}

/// The driver failure's own text behind a storage error.
fn sqlite_message(error: &StoreError) -> String {
    error
        .source()
        .and_then(|source| source.downcast_ref::<rusqlite::Error>())
        .map(|cause| cause.to_string())
        .unwrap_or_default()
}

/// A producer write-start check that fails once with `failure` behind a
/// `Backend`, then counts its own calls. The provider runs this check after
/// `BEGIN IMMEDIATE` and classifies its error exactly like a database failure.
struct FailingCheck {
    failure: Mutex<Option<rusqlite::Error>>,
    calls: AtomicUsize,
}

impl FailingCheck {
    fn new(failure: rusqlite::Error) -> Arc<Self> {
        Arc::new(Self {
            failure: Mutex::new(Some(failure)),
            calls: AtomicUsize::new(0),
        })
    }

    fn guard(self: &Arc<Self>) -> RunWriteGuard {
        let state = Arc::clone(self);
        RunWriteGuard::new(move || {
            state.calls.fetch_add(1, Ordering::Relaxed);
            match state.failure.lock().unwrap().take() {
                Some(failure) => Err(StoreError::Backend(Box::new(failure))),
                None => Ok(()),
            }
        })
    }
}

/// A driver failure whose primary code the provider never declares retryable.
/// `SQLITE_ERROR` is what a real missing table produces.
fn undeclared_code() -> rusqlite::ffi::Error {
    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR)
}

// N-09: a real permanent error (a missing data table) is declared `Backend`,
// not `Retryable`. The original driver failure stays the cause, and the
// failed commit leaves the previous committed projection untouched.
//
// A missing table fails while the driver prepares the statement. rusqlite
// reports a failed `prepare` with a primary `SQLITE_ERROR` either as a
// `SqliteFailure` whose primary code is `Unknown`, or as a `SqlInputError`
// that exposes no structured code at all. Both are "unknown or missing code"
// under N-09 and must stay `Backend`; neither is ever a busy code.
#[test]
fn a_missing_table_is_a_permanent_error() {
    let fixture = current(Fixture::start);
    let mut store = fixture.connect();
    let observer = fixture.inspect();
    let before = count(&observer, "SELECT count(*) FROM journal");
    assert_eq!(before, 3, "session.created, input.received, run.started");
    assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 1);

    observer.execute_batch("DROP TABLE journal").unwrap();

    let error = store
        .commit_run(fixture.request(&model_step("missing")))
        .unwrap_err();
    assert!(
        matches!(error, StoreError::Backend(_)),
        "a missing table is a permanent error, got {error:?}"
    );
    assert!(
        caused_by_sqlite(&error),
        "the original driver failure must remain the cause, got {error:?}"
    );
    assert!(
        !matches!(
            sqlite_code(&error),
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
        ),
        "a missing table is never a busy code, got {error:?}"
    );
    assert!(
        sqlite_message(&error).contains("no such table: journal"),
        "the driver's own reason must be kept, got {error:?}"
    );
    assert_eq!(
        count(&observer, "SELECT count(*) FROM view_context"),
        1,
        "a failed commit leaves the previous committed projection"
    );
}

// N-09: only the structured code decides retryability, and the commit entry
// does not retry a failure the provider did not declare temporary.
//
// - A failure whose body says "database is locked" but whose primary code is
//   undeclared stays `Backend`; the producer check runs exactly once.
// - The same code through the same entry, with a `Busy` primary code, is
//   declared `Retryable` whatever its body says.
#[tokio::test]
async fn the_error_body_never_decides_retryability_and_undeclared_is_not_retried() {
    let fixture = Fixture::start().await;
    let provider = SqliteProvider::open(&fixture.path(), NonZeroU16::MIN)
        .await
        .unwrap();
    let batch = model_step("body");

    let undeclared = FailingCheck::new(rusqlite::Error::SqliteFailure(
        undeclared_code(),
        Some("database is locked".to_owned()),
    ));
    let error = provider
        .commit_run_guarded(fixture.request(&batch), undeclared.guard())
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::Backend(_)),
        "an undeclared code stays Backend whatever the body says, got {error:?}"
    );
    assert!(
        caused_by_sqlite(&error),
        "the original cause is kept, got {error:?}"
    );
    // The structured code is present but undeclared; the body claims busy.
    assert_eq!(
        sqlite_code(&error),
        Some(ErrorCode::Unknown),
        "the code is undeclared, so the body must not promote it"
    );
    assert_eq!(sqlite_message(&error), "database is locked");
    assert_eq!(
        undeclared.calls.load(Ordering::Relaxed),
        1,
        "the commit entry does not retry a failure it did not declare temporary"
    );

    let busy = FailingCheck::new(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
        Some("unrelated body".to_owned()),
    ));
    let error = provider
        .commit_run_guarded(fixture.request(&batch), busy.guard())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, StoreError::Retryable(cause) if cause.downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code) == Some(ErrorCode::DatabaseBusy)),
        "the busy code is declared Retryable whatever its body says, got {error:?}"
    );
    assert_eq!(busy.calls.load(Ordering::Relaxed), 1);

    // Neither attempt reached the business write, so the batch is still new.
    assert_eq!(count(&fixture.inspect(), "SELECT count(*) FROM journal"), 3);
    assert!(matches!(
        provider.commit_run(fixture.request(&batch)).await.unwrap(),
        RunCommitOutcome::Committed { .. }
    ));
}

// N-09: a real write lock held by another connection is a temporary
// competition. The provider declares it `Retryable` with the native BUSY
// code; once the holder commits, the very same batch commits and lands
// exactly one batch of facts.
#[tokio::test]
async fn a_real_write_lock_is_retryable_and_the_same_batch_commits_after_release() {
    let fixture = Fixture::start().await;
    let provider = SqliteProvider::open(&fixture.path(), NonZeroU16::MIN)
        .await
        .unwrap();
    let batch = model_step("contended");
    let observer = fixture.inspect();
    let before = count(&observer, "SELECT count(*) FROM journal");

    let mut holder = Connection::open(fixture.path()).unwrap();
    let lock = holder
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let error = provider
        .commit_run(fixture.request(&batch))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, StoreError::Retryable(cause)
            if cause.downcast_ref::<rusqlite::Error>()
                .and_then(rusqlite::Error::sqlite_error_code) == Some(ErrorCode::DatabaseBusy)),
        "a real write lock is declared Retryable with the native BUSY code, got {error:?}"
    );
    assert_eq!(
        count(&observer, "SELECT count(*) FROM journal"),
        before,
        "the refused attempt leaves no fact"
    );

    lock.commit().unwrap();
    let RunCommitOutcome::Committed { version, .. } =
        provider.commit_run(fixture.request(&batch)).await.unwrap()
    else {
        panic!("the same batch must commit once the lock is released");
    };
    assert_eq!(version.journal_seq, before as u64 + 2);
    assert_eq!(
        count(&observer, "SELECT count(*) FROM journal"),
        before + 2,
        "exactly one batch of facts lands"
    );
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE source_key IN ('contended-started', 'contended-model')"
        ),
        2
    );
    assert!(matches!(
        provider.commit_run(fixture.request(&batch)).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted { .. }
    ));
    assert_eq!(
        count(&observer, "SELECT count(*) FROM journal"),
        before + 2,
        "an identical replay adds no fact"
    );
}
