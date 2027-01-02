use std::{num::NonZeroU16, path::Path, sync::Barrier, thread};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStatus, LeaseToken, NewSession,
        ProductSource, SessionAdmission, StoreError,
    },
};
use rusqlite::{Connection, TransactionBehavior, params};

const AGENT: &str = "m";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "lease-test-app",
    product_auth_version: 1,
    product_key_version: 2,
    expires_at: f64::MAX,
};

/// Run one current-entry call from a synchronous test. The lease contract is
/// written against the synchronous store, while session creation and product
/// input only exist behind the asynchronous provider entry.
fn current<F: Future>(call: impl FnOnce() -> F) -> F::Output {
    tokio::runtime::Runtime::new().unwrap().block_on(call())
}

fn fixture(path: &Path) -> (SqliteStore, String) {
    let store = SqliteStore::open(path).unwrap();
    let setup = Connection::open(path).unwrap();
    setup
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at, product_key_version)
         VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z', ?2)",
            params![PRODUCT.product_id, PRODUCT.product_key_version],
        )
        .unwrap();
    // The session is created the way `POST /sessions/create` does: through the
    // current entry, with a fresh ID the store allocates.
    let session_id = current(|| async {
        let provider = SqliteProvider::open(path, NonZeroU16::MIN).await.unwrap();
        let SessionAdmission::Created(id) = provider
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "lease-session",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture should create the session");
        };
        id
    });
    (store, session_id)
}

fn set_deadline_offset(connection: &Connection, session_id: &str, seconds: f64) -> f64 {
    connection
        .query_row(
            "UPDATE lease SET expires_at = unixepoch('subsec') + ?3
         WHERE session_id = ?1 AND agent_id = ?2 RETURNING expires_at",
            params![session_id, AGENT, seconds],
            |row| row.get(0),
        )
        .unwrap()
}

fn guarded_write(
    connection: &mut Connection,
    session_id: &str,
    token: &LeaseToken,
    value: i64,
) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    SqliteStore::require_lease(&transaction, session_id, AGENT, token)?;
    transaction.execute("INSERT INTO lease_write_probe (value) VALUES (?1)", [value])?;
    transaction.commit()?;
    Ok(())
}

// @scenario wake-decision@43beb1696f54a838
// @proves L-01 L-07 L-08
#[test]
fn simultaneous_acquisition_has_one_winner_for_the_target() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut first, id) = fixture(&path);
    let mut second = SqliteStore::open(&path).unwrap();
    let rendezvous = Barrier::new(2);
    let (left, right) = thread::scope(|scope| {
        let contender = scope.spawn(|| {
            rendezvous.wait();
            second.acquire_lease(&id, AGENT, "second-node").unwrap()
        });
        rendezvous.wait();
        (
            first.acquire_lease(&id, AGENT, "first-node").unwrap(),
            contender.join().unwrap(),
        )
    });
    let (grant, holder) = match (left, right) {
        (Some(grant), None) => (grant, "first-node"),
        (None, Some(grant)) => (grant, "second-node"),
        _ => panic!("exactly one connection should obtain the lease"),
    };
    assert_eq!(grant.remaining_seconds, 30.0);
    assert!(matches!(
        first.lease_status(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(second.acquire_lease(&id, AGENT, holder).unwrap().is_none());

    let observer = Connection::open(&path).unwrap();
    let recorded_holder: String = observer
        .query_row(
            "SELECT holder FROM lease WHERE session_id = ?1 AND agent_id = ?2",
            params![id, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recorded_holder, holder);
}

#[test]
fn lease_status_reports_native_read_contention_as_retryable() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut store, id) = fixture(&path);
    let grant = store.acquire_lease(&id, AGENT, "node").unwrap().unwrap();
    let mut blocker = Connection::open(&path).unwrap();
    let lock = blocker
        .transaction_with_behavior(TransactionBehavior::Exclusive)
        .unwrap();

    let status = store.lease_status(&id, AGENT, &grant.token);
    assert!(
        matches!(&status, Err(StoreError::Retryable(cause))
            if cause.downcast_ref::<rusqlite::Error>().and_then(rusqlite::Error::sqlite_error_code)
                == Some(rusqlite::ErrorCode::DatabaseBusy)),
        "expected SQLite BUSY as Retryable, got {status:?}"
    );
    lock.rollback().unwrap();
    assert!(matches!(
        store.lease_status(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { .. }
    ));
}

// @proves L-02 L-08 N-04
// @scenario lease-renew-stop@ed71eadf041b1dab
// @scenario lease-recovery-clock@f0488277854984c9
#[test]
fn renewal_restarts_the_database_deadline_for_a_current_credential() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut store, id) = fixture(&path);
    let grant = store.acquire_lease(&id, AGENT, "node").unwrap().unwrap();
    let clock_fixture = Connection::open(&path).unwrap();
    let shortened = set_deadline_offset(&clock_fixture, &id, 20.0);
    assert!(matches!(
        store.lease_status(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { remaining_seconds } if remaining_seconds > 0.0 && remaining_seconds <= 20.0
    ));
    assert_eq!(
        store.renew_lease(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held {
            remaining_seconds: 30.0
        }
    );
    let renewed: f64 = clock_fixture
        .query_row(
            "SELECT expires_at FROM lease WHERE session_id = ?1 AND agent_id = ?2",
            params![id, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert!(renewed >= shortened + 10.0);
}

// @proves L-01 L-03 L-04 L-07 L-09
// @scenario lease-renew-stop@ed71eadf041b1dab
// @scenario execution-outcome-edges@e2b51916ca5de7d8
// @scenario takeover-resume@3ac75c8e808a12c5
// @scenario lease-recovery-clock@f0488277854984c9
// @scenario startup-history-bounded@7858309bde68d74f
#[test]
fn expiration_and_takeover_fence_writes_and_preserve_the_new_lease() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut former, id) = fixture(&path);
    let mut successor = SqliteStore::open(&path).unwrap();
    let mut writer = Connection::open(&path).unwrap();
    #[cfg(feature = "database-contract-tests")]
    SqliteStore::set_connection_clock_offset(&writer, 0.0).unwrap();
    writer
        .execute_batch("CREATE TABLE lease_write_probe (value INTEGER PRIMARY KEY);")
        .unwrap();

    let old = former
        .acquire_lease(&id, AGENT, "old-node")
        .unwrap()
        .unwrap();
    guarded_write(&mut writer, &id, &old.token, 1).unwrap();
    set_deadline_offset(&writer, &id, -60.0);
    assert_eq!(
        former.lease_status(&id, AGENT, &old.token).unwrap(),
        LeaseStatus::Lost
    );
    assert_eq!(
        former.renew_lease(&id, AGENT, &old.token).unwrap(),
        LeaseStatus::Lost
    );
    assert!(matches!(
        guarded_write(&mut writer, &id, &old.token, 2),
        Err(StoreError::LeaseDenied)
    ));

    let current = successor
        .acquire_lease(&id, AGENT, "new-node")
        .unwrap()
        .unwrap();
    assert_ne!(current.token, old.token);
    assert_eq!(
        former.lease_status(&id, AGENT, &old.token).unwrap(),
        LeaseStatus::Lost
    );
    assert_eq!(
        former.renew_lease(&id, AGENT, &old.token).unwrap(),
        LeaseStatus::Lost
    );
    assert!(matches!(
        guarded_write(&mut writer, &id, &old.token, 3),
        Err(StoreError::LeaseDenied)
    ));
    assert!(!former.release_lease(&id, AGENT, &old.token).unwrap());
    guarded_write(&mut writer, &id, &current.token, 4).unwrap();

    let values: Vec<i64> = writer
        .prepare("SELECT value FROM lease_write_probe ORDER BY value")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(values, [1, 4]);
    let journal_rows: i64 = writer
        .query_row("SELECT count(*) FROM journal", [], |row| row.get(0))
        .unwrap();
    assert_eq!(journal_rows, 1);

    assert!(successor.release_lease(&id, AGENT, &current.token).unwrap());
    assert!(!successor.release_lease(&id, AGENT, &current.token).unwrap());
    assert_eq!(
        successor.lease_status(&id, AGENT, &current.token).unwrap(),
        LeaseStatus::Lost
    );
    assert_eq!(
        successor.renew_lease(&id, AGENT, &current.token).unwrap(),
        LeaseStatus::Lost
    );
    assert!(
        former
            .acquire_lease(&id, AGENT, "old-node")
            .unwrap()
            .is_some()
    );
}

#[cfg(feature = "database-contract-tests")]
#[path = "lease/comparison_clock.rs"]
mod comparison_clock;

// N-09: every lease write is classified by the same provider rule as the Run
// commit path. While another connection holds SQLite's write lock, acquiring,
// renewing and releasing a lease each answer the native BUSY code as
// `Retryable` with that driver failure kept as the cause; none is reported as
// a permanent `Backend` error. The store never retries on its own: the caller
// decides. Once the lock is released the very same operation succeeds and its
// lease semantics hold.
#[test]
fn lease_writes_report_native_write_contention_as_retryable() {
    fn assert_busy<T: std::fmt::Debug>(result: Result<T, StoreError>) {
        let error = result.expect_err("the write lock is held");
        assert!(
            matches!(&error, StoreError::Retryable(cause)
                if cause.downcast_ref::<rusqlite::Error>()
                    .and_then(rusqlite::Error::sqlite_error_code) == Some(rusqlite::ErrorCode::DatabaseBusy)),
            "a native write competition is Retryable with the BUSY code, got {error:?}"
        );
    }
    fn leases(observer: &Connection) -> i64 {
        observer
            .query_row("SELECT count(*) FROM lease", [], |row| row.get(0))
            .unwrap()
    }

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut store, id) = fixture(&path);
    let mut holder = Connection::open(&path).unwrap();
    let observer = Connection::open(&path).unwrap();

    // Acquire under the write lock: refused, so no lease row exists yet.
    let lock = holder
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert_busy(store.acquire_lease(&id, AGENT, "node"));
    assert_eq!(leases(&observer), 0, "a refused acquire writes nothing");
    lock.commit().unwrap();
    let grant = store.acquire_lease(&id, AGENT, "node").unwrap().unwrap();

    // Renew and release under a fresh write lock: both refused, the lease row
    // is untouched and still held.
    let lock = holder
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert_busy(store.renew_lease(&id, AGENT, &grant.token));
    assert_busy(store.release_lease(&id, AGENT, &grant.token));
    assert_eq!(leases(&observer), 1, "a refused renew or release keeps the lease row");
    assert!(matches!(
        store.lease_status(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { .. }
    ));
    lock.commit().unwrap();

    // Released lock: the same renew and release succeed.
    assert!(matches!(
        store.renew_lease(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(store.release_lease(&id, AGENT, &grant.token).unwrap());
    assert_eq!(leases(&observer), 0);
}

// @proves CP-09 R-01 L-05
#[test]
fn release_expires_a_registered_compaction_and_leaves_it_for_the_takeover() {
    // CP-09, shared three-provider contract. A Run that ends while it holds a
    // registered compaction hands the operation to its successor: releasing
    // the credential expires the claim and leaves the lease row with its
    // registration; the takeover reads the registration from that row.
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut store, id) = fixture(&path);
    let observer = Connection::open(&path).unwrap();
    let grant = store.acquire_lease(&id, AGENT, "node").unwrap().unwrap();
    observer
        .execute(
            "UPDATE lease SET compaction = '{\"operation_id\":\"handoff\"}'
             WHERE session_id = ?1 AND agent_id = ?2",
            params![id, AGENT],
        )
        .unwrap();

    assert!(
        store.release_lease(&id, AGENT, &grant.token).unwrap(),
        "the holder releases a registered claim"
    );
    assert!(!store.release_lease(&id, AGENT, &grant.token).unwrap());
    let registration: Option<String> = observer
        .query_row(
            "SELECT compaction FROM lease WHERE session_id = ?1 AND agent_id = ?2",
            params![id, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        registration.as_deref(),
        Some("{\"operation_id\":\"handoff\"}"),
        "the lease row keeps the registration for the takeover"
    );
    assert_eq!(
        store.lease_status(&id, AGENT, &grant.token).unwrap(),
        LeaseStatus::Lost
    );
    let takeover = store
        .acquire_lease(&id, AGENT, "takeover")
        .unwrap()
        .expect("the expired claim is takeable");
    assert_ne!(takeover.token, grant.token);
    // The takeover inherits the registration: it reads the handover, and its
    // own release hands it on again rather than deleting it.
    let registration: Option<String> = observer
        .query_row(
            "SELECT compaction FROM lease WHERE session_id = ?1 AND agent_id = ?2",
            params![id, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(registration.as_deref(), Some("{\"operation_id\":\"handoff\"}"));
}
