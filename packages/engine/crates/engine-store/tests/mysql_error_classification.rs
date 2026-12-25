// @proves N-09
// @scenario store-error-classification-parity@c6c5f969b3868a14
//
// The MySQL provider declares error classification by the numeric error and
// SQLSTATE only; the server's own message never reaches the caller. Each test
// drives the real `commit_run` entry against a throwaway database.
//
// Nothing here lets a lock wait run to its timeout on purpose. The provider
// pins `innodb_lock_wait_timeout` to the same seconds that bound the client
// wait, so "who fires first" is a race between two equal timers. The
// competition is instead observed where it is certain: the writer is seen
// waiting on the row lock the fixture holds, and the lock is then released.
#![cfg(feature = "database-contract-tests")]

use std::{
    env,
    error::Error as _,
    future::Future,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, LeaseToken, MessageAdmission,
        NewSession, PreparedUserMessage, ProductSource,
        ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError,
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use tokio::time::{sleep, timeout};

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration.
fn declaration() -> Map<String, Value> {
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

const AGENT: &str = "main";
const RUN: &str = "classification-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "error-classification",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const BUDGET: Duration = Duration::from_secs(10);

struct Fixture {
    session: String,
    worker: MysqlProvider,
    observer: MySqlConnection,
    options: MySqlConnectOptions,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let worker = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let mut observer = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut observer)
        .await
        .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = worker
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
            panic!("fixture must create a session");
        };
        Self {
            session,
            worker,
            observer,
            options,
        }
    }

    async fn execute(&mut self, statement: &str) {
        self.observer.execute(raw_sql(statement)).await.unwrap();
    }

    async fn count(&mut self, statement: &str) -> i64 {
        query_scalar(statement)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }
}

/// One isolated database per test, dropped afterwards. Same shape as the other
/// MySQL contract fixtures.
async fn with_mysql<F, Fut>(test: F)
where
    F: FnOnce(Fixture) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require ANYWHERE_TEST_MYSQL_URL")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("error_contract_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move { test(Fixture::new(options).await).await }).await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    result.unwrap();
}

/// A running agent with the lease credential its Run was opened under.
struct Opened {
    lease: LeaseToken,
    expected: RunVersion,
}

async fn open_run(fixture: &Fixture) -> Opened {
    // Admit first, then claim: the order every other MySQL Run fixture uses.
    // One input through the current entry. The public entry addresses the
    // session: the main agent is located inside the write transaction.
    let (agent_id, scheduled) = fixture
        .worker
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: "",
            request_id: "start",
            body: "start",
            title: None,
            config: &declaration(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(agent_id, AGENT);
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    let lease = fixture
        .worker
        .acquire_lease(&fixture.session, AGENT, "worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .await
        .unwrap()
        .unwrap();
    Opened {
        lease,
        expected: opened.snapshot.version,
    }
}

/// One model step: `step.started` then `model.call`, the batch shape every
/// ordinary Run commit uses.
fn model_step(prefix: &str) -> [RunCommitRow; 2] {
    let row = |kind, key: &str, content: Value| RunCommitRow {
        kind,
        source_key: key.to_owned(),
        content: content.as_object().unwrap().clone(),
    };
    [
        row(
            RunRowKind::StepStarted,
            &format!("{prefix}-started"),
            json!({}),
        ),
        row(
            RunRowKind::ModelCall,
            &format!("{prefix}-model"),
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "fixture", "tool_calls": []},
            }),
        ),
    ]
}

/// The text the provider keeps for a database error: the numeric error and the
/// SQLSTATE, never the server's own message.
fn cause_text(error: &StoreError) -> String {
    error
        .source()
        .map(|cause| cause.to_string())
        .unwrap_or_default()
}

// N-09: a real write competition is temporary. The fixture holds the session
// row the writer must lock; the writer is seen waiting on it and has not
// reached its business write. Once the holder releases, the same call
// completes and lands exactly one batch of facts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_real_row_lock_competition_resolves_and_the_same_batch_commits_after_release() {
    with_mysql(async |mut fixture| {
        let Opened { lease, expected } = open_run(&fixture).await;
        let session = fixture.session.clone();
        let before = fixture.count("SELECT COUNT(*) FROM journal").await;
        assert_eq!(before, 3, "session.created, input.received, run.started");

        // The writer counts its own producer checks. One runs only after the
        // session row is locked, right before the business write.
        let checks = Arc::new(AtomicUsize::new(0));
        let guard = {
            let checks = Arc::clone(&checks);
            RunWriteGuard::new(move || {
                checks.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        };
        let rows = model_step("contended");

        // Hold the session row exactly the way a concurrent writer would.
        fixture.execute("START TRANSACTION").await;
        assert_eq!(
            fixture
                .count("SELECT CAST(1 AS SIGNED) FROM view_agent FOR UPDATE")
                .await,
            1
        );

        let worker = fixture.worker.clone();
        // The spawned writer owns its request: a spawned future is `'static`.
        let waiting = {
            let (session, lease, rows) = (session.clone(), lease.clone(), rows.clone());
            tokio::spawn(async move {
                worker
                    .commit_run_guarded(
                        RunCommit {
                            product_id: PRODUCT.product_id,
                            session_id: &session,
                            agent_id: AGENT,
                            run_id: RUN,
                            lease: &lease,
                            expected,
                            rows: &rows,
                        },
                        guard,
                    )
                    .await
            })
        };
        // The writer is blocked on the session row and has not reached its write.
        // A separate autocommit session reports the InnoDB wait.
        let mut witness = MySqlConnection::connect_with(&fixture.options)
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                        JOIN performance_schema.data_locks AS l
                          ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                        WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
                )
                .fetch_one(&mut witness)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("run writer must wait for the session row");
        assert_eq!(
            checks.load(Ordering::Relaxed),
            0,
            "the contended writer must not reach its business write"
        );
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            before,
            "a contended writer lands no fact"
        );

        fixture.observer.execute(raw_sql("COMMIT")).await.unwrap();
        let RunCommitOutcome::Committed { version, .. } = waiting.await.unwrap().unwrap() else {
            panic!("the same call must commit once the row lock is released");
        };
        assert_eq!(version.journal_seq, before as u64 + 2);
        assert_eq!(checks.load(Ordering::Relaxed), 1);
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            before + 2,
            "exactly one batch of facts lands"
        );
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM journal WHERE source_key IN ('contended-started', 'contended-model')")
                .await,
            2
        );
        // An identical replay is already committed and adds no fact.
        let replay = fixture
            .worker
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &lease,
                expected,
                rows: &rows,
            })
            .await
            .unwrap();
        assert!(matches!(
            replay,
            RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version: saved, .. } } if saved == version
        ));
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            before + 2,
            "an identical replay adds no fact"
        );
    })
    .await;
}

// N-09: a real permanent error (a missing data table) is declared `Backend`,
// not `Retryable`. The provider keeps the numeric error and SQLSTATE, the
// server's own message never reaches the caller, and the failed commit leaves
// the committed projection untouched. The batch is still new afterwards.
#[tokio::test]
async fn a_missing_table_is_a_permanent_error_that_keeps_its_error_number() {
    with_mysql(async |mut fixture| {
        let Opened { lease, expected } = open_run(&fixture).await;
        let session = fixture.session.clone();
        let rows = model_step("missing");
        let before = fixture.count("SELECT COUNT(*) FROM journal").await;
        let commit = || RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &lease,
            expected,
            rows: &rows,
        };

        fixture
            .execute("RENAME TABLE journal TO fixture_journal")
            .await;
        let error = fixture.worker.commit_run(commit()).await.unwrap_err();
        assert!(
            matches!(error, StoreError::Backend(_)),
            "a missing table is a permanent error, got {error:?}"
        );
        // `ER_NO_SUCH_TABLE` (1146). Only the number and SQLSTATE may be kept.
        assert_eq!(
            cause_text(&error),
            "MySQL error 1146 (SQLSTATE 42S02)",
            "only the error number and SQLSTATE may be kept, got {error:?}"
        );
        // The table is gone, so the journal cannot be counted here. The agent
        // projection the earlier facts built is what a failed commit must
        // leave alone, and `rev` moves only with a committed write.
        let revision: i64 =
            query_scalar("SELECT rev FROM view_agent WHERE session_id = ? AND agent_id = ?")
                .bind(&session)
                .bind(AGENT)
                .fetch_one(&mut fixture.observer)
                .await
                .unwrap();
        assert_eq!(
            revision,
            i64::try_from(expected.revision).unwrap(),
            "a failed commit leaves the previous committed projection"
        );

        fixture
            .execute("RENAME TABLE fixture_journal TO journal")
            .await;
        // With the table back the journal can be counted: nothing landed.
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            before,
            "the failed commit landed no fact"
        );
        // A fresh provider settles the batch. Its connections cached no
        // statement that named the table while it was renamed, so what
        // follows depends on the store, not on the driver's statement cache.
        let fresh = MysqlProvider::connect(fixture.options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        assert_eq!(
            fresh.confirm_run_commit(commit()).await.unwrap(),
            None,
            "the failed commit left no receipt"
        );
        let RunCommitOutcome::Committed { version, .. } =
            fresh.commit_run(commit()).await.unwrap()
        else {
            panic!("the same batch must commit once the table is back");
        };
        assert_eq!(version.journal_seq, before as u64 + 2);
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            before + 2
        );
    })
    .await;
}
