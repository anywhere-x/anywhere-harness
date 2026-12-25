#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

// @proves N-09
// @scenario store-error-classification-parity@faeba4885be84a2e
//
// The PostgreSQL provider declares error classification by SQLSTATE only; the
// caller consumes the `StoreError` variant and never reads server diagnostics.
// Each test drives the real `commit_run` entry against a throwaway schema.
//
// Nothing here lets a lock wait run to its timeout on purpose. The provider
// pins `lock_timeout` to the very budget that also bounds the client wait, so
// "who fires first" is a race between two equal timers, not a stable event.
// The competition is instead observed where it is certain: the writer is seen
// waiting on the lock the fixture holds, and the lock is then released.

use std::{
    env,
    error::Error as _,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, LeaseToken, MessageAdmission,
        NewSession, PreparedUserMessage, ProductSource,
        ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError,
    },
};
use serde_json::json;
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::{sleep, timeout};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "error-classification",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "classification-run";
const BUDGET: Duration = Duration::from_secs(10);
// The session advisory lock `write` takes is keyed on `hashtext(schema:session)`
// in this namespace, shared by every provider connected to the same schema.
const SESSION_LOCK_NAMESPACE: i32 = 7_712_002;

struct Fixture {
    worker: PostgresProvider,
    inspect: PgConnection,
    session: String,
    schema: String,
    worker_name: String,
}

/// One isolated schema per test, dropped afterwards. Same shape as the other
/// PostgreSQL contract fixtures, with the schema name exposed for lock keys.
async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("error_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let cleanup_schema = schema.clone();
    let worker_name = format!("{schema}-worker");
    let result = tokio::spawn(async move {
        let worker = PostgresProvider::connect(
            scoped.clone().application_name(&worker_name),
            NonZeroU32::MIN,
            BUDGET,
        )
        .await
        .unwrap();
        worker.initialize_schema().await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut inspect)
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
            panic!("fixture must create an agent");
        };
        test(Fixture {
            worker,
            inspect,
            session,
            schema,
            worker_name,
        })
        .await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &cleanup_schema, true).await;
    result.unwrap();
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration.
fn declaration() -> serde_json::Map<String, serde_json::Value> {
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


/// A running agent with the lease credential its Run was opened under.
struct Opened {
    lease: LeaseToken,
    expected: RunVersion,
}

async fn open_run(fixture: &Fixture) -> Opened {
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

async fn count(connection: &mut PgConnection, statement: &str) -> i64 {
    query_scalar(statement).fetch_one(connection).await.unwrap()
}

/// One model step: `step.started` then `model.call`, the batch shape every
/// ordinary Run commit uses.
fn model_step(prefix: &str) -> [RunCommitRow; 2] {
    [
        RunCommitRow {
            kind: RunRowKind::StepStarted,
            source_key: format!("{prefix}-started"),
            content: json!({}).as_object().unwrap().clone(),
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

/// The text the provider keeps for a database error: the SQLSTATE and nothing
/// from the server's own message.
fn cause_text(error: &StoreError) -> String {
    error
        .source()
        .map(|cause| cause.to_string())
        .unwrap_or_default()
}

// N-09: a real write competition is temporary. The fixture holds the very
// session lock the writer must take; the writer is seen waiting on it and has
// not reached its business write. Once the holder releases, the same call
// completes and lands exactly one batch of facts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_real_lock_competition_resolves_and_the_same_batch_commits_after_release() {
    isolated(|mut fixture| async move {
        let Opened { lease, expected } = open_run(&fixture).await;
        let session = fixture.session.clone();
        let before = count(&mut fixture.inspect, "SELECT count(*) FROM journal").await;
        assert_eq!(before, 3, "session.created, input.received, run.started");

        // The writer counts its own producer checks. One runs only after the
        // session lock is held, right before the business write.
        let checks = Arc::new(AtomicUsize::new(0));
        let guard = {
            let checks = Arc::clone(&checks);
            RunWriteGuard::new(move || {
                checks.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        };
        let rows = model_step("contended");

        // Hold the session lock exactly the way a concurrent writer would.
        let mut holder = fixture.inspect.begin().await.unwrap();
        let key: i32 = query_scalar("SELECT pg_catalog.hashtext($1 || ':' || $2)")
            .bind(&fixture.schema)
            .bind(&session)
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        query("SELECT pg_catalog.pg_advisory_xact_lock($1, $2)")
            .bind(SESSION_LOCK_NAMESPACE)
            .bind(key)
            .execute(&mut *holder)
            .await
            .unwrap();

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
        // The writer is blocked on the lock and has not reached its write.
        timeout(Duration::from_secs(5), async {
            loop {
                query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                    .execute(&mut *holder)
                    .await
                    .unwrap();
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                     WHERE application_name = $1 AND wait_event_type = 'Lock')",
                )
                .bind(&fixture.worker_name)
                .fetch_one(&mut *holder)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("run writer must wait for the session lock");
        assert_eq!(
            checks.load(Ordering::Relaxed),
            0,
            "the contended writer must not reach its business write"
        );
        assert_eq!(
            count(&mut holder, "SELECT count(*) FROM journal").await,
            before,
            "a contended writer lands no fact"
        );

        holder.commit().await.unwrap();
        let RunCommitOutcome::Committed { version, .. } = waiting.await.unwrap().unwrap() else {
            panic!("the same call must commit once the lock is released");
        };
        assert_eq!(version.journal_seq, before as u64 + 2);
        assert_eq!(checks.load(Ordering::Relaxed), 1);
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            before + 2,
            "exactly one batch of facts lands"
        );
        assert_eq!(
            count(
                &mut fixture.inspect,
                "SELECT count(*) FROM journal WHERE source_key IN ('contended-started', 'contended-model')"
            )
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
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            before + 2,
            "an identical replay adds no fact"
        );
    })
    .await;
}

// N-09: a real permanent error (a missing data table) is declared `Backend`,
// not `Retryable`. The provider keeps only the SQLSTATE, the server's own text
// never reaches the caller, and the failed commit leaves the committed
// projection untouched. The batch is still new afterwards.
#[tokio::test]
async fn a_missing_table_is_a_permanent_error_that_keeps_its_sqlstate() {
    isolated(|mut fixture| async move {
        let Opened { lease, expected } = open_run(&fixture).await;
        let session = fixture.session.clone();
        let rows = model_step("missing");
        let before = count(&mut fixture.inspect, "SELECT count(*) FROM journal").await;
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
            .inspect
            .execute("ALTER TABLE journal RENAME TO fixture_journal")
            .await
            .unwrap();
        let error = fixture.worker.commit_run(commit()).await.unwrap_err();
        assert!(
            matches!(error, StoreError::Backend(_)),
            "a missing table is a permanent error, got {error:?}"
        );
        // `undefined_table`. The provider exposes the SQLSTATE and nothing else.
        assert_eq!(
            cause_text(&error),
            "PostgreSQL SQLSTATE 42P01",
            "only the SQLSTATE may be kept, got {error:?}"
        );
        // The table is gone, so the journal cannot be counted here. The
        // agent projection the earlier facts built is what a failed commit
        // must leave alone, and `rev` moves only with a committed write.
        let revision: i64 =
            query_scalar("SELECT rev FROM view_agent WHERE session_id = $1 AND agent_id = $2")
                .bind(&session)
                .bind(AGENT)
                .fetch_one(&mut fixture.inspect)
                .await
                .unwrap();
        assert_eq!(
            revision,
            i64::try_from(expected.revision).unwrap(),
            "a failed commit leaves the previous committed projection"
        );

        fixture
            .inspect
            .execute("ALTER TABLE fixture_journal RENAME TO journal")
            .await
            .unwrap();
        // With the table back the receipt check can answer: nothing landed.
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            before,
            "the failed commit landed no fact"
        );
        assert_eq!(
            fixture
                .worker
                .confirm_run_commit(commit())
                .await
                .unwrap(),
            None,
            "the failed commit left no receipt"
        );
        let RunCommitOutcome::Committed { version, .. } =
            fixture.worker.commit_run(commit()).await.unwrap()
        else {
            panic!("the same batch must commit once the table is back");
        };
        assert_eq!(version.journal_seq, before as u64 + 2);
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            before + 2
        );
    })
    .await;
}
