use std::{
    env,
    future::poll_fn,
    net::{Ipv4Addr, SocketAddr},
    task::Poll,
};

use sqlx_core::{query::query, query_as::query_as};
use sqlx_mysql::MySqlSslMode;
use tokio::{
    net::TcpListener,
    time::sleep,
};

use super::*;
use crate::store::{
    ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
    CreationBackground, LeaseStatus, LeaseStore, LeaseToken, WithdrawPendingInput,
    WithdrawPendingOutcome, WithdrawStore,
    MessageAdmission, NewSession,
    PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitRow, RunCommitStore,
    RunIntakeStore, RunRowKind, RunVersion, ScheduledAdmissionStore, SessionAdmission,
};

const BUDGET: Duration = Duration::from_secs(5);
const SESSION: &str = "pool-return";
const AGENT: &str = "main";

struct Fixture {
    provider: MysqlProvider,
    inspect: MySqlConnection,
}

async fn with_mysql<Fut>(test: impl FnOnce(Fixture) -> Fut + Send + 'static)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("this test needs a private MySQL fixture")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_return_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let options = options.database(&database);
    // Keep database disposal independent of assertions inside the test.
    let result = tokio::spawn(async move {
        let provider =
            MysqlProvider::connect_with_pool(options.clone(), 1, NonZeroU32::MIN, BUDGET, DEFAULT_STATEMENT_CACHE_SIZE, 0.0)
                .await
                .unwrap();
        provider.initialize_schema().await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        inspect
            .execute(raw_sql(
                "CREATE TABLE pool_return_fact (id BIGINT PRIMARY KEY);
             CREATE TABLE pool_return_gate (id BIGINT PRIMARY KEY);",
            ))
            .await
            .unwrap();
        test(Fixture { provider, inspect }).await;
    })
    .await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    result.unwrap();
}

#[path = "../../../tests/support/mysql_commit_reply.rs"]
mod mysql_commit_reply;
use mysql_commit_reply::lose_commit_reply;

async fn connection_id(conn: &mut MySqlConnection) -> u64 {
    query_scalar("SELECT CAST(CONNECTION_ID() AS UNSIGNED)")
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn create_main_session(fixture: &mut Fixture) -> String {
    let product = ProductSource {
        product_id: "pool-row-product",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    query(
        "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
    )
    .bind(product.product_id)
    .execute(&mut fixture.inspect)
    .await
    .unwrap();
    let SessionAdmission::Created(session) = fixture
        .provider
        .create_session_current(
            NewSession {
                product,
                request_id: "pool-row-create",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new pool lock session");
    };
    fixture.wait_idle().await;
    session
}

async fn wait_for_lock(conn: &mut MySqlConnection, statement: &str, id: u64, label: &str) {
    timeout(BUDGET, async {
        loop {
            let waiting: bool = query_scalar(statement)
                .bind(id)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            if waiting {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label} wait was not observed"));
}

impl Fixture {
    async fn connection(&mut self) -> (u64, u64) {
        let mut conn = self.provider.checkout().await.unwrap();
        let id = connection_id(&mut conn).await;
        conn.finish_autocommit_read().await.unwrap();
        self.wait_idle().await;
        let thread = query_scalar(
            "SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID = ?",
        )
        .bind(id)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap();
        (id, thread)
    }

    async fn wait_idle(&self) {
        timeout(BUDGET, async {
            while self.provider.pool.num_idle() != 1 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the single pool permit must be returned");
    }

    async fn last_event(&mut self, thread: u64) -> u64 {
        query_scalar(
            "SELECT CAST(COALESCE(MAX(EVENT_ID), 0) AS UNSIGNED)
             FROM performance_schema.events_statements_history_long WHERE THREAD_ID = ?",
        )
        .bind(thread)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap()
    }

    async fn events_since(&mut self, thread: u64, after: u64) -> Vec<(String, Option<String>)> {
        query_as(
            "SELECT EVENT_NAME, SQL_TEXT FROM performance_schema.events_statements_history_long
                  WHERE THREAD_ID = ? AND EVENT_ID > ? ORDER BY EVENT_ID",
        )
        .bind(thread)
        .bind(after)
        .fetch_all(&mut self.inspect)
        .await
        .unwrap()
    }

    async fn prepared_executions(&mut self, thread: u64) -> u64 {
        query_scalar(
            "SELECT CAST(COALESCE(SUM(COUNT_STAR), 0) AS UNSIGNED)
             FROM performance_schema.events_statements_summary_by_thread_by_event_name
             WHERE THREAD_ID = ? AND EVENT_NAME = 'statement/com/Execute'",
        )
        .bind(thread)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap()
    }

    async fn hold_counted_connection(&mut self) -> (Checkout, u64, u64) {
        let (id, thread) = self.connection().await;
        let mut gate = self.provider.checkout().await.unwrap();
        assert_eq!(connection_id(&mut gate).await, id);
        let before = self.prepared_executions(thread).await;
        (gate, thread, before)
    }

    async fn assert_one_lease_query(&mut self, thread: u64, before: u64) {
        self.wait_idle().await;
        let after = self.prepared_executions(thread).await;
        // Only lease_status uses this provider connection during the measured
        // window. MySQL counts executions separately from PREPARE and Ping.
        assert_eq!(
            after.checked_sub(before),
            Some(1),
            "the queued lease checks must use one MySQL execution",
        );
    }

    async fn acquire_test_lease(&self, session: &str) -> LeaseToken {
        self.provider
            .acquire_lease(session, AGENT, "fixture")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    async fn lock_owner(&mut self, name: &str) -> Option<u64> {
        query_scalar("SELECT CAST(IS_USED_LOCK(?) AS UNSIGNED)")
            .bind(name)
            .fetch_one(&mut self.inspect)
            .await
            .unwrap()
    }

    async fn wait_for_metadata_lock(&mut self, thread: u64) {
        timeout(BUDGET, async {
            loop {
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (
                    SELECT 1 FROM performance_schema.metadata_locks WHERE OWNER_THREAD_ID = ?
                    AND OBJECT_NAME = 'pool_return_gate' AND LOCK_STATUS = 'PENDING')",
                )
                .bind(thread)
                .fetch_one(&mut self.inspect)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a statement should reach the server before cancellation");
    }

    async fn assert_no_open_transaction(&mut self, thread: u64) {
        let active: bool = query_scalar(
            "SELECT EXISTS (
            SELECT 1 FROM performance_schema.events_transactions_current
            WHERE THREAD_ID = ? AND STATE = 'ACTIVE')",
        )
        .bind(thread)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap();
        assert!(!active);
    }
}

fn expect_return(label: &str, events: &[(String, Option<String>)], expected: (usize, usize)) {
    let count_sql = |prefix: &str| {
        events
            .iter()
            .filter(|(_, sql)| sql.as_deref().is_some_and(|sql| sql.starts_with(prefix)))
            .count()
    };
    let rollback = count_sql("ROLLBACK AND NO CHAIN NO RELEASE");
    let release = count_sql("SELECT CAST(RELEASE_ALL_LOCKS()");
    let ping = events
        .iter()
        .filter(|(name, _)| name == "statement/com/Ping")
        .count();
    println!("{label}: rollback={rollback}, release_all_locks={release}, ping={ping}");
    assert_eq!(
        (rollback, release, ping),
        (expected.0, expected.1, 0),
        "{label}: {events:?}"
    );
}

async fn expect_observation_returns(fixture: &mut Fixture, thread: u64) {
    use crate::store::observe::{
        ObservationSource, ObserveAuthorization, ObserveStore, ObserveTarget, RevisionFloor,
    };

    let product = ProductSource {
        product_id: "observation-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    query(
        "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
    )
    .bind(product.product_id)
    .execute(&mut fixture.inspect)
    .await
    .unwrap();
    let SessionAdmission::Created(session) = fixture
        .provider
        .create_session_current(
            NewSession {
                product,
                request_id: "observation",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session");
    };
    let target = ObserveTarget {
        session_id: &session,
        agent_id: AGENT,
    };

    use crate::store::{ProductStatus, ProductStore};
    fixture.wait_idle().await;
    for (product_id, exists) in [(product.product_id, true), ("missing-product-fixture", false)] {
        let before = fixture.last_event(thread).await;
        let snapshot = fixture.provider.product_auth_snapshot(product_id).await.unwrap();
        assert_eq!(snapshot.is_some(), exists);
        if let Some(snapshot) = snapshot {
            assert_eq!(snapshot.product.id, product_id);
            assert_eq!(snapshot.product.status, ProductStatus::Enabled);
            assert_eq!(snapshot.product.product_key_version, product.product_key_version);
            assert!(snapshot.now.is_finite() && snapshot.now > 0.0);
        }
        fixture.wait_idle().await;
        let events = fixture.events_since(thread, before).await;
        expect_return("product authentication snapshot", &events, (0, 0));
        fixture.assert_no_open_transaction(thread).await;
    }

    let before = fixture.last_event(thread).await;
    let watermark = fixture
        .provider
        .observation_watermark_with_reset(ObserveAuthorization::Request(product), target)
        .await
        .unwrap();
    fixture.wait_idle().await;
    let events = fixture.events_since(thread, before).await;
    expect_return("observation watermark", &events, (0, 0));
    assert_eq!(
        events
            .iter()
            .filter(|(name, sql)| {
                name != "statement/com/Prepare"
                    && sql.as_deref().is_some_and(|sql| sql.starts_with("SELECT "))
            })
            .count(),
        1,
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .all(|(_, sql)| sql.as_deref().is_none_or(|sql| {
                !sql.contains("START TRANSACTION") && !sql.starts_with("COMMIT")
            })),
        "{events:?}"
    );

    let before = fixture.last_event(thread).await;
    let snapshot = fixture
        .provider
        .timeline_changes(
            ObserveAuthorization::Established(ObservationSource::from_authenticated(product)),
            target,
            Some(RevisionFloor::After(watermark.revision)),
        )
        .await
        .unwrap();
    assert_eq!(snapshot.rev, watermark.revision);
    assert_eq!(snapshot.timeline_reset_rev, watermark.timeline_reset_rev);
    fixture.wait_idle().await;
    let events = fixture.events_since(thread, before).await;
    expect_return("observation read snapshot", &events, (0, 0));
    assert!(
        events
            .iter()
            .any(|(_, sql)| sql.as_deref().is_some_and(|sql| {
                sql.contains("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            })),
        "{events:?}"
    );
    assert!(
        matches!(events.as_slice(), [.., (_, Some(commit))]
            if commit == "COMMIT AND NO CHAIN NO RELEASE"),
        "{events:?}"
    );
    fixture.assert_no_open_transaction(thread).await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_default_hook_still_pings_and_resets_ready_override() {
    with_mysql(async |mut fixture| {
        for mode in 0..4 {
            let mut options = PoolOptions::<MySql>::new().min_connections(1).max_connections(1)
                .acquire_timeout(BUDGET).test_before_acquire(false);
            if mode == 1 {
                options = options.after_release_ready(|conn, _| Box::pin(async move {
                    conn.flush().await?;
                    Ok(true)
                }));
            }
            // Ordinary hooks retain the original check, including after
            // overriding a ready hook. A final ready hook proves its own drain.
            options = options.after_release(|_, _| Box::pin(async { Ok(true) }));
            if mode >= 2 {
                options = options.after_release_ready(|conn, _| Box::pin(async move {
                    conn.flush().await?;
                    Ok(true)
                }));
            }
            if mode == 2 { options = options.clone(); }
            let pool = options.connect_with(fixture.provider.pool.connect_options().as_ref().clone()).await.unwrap();
            let mut conn = pool.acquire().await.unwrap();
            let id = connection_id(&mut conn).await;
            let thread: u64 = query_scalar("SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID=?")
                .bind(id).fetch_one(&mut fixture.inspect).await.unwrap();
            let before = fixture.last_event(thread).await;
            query_scalar::<_, i64>("SELECT 7").fetch_one(&mut *conn).await.unwrap();
            drop(conn);
            timeout(BUDGET, async {
                while pool.num_idle() != 1 { sleep(Duration::from_millis(5)).await; }
            }).await.unwrap();
            let events = fixture.events_since(thread, before).await;
            assert_eq!(events.iter().filter(|(kind,_)| kind == "statement/com/Ping").count(), usize::from(mode < 2),
                "normal, ready-reset, ready-clone and normal-to-ready builders");
            let mut same = pool.acquire().await.unwrap();
            assert_eq!(connection_id(&mut same).await, id);
            drop(same);
            pool.close().await;
        }
    }).await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_dead_socket_after_confirmed_commit_never_replays_the_write() {
    with_mysql(async |mut fixture| {
        let (id, thread) = fixture.connection().await;
        let before = fixture.last_event(thread).await;
        let mut conn = fixture.provider.begin_write().await.unwrap();
        query("INSERT INTO pool_return_fact (id) VALUES (7)").execute(&mut *conn).await.unwrap();
        conn.commit().await.unwrap();
        fixture.wait_idle().await;
        expect_return("confirmed commit before disconnect", &fixture.events_since(thread, before).await, (0,0));
        fixture.inspect.execute(raw_sql(&format!("KILL CONNECTION {id}"))).await.unwrap();
        assert!(fixture.provider.lease_status(SESSION, AGENT, &LeaseToken("fixture-token".into())).await.is_err());
        let mut replacement = fixture.provider.checkout().await.unwrap();
        assert_ne!(connection_id(&mut replacement).await, id);
        replacement.finish_autocommit_read().await.unwrap();
        let facts: i64 = query_scalar("SELECT COUNT(*) FROM pool_return_fact WHERE id=7")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(facts, 1, "a confirmed write is not retried when its idle socket dies");
    }).await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_traces_proven_reads_receipts_and_recycled_checkouts() {
    with_mysql(async |mut fixture| {
        let (id, thread) = fixture.connection().await;
        let token = LeaseToken("fixture-token".into());
        query(concat!(
            "INSERT INTO lease (session_id, agent_id, holder, token, expires_at, product_id) VALUES (?, ?, 'fixture', ?, ",
            db_now!(), " + 60, 'pool-row-product')"
        ))
        .bind(SESSION).bind(AGENT).bind(&token.0).execute(&mut fixture.inspect).await.unwrap();

        let before = fixture.last_event(thread).await;
        assert!(matches!(fixture.provider.lease_status(SESSION, AGENT, &token).await.unwrap(), LeaseStatus::Held { .. }));
        fixture.wait_idle().await;
        let events = fixture.events_since(thread, before).await;
        expect_return("autocommit lease status (nonempty fetch_optional)", &events, (0, 0));
        fixture.assert_no_open_transaction(thread).await;

        let before = fixture.last_event(thread).await;
        // No durable batch matches this receipt. The start, point lookup and
        // acknowledged COMMIT use the same read-only connection.
        let rows = [RunCommitRow { kind: RunRowKind::StepStarted, source_key: "fixture-start".into(), content: Default::default() }];
        assert_eq!(fixture.provider.confirm_run_commit(RunCommit {
            product_id: "pool-row-product",
            session_id: SESSION, agent_id: AGENT, run_id: "fixture-run", lease: &token,
            expected: RunVersion { revision: 1, journal_seq: 1 }, rows: &rows,
        }).await.unwrap(), None);
        fixture.wait_idle().await;
        let events = fixture.events_since(thread, before).await;
        assert!(events.iter().any(|(_, sql)| sql.as_deref().is_some_and(|sql| sql.starts_with("COMMIT AND NO CHAIN NO RELEASE"))));
        expect_return("read-only receipt", &events, (0, 0));
        fixture.assert_no_open_transaction(thread).await;

        expect_observation_returns(&mut fixture, thread).await;
        expect_wake_reads_return_clean(&mut fixture, thread).await;

        let before = fixture.last_event(thread).await;
        let mut conn = fixture.provider.checkout().await.unwrap();
        assert_eq!(connection_id(&mut conn).await, id);
        let conn = fixture.provider.begin_locked_on(conn, SESSION).await.unwrap();
        let name = lock_name("session", &fixture.provider.database, SESSION);
        assert_eq!(fixture.lock_owner(&name).await, Some(id));
        assert!(fixture.provider.pool.try_acquire().is_none());
        conn.commit().await.unwrap();
        fixture.wait_idle().await;
        expect_return("recycled checkout after named lock + COMMIT", &fixture.events_since(thread, before).await, (0, 1));
        assert_eq!(fixture.lock_owner(&name).await, None);
        fixture.assert_no_open_transaction(thread).await;
    }).await;
}

#[tokio::test]
async fn mysql_lease_status_batch_checks_tokens_after_queued_revocation() {
    with_mysql(async |mut fixture| {
        let session = create_main_session(&mut fixture).await;
        let previous = fixture.acquire_test_lease(&session).await;
        let replacement = LeaseToken(
            query_scalar("SELECT HEX(RANDOM_BYTES(16))")
                .fetch_one(&mut fixture.inspect)
                .await
                .unwrap(),
        );
        let (gate, thread, before) = fixture.hold_counted_connection().await;
        let [mut cancelled, mut old, mut current] = [&previous, &previous, &replacement]
            .map(|token| Box::pin(fixture.provider.lease_status(&session, AGENT, token)));
        poll_fn(|cx| {
            for request in [&mut cancelled, &mut old, &mut current] {
                assert!(request.as_mut().poll(cx).is_pending());
            }
            Poll::Ready(())
        })
        .await;
        drop(cancelled);

        // Replace the credential on the inspection connection while both
        // surviving requests still wait for the only provider connection.
        let rotated = query(
            "UPDATE lease SET token = ? WHERE product_id = 'pool-row-product'
             AND session_id = ? AND agent_id = ? AND token = ?",
        )
        .bind(&replacement.0)
        .bind(&session)
        .bind(AGENT)
        .bind(&previous.0)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(rotated.rows_affected(), 1);
        gate.finish_autocommit_read().await.unwrap();

        let (old, current) = tokio::join!(old, current);
        assert_eq!(old.unwrap(), LeaseStatus::Lost);
        assert!(matches!(current.unwrap(), LeaseStatus::Held { remaining_seconds }
            if remaining_seconds.is_finite() && remaining_seconds > 0.0));
        fixture.assert_one_lease_query(thread, before).await;
    })
    .await;
}

#[tokio::test]
async fn mysql_lease_status_batch_respects_packet_limit_after_json_escaping() {
    with_mysql(async |mut fixture| {
        let session = "\\".repeat(190);
        let agent = "\"".repeat(190);
        let tokens: Vec<_> = (0..64)
            .map(|index| LeaseToken(format!("{index:02}{}", "\"".repeat(188))))
            .collect();
        for (product, token) in [("first", &tokens[0]), ("last", &tokens[63])] {
            query(concat!(
                "INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 VALUES (?, ?, ?, ?, 'fixture', ", db_now!(), " + 60)"
            ))
            .bind(product)
            .bind(&session)
            .bind(&agent)
            .bind(&token.0)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        }
        let packet_limit: u64 = query_scalar("SELECT CAST(@@SESSION.max_allowed_packet AS UNSIGNED)")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        let (gate, thread, before) = fixture.hold_counted_connection().await;
        let mut pending: Vec<_> = tokens
            .iter()
            .map(|token| Box::pin(fixture.provider.lease_status(&session, &agent, token)))
            .collect();
        poll_fn(|cx| {
            for request in &mut pending {
                assert!(request.as_mut().poll(cx).is_pending());
            }
            Poll::Ready(())
        })
        .await;
        gate.finish_autocommit_read().await.unwrap();

        for (index, request) in pending.into_iter().enumerate() {
            let status = request.await.unwrap();
            if index == 0 || index == 63 {
                assert!(matches!(status, LeaseStatus::Held { remaining_seconds }
                    if remaining_seconds.is_finite() && remaining_seconds > 0.0));
            } else {
                assert_eq!(status, LeaseStatus::Lost);
            }
        }
        fixture.wait_idle().await;
        let executions = fixture.prepared_executions(thread).await - before;
        if packet_limit == 65_536 {
            // The raw identifiers fit in one packet. The escaped JSON takes two.
            assert_eq!(executions, 2);
        } else if packet_limit >= 131_072 {
            assert_eq!(executions, 1);
        }
    })
    .await;
}

#[tokio::test]
async fn mysql_lease_status_batch_keeps_peers_when_issuer_is_cancelled_in_flight() {
    with_mysql(async |mut fixture| {
        let session = create_main_session(&mut fixture).await;
        let previous = fixture.acquire_test_lease(&session).await;
        assert!(fixture.provider.release_lease(&session, AGENT, &previous).await.unwrap());
        let current = fixture.acquire_test_lease(&session).await;
        let (gate, thread, before) = fixture.hold_counted_connection().await;
        fixture.inspect.execute("LOCK TABLES lease WRITE").await.unwrap();

        let [mut cancelled, mut held, mut lost] = [&current, &current, &previous]
            .map(|token| Box::pin(fixture.provider.lease_status(&session, AGENT, token)));
        poll_fn(|cx| {
            for request in [&mut cancelled, &mut held, &mut lost] {
                assert!(request.as_mut().poll(cx).is_pending());
            }
            Poll::Ready(())
        })
        .await;
        gate.finish_autocommit_read().await.unwrap();

        // The table lock proves the request reached MySQL before its issuer
        // is dropped. The two live waiters must receive that same read.
        tokio::select! {
            biased;
            _ = &mut cancelled => panic!("the issuer returned while the lease table was locked"),
            _ = &mut held => panic!("the held check returned while the lease table was locked"),
            _ = &mut lost => panic!("the lost check returned while the lease table was locked"),
            () = wait_for_lock(
                &mut fixture.inspect,
                "SELECT EXISTS (
                    SELECT 1 FROM performance_schema.metadata_locks
                    WHERE OWNER_THREAD_ID = ? AND OBJECT_SCHEMA = DATABASE()
                    AND OBJECT_NAME = 'lease' AND LOCK_STATUS = 'PENDING'
                )",
                thread,
                "lease status",
            ) => {}
        }
        drop(cancelled);
        fixture.inspect.execute("UNLOCK TABLES").await.unwrap();

        let (held, lost) = tokio::join!(held, lost);
        assert!(matches!(held.unwrap(), LeaseStatus::Held { remaining_seconds }
            if remaining_seconds.is_finite() && remaining_seconds > 0.0));
        assert_eq!(lost.unwrap(), LeaseStatus::Lost);
        fixture.assert_one_lease_query(thread, before).await;
    })
    .await;
}

#[tokio::test]
async fn mysql_lease_status_batch_counts_pool_wait_against_each_callers_budget() {
    with_mysql(async |mut fixture| {
        let session = create_main_session(&mut fixture).await;
        let token = fixture.acquire_test_lease(&session).await;
        let mut short_budget = fixture.provider.clone();
        short_budget.budget = Duration::from_millis(250);
        let (gate, thread, before) = fixture.hold_counted_connection().await;
        let mut expires = Box::pin(short_budget.lease_status(&session, AGENT, &token));
        let mut survivor = Box::pin(fixture.provider.lease_status(&session, AGENT, &token));
        poll_fn(|cx| {
            assert!(expires.as_mut().poll(cx).is_pending());
            assert!(survivor.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        let error = timeout(BUDGET / 2, expires)
            .await
            .expect("the short budget must expire while the connection is occupied")
            .unwrap_err();
        assert!(matches!(error, StoreError::Backend(source) if source.is::<tokio::time::error::Elapsed>()));
        gate.finish_autocommit_read().await.unwrap();

        assert!(matches!(survivor.await.unwrap(), LeaseStatus::Held { remaining_seconds }
            if remaining_seconds.is_finite() && remaining_seconds > 0.0));
        fixture.assert_one_lease_query(thread, before).await;
    })
    .await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_existing_row_uses_row_fence_without_named_lock_cleanup() {
    with_mysql(async |mut fixture| {
        let session = create_main_session(&mut fixture).await;
        let (id, thread) = fixture.connection().await;
        let name = lock_name("session", &fixture.provider.database, &session);
        let before = fixture.last_event(thread).await;
        let mut held = fixture.provider.begin_existing(&session).await.unwrap();
        assert_eq!(connection_id(&mut held).await, id);
        assert_eq!(fixture.lock_owner(&name).await, None);
        assert!(fixture.provider.pool.try_acquire().is_none());

        // The existing-row path must hold the same physical row that the
        // legacy writer needs, even though it did not take a named lock.
        let options = fixture.provider.pool.connect_options().as_ref().clone();
        let peer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let blocked = tokio::spawn(async move {
            let conn = peer.begin_locked(&session).await.unwrap();
            conn.commit().await.unwrap();
            peer.pool.close().await;
        });
        wait_for_lock(
            &mut fixture.inspect,
            "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                 JOIN performance_schema.data_locks AS l
                   ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                 WHERE w.BLOCKING_THREAD_ID = ? AND l.OBJECT_SCHEMA = DATABASE()
                   AND l.OBJECT_NAME = 'view_agent')",
            thread,
            "main row lock",
        )
        .await;
        held.commit().await.unwrap();
        timeout(BUDGET, blocked).await.unwrap().unwrap();
        fixture.wait_idle().await;
        let events = fixture.events_since(thread, before).await;
        expect_return("existing row fence returns clean", &events, (0, 0));
        assert_eq!(fixture.lock_owner(&name).await, None);
        fixture.assert_no_open_transaction(thread).await;
    })
    .await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_session_write_fence_leaves_unrelated_sessions_unblocked() {
    with_mysql(async |mut fixture| {
        for session in ["session-a", "session-b"] {
            query(
                "INSERT INTO view_agent
                     (product_id, session_id, agent_id, creation_state, status,
                      folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('fence-product', ?, 'main', 'created', 'idle', 0, 1, 1, 1)",
            )
            .bind(session)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        }
        let held = fixture.provider.begin_existing("session-a").await.unwrap();
        let options = fixture.provider.pool.connect_options().as_ref().clone();
        let peer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let unrelated = timeout(BUDGET, peer.begin_existing("session-b")).await;
        held.commit().await.unwrap();
        unrelated
            .expect("the lock on session-a must not block session-b")
            .unwrap()
            .commit()
            .await
            .unwrap();
    })
    .await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_missing_row_fallback_holds_named_lock_before_return() {
    with_mysql(async |mut fixture| {
        let (id, thread) = fixture.connection().await;
        let name = lock_name("session", &fixture.provider.database, SESSION);
        let before = fixture.last_event(thread).await;
        let mut conn = fixture.provider.begin_existing(SESSION).await.unwrap();
        assert_eq!(connection_id(&mut conn).await, id);
        assert_eq!(fixture.lock_owner(&name).await, Some(id));
        assert!(fixture.provider.pool.try_acquire().is_none());

        let options = fixture.provider.pool.connect_options().as_ref().clone();
        let peer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut peer_conn = peer.checkout().await.unwrap();
        let peer_id = connection_id(&mut peer_conn).await;
        peer_conn.flush().await.unwrap();
        let waiting = tokio::spawn(async move {
            let conn = peer.begin_locked_on(peer_conn, SESSION).await.unwrap();
            conn.commit().await.unwrap();
            peer.pool.close().await;
        });
        wait_for_lock(
            &mut fixture.inspect,
            "SELECT EXISTS (SELECT 1 FROM performance_schema.metadata_locks AS m
                 JOIN performance_schema.threads AS t ON t.THREAD_ID = m.OWNER_THREAD_ID
                 WHERE t.PROCESSLIST_ID = ? AND m.OBJECT_TYPE = 'USER LEVEL LOCK'
                   AND m.LOCK_STATUS = 'PENDING')",
            peer_id,
            "named session lock",
        )
        .await;
        conn.commit().await.unwrap();
        fixture.wait_idle().await;
        timeout(BUDGET, waiting).await.unwrap().unwrap();

        let events = fixture.events_since(thread, before).await;
        expect_return("missing row fallback holds named lock", &events, (1, 1));
        let rollback = events.iter().position(|(_, sql)| {
            sql.as_deref()
                .is_some_and(|sql| sql.starts_with("ROLLBACK AND NO CHAIN NO RELEASE"))
        });
        let named_lock = events.iter().position(|(_, sql)| {
            sql.as_deref().is_some_and(|sql| sql.contains("GET_LOCK"))
        });
        assert!(
            rollback.is_some_and(|rollback| named_lock.is_some_and(|named| rollback < named)),
            "{events:?}"
        );
        assert_eq!(fixture.lock_owner(&name).await, None);
        fixture.assert_no_open_transaction(thread).await;
    })
    .await;
}

async fn expect_wake_reads_return_clean(fixture: &mut Fixture, thread: u64) {
    use crate::store::{WakeLookup, WakeStore};

    let before = fixture.last_event(thread).await;
    assert!(fixture.provider.wake_target(SESSION, AGENT).await.unwrap().is_none());
    fixture.wait_idle().await;
    expect_return("point wake read", &fixture.events_since(thread, before).await, (0, 0));

    let before = fixture.last_event(thread).await;
    let lookup = WakeLookup { product_id: "pool-row-product", session_id: SESSION, agent_id: AGENT };
    assert!(fixture.provider.wake_targets(&[lookup]).await.unwrap().is_empty());
    fixture.wait_idle().await;
    expect_return("batched wake read", &fixture.events_since(thread, before).await, (0, 0));

    let before = fixture.last_event(thread).await;
    assert!(fixture.provider.runnable_agents(1).await.unwrap().is_empty());
    fixture.wait_idle().await;
    expect_return("runnable scan", &fixture.events_since(thread, before).await, (0, 0));
    fixture.assert_no_open_transaction(thread).await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_rolls_back_cancelled_commands_and_discards_unwound_connections() {
    with_mysql(async |mut fixture| {
        let (id, thread) = fixture.connection().await;
        let name = lock_name("session", &fixture.provider.database, SESSION);
        let before = fixture.last_event(thread).await;
        let mut conn = fixture.provider.begin_locked(SESSION).await.unwrap();
        conn.execute("INSERT INTO pool_return_fact VALUES (1)")
            .await
            .unwrap();
        fixture
            .inspect
            .execute("LOCK TABLES pool_return_gate WRITE")
            .await
            .unwrap();
        let waiting = tokio::spawn(async move {
            conn.execute("SELECT id FROM pool_return_gate")
                .await
                .unwrap();
        });
        fixture.wait_for_metadata_lock(thread).await;
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        assert!(fixture.provider.pool.try_acquire().is_none());
        fixture.inspect.execute("UNLOCK TABLES").await.unwrap();
        fixture.wait_idle().await;
        expect_return(
            "cancelled command in locked transaction",
            &fixture.events_since(thread, before).await,
            (1, 1),
        );
        assert_eq!(fixture.lock_owner(&name).await, None);
        fixture.assert_no_open_transaction(thread).await;

        let mut conn = fixture.provider.begin_locked(SESSION).await.unwrap();
        assert_eq!(connection_id(&mut conn).await, id);
        conn.execute("INSERT INTO pool_return_fact VALUES (2)")
            .await
            .unwrap();
        let unwound = tokio::spawn(async move {
            let _conn = conn;
            panic!("fixture unwind with a transaction and a named lock");
        });
        assert!(unwound.await.unwrap_err().is_panic());
        // Minimum-size maintenance replaces the discarded connection without
        // waiting for a new borrower.
        fixture.wait_idle().await;
        let (replacement, _) = fixture.connection().await;
        assert_ne!(id, replacement);
        let rows: i64 = query_scalar("SELECT COUNT(*) FROM pool_return_fact")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(rows, 0);
        assert_eq!(fixture.lock_owner(&name).await, None);

        let conn = fixture.provider.checkout().await.unwrap();
        std::thread::spawn(move || drop(conn)).join().unwrap();
        assert_eq!(fixture.connection().await.0, replacement);
    })
    .await;
}

/// N-13: after the same lost acknowledgement only transactions that changed
/// durable state are ambiguous. Replays and a missing withdrawal wrote nothing.
#[tokio::test]
async fn mysql_archive_and_withdraw_classify_lost_commit_acknowledgements() {
    with_mysql(async |mut fixture| {
        let session = create_main_session(&mut fixture).await;
        let product = ProductSource {
            product_id: "pool-row-product", product_auth_version: 1,
            product_key_version: 1, expires_at: f64::MAX,
        };
        let withdraw = WithdrawPendingInput { product, session_id: &session, input_request_id: "input", expected_arrival: None };
        let options = fixture.provider.pool.connect_options();
        let upstream = SocketAddr::new(options.get_host().parse().unwrap(), options.get_port());
        assert!(upstream.ip().is_loopback() && options.get_socket().is_none());
        let cut = || async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let proxied = options.as_ref().clone().host("127.0.0.1")
                .port(listener.local_addr().unwrap().port()).ssl_mode(MySqlSslMode::Disabled);
            let relay = tokio::spawn(async move { timeout(BUDGET, lose_commit_reply(listener, upstream)).await });
            let writer = MysqlProvider::connect(proxied, NonZeroU32::MIN, BUDGET).await.unwrap();
            (writer, relay)
        };

        let (writer, relay) = cut().await;
        assert!(matches!(writer.withdraw_pending_input(withdraw).await, Err(StoreError::Backend(_))));
        relay.await.unwrap().unwrap().unwrap();
        assert_eq!(fixture.provider.withdraw_pending_input(withdraw).await.unwrap(), WithdrawPendingOutcome::NotFound);

        fixture.provider.submit_pending_message(PreparedUserMessage {
            product, session_id: &session, agent_id: "", request_id: "input", body: "queued",
            title: None, config: &Default::default(), metadata: None,
        }).await.unwrap();
        let (writer, relay) = cut().await;
        assert!(matches!(writer.withdraw_pending_input(withdraw).await, Err(StoreError::CommitUnknown(_))));
        relay.await.unwrap().unwrap().unwrap();
        assert_eq!(fixture.provider.withdraw_pending_input(withdraw).await.unwrap(), WithdrawPendingOutcome::NotFound);

        let archive = ArchiveSession { target: ArchiveTarget { product, session_id: &session },
            retention_seconds: 120.0, close_active: false, holder: "fixture" };
        let (writer, relay) = cut().await;
        assert!(matches!(writer.archive_current(archive, "archive").await,
            Err(ArchiveError::Store(StoreError::CommitUnknown(_)))));
        relay.await.unwrap().unwrap().unwrap();
        let (writer, relay) = cut().await;
        assert!(matches!(writer.archive_current(archive, "archive").await,
            Err(ArchiveError::Store(StoreError::Backend(_)))));
        relay.await.unwrap().unwrap().unwrap();
        assert_eq!(fixture.provider.archive_current(archive, "archive").await.unwrap().rows_packed, 0);
    }).await;
}

#[tokio::test]
#[ignore = "requires a private loopback MySQL fixture"]
async fn mysql_pool_return_preserves_a_durable_receipt_after_losing_the_commit_ack() {
    with_mysql(async |mut fixture| {
        let product = ProductSource {
            product_id: "pool-return-fixture",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(product.product_id)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        let SessionAdmission::Created(session) = fixture
            .provider
            .create_session_current(
                NewSession {
                    product,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture session must be created")
        };
        let config = serde_json::json!({
            "models": [{
                "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
                "base_url": "http://127.0.0.1:9/v1",
            }],
            "agent": {"name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}},
        });
        let (agent_id, scheduled) = fixture
            .provider
            .submit_pending_message(PreparedUserMessage {
                product,
                session_id: &session,
                agent_id: "",
                request_id: "input",
                body: "fixture",
                title: None,
                config: config.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, AGENT);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
        let lease = fixture
            .provider
            .acquire_lease(&session, AGENT, "fixture")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = fixture
            .provider
            .open_run(&session, AGENT, "fixture-run", &lease)
            .await
            .unwrap()
            .unwrap();

        let options = fixture.provider.pool.connect_options();
        let upstream = SocketAddr::new(
            options.get_host().parse().expect("private loopback IP"),
            options.get_port(),
        );
        assert!(upstream.ip().is_loopback() && options.get_socket().is_none());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let proxied = options
            .as_ref()
            .clone()
            .host("127.0.0.1")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(MySqlSslMode::Disabled);
        let relay =
            tokio::spawn(
                async move { timeout(BUDGET, lose_commit_reply(listener, upstream)).await },
            );
        let writer = MysqlProvider::connect(proxied, NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let rows = [
            RunCommitRow {
                kind: RunRowKind::StepStarted,
                source_key: "fixture-start".into(),
                content: Default::default(),
            },
            RunCommitRow {
                kind: RunRowKind::ModelCall,
                source_key: "fixture-model".into(),
                content: serde_json::json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "fixture reply", "tool_calls": []},
                })
                .as_object()
                .unwrap()
                .clone(),
            },
        ];
        let commit = RunCommit {
            product_id: product.product_id,
            session_id: &session,
            agent_id: AGENT,
            run_id: &opened.run_id,
            lease: &lease,
            expected: opened.snapshot.version,
            rows: &rows,
        };
        assert!(matches!(
            writer.commit_run(commit).await,
            Err(StoreError::CommitUnknown(_))
        ));
        relay.await.unwrap().unwrap().unwrap();
        let ReplayReceipt { version, .. } = fixture
            .provider
            .confirm_run_commit(commit)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(version.journal_seq, opened.snapshot.version.journal_seq + 2);
        let name = lock_name("session", &fixture.provider.database, &session);
        assert_eq!(fixture.lock_owner(&name).await, None);
    })
    .await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_discards_snapshot_cancelled_during_prepare() {
    with_mysql(async |mut fixture| {
        let (id, thread) = fixture.connection().await;
        fixture
            .inspect
            .execute("LOCK TABLES pool_return_gate WRITE")
            .await
            .unwrap();
        let mut snapshot = fixture
            .provider
            .checkout()
            .await
            .unwrap()
            .begin_read_snapshot()
            .await
            .unwrap();
        let read = "SELECT COUNT(*) FROM pool_return_gate WHERE id = ?";
        let blocked = tokio::spawn(async move {
            query_scalar::<_, i64>(read)
                .bind(1_i64)
                .fetch_one(&mut *snapshot)
                .await
        });
        // A cold prepared statement waits for table metadata before returning its
        // statement ID. Cancel while the server is still processing its PREPARE.
        fixture.wait_for_metadata_lock(thread).await;
        blocked.abort();
        assert!(blocked.await.unwrap_err().is_cancelled());

        // The single permit must be available even while the old PREPARE is blocked.
        let replacement = timeout(BUDGET / 2, fixture.provider.checkout()).await;
        fixture.inspect.execute("UNLOCK TABLES").await.unwrap();
        let mut snapshot = replacement
            .expect("a cancelled PREPARE must not hold the pool permit for cleanup")
            .unwrap()
            .begin_read_snapshot()
            .await
            .unwrap();
        let replacement_id = connection_id(&mut snapshot).await;
        assert_ne!(id, replacement_id);
        let count: i64 = query_scalar(read)
            .bind(1_i64)
            .fetch_one(&mut *snapshot)
            .await
            .unwrap();
        assert_eq!(count, 0);
        snapshot.commit().await.unwrap();
        let (reused_id, reused_thread) = fixture.connection().await;
        assert_eq!(reused_id, replacement_id);
        fixture.assert_no_open_transaction(reused_thread).await;
    })
    .await;
}

#[tokio::test]
#[ignore = "requires a private MySQL fixture with performance_schema instrumentation"]
async fn mysql_pool_return_discards_when_autocommit_drain_is_cancelled() {
    with_mysql(async |mut fixture| {
        let (id, thread) = fixture.connection().await;
        let before = fixture.last_event(thread).await;
        fixture
            .inspect
            .execute("LOCK TABLES pool_return_gate WRITE")
            .await
            .unwrap();
        let mut conn = fixture.provider.checkout().await.unwrap();
        let first = conn
            .fetch_optional(raw_sql("SELECT 1; SELECT id FROM pool_return_gate"))
            .await
            .unwrap();
        assert!(first.is_some());
        let finish = tokio::spawn(conn.finish_autocommit_read());
        fixture.wait_for_metadata_lock(thread).await;
        assert!(!finish.is_finished());
        finish.abort();
        assert!(finish.await.unwrap_err().is_cancelled());
        fixture.inspect.execute("UNLOCK TABLES").await.unwrap();
        assert_ne!(fixture.connection().await.0, id);
        let events = fixture.events_since(thread, before).await;
        assert!(
            events
                .iter()
                .all(|(event, sql)| event != "statement/com/Ping"
                    && sql.as_deref().is_none_or(|sql| !sql.starts_with("ROLLBACK")
                        && !sql.starts_with("SELECT CAST(RELEASE_ALL_LOCKS()"))),
            "{events:?}"
        );
    })
    .await;
}
