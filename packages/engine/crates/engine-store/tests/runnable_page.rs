// @proves P-02 W-02
// @scenario startup-history-bounded@7858309bde68d74f
#[cfg(feature = "database-contract-tests")]
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::fmt::Write;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{LeaseStore, StoreError, WakeLookup, WakeStore, WakeTarget},
};

const PRODUCT: &str = "patrol-fixture";
const PAGE_CAP: usize = 100;
const EXPIRED_COUNT: usize = PAGE_CAP + 7;

fn target(session: &str, agent: &str) -> WakeTarget {
    WakeTarget {
        session_id: session.to_owned(),
        agent_id: agent.to_owned(),
        product_id: PRODUCT.to_owned(),
    }
}

fn prepare() -> (String, Vec<WakeTarget>) {
    let mut sql = String::new();
    let mut expected = Vec::new();
    // The first 100 candidates stay eligible throughout the scan. Their keys
    // share a deadline and include multiple agents in the same session.
    for (session, agent, expiry) in std::iter::once(("z-oldest".to_owned(), "m", 1))
        .chain((0..EXPIRED_COUNT - 2).map(|n| {
            (
                format!("e{:03}", n / 2),
                if n % 2 == 0 { "a" } else { "b" },
                5,
            )
        }))
        .chain(std::iter::once(("a-later".to_owned(), "m", 9)))
    {
        add_agent(&mut sql, &session, agent, "running");
        add_lease(&mut sql, &session, agent, expiry);
        expected.push(target(&session, agent));
    }
    for n in 0..PAGE_CAP + 6 {
        let session = format!("u{:03}", n / 2);
        let agent = if n % 2 == 0 { "a" } else { "b" };
        if n % 2 == 0 {
            add_agent(&mut sql, &session, agent, "idle");
            add_inbox(&mut sql, &session, agent, "one", true);
            add_inbox(&mut sql, &session, agent, "two", true);
        } else {
            add_agent(&mut sql, &session, agent, "running");
        }
        expected.push(target(&session, agent));
    }
    add_agent(&mut sql, "skipped-live", "m", "running");
    add_lease(&mut sql, "skipped-live", "m", 9_000_000_000);
    add_agent(&mut sql, "skipped-no-wake", "m", "idle");
    add_lease(&mut sql, "skipped-no-wake", "m", 1);
    add_inbox(&mut sql, "skipped-no-wake", "m", "non-waking", false);
    add_agent(&mut sql, "skipped-archived", "m", "running");
    add_lease(&mut sql, "skipped-archived", "m", 1);
    writeln!(sql,
        "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
         VALUES ('{PRODUCT}', 'skipped-archived', 'other', 1);",
    ).unwrap();
    (sql, expected)
}

fn add_agent(sql: &mut String, session: &str, agent: &str, status: &str) {
    writeln!(sql,
        "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id, creation_state,
                                 status, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('{session}', '{agent}', 'parent', '{PRODUCT}', 'created', '{status}', 1, 1, 1, 0);",
    ).unwrap();
}

fn add_lease(sql: &mut String, session: &str, agent: &str, expiry: i64) {
    writeln!(
        sql,
        "INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
         VALUES ('{PRODUCT}', '{session}', '{agent}', 'old', 'fixture', {expiry});",
    )
    .unwrap();
}

fn add_inbox(sql: &mut String, session: &str, agent: &str, key: &str, wakes: bool) {
    writeln!(sql,
        "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                            config, request_id, source_principal, product_id)
         VALUES ('{session}', '{agent}', '{key}', 'user_message', '', '', {wakes}, '{{}}', '{key}', '{{}}', '{PRODUCT}');",
    ).unwrap();
}

async fn check_wake_batches(store: &impl WakeStore, expected: &[WakeTarget]) {
    let expired = &expected[0];
    let idle = &expected[EXPIRED_COUNT];
    let two = [
        lookup(PRODUCT, &idle.session_id, &idle.agent_id),
        lookup(PRODUCT, &expired.session_id, &expired.agent_id),
    ];
    assert_eq!(
        store.wake_targets(&two).await.unwrap(),
        [idle.clone(), expired.clone()]
    );
    let mixed = [
        two[0],
        lookup(PRODUCT, &idle.session_id, &expired.agent_id),
        lookup(PRODUCT, "skipped-live", "m"),
        two[0],
        lookup(PRODUCT, "skipped-no-wake", "m"),
        lookup(PRODUCT, "skipped-archived", "m"),
        lookup(PRODUCT, "missing", "m"),
        two[1],
    ];
    assert_eq!(
        store.wake_targets(&mixed).await.unwrap(),
        [idle.clone(), expired.clone()]
    );
    assert!(store.wake_targets(&[]).await.unwrap().is_empty());
    for invalid in [
        [two[0], lookup(PRODUCT, "", "m")],
        [two[0], lookup(PRODUCT, "session", "agent\0")],
        // The product is validated like the other two identifiers.
        [two[0], lookup("", "session", "m")],
        [two[0], lookup("product\0", "session", "m")],
    ] {
        assert!(
            matches!(store.wake_targets(&invalid).await, Err(StoreError::InvalidIdentity)),
            "an invalid product, session or agent must reject the batch"
        );
    }
    assert!(matches!(
        store.wake_targets(&[two[0]; 101]).await,
        Err(StoreError::InvalidIdentity)
    ));

    check_wake_product_scope(store, idle).await;

    // Keep the caller responsible for splitting work beyond the Store's cap.
    let requested: Vec<_> = expected.iter().rev().take(120).collect();
    let keys: Vec<_> = requested.iter().map(|target| target.lookup()).collect();
    let mut found = Vec::new();
    for chunk in keys.chunks(PAGE_CAP) {
        found.extend(store.wake_targets(chunk).await.unwrap());
    }
    assert_eq!(found.iter().collect::<Vec<_>>(), requested);
}

/// A lookup under `product` for the pair `(session, agent)`.
fn lookup<'a>(product: &'a str, session: &'a str, agent: &'a str) -> WakeLookup<'a> {
    WakeLookup { product_id: product, session_id: session, agent_id: agent }
}

/// The product is part of every lookup (MB-01). The agent belongs to `PRODUCT`;
/// a lookup for the same pair under any other product must get no answer, and
/// must never cost, reorder or duplicate the answer for the owning product.
async fn check_wake_product_scope(store: &impl WakeStore, owned: &WakeTarget) {
    const OTHER: &str = "other-product";
    let (session, agent) = (owned.session_id.as_str(), owned.agent_id.as_str());
    let right = lookup(PRODUCT, session, agent);
    let wrong = lookup(OTHER, session, agent);

    // Positive: the owning product is answered with its declared identity.
    assert_eq!(store.wake_targets(&[right]).await.unwrap(), [owned.clone()]);
    // Wrong product: no result, not an error and not a fallback to the owner.
    assert!(store.wake_targets(&[wrong]).await.unwrap().is_empty());

    // Same pair under two products in one batch: one lookup per product, only
    // the owning product answered, whichever order the hints arrived in. A
    // forged product neither swallows nor displaces the real answer.
    for batch in [[right, wrong], [wrong, right]] {
        assert_eq!(
            store.wake_targets(&batch).await.unwrap(),
            [owned.clone()],
            "a forged product must not swallow the owning product's answer"
        );
    }
    // A forged product beside a real one does not disturb another target either.
    let other = lookup(PRODUCT, "skipped-live", "m");
    assert_eq!(store.wake_targets(&[wrong, other, right]).await.unwrap(), [owned.clone()]);

    // Deduplication is on the full triple: an exact repeat collapses, a
    // different product is a second lookup (and here a second empty answer).
    assert_eq!(store.wake_targets(&[right, right]).await.unwrap(), [owned.clone()]);
    assert!(store.wake_targets(&[wrong, wrong]).await.unwrap().is_empty());
}

async fn contract(store: &(impl WakeStore + LeaseStore), expected: Vec<WakeTarget>) {
    check_wake_batches(store, &expected).await;
    let first = store.runnable_page(usize::MAX, None).await.unwrap();
    assert_eq!(first.targets.as_slice(), &expected[..PAGE_CAP]);
    assert!(first.next_cursor.is_some());
    assert!(
        store
            .runnable_page(0, first.next_cursor.as_ref())
            .await
            .unwrap()
            .targets
            .is_empty()
    );
    // Simulate a permanently failing first batch by leaving it unchanged.
    let mut after = first.next_cursor;
    for remaining in expected[PAGE_CAP..].chunks(PAGE_CAP) {
        let page = store
            .runnable_page(usize::MAX, after.as_ref())
            .await
            .unwrap();
        assert_eq!(page.targets, remaining);
        after = page.next_cursor;
    }
    assert!(after.is_none());
    let restart = store
        .runnable_page(usize::MAX, after.as_ref())
        .await
        .unwrap();
    assert_eq!(restart.targets, first.targets);

    // A live lease removes the cursor's last candidate from the expired range.
    let boundary = &restart.targets[PAGE_CAP - 1];
    let grant = store
        .acquire_lease(&boundary.session_id, &boundary.agent_id, "worker")
        .await
        .unwrap()
        .unwrap();
    let successor = &expected[PAGE_CAP];
    assert_eq!(
        store
            .wake_targets(&[boundary.lookup(), successor.lookup()])
            .await
            .unwrap(),
        [successor.clone()]
    );
    let last_expired = store
        .runnable_page(EXPIRED_COUNT - PAGE_CAP, restart.next_cursor.as_ref())
        .await
        .unwrap();
    assert_eq!(last_expired.targets, expected[PAGE_CAP..EXPIRED_COUNT]);

    let first_unleased = store
        .runnable_page(PAGE_CAP, last_expired.next_cursor.as_ref())
        .await
        .unwrap();
    assert_eq!(
        first_unleased.targets,
        expected[EXPIRED_COUNT..EXPIRED_COUNT + PAGE_CAP]
    );
    // These candidates remain runnable at the same keys after a failed attempt.
    claim_and_release(store, &first_unleased.targets).await;
    let tail = store
        .runnable_page(PAGE_CAP, first_unleased.next_cursor.as_ref())
        .await
        .unwrap();
    assert_eq!(tail.targets, expected[EXPIRED_COUNT + PAGE_CAP..]);
    assert!(tail.next_cursor.is_none());

    // Expired leases move into the unleased group after a failed takeover.
    // Continue from the original first page's key and read the remaining expired leases.
    claim_and_release(store, &restart.targets[..PAGE_CAP - 1]).await;
    assert!(
        store
            .release_lease(&boundary.session_id, &boundary.agent_id, &grant.token)
            .await
            .unwrap()
    );
    let next = store
        .runnable_page(EXPIRED_COUNT - PAGE_CAP, restart.next_cursor.as_ref())
        .await
        .unwrap();
    assert_eq!(next.targets, expected[PAGE_CAP..EXPIRED_COUNT]);
}

async fn claim_and_release(store: &impl LeaseStore, agents: &[WakeTarget]) {
    // Take the actual execution credential and release it without advancing work.
    for agent in agents {
        let grant = store
            .acquire_lease(&agent.session_id, &agent.agent_id, "failing-worker")
            .await
            .unwrap()
            .unwrap();
        assert!(
            store
                .release_lease(&agent.session_id, &agent.agent_id, &grant.token)
                .await
                .unwrap()
        );
    }
}

// @scenario wake-decision@43beb1696f54a838
#[tokio::test]
async fn sqlite_patrol_advances_past_failed_batches_and_wraps() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("patrol.db");
    // The release may queue while the acquisition worker finishes acknowledging the grant.
    let capacity = std::num::NonZeroU16::new(2).unwrap();
    let store = SqliteProvider::open(&path, capacity).await.unwrap();
    let (sql, expected) = prepare();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(&sql)
        .unwrap();
    contract(&store, expected).await;
}

#[cfg(feature = "database-contract-tests")]
mod network {
    use std::{
        env,
        num::NonZeroU32,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
    use sqlx_core::{connection::Connection, executor::Executor, raw_sql::raw_sql};
    use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
    use sqlx_postgres::{PgConnectOptions, PgConnection};

    use super::{contract, prepare};

    const BUDGET: Duration = Duration::from_secs(10);

    fn namespace() -> String {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        format!("patrol_{}_{time}", std::process::id())
    }

    #[tokio::test]
    async fn postgres_empty_patrol_page_is_one_autocommit_read() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
            .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
            .parse()
            .expect("invalid PostgreSQL test connection configuration");
        let database = namespace();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let scoped = crate::pg_statement_counts::isolate_database(&mut admin, &options, &database).await;
        let result = tokio::spawn(async move {
            use anywhere_engine_store::store::WakeStore;
            use crate::pg_statement_counts::monotonic_total;

            let store = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            store.initialize_schema().await.unwrap();
            let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
            inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
            assert_eq!(store.runnable_page(100, None).await.unwrap(), Default::default());
            let before = monotonic_total(&mut inspect, "patrol_total", "calls", "true").await;
            assert_eq!(store.runnable_page(0, None).await.unwrap(), Default::default());
            let zero = monotonic_total(&mut inspect, "patrol_total", "calls", "true").await;
            assert_eq!(zero, before, "limit zero does no database work");
            assert_eq!(store.runnable_page(100, None).await.unwrap(), Default::default());
            let after = monotonic_total(&mut inspect, "patrol_total", "calls", "true").await;
            assert_eq!(after - zero, 1, "an empty patrol page is one statement including transaction control");
        })
        .await;
        crate::pg_statement_counts::drop_database(&mut admin, &database, true).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn postgres_patrol_advances_past_failed_batches_and_wraps() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
            .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
            .parse()
            .expect("invalid PostgreSQL test connection configuration");
        let schema = namespace();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();

        let scoped = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
        let result = tokio::spawn(async move {
            let store = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            store.initialize_schema().await.unwrap();
            let mut fixture = PgConnection::connect_with(&scoped).await.unwrap();
            let (sql, expected) = prepare();
            fixture.execute(sql.as_str()).await.unwrap();
            contract(&store, expected).await;
        })
        .await;
        crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn postgres_patrol_observes_committed_lease_eligibility_without_granting_a_claim() {
        use anywhere_engine_store::store::{LeaseStore, WakeStore};
        use super::{PRODUCT, add_agent, add_lease, target};

        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
            .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
            .parse()
            .expect("invalid PostgreSQL test connection configuration");
        let database = namespace();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let scoped = crate::pg_statement_counts::isolate_database(&mut admin, &options, &database).await;
        let result = tokio::spawn(async move {
            let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            let peer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            let advanced = PostgresProvider::connect_with_test_clock_offset(
                scoped.clone(), NonZeroU32::MIN, BUDGET, 600.0,
            ).await.unwrap();
            worker.initialize_schema().await.unwrap();
            let mut fixture = PgConnection::connect_with(&scoped).await.unwrap();
            let mut sql = String::new();
            for session in ["a-unleased", "z-expired", "z-future"] {
                add_agent(&mut sql, session, "m", "running");
            }
            add_lease(&mut sql, "z-expired", "m", 1);
            fixture.execute(sql.as_str()).await.unwrap();
            sqlx_core::query::query(
                "INSERT INTO lease (product_id, session_id, agent_id, holder, token, expires_at)
                 VALUES ($1, 'z-future', 'm', 'old', 'future', EXTRACT(EPOCH FROM statement_timestamp()) + 300)",
            ).bind(PRODUCT).execute(&mut fixture).await.unwrap();
            let expired = target("z-expired", "m");
            let future = target("z-future", "m");
            let unleased = target("a-unleased", "m");

            assert_eq!(advanced.runnable_page(10, None).await.unwrap().targets,
                [expired.clone(), future, unleased.clone()]);
            assert!(worker.acquire_lease("z-future", "m", "worker").await.unwrap().is_none());
            let mut writer = fixture.begin().await.unwrap();
            writer.execute("UPDATE lease SET expires_at = 9000000000 WHERE session_id = 'z-expired'")
                .await.unwrap();
            let (a, b) = tokio::join!(worker.runnable_page(10, None), peer.runnable_page(10, None));
            for page in [a.unwrap(), b.unwrap()] {
                assert_eq!(page.targets, [expired.clone(), unleased.clone()]);
                assert!(page.next_cursor.is_none());
            }
            writer.rollback().await.unwrap();

            let (a, b) = tokio::join!(
                worker.acquire_lease("z-expired", "m", "worker"),
                peer.acquire_lease("z-expired", "m", "peer"),
            );
            assert_ne!(a.unwrap().is_some(), b.unwrap().is_some(), "the read authorizes neither contender");
            assert_eq!(peer.runnable_page(10, None).await.unwrap().targets, [unleased]);
        }).await;
        crate::pg_statement_counts::drop_database(&mut admin, &database, true).await;
        result.unwrap();
    }

    async fn patrol_cost(inspect: &mut MySqlConnection) -> (i64, i64) {
        sqlx_core::query_as::query_as(
            "SELECT CAST(t.THREAD_ID AS SIGNED), CAST(s.VARIABLE_VALUE AS SIGNED)
             FROM performance_schema.status_by_thread s
             JOIN performance_schema.threads t ON t.THREAD_ID = s.THREAD_ID
             WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
               AND s.VARIABLE_NAME = 'Questions'",
        ).fetch_one(inspect).await.unwrap()
    }

    #[tokio::test]
    async fn mysql_patrol_advances_past_failed_batches_and_wraps() {
        let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
            .expect("database contract tests require an isolated ANYWHERE_TEST_MYSQL_URL")
            .parse()
            .expect("invalid MySQL test connection configuration");
        let database = namespace();
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        admin
            .execute(raw_sql(&format!("CREATE DATABASE {database}")))
            .await
            .unwrap();
        let scoped = options.database(&database);
        let result = tokio::spawn(async move {
            let store = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            store.initialize_schema().await.unwrap();
            use anywhere_engine_store::store::WakeStore;
            let mut fixture = MySqlConnection::connect_with(&scoped).await.unwrap();
            // Warm the single connection's statement cache. Query the server
            // from a separate connection so the probe never counts itself.
            assert_eq!(store.runnable_page(100, None).await.unwrap(), Default::default());
            let before = patrol_cost(&mut fixture).await;
            assert_eq!(store.runnable_page(0, None).await.unwrap(), Default::default());
            assert_eq!(patrol_cost(&mut fixture).await, before);
            assert_eq!(store.runnable_page(100, None).await.unwrap(), Default::default());
            let after = patrol_cost(&mut fixture).await;
            assert_eq!(after.0, before.0, "same MySQL connection");
            assert_eq!(after.1 - before.1, 1, "one snapshot including transaction control");
            let (sql, expected) = prepare();
            fixture.execute(raw_sql(&sql)).await.unwrap();
            contract(&store, expected).await;
        })
        .await;
        admin
            .execute(raw_sql(&format!("DROP DATABASE {database}")))
            .await
            .unwrap();
        result.unwrap();
    }
}
