#![cfg(feature = "database-contract-tests")]

//! Round-trip ceilings for the two transactions the commit-round-trips design
//! converges next to the commit guard: opening a claimed run, and resolving an
//! inbox wait (`wait.ended`). Counts are connection-level statement events,
//! excluding driver prepare/close/ping. The ceilings are the converged totals;
//! they fail on the unmerged header.

use std::{collections::HashMap, env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        BlockPatrolChange, BlockRun, BlockStart, BlockingStore, ClaimedRun, CreateSessionWithBackground,
        ChildDispatch, ChildPermission, ChildProgress, ContextCoordinate, CreationBackground, CrossAgentDeliveryStore,
        DeliveryClaim, DeliveryCommitStore, DeliveryEffect, DeliveryKind, InboxReceipt, LeaseStore,
        LeaseToken, MessageAdmission, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource, ReceiptVersions,
        RunClaimStore, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        RunSnapshot, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StepIntake, StoreError, SuspendOutcome,
        ToolDelivery, ToolDeliveryAction, WaitStart, WakeLookup, WakeStore, WakeTarget,
        child_agent_id_for, delivery_id_for,
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "mysql-claim-trips",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "claim-trips";
const BUDGET: Duration = Duration::from_secs(10);

/// `begin` + prepared executes + `commit` for a start that consumes one input.
/// Unmerged baseline was 27 (GET_LOCK, fence, two lease reads, snapshot, and
/// RELEASE_ALL_LOCKS). The guard folds those and the carried session head.
const OPEN_RUN_ROUND_TRIPS: usize = 22;
/// Same counting for `resolve_inbox_wait` once an inbox message is waiting.
/// Unmerged baseline was 18. The fence, locked re-read, inbox check, agent
/// state, session head and open pointers are one guard.
const INBOX_WAIT_ROUND_TRIPS: usize = 10;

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

struct Fixture {
    session: String,
    worker: MysqlProvider,
    peer: MysqlProvider,
    inspect: MySqlConnection,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions, worker_slots: NonZeroU32) -> Self {
        let worker = MysqlProvider::connect(options.clone(), worker_slots, BUDGET).await.unwrap();
        worker.initialize_schema().await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut inspect)
        .await
        .unwrap();
        let peer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET).await.unwrap();
        let SessionAdmission::Created(session) = peer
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
        Self { session, worker, peer, inspect }
    }

    // COMMIT acknowledges the request before the pool has released session
    // locks. Both counters must bracket the same operations, including cleanup.
    async fn wait_for_returns(&self) {
        tokio::time::timeout(BUDGET, async {
            while !self.worker.test_pool_is_idle() || !self.peer.test_pool_is_idle() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("all fixture checkouts returned to their pools");
    }

    // The server can send a statement's reply before publishing its counters.
    // Bracket each measurement after cleanup and a later command on each socket.
    async fn flush_statement_counts(&self) {
        self.wait_for_returns().await;
        self.worker.test_flush_statement_counters().await.unwrap();
        self.peer.test_flush_statement_counters().await.unwrap();
    }

    async fn send(&self, request_id: &str) {
        let config = declaration();
        let (located, scheduled) = self
            .peer
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body: request_id,
                title: Some(request_id),
                config: &config,
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(located, AGENT);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)), "{:?}", scheduled.admission);
    }

    async fn lease(&self) -> LeaseToken {
        self.worker.acquire_lease(&self.session, AGENT, "worker").await.unwrap().unwrap().token
    }

    fn commit<'a>(&'a self, lease: &'a LeaseToken, expected: RunVersion, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease,
            expected,
            rows,
        }
    }
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: content.as_object().unwrap().clone() }
}

/// Parents first. A disabled parent makes the child consumer record nothing,
/// which is how a default MySQL 9.7 server leaves `events_statements_history_long` off.
const STATEMENT_CONSUMERS: &[&str] = &[
    "global_instrumentation",
    "thread_instrumentation",
    "events_statements_current",
    "events_statements_history",
    "events_statements_history_long",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StatementCounts {
    begin: i64,
    commit: i64,
    rollback: i64,
    execute: i64,
    text: i64,
}

impl StatementCounts {
    fn round_trips(self) -> i64 {
        self.begin + self.commit + self.rollback + self.execute + self.text
    }

    fn absorb(&mut self, event: &str, count: i64) {
        let slot = match event {
            "statement/sql/begin" => &mut self.begin,
            "statement/sql/commit" => &mut self.commit,
            "statement/sql/rollback" => &mut self.rollback,
            "statement/com/Execute" => &mut self.execute,
            "statement/sql/select"
            | "statement/sql/insert"
            | "statement/sql/update"
            | "statement/sql/delete" => &mut self.text,
            _ => return,
        };
        *slot += count;
    }
}

async fn enable_statement_consumers(conn: &mut MySqlConnection) {
    let names = STATEMENT_CONSUMERS.join("', '");
    query(&format!(
        "UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' WHERE NAME IN ('{names}')"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    let enabled: i64 = query_scalar(&format!(
        "SELECT CAST(COUNT(*) AS SIGNED) FROM performance_schema.setup_consumers
         WHERE NAME IN ('{names}') AND ENABLED = 'YES'"
    ))
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(enabled, STATEMENT_CONSUMERS.len() as i64, "statement consumers must be enabled");
}

/// Per-thread summary, not the global history ring. Other tests cannot flush it,
/// and a thread only counts while it is still in this test's database.
async fn statement_counts(inspect: &mut MySqlConnection) -> HashMap<u64, StatementCounts> {
    let rows: Vec<(u64, String, i64)> = query_as(
        "SELECT t.THREAD_ID, e.EVENT_NAME, CAST(e.COUNT_STAR AS SIGNED)
         FROM performance_schema.events_statements_summary_by_thread_by_event_name AS e
         JOIN performance_schema.threads AS t ON t.THREAD_ID = e.THREAD_ID
         WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID() AND e.COUNT_STAR > 0",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    let mut counts = HashMap::new();
    for (thread, event, count) in rows {
        counts.entry(thread).or_insert_with(StatementCounts::default).absorb(&event, count);
    }
    counts
}

struct Statement {
    event: String,
    sql: Option<String>,
}

async fn history_watermarks(inspect: &mut MySqlConnection) -> HashMap<u64, u64> {
    let rows: Vec<(u64, u64)> = query_as(
        "SELECT t.THREAD_ID, CAST(COALESCE(MAX(h.EVENT_ID), 0) AS UNSIGNED)
         FROM performance_schema.threads AS t
         LEFT JOIN performance_schema.events_statements_history_long AS h ON h.THREAD_ID = t.THREAD_ID
         WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
         GROUP BY t.THREAD_ID",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    rows.into_iter().collect()
}

async fn history_since(inspect: &mut MySqlConnection, before: &HashMap<u64, u64>) -> Vec<Statement> {
    let rows: Vec<(u64, u64, String, Option<String>)> = query_as(
        "SELECT h.THREAD_ID, h.EVENT_ID, h.EVENT_NAME, h.SQL_TEXT
         FROM performance_schema.events_statements_history_long AS h
         JOIN performance_schema.threads AS t ON t.THREAD_ID = h.THREAD_ID
         WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
         ORDER BY h.TIMER_START",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    rows.into_iter()
        .filter(|(thread, id, _, _)| before.get(thread).is_none_or(|seen| id > seen))
        .map(|(_, _, event, sql)| Statement { event, sql })
        .collect()
}

fn history_counts(statements: &[Statement]) -> StatementCounts {
    let mut counts = StatementCounts::default();
    for statement in statements {
        counts.absorb(&statement.event, 1);
    }
    counts
}

fn counts_since(before: &HashMap<u64, StatementCounts>, after: &HashMap<u64, StatementCounts>) -> StatementCounts {
    let mut delta = StatementCounts::default();
    for (thread, counts) in after {
        let prior = before.get(thread).copied().unwrap_or_default();
        delta.begin += counts.begin - prior.begin;
        delta.commit += counts.commit - prior.commit;
        delta.rollback += counts.rollback - prior.rollback;
        delta.execute += counts.execute - prior.execute;
        delta.text += counts.text - prior.text;
    }
    delta
}

fn assert_round_trips(label: &str, history: StatementCounts, summary: StatementCounts, ceiling: usize) {
    assert!(
        history.begin >= 1 && history.commit >= 1 && history.round_trips() > 0,
        "{label} history counted no transaction (begin={}, commit={}, trips={history:?}). \
         events_statements_history_long is off, so an empty read must not pass the ceiling.",
        history.begin, history.commit,
    );
    assert_eq!(
        history.round_trips(), summary.round_trips(),
        "{label} history lost rows against the per-thread summary: history={history:?} summary={summary:?}",
    );
    assert!(
        summary.round_trips() as usize <= ceiling,
        "{label} took {} round trips, ceiling {ceiling}: {summary:?}",
        summary.round_trips(),
    );
}

async fn with_mysql<F, Fut>(test: F)
where
    F: FnOnce(Fixture) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    with_mysql_workers(NonZeroU32::MIN, test).await;
}

async fn with_mysql_workers<F, Fut>(worker_slots: NonZeroU32, test: F)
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
    enable_statement_consumers(&mut setup).await;
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))").fetch_one(&mut setup).await.unwrap();
    let database = format!("contract_trips_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut setup).await.unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move { test(Fixture::new(options, worker_slots).await).await }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut setup).await.unwrap();
    result.unwrap();
}

// @proves AR-05 C-03
#[tokio::test]
async fn current_creation_without_background_uses_one_preparation_query() {
    with_mysql(async |mut fixture| {
        let metadata = Map::from_iter([("label".into(), json!("original"))]);
        let request = NewSession {
            product: PRODUCT,
            request_id: "current-creation",
            main_agent_id: AGENT,
            metadata: Some(&metadata),
        };
        // Bracket the request with idle connections, as in the other counter
        // tests. Pool cleanup can still be running after the commit reply.
        fixture.wait_for_returns().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let SessionAdmission::Created(session) = fixture.worker
            .create_session_current(request, CreationBackground::default())
            .await.unwrap()
        else { panic!("the first request must allocate a new session") };
        fixture.wait_for_returns().await;
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_since(&mut fixture.inspect, &watermarks).await;
        let executes: Vec<_> = history.iter()
            .filter(|statement| statement.event == "statement/com/Execute")
            .collect();
        let named_locks = executes.iter().filter(|statement| {
            statement.sql.as_deref().is_some_and(|sql| sql.to_ascii_uppercase().contains("GET_LOCK("))
        }).count();
        let inserts = |table: &str| executes.iter().filter(|statement| {
            statement.sql.as_deref().is_some_and(|sql| {
                sql.split_whitespace().take(3).collect::<Vec<_>>().join(" ")
                    .eq_ignore_ascii_case(table)
            })
        }).count();
        let journal_inserts = inserts("INSERT INTO journal");
        let agent_inserts = inserts("INSERT INTO view_agent");
        eprintln!("single current creation: {summary:?}, GET_LOCK={named_locks}, \
            journal inserts={journal_inserts}, agent inserts={agent_inserts}");

        assert_ne!(session, fixture.session);
        assert_eq!(fixture.peer.create_session_current(request, CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(session.clone()));
        let changed = Map::from_iter([("label".into(), json!("changed"))]);
        assert!(matches!(fixture.peer.create_session_current(
            NewSession { metadata: Some(&changed), ..request }, CreationBackground::default(),
        ).await, Err(StoreError::RequestConflict)));

        query("UPDATE products SET product_auth_version = 2 WHERE id = ?")
            .bind(PRODUCT.product_id)
            .execute(&mut fixture.inspect)
            .await.unwrap();
        for request_id in [request.request_id, "current-creation-with-stale-authorization"] {
            assert!(matches!(fixture.peer.create_session_current(
                NewSession { request_id, ..request }, CreationBackground::default(),
            ).await, Err(StoreError::UnverifiedProduct)));
        }

        let (journal, agents, background): (i64, i64, i64) = query_as(
            "SELECT (SELECT COUNT(*) FROM journal WHERE product_id = ?),
                    (SELECT COUNT(*) FROM view_agent WHERE product_id = ?),
                    (SELECT COUNT(*) FROM view_context WHERE product_id = ? AND session_id = ?)",
        ).bind(PRODUCT.product_id).bind(PRODUCT.product_id).bind(PRODUCT.product_id).bind(&session)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((journal, agents, background), (2, 2, 0));
        let stored: String = query_scalar(
            "SELECT metadata FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(PRODUCT.product_id).bind(&session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(serde_json::from_str::<Map<String, Value>>(&stored).unwrap(), metadata);

        // Compare prepared executions only. Connection cleanup can issue a text SELECT.
        assert_eq!(executes.len() as i64, summary.execute, "history and thread summary must agree");
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0), "{summary:?}");
        assert_eq!(named_locks, 1, "one prepared GET_LOCK for the creation request");
        assert_eq!((journal_inserts, agent_inserts), (1, 1));
        assert_eq!(executes.len() - named_locks, 3,
            "expected one preparation query and two inserts after GET_LOCK: {summary:?}");
    }).await;
}

// @proves IB-01 SK-03 V-20
#[tokio::test]
async fn grouped_pending_messages_commit_once_with_independent_receipts() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let other_agent = "other-main";
        let SessionAdmission::Created(other_session) = fixture.peer.create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create-for-grouped-pending",
                main_agent_id: other_agent,
                metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("the second session must be new") };
        let config = declaration();
        let first = PreparedUserMessage {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: "",
            request_id: "same-pending-request",
            body: "message for the first session",
            title: Some("first pending message"),
            config: &config,
            metadata: None,
        };
        let second = PreparedUserMessage {
            session_id: &other_session,
            body: "message for the second session",
            title: Some("second pending message"),
            ..first
        };

        // Creating the peer session releases its named locks asynchronously.
        // Both meters must start and end after the same pool-return boundary.
        fixture.wait_for_returns().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let (left, right) = tokio::join!(
            fixture.worker.submit_pending_message(first),
            fixture.worker.submit_pending_message(second),
        );
        fixture.wait_for_returns().await;
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &watermarks).await);
        eprintln!("two independent pending messages: {summary:?}");

        let mut arrivals = Vec::new();
        for (request, expected_agent, outcome) in [(first, AGENT, left), (second, other_agent, right)] {
            let (agent_id, result) = outcome.unwrap();
            assert_eq!(agent_id, expected_agent);
            let MessageAdmission::Delivered(receipt) = result.admission else {
                panic!("each session must admit its own input");
            };
            assert!(receipt.arrival > 0 && receipt.received_at.is_finite() && receipt.received_at > 0.0);
            assert_eq!(result.wake, Some(WakeTarget {
                product_id: PRODUCT.product_id.into(),
                session_id: request.session_id.into(),
                agent_id,
            }));
            assert_eq!(result.projection, Some(ReceiptVersions { previous: 1, committed: 2 }));
            arrivals.push(receipt);
        }
        assert_ne!(arrivals[0].arrival, arrivals[1].arrival);

        let current = ProductSource { product_auth_version: PRODUCT.product_auth_version + 1, ..PRODUCT };
        query("UPDATE products SET product_auth_version = ? WHERE id = ?")
            .bind(current.product_auth_version)
            .bind(PRODUCT.product_id)
            .execute(&mut fixture.inspect).await.unwrap();
        let (retry, denied) = tokio::join!(
            fixture.peer.submit_pending_message(PreparedUserMessage {
                product: current, body: "retry must keep the first body", ..first
            }),
            fixture.peer.submit_pending_message(second),
        );
        let (agent_id, retry) = retry.unwrap();
        assert_eq!(agent_id, AGENT);
        assert_eq!(retry.admission, MessageAdmission::AlreadyDelivered(arrivals[0]));
        assert!(retry.wake.is_none());
        assert!(retry.projection.is_none());
        assert!(matches!(denied, Err(StoreError::UnverifiedProduct)), "{denied:?}");
        assert!(matches!(fixture.peer.submit_pending_message(PreparedUserMessage {
            request_id: "stale-new-input", ..second
        }).await, Err(StoreError::UnverifiedProduct)));
        let (agent_id, retry) = fixture.peer.submit_pending_message(
            PreparedUserMessage { product: current, ..second },
        ).await.unwrap();
        assert_eq!(agent_id, other_agent);
        assert_eq!(retry.admission, MessageAdmission::AlreadyDelivered(arrivals[1]));
        assert!(retry.wake.is_none());
        assert!(retry.projection.is_none());

        let mut source_keys = Vec::new();
        for ((request, agent_id), receipt) in [(first, AGENT), (second, other_agent)].into_iter().zip(arrivals) {
            let pending: Vec<(i64, f64, String, String, String, String, bool)> = query_as(
                "SELECT i.arrival, r.received_at, i.request_id COLLATE utf8mb4_0900_ai_ci,
                        i.source_key COLLATE utf8mb4_0900_ai_ci, i.body, i.title, i.wake = 1
                 FROM inbox i JOIN inbox_receipt r ON r.arrival = i.arrival
                 WHERE i.product_id = ? AND i.session_id = ? AND i.agent_id = ?",
            ).bind(PRODUCT.product_id).bind(request.session_id).bind(agent_id)
                .fetch_all(&mut fixture.inspect).await.unwrap();
            let [(arrival, received_at, request_id, source_key, body, title, wake)] = pending.as_slice() else {
                panic!("expected exactly one pending message for {}", request.session_id);
            };
            assert_eq!((*arrival, *received_at), (receipt.arrival, receipt.received_at));
            assert_eq!(request_id, request.request_id);
            assert_ne!(source_key, request_id);
            assert_eq!(body, request.body);
            assert_eq!(Some(title.as_str()), request.title);
            assert!(*wake);
            source_keys.push(source_key.clone());

            let projection: (i64, i64, i64, f64) = query_as(
                "SELECT rev, agent_rev, inbox_rev, last_input_at FROM view_agent
                 WHERE product_id = ? AND session_id = ? AND agent_id = ?",
            ).bind(PRODUCT.product_id).bind(request.session_id).bind(agent_id)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(projection, (2, 2, 2, receipt.received_at));
        }
        assert_ne!(source_keys[0], source_keys[1]);

        // Same product versions, but only one credential is still valid.
        // A rejected group must leave the healthy member free to commit once.
        let expired = ProductSource { expires_at: 1.0, ..current };
        let fresh = PreparedUserMessage { product: current, request_id: "new-after-rotation", ..first };
        let (healthy, denied) = tokio::join!(
            fixture.worker.submit_pending_message(fresh),
            fixture.worker.submit_pending_message(PreparedUserMessage {
                product: expired, request_id: "expired-input", ..second
            }),
        );
        let MessageAdmission::Delivered(accepted) = healthy.unwrap().1.admission else {
            panic!("the healthy input must be admitted");
        };
        assert!(matches!(denied, Err(StoreError::UnverifiedProduct)));
        let (duplicate, independent) = tokio::join!(
            fixture.worker.submit_pending_message(fresh),
            fixture.worker.submit_pending_message(PreparedUserMessage {
                product: current, request_id: "independent", ..second
            }),
        );
        assert_eq!(duplicate.unwrap().1.admission, MessageAdmission::AlreadyDelivered(accepted));
        assert!(matches!(independent.unwrap().1.admission, MessageAdmission::Delivered(_)));
        for session in [&fixture.session, &other_session] {
            let counts: (i64, i64) = query_as(
                "SELECT COUNT(*), COUNT(IF(request_id = 'expired-input', 1, NULL))
                 FROM inbox WHERE product_id = ? AND session_id = ?",
            ).bind(PRODUCT.product_id).bind(session).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(counts, (2, 0));
        }
        assert_eq!(journal_rows(&mut fixture.inspect).await, 2, "unread inputs stay in the inbox");
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        assert_eq!(summary.text, 0, "the pending batch does not acquire named locks");
        assert_eq!((summary.begin, summary.commit, summary.rollback, summary.execute), (1, 1, 0, 6),
            "two independent pending messages must share one transaction and six prepared executions: {summary:?}");
    }).await;
}

struct ColdClaim {
    session: String,
    run_id: String,
    holder: String,
    request_id: String,
    body: String,
    arrival: i64,
    source_key: String,
    previous: RunVersion,
}

impl ColdClaim {
    async fn prepare(fixture: &mut Fixture, index: usize) -> Self {
        let SessionAdmission::Created(session) = fixture.peer.create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: &format!("create-cold-{index}"),
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("cold claim session {index}") };
        let request_id = format!("cold-input-{index}");
        let body = format!("distinct cold start message {index}");
        let (agent, scheduled) = fixture.peer.submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: "",
            request_id: &request_id,
            body: &body,
            title: Some(&request_id),
            config: &declaration(),
            metadata: None,
        }).await.unwrap();
        assert_eq!(agent, AGENT);
        let MessageAdmission::Delivered(receipt) = scheduled.admission else { panic!("fresh cold input {index}") };
        let (source_key, seq, rev): (String, i64, i64) = query_as(
            "SELECT i.source_key COLLATE utf8mb4_0900_ai_ci, a.folded_through, a.rev
             FROM inbox i JOIN view_agent a USING (product_id, session_id, agent_id)
             WHERE i.product_id = ? AND i.session_id = ? AND i.agent_id = ? AND i.arrival = ?",
        ).bind(PRODUCT.product_id).bind(&session).bind(AGENT).bind(receipt.arrival)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        Self {
            session,
            run_id: format!("cold-run-{index}"),
            holder: format!("cold-holder-{index}"),
            request_id,
            body,
            arrival: receipt.arrival,
            source_key,
            previous: RunVersion { journal_seq: seq.try_into().unwrap(), revision: rev.try_into().unwrap() },
        }
    }

    async fn claim(&self, worker: &MysqlProvider, product_id: &str, guard: RunWriteGuard) -> Result<ClaimedRun, StoreError> {
        worker.claim_run_with_boundary(product_id, &self.session, AGENT, &self.run_id, &self.holder, true, guard).await
    }

    async fn assert_lease(&self, fixture: &mut Fixture, expected: Option<(&LeaseToken, &str)>) {
        let stored: Option<(String, String, bool)> = query_as(
            "SELECT token COLLATE utf8mb4_0900_ai_ci, holder COLLATE utf8mb4_0900_ai_ci,
                    expires_at > UNIX_TIMESTAMP(UTC_TIMESTAMP(6))
             FROM lease WHERE session_id = ? AND agent_id = ?",
        ).bind(&self.session).bind(AGENT).fetch_optional(&mut fixture.inspect).await.unwrap();
        let stored = stored.map(|(token, holder, live)| (LeaseToken::from_test_database(token), holder, live));
        assert_eq!(stored, expected.map(|(token, holder)| (token.clone(), holder.to_owned(), true)), "lease for {}", self.run_id);
    }

    async fn assert_started(&self, fixture: &mut Fixture, outcome: ClaimedRun) -> LeaseToken {
        let ClaimedRun::Opened { grant, run } = outcome else { panic!("{} did not start: {outcome:?}", self.run_id) };
        assert_eq!(run.kind, OpenedRunKind::Started);
        assert_eq!(run.run_id, self.run_id);
        assert!(run.is_main);
        assert!(grant.remaining_seconds.is_finite() && grant.remaining_seconds > 0.0);
        self.assert_lease(fixture, Some((&grant.token, &self.holder))).await;

        let start = run.start_transition.as_ref().unwrap();
        assert_eq!(start.previous, self.previous);
        assert!(start.parent_revision.is_none());
        let version = run.snapshot.version;
        assert_eq!(version.revision, self.previous.revision + 1);
        assert_eq!(version.journal_seq, self.previous.journal_seq + 2);
        assert_eq!(run.snapshot.step, 0);
        assert!(run.snapshot.open_step.is_none());
        assert_eq!(run.snapshot.config_seq, version.journal_seq);
        assert!(run.snapshot.archive_directory_known_empty);
        assert_eq!(run.snapshot.context.len(), 1);
        assert_eq!(run.snapshot.context[0]["content"], self.body);
        assert_eq!(run.snapshot.context_coordinates.len(), 1);
        assert_eq!(run.snapshot.context_coordinates[0].seq, version.journal_seq);
        assert_eq!(run.snapshot.context_coordinates[0].idx, 0);
        let persisted = fixture.peer.read_run_snapshot(&self.session, AGENT, &self.run_id, &grant.token).await.unwrap();
        assert_eq!(persisted.version, version);
        assert_eq!(persisted.config, run.snapshot.config);
        assert_eq!(persisted.context, run.snapshot.context);
        assert_eq!(persisted.context_coordinates, run.snapshot.context_coordinates);

        let rows: Vec<(i64, String, String, Option<String>, String)> = query_as(
            "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci,
                    source_key COLLATE utf8mb4_0900_ai_ci, content
             FROM journal WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT).bind(self.previous.journal_seq as i64)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        let [opened, input] = rows.as_slice() else { panic!("{} must have exactly two new facts", self.run_id) };
        assert_eq!((&*opened.1, &*input.1), ("run.started", "input.received"));
        assert_eq!((&opened.2, &input.2), (&self.run_id, &self.run_id));
        assert!(opened.3.is_none());
        assert_eq!(input.3.as_deref(), Some(self.source_key.as_str()));
        assert_eq!((opened.0, input.0), (version.journal_seq as i64 - 1, version.journal_seq as i64));
        let started: Value = serde_json::from_str(&opened.4).unwrap();
        let received: Value = serde_json::from_str(&input.4).unwrap();
        assert_eq!(started["trigger_input_seq"], input.0);
        assert_eq!(started["trigger"]["request_id"], self.request_id);
        assert_eq!(received["request_id"], self.request_id);
        assert_eq!(received["messages"][0]["content"], self.body);

        let (identity, source, remaining): (bool, bool, i64) = query_as(
            "SELECT EXISTS (SELECT 1 FROM run_identity WHERE product_id = ? AND session_id = ? AND run_id = ?),
                    EXISTS (SELECT 1 FROM run_source_identity WHERE product_id = ? AND session_id = ?
                            AND agent_id = ? AND source_key = ? AND kind = 'input.received' AND run_id = ? AND seq = ?),
                    (SELECT COUNT(*) FROM inbox WHERE product_id = ? AND session_id = ? AND agent_id = ?)",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(&self.run_id)
            .bind(PRODUCT.product_id).bind(&self.session).bind(AGENT).bind(&self.source_key).bind(&self.run_id).bind(input.0)
            .bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((identity, source, remaining), (true, true, 0));
        grant.token
    }

    async fn assert_pending(&self, fixture: &mut Fixture) {
        let (seq, rev, idle, pending, new_facts, identity): (i64, i64, bool, bool, i64, bool) = query_as(
            "SELECT a.folded_through, a.rev, a.status = 'idle' AND a.run_id IS NULL,
                    EXISTS (SELECT 1 FROM inbox i WHERE i.product_id = a.product_id AND i.session_id = a.session_id
                            AND i.agent_id = a.agent_id AND i.arrival = ? AND i.source_key = ?),
                    (SELECT COUNT(*) FROM journal j WHERE j.product_id = a.product_id AND j.session_id = a.session_id
                     AND j.agent_id = a.agent_id AND j.seq > ?),
                    EXISTS (SELECT 1 FROM run_identity r WHERE r.session_id = a.session_id AND r.run_id = ?)
             FROM view_agent a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ?",
        ).bind(self.arrival).bind(&self.source_key).bind(self.previous.journal_seq as i64).bind(&self.run_id)
            .bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((seq, rev), (self.previous.journal_seq as i64, self.previous.revision as i64));
        assert_eq!((idle, pending, new_facts, identity), (true, true, 0, false), "state for {}", self.run_id);
    }
}

// @proves C-01 C-03 L-04 R-06
#[tokio::test]
async fn concurrent_cold_claims_do_not_scan_unrelated_idle_agents() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let first = ColdClaim::prepare(&mut fixture, 1).await;
        let second = ColdClaim::prepare(&mut fixture, 2).await;
        fixture.wait_for_returns().await;
        // The small idle subset makes a status-index scan look cheap. A
        // writer already holds its own primary keys, not these peers' locks.
        query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                   run_id, folded_through, journal_head, rev, agent_rev, inbox_rev)
               WITH RECURSIVE peers(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM peers WHERE n<256)
               SELECT ?, CONCAT('other-', n), ?, 'created', IF(n<=4,'idle','running'),
                      IF(n<=4,NULL,?), 1, 1, 1, 1, 1 FROM peers")
            .bind(PRODUCT.product_id).bind(AGENT).bind(RUN).execute(&mut fixture.inspect).await.unwrap();
        query("ANALYZE TABLE view_agent").execute(&mut fixture.inspect).await.unwrap();
        let reads = "SELECT CAST(SUM(COUNT_FETCH) AS SIGNED),
                            CAST(SUM(IF(INDEX_NAME='view_agent_wake_running', COUNT_FETCH, 0)) AS SIGNED)
                     FROM performance_schema.table_io_waits_summary_by_index_usage
                     WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_agent'";
        let before: (i64, i64) = query_as(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        let marks = statement_counts(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(
            first.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
            second.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
        );
        fixture.wait_for_returns().await;
        let cost = counts_since(&marks, &statement_counts(&mut fixture.inspect).await);
        let after: (i64, i64) = query_as(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        first.assert_started(&mut fixture, a.unwrap()).await;
        second.assert_started(&mut fixture, b.unwrap()).await;
        assert_eq!((cost.begin, cost.commit, cost.rollback), (1, 1, 0));
        let fetched = (after.0 - before.0, after.1 - before.1);
        eprintln!("two cold starts: {} agent fetches, {} through the status index", fetched.0, fetched.1);
        assert_eq!(fetched.1, 0, "cold claims must not traverse the idle status range");
        assert!((2..=20).contains(&fetched.0), "cold claims must only fetch their session keys");
    }).await;
}

// @proves C-01 C-02 C-03 L-04 R-06
#[tokio::test]
async fn concurrent_cold_claims_share_one_transaction_and_keep_their_own_receipts() {
    with_mysql_workers(NonZeroU32::new(4).unwrap(), async |mut fixture| {
        let a = ColdClaim::prepare(&mut fixture, 1).await;
        let b = ColdClaim::prepare(&mut fixture, 2).await;
        let c = ColdClaim::prepare(&mut fixture, 3).await;
        let d = ColdClaim::prepare(&mut fixture, 4).await;
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let guard = RunWriteGuard::unrestricted;
        let (ra, rb, rc, rd) = tokio::join!(
            a.claim(&fixture.worker, PRODUCT.product_id, guard()),
            b.claim(&fixture.worker, PRODUCT.product_id, guard()),
            c.claim(&fixture.worker, PRODUCT.product_id, guard()),
            d.claim(&fixture.worker, PRODUCT.product_id, guard()),
        );
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &watermarks).await);
        eprintln!("four cold claims: {summary:?}");
        let mut owners = std::collections::HashSet::new();
        for (claim, result) in [(&a, ra), (&b, rb), (&c, rc), (&d, rd)] {
            let token = claim.assert_started(&mut fixture, result.unwrap()).await;
            assert!(owners.insert(token.observation_owner()), "each start needs its own token");
        }
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0), "cold claim transactions: {summary:?}");
        assert!((1..=14).contains(&summary.execute), "cold claim statements: {summary:?}");
    }).await;
}

// @proves C-01 L-04
#[tokio::test]
async fn a_late_start_guard_refusal_is_not_retried_after_group_rollback() {
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    with_mysql(async |mut fixture| {
        let healthy = ColdClaim::prepare(&mut fixture, 1).await;
        let rejected = ColdClaim::prepare(&mut fixture, 2).await;
        let count = Arc::new(AtomicUsize::new(0));
        let checks = count.clone();
        let guard = RunWriteGuard::new(move || {
            if checks.fetch_add(1, Ordering::SeqCst) == 1 { return Err(StoreError::LeaseDenied); }
            Ok(())
        });
        let (good, lost) = tokio::join!(biased;
            healthy.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
            rejected.claim(&fixture.worker, PRODUCT.product_id, guard),
        );
        assert_eq!(count.load(Ordering::SeqCst), 2, "a refused guard must not run again");
        assert!(matches!(lost, Err(StoreError::LeaseDenied)));
        rejected.assert_pending(&mut fixture).await;
        rejected.assert_lease(&mut fixture, None).await;
        healthy.assert_started(&mut fixture, good.unwrap()).await;
    }).await;
}

// @proves C-01 L-04
#[tokio::test]
async fn concurrent_cold_claims_finish_when_cancelled_after_the_business_write_starts() {
    use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
    with_mysql(async |mut fixture| {
        let a = ColdClaim::prepare(&mut fixture, 1).await;
        let b = ColdClaim::prepare(&mut fixture, 2).await;
        let stopped = Arc::new(AtomicBool::new(false));
        let cancel = stopped.clone();
        let guard = RunWriteGuard::new(move || {
            if stopped.load(Ordering::Acquire) { Err(StoreError::WriteCancelled) } else { Ok(()) }
        });
        let held: i64 = query_scalar("SELECT CAST(GET_LOCK(DATABASE(), 0) AS SIGNED)")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(held, 1);
        fixture.inspect.execute(raw_sql("CREATE TRIGGER pause_started BEFORE INSERT ON run_identity FOR EACH ROW
               SET @pause_started = GET_LOCK(DATABASE(), 10)")).await.unwrap();
        let worker = &fixture.worker;
        let inspect = &mut fixture.inspect;
        let (first, second, ()) = tokio::join!(
            a.claim(worker, PRODUCT.product_id, guard),
            b.claim(worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
            async {
                wait_until(inspect, "SELECT EXISTS (SELECT 1 FROM performance_schema.metadata_locks
                    WHERE OBJECT_TYPE = 'USER LEVEL LOCK' AND OBJECT_NAME = DATABASE() AND LOCK_STATUS = 'PENDING')",
                    "start write must reach the trigger").await;
                cancel.store(true, Ordering::Release);
                let released: i64 = query_scalar("SELECT CAST(RELEASE_LOCK(DATABASE()) AS SIGNED)")
                    .fetch_one(&mut *inspect).await.unwrap();
                assert_eq!(released, 1);
            },
        );
        a.assert_started(&mut fixture, first.unwrap()).await;
        b.assert_started(&mut fixture, second.unwrap()).await;
    }).await;
}

// @proves C-01 L-04 R-06
#[tokio::test]
async fn concurrent_cold_claims_recover_each_member_after_a_projection_failure() {
    with_mysql(async |mut fixture| {
        let a = ColdClaim::prepare(&mut fixture, 1).await;
        let b = ColdClaim::prepare(&mut fixture, 2).await;
        // Fail on the second context insert, after both inputs were removed.
        // The session variable survives rollback, so individual retries can finish.
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER reject_second_context BEFORE INSERT ON view_context FOR EACH ROW
             BEGIN
                SET @contexts_seen = COALESCE(@contexts_seen, 0) + 1;
                IF @contexts_seen = 2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test projection failure'; END IF;
             END",
        )).await.unwrap();
        let before = statement_counts(&mut fixture.inspect).await;
        let (first, second) = tokio::join!(
            a.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
            b.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
        );
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!((summary.rollback, summary.commit), (1, 2));
        a.assert_started(&mut fixture, first.unwrap()).await;
        b.assert_started(&mut fixture, second.unwrap()).await;
    }).await;
}

// @proves L-04 C-01
#[tokio::test]
async fn concurrent_cold_claims_leave_a_locked_member_behind() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let a = ColdClaim::prepare(&mut fixture, 1).await;
        let b = ColdClaim::prepare(&mut fixture, 2).await;
        lock_session_fence(&mut fixture.inspect, &a.session).await;
        let worker = &fixture.worker;
        let inspect = &mut fixture.inspect;
        let (blocked, healthy) = tokio::join!(
            a.claim(worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
            async {
                let ready = tokio::time::timeout(BUDGET / 5, b.claim(
                    worker, PRODUCT.product_id, RunWriteGuard::unrestricted(),
                )).await;
                inspect.execute(raw_sql("ROLLBACK")).await.unwrap();
                ready.expect("healthy member must start before the held session is released")
            },
        );
        a.assert_started(&mut fixture, blocked.unwrap()).await;
        b.assert_started(&mut fixture, healthy.unwrap()).await;
    }).await;
}

// @proves C-01 R-06
#[tokio::test]
async fn concurrent_cold_claims_do_not_partially_take_a_multi_message_session() {
    with_mysql(async |mut fixture| {
        let a = ColdClaim::prepare(&mut fixture, 1).await;
        let b = ColdClaim::prepare(&mut fixture, 2).await;
        let extra = "x".repeat(100 * 1024);
        fixture.peer.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &a.session, agent_id: "", request_id: "extra",
            body: &extra, title: None, config: &declaration(), metadata: None,
        }).await.unwrap();
        // Count lease writes including rolled-back attempts on this worker's sole connection.
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER count_claimed BEFORE INSERT ON lease FOR EACH ROW
             BEGIN
                SET @claimed_count = COALESCE(@claimed_count, 0) + 1;
                IF @claimed_count > 2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'redundant lease'; END IF;
             END",
        )).await.unwrap();
        let (first, second) = tokio::join!(
            a.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
            b.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted()),
        );
        let ClaimedRun::Opened { run, .. } = first.unwrap() else { panic!("first session must open") };
        assert_eq!(run.snapshot.context.len(), 2);
        assert_eq!(run.snapshot.context[0]["content"], a.body);
        assert_eq!(run.snapshot.context[1]["content"], extra);
        b.assert_started(&mut fixture, second.unwrap()).await;
    }).await;
}

// @proves L-04 R-06
#[tokio::test]
async fn concurrent_cold_claims_do_not_probe_known_resumes() {
    use anywhere_engine_store::store::{WakeLookup, WakeStore};
    with_mysql(async |mut fixture| {
        let a = ColdClaim::prepare(&mut fixture, 1).await;
        let b = ColdClaim::prepare(&mut fixture, 2).await;
        let guard = RunWriteGuard::unrestricted;
        for claim in [&a, &b] {
            let result = claim.claim(&fixture.worker, PRODUCT.product_id, guard()).await.unwrap();
            let token = claim.assert_started(&mut fixture, result).await;
            assert!(fixture.worker.release_lease(&claim.session, AGENT, &token).await.unwrap());
        }
        let keys = [&a, &b].map(|claim| WakeLookup {
            product_id: PRODUCT.product_id, session_id: &claim.session, agent_id: AGENT,
        });
        let ready = fixture.worker.wake_targets(&keys).await.unwrap();
        assert_eq!(ready.len(), 2);
        let before = statement_counts(&mut fixture.inspect).await;
        let (first, second) = tokio::join!(
            a.claim(&fixture.worker, PRODUCT.product_id, guard()),
            b.claim(&fixture.worker, PRODUCT.product_id, guard()),
        );
        for (claim, result) in [(&a, first), (&b, second)] {
            let ClaimedRun::Opened { run, .. } = result.unwrap() else { panic!("expected a resume") };
            assert_eq!(run.kind, OpenedRunKind::Resumed);
            assert_eq!(run.run_id, claim.run_id);
        }
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!((summary.begin, summary.commit, summary.rollback), (2, 2, 0));
    }).await;
}

// @proves C-01 C-03 L-04
#[tokio::test]
async fn concurrent_cold_claims_keep_busy_cancelled_and_wrong_product_requests_isolated() {
    with_mysql_workers(NonZeroU32::new(5).unwrap(), async |mut fixture| {
        let first = ColdClaim::prepare(&mut fixture, 1).await;
        let busy = ColdClaim::prepare(&mut fixture, 2).await;
        let cancelled = ColdClaim::prepare(&mut fixture, 3).await;
        let wrong_product = ColdClaim::prepare(&mut fixture, 4).await;
        let last = ColdClaim::prepare(&mut fixture, 5).await;
        let existing = fixture.peer.acquire_lease(&busy.session, AGENT, "existing-holder").await.unwrap().unwrap();
        let guard = RunWriteGuard::unrestricted;
        let (a, b, c, d, e) = tokio::join!(
            first.claim(&fixture.worker, PRODUCT.product_id, guard()),
            busy.claim(&fixture.worker, PRODUCT.product_id, guard()),
            cancelled.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::new(|| Err(StoreError::WriteCancelled))),
            wrong_product.claim(&fixture.worker, "other-product", guard()),
            last.claim(&fixture.worker, PRODUCT.product_id, guard()),
        );
        assert!(matches!(b.unwrap(), ClaimedRun::Busy));
        assert!(matches!(c, Err(StoreError::WriteCancelled)));
        assert!(matches!(d.unwrap(), ClaimedRun::ProductMismatch));
        let a = first.assert_started(&mut fixture, a.unwrap()).await;
        let e = last.assert_started(&mut fixture, e.unwrap()).await;
        assert_ne!(a, e);
        for claim in [&busy, &cancelled, &wrong_product] {
            claim.assert_pending(&mut fixture).await;
        }
        busy.assert_lease(&mut fixture, Some((&existing.token, "existing-holder"))).await;
        cancelled.assert_lease(&mut fixture, None).await;
        wrong_product.assert_lease(&mut fixture, None).await;
    }).await;
}

// @proves CP-20 R-06
#[tokio::test]
async fn archive_probe_isolates_agents_across_handoff_and_subsequent_runs() {
    use anywhere_engine_store::store::CompactionStore;
    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        let archive = "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx,
            entry_key, last_seq, rev, run_id, kind, payload)
            VALUES (?, ?, 'child', 4, 0, 'card:4', 4, 1, 'child-run', 'context.compaction', ?)";
        let payload = |name: &str| json!({
            "outcome": "completed", "archive_name": name, "occurred_at": 1.0,
            "archive_uri": "file://fixture/archive.md",
        }).to_string();
        query(archive).bind("other-product").bind(&session).bind(payload("Other"))
            .execute(&mut fixture.inspect).await.unwrap();
        fixture.send("before-child").await;
        let token = fixture.lease().await;
        let opened = fixture.worker.open_run(&session, AGENT, RUN, &token).await.unwrap().unwrap();
        assert!(opened.snapshot.archive_directory_known_empty);
        assert_eq!(opened.snapshot.version.journal_seq, 3);
        // Seed a committed child archive after this Run's start. It belongs
        // to the child even across a handoff and the next parent Run.
        query(archive).bind(PRODUCT.product_id).bind(&session).bind(payload("Sibling"))
            .execute(&mut fixture.inspect).await.unwrap();
        query("UPDATE view_agent SET journal_head = 4 WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(PRODUCT.product_id).bind(&session).bind(AGENT).execute(&mut fixture.inspect).await.unwrap();
        assert!(fixture.worker.release_lease(&session, AGENT, &token).await.unwrap());
        let ClaimedRun::Opened { grant, run } = fixture.peer.claim_and_open_run_guarded(
            PRODUCT.product_id, &session, AGENT, "unused", "peer", RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("expected a resumed parent") };
        assert_eq!(run.kind, OpenedRunKind::Resumed);
        assert_eq!(run.run_id, RUN);
        assert!(run.snapshot.archive_directory_known_empty);
        let prior = fixture.peer.read_compaction_archives(PRODUCT.product_id, &session, AGENT, RUN, 50).await.unwrap();
        assert!(prior.entries.is_empty());
        let rows = [
            row(RunRowKind::StepStarted, "start", json!({})),
            delivery_model("done", json!([])),
            row(RunRowKind::StepEnded, "end-step", json!({"outcome":"completed"})),
            row(RunRowKind::RunEnded, "end", json!({"outcome":"completed",
                "stop_reason":{"kind":"model_completed","text":"done"}})),
        ];
        let committed = fixture.peer.commit_run(fixture.commit(&grant.token, run.snapshot.version, &rows)).await.unwrap();
        assert!(matches!(committed, RunCommitOutcome::Committed { .. }));
        fixture.send("after-child").await;
        let token = fixture.lease().await;
        let next = fixture.worker.open_run(&session, AGENT, "next", &token).await.unwrap().unwrap();
        assert!(next.snapshot.archive_directory_known_empty);
        let current = fixture.worker.read_compaction_archives(PRODUCT.product_id, &session, AGENT, "next", 50).await.unwrap();
        assert!(current.entries.is_empty());
        assert_eq!(current.latest_seq, 0);
    }).await;
}

struct ReturnDelivery {
    claim: DeliveryClaim,
    session: String,
    child: String,
    title: String,
    body: String,
    previous_rev: i64,
    predecessor: Option<String>,
}

fn delivery_commit_version(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else { panic!("expected fresh commit") };
    version
}

fn delivery_model(content: &str, calls: Value) -> RunCommitRow {
    row(RunRowKind::ModelCall, "model-delivery", json!({
        "outcome": "completed", "attempts": 1, "retries": [],
        "message": {"role": "assistant", "content": content, "tool_calls": calls},
    }))
}

struct DispatchedChild {
    claim: DeliveryClaim,
    session: String,
    child: String,
    title: String,
    task: String,
    parent_call_id: &'static str,
    parent_lease: LeaseToken,
}

impl DispatchedChild {
    async fn open_parent(fixture: &Fixture, index: usize) -> (String, LeaseToken, RunVersion) {
        let SessionAdmission::Created(session) = fixture.peer.create_session_current(
            NewSession {
                product: PRODUCT, request_id: &format!("create-dispatch-{index}"),
                main_agent_id: AGENT, metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fresh session for dispatch {index}") };
        let mut config = declaration();
        config.insert("subagents".into(), json!([{"name": "reader", "description": "fixture child"}]));
        let (agent, sent) = fixture.peer.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: "start-parent",
            body: "Dispatch a child", title: None, config: &config, metadata: None,
        }).await.unwrap();
        assert_eq!(agent, AGENT);
        assert!(matches!(sent.admission, MessageAdmission::Delivered(_)));
        let parent_lease = fixture.peer.acquire_lease(&session, AGENT, "parent").await.unwrap().unwrap().token;
        let parent = fixture.peer.open_run(&session, AGENT, RUN, &parent_lease).await.unwrap().unwrap();
        (session, parent_lease, parent.snapshot.version)
    }

    async fn prepare(fixture: &Fixture, index: usize, background: Vec<Value>) -> Self {
        let (session, parent_lease, expected) = Self::open_parent(fixture, index).await;
        let call = "child-call";
        let rows = [
            row(RunRowKind::StepStarted, "start-dispatch", json!({})),
            delivery_model("", json!([{"id": call, "name": "DispatchSubagent", "arguments": {}}])),
            row(RunRowKind::ToolDispatched, "dispatch-child", json!({
                "call_id": call, "arguments": {}, "allow_basis": {},
            })),
        ];
        let title = format!("child task {index}");
        let task = format!("child input {index}");
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: Some(title.clone()), task: task.clone(),
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background, workspaces: None,
        });
        let dispatched = delivery_commit_version(fixture.peer.commit_run_with_delivery(
            RunCommit {
                product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
                lease: &parent_lease, expected, rows: &rows,
            },
            ToolDelivery { dispatch_source_key: &rows[2].source_key, action: &action },
            RunWriteGuard::unrestricted(),
        ).await.unwrap());
        let create_id = delivery_id_for(&session, AGENT, dispatched.journal_seq, DeliveryKind::CreateSubagent);
        let claim = fixture.peer.claim_delivery(&create_id).await.unwrap().unwrap();
        let child = child_agent_id_for(&session, call).unwrap();
        Self { claim, session, child, title, task, parent_call_id: call, parent_lease }
    }

    async fn parent_position(&self, fixture: &mut Fixture) -> (i64, i64, i64, i64) {
        query_as(
            "SELECT journal_head, rev, agent_rev, inbox_rev FROM view_agent
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap()
    }

    async fn assert_created(
        &self,
        fixture: &mut Fixture,
        effect: DeliveryEffect,
        previous_parent: (i64, i64, i64, i64),
        background: &[Value],
    ) -> InboxReceipt {
        let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(inbox), stopped_run: None, .. } = effect
        else { panic!("expected a created child: {effect:?}") };
        assert_eq!((session_id.as_str(), agent_id.as_str(), inbox.product_id.as_str()),
            (self.session.as_str(), self.child.as_str(), PRODUCT.product_id));
        assert_eq!(inbox.wake, Some(WakeTarget {
            product_id: PRODUCT.product_id.into(), session_id: self.session.clone(), agent_id: self.child.clone(),
        }));
        assert_eq!(inbox.projection, Some(ReceiptVersions { previous: 1, committed: 2 }));
        let MessageAdmission::Delivered(receipt) = inbox.admission else { panic!("expected a new task receipt") };
        assert!(receipt.arrival > 0 && receipt.received_at.is_finite() && receipt.received_at > 0.0);

        let created: Vec<(i64, String, String)> = query_as(
            "SELECT seq, source_key COLLATE utf8mb4_0900_ai_ci, content FROM journal
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND type = 'session.created'",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(&self.child)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        let [(seq, key, content)] = created.as_slice() else { panic!("expected exactly one child creation fact") };
        let (previous_head, previous_rev, agent_rev, inbox_rev) = previous_parent;
        assert_eq!(*seq, previous_head + 1);
        assert_eq!(key, &self.claim.delivery_id);
        let content: Value = serde_json::from_str(content).unwrap();
        assert_eq!(content["parent_agent_id"], AGENT);
        assert_eq!(content["parent_call_id"], self.parent_call_id);
        assert_eq!(content["task_title"], self.title);

        let inputs: Vec<(i64, f64, String, String, String, String)> = query_as(
            "SELECT i.arrival, r.received_at, i.source_key COLLATE utf8mb4_0900_ai_ci,
                    i.request_id COLLATE utf8mb4_0900_ai_ci, i.title, i.body
             FROM inbox i JOIN inbox_receipt r USING (arrival)
             WHERE i.product_id = ? AND i.session_id = ? AND i.agent_id = ?
               AND i.kind = 'user_message' AND i.wake = 1",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(&self.child)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(inputs, [(
            receipt.arrival, receipt.received_at, format!("{}-inbox", self.claim.delivery_id),
            self.claim.delivery_id.clone(), self.title.clone(), self.task.clone(),
        )]);

        let child: (bool, i64, i64, i64, i64, i64) = query_as(
            "SELECT creation_state = 'created' AND parent_agent_id = ?,
                    folded_through, rev, agent_rev, inbox_rev, subagent_change_rev
             FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(AGENT).bind(PRODUCT.product_id).bind(&self.session).bind(&self.child)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(child, (true, *seq, 2, 2, 2, previous_rev + 1));
        assert_eq!(self.parent_position(fixture).await, (*seq, previous_rev + 1, agent_rev, inbox_rev));

        let context: Vec<(i64, i64, String)> = query_as(
            "SELECT seq, idx, message FROM view_context
             WHERE product_id = ? AND session_id = ? AND agent_id = ? ORDER BY seq, idx",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(&self.child)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(context.len(), background.len());
        if background.is_empty() {
            assert!(content.get("messages").is_none());
        } else {
            let messages = content["messages"].as_array().unwrap();
            assert_eq!(messages.len(), background.len());
            for (index, ((context_seq, idx, raw), original)) in context.iter().zip(background).enumerate() {
                assert_eq!((*context_seq, *idx), (*seq, index as i64));
                assert_eq!(messages[index]["role"], original["role"]);
                assert_eq!(messages[index]["content"], original["content"]);
                assert_eq!(serde_json::from_str::<Value>(raw).unwrap(), messages[index]);
            }
        }
        assert_eq!(fixture.peer.apply_delivery(&self.claim, "delivery-node").await.unwrap(), DeliveryEffect::NotClaimed);
        receipt
    }
}

// @proves C-02 SA-03 R-06 O-03
#[tokio::test]
async fn direct_dispatch_projects_one_complete_tool_card_in_one_transaction() {
    with_mysql(async |mut fixture| {
        let (session, lease, expected) = DispatchedChild::open_parent(&fixture, 1).await;
        let rows = [
            row(RunRowKind::StepStarted, "start-dispatch", json!({})),
            delivery_model("", json!([{"id": "child-call", "name": "DispatchSubagent", "arguments": {}}])),
            row(RunRowKind::ToolDispatched, "dispatch-child", json!({
                "call_id": "child-call", "arguments": {}, "allow_basis": {},
            })),
            row(RunRowKind::ToolEnded, "child-sent", json!({
                "call_id": "child-call", "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": "child-call", "content": "sent"},
            })),
            row(RunRowKind::StepEnded, "close-dispatch", json!({"outcome": "completed"})),
        ];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: None, task: "child task".into(),
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
            lease: &lease, expected, rows: &rows,
        };
        let delivery = ToolDelivery { dispatch_source_key: &rows[2].source_key, action: &action };
        let submit = || fixture.peer.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted());
        // Fail after the dispatch fact and child reservation. The same source
        // keys must still succeed on retry with no stale card or child.
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER reject_dispatch_context BEFORE INSERT ON view_context FOR EACH ROW
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test dispatch projection failure'",
        )).await.unwrap();
        assert!(submit().await.is_err());
        fixture.inspect.execute(raw_sql("DROP TRIGGER reject_dispatch_context")).await.unwrap();
        let before = statement_counts(&mut fixture.inspect).await;
        let version = delivery_commit_version(submit().await.unwrap());
        let cost = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        eprintln!("direct dispatch: {cost:?}");
        assert_eq!((cost.begin, cost.commit, cost.rollback), (1, 1, 0));
        assert!(matches!(submit().await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
        let end = version.journal_seq as i64;
        let cards: Vec<(i64, i64)> = query_as(
            "SELECT seq, last_seq FROM view_timeline WHERE session_id = ? AND entry_key = 'tool:child-call'",
        ).bind(&session).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(cards, vec![(end - 3, end - 1)]);
        let messages: Vec<i64> = query_scalar(
            "SELECT seq FROM view_context WHERE session_id = ? AND seq > ? ORDER BY seq",
        ).bind(&session).bind(end - 5).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(messages, [end - 3, end - 1]);
        use anywhere_engine_store::store::observe::{ObserveTarget, docs::{CommittedDocsStore, DocsDelivery}};
        let from = expected.revision as i64;
        let to = version.revision as i64;
        let docs = fixture.peer.committed_docs(PRODUCT.product_id,
            ObserveTarget { session_id: &session, agent_id: AGENT }, from, to).await.unwrap();
        let DocsDelivery::Send(frame) = docs.delivery_after(docs.scope(), from, to).unwrap() else {
            panic!("the committed dispatch must advance the timeline");
        };
        let frame = frame.to_json();
        let tools: Vec<_> = frame["timeline"].as_array().unwrap().iter()
            .filter(|item| item["entry_key"] == "tool:child-call").collect();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["kind"], "tool.ended");
        assert_eq!(tools[0]["payload"]["outcome"], "completed");
        assert_eq!(tools[0]["last_seq"], end - 1);
        assert_eq!(tools[0]["replaces"], json!(["live:tool_call:child-call", "live:tool_output:child-call"]));
        let id = delivery_id_for(&session, AGENT, version.journal_seq - 2, DeliveryKind::CreateSubagent);
        assert!(fixture.peer.claim_delivery(&id).await.unwrap().is_some());
        assert!(cost.round_trips() <= 15, "direct dispatch: {cost:?}");
    }).await;
}

// @proves C-02 L-04
#[tokio::test]
async fn leased_tool_checkpoints_seal_the_projection_and_receipt_together() {
    with_mysql(async |mut fixture| {
        let (session, lease, expected) = DispatchedChild::open_parent(&fixture, 1).await;
        let dispatch = [
            row(RunRowKind::StepStarted, "start-tool", json!({})),
            delivery_model("", json!([{"id":"file-call","name":"Write","arguments":{}}])),
            row(RunRowKind::ToolDispatched, "dispatch-tool", json!({
                "call_id":"file-call", "arguments":{}, "allow_basis":{},
            })),
        ];
        let request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
            lease: &lease, expected, rows: &dispatch,
        };
        // Invalidate the credential after the initial check, before the final write.
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER expire_tool BEFORE INSERT ON view_context FOR EACH ROW
             UPDATE lease SET expires_at = 0 WHERE product_id = NEW.product_id
                AND session_id = NEW.session_id AND agent_id = NEW.agent_id",
        )).await.unwrap();
        assert!(matches!(fixture.peer.commit_run(request).await, Err(StoreError::LeaseDenied)));
        fixture.inspect.execute(raw_sql("DROP TRIGGER expire_tool")).await.unwrap();
        let uncommitted: i64 = query_scalar(
            "SELECT COUNT(*) FROM journal WHERE session_id = ? AND type = 'tool.dispatched'",
        ).bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(uncommitted, 0);
        fixture.wait_for_returns().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let opened = delivery_commit_version(fixture.peer.commit_run(request).await.unwrap());
        fixture.wait_for_returns().await;
        let start = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert!(matches!(fixture.peer.commit_run(request).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
        let finish = [
            row(RunRowKind::ToolEnded, "result-tool", json!({
                "call_id":"file-call", "outcome":"completed",
                "message":{"role":"tool","tool_call_id":"file-call","content":"done"},
            })),
            row(RunRowKind::StepEnded, "end-tool", json!({"outcome":"completed"})),
        ];
        let close = RunCommit { expected: opened, rows: &finish, ..request };
        fixture.wait_for_returns().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let completed = delivery_commit_version(fixture.peer.commit_run(close).await.unwrap());
        fixture.wait_for_returns().await;
        let end = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!(completed.journal_seq, opened.journal_seq + 2);
        assert!(matches!(fixture.peer.commit_run(close).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
        for cost in [start, end] {
            assert_eq!((cost.begin, cost.commit, cost.rollback), (1, 1, 0));
        }
        assert!(start.round_trips() <= 8 && end.round_trips() <= 9, "dispatch {start:?}, close {end:?}");
    }).await;
}

struct ChildDispatchBatch {
    session: String,
    lease: LeaseToken,
    previous: RunVersion,
    child: String,
    rows: [RunCommitRow; 5],
    action: ToolDeliveryAction,
}

impl ChildDispatchBatch {
    async fn prepare(fixture: &Fixture, index: usize) -> Self {
        let (session, lease, previous) = DispatchedChild::open_parent(fixture, index).await;
        let child = child_agent_id_for(&session, "child-call").unwrap();
        let task = format!("child task {index}");
        let rows = [
            row(RunRowKind::StepStarted, "start-dispatch", json!({})),
            delivery_model("", json!([{
                "id": "child-call", "name": "DispatchSubagent", "arguments": {"task": task},
            }])),
            row(RunRowKind::ToolDispatched, "dispatch-child", json!({
                "call_id": "child-call", "arguments": {"task": task}, "allow_basis": {},
            })),
            row(RunRowKind::ToolEnded, "child-sent", json!({
                "call_id": "child-call", "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": "child-call", "content": child},
            })),
            row(RunRowKind::StepEnded, "close-dispatch", json!({"outcome": "completed"})),
        ];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: Some(format!("title {index}")), task,
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(),
            workspaces: None,
        });
        Self { session, lease, previous, child, rows, action }
    }

    fn request(&self) -> RunCommit<'_> {
        RunCommit {
            product_id: PRODUCT.product_id, session_id: &self.session, agent_id: AGENT,
            run_id: RUN, lease: &self.lease, expected: self.previous, rows: &self.rows,
        }
    }

    fn delivery<'a>(&'a self, action: &'a ToolDeliveryAction) -> ToolDelivery<'a> {
        ToolDelivery { dispatch_source_key: &self.rows[2].source_key, action }
    }

    async fn submit(&self, worker: &MysqlProvider) -> Result<RunCommitOutcome, StoreError> {
        worker.commit_run_with_delivery(self.request(), self.delivery(&self.action),
            RunWriteGuard::unrestricted()).await
    }

    fn delivery_id(&self) -> String {
        delivery_id_for(&self.session, AGENT, self.previous.journal_seq + 3, DeliveryKind::CreateSubagent)
    }

    async fn assert_committed(&self, fixture: &mut Fixture, outcome: RunCommitOutcome) -> DispatchedChild {
        use anywhere_engine_store::store::observe::{ObserveTarget, docs::{CommittedDocsStore, DocsDelivery}};

        let RunCommitOutcome::Committed { previous, version, delta, lease_remaining_seconds, .. } = outcome
        else { panic!("expected a fresh child dispatch") };
        assert_eq!(previous, self.previous);
        assert_eq!(version, RunVersion { journal_seq: previous.journal_seq + 5, revision: previous.revision + 1 });
        assert_eq!(delta.first_seq.get(), previous.journal_seq + 1);
        assert!(lease_remaining_seconds.is_some_and(|seconds| seconds > 0.0));
        assert!(!delta.session_became_idle);
        let snapshot = fixture.peer.read_run_snapshot(&self.session, AGENT, RUN, &self.lease).await.unwrap();
        assert_eq!(snapshot.version, version);
        assert!(snapshot.open_step.is_none());
        assert_eq!(snapshot.last_step_ended.unwrap().number.get(), 1);

        let ToolDeliveryAction::CreateSubagent(declaration) = &self.action else { unreachable!() };
        let end = i64::try_from(version.journal_seq).unwrap();
        let facts: Vec<(i64, String, String, Option<i64>)> = query_as(
            "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, content,
                    CAST(OCTET_LENGTH(delivery_digest) AS SIGNED)
             FROM journal WHERE product_id = ? AND session_id = ? AND agent_id = ? AND run_id = ?
               AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT).bind(RUN)
            .bind(end - 5).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(facts.iter().map(|fact| (fact.0, fact.1.as_str())).collect::<Vec<_>>(), [
            (end - 4, "step.started"), (end - 3, "model.call"), (end - 2, "tool.dispatched"),
            (end - 1, "tool.ended"), (end, "step.ended"),
        ]);
        assert_eq!(serde_json::from_str::<Value>(&facts[2].2).unwrap()["child_agent_id"], self.child);
        assert!(facts[2].3.is_some_and(|bytes| bytes > 0));
        let reserved: (bool, i64, i64) = query_as(
            "SELECT creation_state = 'dispatched' AND parent_agent_id = ? AND parent_call_id = 'child-call'
                      AND definition_name = 'reader' AND task_title = ?, subagent_change_rev, folded_through
             FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(AGENT).bind(declaration.title.as_deref()).bind(PRODUCT.product_id).bind(&self.session)
            .bind(&self.child).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(reserved, (true, version.revision as i64, 0));

        let from = previous.revision as i64;
        let to = version.revision as i64;
        let docs = fixture.peer.committed_docs(PRODUCT.product_id,
            ObserveTarget { session_id: &self.session, agent_id: AGENT }, from, to).await.unwrap();
        let DocsDelivery::Send(frame) = docs.delivery_after(docs.scope(), from, to).unwrap() else {
            panic!("the committed dispatch must advance the timeline and child directory");
        };
        let frame = frame.to_json();
        let tools: Vec<_> = frame["timeline"].as_array().unwrap().iter()
            .filter(|item| item["entry_key"] == "tool:child-call").collect();
        let [tool] = tools.as_slice() else { panic!("expected one merged tool card") };
        assert_eq!(tool["seq"], end - 3);
        assert_eq!(tool["last_seq"], end - 1);
        assert_eq!(tool["kind"], "tool.ended");
        assert_eq!(tool["payload"]["outcome"], "completed");
        let [child] = frame["subagents"]["items"].as_array().unwrap().as_slice() else {
            panic!("expected exactly one dispatched child in the directory");
        };
        assert_eq!(child["agent_id"], self.child);
        assert_eq!(child["status"], "dispatched");

        let receipt = fixture.peer.confirm_run_with_delivery(self.request(), self.delivery(&self.action))
            .await.unwrap().unwrap();
        assert_eq!(receipt.version, version);
        assert_eq!(receipt.first_seq, delta.first_seq);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
        assert!(matches!(self.submit(&fixture.worker).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt: replay }) if replay == receipt));
        let mut changed = declaration.clone();
        changed.task.push_str(" (changed)");
        let changed = ToolDeliveryAction::CreateSubagent(changed);
        assert!(matches!(fixture.peer.confirm_run_with_delivery(self.request(), self.delivery(&changed)).await,
            Err(StoreError::RequestConflict)));
        assert!(matches!(fixture.worker.commit_run_with_delivery(
            self.request(), self.delivery(&changed), RunWriteGuard::unrestricted(),
        ).await, Err(StoreError::RequestConflict)));

        let id = self.delivery_id();
        let outbox: i64 = query_scalar(
            "SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox
             WHERE product_id = ? AND session_id = ? AND source_agent = ? AND kind = 'create_subagent'",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(outbox, 1);
        let claim = fixture.peer.claim_delivery(&id).await.unwrap().expect("the dispatch queued a delivery");
        DispatchedChild {
            claim, session: self.session.clone(), child: self.child.clone(),
            title: declaration.title.clone().unwrap(), task: declaration.task.clone(),
            parent_call_id: "child-call", parent_lease: self.lease.clone(),
        }
    }

    async fn assert_uncommitted(&self, fixture: &mut Fixture) {
        assert!(fixture.peer.confirm_run_with_delivery(self.request(), self.delivery(&self.action))
            .await.unwrap().is_none());
        assert!(fixture.peer.claim_delivery(&self.delivery_id()).await.unwrap().is_none());
        let snapshot = fixture.peer.read_run_snapshot(&self.session, AGENT, RUN, &self.lease).await.unwrap();
        assert_eq!(snapshot.version, self.previous);
        assert!(snapshot.open_step.is_none());
        let (child, facts, cards, outbox): (bool, bool, bool, bool) = query_as(
            "SELECT EXISTS (SELECT 1 FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?),
                    EXISTS (SELECT 1 FROM journal WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq > ?),
                    EXISTS (SELECT 1 FROM view_timeline WHERE product_id = ? AND session_id = ?
                             AND agent_id = ? AND entry_key = 'tool:child-call'),
                    EXISTS (SELECT 1 FROM delivery_outbox WHERE product_id = ? AND session_id = ? AND source_agent = ?)",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(&self.child)
            .bind(PRODUCT.product_id).bind(&self.session).bind(AGENT).bind(self.previous.journal_seq as i64)
            .bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((child, facts, cards, outbox), (false, false, false, false));
    }
}

// @proves C-02 C-03 L-04 O-03 SA-02 SA-03 SV-10
#[tokio::test]
async fn concurrent_child_dispatches_share_one_commit_and_apply_each_delivery() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let first = ChildDispatchBatch::prepare(&fixture, 1).await;
        let second = ChildDispatchBatch::prepare(&fixture, 2).await;
        assert_ne!(first.session, second.session);
        assert_ne!(first.child, second.child);
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(first.submit(&fixture.worker), second.submit(&fixture.worker));
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let statements = history_since(&mut fixture.inspect, &watermarks).await;
        let history = history_counts(&statements);
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        let outbox_identity_reads = statements.iter().filter(|statement| {
            statement.event == "statement/com/Execute" && statement.sql.as_deref().is_some_and(|sql| {
                let sql = sql.to_ascii_lowercase();
                sql.trim_start().starts_with("select") && sql.contains("delivery_outbox")
                    && sql.contains("delivery_id_digest")
            })
        }).count();
        assert_eq!(outbox_identity_reads, 1,
            "a shared child-create plan needs one set-based outbox identity read, not one per child");
        let first = first.assert_committed(&mut fixture, a.unwrap()).await;
        let second = second.assert_committed(&mut fixture, b.unwrap()).await;
        let before_first = first.parent_position(&mut fixture).await;
        let before_second = second.parent_position(&mut fixture).await;
        let (a, b) = tokio::join!(
            fixture.worker.apply_delivery(&first.claim, "delivery-node"),
            fixture.worker.apply_delivery(&second.claim, "delivery-node"),
        );
        let a = first.assert_created(&mut fixture, a.unwrap(), before_first, &[]).await;
        let b = second.assert_created(&mut fixture, b.unwrap(), before_second, &[]).await;
        assert_ne!(a.arrival, b.arrival);
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0),
            "independent child dispatches must share one transaction: {summary:?}");
        eprintln!("two child dispatches: {summary:?}");
        assert!((1..=14).contains(&summary.execute), "child dispatch budget: {summary:?}");
    }).await;
}

// @proves C-02 C-03 O-03 SA-02 SA-03
#[tokio::test]
async fn child_dispatch_plan_preserves_existing_outbox_and_child_conflicts() {
    // Equal NULL/object principals, changed principal/content, and an identical
    // child reservation must retain their different retry/error boundaries.
    for variant in 0..5 {
        with_mysql_workers(NonZeroU32::new(2).unwrap(), move |mut fixture| async move {
            let healthy = ChildDispatchBatch::prepare(&fixture, 1).await;
            let candidate = ChildDispatchBatch::prepare(&fixture, 2).await;
            let principal = if matches!(variant, 1 | 2) { Some("{}") } else { None };
            query("UPDATE view_agent SET source_principal = ?
                   WHERE product_id = ? AND session_id = ? AND agent_id = ?")
                .bind(principal).bind(PRODUCT.product_id).bind(&candidate.session).bind(AGENT)
                .execute(&mut fixture.inspect).await.unwrap();
            let ToolDeliveryAction::CreateSubagent(data) = &candidate.action else { unreachable!() };
            let content = format!(
                r#"{{"kind":"create_subagent","data":{{"dispatch":{},"parent_call_id":"child-call"}}}}"#,
                serde_json::to_string(data).unwrap(),
            );
            let stored_content = if variant == 3 { format!("{content} ") } else { content.clone() };
            let stored_principal = if variant == 2 { None } else { principal };
            if variant == 4 {
                query("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
                       definition_name, task_title, creation_state, status, folded_through, rev,
                       agent_rev, inbox_rev, subagent_change_rev)
                       VALUES (?, ?, ?, ?, 'child-call', ?, ?, 'dispatched', 'idle', 0, 0, 0, 0, ?)")
                    .bind(&candidate.session).bind(&candidate.child).bind(PRODUCT.product_id).bind(AGENT)
                    .bind(&data.definition_name).bind(data.title.as_deref())
                    .bind((candidate.previous.revision + 1) as i64)
                    .execute(&mut fixture.inspect).await.unwrap();
            } else {
                query("INSERT INTO delivery_outbox (recorded_seq, product_id, delivery_id, session_id,
                       source_agent, target_agent, kind, content, source_principal,
                       recorded_at, next_attempt_at, attempts, claim_token, claim_until)
                       VALUES (1000000, ?, ?, ?, ?, ?, 'create_subagent', ?, ?, 10, 20, 2, 'fixture-claim', 30)")
                    .bind(PRODUCT.product_id).bind(candidate.delivery_id()).bind(&candidate.session)
                    .bind(AGENT).bind(&candidate.child).bind(&stored_content).bind(stored_principal)
                    .execute(&mut fixture.inspect).await.unwrap();
            }
            let before = statement_counts(&mut fixture.inspect).await;
            let (good, result) = tokio::join!(biased;
                healthy.submit(&fixture.worker), candidate.submit(&fixture.worker),
            );
            let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
            healthy.assert_committed(&mut fixture, good.unwrap()).await;
            if variant < 2 {
                assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0),
                    "equal existing delivery remains part of the shared commit: {summary:?}");
                assert!(matches!(result, Ok(RunCommitOutcome::Committed { .. })), "{result:?}");
                assert!(fixture.worker.confirm_run_with_delivery(candidate.request(), candidate.delivery(&candidate.action))
                    .await.unwrap().is_some());
            } else {
                assert!(matches!(result, Err(StoreError::RequestConflict)), "{result:?}");
                assert_eq!((summary.commit, summary.rollback), (1, 2),
                    "the failed group and candidate roll back before the healthy retry: {summary:?}");
                assert!(fixture.worker.confirm_run_with_delivery(candidate.request(), candidate.delivery(&candidate.action))
                    .await.unwrap().is_none());
                let facts: (i64, i64, i64) = query_as(
                    "SELECT (SELECT CAST(COUNT(*) AS SIGNED) FROM journal WHERE product_id=? AND session_id=? AND seq>?),
                            (SELECT CAST(COUNT(*) AS SIGNED) FROM view_timeline WHERE product_id=? AND session_id=? AND last_seq>?),
                            (SELECT CAST(COUNT(*) AS SIGNED) FROM run_source_identity WHERE product_id=? AND session_id=? AND seq>?)",
                ).bind(PRODUCT.product_id).bind(&candidate.session).bind(candidate.previous.journal_seq as i64)
                 .bind(PRODUCT.product_id).bind(&candidate.session).bind(candidate.previous.journal_seq as i64)
                 .bind(PRODUCT.product_id).bind(&candidate.session).bind(candidate.previous.journal_seq as i64)
                 .fetch_one(&mut fixture.inspect).await.unwrap();
                assert_eq!(facts, (0, 0, 0));
            }
            if variant != 4 {
                let persisted: (i64, f64, f64, i64, String, f64, String, Option<String>) = query_as(
                    "SELECT recorded_seq, recorded_at, next_attempt_at, attempts,
                            claim_token COLLATE utf8mb4_0900_ai_ci, claim_until, content, source_principal
                     FROM delivery_outbox WHERE product_id=? AND delivery_id=?",
                ).bind(PRODUCT.product_id).bind(candidate.delivery_id())
                    .fetch_one(&mut fixture.inspect).await.unwrap();
                assert_eq!(persisted, (1000000, 10., 20., 2, "fixture-claim".into(), 30.,
                    stored_content, stored_principal.map(str::to_owned)));
            }
        }).await;
    }
}

// @proves C-02 C-03 O-03 SA-03
#[tokio::test]
async fn concurrent_child_dispatches_rollback_a_failed_outbox_write() {
    with_mysql(async |mut fixture| {
        let healthy = ChildDispatchBatch::prepare(&fixture, 1).await;
        let rejected = ChildDispatchBatch::prepare(&fixture, 2).await;
        assert!(rejected.session.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'));
        // The original path has written its journal, child reservation and projection before publishing.
        fixture.inspect.execute(raw_sql(&format!(
            "CREATE TRIGGER reject_one_child_outbox BEFORE INSERT ON delivery_outbox FOR EACH ROW
             BEGIN
                 IF NEW.session_id = '{}' AND NEW.kind = 'create_subagent' THEN
                     SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test child outbox failure';
                 END IF;
             END", rejected.session,
        ))).await.unwrap();

        let (good, bad) = tokio::join!(biased;
            healthy.submit(&fixture.worker), rejected.submit(&fixture.worker),
        );
        assert!(matches!(bad, Err(StoreError::Backend(_))), "{bad:?}");
        healthy.assert_committed(&mut fixture, good.unwrap()).await;
        rejected.assert_uncommitted(&mut fixture).await;

        fixture.inspect.execute(raw_sql("DROP TRIGGER reject_one_child_outbox")).await.unwrap();
        let outcome = rejected.submit(&fixture.worker).await.unwrap();
        rejected.assert_committed(&mut fixture, outcome).await;
    }).await;
}

// @proves O-03 SA-02 SA-03 SA-08 SV-10
#[tokio::test]
async fn concurrent_create_deliveries_share_one_commit_and_project_each_child() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let background = [
            json!({"role": "user", "content": "inherited question"}),
            json!({"role": "assistant", "content": "inherited answer"}),
        ];
        let first = DispatchedChild::prepare(&fixture, 1, Vec::new()).await;
        let second = DispatchedChild::prepare(&fixture, 2, background.to_vec()).await;
        assert_ne!(first.session, second.session);
        let first_previous = first.parent_position(&mut fixture).await;
        let second_previous = second.parent_position(&mut fixture).await;
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(
            fixture.worker.apply_delivery(&first.claim, "delivery-node"),
            fixture.worker.apply_delivery(&second.claim, "delivery-node"),
        );
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &watermarks).await);
        eprintln!("two claimed child creations applied: {summary:?}");
        let a = first.assert_created(&mut fixture, a.unwrap(), first_previous, &[]).await;
        let b = second.assert_created(&mut fixture, b.unwrap(), second_previous, &background).await;
        assert_ne!(a.arrival, b.arrival);
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0), "create delivery transactions: {summary:?}");
    }).await;
}

const CHILD_START_RUN: &str = "shared-child-run";

struct PendingChildStart {
    child: DispatchedChild,
    parent_before: (i64, i64, i64, i64),
    background: Vec<Value>,
}

impl PendingChildStart {
    async fn prepare(fixture: &mut Fixture, index: usize, background: Vec<Value>) -> Self {
        let child = DispatchedChild::prepare(fixture, index, background.clone()).await;
        let previous = child.parent_position(fixture).await;
        let effect = fixture.peer.apply_delivery(&child.claim, "delivery-node").await.unwrap();
        child.assert_created(fixture, effect, previous, &background).await;
        let parent_before = child.parent_position(fixture).await;
        Self { child, parent_before, background }
    }

    async fn claim(&self, worker: &MysqlProvider) -> Result<ClaimedRun, StoreError> {
        worker.claim_run_with_boundary(
            PRODUCT.product_id, &self.child.session, &self.child.child, CHILD_START_RUN,
            "child-worker", true, RunWriteGuard::unrestricted(),
        ).await
    }

    async fn assert_started(&self, fixture: &mut Fixture, outcome: ClaimedRun) -> LeaseToken {
        let ClaimedRun::Opened { grant, run } = outcome else {
            panic!("child {} did not start: {outcome:?}", self.child.child);
        };
        assert_eq!(run.kind, OpenedRunKind::Started);
        assert_eq!(run.run_id, CHILD_START_RUN);
        assert!(!run.is_main);
        assert!(grant.remaining_seconds.is_finite() && grant.remaining_seconds > 0.0);
        let child = &self.child;
        let (head, parent_rev, agent_rev, inbox_rev) = self.parent_before;
        let start = run.start_transition.unwrap();
        assert_eq!(start.previous, RunVersion { journal_seq: head as u64, revision: 2 });
        let parent = start.parent_revision.unwrap();
        assert_eq!(parent.agent_id, AGENT);
        assert_eq!(parent.revision, parent_rev + 1);
        let snapshot = run.snapshot;
        let input_seq = head + 2;
        assert_eq!(snapshot.version, RunVersion { journal_seq: input_seq as u64, revision: 3 });
        assert_eq!(snapshot.config_seq, input_seq as u64);
        assert_eq!(snapshot.step, 0);
        assert!(snapshot.open_step.is_none());
        assert!(snapshot.archive_directory_known_empty);
        assert_eq!(snapshot.context.len(), self.background.len() + 1);
        assert_eq!(snapshot.context_coordinates.len(), snapshot.context.len());
        for (index, background) in self.background.iter().enumerate() {
            let message = &snapshot.context[index];
            let coordinate = &snapshot.context_coordinates[index];
            assert_eq!(message["role"], background["role"]);
            assert_eq!(message["content"], background["content"]);
            assert_eq!((coordinate.seq, coordinate.idx as usize), (head as u64, index));
        }
        let message = snapshot.context.last().unwrap();
        assert_eq!(message["role"], "user");
        assert_eq!(message["content"], child.task);
        let coordinate = snapshot.context_coordinates.last().unwrap();
        assert_eq!((coordinate.seq, coordinate.idx), (input_seq as u64, 0));
        let mut persisted = fixture.peer.read_run_snapshot(
            &child.session, &child.child, CHILD_START_RUN, &grant.token,
        ).await.unwrap();
        // Both reads sample the clock independently.
        persisted.database_now = snapshot.database_now;
        persisted.elapsed_wall_seconds = snapshot.elapsed_wall_seconds;
        assert_eq!(persisted, snapshot);
        assert_eq!(child.parent_position(fixture).await, (input_seq, parent_rev + 1, agent_rev, inbox_rev));

        let (change_rev, first_round, dispatch_matches, identity, remaining): (i64, bool, bool, bool, i64) =
            query_as(
                "SELECT a.subagent_change_rev, a.first_round_started_at = a.started_at,
                        JSON_UNQUOTE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) = ?
                          AND JSON_EXTRACT(a.dispatch_run, '$.started_at') IS NOT NULL,
                        EXISTS (SELECT 1 FROM run_identity r WHERE r.product_id = a.product_id
                          AND r.session_id = a.session_id AND r.run_id = ?),
                        (SELECT COUNT(*) FROM inbox i WHERE i.product_id = a.product_id
                          AND i.session_id = a.session_id AND i.agent_id = a.agent_id)
                 FROM view_agent a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ?",
            ).bind(CHILD_START_RUN).bind(CHILD_START_RUN).bind(PRODUCT.product_id)
                .bind(&child.session).bind(&child.child).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((change_rev, first_round, dispatch_matches, identity, remaining),
            (parent.revision, true, true, true, 0));

        let details: Vec<(i64, String, String)> = query_as(
            "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, content
             FROM view_subagent_detail_source
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND run_id = ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&child.session).bind(&child.child).bind(CHILD_START_RUN)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        let [started, input] = details.as_slice() else {
            panic!("expected start and input details for {}", child.child);
        };
        assert_eq!((started.0, started.1.as_str()), (head + 1, "run.started"));
        assert_eq!((input.0, input.1.as_str()), (input_seq, "input.received"));
        let started: Value = serde_json::from_str(&started.2).unwrap();
        let input: Value = serde_json::from_str(&input.2).unwrap();
        assert_eq!(started["title"], child.title);
        assert_eq!(started["trigger"]["request_id"], child.claim.delivery_id);
        assert_eq!(input["request_id"], child.claim.delivery_id);
        assert_eq!(input["messages"], json!([{"role": "user", "content": child.task}]));
        grant.token
    }
}

async fn claim_child_starts(fixture: &mut Fixture, background: Vec<Value>) -> StatementCounts {
    let first = PendingChildStart::prepare(fixture, 1, Vec::new()).await;
    let second = PendingChildStart::prepare(fixture, 2, background).await;
    assert_ne!(first.child.session, second.child.session);
    let keys = [&first.child, &second.child].map(|child| WakeLookup {
        product_id: PRODUCT.product_id, session_id: &child.session, agent_id: &child.child,
    });
    let ready = fixture.worker.wake_targets(&keys).await.unwrap();
    assert_eq!(ready, keys.map(|key| WakeTarget {
        product_id: key.product_id.into(), session_id: key.session_id.into(), agent_id: key.agent_id.into(),
    }));

    let before = statement_counts(&mut fixture.inspect).await;
    let watermarks = history_watermarks(&mut fixture.inspect).await;
    let (a, b) = tokio::join!(first.claim(&fixture.worker), second.claim(&fixture.worker));
    let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
    let history = history_counts(&history_since(&mut fixture.inspect, &watermarks).await);
    eprintln!("two first child starts: {summary:?}");
    let a = first.assert_started(fixture, a.unwrap()).await;
    let b = second.assert_started(fixture, b.unwrap()).await;
    assert_ne!(a.observation_owner(), b.observation_owner());
    assert_eq!(history, summary, "history agrees with the per-thread summary");
    summary
}

// @proves C-03 R-06 SA-03 SV-10
#[tokio::test]
async fn child_start_in_independent_sessions_shares_one_transaction() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let summary = claim_child_starts(&mut fixture, Vec::new()).await;
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0),
            "independent first child starts must share one transaction: {summary:?}");
        assert!((1..=14).contains(&summary.execute), "child statement budget: {summary:?}");
    }).await;
}

// @proves C-03 R-06 SA-03 SV-10
#[tokio::test]
async fn child_start_with_background_falls_back_and_keeps_its_context() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let background = vec![
            json!({"role": "user", "content": "inherited question"}),
            json!({"role": "assistant", "content": "inherited answer"}),
        ];
        let summary = claim_child_starts(&mut fixture, background).await;
        assert_eq!((summary.begin, summary.commit, summary.rollback), (2, 2, 0),
            "known background history must bypass the batch: {summary:?}");
    }).await;
}

// @proves C-03 SA-04 L-05
#[tokio::test]
async fn known_child_terminals_publish_results_without_a_speculative_main_commit() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let a = PendingChildStart::prepare(&mut fixture, 1, Vec::new()).await;
        let b = PendingChildStart::prepare(&mut fixture, 2, Vec::new()).await;
        let (left, right) = tokio::join!(a.claim(&fixture.worker), b.claim(&fixture.worker));
        let (ClaimedRun::Opened { grant: first, run: one }, ClaimedRun::Opened { grant: second, run: two }) =
            (left.unwrap(), right.unwrap()) else { panic!("both children start") };
        let rows = [
            row(RunRowKind::StepStarted, "start-answer", json!({})),
            delivery_model("final answer", json!([])),
            row(RunRowKind::StepEnded, "close-answer", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "close-child", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ];
        let left = RunCommit {
            product_id: PRODUCT.product_id, session_id: &a.child.session, agent_id: &a.child.child,
            run_id: CHILD_START_RUN, lease: &first.token, expected: one.snapshot.version, rows: &rows,
        };
        let right = RunCommit { session_id: &b.child.session, agent_id: &b.child.child,
            lease: &second.token, expected: two.snapshot.version, ..left };
        let before = statement_counts(&mut fixture.inspect).await;
        let (x, y) = tokio::join!(fixture.worker.commit_run(left), fixture.worker.commit_run(right));
        let cost = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        eprintln!("two first child terminals: {cost:?}");
        for (request, outcome) in [(left, x), (right, y)] {
            let version = delivery_commit_version(outcome.unwrap());
            let id = delivery_id_for(request.session_id, request.agent_id, version.journal_seq, DeliveryKind::ReturnResult);
            assert!(fixture.peer.claim_delivery(&id).await.unwrap().is_some());
        }
        assert_eq!((cost.begin, cost.commit, cost.rollback), (1, 1, 0), "{cost:?}");
        assert!((1..26).contains(&cost.execute), "two independent commits used 26 prepared executes: {cost:?}");
    }).await;
}

struct ChildTerminal {
    child: DispatchedChild,
    lease: LeaseToken,
    version: RunVersion,
    parent_before: (i64, i64, i64, i64),
    dispatch_before: Value,
    answer: String,
    rows: [RunCommitRow; 4],
}

impl ChildTerminal {
    async fn prepare(fixture: &mut Fixture, index: usize) -> Self {
        let pending = PendingChildStart::prepare(fixture, index, Vec::new()).await;
        let outcome = pending.claim(&fixture.worker).await.unwrap();
        let ClaimedRun::Opened { run, .. } = &outcome else { panic!("child must start") };
        let version = run.snapshot.version;
        let lease = pending.assert_started(fixture, outcome).await;
        let child = pending.child;
        let parent_before = child.parent_position(fixture).await;
        let dispatch: String = query_scalar(
            "SELECT CAST(dispatch_run AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(PRODUCT.product_id).bind(&child.session).bind(&child.child)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let dispatch_before: Value = serde_json::from_str(&dispatch).unwrap();
        assert_eq!(dispatch_before["run_id"], CHILD_START_RUN);
        assert_eq!(dispatch_before["outcome"], Value::Null);
        let answer = format!("final answer from child {index}");
        let rows = [
            row(RunRowKind::StepStarted, "start-answer", json!({})),
            delivery_model(&answer, json!([])),
            row(RunRowKind::StepEnded, "close-answer", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "close-child", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ];
        Self { child, lease, version, parent_before, dispatch_before, answer, rows }
    }

    fn request(&self) -> RunCommit<'_> {
        RunCommit {
            product_id: PRODUCT.product_id, session_id: &self.child.session, agent_id: &self.child.child,
            run_id: CHILD_START_RUN, lease: &self.lease, expected: self.version, rows: &self.rows,
        }
    }

    fn delivery_id(&self) -> String {
        delivery_id_for(&self.child.session, &self.child.child, self.version.journal_seq + 4, DeliveryKind::ReturnResult)
    }

    async fn assert_committed(&self, fixture: &mut Fixture, outcome: RunCommitOutcome) -> ReturnDelivery {
        let RunCommitOutcome::Committed {
            previous, version, delta, parent_revision, lease_remaining_seconds, ..
        } = outcome else { panic!("expected a fresh child terminal commit") };
        assert_eq!(previous, self.version);
        assert_eq!(version, RunVersion { journal_seq: previous.journal_seq + 4, revision: previous.revision + 1 });
        assert!(delta.result_delivery_queued);
        assert_eq!(lease_remaining_seconds, None);
        let (head, rev, agent_rev, inbox_rev) = self.parent_before;
        let parent = parent_revision.expect("a child terminal advances the parent directory");
        assert_eq!((parent.agent_id.as_str(), parent.revision), (AGENT, rev + 1));
        assert_eq!(self.child.parent_position(fixture).await, (head + 4, rev + 1, agent_rev, inbox_rev));

        let (dispatch, finished, first_finished, answer, answer_seq, child_change, has_lease):
            (String, f64, f64, String, i64, i64, bool) = query_as(
                "SELECT CAST(a.dispatch_run AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci, a.finished_at, a.first_round_finished_at, a.subagent_result,
                        a.answer_seq, a.subagent_change_rev,
                        EXISTS (SELECT 1 FROM lease l WHERE l.product_id = a.product_id
                          AND l.session_id = a.session_id AND l.agent_id = a.agent_id)
                 FROM view_agent a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ? AND a.status = 'idle'",
            ).bind(PRODUCT.product_id).bind(&self.child.session).bind(&self.child.child)
                .fetch_one(&mut fixture.inspect).await.unwrap();
        let mut expected_dispatch = self.dispatch_before.clone();
        expected_dispatch["outcome"] = json!("completed");
        let mut dispatch: Value = serde_json::from_str(&dispatch).unwrap();
        let dispatch_finished = dispatch.as_object_mut().unwrap().remove("finished_at").unwrap();
        expected_dispatch.as_object_mut().unwrap().remove("finished_at");
        assert_eq!(dispatch, expected_dispatch);
        assert_eq!((dispatch_finished.as_f64(), first_finished), (Some(finished), finished));
        assert!(finished.is_finite() && finished >= self.dispatch_before["started_at"].as_f64().unwrap());
        assert_eq!((answer.as_str(), answer_seq, child_change, has_lease),
            (self.answer.as_str(), head + 2, parent.revision, false));

        let details: Vec<(i64, String, String)> = query_as(
            "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, content
             FROM view_subagent_detail_source
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND run_id = ? AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&self.child.session).bind(&self.child.child)
            .bind(CHILD_START_RUN).bind(head).fetch_all(&mut fixture.inspect).await.unwrap();
        let [model, terminal] = details.as_slice() else { panic!("expected model and terminal details") };
        assert_eq!((model.0, model.1.as_str()), (head + 2, "model.call"));
        assert_eq!((terminal.0, terminal.1.as_str()), (head + 4, "run.ended"));
        assert_eq!(serde_json::from_str::<Value>(&model.2).unwrap()["message"]["content"], self.answer);
        assert_eq!(serde_json::from_str::<Value>(&terminal.2).unwrap()["outcome"], "completed");

        let RunCommitOutcome::AlreadyCommitted { receipt } =
            fixture.worker.commit_run(self.request()).await.unwrap()
        else { panic!("the original terminal receipt must survive lease release") };
        assert_eq!(receipt.version, version);
        assert_eq!(receipt.first_seq, delta.first_seq);
        assert_eq!(receipt.first_seq.get(), previous.journal_seq + 1);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
        assert_eq!(fixture.peer.confirm_run_commit(self.request()).await.unwrap(), Some(receipt));
        assert_eq!(self.child.parent_position(fixture).await, (head + 4, rev + 1, agent_rev, inbox_rev));
        assert!(!delta.session_became_idle, "the parent is still running");

        let id = self.delivery_id();
        let claim = fixture.peer.claim_delivery(&id).await.unwrap().expect("terminal result was queued");
        assert!(fixture.peer.claim_delivery(&id).await.unwrap().is_none());
        ReturnDelivery {
            claim, session: self.child.session.clone(), child: self.child.child.clone(),
            title: self.child.title.clone(), body: self.answer.clone(), previous_rev: parent.revision,
            predecessor: None,
        }
    }

    async fn assert_unchanged(&self, fixture: &mut Fixture, lease: &LeaseToken) {
        let request = self.request();
        assert!(fixture.peer.confirm_run_commit(request).await.unwrap().is_none());
        assert!(fixture.peer.claim_delivery(&self.delivery_id()).await.unwrap().is_none());
        assert_eq!(self.child.parent_position(fixture).await, self.parent_before);
        let (dispatch, journal, details): (String, i64, i64) = query_as(
            "SELECT CAST(a.dispatch_run AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci,
                    (SELECT COUNT(*) FROM journal j WHERE j.product_id = a.product_id
                      AND j.session_id = a.session_id AND j.agent_id = a.agent_id AND j.seq > ?),
                    (SELECT COUNT(*) FROM view_subagent_detail_source d WHERE d.product_id = a.product_id
                      AND d.session_id = a.session_id AND d.agent_id = a.agent_id AND d.seq > ?)
             FROM view_agent a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ? AND a.status = 'running'",
        ).bind(self.parent_before.0).bind(self.parent_before.0).bind(request.product_id)
            .bind(request.session_id).bind(request.agent_id).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&dispatch).unwrap(), self.dispatch_before);
        assert_eq!((journal, details), (0, 0));
        let snapshot = fixture.peer.read_run_snapshot(request.session_id, request.agent_id, request.run_id, lease)
            .await.unwrap();
        assert_eq!(snapshot.version, self.version);
        assert!(snapshot.open_step.is_none());
    }
}

// @proves C-02 C-03 SA-04 SV-10 L-05 O-03
#[tokio::test]
async fn child_terminals_replay_their_receipts_and_deliver_each_answer() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let a = ChildTerminal::prepare(&mut fixture, 1).await;
        let b = ChildTerminal::prepare(&mut fixture, 2).await;
        let (first, second) = tokio::join!(fixture.worker.commit_run(a.request()), fixture.worker.commit_run(b.request()));
        // The delivery wakes only a parent with no live credential. Keep
        // both parents running through the terminal, then park before delivery.
        for parent in [&a.child, &b.child] {
            assert!(fixture.peer.release_lease(&parent.session, AGENT, &parent.parent_lease).await.unwrap());
        }
        let a = a.assert_committed(&mut fixture, first.unwrap()).await;
        let b = b.assert_committed(&mut fixture, second.unwrap()).await;
        let (first, second) = tokio::join!(
            fixture.worker.apply_delivery(&a.claim, "delivery-node"),
            fixture.worker.apply_delivery(&b.claim, "delivery-node"),
        );
        let first = a.assert_applied(&mut fixture, first.unwrap()).await;
        let second = b.assert_applied(&mut fixture, second.unwrap()).await;
        assert_ne!(first.arrival, second.arrival);
    }).await;
}

// @proves O-03 SA-04 L-05
#[tokio::test]
async fn child_terminals_reserve_distinct_positions_on_a_shared_counter() {
    // Keep all 33 possible live child hints in the bounded queue. Eviction
    // correctly falls back to a single write but would not exercise allocation.
    with_mysql_workers(NonZeroU32::new(5).unwrap(), async |mut fixture| {
        // The 32 counters are part of the MySQL schema. The creation delivery
        // for a child advanced exactly one of them. Use that observed change
        // to find two colliding sessions without assuming a routing hash.
        let mut by_counter = HashMap::new();
        let mut last: HashMap<i64, i64> = HashMap::new();
        for index in 0..33 {
            let next = ChildTerminal::prepare(&mut fixture, index).await;
            let counters: Vec<(i64, i64)> = query_as(
                "SELECT CAST(id AS SIGNED), recorded_through FROM delivery_order WHERE recorded_through > 0",
            ).fetch_all(&mut fixture.inspect).await.unwrap();
            let changed: Vec<_> = counters.into_iter().filter(|&(id, head)| last.insert(id, head) != Some(head)).collect();
            assert_eq!(changed.len(), 1);
            let (id, head) = changed[0];
            let Some(previous) = by_counter.insert(id, next) else { continue };
            let next = &by_counter[&id];
            let before = statement_counts(&mut fixture.inspect).await;
            let (x, y) = tokio::join!(fixture.worker.commit_run(previous.request()), fixture.worker.commit_run(next.request()));
            let counts = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
            assert_eq!((counts.begin, counts.commit, counts.rollback), (1, 1, 0));
            let positions: Vec<i64> = query_scalar(
                "SELECT recorded_seq FROM delivery_outbox WHERE product_id = ? AND delivery_id IN (?, ?) ORDER BY recorded_seq",
            ).bind(PRODUCT.product_id).bind(previous.delivery_id()).bind(next.delivery_id())
                .fetch_all(&mut fixture.inspect).await.unwrap();
            assert_eq!(positions, [head + 32, head + 64]);
            previous.assert_committed(&mut fixture, x.unwrap()).await;
            next.assert_committed(&mut fixture, y.unwrap()).await;
            return;
        }
        panic!("33 sessions cannot occupy distinct counters");
    }).await;
}

// @proves C-02 C-03 L-04 L-05 SA-04
#[tokio::test]
async fn child_terminals_rollback_when_one_lease_cannot_be_released() {
    with_mysql(async |mut fixture| {
        let good = ChildTerminal::prepare(&mut fixture, 1).await;
        let bad = ChildTerminal::prepare(&mut fixture, 2).await;
        assert!(bad.child.child.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'));
        // Lease release is after journal, projection, receipt and outbox writes.
        fixture.inspect.execute(raw_sql(&format!(
            "CREATE TRIGGER reject_child_lease_release BEFORE DELETE ON lease FOR EACH ROW
             BEGIN
                 IF OLD.agent_id = '{}' THEN
                     SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test child lease release failure';
                 END IF;
             END", bad.child.child,
        ))).await.unwrap();
        let (healthy, rejected) = tokio::join!(biased;
            fixture.worker.commit_run(good.request()),
            fixture.worker.commit_run(bad.request()),
        );
        assert!(matches!(rejected, Err(StoreError::Backend(_))), "{rejected:?}");
        good.assert_committed(&mut fixture, healthy.unwrap()).await;
        bad.assert_unchanged(&mut fixture, &bad.lease).await;
        fixture.inspect.execute(raw_sql("DROP TRIGGER reject_child_lease_release")).await.unwrap();
        let outcome = fixture.worker.commit_run(bad.request()).await.unwrap();
        bad.assert_committed(&mut fixture, outcome).await;
    }).await;
}

// @proves SV-10 MB-01
#[tokio::test]
async fn concurrent_parent_publications_share_a_read_without_crossing_sessions() {
    use anywhere_engine_store::store::observe::{ObserveTarget, docs::CommittedDocsStore};
    with_mysql(async |mut fixture| {
        let a = DispatchedChild::prepare(&fixture, 1, Vec::new()).await;
        let b = DispatchedChild::prepare(&fixture, 2, Vec::new()).await;
        let ra = a.parent_position(&mut fixture).await.1;
        let rb = b.parent_position(&mut fixture).await.1;
        for item in [&a, &b] {
            let applied = fixture.peer.apply_delivery(&item.claim, "delivery-node").await.unwrap();
            assert!(matches!(applied, DeliveryEffect::Applied { .. }));
        }
        let sa = ObserveTarget { session_id: &a.session, agent_id: AGENT };
        let sb = ObserveTarget { session_id: &b.session, agent_id: AGENT };
        let product = PRODUCT.product_id;
        let expected_a = fixture.peer.committed_docs(product, sa, ra, ra + 1).await.unwrap();
        let expected_b = fixture.peer.committed_docs(product, sb, rb, rb + 1).await.unwrap();
        let before = statement_counts(&mut fixture.inspect).await;
        let (first, second, repeated) = tokio::join!(
            fixture.worker.committed_parent_docs(product, sa, ra, ra + 1),
            fixture.worker.committed_parent_docs(product, sb, rb, rb + 1),
            fixture.worker.committed_parent_docs(product, sa, ra, ra + 1),
        );
        let counts = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        for (response, expected) in [(first, &expected_a), (second, &expected_b), (repeated, &expected_a)] {
            assert_eq!(serde_json::to_value(response.unwrap()).unwrap(), serde_json::to_value(expected).unwrap());
        }
        assert_eq!(counts.round_trips(), 1, "shared parent publication read: {counts:?}");
        let (refused, valid) = tokio::join!(
            fixture.worker.committed_parent_docs("unrelated-product", sa, ra, ra + 1),
            fixture.worker.committed_parent_docs(product, sb, rb, rb + 1),
        );
        assert!(refused.is_err());
        assert_eq!(serde_json::to_value(valid.unwrap()).unwrap(), serde_json::to_value(expected_b).unwrap());
    }).await;
}

impl ReturnDelivery {
    async fn prepare(fixture: &mut Fixture, index: usize, with_predecessor: bool) -> Self {
        let DispatchedChild { claim, session, child, title, parent_lease, .. } =
            DispatchedChild::prepare(fixture, index, Vec::new()).await;
        assert!(matches!(fixture.peer.apply_delivery(&claim, "delivery-node").await.unwrap(), DeliveryEffect::Applied { .. }));
        assert!(fixture.peer.release_lease(&session, AGENT, &parent_lease).await.unwrap());

        let child_lease = fixture.peer.acquire_lease(&session, &child, "child").await.unwrap().unwrap().token;
        let child_run = "return-child";
        let mut expected = fixture.peer.open_run(&session, &child, child_run, &child_lease)
            .await.unwrap().unwrap().snapshot.version;
        let request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child, run_id: child_run,
            lease: &child_lease, expected, rows: &[],
        };
        let predecessor = if with_predecessor {
            let send = [
                row(RunRowKind::StepStarted, "start-progress", json!({})),
                row(RunRowKind::ModelCall, "model-progress", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "",
                                "tool_calls": [{"id": "progress", "name": "SendParentMessage", "arguments": {}}]},
                })),
                row(RunRowKind::ToolDispatched, "dispatch-progress", json!({
                    "call_id": "progress", "arguments": {}, "allow_basis": {},
                })),
            ];
            let progress = ToolDeliveryAction::SubagentMessage(ChildProgress {
                title: "earlier progress".into(), body: "before return".into(), wake: true,
            });
            expected = delivery_commit_version(fixture.peer.commit_run_with_delivery(
                RunCommit { expected, rows: &send, ..request },
                ToolDelivery { dispatch_source_key: &send[2].source_key, action: &progress },
                RunWriteGuard::unrestricted(),
            ).await.unwrap());
            let id = delivery_id_for(&session, &child, expected.journal_seq, DeliveryKind::SubagentMessage);
            let close = [
                row(RunRowKind::ToolEnded, "progress-sent", json!({
                    "call_id": "progress", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "progress", "content": "sent"},
                })),
                row(RunRowKind::StepEnded, "close-progress", json!({"outcome": "completed"})),
            ];
            expected = delivery_commit_version(fixture.peer.commit_run(
                RunCommit { expected, rows: &close, ..request },
            ).await.unwrap());
            Some(id)
        } else {
            None
        };
        let body = format!("distinct child reply {index}");
        let answer = [
            row(RunRowKind::StepStarted, "start-answer", json!({})),
            delivery_model(&body, json!([])),
            row(RunRowKind::StepEnded, "close-answer", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "close-child", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ];
        fixture.flush_statement_counts().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let terminal = RunCommit { expected, rows: &answer, ..request };
        let finished = delivery_commit_version(fixture.peer.commit_run(terminal).await.unwrap());
        fixture.flush_statement_counts().await;
        let cost = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        eprintln!("child result commit: {cost:?}");
        assert!(matches!(fixture.peer.commit_run(terminal).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == finished));
        // The joined parent, child and receipt update replaces one standalone
        // receipt UPDATE. The terminal lease check still follows publication.
        assert_eq!((cost.begin, cost.commit, cost.rollback, cost.execute), (1, 1, 0, 13));
        let id = delivery_id_for(&session, &child, finished.journal_seq, DeliveryKind::ReturnResult);
        let claim = fixture.peer.claim_delivery(&id).await.unwrap().unwrap();
        let previous_rev = query_scalar(
            "SELECT rev FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(PRODUCT.product_id).bind(&session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
        Self { claim, session, child, title, body, previous_rev, predecessor }
    }

    async fn assert_applied(&self, fixture: &mut Fixture, effect: DeliveryEffect) -> InboxReceipt {
        let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(inbox), stopped_run: None, .. } = effect
        else { panic!("expected a result delivered to the parent: {effect:?}") };
        assert_eq!((session_id.as_str(), agent_id.as_str(), inbox.product_id.as_str()),
            (self.session.as_str(), AGENT, PRODUCT.product_id));
        assert_eq!(inbox.wake, Some(WakeTarget {
            session_id: self.session.clone(), agent_id: AGENT.into(), product_id: PRODUCT.product_id.into(),
        }));
        assert_eq!(inbox.projection, Some(ReceiptVersions {
            previous: self.previous_rev, committed: self.previous_rev + 1,
        }));
        let MessageAdmission::Delivered(receipt) = inbox.admission else { panic!("expected a new receipt") };
        assert!(receipt.arrival > 0 && receipt.received_at.is_finite() && receipt.received_at > 0.0);
        self.assert_persisted(fixture, receipt).await;
        receipt
    }

    async fn assert_persisted(&self, fixture: &mut Fixture, receipt: InboxReceipt) {
        let (arrival, received_at, title, body, request_id, origin): (i64, f64, String, String, String, String) = query_as(
            "SELECT i.arrival, r.received_at, i.title, i.body, i.request_id COLLATE utf8mb4_0900_ai_ci, i.origin
             FROM inbox i JOIN inbox_receipt r USING (arrival)
             WHERE i.product_id = ? AND i.session_id = ? AND i.agent_id = ? AND i.source_key = ?
               AND i.kind = 'subagent_result'",
        ).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT).bind(&self.claim.delivery_id)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((arrival, received_at), (receipt.arrival, receipt.received_at));
        assert_eq!((title, body, request_id), (self.title.clone(), self.body.clone(), self.claim.delivery_id.clone()));
        assert_eq!(serde_json::from_str::<Value>(&origin).unwrap()["agent_id"], self.child);
        let (rev, agent_rev, inbox_rev, outbox): (i64, i64, i64, i64) = query_as(
            "SELECT a.rev, a.agent_rev, a.inbox_rev,
                    (SELECT COUNT(*) FROM delivery_outbox d WHERE d.product_id = a.product_id AND d.delivery_id = ?)
             FROM view_agent a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ?",
        ).bind(&self.claim.delivery_id).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let next = self.previous_rev + 1;
        assert_eq!((rev, agent_rev, inbox_rev, outbox), (next, next, next, 0));
    }

    async fn assert_unapplied(&self, fixture: &mut Fixture) {
        let (rev, pending): (i64, i64) = query_as(
            "SELECT a.rev, (SELECT COUNT(*) FROM inbox i WHERE i.product_id = a.product_id AND i.session_id = a.session_id
                           AND i.agent_id = a.agent_id AND i.source_key = ?)
             FROM view_agent a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ?",
        ).bind(&self.claim.delivery_id).bind(PRODUCT.product_id).bind(&self.session).bind(AGENT)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((rev, pending), (self.previous_rev, 0));
    }
}

struct PendingResultIntake {
    delivery: ReturnDelivery,
    arrival: i64,
    parent_lease: LeaseToken,
    before: RunSnapshot,
}

impl PendingResultIntake {
    async fn prepare(fixture: &mut Fixture, index: usize) -> Self {
        let terminal = ChildTerminal::prepare(fixture, index).await;
        let outcome = fixture.worker.commit_run(terminal.request()).await.unwrap();
        let delivery = terminal.assert_committed(fixture, outcome).await;
        let effect = fixture.peer.apply_delivery(&delivery.claim, "delivery-node").await.unwrap();
        let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(inbox), stopped_run: None, .. } = effect
        else { panic!("expected a result delivered to the active parent: {effect:?}") };
        assert_eq!(session_id, delivery.session);
        assert_eq!(agent_id, AGENT);
        assert_eq!(inbox.product_id, PRODUCT.product_id);
        assert!(inbox.wake.is_none(), "the active parent already holds its lease");
        assert_eq!(inbox.projection, Some(ReceiptVersions {
            previous: delivery.previous_rev, committed: delivery.previous_rev + 1,
        }));
        let MessageAdmission::Delivered(receipt) = inbox.admission else {
            panic!("expected a new result receipt");
        };
        delivery.assert_persisted(fixture, receipt).await;
        let parent_lease = terminal.child.parent_lease.clone();

        // The child may finish before the parent closes the dispatch step.
        // Close that step under the original lease to reach the next intake boundary.
        let parent = fixture.peer.read_run_snapshot(&delivery.session, AGENT, RUN, &parent_lease)
            .await.unwrap();
        let call = terminal.child.parent_call_id;
        let rows = [
            row(RunRowKind::ToolEnded, "finish-intake-dispatch", json!({
                "call_id": call, "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": call, "content": delivery.child},
            })),
            row(RunRowKind::StepEnded, "close-intake-dispatch", json!({"outcome": "completed"})),
        ];
        let closed = delivery_commit_version(fixture.worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &delivery.session, agent_id: AGENT,
            run_id: RUN, lease: &parent_lease, expected: parent.version, rows: &rows,
        }).await.unwrap());
        let before = fixture.peer.read_run_snapshot(&delivery.session, AGENT, RUN, &parent_lease)
            .await.unwrap();
        assert_eq!(before.version, closed);
        assert!(before.open_step.is_none());
        let pending = Self { delivery, arrival: receipt.arrival, parent_lease, before };
        assert_eq!(pending.inbox_arrivals(fixture).await, [pending.arrival]);
        pending
    }

    async fn inbox_arrivals(&self, fixture: &mut Fixture) -> Vec<i64> {
        query_scalar("SELECT arrival FROM inbox WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(PRODUCT.product_id)
            .bind(&self.delivery.session)
            .bind(AGENT)
            .fetch_all(&mut fixture.inspect)
            .await.unwrap()
    }

    async fn intake(&self, worker: &MysqlProvider) -> Result<StepIntake, StoreError> {
        worker.intake_step_guarded(
            &self.delivery.session, AGENT, RUN, &self.parent_lease, RunWriteGuard::unrestricted(),
        ).await
    }

    async fn assert_consumed(&self, fixture: &mut Fixture, intake: StepIntake) {
        let before = &self.before;
        assert_eq!(intake.previous, before.version);
        assert_eq!(intake.version, RunVersion {
            journal_seq: before.version.journal_seq + 1,
            revision: before.version.revision + 1,
        });
        assert_eq!(intake.config_seq, before.config_seq);
        assert!(intake.parent_revision.is_none());
        let [message] = intake.messages.as_slice() else { panic!("one result must enter context") };
        assert_eq!(message["kind"], "subagent_result");
        assert_eq!(message["content"], self.delivery.body);
        assert_eq!(message["payload"]["origin"]["agent_id"], self.delivery.child);
        assert_eq!(intake.message_coordinates, [ContextCoordinate { seq: intake.version.journal_seq, idx: 0 }]);

        let after = fixture.peer.read_run_snapshot(&self.delivery.session, AGENT, RUN, &self.parent_lease)
            .await.unwrap();
        assert_eq!(after.version, intake.version);
        assert_eq!(after.step, before.step);
        assert_eq!(after.config, before.config);
        assert!(after.open_step.is_none());
        let mut expected_context = before.context.clone();
        expected_context.extend(intake.messages);
        assert_eq!(after.context, expected_context);
        let mut expected_coordinates = before.context_coordinates.clone();
        expected_coordinates.extend(intake.message_coordinates);
        assert_eq!(after.context_coordinates, expected_coordinates);

        let rows: Vec<(i64, i64, String, String)> = query_as(
            "SELECT seq, step, source_key COLLATE utf8mb4_0900_ai_ci, content
             FROM journal WHERE product_id = ? AND session_id = ? AND agent_id = ?
               AND run_id = ? AND type = 'input.received' AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&self.delivery.session).bind(AGENT).bind(RUN)
            .bind(before.version.journal_seq as i64).fetch_all(&mut fixture.inspect).await.unwrap();
        let [(seq, step, source_key, content)] = rows.as_slice() else {
            panic!("each parent must record exactly one input");
        };
        assert_eq!((*seq as u64, *step as u64), (intake.version.journal_seq, before.step));
        assert_eq!(source_key, &self.delivery.claim.delivery_id);
        let content: Value = serde_json::from_str(content).unwrap();
        assert_eq!(content["kind"], "subagent_result");
        assert_eq!(content["source"], "inbox");
        assert_eq!(content["request_id"], self.delivery.claim.delivery_id);
        assert_eq!(content["origin"]["agent_id"], self.delivery.child);
        assert_eq!(content["messages"][0]["content"], self.delivery.body);
        assert!(self.inbox_arrivals(fixture).await.is_empty());
    }
}

// @proves C-03 IB-04 L-04 SA-04
#[tokio::test]
async fn grouped_result_intake_only_fetches_the_sessions_in_its_batch() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let first = PendingResultIntake::prepare(&mut fixture, 1).await;
        let second = PendingResultIntake::prepare(&mut fixture, 2).await;
        fixture.wait_for_returns().await;
        query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                   run_id, folded_through, journal_head, rev, agent_rev, inbox_rev)
               WITH RECURSIVE peers(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM peers WHERE n<8)
               SELECT ?, CONCAT('other-', n), ?, 'created', 'running', ?, 1, 1, 1, 1, 1 FROM peers")
            .bind(PRODUCT.product_id).bind(AGENT).bind(RUN).execute(&mut fixture.inspect).await.unwrap();
        // With few rows for one product, a prefix scan competes with the
        // two primary-key lookups. Even that scan would lock unrelated rows.
        query("ANALYZE TABLE view_agent").execute(&mut fixture.inspect).await.unwrap();
        let reads = "SELECT CAST(COUNT_FETCH AS SIGNED) FROM performance_schema.table_io_waits_summary_by_table
                     WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_agent'";
        let before: i64 = query_scalar(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        let marks = statement_counts(&mut fixture.inspect).await;
        let (a,b) = tokio::join!(first.intake(&fixture.worker), second.intake(&fixture.worker));
        fixture.wait_for_returns().await;
        let cost = counts_since(&marks, &statement_counts(&mut fixture.inspect).await);
        let after: i64 = query_scalar(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        first.assert_consumed(&mut fixture, a.unwrap()).await;
        second.assert_consumed(&mut fixture, b.unwrap()).await;
        assert_eq!((cost.begin, cost.commit, cost.rollback), (1, 1, 0));
        let fetched = after - before;
        eprintln!("two intake targets, 8 unrelated sessions: {fetched} view_agent fetches");
        assert!((2..=20).contains(&fetched), "result intake touched {fetched} agent rows");
    }).await;
}

// @proves C-03 IB-04 R-10 SA-04
#[tokio::test]
async fn grouped_result_intake_commits_once_across_independent_sessions() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let first = PendingResultIntake::prepare(&mut fixture, 1).await;
        let second = PendingResultIntake::prepare(&mut fixture, 2).await;
        assert_ne!(first.delivery.session, second.delivery.session);
        assert_ne!(first.arrival, second.arrival);
        fixture.wait_for_returns().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(first.intake(&fixture.worker), second.intake(&fixture.worker));
        fixture.wait_for_returns().await;
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let events = history_since(&mut fixture.inspect, &watermarks).await;
        let history = history_counts(&events);
        assert_eq!(events.iter().filter(|entry| entry.event == "statement/sql/select"
            && entry.sql.as_deref().is_some_and(|sql| sql.contains("RELEASE_ALL_LOCKS()"))).count(), 1,
            "the two session locks must be released together");
        eprintln!("two independent child result intakes: {summary:?}");

        first.assert_consumed(&mut fixture, a.unwrap()).await;
        second.assert_consumed(&mut fixture, b.unwrap()).await;
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0),
            "child result intakes must share one transaction: {summary:?}");
        assert_eq!(summary.execute, 13, "two guarded result intakes share the writes and lease check");
    }).await;
}

// @proves IB-04 L-04 R-10
#[tokio::test]
async fn grouped_result_intake_preserves_a_late_producer_refusal() {
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let lost = PendingResultIntake::prepare(&mut fixture, 1).await;
        let healthy = PendingResultIntake::prepare(&mut fixture, 2).await;
        let count = Arc::new(AtomicUsize::new(0));
        let checks = count.clone();
        let guard = RunWriteGuard::new(move || {
            if checks.fetch_add(1, Ordering::SeqCst) == 1 { return Err(StoreError::LeaseDenied); }
            Ok(())
        });
        let (rejected, consumed) = tokio::join!(biased;
            fixture.worker.intake_step_guarded(&lost.delivery.session, AGENT, RUN, &lost.parent_lease, guard),
            healthy.intake(&fixture.worker),
        );
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(matches!(rejected, Err(StoreError::LeaseDenied)));
        healthy.assert_consumed(&mut fixture, consumed.unwrap()).await;
        assert_eq!(lost.inbox_arrivals(&mut fixture).await, [lost.arrival]);
        let unchanged = fixture.peer.read_run_snapshot(&lost.delivery.session, AGENT, RUN, &lost.parent_lease).await.unwrap();
        assert_eq!(unchanged.version, lost.before.version);
        assert_eq!(unchanged.context, lost.before.context);
    }).await;
}

// @proves IB-04 L-04 R-10
#[tokio::test]
async fn grouped_result_intake_rejects_only_the_member_that_lost_its_lease() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let lost = PendingResultIntake::prepare(&mut fixture, 1).await;
        let healthy = PendingResultIntake::prepare(&mut fixture, 2).await;
        let session = &lost.delivery.session;
        assert!(fixture.peer.release_lease(session, AGENT, &lost.parent_lease).await.unwrap());
        let replacement = fixture.peer.acquire_lease(session, AGENT, "successor")
            .await.unwrap().unwrap().token;
        let (rejected, consumed) = tokio::join!(biased;
            lost.intake(&fixture.worker), healthy.intake(&fixture.worker),
        );
        assert!(matches!(rejected, Err(StoreError::LeaseDenied)), "{rejected:?}");
        healthy.assert_consumed(&mut fixture, consumed.unwrap()).await;

        let unchanged = fixture.peer.read_run_snapshot(session, AGENT, RUN, &replacement).await.unwrap();
        assert_eq!(unchanged.version, lost.before.version);
        assert_eq!(unchanged.context, lost.before.context);
        assert_eq!(unchanged.context_coordinates, lost.before.context_coordinates);
        assert_eq!(lost.inbox_arrivals(&mut fixture).await, [lost.arrival]);
        let facts: i64 = query_scalar(
            "SELECT CAST(COUNT(*) AS SIGNED) FROM journal
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND source_key = ?",
        ).bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(&lost.delivery.claim.delivery_id)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(facts, 0);
    }).await;
}

async fn parked_return(fixture: &mut Fixture, i: usize) -> (ReturnDelivery, RunVersion, String) {
    let terminal = ChildTerminal::prepare(fixture, i).await;
    let outcome = fixture.peer.commit_run(terminal.request()).await.unwrap();
    let delivery = terminal.assert_committed(fixture, outcome).await;
    let lease = &terminal.child.parent_lease;
    let parent = fixture.peer.read_run_snapshot(&delivery.session, AGENT, RUN, lease).await.unwrap();
    let call = terminal.child.parent_call_id;
    let close = [
        row(RunRowKind::ToolEnded, "dispatch-done", json!({
            "call_id":call, "outcome":"completed",
            "message":{"role":"tool","tool_call_id":call,"content":delivery.child},
        })),
        row(RunRowKind::StepEnded, "dispatch-ended", json!({"outcome":"completed"})),
    ];
    let request = RunCommit {
        product_id: PRODUCT.product_id, session_id: &delivery.session, agent_id: AGENT,
        run_id: RUN, lease, expected: parent.version, rows: &close,
    };
    let expected = delivery_commit_version(fixture.peer.commit_run(request).await.unwrap());
    let deadline = fixture.peer.block_clock().await.unwrap() + 600.0;
    let block = format!("b-{i:032x}");
    let wait = [
        row(RunRowKind::StepStarted, "start-wait", json!({})),
        row(RunRowKind::ModelCall, "mail-proposal", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant","content":"","tool_calls":[{"id":"mail","name":"WaitMailbox","arguments":{}}]},
        })),
        row(RunRowKind::ToolDispatched, "dispatch-mail", json!({"call_id":"mail","arguments":{},"allow_basis":{}})),
        BlockStart::Wait(WaitStart::Inbox { deadline }).row(&block, "mail").unwrap(),
    ];
    let version = delivery_commit_version(fixture.peer.commit_run_releasing_lease(
        RunCommit { expected, rows: &wait, ..request },
    ).await.unwrap());
    (delivery, version, block)
}

// @scenario subagent-result-immediate-resume@1c6600bef9f8e968
// @proves A-06 C-04 D-05 IB-03 O-03 V-20 W-06
#[tokio::test]
async fn failed_wait_resolution_keeps_the_committed_delivery_for_recovery() {
    with_mysql(async |mut fixture| {
        let (delivery, previous, _) = parked_return(&mut fixture, 1).await;
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER refuse_wait BEFORE INSERT ON journal FOR EACH ROW
             BEGIN IF NEW.type = 'wait.ended' THEN SIGNAL SQLSTATE '45000'
                 SET MESSAGE_TEXT = 'fixture refusal'; END IF; END",
        )).await.unwrap();
        let DeliveryEffect::Applied { inbox: Some(receipt), .. } =
            fixture.worker.apply_delivery(&delivery.claim, "node").await.expect("delivery does not end a wait")
            else { panic!("missing inbox receipt") };
        assert!(receipt.wake.is_none());
        let version = receipt.projection.unwrap().committed;
        assert_eq!(version as u64, previous.revision + 1);
        let scope = (PRODUCT.product_id, delivery.session.as_str(), AGENT);
        assert!(fixture.worker.resolve_inbox_wait(scope.0, scope.1, scope.2).await.is_err());
        assert_eq!(fixture.peer.apply_delivery(&delivery.claim, "retry").await.unwrap(), DeliveryEffect::NotClaimed);
        let state: (i64, i64, i64) = query_as(
            "SELECT a.rev, (SELECT COUNT(*) FROM inbox i WHERE i.session_id=a.session_id AND i.agent_id=a.agent_id),
                    (SELECT COUNT(*) FROM journal j WHERE j.session_id=a.session_id AND j.type='wait.ended')
               FROM view_agent a WHERE a.product_id=? AND a.session_id=? AND a.agent_id=?",
        ).bind(scope.0).bind(scope.1).bind(scope.2).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(state, (version, 1, 0));
        fixture.inspect.execute("DROP TRIGGER refuse_wait").await.unwrap();
        let page = fixture.peer.patrol_blocks(anywhere_engine_store::store::BlockPatrolKind::Inbox, 32, None)
            .await.unwrap();
        assert_eq!(page.changes.len(), 1);
        assert!(page.changes[0].wake);
        assert_eq!(page.changes[0].version.revision, previous.revision + 2);
        assert_eq!(page.changes[0].version.journal_seq, previous.journal_seq + 1);
        assert!(fixture.worker.resolve_inbox_wait(scope.0, scope.1, scope.2).await.unwrap().is_none());
    }).await;
}

// @proves O-03 O-06 A-06
#[tokio::test]
async fn concurrent_results_for_mixed_parents_only_resolve_the_parked_target() {
    with_mysql(async |mut fixture| {
        let (parked, previous, _) = parked_return(&mut fixture, 8).await;
        let active = ReturnDelivery::prepare(&mut fixture, 9, false).await;
        fixture.peer.acquire_lease(&active.session, AGENT, "other-parent").await.unwrap().unwrap();
        let before = statement_counts(&mut fixture.inspect).await;
        let (one, two) = tokio::join!(
            fixture.worker.apply_delivery(&active.claim, "node"),
            fixture.worker.apply_delivery(&parked.claim, "node"),
        );
        let counts = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!((counts.begin, counts.commit, counts.rollback), (1, 1, 0));
        let DeliveryEffect::Applied { session_id, inbox: Some(first), .. } = one.unwrap()
            else { panic!("active parent must retain its lease") };
        assert_eq!(session_id, active.session);
        assert!(first.wake.is_none());
        let DeliveryEffect::Applied { inbox: Some(second), .. } = two.unwrap()
            else { panic!("parked parent should receive the result") };
        assert!(fixture.peer.resolve_inbox_wait(PRODUCT.product_id, &active.session, AGENT).await.unwrap().is_none());
        let change = fixture.peer.resolve_inbox_wait(PRODUCT.product_id, &parked.session, AGENT)
            .await.unwrap().expect("parked parent should resume");
        assert_eq!(change.session_id, parked.session);
        assert_eq!(change.version.journal_seq, previous.journal_seq + 1);
        assert!(second.wake.is_none() && change.wake);
    }).await;
}

// @proves O-03 O-06 A-06
#[tokio::test]
async fn concurrent_results_for_expired_claims_roll_back_before_acknowledging_the_group() {
    with_mysql(async |mut fixture| {
        let (a, _, _) = parked_return(&mut fixture, 1).await;
        let (b, _, _) = parked_return(&mut fixture, 2).await;
        // Cross the claim deadlines after the inbox writes, before acknowledging
        // the group. Only this worker connection's comparison clock moves.
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER expire_claims AFTER INSERT ON inbox_receipt FOR EACH ROW
             SET @anywhere_test_clock_offset_s = 900",
        )).await.unwrap();
        let before = statement_counts(&mut fixture.inspect).await;
        let (one, two) = tokio::join!(
            fixture.worker.apply_delivery(&a.claim, "node"),
            fixture.worker.apply_delivery(&b.claim, "node"),
        );
        assert_eq!(one.unwrap(), DeliveryEffect::NotClaimed);
        assert_eq!(two.unwrap(), DeliveryEffect::NotClaimed);
        let counts = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!(counts.rollback, 1, "the group must roll back before individual retries");
        for delivery in [a, b] {
            let state: (i64, i64, i64) = query_as(
                "SELECT (SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox WHERE delivery_id=?),
                        (SELECT CAST(COUNT(*) AS SIGNED) FROM journal WHERE session_id=? AND type='wait.ended'),
                        (SELECT CAST(COUNT(*) AS SIGNED) FROM inbox WHERE session_id=? AND agent_id=?)",
            ).bind(&delivery.claim.delivery_id).bind(&delivery.session).bind(&delivery.session).bind(AGENT)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(state, (1, 0, 0));
        }
    }).await;
}

// @proves O-03 O-06 IB-03 A-06 C-04 V-20
#[tokio::test]
async fn concurrent_results_for_parked_parents_commit_before_each_observer_resolves() {
    with_mysql_workers(NonZeroU32::new(4).unwrap(), async |mut fixture| {
        let mut parked = Vec::new();
        for i in 1..=4 {
            parked.push(parked_return(&mut fixture, i).await);
        }
        let before = statement_counts(&mut fixture.inspect).await;
        let marks = history_watermarks(&mut fixture.inspect).await;
        let apply = |i: usize| fixture.worker.apply_delivery(&parked[i].0.claim, "node");
        let (a, b, c, d) = tokio::join!(apply(0), apply(1), apply(2), apply(3));
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &marks).await);
        for ((delivery, previous, block), result) in parked.iter().zip([a, b, c, d]) {
            let DeliveryEffect::Applied { inbox: Some(inbox), .. } = result.unwrap()
                else { panic!("delivery must commit the message") };
            let admitted: (i64, bool) = query_as(
                "SELECT rev, block_inbox_wait IS TRUE FROM view_agent WHERE product_id=? AND session_id=? AND agent_id=?",
            ).bind(PRODUCT.product_id).bind(&delivery.session).bind(AGENT)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(admitted, (previous.revision as i64 + 1, true));
            assert_eq!(inbox.projection.unwrap().committed, admitted.0);
            let change = fixture.peer.resolve_inbox_wait(PRODUCT.product_id, &delivery.session, AGENT)
                .await.unwrap().expect("only the observer ends the wait");
            assert!(inbox.wake.is_none() && change.wake);
            assert_eq!(change.session_id, delivery.session);
            assert_eq!(change.product_id, PRODUCT.product_id);
            assert_eq!(change.agent_id, AGENT);
            assert_eq!(change.version.journal_seq, previous.journal_seq + 1);
            assert_eq!(change.version.revision, previous.revision + 2);
            let stored: String = query_scalar(
                "SELECT content FROM journal WHERE product_id=? AND session_id=? AND agent_id=? AND type='wait.ended' AND seq=?",
            ).bind(PRODUCT.product_id).bind(&delivery.session).bind(AGENT).bind(change.version.journal_seq)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(serde_json::from_str::<Value>(&stored).unwrap()["block_id"], *block);
            let (last, rev, kind, payload): (i64, i64, String, String) = query_as(
                "SELECT last_seq, rev, kind COLLATE utf8mb4_0900_ai_ci, payload FROM view_timeline
                 WHERE product_id=? AND session_id=? AND agent_id=? AND entry_key='tool:mail'",
            ).bind(PRODUCT.product_id).bind(&delivery.session).bind(AGENT)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!((last as u64, rev as u64), (change.version.journal_seq, change.version.revision));
            assert_eq!(kind, "wait.ended");
            let card: Value = serde_json::from_str(&payload).unwrap();
            assert_eq!(card["wait_result"]["block_id"], *block);
            assert_eq!(card["wait_request"]["block_id"], *block);
            assert_eq!(fixture.peer.apply_delivery(&delivery.claim, "retry").await.unwrap(), DeliveryEffect::NotClaimed);
        }
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0));
        assert_round_trips("four inbox admissions with waiting parents", history, summary, 12);
    }).await;
}

// @proves O-03 O-06 IB-03
#[tokio::test]
async fn concurrent_results_for_active_parents_do_not_reprobe_nonexistent_waits() {
    with_mysql_workers(NonZeroU32::new(4).unwrap(), async |mut fixture| {
        let mut deliveries = Vec::new();
        for i in 0..4 {
            let delivery = ReturnDelivery::prepare(&mut fixture, i + 1, false).await;
            // An existing lease suppresses wake but does not imply a mailbox wait.
            fixture.peer.acquire_lease(&delivery.session, AGENT, "active-parent").await.unwrap().unwrap();
            deliveries.push(delivery);
        }
        // The last setup lease releases its named lock after COMMIT. Keep
        // that release outside both meters, and delivery cleanup inside both.
        fixture.wait_for_returns().await;
        let before = statement_counts(&mut fixture.inspect).await;
        let marks = history_watermarks(&mut fixture.inspect).await;
        let apply = |i: usize| fixture.worker.apply_delivery(&deliveries[i].claim, "node");
        let (a, b, c, d) = tokio::join!(apply(0), apply(1), apply(2), apply(3));
        fixture.wait_for_returns().await;
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &marks).await);
        for (delivery, result) in deliveries.iter().zip([a, b, c, d]) {
            let DeliveryEffect::Applied { inbox: Some(inbox), .. } = result.unwrap()
                else { panic!("active parent must not resolve a wait") };
            assert!(inbox.wake.is_none());
            let MessageAdmission::Delivered(receipt) = inbox.admission else { panic!("expected a new receipt") };
            delivery.assert_persisted(&mut fixture, receipt).await;
        }
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0));
        assert_round_trips("four active parents without waits", history, summary, 12);
    }).await;
}

// @proves O-03 O-05 O-06
#[tokio::test]
async fn concurrent_return_deliveries_share_one_transaction_with_independent_receipts() {
    with_mysql_workers(NonZeroU32::new(4).unwrap(), async |mut fixture| {
        let a = ReturnDelivery::prepare(&mut fixture, 1, false).await;
        let b = ReturnDelivery::prepare(&mut fixture, 2, false).await;
        let c = ReturnDelivery::prepare(&mut fixture, 3, false).await;
        let d = ReturnDelivery::prepare(&mut fixture, 4, false).await;
        // Keep the claimed rows in this inspection connection to replay the exact producer input.
        fixture.inspect.execute(raw_sql(
            "CREATE TEMPORARY TABLE saved_return_results AS
             SELECT recorded_seq, product_id, delivery_id, session_id, source_agent, target_agent, kind, content,
                    source_principal, recorded_at, next_attempt_at, claim_token FROM delivery_outbox",
        )).await.unwrap();
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let worker = &fixture.worker;
        let (ra, rb, rc, rd) = tokio::join!(
            worker.apply_delivery(&a.claim, "delivery-node"),
            worker.apply_delivery(&b.claim, "delivery-node"),
            worker.apply_delivery(&c.claim, "delivery-node"),
            worker.apply_delivery(&d.claim, "delivery-node"),
        );
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &watermarks).await);
        eprintln!("four claimed results applied: {summary:?}");
        let mut arrivals = std::collections::HashSet::new();
        for (delivery, effect) in [(&a, ra), (&b, rb), (&c, rc), (&d, rd)] {
            let receipt = delivery.assert_applied(&mut fixture, effect.unwrap()).await;
            assert!(arrivals.insert(receipt.arrival), "each inbox receipt must have its own arrival");
            assert_eq!(fixture.peer.apply_delivery(&delivery.claim, "delivery-node").await.unwrap(), DeliveryEffect::NotClaimed);
            let restored = query(
                "INSERT INTO delivery_outbox
                    (recorded_seq, product_id, delivery_id, session_id, source_agent, target_agent, kind, content,
                     source_principal, recorded_at, next_attempt_at, claim_token, claim_until)
                 SELECT recorded_seq, product_id, delivery_id, session_id, source_agent, target_agent, kind, content,
                     source_principal, recorded_at, next_attempt_at, claim_token, UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 30
                 FROM saved_return_results WHERE product_id = ? AND delivery_id = ?",
            ).bind(PRODUCT.product_id).bind(&delivery.claim.delivery_id).execute(&mut fixture.inspect).await.unwrap();
            assert_eq!(restored.rows_affected(), 1);
            let replay = fixture.peer.apply_delivery(&delivery.claim, "delivery-node").await.unwrap();
            let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(inbox), stopped_run: None, .. } = replay
            else { panic!("expected an exact pending replay: {replay:?}") };
            assert_eq!((session_id.as_str(), agent_id.as_str(), inbox.product_id.as_str()),
                (delivery.session.as_str(), AGENT, PRODUCT.product_id));
            assert_eq!(inbox.admission, MessageAdmission::AlreadyDelivered(receipt));
            assert!(inbox.wake.is_none() && inbox.projection.is_none());
            delivery.assert_persisted(&mut fixture, receipt).await;
        }
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0), "delivery transactions: {summary:?}");
        assert_round_trips("apply four claimed results", history, summary, 13);
    }).await;
}

// @proves O-03 O-06 O-09
#[tokio::test]
async fn concurrent_mixed_deliveries_keep_each_receipt_and_commit_once() {
    with_mysql(async |mut fixture| {
        let result = ReturnDelivery::prepare(&mut fixture, 10, false).await;
        let progress = ReturnDelivery::prepare(&mut fixture, 11, true).await;
        let earlier = fixture.peer.claim_delivery(progress.predecessor.as_deref().unwrap()).await.unwrap().unwrap();
        let create = DispatchedChild::prepare(&fixture, 12, Vec::new()).await;
        let parent = create.parent_position(&mut fixture).await;
        let before = statement_counts(&mut fixture.inspect).await;
        let (a, b, c) = tokio::join!(
            fixture.worker.apply_delivery(&result.claim, "delivery-node"),
            fixture.worker.apply_delivery(&earlier, "delivery-node"),
            fixture.worker.apply_delivery(&create.claim, "delivery-node"),
        );
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        result.assert_applied(&mut fixture, a.unwrap()).await;
        create.assert_created(&mut fixture, c.unwrap(), parent, &[]).await;
        let DeliveryEffect::Applied { inbox: Some(inbox), .. } = b.unwrap() else { panic!("progress not applied") };
        let MessageAdmission::Delivered(receipt) = inbox.admission else { panic!("new progress expected") };
        let stored: (String, String) = query_as(
            "SELECT kind COLLATE utf8mb4_0900_ai_ci, body FROM inbox
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND arrival = ? AND source_key = ?",
        ).bind(PRODUCT.product_id).bind(&progress.session).bind(AGENT).bind(receipt.arrival)
            .bind(&earlier.delivery_id).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(stored, ("subagent_message".into(), "before return".into()));
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0));
    }).await;
}

// @proves O-03 O-06 O-09
#[tokio::test]
async fn concurrent_return_deliveries_isolate_predecessor_and_stale_claim() {
    with_mysql_workers(NonZeroU32::new(4).unwrap(), async |mut fixture| {
        let first = ReturnDelivery::prepare(&mut fixture, 1, false).await;
        let waiting = ReturnDelivery::prepare(&mut fixture, 2, true).await;
        let stale = ReturnDelivery::prepare(&mut fixture, 3, false).await;
        let last = ReturnDelivery::prepare(&mut fixture, 4, false).await;
        let expired = query("UPDATE delivery_outbox SET claim_until = 0 WHERE product_id = ? AND delivery_id = ?")
            .bind(PRODUCT.product_id).bind(&stale.claim.delivery_id).execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(expired.rows_affected(), 1);
        let replacement = fixture.peer.claim_delivery(&stale.claim.delivery_id).await.unwrap().unwrap();
        assert!(replacement.token != stale.claim.token);
        let worker = &fixture.worker;
        let (a, b, c, d) = tokio::join!(
            worker.apply_delivery(&first.claim, "delivery-node"),
            worker.apply_delivery(&waiting.claim, "delivery-node"),
            worker.apply_delivery(&stale.claim, "delivery-node"),
            worker.apply_delivery(&last.claim, "delivery-node"),
        );
        first.assert_applied(&mut fixture, a.unwrap()).await;
        last.assert_applied(&mut fixture, d.unwrap()).await;
        assert_eq!(b.unwrap(), DeliveryEffect::WaitingForPredecessor);
        assert_eq!(c.unwrap(), DeliveryEffect::NotClaimed);
        waiting.assert_unapplied(&mut fixture).await;
        stale.assert_unapplied(&mut fixture).await;
        let (attempts, waiting_failure, claim_released, earlier_exists): (i64, bool, bool, bool) = query_as(
            "SELECT d.attempts, d.last_failure = 'WAITING_FOR_PREDECESSOR', d.claim_token IS NULL AND d.claim_until IS NULL,
                    EXISTS (SELECT 1 FROM delivery_outbox p WHERE p.product_id = d.product_id AND p.session_id = d.session_id
                     AND p.source_agent = d.source_agent AND p.target_agent = d.target_agent
                     AND p.recorded_seq < d.recorded_seq AND p.delivery_id = ?)
             FROM delivery_outbox d WHERE d.product_id = ? AND d.delivery_id = ?",
        ).bind(waiting.predecessor.as_deref().unwrap()).bind(PRODUCT.product_id).bind(&waiting.claim.delivery_id)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((attempts, waiting_failure, claim_released, earlier_exists), (1, true, true, true));
        let effect = fixture.peer.apply_delivery(&replacement, "delivery-node").await.unwrap();
        stale.assert_applied(&mut fixture, effect).await;
    }).await;
}

// @proves C-01 C-02
#[tokio::test]
async fn journal_triggers_execute_only_applicable_identity_writes() {
    async fn statements(conn: &mut MySqlConnection) -> i64 {
        query_scalar(
            "SELECT CAST(COUNT_STAR AS SIGNED)
             FROM performance_schema.events_statements_summary_by_thread_by_event_name
             WHERE THREAD_ID = PS_CURRENT_THREAD_ID() AND EVENT_NAME = 'statement/sp/stmt'",
        ).fetch_one(conn).await.unwrap()
    }

    with_mysql(async |mut fixture| {
        let conn = &mut fixture.inspect;
        let start = statements(conn).await;
        query(
            "INSERT INTO journal(product_id, session_id, agent_id, seq, type, source_key,
                                 occurred_at, format_version, content, content_digest, call_id, imported) VALUES
             ('fixture','session','m',1,'step.started','start',1,1,'{}','d',NULL,0),
             ('fixture','session','m',2,'input.received','input',1,1,'{}','d',NULL,0),
             ('fixture','session','m',3,'tool.ended','tool',1,1,'{}','d','call',0),
             ('fixture','session','m',4,'step.ended','historical',1,1,'{}','d',NULL,1),
             ('fixture','session','m',5,'context.compaction',NULL,1,1,'{}','d',NULL,0)",
        ).execute(&mut *conn).await.unwrap();
        let after_insert = statements(conn).await;
        let facts: (i64, i64, i64, i64) = query_as(
            "SELECT (SELECT COUNT(*) FROM run_source_identity WHERE product_id='fixture'),
                    (SELECT COUNT(*) FROM tool_result_identity WHERE product_id='fixture'),
                    input_seq, compaction_seq FROM hook_boundary_position WHERE product_id='fixture'",
        ).fetch_one(&mut *conn).await.unwrap();
        assert_eq!(facts, (3, 1, 2, 5));
        let duplicate = query(
            "INSERT INTO journal(product_id, session_id, agent_id, seq, type, source_key,
                                 occurred_at, format_version, content, content_digest, call_id)
             VALUES ('fixture','session','m',6,'tool.ended','other',1,1,'{}','d','call')",
        ).execute(&mut *conn).await.unwrap_err();
        assert!(duplicate.as_database_error().unwrap().is_unique_violation());
        let before_delete = statements(conn).await;
        let removed = query("DELETE FROM journal WHERE product_id='fixture'").execute(&mut *conn).await.unwrap();
        assert_eq!(removed.rows_affected(), 5);
        let after_delete = statements(conn).await;
        let remaining: i64 = query_scalar(
            "SELECT (SELECT COUNT(*) FROM run_source_identity WHERE product_id='fixture') +
                    (SELECT COUNT(*) FROM tool_result_identity WHERE product_id='fixture')",
        ).fetch_one(&mut *conn).await.unwrap();
        assert_eq!(remaining, 0);
        // Three source identities, one tool result and two hook positions. Deletion
        // retires just the four identities. Control flow is not a SQL statement.
        assert_eq!((after_insert - start, after_delete - before_delete), (6, 4));
    }).await;
}

// @proves R-06 L-04
#[tokio::test]
async fn concurrent_empty_step_checks_share_one_read_and_keep_their_own_authority() {
    with_mysql(async |mut fixture| {
        fixture.send("first").await;
        let lease = fixture.lease().await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let SessionAdmission::Created(second) = fixture.peer.create_session_current(
            NewSession { product: PRODUCT, request_id: "create-second", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("second session") };
        let first = std::mem::replace(&mut fixture.session, second);
        fixture.send("second").await;
        let other = fixture.lease().await;
        let next = fixture.worker.open_run(&fixture.session, AGENT, RUN, &other).await.unwrap().unwrap();
        fixture.send("advance").await;
        let advanced = fixture.worker.intake_step(&fixture.session, AGENT, RUN, &other).await.unwrap();
        assert_ne!(next.snapshot.version, advanced.version);
        let before = statement_counts(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(
            fixture.worker.intake_step(&first, AGENT, RUN, &lease),
            fixture.worker.intake_step(&fixture.session, AGENT, RUN, &other),
        );
        let counts = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!(a.unwrap().version, opened.snapshot.version);
        assert_eq!(b.unwrap().version, advanced.version);
        assert_eq!(counts.round_trips(), 1, "empty probes: {counts:?}");

        fixture.send("pending").await;
        let (stale, pending, empty) = tokio::join!(
            fixture.worker.intake_step(&first, AGENT, RUN, &other),
            fixture.worker.intake_step(&fixture.session, AGENT, RUN, &other),
            fixture.worker.intake_step(&first, AGENT, RUN, &lease),
        );
        assert!(matches!(stale, Err(StoreError::LeaseDenied)));
        assert_eq!(pending.unwrap().messages[0]["content"], "pending");
        assert!(empty.unwrap().messages.is_empty());
    }).await;
}

#[tokio::test]
async fn main_intake_advances_the_session_head_and_projection_in_one_update() {
    with_mysql(async |mut fixture| {
        async fn agent_updates(inspect: &mut MySqlConnection) -> i64 {
            query_scalar(
                "SELECT CAST(COALESCE(SUM(COUNT_UPDATE), 0) AS SIGNED)
                 FROM performance_schema.table_io_waits_summary_by_table
                 WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_agent'",
            )
            .fetch_one(inspect)
            .await
            .unwrap()
        }

        fixture.send("initial").await;
        let lease = fixture.lease().await;
        let before = agent_updates(&mut fixture.inspect).await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let start_updates = agent_updates(&mut fixture.inspect).await - before;
        assert_eq!(opened.kind, OpenedRunKind::Started);
        assert_eq!(opened.snapshot.version.journal_seq, 3);

        fixture.send("next").await;
        let before = agent_updates(&mut fixture.inspect).await;
        let intake = fixture.worker.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        let step_updates = agent_updates(&mut fixture.inspect).await - before;
        assert_eq!(intake.version.journal_seq, 4);
        assert_eq!(intake.messages[0]["content"], "next");

        let stored: (i64, i64, i64) = query_as(
            "SELECT journal_head, folded_through,
                 (SELECT MAX(seq) FROM journal WHERE product_id = ? AND session_id = ?)
             FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(PRODUCT.product_id).bind(&fixture.session)
        .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
        .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(stored, (4, 4, 4));
        assert_eq!((start_updates, step_updates), (1, 1), "view_agent updates for start and step intake");
        eprintln!("view_agent updates for main start and step intake: {start_updates}, {step_updates}");
    }).await;
}

#[tokio::test]
async fn open_run_and_inbox_wait_stay_within_the_round_trip_ceiling() {
    with_mysql(async |mut fixture| {
        fixture.send("initial").await;
        let lease = fixture.lease().await;
        fixture.flush_statement_counts().await;
        let before_summary = statement_counts(&mut fixture.inspect).await;
        let before_history = history_watermarks(&mut fixture.inspect).await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        assert_eq!(opened.kind, OpenedRunKind::Started);
        fixture.flush_statement_counts().await;
        let open_summary = counts_since(&before_summary, &statement_counts(&mut fixture.inspect).await);
        let open_history = history_counts(&history_since(&mut fixture.inspect, &before_history).await);

        let proposals = json!([{"id": "mail", "name": "Read", "arguments": {"path": "original"}}]);
        let model_rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": proposals},
            })),
        ];
        let model = fixture.commit(&lease, opened.snapshot.version, &model_rows);
        let RunCommitOutcome::Committed { version, .. } = fixture.worker.commit_run(model).await.unwrap()
        else { panic!("the model step must commit") };
        let deadline = fixture.worker.block_clock().await.unwrap() + 600.0;
        let wait_row = BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap();
        let waiting_rows = [
            row(RunRowKind::ToolDispatched, "dispatch-mail", json!({
                "call_id": "mail", "arguments": {"path": "original"}, "allow_basis": {},
            })),
            wait_row,
        ];
        let waiting = fixture.commit(&lease, version, &waiting_rows);
        let RunCommitOutcome::Committed { version: started, .. } = fixture.worker.commit_run(waiting).await.unwrap()
        else { panic!("the inbox wait must commit") };
        assert_eq!(
            fixture.worker.suspend_run(BlockRun {
                session_id: &fixture.session, agent_id: AGENT, run_id: RUN, lease: &lease,
            }).await.unwrap(),
            SuspendOutcome::Parked,
        );
        fixture.send("while-waiting").await;
        fixture.flush_statement_counts().await;
        let before_summary = statement_counts(&mut fixture.inspect).await;
        let before_history = history_watermarks(&mut fixture.inspect).await;
        let change: Option<BlockPatrolChange> = fixture
            .peer
            .resolve_inbox_wait(PRODUCT.product_id, &fixture.session, AGENT)
            .await
            .unwrap();
        let change = change.expect("the waiting inbox message resolves the wait");
        assert_eq!(change.version.journal_seq, started.journal_seq + 1);
        fixture.flush_statement_counts().await;
        let wait_summary = counts_since(&before_summary, &statement_counts(&mut fixture.inspect).await);
        let wait_history = history_counts(&history_since(&mut fixture.inspect, &before_history).await);
        assert_round_trips("open_run start", open_history, open_summary, OPEN_RUN_ROUND_TRIPS);
        eprintln!("inbox wait.ended: {wait_summary:?}");
        assert_eq!((wait_summary.begin, wait_summary.commit, wait_summary.rollback), (1, 1, 0));
        let (first, revision, preceding, bytes): (i64, i64, i64, i64) = query_as(
            "SELECT first_seq, revision, preceding_seq, CAST(OCTET_LENGTH(batch_digest) AS SIGNED)
             FROM run_source_identity WHERE product_id = ? AND session_id = ? AND agent_id = ?
               AND seq = ? AND kind = 'wait.ended'",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(change.version.journal_seq as i64)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((first, revision, preceding, bytes), (change.version.journal_seq as i64,
            change.version.revision as i64, started.journal_seq as i64, 32));
        assert!(fixture.peer.resolve_inbox_wait(PRODUCT.product_id, &fixture.session, AGENT).await.unwrap().is_none());
        assert_round_trips("inbox wait.ended", wait_history, wait_summary, INBOX_WAIT_ROUND_TRIPS);
        use anywhere_engine_store::store::{BlockEnd, CommittedToolState, WaitEnd, WaitResult};
        let ClaimedRun::Opened { run, .. } = fixture.peer.claim_run_with_boundary(
            PRODUCT.product_id, &fixture.session, AGENT, "replacement", "successor", false,
            RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("resolved wait must be recoverable") };
        assert_eq!(run.kind, OpenedRunKind::Resumed);
        assert_eq!(run.run_id, RUN);
        assert_eq!(run.snapshot.version, change.version);
        let open = run.snapshot.open_step.unwrap();
        assert_eq!(open.tools.len(), 1);
        let CommittedToolState::Blocked { block } = &open.tools[0].state else {
            panic!("takeover must recover the committed inbox wait")
        };
        assert_eq!(block.block_id, "b-mail");
        assert_eq!(block.end, Some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::Inbox))));
    }).await;
}

#[tokio::test]
async fn a_declared_release_drops_the_lease_inside_the_combined_wait_batch() {
    with_mysql(async |mut fixture| {
        fixture.send("release").await;
        let lease = fixture.lease().await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let block_id = "b-0123456789abcdef0123456789abcdef";
        let rows = [
            row(RunRowKind::StepStarted, "step-wait", json!({})),
            row(RunRowKind::ModelCall, "model-wait", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "waiting",
                            "tool_calls": [{"id": "call-w", "name": "WaitMailbox", "arguments": {}}]},
            })),
            row(RunRowKind::ToolDispatched, "dispatch-w", json!({
                "call_id": "call-w", "arguments": {}, "allow_basis": {},
            })),
            row(RunRowKind::WaitStarted, &format!("block-start:{block_id}"), json!({
                "awaiting": "inbox", "deadline": 4_000_000_000.0,
                "block_id": block_id, "call_id": "call-w",
            })),
        ];
        let before = statement_counts(&mut fixture.inspect).await;
        let outcome = fixture
            .worker
            .commit_run_releasing_lease(fixture.commit(&lease, opened.snapshot.version, &rows))
            .await
            .unwrap();
        assert!(matches!(outcome, RunCommitOutcome::Committed { lease_remaining_seconds: None, .. }));
        let cost = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!(cost.execute, 7, "the release receipt shares the agent update: {cost:?}");
        assert_eq!(cost.commit, 1);
        let original = fixture.commit(&lease, opened.snapshot.version, &rows);
        let released = fixture.worker.confirm_run_releasing_lease(original).await.unwrap().unwrap();
        assert!(matches!(fixture.worker.commit_run_releasing_lease(original).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt }) if receipt == released));
        assert!(matches!(fixture.worker.confirm_run_commit(original).await, Err(StoreError::RequestConflict)));
        assert!(matches!(fixture.worker.commit_run(original).await, Err(StoreError::RequestConflict)));
        let leases: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM lease")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(leases, 0);
        let span: i64 = query_scalar(
            "SELECT CAST(seq - commit_first_seq AS SIGNED) FROM journal WHERE type = 'wait.started'",
        )
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(span, 3, "step, model, dispatch and wait share one commit");
    }).await;
}

struct InboxPark {
    claim: ColdClaim,
    lease: LeaseToken,
    before: RunVersion,
    block_id: String,
    deadline: f64,
    reply: String,
    rows: [RunCommitRow; 4],
}

impl InboxPark {
    async fn prepare(fixture: &mut Fixture, index: usize) -> Self {
        let claim = ColdClaim::prepare(fixture, index).await;
        let outcome = claim.claim(&fixture.worker, PRODUCT.product_id, RunWriteGuard::unrestricted())
            .await.unwrap();
        let ClaimedRun::Opened { run, .. } = &outcome else { panic!("inbox fixture must start") };
        let before = run.snapshot.version;
        let lease = claim.assert_started(fixture, outcome).await;
        let block_id = format!("b-{index:032x}");
        let deadline = fixture.worker.block_clock().await.unwrap() + 600.0;
        let reply = format!("Waiting in session {index}.");
        let rows = [
            row(RunRowKind::StepStarted, "step-wait", json!({})),
            delivery_model(&reply, json!([{"id": "call-w", "name": "WaitMailbox", "arguments": {}}])),
            row(RunRowKind::ToolDispatched, "dispatch-w", json!({
                "call_id": "call-w", "arguments": {}, "allow_basis": {},
            })),
            BlockStart::Wait(WaitStart::Inbox { deadline }).row(&block_id, "call-w").unwrap(),
        ];
        Self { claim, lease, before, block_id, deadline, reply, rows }
    }

    fn request(&self) -> RunCommit<'_> {
        RunCommit {
            product_id: PRODUCT.product_id, session_id: &self.claim.session, agent_id: AGENT,
            run_id: &self.claim.run_id, lease: &self.lease, expected: self.before, rows: &self.rows,
        }
    }

    async fn timeline(&self, fixture: &Fixture, from: RunVersion, to: RunVersion) -> Value {
        use anywhere_engine_store::store::observe::{ObserveTarget, docs::{CommittedDocsStore, DocsDelivery}};

        let scope = ObserveTarget { session_id: &self.claim.session, agent_id: AGENT };
        let from = i64::try_from(from.revision).unwrap();
        let to = i64::try_from(to.revision).unwrap();
        let docs = fixture.peer.committed_docs(PRODUCT.product_id, scope, from, to).await.unwrap();
        let DocsDelivery::Send(frame) = docs.delivery_after(docs.scope(), from, to).unwrap() else {
            panic!("expected committed timeline updates");
        };
        frame.to_json()["timeline"].clone()
    }

    async fn assert_parked(&self, fixture: &mut Fixture, outcome: RunCommitOutcome) {
        use anywhere_engine_store::store::{BlockEnd, CommittedToolState, WaitEnd, WaitResult};

        let RunCommitOutcome::Committed { previous, version, delta, lease_remaining_seconds, .. } = outcome
        else { panic!("inbox wait must commit") };
        assert_eq!(previous, self.before);
        assert_eq!(version, RunVersion { journal_seq: previous.journal_seq + 4, revision: previous.revision + 1 });
        assert_eq!(delta.first_seq.get(), previous.journal_seq + 1);
        assert_eq!(lease_remaining_seconds, None);
        assert!(!delta.session_became_idle);
        self.claim.assert_lease(fixture, None).await;

        let request = self.request();
        let original = fixture.peer.confirm_run_releasing_lease(request).await.unwrap().unwrap();
        assert_eq!(original.version, version);
        assert_eq!(original.first_seq, delta.first_seq);
        assert_eq!(original.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
        assert!(matches!(fixture.worker.commit_run_releasing_lease(request).await,
            Ok(RunCommitOutcome::AlreadyCommitted { receipt }) if receipt == original));
        assert!(matches!(fixture.peer.confirm_run_commit(request).await, Err(StoreError::RequestConflict)));
        assert!(matches!(fixture.worker.commit_run(request).await, Err(StoreError::RequestConflict)));
        self.claim.assert_lease(fixture, None).await;

        let timeline = self.timeline(fixture, previous, version).await;
        let [reply, tool] = timeline.as_array().unwrap().as_slice() else {
            panic!("expected a model reply and one merged tool card: {timeline}");
        };
        assert_eq!(reply["payload"]["content"], self.reply);
        assert_eq!(tool["entry_key"], "tool:call-w");
        assert_eq!(tool["seq"], previous.journal_seq + 2);
        assert_eq!(tool["last_seq"], version.journal_seq);
        assert_eq!(tool["payload"]["name"], "WaitMailbox");
        let wait = &tool["payload"]["wait_request"];
        assert_eq!(wait["block_id"], self.block_id);
        assert_eq!(wait["awaiting"], "inbox");
        assert_eq!(wait["deadline"].as_f64(), Some(self.deadline));
        assert!(tool["payload"].get("wait_result").is_none());

        let (_, admitted) = fixture.peer.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: request.session_id, agent_id: "",
            request_id: "wake-wait", body: "Wake the parked run", title: None,
            config: &declaration(), metadata: None,
        }).await.unwrap();
        assert!(matches!(admitted.admission, MessageAdmission::Delivered(_)));
        let resumed = fixture.peer.resolve_inbox_wait(PRODUCT.product_id, request.session_id, AGENT)
            .await.unwrap().expect("the incoming message resolves the wait");
        assert!(resumed.wake);
        assert_eq!(resumed.version.journal_seq, version.journal_seq + 1);
        assert!(fixture.peer.resolve_inbox_wait(PRODUCT.product_id, request.session_id, AGENT)
            .await.unwrap().is_none());

        let resolved_timeline = self.timeline(fixture, version, resumed.version).await;
        let [resolved] = resolved_timeline.as_array().unwrap().as_slice() else {
            panic!("the wait result updates only the original tool card: {resolved_timeline}");
        };
        assert_eq!(resolved["entry_key"], tool["entry_key"]);
        assert_eq!(resolved["seq"], tool["seq"]);
        assert_eq!(resolved["last_seq"], resumed.version.journal_seq);
        assert_eq!(resolved["payload"]["wait_request"], *wait);
        assert_eq!(resolved["payload"]["wait_result"]["outcome"], "resolved");

        let ClaimedRun::Opened { grant, run } = fixture.peer.claim_run_with_boundary(
            PRODUCT.product_id, request.session_id, AGENT, "replacement", "successor",
            false, RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("the resolved wait must be recoverable") };
        assert_ne!(grant.token, self.lease);
        assert_eq!(run.kind, OpenedRunKind::Resumed);
        assert_eq!(run.run_id, self.claim.run_id);
        assert_eq!(run.snapshot.version, resumed.version);
        let open = run.snapshot.open_step.unwrap();
        assert_eq!(open.reply.unwrap()["content"], self.reply);
        let [tool] = open.tools.as_slice() else { panic!("expected one recovered tool") };
        assert_eq!(tool.call_id, "call-w");
        assert!(tool.dispatch.is_some());
        let CommittedToolState::Blocked { block } = &tool.state else {
            panic!("recovery must retain the dispatched inbox wait");
        };
        assert_eq!(block.block_id, self.block_id);
        assert_eq!(block.started_seq, version.journal_seq);
        assert_eq!(block.end, Some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::Inbox))));
    }
}

// @proves C-02 C-03 L-04 L-05 R-06
#[tokio::test]
async fn concurrent_inbox_parks_share_one_transaction_and_recover_independently() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let first = InboxPark::prepare(&mut fixture, 1).await;
        let second = InboxPark::prepare(&mut fixture, 2).await;
        assert_ne!(first.claim.session, second.claim.session);
        let before = statement_counts(&mut fixture.inspect).await;
        let watermarks = history_watermarks(&mut fixture.inspect).await;
        let (a, b) = tokio::join!(
            fixture.worker.commit_run_releasing_lease(first.request()),
            fixture.worker.commit_run_releasing_lease(second.request()),
        );
        let summary = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        let history = history_counts(&history_since(&mut fixture.inspect, &watermarks).await);
        assert_eq!(history, summary, "history agrees with the per-thread summary");
        first.assert_parked(&mut fixture, a.unwrap()).await;
        second.assert_parked(&mut fixture, b.unwrap()).await;
        assert_eq!((summary.begin, summary.commit, summary.rollback), (1, 1, 0),
            "both inbox parks must use one transaction: {summary:?}");
        eprintln!("two inbox parks: {summary:?}");
        assert!((1..=8).contains(&summary.execute), "combined inbox park: {summary:?}");
    }).await;
}

// @proves C-02 C-03 L-04 L-05
#[tokio::test]
async fn concurrent_inbox_parks_reject_only_the_stale_lease() {
    with_mysql_workers(NonZeroU32::new(2).unwrap(), async |mut fixture| {
        let lost = InboxPark::prepare(&mut fixture, 1).await;
        let healthy = InboxPark::prepare(&mut fixture, 2).await;
        let session = &lost.claim.session;
        assert!(fixture.peer.release_lease(session, AGENT, &lost.lease).await.unwrap());
        let replacement = fixture.peer.acquire_lease(session, AGENT, "successor")
            .await.unwrap().unwrap().token;
        let (rejected, committed) = tokio::join!(biased;
            fixture.worker.commit_run_releasing_lease(lost.request()),
            fixture.worker.commit_run_releasing_lease(healthy.request()),
        );
        assert!(matches!(rejected, Err(StoreError::LeaseDenied)), "{rejected:?}");
        assert!(fixture.peer.confirm_run_releasing_lease(lost.request()).await.unwrap().is_none());
        lost.claim.assert_lease(&mut fixture, Some((&replacement, "successor"))).await;
        let snapshot = fixture.peer.read_run_snapshot(session, AGENT, &lost.claim.run_id, &replacement)
            .await.unwrap();
        assert_eq!(snapshot.version, lost.before);
        assert!(snapshot.open_step.is_none());
        healthy.assert_parked(&mut fixture, committed.unwrap()).await;
    }).await;
}

fn journal_count_sql() -> &'static str {
    "SELECT CAST(COUNT(*) AS SIGNED) FROM journal"
}

async fn journal_rows(inspect: &mut MySqlConnection) -> i64 {
    query_scalar(journal_count_sql()).fetch_one(inspect).await.unwrap()
}

async fn wait_until(inspect: &mut MySqlConnection, statement: &str, label: &str) {
    tokio::time::timeout(BUDGET, async {
        loop {
            let ready: bool = query_scalar(statement).fetch_one(&mut *inspect).await.unwrap();
            if ready {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label}"));
}

/// The named lock is the sha256 the provider builds. Length prefixes are
/// 8-byte big-endian, and the database name follows the same case rule as the engine.
const NAMED_LOCK_SQL: &str = "SELECT LOWER(SHA2(CONCAT(
    CAST('anywhere-engine.mysql' AS BINARY), UNHEX('00'),
    UNHEX(LPAD(HEX(LENGTH(CAST('session' AS BINARY))), 16, '0')), CAST('session' AS BINARY),
    UNHEX(LPAD(HEX(LENGTH(names.dbn)), 16, '0')), names.dbn,
    UNHEX(LPAD(HEX(LENGTH(CAST(? AS BINARY))), 16, '0')), CAST(? AS BINARY)
), 256))
FROM (SELECT CAST(CASE WHEN @@lower_case_table_names = 0 THEN DATABASE()
                       ELSE LOWER(DATABASE()) END AS BINARY) AS dbn) AS names";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_run_without_a_main_row_takes_the_named_lock() {
    with_mysql(async |mut fixture| {
        fixture.send("initial").await;
        let lease = fixture.lease().await;
        let before = journal_rows(&mut fixture.inspect).await;
        query(
            "UPDATE view_agent SET journal_head = NULL, last_input_at = NULL, parent_agent_id = 'hidden'
             WHERE session_id = ? AND agent_id = ?",
        )
        .bind(&fixture.session)
        .bind(AGENT)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        let name: String = query_scalar(NAMED_LOCK_SQL)
            .bind(&fixture.session)
            .bind(&fixture.session)
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        let granted: i64 = query_scalar("SELECT CAST(GET_LOCK(?, 0) AS SIGNED)")
            .bind(&name)
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(granted, 1, "the fixture must hold the session named lock");
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let opening = tokio::spawn(async move { worker.open_run(&session, AGENT, RUN, &lease).await });
        wait_until(
            &mut fixture.inspect,
            "SELECT EXISTS (
                SELECT 1 FROM performance_schema.metadata_locks AS ml
                JOIN performance_schema.threads AS t ON t.THREAD_ID = ml.OWNER_THREAD_ID
                WHERE t.PROCESSLIST_DB = DATABASE() AND ml.OBJECT_TYPE = 'USER LEVEL LOCK'
                  AND ml.LOCK_STATUS = 'PENDING')",
            "open_run must wait for the named session lock when the main row is gone",
        )
        .await;
        let released: i64 = query_scalar("SELECT CAST(RELEASE_LOCK(?) AS SIGNED)")
            .bind(&name)
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert_eq!(released, 1);
        assert!(opening.await.unwrap().is_err(), "no main row: the fallback must not start a run");
        assert_eq!(journal_rows(&mut fixture.inspect).await, before);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_run_refuses_a_lease_that_expires_while_the_session_row_is_locked() {
    with_mysql(async |mut fixture| {
        fixture.send("initial").await;
        let lease = fixture.lease().await;
        let before = journal_rows(&mut fixture.inspect).await;
        fixture.inspect.execute(raw_sql("START TRANSACTION")).await.unwrap();
        let locked: i64 = query_scalar(
            "SELECT CAST(1 AS SIGNED) FROM view_agent WHERE main_session_id = ? FOR UPDATE",
        )
        .bind(&fixture.session)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(locked, 1);
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let opening = tokio::spawn(async move { worker.open_run(&session, AGENT, RUN, &lease).await });
        wait_until(
            &mut fixture.inspect,
            "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                JOIN performance_schema.data_locks AS l
                  ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
            "open_run must wait for the session row",
        )
        .await;
        // The guard statement is already waiting, so its NOW() is fixed. Move the
        // deadline into that window; the clock statement after the lock is what refuses.
        query("UPDATE lease SET expires_at = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 0.2E0")
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        wait_until(
            &mut fixture.inspect,
            "SELECT expires_at <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) FROM lease",
            "the lease must expire before the session row is released",
        )
        .await;
        fixture.inspect.execute(raw_sql("COMMIT")).await.unwrap();
        assert!(matches!(opening.await.unwrap(), Err(StoreError::LeaseDenied)));
        assert_eq!(journal_rows(&mut fixture.inspect).await, before, "an expired claim writes nothing");
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbox_wait_does_not_end_when_the_input_is_removed_while_the_session_row_is_locked() {
    with_mysql(async |mut fixture| {
        fixture.send("initial").await;
        let lease = fixture.lease().await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let proposals = json!([{"id": "mail", "name": "Read", "arguments": {"path": "original"}}]);
        let model_rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": proposals},
            })),
        ];
        let RunCommitOutcome::Committed { version, .. } = fixture
            .worker
            .commit_run(fixture.commit(&lease, opened.snapshot.version, &model_rows))
            .await
            .unwrap()
        else { panic!("the model step must commit") };
        let deadline = fixture.worker.block_clock().await.unwrap() + 600.0;
        let waiting_rows = [
            row(RunRowKind::ToolDispatched, "dispatch-mail", json!({
                "call_id": "mail", "arguments": {"path": "original"}, "allow_basis": {},
            })),
            BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap(),
        ];
        fixture.worker.commit_run(fixture.commit(&lease, version, &waiting_rows)).await.unwrap();
        assert_eq!(
            fixture.worker.suspend_run(BlockRun {
                session_id: &fixture.session, agent_id: AGENT, run_id: RUN, lease: &lease,
            }).await.unwrap(),
            SuspendOutcome::Parked,
        );
        fixture.send("while-waiting").await;
        fixture.inspect.execute(raw_sql("START TRANSACTION")).await.unwrap();
        let locked: i64 = query_scalar(
            "SELECT CAST(1 AS SIGNED) FROM view_agent WHERE main_session_id = ? FOR UPDATE",
        )
        .bind(&fixture.session)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(locked, 1);
        let peer = fixture.peer.clone();
        let session = fixture.session.clone();
        let resolving = tokio::spawn(async move {
            peer.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT).await
        });
        wait_until(
            &mut fixture.inspect,
            "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                JOIN performance_schema.data_locks AS l
                  ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
            "the wait resolution must queue on the session row",
        )
        .await;
        // The public withdraw also takes this row, so it would queue behind the
        // waiter. Delete the pending input in the transaction that already holds
        // the row, then release: the waiter is the next one to read.
        query("DELETE FROM inbox WHERE session_id = ?")
            .bind(&fixture.session)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        fixture.inspect.execute(raw_sql("COMMIT")).await.unwrap();
        assert!(resolving.await.unwrap().unwrap().is_none(), "a withdrawn input does not end the wait");
        let ended: i64 = query_scalar(
            "SELECT CAST(COUNT(*) AS SIGNED) FROM journal WHERE session_id = ? AND type = 'wait.ended'",
        )
        .bind(&fixture.session)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(ended, 0);
    }).await;
}

const SESSION_ROW_WAITER: &str = "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
    JOIN performance_schema.data_locks AS l
      ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
    WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')";

fn fence_waiters_at_least(count: i64) -> String {
    format!(
        "SELECT (SELECT CAST(COUNT(DISTINCT w.REQUESTING_THREAD_ID) AS SIGNED)
                 FROM performance_schema.data_lock_waits AS w
                 JOIN performance_schema.data_locks AS l
                   ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                 WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent'
                   AND l.INDEX_NAME = 'view_agent_session_fence') >= {count}"
    )
}

async fn lock_session_fence(inspect: &mut MySqlConnection, session: &str) {
    inspect.execute(raw_sql("START TRANSACTION")).await.unwrap();
    let locked: i64 = query_scalar(
        "SELECT CAST(1 AS SIGNED) FROM view_agent FORCE INDEX (view_agent_session_fence)
         WHERE main_session_id = ? FOR UPDATE",
    )
    .bind(session)
    .fetch_one(&mut *inspect)
    .await
    .unwrap();
    assert_eq!(locked, 1, "the fixture must hold the session row");
}

async fn insert_archive_block(inspect: &mut MySqlConnection, session: &str) {
    query("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at) VALUES (?, ?, ?, 1)")
        .bind(PRODUCT.product_id)
        .bind(session)
        .bind(AGENT)
        .execute(&mut *inspect)
        .await
        .unwrap();
}

async fn park_inbox_wait(fixture: &mut Fixture) -> LeaseToken {
    fixture.send("initial").await;
    let lease = fixture.lease().await;
    let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease).await.unwrap().unwrap();
    let proposals = json!([{"id": "mail", "name": "Read", "arguments": {"path": "original"}}]);
    let model_rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "", "tool_calls": proposals},
        })),
    ];
    let RunCommitOutcome::Committed { version, .. } = fixture
        .worker
        .commit_run(fixture.commit(&lease, opened.snapshot.version, &model_rows))
        .await
        .unwrap()
    else { panic!("the model step must commit") };
    let deadline = fixture.worker.block_clock().await.unwrap() + 600.0;
    let waiting_rows = [
        row(RunRowKind::ToolDispatched, "dispatch-mail", json!({
            "call_id": "mail", "arguments": {"path": "original"}, "allow_basis": {},
        })),
        BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap(),
    ];
    fixture.worker.commit_run(fixture.commit(&lease, version, &waiting_rows)).await.unwrap();
    assert_eq!(
        fixture.worker.suspend_run(BlockRun {
            session_id: &fixture.session, agent_id: AGENT, run_id: RUN, lease: &lease,
        }).await.unwrap(),
        SuspendOutcome::Parked,
    );
    fixture.send("while-waiting").await;
    lease
}

async fn pending_user_messages(inspect: &mut MySqlConnection, session: &str) -> i64 {
    query_scalar(
        "SELECT CAST(COUNT(*) AS SIGNED) FROM inbox WHERE session_id = ? AND kind = 'user_message'",
    )
    .bind(session)
    .fetch_one(&mut *inspect)
    .await
    .unwrap()
}

async fn fence_waiter_threads(inspect: &mut MySqlConnection) -> Vec<u64> {
    query_scalar(
        "SELECT DISTINCT w.REQUESTING_THREAD_ID
         FROM performance_schema.data_lock_waits AS w
         JOIN performance_schema.data_locks AS l
           ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
         WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent'
           AND l.INDEX_NAME = 'view_agent_session_fence'
           AND w.REQUESTING_THREAD_ID IS NOT NULL",
    )
    .fetch_all(&mut *inspect)
    .await
    .unwrap()
}

/// The guard statement is already waiting, so its non-locking archive read is fixed.
/// The block is inserted by the transaction that holds the row, then committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_run_returns_archived_when_a_block_lands_while_the_session_row_is_locked() {
    with_mysql(async |mut fixture| {
        fixture.send("initial").await;
        let lease = fixture.lease().await;
        let before = journal_rows(&mut fixture.inspect).await;
        lock_session_fence(&mut fixture.inspect, &fixture.session).await;
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let opening = tokio::spawn(async move { worker.open_run(&session, AGENT, RUN, &lease).await });
        wait_until(&mut fixture.inspect, SESSION_ROW_WAITER, "open_run must wait for the session row").await;
        insert_archive_block(&mut fixture.inspect, &fixture.session).await;
        fixture.inspect.execute(raw_sql("COMMIT")).await.unwrap();
        let result = opening.await.unwrap();
        assert!(
            matches!(result, Err(StoreError::SessionArchived)),
            "a block committed while the claim waited must archive it: {result:?}",
        );
        assert_eq!(journal_rows(&mut fixture.inspect).await, before, "an archived claim writes nothing");
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbox_wait_returns_archived_when_a_block_lands_while_the_session_row_is_locked() {
    with_mysql(async |mut fixture| {
        let _lease = park_inbox_wait(&mut fixture).await;
        let before = journal_rows(&mut fixture.inspect).await;
        lock_session_fence(&mut fixture.inspect, &fixture.session).await;
        let peer = fixture.peer.clone();
        let session = fixture.session.clone();
        let resolving = tokio::spawn(async move {
            peer.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT).await
        });
        wait_until(
            &mut fixture.inspect,
            SESSION_ROW_WAITER,
            "the wait resolution must queue on the session row",
        )
        .await;
        insert_archive_block(&mut fixture.inspect, &fixture.session).await;
        fixture.inspect.execute(raw_sql("COMMIT")).await.unwrap();
        let result = resolving.await.unwrap();
        assert!(
            matches!(result, Err(StoreError::SessionArchived)),
            "a block committed while the wait resolution queued must archive it: {result:?}",
        );
        assert_eq!(journal_rows(&mut fixture.inspect).await, before, "an archived wait resolution writes nothing");
    }).await;
}

/// Admission locks `view_agent_session_fence` first. Claim queues on that same
/// index and runs only after admission commits, so the queued input is already
/// visible when the run starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admission_queued_ahead_of_claim_is_consumed_by_that_claim() {
    with_mysql(async |mut fixture| {
        fixture.send("seed").await;
        let lease = fixture.lease().await;
        lock_session_fence(&mut fixture.inspect, &fixture.session).await;
        let peer = fixture.peer.clone();
        let session = fixture.session.clone();
        let admitting = tokio::spawn(async move {
            let config = declaration();
            peer.submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session,
                agent_id: "",
                request_id: "queued",
                body: "queued",
                title: Some("queued"),
                config: &config,
                metadata: None,
            })
            .await
        });
        let admission_waiting = fence_waiters_at_least(1);
        let both_waiting = fence_waiters_at_least(2);
        wait_until(&mut fixture.inspect, &admission_waiting, "admission must wait on view_agent_session_fence").await;
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let opening = tokio::spawn(async move { worker.open_run(&session, AGENT, RUN, &lease).await });
        wait_until(&mut fixture.inspect, &both_waiting, "claim must queue behind admission on view_agent_session_fence").await;
        fixture.inspect.execute(raw_sql("COMMIT")).await.unwrap();
        let (agent, scheduled) = admitting.await.unwrap().unwrap();
        assert_eq!(agent, AGENT);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)), "{:?}", scheduled.admission);
        let opened = opening.await.unwrap().unwrap().expect("the queued claim starts");
        assert_eq!(opened.kind, OpenedRunKind::Started);
        assert_eq!(
            pending_user_messages(&mut fixture.inspect, &fixture.session).await,
            0,
            "admission held the fence first, so the claim consumes the queued input too",
        );
    }).await;
}

/// Same fence queue. Ending the wait does not consume inbox rows, so order is
/// which of the two waiting threads commits first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admission_queued_ahead_of_inbox_wait_commits_first() {
    with_mysql(async |mut fixture| {
        let _lease = park_inbox_wait(&mut fixture).await;
        let since: u64 = query_scalar(
            "SELECT CAST(COALESCE(MAX(TIMER_END), 0) AS UNSIGNED)
             FROM performance_schema.events_statements_history_long",
        )
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        lock_session_fence(&mut fixture.inspect, &fixture.session).await;
        let peer = fixture.peer.clone();
        let session = fixture.session.clone();
        let admitting = tokio::spawn(async move {
            let config = declaration();
            peer.submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session,
                agent_id: "",
                request_id: "queued-during",
                body: "queued-during",
                title: Some("queued-during"),
                config: &config,
                metadata: None,
            })
            .await
        });
        let admission_waiting = fence_waiters_at_least(1);
        let both_waiting = fence_waiters_at_least(2);
        wait_until(&mut fixture.inspect, &admission_waiting, "admission must wait on view_agent_session_fence").await;
        let admission_threads = fence_waiter_threads(&mut fixture.inspect).await;
        assert_eq!(admission_threads.len(), 1, "one admission waiter: {admission_threads:?}");
        let admission_thread = admission_threads[0];
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let resolving = tokio::spawn(async move {
            worker.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT).await
        });
        wait_until(
            &mut fixture.inspect,
            &both_waiting,
            "inbox resolution must queue behind admission on view_agent_session_fence",
        )
        .await;
        let queued = fence_waiter_threads(&mut fixture.inspect).await;
        assert!(
            queued.contains(&admission_thread) && queued.len() == 2,
            "both waiters stay on the fence: {queued:?} admission={admission_thread}",
        );
        fixture.inspect.execute(raw_sql("COMMIT")).await.unwrap();
        let (agent, scheduled) = admitting.await.unwrap().unwrap();
        assert_eq!(agent, AGENT);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)), "{:?}", scheduled.admission);
        assert!(resolving.await.unwrap().unwrap().is_some(), "the waiting input still ends the wait");
        let first: u64 = query_scalar(
            "SELECT h.THREAD_ID
             FROM performance_schema.events_statements_history_long AS h
             WHERE h.EVENT_NAME = 'statement/sql/commit' AND h.TIMER_END > ?
               AND h.THREAD_ID IN (?, ?)
             ORDER BY h.TIMER_END
             LIMIT 1",
        )
        .bind(since)
        .bind(queued[0])
        .bind(queued[1])
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(first, admission_thread, "admission queued first, so it commits before the wait resolution");
    }).await;
}

// @proves A-06 O-03 O-06
#[tokio::test]
async fn concurrent_results_for_expired_waits_with_valid_claims_only_reach_inbox() {
    with_mysql(async |mut fixture| {
        let (a, _, _) = parked_return(&mut fixture, 1).await;
        let (b, _, _) = parked_return(&mut fixture, 2).await;
        let held = query("UPDATE delivery_outbox SET claim_until = claim_until + 1800 WHERE claim_token IS NOT NULL")
            .execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(held.rows_affected(), 2);
        fixture.inspect.execute(raw_sql(
            "CREATE TRIGGER expire_wait_only AFTER INSERT ON inbox_receipt FOR EACH ROW
             SET @anywhere_test_clock_offset_s = 900",
        )).await.unwrap();
        let start = statement_counts(&mut fixture.inspect).await;
        let (one, two) = tokio::join!(fixture.worker.apply_delivery(&a.claim, "node"), fixture.worker.apply_delivery(&b.claim, "node"));
        let counts = counts_since(&start, &statement_counts(&mut fixture.inspect).await);
        assert_eq!((counts.begin, counts.commit, counts.rollback), (1, 1, 0));
        for (delivery, result) in [(a, one), (b, two)] {
            let DeliveryEffect::Applied { inbox: Some(inbox), .. } = result.unwrap()
                else { panic!("valid reservation should reach inbox but not resolve an expired wait") };
            assert!(matches!(inbox.admission, MessageAdmission::Delivered(_)));
            assert!(fixture.worker.resolve_inbox_wait(PRODUCT.product_id, &delivery.session, AGENT)
                .await.unwrap().is_none());
            let state: (i64, i64, i64) = query_as(
                "SELECT (SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox WHERE delivery_id=?),
                        (SELECT CAST(COUNT(*) AS SIGNED) FROM journal WHERE session_id=? AND type='wait.ended'),
                        (SELECT CAST(COUNT(*) AS SIGNED) FROM inbox WHERE session_id=? AND agent_id=?)",
            ).bind(&delivery.claim.delivery_id).bind(&delivery.session).bind(&delivery.session).bind(AGENT)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(state, (0, 0, 1));
        }
    }).await;
}

// @proves A-06 O-03 SV-10
#[tokio::test]
async fn concurrent_results_for_child_and_main_use_their_own_session_heads() {
    use anywhere_engine_store::store::{ChildConfigUpdate, ChildResume};
    with_mysql(async |mut fixture| {
        let (waiting, version, _) = parked_return(&mut fixture, 11).await;
        let pending = PendingChildStart::prepare(&mut fixture, 12, Vec::new()).await;
        let outcome = pending.claim(&fixture.peer).await.unwrap();
        let ClaimedRun::Opened { run, .. } = &outcome else { panic!("child not opened") };
        let child_before = run.snapshot.version;
        let lease = pending.assert_started(&mut fixture, outcome).await;
        let child = &pending.child;
        let deadline = fixture.peer.block_clock().await.unwrap() + 600.0;
        let wait = [
            row(RunRowKind::StepStarted, "start-child-wait", json!({})),
            delivery_model("", json!([{"id":"wait-here","name":"WaitMailbox","arguments":{}}])),
            row(RunRowKind::ToolDispatched, "dispatch-child-wait", json!({"call_id":"wait-here","arguments":{},"allow_basis":{}})),
            BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-00000000000000000000000000000077", "wait-here").unwrap(),
        ];
        let child_parked = delivery_commit_version(fixture.peer.commit_run_releasing_lease(RunCommit {
            product_id: PRODUCT.product_id, session_id: &child.session, agent_id: &child.child,
            run_id: CHILD_START_RUN, lease: &lease, expected: child_before, rows: &wait,
        }).await.unwrap());
        let parent = fixture.peer.read_run_snapshot(&child.session, AGENT, RUN, &child.parent_lease).await.unwrap();
        let end = [
            row(RunRowKind::ToolEnded, "dispatch-closed", json!({"call_id":child.parent_call_id,"outcome":"completed",
                "message":{"role":"tool","tool_call_id":child.parent_call_id,"content":child.child}})),
            row(RunRowKind::StepEnded, "end-parent-dispatch", json!({"outcome":"completed"})),
        ];
        let request = RunCommit { product_id: PRODUCT.product_id, session_id: &child.session, agent_id: AGENT,
            run_id: RUN, lease: &child.parent_lease, expected: parent.version, rows: &end };
        let expected = delivery_commit_version(fixture.peer.commit_run(request).await.unwrap());
        let resume = ToolDeliveryAction::Resume(ChildResume {
            child_agent_id: child.child.clone(), title: "followup".into(), body: "extra".into(),
            update: ChildConfigUpdate { changed: Default::default(), removed: Vec::new(), workspace_fallback: None },
            permission: ChildPermission::Inherit,
        });
        let rows = [row(RunRowKind::StepStarted, "start-followup", json!({})),
            row(RunRowKind::ModelCall, "followup-proposal", json!({"outcome":"completed","attempts":1,"retries":[],
                "message":{"role":"assistant","content":"","tool_calls":[{"id":"resume","name":"SendSubagentMessage","arguments":{}}]}})),
            row(RunRowKind::ToolDispatched,"followup",json!({"call_id":"resume","arguments":{},"allow_basis":{}}))];
        let committed = delivery_commit_version(fixture.peer.commit_run_with_delivery(
            RunCommit { expected, rows: &rows, ..request }, ToolDelivery { dispatch_source_key: "followup", action: &resume },
            RunWriteGuard::unrestricted()).await.unwrap());
        let id = delivery_id_for(&child.session, AGENT, committed.journal_seq, DeliveryKind::Resume);
        let claim = fixture.peer.claim_delivery(&id).await.unwrap().unwrap();
        let (head, _, _, _) = child.parent_position(&mut fixture).await;
        assert!(head > child_parked.journal_seq as i64);
        let before = statement_counts(&mut fixture.inspect).await;
        let (one, two) = tokio::join!(fixture.worker.apply_delivery(&claim, "node"),fixture.worker.apply_delivery(&waiting.claim, "node"));
        let costs = counts_since(&before, &statement_counts(&mut fixture.inspect).await);
        assert_eq!((costs.commit, costs.rollback), (1,0));
        assert!(matches!(one.unwrap(), DeliveryEffect::Applied { inbox: Some(_), .. }));
        assert!(matches!(two.unwrap(), DeliveryEffect::Applied { inbox: Some(_), .. }));
        let resumed = fixture.peer.resolve_inbox_wait(PRODUCT.product_id, &child.session, &child.child)
            .await.unwrap().expect("child was not resumed");
        assert!(resumed.wake);
        assert_eq!(resumed.agent_id, child.child);
        assert_eq!(resumed.version.journal_seq, head as u64 + 1);
        let parent_resume = fixture.peer.resolve_inbox_wait(PRODUCT.product_id, &waiting.session, AGENT)
            .await.unwrap().expect("parent was not resumed");
        assert!(parent_resume.wake);
        assert_eq!(parent_resume.agent_id, AGENT);
        assert_eq!(parent_resume.version.journal_seq, version.journal_seq + 1);
        let count: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM journal WHERE product_id=? AND session_id=? AND agent_id=? AND type='wait.ended' AND seq=?")
            .bind(PRODUCT.product_id).bind(&child.session).bind(&child.child).bind(head+1).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(count, 1);
    }).await;
}

// @proves O-03 O-06
// W15. A claim names its row's route, selected by the claiming statement. The
// route equals what the outbox row says, and a forged route is refused field
// by field: nothing is applied and the genuine claim still applies it once.
#[tokio::test]
async fn a_claim_carries_its_route_and_a_forged_route_is_refused() {
    use anywhere_engine_store::store::CrossAgentDeliveryStore;
    with_mysql(async |mut fixture| {
        // Two sessions each dispatch a child; nothing is claimed yet, so the
        // pump's reservation is what hands out the claims under test.
        let batches = [ChildDispatchBatch::prepare(&fixture, 21).await, ChildDispatchBatch::prepare(&fixture, 22).await];
        for batch in &batches {
            delivery_commit_version(batch.submit(&fixture.worker).await.unwrap());
        }
        let worker = fixture.worker.clone();
        let boundary = worker.delivery_scan_boundary().await.unwrap();
        let page = worker.delivery_page(boundary, None, 4).await.unwrap();
        assert_eq!(page.len(), 2, "both dispatched children are due");
        let claims: Vec<_> = batches.iter().map(|batch| {
            let (_, claim) = page.iter().find(|(candidate, _)| candidate.session_id == batch.session)
                .unwrap_or_else(|| panic!("no reserved claim for {}", batch.session));
            claim.as_ref().expect("the page owns its reservation")
        }).collect();
        for (claim, batch) in claims.iter().zip(&batches) {
            assert_eq!(claim.delivery_id, batch.delivery_id());
            let stored: (String, String, i64, String) = query_as(
                "SELECT product_id COLLATE utf8mb4_0900_ai_ci, session_id COLLATE utf8mb4_0900_ai_ci,
                        recorded_seq, claim_token COLLATE utf8mb4_0900_ai_ci FROM delivery_outbox
                 WHERE delivery_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                   AND CAST(delivery_id AS BINARY) = CAST(? AS BINARY)",
            ).bind(&claim.delivery_id).bind(&claim.delivery_id).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(
                (claim.route.product_id.as_str(), claim.route.session_id.as_str(), claim.route.recorded_seq, claim.token.as_str()),
                (stored.0.as_str(), stored.1.as_str(), stored.2, stored.3.as_str())
            );
            assert_eq!(claim.route.product_id, PRODUCT.product_id);
            assert_eq!(claim.route.session_id, batch.session);
            assert_ne!(claims[0].route.recorded_seq, claims[1].route.recorded_seq);
        }
        // A live reservation is not claimed twice by delivery id.
        assert!(fixture.peer.claim_delivery(&claims[0].delivery_id).await.unwrap().is_none());

        // Each route field is checked on its own; the other two stay true.
        let claim = claims[1];
        let mut seq = claim.clone();
        seq.route.recorded_seq += 1;
        let mut product = claim.clone();
        product.route.product_id = "another-product".into();
        let mut session = claim.clone();
        session.route.session_id = batches[0].session.clone();
        let (a, b, c) = tokio::join!(biased;
            worker.apply_delivery(&seq, "forger"),
            worker.apply_delivery(&product, "forger"),
            worker.apply_delivery(&session, "forger"),
        );
        for (label, outcome) in [("recorded_seq", a), ("product_id", b), ("session_id", c)] {
            assert_eq!(outcome.unwrap(), DeliveryEffect::NotClaimed, "forged {label} must not apply");
        }
        for batch in &batches {
            let created: i64 = query_scalar(
                "SELECT CAST(COUNT(*) AS SIGNED) FROM view_agent
                 WHERE product_id = ? AND session_id = ? AND agent_id = ? AND creation_state = 'created'",
            ).bind(PRODUCT.product_id).bind(&batch.session).bind(&batch.child)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(created, 0, "a forged route created no child in {}", batch.session);
            let inbox: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM inbox WHERE session_id = ? AND agent_id = ?")
                .bind(&batch.session).bind(&batch.child)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(inbox, 0, "a forged route delivered nothing in {}", batch.session);
        }
        let left: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(left, 2, "both deliveries stay in the outbox");

        // The genuine claims still own their rows and apply each child once.
        for (batch, claim) in batches.iter().zip(&claims) {
            let DeliveryEffect::Applied { agent_id, inbox: Some(inbox), .. } =
                worker.apply_delivery(claim, "delivery-node").await.unwrap()
            else { panic!("the genuine claim applies") };
            assert_eq!(agent_id, batch.child);
            assert!(matches!(inbox.admission, MessageAdmission::Delivered(_)));
            let created: i64 = query_scalar(
                "SELECT CAST(COUNT(*) AS SIGNED) FROM view_agent
                 WHERE product_id = ? AND session_id = ? AND agent_id = ? AND creation_state = 'created'",
            ).bind(PRODUCT.product_id).bind(&batch.session).bind(&batch.child)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(created, 1);
            assert_eq!(worker.apply_delivery(claim, "again").await.unwrap(), DeliveryEffect::NotClaimed);
        }
        let left: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(left, 0);
    }).await;
}
