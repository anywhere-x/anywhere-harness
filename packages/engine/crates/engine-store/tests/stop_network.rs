#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider},
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, ChildConfigUpdate,
        ChildDispatch, ChildPermission, ChildResume, CreateSessionWithBackground, CreationBackground,
        MessageAdmission, ScheduledAdmissionStore,
        CrossAgentDeliveryStore, DeliveryEffect, DeliveryKind,
        LeaseStatus, LeaseStore, LeaseToken, NewSession, PreparedUserMessage, ProductSource,
        ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, QueueSubagentStop, RunVersion, RunWriteGuard, SessionAdmission, StopAgent,
        StopOutcome,
        StopPartialOutput, StopStore, StoreError, ToolDelivery, ToolDeliveryAction,
        child_agent_id_for, delivery_id_for,
        observe::{
            DEFAULT_SUBAGENT_PAGE, DebugJournalStore, JournalWindow, ObserveAuthorization, ObserveStore, ObserveTarget,
            SessionHistoryRead, SessionObservationTarget, docs::CommittedDocsStore,
        },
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
use sqlx_postgres::{PgConnectOptions, PgConnection};

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration. `extra` adds top-level declaration keys on top of it.
fn declaration_with(extra: Value) -> Map<String, Value> {
    let mut declaration = json!({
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
    declaration
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().cloned().unwrap_or_default());
    declaration.as_object().unwrap().clone()
}

fn declaration() -> Map<String, Value> {
    declaration_with(json!({}))
}

const AGENT: &str = "m";
const FIRST_RUN: &str = "original";
const PARENT_DISPATCH_RUN: &str = "parent-dispatch";
const BUDGET: Duration = Duration::from_secs(10);
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "test-product",
    product_auth_version: 3,
    product_key_version: 2,
    expires_at: f64::MAX,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_stops_an_active_run_atomically() {
    postgres_contract(Contract::Stop).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_followup_model_delta() {
    postgres_contract(Contract::FollowupModel).await;
}

#[tokio::test]
async fn postgres_creates_and_replays_a_session_without_reading_the_journal() {
    postgres_contract(Contract::CreateSession).await;
}

#[tokio::test]
async fn postgres_replays_child_creation_without_reading_the_journal() {
    postgres_contract(Contract::CreateChild).await;
}

#[tokio::test]
async fn postgres_cold_subagent_history_keeps_directory_reads_bounded() {
    postgres_contract(Contract::SubagentDirectory).await;
}

async fn postgres_contract(contract: Contract) {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("set ANYWHERE_TEST_POSTGRES_URL for database contract tests")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let options = options.disable_statement_logging();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let database = namespace(&nonce);

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &database).await;
    let result = tokio::spawn(async move {
        let mut observer = Observer::Postgres(PgConnection::connect_with(&scoped).await.unwrap());
        if !matches!(contract, Contract::FollowupModel) {
            observer.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await;
        }
        let first = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        contract.run(&first, &second, observer).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_stops_an_active_run_atomically() {
    mysql_contract(Contract::Stop).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_followup_model_delta() {
    mysql_contract(Contract::FollowupModel).await;
}

#[tokio::test]
async fn mysql_creates_and_replays_a_session_without_reading_the_journal() {
    mysql_contract(Contract::CreateSession).await;
}

#[tokio::test]
async fn mysql_replays_child_creation_without_reading_the_journal() {
    mysql_contract(Contract::CreateChild).await;
}

#[tokio::test]
async fn mysql_cold_subagent_history_keeps_directory_reads_bounded() {
    mysql_contract(Contract::SubagentDirectory).await;
}

async fn mysql_contract(contract: Contract) {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set ANYWHERE_TEST_MYSQL_URL for database contract tests")
        .parse()
        .expect("invalid MySQL test connection configuration");
    let options = options.disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String =
        query_scalar("SELECT CAST(HEX(RANDOM_BYTES(16)) AS CHAR CHARACTER SET utf8mb4)")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    let database = namespace(&nonce);
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        let first = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let observer = Observer::Mysql(MySqlConnection::connect_with(&scoped).await.unwrap());
        contract.run(&first, &second, observer).await;
    })
    .await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

enum Contract {
    Stop,
    FollowupModel,
    CreateSession,
    CreateChild,
    SubagentDirectory,
}

impl Contract {
    async fn run<S>(self, first: &S, second: &S, observer: Observer)
    where
        S: ScheduledAdmissionStore + ArchiveStore + CreateSessionWithBackground + LeaseStore + RunIntakeStore
            + RunCommitStore + StopStore + CrossAgentDeliveryStore + ObserveStore + DebugJournalStore + CommittedDocsStore,
    {
        match self {
            Self::Stop => stop_contract(first, second, observer).await,
            Self::FollowupModel => followup_model_contract(first, second, observer).await,
            Self::CreateSession => create_session_contract(first, second, observer).await,
            Self::CreateChild => create_child_contract(first, second, observer).await,
            Self::SubagentDirectory => {
                let mut observer = observer;
                Box::pin(subagent_directory_contract(first, second, &mut observer)).await;
                Box::pin(subagent_directory_write_contract(first, second, &mut observer)).await;
            }
        }
    }
}

// @proves V-26
async fn create_session_contract<S>(first: &S, peer: &S, mut observer: Observer)
where
    S: ArchiveStore + CreateSessionWithBackground + ObserveStore + DebugJournalStore,
{
    observer.seed().await;
    let request = NewSession {
        product: PRODUCT,
        request_id: "create-once",
        main_agent_id: AGENT,
        metadata: None,
    };
    let background = || {
        CreationBackground::new(vec![json!({"role": "user", "content": "Original background"})])
            .unwrap()
    };
    let before = observer.journal_reads().await;
    let SessionAdmission::Created(original) =
        first.create_session_current(request, background()).await.unwrap()
    else {
        panic!("expected a new session");
    };
    let target = ArchiveTarget { product: PRODUCT, session_id: &original };
    let archive = || ArchiveSession {
        target,
        retention_seconds: 120.0,
        close_active: false,
        holder: "archive-node",
    };
    for phase in ["hot", "archived", "restored"] {
        let before = match phase {
            "hot" => before,
            "archived" => {
                first.archive_current(archive(), "archive-before-restore").await.unwrap();
                observer.journal_reads().await
            }
            _ => {
                first.restore_current(target, "restore-creation").await.unwrap();
                observer.journal_reads().await
            }
        };
        assert_eq!(
            peer.create_session_current(request, background()).await.unwrap(),
            SessionAdmission::AlreadyExists(original.clone()),
            "{phase} retry"
        );
        assert!(matches!(
            peer.create_session_current(request, CreationBackground::default()).await,
            Err(StoreError::RequestConflict)
        ), "{phase} conflicting retry");
        assert_eq!(observer.journal_reads().await, before, "{phase} creation journal reads");
    }

    first.archive_current(archive(), "archive-before-delete").await.unwrap();
    first.delete_current(target, true).await.unwrap();
    let before = observer.journal_reads().await;
    let SessionAdmission::Created(renewed) =
        peer.create_session_current(request, background()).await.unwrap()
    else {
        panic!("a permanently deleted session may be created again");
    };
    assert_ne!(renewed, original);
    let after = observer.journal_reads().await;
    assert_eq!(after, before, "recreating a permanently deleted session reads no journal");
    let page = first.journal(
        PRODUCT,
        ObserveTarget { session_id: &renewed, agent_id: AGENT },
        JournalWindow { limit: 1, before_seq: None },
    ).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert!(observer.journal_reads().await > after, "the fixture must count Debug journal reads");
}

// @proves SV-10 V-20 V-26
async fn subagent_directory_contract(
    writer: &impl CreateSessionWithBackground,
    reader: &(impl ObserveStore + DebugJournalStore + CommittedDocsStore),
    observer: &mut Observer,
) {
    observer.seed().await;
    let SessionAdmission::Created(session) = writer.create_session_current(NewSession {
        product: PRODUCT,
        request_id: "directory-read",
        main_agent_id: AGENT,
        metadata: None,
    }, CreationBackground::default()).await.unwrap() else {
        panic!("expected a fresh session");
    };
    observer.seed_active_child(&session).await;

    let mut runs = Vec::new();
    let mut previous_count = 0;
    for cold_children in [72, 1072] {
        observer.seed_cold_children(&session, previous_count, cold_children).await;
        previous_count = cold_children;
        let journal_before = observer.journal_reads().await;
        let before = observer.directory_read_work().await;
        let target = SessionObservationTarget { session_id: &session, agent_id: None };
        let SessionHistoryRead::Page { page, .. } = reader
            .session_observation_history(PRODUCT, target, 20, 3, None).await.unwrap()
        else { panic!("expected an opening page") };
        let after_open = observer.directory_read_work().await;
        let opening = page.opening.unwrap();
        assert_eq!(opening.subagents.items.len(), DEFAULT_SUBAGENT_PAGE + 1);
        assert_eq!(opening.subagents.items.last().unwrap().agent_id, "z-active");

        let page = reader.session_subagents(PRODUCT, &session, 5, opening.subagents_after)
            .await.unwrap().unwrap();
        let after_page = observer.directory_read_work().await;
        let ids: Vec<_> = page.items.iter().map(|row| row.agent_id.as_str()).collect();
        assert_eq!(ids, ["child-0064", "child-0065", "child-0066", "child-0067", "child-0068"]);
        assert!(page.after.is_some());

        let target = ObserveTarget { session_id: &session, agent_id: AGENT };
        let batch = reader.committed_docs(PRODUCT.product_id, target, 1, 2)
            .await.unwrap().encode().unwrap();
        let after_update = observer.directory_read_work().await;
        let update: Value = serde_json::from_slice(&batch).unwrap();
        let [child] = update["docs"]["subagents"].as_array().unwrap().as_slice()
            else { panic!("expected exactly one changed child") };
        assert_eq!(child["item"]["agent_id"], "z-active");
        assert_eq!(observer.journal_reads().await, journal_before);
        runs.push(([
            after_open - before,
            after_page - after_open,
            after_update - after_page,
        ], batch.len()));
    }

    let (short, short_bytes) = runs[0];
    let (long, long_bytes) = runs[1];
    let (metric, allowance) = match observer {
        // Page splits may add an index level as the fixture grows.
        Observer::Postgres(_) => ("PostgreSQL buffer accesses", 8),
        Observer::Mysql(_) => ("MySQL index and table row reads", 0),
    };
    eprintln!("{metric} on view_agent for opening, page and changes, short {short:?}, long {long:?}");
    assert_eq!(short_bytes, long_bytes, "unrelated rows cannot change the update size");
    for (before, after) in short.into_iter().zip(long) {
        assert!(before > 0 && after > 0, "{metric} must observe each directory read");
        assert!(after <= before + allowance, "{metric} grew with cold history: {short:?} -> {long:?}");
    }

    let before_debug = observer.journal_reads().await;
    let debug = reader.journal(PRODUCT, ObserveTarget { session_id: &session, agent_id: AGENT },
        JournalWindow { limit: 1, before_seq: None }).await.unwrap();
    assert_eq!(debug.items.len(), 1);
    assert!(observer.journal_reads().await > before_debug, "the fixture must count Debug journal reads");
}

async fn subagent_directory_write_contract<S>(writer: &S, reader: &S, observer: &mut Observer)
where
    S: ScheduledAdmissionStore + CreateSessionWithBackground + LeaseStore + RunIntakeStore
        + RunCommitStore + CrossAgentDeliveryStore + ObserveStore + CommittedDocsStore,
{
    observer.record_directory_updates().await;
    let mut counts = Vec::new();
    for (request_id, cold_children) in [("directory-write-short", 72), ("directory-write-long", 1072)] {
        let SessionAdmission::Created(session) = writer.create_session_current(NewSession {
            product: PRODUCT, request_id, main_agent_id: AGENT, metadata: None,
        }, CreationBackground::default()).await.unwrap() else { panic!("expected a fresh session") };
        let (child, _, lease) = Box::pin(start_child(writer, &session, FIRST_RUN, Map::new())).await;
        observer.seed_cold_children(&session, 0, cold_children).await;
        let snapshot = writer.read_run_snapshot(&session, &child, FIRST_RUN, &lease).await.unwrap();
        let target = ObserveTarget { session_id: &session, agent_id: AGENT };
        let auth = ObserveAuthorization::Request(PRODUCT);
        let from = reader.observation_watermark(auth, target).await.unwrap();
        let message = json!({"role":"assistant", "content":"Child finished", "tool_calls":[]});
        let closing = [
            row(RunRowKind::StepStarted, "child-start", json!({})),
            row(RunRowKind::ModelCall, "child-model", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message": message,
            })),
            row(RunRowKind::StepEnded, "child-step-end", json!({"outcome":"completed"})),
            row(RunRowKind::RunEnded, "child-run-end", json!({
                "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
            })),
        ];
        observer.execute("DELETE FROM fixture_directory_updates").await;
        let before_journal = observer.journal_reads().await;
        fresh(writer.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: FIRST_RUN, lease: &lease, expected: snapshot.version, rows: &closing,
        }).await.unwrap());
        let writes = observer.directory_updates().await;
        assert!(writes.iter().all(|agent| agent == AGENT || agent == &child),
            "settlement must leave sibling directory rows untouched");
        let parent_writes = writes.iter().filter(|agent| agent.as_str() == AGENT).count();
        let child_writes = writes.len() - parent_writes;
        eprintln!("{cold_children} cold children: {parent_writes} parent and {child_writes} child view_agent updates");
        assert!((1..=2).contains(&parent_writes));
        assert!((1..=3).contains(&child_writes));
        counts.push((parent_writes, child_writes));

        let to = reader.observation_watermark(auth, target).await.unwrap();
        assert_eq!(to, from + 1);
        let batch = reader.committed_docs(PRODUCT.product_id, target, from, to).await.unwrap();
        let update: Value = serde_json::from_slice(&batch.encode().unwrap()).unwrap();
        let [changed] = update["docs"]["subagents"].as_array().unwrap().as_slice()
            else { panic!("expected the completed child as the sole directory change") };
        assert_eq!(changed["item"]["agent_id"], child.as_str());
        assert_eq!(changed["item"]["last_outcome"], "completed");
        assert_eq!(changed["item"]["result_preview"], "Child finished");
        assert_eq!(observer.journal_reads().await, before_journal);
    }
    assert_eq!(counts[0], counts[1], "cold history must not increase directory writes");
}

fn namespace(nonce: &str) -> String {
    assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    format!("contract_stop_{}", nonce.to_ascii_lowercase())
}

enum Observer {
    Postgres(PgConnection),
    Mysql(MySqlConnection),
}

impl Observer {
    async fn execute(&mut self, sql: &str) {
        match self {
            Self::Postgres(conn) => {
                query(sql).execute(conn).await.unwrap();
            }
            Self::Mysql(conn) => {
                conn.execute(raw_sql(sql)).await.unwrap();
            }
        }
    }

    async fn seed(&mut self) {
        self.execute("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
             VALUES ('test-product', 'fixture', 'fixture', '2026-01-01T00:00:00Z', 3, 2),
                    ('other-product', 'fixture', 'fixture', '2026-01-01T00:00:00Z', 3, 2)").await;
    }

    async fn seed_active_child(&mut self, session: &str) {
        let columns = "product_id, session_id, agent_id, parent_agent_id, parent_call_id,
                       definition_name, creation_state, status, run_id, folded_through,
                       rev, agent_rev, inbox_rev, subagent_change_rev";
        match self {
            Self::Postgres(conn) => {
                query(&format!("INSERT INTO view_agent ({columns})
                    VALUES ($1, $2, 'z-active', $3, 'active-call', 'reader',
                            'created', 'running', 'active-run', 1, 2, 2, 0, 2)"))
                    .bind(PRODUCT.product_id).bind(session).bind(AGENT)
                    .execute(&mut *conn).await.unwrap();
                query("UPDATE view_agent SET rev = 2 WHERE product_id = $1 AND session_id = $2 AND agent_id = $3")
                    .bind(PRODUCT.product_id).bind(session).bind(AGENT)
                    .execute(conn).await.unwrap();
            }
            Self::Mysql(conn) => {
                query(&format!("INSERT INTO view_agent ({columns})
                    VALUES (?, ?, 'z-active', ?, 'active-call', 'reader',
                            'created', 'running', 'active-run', 1, 2, 2, 0, 2)"))
                    .bind(PRODUCT.product_id).bind(session).bind(AGENT)
                    .execute(&mut *conn).await.unwrap();
                query("UPDATE view_agent SET rev = 2 WHERE product_id = ? AND session_id = ? AND agent_id = ?")
                    .bind(PRODUCT.product_id).bind(session).bind(AGENT)
                    .execute(conn).await.unwrap();
            }
        }
    }

    async fn seed_cold_children(&mut self, session: &str, first: i32, count: i32) {
        let columns = "product_id, session_id, agent_id, parent_agent_id, parent_call_id,
                       definition_name, creation_state, status, last_outcome, folded_through,
                       rev, agent_rev, inbox_rev, subagent_change_rev";
        let fixed = "'reader', 'created', 'idle', 'completed', 1, 1, 1, 0, 1";
        let written = match self {
            Self::Postgres(conn) => query(&format!("INSERT INTO view_agent ({columns})
                SELECT $1, $2, 'child-' || lpad(i::text, 4, '0'), $3, 'call-' || lpad(i::text, 4, '0'),
                       {fixed}
                FROM generate_series($4::int, $5::int - 1) AS numbers(i)"))
                .bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(first).bind(count)
                .execute(conn).await.unwrap().rows_affected(),
            Self::Mysql(conn) => {
                let numbers = serde_json::to_string(&(first..count).collect::<Vec<_>>()).unwrap();
                query(&format!("INSERT INTO view_agent ({columns})
                    SELECT ?, ?, concat('child-', lpad(i, 4, '0')), ?, concat('call-', lpad(i, 4, '0')),
                           {fixed}
                    FROM JSON_TABLE(?, '$[*]' COLUMNS (i INT PATH '$')) AS numbers"))
                    .bind(PRODUCT.product_id).bind(session).bind(AGENT).bind(numbers)
                    .execute(conn).await.unwrap().rows_affected()
            }
        };
        assert_eq!(written, u64::try_from(count - first).unwrap());
        self.execute(match self {
            Self::Postgres(_) => "ANALYZE view_agent",
            Self::Mysql(_) => "ANALYZE TABLE view_agent",
        }).await;
    }

    async fn directory_read_work(&mut self) -> u64 {
        match self {
            // Table I/O lives in this database. It is not the server-wide
            // statement cache, so another test cannot evict or reset it.
            Self::Postgres(conn) => pg_statement_counts::monotonic_total(
                conn,
                "stop_directory_buffers",
                "shared_blks_hit + shared_blks_read",
                r"query ~* '^\s*(select|with)\s.+(from|join)\s+(only\s+)?view_agent\M'",
            ).await,
            Self::Mysql(conn) => query_scalar(
                "SELECT CAST(COALESCE(SUM(COUNT_READ), 0) AS UNSIGNED)
                 FROM performance_schema.table_io_waits_summary_by_index_usage
                 WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_agent'",
            ).fetch_one(conn).await.unwrap(),
        }
    }

    async fn record_directory_updates(&mut self) {
        self.execute("CREATE TABLE fixture_directory_updates (agent_id VARCHAR(255) NOT NULL)").await;
        if matches!(self, Self::Postgres(_)) {
            self.execute("CREATE FUNCTION fixture_record_directory_update() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO fixture_directory_updates VALUES (NEW.agent_id); RETURN NEW; END; $$").await;
        }
        self.execute(match self {
            Self::Postgres(_) => "CREATE TRIGGER fixture_record_directory_update AFTER UPDATE ON view_agent
                FOR EACH ROW EXECUTE FUNCTION fixture_record_directory_update()",
            Self::Mysql(_) => "CREATE TRIGGER fixture_record_directory_update AFTER UPDATE ON view_agent
                FOR EACH ROW INSERT INTO fixture_directory_updates VALUES (NEW.agent_id)",
        }).await;
    }

    async fn directory_updates(&mut self) -> Vec<String> {
        match self {
            Self::Postgres(conn) => query_scalar("SELECT agent_id FROM fixture_directory_updates")
                .fetch_all(conn).await.unwrap(),
            Self::Mysql(conn) => query_scalar("SELECT agent_id FROM fixture_directory_updates")
                .fetch_all(conn).await.unwrap(),
        }
    }

    async fn journal_reads(&mut self) -> u64 {
        match self {
            Self::Postgres(conn) => pg_statement_counts::monotonic_total(
                conn,
                "stop_journal_calls",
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

    async fn remember_child_creation(&mut self, id: &str) {
        let copied = match self {
            Self::Postgres(conn) => query(
                "CREATE TEMPORARY TABLE original_create AS SELECT * FROM delivery_outbox WHERE delivery_id = $1",
            ).bind(id).execute(conn).await.unwrap().rows_affected(),
            Self::Mysql(conn) => query(
                "CREATE TEMPORARY TABLE original_create AS SELECT * FROM delivery_outbox WHERE delivery_id = ?",
            ).bind(id).execute(conn).await.unwrap().rows_affected(),
        };
        assert_eq!(copied, 1);
    }

    async fn requeue_child_creation_with_changed_background(&mut self) {
        let (sequence, changed) = match self {
            Self::Postgres(_) => ("", "jsonb_set(content::jsonb, '{data,dispatch,background,0,content}', to_jsonb('different'::text))::text"),
            Self::Mysql(_) => ("recorded_seq,", "JSON_SET(content, '$.data.dispatch.background[0].content', 'different')"),
        };
        self.execute(&format!(
            "INSERT INTO delivery_outbox ({sequence} delivery_id, session_id, source_agent, target_agent,
                kind, content, source_principal, recorded_at, next_attempt_at, product_id)
             SELECT {sequence} delivery_id, session_id, source_agent, target_agent, kind, {changed},
                source_principal, recorded_at, next_attempt_at, product_id FROM original_create",
        )).await;
    }

    async fn remember_stop(&mut self, id: &str) {
        let copied = match self {
            Self::Postgres(conn) => query(
                "CREATE TEMPORARY TABLE original_stop AS SELECT * FROM delivery_outbox WHERE delivery_id = $1",
            ).bind(id).execute(conn).await.unwrap().rows_affected(),
            Self::Mysql(conn) => query(
                "CREATE TEMPORARY TABLE original_stop AS SELECT * FROM delivery_outbox WHERE delivery_id = ?",
            ).bind(id).execute(conn).await.unwrap().rows_affected(),
        };
        assert_eq!(copied, 1);
    }

    async fn requeue_stop_with_another_run(&mut self) {
        let (columns, sequence, content) = match self {
            Self::Postgres(_) => ("", "", "jsonb_set(content::jsonb, '{data,run_id}', '\"another-run\"')::text"),
            Self::Mysql(_) => ("recorded_seq,", "recorded_seq,", "JSON_SET(content, '$.data.run_id', 'another-run')"),
        };
        self.execute(&format!(
            "INSERT INTO delivery_outbox ({columns} delivery_id, session_id, source_agent, target_agent,
                kind, content, source_principal, recorded_at, next_attempt_at, product_id)
             SELECT {sequence} delivery_id, session_id, source_agent, target_agent,
                kind, {content}, source_principal, recorded_at, next_attempt_at, product_id
             FROM original_stop",
        )).await;
    }

    async fn restore_stop_run(&mut self, id: &str) {
        let result = match self {
            Self::Postgres(conn) => query(
                "UPDATE delivery_outbox SET content = (SELECT content FROM original_stop) WHERE delivery_id = $1",
            ).bind(id).execute(conn).await.unwrap().rows_affected(),
            Self::Mysql(conn) => query(
                "UPDATE delivery_outbox SET content = (SELECT content FROM original_stop) WHERE delivery_id = ?",
            ).bind(id).execute(conn).await.unwrap().rows_affected(),
        };
        assert_eq!(result, 1, "the conflicting delivery must remain in the outbox");
    }

    async fn reject_terminal(&mut self) {
        self.execute(
            "ALTER TABLE journal ADD CONSTRAINT stop_fixture_fail CHECK (type <> 'run.ended')",
        )
        .await;
    }

    async fn allow_terminal(&mut self) {
        let sql = match self {
            Self::Postgres(_) => "ALTER TABLE journal DROP CONSTRAINT stop_fixture_fail",
            Self::Mysql(_) => "ALTER TABLE journal DROP CHECK stop_fixture_fail",
        };
        self.execute(sql).await;
    }

    async fn child_facts(&mut self, session: &str, child: &str) -> Vec<(String, Value)> {
        let rows: Vec<(String, String)> = match self {
            Self::Postgres(conn) => query_as(
                "SELECT type, content FROM journal WHERE session_id=$1 AND agent_id=$2
                 AND type IN ('model.call', 'run.ended') ORDER BY seq",
            ).bind(session).bind(child).fetch_all(conn).await.unwrap(),
            Self::Mysql(conn) => query_as(
                "SELECT type COLLATE utf8mb4_0900_ai_ci, content FROM journal WHERE session_id=? AND agent_id=?
                 AND type IN ('model.call', 'run.ended') ORDER BY seq",
            ).bind(session).bind(child).fetch_all(conn).await.unwrap(),
        };
        rows.into_iter().map(|(kind, raw)| (kind, serde_json::from_str(&raw).unwrap())).collect()
    }

    async fn child_inputs(&mut self, session: &str, child: &str) -> Vec<Value> {
        let rows: Vec<String> = match self {
            Self::Postgres(conn) => query_scalar(
                "SELECT content FROM journal WHERE session_id=$1 AND agent_id=$2
                 AND type='input.received' ORDER BY seq",
            ).bind(session).bind(child).fetch_all(conn).await.unwrap(),
            Self::Mysql(conn) => query_scalar(
                "SELECT content FROM journal WHERE session_id=? AND agent_id=?
                 AND type='input.received' ORDER BY seq",
            ).bind(session).bind(child).fetch_all(conn).await.unwrap(),
        };
        rows.into_iter().map(|raw| serde_json::from_str(&raw).unwrap()).collect()
    }

    async fn closure_since(&mut self, seq: u64) -> Vec<(String, Value)> {
        let after = i64::try_from(seq).unwrap();
        let rows: Vec<(String, String)> = match self {
            Self::Postgres(conn) => query_as("SELECT type, content FROM journal WHERE seq > $1 ORDER BY seq")
                .bind(after).fetch_all(conn).await.unwrap(),
            Self::Mysql(conn) => query_as("SELECT type COLLATE utf8mb4_0900_ai_ci, content FROM journal WHERE seq > ? ORDER BY seq")
                .bind(after).fetch_all(conn).await.unwrap(),
        };
        rows.into_iter()
            .map(|(kind, raw)| (kind, serde_json::from_str(&raw).unwrap()))
            .collect()
    }
}

async fn stop_contract<S>(first: &S, second: &S, mut observer: Observer)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore + StopStore + CrossAgentDeliveryStore + ObserveStore + DebugJournalStore,
{
    observer.seed().await;
    // Keep only the current scenario's database futures in the test state.
    // In debug builds their inline poll frames can exhaust the Tokio worker stack.
    let session = Box::pin(stop_main_contract(first, second, &mut observer)).await;
    Box::pin(child_stop_contract(first, second, &mut observer, &session)).await;
    Box::pin(delivered_stop_contract(first, second, &mut observer)).await;
}

async fn stop_main_contract<S>(first: &S, second: &S, observer: &mut Observer) -> String
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore + StopStore,
{
    let SessionAdmission::Created(session) = first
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
        panic!("new namespace should have no sessions")
    };
    let request = StopAgent {
        product: PRODUCT,
        session_id: &session,
        agent_id: AGENT,
        holder: "stopper",
    };
    assert_eq!(second.stop_agent(request).await.unwrap(), StopOutcome::Idle);
    admit(first, &session, "initial").await;
    let lease = first
        .acquire_lease(&session, AGENT, "first-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    assert_eq!(second.stop_agent(request).await.unwrap(), StopOutcome::Idle);
    let initial = first
        .open_run(&session, AGENT, FIRST_RUN, &lease)
        .await
        .unwrap()
        .unwrap();

    for product in [
        ProductSource {
            product_auth_version: 2,
            ..PRODUCT
        },
        ProductSource {
            product_key_version: 1,
            ..PRODUCT
        },
        ProductSource {
            expires_at: 0.0,
            ..PRODUCT
        },
    ] {
        assert!(matches!(
            second.stop_agent(StopAgent { product, ..request }).await,
            Err(StoreError::UnverifiedProduct)
        ));
    }
    assert!(matches!(
        second
            .stop_agent(StopAgent {
                product: ProductSource {
                    product_id: "other-product",
                    ..PRODUCT
                },
                ..request
            })
            .await,
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        second
            .stop_agent(StopAgent {
                agent_id: "missing",
                ..request
            })
            .await,
        Err(StoreError::AgentNotFound)
    ));
    assert!(
        observer
            .closure_since(initial.snapshot.version.journal_seq)
            .await
            .is_empty()
    );

    // The persisted tool identity fits the MySQL column. Its accompanying answer
    // contains a JSON-escaped NUL outside the tool declaration.
    let pending = "pending".repeat(27);
    let model = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "attempts": 1, "retries": [], "outcome": "completed", "message": {
                    "role": "assistant", "content": "fixture\0answer", "tool_calls": [
                        {"id": pending, "name": "not-handed-out", "arguments": {"fixture": "opaque\0argument"}},
                        {"id": "sent", "name": "handed-out", "arguments": {}},
                        {"id": "finished", "name": "settled", "arguments": {}},
                    ],
                },
            }),
        ),
    ];
    let step = fresh(
        first
            .commit_run(commit(&session, &lease, initial.snapshot.version, &model))
            .await
            .unwrap(),
    );
    let tools = [
        dispatch("sent"),
        dispatch("finished"),
        tool_result("finished"),
    ];
    let last = fresh(
        first
            .commit_run(commit(&session, &lease, step, &tools))
            .await
            .unwrap(),
    );
    admit(second, &session, "queued-next").await;

    observer.reject_terminal().await;
    assert!(second.stop_agent(request).await.is_err());
    assert!(observer.closure_since(last.journal_seq).await.is_empty());
    assert!(matches!(
        first.lease_status(&session, AGENT, &lease).await.unwrap(),
        LeaseStatus::Held { .. }
    ));
    let still_running = first
        .open_run(&session, AGENT, "unused", &lease)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_running.run_id, FIRST_RUN);
    let open = still_running.snapshot.open_step.unwrap();
    assert_eq!(open.completed_tools.len(), 1);
    assert_eq!(open.completed_tools[0]["tool_call_id"], "finished");
    observer.allow_terminal().await;

    let (one, two) = tokio::join!(first.stop_agent(request), second.stop_agent(request));
    let version = match (one.unwrap(), two.unwrap()) {
        (
            StopOutcome::Accepted {
                run_id,
                version,
                wake: true,
                result_delivery_queued: false,
                session_became_idle: true,
            },
            StopOutcome::Idle,
        )
        | (
            StopOutcome::Idle,
            StopOutcome::Accepted {
                run_id,
                version,
                wake: true,
                result_delivery_queued: false,
                session_became_idle: true,
            },
        ) => {
            assert_eq!(run_id, FIRST_RUN);
            version
        }
        outcomes => panic!("stopping peers disagreed: {outcomes:?}"),
    };
    assert_eq!(
        version,
        RunVersion {
            journal_seq: last.journal_seq + 4,
            revision: last.revision + 2
        }
    );
    let closure = observer.closure_since(last.journal_seq).await;
    assert_eq!(
        closure
            .iter()
            .map(|(kind, _)| kind.as_str())
            .collect::<Vec<_>>(),
        ["tool.ended", "tool.ended", "step.ended", "run.ended"]
    );
    for ((_, fact), (id, name, outcome)) in closure.iter().zip([
        (pending.as_str(), "not-handed-out", "not_started"),
        ("sent", "handed-out", "unknown"),
    ]) {
        assert_eq!(fact["call_id"], id);
        assert_eq!(fact["outcome"], "interrupted");
        assert_eq!(fact["interruption"], outcome);
        assert_eq!(fact["stopped_by"], "user");
        assert_eq!(fact["message"]["tool_name"], name);
        assert_eq!(fact["message"]["system_reminders"][0]["by"], "user");
    }
    assert_eq!(closure[2].1["outcome"], "interrupted");
    let terminal = &closure[3].1;
    assert_eq!(terminal["outcome"], "interrupted");
    assert_eq!(terminal["stop_reason"]["kind"], "user_stopped");
    assert_eq!(terminal["message"]["kind"], "run_interrupted");
    assert_eq!(terminal["message"]["by"], "user");

    let competing = [row(
        RunRowKind::RunEnded,
        "worker-terminal",
        terminal.clone(),
    )];
    let competing = commit(&session, &lease, last, &competing);
    assert_eq!(
        first.confirm_terminal_commit(competing).await.unwrap(),
        None
    );
    assert!(matches!(
        first.commit_run(competing).await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        first
            .commit_run(commit(&session, &lease, last, &[tool_result("sent")]))
            .await,
        Err(StoreError::LeaseDenied)
    ));

    let current = second
        .acquire_lease(&session, AGENT, "next-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let next = second
        .open_run(&session, AGENT, "next", &current)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.run_id, "next");
    assert!(next.snapshot.open_step.is_none());
    assert_eq!(
        next.snapshot
            .context
            .iter()
            .filter(|msg| msg["kind"] == "run_interrupted")
            .count(),
        1
    );
    assert!(!first.release_lease(&session, AGENT, &lease).await.unwrap());
    assert!(matches!(
        first.commit_run(competing).await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        first
            .commit_run(RunCommit {
                lease: &current,
                expected: next.snapshot.version,
                ..competing
            })
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        second
            .lease_status(&session, AGENT, &current)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(
        second
            .release_lease(&session, AGENT, &current)
            .await
            .unwrap()
    );
    assert!(
        matches!(second.stop_agent(request).await.unwrap(), StopOutcome::Accepted { run_id, wake: false, .. } if run_id == "next")
    );
    session
}

async fn child_stop_contract<S>(first: &S, second: &S, observer: &mut Observer, session: &str)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore + StopStore + CrossAgentDeliveryStore,
{
    let (child, parent_lease, child_lease) = start_child(first, session, "child-ordinary-stop", Map::new()).await;
    let child_stop = StopAgent { product: PRODUCT, session_id: session, agent_id: &child, holder: "stopper" };
    observer.execute("ALTER TABLE delivery_outbox ADD CONSTRAINT stop_fixture_return CHECK (kind <> 'return_result')").await;
    assert!(second.stop_agent(child_stop).await.is_err());
    assert!(matches!(first.lease_status(session, &child, &child_lease).await.unwrap(), LeaseStatus::Held { .. }));
    let allow = match observer {
        Observer::Postgres(_) => "ALTER TABLE delivery_outbox DROP CONSTRAINT stop_fixture_return",
        Observer::Mysql(_) => "ALTER TABLE delivery_outbox DROP CHECK stop_fixture_return",
    };
    observer.execute(allow).await;
    let StopOutcome::Accepted { run_id, version, wake: false, result_delivery_queued: true, session_became_idle: false } = second.stop_agent(child_stop).await.unwrap() else {
        panic!("ordinary child stop must declare its committed result delivery")
    };
    assert_eq!(run_id, "child-ordinary-stop");
    assert_eq!(first.lease_status(session, &child, &child_lease).await.unwrap(), LeaseStatus::Lost);
    assert!(matches!(first.lease_status(session, AGENT, &parent_lease).await.unwrap(), LeaseStatus::Held { .. }));
    assert_eq!(second.stop_agent(child_stop).await.unwrap(), StopOutcome::Idle);
    let result = delivery_id_for(session, &child, version.journal_seq, DeliveryKind::ReturnResult);
    let boundary = first.delivery_scan_boundary().await.unwrap();
    let remaining = first.due_deliveries(boundary, None, 10).await.unwrap();
    assert_eq!(remaining.iter().map(|entry| &entry.delivery_id).collect::<Vec<_>>(), [&result]);
    let claim = first.claim_delivery(&result).await.unwrap().unwrap();
    first.apply_delivery(&claim, "pump").await.unwrap();
}

async fn start_child<S>(
    first: &S, session: &str, child_run: &str, initial_config: Map<String, Value>,
) -> (String, LeaseToken, LeaseToken)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore + CrossAgentDeliveryStore,
{
    let (child, parent_lease, id) = queue_child(first, session, initial_config).await;
    let claim = first.claim_delivery(&id).await.unwrap().unwrap();
    first.apply_delivery(&claim, "pump").await.unwrap();
    let child_lease = first.acquire_lease(session, &child, "child-worker").await.unwrap().unwrap().token;
    first.open_run(session, &child, child_run, &child_lease).await.unwrap().unwrap();
    (child, parent_lease, child_lease)
}

async fn queue_child<S>(
    first: &S, session: &str, initial_config: Map<String, Value>,
) -> (String, LeaseToken, String)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore,
{
    const CALL: &str = "ordinary-stop-dispatch";
    // `subagents[]` is a top-level declaration key; the dispatch below selects
    // the definition by name.
    let (located, scheduled) = first.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: session, agent_id: "",
        request_id: "dispatch-input", body: "dispatch a child", title: None,
        config: &declaration_with(json!({"subagents": [{"name": "reader"}]})), metadata: None,
    }).await.unwrap();
    assert_eq!(located, AGENT, "the main agent is located inside the write");
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)), "got {:?}", scheduled.admission);
    let parent_lease = first.acquire_lease(session, AGENT, "parent-worker").await.unwrap().unwrap().token;
    let parent = first.open_run(session, AGENT, PARENT_DISPATCH_RUN, &parent_lease).await.unwrap().unwrap();
    let rows = [
        row(RunRowKind::StepStarted, "child-dispatch-step", json!({})),
        row(RunRowKind::ModelCall, "child-dispatch-model", json!({
            "attempts":1, "retries":[], "outcome":"completed", "message":{
                "role":"assistant", "content":"", "tool_calls":[{"id":CALL,"name":"DispatchSubagent"}]
            }
        })),
        dispatch(CALL),
    ];
    let declaration = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(), agent_name: None, title: Some("Stopped task".into()), task: "work".into(),
        config: initial_config, permission: ChildPermission::Inherit,
        background: vec![json!({"role": "user", "content": "Original task background"})],
        workspaces: None,
    });
    let dispatched = fresh(first.commit_run_with_delivery(
        RunCommit { product_id: PRODUCT.product_id, session_id: session, agent_id: AGENT, run_id: PARENT_DISPATCH_RUN, lease: &parent_lease,
            expected: parent.snapshot.version, rows: &rows },
        ToolDelivery { dispatch_source_key: &rows[2].source_key, action: &declaration },
        RunWriteGuard::unrestricted(),
    ).await.unwrap());
    let id = delivery_id_for(session, AGENT, dispatched.journal_seq, DeliveryKind::CreateSubagent);
    (child_agent_id_for(session, CALL).unwrap(), parent_lease, id)
}

async fn create_child_contract<S>(first: &S, peer: &S, mut observer: Observer)
where
    S: ScheduledAdmissionStore + ArchiveStore + CreateSessionWithBackground + LeaseStore + RunIntakeStore
        + RunCommitStore + CrossAgentDeliveryStore + ObserveStore + DebugJournalStore,
{
    observer.seed().await;
    let SessionAdmission::Created(session) = first.create_session_current(NewSession {
        product: PRODUCT, request_id: "child-creation", main_agent_id: AGENT, metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("fresh session") };
    let (child, _, id) = queue_child(first, &session, Map::new()).await;
    observer.remember_child_creation(&id).await;
    let before = observer.journal_reads().await;
    let claim = peer.claim_delivery(&id).await.unwrap().unwrap();
    assert!(matches!(
        peer.apply_delivery(&claim, "pump").await.unwrap(),
        DeliveryEffect::Applied { agent_id, .. } if agent_id == child
    ));
    assert_eq!(observer.journal_reads().await, before, "first delivery reads no journal");

    let target = ArchiveTarget { product: PRODUCT, session_id: &session };
    for restored in [false, true] {
        if restored {
            first.archive_current(ArchiveSession {
                target, retention_seconds: 120.0, close_active: true, holder: "archive-node",
            }, "archive-child-creation").await.unwrap();
            first.restore_current(target, "restore-child-creation").await.unwrap();
        }
        observer.requeue_child_creation_with_changed_background().await;
        let claim = peer.claim_delivery(&id).await.unwrap().unwrap();
        let before = observer.journal_reads().await;
        let result = peer.apply_delivery(&claim, "pump").await;
        assert!(matches!(result, Err(StoreError::RequestConflict)), "{result:?}");
        assert_eq!(observer.journal_reads().await, before, "conflicting delivery reads no journal");
        let updated = match &mut observer {
            Observer::Postgres(conn) => query("UPDATE delivery_outbox
                SET content = (SELECT content FROM original_create) WHERE delivery_id = $1")
                .bind(&id).execute(conn).await.unwrap().rows_affected(),
            Observer::Mysql(conn) => query("UPDATE delivery_outbox
                SET content = (SELECT content FROM original_create) WHERE delivery_id = ?")
                .bind(&id).execute(conn).await.unwrap().rows_affected(),
        };
        assert_eq!(updated, 1, "the conflicting delivery remains in the outbox");
        assert!(matches!(
            peer.apply_delivery(&claim, "pump").await.unwrap(),
            DeliveryEffect::Applied { agent_id, .. } if agent_id == child
        ));
        assert_eq!(observer.journal_reads().await, before, "exact delivery reads no journal");
        assert!(peer.claim_delivery(&id).await.unwrap().is_none());
    }

    let before = observer.journal_reads().await;
    let page = first.journal(PRODUCT, ObserveTarget {session_id: &session, agent_id: &child},
        JournalWindow { limit: 100, before_seq: None }).await.unwrap();
    let page = page.into_json(&session, &child);
    assert_eq!(page["items"].as_array().unwrap().iter()
        .filter(|item| item["type"] == "session.created").count(), 1);
    assert!(observer.journal_reads().await > before, "the fixture must count Debug journal reads");
}

// Store-layer proof. The real model request and engine restart are exercised
// separately by the dispatch_subagent integration suite.
async fn followup_model_contract<S>(first: &S, second: &S, mut observer: Observer)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore + CrossAgentDeliveryStore,
{
    const CHILD_RUN: &str = "followup-child";
    const REPLACE: &str = "replace-model";
    const KEEP: &str = "keep-model";
    observer.seed().await;
    let SessionAdmission::Created(session) = first.create_session_current(NewSession { product: PRODUCT, request_id: "followup-model-delta", main_agent_id: AGENT, metadata: None }, CreationBackground::default()).await.unwrap() else { panic!("expected an isolated session") };

    let old = json!({
        "id":"old-id","name":"old-model","provider":"openai-responses",
        "base_url":"https://old.invalid/v1","temperature":0.2,
    });
    let replacement = json!({
        "id":"replacement-id","name":"replacement-model","provider":"openai-chat",
        "base_url":"https://replacement.invalid/v1",
    });
    let workspaces = json!({"active":"child","list":[{"id":"child","device":"fixture","path":"/fixture"}]});
    let initial = Map::from_iter([
        ("model".into(), old.clone()),
        ("workspaces".into(), workspaces.clone()),
        ("system_prompt".into(), json!("initial")),
    ]);
    let (child, parent_lease, child_lease) = start_child(first, &session, CHILD_RUN, initial.clone()).await;
    let child_head = first.read_run_snapshot(&session, &child, CHILD_RUN, &child_lease).await.unwrap();
    assert_eq!(child_head.config, initial);
    let open_child = [
        row(RunRowKind::StepStarted, "child-open-step", json!({})),
        row(RunRowKind::ModelCall, "child-open-model", json!({
            "attempts":1,"retries":[],"outcome":"completed","message":{
                "role":"assistant","content":"Work done with the old model","tool_calls":[]
            }
        })),
    ];
    first.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: &child, run_id: CHILD_RUN, lease: &child_lease,
        expected: child_head.version, rows: &open_child,
    }).await.unwrap();

    let parent_head = first.read_run_snapshot(&session, AGENT, PARENT_DISPATCH_RUN, &parent_lease).await.unwrap();
    let close_parent_dispatch = [
        tool_result("ordinary-stop-dispatch"),
        row(RunRowKind::StepEnded, "parent-dispatch-ended", json!({"outcome":"completed"})),
    ];
    let parent_between = fresh(first.commit_run(RunCommit {
        run_id: PARENT_DISPATCH_RUN,
        ..commit(&session, &parent_lease, parent_head.version, &close_parent_dispatch)
    }).await.unwrap());
    let prepare_followups = [
        row(RunRowKind::StepStarted, "parent-followup-step", json!({})),
        row(RunRowKind::ModelCall, "parent-followup-model", json!({
            "attempts":1,"retries":[],"outcome":"completed","message":{
                "role":"assistant","content":"","tool_calls":[
                    {"id":REPLACE,"name":"SendSubagentMessage"},
                    {"id":KEEP,"name":"SendSubagentMessage"}
                ]
            }
        })),
    ];
    let mut parent_version = fresh(first.commit_run(RunCommit {
        run_id: PARENT_DISPATCH_RUN,
        ..commit(&session, &parent_lease, parent_between, &prepare_followups)
    }).await.unwrap());
    let mut applied = Vec::new();
    for (call, changed) in [
        (REPLACE, Map::from_iter([("model".into(), replacement.clone())])),
        (KEEP, Map::from_iter([("system_prompt".into(), json!("later template"))])),
    ] {
        let action = ToolDeliveryAction::Resume(ChildResume {
            child_agent_id: child.clone(), title: call.into(), body: call.into(),
            update: ChildConfigUpdate { changed, removed: Vec::new(), workspace_fallback: None },
            permission: ChildPermission::Inherit,
        });
        let dispatch_rows = [dispatch(call)];
        let request = RunCommit {
            run_id: PARENT_DISPATCH_RUN,
            ..commit(&session, &parent_lease, parent_version, &dispatch_rows)
        };
        let delivery = ToolDelivery { dispatch_source_key: &dispatch_rows[0].source_key, action: &action };
        parent_version = fresh(first.commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted()).await.unwrap());
        let id = delivery_id_for(&session, AGENT, parent_version.journal_seq, DeliveryKind::Resume);
        let claim = second.claim_delivery(&id).await.unwrap().unwrap();
        assert!(matches!(second.apply_delivery(&claim, "followup-pump").await.unwrap(),
            DeliveryEffect::Applied { agent_id, inbox: Some(_), .. } if agent_id == child));
        assert_eq!(
            first
                .confirm_run_with_delivery(request, delivery)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(parent_version)
        );
        let RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt { version, .. },
        } = first
            .commit_run_with_delivery(request, delivery, RunWriteGuard::unrestricted())
            .await
            .unwrap()
        else {
            panic!("the resume batch replays exactly")
        };
        assert_eq!(version, parent_version);
        applied.push((id, claim));
    }

    let open = second.read_run_snapshot(&session, &child, CHILD_RUN, &child_lease).await.unwrap();
    assert!(open.open_step.is_some());
    assert_eq!(open.config, initial);
    assert!(matches!(second.intake_step(&session, &child, CHILD_RUN, &child_lease).await,
        Err(StoreError::RequestConflict)));
    assert_eq!(observer.child_inputs(&session, &child).await.len(), 1);
    first.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: &child, run_id: CHILD_RUN, lease: &child_lease, expected: open.version,
        rows: &[row(RunRowKind::StepEnded, "child-old-step-ended", json!({"outcome":"completed"}))],
    }).await.unwrap();

    let received = second.intake_step(&session, &child, CHILD_RUN, &child_lease).await.unwrap();
    assert_eq!(received.messages.iter().map(|message| message["content"].as_str().unwrap()).collect::<Vec<_>>(),
        [REPLACE, KEEP]);
    let effective = received.config.unwrap();
    assert_eq!(effective["model"], replacement);
    assert_eq!(effective["workspaces"], workspaces);
    assert_eq!(effective["system_prompt"], "later template");

    for (id, claim) in &applied {
        assert_eq!(first.apply_delivery(claim, "followup-pump").await.unwrap(), DeliveryEffect::NotClaimed);
        assert!(first.claim_delivery(id).await.unwrap().is_none());
    }
    let replay = first.intake_step(&session, &child, CHILD_RUN, &child_lease).await.unwrap();
    assert!(replay.messages.is_empty() && replay.config.is_none());
    assert_eq!(replay.version, received.version);
    let facts = observer.child_inputs(&session, &child).await;
    assert_eq!(facts.len(), 3);
    for (fact, (id, _)) in facts[1..].iter().zip(&applied) {
        assert_eq!(fact["request_id"], id.as_str());
        assert_eq!(fact["kind"], "user_message");
        assert_eq!(fact["origin"], json!({"agent_id":AGENT}));
    }
    assert_eq!(facts[1]["config"], json!({"__delta__":true,"changed":{"model":replacement},"removed":[]}));
    assert_eq!(facts[2]["config"], json!({"__delta__":true,"changed":{"system_prompt":"later template"},"removed":[]}));
    assert_eq!(first.read_run_snapshot(&session, &child, CHILD_RUN, &child_lease).await.unwrap().config, effective);
}

async fn delivered_stop_contract<S>(first: &S, second: &S, observer: &mut Observer)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore + CrossAgentDeliveryStore + ObserveStore + DebugJournalStore,
{
    for case in ["valid", "wrong-run", "wrong-lease", "committed", "missing"] {
        let SessionAdmission::Created(session) = first.create_session_current(NewSession { product: PRODUCT, request_id: case, main_agent_id: AGENT, metadata: None }, CreationBackground::default()).await.unwrap() else { panic!("expected isolated session") };
        let (child, _, lease) = start_child(first, &session, case, Map::new()).await;
        if case == "committed" {
            let snapshot = first.read_run_snapshot(&session, &child, case, &lease).await.unwrap();
            let rows = [row(RunRowKind::StepStarted, "original-step", json!({})),
                        row(RunRowKind::ModelCall, "original-model", json!({
                "attempts":1, "retries":[], "outcome":"completed", "message":{
                    "role":"assistant", "content":"Already committed", "tool_calls":[]}
            }))];
            first.commit_run(RunCommit { product_id: PRODUCT.product_id, session_id: &session, agent_id: &child, run_id: case,
                lease: &lease, expected: snapshot.version, rows: &rows }).await.unwrap();
        }
        let id = second.enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT, session_id: &session, child_agent_id: &child,
        }).await.unwrap().unwrap();
        let claim = second.claim_delivery(&id).await.unwrap().unwrap();
        let scope = claim.stop_scope.as_ref().expect("committed Stop scope");
        assert_eq!((&*scope.session_id, &*scope.agent_id, scope.expected_run_id.as_deref()),
                   (session.as_str(), child.as_str(), Some(case)));
        let partial = StopPartialOutput {
            run_id: if case == "wrong-run" { "stale-run" } else { case }.into(),
            step: 1, attempt: 1,
            lease_witness: if case == "wrong-lease" { "stale-lease".into() } else { lease.observation_owner() },
            text: "Observed prefix".into(), reasoning: "Observed reasoning".into(), has_tool_delta: false,
            source: anywhere_engine_store::store::PartialSource::BufferedModel,
        };
        let evidence = (case != "missing").then_some(&partial);
        if case == "valid" {
            observer.remember_stop(&id).await;
            observer.execute("ALTER TABLE delivery_outbox ADD CONSTRAINT stop_fixture_return CHECK (kind <> 'return_result')").await;
            assert!(second.apply_delivery_with_partial(&claim, "pump", evidence).await.is_err());
            assert!(matches!(first.lease_status(&session, &child, &lease).await.unwrap(), LeaseStatus::Held { .. }));
            assert!(observer.child_facts(&session, &child).await.is_empty());
            let allow = match observer {
                Observer::Postgres(_) => "ALTER TABLE delivery_outbox DROP CONSTRAINT stop_fixture_return",
                Observer::Mysql(_) => "ALTER TABLE delivery_outbox DROP CHECK stop_fixture_return",
            };
            observer.execute(allow).await;
        }
        let before = observer.journal_reads().await;
        let effect = second.apply_delivery_with_partial(&claim, "pump", evidence).await.unwrap();
        let after = observer.journal_reads().await;
        assert_eq!(after, before, "applying {case} stop reads only committed views");
        let page = first.journal(PRODUCT, ObserveTarget { session_id: &session, agent_id: &child },
            JournalWindow { limit: 1, before_seq: None }).await.unwrap();
        assert_eq!(page.items.len(), 1);
        assert!(observer.journal_reads().await > after, "the fixture must count Debug journal reads");
        assert!(matches!(effect, anywhere_engine_store::store::DeliveryEffect::Applied {
            stopped_run: Some(anywhere_engine_store::store::StoppedDelivery { run_id, product_id, .. }), ..
        } if run_id == case && product_id == PRODUCT.product_id));
        assert_eq!(first.lease_status(&session, &child, &lease).await.unwrap(), LeaseStatus::Lost);
        if case == "valid" {
            observer.requeue_stop_with_another_run().await;
            let claim = second.claim_delivery(&id).await.unwrap().unwrap();
            let before = observer.journal_reads().await;
            let conflict = second.apply_delivery(&claim, "pump").await;
            assert!(matches!(conflict, Err(StoreError::RequestConflict)), "{conflict:?}");
            observer.restore_stop_run(&id).await;
            assert!(matches!(second.apply_delivery(&claim, "pump").await.unwrap(),
                DeliveryEffect::Applied { stopped_run: None, .. }));
            assert_eq!(second.apply_delivery(&claim, "pump").await.unwrap(), DeliveryEffect::NotClaimed);
            assert_eq!(observer.journal_reads().await, before, "replaying a stop reads only committed views");
        }
        let facts = observer.child_facts(&session, &child).await;
        let (terminal_kind, terminal) = facts.last().unwrap();
        assert_eq!(terminal_kind, "run.ended");
        assert_eq!(terminal["stop_reason"]["kind"], "user_stopped");
        match case {
            "valid" => {
                assert_eq!(facts.len(), 2);
                assert_eq!(facts[0].0, "model.call");
                assert_eq!(facts[0].1["message"]["content"], partial.text);
                assert_eq!(facts[0].1["message"]["reasoning"], partial.reasoning);
                assert_eq!(facts[0].1["stopped_by"], "user");
                assert_eq!(facts[0].1["outcome"], "interrupted");
            }
            "committed" => {
                assert_eq!(facts.len(), 2);
                assert_eq!(facts[0].1["message"]["content"], "Already committed");
            }
            _ => assert_eq!(facts.len(), 1, "{case}"),
        }
    }
}

/// One product input through the current entry. The public entry addresses the
/// session: the main agent is located inside the write transaction.
async fn admit(store: &impl ScheduledAdmissionStore, session_id: &str, request_id: &str) {
    let (located, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id,
            agent_id: "",
            request_id,
            body: "fixture",
            title: None,
            config: &declaration(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(located, AGENT, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
}

fn commit<'a>(
    session_id: &'a str,
    lease: &'a LeaseToken,
    expected: RunVersion,
    rows: &'a [RunCommitRow],
) -> RunCommit<'a> {
    RunCommit {
        product_id: PRODUCT.product_id,
        session_id,
        agent_id: AGENT,
        run_id: FIRST_RUN,
        lease,
        expected,
        rows,
    }
}

fn fresh(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected fresh commit")
    };
    version
}

fn dispatch(id: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolDispatched,
        &format!("dispatch-{id}"),
        json!({
            "call_id": id, "arguments": {"payload": "not needed for stop"}, "allow_basis": {"kind": "fixture"},
        }),
    )
}

fn tool_result(id: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolEnded,
        &format!("result-{id}"),
        json!({
            "call_id": id, "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": id, "content": "fixture result"},
        }),
    )
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}
