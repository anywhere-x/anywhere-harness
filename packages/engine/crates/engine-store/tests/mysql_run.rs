#![cfg(feature = "database-contract-tests")]

use std::{
    env,
    future::Future,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anywhere_engine_store::{
    providers::{DEFAULT_STATEMENT_CACHE_SIZE, mysql::MysqlProvider},
    store::{
        BlockRun, BlockingStore, ClaimedRun, CommittedToolState, CreateSessionWithBackground, CreationBackground,
        InboxReceipt, InboxWaitStatus,
        LeaseStatus, LeaseStore, LeaseToken, MessageAdmission, NewSession, OpenedRunKind,
        PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome,
        RunClaimStore, RunCommitRow, RunCommitStep, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
        RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StopAgent, StopOutcome,
        StopPartialOutput, StopStore, StoreError, WakeStore, WakeTarget, WithdrawPendingInput,
        WithdrawPendingOutcome, WithdrawStore,
        observe::{ObserveAuthorization, ObserveStore, ObserveTarget},
    },
};
use serde_json::{Map, Value, json};

#[path = "support/machine_delivery.rs"]
mod machine_delivery;
use sqlx_core::{
    Url,
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const AGENT: &str = "main";
const RUN: &str = "original";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "mysql-run-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const BUDGET: Duration = Duration::from_secs(10);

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

struct Fixture {
    session: String,
    sender: MysqlProvider,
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
        let sender = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = sender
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
            sender,
            worker,
            observer,
            options,
        }
    }

    /// Queue one input through the current entry (`POST /sessions/inputs/submit`)
    /// with a complete declaration. The public entry addresses the session: the
    /// main agent is located inside the write transaction.
    async fn load(&self, request_id: &str) -> InboxReceipt {
        self.load_with(request_id, json!({})).await
    }

    /// The same input, with extra top-level declaration keys (for example a
    /// dispatchable `subagents` definition).
    async fn load_with(&self, request_id: &str, extra: Value) -> InboxReceipt {
        let (agent_id, scheduled) = self
            .sender
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body: request_id,
                title: Some(request_id),
                config: &declaration_with(extra),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, AGENT, "the main agent is located inside the write");
        let MessageAdmission::Delivered(receipt) = scheduled.admission else {
            panic!("the input {request_id:?} must be a new delivery, got {:?}", scheduled.admission);
        };
        receipt
    }

    async fn claim(&self) -> LeaseToken {
        self.worker
            .acquire_lease(&self.session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    async fn execute(&mut self, statement: &str) {
        self.observer.execute(raw_sql(statement)).await.unwrap();
    }

    // Processlist can miss a connection transitioning back to idle, both
    // before and after warm-up. Only the independent observer may poll.
    async fn expect_visible_connections(&mut self, expected: i64) {
        // `information_schema.PROCESSLIST.INFO` is utf8mb3. Counting rows still converts
        // every session's current statement, so a concurrent utf8mb4 statement (or a
        // binary protocol packet sampled mid-flight) fails the query with error 3854.
        // `performance_schema.processlist` stores DB and INFO as utf8mb4.
        let count_sessions =
            "SELECT COUNT(*) FROM performance_schema.processlist WHERE DB = DATABASE()";
        tokio::time::timeout(BUDGET, async {
            loop {
                let visible = self.count(count_sessions).await;
                assert!(visible <= expected, "unexpected fixture connections: {visible}");
                if visible == expected { return; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap_or_else(|_| panic!("expected {expected} visible fixture connections"));
    }

    async fn count(&mut self, statement: &str) -> i64 {
        query_scalar(statement)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }
}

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
    let database = format!("contract_run_{}", suffix.to_ascii_lowercase());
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

async fn claim_statement_count(observer: &mut MySqlConnection, thread: i64) -> i64 {
    query_scalar(
        "SELECT CAST(COALESCE(SUM(COUNT_EXECUTE), 0) AS SIGNED)
         FROM performance_schema.prepared_statements_instances WHERE OWNER_THREAD_ID = ?",
    )
    .bind(thread)
    .fetch_one(observer)
    .await
    .unwrap()
}

// Count GET_LOCK separately so restoring the lock order cannot raise the
// budget for the reads and writes the intake batching test covers.
async fn intake_statement_counts(observer: &mut MySqlConnection, thread: i64) -> (i64, i64) {
    query_as(
        "SELECT CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'SELECT CAST(GET_LOCK(%', 0, COUNT_EXECUTE)), 0) AS SIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'SELECT CAST(GET_LOCK(%', COUNT_EXECUTE, 0)), 0) AS SIGNED)
         FROM performance_schema.prepared_statements_instances WHERE OWNER_THREAD_ID = ?",
    )
    .bind(thread)
    .fetch_one(observer)
    .await
    .unwrap()
}

#[tokio::test]
async fn claim_starts_and_resumes_a_run_with_bounded_mysql_round_trips() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        for (idx, state, role, content) in [
            (2, "active", "user", "second background"),
            (0, "active", "user", "first background"),
            (1, "active", "summary-info", "older summary"),
            (3, "archived", "user", "hidden context"),
        ] {
            query("INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, state, message)
                   VALUES (?, ?, ?, 1, ?, ?, 1, ?, ?)")
                .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
                .bind(idx).bind(format!("ctx:1:{idx}")).bind(state)
                .bind(json!({"role": role, "content": content}).to_string())
                .execute(&mut fixture.observer).await.unwrap();
        }
        let tool_entries = [("hook:𐀂", "previous", 0_i64), ("Hook:𐀂 ", "other-run", 2_i64)];
        for (key, run, step) in tool_entries {
            query("INSERT INTO view_tool_state (product_id, session_id, agent_id, `key`, value, updated_run, updated_step)
                   VALUES (?, ?, ?, ?, ?, ?, ?)")
                .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
                .bind(key).bind(json!({"value": key}).to_string()).bind(run).bind(step)
                .execute(&mut fixture.observer).await.unwrap();
        }
        let writer = MysqlProvider::connect(fixture.options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        assert!(matches!(
            writer.claim_run_with_boundary(
                "other-product", &fixture.session, AGENT, RUN, "writer", false,
                RunWriteGuard::unrestricted(),
            ).await.unwrap(),
            ClaimedRun::ProductMismatch
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
        let thread: i64 = query_scalar(
            "SELECT CAST(MAX(THREAD_ID) AS SIGNED)
             FROM performance_schema.threads WHERE PROCESSLIST_DB = DATABASE()",
        )
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        let before = claim_statement_count(&mut fixture.observer, thread).await;
        let ClaimedRun::Opened { grant, run } = writer
            .claim_run_with_boundary(PRODUCT.product_id, &fixture.session, AGENT, RUN, "writer",
                false, RunWriteGuard::unrestricted())
            .await
            .unwrap()
        else {
            panic!("the pending input must start the Run");
        };
        let start_count = claim_statement_count(&mut fixture.observer, thread).await - before;
        assert_eq!(run.kind, OpenedRunKind::Started);
        assert_eq!(run.snapshot.version.journal_seq, 3);
        assert_eq!(run.snapshot.context_coordinates.iter().map(|entry| (entry.seq, entry.idx)).collect::<Vec<_>>(),
            [(1, 1), (1, 0), (1, 2), (3, 0)]);
        assert_eq!(run.snapshot.context.iter().map(|entry| entry["content"].as_str().unwrap()).collect::<Vec<_>>(),
            ["older summary", "first background", "second background", "initial"]);
        assert_eq!(run.snapshot.tool_state.len(), tool_entries.len());
        for (key, updated_run, updated_step) in tool_entries {
            let entry = &run.snapshot.tool_state[key];
            assert_eq!(entry.value, json!({"value": key}));
            assert_eq!(entry.updated_run, updated_run);
            assert_eq!(entry.updated_step, updated_step as u64);
        }
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_subagent_detail_source").await, 0);
        assert!((0.0..=30.0).contains(&grant.remaining_seconds));

        assert!(matches!(
            fixture.sender.claim_run_with_boundary(
                PRODUCT.product_id, &fixture.session, AGENT, "unused", "contender",
                false, RunWriteGuard::unrestricted(),
            ).await.unwrap(),
            ClaimedRun::Busy
        ));
        assert_eq!(head_state(&mut fixture).await.0, run.snapshot.version.journal_seq as i64);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 1);

        fixture.execute("UPDATE lease SET expires_at = 0").await;
        let before = claim_statement_count(&mut fixture.observer, thread).await;
        let ClaimedRun::Opened { grant: takeover, run: resumed } = writer
            .claim_run_with_boundary(PRODUCT.product_id, &fixture.session, AGENT, "unused", "successor",
                false, RunWriteGuard::unrestricted())
            .await
            .unwrap()
        else {
            panic!("the successor must take over the original Run");
        };
        let resume_count = claim_statement_count(&mut fixture.observer, thread).await - before;
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.run_id, RUN);
        assert_eq!(resumed.snapshot.version, run.snapshot.version);
        assert_eq!(resumed.snapshot.context, run.snapshot.context);
        assert_eq!(resumed.snapshot.context_coordinates, run.snapshot.context_coordinates);
        assert_eq!(resumed.snapshot.tool_state, run.snapshot.tool_state);
        assert_ne!(takeover.token, grant.token);
        assert_eq!(
            writer.lease_status(&fixture.session, AGENT, &grant.token).await.unwrap(),
            LeaseStatus::Lost,
        );
        assert!(
            (1..=15).contains(&start_count) && (1..=6).contains(&resume_count),
            "MySQL prepared statement executions for start and resume: {start_count}, {resume_count}",
        );
        eprintln!("MySQL prepared statement executions for start and resume: {start_count}, {resume_count}");
    }).await;
}

#[tokio::test]
async fn hot_intake_batches_context_writes_and_keeps_the_committed_input_order() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap();
        let writer = MysqlProvider::connect(fixture.options.clone(), NonZeroU32::MIN, BUDGET)
            .await.unwrap();
        let thread: i64 = query_scalar(
            "SELECT CAST(MAX(THREAD_ID) AS SIGNED)
             FROM performance_schema.threads WHERE PROCESSLIST_DB = DATABASE()",
        ).fetch_one(&mut fixture.observer).await.unwrap();

        let one = fixture.load("single").await;
        let before = intake_statement_counts(&mut fixture.observer, thread).await;
        let single = writer.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        let after = intake_statement_counts(&mut fixture.observer, thread).await;
        let single_count = after.0 - before.0;
        assert_eq!(after.1 - before.1, 1, "a writing intake takes the named session lock once");
        assert_eq!(single.messages.len(), 1);
        assert_eq!(single.messages[0]["timestamp"], one.received_at);
        assert_eq!(single.config_seq, opened.snapshot.config_seq);

        let mut pending = Vec::new();
        for body in ["first", "second", "third"] {
            pending.push((body, fixture.load(body).await));
        }
        query("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body,
                                  wake, config, request_id, source_principal, hook_run_id)
               VALUES (?, ?, ?, 'other-hook', 'system_notice', 'other', 'other',
                       0, '{}', 'other-hook', '{}', ?)")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(RUN.to_uppercase())
            .execute(&mut fixture.observer).await.unwrap();

        // Expire the credential during projection without a timing window.
        // The final lease check must roll back the facts, projections and deletions.
        fixture.execute("CREATE TRIGGER expire_intake_lease BEFORE INSERT ON view_context FOR EACH ROW
            UPDATE lease SET expires_at = 0 WHERE product_id = NEW.product_id
              AND session_id = NEW.session_id AND agent_id = NEW.agent_id").await;
        let head_before = head_state(&mut fixture).await;
        assert!(matches!(writer.intake_step(&fixture.session, AGENT, RUN, &lease).await,
            Err(StoreError::LeaseDenied)));
        assert_eq!(head_state(&mut fixture).await, head_before);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 4);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_context").await, 2);
        fixture.execute("DROP TRIGGER expire_intake_lease").await;

        let before = intake_statement_counts(&mut fixture.observer, thread).await;
        let batch = writer.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        let after = intake_statement_counts(&mut fixture.observer, thread).await;
        let batch_count = after.0 - before.0;
        assert_eq!(after.1 - before.1, 1, "a batched intake takes the named session lock once");
        assert_eq!(batch.previous.journal_seq, single.version.journal_seq);
        assert_eq!(batch.version.journal_seq, single.version.journal_seq + 3);
        assert_eq!(batch.version.revision, batch.previous.revision + 1);
        assert_eq!(batch.config_seq, opened.snapshot.config_seq);
        assert_eq!(batch.messages.len(), pending.len());
        assert_eq!(batch.message_coordinates.len(), pending.len());
        for (index, (body, admitted)) in pending.iter().enumerate() {
            let message = &batch.messages[index];
            assert_eq!(message["content"], *body);
            assert_eq!(message["timestamp"], admitted.received_at);
            assert_eq!(message["mid_run"], true);
            assert_eq!(batch.message_coordinates[index].seq, single.version.journal_seq + 1 + index as u64);
            assert_eq!(batch.message_coordinates[index].idx, 0);
        }
        let before = intake_statement_counts(&mut fixture.observer, thread).await;
        let retry = writer.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        let after = intake_statement_counts(&mut fixture.observer, thread).await;
        let empty_count = after.0 - before.0;
        assert_eq!(after.1 - before.1, 0, "the empty probe takes no named lock");
        assert_eq!(retry.previous, batch.version);
        assert_eq!(retry.version, batch.version);
        assert!(retry.messages.is_empty());
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox WHERE source_key = 'other-hook'").await, 1);
        let reloaded = writer.read_run_snapshot(&fixture.session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(reloaded.version, batch.version);
        assert_eq!(reloaded.context, [opened.snapshot.context, single.messages, batch.messages].concat());
        assert_eq!(reloaded.context_coordinates,
            [opened.snapshot.context_coordinates, single.message_coordinates, batch.message_coordinates].concat());
        // Each additional product input records its input result and AI review
        // input. Journal, timeline, inbox deletion and context writes are batched.
        assert!((1..=11).contains(&single_count) && (1..=single_count + 4).contains(&batch_count),
            "MySQL prepared executions excluding GET_LOCK for one and three inputs: {single_count}, {batch_count}");
        assert_eq!(empty_count, 1, "an empty step uses a single prepared read");
        eprintln!("MySQL prepared executions excluding GET_LOCK for zero, one and three inputs: {empty_count}, {single_count}, {batch_count}");
    }).await;
}

#[tokio::test]
async fn hot_intake_reads_its_inbox_while_another_session_holds_an_inbox_lock() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap();
        fixture.load("target-input").await;
        let SessionAdmission::Created(other_session) = fixture.sender.create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create-independent",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else {
            panic!("fixture must create an independent session");
        };
        let (_, admitted) = fixture.sender.submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &other_session,
            agent_id: "",
            request_id: "held-input",
            body: "held-input",
            title: None,
            config: &declaration(),
            metadata: None,
        }).await.unwrap();
        let MessageAdmission::Delivered(held) = admitted.admission else {
            panic!("fixture must deliver the independent session's input");
        };
        fixture.execute("ANALYZE TABLE inbox, inbox_receipt").await;
        fixture.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED").await;
        fixture.execute("START TRANSACTION").await;
        query_scalar::<_, i64>("SELECT arrival FROM inbox WHERE arrival = ? FOR UPDATE")
            .bind(held.arrival)
            .fetch_one(&mut fixture.observer).await.unwrap();

        let intake = fixture.worker.intake_step(&fixture.session, AGENT, RUN, &lease).await;
        fixture.execute("ROLLBACK").await;
        let intake = intake.expect("an independent session's inbox lock must not block intake");
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(intake.messages[0]["content"], "target-input");
        assert_eq!(fixture.count("SELECT arrival FROM inbox").await, held.arrival);
    }).await;
}

// @proves HK-14 L-04
#[tokio::test]
async fn terminal_cleanup_retires_only_the_current_runs_unread_notices() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let version = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        for (key, run) in [("current", RUN.to_owned()), ("other", RUN.to_uppercase())] {
            query("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body,
                                      wake, config, request_id, source_principal, hook_run_id)
                   VALUES (?, ?, ?, ?, 'system_notice', 'notice', 'pending', 0, '{}', ?, '{}', ?)")
                .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(key).bind(key).bind(run)
                .execute(&mut fixture.observer).await.unwrap();
        }
        let rows = [run_end()];
        let session = fixture.session.clone();
        let end = || request(&session, &lease, version, &rows);
        // Expire that credential during the cleanup, after the terminal
        // projection and receipt have both been written.
        fixture.execute("CREATE TRIGGER expire_on_notice_cleanup BEFORE DELETE ON inbox FOR EACH ROW
            UPDATE lease SET expires_at = 0 WHERE product_id = OLD.product_id
                AND session_id = OLD.session_id AND agent_id = OLD.agent_id").await;
        let before = head_state(&mut fixture).await;
        assert!(matches!(fixture.worker.commit_run(end()).await, Err(StoreError::LeaseDenied)));
        assert_eq!(head_state(&mut fixture).await, before);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM run_source_identity WHERE kind = 'run.ended'").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox WHERE source_key = 'current'").await, 1);
        fixture.execute("DROP TRIGGER expire_on_notice_cleanup").await;
        let closed = fresh(fixture.worker.commit_run(end()).await.unwrap());
        assert_eq!(replayed(fixture.worker.commit_run(end()).await.unwrap()), closed);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox WHERE source_key = 'current'").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox WHERE source_key = 'other'").await, 1);
    }).await;
}

#[tokio::test]
async fn claim_rolls_back_run_start_when_its_new_lease_fails_the_final_clock_check() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let expired = MysqlProvider::connect_with_test_clock_offset(
            fixture.options.clone(), NonZeroU32::MIN, BUDGET, 31.0,
        ).await.unwrap();

        assert!(matches!(
            expired.claim_run_with_boundary(
                PRODUCT.product_id, &fixture.session, AGENT, RUN, "expired", false,
                RunWriteGuard::unrestricted(),
            ).await,
            Err(StoreError::LeaseDenied)
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
        assert_eq!(head_state(&mut fixture).await.0, 1);

        let ClaimedRun::Opened { run, .. } = fixture.worker.claim_run_with_boundary(
            PRODUCT.product_id, &fixture.session, AGENT, RUN, "successor", false,
            RunWriteGuard::unrestricted(),
        ).await.unwrap() else {
            panic!("the rolled-back Run identity and inbox input must remain available");
        };
        assert_eq!(run.kind, OpenedRunKind::Started);
        assert_eq!(run.snapshot.version.journal_seq, 3);
    }).await;
}

#[tokio::test]
async fn initialization_rejects_a_database_without_the_rewind_position() {
    with_mysql(async |mut fixture| {
        fixture.execute("ALTER TABLE view_agent DROP COLUMN rewind_seq").await;
        assert!(matches!(
            fixture.worker.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
    }).await;
}

fn local_write_guard() -> (Arc<AtomicBool>, RunWriteGuard) {
    let cancelled = Arc::new(AtomicBool::new(false));
    let signal = cancelled.clone();
    let guard = RunWriteGuard::new(move || {
        if signal.load(Ordering::Acquire) {
            Err(StoreError::WriteCancelled)
        } else {
            Ok(())
        }
    });
    (cancelled, guard)
}

async fn cancel_waiting_write<T>(
    fixture: &mut Fixture,
    cancelled: &AtomicBool,
    write: impl Future<Output = Result<T, StoreError>>,
) {
    // The commit guard and the other run writers take the session main row
    // before they check this producer guard. Hold that row so the cancel lands
    // during the wait and is visible once the wait ends.
    fixture.execute("START TRANSACTION").await;
    let locked: i64 = query_scalar(
        "SELECT CAST(1 AS SIGNED) FROM view_agent WHERE main_session_id = ? FOR UPDATE",
    )
    .bind(&fixture.session)
    .fetch_one(&mut fixture.observer)
    .await
    .unwrap();
    assert_eq!(locked, 1);
    let session_locked = async {
        loop {
            let waiting: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                    JOIN performance_schema.data_locks AS l
                      ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                    WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
            )
            .fetch_one(&mut fixture.observer)
            .await
            .unwrap();
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::pin!(write);
    tokio::select! {
        _ = &mut write => panic!("the writer returned while its session row was locked"),
        result = tokio::time::timeout(BUDGET, session_locked) => result.unwrap(),
    }
    cancelled.store(true, Ordering::Release);
    fixture.execute("COMMIT").await;
    assert!(matches!(write.await, Err(StoreError::WriteCancelled)));
}

// @scenario mysql-inbox-lock-isolation@bf8d84ad91f8b3de
#[tokio::test]
async fn claim_reads_the_target_inbox_while_another_session_holds_an_inbox_lock() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore};

    with_mysql(async |mut fixture| {
        fixture.load("held-input").await;
        let SessionAdmission::Created(target) = fixture
            .sender
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create-independent",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture must create an independent session");
        };
        // This is the independent session's first input, so it carries a
        // complete declaration.
        assert!(matches!(
            fixture.sender.submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &target,
                agent_id: "",
                request_id: "target-input",
                body: "target-input",
                title: None,
                config: &declaration(),
                metadata: None,
            }).await.unwrap().1.admission,
            MessageAdmission::Delivered(_)
        ));

        fixture.execute("ANALYZE TABLE inbox, inbox_receipt").await;
        fixture.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED").await;
        fixture.execute("START TRANSACTION").await;
        let locked: i64 = query_scalar(
            "SELECT arrival FROM inbox FORCE INDEX (inbox_run_intake)
             WHERE session_id = ? AND agent_id = ? AND kind = 'user_message' FOR UPDATE",
        )
        .bind(&fixture.session)
        .bind(AGENT)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();

        let claimed = fixture.worker.claim_and_open_run_guarded(
            PRODUCT.product_id, &target, AGENT, RUN, "worker", RunWriteGuard::unrestricted(),
        ).await;
        fixture.execute("ROLLBACK").await;
        let ClaimedRun::Opened { grant, run } = claimed.expect("a different session's inbox lock must not block this claim") else {
            panic!("the independent session must open a Run");
        };
        assert_eq!(run.kind, OpenedRunKind::Started);
        assert_eq!(run.snapshot.context.len(), 1);
        assert_eq!(run.snapshot.context[0]["content"], "target-input");
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        assert_eq!(fixture.count("SELECT arrival FROM inbox").await, locked);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 1);
        assert!(matches!(fixture.worker.lease_status(&target, AGENT, &grant.token).await.unwrap(), LeaseStatus::Held { .. }));

        let facts: Vec<(String, i64, i64)> = query_as(
            "SELECT j.type COLLATE utf8mb4_0900_ai_ci, j.seq, t.rev
             FROM journal j JOIN view_timeline t USING (session_id, agent_id, seq)
             WHERE j.session_id = ? AND j.seq > 1 ORDER BY j.seq",
        )
        .bind(&target)
        .fetch_all(&mut fixture.observer)
        .await
        .unwrap();
        let rev = i64::try_from(run.snapshot.version.revision).unwrap();
        assert_eq!(facts, [("run.started".into(), 2, rev), ("input.received".into(), 3, rev)]);
        let other_facts: i64 = query_scalar("SELECT COUNT(*) FROM journal WHERE session_id = ?")
            .bind(&fixture.session)
            .fetch_one(&mut fixture.observer)
            .await
            .unwrap();
        assert_eq!(other_facts, 1);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guarded_run_writers_check_after_lock_wait_and_leave_durable_rows_untouched() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let (cancelled, guard) = local_write_guard();
        cancel_waiting_write(
            &mut fixture,
            &cancelled,
            worker.open_run_guarded(&session, AGENT, RUN, &lease, guard),
        )
        .await;
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_timeline").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        let opened = worker
            .open_run(&session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM view_timeline WHERE rev = 3")
                .await,
            2
        );
        fixture.load("later").await;

        let (cancelled, guard) = local_write_guard();
        cancel_waiting_write(
            &mut fixture,
            &cancelled,
            worker.intake_step_guarded(&session, AGENT, RUN, &lease, guard),
        )
        .await;
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 3);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_timeline").await, 2);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        let intake = worker
            .intake_step(&session, AGENT, RUN, &lease)
            .await
            .unwrap();
        assert_eq!(
            intake.previous.journal_seq,
            opened.snapshot.version.journal_seq
        );
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM view_timeline WHERE rev = 5")
                .await,
            1
        );

        let model = model_step(1, &[]);
        let batch = request(&session, &lease, intake.version, &model);
        let (cancelled, guard) = local_write_guard();
        cancel_waiting_write(
            &mut fixture,
            &cancelled,
            worker.commit_run_guarded(batch, guard),
        )
        .await;
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 4);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_timeline").await, 3);
        assert_eq!(worker.confirm_run_commit(batch).await.unwrap(), None);
        let committed = fresh(worker.commit_run(batch).await.unwrap());
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM view_timeline WHERE rev = 6")
                .await,
            1
        );
        assert_eq!(
            worker
                .confirm_run_commit(batch)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(committed)
        );
    })
    .await;
}

#[tokio::test]
async fn guarded_batch_only_retries_the_known_mysql_contention_codes() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let opened = worker.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let rows = model_step(1, &[]);
        let batch = request(&session, &lease, opened.snapshot.version, &rows);
        for (number, retryable) in [(1213, true), (1205, true), (1644, false)] {
            fixture.execute(&format!("CREATE TRIGGER fail_batch BEFORE INSERT ON journal FOR EACH ROW
              BEGIN IF NEW.type = 'model.call' THEN SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = {number},
                MESSAGE_TEXT = 'fixture-value-must-not-leave-server'; END IF; END")).await;
            let result = worker.commit_run_guarded(batch, RunWriteGuard::unrestricted()).await;
            let source = match (retryable, result) {
                (true, Err(StoreError::Retryable(error))) | (false, Err(StoreError::Backend(error))) => error,
                (_, result) => panic!("unexpected statement error classification for {number}: {result:?}"),
            };
            assert!(source.to_string().contains(&number.to_string()));
            assert!(!source.to_string().contains("fixture-value-must-not-leave-server"));
            assert_eq!(worker.confirm_run_commit(batch).await.unwrap(), None);
            assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'step.started'").await, 0);
            fixture.execute("DROP TRIGGER fail_batch").await;
        }
        let version = fresh(worker.commit_run(batch).await.unwrap());
        assert_eq!(
            worker
                .confirm_run_commit(batch)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(version)
        );
    }).await;
}

#[tokio::test]
async fn normalized_dsn_warms_the_business_pool_and_probe_checks_mysql() {
    with_mysql(async |mut fixture| {
        let raw = env::var("ANYWHERE_TEST_MYSQL_URL").expect("missing MySQL test configuration");
        let mut dsn = Url::parse(&raw).expect("invalid MySQL test configuration");
        dsn.set_path(fixture.options.get_database().unwrap());
        fixture.expect_visible_connections(3).await;
        assert!(matches!(
            MysqlProvider::connect_dsn_with_pool(dsn.as_str(), 2, NonZeroU32::MIN, BUDGET, DEFAULT_STATEMENT_CACHE_SIZE).await,
            Err(StoreError::Backend(error)) if error.downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::InvalidInput)
        ));
        let max = NonZeroU32::new(2).unwrap();
        let provider = MysqlProvider::connect_dsn_with_pool(dsn.as_str(), 2, max, BUDGET, DEFAULT_STATEMENT_CACHE_SIZE)
            .await
            .unwrap();
        // Do not borrow or probe through the new provider until both warm
        // connections are visible. A demand-driven pool must fail this check.
        fixture.expect_visible_connections(5).await;
        fixture.load("probe-fixture").await;
        assert!(provider.probe().await);
        let target = provider
            .wake_target(&fixture.session, AGENT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(target.product_id, PRODUCT.product_id);
    })
    .await;
}

// @proves D-07 R-06
#[tokio::test]
async fn a_run_started_by_a_machine_delivery_reads_and_intakes_before_any_configuration() {
    // D-07, shared three-provider contract. When there is no run outcome yet,
    // a machine delivery carrying the wake flag wakes the idle agent and
    // starts its Run. No product input has declared a configuration at that
    // point, so the running row is at `config_seq = 0`: a legal state, and
    // every read that requires the active Run continues on it. (A provider
    // that answered `InconsistentState` here refused a Run it had just
    // started.)
    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        let reader = fixture.sender.clone();
        seed_machine_delivery(&mut fixture.observer, &session, PRODUCT.product_id, "scope/main/run/call").await;
        let lease = fixture.claim().await;
        let opened = fixture.worker.open_run(&session, AGENT, RUN, &lease).await.unwrap()
            .unwrap_or_else(|| panic!("the waking machine delivery must start a Run"));
        assert_eq!(opened.run_id, RUN);
        assert_eq!(opened.snapshot.config_seq, 0, "no product input declared a configuration yet");
        let stored: i64 = query_scalar("SELECT config_seq FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(stored, 0);

        let snapshot = reader.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(snapshot.version, opened.snapshot.version);
        assert_eq!(snapshot.config_seq, 0);
        // The start consumed the waking delivery as its first intake; the
        // context the Run opened with carries it.
        assert_eq!(snapshot.context, opened.snapshot.context);
        assert!(snapshot.context.iter().any(|message| {
            message["payload"]["origin"]["call_id"] == "scope/main/run/call"
        }), "the waking machine delivery is the Run's first input");
        // The next step boundary reads an empty inbox on the same Run.
        let intake = reader.intake_step(&session, AGENT, RUN, &lease).await.unwrap();
        assert!(intake.messages.is_empty());
        assert_eq!(intake.version, snapshot.version);
        assert!(intake.config.is_none(), "a machine delivery declares no configuration");
        assert_eq!(intake.config_seq, 0);
        // A further machine delivery is read in at the ordinary boundary.
        seed_machine_delivery(&mut fixture.observer, &session, PRODUCT.product_id, "scope/main/run/second").await;
        let intake = reader.intake_step(&session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(intake.messages[0]["payload"]["origin"]["call_id"], "scope/main/run/second");
        assert_eq!(intake.config_seq, 0);
        // Another Run is a conflict with the request, never a damaged store.
        assert!(matches!(
            reader.read_run_snapshot(&session, AGENT, "another-run", &lease).await,
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
        // The Run at `config_seq = 0` commits and is asked about its inbox like
        // any active Run. The Runtime ends it `failed` before the model is
        // asked (a Run with no configuration is a business failure), so the
        // one commit this Run makes is its terminal; a provider whose seal
        // still required a configuration position refused that terminal.
        let status = reader.inbox_wait_status(BlockRun { session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease })
            .await
            .unwrap_or_else(|error| panic!("inbox_wait_status on a Run at config_seq = 0: {error}"));
        assert_eq!(status, InboxWaitStatus::NoSource, "nothing further arrived and no producer is pending");
        let failed = row(RunRowKind::RunEnded, "machine-run-end", json!({
            "outcome": "failed", "stop_reason": {"kind": "failed", "text": "Failure reason: no effective configuration"},
            "message": {"role": "system_reminder", "kind": "run_failed", "content": "The previous run failed and did not complete."},
        }));
        // The two intakes above moved the Run; the terminal names its current version.
        let current = fixture.worker.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(current.config_seq, 0, "a machine delivery declares no configuration");
        let committed = fixture.worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
            lease: &lease, expected: current.version, rows: std::slice::from_ref(&failed),
        }).await.unwrap_or_else(|error| panic!("a Run at config_seq = 0 must be able to end: {error}"));
        assert!(matches!(committed, RunCommitOutcome::Committed { .. }), "{committed:?}");
        // The agent columns use the binary collation; re-collate to read text.
        let (agent_status, last_outcome): (String, Option<String>) = query_as(
            "SELECT status COLLATE utf8mb4_0900_ai_ci, last_outcome COLLATE utf8mb4_0900_ai_ci
             FROM view_agent WHERE session_id = ? AND agent_id = ?",
        ).bind(&session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(agent_status, "idle", "the failed ending put the agent back to idle");
        assert_eq!(last_outcome.as_deref(), Some("failed"));
    })
    .await;
}

/// Store one internal-format `background_process` delivery carrying the wake
/// flag the way `internal_inbox::put` does: the producer's own source key and
/// origin, empty configuration and principal, a receipt row, and the agent
/// revision raised by the arrival.
async fn seed_machine_delivery(observer: &mut MySqlConnection, session: &str, product: &str, call_id: &str) {
    let delivery = machine_delivery::MachineDelivery::completed(call_id);
    query(
        "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config,
                            request_id, source_principal, metadata, origin, requested_wake)
         VALUES (?, ?, ?, ?, 'background_process', ?, ?, TRUE, '{}', ?, '{}', NULL, ?, TRUE)",
    )
    .bind(product)
    .bind(session)
    .bind(AGENT)
    .bind(&delivery.source_key)
    .bind(machine_delivery::TITLE)
    .bind(machine_delivery::BODY)
    .bind(&delivery.source_key)
    .bind(&delivery.origin)
    .execute(&mut *observer)
    .await
    .unwrap();
    // The provider's own database clock expression (`db_now!`).
    query("INSERT INTO inbox_receipt (arrival, received_at) VALUES (LAST_INSERT_ID(), UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 0E0)")
        .execute(&mut *observer)
        .await
        .unwrap();
    let raised = query(
        "UPDATE view_agent SET rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1
         WHERE product_id = ? AND session_id = ? AND agent_id = ?",
    )
    .bind(product).bind(session).bind(AGENT)
    .execute(observer)
    .await
    .unwrap();
    assert_eq!(raised.rows_affected(), 1, "the arrival raises the agent revision once");
}

#[tokio::test]
async fn read_run_snapshot_checks_the_exact_claim_without_consuming_input() {
    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        let reader = fixture.sender.clone();
        let lease = fixture.claim().await;
        assert!(matches!(
            reader.read_run_snapshot(&session, AGENT, RUN, &lease).await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            fixture
                .worker
                .lease_status(&session, AGENT, &lease)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));

        fixture.load("initial").await;
        assert!(matches!(
            reader.read_run_snapshot(&session, AGENT, RUN, &lease).await,
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);

        let opening = fixture
            .worker
            .open_run(&session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        let mut batch = model_step(1, &[]);
        let transport = json!({"run_id": RUN, "source": "mock", "data": {"cursor": "snapshot"}});
        batch[1]
            .content
            .insert("transport".to_owned(), transport.clone());
        let RunCommitOutcome::Committed { version: committed, delta, .. } = fixture
            .worker
            .commit_run(request(&session, &lease, opening.snapshot.version, &batch))
            .await
            .unwrap() else { panic!("expected model commit") };
        let mut expected_reply = batch[1].content["message"].clone();
        expected_reply["timestamp"] = json!(delta.occurred_at);
        fixture.load("pending").await;

        // An uncommitted change owns both row locks. The snapshot still reads
        // the previous committed lease and its matching execution projection.
        fixture
            .execute(
                "START TRANSACTION;
            UPDATE lease SET token = 'uncommitted';
            UPDATE view_agent SET status = 'idle', config = '{}', rev = rev + 100",
            )
            .await;
        let snapshot = reader
            .read_run_snapshot(&session, AGENT, RUN, &lease)
            .await
            .unwrap();
        fixture.execute("ROLLBACK").await;
        assert_eq!(
            snapshot.version,
            version(committed.revision + 1, committed.journal_seq)
        );
        // The configuration read is the committed effective configuration —
        // the same resolved one the Run opened with — not the `{}` of the
        // uncommitted write.
        assert_eq!(snapshot.config, opening.snapshot.config);
        assert_ne!(snapshot.config, Map::new());
        assert_eq!(snapshot.config_seq, opening.snapshot.config_seq);
        assert_eq!(snapshot.step, 1);
        assert_eq!(
            snapshot.open_step.unwrap().reply.as_ref(),
            Some(&expected_reply)
        );
        assert_eq!(snapshot.last_model_transport, Some(transport));
        assert_eq!(snapshot.context.len(), 2);
        assert_eq!(snapshot.context[0]["content"], "initial");
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM inbox WHERE request_id = 'pending'")
                .await,
            1
        );
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await as u64,
            committed.journal_seq
        );
        assert!(matches!(
            reader
                .read_run_snapshot(&session, AGENT, "Original", &lease)
                .await,
            Err(StoreError::RequestConflict)
        ));

        fixture.execute("UPDATE lease SET expires_at = 0").await;
        assert!(matches!(
            reader.read_run_snapshot(&session, AGENT, RUN, &lease).await,
            Err(StoreError::LeaseDenied)
        ));
        let next = fixture.claim().await;
        assert!(matches!(
            reader
                .read_run_snapshot(&session, AGENT, "different", &lease)
                .await,
            Err(StoreError::LeaseDenied)
        ));
        let taken_over = reader
            .read_run_snapshot(&session, AGENT, RUN, &next)
            .await
            .unwrap();
        assert_eq!(taken_over.version, snapshot.version);
        let terminal = [step_end(1), run_end()];
        fixture
            .worker
            .commit_run(request(&session, &next, taken_over.version, &terminal))
            .await
            .unwrap();
        let idle_claim = fixture.claim().await;
        assert!(matches!(
            reader
                .read_run_snapshot(&session, AGENT, RUN, &idle_claim)
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            fixture
                .worker
                .lease_status(&session, AGENT, &idle_claim)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM inbox WHERE request_id = 'pending'")
                .await,
            1
        );
    })
    .await;
}

// @scenario store-port-swap-mysql@52466af6cb740ab2
#[tokio::test]
async fn snapshot_reload_and_takeover_keep_the_historical_rewind_coordinate() {
    use anywhere_engine_store::store::{ClaimedRun, RewindForkStore, RunClaimStore, SessionRewind};

    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        let earlier = "before-rewind";
        fixture.load("earlier").await;
        let lease = fixture.claim().await;
        let opened = fixture.worker.open_run(&session, AGENT, earlier, &lease)
            .await.unwrap().unwrap();
        let [step, model] = model_step(1, &[]);
        let terminal = [step, model, step_end(1), run_end()];
        fixture.worker.commit_run(RunCommit {
            run_id: earlier,
            ..request(&session, &lease, opened.snapshot.version, &terminal)
        }).await.unwrap();
        let rewind = fixture.sender.rewind_session(SessionRewind {
            product: PRODUCT,
            session_id: &session,
            request_id: "rewind-before-run",
            checkpoint_id: "cp-0",
        }).await.unwrap();
        let rewind_seq = Some(rewind.receipt.seq);

        fixture.load("after-rewind").await;
        let lease = fixture.claim().await;
        let started = fixture.worker.open_run(&session, AGENT, RUN, &lease)
            .await.unwrap().unwrap();
        assert_eq!(started.snapshot.compaction.rewind_seq, rewind_seq);
        let loaded = fixture.sender.read_run_snapshot(&session, AGENT, RUN, &lease)
            .await.unwrap();
        assert_eq!(loaded.compaction, started.snapshot.compaction);
        assert_eq!(loaded.config, started.snapshot.config);

        fixture.execute("UPDATE lease SET expires_at = 0").await;
        let ClaimedRun::Opened { run, .. } = fixture.sender.claim_and_open_run_guarded(
            PRODUCT.product_id, &session, AGENT, "ignored", "takeover", RunWriteGuard::unrestricted(),
        ).await.unwrap() else {
            panic!("takeover must resume the active Run");
        };
        assert_eq!(run.kind, OpenedRunKind::Resumed);
        assert_eq!(run.run_id, RUN);
        assert_eq!(run.snapshot.compaction, loaded.compaction);
        assert_eq!(run.snapshot.config, loaded.config);
    }).await;
}

#[tokio::test]
async fn read_run_snapshot_retries_a_database_lock_deadline() {
    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let opened = fixture
            .worker
            .open_run(&session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        let reader = MysqlProvider::connect(
            fixture.options.clone(),
            NonZeroU32::MIN,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        // Table metadata locks differ from row locks: even a consistent read
        // must wait, and an expired deadline still leaves every fact untouched.
        fixture.execute("LOCK TABLES view_agent WRITE").await;
        let blocked = reader.read_run_snapshot(&session, AGENT, RUN, &lease).await;
        fixture.execute("UNLOCK TABLES").await;
        assert!(
            matches!(blocked, Err(StoreError::Retryable(_))),
            "{blocked:?}"
        );
        let receipt = reader
            .read_run_snapshot(&session, AGENT, RUN, &lease)
            .await
            .unwrap();
        assert_eq!(receipt.version, opened.snapshot.version);
    })
    .await;
}

fn stop_request(session: &str) -> StopAgent<'_> {
    StopAgent {
        product: PRODUCT,
        session_id: session,
        agent_id: AGENT,
        holder: "stopper",
    }
}

fn partial_output(run_id: &str, lease: &LeaseToken) -> StopPartialOutput {
    StopPartialOutput {
        run_id: run_id.to_owned(),
        step: 1,
        attempt: 2,
        lease_witness: lease.observation_owner(),
        text: "partial answer".to_owned(),
        reasoning: "partial reasoning".to_owned(),
        has_tool_delta: true,
        source: anywhere_engine_store::store::PartialSource::BufferedModel,
    }
}

#[tokio::test]
async fn mysql_stop_commits_partial_output_with_the_terminal_and_retires_the_lease() {
    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let opened = fixture.worker.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let partial = partial_output(RUN, &lease);
        fixture.execute("CREATE TRIGGER reject_terminal BEFORE INSERT ON journal FOR EACH ROW
            BEGIN IF NEW.type = 'run.ended' THEN SIGNAL SQLSTATE '45000'; END IF; END").await;
        assert!(matches!(fixture.sender.stop_agent_with_partial(stop_request(&session), Some(&partial)).await,
            Err(StoreError::Backend(_))));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type IN ('step.started','model.call','step.ended')").await, 0);
        assert!(matches!(fixture.worker.lease_status(&session, AGENT, &lease).await.unwrap(), LeaseStatus::Held { .. }));
        fixture.execute("DROP TRIGGER reject_terminal").await;

        let StopOutcome::Accepted { run_id, version, wake, result_delivery_queued: false, .. } = fixture.sender
            .stop_agent_with_partial(stop_request(&session), Some(&partial)).await.unwrap()
        else { panic!("expected a durable stop receipt") };
        assert_eq!(run_id, RUN);
        assert_eq!(version.journal_seq, opened.snapshot.version.journal_seq + 4);
        assert!(!wake);
        assert_eq!(fixture.worker.lease_status(&session, AGENT, &lease).await.unwrap(), LeaseStatus::Lost);
        let (seq, step, content): (i64, i64, String) = query_as(
            "SELECT seq, step, content FROM journal WHERE type = 'model.call'",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(step, 1);
        let fact: Value = serde_json::from_str(&content).unwrap();
        assert_eq!(fact["outcome"], "interrupted");
        assert_eq!(fact["attempts"], 2);
        assert_eq!(fact["message"]["content"], partial.text);
        assert_eq!(fact["message"]["reasoning"], partial.reasoning);
        assert_eq!(fact["message"]["tool_calls"], json!([]));
        let message: String = query_scalar("SELECT message FROM view_context WHERE seq = ?")
            .bind(seq).fetch_one(&mut fixture.observer).await.unwrap();
        let message: Value = serde_json::from_str(&message).unwrap();
        assert_eq!(message["system_reminders"][0]["kind"], "model_interrupted");
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, 1);
        assert_eq!(fixture.sender.stop_agent_with_partial(stop_request(&session), Some(&partial)).await.unwrap(), StopOutcome::Idle);
    }).await;
}

#[tokio::test]
async fn mysql_stop_ignores_partial_output_from_another_run_lease_or_step() {
    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        for run_id in ["wrong-run", "expired", "reclaimed", "wrong-step", "committed-model"] {
            fixture.load(run_id).await;
            let lease = fixture.claim().await;
            let opened = fixture.worker.open_run(&session, AGENT, run_id, &lease).await.unwrap().unwrap();
            let mut partial = partial_output(run_id, &lease);
            match run_id {
                "wrong-run" => partial.run_id = "other-run".to_owned(),
                "wrong-step" => partial.step = 2,
                "expired" | "reclaimed" => {
                    fixture.execute("UPDATE lease SET expires_at = 0").await;
                    if run_id == "reclaimed" {
                        let new_lease = fixture.claim().await;
                        assert_ne!(new_lease, lease);
                    }
                }
                "committed-model" => {
                    let model = model_step(1, &[]);
                    let commit = RunCommit {
                        product_id: PRODUCT.product_id,
                        session_id: &session,
                        agent_id: AGENT,
                        run_id,
                        lease: &lease,
                        expected: opened.snapshot.version,
                        rows: &model,
                    };
                    fixture.worker.commit_run(commit).await.unwrap();
                    partial.step = 2;
                }
                _ => unreachable!(),
            }
            assert!(matches!(fixture.sender.stop_agent_with_partial(stop_request(&session), Some(&partial)).await.unwrap(),
                StopOutcome::Accepted { run_id: stopped, .. } if stopped == run_id));
            let partial_count: i64 = query_scalar("SELECT COUNT(*) FROM journal WHERE run_id = ? AND type = 'model.call'
             AND JSON_UNQUOTE(JSON_EXTRACT(content, '$.outcome')) = 'interrupted'")
                .bind(run_id).fetch_one(&mut fixture.observer).await.unwrap();
            assert_eq!(partial_count, 0, "{run_id}");
            assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
        }
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, 5);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'model.call'").await, 1);
    }).await;
}

fn version(revision: u64, journal_seq: u64) -> RunVersion {
    RunVersion {
        revision,
        journal_seq,
    }
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

fn model_step(step: u64, calls: &[&str]) -> [RunCommitRow; 2] {
    let calls: Vec<_> = calls
        .iter()
        .map(|id| json!({"id": id, "name":"fixture", "arguments": {}}))
        .collect();
    [
        row(RunRowKind::StepStarted, &format!("start-{step}"), json!({})),
        row(
            RunRowKind::ModelCall,
            &format!("model-{step}"),
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "fixture reply", "tool_calls": calls},
            }),
        ),
    ]
}

fn step_end(step: u64) -> RunCommitRow {
    row(
        RunRowKind::StepEnded,
        &format!("close-{step}"),
        json!({"outcome": "completed"}),
    )
}

fn run_end() -> RunCommitRow {
    row(
        RunRowKind::RunEnded,
        "close-run",
        json!({
            "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
        }),
    )
}

fn dispatch(id: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolDispatched,
        &format!("dispatch-{id}"),
        json!({
            "call_id": id, "arguments": {"sent": true}, "allow_basis": {"kind": "fixture"},
        }),
    )
}

fn tool_end(id: &str, outcome: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolEnded,
        &format!("result-{id}"),
        json!({
            "call_id": id, "outcome": outcome,
            "message": {"role": "tool", "tool_call_id": id, "content": "fixture result"},
        }),
    )
}

fn request<'a>(
    session: &'a str,
    token: &'a LeaseToken,
    expected: RunVersion,
    rows: &'a [RunCommitRow],
) -> RunCommit<'a> {
    RunCommit {
        product_id: PRODUCT.product_id,
        session_id: session,
        agent_id: AGENT,
        run_id: RUN,
        lease: token,
        expected,
        rows,
    }
}

#[tokio::test]
async fn a_terminal_commit_declares_no_execution_sample() {
    with_mysql(|mut fixture| async move {
        fixture.load("sample-input").await;
        let session = fixture.session.clone();
        let token = fixture.claim().await;
        let opened = fixture.worker.open_run(&session, AGENT, RUN, &token).await.unwrap().unwrap();
        let model = model_step(1, &[]);
        let open = fixture.worker.commit_run(request(&session, &token, opened.snapshot.version, &model)).await.unwrap();
        let RunCommitOutcome::Committed { lease_remaining_seconds, version, .. } = open else {
            panic!("a non-terminal batch commits")
        };
        let sample = lease_remaining_seconds.expect("a non-terminal batch declares remaining seconds");
        assert!((0.0..=30.0).contains(&sample), "the sample is the live credential's remaining seconds: {sample}");
        let terminal = [step_end(1), run_end()];
        let closed = fixture.worker.commit_run(request(&session, &token, version, &terminal)).await.unwrap();
        let RunCommitOutcome::Committed { lease_remaining_seconds, .. } = closed else {
            panic!("the run-ending batch commits")
        };
        assert_eq!(
            lease_remaining_seconds, None,
            "deleting the credential in this transaction declares no execution-right sample"
        );
    }).await;
}

fn fresh(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a fresh commit");
    };
    version
}

#[tokio::test]
async fn comparison_clock_fences_an_expired_run_without_changing_persisted_time() {
    with_mysql(|mut fixture| async move {
        fixture.load("clock-input").await;
        let session = &fixture.session;
        let token = fixture.claim().await;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &token).await.unwrap().unwrap();
        let fast = MysqlProvider::connect_with_test_clock_offset(
            fixture.options.clone(), NonZeroU32::MIN, BUDGET, 60.0,
        ).await.unwrap();
        assert_eq!(fast.lease_status(session, AGENT, &token).await.unwrap(), LeaseStatus::Lost);
        assert_eq!(fast.renew_lease(session, AGENT, &token).await.unwrap(), LeaseStatus::Lost);
        let rows = model_step(1, &[]);
        let commit = request(session, &token, opened.snapshot.version, &rows);
        assert!(matches!(fast.commit_run(commit).await, Err(StoreError::LeaseDenied)));
        assert!(fixture.sender.wake_target(session, AGENT).await.unwrap().is_none());
        let wake = fast.wake_target(session, AGENT).await.unwrap().unwrap();
        assert_eq!(wake.session_id, *session);
        assert_eq!(fast.runnable_page(1, None).await.unwrap().targets.len(), 1);
        assert!(matches!(
            fixture.sender.lease_status(session, AGENT, &token).await.unwrap(),
            LeaseStatus::Held { .. }
        ));

        let shifted = MysqlProvider::connect_with_test_clock_offset(
            fixture.options, NonZeroU32::MIN, BUDGET, 10.0,
        ).await.unwrap();
        assert!(matches!(
            shifted.renew_lease(session, AGENT, &token).await.unwrap(),
            LeaseStatus::Held { remaining_seconds } if (19.0..=20.0).contains(&remaining_seconds)
        ));
        let RunCommitOutcome::Committed { delta, .. } = shifted.commit_run(commit).await.unwrap()
        else { panic!("the unexpired claim must commit") };
        let (db_now, expires_at): (f64, f64) = query_as(
            "SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 0E0, expires_at
             FROM lease WHERE session_id = ? AND agent_id = ?",
        ).bind(session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert!((0.0..10.0).contains(&(db_now - delta.occurred_at)));
        assert!((20.0..=30.0).contains(&(expires_at - db_now)));
        assert!(shifted.release_lease(session, AGENT, &token).await.unwrap());
        let next = shifted.acquire_lease(session, AGENT, "shifted-worker").await.unwrap().unwrap();
        assert!((19.0..=20.0).contains(&next.remaining_seconds));
    }).await;
}

/// The version an exact replay's receipt names, for the assertions that
/// compare a replay against the version its original commit returned.
/// The observation watermark -- revision and reset revision -- read with the
/// same single-statement `ObserveStore` read the live stream uses, so a
/// replay or a refused stale request that moved it would show here.
async fn watermark(fixture: &Fixture) -> anywhere_engine_store::store::observe::ObservationWatermark {
    fixture
        .worker
        .observation_watermark_with_reset(
            ObserveAuthorization::Request(PRODUCT),
            ObserveTarget { session_id: &fixture.session, agent_id: AGENT },
        )
        .await
        .unwrap()
}

fn replayed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt { version, .. },
    } = outcome
    else {
        panic!("expected an exact replay");
    };
    version
}

// Count executions of the prepared writes on a fresh single-connection pool.
// These two checkpoints fit in the statement cache, and only the provider can
// add counts on that thread. COUNT_EXECUTE does not count PREPARE.
async fn checkpoint_writes(observer: &mut MySqlConnection, writer_thread: i64) -> [i64; 5] {
    let (journal, context, timeline_inserts, timeline_updates, agent) = query_as(
        "SELECT CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'INSERT INTO journal %', COUNT_EXECUTE, 0)), 0) AS SIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'INSERT INTO view_context %', COUNT_EXECUTE, 0)), 0) AS SIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'INSERT INTO view_timeline %', COUNT_EXECUTE, 0)), 0) AS SIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'UPDATE %view_timeline %', COUNT_EXECUTE, 0)), 0) AS SIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'UPDATE view_agent %', COUNT_EXECUTE, 0)), 0) AS SIGNED)
         FROM performance_schema.prepared_statements_instances WHERE OWNER_THREAD_ID = ?",
    )
    .bind(writer_thread)
    .fetch_one(observer)
    .await
    .unwrap();
    [journal, context, timeline_inserts, timeline_updates, agent]
}

fn write_delta(before: [i64; 5], after: [i64; 5]) -> [i64; 5] {
    std::array::from_fn(|i| after[i] - before[i])
}

#[tokio::test]
async fn checkpoint_batches_writes_and_folds_timeline_in_fact_order() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let [start, mut model] = model_step(1, &["A", "a "]);
        model.content["message"]["reasoning"] = json!("思考 \"quoted\" 🧪");
        // This batch needs no persisted tool card for the dispatch: its own
        // model row creates the card, with the model's original coordinate.
        let model = [start, model, dispatch("A")];
        let writer = MysqlProvider::connect(fixture.options.clone(), NonZeroU32::MIN, BUDGET)
            .await.unwrap();
        let thread: i64 = query_scalar("SELECT CAST(MAX(THREAD_ID) AS SIGNED)
            FROM performance_schema.threads WHERE PROCESSLIST_DB = DATABASE()")
            .fetch_one(&mut fixture.observer).await.unwrap();
        let before = checkpoint_writes(&mut fixture.observer, thread).await;
        let open = fresh(writer.commit_run(request(&fixture.session, &lease, initial, &model)).await.unwrap());
        let after_open = checkpoint_writes(&mut fixture.observer, thread).await;
        let end = [dispatch("a "), tool_end("a ", "completed"), tool_end("A", "completed"), step_end(1), run_end()];
        let closed = fresh(writer.commit_run(request(&fixture.session, &lease, open, &end)).await.unwrap());
        let after_close = checkpoint_writes(&mut fixture.observer, thread).await;

        let cards: Vec<(String, i64, i64, i64, String, String)> = query_as(
            "SELECT entry_key COLLATE utf8mb4_0900_ai_ci, seq, idx, last_seq,
                    kind COLLATE utf8mb4_0900_ai_ci, payload FROM view_timeline
             WHERE run_id = 'original' AND kind <> 'input.received' ORDER BY seq, idx",
        )
        .fetch_all(&mut fixture.observer).await.unwrap();
        let coords: Vec<_> = cards.iter().map(|(key, seq, idx, last, kind, _)|
            (key.as_str(), *seq, *idx, *last, kind.as_str())).collect();
        let call_seq = i64::try_from(initial.journal_seq + 2).unwrap();
        let terminal_seq = i64::try_from(closed.journal_seq).unwrap();
        assert_eq!(coords, [
            (RUN, i64::try_from(initial.journal_seq - 1).unwrap(), 0, terminal_seq, "run"),
            (&format!("card:{call_seq}:reasoning"), call_seq, 0, call_seq, "model.call.reasoning"),
            (&format!("card:{call_seq}"), call_seq, 1, call_seq, "model.call.content"),
            ("tool:A", call_seq, 2, terminal_seq - 2, "tool.ended"),
            ("tool:a ", call_seq, 3, terminal_seq - 3, "tool.ended"),
        ]);
        let run: Value = serde_json::from_str(&cards[0].5).unwrap();
        assert_eq!(run["rewind_to_seq"], 0);
        assert_eq!(run["fork_to_seq"], terminal_seq);
        let reasoning: Value = serde_json::from_str(&cards[1].5).unwrap();
        assert_eq!(reasoning["reasoning"], "思考 \"quoted\" 🧪");
        for card in &cards[3..] {
            let tool: Value = serde_json::from_str(&card.5).unwrap();
            assert_eq!(tool["arguments"]["sent"], true);
            assert_eq!(tool["result_seq"], card.3);
        }
        let context: Vec<i64> = query_scalar("SELECT seq FROM view_context WHERE seq >= ? ORDER BY seq, idx")
            .bind(call_seq).fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(context, [call_seq, terminal_seq - 3, terminal_seq - 2]);
        assert_eq!(
            replayed(
                fixture
                    .worker
                    .commit_run(request(&fixture.session, &lease, open, &end))
                    .await
                    .unwrap()
            ),
            closed
        );
        // The main agent's one projection write advances both its own
        // bound and the session's sequence allocation watermark.
        assert_eq!(
            (write_delta(before, after_open), write_delta(after_open, after_close)),
            ([1, 1, 1, 0, 1], [1, 1, 0, 1, 1]),
            "server-executed journal/context/timeline-insert/timeline-update/agent writes per checkpoint",
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_replays_while_its_lease_row_is_locked() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let rows = model_step(1, &[]);
        let batch = || request(&fixture.session, &lease, initial, &rows);
        let committed = fresh(fixture.worker.commit_run(batch()).await.unwrap());

        fixture.observer.execute("START TRANSACTION").await.unwrap();
        let locked: i64 = query_scalar("SELECT CAST(1 AS SIGNED) FROM lease FOR UPDATE")
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(locked, 1);
        let replay = tokio::time::timeout(Duration::from_secs(2), fixture.worker.commit_run(batch())).await;
        fixture.observer.execute("ROLLBACK").await.unwrap();
        assert_eq!(
            replayed(
                replay
                    .expect("an exact receipt must not wait for its lease")
                    .unwrap()
            ),
            committed
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'model.call'").await, 1);
    }).await;
}

#[tokio::test]
async fn checkpoint_rolls_back_across_payload_chunks_and_preserves_the_reactive_guard() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let reason = "字\"".repeat(65_536);
        let overflow = |step| [
            row(RunRowKind::StepStarted, &format!("start-{step}"), json!({})),
            row(RunRowKind::ModelCall, &format!("model-{step}"), json!({
                "outcome": "failed", "attempts": 1, "retries": [],
                "failure_kind": "context_overflow", "reason": reason,
            })),
            row(RunRowKind::StepEnded, &format!("close-{step}"), json!({"outcome": "failed"})),
        ];
        let first = overflow(1);
        fixture.execute("CREATE TRIGGER fail_last_fact BEFORE INSERT ON journal FOR EACH ROW
            BEGIN IF NEW.type = 'step.ended' THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture last fact failure';
            END IF; END").await;
        assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &first)).await,
            Err(StoreError::Backend(_))));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type IN ('model.call', 'step.started')").await, 0);
        assert_eq!(fixture.worker.confirm_run_commit(request(&fixture.session, &lease, initial, &first)).await.unwrap(), None);
        fixture.execute("DROP TRIGGER fail_last_fact").await;
        let committed = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &first)).await.unwrap());
        assert_eq!(fixture.count("SELECT reactive_overflow_step FROM view_agent").await, 1);
        let stored: String = query_scalar("SELECT content FROM journal WHERE type = 'model.call'")
            .fetch_one(&mut fixture.observer).await.unwrap();
        let content: Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(content["reason"], reason);
        assert_eq!(
            fixture
                .worker
                .confirm_run_commit(request(&fixture.session, &lease, initial, &first))
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(committed)
        );
        assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &lease, committed, &overflow(2))).await,
            Err(StoreError::RequestConflict)));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'model.call'").await, 1);
        assert_eq!(fixture.count("SELECT reactive_overflow_step FROM view_agent").await, 1);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_failure_rolls_back_cold_start_and_lost_wakeup_releases_lease() {
    with_mysql(async |mut fixture| {
        let only = fixture.load("only").await;
        let token = fixture.claim().await;
        fixture
            .execute(
                "CREATE TRIGGER fail_intake BEFORE UPDATE ON view_agent FOR EACH ROW
            BEGIN IF NEW.folded_through <> OLD.folded_through THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture projection failure'; END IF; END",
            )
            .await;
        assert!(matches!(
            fixture
                .worker
                .open_run(&fixture.session, AGENT, RUN, &token)
                .await,
            Err(StoreError::Backend(_))
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_context").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 1);
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM view_agent WHERE status = 'idle' AND rev = 2")
                .await,
            1
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 1);
        fixture.execute("DROP TRIGGER fail_intake").await;
        query("UPDATE inbox SET wake = 0 WHERE arrival = ?")
            .bind(only.arrival)
            .execute(&mut fixture.observer)
            .await
            .unwrap();
        assert!(
            fixture
                .worker
                .open_run(&fixture.session, AGENT, RUN, &token)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_checks_expiry_after_the_physical_lease_lock_before_writing() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let version = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        fixture.execute("CREATE TRIGGER reject_early_write BEFORE INSERT ON journal FOR EACH ROW
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'expired checkpoint attempted a write'").await;
        fixture.execute("START TRANSACTION").await;
        let locked: i64 = query_scalar(
            "SELECT CAST(1 AS SIGNED) FROM view_agent WHERE main_session_id = ? FOR UPDATE",
        )
        .bind(&fixture.session)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(locked, 1);
        let model = model_step(1, &[]);
        let commit = fixture.worker.commit_run(request(&fixture.session, &lease, version, &model));
        tokio::pin!(commit);
        let waiting = async {
            loop {
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                        JOIN performance_schema.data_locks AS l
                          ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                        WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
                ).fetch_one(&mut fixture.observer).await.unwrap();
                if waiting {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            _ = &mut commit => panic!("the checkpoint must wait for the session row"),
            waited = tokio::time::timeout(BUDGET, waiting) => waited.unwrap(),
        }
        // The expiry lies after the guard statement started and before it
        // acquires the session row. That statement's clock is fixed at the
        // start, so the check after the wait is what refuses the write.
        fixture.observer.execute("UPDATE lease SET expires_at = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 0.2E0")
            .await.unwrap();
        tokio::time::timeout(BUDGET, async {
            loop {
                let expired: bool = query_scalar(
                    "SELECT expires_at <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) FROM lease",
                ).fetch_one(&mut fixture.observer).await.unwrap();
                if expired {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        fixture.observer.execute("COMMIT").await.unwrap();
        assert!(matches!(commit.await, Err(StoreError::LeaseDenied)));
        let calls: i64 = query_scalar("SELECT COUNT(*) FROM journal WHERE type = 'model.call'")
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(calls, 0);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_rolls_back_when_projection_wait_outlasts_the_lease() {
    for terminal in [false, true] {
        with_mysql(move |mut fixture| async move {
            fixture.load("initial").await;
            let lease = fixture.claim().await;
            let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
                .await.unwrap().unwrap().snapshot.version;
            let calls: &[&str] = if terminal { &[] } else { &["call"] };
            let model = model_step(1, calls);
            let open = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &model)).await.unwrap());
            let rows = if terminal { vec![step_end(1), run_end()] } else { vec![dispatch("call")] };
            let entry_key = if terminal { RUN } else { "tool:call" };
            let mut clock = MySqlConnection::connect_with(&fixture.options).await.unwrap();
            fixture.execute("SET @fixture_lease_token = (SELECT token FROM lease)").await;
            fixture.execute("START TRANSACTION").await;
            let last_seq: i64 = query_scalar("SELECT last_seq FROM view_timeline WHERE entry_key = ? FOR UPDATE")
                .bind(entry_key).fetch_one(&mut fixture.observer).await.unwrap();
            clock.execute("UPDATE lease SET expires_at = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 3E0")
                .await.unwrap();

            let watermark_before = watermark(&fixture).await;
            {
                let commit = fixture.worker.commit_run(request(&fixture.session, &lease, open, &rows));
                tokio::pin!(commit);
                let wait_for_expiry = async {
                    // This wait occurs after the checkpoint has staged its journal rows.
                    loop {
                        let (waiting, expired): (bool, bool) = query_as(
                            "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                                JOIN performance_schema.data_locks AS l
                                  ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                                WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_timeline'),
                                expires_at <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) FROM lease",
                        ).fetch_one(&mut clock).await.unwrap();
                        if waiting && expired {
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                };
                tokio::select! {
                    _ = &mut commit => panic!("the checkpoint must wait for its timeline row"),
                    result = tokio::time::timeout(BUDGET, wait_for_expiry) => result.unwrap(),
                }
                fixture.observer.execute("COMMIT").await.unwrap();
                assert!(matches!(commit.await, Err(StoreError::LeaseDenied)));
            }
            assert_eq!(fixture.count("SELECT MAX(seq) FROM journal").await, open.journal_seq as i64);
            assert_eq!(fixture.count("SELECT rev FROM view_agent WHERE status = 'running'").await, open.revision as i64);
            let persisted: i64 = query_scalar("SELECT last_seq FROM view_timeline WHERE entry_key = ?")
                .bind(entry_key).fetch_one(&mut fixture.observer).await.unwrap();
            assert_eq!(persisted, last_seq);
            assert_eq!(fixture.count("SELECT COUNT(*) FROM lease WHERE token = @fixture_lease_token").await, 1);
            // A closing batch refused under a really expired, unclaimed lease
            // leaves the observation watermark -- revision and reset revision
            // alike -- exactly where it was. (Real database clock: the fixture
            // waited for `expires_at <= now` above, it did not move the clock.)
            //
            // Scope of this evidence: the refused batch is `[step_end, run_end]`
            // -- a step end and the Run end, with no `ModelCall` in the batch.
            // The refusal is decided on the credential, so it holds for any
            // batch, but this is NOT the scenario's original text-close batch
            // `[model.call, step.ended, run.ended]`; that exact shape is
            // refused on PostgreSQL (`postgres_expired_lease_nobody_took_over…`)
            // and on SQLite (`stale_terminal_requests…`). Do not read this
            // case as covering the original closing reply.
            assert_eq!(
                watermark(&fixture).await,
                watermark_before,
                "a refused expired credential does not move the observation watermark"
            );
        }).await;
    }
}

// @scenario run-terminal-boundary@7cfd7a5aae8fdc69
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_retry_replays_after_waiting_with_an_expired_lease() {
    with_mysql(async |mut fixture| {
        fixture.load("terminal-retry").await;
        let session = &fixture.session;
        let lease = fixture.claim().await;
        let opened = fixture.worker.open_run(session, AGENT, RUN, &lease)
            .await.unwrap().unwrap();
        let model = model_step(1, &[]);
        let expected = fresh(fixture.worker.commit_run(
            request(session, &lease, opened.snapshot.version, &model),
        ).await.unwrap());
        let retrying_node = MysqlProvider::connect_with_test_clock_offset(
            fixture.options.clone(), NonZeroU32::MIN, BUDGET, 60.0,
        ).await.unwrap();
        assert_eq!(retrying_node.lease_status(session, AGENT, &lease).await.unwrap(), LeaseStatus::Lost);

        // Park the real terminal write after its lease DELETE, before COMMIT.
        fixture.observer.execute(raw_sql(
            "CREATE TRIGGER park_terminal AFTER DELETE ON lease FOR EACH ROW
             BEGIN
                IF NOT (GET_LOCK(CONCAT(DATABASE(), ':lease-deleted'), 0) <=> 1)
                    OR NOT (GET_LOCK(CONCAT(DATABASE(), ':terminal-go'), 10) <=> 1) THEN
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'terminal test gate timed out';
                END IF;
                DO RELEASE_LOCK(CONCAT(DATABASE(), ':terminal-go'));
                DO RELEASE_LOCK(CONCAT(DATABASE(), ':lease-deleted'));
             END",
        )).await.unwrap();
        let held: i64 = query_scalar("SELECT CAST(GET_LOCK(CONCAT(DATABASE(), ':terminal-go'), 0) AS SIGNED)")
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(held, 1);

        let terminal = [step_end(1), run_end()];
        let batch = || request(session, &lease, expected, &terminal);
        let original = fixture.worker.commit_run(batch());
        tokio::pin!(original);
        let deleted = async {
            loop {
                let parked: bool = query_scalar("SELECT IS_USED_LOCK(CONCAT(DATABASE(), ':lease-deleted')) IS NOT NULL")
                    .fetch_one(&mut fixture.observer).await.unwrap();
                if parked {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            result = &mut original => panic!("terminal write did not park after lease deletion: {result:?}"),
            result = tokio::time::timeout(BUDGET, deleted) => result.unwrap(),
        }

        let retry = retrying_node.commit_run(batch());
        tokio::pin!(retry);
        let waiting = async {
            loop {
                let blocked: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                        JOIN performance_schema.data_locks AS l
                          ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                        WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
                ).fetch_one(&mut fixture.observer).await.unwrap();
                if blocked {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            result = &mut retry => panic!("retry did not wait for the session lock: {result:?}"),
            result = &mut original => panic!("terminal write left the gate too early: {result:?}"),
            result = tokio::time::timeout(BUDGET, waiting) => result.unwrap(),
        }
        let released: i64 = query_scalar("SELECT CAST(RELEASE_LOCK(CONCAT(DATABASE(), ':terminal-go')) AS SIGNED)")
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(released, 1);

        let (original, retry) = tokio::join!(original, retry);
        let committed = fresh(original.unwrap());
        assert_eq!(replayed(retry.unwrap()), committed);
        let next = model_step(2, &[]);
        assert!(matches!(retrying_node.commit_run(request(session, &lease, committed, &next)).await,
            Err(StoreError::LeaseDenied)));
        let (terminal_count, lease_count): (i64, i64) = query_as(
            "SELECT (SELECT COUNT(*) FROM journal WHERE type = 'run.ended'), (SELECT COUNT(*) FROM lease)",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!((terminal_count, lease_count), (1, 0));
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_steps_merge_cross_node_admission_and_replay_terminal_batch_exactly() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let mut expected = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        assert_eq!(expected, version(3, 3));
        for step in 1..=3 {
            if step == 2 {
                fixture.load("cross-node").await;
                let mut colliding = model_step(2, &[]);
                colliding[0].source_key = "start-1".into();
                assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &lease, expected, &colliding)).await,
                    Err(StoreError::RequestConflict)));
            }
            let model = model_step(step, &[]);
            let RunCommitOutcome::Committed { previous, version: open, delta, .. } = fixture.worker
                .commit_run(request(&fixture.session, &lease, expected, &model)).await.unwrap() else {
                panic!("expected a new model step");
            };
            assert_eq!(previous.journal_seq, expected.journal_seq);
            assert_eq!(previous.revision, expected.revision + u64::from(step == 2));
            assert_eq!(open, version(previous.revision + 1, previous.journal_seq + 2));
            assert!(matches!(delta.step, Some(RunCommitStep::Open { number, .. }) if number.get() == step));
            assert_eq!(delta.messages.len(), 1);
            if step < 3 {
                let step_end = [step_end(step)];
                let closed = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, open, &step_end)).await.unwrap());
                assert_eq!(closed, version(open.revision, open.journal_seq + 1));
                let intake = fixture.worker.intake_step(&fixture.session, AGENT, RUN, &lease).await.unwrap();
                assert_eq!(intake.previous, closed);
                if step == 2 {
                    assert_eq!(intake.messages[0]["content"], "cross-node");
                    assert_eq!(intake.version, version(closed.revision + 1, closed.journal_seq + 1));
                } else {
                    assert_eq!(intake.version, closed);
                    assert!(intake.messages.is_empty());
                }
                expected = intake.version;
            } else {
                expected = open;
            }
        }
        let end = [step_end(3), run_end()];
        assert_eq!(fixture.worker.confirm_terminal_commit(request(&fixture.session, &lease, expected, &end)).await.unwrap(), None);
        assert!(matches!(fixture.worker.confirm_terminal_commit(request(&fixture.session, &lease, expected, &end[..1])).await,
            Err(StoreError::RequestConflict)));
        let terminal = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, expected, &end)).await.unwrap());
        assert_eq!(terminal, version(expected.revision + 1, expected.journal_seq + 2));
        assert_eq!(fixture.worker.lease_status(&fixture.session, AGENT, &lease).await.unwrap(), LeaseStatus::Lost);
        fixture.load("next").await;
        let replacement = fixture.sender.acquire_lease(&fixture.session, AGENT, "replacement").await.unwrap().unwrap().token;
        let next = fixture.sender.open_run(&fixture.session, AGENT, "next-run", &replacement).await.unwrap().unwrap();
        assert_eq!(next.kind, OpenedRunKind::Started);
        assert_eq!(next.snapshot.context.len(), 6);
        assert_eq!(next.snapshot.context.last().unwrap()["content"], "next");
        let reloaded = fixture.sender.read_run_snapshot(&fixture.session, AGENT, "next-run", &replacement).await.unwrap();
        assert_eq!(next.snapshot.context, reloaded.context);
        assert_eq!(next.snapshot.context_coordinates, reloaded.context_coordinates);
        assert_eq!(next.snapshot.step, 0);
        fixture.execute("START TRANSACTION").await;
        assert_eq!(fixture.count("SELECT CAST(1 AS SIGNED) FROM view_agent FOR UPDATE").await, 1);
        assert_eq!(
            fixture
                .sender
                .confirm_terminal_commit(request(&fixture.session, &lease, expected, &end))
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(terminal)
        );
        fixture.execute("COMMIT").await;
        // The observation watermark before the replay: the same single-statement
        // read the live stream uses, so a replay that moved it would show here.
        let endings_before = fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await;
        let watermark_before = fixture.sender.observation_watermark_with_reset(
            ObserveAuthorization::Request(PRODUCT),
            ObserveTarget { session_id: &fixture.session, agent_id: AGENT },
        ).await.unwrap();
        let RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt { version, first_seq, preceding },
        } = fixture
            .sender
            .commit_run(request(&fixture.session, &lease, expected, &end))
            .await
            .unwrap()
        else {
            panic!("expected an exact replay")
        };
        assert_eq!(version, terminal);
        // The receipt names the original batch's own first Journal sequence and
        // the last sequence recorded strictly before it by this subject.
        assert_eq!(first_seq.get(), expected.journal_seq + 1);
        assert_eq!(preceding, Some(std::num::NonZeroU64::new(expected.journal_seq).unwrap()));
        // The replay wrote nothing: exactly one official ending, and the
        // observation watermark -- revision and reset revision alike -- is
        // exactly what it was.
        assert_eq!(endings_before, 1, "exactly one official ending");
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, endings_before);
        assert_eq!(
            fixture.sender.observation_watermark_with_reset(
                ObserveAuthorization::Request(PRODUCT),
                ObserveTarget { session_id: &fixture.session, agent_id: AGENT },
            ).await.unwrap(),
            watermark_before,
            "a replay does not move the observation watermark"
        );
        let mut altered = end.clone();
        altered[0].content["outcome"] = json!("failed");
        for invalid in [&altered[..], &end[1..]] {
            assert!(matches!(fixture.sender.confirm_terminal_commit(request(&fixture.session, &lease, expected, invalid)).await,
                Err(StoreError::RequestConflict)));
            assert!(matches!(fixture.sender.commit_run(request(&fixture.session, &replacement, expected, invalid)).await,
                Err(StoreError::RequestConflict)));
        }
        let watermark_before = watermark(&fixture).await;
        assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &lease, next.snapshot.version, &model_step(4, &[]))).await,
            Err(StoreError::LeaseDenied)));
        assert!(matches!(fixture.sender.lease_status(&fixture.session, AGENT, &replacement).await.unwrap(), LeaseStatus::Held { .. }));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, 1);
        // The original node's request, refused now against the successor, does
        // not move the observation watermark either. (Controlled simulation:
        // the lease was made due with `expires_at = 0` and then replaced.)
        //
        // Scope of this evidence: the refused request is `model_step(4)`, a
        // plain model step, and the replayed batch is `[step_end(3), run_end()]`
        // -- step 3's model reply was committed earlier in its own batch. So
        // the credential refusal and the exact-replay receipt are both proved,
        // but the batch that carries the original closing reply together with
        // its step end and Run end is not what is refused here. Do not read
        // this case as covering the scenario's original text-close batch.
        assert_eq!(
            watermark(&fixture).await,
            watermark_before,
            "a refused replaced credential does not move the observation watermark"
        );
    }).await;
}

async fn step_recovery_table_writes(fixture: &mut Fixture) -> (i64, i64) {
    query_as(
        "SELECT CAST(COALESCE(SUM(COUNT_INSERT), 0) AS SIGNED),
                CAST(COALESCE(SUM(COUNT_DELETE), 0) AS SIGNED)
         FROM performance_schema.table_io_waits_summary_by_table
         WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_run_step'",
    )
    .fetch_one(&mut fixture.observer)
    .await
    .unwrap()
}

#[tokio::test]
async fn damaged_inline_dispatch_rejects_takeover_instead_of_reissuing_a_tool() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let [start, model] = model_step(1, &["sent"]);
        let rows = [start, model, dispatch("sent")];
        let open = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &rows)).await.unwrap());
        let raw: String = query_scalar("SELECT step_recovery FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        let facts: Vec<Value> = serde_json::from_str(&raw).unwrap();
        assert_eq!(facts.len(), 2);
        assert_eq!(facts[1][2], "tool.dispatched");
        fixture.execute("UPDATE lease SET expires_at = 0").await;
        let new = fixture.sender.acquire_lease(&fixture.session, AGENT, "takeover").await.unwrap().unwrap().token;
        for (field, bad) in [(0, facts[0][0].clone()), (1, json!("another-run")), (3, json!(2)), (7, json!("damaged"))] {
            let mut changed = facts.clone();
            changed[1][field] = bad;
            query("UPDATE view_agent SET step_recovery = ? WHERE session_id = ? AND agent_id = ?")
                .bind(serde_json::to_string(&changed).unwrap()).bind(&fixture.session).bind(AGENT)
                .execute(&mut fixture.observer).await.unwrap();
            assert!(matches!(fixture.sender.open_run(&fixture.session, AGENT, "ignored", &new).await,
                Err(StoreError::InconsistentState)), "invalid recovery field {field}");
        }
        query("UPDATE view_agent SET step_recovery = ? WHERE session_id = ? AND agent_id = ?")
            .bind(raw).bind(&fixture.session).bind(AGENT).execute(&mut fixture.observer).await.unwrap();
        let snapshot = fixture.sender.read_run_snapshot(&fixture.session, AGENT, RUN, &new).await.unwrap();
        assert_eq!(snapshot.version, open);
        assert!(matches!(snapshot.open_step.unwrap().tools[0].state, CommittedToolState::Dispatched { .. }));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'tool.dispatched'").await, 1);
    }).await;
}

#[tokio::test]
async fn step_recovery_small_tool_run_uses_no_recovery_table_writes() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let old = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &old)
            .await.unwrap().unwrap().snapshot.version;
        let before = step_recovery_table_writes(&mut fixture).await;
        let [start, model] = model_step(1, &["sent"]);
        let open_rows = [start, model, dispatch("sent")];
        let open = fresh(fixture.worker.commit_run(request(&fixture.session, &old, initial, &open_rows))
            .await.unwrap());
        let after_open = step_recovery_table_writes(&mut fixture).await;

        fixture.execute("UPDATE lease SET expires_at = 0").await;
        let new = fixture.sender.acquire_lease(&fixture.session, AGENT, "takeover")
            .await.unwrap().unwrap().token;
        assert_ne!(old, new);
        let resumed = fixture.sender.open_run(&fixture.session, AGENT, "ignored", &new)
            .await.unwrap().unwrap();
        assert_eq!((resumed.kind, resumed.run_id.as_str(), resumed.snapshot.version),
            (OpenedRunKind::Resumed, RUN, open));
        let step = resumed.snapshot.open_step.unwrap();
        assert_eq!(step.reply.unwrap()["content"], "fixture reply");
        assert_eq!(step.tools.len(), 1);
        assert_eq!(step.tools[0].call_id, "sent");
        assert!(matches!(&step.tools[0].state, CommittedToolState::Dispatched { content }
            if content["arguments"]["sent"] == true));

        let close_rows = [tool_end("sent", "completed"), step_end(1)];
        assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &old, open, &close_rows)).await,
            Err(StoreError::LeaseDenied)));
        let closed = fresh(fixture.sender.commit_run(request(&fixture.session, &new, open, &close_rows))
            .await.unwrap());
        assert_eq!(closed.journal_seq, open.journal_seq + 2);
        let after_close = step_recovery_table_writes(&mut fixture).await;
        assert_eq!(replayed(fixture.sender.commit_run(request(&fixture.session, &new, open, &close_rows))
            .await.unwrap()), closed);
        let between = fixture.sender.read_run_snapshot(&fixture.session, AGENT, RUN, &new).await.unwrap();
        assert_eq!(between.version, closed);
        assert!(between.open_step.is_none());
        assert_eq!(between.last_step_ended.unwrap().number.get(), 1);
        assert_eq!(between.context.last().unwrap()["content"], "fixture result");

        let end_rows = [run_end()];
        let terminal = fresh(fixture.sender.commit_run(request(&fixture.session, &new, closed, &end_rows))
            .await.unwrap());
        assert_eq!(terminal.journal_seq, closed.journal_seq + 1);
        let receipt = fixture.sender.confirm_terminal_commit(request(&fixture.session, &new, closed, &end_rows))
            .await.unwrap().unwrap();
        assert_eq!(receipt.version, terminal);
        assert_eq!(receipt.first_seq.get(), terminal.journal_seq);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(closed.journal_seq));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_agent WHERE step_recovery IS NOT NULL").await, 0);
        let after_terminal = step_recovery_table_writes(&mut fixture).await;
        assert!(before == after_open && before == after_close && before == after_terminal,
            "view_run_step (COUNT_INSERT, COUNT_DELETE): before={before:?}, open={after_open:?}, close={after_close:?}, terminal={after_terminal:?}");
    }).await;
}

#[tokio::test]
async fn step_recovery_overflow_preserves_the_previous_closed_step_on_takeover() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let old = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &old)
            .await.unwrap().unwrap().snapshot.version;
        let before = step_recovery_table_writes(&mut fixture).await;
        let [start, model] = model_step(1, &[]);
        let closed_rows = [start, model, step_end(1)];
        let closed = fresh(fixture.worker.commit_run(request(&fixture.session, &old, initial, &closed_rows))
            .await.unwrap());
        let after_small_step = step_recovery_table_writes(&mut fixture).await;
        let before_overflow = fixture.worker.read_run_snapshot(&fixture.session, AGENT, RUN, &old)
            .await.unwrap();
        let expected_closed_step = before_overflow.last_step_ended.unwrap();

        // Fewer than 32 Ki characters, but over 32 KiB in UTF-8.
        let large_reply = "界".repeat(12 * 1024);
        let [start, mut model] = model_step(2, &["big"]);
        model.content.get_mut("message").unwrap()["content"] = json!(&large_reply);
        let open_rows = [start, model, dispatch("big")];
        let open = fresh(fixture.worker.commit_run(request(&fixture.session, &old, closed, &open_rows))
            .await.unwrap());
        let after_overflow = step_recovery_table_writes(&mut fixture).await;
        assert!(after_overflow.0 > after_small_step.0, "overflow must write the recovery table");

        let stored: Vec<(i64, String)> = query_as(
            "SELECT step, type COLLATE utf8mb4_0900_ai_ci
             FROM view_run_step WHERE product_id = ? AND session_id = ? AND agent_id = ? AND run_id = ?
             ORDER BY seq",
        )
        .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(RUN)
        .fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(stored, [
            (1, "step.ended".to_owned()),
            (2, "model.call".to_owned()),
            (2, "tool.dispatched".to_owned()),
        ]);

        fixture.execute("UPDATE lease SET expires_at = 0").await;
        let new = fixture.sender.acquire_lease(&fixture.session, AGENT, "takeover")
            .await.unwrap().unwrap().token;
        let resumed = fixture.sender.open_run(&fixture.session, AGENT, "ignored", &new)
            .await.unwrap().unwrap();
        assert_eq!((resumed.kind, resumed.run_id.as_str(), resumed.snapshot.version),
            (OpenedRunKind::Resumed, RUN, open));
        let recovered_closed_step = resumed.snapshot.last_step_ended.unwrap();
        assert_eq!(recovered_closed_step.number.get(), 1);
        assert_eq!(recovered_closed_step.content, expected_closed_step.content);
        let step = resumed.snapshot.open_step.unwrap();
        assert_eq!(step.reply.unwrap()["content"].as_str(), Some(large_reply.as_str()));
        assert_eq!(step.tools.len(), 1);
        assert_eq!(step.tools[0].call_id, "big");
        assert!(matches!(&step.tools[0].state, CommittedToolState::Dispatched { content }
            if content["arguments"]["sent"] == true));

        let end_rows = [tool_end("big", "completed"), step_end(2), run_end()];
        let terminal = fresh(fixture.sender.commit_run(request(&fixture.session, &new, open, &end_rows))
            .await.unwrap());
        assert_eq!(replayed(fixture.worker.commit_run(request(&fixture.session, &new, open, &end_rows))
            .await.unwrap()), terminal);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_run_step").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
        assert_eq!(after_small_step, before, "the previous closed step must start in inline recovery");
    }).await;
}

// @scenario journal-lease-expired@0e8e02cee55c95d1
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn takeover_reads_open_step_tool_states_and_failed_terminal_release_rolls_back() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let old = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &old)
            .await.unwrap().unwrap().snapshot.version;
        // Case and trailing spaces are distinct call identities in MySQL as well.
        let model = model_step(1, &["pending", "sent", "A", "a "]);
        let RunCommitOutcome::Committed { version: open, delta, .. } =
            fixture.worker.commit_run(request(&fixture.session, &old, initial, &model)).await.unwrap()
        else { panic!("expected model commit") };
        let mut expected_reply = model[1].content["message"].clone();
        expected_reply["timestamp"] = json!(delta.occurred_at);
        let tools = [dispatch("sent"), dispatch("A"), dispatch("a "), tool_end("a ", "completed"), tool_end("A", "completed")];
        let open = fresh(fixture.worker.commit_run(request(&fixture.session, &old, open, &tools)).await.unwrap());
        fixture.load("next-input").await;
        fixture.execute("UPDATE lease SET expires_at = 0").await;
        assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &old, open, &[step_end(1)])).await,
            Err(StoreError::LeaseDenied)));
        let new = fixture.sender.acquire_lease(&fixture.session, AGENT, "takeover").await.unwrap().unwrap().token;
        let resumed = fixture.sender.open_run(&fixture.session, AGENT, "ignored", &new).await.unwrap().unwrap();
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.run_id, RUN);
        assert_eq!(resumed.snapshot.version, version(open.revision + 1, open.journal_seq));
        assert_eq!(resumed.snapshot.context.len(), 4);
        let step = resumed.snapshot.open_step.unwrap();
        assert_eq!(step.reply.as_ref(), Some(&expected_reply));
        assert_eq!(step.tools.iter().map(|tool| tool.call_id.as_str()).collect::<Vec<_>>(), ["pending", "sent", "A", "a "]);
        assert_eq!(step.tools[0].state, CommittedToolState::Pending);
        assert!(matches!(&step.tools[1].state, CommittedToolState::Dispatched { content } if content["arguments"]["sent"] == true));
        assert!(matches!(&step.tools[2].state, CommittedToolState::Ended { .. }));
        assert_eq!(step.completed_tools.iter().map(|message| message["tool_call_id"].as_str().unwrap()).collect::<Vec<_>>(), ["a ", "A"]);
        assert!(matches!(fixture.sender.intake_step(&fixture.session, AGENT, RUN, &new).await,
            Err(StoreError::RequestConflict)));
        assert!(matches!(fixture.sender.commit_run(request(&fixture.session, &new, open, &[step_end(1)])).await,
            Err(StoreError::RequestConflict)));

        let mut unknown = tool_end("sent", "interrupted");
        unknown.content.insert("interruption".into(), json!("unknown"));
        let closed = fresh(fixture.sender.commit_run(request(&fixture.session, &new, open,
            &[tool_end("pending", "denied"), unknown, step_end(1)])).await.unwrap());
        let between = fixture.sender.open_run(&fixture.session, AGENT, "ignored", &new).await.unwrap().unwrap();
        assert!(between.snapshot.open_step.is_none());
        assert_eq!(between.snapshot.last_step_ended.unwrap().number.get(), 1);
        assert!(matches!(fixture.sender.commit_run(request(&fixture.session, &new, closed, &model_step(2, &["A"]))).await,
            Err(StoreError::RequestConflict)));
        let later = fixture.sender.intake_step(&fixture.session, AGENT, RUN, &new).await.unwrap();
        assert_eq!(later.messages[0]["content"], "next-input");
        fixture.execute("CREATE TRIGGER fail_release BEFORE DELETE ON lease FOR EACH ROW
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture release failure'").await;
        let end = [run_end()];
        assert!(matches!(fixture.sender.commit_run(request(&fixture.session, &new, later.version, &end)).await,
            Err(StoreError::Backend(_))));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'run.ended'").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 1);
        let still_running = fixture.sender.open_run(&fixture.session, AGENT, "ignored", &new).await.unwrap().unwrap();
        assert_eq!(still_running.snapshot.version, later.version);
        fixture.execute("DROP TRIGGER fail_release").await;
        fresh(fixture.sender.commit_run(request(&fixture.session, &new, later.version, &end)).await.unwrap());
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_transport_resumes_original_run_and_does_not_cross_its_terminal_boundary() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let old = fixture.claim().await;
        let start = fixture
            .worker
            .open_run(&fixture.session, AGENT, RUN, &old)
            .await
            .unwrap()
            .unwrap()
            .snapshot;
        assert!(start.last_model_transport.is_none());
        let mut model = model_step(1, &[]);
        model[1].content.insert(
            "transport".into(),
            json!({
                "run_id": "unrelated", "source": "mock", "data": {"cursor": "first"},
            }),
        );
        assert!(matches!(
            fixture
                .worker
                .commit_run(request(&fixture.session, &old, start.version, &model))
                .await,
            Err(StoreError::RequestConflict)
        ));
        let continuation = json!({"run_id": RUN, "source": "mock", "data": {"cursor": "first"}});
        model[1]
            .content
            .insert("transport".into(), continuation.clone());
        let open = fresh(
            fixture
                .worker
                .commit_run(request(&fixture.session, &old, start.version, &model))
                .await
                .unwrap(),
        );
        let mut between = fresh(
            fixture
                .worker
                .commit_run(request(&fixture.session, &old, open, &[step_end(1)]))
                .await
                .unwrap(),
        );
        fixture.execute("UPDATE lease SET expires_at = 0").await;
        let new = fixture
            .sender
            .acquire_lease(&fixture.session, AGENT, "takeover")
            .await
            .unwrap()
            .unwrap()
            .token;
        let resumed = fixture
            .sender
            .open_run(&fixture.session, AGENT, "ignored", &new)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.snapshot.version, between);
        assert_eq!(resumed.snapshot.last_model_transport, Some(continuation));

        let model = model_step(2, &[]);
        let open = fresh(
            fixture
                .sender
                .commit_run(request(&fixture.session, &new, between, &model))
                .await
                .unwrap(),
        );
        let resumed = fixture
            .sender
            .open_run(&fixture.session, AGENT, "ignored", &new)
            .await
            .unwrap()
            .unwrap();
        assert!(resumed.snapshot.last_model_transport.is_none());
        between = fresh(
            fixture
                .sender
                .commit_run(request(&fixture.session, &new, open, &[step_end(2)]))
                .await
                .unwrap(),
        );
        let mut model = model_step(3, &[]);
        model[1].content.insert(
            "transport".into(),
            json!({"run_id": RUN, "source": "mock", "data": {"cursor": "third"}}),
        );
        let open = fresh(
            fixture
                .sender
                .commit_run(request(&fixture.session, &new, between, &model))
                .await
                .unwrap(),
        );
        fresh(
            fixture
                .sender
                .commit_run(request(
                    &fixture.session,
                    &new,
                    open,
                    &[step_end(3), run_end()],
                ))
                .await
                .unwrap(),
        );
        assert_eq!(
            fixture
                .count(
                    "SELECT COUNT(*) FROM view_agent WHERE status = 'idle'
            AND last_model_transport IS NULL AND last_completed = finished_at"
                )
                .await,
            1
        );
        fixture.load("next").await;
        let next = fixture.claim().await;
        let restarted = fixture
            .worker
            .open_run(&fixture.session, AGENT, "next", &next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(restarted.kind, OpenedRunKind::Started);
        assert!(restarted.snapshot.last_model_transport.is_none());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hot_intake_rechecks_the_lease_after_waiting_for_the_session_row() {
    with_mysql(async |mut fixture| {
        fixture.load("start").await;
        let lease = fixture.claim().await;
        let opened = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap();
        fixture.load("queued").await;
        let version = head_state(&mut fixture).await;
        fixture.execute("CREATE TRIGGER reject_expired_intake BEFORE DELETE ON inbox FOR EACH ROW
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'expired intake attempted a write'").await;
        fixture.execute("START TRANSACTION").await;
        assert_eq!(fixture.count("SELECT CAST(1 AS SIGNED) FROM view_agent FOR UPDATE").await, 1);

        let worker = fixture.worker.clone();
        let session = fixture.session.clone();
        let read = tokio::spawn(async move { worker.intake_step(&session, AGENT, RUN, &lease).await });
        tokio::time::timeout(BUDGET, async {
            loop {
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                      JOIN performance_schema.data_locks AS l
                        ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                      WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent')",
                ).fetch_one(&mut fixture.observer).await.unwrap();
                if waiting {
                    break;
                }
                assert!(!read.is_finished(), "the intake must wait for the session row");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        fixture.execute("UPDATE lease SET expires_at = 0").await;
        fixture.execute("COMMIT").await;
        assert!(matches!(read.await.unwrap(), Err(StoreError::LeaseDenied)));
        assert_eq!(head_state(&mut fixture).await, version);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        fixture.execute("DROP TRIGGER reject_expired_intake").await;

        let ClaimedRun::Opened { grant, run } = fixture.sender.claim_run_with_boundary(
            PRODUCT.product_id, &fixture.session, AGENT, "unused", "successor", false,
            RunWriteGuard::unrestricted(),
        ).await.unwrap() else {
            panic!("the successor must resume the original Run");
        };
        assert_eq!(run.run_id, RUN);
        assert_eq!(run.snapshot.context, opened.snapshot.context);
        let intake = fixture.sender.intake_step(&fixture.session, AGENT, RUN, &grant.token).await.unwrap();
        assert_eq!(intake.messages[0]["content"], "queued");
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_rechecks_lease_on_the_database_clock_after_waiting_for_session_row() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        fixture.execute("START TRANSACTION").await;
        assert_eq!(
            fixture
                .count("SELECT CAST(1 AS SIGNED) FROM view_agent FOR UPDATE")
                .await,
            1
        );
        // Shorten the deadline on a separate autocommitted session. The explicit
        // database row lock stays held until a database read reports expiry.
        let mut clock = MySqlConnection::connect_with(&fixture.options)
            .await
            .unwrap();
        let changed =
            query("UPDATE lease SET expires_at = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 1E0")
                .execute(&mut clock)
                .await
                .unwrap();
        assert_eq!(changed.rows_affected(), 1);
        {
            let opening = fixture
                .worker
                .open_run(&fixture.session, AGENT, RUN, &lease);
            tokio::pin!(opening);
            let expired = async {
                loop {
                    let expired: bool = query_scalar(
                        "SELECT expires_at <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) FROM lease",
                    )
                    .fetch_one(&mut clock)
                    .await
                    .unwrap();
                    if expired {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            tokio::select! {
                _ = &mut opening => panic!("open must wait for the physical session row"),
                result = tokio::time::timeout(BUDGET, expired) => result.unwrap(),
            }
            fixture.observer.execute(raw_sql("COMMIT")).await.unwrap();
            assert!(matches!(opening.await, Err(StoreError::LeaseDenied)));
        }
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);
        let next = fixture.claim().await;
        assert!(
            fixture
                .worker
                .open_run(&fixture.session, AGENT, RUN, &next)
                .await
                .unwrap()
                .is_some()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_wake_receipt_and_patrol_use_the_same_selector() {
    with_mysql(async |mut fixture| {
        let declaration = declaration();
        let message = PreparedUserMessage {
            product: PRODUCT,
            session_id: &fixture.session,
            // The public entry addresses the session: the main agent is located
            // inside the write transaction.
            agent_id: "",
            request_id: "initial",
            body: "initial",
            title: None,
            config: &declaration,
            metadata: None,
        };
        let (located, decision) = fixture.sender.submit_pending_message(message).await.unwrap();
        assert_eq!(located, AGENT);
        let target = WakeTarget { session_id: fixture.session.clone(), agent_id: AGENT.into(), product_id: PRODUCT.product_id.into() };
        assert_eq!(decision.wake, Some(target.clone()));
        let MessageAdmission::Delivered(initial) = decision.admission else { panic!("expected a committed delivery") };
        // The same request number while its first submission is still queued
        // replays the first receipt and wakes nothing.
        let (_, retry) = fixture.worker.submit_pending_message(message).await.unwrap();
        assert_eq!(retry.admission, MessageAdmission::AlreadyDelivered(initial));
        assert!(retry.wake.is_none());
        let _lease = fixture.claim().await;
        let held = fixture.sender.submit_pending_message(PreparedUserMessage { request_id: "held", ..message }).await.unwrap().1;
        assert!(matches!(held.admission, MessageAdmission::Delivered(_)));
        assert!(held.wake.is_none());
        assert_eq!(fixture.worker.wake_target(&fixture.session, AGENT).await.unwrap(), None);
        assert!(fixture.worker.runnable_agents(1).await.unwrap().is_empty());
        fixture.execute("UPDATE lease SET expires_at = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) - 1E0").await;
        assert_eq!(fixture.worker.wake_target(&fixture.session, AGENT).await.unwrap(), Some(target));

        fixture.execute("INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
              folded_through, rev, agent_rev, inbox_rev)
            VALUES ('A-idle', 'main', 'mysql-run-fixture', 'created', 'idle', 1, 1, 1, 0),
                   ('a-running', 'main', 'mysql-run-fixture', 'created', 'running', 1, 1, 1, 0),
                   ('x-archived', 'main', 'mysql-run-fixture', 'created', 'running', 1, 1, 1, 0),
                   ('x-pending', 'main', 'mysql-run-fixture', 'pending', 'running', 1, 1, 1, 0),
                   ('x-no-wake', 'main', 'mysql-run-fixture', 'created', 'idle', 1, 1, 1, 0);
            INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal)
            VALUES ('mysql-run-fixture', 'A-idle', 'main', 'one', 'user_message', '', '', 1, '{}', 'one', '{}'),
                   ('mysql-run-fixture', 'A-idle', 'main', 'two', 'user_message', '', '', 1, '{}', 'two', '{}'),
                   ('mysql-run-fixture', 'x-no-wake', 'main', 'one', 'user_message', '', '', 0, '{}', 'one', '{}'),
                   ('mysql-run-fixture', 'x-no-wake', 'main', 'two', 'system_notice', '', '', 1, '{}', 'two', '{}');
            INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
            VALUES ('mysql-run-fixture', 'x-archived', 'other', 1);
            INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                folded_through, rev, agent_rev, inbox_rev)
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 105)
            SELECT CONCAT('z-running-', LPAD(i, 3, '0')), 'main', 'mysql-run-fixture', 'created', 'running', 1, 1, 1, 0 FROM n").await;
        let mut expected = vec!["A-idle".to_owned(), "a-running".to_owned(), fixture.session.clone()];
        expected.extend((1..=105).map(|i| format!("z-running-{i:03}")));
        expected.sort();
        for limit in [0, 1, 2, 50, usize::MAX] {
            let observed = fixture.worker.runnable_agents(limit).await.unwrap();
            assert_eq!(observed.iter().map(|candidate| &candidate.session_id).collect::<Vec<_>>(),
                expected.iter().take(limit.min(100)).collect::<Vec<_>>());
        }
        for ineligible in ["x-no-wake", "x-archived", "x-pending", "missing"] {
            assert!(fixture.worker.wake_target(ineligible, AGENT).await.unwrap().is_none());
        }
        assert!(matches!(fixture.worker.wake_target("", AGENT).await, Err(StoreError::InvalidIdentity)));
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_patrol_keeps_same_local_ids_separate() {
    with_mysql(async |mut fixture| {
        fixture
            .execute(
                "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state,
                                         status, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('first', 'same', 'main', 'created', 'idle', 1, 1, 1, 0),
                        ('second', 'same', 'main', 'created', 'idle', 1, 1, 1, 0);
                 INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind,
                                    title, body, wake, config, request_id, source_principal)
                 VALUES ('first', 'same', 'main', 'input', 'user_message', '', '', 1, '{}', 'input', '{}'),
                        ('first', 'same', 'main', 'second-input', 'user_message', '', '', 1, '{}', 'second-input', '{}');
                 INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 VALUES ('second', 'same', 'main', 'second-lease', 'fixture', 1)",
            )
            .await;
        let first = WakeTarget {
            product_id: "first".into(),
            session_id: "same".into(),
            agent_id: AGENT.into(),
        };
        let second = WakeTarget {
            product_id: "second".into(),
            ..first.clone()
        };
        assert_eq!(
            fixture.worker.runnable_page(10, None).await.unwrap().targets,
            [first.clone()]
        );
        assert_eq!(
            fixture.worker.runnable_agents(10).await.unwrap(),
            [first.clone()]
        );
        assert_eq!(
            fixture.worker.wake_targets(&[first.lookup(), second.lookup()]).await.unwrap(),
            [first.clone()]
        );
        assert!(matches!(
            fixture.worker.wake_target("same", AGENT).await,
            Err(StoreError::InvalidIdentity)
        ));

        fixture
            .execute(
                "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind,
                                    title, body, wake, config, request_id, source_principal)
                 VALUES ('second', 'same', 'main', 'input', 'user_message', '', '', 1, '{}', 'input', '{}');
                 INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 VALUES ('first', 'same', 'main', 'first-lease', 'fixture', 1)",
            )
            .await;
        assert_patrol_product_tie(&fixture.worker, &first, &second).await;

        fixture
            .execute("DELETE FROM lease WHERE session_id = 'same'")
            .await;
        assert_patrol_product_tie(&fixture.worker, &first, &second).await;

        fixture
            .execute(
                "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
                 VALUES ('first', 'same', 'other', 1)",
            )
            .await;
        assert_eq!(
            fixture.worker.runnable_page(10, None).await.unwrap().targets,
            [second.clone()]
        );
        assert_eq!(fixture.worker.runnable_agents(10).await.unwrap(), [second]);
    })
    .await;
}

async fn assert_patrol_product_tie(
    worker: &MysqlProvider,
    first: &WakeTarget,
    second: &WakeTarget,
) {
    assert_eq!(worker.runnable_agents(10).await.unwrap(), [first.clone(), second.clone()]);
    let first_page = worker.runnable_page(1, None).await.unwrap();
    assert_eq!(first_page.targets, [first.clone()]);
    let cursor = first_page.next_cursor.unwrap();
    let second_page = worker.runnable_page(1, Some(&cursor)).await.unwrap();
    assert_eq!(second_page.targets, [second.clone()]);
    let cursor = second_page.next_cursor.unwrap();
    assert_eq!(worker.runnable_page(1, Some(&cursor)).await.unwrap(), Default::default());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_admission_rev_receipt_tracks_the_write_and_replays_without_a_projection() {
    use anywhere_engine_store::store::ReceiptVersions;

    with_mysql(async |mut fixture| {
        let session = fixture.session.clone();
        let declaration = declaration();
        let request = PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            // The public entry addresses the session: the main agent is located
            // inside the write transaction.
            agent_id: "",
            request_id: "projection",
            body: "fixture",
            title: None,
            config: &declaration,
            metadata: None,
        };
        fixture.load("earlier").await;
        let previous = fixture.count("SELECT rev FROM view_agent").await;
        let (located, result) = fixture.sender.submit_pending_message(request).await.unwrap();
        assert_eq!(located, AGENT);
        let committed = fixture.count("SELECT rev FROM view_agent").await;
        assert_eq!(result.projection, Some(ReceiptVersions { previous, committed }));
        assert_eq!(committed, previous + 1);
        assert_eq!(fixture.count("SELECT agent_rev FROM view_agent").await, committed);
        assert_eq!(fixture.count("SELECT inbox_rev FROM view_agent").await, committed);
        let MessageAdmission::Delivered(receipt) = result.admission else {
            panic!("expected committed delivery")
        };
        // The same request number while its first submission is still queued
        // replays the first receipt and projects nothing.
        let (replay_agent, replay) = fixture.worker.submit_pending_message(request).await.unwrap();
        assert_eq!(replay_agent, AGENT);
        assert_eq!(replay.admission, MessageAdmission::AlreadyDelivered(receipt));
        assert!(replay.projection.is_none());

        let lease = fixture.claim().await;
        fixture.worker.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
        // A request number that has been read is free again: the same number is
        // a new input. It is written and tracked like any other — one more
        // inbox row, one revision, and a receipt of that revision.
        let before_read_again = fixture.count("SELECT rev FROM view_agent").await;
        let (_, replay) = fixture.sender.submit_pending_message(request).await.unwrap();
        let MessageAdmission::Delivered(read_again) = replay.admission else {
            panic!("a read request number is a new delivery, got {:?}", replay.admission)
        };
        assert!(read_again.arrival > receipt.arrival, "{read_again:?} must follow {receipt:?}");
        assert_eq!(replay.projection, Some(ReceiptVersions { previous: before_read_again, committed: before_read_again + 1 }));
        assert_eq!(fixture.count("SELECT rev FROM view_agent").await, before_read_again + 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 1);

        let previous = fixture.count("SELECT rev FROM view_agent").await;
        let inbox_before = fixture.count("SELECT COUNT(*) FROM inbox").await;
        let receipts_before = fixture.count("SELECT COUNT(*) FROM inbox_receipt").await;
        assert_eq!((inbox_before, receipts_before), (1, 1), "the read-again input and its receipt are the only rows");
        fixture.execute("CREATE TRIGGER fixture_projection_failure BEFORE UPDATE ON view_agent
            FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture projection failure'").await;
        let next = PreparedUserMessage { request_id: "after-replay", ..request };
        assert!(matches!(fixture.sender.submit_pending_message(next).await, Err(StoreError::Backend(_))));
        // The refused write leaves neither a row nor a revision behind: the
        // inbox still holds exactly what it held before.
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, inbox_before);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, receipts_before);
        assert_eq!(fixture.count("SELECT rev FROM view_agent").await, previous);
        fixture.execute("DROP TRIGGER fixture_projection_failure").await;
        let (_, result) = fixture.sender.submit_pending_message(next).await.unwrap();
        assert_eq!(result.projection, Some(ReceiptVersions { previous, committed: previous + 1 }));
        assert!(result.wake.is_none());

        let withdrawal = WithdrawPendingInput {
            product: PRODUCT,
            session_id: &session,
            input_request_id: next.request_id,
            expected_arrival: None,
        };
        assert_eq!(
            fixture.worker.withdraw_pending_input(withdrawal).await.unwrap(),
            WithdrawPendingOutcome::Withdrawn {
                agent_id: AGENT.into(),
                versions: ReceiptVersions { previous: previous + 1, committed: previous + 2 },
            }
        );
        assert_eq!(fixture.count("SELECT rev FROM view_agent").await, previous + 2);
        // Withdrawing `next` removes exactly that input and its receipt: both
        // tables are back to what they held before the write.
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, inbox_before);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, receipts_before);
        assert_eq!(fixture.sender.withdraw_pending_input(withdrawal).await.unwrap(), WithdrawPendingOutcome::NotFound);
        assert_eq!(fixture.count("SELECT rev FROM view_agent").await, previous + 2);
    }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdrawal_and_hot_intake_have_one_durable_winner() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let initial = fixture
            .worker
            .open_run(&fixture.session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        let config = json!({
            "agent": {"model_policy": {"model_id": "fixture"}},
            "models": [{"id": "fixture", "name": "fixture", "provider": "openai-responses",
                "base_url": "https://model.example.com/v1", "context_window_tokens": 64000,
                "api_key": {"$secret": {"kid": "fixture", "nonce": "fixture", "ct": "opaque"}}}],
            "permission": {"preset": "readonly"},
        });
        let (_, admitted) = fixture.sender.submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: AGENT,
            request_id: "race",
            body: "race",
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        }).await.unwrap();
        let MessageAdmission::Delivered(pending) = admitted.admission else {
            panic!("fixture must deliver a new input");
        };
        let source_key: Vec<u8> = query_scalar("SELECT source_key FROM inbox WHERE arrival = ?")
            .bind(pending.arrival)
            .fetch_one(&mut fixture.observer)
            .await
            .unwrap();
        let withdrawal = WithdrawPendingInput {
            product: PRODUCT,
            session_id: &fixture.session,
            input_request_id: "race",
            expected_arrival: None,
        };
        let (removed, intake) = tokio::join!(
            fixture.sender.withdraw_pending_input(withdrawal),
            fixture.worker.intake_step(&fixture.session, AGENT, RUN, &lease),
        );
        let intake = intake.unwrap();
        assert_eq!(
            intake.version.revision,
            initial.snapshot.version.revision + 2
        );
        let journal_rows = match removed.unwrap() {
            WithdrawPendingOutcome::Withdrawn { agent_id, versions } => {
                assert_eq!(agent_id, AGENT);
                assert_eq!(u64::try_from(versions.committed).unwrap(), intake.version.revision);
                assert_eq!(u64::try_from(versions.previous).unwrap(), initial.snapshot.version.revision + 1);
                assert!(intake.messages.is_empty());
                assert_eq!(
                    intake.version.journal_seq,
                    initial.snapshot.version.journal_seq
                );
                0
            }
            WithdrawPendingOutcome::NotFound => {
                assert_eq!(intake.messages.len(), 1);
                assert_eq!(intake.messages[0]["timestamp"], pending.received_at);
                assert_eq!(
                    intake.version.journal_seq,
                    initial.snapshot.version.journal_seq + 1
                );
                1
            }
        };
        assert_eq!(
            fixture.sender.withdraw_pending_input(withdrawal).await.unwrap(),
            WithdrawPendingOutcome::NotFound
        );
        assert!(matches!(
            fixture
                .sender
                .withdraw_pending_input(WithdrawPendingInput {
                    product: ProductSource {
                        expires_at: 0.0,
                        ..PRODUCT
                    },
                    ..withdrawal
                })
                .await,
            Err(StoreError::UnverifiedProduct)
        ));
        assert_eq!(
            query_scalar::<_, i64>("SELECT COUNT(*) FROM journal WHERE source_key = ?")
                .bind(source_key)
                .fetch_one(&mut fixture.observer)
                .await
                .unwrap(),
            journal_rows
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 0);
        let revisions: (i64, i64, i64) =
            query_as("SELECT rev, agent_rev, inbox_rev FROM view_agent")
                .fetch_one(&mut fixture.observer)
                .await
                .unwrap();
        assert_eq!(revisions, (5, 5, 5));
    })
    .await;
}

// ---------------------------------------------------------------------------
// Session-level journal head (`view_agent.journal_head` on the main row).
//
// The journal sequence is shared by every subject of a session, so the
// allocation watermark lives on the main row and is reserved inside the same
// transaction as the facts. The subject's own `folded_through` keeps its
// meaning as that subject's upper bound and CAS guard; the Runtime's
// `RunVersion.journal_seq` is unchanged.
// ---------------------------------------------------------------------------

/// `(journal_head of the main row, folded_through of the subject, MAX(seq))`.
async fn head_state(fixture: &mut Fixture) -> (i64, i64, i64) {
    query_as(&format!(
        "SELECT (SELECT journal_head FROM view_agent WHERE session_id = '{0}' AND parent_agent_id IS NULL),
                (SELECT folded_through FROM view_agent WHERE session_id = '{0}' AND agent_id = '{1}'),
                (SELECT COALESCE(MAX(seq), 0) FROM journal WHERE session_id = '{0}')",
        fixture.session, AGENT
    ))
    .fetch_one(&mut fixture.observer)
    .await
    .unwrap()
}

#[tokio::test]
async fn the_main_row_starts_with_a_journal_head_of_one() {
    with_mysql(async |mut fixture| {
        let head: Option<i64> = query_scalar(&format!(
            "SELECT journal_head FROM view_agent WHERE session_id = '{}' AND parent_agent_id IS NULL",
            fixture.session
        ))
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(head, Some(1), "creation allocates exactly the creation fact");
        let subject: i64 = query_scalar(&format!(
            "SELECT folded_through FROM view_agent WHERE session_id = '{}' AND agent_id = '{}'",
            fixture.session, AGENT
        ))
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(subject, 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, 1);
    })
    .await;
}

#[tokio::test]
async fn every_commit_advances_the_session_head_to_the_last_fact() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        // Opening the Run reads the input in the same transaction.
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let (head, subject, max_seq) = head_state(&mut fixture).await;
        assert_eq!((head, subject, max_seq), (max_seq, max_seq, max_seq));
        assert_eq!(i64::try_from(initial.journal_seq).unwrap(), max_seq);

        // A first step: the head moves by exactly the number of facts.
        let [start, model] = model_step(1, &[]);
        let first = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &[start, model, step_end(1)])).await.unwrap());
        let (head, subject, max_seq) = head_state(&mut fixture).await;
        assert_eq!(max_seq, i64::try_from(first.journal_seq).unwrap(), "the batch's last seq is the session's last fact");
        assert_eq!(head, max_seq, "the session head is the last allocated seq");
        assert_eq!(subject, max_seq, "the subject's folded_through is its own last fact");
        let first_count = fixture.count("SELECT COUNT(*) FROM journal").await;

        // The terminal batch moves both again, by its own fact count.
        let closed = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, first, &[run_end()])).await.unwrap());
        let (head, subject, max_seq) = head_state(&mut fixture).await;
        assert_eq!(max_seq, i64::try_from(closed.journal_seq).unwrap());
        assert_eq!((head, subject), (max_seq, max_seq));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, first_count + 1);
        // The session head never leads the committed facts.
        assert!(head <= max_seq);
    })
    .await;
}

/// A batch that fails inside its transaction consumes no sequence number: the
/// head is unchanged, and the next successful batch takes the numbers the
/// failed one would have taken.
#[tokio::test]
async fn a_failed_batch_consumes_no_sequence_number() {
    with_mysql(async |mut fixture| {
        fixture.load("initial").await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let before = head_state(&mut fixture).await;
        let [start, model] = model_step(1, &[]);
        let batch = [start, model, step_end(1)];
        fixture.execute("CREATE TRIGGER fail_last_fact BEFORE INSERT ON journal FOR EACH ROW
            BEGIN IF NEW.type = 'step.ended' THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture last fact failure';
            END IF; END").await;
        assert!(matches!(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &batch)).await,
            Err(StoreError::Backend(_))));
        let after_failure = head_state(&mut fixture).await;
        assert_eq!(after_failure, before, "a rolled-back batch leaves the head, the subject and the facts untouched");
        fixture.execute("DROP TRIGGER fail_last_fact").await;

        let committed = fresh(
            fixture
                .worker
                .commit_run(request(&fixture.session, &lease, initial, &batch))
                .await
                .unwrap(),
        );
        let after = head_state(&mut fixture).await;
        assert_eq!(
            i64::try_from(committed.journal_seq).unwrap(),
            before.2 + 3,
            "the retry takes the very numbers the failed batch would have taken"
        );
        assert_eq!(after, (before.2 + 3, before.2 + 3, before.2 + 3));
        // The sequence is dense: no gap was left by the failure.
        let seqs: Vec<i64> = query_scalar(&format!(
            "SELECT seq FROM journal WHERE session_id = '{}' ORDER BY seq",
            fixture.session
        ))
        .fetch_all(&mut fixture.observer)
        .await
        .unwrap();
        let dense: Vec<i64> = (1..=before.2 + 3).collect();
        assert_eq!(seqs, dense, "seq is contiguous from 1 to the head");
    })
    .await;
}

/// The session sequence is shared by every subject. After the main agent
/// dispatches a child, the child's `session.created` takes its number from the
/// main row's head (never a hard-coded 1), the main agent's next batch skips
/// that number, `(session_id, seq)` stays unique, and the main row's head is
/// the session's last fact.
#[tokio::test]
async fn a_dispatched_child_takes_its_creation_number_from_the_session_head() {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect,
        DeliveryKind, ToolDelivery, ToolDeliveryAction, child_agent_id_for, delivery_id_for,
    };
    with_mysql(async |mut fixture| {
        // `subagents[]` is a top-level declaration key; the dispatch below
        // selects the definition by name.
        fixture.load_with("initial", json!({"subagents": [{"name": "reader", "description": "fixture child"}]})).await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let [start, mut model] = model_step(1, &["call-1"]);
        model.content["message"]["tool_calls"][0]["name"] = json!("DispatchSubagent");
        let first = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &[start, model])).await.unwrap());
        let before_child = head_state(&mut fixture).await;
        assert_eq!(before_child.0, before_child.2, "before any dispatch the head is the last fact");

        // Dispatch: the tool.dispatched fact is committed together with its
        // delivery, which records the outbox row and the dispatched child row.
        let rows = [dispatch("call-1")];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: Some("child".into()), task: "task".into(),
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let dispatched = fresh(fixture.worker.commit_run_with_delivery(
            request(&fixture.session, &lease, first, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action },
            RunWriteGuard::unrestricted(),
        ).await.unwrap());
        let child = child_agent_id_for(&fixture.session, "call-1").unwrap();
        let id = delivery_id_for(&fixture.session, AGENT, dispatched.journal_seq, DeliveryKind::CreateSubagent);
        query("UPDATE delivery_outbox SET next_attempt_at = recorded_at + 120 WHERE delivery_id = ?")
            .bind(&id).execute(&mut fixture.observer).await.unwrap();
        assert!(fixture.worker.claim_delivery(&id).await.unwrap().is_none());
        let advanced = MysqlProvider::connect_with_test_clock_offset(
            fixture.options.clone(), NonZeroU32::MIN, BUDGET, 125.0,
        ).await.unwrap();
        let boundary = advanced.delivery_scan_boundary().await.unwrap();
        let candidates = advanced.due_deliveries(boundary, None, 2).await.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].delivery_id, id);
        let claim = advanced.claim_delivery(&id).await.unwrap().unwrap();
        let DeliveryEffect::Applied { agent_id, .. } = fixture.worker.apply_delivery(&claim, "delivery-node").await.unwrap() else {
            panic!("fixture must apply the dispatch");
        };
        assert_eq!(agent_id, child);

        // The child's creation fact is numbered from the session head, after
        // the dispatch fact, and the subject row records that same number.
        let created_seq: i64 = query_scalar("SELECT seq FROM journal WHERE session_id = ? AND agent_id = ? AND type = 'session.created'")
            .bind(&fixture.session).bind(&child).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(created_seq, i64::try_from(dispatched.journal_seq).unwrap() + 1, "the child's creation fact is the next session number");
        assert_ne!(created_seq, 1, "a child's creation fact is never a hard-coded 1");
        let child_folded: i64 = query_scalar("SELECT folded_through FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(&child).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(child_folded, created_seq, "the child's own bound is its creation fact");
        let after_child = head_state(&mut fixture).await;
        assert_eq!(after_child, (created_seq, dispatched.journal_seq as i64, created_seq), "the head moved; the main subject's bound did not");

        // The main agent's next batch skips the child's number.
        let closed = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, dispatched, &[tool_end("call-1", "completed"), step_end(1), run_end()])).await.unwrap());
        let first_main_seq: i64 = query_scalar("SELECT MIN(seq) FROM journal WHERE session_id = ? AND agent_id = ? AND seq > ?")
            .bind(&fixture.session).bind(AGENT).bind(i64::try_from(dispatched.journal_seq).unwrap())
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(first_main_seq, created_seq + 1, "the main agent resumes after the child's number");
        let after = head_state(&mut fixture).await;
        assert_eq!(after, (closed.journal_seq as i64, closed.journal_seq as i64, closed.journal_seq as i64));

        // The session sequence is unique and dense across both subjects.
        let seqs: Vec<i64> = query_scalar(&format!("SELECT seq FROM journal WHERE session_id = '{}' ORDER BY seq", fixture.session))
            .fetch_all(&mut fixture.observer).await.unwrap();
        let dense: Vec<i64> = (1..=closed.journal_seq as i64).collect();
        assert_eq!(seqs, dense, "(session, seq) is unique and contiguous");
    }).await;
}

/// A child creation that fails inside its transaction leaves no number taken:
/// the main row's head is unchanged, the accepted dispatch stays uncreated,
/// and the retry takes the very number the failed attempt would have taken.
#[tokio::test]
async fn a_failed_child_creation_consumes_no_sequence_number() {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect,
        DeliveryKind, ToolDelivery, ToolDeliveryAction, child_agent_id_for, delivery_id_for,
    };
    with_mysql(async |mut fixture| {
        // `subagents[]` is a top-level declaration key; the dispatch below
        // selects the definition by name.
        fixture.load_with("initial", json!({"subagents": [{"name": "reader", "description": "fixture child"}]})).await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let [start, mut model] = model_step(1, &["call-1"]);
        model.content["message"]["tool_calls"][0]["name"] = json!("DispatchSubagent");
        let first = fresh(fixture.worker.commit_run(request(&fixture.session, &lease, initial, &[start, model])).await.unwrap());
        let rows = [dispatch("call-1")];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: Some("child".into()), task: "task".into(),
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let dispatched = fresh(fixture.worker.commit_run_with_delivery(
            request(&fixture.session, &lease, first, &rows),
            ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action },
            RunWriteGuard::unrestricted(),
        ).await.unwrap());
        let child = child_agent_id_for(&fixture.session, "call-1").unwrap();
        let id = delivery_id_for(&fixture.session, AGENT, dispatched.journal_seq, DeliveryKind::CreateSubagent);
        let claim = fixture.worker.claim_delivery(&id).await.unwrap().unwrap();
        let before = head_state(&mut fixture).await;
        fixture.execute("CREATE TRIGGER fail_child_fact BEFORE INSERT ON journal FOR EACH ROW
            BEGIN IF NEW.type = 'session.created' THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture child creation failure';
            END IF; END").await;
        assert!(fixture.worker.apply_delivery(&claim, "delivery-node").await.is_err());
        let after_failure = head_state(&mut fixture).await;
        assert_eq!(after_failure, before, "a rolled-back child creation leaves the head untouched");
        let child_state: (String, i64) = query_as(
            "SELECT creation_state COLLATE utf8mb4_0900_ai_ci, folded_through
             FROM view_agent WHERE session_id = ? AND agent_id = ?",
        )
        .bind(&fixture.session)
        .bind(&child)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(child_state, ("dispatched".to_owned(), 0));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type = 'session.created' AND agent_id <> 'main'").await, 0);
        fixture.execute("DROP TRIGGER fail_child_fact").await;

        // The separately committed delivery claim survives the rollback.
        let DeliveryEffect::Applied { agent_id, .. } = fixture.worker.apply_delivery(&claim, "delivery-node").await.unwrap() else {
            panic!("the retry must apply the dispatch");
        };
        assert_eq!(agent_id, child);
        let created_seq: i64 = query_scalar("SELECT seq FROM journal WHERE session_id = ? AND agent_id = ? AND type = 'session.created'")
            .bind(&fixture.session).bind(&child).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(created_seq, before.2 + 1, "the retry takes the number the failed attempt would have taken");
        let after = head_state(&mut fixture).await;
        assert_eq!(after.0, created_seq);
    }).await;
}

// @proves C-02 SA-04 SV-10
#[tokio::test]
async fn workflow_dispatch_and_child_result_reuse_the_locked_agent() {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore,
        DeliveryEffect, DeliveryKind, ToolDelivery, ToolDeliveryAction, child_agent_id_for,
        delivery_id_for,
    };
    with_mysql(async |mut fixture| {
        fixture.load_with("initial", json!({"subagents": [{"name": "reader", "description": "fixture child"}]})).await;
        let lease = fixture.claim().await;
        let initial = fixture.worker.open_run(&fixture.session, AGENT, RUN, &lease)
            .await.unwrap().unwrap().snapshot.version;
        let [start, mut model] = model_step(1, &["child-call"]);
        model.content["message"]["tool_calls"][0]["name"] = json!("DispatchSubagent");
        let first = fresh(fixture.worker.commit_run(
            request(&fixture.session, &lease, initial, &[start, model]),
        ).await.unwrap());
        let rows = [dispatch("child-call")];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: Some("child task".into()), task: "read".into(),
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let delivery = ToolDelivery { dispatch_source_key: &rows[0].source_key, action: &action };
        let writer = MysqlProvider::connect(fixture.options.clone(), NonZeroU32::MIN, BUDGET)
            .await.unwrap();
        let thread: i64 = query_scalar("SELECT CAST(MAX(THREAD_ID) AS SIGNED)
            FROM performance_schema.threads WHERE PROCESSLIST_DB = DATABASE()")
            .fetch_one(&mut fixture.observer).await.unwrap();
        let before = agent_point_reads_and_updates(&mut fixture.observer, thread).await;
        let dispatch_request = || request(&fixture.session, &lease, first, &rows);
        let dispatched = fresh(writer.commit_run_with_delivery(
            dispatch_request(), delivery, RunWriteGuard::unrestricted(),
        ).await.unwrap());
        let dispatch_counts = agent_point_reads_and_updates(&mut fixture.observer, thread).await;
        assert_eq!(replayed(writer.commit_run_with_delivery(
            dispatch_request(), delivery, RunWriteGuard::unrestricted(),
        ).await.unwrap()), dispatched);
        let child = child_agent_id_for(&fixture.session, "child-call").unwrap();
        let id = delivery_id_for(&fixture.session, AGENT, dispatched.journal_seq, DeliveryKind::CreateSubagent);
        let claim = writer.claim_delivery(&id).await.unwrap().unwrap();
        assert!(matches!(writer.apply_delivery(&claim, "delivery-node").await.unwrap(), DeliveryEffect::Applied { .. }));

        let child_lease = writer.acquire_lease(&fixture.session, &child, "child-worker")
            .await.unwrap().unwrap().token;
        let child_run = "workflow-child";
        let opened = writer.open_run(&fixture.session, &child, child_run, &child_lease)
            .await.unwrap().unwrap().snapshot.version;
        let detail_count: i64 = query_scalar(
            "SELECT COUNT(*) FROM view_subagent_detail_source WHERE product_id = ?
               AND session_id = ? AND agent_id = ? AND run_id = ? AND type IN ('run.started', 'input.received')",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(&child).bind(child_run)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(detail_count, 2);
        let [start, model] = model_step(1, &[]);
        let candidate = [start, model, step_end(1)];
        let candidate_request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: &child,
            run_id: child_run, lease: &child_lease, expected: opened, rows: &candidate,
        };
        // Statement counts alone miss multiple writes of the same child in
        // a joined update followed by its projection. Check actual rows too.
        let updates = "SELECT COUNT_UPDATE FROM performance_schema.table_io_waits_summary_by_table
                       WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'view_agent'";
        let before_rows: u64 = query_scalar(updates).fetch_one(&mut fixture.observer).await.unwrap();
        let candidate_before = agent_point_reads_and_updates(&mut fixture.observer, thread).await;
        let answered = fresh(writer.commit_run(candidate_request).await.unwrap());
        let candidate_after = agent_point_reads_and_updates(&mut fixture.observer, thread).await;
        let end = [run_end()];
        let terminal_request = RunCommit { expected: answered, rows: &end, ..candidate_request };
        let closed = fresh(writer.commit_run(terminal_request).await.unwrap());
        let terminal_counts = agent_point_reads_and_updates(&mut fixture.observer, thread).await;
        let after_rows: u64 = query_scalar(updates).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(after_rows - before_rows, 4, "each commit writes the parent and child once");
        assert_eq!(replayed(writer.commit_run(terminal_request).await.unwrap()), closed);

        // The child closure changed the parent's directory only. Verify the
        // complete published document (including the masked answer) against
        // the general reader, and count actual executions on this connection.
        use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
        let scope = || ObserveTarget { session_id: &fixture.session, agent_id: AGENT };
        let rev = writer.parent_revision(PRODUCT.product_id, &fixture.session, &child).await.unwrap().unwrap().revision;
        let reference = writer.committed_docs(PRODUCT.product_id, scope(), rev - 1, rev).await.unwrap();
        let before_read = claim_statement_count(&mut fixture.observer, thread).await;
        let published = writer.committed_parent_docs(PRODUCT.product_id, scope(), rev - 1, rev).await.unwrap();
        let after_read = claim_statement_count(&mut fixture.observer, thread).await;
        assert_eq!(serde_json::to_value(published).unwrap(), serde_json::to_value(reference).unwrap());
        assert_eq!(after_read - before_read, 1, "one consistent parent directory read");

        // A delayed cue can span two writes to the same child. The directory
        // must reflect the final answer even when the hint predates it.
        let reference = writer.committed_docs(PRODUCT.product_id, scope(), rev - 2, rev).await.unwrap();
        for min in [rev - 1, rev] {
            let before = claim_statement_count(&mut fixture.observer, thread).await;
            let coalesced = writer.committed_parent_docs(PRODUCT.product_id, scope(), rev - 2, min).await.unwrap();
            let after = claim_statement_count(&mut fixture.observer, thread).await;
            assert_eq!(coalesced.coverage().to_rev, rev);
            assert_eq!(serde_json::to_value(coalesced).unwrap(), serde_json::to_value(&reference).unwrap());
            assert_eq!(after - before, 1, "one consistent read across consecutive child revisions");
        }

        let id = delivery_id_for(&fixture.session, &child, closed.journal_seq, DeliveryKind::ReturnResult);
        let claim = writer.claim_delivery(&id).await.unwrap().unwrap();
        assert!(matches!(writer.apply_delivery(&claim, "delivery-node").await.unwrap(), DeliveryEffect::Applied { .. }));
        // A delayed announcement now overlaps an inbox change. It must
        // recover the newer interval, never publish the older directory alone.
        let (delayed, phases, _) = anywhere_engine_store::bench_sql::capture(
            writer.committed_parent_docs(PRODUCT.product_id, scope(), rev - 1, rev),
        ).await;
        let delayed = delayed.unwrap();
        let phases = serde_json::to_value(phases).unwrap();
        let checkouts = phases.as_array().unwrap().iter().find(|p| p["phase"] == "checkout").unwrap();
        assert_eq!(checkouts["count"], 1, "a single publisher reuses the probe connection");
        assert!(delayed.coverage().to_rev > rev);
        let current = writer.committed_docs(PRODUCT.product_id, scope(), rev - 1, rev).await.unwrap();
        assert_eq!(serde_json::to_value(delayed).unwrap(), serde_json::to_value(current).unwrap());
        let result: Vec<(String, String)> = query_as(
            "SELECT title, body FROM inbox WHERE product_id = ? AND session_id = ?
               AND agent_id = ? AND kind = 'subagent_result'",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
            .fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(result, [("child task".to_owned(), "fixture reply".to_owned())]);
        let answer_seq: Option<i64> = query_scalar(
            "SELECT answer_seq FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(&child)
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(answer_seq, Some(answered.journal_seq as i64 - 1));

        let delta = |before: (i64, i64), after: (i64, i64)| (after.0 - before.0, after.1 - before.1);
        assert_eq!(
            (delta(before, dispatch_counts), delta(candidate_before, candidate_after), delta(candidate_after, terminal_counts)),
            ((0, 1), (0, 1), (0, 1)),
            "standalone agent reads and agent updates for dispatch, child candidate, and child terminal",
        );
    }).await;
}

async fn agent_point_reads_and_updates(observer: &mut MySqlConnection, thread: i64) -> (i64, i64) {
    // A single-table SELECT is a separate point lookup. A JOIN in the existing
    // transaction guard does not add a statement. COUNT_EXECUTE excludes PREPARE.
    query_as(
        "SELECT CAST(COALESCE(SUM(IF(REGEXP_LIKE(SQL_TEXT,
                   '^SELECT [^()]*[[:space:]]FROM view_agent[[:space:]]', 'i'), COUNT_EXECUTE, 0)), 0) AS SIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE 'UPDATE view_agent %', COUNT_EXECUTE, 0)), 0) AS SIGNED)
         FROM performance_schema.prepared_statements_instances WHERE OWNER_THREAD_ID = ?",
    ).bind(thread).fetch_one(observer).await.unwrap()
}

/// Poll until this connection is the one blocking a record lock on `view_agent`.
/// The commit under test has started its guard statement and is waiting; a
/// fixed sleep would not prove that.
async fn wait_for_our_view_agent_record_lock(observer: &mut MySqlConnection) {
    tokio::time::timeout(BUDGET, async {
        loop {
            let parked: bool = query_scalar(
                "SELECT EXISTS (
                    SELECT 1 FROM performance_schema.data_lock_waits AS w
                    JOIN performance_schema.data_locks AS l
                      ON l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                    WHERE w.BLOCKING_THREAD_ID = PS_CURRENT_THREAD_ID()
                      AND l.OBJECT_SCHEMA = DATABASE()
                      AND l.OBJECT_NAME = 'view_agent'
                      AND l.LOCK_TYPE = 'RECORD'
                )",
            )
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            if parked {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the commit must be waiting on this connection's view_agent record lock");
}

async fn lock_session_main_row(observer: &mut MySqlConnection, session: &str) {
    observer.execute(raw_sql("START TRANSACTION")).await.unwrap();
    let locked: i64 = query_scalar(
        "SELECT CAST(1 AS SIGNED) FROM view_agent WHERE main_session_id = ? FOR UPDATE",
    )
    .bind(session)
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(locked, 1, "the fixture holds the session main row");
}

type SavedAnchor = (
    String,
    String,
    String,
    Option<i64>,
    i64,
    i64,
    i64,
    Option<i64>,
    Vec<u8>,
);

// @proves C-02
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_same_batch_waiting_on_the_session_row_replays() {
    with_mysql(|mut fixture| async move {
        fixture.load("recommit-while-locked").await;
        let session = fixture.session.clone();
        let token = fixture.claim().await;
        let opened = fixture
            .worker
            .open_run(&session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        let rows = model_step(1, &[]);
        let RunCommitOutcome::Committed { previous, version, .. } = fixture
            .worker
            .commit_run(request(&session, &token, opened.snapshot.version, &rows))
            .await
            .unwrap()
        else {
            panic!("the original batch commits");
        };
        let seq = i64::try_from(version.journal_seq).unwrap();
        let prior = i64::try_from(previous.journal_seq).unwrap();
        let anchor: SavedAnchor = query_as(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci,
                    run_id COLLATE utf8mb4_0900_ai_ci,
                    kind COLLATE utf8mb4_0900_ai_ci,
                    step, seq, first_seq, revision, preceding_seq, batch_digest
             FROM run_source_identity
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(seq)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(anchor.8.len(), 32, "the sealed batch has a digest");
        let removed = query(
            "DELETE FROM run_source_identity
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(seq)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(removed.rows_affected(), 1);
        let reverted = query(
            "UPDATE view_agent SET folded_through = ?
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(prior)
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(reverted.rows_affected(), 1);
        let facts = fixture.count("SELECT COUNT(*) FROM journal").await;

        // The guard statement takes its snapshot, then waits. Restoring the
        // anchor and the new folded_through while it waits is the race:
        // locking columns see the commit, the snapshot join does not.
        lock_session_main_row(&mut fixture.observer, &session).await;
        let worker = fixture.worker.clone();
        let retry_session = session.clone();
        let retry_token = token.clone();
        let retry_rows = rows.clone();
        let committing = worker.commit_run(request(
            &retry_session,
            &retry_token,
            previous,
            &retry_rows,
        ));
        tokio::pin!(committing);
        tokio::select! {
            _ = &mut committing => panic!("the retry returned while the session row was locked"),
            result = tokio::time::timeout(BUDGET, wait_for_our_view_agent_record_lock(&mut fixture.observer)) => {
                result.expect("the retry must wait on the session row");
            }
        }
        let restored = query(
            "INSERT INTO run_source_identity
                (product_id, session_id, agent_id, source_key, run_id, kind, step, seq,
                 first_seq, revision, preceding_seq, batch_digest)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(&anchor.0)
        .bind(&anchor.1)
        .bind(&anchor.2)
        .bind(anchor.3)
        .bind(anchor.4)
        .bind(anchor.5)
        .bind(anchor.6)
        .bind(anchor.7)
        .bind(anchor.8.as_slice())
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(restored.rows_affected(), 1);
        let advanced = query(
            "UPDATE view_agent SET folded_through = ?
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(seq)
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(advanced.rows_affected(), 1);
        fixture.observer.execute(raw_sql("COMMIT")).await.unwrap();

        let result = committing.await.unwrap();
        let RunCommitOutcome::AlreadyCommitted { receipt } = result else {
            panic!("the same batch committed during the wait must return its original receipt, got {result:?}");
        };
        assert_eq!(receipt.version, version);
        assert_eq!(receipt.first_seq.get(), previous.journal_seq + 1);
        assert_eq!(
            receipt.preceding.map(|seq| seq.get()),
            Some(previous.journal_seq)
        );
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            facts,
            "a replay writes nothing"
        );
    })
    .await;
}

// @proves AR-03
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_archive_block_waiting_on_the_session_row_is_archived() {
    with_mysql(|mut fixture| async move {
        fixture.load("archive-while-locked").await;
        let session = fixture.session.clone();
        let token = fixture.claim().await;
        let opened = fixture
            .worker
            .open_run(&session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        let opening = model_step(1, &[]);
        let open = fresh(
            fixture
                .worker
                .commit_run(request(&session, &token, opened.snapshot.version, &opening))
                .await
                .unwrap(),
        );
        let closing = [step_end(1)];
        let facts = fixture.count("SELECT COUNT(*) FROM journal").await;

        lock_session_main_row(&mut fixture.observer, &session).await;
        let worker = fixture.worker.clone();
        let retry_session = session.clone();
        let retry_token = token.clone();
        let committing = worker.commit_run(request(&retry_session, &retry_token, open, &closing));
        tokio::pin!(committing);
        tokio::select! {
            _ = &mut committing => panic!("the commit returned while the session row was locked"),
            result = tokio::time::timeout(BUDGET, wait_for_our_view_agent_record_lock(&mut fixture.observer)) => {
                result.expect("the commit must wait on the session row");
            }
        }
        let packed = query(
            "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
             VALUES (?, ?, ?, 1)",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(packed.rows_affected(), 1);
        fixture.observer.execute(raw_sql("COMMIT")).await.unwrap();

        let result = committing.await;
        assert!(
            matches!(result, Err(StoreError::SessionArchived)),
            "an archive block committed during the wait must archive the batch, got {result:?}"
        );
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            facts,
            "an archived refusal writes nothing"
        );
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM run_source_identity WHERE kind = 'step.ended'")
                .await,
            0
        );
    })
    .await;
}

// @proves C-02
// The terminal batch commits while the retry waits on the session row. That
// commit deletes the lease in the same transaction. The retry must still
// return the original receipt and write nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_terminal_batch_waiting_on_the_session_row_replays_without_the_lease() {
    with_mysql(|mut fixture| async move {
        fixture.load("terminal-while-locked").await;
        let session = fixture.session.clone();
        let token = fixture.claim().await;
        let opened = fixture
            .worker
            .open_run(&session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        let opening = model_step(1, &[]);
        let open = fresh(
            fixture
                .worker
                .commit_run(request(&session, &token, opened.snapshot.version, &opening))
                .await
                .unwrap(),
        );
        let (db_token, holder, expires_at): (String, String, f64) = query_as(
            "SELECT token COLLATE utf8mb4_0900_ai_ci, holder COLLATE utf8mb4_0900_ai_ci, expires_at
             FROM lease WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        let closing = [step_end(1), run_end()];
        let RunCommitOutcome::Committed { previous, version, lease_remaining_seconds, .. } = fixture
            .worker
            .commit_run(request(&session, &token, open, &closing))
            .await
            .unwrap()
        else {
            panic!("the terminal batch commits");
        };
        assert_eq!(lease_remaining_seconds, None, "a terminal commit declares no execution sample");
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
        let seq = i64::try_from(version.journal_seq).unwrap();
        let prior = i64::try_from(previous.journal_seq).unwrap();
        let anchor: SavedAnchor = query_as(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci,
                    run_id COLLATE utf8mb4_0900_ai_ci,
                    kind COLLATE utf8mb4_0900_ai_ci,
                    step, seq, first_seq, revision, preceding_seq, batch_digest
             FROM run_source_identity
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(seq)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(anchor.8.len(), 32);
        let removed = query(
            "DELETE FROM run_source_identity
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(seq)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(removed.rows_affected(), 1);
        let reverted = query(
            "UPDATE view_agent SET folded_through = ?, status = 'running'
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(prior)
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(reverted.rows_affected(), 1);
        let restored_lease = query(
            "INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(&db_token)
        .bind(&holder)
        .bind(expires_at)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(restored_lease.rows_affected(), 1);
        let facts = fixture.count("SELECT COUNT(*) FROM journal").await;

        // The retry's guard snapshots the restored lease, then waits. The
        // terminal commit's effects land during that wait: the anchor, the new
        // journal head, idle status, and the deleted lease.
        lock_session_main_row(&mut fixture.observer, &session).await;
        let worker = fixture.worker.clone();
        let retry_session = session.clone();
        let retry_token = token.clone();
        let retry_rows = closing.clone();
        let committing = worker.commit_run(request(&retry_session, &retry_token, previous, &retry_rows));
        tokio::pin!(committing);
        tokio::select! {
            _ = &mut committing => panic!("the retry returned while the session row was locked"),
            result = tokio::time::timeout(BUDGET, wait_for_our_view_agent_record_lock(&mut fixture.observer)) => {
                result.expect("the retry must wait on the session row");
            }
        }
        let dropped = query(
            "DELETE FROM lease WHERE product_id = ? AND session_id = ? AND agent_id = ? AND token = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(&db_token)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(dropped.rows_affected(), 1);
        let restored = query(
            "INSERT INTO run_source_identity
                (product_id, session_id, agent_id, source_key, run_id, kind, step, seq,
                 first_seq, revision, preceding_seq, batch_digest)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .bind(&anchor.0)
        .bind(&anchor.1)
        .bind(&anchor.2)
        .bind(anchor.3)
        .bind(anchor.4)
        .bind(anchor.5)
        .bind(anchor.6)
        .bind(anchor.7)
        .bind(anchor.8.as_slice())
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(restored.rows_affected(), 1);
        let advanced = query(
            "UPDATE view_agent SET folded_through = ?, status = 'idle'
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(seq)
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(advanced.rows_affected(), 1);
        fixture.observer.execute(raw_sql("COMMIT")).await.unwrap();

        let result = committing.await;
        let Ok(RunCommitOutcome::AlreadyCommitted { receipt }) = result else {
            panic!("the terminal batch committed during the wait must return its original receipt, got {result:?}");
        };
        assert_eq!(receipt.version, version);
        assert_eq!(receipt.first_seq.get(), previous.journal_seq + 1);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal").await,
            facts,
            "a replay writes nothing"
        );
    })
    .await;
}

// A new batch is not a replay. If the lease disappears while it waits, the
// clock statement must still refuse it and write nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_new_batch_waiting_on_the_session_row_is_denied_without_the_lease() {
    with_mysql(|mut fixture| async move {
        fixture.load("lease-gone-while-locked").await;
        let session = fixture.session.clone();
        let token = fixture.claim().await;
        let opened = fixture
            .worker
            .open_run(&session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap();
        let rows = model_step(1, &[]);
        let facts = fixture.count("SELECT COUNT(*) FROM journal").await;

        lock_session_main_row(&mut fixture.observer, &session).await;
        let worker = fixture.worker.clone();
        let retry_session = session.clone();
        let retry_token = token.clone();
        let committing = worker.commit_run(request(
            &retry_session,
            &retry_token,
            opened.snapshot.version,
            &rows,
        ));
        tokio::pin!(committing);
        tokio::select! {
            _ = &mut committing => panic!("the commit returned while the session row was locked"),
            result = tokio::time::timeout(BUDGET, wait_for_our_view_agent_record_lock(&mut fixture.observer)) => {
                result.expect("the commit must wait on the session row");
            }
        }
        let dropped = query(
            "DELETE FROM lease WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&session)
        .bind(AGENT)
        .execute(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(dropped.rows_affected(), 1);
        fixture.observer.execute(raw_sql("COMMIT")).await.unwrap();

        let result = committing.await;
        assert!(
            matches!(result, Err(StoreError::LeaseDenied)),
            "a new batch whose lease disappeared during the wait must be denied, got {result:?}"
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal").await, facts);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM lease").await, 0);
    })
    .await;
}
