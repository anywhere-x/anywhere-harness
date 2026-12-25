#![cfg(feature = "database-contract-tests")]
// @proves SV-01 SV-12 SK-09 AR-03 AR-04

//! The next-generation session status read (`POST /sessions/status/read`) on
//! MySQL: `lifecycle` / `activity` / `main_agent_id` / `pending_block_count`
//! and `not_found`, read through the same authorized consistent snapshot as
//! every other observation. The archive block carries the committed main-agent marker.

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ApprovalReviewer, ApprovedAction, ArchiveSession, ArchiveStore, ArchiveTarget,
        BlockRun, BlockStart, BlockingStore, CreateSessionWithBackground, CreationBackground, LeaseStore,
        LeaseToken, MessageAdmission, NewSession, OpenedRunKind,
        PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore,
        RunIntakeStore, RunRowKind, RunVersion, ScheduledAdmissionStore, SessionAdmission, StoreError,
        SuspendOutcome,
        observe::{DebugJournalStore, JournalWindow, ObserveError, ObserveStore, ObserveTarget, SessionStatusItem},
    },
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "status-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource { product_id: "status-other", ..PRODUCT };
const MAIN: &str = "custom-main";
const RUN: &str = "status-run";
const BUDGET: Duration = Duration::from_secs(10);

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

struct Fixture {
    session: String,
    reader: MysqlProvider,
    writer: MysqlProvider,
    inspect: MySqlConnection,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let writer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        writer.initialize_schema().await.unwrap();
        let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01')")
            .bind(OTHER.product_id).execute(&mut inspect).await.unwrap();
        // Both sessions are created the way `POST /sessions/create` does:
        // through the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = writer
            .create_session_current(
                NewSession { product: PRODUCT, request_id: "create-status", main_agent_id: MAIN, metadata: None },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a fresh session")
        };
        Self { session, reader, writer, inspect }
    }

    /// A second session of another product, created through the same Store path
    /// so its directory and creation fact are as real as the owner's.
    async fn foreign_session(&self, request_id: &str) -> String {
        let SessionAdmission::Created(session) = self
            .writer
            .create_session_current(
                NewSession { product: OTHER, request_id, main_agent_id: "foreign-main", metadata: None },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a fresh foreign session")
        };
        session
    }

    /// Queue one input for the session's main agent through the current entry.
    /// The public entry addresses the session: the main agent is located inside
    /// the write transaction.
    async fn send(&self, request_id: &str) {
        let (located, scheduled) = self
            .writer
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body: request_id,
                title: None,
                config: &declaration(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(located, MAIN, "the main agent is located inside the write");
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the input {request_id:?} is a new delivery, got {:?}",
            scheduled.admission
        );
    }

    async fn lease(&self) -> LeaseToken {
        self.writer.acquire_lease(&self.session, MAIN, "status-worker").await.unwrap().unwrap().token
    }

    /// Open the Run and commit the step that proposes no tool call (a plain
    /// text step): the agent is `running` from here until its terminal
    /// commits, and the terminal is admissible without a tool to close.
    async fn start(&self, call: Option<&str>) -> (LeaseToken, RunVersion) {
        let lease = self.lease().await;
        let run = self.writer.open_run(&self.session, MAIN, RUN, &lease).await.unwrap().unwrap();
        assert_eq!(run.kind, OpenedRunKind::Started);
        let proposals: Vec<_> = call
            .into_iter()
            .map(|id| json!({"id": id, "name": "Read", "arguments": {"path": "original"}}))
            .collect();
        let version = self.append(&lease, run.snapshot.version, &[
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": proposals},
            })),
        ]).await;
        (lease, version)
    }

    async fn append(&self, lease: &LeaseToken, expected: RunVersion, rows: &[RunCommitRow]) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self
            .writer
            .commit_run(RunCommit { product_id: PRODUCT.product_id, session_id: &self.session, agent_id: MAIN, run_id: RUN, lease, expected, rows })
            .await
            .unwrap()
        else {
            panic!("expected a new journal batch")
        };
        version
    }

    async fn execute(&mut self, sql: &str) {
        self.inspect.execute(raw_sql(sql)).await.unwrap();
    }

    fn archive_request(&self, close_active: bool) -> ArchiveSession<'_> {
        ArchiveSession {
            target: ArchiveTarget { product: PRODUCT, session_id: &self.session },
            close_active,
            retention_seconds: 3600.0,
            holder: "status-archiver",
        }
    }
}

async fn statuses(provider: &MysqlProvider, product: ProductSource<'_>, ids: &[&str]) -> Vec<Value> {
    let ids = ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>();
    provider
        .session_status_read(product, &ids)
        .await
        .unwrap()
        .into_iter()
        .map(SessionStatusItem::into_json)
        .collect()
}

fn found(session: &str, lifecycle: &str, activity: &str, main: &str, pending: usize) -> Value {
    json!({
        "session_id": session, "result": "ok", "lifecycle": lifecycle, "activity": activity,
        "main_agent_id": main, "pending_block_count": pending,
    })
}

fn active_idle(session: &str, main: &str) -> Value {
    let mut status = found(session, "active", "idle", main, 0);
    status["summary"] = json!({
        "rev": 1, "agent_rev": 1, "working": false, "last_completed": null,
        "last_outcome": null, "last_activity_at": null, "attention": [],
    });
    status
}

fn missing(session: &str) -> Value {
    json!({"session_id": session, "result": "not_found"})
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: content.as_object().unwrap().clone() }
}

fn approval(reviewer: ApprovalReviewer, deadline: f64) -> BlockStart {
    BlockStart::Approval {
        action: ApprovedAction {
            name: "Read".into(),
            title: "read the approved file".into(),
            arguments: Map::from_iter([("path".into(), json!("original"))]),
            resolved_paths: None,
            resolved_file: None,
            bash_execution: None,
            device_directories: None,
            mcp_execution: None,
        },
        reason: Map::new(),
        reviewer,
        deadline,
    }
}

async fn with_mysql<F, Fut>(test: F)
where
    F: FnOnce(Fixture) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL test connection required")
        .parse()
        .expect("invalid MySQL test connection configuration");
    let options = options.disable_statement_logging();
    assert!(
        options.get_host() == "127.0.0.1" && options.get_socket().is_none(),
        "use a dedicated TCP loopback MySQL fixture"
    );
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))").fetch_one(&mut setup).await.unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_status_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut setup).await.unwrap();
    let options = options.database(&database);
    let run = tokio::spawn(async move { test(Fixture::new(options).await).await }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut setup).await.unwrap();
    run.unwrap();
}

// A fresh session is `active`/`idle` with the main id echoed verbatim (a custom
// id, not a positional guess); the same batch answers a foreign session and an
// unknown one as `not_found` and de-duplicates a repeated id.
// @proves SV-01 SK-09
#[tokio::test]
async fn mysql_session_status_reads_idle_active_and_not_found_in_one_snapshot() {
    with_mysql(async |fixture| {
        let foreign = fixture.foreign_session("create-foreign").await;
        // The read de-duplicates a repeated id (one item per distinct session,
        // in request order) and answers a foreign or unknown one as `not_found`.
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &[&fixture.session, &foreign, "missing", &fixture.session]).await,
            [
                active_idle(&fixture.session, MAIN),
                missing(&foreign),
                missing("missing"),
            ]
        );
        // The other product sees neither the owner's session nor its own twice.
        assert_eq!(
            statuses(&fixture.reader, OTHER, &[&fixture.session, &foreign]).await,
            [missing(&fixture.session), active_idle(&foreign, "foreign-main")]
        );
        // The bound and the identifier check are the legacy read's: an id is
        // invalid only when empty or carrying a control byte (a blank of
        // spaces is a valid, merely unknown, id and answers `not_found`).
        let too_many = vec!["s".to_owned(); 201];
        assert!(matches!(
            fixture.reader.session_status_read(PRODUCT, &too_many).await,
            Err(ObserveError::InvalidArgument)
        ));
        for invalid in [String::new(), "a\u{0}b".to_owned()] {
            assert!(matches!(
                fixture.reader.session_status_read(PRODUCT, &[invalid]).await,
                Err(ObserveError::InvalidArgument)
            ));
        }
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &["  "]).await,
            [missing("  ")]
        );
        assert_eq!(fixture.reader.session_status_read(PRODUCT, &[]).await.unwrap(), []);
    })
    .await;
}

// `running` follows the Session's own Run facts: the Run is running from its
// first committed step until its terminal, and a child's Run keeps the session
// running even while the main agent is idle.
// @proves SV-01
#[tokio::test]
async fn mysql_session_status_reports_running_from_the_sessions_own_runs() {
    with_mysql(async |mut fixture| {
        fixture.send("initial").await;
        let (lease, version) = fixture.start(None).await;
        let running = statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await;
        assert_eq!(running[0]["activity"], "running");
        assert_eq!(running[0]["summary"]["rev"], version.revision);
        assert_eq!(running[0]["summary"]["working"], true);
        assert_eq!(running[0]["pending_block_count"], 0);
        let ended = fixture
            .append(&lease, version, &[
                row(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
                row(RunRowKind::RunEnded, "end", json!({"outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"}})),
            ])
            .await;
        assert!(ended.revision > version.revision);
        let idle = statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await;
        assert_eq!(idle[0]["activity"], "idle");
        assert_eq!(idle[0]["summary"]["rev"], ended.revision);
        assert_eq!(idle[0]["summary"]["working"], false);
        assert_eq!(idle[0]["summary"]["last_outcome"], "completed");
        assert_eq!(idle[0]["summary"]["last_completed"]["run_id"], RUN);
        // A child of the same session still running keeps the session `running`,
        // with the main id taken from the directory's main row.
        fixture
            .execute(&format!(
                "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state,
                   status, run_id, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('{session}', 'a-child', '{product}', '{main}', 'created', 'running', 'child-run', 9, 9, 4, 2)",
                session = fixture.session,
                product = PRODUCT.product_id,
                main = MAIN,
            ))
            .await;
        let child_running = statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await;
        assert_eq!(child_running[0]["activity"], "running");
        assert_eq!(child_running[0]["main_agent_id"], MAIN);
        assert_eq!(child_running[0]["summary"]["working"], true);
        assert_eq!(child_running[0]["summary"]["last_completed"], idle[0]["summary"]["last_completed"]);
    })
    .await;
}

#[tokio::test]
async fn mysql_sidebar_activity_keeps_the_first_receipt_through_restore_without_journal_reads() {
    with_mysql(async |mut fixture| {
        let config = declaration();
        // The public entry addresses the session: the main agent is located
        // inside the write transaction.
        let message = PreparedUserMessage {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: "",
            request_id: "activity-input",
            body: "pending conversation input",
            title: None,
            config: &config,
            metadata: None,
        };
        let (located, scheduled) = fixture.writer.submit_pending_message(message).await.unwrap();
        assert_eq!(located, MAIN);
        let MessageAdmission::Delivered(receipt) = scheduled.admission else {
            panic!("expected the first receipt");
        };
        // The same request number while its first submission is still queued
        // replays the first receipt and writes nothing.
        let (_, replay) = fixture.writer.submit_pending_message(message).await.unwrap();
        assert_eq!(replay.admission, MessageAdmission::AlreadyDelivered(receipt));

        fixture.writer.archive_current(fixture.archive_request(true), "archive-receipt").await.unwrap();
        fixture.writer.restore_current(ArchiveTarget { product: PRODUCT, session_id: &fixture.session }, "restore-receipt").await.unwrap();

        let reads = "SELECT CAST(COALESCE(SUM(COUNT_READ), 0) AS UNSIGNED)
                     FROM performance_schema.table_io_waits_summary_by_table
                     WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'journal'";
        let before: u64 = query_scalar(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        let status = statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await;
        assert_eq!(status[0]["summary"]["last_activity_at"], receipt.received_at);
        let after: u64 = query_scalar(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(after, before);

        let target = ObserveTarget { session_id: &fixture.session, agent_id: MAIN };
        let page = fixture.reader.journal(PRODUCT, target, JournalWindow { limit: 1, before_seq: None }).await.unwrap();
        assert_eq!(page.items.len(), 1);
        let debug: u64 = query_scalar(reads).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(debug > after, "the fixture must count journal reads");
    }).await;
}

// A human approval is a product-answerable block (SV-12): while the Run parks
// on it the session is `running` with one pending block; an AI-reviewed one is
// not the product's to answer and does not count.
// @proves SV-12
#[tokio::test]
async fn mysql_session_status_counts_product_answerable_blocks() {
    with_mysql(async |fixture| {
        fixture.send("initial").await;
        let (lease, version) = fixture.start(Some("call")).await;
        let start = approval(ApprovalReviewer::User, fixture.writer.block_clock().await.unwrap() + 60.0);
        let id = start.id(RUN, "call");
        fixture.append(&lease, version, &[start.row(&id, "call").unwrap()]).await;
        assert_eq!(
            fixture.writer.suspend_run(BlockRun {
                session_id: &fixture.session, agent_id: MAIN, run_id: RUN, lease: &lease,
            }).await.unwrap(),
            SuspendOutcome::Parked
        );
        let status = statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await;
        assert_eq!(status[0]["activity"], "running");
        assert_eq!(status[0]["pending_block_count"], 1);
        assert_eq!(status[0]["summary"]["working"], true);
        assert_eq!(status[0]["summary"]["attention"], json!([
            {"agent_id": MAIN, "block_id": id, "kind": "approval"},
        ]));
    })
    .await;
}

// The archive gate: an archived session the product owns is `ok` with
// `lifecycle: "archived"`, idle, no pending block, and the main agent read from
// the persisted main-agent marker. A
// cleared block is a purge marker: `not_found`. Another product never sees it.
// @proves AR-03 AR-04 SK-09
#[tokio::test]
async fn mysql_session_status_reads_the_committed_archived_main_identity() {
    with_mysql(async |mut fixture| {
        // A child with an id that sorts before the main agent: the main id must
        // come from the parent relationship, never from the block order.
        let child = "a-child";
        let fact = json!({"parent_agent_id": MAIN, "product_id": PRODUCT.product_id}).to_string();
        let digest = format!("{:x}", Sha256::digest(fact.as_bytes()));
        let digest = &digest[..16];
        let mut tx = fixture.inspect.begin().await.unwrap();
        query("UPDATE view_agent SET journal_head = journal_head + 1
               WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(MAIN).execute(&mut *tx).await.unwrap();
        let seq: i64 = query_scalar("SELECT journal_head FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(MAIN).fetch_one(&mut *tx).await.unwrap();
        query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
               SELECT session_id, ?, ?, type, occurred_at, format_version, ?, ?, product_id FROM journal
               WHERE session_id = ? AND agent_id = ? AND seq = 1")
            .bind(child).bind(seq).bind(&fact).bind(digest).bind(&fixture.session).bind(MAIN)
            .execute(&mut *tx).await.unwrap();
        query("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state,
               status, folded_through, rev, agent_rev, inbox_rev)
               VALUES (?, ?, ?, ?, 'created', 'idle', ?, 1, 1, 0)")
            .bind(&fixture.session).bind(child).bind(PRODUCT.product_id).bind(MAIN).bind(seq)
            .execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        let archived = fixture.writer.archive_current(fixture.archive_request(false), "archive-status").await.unwrap();
        assert_eq!(archived.agents.len(), 2);

        let archived_item = found(&fixture.session, "archived", "idle", MAIN, 0);
        assert_eq!(statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await, [archived_item]);
        // The block order names the child first (`a-child` < `custom-main`), so
        // the status read uses the persisted marker to identify the main agent.
        assert_eq!(archived.agents.first().map(String::as_str), Some(child));
        assert_eq!(
            statuses(&fixture.reader, OTHER, &[&fixture.session]).await,
            [missing(&fixture.session)]
        );
        // Restore: the session is active again with the same main agent.
        let restored = fixture
            .writer
            .restore_current(ArchiveTarget { product: PRODUCT, session_id: &fixture.session }, "restore-status")
            .await
            .unwrap();
        assert!(restored.contains(&MAIN.to_owned()));
        let status = statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await;
        assert_eq!(status[0]["lifecycle"], "active");
        assert_eq!(status[0]["activity"], "idle");
        assert_eq!(status[0]["main_agent_id"], MAIN);
        assert_eq!(status[0]["summary"]["working"], false);
        assert!(status[0]["summary"]["rev"].as_u64().unwrap() > 1);
        // Archive again, then clear the payloads through the real delete: the
        // rows stay as purge markers and the session no longer exists for any
        // reader.
        fixture.writer.archive_current(fixture.archive_request(false), "rearchive-status").await.unwrap();
        let cleared = fixture.writer.delete_current(
            ArchiveTarget { product: PRODUCT, session_id: &fixture.session },
            true,
        ).await.unwrap();
        let mut cleared = cleared;
        cleared.sort();
        let mut expected = vec![child.to_owned(), MAIN.to_owned()];
        expected.sort();
        assert_eq!(cleared, expected);
        let markers: i64 = query_scalar("SELECT COUNT(*) FROM archive_block WHERE session_id = ? AND payload IS NULL")
            .bind(&fixture.session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(markers, 2, "the delete must leave the cleared rows in place");
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await,
            [missing(&fixture.session)]
        );
    })
    .await;
}

// The archive gate, as two facts projected apart: any `archive_block` row of
// the product gates the session's hot rows, and only a gated session with at
// least one still-packed row is an archive. A session whose rows are all
// cleared is `not_found` even while the fixture keeps a hot, running directory
// for it — the purge marker shadows the hot row instead of being skipped.
// @proves AR-03 AR-04 SK-09
#[tokio::test]
async fn mysql_session_status_lets_a_cleared_block_shadow_the_hot_row() {
    with_mysql(async |mut fixture| {
        for session in ["gate-packed", "gate-cleared", "gate-mixed"] {
            query(
                "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                          folded_through, rev, agent_rev, inbox_rev)
                 VALUES (?, 'shadow-main', ?, 'created', 'running', 1, 1, 0, 0)",
            )
            .bind(session)
            .bind(PRODUCT.product_id)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        }
        query(
            "INSERT INTO archive_block (session_id, agent_id, product_id, payload, packed_at)
             VALUES ('gate-packed', 'shadow-main', ?, X'01', 1),
                    ('gate-cleared', 'shadow-main', ?, NULL, 1),
                    ('gate-mixed', 'shadow-main', ?, NULL, 1),
                    ('gate-mixed', 'shadow-child', ?, X'01', 1)",
        )
        .bind(PRODUCT.product_id)
        .bind(PRODUCT.product_id)
        .bind(PRODUCT.product_id)
        .bind(PRODUCT.product_id)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        let archived = |session: &str| {
            json!({
                "session_id": session, "result": "ok", "lifecycle": "archived",
                "activity": "idle", "main_agent_id": "shadow-main", "pending_block_count": 0,
            })
        };
        // Packed: the archive row wins over the hot, running directory and the
        // payload (an unreadable X'01' here) is never opened while a hot main
        // row names the agent.
        assert_eq!(statuses(&fixture.reader, PRODUCT, &["gate-packed"]).await, [archived("gate-packed")]);
        // Cleared rows only: the hot row is shadowed and the session is gone,
        // even though the fixture still holds a running hot directory for it.
        assert_eq!(statuses(&fixture.reader, PRODUCT, &["gate-cleared"]).await, [missing("gate-cleared")]);
        // A cleared row beside a packed one: still an archive.
        assert_eq!(statuses(&fixture.reader, PRODUCT, &["gate-mixed"]).await, [archived("gate-mixed")]);
        // All three in one request, in request order, from one snapshot; the
        // duplicate is answered once.
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &["gate-cleared", "gate-packed", "gate-mixed", "gate-cleared"]).await,
            [missing("gate-cleared"), archived("gate-packed"), archived("gate-mixed")]
        );
        // A cleared row of another product is neither this product's gate nor
        // its archive: the owner's own hot directory still answers.
        query(
            "INSERT INTO archive_block (session_id, agent_id, product_id, payload, packed_at)
             VALUES (?, 'nobody', ?, NULL, 1)",
        )
        .bind(&fixture.session)
        .bind(OTHER.product_id)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await,
            [active_idle(&fixture.session, MAIN)]
        );
        // The other product's own row gates it for that product, payload-less:
        // not found there either.
        assert_eq!(statuses(&fixture.reader, OTHER, &[&fixture.session]).await, [missing(&fixture.session)]);
    })
    .await;
}

// @proves AR-02 AR-03 AR-04 V-26
#[tokio::test]
async fn mysql_session_status_reads_archive_metadata_without_decoding_payload() {
    with_mysql(async |mut fixture| {
        for (session, agent, is_main) in [
            ("status-two-main", "main-a", true),
            ("status-two-main", "main-b", true),
            ("status-no-main", "orphan", false),
            ("status-main", "a-child", false),
            ("status-main", "z-main", true),
        ] {
            query("INSERT INTO archive_block
                   (session_id, agent_id, product_id, payload, retention_until, packed_at, is_main)
                   VALUES (?, ?, ?, X'01', 1795800000.0, 1, ?)")
                .bind(session).bind(agent).bind(PRODUCT.product_id).bind(is_main)
                .execute(&mut fixture.inspect).await.unwrap();
        }
        for inconsistent in ["status-two-main", "status-no-main"] {
            let result = fixture.reader.session_status_read(PRODUCT, &[inconsistent.to_owned()]).await;
            assert!(matches!(result, Err(ObserveError::Store(StoreError::InconsistentState))), "{result:?}");
        }
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &["status-main"]).await,
            [found("status-main", "archived", "idle", "z-main", 0)],
        );
        assert!(fixture.writer.restore_current(ArchiveTarget {
            product: PRODUCT, session_id: "status-main",
        }, "restore-invalid-status").await.is_err(), "restoring an invalid payload must fail");
    }).await;
}

// The product authorization is read inside the same snapshot as the items: a
// product whose credential is no longer current gets no answer at all, and a
// disabled product is refused the same way.
// @proves SK-09
#[tokio::test]
async fn mysql_session_status_refuses_a_product_that_is_no_longer_current() {
    with_mysql(async |mut fixture| {
        let stale = ProductSource { product_key_version: 2, ..PRODUCT };
        assert!(matches!(
            fixture.reader.session_status_read(stale, &[fixture.session.clone()]).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        let expired = ProductSource { expires_at: 0.0, ..PRODUCT };
        assert!(matches!(
            fixture.reader.session_status_read(expired, &[fixture.session.clone()]).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert_eq!(
            statuses(&fixture.reader, PRODUCT, &[&fixture.session]).await,
            [active_idle(&fixture.session, MAIN)]
        );
        fixture
            .execute(&format!("UPDATE products SET status = 'disabled' WHERE id = '{}'", PRODUCT.product_id))
            .await;
        assert!(matches!(
            fixture.reader.session_status_read(PRODUCT, &[fixture.session.clone()]).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    })
    .await;
}
