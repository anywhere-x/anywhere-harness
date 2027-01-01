#![cfg(feature = "database-contract-tests")]
// @proves R-06 MB-01 SV-03

//! Eligible main-agent checkpoints publish their public documents from
//! the committing transaction itself: `RunCommitDelta::observation` carries the
//! batch that the authorized `committed_docs` read would have returned, and the
//! commit sends no additional SQL statement. Anything the transaction cannot
//! rebuild completely leaves `observation` empty for the ordinary read path.

#[path = "support/text_close_compaction.rs"]
mod batch;

use std::{collections::BTreeMap, env, future::Future, num::NonZeroU32, sync::Arc, sync::LazyLock, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        CommittedToolState, CreateSessionWithBackground, CreationBackground, LeaseToken, LeaseStore, MessageAdmission,
        NewSession, OpenedRunKind, PreparedUserMessage,
        ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore,
        RunIntakeStore,
        RunRowKind, RunSnapshot, RunVersion, ScheduledAdmissionStore, SessionAdmission, StoreError,
        environment_source_key,
        observe::{
            ObservationSource, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget,
            RevisionFloor,
            docs::{CommittedDocsStore, DocsBatch, DocsCoverage, DocsDelivery, DocsScope, MAX_DOCS_BATCH_BYTES},
        },
    },
};
use batch::{model_call, ordinary_close, row, text_close_batch, tooled_close};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use tokio::time::timeout;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "direct-docs-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "direct-docs-run";
const BUDGET: Duration = Duration::from_secs(10);
const REPLY: &str = "The final answer.";

/// Logical statements of the terminal commit that carries the reply, the step
/// end and the Run end (C-03): the transaction, its statements and its commit.
/// Driver housekeeping is left out, because it depends on the statement cache
/// being warm (`Prepare`, `Close stmt`) and on pool returns (`Ping`), not on the
/// commit. The direct projection reads nothing of its own: a change here is a
/// statement added to or removed from the commit, not the projection.
/// The guard locks the session row through `view_agent_session_fence`, the
/// index admission uses, so the commit queues behind an admission that arrived
/// first (C-03). That statement fixes its read view before the wait, so the
/// manual-compaction gate stays on the later clock statement (CP-13). Both
/// terminal batches still send the same statements, so the projection adds none.
const TERMINAL_COMMIT_STATEMENTS: &[(&str, i64)] = &[
    ("statement/sql/begin", 1),
    // One statement moves the main-row projection and records the exact replay
    // receipt. Lease release still checks the clock after the projection.
    ("statement/com/Execute", 9),
    ("statement/sql/commit", 1),
];

/// Statement events that are the commit's own work.
const COMMIT_EVENTS: &[&str] = &["statement/sql/begin", "statement/com/Execute", "statement/sql/commit"];

/// The declaration of every Run the fixture opens unless a test says
/// otherwise. The main agent's policy names the one catalogue entry;
/// `agent.context` declares the window, so the agent document carries a
/// `context_usage` document with a persisted baseline.
static CONFIG: LazyLock<Map<String, Value>> = LazyLock::new(|| {
    json!({
        "models": [{
            "id": "fixture", "name": "Fixture", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Main",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
            "context": {"window": 200000, "trigger_ratio": 0.8},
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
});

/// The same declaration without a `context` section, as the other MySQL
/// fixtures use: a tool result needs no model input shape. (The window itself
/// is then the Runtime default — CF-10; no test here reads it.)
static PLAIN_CONFIG: LazyLock<Map<String, Value>> = LazyLock::new(|| {
    json!({
        "models": [{
            "id": "fixture", "name": "Fixture", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Main",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
});

struct Fixture {
    worker: MysqlProvider,
    peer: MysqlProvider,
    inspect: MySqlConnection,
    database: String,
    session: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require a private MySQL fixture")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let database = format!("contract_direct_docs_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let scoped = options.database(&database);
    let dropped = database.clone();
    let result = tokio::spawn(async move {
        let worker = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut inspect = MySqlConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01')")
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
            panic!("fixture must create a main agent");
        };
        test(Fixture { worker, peer, inspect, database: database.clone(), session }).await;
    })
    .await;
    query(&format!("DROP DATABASE {dropped}"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

fn message<'a>(session: &'a str, id: &'a str, config: &'a Map<String, Value>) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id: session,
        agent_id: AGENT,
        request_id: id,
        title: None,
        body: "question",
        config,
        metadata: None,
    }
}

/// A complete usage baseline in the shape the commit reads (`prompt_tokens` +
/// `completion_tokens`): the commit then knows the context usage exactly and the
/// public document needs no estimate.
fn usage() -> Value {
    json!({"prompt_tokens": 1200, "completion_tokens": 40})
}

fn target<'a>(session: &'a str) -> ObserveTarget<'a> {
    ObserveTarget { session_id: session, agent_id: AGENT }
}

impl Fixture {
    /// Open a Run on one ordinary message. The agent is between steps after it.
    async fn start(&self, run: &str, input: &str) -> (LeaseToken, RunSnapshot) {
        self.start_with(run, input, &CONFIG).await
    }

    async fn start_with(
        &self,
        run: &str,
        input: &str,
        config: &Map<String, Value>,
    ) -> (LeaseToken, RunSnapshot) {
        // The session's first product input declares its configuration. The
        // public entry addresses the session: the main agent is located inside
        // the write transaction.
        let scheduled = self
            .peer
            .submit_pending_message(PreparedUserMessage { agent_id: "", ..message(&self.session, input, config) })
            .await
            .unwrap()
            .1;
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the opening input is a new delivery, got {:?}",
            scheduled.admission
        );
        let lease = self
            .worker
            .acquire_lease(&self.session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .worker
            .open_run(&self.session, AGENT, run, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot)
    }

    async fn commit(
        &self,
        run: &str,
        lease: &LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Result<RunCommitOutcome, StoreError> {
        self.worker
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &self.session,
                agent_id: AGENT,
                run_id: run,
                lease,
                expected,
                rows,
            })
            .await
    }

    /// Statements every connection of this isolated database has sent, other than
    /// the inspecting one: what the two providers actually issued, by event.
    async fn statements(&mut self) -> BTreeMap<String, i64> {
        let rows: Vec<(String, i64)> = query_as(
            "SELECT e.EVENT_NAME, CAST(e.COUNT_STAR AS SIGNED)
             FROM performance_schema.events_statements_summary_by_thread_by_event_name AS e
             JOIN performance_schema.threads AS t ON t.THREAD_ID = e.THREAD_ID
             WHERE t.PROCESSLIST_DB = ? AND t.PROCESSLIST_ID <> CONNECTION_ID() AND e.COUNT_STAR > 0",
        )
        .bind(&self.database)
        .fetch_all(&mut self.inspect)
        .await
        .unwrap();
        rows.into_iter()
            .fold(BTreeMap::new(), |mut counts: BTreeMap<String, i64>, (event, count)| {
                *counts.entry(event).or_insert(0) += count;
                counts
            })
    }

    // The two single-connection providers have both run by the time start()
    // returns. Pin their thread IDs across this measurement: a missing thread
    // in a process-list join must not look like a baseline of zero.
    async fn provider_threads(&mut self) -> [u64; 2] {
        let ids: Vec<u64> = query_scalar(
            "SELECT THREAD_ID FROM performance_schema.threads
             WHERE PROCESSLIST_DB = DATABASE() AND PROCESSLIST_ID <> CONNECTION_ID() ORDER BY THREAD_ID",
        ).fetch_all(&mut self.inspect).await.unwrap();
        ids.try_into().expect("both provider connections must be visible")
    }

    // Rejoining the process list for each snapshot can lose one provider
    // transiently, subtracting its lifetime totals from a statement delta.
    async fn pinned_statements(&mut self, ids: [u64; 2]) -> BTreeMap<String, i64> {
        let rows: Vec<(String, i64)> = query_as(
            "SELECT EVENT_NAME, CAST(COUNT_STAR AS SIGNED)
             FROM performance_schema.events_statements_summary_by_thread_by_event_name
             WHERE THREAD_ID IN (?, ?) AND EVENT_NAME IN ('statement/com/Execute',
                 'statement/sql/begin', 'statement/sql/commit', 'statement/sql/rollback')",
        ).bind(ids[0]).bind(ids[1]).fetch_all(&mut self.inspect).await.unwrap();
        assert_eq!(rows.len(), ids.len() * 4, "every counter must exist on both provider connections");
        let mut totals = BTreeMap::new();
        for (name, count) in rows { *totals.entry(name).or_default() += count; }
        totals
    }

    async fn executions(&mut self, ids: [u64; 2]) -> [i64; 2] {
        let counts: Vec<i64> = query_scalar(
            "SELECT CAST(COUNT_STAR AS SIGNED)
             FROM performance_schema.events_statements_summary_by_thread_by_event_name
             WHERE THREAD_ID IN (?, ?) AND EVENT_NAME = 'statement/com/Execute' ORDER BY THREAD_ID",
        ).bind(ids[0]).bind(ids[1]).fetch_all(&mut self.inspect).await.unwrap();
        counts.try_into().expect("a missing execution counter invalidates the measurement")
    }

    async fn bytes_sent(&mut self) -> i64 {
        query_scalar(
            "SELECT CAST(COALESCE(SUM(CAST(s.VARIABLE_VALUE AS UNSIGNED)), 0) AS SIGNED)
             FROM performance_schema.status_by_thread AS s
             JOIN performance_schema.threads AS t ON t.THREAD_ID = s.THREAD_ID
             WHERE t.PROCESSLIST_DB = ? AND t.PROCESSLIST_ID <> CONNECTION_ID()
               AND s.VARIABLE_NAME = 'Bytes_sent'",
        )
        .bind(&self.database)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap()
    }

    async fn agent_fetches(&mut self) -> (i64, i64) {
        // Count primary-key reads separately from the session fence's range
        // traversal (the matching row and the end-of-range fetch).
        query_as(
            "SELECT CAST(SUM(IF(INDEX_NAME = 'PRIMARY', COUNT_FETCH, 0)) AS SIGNED),
                    CAST(SUM(IF(INDEX_NAME = 'view_agent_session_fence', COUNT_FETCH, 0)) AS SIGNED)
             FROM performance_schema.table_io_waits_summary_by_index_usage
             WHERE OBJECT_SCHEMA = ? AND OBJECT_NAME = 'view_agent'",
        )
        .bind(&self.database)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap()
    }

    async fn timeline_fetches(&mut self) -> BTreeMap<String, i64> {
        let rows: Vec<(String, i64)> = query_as(
            "SELECT COALESCE(INDEX_NAME, '(none)'), CAST(COUNT_FETCH AS SIGNED)
             FROM performance_schema.table_io_waits_summary_by_index_usage
             WHERE OBJECT_SCHEMA = ? AND OBJECT_NAME = 'view_timeline' AND COUNT_FETCH > 0",
        )
        .bind(&self.database)
        .fetch_all(&mut self.inspect)
        .await
        .unwrap();
        rows.into_iter().collect()
    }

    /// The authorized read a publisher issues after the commit.
    async fn read_docs(&self, from: i64, to: i64) -> DocsBatch {
        timeout(BUDGET, self.worker.committed_docs(PRODUCT.product_id, target(&self.session), from, to))
            .await
            .expect("the committed read finishes within the budget")
            .expect("the committed read succeeds")
    }

    async fn insert_dispatched_child(&mut self, at: RunVersion) {
        query(
            "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
                 definition_name, creation_state, status, folded_through, rev, agent_rev, inbox_rev, subagent_change_rev)
             VALUES (?, 'child', ?, ?, 'call-child', 'reader', 'dispatched', 'idle', 0, 0, 0, 0, ?)",
        )
        .bind(&self.session)
        .bind(PRODUCT.product_id)
        .bind(AGENT)
        .bind(revision(at))
        .execute(&mut self.inspect)
        .await
        .unwrap();
    }
}

fn committed(outcome: RunCommitOutcome) -> Committed {
    let RunCommitOutcome::Committed { previous, version, delta, .. } = outcome else {
        panic!("expected a fresh commit");
    };
    Committed { previous, version, observation: delta.observation }
}

struct Committed {
    previous: RunVersion,
    version: RunVersion,
    observation: Option<Arc<DocsBatch>>,
}

/// Encode a batch for a subscriber that has caught up to `safe`.
fn frame(batch: &DocsBatch, safe: i64) -> Value {
    let DocsDelivery::Send(frame) = batch
        .delivery_after(batch.scope(), safe, batch.coverage().to_rev)
        .expect("the batch names its own scope")
    else {
        panic!("the batch must be ahead of the subscriber");
    };
    frame.to_json()
}

/// The text-only final batch, with a complete usage baseline on the model call.
fn text_close(tag: &str) -> Vec<RunCommitRow> {
    let mut rows = text_close_batch(tag, REPLY);
    rows[1].content.insert("usage".into(), usage());
    rows
}

fn revision(version: RunVersion) -> i64 {
    i64::try_from(version.revision).unwrap()
}

/// The connection a checkout returns runs `after_release` (RELEASE_ALL_LOCKS,
/// or a rollback first) as a spawned background task, and that statement lands
/// in the same per-thread counters `statements()` reads. Poll both pools until
/// every connection is back and its cleanup has run; a fixed sleep both
/// fluttered on a slow machine and waited when nothing was pending. Same
/// signal as `mysql_claim_round_trips.rs::wait_for_returns`.
async fn settle(fixture: &Fixture) {
    tokio::time::timeout(BUDGET, async {
        while !fixture.worker.test_pool_is_idle() || !fixture.peer.test_pool_is_idle() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("all fixture checkouts returned to their pools");
}

// The plain text-only final batch of a main agent carries its public documents
// out of the committing transaction, equal to what the authorized read returns.
// @proves R-06 MB-01 SV-03
#[tokio::test]
async fn mysql_text_close_of_a_main_agent_publishes_its_documents_from_the_transaction() {
    isolated(|fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("fast")).await.unwrap());
        let observation = commit.observation.expect("the text-only final batch carries its documents");
        assert_eq!(observation.scope(), &DocsScope::new(target(&fixture.session), PRODUCT.product_id));
        let from = revision(commit.previous);
        let to = revision(commit.version);
        assert_eq!(observation.coverage(), DocsCoverage { from_rev: from, to_rev: to });

        // Exactly the frame a caught-up subscriber receives from the authorized
        // read the publisher would otherwise issue after the commit.
        let read = fixture.read_docs(from, to).await;
        assert_eq!(read.coverage(), observation.coverage());
        assert_eq!(frame(&observation, from), frame(&read, from), "the committed documents equal the authorized read");
        // The encoded packet round-trips through the transport decoder.
        assert_eq!(DocsBatch::decode(&observation.encode().unwrap()).unwrap(), *observation);

        let frame = frame(&observation, from);
        let agent = &frame["agent"];
        assert_eq!(agent["status"], "idle");
        assert_eq!(agent["step"], 1);
        assert_eq!(agent["run_id"], RUN);
        assert_eq!(agent["rev"], to);
        assert_eq!(agent["context_usage"]["basis"], "usage", "a persisted baseline needs no estimate");
        assert_eq!(agent["context_usage"]["used"], 1240);
        assert_eq!(agent["last_completed"]["run_id"], RUN);
        assert!(frame.get("inbox").is_none(), "the inbox did not change in this interval");
        assert!(frame.get("subagents").is_none(), "the directory is empty");
        assert!(frame.get("pending").is_none(), "no block is pending");
        // The batch sorts by coordinate. The Run card keeps the coordinate of
        // its `run.started` fact, which precedes this step's model call.
        let timeline = frame["timeline"].as_array().expect("the reply and the Run card travel");
        assert_eq!(timeline.len(), 2);
        assert_eq!(timeline[0]["kind"], "run");
        assert_eq!(timeline[0]["entry_key"], RUN);
        assert_eq!(timeline[0]["rev"], to);
        assert_eq!(timeline[0]["payload"]["outcome"], "completed");
        assert_eq!(timeline[0]["last_seq"].as_i64(), Some(i64::try_from(commit.version.journal_seq).unwrap()));
        assert_eq!(timeline[1]["kind"], "model.call.content");
        assert_eq!(timeline[1]["payload"]["content"], REPLY);
        assert_eq!(timeline[1]["rev"], to);
    })
    .await;
}

// @proves SV-01 SV-03 SK-09
#[tokio::test]
async fn initial_history_reads_one_authorized_head_and_preserves_later_state() {
    use anywhere_engine_store::store::observe::{SessionHistoryRead, SessionObservationTarget};
    isolated(|mut fixture| async move {
        let session = fixture.session.clone();
        let target = SessionObservationTarget { session_id: &session, agent_id: None };
        let before = fixture.statements().await;
        let SessionHistoryRead::Page { page, target_agent_id, watermark } = fixture.worker
            .session_observation_history(PRODUCT, target, 20, 1, None).await.unwrap()
            else { panic!("expected first page") };
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(target_agent_id, AGENT);
        assert!(page.before.is_none() && page.items.is_empty() && page.complete_run_ids.is_empty());
        let opening = page.opening.unwrap();
        assert_eq!(opening.watermark, watermark);
        let original = opening.into_snapshot(&fixture.session);
        let reference = fixture.peer.session_timeline(PRODUCT, &fixture.session, 20, None).await.unwrap();
        assert_eq!(original, reference.opening.unwrap().into_snapshot(&fixture.session));
        let wrong = ProductSource { product_id: "wrong-product", ..PRODUCT };
        assert!(matches!(fixture.worker.session_observation_history(wrong, target, 20, 1, None).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        fixture.peer.submit_pending_message(message(&fixture.session, "queued", &CONFIG)).await.unwrap();
        let SessionHistoryRead::Page { page, .. } = fixture.worker
            .session_observation_history(PRODUCT, target, 20, 1, None).await.unwrap()
            else { panic!("expected queued input") };
        let snapshot = page.opening.unwrap().into_snapshot(&fixture.session);
        assert_eq!(snapshot["queued_inputs"].as_array().unwrap().len(), 1);
        eprintln!("initial history: {cost:?}");
        assert_eq!(cost["statement/com/Execute"], 1);
    }).await;
}

// @proves SV-03 SV-10
#[tokio::test]
async fn mysql_publication_avoids_redundant_snapshot_and_unchanged_directory_reads() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("budget")).await.unwrap());
        let from = revision(commit.previous);
        let threads = fixture.provider_threads().await;
        let before = fixture.pinned_statements(threads).await;
        let read = fixture.read_docs(from, revision(commit.version)).await;
        let after = fixture.pinned_statements(threads).await;
        assert_eq!(frame(&read, from), frame(commit.observation.as_ref().unwrap(), from));
        let docs = difference(after.clone(), &before);
        let parent = fixture.worker.parent_revision(PRODUCT.product_id, &fixture.session, AGENT).await.unwrap();
        assert!(parent.is_none());
        let lookup = difference(fixture.pinned_statements(threads).await, &after);
        assert_eq!(lookup, BTreeMap::from([("statement/com/Execute".to_string(), 1)]), "docs {docs:?}");
        println!("committed publication statements: {docs:?}");
        assert_eq!(docs, BTreeMap::from([("statement/com/Execute".to_string(), 1)]), "one authorized snapshot");
        let before = fixture.pinned_statements(threads).await;
        let full = fixture.read_docs(0, revision(commit.version)).await;
        let cost = difference(fixture.pinned_statements(threads).await, &before);
        assert_eq!(frame(&full, 0)["inbox"]["items"], json!([]));
        assert_eq!(cost, docs, "empty inbox required extra reads");
    }).await;
}

// @proves SV-03 SV-10
#[tokio::test]
async fn mysql_resume_reuses_authorized_head_and_skips_unchanged_directory() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("resume")).await.unwrap());
        let from = revision(commit.previous);
        let before = fixture.statements().await;
        let changes = fixture.worker.timeline_changes(
            ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT)),
            target(&fixture.session),
            Some(RevisionFloor::ResumeAfter(from)),
        ).await.unwrap();
        assert_eq!(changes.rev, revision(commit.version));
        assert_eq!(changes.entries.len(), 2);
        assert!(changes.subagents.items.is_empty());
        assert_eq!(changes.subagents.rev, 0, "an empty directory does not advance with the parent");
        let cost = difference(fixture.statements().await, &before);
        println!("timeline resume statements: {cost:?}");
        assert_eq!(cost["statement/com/Execute"], 2, "resume needs only the authorized head and cards when the archive is empty: {cost:?}");
        let before_attach = fixture.statements().await;
        let attached = fixture.peer.timeline_changes(
            ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT)),
            target(&fixture.session),
            Some(RevisionFloor::AttachAfter(from)),
        ).await.unwrap();
        let attach_cost = difference(fixture.statements().await, &before_attach);
        assert_eq!(attach_cost["statement/com/Execute"], 2, "no active child lookup for an empty directory");
        assert_eq!(attached.subagents, changes.subagents);

        fixture.insert_dispatched_child(commit.previous).await;
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let before_mix = fixture.statements().await;
        let subject = target(&fixture.session);
        let (resume, attached) = tokio::join!(biased;
            fixture.worker.timeline_changes(auth, subject, Some(RevisionFloor::ResumeAfter(from))),
            fixture.worker.timeline_changes(auth, subject, Some(RevisionFloor::AttachAfter(from))),
        );
        assert!(resume.unwrap().subagents.items.is_empty());
        assert_eq!(attached.unwrap().subagents.items.len(), 1, "attach includes the active child at the floor");
        let mixed = difference(fixture.statements().await, &before_mix);
        assert_eq!(mixed["statement/sql/commit"], 1, "attachment and resume share one snapshot: {mixed:?}");
    }).await;
}

// @proves SV-03 SV-10
#[tokio::test]
async fn large_active_directory_reopens_only_the_attachment_snapshot() {
    use anywhere_engine_store::store::observe::DEFAULT_SUBAGENT_PAGE;
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("directory")).await.unwrap());
        let from = revision(commit.previous);
        for index in 0..=DEFAULT_SUBAGENT_PAGE {
            query("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
                       definition_name, creation_state, status, folded_through, rev, agent_rev, inbox_rev, subagent_change_rev)
                   VALUES (?, ?, ?, ?, ?, 'reader', 'dispatched', 'idle', 0, 0, 0, 0, ?)")
                .bind(&fixture.session).bind(format!("child-{index}"))
                .bind(PRODUCT.product_id).bind(AGENT).bind(format!("call-{index}"))
                .bind(from).execute(&mut fixture.inspect).await.unwrap();
        }
        let before = fixture.statements().await;
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let subject = target(&fixture.session);
        let (resume, attached, peer) = tokio::join!(biased;
            fixture.worker.timeline_changes(auth, subject, Some(RevisionFloor::ResumeAfter(from))),
            fixture.worker.timeline_changes(auth, subject, Some(RevisionFloor::AttachAfter(from))),
            fixture.worker.timeline_changes(auth, subject, Some(RevisionFloor::ResumeAfter(from))),
        );
        let cost = difference(fixture.statements().await, &before);
        assert!(resume.unwrap().subagents.items.is_empty());
        assert!(peer.unwrap().subagents.items.is_empty());
        assert_eq!(attached.unwrap().subagents.items.len(), DEFAULT_SUBAGENT_PAGE + 1);
        assert_eq!(cost["statement/sql/commit"], 2, "large directory must leave the shared read: {cost:?}");
    }).await;
}

// @proves SV-03
#[tokio::test]
async fn mysql_resume_batch_shares_one_snapshot_for_four_distinct_floors() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "resume-open").await;
        let close = committed(fixture.commit(RUN, &lease, opened.version, &text_close("resume-batch")).await.unwrap());
        let from = revision(close.previous);
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let first_session = fixture.session.clone();
        let SessionAdmission::Created(second_session) = fixture.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "resume-second", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("create second session") };
        fixture.session.clone_from(&second_session);
        let (lease, opened) = fixture.start("second", "resume-second-open").await;
        fixture.commit("second", &lease, opened.version, &text_close("resume-second")).await.unwrap();
        let sessions = [&first_session, &second_session, &first_session, &second_session];
        let floors = [from, from - 1, 1, 0];
        assert!(from >= 3);
        let mut expected = Vec::new();
        for (session, floor) in sessions.into_iter().zip(floors) {
            let page = fixture.peer.timeline_changes(auth, target(session), Some(RevisionFloor::ResumeAfter(floor))).await.unwrap();
            assert!(!page.entries.is_empty());
            expected.push((page.timeline_reset_rev, page.into_session_update(session)));
        }

        let before = fixture.statements().await;
        let read = |index: usize| fixture.worker.timeline_changes(auth, target(sessions[index]), Some(RevisionFloor::ResumeAfter(floors[index])));
        let (one, two, three, four) = tokio::join!(biased;
            read(0), read(1), read(2), read(3),
        );
        let cost = difference(fixture.statements().await, &before);
        for ((page, expected), session) in [one, two, three, four].into_iter().zip(expected).zip(sessions) {
            let page = page.unwrap();
            assert_eq!((page.timeline_reset_rev, page.into_session_update(session)), expected);
        }
        assert_eq!(cost["statement/sql/commit"], 1, "four resume requests share one snapshot: {cost:?}");
        assert_eq!(cost["statement/com/Execute"], 2, "one head query and one card query: {cost:?}");
    }).await;
}

// @proves SV-03
#[tokio::test]
async fn mysql_resume_batch_keeps_denials_and_single_card_fallback_in_one_snapshot() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "resume-open").await;
        let close = committed(fixture.commit(RUN, &lease, opened.version, &text_close("resume-batch")).await.unwrap());
        let from = revision(close.previous);
        let to = revision(close.version);
        let session = fixture.session.clone();
        query("INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key,
                                         last_seq, rev, run_id, step, kind, payload)
               WITH RECURSIVE cards(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cards WHERE n < 300)
               SELECT t.product_id, t.session_id, t.agent_id, 1000 + n, 0, CONCAT('card:', 1000 + n),
                      1000 + n, t.rev, t.run_id, t.step, t.kind,
                      JSON_OBJECT('content', CONCAT('Fixture answer ', n))
               FROM cards CROSS JOIN view_timeline t
               WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ? AND t.rev = ?
                 AND t.kind = 'model.call.content'")
            .bind(PRODUCT.product_id).bind(&session).bind(AGENT).bind(to)
            .execute(&mut fixture.inspect).await.unwrap();
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let stale = ObserveAuthorization::Established(ObservationSource::from_authenticated(ProductSource {
            product_key_version: PRODUCT.product_key_version + 1, ..PRODUCT
        }));
        let first_floor = Some(RevisionFloor::ResumeAfter(from));
        let second_floor = Some(RevisionFloor::ResumeAfter(0));
        let subject = target(&session);
        let missing = ObserveTarget { agent_id: "unknown-agent", ..subject };
        let first = fixture.peer.timeline_changes(auth, subject, first_floor).await.unwrap();
        let second = fixture.peer.timeline_changes(auth, subject, second_floor).await.unwrap();
        assert!(first.entries.len() > 256 && second.entries.len() > 256);
        let before = fixture.statements().await;
        let (one, denied, two, absent) = tokio::join!(biased;
            fixture.worker.timeline_changes(auth, subject, first_floor),
            fixture.worker.timeline_changes(stale, subject, second_floor),
            fixture.worker.timeline_changes(auth, subject, second_floor),
            fixture.worker.timeline_changes(auth, missing, first_floor),
        );
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(one.unwrap().into_session_update(&session), first.into_session_update(&session));
        assert_eq!(two.unwrap().into_session_update(&session), second.into_session_update(&session));
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        assert!(matches!(absent, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert_eq!(cost["statement/sql/commit"], 1, "fallback finishes in the group snapshot: {cost:?}");
        assert_eq!(cost["statement/com/Execute"], 3, "one head and two card queries: {cost:?}");
    }).await;
}

// @proves SV-03
#[tokio::test]
async fn mysql_publication_rejects_row_and_byte_overflow_before_transferring_payloads() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("overflow")).await.unwrap());
        let from = revision(commit.previous);
        let to = revision(commit.version);
        // Two individually admissible payloads overflow the cumulative byte limit.
        query("UPDATE view_timeline SET payload = JSON_OBJECT('content', REPEAT('x', ?))
               WHERE product_id = ? AND session_id = ? AND agent_id = ? AND rev = ?")
            .bind(MAX_DOCS_BATCH_BYTES as i64 / 2)
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(to)
            .execute(&mut fixture.inspect).await.unwrap();
        let before = fixture.bytes_sent().await;
        assert!(before > 0, "the fixture collects per-connection byte counters");
        let result = fixture.worker.committed_docs(PRODUCT.product_id, target(&fixture.session), from, to).await;
        assert!(matches!(result, Err(ObserveError::FrameTooLarge)), "{result:?}");
        let sent = fixture.bytes_sent().await - before;
        assert!((1..64 * 1024).contains(&sent), "oversized publication sent {sent} bytes");

        // A missing scope and an oversized one share the head query. Neither
        // request is eligible for payload transfer.
        let before = fixture.bytes_sent().await;
        let (large, denied) = tokio::join!(biased;
            fixture.worker.committed_docs(PRODUCT.product_id, target(&fixture.session), from, to),
            fixture.worker.committed_docs("other-product", target(&fixture.session), from, to),
        );
        assert!(matches!(large, Err(ObserveError::FrameTooLarge)));
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        let sent = fixture.bytes_sent().await - before;
        assert!((1..64 * 1024).contains(&sent), "oversized batch sent {sent} bytes");

        // Losing the publish hint must not transfer the same oversized payload
        // on the subscriber's catch-up path. Exercise both revision predicates.
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        for floor in [RevisionFloor::ResumeAfter(from), RevisionFloor::AtLeast(to), RevisionFloor::AttachAfter(from)] {
            let before = fixture.bytes_sent().await;
            let result = fixture.worker.timeline_changes(auth, target(&fixture.session), Some(floor)).await;
            let sent = fixture.bytes_sent().await - before;
            assert!((1..64 * 1024).contains(&sent), "oversized catch-up sent {sent} bytes");
            assert!(matches!(result, Err(ObserveError::FrameTooLarge)));
        }
        let unchanged = fixture.worker.timeline_changes(auth, target(&fixture.session), Some(RevisionFloor::After(to)))
            .await.unwrap();
        assert!(unchanged.entries.is_empty());

        // A rejected target must not disclose which budget its cards exceed.
        let before = fixture.timeline_fetches().await;
        assert!(before.get("view_timeline_revision").is_some_and(|reads| *reads > 0));
        let result = fixture.worker.committed_docs("other-product", target(&fixture.session), from, to).await;
        assert!(matches!(result, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert_eq!(fixture.timeline_fetches().await, before, "an unauthorized publication reads no timeline rows");

        let other = ProductSource { product_id: "other-product", ..PRODUCT };
        let result = fixture.worker.timeline_changes(
            ObserveAuthorization::Request(other), target(&fixture.session), Some(RevisionFloor::After(from)),
        ).await;
        assert!(matches!(result, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        assert_eq!(fixture.timeline_fetches().await, before, "failed authorization must not scan the timeline");

        query("INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key,
                                         last_seq, rev, run_id, kind, payload)
               WITH RECURSIVE cards(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cards WHERE n < 900)
               SELECT ?, ?, ?, 1000 + n, 0, CONCAT('card:', 1000 + n),
                      1000 + n, ?, ?, 'model.call.content', '{}' FROM cards")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(to).bind(RUN)
            .execute(&mut fixture.inspect).await.unwrap();
        let before = fixture.timeline_fetches().await;
        let result = fixture.worker.committed_docs(PRODUCT.product_id, target(&fixture.session), from, to).await;
        assert!(matches!(result, Err(ObserveError::ChangeLimitExceeded)), "{result:?}");
        let after = fixture.timeline_fetches().await;
        let revision = "view_timeline_revision";
        let range_fetches = after[revision] - before[revision];
        assert_eq!(range_fetches, 513, "the indexed scan stops at the overflow sentinel");
        assert_eq!(after.get("PRIMARY"), before.get("PRIMARY"), "the rejected page never point-reads its cards");
        let result = fixture.worker.timeline_changes(auth, target(&fixture.session), Some(RevisionFloor::ResumeAfter(from))).await;
        assert!(matches!(result, Err(ObserveError::ChangeLimitExceeded)));
        let checked = fixture.timeline_fetches().await;
        assert_eq!(checked[revision] - after[revision], 513, "catch-up stops at the overflow sentinel");

        let stale = ObserveAuthorization::Established(ObservationSource::from_authenticated(ProductSource {
            product_key_version: PRODUCT.product_key_version + 1, ..PRODUCT
        }));
        let floor = Some(RevisionFloor::ResumeAfter(from));
        let session = fixture.session.clone();
        let subject = target(&session);
        let (denied_a, denied_b) = tokio::join!(biased;
            fixture.worker.timeline_changes(stale, subject, floor),
            fixture.worker.timeline_changes(stale, subject, floor),
        );
        assert!(matches!(denied_a, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        assert!(matches!(denied_b, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        let after_denied = fixture.timeline_fetches().await;
        assert_eq!(after_denied, checked, "the all-denied batch never scans the timeline");

        let (first, second) = tokio::join!(biased;
            fixture.worker.timeline_changes(auth, subject, floor),
            fixture.worker.timeline_changes(auth, subject, floor),
        );
        assert!(matches!(first, Err(ObserveError::ChangeLimitExceeded)));
        assert!(matches!(second, Err(ObserveError::ChangeLimitExceeded)));
        let after_authorized = fixture.timeline_fetches().await;
        let (one, denied, two) = tokio::join!(biased;
            fixture.worker.timeline_changes(auth, subject, floor),
            fixture.worker.timeline_changes(stale, subject, floor),
            fixture.worker.timeline_changes(auth, subject, floor),
        );
        assert!(matches!(one, Err(ObserveError::ChangeLimitExceeded)));
        assert!(matches!(two, Err(ObserveError::ChangeLimitExceeded)));
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        let grouped = fixture.timeline_fetches().await;
        let fetch_delta = |after: &BTreeMap<String, i64>, before: &BTreeMap<String, i64>| {
            after.iter().filter_map(|(index, count)| {
                let delta = count - before.get(index).copied().unwrap_or(0);
                (delta != 0).then(|| (index.clone(), delta))
            }).collect::<BTreeMap<_, _>>()
        };
        let authorized_fetches = fetch_delta(&after_authorized, &after_denied);
        let mixed_fetches = fetch_delta(&grouped, &after_authorized);
        println!("timeline table fetches, authorized: {authorized_fetches:?}, mixed: {mixed_fetches:?}");
        assert_eq!(authorized_fetches.get("(none)").copied().unwrap_or(0), 0,
            "authorized slots must not scan the timeline table");
        assert_eq!(authorized_fetches[revision], 2 * 513, "each authorized slot stops at its overflow sentinel");
        assert!(!authorized_fetches.contains_key("PRIMARY"), "overflow never fetches card payloads");
        assert_eq!(mixed_fetches, authorized_fetches, "the denied slot adds no timeline reads");
    }).await;
}

// @proves R-06 TS-03 V-19
#[tokio::test]
async fn mysql_checkpoint_uses_one_locked_configuration_for_tools_and_usage() {
    fn execution_delta(before: [i64; 2], after: [i64; 2]) -> i64 {
        assert!(after[0] >= before[0] && after[1] >= before[1]);
        (after[0] - before[0]) + (after[1] - before[1])
    }
    isolated(|mut fixture| async move {
        // The server installs its mask factory before creating sessions. This
        // path already reads the step configuration for the public timeline.
        fixture.worker = fixture.worker.with_output_mask_factory(
            anywhere_engine_store::store::OutputMaskFactory::new(|_| None),
        );
        let (lease, opened) = fixture.start(RUN, "open").await;
        let threads = fixture.provider_threads().await;
        let before = fixture.executions(threads).await;
        let fetches_before = fixture.agent_fetches().await;
        let sources = [row(RunRowKind::ToolsResolved, "tools", json!({"mode":"initial","sources":[]}))];
        let discovery = committed(fixture.commit(RUN, &lease, opened.version, &sources).await.unwrap());
        let fetches_after = fixture.agent_fetches().await;
        let catalogue_cost = execution_delta(before, fixture.executions(threads).await);
        let mut call = model_call("reply", "working", vec![json!({"id":"close-tool","name":"fixture","arguments":{}})]);
        call.content.insert("usage".into(), usage());
        let step = [row(RunRowKind::StepStarted, "started", json!({})), call];
        let opened = committed(fixture.commit(RUN, &lease, discovery.version, &step).await.unwrap());
        let before = fixture.executions(threads).await;
        let closed = committed(fixture.commit(RUN, &lease, opened.version, &tooled_close("close")).await.unwrap());
        let closing_cost = execution_delta(before, fixture.executions(threads).await);
        assert_eq!(fixture.provider_threads().await, threads);
        let docs = fixture.read_docs(revision(opened.version), revision(closed.version)).await;
        let agent = &frame(&docs, revision(opened.version))["agent"];
        assert!(agent["context_usage"]["used"].as_u64().is_some_and(|n| n > 1240));
        // The small open step is inline. Terminal close no longer deletes recovery rows.
        assert_eq!((catalogue_cost, closing_cost), (4, 8));
        assert_eq!(fetches_after.0 - fetches_before.0, 3, "the clock must reuse the agent locked by the guard");
        assert_eq!(fetches_after.1 - fetches_before.1, 2, "the session fence is still traversed once");
    }).await;
}

// The direct projection reads nothing of its own: the terminal commit sends the
// statements the transaction always sent, whether or not it also publishes.
// @proves R-06
#[tokio::test]
async fn mysql_text_close_sends_no_statement_for_the_projection() {
    isolated(|mut fixture| async move {
        // The same batch commits twice in the same session: once without a
        // complete usage (the documents are left to the read path) and once with
        // it (the documents travel with the commit). Both must cost the same.
        let (lease, opened) = fixture.start("plain-run", "open").await;
        settle(&fixture).await;
        let before = fixture.statements().await;
        let plain = committed(
            fixture.commit("plain-run", &lease, opened.version, &text_close_batch("plain", REPLY)).await.unwrap(),
        );
        settle(&fixture).await;
        let plain_cost = difference(fixture.statements().await, &before);
        println!("terminal commit statements: {plain_cost:?}");
        assert!(plain.observation.is_none(), "no usage baseline: the read path publishes");

        let (lease, opened) = fixture.start(RUN, "again").await;
        settle(&fixture).await;
        let before = fixture.statements().await;
        let direct = committed(fixture.commit(RUN, &lease, opened.version, &text_close("direct")).await.unwrap());
        settle(&fixture).await;
        let direct_cost = difference(fixture.statements().await, &before);
        println!("direct commit statements:   {direct_cost:?}");
        assert!(direct.observation.is_some(), "a complete usage: the documents travel with the commit");
        assert_eq!(plain_cost, direct_cost, "the projection adds no statement");
        assert_eq!(
            plain_cost,
            TERMINAL_COMMIT_STATEMENTS.iter().map(|(event, count)| (event.to_string(), *count)).collect(),
            "the terminal commit's statement count"
        );
    })
    .await;
}

/// What the provider sent between two readings, by the commit's statement events.
fn difference(after: BTreeMap<String, i64>, before: &BTreeMap<String, i64>) -> BTreeMap<String, i64> {
    COMMIT_EVENTS
        .iter()
        .filter_map(|event| {
            let sent = after.get(*event).copied().unwrap_or(0) - before.get(*event).copied().unwrap_or(0);
            (sent != 0).then_some((event.to_string(), sent))
        })
        .collect()
}

// A child's directory position can already be covered while its dispatch is
// still active. A parent-only close produces no child upsert for that interval.
// @proves R-06 SV-10
#[tokio::test]
async fn mysql_text_close_with_an_unchanged_active_child_publishes_directly() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let alone = committed(fixture.commit(RUN, &lease, opened.version, &text_close("alone")).await.unwrap());
        assert!(alone.observation.is_some(), "a main agent without children publishes directly");

        fixture.insert_dispatched_child(alone.version).await;

        let (lease, opened) = fixture.start("parent-run", "next").await;
        settle(&fixture).await;
        let before = fixture.statements().await;
        let parent = committed(fixture.commit("parent-run", &lease, opened.version, &text_close("parent")).await.unwrap());
        settle(&fixture).await;
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(cost, TERMINAL_COMMIT_STATEMENTS.iter().map(|(name, count)| (name.to_string(), *count)).collect());
        let from = revision(parent.previous);
        let read = fixture.read_docs(from, revision(parent.version)).await;
        let direct = parent.observation.as_deref().expect("a covered active child does not need another read");
        assert_eq!(direct.scope(), read.scope());
        assert_eq!(direct.coverage(), read.coverage());
        assert!(direct.ready_for_publication());
        let actual = frame(direct, from);
        assert_eq!(actual, frame(&read, from));
        assert!(actual.get("subagents").is_none());
        assert!(actual.get("external_waits").is_none());
    })
    .await;
}

// @proves R-06 SV-03 C-05
#[tokio::test]
async fn mysql_completed_model_and_synchronous_tool_reuse_the_committed_projection() {
    for finish in [false, true] {
        isolated(move |mut fixture| async move {
            let (lease, opened) = fixture.start(RUN, "open").await;
            fixture.insert_dispatched_child(opened.version).await;
            let mut reply = model_call("tool", "working", vec![json!({"id":"close-tool","name":"fixture","arguments":{}})]);
            reply.content.insert("usage".into(), usage());
            let mut closing = tooled_close("close");
            let dispatch = closing.remove(0);
            if !finish {
                assert_eq!(closing.pop().unwrap().kind, RunRowKind::RunEnded);
            }
            let start = [row(RunRowKind::StepStarted, "start", json!({})), reply, dispatch];
            let open = committed(fixture.commit(RUN, &lease, opened.version, &start).await.unwrap());
            let from = revision(open.previous);
            let read = fixture.read_docs(from, revision(open.version)).await;
            let direct = open.observation.as_ref().expect("metered tool dispatch publishes from the writer");
            assert!(direct.ready_for_publication());
            assert_eq!(frame(direct, from), frame(&read, from));
            let close = committed(fixture.commit(RUN, &lease, open.version, &closing).await.unwrap());
            let from = revision(close.previous);
            let read = fixture.read_docs(from, revision(close.version)).await;
            let direct = close.observation.as_ref().expect("metered tool completion publishes from the writer");
            assert!(direct.ready_for_publication());
            assert_eq!(frame(direct, from), frame(&read, from));
            assert!(matches!(fixture.commit(RUN, &lease, open.version, &closing).await.unwrap(),
                RunCommitOutcome::AlreadyCommitted { .. }));
        }).await;
    }
}

// @proves R-06 SV-03
#[tokio::test]
async fn mysql_metered_tool_resolution_and_environment_notice_publish_from_the_commit() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let initial = [row(RunRowKind::ToolsResolved, "initial-tools", json!({
            "mode": "initial", "sources": []
        }))];
        let initial = committed(fixture.commit(RUN, &lease, opened.version, &initial).await.unwrap());
        assert!(initial.observation.is_none(), "missing model usage requires the read path");

        let mut reply = model_call("model", "working", Vec::new());
        reply.content.insert("usage".into(), usage());
        let step = [
            row(RunRowKind::StepStarted, "start", json!({})),
            reply,
            row(RunRowKind::StepEnded, "end", json!({"outcome": "completed"})),
        ];
        let step = committed(fixture.commit(RUN, &lease, initial.version, &step).await.unwrap());
        fixture.insert_dispatched_child(step.version).await;
        let boundary = [
            row(RunRowKind::ToolsResolved, "changed-tools", json!({
                "mode": "delta",
                "sources": [{
                    "name": "fixture-mcp", "kind": "mcp", "status": "failed",
                    "reason": "mcp_timeout", "detail": {"private": "synthetic-private-source"}
                }],
            })),
            row(RunRowKind::BoundaryNotice, &environment_source_key(RUN, 1), json!({
                "kind": "system_notice", "source": "environment", "title": "Environment Notice",
                "messages": [{"role": "system-reminder", "kind": "workspace_init",
                    "title": "Current Workspace", "content": "Workspace refreshed"}],
                "tool_state_update": {"environment": {"version": 1, "workspaces": {}}},
            })),
        ];
        let before = fixture.statements().await;
        let changed = committed(fixture.commit(RUN, &lease, step.version, &boundary).await.unwrap());
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(cost, BTreeMap::from([
            ("statement/com/Execute".to_owned(), 7),
            ("statement/sql/begin".to_owned(), 1),
            ("statement/sql/commit".to_owned(), 1),
        ]), "the direct batch adds no SQL to the boundary commit");
        let from = revision(changed.previous);
        let read = fixture.read_docs(from, revision(changed.version)).await;
        let expected = frame(&read, from);
        assert_eq!(expected["agent"]["tool_sources"][0]["reason"], "mcp_timeout");
        assert_eq!(expected["timeline"][0]["kind"], "tools.resolved");
        assert!(expected["agent"]["context_usage"]["used"].as_u64().is_some_and(|used| used > 1240));
        let direct = changed.observation.as_deref().expect("the metered boundary carries its public documents");
        assert!(direct.ready_for_publication());
        assert_eq!(direct, &read, "the whole committed batch matches the read");
        assert!(!frame(direct, from).to_string().contains("synthetic-private-source"));
    }).await;
}

// A tool step without a confirmed usage baseline needs the read path.
// @proves R-06 C-05
#[tokio::test]
async fn mysql_other_batches_leave_the_documents_to_the_read_path() {
    isolated(|fixture| async move {
        let (lease, opened) = fixture.start_with(RUN, "open", &PLAIN_CONFIG).await;
        let open = committed(
            fixture
                .commit(
                    RUN,
                    &lease,
                    opened.version,
                    &[
                        row(RunRowKind::StepStarted, "started", json!({})),
                        // The call the shared `tooled_close("close")` goes on to
                        // dispatch and end.
                        model_call(
                            "reply",
                            "working",
                            vec![json!({"id": "close-tool", "name": "fixture", "arguments": {}})],
                        ),
                    ],
                )
                .await
                .unwrap(),
        );
        assert!(open.observation.is_none(), "an open step is not a final batch");
        // The ordinary close of a step that used one synchronous tool (C-05).
        let closed = committed(fixture.commit(RUN, &lease, open.version, &tooled_close("close")).await.unwrap());
        assert!(closed.observation.is_none(), "a close with a tool is not text-only");
    })
    .await;
}

// The Runtime's fallback after the compaction gate refused the combined batch
// (CP-13) persists the reply on its own and then closes the step and the Run
// in a second batch. That close is not the text-only final batch either: the
// reply's cards belong to an earlier interval.
// @proves R-06 CP-13
#[tokio::test]
async fn mysql_ordinary_close_leaves_the_documents_to_the_read_path() {
    isolated(|fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let mut reply = model_call("slow", REPLY, vec![]);
        reply.content.insert("usage".into(), usage());
        let settled = committed(
            fixture
                .commit(
                    RUN,
                    &lease,
                    opened.version,
                    &[row(RunRowKind::StepStarted, "slow-started", json!({})), reply],
                )
                .await
                .unwrap(),
        );
        assert!(settled.observation.is_none(), "a reply on its own is not a final batch");
        let closed = committed(fixture.commit(RUN, &lease, settled.version, &ordinary_close("slow")).await.unwrap());
        assert!(
            closed.observation.is_none(),
            "an ordinary close without the reply in the batch is not text-only"
        );
        // The read path still publishes it.
        let read = fixture.read_docs(revision(closed.previous), revision(closed.version)).await;
        assert_eq!(read.coverage().to_rev, revision(closed.version));
    })
    .await;
}

// An exact replay confirms the original batch and carries no documents of its
// own: there is no delta to publish (C-02).
// @proves R-06 C-02
#[tokio::test]
async fn mysql_replayed_text_close_carries_no_documents() {
    isolated(|fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let first = committed(fixture.commit(RUN, &lease, opened.version, &text_close("fast")).await.unwrap());
        assert!(first.observation.is_some());
        let again = fixture.commit(RUN, &lease, opened.version, &text_close("fast")).await.unwrap();
        let RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt { version, .. },
        } = again
        else {
            panic!("the same batch replays exactly")
        };
        assert_eq!(version, first.version);
    })
    .await;
}

// @proves SV-03 SV-12 R-06
#[tokio::test]
async fn mailbox_publications_share_the_authorized_snapshot_without_reopening_waits() {
    use anywhere_engine_store::store::{BlockStart, BlockingStore, WaitStart};
    isolated(|mut fixture| async move {
        let mut sessions = Vec::new();
        let deadline = fixture.worker.block_clock().await.unwrap() + 600.0;
        for index in 0..2 {
            let (lease, opened) = start_independent_tool_session(&mut fixture, index).await;
            let mut model = model_call("mail", "", vec![json!({
                "id":"mail", "name":"WaitMailbox", "arguments":{},
            })]);
            model.content.insert("usage".into(), usage());
            let parked = committed(fixture.commit(RUN, &lease, opened.version, &[
                row(RunRowKind::StepStarted, "start", json!({})), model,
                row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":"mail","arguments":{},"allow_basis":{}})),
                BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap(),
            ]).await.unwrap());
            sessions.push((fixture.session.clone(), revision(opened.version), revision(parked.version)));
        }
        let threads = fixture.provider_threads().await;
        let before = fixture.pinned_statements(threads).await;
        let read = |i: usize| {
            let (session, from, to) = &sessions[i];
            fixture.worker.committed_docs(PRODUCT.product_id, target(session), *from, *to)
        };
        let (one, two) = tokio::join!(biased; read(0), read(1));
        let cost = difference(fixture.pinned_statements(threads).await, &before);
        for ((session, from, to), result) in sessions.iter().zip([one, two]) {
            let published = frame(&result.unwrap(), *from);
            assert_eq!(published["pending"], json!({"rev": to, "items": []}));
            let full = fixture.peer.committed_docs(PRODUCT.product_id, target(session), *from, *to).await.unwrap();
            assert_eq!(published, frame(&full, *from));
        }
        assert_eq!(cost.get("statement/sql/commit"), None);
        assert_eq!(cost["statement/com/Execute"], 1, "both publications share one statement");
    }).await;
}

// @proves SV-03 V-19 MB-01
#[tokio::test]
async fn initial_publications_share_bounded_context_without_mixing_sessions() {
    isolated(|mut fixture| async move {
        let (_, first) = start_independent_tool_session(&mut fixture, 0).await;
        let a = fixture.session.clone();
        let (_, second) = start_independent_tool_session(&mut fixture, 1).await;
        let b = fixture.session.clone();
        let to = revision(first.version);
        let from = to - 1;
        assert_eq!(revision(second.version), to);
        let before = fixture.statements().await;
        let worker = &fixture.worker;
        let (one, denied, two) = tokio::join!(biased;
            worker.committed_docs(PRODUCT.product_id, target(&a), from, to),
            worker.committed_docs("wrong-product", target(&b), from, to),
            worker.committed_docs(PRODUCT.product_id, target(&b), from, to),
        );
        let cost = difference(fixture.statements().await, &before);
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        for (session, batch) in [(&a, one), (&b, two)] {
            let mut batch = batch.unwrap();
            let mut reference = fixture.peer.committed_docs(PRODUCT.product_id, target(session), from, to).await.unwrap();
            assert_eq!(frame(&batch, from), frame(&reference, from));
            let context = batch.take_context_projection().expect("initial estimate requires context");
            let expected = reference.take_context_projection().unwrap();
            assert_eq!(context.wire_source().unwrap().identity(), (session.as_str(), AGENT));
            assert_eq!(context.rev, to);
            assert!(context.wire_entries().len() > 0);
            assert!(context.wire_entries().eq(expected.wire_entries()));
        }
        eprintln!("initial publications: {cost:?}");
        assert_eq!(cost.get("statement/sql/commit"), None);
        assert_eq!(cost["statement/com/Execute"], 1);
    }).await;
}

// @proves SV-03 V-19 MB-01
#[tokio::test]
async fn initial_publications_retry_only_the_large_context_with_a_fresh_snapshot() {
    isolated(|mut fixture| async move {
        let (_, first) = start_independent_tool_session(&mut fixture, 0).await;
        let a = fixture.session.clone();
        let (_, second) = start_independent_tool_session(&mut fixture, 1).await;
        let b = fixture.session.clone();
        let to = revision(first.version);
        let from = to - 1;
        assert_eq!(revision(second.version), to);
        let changed = query("UPDATE view_context SET message = JSON_SET(message, '$.content', REPEAT('b', 9000))
                             WHERE session_id = ? AND agent_id = ? AND state = 'active'")
            .bind(&b).bind(AGENT).execute(&mut fixture.inspect).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        let before = fixture.statements().await;
        let worker = &fixture.worker;
        let (small, large) = tokio::join!(biased;
            worker.committed_docs(PRODUCT.product_id, target(&a), from, to),
            worker.committed_docs(PRODUCT.product_id, target(&b), from, to),
        );
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(cost["statement/sql/commit"], 1, "only the large context retries");
        for (session, batch) in [(&a, small), (&b, large)] {
            let context = batch.unwrap().take_context_projection().unwrap();
            let reference = fixture.peer.committed_docs(PRODUCT.product_id, target(session), from, to)
                .await.unwrap().take_context_projection().unwrap();
            assert_eq!(context.wire_source().unwrap().identity(), (session.as_str(), AGENT));
            assert!(context.wire_entries().eq(reference.wire_entries()));
            let (_, entry) = context.wire_entries().next().unwrap();
            assert_eq!(entry["content"], if session == &b { "b".repeat(9000) } else { "question".into() });
        }
    }).await;
}

// @proves SV-03 V-19 MB-01
#[tokio::test]
async fn initial_publications_isolate_unavailable_context_from_metered_and_denied_reads() {
    isolated(|mut fixture| async move {
        let (lease, opened) = start_independent_tool_session(&mut fixture, 0).await;
        let a = fixture.session.clone();
        let close = committed(fixture.commit(RUN, &lease, opened.version, &text_close("first")).await.unwrap());
        let from = revision(close.previous);
        let to = revision(close.version);
        let (_, second) = start_independent_tool_session(&mut fixture, 1).await;
        let b = fixture.session.clone();
        let floor = revision(second.version) - 1;
        // This test owns an isolated database. Only the optional estimate
        // fails. The ordinary publication read can still return its cards.
        query("RENAME TABLE view_context TO unavailable_context").execute(&mut fixture.inspect).await.unwrap();
        let worker = &fixture.worker;
        let (metered, denied, initial) = tokio::join!(biased;
            worker.committed_docs(PRODUCT.product_id, target(&a), from, to),
            worker.committed_docs("wrong-product", target(&b), floor, floor + 1),
            worker.committed_docs(PRODUCT.product_id, target(&b), floor, floor + 1),
        );
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert_eq!(frame(&metered.unwrap(), from), frame(close.observation.as_ref().unwrap(), from));
        let reference = fixture.peer.committed_docs(PRODUCT.product_id, target(&b), floor, floor + 1).await.unwrap();
        assert_eq!(frame(&initial.unwrap(), floor), frame(&reference, floor));
    }).await;
}

// @proves SV-03 SV-10 MB-01
#[tokio::test]
async fn concurrent_publications_share_one_bounded_read_without_crossing_scopes() {
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let first = committed(fixture.commit(RUN, &lease, opened.version, &text_close("first")).await.unwrap());
        let a = fixture.session.clone();
        let SessionAdmission::Created(b) = fixture.worker.create_session_current(
            NewSession { product: PRODUCT, request_id: "second", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("create second session") };
        fixture.session = b.clone();
        let (lease, opened) = fixture.start("second-run", "second-open").await;
        let second = committed(fixture.commit("second-run", &lease, opened.version, &text_close("second")).await.unwrap());
        let from = revision(first.previous);
        let to = revision(first.version);
        let second_from = revision(second.previous);
        let second_to = revision(second.version);
        let before = fixture.statements().await;
        let worker = &fixture.worker;
        let (one, denied, two, stale) = tokio::join!(biased;
            worker.committed_docs(PRODUCT.product_id, target(&a), from, to),
            worker.committed_docs("wrong-product", target(&b), second_from, second_to),
            worker.committed_docs(PRODUCT.product_id, target(&b), second_from, second_to),
            worker.committed_docs(PRODUCT.product_id, target(&a), from, to + 1),
        );
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(frame(&one.unwrap(), from), frame(first.observation.as_ref().unwrap(), from));
        assert_eq!(frame(&two.unwrap(), second_from), frame(second.observation.as_ref().unwrap(), second_from));
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(matches!(stale, Err(ObserveError::Store(StoreError::InconsistentState))));
        assert_eq!(cost["statement/com/Execute"], 1, "bounded heads and cards: {cost:?}");
        assert_eq!(cost.get("statement/sql/commit"), None);
    }).await;
}

// @proves MB-01 SV-03 SV-10
#[tokio::test]
async fn overlapping_publications_preserve_each_cursor_and_fallback_independently() {
    isolated(|fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("windows")).await.unwrap());
        let from = revision(commit.previous);
        let to = revision(commit.version);
        let full = fixture.read_docs(0, to).await;
        let delta = fixture.read_docs(from, to).await;
        let (first, recent, duplicate) = tokio::join!(biased;
            fixture.read_docs(0, to), fixture.read_docs(from, to), fixture.read_docs(0, to),
        );
        assert_eq!(frame(&first, 0), frame(&full, 0));
        assert_eq!(frame(&duplicate, 0), frame(&full, 0));
        assert_eq!(frame(&recent, from), frame(&delta, from));
        fixture.peer.submit_pending_message(PreparedUserMessage {
            agent_id: "", ..message(&fixture.session, "later", &CONFIG)
        }).await.unwrap();
        let pending = fixture.read_docs(0, to).await;
        assert!(!frame(&pending, 0)["inbox"]["items"].as_array().unwrap().is_empty());
        let (retried, denied) = tokio::join!(biased;
            fixture.read_docs(0, to),
            fixture.worker.committed_docs("other-product", target(&fixture.session), 0, to),
        );
        assert_eq!(frame(&retried, 0), frame(&pending, 0));
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
    }).await;
}

// @proves SV-03 MB-01
#[tokio::test]
async fn losing_the_card_read_does_not_replace_a_denied_publication() {
    use std::net::{Ipv4Addr, SocketAddr};
    use tokio::net::TcpListener;
    isolated(|mut fixture| async move {
        let (lease, opened) = fixture.start(RUN, "open").await;
        let commit = committed(fixture.commit(RUN, &lease, opened.version, &text_close("lost")).await.unwrap());
        let from = revision(commit.previous);
        let to = revision(commit.version);
        // Keep this a fault in the second statement of a snapshot. A small
        // complete interval now needs only one autocommit statement.
        let padded = query("UPDATE view_timeline SET payload=CONCAT(payload,REPEAT(' ',524288))
            WHERE product_id=? AND session_id=? AND agent_id=? AND rev>?")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(from)
            .execute(&mut fixture.inspect).await.unwrap();
        assert!(padded.rows_affected() > 0);
        let options = env::var("ANYWHERE_TEST_MYSQL_URL").unwrap()
            .parse::<MySqlConnectOptions>().unwrap().database(&fixture.database).disable_statement_logging();
        let upstream = SocketAddr::new(options.get_host().parse().unwrap(), options.get_port());
        assert!(upstream.ip().is_loopback() && options.get_socket().is_none());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let options = options.host("127.0.0.1").port(listener.local_addr().unwrap().port())
            .ssl_mode(sqlx_mysql::MySqlSslMode::Disabled);
        let relay = tokio::spawn(timeout(BUDGET, async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (client, _) = listener.accept().await.unwrap();
            let (mut incoming, mut outgoing) = client.into_split();
            let (mut replies, mut server) = tokio::net::TcpStream::connect(upstream).await.unwrap().into_split();
            tokio::select! {
                _ = tokio::io::copy(&mut replies, &mut outgoing) => panic!("unexpected end of server replies"),
                () = async {
                    // The fixture uses plain MySQL on loopback. After START, let
                    // the first prepared execution finish and drop the second.
                    let mut executions = None;
                    loop {
                        let mut header = [0; 4];
                        incoming.read_exact(&mut header).await.unwrap();
                        let mut packet = vec![0; u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize];
                        incoming.read_exact(&mut packet).await.unwrap();
                        if header[3] == 0 && packet.starts_with(b"\x03SET TRANSACTION") {
                            executions = Some(0);
                        }
                        if header[3] == 0 && packet.first() == Some(&0x17) && let Some(n) = &mut executions {
                            *n += 1;
                            if *n == 2 { break; }
                        }
                        server.write_all(&header).await.unwrap();
                        server.write_all(&packet).await.unwrap();
                    }
                } => (),
            }
        }));
        let reader = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET).await.unwrap();
        let (lost, denied) = tokio::join!(biased;
            reader.committed_docs(PRODUCT.product_id, target(&fixture.session), from, to),
            reader.committed_docs("other-product", target(&fixture.session), from, to),
        );
        relay.await.unwrap().unwrap();
        assert!(matches!(lost, Err(ObserveError::Store(StoreError::Backend(_)))));
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
    }).await;
}

type OpenTool = (String, LeaseToken, RunVersion, Vec<RunCommitRow>);

async fn open_tools(fixture: &mut Fixture) -> Vec<OpenTool> {
    open_with_first_reply(fixture, "working").await
}

async fn start_independent_tool_session(fixture: &mut Fixture, index: usize) -> (LeaseToken, RunSnapshot) {
    if index > 0 {
        let SessionAdmission::Created(session) = fixture.worker.create_session_current(NewSession {
            product: PRODUCT,
            request_id: &format!("create-{index}"),
            main_agent_id: AGENT,
            metadata: None,
        }, CreationBackground::default()).await.unwrap() else {
            panic!("new session")
        };
        fixture.session = session;
    }
    fixture.start(RUN, "open").await
}

async fn open_with_first_reply(fixture: &mut Fixture, first: &str) -> Vec<OpenTool> {
    let mut sessions = Vec::new();
    for index in 0..4 {
        let (lease, opened) = start_independent_tool_session(fixture, index).await;
        let mut reply = model_call("tool", if index == 0 { first } else { "working" }, vec![json!({"id":"close-tool","name":"fixture","arguments":{}})]);
        reply.content.insert("usage".into(), usage());
        let mut closing = tooled_close("close");
        let dispatch = closing.remove(0);
        assert_eq!(closing.pop().unwrap().kind, RunRowKind::RunEnded);
        let start = [row(RunRowKind::StepStarted, "start", json!({})), reply, dispatch];
        let open = committed(fixture.commit(RUN, &lease, opened.version, &start).await.unwrap());
        sessions.push((fixture.session.clone(), lease, open.version, closing));
    }
    sessions
}

fn close_request(tool: &OpenTool) -> RunCommit<'_> {
    let (session, lease, expected, rows) = tool;
    RunCommit { product_id: PRODUCT.product_id, session_id: session, agent_id: AGENT,
        run_id: RUN, lease, expected: *expected, rows }
}

// @proves C-02 C-03 R-06 L-04
#[tokio::test]
async fn independent_tool_closures_share_writes_and_keep_distinct_receipts() {
    isolated(|mut fixture| async move {
        let sessions = open_tools(&mut fixture).await;
        let request = |i: usize| close_request(&sessions[i]);
        let before = fixture.statements().await;
        // Held open for the four closures: the shared commit is what this test
        // measures, and without the hold it depends on each later request
        // reaching the queue before the leader's checkout ends.
        fixture.worker.hold_next_commit_group(4);
        let worker = fixture.worker.clone();
        let (a,b,c,d) = tokio::join!(worker.commit_run(request(0)), worker.commit_run(request(1)),
            worker.commit_run(request(2)), worker.commit_run(request(3)));
        let writes = difference(fixture.statements().await, &before);
        for (index, result) in [a,b,c,d].into_iter().enumerate() {
            let close = committed(result.unwrap());
            let (session, lease, expected, _) = &sessions[index];
            assert_eq!(close.previous, *expected);
            let snapshot = fixture.peer.read_run_snapshot(session, AGENT, RUN, lease).await.unwrap();
            assert_eq!(snapshot.version, close.version);
            assert!(snapshot.open_step.is_none());
            let from = revision(close.previous);
            let reference = worker.committed_docs(PRODUCT.product_id, target(session), from, revision(close.version)).await.unwrap();
            assert_eq!(frame(close.observation.as_ref().unwrap(), from), frame(&reference, from));
            assert!(matches!(worker.commit_run(request(index)).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
        }
        assert_eq!(writes["statement/sql/commit"], 1, "{writes:?}");
        assert_eq!(writes["statement/com/Execute"], 7, "{writes:?}");
    }).await;
}

async fn prepare_independent_text_terminals(fixture: &mut Fixture) -> Vec<OpenTool> {
    let mut sessions = Vec::new();
    for index in 0..2 {
        let (lease, opened) = start_independent_tool_session(fixture, index).await;
        // Reuse the source keys and Run ID across sessions, with distinct replies.
        let mut rows = text_close("terminal");
        rows[1].content.get_mut("message").unwrap()["content"] =
            json!(format!("Session {index} finished."));
        sessions.push((fixture.session.clone(), lease, opened.version, rows));
    }
    sessions
}

async fn assert_text_terminal(
    fixture: &mut Fixture,
    request: RunCommit<'_>,
    outcome: RunCommitOutcome,
) {
    let RunCommitOutcome::Committed {
        previous, version, delta, lease_remaining_seconds, parent_revision, ..
    } = outcome else {
        panic!("expected a fresh text terminal commit");
    };
    assert_eq!(previous, request.expected);
    assert_eq!(version.journal_seq, previous.journal_seq + 4);
    assert_eq!(delta.first_seq.get(), previous.journal_seq + 1);
    assert!(delta.session_became_idle);
    assert_eq!(lease_remaining_seconds, None);
    assert_eq!(parent_revision, None);

    let lease_exists: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE product_id = ? AND session_id = ? AND agent_id = ?)",
    )
    .bind(request.product_id)
    .bind(request.session_id)
    .bind(request.agent_id)
    .fetch_one(&mut fixture.inspect)
    .await
    .unwrap();
    assert!(!lease_exists, "the terminal transaction removed the lease");

    let from = revision(previous);
    let to = revision(version);
    let subject = target(request.session_id);
    let observation = delta.observation.expect("text terminal carries committed documents");
    assert_eq!(observation.scope(), &DocsScope::new(subject, request.product_id));
    assert_eq!(observation.coverage(), DocsCoverage { from_rev: from, to_rev: to });
    let authorized = fixture.peer.committed_docs(request.product_id, subject, from, to).await.unwrap();
    let published = frame(&observation, from);
    assert_eq!(published, frame(&authorized, from));
    assert_eq!(published["agent"]["status"], "idle");
    assert_eq!(published["agent"]["last_completed"]["run_id"], request.run_id);
    let timeline = published["timeline"].as_array().unwrap();
    let [run, reply] = timeline.as_slice() else { panic!("expected the Run card and reply") };
    assert_eq!(run["payload"]["outcome"], "completed");
    assert_eq!(reply["payload"]["content"], request.rows[1].content["message"]["content"]);

    let RunCommitOutcome::AlreadyCommitted { receipt } =
        fixture.worker.commit_run(request).await.unwrap()
    else {
        panic!("exact retry must return the original receipt after lease release");
    };
    assert_eq!(receipt.version, version);
    assert_eq!(receipt.first_seq, delta.first_seq);
    assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
    assert_eq!(fixture.peer.confirm_run_commit(request).await.unwrap(), Some(receipt));
}

// @proves C-02 C-03 L-04 R-06 SV-03
#[tokio::test]
async fn independent_text_terminals_share_one_transaction() {
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_text_terminals(&mut fixture).await;
        let first = close_request(&sessions[0]);
        let second = close_request(&sessions[1]);
        assert_ne!(first.session_id, second.session_id);
        let before = fixture.statements().await;
        // Held open for both terminals: the shared transaction is what this test
        // measures, and without the hold it depends on the second request
        // reaching the queue before the leader's checkout ends.
        fixture.worker.hold_next_commit_group(2);
        let worker = &fixture.worker;
        let (a, b) = tokio::join!(worker.commit_run(first), worker.commit_run(second));
        let writes = difference(fixture.statements().await, &before);

        assert_text_terminal(&mut fixture, first, a.unwrap()).await;
        assert_text_terminal(&mut fixture, second, b.unwrap()).await;
        let transactions = (writes.get("statement/sql/begin"), writes.get("statement/sql/commit"));
        assert_eq!(transactions, (Some(&1), Some(&1)), "two text terminals must share one transaction: {writes:?}");
        eprintln!("two main terminals: {writes:?}");
        // Ten Execute calls: each statement of the batch is issued once for both members. The
        // guard's heads and clocks (2), one journal insert for all eight rows (1), the terminal
        // projection's prior Run cards, reply cards and Run card updates (3), the two context rows
        // (1), and the seal's agent update, receipt seal and lease release (3). A freshly opened
        // Run has no step end to retire, so no member deletes recovery rows, and a text batch
        // carries no tool state to put.
        assert_eq!(writes["statement/com/Execute"], 10, "{writes:?}");
    }).await;
}

// @proves CP-13 C-02 C-03
#[tokio::test]
async fn independent_text_terminals_keep_a_pending_manual_compaction_open() {
    use anywhere_engine_store::store::PendingCompactionConfig;
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_text_terminals(&mut fixture).await;
        let pending = close_request(&sessions[0]);
        let valid = close_request(&sessions[1]);
        let (_, admitted) = fixture.peer.submit_pending_compaction(
            message(pending.session_id, "manual", &CONFIG), PendingCompactionConfig::Config, None,
        ).await.unwrap();
        assert!(matches!(admitted.admission, MessageAdmission::Delivered(_)));
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (rejected, healthy) = tokio::join!(worker.commit_run(pending), worker.commit_run(valid));
        assert!(matches!(rejected, Err(StoreError::PendingManualCompaction)), "{rejected:?}");
        assert_text_terminal(&mut fixture, valid, healthy.unwrap()).await;
        assert!(fixture.peer.confirm_run_commit(pending).await.unwrap().is_none());
        let intake = fixture.worker.intake_step(pending.session_id, AGENT, RUN, pending.lease).await.unwrap();
        assert!(intake.intent_through.is_some());
        let request = RunCommit { expected: intake.version, ..pending };
        assert!(matches!(fixture.worker.commit_run(request).await, Err(StoreError::PendingManualCompaction)));
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn independent_text_terminals_reject_only_the_member_that_lost_its_lease() {
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_text_terminals(&mut fixture).await;
        let lost = close_request(&sessions[0]);
        let valid = close_request(&sessions[1]);
        expire_dispatch_lease(&mut fixture.inspect, lost.session_id).await;
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (rejected, healthy) = tokio::join!(biased; worker.commit_run(lost), worker.commit_run(valid));
        assert!(matches!(rejected, Err(StoreError::LeaseDenied)), "{rejected:?}");
        assert_text_terminal(&mut fixture, valid, healthy.unwrap()).await;
        assert!(fixture.peer.confirm_run_commit(lost).await.unwrap().is_none());

        let next = fixture.peer.acquire_lease(lost.session_id, AGENT, "takeover")
            .await.unwrap().unwrap().token;
        let resumed = fixture.peer.open_run(lost.session_id, AGENT, "replacement", &next)
            .await.unwrap().unwrap();
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.run_id, lost.run_id);
        assert_eq!(resumed.snapshot.version, lost.expected);
        assert!(resumed.snapshot.open_step.is_none());
    }).await;
}

const DISPATCH_CALL: &str = "read-file";

async fn prepare_independent_dispatches(fixture: &mut Fixture) -> Vec<OpenTool> {
    prepare_dispatch_group(fixture, 2).await
}

async fn prepare_dispatch_group(fixture: &mut Fixture, members: usize) -> Vec<OpenTool> {
    let mut sessions = Vec::new();
    for index in 0..members {
        let (lease, opened) = start_independent_tool_session(fixture, index).await;
        let path = format!("session-{index}.txt");
        let mut reply = model_call("read", &format!("Reading {path}."), vec![json!({
            "id": DISPATCH_CALL, "name": "Read", "arguments": {"path": path},
        })]);
        reply.content.insert("usage".into(), usage());
        let rows = vec![
            row(RunRowKind::StepStarted, "read-start", json!({})),
            reply,
            row(RunRowKind::ToolDispatched, "read-dispatch", json!({
                "call_id": DISPATCH_CALL,
                "name": "Read",
                "arguments_source": "model_call",
                "allow_basis": {"kind": "fixture"},
                "resolved_file": {
                    "producer": "file_tool", "mode": "read", "parameter": "path",
                    "device_id": "local", "resolved_path": format!("/workspace/{path}"),
                    "workspace_path": "/workspace",
                },
            })),
        ];
        sessions.push((fixture.session.clone(), lease, opened.version, rows));
    }
    sessions
}

async fn expire_dispatch_lease(inspect: &mut MySqlConnection, session: &str) {
    let expired = query("UPDATE lease SET expires_at = 0 WHERE product_id = ? AND session_id = ? AND agent_id = ?")
        .bind(PRODUCT.product_id)
        .bind(session)
        .bind(AGENT)
        .execute(inspect)
        .await
        .unwrap();
    assert_eq!(expired.rows_affected(), 1);
}

async fn prepare_result_and_dispatch(fixture: &mut Fixture) -> Vec<OpenTool> {
    let mut sessions = prepare_independent_dispatches(fixture).await;
    let worker = fixture.worker.clone();
    let opened = committed(worker.commit_run(close_request(&sessions[0])).await.unwrap());
    sessions[0].2 = opened.version;
    sessions[0].3 = vec![
        row(RunRowKind::ToolEnded, "read-end", json!({
            "call_id": DISPATCH_CALL, "outcome": "completed",
            "message": {"role":"tool", "tool_call_id":DISPATCH_CALL, "content":"result"},
        })),
        row(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
    ];
    sessions
}

async fn expire_during_projection(inspect: &mut MySqlConnection, session: &str) {
    use sqlx_core::{executor::Executor, raw_sql::raw_sql};
    assert!(session.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
    // The first guard sees both leases. Expire one member while
    // writing the tool context, including on its individual retry.
    inspect.execute(raw_sql(&format!(
        "CREATE TRIGGER expire_member BEFORE INSERT ON view_context FOR EACH ROW
         BEGIN IF NEW.session_id = '{}' THEN
            UPDATE lease SET expires_at = 0 WHERE product_id = NEW.product_id
              AND session_id = NEW.session_id AND agent_id = NEW.agent_id;
         END IF; END", session,
    ))).await.unwrap();
}

// @proves C-02 C-03 R-06 L-04 T-23
#[tokio::test]
async fn mixed_batch_rolls_back_the_patched_card_on_late_lease_loss() {
    isolated(|mut fixture| async move {
        let sessions = prepare_result_and_dispatch(&mut fixture).await;
        let lost = close_request(&sessions[0]);
        let healthy = close_request(&sessions[1]);
        // Context is inserted after both the dispatch insert and the result patch.
        let cards = "SELECT entry_key, last_seq, rev, payload FROM view_timeline
            WHERE product_id = ? AND session_id = ? AND agent_id = ? ORDER BY seq, idx";
        let read_cards = || query_as::<_, (Vec<u8>, i64, i64, Vec<u8>)>(cards)
            .bind(PRODUCT.product_id).bind(lost.session_id).bind(AGENT);
        let original = read_cards().fetch_all(&mut fixture.inspect).await.unwrap();
        assert!(!original.is_empty());
        expire_during_projection(&mut fixture.inspect, lost.session_id).await;
        let threads = fixture.provider_threads().await;
        let before = fixture.pinned_statements(threads).await;
        // One worker connection: the two commits share a transaction only when
        // the second reaches the queue before the leader's checkout ends, which
        // is the host's to decide. Hold that group open for both, so the counts
        // below measure the mixed batch and not two single writes.
        fixture.worker.hold_next_commit_group(2);
        let worker = fixture.worker.clone();
        let (denied, saved) = tokio::join!(biased; worker.commit_run(lost), worker.commit_run(healthy));
        assert!(matches!(denied, Err(StoreError::LeaseDenied)));
        let saved = committed(saved.unwrap());
        let after = fixture.pinned_statements(threads).await;
        let count = |name: &str| after.get(name).copied().unwrap_or(0) - before.get(name).copied().unwrap_or(0);
        // Three begins: the batch, then one transaction per member. The batch's
        // first guard sees both leases; the trigger expires the lost one under
        // its own context write, the batch's final lease check rejects the whole
        // batch and the rollback undoes the trigger's update with it. The lost
        // member's retry therefore passes its own first guard and is denied only
        // after its context write; the healthy member commits on its retry.
        assert_eq!(count("statement/sql/begin"), 3, "the batch and two individual retries");
        assert!(count("statement/sql/rollback") >= 1);
        assert_eq!(count("statement/sql/commit"), 1);
        assert_eq!(read_cards().fetch_all(&mut fixture.inspect).await.unwrap(), original);
        assert!(fixture.peer.confirm_run_commit(lost).await.unwrap().is_none());
        let RunCommitOutcome::AlreadyCommitted { receipt } = worker.commit_run(healthy).await.unwrap() else {
            panic!("healthy dispatch must replay its only receipt");
        };
        assert_eq!(receipt.version, saved.version);
    }).await;
}

// @proves C-02 C-03 R-06 L-04 T-23
#[tokio::test]
async fn mixed_batch_preserves_a_valid_result_when_the_dispatch_lease_expires() {
    isolated(|mut fixture| async move {
        let sessions = prepare_result_and_dispatch(&mut fixture).await;
        let result = close_request(&sessions[0]);
        let dispatch = close_request(&sessions[1]);
        expire_dispatch_lease(&mut fixture.inspect, dispatch.session_id).await;
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (denied, saved) = tokio::join!(biased; worker.commit_run(dispatch), worker.commit_run(result));
        assert!(matches!(denied, Err(StoreError::LeaseDenied)));
        assert!(fixture.peer.confirm_run_commit(dispatch).await.unwrap().is_none());
        let saved = committed(saved.unwrap());
        assert_eq!(fixture.peer.confirm_run_commit(result).await.unwrap().unwrap().version, saved.version);
        assert!(matches!(worker.commit_run(result).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
        let snapshot = fixture.peer.read_run_snapshot(result.session_id, AGENT, RUN, result.lease).await.unwrap();
        assert_eq!(snapshot.version, saved.version);
        assert!(snapshot.open_step.is_none());
    }).await;
}

// @proves C-02 C-03 R-06 L-04 T-23
#[tokio::test]
async fn independent_dispatch_and_result_share_one_commit_and_keep_their_own_cards() {
    isolated(|mut fixture| async move {
        let sessions = prepare_result_and_dispatch(&mut fixture).await;
        let worker = fixture.worker.clone();
        let before = fixture.statements().await;
        // Held open for both commits: the shared commit is what this test
        // measures, and without the hold it depends on the second request
        // reaching the queue before the leader's checkout ends.
        fixture.worker.hold_next_commit_group(2);
        let (result, dispatch) = tokio::join!(
            worker.commit_run(close_request(&sessions[0])),
            worker.commit_run(close_request(&sessions[1])),
        );
        let writes = difference(fixture.statements().await, &before);
        for (index, outcome) in [result, dispatch].into_iter().enumerate() {
            let request = close_request(&sessions[index]);
            let saved = committed(outcome.unwrap());
            let snapshot = fixture.peer.read_run_snapshot(request.session_id, AGENT, RUN, request.lease).await.unwrap();
            assert_eq!(snapshot.version, saved.version);
            assert_eq!(snapshot.open_step.is_some(), index == 1);
            let from = revision(saved.previous);
            let reference = worker.committed_docs(PRODUCT.product_id, target(request.session_id), from, revision(saved.version))
                .await.unwrap();
            assert_eq!(frame(saved.observation.as_ref().unwrap(), from), frame(&reference, from));
            let receipt = fixture.peer.confirm_run_commit(request).await.unwrap().unwrap();
            assert_eq!(receipt.version, saved.version);
            assert_eq!(receipt.first_seq.get(), request.expected.journal_seq + 1);
        }
        assert_eq!(writes["statement/sql/begin"], 1, "{writes:?}");
        assert_eq!(writes["statement/sql/commit"], 1, "{writes:?}");
        assert_eq!(writes["statement/com/Execute"], 8, "{writes:?}");
    }).await;
}

// @proves C-02 C-03 R-06 CF-13
#[tokio::test]
async fn dispatch_groups_reuse_one_journal_statement_across_batch_sizes() {
    isolated(|mut fixture| async move {
        // All calls below share one worker connection. Count live server-side
        // statements and their executions, not the number of Rust query objects.
        async fn journal_meter(conn: &mut MySqlConnection) -> (i64, i64) {
            query_as(
                "SELECT CAST(COUNT(*) AS SIGNED), CAST(COALESCE(SUM(s.COUNT_EXECUTE),0) AS SIGNED)
                 FROM performance_schema.prepared_statements_instances s
                 JOIN performance_schema.threads t ON t.THREAD_ID = s.OWNER_THREAD_ID
                 WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
                   AND s.SQL_TEXT LIKE 'INSERT INTO journal %'",
            ).fetch_one(conn).await.unwrap()
        }
        let mut sessions = prepare_dispatch_group(&mut fixture, 9).await;
        for (i, (_, _, _, rows)) in sessions.iter_mut().enumerate() {
            rows[1].content.get_mut("message").unwrap()["content"] = json!(format!("read {i}: 字\n\0\"\\"));
        }
        // The allocation head can be ahead of the agent's own last row. Do
        // not let JSON numbers round the next sequence through a DOUBLE.
        const HIGH_HEAD: i64 = 1 << 53;
        query("UPDATE view_agent SET journal_head=? WHERE product_id=? AND session_id=? AND agent_id=?")
            .bind(HIGH_HEAD).bind(PRODUCT.product_id).bind(&sessions[0].0).bind(AGENT)
            .execute(&mut fixture.inspect).await.unwrap();
        let before = journal_meter(&mut fixture.inspect).await;
        let commits = fixture.statements().await;
        let worker = fixture.worker.clone();
        let send = |i: usize| worker.commit_run(close_request(&sessions[i]));
        let mut results = Vec::new();
        for group in [0..2, 2..5, 5..9] {
            worker.hold_next_commit_group(group.len());
            results.extend(poll_commit_group(group.map(send).collect()).await);
        }
        let after = journal_meter(&mut fixture.inspect).await;
        let cost = difference(fixture.statements().await, &commits);
        assert_eq!(results.len(), sessions.len());
        for (index, (session, result)) in sessions.iter().zip(results).enumerate() {
            let RunCommitOutcome::Committed { previous, version, delta, .. } = result.unwrap()
                else { panic!("fresh dispatch") };
            let request = close_request(session);
            let head = if index == 0 { HIGH_HEAD } else { request.expected.journal_seq as i64 };
            assert_eq!(previous, request.expected);
            assert_eq!(version.journal_seq, head as u64 + 3);
            let replay = fixture.peer.confirm_run_commit(request).await.unwrap().unwrap();
            assert_eq!(replay.version, version);
            let stored: Vec<(i64, Vec<u8>, Vec<u8>, f64, Option<i64>, Option<i64>, Option<Vec<u8>>)> = query_as(
                "SELECT seq, CAST(content AS BINARY), CAST(source_key AS BINARY), occurred_at,
                        commit_first_seq, commit_revision, CAST(delivery_digest AS BINARY)
                 FROM journal WHERE product_id=? AND session_id=? AND agent_id=? AND seq>? ORDER BY seq",
            ).bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT).bind(head)
                .fetch_all(&mut fixture.inspect).await.unwrap();
            assert_eq!(stored.len(), 3);
            for (offset, (seq, body, source, at, first, revision, delivery)) in stored.into_iter().enumerate() {
                let mut content = Value::Object(request.rows[offset].content.clone());
                content.sort_all_objects();
                assert_eq!(seq, head + offset as i64 + 1);
                assert_eq!(body, content.to_string().as_bytes());
                assert_eq!(source, request.rows[offset].source_key.as_bytes());
                assert_eq!(at.to_bits(), delta.occurred_at.to_bits());
                assert_eq!(first, (offset == 2).then_some(head + 1));
                assert_eq!(revision, (offset == 2).then_some(version.revision as i64));
                assert!(delivery.is_none());
            }
        }
        assert_eq!(cost["statement/sql/commit"], 3);
        assert_eq!(after.1 - before.1, 3, "one journal execution per group");
        assert_eq!(after.0 - before.0, 1, "one cached journal shape for all three groups");
    }).await;
}

// @proves C-02 C-03 R-06
#[tokio::test]
async fn one_escape_heavy_member_keeps_its_peer_in_the_transaction() {
    isolated(|mut fixture| async move {
        let mut sessions = prepare_dispatch_group(&mut fixture, 2).await;
        sessions[0].3[1].content.get_mut("message").unwrap()["content"] = json!("\\".repeat(10800));
        let packet: i64 = query_scalar("SELECT CAST(@@SESSION.max_allowed_packet AS SIGNED)")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let before = fixture.statements().await;
        let worker = fixture.worker.clone();
        worker.hold_next_commit_group(sessions.len());
        let results = poll_commit_group(sessions.iter()
            .map(|session| worker.commit_run(close_request(session))).collect()).await;
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(results.len(), 2);
        for (session, result) in sessions.iter().zip(results) {
            let receipt = committed(result.unwrap());
            let replay = fixture.peer.confirm_run_commit(close_request(session)).await.unwrap().unwrap();
            assert_eq!(receipt.version, replay.version);
        }
        eprintln!("max_allowed_packet={packet}, statements={cost:?}");
        assert_eq!(cost["statement/sql/commit"], 1, "one oversized JSON row must not split the transaction");
    }).await;
}

// @proves C-02 C-03 R-06
#[tokio::test]
async fn escaped_journal_chunks_remain_one_transaction() {
    isolated(|mut fixture| async move {
        let mut sessions = prepare_dispatch_group(&mut fixture, 8).await;
        // The prepared rows fit the Store group limit. Escaping their literal
        // backslashes a second time exceeds one 256 KiB statement budget.
        for (_, _, _, rows) in &mut sessions {
            rows[1].content.get_mut("message").unwrap()["content"] = json!("\\".repeat(9000));
        }
        let before = fixture.statements().await;
        // Held open for all eight members, so the chunked journal below is
        // written by one group on every host, not by whichever members reached
        // the queue inside the leader's checkout.
        fixture.worker.hold_next_commit_group(8);
        let worker = fixture.worker.clone();
        let results = poll_commit_group(sessions.iter()
            .map(|session| worker.commit_run(close_request(session))).collect()).await;
        let cost = difference(fixture.statements().await, &before);
        assert_eq!(results.len(), 8);
        for (session, result) in sessions.iter().zip(results) {
            let receipt = committed(result.unwrap());
            let replay = fixture.peer.confirm_run_commit(close_request(session)).await.unwrap().unwrap();
            assert_eq!(receipt.version, replay.version);
        }
        // One transaction for all eight members and one commit; each member
        // replays its receipt above, so none was refused or released. Execute is
        // not pinned: it carries the journal's chunk count, which is exactly what
        // the escaped rows vary against the statement budget.
        assert_eq!(cost["statement/sql/begin"], 1, "one transaction for all eight members: {cost:?}");
        assert_eq!(cost["statement/sql/commit"], 1, "the group must not degrade to individual retries: {cost:?}");
    }).await;
}

// @proves C-02 C-03 R-06 L-04 T-23
#[tokio::test]
async fn independent_tool_dispatches_share_a_transaction_and_recover() {
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_dispatches(&mut fixture).await;
        let request = |i: usize| close_request(&sessions[i]);
        let before = fixture.statements().await;
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (first, second) = tokio::join!(worker.commit_run(request(0)), worker.commit_run(request(1)));
        let writes = difference(fixture.statements().await, &before);
        let worker = &fixture.worker;

        for (index, result) in [first, second].into_iter().enumerate() {
            let request = request(index);
            let dispatch = committed(result.unwrap());
            assert_eq!(dispatch.previous, request.expected);
            assert_eq!(dispatch.version.journal_seq, request.expected.journal_seq + 3);
            let RunCommitOutcome::AlreadyCommitted { receipt } = worker.commit_run(request).await.unwrap() else {
                panic!("dispatch source keys must replay the original receipt");
            };
            assert_eq!(receipt.version, dispatch.version);
            assert_eq!(receipt.first_seq.get(), request.expected.journal_seq + 1);
            assert_eq!(fixture.peer.confirm_run_commit(request).await.unwrap(), Some(receipt));

            expire_dispatch_lease(&mut fixture.inspect, request.session_id).await;
            let next = fixture.peer.acquire_lease(request.session_id, AGENT, "takeover")
                .await.unwrap().unwrap().token;
            assert_ne!(&next, request.lease);
            let resumed = fixture.peer.open_run(request.session_id, AGENT, "replacement", &next)
                .await.unwrap().unwrap();
            assert_eq!(resumed.kind, OpenedRunKind::Resumed);
            assert_eq!(resumed.run_id, RUN);
            assert_eq!(resumed.snapshot.version, dispatch.version);
            let step = resumed.snapshot.open_step.unwrap();
            let [tool] = step.tools.as_slice() else { panic!("one tool must survive takeover") };
            assert_eq!(tool.call_id, DISPATCH_CALL);
            let CommittedToolState::Dispatched { content } = &tool.state else {
                panic!("the recovered tool must already be dispatched");
            };
            let reply = step.reply.unwrap();
            assert_eq!(reply["tool_calls"], request.rows[1].content["message"]["tool_calls"]);
            assert_eq!(content["arguments_source"], "model_call");
            assert_eq!(content["allow_basis"], request.rows[2].content["allow_basis"]);

            let from = revision(dispatch.previous);
            let reference = worker.committed_docs(PRODUCT.product_id, target(request.session_id), from, revision(dispatch.version))
                .await.unwrap();
            let observation = dispatch.observation.as_ref().expect("dispatch must carry the committed documents");
            assert_eq!(observation.scope(), reference.scope());
            assert_eq!(frame(observation, from), frame(&reference, from));
        }
        eprintln!("two simultaneous dispatches: {writes:?}");
        assert_eq!(writes.get("statement/com/Execute"), Some(&6), "{writes:?}");
        assert_eq!(writes.get("statement/sql/begin"), Some(&1), "{writes:?}");
        assert_eq!(writes.get("statement/sql/commit"), Some(&1), "{writes:?}");
    }).await;
}

// @proves C-02 C-03 T-23
#[tokio::test]
async fn independent_tool_dispatches_check_prior_results_even_without_a_card() {
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_dispatches(&mut fixture).await;
        let valid = close_request(&sessions[0]);
        let duplicate = close_request(&sessions[1]);
        // The durable result identity is authoritative even without a visible
        // proposal. The same call ID on a different session is still valid.
        query("INSERT INTO tool_result_identity (product_id, session_id, agent_id, call_id)
               VALUES (?, ?, ?, ?)")
            .bind(PRODUCT.product_id).bind(duplicate.session_id).bind(AGENT).bind(DISPATCH_CALL)
            .execute(&mut fixture.inspect).await.unwrap();
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (ok, rejected) = tokio::join!(worker.commit_run(valid), worker.commit_run(duplicate));
        assert!(matches!(rejected, Err(StoreError::RequestConflict)));
        assert_eq!(committed(ok.unwrap()).version.journal_seq, valid.expected.journal_seq + 3);
        assert!(fixture.peer.confirm_run_commit(duplicate).await.unwrap().is_none());
        assert!(matches!(worker.commit_run(duplicate).await, Err(StoreError::RequestConflict)));
    }).await;
}

const SIXTEEN_MEMBERS: usize = 16;

async fn sixteen_member_writer(
    fixture: &mut Fixture,
    sessions: &[OpenTool],
) -> (MysqlProvider, [u64; 2]) {
    assert_eq!(sessions.len(), SIXTEEN_MEMBERS);
    let existing = fixture.provider_threads().await;
    let options = env::var("ANYWHERE_TEST_MYSQL_URL").unwrap()
        .parse::<MySqlConnectOptions>().unwrap()
        .database(&fixture.database).disable_statement_logging();
    // Two connections admit sixteen pending members at eight per connection.
    let writer = MysqlProvider::connect(options, NonZeroU32::new(2).unwrap(), BUDGET)
        .await.unwrap();
    let (first, second) = tokio::join!(
        writer.confirm_run_commit(close_request(&sessions[0])),
        writer.confirm_run_commit(close_request(&sessions[1])),
    );
    assert_eq!(first.unwrap(), None);
    assert_eq!(second.unwrap(), None);
    let threads: Vec<u64> = query_scalar(
        "SELECT THREAD_ID FROM performance_schema.threads
         WHERE PROCESSLIST_DB = DATABASE() AND PROCESSLIST_ID <> CONNECTION_ID()
           AND THREAD_ID NOT IN (?, ?) ORDER BY THREAD_ID",
    ).bind(existing[0]).bind(existing[1]).fetch_all(&mut fixture.inspect).await.unwrap();
    (writer, threads.try_into().expect("both writer connections must be warm before measuring"))
}

async fn poll_sixteen_members<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    assert_eq!(futures.len(), SIXTEEN_MEMBERS);
    poll_commit_group(futures).await
}

async fn poll_commit_group<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    use std::{future::poll_fn, task::Poll};
    let members = futures.len();
    assert!((2..=SIXTEEN_MEMBERS).contains(&members));
    // Keep Tokio's cooperative budget from yielding before a member enqueues.
    let mut futures: Vec<_> = futures.into_iter()
        .map(|future| Box::pin(tokio::task::unconstrained(future))).collect();
    // Poll every request once in this task before polling the driver again.
    // The driver is waiting in collect/checkout, so all distinct
    // sessions enqueue in its still-open group without a timer or task race.
    poll_fn(|cx| {
        for future in &mut futures {
            assert!(future.as_mut().poll(cx).is_pending(), "each member must reach its group wait");
        }
        Poll::Ready(())
    }).await;
    let mut results: Vec<_> = (0..members).map(|_| None).collect();
    timeout(BUDGET * 2, poll_fn(|cx| {
        for (future, result) in futures.iter_mut().zip(&mut results) {
            if result.is_none() && let Poll::Ready(output) = future.as_mut().poll(cx) {
                *result = Some(output);
            }
        }
        if results.iter().all(Option::is_some) { Poll::Ready(()) } else { Poll::Pending }
    })).await.expect("all members must finish within the fixture budget");
    results.into_iter().map(Option::unwrap).collect()
}

// @proves C-02 C-03 R-06 L-04 T-23
#[tokio::test]
async fn sixteen_member_group_rolls_back_when_the_last_projection_loses_its_lease() {
    isolated(|mut fixture| async move {
        let mut sessions = prepare_dispatch_group(&mut fixture, SIXTEEN_MEMBERS).await;
        // The provider locks and projects in this same order. Lose the final member.
        sessions.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        assert!(sessions.windows(2).all(|pair| pair[0].0 != pair[1].0));
        let lost = close_request(sessions.last().unwrap());
        let original = fixture.peer.read_run_snapshot(lost.session_id, AGENT, RUN, lost.lease)
            .await.unwrap();
        let cards = || query_as::<_, (Vec<u8>, i64, i64, Vec<u8>)>(
            "SELECT entry_key, last_seq, rev, payload FROM view_timeline
             WHERE product_id = ? AND session_id = ? AND agent_id = ? ORDER BY seq, idx",
        ).bind(PRODUCT.product_id).bind(lost.session_id).bind(AGENT);
        let original_cards = cards().fetch_all(&mut fixture.inspect).await.unwrap();
        let facts = || query_as::<_, (i64, Vec<u8>, Option<Vec<u8>>, Vec<u8>)>(
            "SELECT seq, CAST(type AS BINARY), CAST(source_key AS BINARY), CAST(content AS BINARY)
             FROM journal WHERE product_id = ? AND session_id = ? AND agent_id = ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(lost.session_id).bind(AGENT);
        let original_facts = facts().fetch_all(&mut fixture.inspect).await.unwrap();
        assert!(!original_cards.is_empty() && !original_facts.is_empty());
        expire_during_projection(&mut fixture.inspect, lost.session_id).await;
        let (writer, threads) = sixteen_member_writer(&mut fixture, &sessions).await;
        let before = fixture.pinned_statements(threads).await;
        // Held open for all sixteen: one group is the premise of every count
        // below, and `poll_commit_group` alone still rests on each member's first
        // poll landing inside the leader's checkout. MAX_CLOSES is 16, so the
        // hold is kept as asked and the group closes on its last member.
        writer.hold_next_commit_group(SIXTEEN_MEMBERS);
        let results = poll_sixteen_members(sessions.iter()
            .map(|session| writer.commit_run(close_request(session))).collect()).await;
        let after = fixture.pinned_statements(threads).await;
        let count = |name: &str| after.get(name).copied().unwrap_or(0)
            - before.get(name).copied().unwrap_or(0);
        // One transaction for the group, then one per member. The batch's final
        // lease check rejects all sixteen and its rollback undoes the trigger's
        // update, so every member, the lost one included, begins a transaction of
        // its own: fifteen commit, the lost one is denied after its own context
        // write. The group's is the one certain ROLLBACK. The lost retry's
        // transaction is rolled back by the pool's cleanup when its connection
        // returns, on a task of its own, so whether that second ROLLBACK is
        // already inside this reading is the scheduler's to decide.
        assert_eq!(count("statement/sql/begin"), 17, "one sixteen-member group and sixteen individual retries");
        assert_eq!(count("statement/sql/commit"), 15, "each healthy retry commits exactly once");
        assert!(count("statement/sql/rollback") >= 1, "the whole group must roll back before retry");

        for (index, (session, result)) in sessions.iter().zip(results).enumerate() {
            let request = close_request(session);
            if index == SIXTEEN_MEMBERS - 1 {
                assert!(matches!(result, Err(StoreError::LeaseDenied)), "{result:?}");
                continue;
            }
            let RunCommitOutcome::Committed { previous, version, delta, .. } = result.unwrap() else {
                panic!("each healthy member must commit once on its individual retry");
            };
            assert_eq!(previous, request.expected);
            assert_eq!(version.journal_seq, previous.journal_seq + 3);
            let receipt = fixture.peer.confirm_run_commit(request).await.unwrap().unwrap();
            assert_eq!(receipt.version, version);
            assert_eq!(receipt.first_seq, delta.first_seq);
            assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
            assert!(matches!(writer.commit_run(request).await.unwrap(),
                RunCommitOutcome::AlreadyCommitted { receipt: replay } if replay == receipt));
            assert_eq!(fixture.peer.confirm_run_commit(request).await.unwrap(), Some(receipt));
            let (new_facts, dispatches, tool_cards): (i64, i64, i64) = query_as(
                "SELECT (SELECT COUNT(*) FROM journal WHERE product_id = ? AND session_id = ?
                           AND agent_id = ? AND seq > ?),
                        (SELECT COUNT(*) FROM journal WHERE product_id = ? AND session_id = ?
                           AND agent_id = ? AND type = 'tool.dispatched'),
                        (SELECT COUNT(*) FROM view_timeline WHERE product_id = ? AND session_id = ?
                           AND agent_id = ? AND entry_key = 'tool:read-file' AND kind = 'tool.dispatched')",
            ).bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT).bind(previous.journal_seq as i64)
                .bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT)
                .bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!((new_facts, dispatches, tool_cards), (3, 1, 1));
            let saved = fixture.peer.read_run_snapshot(request.session_id, AGENT, RUN, request.lease)
                .await.unwrap();
            assert_eq!(saved.version, version);
            assert_eq!(saved.open_step.unwrap().tools.len(), 1);
        }
        assert!(fixture.peer.confirm_run_commit(lost).await.unwrap().is_none());
        let snapshot = fixture.peer.read_run_snapshot(lost.session_id, AGENT, RUN, lost.lease)
            .await.unwrap();
        // These two fields sample the read clock. Compare every persisted view unchanged.
        assert_eq!(RunSnapshot {
            database_now: original.database_now,
            elapsed_wall_seconds: original.elapsed_wall_seconds,
            ..snapshot
        }, original);
        assert_eq!(cards().fetch_all(&mut fixture.inspect).await.unwrap(), original_cards);
        assert_eq!(facts().fetch_all(&mut fixture.inspect).await.unwrap(), original_facts);
    }).await;
}

// @proves C-02 C-03 L-04 O-03 SA-02 SA-03 SV-10
#[tokio::test]
async fn sixteen_parent_create_subagent_dispatches_share_one_commit() {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, DeliveryCommitStore, RunWriteGuard, ToolDelivery,
        ToolDeliveryAction, child_agent_id_for,
    };
    isolated(|mut fixture| async move {
        let mut config = CONFIG.clone();
        config.insert("subagents".into(), json!([{"name": "reader", "description": "fixture child"}]));
        let mut sessions = Vec::new();
        let mut actions = Vec::new();
        for index in 0..SIXTEEN_MEMBERS {
            let SessionAdmission::Created(session) = fixture.worker.create_session_current(NewSession {
                product: PRODUCT, request_id: &format!("sixteen-child-{index}"),
                main_agent_id: AGENT, metadata: None,
            }, CreationBackground::default()).await.unwrap() else { panic!("independent parent session") };
            fixture.session = session;
            let (lease, opened) = fixture.start_with(RUN, "open", &config).await;
            let child = child_agent_id_for(&fixture.session, "child-call").unwrap();
            let task = format!("child task {index}");
            let rows = vec![
                row(RunRowKind::StepStarted, "start-dispatch", json!({})),
                model_call("child", "", vec![json!({
                    "id": "child-call", "name": "DispatchSubagent", "arguments": {"task": task},
                })]),
                row(RunRowKind::ToolDispatched, "dispatch-child", json!({
                    "call_id": "child-call", "arguments": {"task": task}, "allow_basis": {},
                })),
                row(RunRowKind::ToolEnded, "child-sent", json!({
                    "call_id": "child-call", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "child-call", "content": child},
                })),
                row(RunRowKind::StepEnded, "close-dispatch", json!({"outcome": "completed"})),
            ];
            sessions.push((fixture.session.clone(), lease, opened.version, rows));
            actions.push(ToolDeliveryAction::CreateSubagent(ChildDispatch {
                definition_name: "reader".into(), title: Some(format!("child {index}")), task,
                agent_name: None,
                config: Map::new(), permission: ChildPermission::Inherit,
                background: Vec::new(), workspaces: None,
            }));
        }
        assert_eq!(sessions.iter().map(|session| &session.0)
            .collect::<std::collections::BTreeSet<_>>().len(), SIXTEEN_MEMBERS);
        let (writer, threads) = sixteen_member_writer(&mut fixture, &sessions).await;
        let delivery = |index: usize| ToolDelivery {
            dispatch_source_key: &sessions[index].3[2].source_key, action: &actions[index],
        };
        let before = fixture.pinned_statements(threads).await;
        // Held open for all sixteen parents, as the rollback test above holds
        // its group: one group is the premise of the counts, and MAX_CLOSES is 16.
        writer.hold_next_commit_group(SIXTEEN_MEMBERS);
        let results = poll_sixteen_members(sessions.iter().enumerate().map(|(index, session)| {
            writer.commit_run_with_delivery(close_request(session), delivery(index), RunWriteGuard::unrestricted())
        }).collect()).await;
        let after = fixture.pinned_statements(threads).await;
        let count = |name: &str| after.get(name).copied().unwrap_or(0)
            - before.get(name).copied().unwrap_or(0);
        // One transaction for all sixteen and one commit: every lease is valid
        // and no member is refused or released, so none begins or rolls back alone.
        assert_eq!(count("statement/sql/begin"), 1, "all sixteen parents must enter the same group");
        assert_eq!(count("statement/sql/commit"), 1, "sixteen creates must share one commit");
        assert_eq!(count("statement/sql/rollback"), 0, "no capacity refusal or individual fallback");

        for (index, (session, result)) in sessions.iter().zip(results).enumerate() {
            let request = close_request(session);
            let RunCommitOutcome::Committed { previous, version, delta, .. } = result.unwrap() else {
                panic!("every parent must receive its own fresh receipt");
            };
            assert_eq!(previous, request.expected);
            assert_eq!(version.journal_seq, previous.journal_seq + 5);
            assert_eq!(version.revision, previous.revision + 1);
            let receipt = fixture.peer.confirm_run_with_delivery(request, delivery(index))
                .await.unwrap().unwrap();
            assert_eq!(receipt.version, version);
            assert_eq!(receipt.first_seq, delta.first_seq);
            assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
            assert!(matches!(writer.commit_run_with_delivery(request, delivery(index), RunWriteGuard::unrestricted())
                .await.unwrap(), RunCommitOutcome::AlreadyCommitted { receipt: replay } if replay == receipt));
            let child = child_agent_id_for(request.session_id, "child-call").unwrap();
            let (new_facts, children, outbox, tool_cards): (i64, i64, i64, i64) = query_as(
                "SELECT (SELECT COUNT(*) FROM journal WHERE product_id = ? AND session_id = ?
                           AND agent_id = ? AND seq > ?),
                        (SELECT COUNT(*) FROM view_agent WHERE product_id = ? AND session_id = ?
                           AND agent_id = ? AND parent_agent_id = ? AND parent_call_id = 'child-call'
                           AND creation_state = 'dispatched'),
                        (SELECT COUNT(*) FROM delivery_outbox WHERE product_id = ? AND session_id = ?
                           AND source_agent = ? AND kind = 'create_subagent'),
                        (SELECT COUNT(*) FROM view_timeline WHERE product_id = ? AND session_id = ?
                           AND agent_id = ? AND entry_key = 'tool:child-call' AND kind = 'tool.ended')",
            ).bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT).bind(previous.journal_seq as i64)
                .bind(PRODUCT.product_id).bind(request.session_id).bind(child).bind(AGENT)
                .bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT)
                .bind(PRODUCT.product_id).bind(request.session_id).bind(AGENT)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!((new_facts, children, outbox, tool_cards), (5, 1, 1, 1));
            let snapshot = fixture.peer.read_run_snapshot(request.session_id, AGENT, RUN, request.lease)
                .await.unwrap();
            assert_eq!(snapshot.version, version);
            assert_eq!(snapshot.step, 1);
            assert!(snapshot.open_step.is_none());
        }
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn a_lease_lost_during_group_projection_rolls_back_before_individual_retry() {
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_dispatches(&mut fixture).await;
        let healthy = close_request(&sessions[0]);
        let lost = close_request(&sessions[1]);
        expire_during_projection(&mut fixture.inspect, lost.session_id).await;
        let threads = fixture.provider_threads().await;
        let before = fixture.pinned_statements(threads).await;
        // As in the mixed batch above: held open for both commits, so the
        // group below is certain and the counts are exact on every host.
        fixture.worker.hold_next_commit_group(2);
        let worker = fixture.worker.clone();
        let (good, denied) = tokio::join!(biased; worker.commit_run(healthy), worker.commit_run(lost));
        let dispatch = committed(good.unwrap());
        assert_eq!(dispatch.version.journal_seq, healthy.expected.journal_seq + 3);
        assert!(matches!(denied, Err(StoreError::LeaseDenied)), "{denied:?}");
        // difference() only collects successful commit events. Count the
        // explicit group rollback too, independently of the failed retry's cleanup.
        let after = fixture.pinned_statements(threads).await;
        let count = |name: &str| after.get(name).copied().unwrap_or(0) - before.get(name).copied().unwrap_or(0);
        // The batch rolls back on its final lease check (the rollback also undoes
        // the trigger's update), then each member retries in a transaction of its own.
        assert_eq!(count("statement/sql/begin"), 3, "one group and two individual retries");
        assert_eq!(count("statement/sql/commit"), 1, "only the healthy retry commits");
        assert!(count("statement/sql/rollback") >= 1, "the group must roll back");
        assert!(fixture.peer.confirm_run_commit(lost).await.unwrap().is_none());
        let snapshot = fixture.peer.read_run_snapshot(lost.session_id, AGENT, RUN, lost.lease).await.unwrap();
        assert_eq!(snapshot.version, lost.expected);
        assert!(snapshot.open_step.is_none());
        for (session, expected) in [(healthy.session_id, 1), (lost.session_id, 0)] {
            let count: i64 = query_scalar("SELECT COUNT(*) FROM journal WHERE session_id = ? AND type = 'tool.dispatched'")
                .bind(session).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(count, expected);
        }
        assert!(matches!(worker.commit_run(healthy).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn independent_tool_dispatches_reject_only_the_member_that_lost_its_lease() {
    isolated(|mut fixture| async move {
        let sessions = prepare_independent_dispatches(&mut fixture).await;
        let valid = close_request(&sessions[0]);
        let lost = close_request(&sessions[1]);
        expire_dispatch_lease(&mut fixture.inspect, lost.session_id).await;
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (healthy, rejected) = tokio::join!(worker.commit_run(valid), worker.commit_run(lost));
        let dispatch = committed(healthy.unwrap());
        assert_eq!(dispatch.version.journal_seq, valid.expected.journal_seq + 3);
        assert!(matches!(rejected, Err(StoreError::LeaseDenied)), "{rejected:?}");
        assert!(fixture.peer.confirm_run_commit(lost).await.unwrap().is_none());

        let next = fixture.peer.acquire_lease(lost.session_id, AGENT, "takeover")
            .await.unwrap().unwrap().token;
        let resumed = fixture.peer.open_run(lost.session_id, AGENT, "replacement", &next)
            .await.unwrap().unwrap();
        assert_eq!(resumed.kind, OpenedRunKind::Resumed);
        assert_eq!(resumed.snapshot.version, lost.expected);
        assert!(resumed.snapshot.open_step.is_none());
    }).await;
}

// @proves C-02 R-06
#[tokio::test]
async fn concurrent_row_backed_and_inline_steps_clear_their_own_recovery_rows() {
    isolated(|mut fixture| async move {
        let sessions = open_with_first_reply(&mut fixture, &"界".repeat(12 * 1024)).await;
        let count = "SELECT CAST(COUNT(*) AS SIGNED) FROM view_run_step WHERE product_id=? AND session_id=?";
        let initial: i64 = query_scalar(count).bind(PRODUCT.product_id).bind(&sessions[0].0)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(initial, 2);
        let worker = &fixture.worker;
        worker.hold_next_commit_group(2);
        let (big, small) = tokio::join!(worker.commit_run(close_request(&sessions[0])),
                                        worker.commit_run(close_request(&sessions[1])));
        for (session, result) in sessions.iter().zip([big, small]) {
            let receipt = committed(result.unwrap());
            let snapshot = fixture.peer.read_run_snapshot(&session.0, AGENT, RUN, &session.1).await.unwrap();
            assert_eq!(snapshot.version, receipt.version);
            assert!(snapshot.open_step.is_none());
            assert_eq!(snapshot.last_step_ended.unwrap().number.get(), 1);
            let left: i64 = query_scalar(count).bind(PRODUCT.product_id).bind(&session.0)
                .fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(left, 0);
            assert!(matches!(worker.commit_run(close_request(session)).await.unwrap(),
                RunCommitOutcome::AlreadyCommitted { .. }));
        }
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn an_ineligible_close_cannot_cancel_or_commit_a_peer() {
    use anywhere_engine_store::store::RunWriteGuard;
    use std::sync::atomic::{AtomicBool, Ordering};
    isolated(|mut fixture| async move {
        let sessions = open_tools(&mut fixture).await;
        let request = |i: usize| close_request(&sessions[i]);
        let worker = &fixture.worker;
        let cancelled = Arc::new(AtomicBool::new(true));
        let guard = RunWriteGuard::new(move || {
            if cancelled.swap(false, Ordering::SeqCst) { Err(StoreError::WriteCancelled) } else { Ok(()) }
        });
        let (first, denied) = tokio::join!(biased;
            worker.commit_run(request(0)), worker.commit_run_guarded(request(1), guard));
        assert!(matches!(first, Ok(RunCommitOutcome::Committed { .. })));
        assert!(matches!(denied, Err(StoreError::WriteCancelled)));
        assert!(worker.confirm_run_commit(request(1)).await.unwrap().is_none());
        assert!(fixture.peer.release_lease(&sessions[2].0, AGENT, &sessions[2].1).await.unwrap());
        worker.hold_next_commit_group(2);
        let (lost, valid) = tokio::join!(worker.commit_run(request(2)), worker.commit_run(request(1)));
        assert!(matches!(lost, Err(StoreError::LeaseDenied)));
        assert!(matches!(valid, Ok(RunCommitOutcome::Committed { .. })));
        assert!(worker.confirm_run_commit(request(2)).await.unwrap().is_none());
        worker.hold_next_commit_group(2);
        let (again, other) = tokio::join!(worker.commit_run(request(1)), worker.commit_run(request(3)));
        assert!(matches!(again, Ok(RunCommitOutcome::AlreadyCommitted { .. })));
        assert!(matches!(other, Ok(RunCommitOutcome::Committed { .. })));
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn a_rejected_projection_rolls_back_the_group_before_per_session_retry() {
    isolated(|mut fixture| async move {
        let sessions = open_tools(&mut fixture).await;
        let worker = &fixture.worker;
        let broken = &sessions[1];
        // Force a SQL failure on the follower, after the batched journal insert.
        assert!(broken.0.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        use sqlx_core::{executor::Executor, raw_sql::raw_sql};
        fixture.inspect.execute(raw_sql(&format!("CREATE TRIGGER reject_one BEFORE INSERT ON view_context FOR EACH ROW
            BEGIN IF NEW.session_id = '{}' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture'; END IF; END", broken.0))).await.unwrap();
        worker.hold_next_commit_group(2);
        let (healthy, rejected) = tokio::join!(biased; worker.commit_run(close_request(&sessions[0])),
            worker.commit_run(close_request(broken)));
        assert!(matches!(healthy, Ok(RunCommitOutcome::Committed { .. })));
        assert!(matches!(rejected, Err(StoreError::Backend(_))));
        assert!(worker.confirm_run_commit(close_request(broken)).await.unwrap().is_none());
        let snapshot = fixture.peer.read_run_snapshot(&broken.0, AGENT, RUN, &broken.1).await.unwrap();
        assert_eq!(snapshot.version, broken.2);
        assert!(snapshot.open_step.is_some());
        fixture.inspect.execute(raw_sql("DROP TRIGGER reject_one")).await.unwrap();
        assert!(matches!(worker.commit_run(close_request(broken)).await.unwrap(), RunCommitOutcome::Committed { .. }));
        assert!(matches!(worker.commit_run(close_request(&sessions[0])).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
    }).await;
}

#[path = "support/mysql_commit_reply.rs"]
mod mysql_commit_reply;

// @proves C-02 L-04
#[tokio::test]
async fn lost_group_commit_response_requires_confirmation_for_every_member() {
    use std::net::{Ipv4Addr, SocketAddr};
    use tokio::net::TcpListener;
    isolated(|mut fixture| async move {
        let pending = open_tools(&mut fixture).await;
        let options = env::var("ANYWHERE_TEST_MYSQL_URL").unwrap()
            .parse::<MySqlConnectOptions>().unwrap().database(&fixture.database).disable_statement_logging();
        let upstream = SocketAddr::new(options.get_host().parse().unwrap(), options.get_port());
        assert!(upstream.ip().is_loopback() && options.get_socket().is_none());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let options = options.host("127.0.0.1").port(listener.local_addr().unwrap().port())
            .ssl_mode(sqlx_mysql::MySqlSslMode::Disabled);
        let relay = tokio::spawn(timeout(BUDGET, mysql_commit_reply::lose_commit_reply(listener, upstream)));
        let writer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET).await.unwrap();
        writer.hold_next_commit_group(2);
        let (leader, follower) = tokio::join!(biased; writer.commit_run(close_request(&pending[0])),
            writer.commit_run(close_request(&pending[1])));
        relay.await.unwrap().unwrap().unwrap();
        for (index, result) in [leader, follower].into_iter().enumerate() {
            assert!(matches!(result, Err(StoreError::CommitUnknown(_))));
            let request = close_request(&pending[index]);
            let receipt = fixture.peer.confirm_run_commit(request).await.unwrap().unwrap();
            let RunCommitOutcome::AlreadyCommitted { receipt: replay } =
                fixture.worker.commit_run(close_request(&pending[index])).await.unwrap() else { panic!("expected replay") };
            assert_eq!(receipt, replay);
        }
    }).await;
}

// @proves SV-03 SV-10 R-06
#[tokio::test]
async fn grouped_closes_check_the_child_directory_per_member() {
    isolated(|mut fixture| async move {
        let sessions = open_tools(&mut fixture).await;
        for (session, _, version, _) in &sessions[..2] {
            fixture.session = session.clone();
            fixture.insert_dispatched_child(*version).await;
        }
        query("UPDATE view_agent SET creation_state='created', blocks='[]'
               WHERE product_id=? AND session_id=? AND agent_id='child'")
            .bind(PRODUCT.product_id).bind(&sessions[1].0)
            .execute(&mut fixture.inspect).await.unwrap();
        let worker = fixture.worker.clone();
        let before = fixture.statements().await;
        worker.hold_next_commit_group(2);
        let (covered, pending) = tokio::join!(
            worker.commit_run(close_request(&sessions[0])),
            worker.commit_run(close_request(&sessions[1])),
        );
        let writes = difference(fixture.statements().await, &before);
        assert_eq!(writes["statement/sql/commit"], 1);
        assert!(committed(pending.unwrap()).observation.is_none());
        let covered = committed(covered.unwrap());
        let direct = covered.observation.as_deref().expect("covered child needs no new directory read");
        let reference = worker.committed_docs(PRODUCT.product_id, target(&sessions[0].0),
            revision(covered.previous), revision(covered.version)).await.unwrap();
        assert_eq!(direct, &reference);
    }).await;
}

// @proves C-02 R-06 T-07 SV-03
#[tokio::test]
async fn tool_catalogues_and_environment_state_share_a_write_across_main_sessions() {
    isolated(|mut fixture| async move {
        let mut cases = Vec::new();
        for i in 0..4 {
            let SessionAdmission::Created(session) = fixture.worker.create_session_current(NewSession {
                product: PRODUCT, request_id: &format!("boundary-{i}"), main_agent_id: AGENT, metadata: None,
            }, CreationBackground::default()).await.unwrap() else { panic!("new session") };
            fixture.session = session;
            let (lease, opened) = fixture.start(RUN, "open").await;
            let mut rows = vec![row(RunRowKind::ToolsResolved, "initial-tools", json!({"mode":"initial","sources":[]})),
                row(RunRowKind::BoundaryNotice, &environment_source_key(RUN, 0), json!({
                    "kind": "system_notice", "source": "environment", "title":"Environment Notice",
                    "messages":[{"role":"system-reminder","kind":"workspace_init","title":"Current Workspace","content":format!("workspace-{i}")}],
                    "tool_state_update":{"environment":{"version":1,"workspaces":{},"ordinal":i}}
                }))];
            if i==3 { rows.remove(0); }
            cases.push((fixture.session.clone(),lease,opened.version,rows));
        }
        let worker = fixture.worker.clone();
        let submit = |i:usize| worker.commit_run(close_request(&cases[i]));
        let before = fixture.statements().await;
        worker.hold_next_commit_group(cases.len());
        let (a,b,c,d)=tokio::join!(submit(0),submit(1),submit(2),submit(3));
        let writes = difference(fixture.statements().await,&before);
        for (i,result) in [a,b,c,d].into_iter().enumerate() {
            let commit=committed(result.unwrap());
            let (session,lease,_,rows)=&cases[i];
            let snapshot=fixture.peer.read_run_snapshot(session,AGENT,RUN,lease).await.unwrap();
            assert_eq!(snapshot.version,commit.version);
            assert!(snapshot.open_step.is_none());
            let stored: String = query_scalar("SELECT value COLLATE utf8mb4_0900_ai_ci FROM view_tool_state WHERE product_id=? AND session_id=? AND agent_id=? AND `key`='environment'")
                .bind(PRODUCT.product_id).bind(session).bind(AGENT).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(serde_json::from_str::<Value>(&stored).unwrap()["ordinal"],json!(i));
            assert_eq!(commit.version.journal_seq-commit.previous.journal_seq,rows.len() as u64);
            assert!(matches!(submit(i).await.unwrap(),RunCommitOutcome::AlreadyCommitted {..}));
        }
        assert_eq!(writes["statement/sql/commit"],1,"{writes:?}");
        eprintln!("four boundary writes: {writes:?}");
        assert!(writes["statement/com/Execute"]<=10,"{writes:?}");
    }).await;
}

async fn deliver_child(fixture: &Fixture) -> (String, LeaseToken, RunVersion) {
    use anywhere_engine_store::store::{
    ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect,
    DeliveryKind, RunWriteGuard, ToolDelivery, ToolDeliveryAction, child_agent_id_for, delivery_id_for,
    };
    let mut config = CONFIG.clone();
    config.insert("subagents".into(), json!([{"name":"reader","description":"fixture child"}]));
    let (lease, opened) = fixture.start_with(RUN, "first", &config).await;
    let child_session = fixture.session.clone();
    let parent_rows = [row(RunRowKind::StepStarted, "start", json!({})),
        model_call("dispatch", "call", vec![json!({"id":"child-tool","name":"DispatchSubagent","arguments":{}})]),
        tooled_close("child").remove(0)];
    let dispatch = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name:"reader".into(), title:Some("child".into()), task:"review".into(), config:Map::new(),
        agent_name: None,
        permission:ChildPermission::Inherit, background:Vec::new(), workspaces:None,
    });
    let worker = fixture.worker.clone();
    let dispatched = committed(worker.commit_run_with_delivery(RunCommit {
        product_id:PRODUCT.product_id, session_id:&child_session, agent_id:AGENT, run_id:RUN,
        lease:&lease, expected:opened.version, rows:&parent_rows,
    },ToolDelivery { dispatch_source_key:&parent_rows[2].source_key,action:&dispatch },RunWriteGuard::unrestricted()).await.unwrap());
    let id = delivery_id_for(&child_session, AGENT, dispatched.version.journal_seq, DeliveryKind::CreateSubagent);
    let claim = worker.claim_delivery(&id).await.unwrap().unwrap();
    assert!(matches!(worker.apply_delivery(&claim, "node").await.unwrap(),DeliveryEffect::Applied {..}));
    let child = child_agent_id_for(&child_session,"child-tool").unwrap();
    (child, lease, dispatched.version)
}

// @proves R-06 SV-10
#[tokio::test]
async fn child_claim_keeps_tool_state_without_prior_context() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore, RunWriteGuard};
    isolated(|mut fixture| async move {
        let (child, _, _) = deliver_child(&fixture).await;
        let session = &fixture.session;
        let prior: i64 = query_scalar(
            "SELECT CAST(COUNT(*) AS SIGNED) FROM view_context
             WHERE product_id=? AND session_id=? AND agent_id=? AND state='active'",
        ).bind(PRODUCT.product_id).bind(session).bind(&child)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(prior, 0);
        query("INSERT INTO view_tool_state (product_id, session_id, agent_id, `key`, value, updated_run, updated_step)
               VALUES (?, ?, ?, 'hook:fixture', ?, 'previous', 1)")
            .bind(PRODUCT.product_id).bind(session).bind(&child).bind(json!({"kept":true}).to_string())
            .execute(&mut fixture.inspect).await.unwrap();
        let ClaimedRun::Opened { run, grant } = fixture.worker.claim_and_open_run_guarded(
            PRODUCT.product_id, session, &child, "with-state", "runner", RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("child start") };
        let state = &run.snapshot.tool_state["hook:fixture"];
        assert_eq!(state.value, json!({"kept":true}));
        assert_eq!(state.updated_run, "previous");
        assert_eq!(state.updated_step, 1);
        let reloaded = fixture.peer.read_run_snapshot(session, &child, &run.run_id, &grant.token).await.unwrap();
        assert_eq!(run.snapshot.context, reloaded.context);
        assert_eq!(run.snapshot.context_coordinates, reloaded.context_coordinates);
        assert_eq!(run.snapshot.tool_state, reloaded.tool_state);
    }).await;
}

// @proves C-03 SA-03 SV-10 R-06
#[tokio::test]
async fn child_claim_continues_after_a_queued_parent_write() {
    use anywhere_engine_store::store::{ClaimedRun, RunClaimStore, RunWriteGuard};
    isolated(|mut fixture| async move {
        let (child, lease, expected) = deliver_child(&fixture).await;
        let session = &fixture.session;
        let mut fence = fixture.inspect.begin().await.unwrap();
        query("SELECT journal_head FROM view_agent FORCE INDEX (view_agent_session_fence)
               WHERE main_session_id = ? FOR UPDATE")
            .bind(session).fetch_one(&mut *fence).await.unwrap();
        async fn wait_for_writers(conn: &mut MySqlConnection, count: i64) {
            timeout(BUDGET, async {
                loop {
                    let n: i64 = query_scalar(
                        "SELECT CAST(COUNT(DISTINCT w.REQUESTING_THREAD_ID) AS SIGNED)
                         FROM performance_schema.data_lock_waits w
                         JOIN performance_schema.data_locks l ON l.ENGINE = w.ENGINE
                           AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                         WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = 'view_agent'
                           AND l.INDEX_NAME = 'view_agent_session_fence'",
                    ).fetch_one(&mut *conn).await.unwrap();
                    if n >= count { break; }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("writers must queue on the same session fence");
        }
        let parent = fixture.peer.clone();
        let parent_session = session.clone();
        let finish = tokio::spawn(async move {
            let rows = tooled_close("child");
            parent.commit_run(RunCommit {
                product_id: PRODUCT.product_id, session_id: &parent_session, agent_id: AGENT,
                run_id: RUN, lease: &lease, expected, rows: &rows[1..3],
            }).await
        });
        wait_for_writers(&mut fence, 1).await;
        let worker = fixture.worker.clone();
        let child_session = session.clone();
        let id = child.clone();
        let start = tokio::spawn(async move {
            worker.claim_and_open_run_guarded(PRODUCT.product_id, &child_session, &id,
                "queued-child", "runner", RunWriteGuard::unrestricted()).await
        });
        wait_for_writers(&mut fence, 2).await;
        fence.commit().await.unwrap();
        let parent = committed(finish.await.unwrap().unwrap());
        let ClaimedRun::Opened { run, grant } = start.await.unwrap().unwrap() else { panic!("child start") };
        let receipt = run.start_transition.as_ref().unwrap().parent_revision.as_ref().unwrap();
        assert_eq!(receipt.revision, revision(parent.version) + 1);
        let (head, parent_rev, stamp, first): (i64, i64, i64, i64) = query_as(
            "SELECT m.journal_head, m.rev, a.subagent_change_rev, j.seq
             FROM view_agent m JOIN view_agent a ON a.product_id=m.product_id
               AND a.session_id=m.session_id AND a.parent_agent_id=m.agent_id
             JOIN journal j ON j.product_id=a.product_id AND j.session_id=a.session_id
               AND j.agent_id=a.agent_id AND j.run_id=a.run_id AND j.type='run.started'
             WHERE m.product_id=? AND m.main_session_id=? AND a.agent_id=?",
        ).bind(PRODUCT.product_id).bind(session).bind(&child).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(first as u64, parent.version.journal_seq + 1);
        assert_eq!(head as u64, run.snapshot.version.journal_seq);
        assert_eq!((parent_rev, stamp), (receipt.revision, receipt.revision));
        assert!(!run.snapshot.context.is_empty());
        let reloaded = fixture.peer.read_run_snapshot(session, &child, &run.run_id, &grant.token).await.unwrap();
        assert_eq!(run.snapshot.context, reloaded.context);
        assert_eq!(run.snapshot.context_coordinates, reloaded.context_coordinates);
        assert_eq!(run.snapshot.tool_state, reloaded.tool_state);
    }).await;
}

// @proves C-02 C-03 SA-03 SV-10 R-06
#[tokio::test]
async fn mixed_child_and_main_checkpoints_publish_each_parent_revision_once() {
    isolated(|mut fixture| async move {
        let (child, _, _) = deliver_child(&fixture).await;
        let child_session = fixture.session.clone();
        let worker = fixture.worker.clone();
        use anywhere_engine_store::store::{ClaimedRun, RunClaimStore, RunWriteGuard};
        let parent = worker.parent_revision(PRODUCT.product_id, &child_session, &child).await.unwrap().unwrap();
        // In a contract build the provider measures the comparison-only
        // clock offset with one additional lease read. Measure it separately.
        async fn clock_reads(conn: &mut MySqlConnection) -> i64 {
            query_scalar(
                "SELECT CAST(COALESCE(SUM(s.COUNT_EXECUTE), 0) AS SIGNED)
                 FROM performance_schema.prepared_statements_instances s
                 JOIN performance_schema.threads t ON t.THREAD_ID = s.OWNER_THREAD_ID
                 WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
                   AND s.SQL_TEXT LIKE 'SELECT expires_at - % FROM lease WHERE session_id = ? AND agent_id = ? AND token = ?'",
            ).fetch_one(conn).await.unwrap()
        }
        let clocks_before = clock_reads(&mut fixture.inspect).await;
        let before = fixture.statements().await;
        let ClaimedRun::Opened { grant, run: opened } = worker.claim_and_open_run_guarded(
            PRODUCT.product_id, &child_session, &child, "subrun", "runner", RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("the delivered input must start the child") };
        let start_cost = difference(fixture.statements().await, &before);
        let child_lease = grant.token;
        let receipt = opened.start_transition.as_ref().unwrap().parent_revision.as_ref().unwrap();
        assert_eq!(receipt.agent_id, parent.agent_id);
        assert_eq!(receipt.revision, parent.revision + 1);
        assert_eq!(worker.parent_revision(PRODUCT.product_id, &child_session, &child).await.unwrap().as_ref(), Some(receipt));
        assert_eq!(start_cost["statement/sql/commit"], 1);
        let extra = clock_reads(&mut fixture.inspect).await - clocks_before;
        assert_eq!(extra, 1, "the fixture clock probe must be observable");
        assert_eq!(start_cost["statement/com/Execute"], 14, "including the fixture clock probe");
        assert_eq!(start_cost["statement/com/Execute"] - extra, 13, "child claim and start: {start_cost:?}");
        let SessionAdmission::Created(main_session) = worker.create_session_current(NewSession {
            product:PRODUCT,request_id:"other-session",main_agent_id:AGENT,metadata:None,
        },CreationBackground::default()).await.unwrap() else { panic!("expected session") };
        fixture.session = main_session;
        let (main_lease,main) = fixture.start(RUN,"main-message").await;
        let rows = [row(RunRowKind::ToolsResolved,"resolve",json!({"mode":"initial","sources":[]})),
            row(RunRowKind::BoundaryNotice,&environment_source_key(RUN,0),json!({
                "kind":"system_notice","source":"environment","title":"Environment Notice",
                "messages":[{"role":"system-reminder","kind":"workspace_init","title":"Current Workspace","content":"test"}],
                "tool_state_update":{"environment":{"version":1,"workspaces":{}}}
            }))];
        let mut subrows = rows.clone();
        subrows[1].source_key = environment_source_key("subrun",0);
        let mut first = RunCommit {product_id:PRODUCT.product_id,session_id:&child_session,agent_id:&child,run_id:"subrun",
            lease:&child_lease,expected:opened.snapshot.version,rows:&subrows};
        let main_id=fixture.session.clone();
        let mut second=RunCommit {product_id:PRODUCT.product_id, session_id:&main_id,agent_id:AGENT,run_id:RUN,
            lease:&main_lease,expected:main.version,rows:&rows};
        let mut end = tooled_close("check");
        let start=[row(RunRowKind::StepStarted,"start",json!({})),
            model_call("model","ok",vec![json!({"name":"Read","id":"check-tool","arguments":{}})]),end.remove(0)];
        end.pop();
        for phase in 0..2 {
            if phase == 1 {
                first.expected=committed(worker.commit_run(RunCommit { rows:&start,..first }).await.unwrap()).version;
                second.expected=committed(worker.commit_run(RunCommit { rows:&start,..second }).await.unwrap()).version;
                first.rows=&end;second.rows=&end;
            }
            let parent_before=worker.parent_revision(PRODUCT.product_id,&child_session,&child).await.unwrap().unwrap();
            let before=fixture.statements().await;
            worker.hold_next_commit_group(2);
            let (a,b)=tokio::join!(worker.commit_run(first),worker.commit_run(second));
            let cost=difference(fixture.statements().await,&before);
            let RunCommitOutcome::Committed { version, parent_revision: Some(parent),.. }=a.unwrap() else {panic!("child revision")};
            assert_eq!(parent.agent_id,AGENT);
            assert_eq!(parent.revision,parent_before.revision+1);
            assert_eq!(worker.parent_revision(PRODUCT.product_id,&child_session,&child).await.unwrap(),Some(parent));
            let RunCommitOutcome::Committed {version:main_version,parent_revision:None,..}=b.unwrap() else {panic!("main revision")};
            assert!(matches!(worker.commit_run(first).await.unwrap(),RunCommitOutcome::AlreadyCommitted {..}));
            let snapshot=fixture.peer.read_run_snapshot(&child_session,&child,"subrun",&child_lease).await.unwrap();
            assert_eq!(snapshot.version,version);
            assert!(snapshot.open_step.is_none());
            let head:i64=query_scalar("SELECT journal_head FROM view_agent WHERE product_id=? AND main_session_id=?")
                .bind(PRODUCT.product_id).bind(&child_session).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(head as u64,version.journal_seq);
            assert_eq!(cost["statement/sql/commit"],1,"{phase} {cost:?}");
            first.expected=version;second.expected=main_version;
        }
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn dropping_a_group_member_after_admission_rolls_back_before_single_retry() {
    use anywhere_engine_store::store::RunWriteGuard;
    use tokio::sync::Notify;
    isolated(|mut fixture| async move {
        let sessions = open_tools(&mut fixture).await;
        let before = fixture.statements().await;
        let signal = Arc::new(Notify::new());
        let admitted = signal.clone();
        let guard = RunWriteGuard::new(move || {
            admitted.notify_one();
            Ok(())
        });
        let worker = &fixture.worker;
        // Held open for both closes: the dropped member's rollback is what this
        // test measures, and without the hold it depends on the second request
        // reaching the queue before the leader's checkout ends.
        fixture.worker.hold_next_commit_group(2);
        let (leader, ()) = tokio::join!(biased;
            worker.commit_run(close_request(&sessions[0])),
            async {
                tokio::select! { biased;
                    () = signal.notified() => (),
                    _ = worker.commit_run_guarded(close_request(&sessions[1]), guard) => panic!("missed admission"),
                }
            },
        );
        assert!(matches!(leader, Ok(RunCommitOutcome::Committed { .. })));
        let after = fixture.statements().await;
        let count = |name: &str| after.get(name).copied().unwrap_or(0) - before.get(name).copied().unwrap_or(0);
        assert_eq!(count("statement/sql/commit"), 1);
        assert_eq!(count("statement/sql/rollback"), 1);
        // The group owns a plain transaction, never named session locks. It
        // must explicitly finish the rollback before retrying, with no later
        // asynchronous RELEASE_ALL_LOCKS() cleanup on the abandoned checkout.
        assert_eq!(count("statement/sql/select"), 0);
        let lost = &sessions[1];
        assert!(fixture.peer.confirm_run_commit(close_request(lost)).await.unwrap().is_none());
        let snapshot = fixture.peer.read_run_snapshot(&lost.0, AGENT, RUN, &lost.1).await.unwrap();
        assert_eq!(snapshot.version, lost.2);
        assert!(snapshot.open_step.is_some());
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn losing_the_driver_during_rollback_cannot_reopen_a_refused_write() {
    use anywhere_engine_store::store::RunWriteGuard;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;
    isolated(|mut fixture| async move {
        let sessions = open_tools(&mut fixture).await;
        let worker = &fixture.worker;
        // Held open for both writes: the driver can only be lost during a
        // group's rollback once the group is certain, which without the hold
        // depends on the second request reaching the queue before the leader's
        // checkout ends.
        fixture.worker.hold_next_commit_group(2);
        let denied = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let guard = RunWriteGuard::new({
            let calls = calls.clone();
            let denied = denied.clone();
            move || {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    denied.notify_one();
                    Err(StoreError::WriteCancelled)
                } else {
                    Ok(())
                }
            }
        });
        // Drop the driver at the first yield after the guard refuses the follower.
        let ((), result) = tokio::join!(biased;
            async {
                tokio::select! { biased;
                    () = denied.notified() => (),
                    _ = worker.commit_run(close_request(&sessions[0])) => panic!("missed refusal"),
                }
            },
            worker.commit_run_guarded(close_request(&sessions[1]), guard),
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1, "the rejected member was admitted again");
        assert!(matches!(result, Err(StoreError::WriteCancelled)));
        for session in &sessions[..2] {
            assert!(fixture.peer.confirm_run_commit(close_request(session)).await.unwrap().is_none());
        }
    }).await;
}
// @proves C-02 R-06
#[tokio::test]
async fn a_damaged_prior_step_refuses_only_its_own_grouped_boundary() {
    isolated(|mut fixture| async move {
        let mut cases = open_tools(&mut fixture).await;
        let worker = &fixture.worker;
        for case in cases.iter_mut().take(2) {
            let closed = committed(worker.commit_run(close_request(case)).await.unwrap());
            case.2 = closed.version;
            case.3 = vec![row(RunRowKind::BoundaryNotice, &environment_source_key(RUN, 1), json!({
                "kind": "system_notice", "source": "environment", "title": "Environment Notice",
                "messages": [{"role":"system-reminder", "kind":"workspace_init", "title":"Current Workspace", "content":"changed"}],
                "tool_state_update": {"environment":{"version":1,"workspaces":{}}}
            }))];
        }
        let bad = &cases[0];
        let good = &cases[1];
        assert_eq!(query("UPDATE view_agent SET step_recovery = '[]' WHERE product_id=? AND session_id=? AND agent_id=? AND last_step_end_seq IS NOT NULL AND step_recovery IS NOT NULL")
            .bind(PRODUCT.product_id).bind(&bad.0).bind(AGENT)
            .execute(&mut fixture.inspect).await.unwrap().rows_affected(), 1);
        assert!(matches!(worker.commit_run(close_request(bad)).await, Err(StoreError::InconsistentState)));
        worker.hold_next_commit_group(2);
        let (failed, accepted) = tokio::join!(worker.commit_run(close_request(bad)), worker.commit_run(close_request(good)));
        assert!(matches!(failed, Err(StoreError::InconsistentState)), "damaged snapshot was admitted in a group");
        let receipt = committed(accepted.unwrap());
        assert!(worker.confirm_run_commit(close_request(bad)).await.unwrap().is_none());
        let snapshot = fixture.peer.read_run_snapshot(&good.0, AGENT, RUN, &good.1).await.unwrap();
        assert_eq!(snapshot.version, receipt.version);
        assert_eq!(snapshot.last_step_ended.unwrap().number.get(), 1);
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn row_backed_recovery_wait_does_not_block_an_inline_peer() {
    use sqlx_core::executor::Executor;

    isolated(|mut fixture| async move {
        let sessions = open_with_first_reply(&mut fixture, &"界".repeat(12 * 1024)).await;
        let blocked = &sessions[0];
        let healthy = &sessions[1];
        let options = env::var("ANYWHERE_TEST_MYSQL_URL").unwrap()
            .parse::<MySqlConnectOptions>().unwrap().database(&fixture.database);
        let worker = MysqlProvider::connect(options, NonZeroU32::new(2).unwrap(), BUDGET)
            .await.unwrap();
        let mut blocker = fixture.inspect.begin().await.unwrap();
        let locked: Vec<i64> = query_scalar(
            "SELECT seq FROM view_run_step WHERE product_id = ? AND session_id = ? AND agent_id = ? FOR UPDATE",
        )
        .bind(PRODUCT.product_id).bind(&blocked.0).bind(AGENT)
        .fetch_all(&mut *blocker).await.unwrap();
        assert_eq!(locked.len(), 2);
        worker.hold_next_commit_group(2);
        let (blocked_result, healthy_result) = tokio::join!(biased;
            worker.commit_run(close_request(blocked)),
            async {
                let result = timeout(BUDGET / 2, worker.commit_run(close_request(healthy))).await;
                blocker.execute(sqlx_core::raw_sql::raw_sql("ROLLBACK")).await.unwrap();
                result
            },
        );
        let healthy_receipt = committed(healthy_result
            .expect("an inline peer must commit while the other session's recovery rows are locked")
            .unwrap());
        let blocked_receipt = committed(blocked_result.unwrap());
        for (session, receipt) in [(blocked, blocked_receipt), (healthy, healthy_receipt)] {
            let snapshot = fixture.peer.read_run_snapshot(&session.0, AGENT, RUN, &session.1).await.unwrap();
            assert_eq!(snapshot.version, receipt.version);
            assert!(snapshot.open_step.is_none());
            assert_eq!(snapshot.last_step_ended.unwrap().number.get(), 1);
        }
    }).await;
}

// @proves C-02 C-03 L-04
#[tokio::test]
async fn lost_rollback_reply_preserves_the_leaders_lease_denial() {
    use anywhere_engine_store::store::RunWriteGuard;
    use std::net::{Ipv4Addr, SocketAddr};
    use tokio::{net::TcpListener, sync::Notify};

    isolated(|mut fixture| async move {
        let pending = open_tools(&mut fixture).await;
        let options = env::var("ANYWHERE_TEST_MYSQL_URL").unwrap()
            .parse::<MySqlConnectOptions>().unwrap().database(&fixture.database).disable_statement_logging();
        let upstream = SocketAddr::new(options.get_host().parse().unwrap(), options.get_port());
        assert!(upstream.ip().is_loopback() && options.get_socket().is_none());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let options = options.host("127.0.0.1").port(listener.local_addr().unwrap().port())
            .ssl_mode(sqlx_mysql::MySqlSslMode::Disabled);
        let relay = tokio::spawn(timeout(BUDGET, mysql_commit_reply::lose_rollback_reply(listener, upstream)));
        let writer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET).await.unwrap();
        let refused = Arc::new(Notify::new());
        let signal = Arc::clone(&refused);
        let guard = RunWriteGuard::new(move || {
            signal.notify_one();
            Err(StoreError::LeaseDenied)
        });
        writer.hold_next_commit_group(2);
        let (leader, ()) = tokio::join!(biased;
            writer.commit_run_guarded(close_request(&pending[0]), guard),
            async {
                tokio::select! { biased;
                    () = refused.notified() => (),
                    result = writer.commit_run(close_request(&pending[1])) => panic!("missed group refusal: {result:?}"),
                }
            },
        );
        relay.await.unwrap().unwrap().unwrap();
        assert!(matches!(&leader, Err(StoreError::LeaseDenied)), "leader returned {leader:?}");
        assert!(fixture.peer.confirm_run_commit(close_request(&pending[0])).await.unwrap().is_none());
        let healthy = fixture.worker.commit_run(close_request(&pending[1])).await.unwrap();
        assert!(matches!(healthy, RunCommitOutcome::Committed { .. }));
    }).await;
}
