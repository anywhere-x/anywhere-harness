#![cfg(feature = "database-contract-tests")]
// @proves AR-02 AR-08 SK-09 SV-01 SV-02 SV-03 SV-09 TS-03 TS-05 TS-06 V-13 V-19 V-20

use std::{
    env,
    future::Future,
    num::NonZeroU32,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, LeaseToken, MessageAdmission,
        NewSession, PreparedUserMessage, ProductSource,
        RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        RunVersion, ScheduledAdmissionStore, SessionAdmission, StopAgent, StopOutcome, StopStore,
        StoreError,
        observe::{
            DebugJournalStore, JournalWindow, ObservationSource, ObserveAuthorization, ObserveError, ObserveStore,
            ObserveTarget, RevisionFloor, TimelineCoordinate, TimelineSelection,
            docs::{CommittedDocsStore, DocsDelivery},
        },
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    error::Error,
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

#[path = "support/committed_docs.rs"]
mod committed_docs;
#[path = "support/context_usage.rs"]
mod context_usage;
#[path = "support/observation_watermark.rs"]
mod observation_watermark;
#[path = "support/tool_sources.rs"]
mod tool_sources;

const OWNER: ProductSource<'static> = ProductSource {
    product_id: "observe-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource {
    product_id: "observe-other",
    ..OWNER
};
const AGENT: &str = "m";
const FIRST: &str = "First";
const SECOND: &str = "first ";
const BODY: &str = "prompt\0字";
const TITLE: &str = "title\0字";
const REPLY: &str = "reply\0字";
const PRIVATE: &str = "fixture-private-field";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_public_observation_agrees_across_two_loopback_providers() {
    with_mysql_observation_fixture(run_contract).await;
}

async fn with_mysql_observation_fixture<F>(test: impl FnOnce(MySqlConnectOptions) -> F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("MySQL observation contract requires ANYWHERE_TEST_MYSQL_URL")
        .parse::<MySqlConnectOptions>()
        .unwrap_or_else(|_| panic!("invalid MySQL fixture options"))
        .disable_statement_logging();
    assert!(
        options.get_host() == "127.0.0.1" && options.get_socket().is_none(),
        "use a dedicated TCP loopback MySQL fixture"
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    static NEXT_NAMESPACE: AtomicU64 = AtomicU64::new(0);
    let sequence = NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed);
    let namespace = format!("observe_mysql_{}_{now}_{sequence:x}", std::process::id());
    let mut setup = sql(
        MySqlConnection::connect_with(&options).await,
        "connect fixture",
    );
    sql(
        query(&format!("CREATE DATABASE {namespace}"))
            .execute(&mut setup)
            .await,
        "create temporary database",
    );
    let result = tokio::spawn(test(options.database(&namespace))).await;
    sql(
        query(&format!("DROP DATABASE {namespace}"))
            .execute(&mut setup)
            .await,
        "drop temporary database",
    );
    result.unwrap();
}

#[tokio::test]
async fn mysql_established_watermarks_batch_fresh_authorization_and_reset_reads() {
    with_mysql_observation_fixture(assert_watermark_batch).await;
}

// @proves SV-03 L-04
#[tokio::test]
async fn stalled_observers_leave_pool_capacity_for_execution_checks() {
    with_mysql_observation_fixture(|options| async move {
        let budget = Duration::from_secs(10);
        let store = MysqlProvider::connect(options.clone(), NonZeroU32::new(2).unwrap(), budget).await.unwrap();
        store.initialize_schema().await.unwrap();
        let mut control = MySqlConnection::connect_with(&options).await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        control.execute(raw_sql("LOCK TABLES products WRITE")).await.unwrap();
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..192 {
            let store = store.clone();
            readers.spawn(async move {
                store.observation_watermark_with_reset(
                    ObserveAuthorization::Established(ObservationSource::from_authenticated(OWNER)),
                    ObserveTarget { session_id: "absent", agent_id: AGENT },
                ).await
            });
        }
        tokio::time::timeout(budget, async {
            loop {
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM performance_schema.metadata_locks
                     WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = 'products' AND LOCK_STATUS = 'PENDING')",
                ).fetch_one(&mut inspect).await.unwrap();
                if waiting { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("at least one established authorization must reach SQL");
        let credential = LeaseToken::from_test_database("missing".into());
        let status = tokio::time::timeout(Duration::from_secs(2),
            store.lease_status("absent", AGENT, &credential)).await;
        control.execute(raw_sql("UNLOCK TABLES")).await.unwrap();
        assert!(matches!(status.expect("blocked subscriptions exhausted the SQL pool").unwrap(),
            anywhere_engine_store::store::LeaseStatus::Lost));
        while let Some(check) = readers.join_next().await {
            assert!(matches!(check.unwrap(), Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        }
    }).await;
}

#[tokio::test]
async fn mysql_parent_revisions_share_one_select_across_sessions() {
    use anywhere_engine_store::store::observe::docs::ParentRevision;

    with_mysql_observation_fixture(|options| async move {
        let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap();
        reader.initialize_schema().await.unwrap();
        let mut control = MySqlConnection::connect_with(&options).await.unwrap();
        let long_child = "🦀".repeat(190);
        query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                 creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('owner', 'first', 'parent-1', NULL, 'created', 'idle', 1, 11, 1, 1),
                    ('owner', 'first', ?, 'parent-1', 'dispatched', 'idle', 1, 1, 1, 1),
                    ('owner', 'second', 'parent-2', NULL, 'created', 'idle', 1, 22, 1, 1),
                    ('owner', 'second', 'child', 'parent-2', 'created', 'idle', 1, 1, 1, 1),
                    ('other', 'second', 'parent-3', NULL, 'created', 'idle', 1, 33, 1, 1),
                    ('other', 'second', 'child', 'parent-3', 'created', 'idle', 1, 1, 1, 1)",
        ).bind(&long_child).execute(&mut control).await.unwrap();
        query("INSERT INTO archive_block (session_id, agent_id, product_id, packed_at)
               VALUES ('second', 'parent-3', 'other', 1)")
            .execute(&mut control).await.unwrap();

        let first = Some(ParentRevision { agent_id: "parent-1".into(), revision: 11 });
        let second = Some(ParentRevision { agent_id: "parent-2".into(), revision: 22 });
        let thread = observation_thread(&mut control).await;
        let before = observe_select_executions(&mut control, thread).await;
        let replies = tokio::join!(
            reader.parent_revision("owner", "second", "child"),
            reader.parent_revision("other", "second", "child"),
            reader.parent_revision("owner", "first", &long_child),
            reader.parent_revision("OWNER", "second", "child"),
            reader.parent_revision("owner", "second", "child"),
        );
        assert_eq!(
            [replies.0.unwrap(), replies.1.unwrap(), replies.2.unwrap(), replies.3.unwrap(), replies.4.unwrap()],
            [second.clone(), None, first, None, second],
        );
        let after = observe_select_executions(&mut control, thread).await;
        assert_eq!(after - before, 1, "concurrent parent checks must share one SELECT");

        let too_long = format!("{long_child}x");
        assert_eq!(reader.parent_revision("owner", "first", &too_long).await.unwrap(), None);
        assert_eq!(observe_select_executions(&mut control, thread).await - after, 1);
        query("DELETE FROM archive_block WHERE product_id = 'other' AND session_id = 'second'")
            .execute(&mut control).await.unwrap();
        assert_eq!(
            reader.parent_revision("other", "second", "child").await.unwrap(),
            Some(ParentRevision { agent_id: "parent-3".into(), revision: 33 }),
        );
        assert_eq!(observe_select_executions(&mut control, thread).await - after, 2);
    }).await;
}

#[tokio::test]
async fn mysql_session_watermark_authorizes_and_locates_main_in_one_read() {
    with_mysql_observation_fixture(|options| async move {
        let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap();
        reader.initialize_schema().await.unwrap();
        let mut control = MySqlConnection::connect_with(&options).await.unwrap();
        for product in [OWNER, OTHER] {
            query("INSERT INTO products (id, name, public_key_pem, created_at)
                   VALUES (?, ?, 'fixture', '2026-01-01T00:00:00Z')")
                .bind(product.product_id).bind(product.product_id).execute(&mut control).await.unwrap();
        }
        query("INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                    creation_state, status, folded_through, rev, agent_rev, inbox_rev, timeline_reset_rev)
               VALUES (?, ?, ?, NULL, 'created', 'idle', 1, 11, 1, 1, 3),
                      (?, ?, 'child', ?, 'created', 'idle', 1, 22, 1, 1, 4)")
            .bind(OWNER.product_id).bind(FIRST).bind(AGENT)
            .bind(OWNER.product_id).bind(FIRST).bind(AGENT)
            .execute(&mut control).await.unwrap();

        async fn counts(control: &mut MySqlConnection, thread: u64) -> (u64, u64) {
            query_as(
                "SELECT CAST(SUM(IF(EVENT_NAME = 'statement/com/Execute', COUNT_STAR, 0)) AS UNSIGNED),
                        CAST(SUM(IF(EVENT_NAME = 'statement/sql/commit', COUNT_STAR, 0)) AS UNSIGNED)
                 FROM performance_schema.events_statements_summary_by_thread_by_event_name
                 WHERE THREAD_ID = ?",
            ).bind(thread).fetch_one(control).await.unwrap()
        }
        let thread = observation_thread(&mut control).await;
        let before = counts(&mut control, thread).await;
        let request = ObserveAuthorization::Request(OWNER);
        let (agent, watermark) = reader.session_watermark(request, FIRST).await.unwrap();
        assert_eq!(agent, AGENT);
        assert_eq!((watermark.revision, watermark.timeline_reset_rev), (11, 3));
        let after = counts(&mut control, thread).await;
        assert_eq!((after.0 - before.0, after.1 - before.1), (1, 0));

        let expired = ProductSource { expires_at: 0.0, ..OWNER };
        let established = ObserveAuthorization::Established(ObservationSource::from_authenticated(expired));
        assert!(reader.session_watermark(established, FIRST).await.is_ok());
        assert!(matches!(
            reader.session_watermark(ObserveAuthorization::Request(expired), FIRST).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            reader.session_watermark(ObserveAuthorization::Request(OTHER), FIRST).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));

        query("INSERT INTO archive_block (session_id, agent_id, product_id, packed_at) VALUES (?, ?, ?, 1)")
            .bind(FIRST).bind(AGENT).bind(OWNER.product_id).execute(&mut control).await.unwrap();
        assert!(matches!(
            reader.session_watermark(request, FIRST).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
        query("UPDATE products SET product_key_version = 2 WHERE id = ?")
            .bind(OWNER.product_id).execute(&mut control).await.unwrap();
        assert!(matches!(
            reader.session_watermark(established, FIRST).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }).await;
}

// @proves SV-03 SV-10 SV-12
#[tokio::test]
async fn mysql_observation_reuses_the_authorized_directory_and_inbox_head() {
    with_mysql_observation_fixture(|options| async move {
        let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap();
        reader.initialize_schema().await.unwrap();
        let mut control = MySqlConnection::connect_with(&options).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')")
            .bind(OWNER.product_id).execute(&mut control).await.unwrap();
        let SessionAdmission::Created(session) = reader.create_session_current(
            NewSession { product: OWNER, request_id: "observation-budget", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fresh session") };
        let target = ObserveTarget { session_id: &session, agent_id: AGENT };
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(OWNER));
        let baseline = reader.observation_watermark(auth, target).await.unwrap();
        let older = baseline + 1;
        let latest = baseline + 2;
        for (agent, revision) in [("child-1", older), ("child-2", latest)] {
            query("INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                   parent_call_id, definition_name, creation_state, status, folded_through, rev, agent_rev, inbox_rev, subagent_change_rev)
                   VALUES (?, ?, ?, ?, ?, 'fixture-child', 'dispatched', 'idle', 0, 0, 0, 0, ?)")
                .bind(OWNER.product_id).bind(&session).bind(agent).bind(AGENT)
                .bind(format!("dispatch-{agent}")).bind(revision)
                .execute(&mut control).await.unwrap();
        }
        query("UPDATE view_agent SET rev = ? WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(latest).bind(OWNER.product_id).bind(&session).bind(AGENT).execute(&mut control).await.unwrap();

        let thread = observation_thread(&mut control).await;
        let before = observe_select_executions(&mut control, thread).await;
        let all_changed = reader.timeline_changes(auth, target, Some(RevisionFloor::AttachAfter(baseline))).await.unwrap();
        let attach_reads = observe_select_executions(&mut control, thread).await - before;
        let changes = reader.timeline_changes(auth, target, Some(RevisionFloor::ResumeAfter(baseline))).await.unwrap();
        assert_eq!(all_changed.subagents, changes.subagents);
        assert_eq!(all_changed.subagents.items.len(), 2);
        let mixed = reader.timeline_changes(auth, target, Some(RevisionFloor::AttachAfter(older))).await.unwrap();
        assert_eq!(mixed.subagents, all_changed.subagents);

        let before = observe_select_executions(&mut control, thread).await;
        let docs = reader.committed_docs(OWNER.product_id, target, baseline, latest).await.unwrap();
        let docs_reads = observe_select_executions(&mut control, thread).await - before;
        let DocsDelivery::Send(frame) = docs.delivery_after(docs.scope(), baseline, latest).unwrap() else {
            panic!("the child changes advance the observation")
        };
        let public = frame.to_json();
        assert_eq!(public["pending"], json!({"rev": latest, "items": []}));

        let queued = latest + 1;
        query("UPDATE view_agent SET rev = ?, inbox_rev = ? WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(queued).bind(queued).bind(OWNER.product_id).bind(&session).bind(AGENT)
            .execute(&mut control).await.unwrap();
        query("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                   config, request_id, source_principal, input_format)
               VALUES (?, ?, ?, 'input-1', 'user_message', 'title', 'payload', 1, '{}', 'request-1', '{}', 2)")
            .bind(OWNER.product_id).bind(&session).bind(AGENT).execute(&mut control).await.unwrap();

        let before = observe_select_executions(&mut control, thread).await;
        let caught_up = reader.timeline_changes(auth, target, Some(RevisionFloor::ResumeAfter(latest))).await.unwrap();
        let resume_inbox_reads = observe_select_executions(&mut control, thread).await - before;
        assert_eq!(caught_up.inbox.rev, queued);
        assert_eq!(caught_up.inbox.items.len(), 1);
        assert_eq!(caught_up.inbox.items[0].content, "payload");
        let before = observe_select_executions(&mut control, thread).await;
        let docs = reader.committed_docs(OWNER.product_id, target, latest, queued).await.unwrap();
        let publication_inbox_reads = observe_select_executions(&mut control, thread).await - before;
        let DocsDelivery::Send(frame) = docs.delivery_after(docs.scope(), latest, queued).unwrap() else {
            panic!("the inbox change advances the observation")
        };
        assert_eq!(frame.to_json()["inbox"], caught_up.into_docs_json()["inbox"]);

        query("UPDATE inbox SET body = REPEAT('x', 2097153) WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(OWNER.product_id).bind(&session).bind(AGENT).execute(&mut control).await.unwrap();
        assert!(matches!(reader.timeline_changes(auth, target, Some(RevisionFloor::ResumeAfter(latest))).await,
            Err(ObserveError::FrameTooLarge)));
        assert!(matches!(reader.committed_docs(OWNER.product_id, target, latest, queued).await,
            Err(ObserveError::FrameTooLarge)));
        let next = queued + 1;
        query("UPDATE view_agent SET creation_state = 'created', rev = 1, agent_rev = 1, subagent_change_rev = ?
               WHERE product_id = ? AND session_id = ? AND agent_id = 'child-2'")
            .bind(next).bind(OWNER.product_id).bind(&session).execute(&mut control).await.unwrap();
        query("UPDATE view_agent SET rev = ? WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(next).bind(OWNER.product_id).bind(&session).bind(AGENT).execute(&mut control).await.unwrap();
        let docs = reader.committed_docs(OWNER.product_id, target, queued, next).await.unwrap();
        let DocsDelivery::Send(frame) = docs.delivery_after(docs.scope(), queued, next).unwrap() else {
            panic!("the child registration advances the observation")
        };
        assert!(frame.to_json().get("inbox").is_none());

        assert_eq!(attach_reads, 2, "attach reuses active rows already in the change interval");
        assert_eq!(docs_reads, 2, "changed directory with no waits needs no separate pending read");
        assert_eq!(resume_inbox_reads, 2, "resume reads the head and bounded inbox payload");
        assert_eq!(publication_inbox_reads, 2, "publication reads the head and bounded inbox payload");
    }).await;
}

// Both count fixtures have a one-connection business pool. Pin its thread
// before the first sample. A join on mutable process-list state can miss a
// row and COALESCE(SUM(...), 0) would report a fictitious zero executions.
async fn observation_thread(control: &mut MySqlConnection) -> u64 {
    let threads: Vec<u64> = query_scalar(
        "SELECT THREAD_ID FROM performance_schema.threads
         WHERE PROCESSLIST_DB = DATABASE() AND PROCESSLIST_ID <> CONNECTION_ID()",
    ).fetch_all(control).await.unwrap();
    assert_eq!(threads.len(), 1, "expected the sole observation connection");
    threads[0]
}

async fn observe_select_executions(control: &mut MySqlConnection, thread: u64) -> u64 {
    query_scalar(
        "SELECT COUNT_STAR FROM performance_schema.events_statements_summary_by_thread_by_event_name
         WHERE THREAD_ID = ? AND EVENT_NAME = 'statement/com/Execute'",
    ).bind(thread).fetch_one(control).await.expect("the original observation thread must still exist")
}

// @proves CP-20 V-19
#[tokio::test]
async fn mysql_observation_reestimates_usage_for_visible_child_archive_only() {
    with_mysql_observation_fixture(|options| async move {
        let store = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap();
        store.initialize_schema().await.unwrap();
        let mut control = MySqlConnection::connect_with(&options).await.unwrap();
        for product in [OWNER, OTHER] {
            sql(query("INSERT INTO products (id, name, public_key_pem, created_at)
                       VALUES (?, 'fixture', 'fixture', '2026-01-01')")
                .bind(product.product_id).execute(&mut control).await, "create fixture product");
        }
        let SessionAdmission::Created(session) = store.create_session_current(
            NewSession { product: OWNER, request_id: "archive-usage", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else {
            panic!("expected a new observation session");
        };
        let target = ObserveTarget { session_id: &session, agent_id: AGENT };
        let run = "archive-usage";
        let (lease, expected) = open_with_input(&store, &store, target, run, run).await;
        let row = |kind, source_key: &str, content: Value| RunCommitRow {
            kind, source_key: source_key.to_owned(), content: content.as_object().unwrap().clone(),
        };
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "usage": {"prompt_tokens": 32, "completion_tokens": 10},
                "context_archive_seq": 0,
                "message": {"role": "assistant", "content": "done", "tool_calls": []},
            })),
            row(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "run-end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Done"},
            })),
        ];
        let RunCommitOutcome::Committed { version, .. } = store.commit_run(RunCommit {
            product_id: OWNER.product_id, session_id: &session, agent_id: AGENT,
            run_id: run, lease: &lease, expected, rows: &rows,
        }).await.unwrap() else {
            panic!("expected a fresh terminal commit");
        };
        let rev = i64::try_from(version.revision).unwrap();
        let head = i64::try_from(version.journal_seq).unwrap();

        // Give the other product the same local session and agent identifiers.
        sql(query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state,
                         status, folded_through, journal_head, rev, agent_rev, inbox_rev)
                   VALUES (?, ?, ?, 'created', 'idle', ?, ?, ?, ?, 0)")
            .bind(OTHER.product_id).bind(&session).bind(AGENT).bind(head).bind(head)
            .bind(rev).bind(rev).execute(&mut control).await, "seed overlapping foreign session");
        seed_child_compaction(&mut control, OTHER.product_id, &session, head + 2, rev + 1,
            "Foreign archive", "file://fixture-device/foreign/archive.md").await;

        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(OWNER));
        let floor = Some(RevisionFloor::ResumeAfter(rev));
        let foreign_only = store.timeline_changes(auth, target, floor).await.unwrap();
        assert_eq!(foreign_only.agent.context_usage.unwrap().used, Some(42));

        let own_uri = "file://fixture-device/owner/archive.md";
        seed_child_compaction(&mut control, OWNER.product_id, &session, head + 1, rev + 1,
            "Owner archive", own_uri).await;
        let persisted: (Option<i64>, i64) = sql(query_as(
            "SELECT context_used, context_archive_seq FROM view_agent
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(OWNER.product_id).bind(&session).bind(AGENT).fetch_one(&mut control).await,
            "read the original main-agent usage baseline");
        assert_eq!(persisted, (Some(42), 0));

        let mut resumed = store.timeline_changes(auth, target, floor).await.unwrap();
        assert_eq!(resumed.rev, rev + 1);
        assert_eq!(resumed.agent.context_usage.as_ref().unwrap().used, None);
        let context = resumed.agent.take_context_projection().expect("prepare a fresh usage estimate");
        let wire = context.wire_source().expect("the estimate has model request inputs");
        assert_eq!(wire.usage_baseline(), None);
        assert_eq!(wire.compaction_archives.usage_archive_seq, 0);
        assert_eq!(wire.compaction_archives.latest_seq, u64::try_from(head + 1).unwrap());
        let [archive] = wire.compaction_archives.entries.as_slice() else {
            panic!("expected exactly one archive in the usage estimate");
        };
        assert_eq!(archive.archive_name, "Owner archive");
        assert_eq!(archive.archive_uri, own_uri);
    }).await;
}

// Seed committed read projections so the fixture controls otherwise identical
// local identities across products and the exact session order of the archives.
async fn seed_child_compaction(
    control: &mut MySqlConnection,
    product: &str,
    session: &str,
    seq: i64,
    rev: i64,
    name: &str,
    uri: &str,
) {
    sql(query("INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                     definition_name, creation_state, status, run_id, last_outcome,
                     folded_through, rev, agent_rev, inbox_rev, subagent_change_rev)
               VALUES (?, ?, 'child', ?, 'reader', 'created', 'idle', 'child-run', 'completed', ?, ?, ?, 0, ?)")
        .bind(product).bind(session).bind(AGENT).bind(seq).bind(rev).bind(rev).bind(rev)
        .execute(&mut *control).await, "seed committed child identity");
    sql(query("INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx,
                     entry_key, last_seq, rev, run_id, kind, payload)
               VALUES (?, ?, 'child', ?, 0, ?, ?, ?, 'child-run', 'context.compaction', ?)")
        .bind(product).bind(session).bind(seq).bind(format!("card:{seq}")).bind(seq).bind(rev)
        .bind(json!({"outcome": "completed", "archive_name": name, "archive_uri": uri, "occurred_at": 1.0}).to_string())
        .execute(&mut *control).await, "seed a completed child's compaction card");
    sql(query("UPDATE view_agent SET journal_head = ?, rev = ?
               WHERE product_id = ? AND session_id = ? AND agent_id = ?")
        .bind(seq).bind(rev).bind(product).bind(session).bind(AGENT)
        .execute(control).await, "advance the parent revision for the child change");
}

async fn assert_watermark_batch(options: MySqlConnectOptions) {
    use std::{future::poll_fn, task::Poll};

    use anywhere_engine_store::store::observe::ObservationWatermark;

    let budget = Duration::from_secs(10);
    let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, budget)
        .await
        .unwrap();
    reader.initialize_schema().await.unwrap();
    let mut control = MySqlConnection::connect_with(&options).await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    for id in [OWNER.product_id, OTHER.product_id, "disabled-product"] {
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')")
            .bind(id).execute(&mut control).await.unwrap();
    }
    let SessionAdmission::Created(session) = reader
        .create_session_current(
            NewSession {
                product: OWNER,
                request_id: "batch",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new observation session");
    };
    let thread: u64 = query_scalar(
        "SELECT THREAD_ID FROM performance_schema.threads
         WHERE PROCESSLIST_DB = DATABASE() AND PROCESSLIST_ID NOT IN (CONNECTION_ID(), ?)",
    )
    .bind(
        query_scalar::<_, u64>("SELECT CONNECTION_ID()")
            .fetch_one(&mut control)
            .await
            .unwrap(),
    )
    .fetch_one(&mut inspect)
    .await
    .unwrap();
    let before = watermark_executions(&mut inspect, thread).await;
    let expired = ProductSource {
        expires_at: 0.0,
        ..OWNER
    };

    // Hold the one provider connection in an ordinary request, then queue
    // established requests before allowing authorization to read committed state.
    control
        .execute(raw_sql("LOCK TABLES products WRITE, view_agent WRITE"))
        .await
        .unwrap();
    let request_reader = reader.clone();
    let request_session = session.clone();
    let blocker = tokio::spawn(async move {
        request_reader
            .observation_watermark_with_reset(
                ObserveAuthorization::Request(expired),
                ObserveTarget {
                    session_id: &request_session,
                    agent_id: AGENT,
                },
            )
            .await
    });
    tokio::time::timeout(budget, async {
        while !query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM performance_schema.metadata_locks
             WHERE OWNER_THREAD_ID = ? AND OBJECT_SCHEMA = DATABASE()
               AND OBJECT_NAME IN ('products', 'view_agent') AND LOCK_STATUS = 'PENDING')",
        )
        .bind(thread)
        .fetch_one(&mut inspect)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the point query must hold the provider's pool connection");

    let established =
        |product| ObserveAuthorization::Established(ObservationSource::from_authenticated(product));
    let target = ObserveTarget {
        session_id: &session,
        agent_id: AGENT,
    };
    let mut cancelled =
        Box::pin(reader.observation_watermark_with_reset(established(expired), target));
    let requests = [
        (expired, target),
        (
            ProductSource {
                product_auth_version: 2,
                ..expired
            },
            target,
        ),
        (
            ProductSource {
                product_key_version: 2,
                ..expired
            },
            target,
        ),
        (OTHER, target),
        (
            ProductSource {
                product_id: "disabled-product",
                ..expired
            },
            target,
        ),
        (
            ProductSource {
                product_id: "missing-product",
                ..expired
            },
            target,
        ),
        (
            expired,
            ObserveTarget {
                agent_id: "M",
                ..target
            },
        ),
        (expired, target),
    ];
    let mut pending = requests.map(|(product, target)| {
        Box::pin(reader.observation_watermark_with_reset(established(product), target))
    });
    // Cross the 64-request limit while each group is still waiting for the pool.
    let mut extra: Vec<_> = (requests.len()..65)
        .map(|_| Box::pin(reader.observation_watermark_with_reset(established(expired), target)))
        .collect();
    poll_fn(|cx| {
        assert!(cancelled.as_mut().poll(cx).is_pending());
        for request in pending.iter_mut().chain(&mut extra) {
            assert!(request.as_mut().poll(cx).is_pending());
        }
        Poll::Ready(())
    })
    .await;
    drop(cancelled);

    query("UPDATE products SET status = 'disabled' WHERE id = 'disabled-product'")
        .execute(&mut control)
        .await
        .unwrap();
    query("UPDATE view_agent SET rev = 7, timeline_reset_rev = 5 WHERE product_id = ? AND session_id = ? AND agent_id = ?")
        .bind(OWNER.product_id).bind(&session).bind(AGENT).execute(&mut control).await.unwrap();
    control.execute(raw_sql("UNLOCK TABLES")).await.unwrap();

    let [
        current,
        stale_auth,
        stale_key,
        wrong_owner,
        disabled,
        missing,
        wrong_case,
        duplicate,
    ] = pending;
    let expected = ObservationWatermark {
        revision: 7,
        timeline_reset_rev: 5,
    };
    let extra = poll_fn(|cx| {
        extra.retain_mut(|request| match request.as_mut().poll(cx) {
            Poll::Pending => true,
            Poll::Ready(result) => {
                assert_eq!(result.unwrap(), expected);
                false
            }
        });
        if extra.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    let (current, stale_auth, stale_key, wrong_owner, disabled, missing, wrong_case, duplicate, ()) = tokio::join!(
        current,
        stale_auth,
        stale_key,
        wrong_owner,
        disabled,
        missing,
        wrong_case,
        duplicate,
        extra
    );
    assert_eq!(current.unwrap(), expected);
    assert_eq!(duplicate.unwrap(), expected);
    for result in [
        stale_auth,
        stale_key,
        disabled,
        missing,
        blocker.await.unwrap(),
    ] {
        assert!(matches!(
            result,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }
    for result in [wrong_owner, wrong_case] {
        assert!(matches!(
            result,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
    }
    assert_eq!(
        watermark_executions(&mut inspect, thread).await,
        (before.0 + 2, before.1 + 1)
    );

    assert_eq!(
        reader
            .observation_watermark_with_reset(established(expired), target)
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        watermark_executions(&mut inspect, thread).await,
        (before.0 + 2, before.1 + 2)
    );

    // Even with the connection idle, simultaneous checks share the query.
    // A different principal must not inherit the first check's authorization.
    tokio::time::timeout(budget, async {
        loop {
            let idle: bool = query_scalar(
                "SELECT EXISTS(SELECT 1 FROM performance_schema.threads
                 WHERE THREAD_ID = ? AND PROCESSLIST_COMMAND = 'Sleep')",
            ).bind(thread).fetch_one(&mut inspect).await.unwrap();
            if idle { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("connection ready");
    let before_burst = watermark_executions(&mut inspect, thread).await;
    let (good, bad, duplicate) = tokio::join!(
        reader.observation_watermark_with_reset(established(expired), target),
        reader.observation_watermark_with_reset(established(OTHER), target),
        reader.observation_watermark_with_reset(established(expired), target),
    );
    assert_eq!(good.unwrap(), expected);
    assert!(matches!(bad, Err(ObserveError::Store(StoreError::AgentNotFound))));
    assert_eq!(duplicate.unwrap(), expected);
    assert_eq!(watermark_executions(&mut inspect, thread).await, (before_burst.0 + 1, before_burst.1));

    // Hold the first established SQL after dispatch. Later readers must not
    // reuse that result. A cancelled waiter must not split 64 live readers.
    let start = watermark_executions(&mut inspect, thread).await;
    control.execute(raw_sql("LOCK TABLES products WRITE, view_agent WRITE")).await.unwrap();
    let blocked = reader.clone();
    let id = session.clone();
    let active = tokio::spawn(async move {
        blocked.observation_watermark_with_reset(
            established(OWNER), ObserveTarget { session_id: &id, agent_id: AGENT },
        ).await
    });
    tokio::time::timeout(budget, async {
        loop {
            let pending: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM performance_schema.metadata_locks
                 WHERE OWNER_THREAD_ID = ? AND OBJECT_SCHEMA = DATABASE()
                   AND OBJECT_NAME IN ('products', 'view_agent') AND LOCK_STATUS = 'PENDING')",
            ).bind(thread).fetch_one(&mut inspect).await.unwrap();
            if pending { break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("the first SQL must be in flight");
    let check = || Box::pin(reader.observation_watermark_with_reset(established(OWNER), target));
    let mut checks: Vec<_> = (0..63).map(|_| check()).collect();
    let mut removed = check();
    poll_fn(|cx| {
        for request in &mut checks {
            assert!(request.as_mut().poll(cx).is_pending());
        }
        assert!(removed.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }).await;
    drop(removed);
    let mut last = check();
    poll_fn(|cx| {
        assert!(last.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }).await;
    checks.push(last);
    control.execute(raw_sql("UNLOCK TABLES")).await.unwrap();
    assert_eq!(active.await.unwrap().unwrap(), expected);
    for request in checks {
        assert_eq!(request.await.unwrap(), expected);
    }
    assert_eq!(watermark_executions(&mut inspect, thread).await, (start.0 + 1, start.1 + 1),
        "one fresh batch after the in-flight point read, even when the previous tail cancels");
}

// Read actual executions on this provider's only connection, excluding PREPARE.
async fn watermark_executions(inspect: &mut MySqlConnection, thread: u64) -> (u64, u64) {
    query_as(
        "SELECT CAST(COALESCE(SUM(IF(SQL_TEXT LIKE '%JSON_TABLE%', COUNT_EXECUTE, 0)), 0) AS UNSIGNED),
                CAST(COALESCE(SUM(IF(SQL_TEXT LIKE '%JSON_TABLE%', 0, COUNT_EXECUTE)), 0) AS UNSIGNED)
         FROM performance_schema.prepared_statements_instances
         WHERE OWNER_THREAD_ID = ? AND SQL_TEXT LIKE 'SELECT%target.timeline_reset_rev%'",
    )
    .bind(thread)
    .fetch_one(inspect)
    .await
    .unwrap()
}

async fn run_contract(options: MySqlConnectOptions) {
    let capacity = NonZeroU32::new(2).unwrap();
    let budget = Duration::from_secs(10);
    let writer = MysqlProvider::connect(options.clone(), capacity, budget)
        .await
        .unwrap();
    writer.initialize_schema().await.unwrap();
    let reader = MysqlProvider::connect(options.clone(), capacity, budget)
        .await
        .unwrap();
    let mut fixture = sql(
        MySqlConnection::connect_with(&options).await,
        "connect observation control",
    );
    for source in [OWNER, OTHER] {
        sql(query("INSERT INTO products (id,name,public_key_pem,created_at) VALUES (?,?,'fixture','2026-01-01T00:00:00Z')")
            .bind(source.product_id).bind(source.product_id).execute(&mut fixture).await, "create fixture product");
    }
    let source_writer = writer.clone();
    let source_reader = reader.clone();
    let (session, resolved_seq, config_seq, reference_seq, definition_seq) = tokio::spawn(async move {
        Box::pin(tool_sources::assert_tool_source_projection(&source_writer, &source_reader, OWNER)).await
    }).await.unwrap();
    let content: String = sql(
        query_scalar("SELECT content FROM journal WHERE product_id = ? AND session_id = ? AND seq = ?")
            .bind(OWNER.product_id)
            .bind(&session)
            .bind(i64::try_from(resolved_seq).unwrap())
            .fetch_one(&mut fixture)
            .await,
        "read the committed catalogue fact",
    );
    tool_sources::assert_stored_catalogue(&content, config_seq);
    let reference: String = sql(
        query_scalar("SELECT content FROM journal WHERE product_id = ? AND session_id = ? AND seq = ?")
            .bind(OWNER.product_id)
            .bind(&session)
            .bind(i64::try_from(reference_seq).unwrap())
            .fetch_one(&mut fixture)
            .await,
        "read the committed catalogue definition reference",
    );
    tool_sources::assert_stored_definition_reference(&reference, definition_seq);
    observation_watermark::assert_archive_boundary(&writer, &reader, OWNER, OTHER).await;
    context_usage::assert_context_usage(&writer, &reader, OWNER, OTHER).await;
    let metadata = json!({"fixture": "meta\0字"});
    // The session is created the way `POST /sessions/create` does: through
    // the current entry, with a fresh ID the store allocates.
    let SessionAdmission::Created(session_id) = writer
        .create_session_current(
            NewSession {
                product: OWNER,
                request_id: "root",
                main_agent_id: AGENT,
                metadata: metadata.as_object(),
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh session")
    };
    let target = ObserveTarget {
        session_id: &session_id,
        agent_id: AGENT,
    };
    let auth = ObserveAuthorization::Request(OWNER);
    let established =
        ObserveAuthorization::Established(ObservationSource::from_authenticated(OWNER));
    let page = |before| TimelineSelection::Page {
        runs: 1,
        before,
        expand_recent: 0,
    };
    let head_only = JournalWindow {
        limit: 1,
        before_seq: None,
    };

    let initial = reader.timeline_changes(auth, target, None).await.unwrap();
    assert!(initial.entries.is_empty() && initial.inbox.items.is_empty());
    let context_without_config = reader.context_with_wire(OWNER, target).await.unwrap();
    assert_eq!(context_without_config.rev, initial.rev);
    assert!(context_without_config.wire_source().is_none());
    for result in [
        reader.agents(OTHER, &session_id).await.err(),
        reader.context(OTHER, target).await.err(),
        reader.context_with_wire(OTHER, target).await.err(),
        reader.timeline(OTHER, target, page(None)).await.err(),
        reader.journal(OTHER, target, head_only).await.err(),
        reader
            .timeline_changes(ObserveAuthorization::Request(OTHER), target, None)
            .await
            .err(),
        reader
            .observation_watermark(
                auth,
                ObserveTarget {
                    agent_id: "m ",
                    ..target
                },
            )
            .await
            .err(),
    ] {
        assert!(matches!(
            result,
            Some(ObserveError::Store(StoreError::AgentNotFound))
        ));
    }
    assert_eq!(
        statuses(&reader, OTHER, &[session_id.clone(), session_id.clone()]).await,
        [json!({"session_id":session_id, "result":"not_found"})]
    );

    // Verify archive status preserves both owner and the exact NO PAD identity.
    for id in ["Legacy", "legacy "] {
        // The hot main row supplies the identity while its archive gate is present.
        sql(query("INSERT INTO view_agent (session_id,agent_id,product_id,creation_state,status,folded_through,rev,agent_rev,inbox_rev)
                   VALUES (?,'m',?,'created','idle',1,1,0,0)")
            .bind(id).bind(OWNER.product_id).execute(&mut fixture).await, "seed archive identity");
        sql(query("INSERT INTO archive_block (session_id,agent_id,product_id,payload,packed_at) VALUES (?,'m',?,X'01',1)")
            .bind(id).bind(OWNER.product_id).execute(&mut fixture).await, "seed archived fixture");
    }
    let archive_ids = ["Legacy".into(), "legacy ".into(), "legacy".into()];
    let archived = statuses(&reader, OWNER, &archive_ids).await;
    assert_eq!(archived[0]["result"], "ok");
    assert_eq!(archived[0]["lifecycle"], "archived");
    assert_eq!(archived[1]["result"], "ok");
    assert_eq!(archived[1]["lifecycle"], "archived");
    assert_eq!(archived[2]["result"], "not_found");
    assert!(
        statuses(&reader, OTHER, &archive_ids)
            .await
            .iter()
            .all(|status| status["result"] == "not_found")
    );

    let first = finish_run(&writer, &reader, target, FIRST, "input\"one", true).await;
    let second = finish_run(&writer, &reader, target, SECOND, "input-two", false).await;
    sql(
        query("UPDATE view_agent SET timeline_reset_rev = ? WHERE session_id = ? AND agent_id = ?")
            .bind(first)
            .bind(target.session_id)
            .bind(target.agent_id)
            .execute(&mut fixture)
            .await,
        "seed a previous reset watermark",
    );
    observation_watermark::assert_reset_snapshot(
        &reader,
        established,
        target,
        anywhere_engine_store::store::observe::ObservationWatermark {
            revision: second,
            timeline_reset_rev: first,
        },
    )
    .await;
    let newest = reader
        .timeline(OWNER, target, page(None))
        .await
        .unwrap()
        .into_json();
    assert_eq!(newest["rev"], second);
    assert_eq!(newest["runs"][0]["run"]["entry_key"], SECOND);
    assert_eq!(newest["runs"][0]["run"]["payload"]["title"], TITLE);
    assert_eq!(newest["runs"][0]["run"]["payload"]["outcome"], "completed");
    assert_eq!(newest["runs"][0]["items"][1]["payload"]["content"], REPLY);
    assert!(newest.get("agent").is_none());
    let raw_payload: String = sql(
        query_scalar("SELECT payload FROM view_timeline WHERE session_id = ? AND agent_id = ? AND entry_key = ?")
            .bind(&session_id)
            .bind(AGENT)
            .bind(SECOND)
            .fetch_one(&mut fixture)
            .await,
        "read stored run card",
    );
    assert_eq!(
        serde_json::from_str::<Value>(&raw_payload).unwrap()["title"],
        TITLE
    );
    let above_history = TimelineCoordinate::parse("99999999999999999999:0").unwrap();
    assert_eq!(
        reader
            .timeline(OWNER, target, page(Some(above_history)))
            .await
            .unwrap()
            .into_json(),
        newest,
    );
    let before = TimelineCoordinate::parse(newest["before"].as_str().unwrap()).unwrap();
    let older = reader
        .timeline(OWNER, target, page(Some(before)))
        .await
        .unwrap()
        .into_json();
    assert_eq!(older["rev"], second);
    assert_eq!(older["runs"][0]["run"]["entry_key"], FIRST);
    assert_eq!(older["runs"][0]["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        older["runs"][0]["items"][0]["payload"]["request_id"],
        "input\"one"
    );
    assert_eq!(older["agent"]["last_completed"]["run_id"], SECOND);
    assert_eq!(older["agent"]["metadata"], metadata);
    assert!(matches!(
        reader
            .timeline(OWNER, target, TimelineSelection::Run { run_id: "first" })
            .await,
        Err(ObserveError::RunNotFound)
    ));
    let detail = reader
        .timeline(OWNER, target, TimelineSelection::Run { run_id: FIRST })
        .await
        .unwrap()
        .into_json();
    let tool = detail["items"].as_array().unwrap().last().unwrap();
    assert_eq!(tool["kind"], "tool.ended");
    assert_eq!(tool["payload"]["message"]["content"], "tool result\0字");
    assert_eq!(
        tool["replaces"],
        json!(["live:tool_call:call", "live:tool_output:call"])
    );
    assert!(tool["payload"].get("result_seq").is_none());
    assert_eq!(detail["run"]["payload"]["rewind_to_seq"], 0);
    assert_eq!(
        newest["runs"][0]["run"]["payload"]["rewind_to_seq"],
        detail["run"]["last_seq"]
    );

    let since_first = reader
        .timeline_changes(established, target, Some(RevisionFloor::AtLeast(first)))
        .await
        .unwrap()
        .into_docs_json();
    assert_eq!(since_first["rev"], second);
    assert!(since_first["timeline"].as_array().unwrap().contains(tool));
    let published = committed_docs::assert_public_projection(
        &reader,
        established,
        target,
        OWNER.product_id,
        0,
        first,
        PRIVATE,
    )
    .await;
    assert!(published["timeline"].as_array().unwrap().contains(tool));
    let after_first = reader
        .timeline_changes(established, target, Some(RevisionFloor::After(first)))
        .await
        .unwrap()
        .into_docs_json();
    let subsequent = after_first["timeline"].as_array().unwrap();
    assert_eq!(subsequent.len(), 3);
    assert!(subsequent.iter().all(|entry| {
        entry["run_id"] == SECOND
            && entry["rev"]
                .as_i64()
                .is_some_and(|rev| rev > first && rev <= second)
    }));
    let at_terminal = reader
        .timeline_changes(established, target, Some(RevisionFloor::AtLeast(second)))
        .await
        .unwrap();
    assert_eq!(at_terminal.entries.len(), 1);
    assert_eq!(at_terminal.entries[0].entry_key, SECOND);
    let caught_up = reader
        .timeline_changes(established, target, Some(RevisionFloor::After(second)))
        .await
        .unwrap();
    assert_eq!(caught_up.rev, second);
    assert!(caught_up.entries.is_empty());
    assert!(matches!(
        reader
            .timeline_changes(auth, target, Some(RevisionFloor::After(-1)))
            .await,
        Err(ObserveError::InvalidArgument)
    ));

    let ordinary = reader.context(OWNER, target).await.unwrap();
    assert!(ordinary.wire_source().is_none());
    let context = ordinary.into_json(&session_id, AGENT, true);
    assert_eq!(context["rev"], second);
    assert_eq!(context["entries"][0]["content"], BODY);
    let answer = &newest["runs"][0]["items"][1];
    let entry = context["entries"].as_array().unwrap().last().unwrap();
    assert_eq!(entry["content"], REPLY);
    assert_eq!(context["source_anchor"], json!({
        "context_entry_id": entry["id"], "seq": answer["seq"], "idx": answer["idx"],
        "entry_key": answer["entry_key"], "run_id": SECOND,
    }));
    let with_wire = reader.context_with_wire(OWNER, target).await.unwrap();
    let wire = with_wire.wire_source().unwrap();
    assert_eq!(wire.system_prompt(), Some("system\0字"));
    assert_eq!(
        wire.model_options(),
        &json!({
            "id": "fixture-model", "name": "test", "provider": "openai-chat", "temperature": 0.2,
        })
    );
    let mut messages_only = context.clone();
    messages_only.as_object_mut().unwrap().remove("source_anchor");
    assert_eq!(with_wire.into_json(&session_id, AGENT, true), messages_only);
    let head = reader.journal(OWNER, target, head_only).await.unwrap();
    let cursor = head.next_before_seq.unwrap();
    let previous = reader
        .journal(
            OWNER,
            target,
            JournalWindow {
                before_seq: Some(cursor),
                ..head_only
            },
        )
        .await
        .unwrap();
    assert_eq!(previous.items[0].seq, head.items[0].seq - 1);
    let journal = reader
        .journal(
            OWNER,
            target,
            JournalWindow {
                limit: 500,
                before_seq: None,
            },
        )
        .await
        .unwrap()
        .into_json(&session_id, AGENT);
    let status = statuses(&reader, OWNER, std::slice::from_ref(&session_id)).await;
    assert_eq!(status[0]["summary"]["last_completed"]["run_id"], SECOND);
    assert!(status[0]["summary"]["last_activity_at"].is_number());
    for public in [context, journal, since_first, detail] {
        assert!(!public.to_string().contains(PRIVATE));
    }

    let (_lease, running) = open_with_input(&writer, &reader, target, "stopped", "stop-me").await;
    let StopOutcome::Accepted { version, .. } = reader
        .stop_agent(StopAgent {
            product: OWNER,
            session_id: &session_id,
            agent_id: AGENT,
            holder: "observer-fixture-stopper",
        })
        .await
        .unwrap()
    else {
        panic!("stop must close the active Run");
    };
    let stopped = reader
        .timeline_changes(
            established,
            target,
            Some(RevisionFloor::After(running.revision.try_into().unwrap())),
        )
        .await
        .unwrap()
        .into_docs_json();
    assert_eq!(stopped["rev"], version.revision);
    assert_eq!(stopped["agent"]["last_completed"]["run_id"], SECOND);
    assert_eq!(stopped["timeline"].as_array().unwrap().len(), 1);
    let terminal = &stopped["timeline"][0];
    assert_eq!(terminal["entry_key"], "stopped");
    assert_eq!(terminal["payload"]["outcome"], "interrupted");
    assert_eq!(terminal["payload"]["stop_reason"]["kind"], "user_stopped");

    let expired = ProductSource {
        expires_at: 0.0,
        ..OWNER
    };
    assert!(matches!(
        reader
            .timeline_changes(ObserveAuthorization::Request(expired), target, None)
            .await,
        Err(ObserveError::Store(StoreError::UnverifiedProduct))
    ));
    let established =
        ObserveAuthorization::Established(ObservationSource::from_authenticated(expired));
    assert!(
        reader
            .observation_watermark(established, target)
            .await
            .is_ok()
    );
    for statement in [
        "UPDATE products SET product_key_version = 2 WHERE id = ?",
        "UPDATE products SET product_key_version = 1, product_auth_version = 2 WHERE id = ?",
        "UPDATE products SET product_auth_version = 1, status = 'disabled' WHERE id = ?",
        "DELETE FROM products WHERE id = ?",
    ] {
        sql(
            query(statement)
                .bind(OWNER.product_id)
                .execute(&mut fixture)
                .await,
            "revoke fixture authorization",
        );
        assert!(matches!(
            reader.observation_watermark(established, target).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            reader
                .timeline_changes(established, target, Some(RevisionFloor::After(first)))
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            reader.session_status_read(OWNER, &[]).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            reader.context_with_wire(OWNER, target).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }
}

async fn statuses(
    store: &MysqlProvider,
    product: ProductSource<'_>,
    sessions: &[String],
) -> Vec<Value> {
    store
        .session_status_read(product, sessions)
        .await
        .unwrap()
        .into_iter()
        .map(|status| status.into_json())
        .collect()
}

async fn open_with_input(
    writer: &MysqlProvider,
    reader: &MysqlProvider,
    target: ObserveTarget<'_>,
    run: &str,
    request: &str,
) -> (LeaseToken, RunVersion) {
    // The declaration carries the private value in three places, so the public
    // read surface is checked against all of them: the catalogue entry's
    // sealed `api_key` and its `extra_headers`, and a device's `token`.
    let cfg = json!({
        "models": [{
            "id": "fixture-model", "name": "test", "provider": "openai-chat", "temperature": 0.2,
            "base_url": "https://fixture.invalid",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": PRIVATE}},
            "extra_headers": {"X-Fixture": PRIVATE},
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "system_prompt": "system\0字",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
        "devices": {"list": [
            {"id": "dev-http", "type": "http", "root": "/tmp", "base_url": "https://device.invalid",
                "token": {"$secret": {"kid":"fixture", "nonce":"AAAAAAAAAAAAAAAA", "ct":PRIVATE}}},
        ]},
    });
    let session = target.session_id;
    // The public entry addresses the session: the main agent is located inside
    // the write transaction.
    let (located, scheduled) = writer
        .submit_pending_message(PreparedUserMessage {
            product: OWNER,
            session_id: session,
            agent_id: "",
            request_id: request,
            body: BODY,
            title: Some(TITLE),
            config: cfg.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(located, AGENT, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input is a new delivery, got {:?}",
        scheduled.admission
    );
    let auth = ObserveAuthorization::Request(OWNER);
    let pending = reader.timeline_changes(auth, target, None).await.unwrap();
    assert_eq!(pending.inbox.items.len(), 1);
    assert_eq!(pending.inbox.items[0].content, BODY);
    assert_eq!(pending.inbox.items[0].title, TITLE);
    let lease = writer
        .acquire_lease(session, AGENT, "observer-fixture-writer")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = writer
        .open_run(session, AGENT, run, &lease)
        .await
        .unwrap()
        .unwrap();
    let after_intake = reader
        .timeline_changes(auth, target, Some(RevisionFloor::After(pending.rev)))
        .await
        .unwrap();
    assert!(after_intake.inbox.items.is_empty());
    assert_eq!(after_intake.entries.len(), 2);
    (lease, opened.snapshot.version)
}

async fn finish_run(
    writer: &MysqlProvider,
    reader: &MysqlProvider,
    target: ObserveTarget<'_>,
    run: &str,
    request: &str,
    tool: bool,
) -> i64 {
    let (lease, mut expected) = open_with_input(writer, reader, target, run, request).await;
    let calls = if tool {
        json!([{"id":"call","name":"Read","arguments":{}}])
    } else {
        json!([])
    };
    let fact = |kind, label, content: Value| RunCommitRow {
        kind,
        source_key: format!("{run}:{label}"),
        content: content.as_object().unwrap().clone(),
    };
    let opening = [
        fact(RunRowKind::StepStarted, "step", json!({})),
        fact(
            RunRowKind::ModelCall,
            "model",
            json!({"outcome":"completed","attempts":1,"retries":[],
            "message":{"role":"assistant","content":REPLY,"tool_calls":calls,"continuation":{"encrypted_content":PRIVATE}}}),
        ),
    ];
    let mut ending = Vec::new();
    if tool {
        ending.push(fact(
            RunRowKind::ToolDispatched,
            "dispatch",
            json!({"call_id":"call","arguments":{},"allow_basis":{"kind":"fixture"}}),
        ));
        ending.push(fact(RunRowKind::ToolEnded, "tool", json!({"call_id":"call","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"call","tool_name":"Read","content":"tool result\0字"}})));
    }
    ending.extend([
        fact(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        fact(RunRowKind::RunEnded, "end", json!({"outcome":"completed","stop_reason":{"kind":"model_completed","text":"Complete"}})),
    ]);
    for rows in [opening.as_slice(), ending.as_slice()] {
        let RunCommitOutcome::Committed { version, .. } = writer
            .commit_run(RunCommit {
                product_id: OWNER.product_id,
                session_id: target.session_id,
                agent_id: AGENT,
                run_id: run,
                lease: &lease,
                expected,
                rows,
            })
            .await
            .unwrap()
        else {
            panic!("fresh commit")
        };
        expected = version;
    }
    expected.revision.try_into().unwrap()
}

fn sql<T>(result: Result<T, Error>, action: &str) -> T {
    result.unwrap_or_else(|error| {
        let code = error.as_database_error().and_then(|error| error.code());
        panic!("{action}: {}", code.as_deref().unwrap_or("driver error"));
    })
}
