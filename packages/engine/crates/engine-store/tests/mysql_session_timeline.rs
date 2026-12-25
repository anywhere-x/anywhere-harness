#![cfg(feature = "database-contract-tests")]
// @proves SK-09 SV-01 SV-03 SV-12 AR-03 AR-04

//! The next-generation timeline read (`POST /sessions/timeline/read`,
//! `observation.md` § 时间线) and the session watermark that opens the
//! subscription (`POST /sessions/updates/subscribe`) on MySQL. Both are read
//! through the same authorized consistent snapshot as every other observation:
//! the committed state, the queue, the open waits, the observation position and
//! the formal items of one opening page all come from one InnoDB image.
//!
//! Mirrors the SQLite case
//! `session_timeline_opens_on_the_owner_snapshot_and_pages_by_item` and adds
//! the facts the contract states that the SQLite case does not: a history-only
//! page carries no opening, the opening's snapshot/activity follow the main
//! row, a queued input is in `queued_inputs` and does not make the session
//! `running`, an open approval is in `pending_blocks`, and the archive gate
//! shadows the hot row for both reads.

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ApprovalReviewer, ApprovedAction, ArchiveSession, ArchiveStore,
        ArchiveTarget, BlockRun, BlockStart, BlockingStore, CreateSessionWithBackground,
        CreationBackground, LeaseStore, LeaseToken, MessageAdmission, NewSession,
        OpenedRunKind, PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
        OutputMaskFactory, ScheduledAdmissionStore, SessionAdmission, StoreError,
        ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect,
        DeliveryKind, RunWriteGuard, SuspendOutcome, ToolDelivery, ToolDeliveryAction, delivery_id_for,
        observe::{
            ObservationWatermark, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget, OutputMask,
            RevisionFloor, SessionHistoryCursor, SessionHistoryRead, SessionObservationTarget, Timeline,
            TimelineCoordinate, TimelineEntry,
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

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "timeline-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource {
    product_id: "timeline-other",
    ..PRODUCT
};
const MAIN: &str = "custom-main";
const RUN: &str = "timeline-run";
const BUDGET: Duration = Duration::from_secs(10);

/// A complete next-generation declaration: the policy names the one catalogue
/// entry, and `agent.context` declares the window the agent document reads.
/// A session's first product input is the one that declares its configuration.
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture-model", "name": "test", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
            "context": {"window": 100, "trigger_ratio": 0.8},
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
        let writer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        writer.initialize_schema().await.unwrap();
        let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        for product in [PRODUCT, OTHER] {
            query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01')")
                .bind(product.product_id).execute(&mut inspect).await.unwrap();
        }
        let metadata = json!({"source": "new-chat"});
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = writer
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create-timeline",
                    main_agent_id: MAIN,
                    metadata: metadata.as_object(),
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a fresh session")
        };
        Self {
            session,
            reader,
            writer,
            inspect,
        }
    }

    /// Queue one input through the current entry. The public entry addresses
    /// the session: the main agent is located inside the write transaction.
    async fn send(&self, request_id: &str) {
        let config = declaration();
        let (located, scheduled) = self
            .writer
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body: request_id,
                title: None,
                config: &config,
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
        self.writer
            .acquire_lease(&self.session, MAIN, "timeline-worker")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    /// Open the Run and commit the step that proposes no tool call: the agent
    /// is `running` from here until its terminal commits.
    async fn start(&self, call: Option<&str>) -> (LeaseToken, RunVersion) {
        let lease = self.lease().await;
        let run = self
            .writer
            .open_run(&self.session, MAIN, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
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

    async fn append(
        &self,
        lease: &LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self
            .writer
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &self.session,
                agent_id: MAIN,
                run_id: RUN,
                lease,
                expected,
                rows,
            })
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

    fn archive_request(&self) -> ArchiveSession<'_> {
        ArchiveSession {
            target: ArchiveTarget {
                product: PRODUCT,
                session_id: &self.session,
            },
            close_active: false,
            retention_seconds: 3600.0,
            holder: "timeline-archiver",
        }
    }
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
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

/// The items of one page in their public session shape. The page is consumed:
/// `TimelineEntry` projects itself by value.
fn items(page: anywhere_engine_store::store::observe::SessionTimelinePage) -> Vec<Value> {
    page.items
        .into_iter()
        .map(TimelineEntry::into_session_item)
        .collect()
}

/// The public `item_id`s of a page (`entry_key`), read without consuming it.
fn item_ids(page: &anywhere_engine_store::store::observe::SessionTimelinePage) -> Vec<String> {
    page.items
        .iter()
        .map(|entry| entry.entry_key.clone())
        .collect()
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
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_timeline_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let options = options.database(&database);
    let run = tokio::spawn(async move { test(Fixture::new(options).await).await }).await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    run.unwrap();
}

#[tokio::test]
async fn mysql_session_observation_isolates_targets_and_history_generations() {
    with_mysql(async |mut fixture| {
        for (product, agent, parent, state, status, run, title, rev) in [
            (PRODUCT, "left", Some(MAIN), "created", "running", Some("left-run"), "Left", 9),
            (PRODUCT, "right", Some(MAIN), "created", "idle", None, "Right", 12),
            (PRODUCT, "waiting", Some(MAIN), "dispatched", "idle", None, "Waiting", 13),
            (OTHER, MAIN, None, "created", "idle", None, "Other main", 1),
            (OTHER, "left", Some(MAIN), "created", "idle", None, "Other left", 5),
        ] {
            query("INSERT INTO view_agent (
                        product_id, session_id, agent_id, parent_agent_id, definition_name, creation_state,
                        status, run_id, last_title, folded_through, rev, agent_rev, inbox_rev
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)")
                .bind(product.product_id).bind(&fixture.session).bind(agent).bind(parent)
                .bind(parent.map(|_| "worker"))
                .bind(state).bind(status).bind(run).bind(title).bind(rev).bind(rev).bind(rev)
                .execute(&mut fixture.inspect).await.unwrap();
        }
        for (product, agent, seq, run, kind, key) in [
            (PRODUCT, "left", 6, "left-older", "run", "left-older"),
            (PRODUCT, "right", 9, "right-older", "run", "right-older"),
            (PRODUCT, "left", 7, "left-run", "run", "left-run"),
            (PRODUCT, "left", 8, "left-run", "model.call.content", "left-card"),
            (PRODUCT, "right", 10, "right-run", "run", "right-run"),
            (PRODUCT, "right", 11, "right-run", "model.call.content", "right-card"),
            (OTHER, "left", 4, "other-run", "model.call.content", "other-left-card"),
        ] {
            let mut payload = json!({"title": key, "content": key});
            if kind == "run" && run != "left-run" {
                payload["outcome"] = json!("completed");
            }
            query("INSERT INTO view_timeline (
                        product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, payload
                   ) VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?)")
                .bind(product.product_id).bind(&fixture.session).bind(agent).bind(seq)
                .bind(key).bind(seq).bind(seq).bind((run != "other-run").then_some(run)).bind(kind)
                .bind(payload.to_string())
                .execute(&mut fixture.inspect).await.unwrap();
        }

        let target = |agent_id| SessionObservationTarget { session_id: &fixture.session, agent_id };
        let history = async |product, agent_id, before| {
            fixture.reader.session_observation_history(product, target(agent_id), 1, 0, before).await
        };
        for agent_id in [None, Some(MAIN)] {
            let SessionHistoryRead::Page { page, target_agent_id, .. } = history(PRODUCT, agent_id, None).await.unwrap()
            else { panic!("expected main opening") };
            let snapshot = page.opening.unwrap().into_snapshot(&fixture.session);
            assert_eq!(target_agent_id, MAIN);
            assert_eq!(snapshot["activity"], "idle");
            assert_eq!(snapshot["metadata"], json!({"source": "new-chat"}));
            assert_eq!(snapshot["subagents"].as_array().unwrap().len(), 3);
        }
        let mut cursors = Vec::new();
        for (agent, card, title, activity) in [
            ("left", "left-card", "Left", "running"),
            ("right", "right-card", "Right", "idle"),
        ] {
            let SessionHistoryRead::Page { page, target_agent_id, watermark } =
                history(PRODUCT, Some(agent), None).await.unwrap()
            else { panic!("expected child opening") };
            let opening = page.opening.unwrap();
            assert_eq!(opening.watermark, watermark);
            let snapshot = opening.into_snapshot(&fixture.session);
            assert_eq!(target_agent_id, agent);
            assert_eq!(snapshot["main_agent_id"], MAIN);
            assert_eq!(snapshot["agent_id"], agent);
            assert_eq!(snapshot["metadata"], json!({"source": "new-chat"}));
            assert_eq!(snapshot["agents"][0]["last_title"], title);
            assert_eq!(snapshot["activity"], activity);
            assert_eq!(snapshot["subagents"], json!([]));
            assert_eq!(page.items[1].entry_key, card);
            let auth = ObserveAuthorization::Request(PRODUCT);
            let (recovered_snapshot, recovered_items) = fixture.reader.timeline_changes(
                auth,
                ObserveTarget { session_id: &fixture.session, agent_id: agent },
                Some(RevisionFloor::After(0)),
            ).await.unwrap().into_session_update(&fixture.session);
            assert_eq!(recovered_snapshot, snapshot);
            assert_eq!(recovered_items.last().unwrap()["item_id"], card);
            assert_eq!(
                fixture.reader.session_observation_watermark(auth, target(Some(agent))).await.unwrap(),
                (target_agent_id, watermark)
            );
            cursors.push(SessionHistoryCursor {
                agent_id: agent, timeline_reset_rev: watermark.timeline_reset_rev, before: page.before.unwrap(),
            });
        }
        let left_before = Some(cursors[0]);
        let right_before = Some(cursors[1]);
        let SessionHistoryRead::Page { page: expanded, .. } =
            fixture.reader.session_observation_history(PRODUCT, target(Some("right")), 2, 2, None).await.unwrap()
        else { panic!("expected preloaded opening") };
        assert_eq!(expanded.complete_run_ids, ["right-older", "right-run"]);
        assert!(expanded.before.is_none());
        assert_eq!(expanded.items.len(), 3);
        let SessionHistoryRead::Page { page, .. } = history(OTHER, Some("left"), None).await.unwrap()
        else { panic!("expected other product opening") };
        assert_eq!(page.items[0].entry_key, "other-left-card");
        assert_eq!(page.opening.unwrap().into_snapshot(&fixture.session)["metadata"], Value::Null);
        assert!(matches!(history(PRODUCT, Some("right"), left_before).await, Err(ObserveError::InvalidArgument)));
        assert!(matches!(history(PRODUCT, Some("waiting"), None).await, Err(ObserveError::Store(StoreError::AgentNotFound))));
        let SessionHistoryRead::Page { page, .. } = history(PRODUCT, Some("left"), left_before).await.unwrap()
        else { panic!("expected child history") };
        assert!(page.opening.is_none() && page.before.is_none());
        assert_eq!(page.items[0].entry_key, "left-older");

        let detail = |agent_id| fixture.reader.session_observation_run(PRODUCT, target(agent_id), "left-run");
        let Timeline::Run { run, items, .. } = detail(Some("left")).await.unwrap()
        else { panic!("expected Run detail") };
        assert_eq!(run.entry_key, "left-run");
        assert_eq!(items[0].entry_key, "left-card");
        assert!(matches!(detail(Some("right")).await, Err(ObserveError::RunNotFound)));

        query("UPDATE view_agent SET rev = 14, timeline_reset_rev = 14 WHERE product_id = ? AND session_id = ? AND agent_id = 'left'")
            .bind(PRODUCT.product_id).bind(&fixture.session).execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(history(PRODUCT, Some("left"), left_before).await.unwrap(), SessionHistoryRead::Reset));
        let SessionHistoryRead::Page { page, .. } = history(PRODUCT, Some("right"), right_before).await.unwrap()
        else { panic!("expected unchanged sibling history") };
        assert_eq!(page.items[0].entry_key, "right-older");
        query("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at) VALUES (?, ?, ?, 1)")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(detail(Some("left")).await, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(history(OTHER, Some("left"), None).await.is_ok());
        query("UPDATE products SET product_auth_version = 2 WHERE id = ?")
            .bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(detail(Some("left")).await, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
    }).await;
}

// A fresh session opens on `active`/`idle` with the main id echoed verbatim, an
// empty queue, no items and `before: null`; the watermark names the same main
// agent and the same revision from the same snapshot. The bound and the
// identifier check are the ones the other session reads apply.
// @proves SK-09 SV-01
#[tokio::test]
async fn mysql_session_timeline_opens_a_fresh_session_with_its_watermark() {
    with_mysql(async |fixture| {
        let page = fixture
            .reader
            .session_timeline(PRODUCT, &fixture.session, 20, None)
            .await
            .unwrap();
        let opening = page.opening.expect("the first page carries the opening");
        let opening_watermark = opening.watermark;
        let snapshot = opening.into_snapshot(&fixture.session);
        // A fresh session has no effective configuration yet: the contract
        // says the agent entry *may* carry `model_id` / `thinking_level` /
        // `config_request_id`, and they appear once an input is read in (the
        // queue and running cases below). `metadata` is the creation's.
        assert_eq!(
            snapshot,
            json!({
                "session_id": fixture.session,
                "lifecycle": "active",
                "activity": "idle",
                "main_agent_id": MAIN,
                "agent_id": MAIN,
                "rev": opening_watermark.revision,
                "metadata": {"source": "new-chat"},
                "agents": [{"agent_id": MAIN, "rev": 1, "status": "idle", "suspended": false, "stage": null,
                            "tool_sources": [], "inherited_subagents": [], "context_usage": null}],
                "subagents": [],
                "subagents_rev": 0,
                "queued_inputs": [],
                "pending_blocks": [],
                "status_summary": {
                    "rev": opening_watermark.revision,
                    "agent_rev": 1,
                    "working": false,
                    "last_completed": null,
                    "last_outcome": null,
                    "last_activity_at": null,
                    "attention": [],
                },
            })
        );
        assert!(page.items.is_empty() && page.before.is_none());
        let (agent_id, watermark) = fixture
            .reader
            .session_watermark(ObserveAuthorization::Request(PRODUCT), &fixture.session)
            .await
            .unwrap();
        assert_eq!(agent_id, MAIN);
        assert_eq!(watermark, opening_watermark);
        assert_eq!(watermark.timeline_reset_rev, 0);

        // The request bound and the identifier check are the other reads'.
        for invalid in [String::new(), "a\u{0}b".to_owned()] {
            assert!(matches!(
                fixture
                    .reader
                    .session_timeline(PRODUCT, &invalid, 1, None)
                    .await,
                Err(ObserveError::InvalidArgument)
            ));
            assert!(matches!(
                fixture
                    .reader
                    .session_watermark(ObserveAuthorization::Request(PRODUCT), &invalid)
                    .await,
                Err(ObserveError::InvalidArgument)
            ));
        }
        for limit in [0, 101] {
            assert!(matches!(
                fixture
                    .reader
                    .session_timeline(PRODUCT, &fixture.session, limit, None)
                    .await,
                Err(ObserveError::InvalidArgument)
            ));
        }
        assert!(matches!(
            fixture
                .reader
                .session_timeline(PRODUCT, "missing", 1, None)
                .await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
        assert!(matches!(
            fixture
                .reader
                .session_watermark(ObserveAuthorization::Request(PRODUCT), "missing")
                .await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
        // A blank of spaces is a valid, merely unknown id.
        assert!(matches!(
            fixture
                .reader
                .session_timeline(PRODUCT, "  ", 1, None)
                .await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
    })
    .await;
}

// The opening and the watermark are read on the owner's snapshot: a product
// that does not own the session, or whose credential is no longer current,
// gets `not_found` / refused, never the session.
// @proves SK-09 SV-03
#[tokio::test]
async fn mysql_session_timeline_and_watermark_are_authorized_with_the_owner() {
    with_mysql(async |mut fixture| {
        for result in [
            fixture
                .reader
                .session_timeline(OTHER, &fixture.session, 1, None)
                .await
                .err(),
            fixture
                .reader
                .session_watermark(ObserveAuthorization::Request(OTHER), &fixture.session)
                .await
                .err(),
        ] {
            assert!(
                matches!(result, Some(ObserveError::Store(StoreError::AgentNotFound))),
                "{result:?}"
            );
        }
        let stale = ProductSource {
            product_key_version: 2,
            ..PRODUCT
        };
        assert!(matches!(
            fixture
                .reader
                .session_timeline(stale, &fixture.session, 1, None)
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            fixture
                .reader
                .session_watermark(ObserveAuthorization::Request(stale), &fixture.session)
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        let expired = ProductSource {
            expires_at: 0.0,
            ..PRODUCT
        };
        assert!(matches!(
            fixture
                .reader
                .session_timeline(expired, &fixture.session, 1, None)
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        fixture
            .execute(&format!(
                "UPDATE products SET status = 'disabled' WHERE id = '{}'",
                PRODUCT.product_id
            ))
            .await;
        assert!(matches!(
            fixture
                .reader
                .session_timeline(PRODUCT, &fixture.session, 1, None)
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            fixture
                .reader
                .session_watermark(ObserveAuthorization::Request(PRODUCT), &fixture.session)
                .await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    })
    .await;
}

// The queue is part of the opening: a pending input is in `queued_inputs` with
// its request id, and does not make the session `running` (activity follows
// the Session's own Runs). The watermark advances with the queue.
// @proves SV-01
#[tokio::test]
async fn mysql_session_timeline_shows_the_queue_without_running() {
    with_mysql(async |fixture| {
        let before = fixture
            .reader
            .session_timeline(PRODUCT, &fixture.session, 20, None)
            .await
            .unwrap();
        let before = before.opening.unwrap();
        fixture.send("queued-one").await;
        let page = fixture
            .reader
            .session_timeline(PRODUCT, &fixture.session, 20, None)
            .await
            .unwrap();
        let opening = page.opening.unwrap();
        let (watermark, inbox_rev) = (opening.watermark, opening.inbox.rev);
        let snapshot = opening.into_snapshot(&fixture.session);
        assert_eq!(snapshot["activity"], "idle");
        assert_eq!(snapshot["agents"][0]["status"], "idle");
        let queued = snapshot["queued_inputs"].as_array().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0]["request_id"], "queued-one");
        assert_eq!(queued[0]["content"], "queued-one");
        assert!(page.items.is_empty());
        assert!(watermark.revision > before.watermark.revision);
        assert!(inbox_rev > before.inbox.rev);
    })
    .await;
}

// A Run is running from its first committed step until its terminal; the
// opening shows the active `run_id` only while it runs, the formal items are
// the flat `(seq, idx)` list with `rev` = the last fact sequence, and the
// watermark keeps pace with the commits.
// @proves SV-01 SK-09
#[tokio::test]
async fn mysql_session_timeline_shows_running_items_and_terminal_state() {
    with_mysql(async |fixture| {
        fixture.send("run-input").await;
        let (lease, version) = fixture.start(None).await;
        let running = fixture.reader.session_timeline(PRODUCT, &fixture.session, 20, None).await.unwrap();
        let (_, messages) = fixture.reader.search_messages(PRODUCT, &fixture.session,
            TimelineCoordinate { seq: i64::MAX, idx: i64::MAX }, 32).await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].run_id.as_deref(), Some(RUN));
        let mut running = running;
        let opening = running.opening.take().unwrap();
        let queued_empty = opening.inbox.items.is_empty();
        let agent_rev = opening.agent.summary.rev;
        let snapshot = opening.into_snapshot(&fixture.session);
        assert_eq!(snapshot["activity"], "running");
        // The configuration took effect when the input was read in: the
        // snapshot echoes the selected `model_id` and the `config_request_id`
        // of the input that last changed it (`p0-first-message-observation`).
        // The echoed `model` is the catalogue entry the policy selected, with
        // the catalogue's protocol id (`openai-chat`, hyphenated).
        assert_eq!(snapshot["agents"][0], json!({
            "agent_id": MAIN, "rev": agent_rev, "status": "running", "run_id": RUN, "model_id": "fixture-model",
            "last_title": "run-input",
            "suspended": false, "stage": null, "tool_sources": [], "inherited_subagents": [],
            "model": {"id":"fixture-model", "name":"test", "provider":"openai-chat"},
            "config_request_id": "run-input", "context_usage": {
                "used": null, "window": 100, "compact_at": 80, "basis": "estimate",
                "complete": false, "reason": "projection_unavailable"
            }
        }));
        assert!(queued_empty, "the input was read into the Run: the queue is empty");
        let public = items(running);
        assert!(!public.is_empty());
        assert!(public.iter().all(|item| item["item_id"].as_str().is_some_and(|id| id.starts_with("card:") || id == RUN)));
        assert!(public.iter().any(|item| item["kind"] == "run" && item["run_id"] == RUN));
        assert!(public.iter().any(|item| item["kind"] == "input" && item["request_id"] == "run-input" && item["run_id"] == RUN));
        for pair in public.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            assert!(
                a["rev"].as_i64().unwrap() <= b["rev"].as_i64().unwrap(),
                "items are oldest first: {a} then {b}"
            );
        }
        for item in &public {
            assert!(item["rev"].as_i64().unwrap() >= 1, "rev is a journal seq: {item}");
            assert_eq!(item["agent_id"], MAIN);
        }
        let ended = fixture
            .append(&lease, version, &[
                row(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
                row(RunRowKind::RunEnded, "end", json!({"outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"}})),
            ])
            .await;
        let idle = fixture.reader.session_timeline(PRODUCT, &fixture.session, 20, None).await.unwrap();
        let mut idle = idle;
        let opening = idle.opening.take().unwrap();
        let idle_watermark = opening.watermark;
        let snapshot = opening.into_snapshot(&fixture.session);
        assert_eq!(snapshot["activity"], "idle");
        assert!(snapshot["agents"][0].get("run_id").is_none(), "an idle agent carries no run_id");
        assert_eq!(idle_watermark.revision, i64::try_from(ended.revision).unwrap());
        let (_, watermark) = fixture.reader.session_watermark(ObserveAuthorization::Request(PRODUCT), &fixture.session).await.unwrap();
        assert_eq!(watermark.revision, i64::try_from(ended.revision).unwrap());
        // The terminal Run item stays in the history with its outcome.
        let terminal = items(idle).into_iter().find(|item| item["item_id"] == RUN).expect("the run card is in the history");
        assert_eq!(terminal["kind"], "run");
        assert_eq!(terminal["outcome"], "completed");
    })
    .await;
}

#[tokio::test]
async fn mysql_timeline_single_card_update_examines_one_row() {
    with_mysql(async |mut fixture| {
        fixture.send("long-timeline").await;
        let lease = fixture.lease().await;
        let opened = fixture.writer.open_run(&fixture.session, MAIN, RUN, &lease)
            .await.unwrap().unwrap();
        let calls: Vec<_> = (0..256)
            .map(|i| json!({"id": format!("call-{i}"), "name": "Read", "arguments": {"path": "original"}}))
            .collect();
        let version = fixture.append(&lease, opened.snapshot.version, &[
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": calls},
            })),
        ]).await;
        let key = "tool:call-255";
        let card_sql =
            "SELECT seq, idx, last_seq, payload FROM view_timeline WHERE entry_key = ?";
        let before: (i64, i64, i64, String) = query_as(card_sql).bind(key)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let dispatch = [row(RunRowKind::ToolDispatched, "dispatch", json!({
            "call_id": "call-255", "arguments": {"path": "actual"}, "allow_basis": {},
        }))];
        let request = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: MAIN,
            run_id: RUN,
            lease: &lease,
            expected: version,
            rows: &dispatch,
        };
        let RunCommitOutcome::Committed { version: committed, .. } =
            fixture.writer.commit_run(request).await.unwrap()
        else {
            panic!("the dispatch must commit");
        };
        let (executions, examined): (i64, i64) = query_as(
            "SELECT CAST(COALESCE(SUM(p.COUNT_EXECUTE), 0) AS SIGNED),
                    CAST(COALESCE(SUM(p.SUM_ROWS_EXAMINED), 0) AS SIGNED)
             FROM performance_schema.prepared_statements_instances p
             JOIN performance_schema.threads t ON t.THREAD_ID = p.OWNER_THREAD_ID
             WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
               AND p.SQL_TEXT LIKE 'UPDATE %view_timeline %'",
        ).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(executions, 1);
        assert_eq!(examined, 1, "a single-card write must examine one row");

        let after: (i64, i64, i64, String) = query_as(card_sql).bind(key)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!((after.0, after.1), (before.0, before.1));
        assert_eq!(u64::try_from(after.2).unwrap(), committed.journal_seq);
        let payload: Value = serde_json::from_str(&after.3).unwrap();
        assert_eq!(payload["arguments"]["path"], "actual");
        assert!(matches!(
            fixture.writer.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == committed
        ));
        let replayed: (i64, i64, i64, String) = query_as(card_sql).bind(key)
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(replayed, after);
    }).await;
}

// @proves C-02 CF-30 V-03
#[tokio::test]
async fn mysql_timeline_multi_card_updates_share_one_prepared_statement() {
    with_mysql(async |mut fixture| {
        fixture.writer = fixture.writer.with_output_mask_factory(OutputMaskFactory::new(|_| {
            Some(OutputMask::new(|text| text.replace("synthetic-marker", "[hidden]")))
        }));
        fixture.send("batch-timeline").await;
        let lease = fixture.lease().await;
        let opened = fixture.writer.open_run(&fixture.session, MAIN, RUN, &lease)
            .await.unwrap().unwrap();
        let ids = ["A", "a ", "c", "d", "e"];
        let calls: Vec<_> = ids.iter()
            .map(|id| json!({"id": id, "name": "Read", "arguments": {"path": "original"}}))
            .collect();
        let mut version = fixture.append(&lease, opened.snapshot.version, &[
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": calls},
            })),
        ]).await;
        for group in [&ids[..2], &ids[2..]] {
            let dispatches: Vec<_> = group.iter().map(|id| row(
                RunRowKind::ToolDispatched, &format!("dispatch-{id}"), json!({
                    "call_id": id, "arguments": {"path": "新 \"synthetic-marker\"\\\n🧪"}, "allow_basis": {},
                }),
            )).collect();
            version = fixture.append(&lease, version, &dispatches).await;
        }
        let (prepared, executions): (i64, i64) = query_as(
            "SELECT COUNT(*), CAST(COALESCE(SUM(p.COUNT_EXECUTE), 0) AS SIGNED)
             FROM performance_schema.prepared_statements_instances p
             JOIN performance_schema.threads t ON t.THREAD_ID = p.OWNER_THREAD_ID
             WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
               AND p.SQL_TEXT LIKE 'UPDATE %view_timeline %' AND p.COUNT_EXECUTE > 0",
        ).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(executions, 2);
        assert_eq!(prepared, 1, "both batch sizes must reuse a single server-side prepare");
        let dispatches: Vec<(i64, String)> = query_as(
            "SELECT seq, payload FROM view_timeline WHERE kind = 'tool.dispatched' ORDER BY seq, idx",
        ).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(dispatches.len(), ids.len());
        for ((seq, payload), id) in dispatches.iter().zip(ids) {
            assert_eq!(u64::try_from(*seq).unwrap(), opened.snapshot.version.journal_seq + 2);
            let payload: Value = serde_json::from_str(payload).unwrap();
            assert_eq!(payload["call_id"], id);
            assert_eq!(payload["arguments"]["path"], "新 \"[hidden]\"\\\n🧪");
        }
        let mut close: Vec<_> = ids.iter().map(|id| row(
            RunRowKind::ToolEnded, &format!("result-{id}"), json!({
                "call_id": id, "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": id, "content": "result"},
            }),
        )).collect();
        close.extend([
            row(RunRowKind::StepEnded, "step-ended", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "run-ended", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
            })),
        ]);
        fixture.append(&lease, version, &close).await;
        let cards_sql =
            "SELECT seq, idx, last_seq, payload, ended_at, completed FROM view_timeline ORDER BY seq, idx";
        type Card = (i64, i64, i64, String, Option<f64>, bool);
        let committed: Vec<Card> = query_as(cards_sql).fetch_all(&mut fixture.inspect).await.unwrap();
        fixture.writer.archive_current(fixture.archive_request(), "archive-batch").await.unwrap();
        fixture.writer.restore_current(ArchiveTarget {
            product: PRODUCT,
            session_id: &fixture.session,
        }, "restore-batch").await.unwrap();
        let rebuilt: Vec<Card> = query_as(cards_sql).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(rebuilt, committed, "journal rebuild must preserve card coordinates and bytes");
    }).await;
}

// @proves SV-10 CF-30 V-03
#[tokio::test]
async fn mysql_subagent_detail_sources_batch_by_checkpoint() {
    with_mysql(async |mut fixture| {
        let count_sql =
            "SELECT CAST(COALESCE(SUM(p.COUNT_EXECUTE), 0) AS SIGNED)
             FROM performance_schema.prepared_statements_instances p
             JOIN performance_schema.threads t ON t.THREAD_ID = p.OWNER_THREAD_ID
             WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
               AND p.SQL_TEXT LIKE 'INSERT INTO view_subagent_detail_source%'";
        let mut config = declaration();
        config.insert("subagents".into(), json!([{"name": "reader", "description": "fixture child"}]));
        fixture.writer.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &fixture.session, agent_id: "",
            request_id: "subagent-detail", body: "dispatch the child", title: None, config: &config, metadata: None,
        }).await.unwrap();
        let parent_lease = fixture.lease().await;
        let parent = fixture.writer.open_run(&fixture.session, MAIN, RUN, &parent_lease)
            .await.unwrap().unwrap();
        let main_before: i64 = query_scalar(count_sql).fetch_one(&mut fixture.inspect).await.unwrap();
        let parent_version = fixture.append(&parent_lease, parent.snapshot.version, &[
            row(RunRowKind::StepStarted, "parent-step", json!({})),
            row(RunRowKind::ModelCall, "parent-model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "child-call", "name": "DispatchSubagent", "arguments": {}}
                ]},
            })),
        ]).await;
        let dispatch = [row(RunRowKind::ToolDispatched, "parent-dispatch", json!({
            "call_id": "child-call", "arguments": {}, "allow_basis": {},
        }))];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(), title: None, task: "read both files".into(),
            agent_name: None,
            config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
        });
        let RunCommitOutcome::Committed { version, .. } = fixture.writer.commit_run_with_delivery(
            RunCommit { product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: MAIN,
                run_id: RUN, lease: &parent_lease, expected: parent_version, rows: &dispatch },
            ToolDelivery { dispatch_source_key: &dispatch[0].source_key, action: &action },
            RunWriteGuard::unrestricted(),
        ).await.unwrap() else { panic!("dispatch must commit") };
        let main_after: i64 = query_scalar(count_sql).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(main_after, main_before, "main checkpoints skip detail INSERTs");
        let id = delivery_id_for(&fixture.session, MAIN, version.journal_seq, DeliveryKind::CreateSubagent);
        let claim = fixture.writer.claim_delivery(&id).await.unwrap().unwrap();
        let DeliveryEffect::Applied { agent_id, .. } = fixture.writer.apply_delivery(&claim, "detail-delivery")
            .await.unwrap() else { panic!("dispatch must create the child") };
        let lease = fixture.writer.acquire_lease(&fixture.session, &agent_id, "detail-worker")
            .await.unwrap().unwrap().token;
        let opened = fixture.writer.open_run(&fixture.session, &agent_id, "child-run", &lease)
            .await.unwrap().unwrap();
        let model_body = "内容".repeat(12 * 1024);
        let rows = [
            row(RunRowKind::StepStarted, "child-step", json!({})),
            row(RunRowKind::ModelCall, "child-model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": model_body, "tool_calls": [
                    {"id": "left", "name": "Read", "arguments": {}},
                    {"id": "right", "name": "Read", "arguments": {}},
                ]},
            })),
            row(RunRowKind::ToolDispatched, "child-left", json!({
                "call_id": "left", "arguments": {"path": "left"}, "allow_basis": {},
            })),
            row(RunRowKind::ToolDispatched, "child-right", json!({
                "call_id": "right", "arguments": {"path": "right"}, "allow_basis": {},
            })),
        ];
        let before: i64 = query_scalar(count_sql).fetch_one(&mut fixture.inspect).await.unwrap();
        let request = RunCommit { product_id: PRODUCT.product_id, session_id: &fixture.session,
            agent_id: &agent_id, run_id: "child-run", lease: &lease,
            expected: opened.snapshot.version, rows: &rows };
        let RunCommitOutcome::Committed { version: checkpoint, .. } =
            fixture.writer.commit_run(request).await.unwrap() else { panic!("child checkpoint must commit") };
        let after: i64 = query_scalar(count_sql).fetch_one(&mut fixture.inspect).await.unwrap();
        let detail: Vec<(String, Option<String>)> = query_as(
            "SELECT type COLLATE utf8mb4_0900_ai_ci, call_id COLLATE utf8mb4_0900_ai_ci
             FROM view_subagent_detail_source WHERE product_id = ? AND session_id = ?
             AND agent_id = ? AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(&agent_id)
         .bind(i64::try_from(opened.snapshot.version.journal_seq).unwrap())
         .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(detail, [
            ("model.call".into(), None),
            ("tool.dispatched".into(), Some("left".into())),
            ("tool.dispatched".into(), Some("right".into())),
        ]);
        let raw: String = query_scalar(
            "SELECT content FROM view_subagent_detail_source
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(&agent_id)
         .bind(i64::try_from(checkpoint.journal_seq).unwrap() - 2)
         .fetch_one(&mut fixture.inspect).await.unwrap();
        let model: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(model["message"]["content"], model_body);
        assert!(matches!(fixture.writer.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == checkpoint));
        assert_eq!(after - before, 1, "three detail facts must use one INSERT");

        // Both results fit individually, but together exceed the statement byte budget.
        let result_body = "结果".repeat(24 * 1024);
        let results = ["left", "right"].map(|id| row(
            RunRowKind::ToolEnded, &format!("result-{id}"), json!({
                "call_id": id, "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": id, "content": result_body},
            }),
        ));
        let expected = i64::try_from(checkpoint.journal_seq).unwrap();
        let duplicate = expected + 2;
        query(
            "INSERT INTO view_subagent_detail_source
             (product_id, session_id, agent_id, seq, run_id, type, call_id, step,
              format_version, content, content_digest, occurred_at)
             SELECT product_id, session_id, agent_id, ?, run_id, type, call_id, step,
                    format_version, content, content_digest, occurred_at
             FROM view_subagent_detail_source
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        ).bind(duplicate).bind(PRODUCT.product_id).bind(&fixture.session).bind(&agent_id).bind(expected)
         .execute(&mut fixture.inspect).await.unwrap();
        let request = RunCommit { expected: checkpoint, rows: &results, ..request };
        assert!(matches!(fixture.writer.commit_run(request).await,
            Err(StoreError::Backend(_))), "a duplicate still fails the commit");
        let stored: Vec<i64> = query_scalar(
            "SELECT seq FROM view_subagent_detail_source
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(&agent_id).bind(expected)
         .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(stored, [duplicate], "a failed second chunk rolls back the first");
        query("DELETE FROM view_subagent_detail_source
               WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(&agent_id).bind(duplicate)
            .execute(&mut fixture.inspect).await.unwrap();
        let before: i64 = query_scalar(count_sql).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(matches!(fixture.writer.commit_run(request).await.unwrap(), RunCommitOutcome::Committed { .. }));
        let after: i64 = query_scalar(count_sql).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(after - before, 2, "large detail facts split by encoded byte size");
        let contents: Vec<String> = query_scalar(
            "SELECT content FROM view_subagent_detail_source
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq > ? ORDER BY seq",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(&agent_id).bind(expected)
         .fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(contents.len(), 2);
        for (raw, id) in contents.iter().zip(["left", "right"]) {
            let detail: Value = serde_json::from_str(raw).unwrap();
            assert_eq!(detail["call_id"], id);
            assert_eq!(detail["message"]["content"], result_body);
        }
    }).await;
}


// A human approval is a product-answerable block (SV-12): while the Run parks
// on it the opening lists it under `pending_blocks`, and it is gone once the
// archive/terminal path clears it.
// @proves SV-12
#[tokio::test]
async fn mysql_session_timeline_lists_open_approvals_as_pending_blocks() {
    with_mysql(async |fixture| {
        fixture.send("approval-input").await;
        let (lease, version) = fixture.start(Some("call")).await;
        let start = approval(
            ApprovalReviewer::User,
            fixture.writer.block_clock().await.unwrap() + 60.0,
        );
        let id = start.id(RUN, "call");
        fixture
            .append(&lease, version, &[start.row(&id, "call").unwrap()])
            .await;
        assert_eq!(
            fixture
                .writer
                .suspend_run(BlockRun {
                    session_id: &fixture.session,
                    agent_id: MAIN,
                    run_id: RUN,
                    lease: &lease
                })
                .await
                .unwrap(),
            SuspendOutcome::Parked
        );
        let page = fixture
            .reader
            .session_timeline(PRODUCT, &fixture.session, 20, None)
            .await
            .unwrap();
        let snapshot = page.opening.unwrap().into_snapshot(&fixture.session);
        let blocks = snapshot["pending_blocks"].as_array().unwrap();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0]["block_id"], id);
        assert_eq!(blocks[0]["run_id"], RUN);
        assert_eq!(snapshot["activity"], "running");
    })
    .await;
}

// History pages: each page returns at most `limit` items oldest-first within
// the page, `before` is the cursor of the oldest returned item, the page after
// `before` returns strictly older items, no item is repeated or skipped across
// pages, the last page ends with `before: null`, and a history page carries no
// opening. A cursor above the stored range yields the newest page.
// @proves SK-09
#[tokio::test]
async fn mysql_session_timeline_pages_history_by_item() {
    with_mysql(async |mut fixture| {
        // Five cards at seq 3..7 on the main agent, newest last; the fixture
        // writes them directly so the count is exact without a Run.
        for seq in 3..=7 {
            let payload = json!({"content": format!("card-{seq}")}).to_string();
            query("INSERT INTO view_timeline (session_id, agent_id, seq, idx, entry_key, last_seq, rev, kind, payload, product_id)
                   VALUES (?, ?, ?, 0, ?, ?, 9, 'model.call.content', ?, ?)")
                .bind(&fixture.session).bind(MAIN).bind(seq).bind(format!("card:{seq}")).bind(seq).bind(payload).bind(PRODUCT.product_id)
                .execute(&mut fixture.inspect)
                .await
                .unwrap();
        }
        query("UPDATE view_agent SET rev = 9 WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
        let page = |limit, before| {
            let reader = &fixture.reader;
            let session = fixture.session.clone();
            async move {
                reader.session_timeline(PRODUCT, &session, limit, before).await.unwrap()
            }
        };
        let newest = page(2, None).await;
        assert!(newest.opening.is_some());
        assert_eq!(item_ids(&newest), ["card:6", "card:7"]);
        assert_eq!(newest.before, Some(TimelineCoordinate { seq: 6, idx: 0 }));
        let older = page(2, newest.before.map(Some)).await;
        assert!(older.opening.is_none(), "a history page carries no opening");
        assert2_items_oldest_first(&older, &["card:4", "card:5"], Some(TimelineCoordinate { seq: 4, idx: 0 }));
        let oldest = page(2, older.before.map(Some)).await;
        assert2_items_oldest_first(&oldest, &["card:3"], None);
        let mut seen = Vec::new();
        for p in [&newest, &older, &oldest] {
            seen.extend(item_ids(p));
        }
        assert_eq!(seen, ["card:6", "card:7", "card:4", "card:5", "card:3"]);
        // A supplied cursor above the stored range (SV-02: a synthetic
        // coordinate beyond the storage integer parses to `None`) yields the
        // newest page as a history page: items and cursor only, no opening.
        let above = TimelineCoordinate::parse("99999999999999999999:0").unwrap();
        assert!(above.is_none());
        let top = page(2, Some(above)).await;
        assert!(top.opening.is_none());
        assert_eq!(item_ids(&top), ["card:6", "card:7"]);
        assert_eq!(top.before, newest.before);
        // A limit that covers everything ends the history on the first page.
        let all = page(20, None).await;
        assert_eq!(item_ids(&all), ["card:3", "card:4", "card:5", "card:6", "card:7"]);
        assert!(all.before.is_none());
        // The same cards through the public projection: `rev` is the journal seq.
        let public = items(all);
        for (item, seq) in public.iter().zip(3..=7) {
            assert_eq!(item["rev"], seq);
            assert_eq!(item["kind"], "assistant_message");
            assert_eq!(item["text"], format!("card-{seq}"));
        }
    })
    .await;
}

fn assert2_items_oldest_first(
    page: &anywhere_engine_store::store::observe::SessionTimelinePage,
    ids: &[&str],
    before: Option<TimelineCoordinate>,
) {
    assert_eq!(item_ids(page), ids);
    assert_eq!(page.before, before);
}

// The archive gate wins over the hot row for both reads: an archived session
// is not found while its block is packed, and a cleared block (a purge
// marker) keeps it not found even when the hot directory is still there.
// @proves AR-03 AR-04 SK-09
#[tokio::test]
async fn mysql_session_timeline_is_gated_by_the_archive_marker() {
    with_mysql(async |fixture| {
        let session = fixture.session.clone();
        fixture
            .writer
            .archive_current(fixture.archive_request(), "archive-timeline")
            .await
            .unwrap();
        for result in [
            fixture
                .reader
                .session_timeline(PRODUCT, &session, 1, None)
                .await
                .err(),
            fixture
                .reader
                .session_watermark(ObserveAuthorization::Request(PRODUCT), &session)
                .await
                .err(),
        ] {
            assert!(
                matches!(result, Some(ObserveError::Store(StoreError::AgentNotFound))),
                "{result:?}"
            );
        }
        // Restore: the session is readable again, and both reads agree on it.
        fixture
            .writer
            .restore_current(ArchiveTarget {
                product: PRODUCT,
                session_id: &session,
            }, "restore-timeline")
            .await
            .unwrap();
        let page = fixture
            .reader
            .session_timeline(PRODUCT, &session, 20, None)
            .await
            .unwrap();
        let (main, watermark) = fixture
            .reader
            .session_watermark(ObserveAuthorization::Request(PRODUCT), &session)
            .await
            .unwrap();
        assert_eq!(main, MAIN);
        assert_eq!(page.opening.unwrap().watermark, watermark);
        // Archive again, then clear the payloads through the real delete: the
        // rows stay as purge markers and the session no longer exists.
        fixture
            .writer
            .archive_current(fixture.archive_request(), "rearchive-timeline")
            .await
            .unwrap();
        fixture
            .writer
            .delete_current(
                ArchiveTarget {
                    product: PRODUCT,
                    session_id: &session,
                },
                true,
            )
            .await
            .unwrap();
        for result in [
            fixture
                .reader
                .session_timeline(PRODUCT, &session, 1, None)
                .await
                .err(),
            fixture
                .reader
                .session_watermark(ObserveAuthorization::Request(PRODUCT), &session)
                .await
                .err(),
        ] {
            assert!(
                matches!(result, Some(ObserveError::Store(StoreError::AgentNotFound))),
                "{result:?}"
            );
        }
    })
    .await;
}

// The watermark names the generation from the row (`timeline_reset_rev`) and
// refuses an inconsistent one instead of guessing; the timeline opening
// carries the same pair.
// @proves SK-09 SV-03
#[tokio::test]
async fn mysql_session_watermark_reports_the_generation_and_refuses_a_broken_one() {
    with_mysql(async |mut fixture| {
        let (_, initial) = fixture.reader.session_watermark(ObserveAuthorization::Request(PRODUCT), &fixture.session).await.unwrap();
        assert_eq!(initial.timeline_reset_rev, 0);
        query("UPDATE view_agent SET timeline_reset_rev = 2, rev = 5 WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
        let (_, watermark) = fixture.reader.session_watermark(ObserveAuthorization::Request(PRODUCT), &fixture.session).await.unwrap();
        assert_eq!(watermark, ObservationWatermark { revision: 5, timeline_reset_rev: 2 });
        let page = fixture.reader.session_timeline(PRODUCT, &fixture.session, 20, None).await.unwrap();
        assert_eq!(page.opening.unwrap().watermark, watermark);
        // reset > revision is inconsistent: refused, never guessed. The two
        // reads return different shapes, so each is matched on its own.
        query("UPDATE view_agent SET timeline_reset_rev = 7 WHERE session_id = ? AND agent_id = ?")
            .bind(&fixture.session).bind(MAIN).execute(&mut fixture.inspect).await.unwrap();
        let watermark = fixture.reader.session_watermark(ObserveAuthorization::Request(PRODUCT), &fixture.session).await;
        assert!(matches!(watermark, Err(ObserveError::Store(StoreError::InconsistentState))), "{watermark:?}");
        let timeline = fixture.reader.session_timeline(PRODUCT, &fixture.session, 20, None).await.err();
        assert!(matches!(timeline, Some(ObserveError::Store(StoreError::InconsistentState))), "{timeline:?}");
    })
    .await;
}
