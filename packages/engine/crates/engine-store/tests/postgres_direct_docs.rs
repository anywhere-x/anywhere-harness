#![cfg(feature = "database-contract-tests")]

//! C-03 / R-06 on PostgreSQL. A main agent's text-only final batch — the one
//! `PreparedRunCommit::closes_text_step` names — carries the public documents
//! it changed out of the committing transaction itself (`RunCommitDelta::
//! observation`), so publication needs no `committed_docs` read afterwards.
//!
//! The contract is equality, not shape: the batch the commit returns is the
//! batch the authorized reader would have read for `(previous.revision,
//! version.revision]`, byte for byte. Whatever the commit cannot rebuild from
//! what it already read and wrote is `None`, and the reader stays the source.
//! That includes a main agent whose subagent directory is not empty: every
//! one of its batches carries the whole directory (SV-10), which the commit
//! does not move into its write transaction.
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;


#[path = "support/text_close_compaction.rs"]
mod batch;

use std::{env, num::NonZeroU32, sync::LazyLock, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ChildDispatch, ChildPermission, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCommitStore,
        DeliveryEffect, HookNotice, LeaseStore, MessageAdmission, NewSession, OpenedRunKind,
        PreparedUserMessage,
        ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore,
        RunIntakeStore,
        RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError, ToolDelivery,
        ToolDeliveryAction,
        observe::{
            ObserveTarget,
            docs::{CommittedDocsStore, DocsCoverage, DocsScope},
        },
    },
};
use batch::{model_call, row, text_close_batch};
use serde_json::{Map, Value, json};
use sqlx_core::{connection::Connection, query::query};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "direct-docs-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "main";
const RUN: &str = "direct-docs-run";
const BUDGET: Duration = Duration::from_secs(10);

/// The model's answer names a usage, so the agent row carries a measured meter
/// (`context_used`): the public `context_usage` then needs no context estimate.
const METERED_REPLY: u64 = 110;

/// The declaration of every Run the fixture opens unless a test says
/// otherwise. The main agent's policy names the one catalogue entry; the
/// permission and the subagent definitions are the caller's own top-level
/// keys; `agent.context` declares the window the public document reports —
/// it is what makes a missing meter require a context estimate.
fn config() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture-model", "name": "Fixture Model", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Main",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
            "context": {"window": 200_000, "trigger_ratio": 0.8},
        },
        "permission": {"preset": "workspace", "presence": "visible", "attitude": "ask"},
        "subagents": [{"name": "reader", "label": "Reader"}],
    })
    .as_object()
    .unwrap()
    .clone()
}

static CONFIG: LazyLock<Map<String, Value>> = LazyLock::new(config);

struct Fixture {
    scoped: PgConnectOptions,
    store: PostgresProvider,
    session: String,
}

async fn isolated<F>(
    test: impl FnOnce(Fixture) -> F + Send + 'static,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require a dedicated PostgreSQL endpoint")
        .parse()
        .expect("valid PostgreSQL test connection options");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let nonce: String = sqlx_core::query_scalar::query_scalar(
        "SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    let schema = format!("direct_docs_contract_{nonce}");
    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let worker = scoped.clone().application_name(&format!("{schema}-worker"));
    let result = tokio::spawn(async move {
            let store = PostgresProvider::connect(worker, NonZeroU32::new(2).unwrap(), BUDGET)
                .await
                .unwrap();
            store.initialize_schema().await.unwrap();
            let mut fixture = PgConnection::connect_with(&scoped)
                .await
                .unwrap();
            query(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                   VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')",
            )
            .bind(PRODUCT.product_id)
            .execute(&mut fixture)
            .await
            .unwrap();
            // The session is created the way `POST /sessions/create` does:
            // through the current entry, with a fresh ID the store allocates.
            let SessionAdmission::Created(session) = store
                .create_session_current(
                    NewSession {
                        product: PRODUCT,
                        request_id: "create",
                        main_agent_id: MAIN,
                        metadata: None,
                    },
                    CreationBackground::default(),
                )
                .await
                .unwrap()
            else {
                panic!("fixture must create a main agent");
            };
            test(Fixture { scoped, store, session }).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

/// The text-only final batch, with the model's usage on its call.
fn metered_close(tag: &str, reply: &str, reasoning: Option<&str>) -> Vec<RunCommitRow> {
    let mut rows = text_close_batch(tag, reply);
    let model = rows
        .iter_mut()
        .find(|row| row.kind == RunRowKind::ModelCall)
        .expect("the final batch records its reply");
    model.content.insert(
        "usage".into(),
        json!({"prompt_tokens": METERED_REPLY - 10, "completion_tokens": 10}),
    );
    if let Some(reasoning) = reasoning {
        model.content
            .get_mut("message")
            .and_then(Value::as_object_mut)
            .expect("the reply is an object")
            .insert("reasoning".into(), json!(reasoning));
    }
    rows
}

/// One complete step that leaves the Run open: the reply alone, with a usage.
fn metered_step(tag: &str, reply: &str) -> Vec<RunCommitRow> {
    let mut model = model_call(tag, reply, vec![]);
    model.content.insert(
        "usage".into(),
        json!({"prompt_tokens": METERED_REPLY - 10, "completion_tokens": 10}),
    );
    vec![
        row(RunRowKind::StepStarted, &format!("{tag}-started"), json!({})),
        model,
        row(
            RunRowKind::StepEnded,
            &format!("{tag}-step-end"),
            json!({"outcome": "completed"}),
        ),
    ]
}

struct Committed {
    previous: RunVersion,
    version: RunVersion,
    observation: Option<std::sync::Arc<anywhere_engine_store::store::observe::docs::DocsBatch>>,
}

impl Fixture {
    fn input<'a>(&'a self, id: &'a str, config: Option<&'a Map<String, Value>>) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: MAIN,
            request_id: id,
            title: Some("a title"),
            body: "a question",
            config: config.unwrap_or(&CONFIG),
            metadata: None,
        }
    }

    fn target(&self) -> ObserveTarget<'_> {
        ObserveTarget { session_id: &self.session, agent_id: MAIN }
    }

    /// Open a Run on one ordinary message. The agent is between steps; the
    /// returned version is the one its first step is committed against.
    async fn start(&self, config: Option<&Map<String, Value>>) -> (anywhere_engine_store::store::LeaseToken, RunVersion) {
        // The session's first product input declares its configuration. The
        // public entry addresses the session: the main agent is located inside
        // the write transaction.
        let scheduled = self
            .store
            .submit_pending_message(PreparedUserMessage { agent_id: "", ..self.input("open", config) })
            .await
            .unwrap()
            .1;
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the opening input is a new delivery, got {:?}",
            scheduled.admission
        );
        let lease = self
            .store
            .acquire_lease(&self.session, MAIN, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .store
            .open_run(&self.session, MAIN, RUN, &lease)
            .await
            .unwrap()
            .expect("fixture must open a Run");
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot.version)
    }

    async fn commit(
        &self,
        lease: &anywhere_engine_store::store::LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Result<RunCommitOutcome, StoreError> {
        self.store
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
    }

    async fn committed(
        &self,
        lease: &anywhere_engine_store::store::LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Committed {
        match self.commit(lease, expected, rows).await.unwrap() {
            RunCommitOutcome::Committed { previous, version, delta, .. } => {
                Committed { previous, version, observation: delta.observation }
            }
            RunCommitOutcome::AlreadyCommitted { .. } => panic!("expected a fresh commit"),
        }
    }

    /// The authorized reader's batch for the interval a commit covered.
    async fn read_back(&self, committed: &Committed) -> Vec<u8> {
        let from = i64::try_from(committed.previous.revision).unwrap();
        let to = i64::try_from(committed.version.revision).unwrap();
        self.store
            .committed_docs(PRODUCT.product_id, self.target(), from, to)
            .await
            .unwrap()
            .encode()
            .unwrap()
    }

    /// Dispatch one subagent from the main agent's open Run and close that
    /// step with the tool's result. Returns the version the next step starts from.
    async fn dispatch_child(&self, lease: &anywhere_engine_store::store::LeaseToken, expected: RunVersion) -> RunVersion {
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(),
            agent_name: None,
            title: Some("Read the fixture".into()),
            task: "Read the fixture".into(),
            config: json!({"skills": [{"name": "sample"}]}).as_object().unwrap().clone(),
            permission: ChildPermission::Inherit,
            background: Vec::new(),
            workspaces: None,
        });
        let RunCommitOutcome::Committed { version, .. } = self
            .store
            .commit_run_with_delivery(
                RunCommit {
                    product_id: PRODUCT.product_id,
                    session_id: &self.session,
                    agent_id: MAIN,
                    run_id: RUN,
                    lease,
                    expected,
                    rows: &[
                        row(RunRowKind::StepStarted, "dispatch-started", json!({})),
                        row(
                            RunRowKind::ModelCall,
                            "dispatch-model",
                            json!({
                                "outcome": "completed", "attempts": 1, "retries": [],
                                "message": {"role": "assistant", "content": "", "tool_calls": [
                                    {"id": "call-1", "name": "DispatchSubagent", "arguments": {}}]},
                            }),
                        ),
                        row(
                            RunRowKind::ToolDispatched,
                            "dispatch",
                            json!({"call_id": "call-1", "arguments": {}, "allow_basis": {}}),
                        ),
                    ],
                },
                ToolDelivery { dispatch_source_key: "dispatch", action: &action },
                RunWriteGuard::unrestricted(),
            )
            .await
            .unwrap()
        else {
            panic!("the dispatch batch commits once");
        };
        // The accepted dispatch alone is a directory entry (V-20), before the
        // delivery registers the child.
        self.committed(
            lease,
            version,
            &[
                row(
                    RunRowKind::ToolEnded,
                    "result-call-1",
                    json!({
                        "call_id": "call-1", "outcome": "completed",
                        "message": {"role": "tool", "tool_call_id": "call-1", "content": "dispatched"},
                    }),
                ),
                row(RunRowKind::StepEnded, "dispatch-step-end", json!({"outcome": "completed"})),
            ],
        )
        .await
        .version
    }
}

/// The commit's batch and the reader's batch name the same scope and interval,
/// and carry the same bytes.
async fn assert_same_as_reader(fixture: &Fixture, committed: &Committed) -> Value {
    let observation = committed
        .observation
        .as_deref()
        .expect("the complete batch carries its public documents");
    assert_eq!(observation.scope(), &DocsScope::new(fixture.target(), PRODUCT.product_id));
    assert_eq!(
        observation.coverage(),
        DocsCoverage {
            from_rev: i64::try_from(committed.previous.revision).unwrap(),
            to_rev: i64::try_from(committed.version.revision).unwrap(),
        }
    );
    let direct = observation.encode().unwrap();
    let read = fixture.read_back(committed).await;
    assert_eq!(
        direct, read,
        "the commit's documents are the reader's documents, byte for byte"
    );
    serde_json::from_slice(&direct).unwrap()
}

// @proves V-20 SV-01
#[tokio::test]
async fn postgres_main_watermark_authorizes_and_resolves_in_one_statement() {
    use anywhere_engine_store::store::observe::{ObserveAuthorization, ObserveError, ObserveStore};

    isolated(|fixture| async move {
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let auth = ObserveAuthorization::Request(PRODUCT);
        let before = pg_statement_counts::monotonic_total(&mut meter, "watermark", "calls", "true").await;
        let (agent, watermark) = fixture.store.session_watermark(auth, &fixture.session).await.unwrap();
        let after = pg_statement_counts::monotonic_total(&mut meter, "watermark", "calls", "true").await;
        assert_eq!(agent, MAIN);
        assert_eq!(watermark.revision, 1);
        assert_eq!(after - before, 1, "one authorized main-agent lookup");
        assert!(matches!(
            fixture.store.session_watermark(auth, "  ").await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
        let expired = ObserveAuthorization::Request(ProductSource { expires_at: 1.0, ..PRODUCT });
        assert!(matches!(
            fixture.store.session_watermark(expired, "missing").await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }).await;
}

// @proves SV-03 DI-04
#[tokio::test]
async fn postgres_stream_check_does_not_scan_unrelated_sessions() {
    use anywhere_engine_store::store::observe::{ObservationSource, ObserveAuthorization, ObserveStore};

    isolated(|fixture| async move {
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        // Thousands of unrelated session rows must not be read to authorize one stream.
        query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                    metadata, folded_through, rev, agent_rev, inbox_rev)
               SELECT $1, 'unrelated-' || n, 'main', 'created', 'idle',
                    repeat(' ', 1024) || '{}', 1, 1, 1, 1 FROM generate_series(1, 2048) AS n")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        query("ANALYZE view_agent").execute(&mut meter).await.unwrap();
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let read = || fixture.store.observation_watermark_with_reset(auth, fixture.target());
        assert_eq!(read().await.unwrap().revision, 1);
        let pages = "shared_blks_hit + shared_blks_read";
        let before = pg_statement_counts::monotonic_total(&mut meter, "stream_pages", pages, "true").await;
        for _ in 0..8 {
            assert_eq!(read().await.unwrap().revision, 1);
        }
        let after = pg_statement_counts::monotonic_total(&mut meter, "stream_pages", pages, "true").await;
        assert!(after - before <= 8 * 48, "eight stream checks accessed {} pages", after - before);
    }).await;
}

// @proves SV-03 DI-04
#[tokio::test]
async fn postgres_stream_watermarks_spend_no_parent_lookup_on_main_and_keep_child_fences() {
    use anywhere_engine_store::store::observe::{
        ObservationSource, ObservationWatermark, ObserveAuthorization, ObserveError, ObserveStore,
    };

    isolated(|fixture| async move {
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public")
            .execute(&mut meter).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES ('foreign-fixture', 'foreign', 'fixture', '2026-01-01T00:00:00Z')")
            .execute(&mut meter).await.unwrap();
        query("INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                   creation_state, status, folded_through, rev, agent_rev, inbox_rev, timeline_reset_rev)
               VALUES
                  ($1, 'watermark-fixture', 'arbitrary-root', NULL, 'created', 'idle', 1, 51, 51, 0, 11),
                  ($1, 'watermark-fixture', 'visible-child', 'arbitrary-root', 'created', 'idle', 1, 52, 52, 0, 12),
                  ($1, 'watermark-fixture', 'nested-child', 'visible-child', 'created', 'idle', 1, 53, 53, 0, 13),
                  ($1, 'watermark-fixture', 'pending-child', 'arbitrary-root', 'dispatched', 'idle', 1, 54, 54, 0, 14),
                  ($1, 'other-home', 'cross-child', 'foreign-root', 'created', 'idle', 1, 55, 55, 0, 15),
                  ('foreign-fixture', 'other-home', 'foreign-root', NULL, 'created', 'idle', 1, 56, 56, 0, 16),
                  ($1, 'bad-parent', 'pending-root', NULL, 'dispatched', 'idle', 1, 57, 57, 0, 17),
                  ($1, 'bad-parent', 'child', 'pending-root', 'created', 'idle', 1, 58, 58, 0, 18)")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                   metadata, folded_through, rev, agent_rev, inbox_rev)
               SELECT $1, 'padding-' || n, 'old', 'created', 'idle',
                    repeat(md5(n::text), 24), 1, 1, 1, 0 FROM generate_series(1, 2048) AS n")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        query("VACUUM (ANALYZE) view_agent").execute(&mut meter).await.unwrap();
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let main = ObserveTarget { session_id: "watermark-fixture", agent_id: "arbitrary-root" };
        let child = ObserveTarget { agent_id: "visible-child", ..main };
        let read = |target| fixture.store.observation_watermark_with_reset(auth, target);
        let position = |w: ObservationWatermark| (w.revision, w.timeline_reset_rev);
        assert_eq!(position(read(main).await.unwrap()), (51, 11));
        assert_eq!(position(read(child).await.unwrap()), (52, 12));

        let pages = "shared_blks_hit + shared_blks_read";
        let before = pg_statement_counts::monotonic_total(&mut meter, "agent_stream_pages", pages, "true").await;
        let mut samples = Vec::new();
        for target in [main, child] {
            for _ in 0..8 {
                read(target).await.unwrap();
            }
            samples.push(pg_statement_counts::monotonic_total(
                &mut meter, "agent_stream_pages", pages, "true").await);
        }
        let main_pages = samples[0] - before;
        let child_pages = samples[1] - samples[0];

        let (child_reply, missing_reply, root_reply, stale_reply) = tokio::join!(
            read(child),
            read(ObserveTarget { agent_id: "nested-child", ..main }),
            read(main),
            fixture.store.observation_watermark_with_reset(
                ObserveAuthorization::Established(ObservationSource::from_authenticated(ProductSource {
                    product_key_version: 2, ..PRODUCT
                })), main),
        );
        assert_eq!(position(child_reply.unwrap()), (52, 12));
        assert_eq!(position(root_reply.unwrap()), (51, 11));
        assert!(matches!(missing_reply, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(matches!(stale_reply, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        for target in [
            ObserveTarget { agent_id: "pending-child", ..main },
            ObserveTarget { agent_id: "missing", ..main },
            ObserveTarget { session_id: "other-home", agent_id: "cross-child" },
            ObserveTarget { session_id: "bad-parent", agent_id: "child" },
            ObserveTarget { session_id: "bad-parent", agent_id: "pending-root" },
        ] {
            assert!(matches!(read(target).await, Err(ObserveError::Store(StoreError::AgentNotFound))));
        }
        query("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
               VALUES ($1, 'watermark-fixture', 'unrelated-agent', 0)")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        for target in [main, child] {
            assert!(matches!(read(target).await, Err(ObserveError::Store(StoreError::AgentNotFound))));
        }
        query("DELETE FROM archive_block WHERE product_id = $1 AND session_id = 'watermark-fixture'")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        assert_eq!(position(read(main).await.unwrap()), (51, 11));
        query("UPDATE products SET product_auth_version = 2 WHERE id = $1")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        for target in [main, child] {
            assert!(matches!(read(target).await, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        }
        assert!(main_pages > 0 && main_pages + 8 <= child_pages,
            "8 established reads each: main accessed {main_pages} pages, child {child_pages}");
    }).await;
}

// @proves SV-01 SV-03 SV-10 SV-12
#[tokio::test]
async fn postgres_empty_catch_up_needs_only_the_authorized_head_in_its_snapshot() {
    use anywhere_engine_store::store::observe::{ObservationSource, ObserveAuthorization, ObserveStore, RevisionFloor};

    isolated(|fixture| async move {
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        for floor in [None, Some(RevisionFloor::ResumeAfter(1)), Some(RevisionFloor::AttachAfter(1))] {
            let before = pg_statement_counts::monotonic_total(&mut meter, "empty_catchup", "calls", "true").await;
            let changes = fixture.store.timeline_changes(auth, fixture.target(), floor).await.unwrap();
            let after = pg_statement_counts::monotonic_total(&mut meter, "empty_catchup", "calls", "true").await;
            assert_eq!(changes.rev, 1);
            assert_eq!(changes.main_agent_id, MAIN);
            assert!(changes.entries.is_empty() && changes.inbox.items.is_empty());
            assert_eq!(changes.subagents.rev, 0);
            assert!(changes.subagents.items.is_empty());
            assert!(after - before <= 3, "empty catch-up used {} statements including BEGIN/COMMIT", after - before);
        }
    }).await;
}

// @proves SV-03 SV-10 SV-12
#[tokio::test]
async fn postgres_attachment_reads_each_active_child_only_outside_the_change_interval() {
    use anywhere_engine_store::store::observe::{ObservationSource, ObserveAuthorization, ObserveStore, RevisionFloor};
    isolated(|fixture| async move {
        let (lease, opened) = fixture.start(None).await;
        let dispatched = fixture.dispatch_child(&lease, opened).await;
        let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));
        let read = |floor| fixture.store.timeline_changes(auth, fixture.target(), Some(floor));
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let before = pg_statement_counts::monotonic_total(&mut meter, "directory", "calls", "true").await;
        let first = read(RevisionFloor::AttachAfter(opened.revision as i64)).await.unwrap();
        let middle = pg_statement_counts::monotonic_total(&mut meter, "directory", "calls", "true").await;
        let resumed = read(RevisionFloor::ResumeAfter(opened.revision as i64)).await.unwrap();
        let after = pg_statement_counts::monotonic_total(&mut meter, "directory", "calls", "true").await;
        assert_eq!(first.subagents.items.len(), 1);
        assert_eq!(first.subagents, resumed.subagents);
        let cursor = dispatched.revision as i64;
        let older = read(RevisionFloor::AttachAfter(cursor)).await.unwrap();
        assert_eq!(first.subagents, older.subagents);
        assert!(read(RevisionFloor::ResumeAfter(cursor)).await.unwrap().subagents.items.is_empty());
        assert_eq!(middle - before, after - middle, "active child already present in the changed rows");
    }).await;
}

// @scenario step-close-batch@8d444be358451b7e
// @proves C-03 R-06 V-20 SV-01 SV-03
#[tokio::test]
async fn postgres_text_close_carries_the_public_batch_out_of_the_commit() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        // A hook notice of this Run is still in the mailbox. The final batch
        // retires it in the same transaction; it is never a public inbox item.
        let notice = fixture
            .store
            .write_hook_notice(
                &fixture.session,
                MAIN,
                &HookNotice {
                    run_id: RUN,
                    source_key: "hook:veto",
                    title: "Hook",
                    body: "a veto the stop gate has not read",
                },
                &lease,
            )
            .await
            .unwrap();
        assert!(notice, "the notice is new");

        let closed = fixture
            .committed(&lease, version, &metered_close("fast", "the final answer", Some("weighing it")))
            .await;
        assert_eq!(closed.version.revision, closed.previous.revision + 1);
        let docs = assert_same_as_reader(&fixture, &closed).await;

        // The reader's coverage of that interval: the agent document and the
        // timeline, nothing else. The hook notice left no public inbox item and
        // the mailbox revision did not move, so no inbox document travels.
        let agent = &docs["docs"]["agent"];
        assert_eq!(agent["status"], "idle", "{docs}");
        assert_eq!(agent["run_id"], RUN);
        assert_eq!(agent["last_outcome"], "completed");
        assert_eq!(agent["last_completed"]["run_id"], RUN);
        assert_eq!(agent["rev"], i64::try_from(closed.version.revision).unwrap());
        assert_eq!(agent["step"], 1);
        assert_eq!(agent["context_usage"]["used"], METERED_REPLY);
        assert_eq!(agent["context_usage"]["basis"], "usage");
        assert_eq!(agent["context_usage"]["complete"], true);
        assert_eq!(agent["context_usage"]["window"], 200_000);
        assert_eq!(agent["model"]["name"], "Fixture Model");
        assert_eq!(agent["permission"]["preset"], "workspace");
        assert_eq!(agent["stage"], Value::Null, "a closed Run has no open tool stage");
        assert!(docs["docs"].get("inbox").is_none(), "{docs}");
        assert!(docs["docs"].get("subagents").is_none(), "no child was dispatched");

        // The timeline holds the Run's conclusion and the reply, by coordinate:
        // the Run card keeps the coordinate of the Run's start, the reply's
        // cards follow the model call. The reasoning card is stored first.
        let timeline = docs["docs"]["timeline"].as_array().unwrap();
        let kinds: Vec<&str> = timeline.iter().map(|entry| entry["kind"].as_str().unwrap()).collect();
        assert_eq!(kinds, ["run", "model.call.reasoning", "model.call.content"], "{timeline:?}");
        let run = &timeline[0];
        assert_eq!(timeline[1]["payload"]["reasoning"], "weighing it");
        assert_eq!(timeline[2]["payload"]["content"], "the final answer");
        assert_eq!(run["run_id"], RUN);
        assert_eq!(run["payload"]["title"], "a title");
        assert_eq!(run["payload"]["outcome"], "completed");
        assert_eq!(run["payload"]["stop_reason"]["kind"], "model_completed");
        assert_eq!(run["payload"]["fork_to_seq"], run["last_seq"]);
        assert!(run["payload"]["ended_at"].is_number());
        assert_eq!(
            (timeline[1]["seq"].as_i64(), timeline[1]["idx"].as_i64(), timeline[2]["idx"].as_i64()),
            (timeline[2]["seq"].as_i64(), Some(0), Some(1)),
            "a model call stores its reasoning card before its text card"
        );
        for entry in timeline {
            assert_eq!(entry["rev"], i64::try_from(closed.version.revision).unwrap());
            assert_eq!(entry["agent_id"], MAIN);
        }
        // Nothing private travelled.
        assert!(!docs.to_string().contains("a veto the stop gate"));
    })
    .await;
}

// @proves C-03 SV-10
#[tokio::test]
async fn postgres_text_close_leaves_the_reader_the_batch_when_the_directory_is_not_empty() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        // The Run first dispatches one subagent. The directory is then no longer
        // empty and is versioned by every later revision of the main agent, so
        // each of its batches carries the whole directory. Moving those rows
        // into the committing transaction would grow with the directory; the
        // commit says so with one indexed lookup and the reader stays the source.
        let version = fixture.dispatch_child(&lease, version).await;
        let closed = fixture
            .committed(&lease, version, &metered_close("fast", "the final answer", None))
            .await;
        assert!(
            closed.observation.is_none(),
            "a main agent with a public subagent directory publishes through the reader"
        );
        let docs: Value = serde_json::from_slice(&fixture.read_back(&closed).await).unwrap();
        assert!(docs["docs"].get("subagents").is_none());
        assert_eq!(docs["docs"]["agent"]["status"], "idle");
    })
    .await;
}

// @proves C-03 V-19
#[tokio::test]
async fn postgres_text_close_leaves_the_reader_the_batch_when_the_meter_needs_an_estimate() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        // The reply names no usage and nothing before it measured one, so the
        // public `context_usage` is an estimate of the whole context. That read
        // is not part of the commit, and the commit says so.
        let closed = fixture
            .committed(&lease, version, &text_close_batch("fast", "the final answer"))
            .await;
        assert!(
            closed.observation.is_none(),
            "a meter that needs the context is the reader's to estimate"
        );
        let docs: Value = serde_json::from_slice(&fixture.read_back(&closed).await).unwrap();
        let usage = &docs["docs"]["agent"]["context_usage"];
        assert_eq!(usage["basis"], "estimate", "{usage}");
        assert_eq!(usage["used"], Value::Null, "the estimate is made at publication");
        assert_eq!(usage["reason"], "projection_unavailable");
    })
    .await;
}

// @proves C-03 CF-10
#[tokio::test]
async fn postgres_text_close_carries_the_batch_with_the_default_window() {
    // A complete declaration that declares no window anywhere: neither
    // `agent.context` nor the catalogue entry's `context_window_tokens`.
    let config: Map<String, Value> = json!({
        "models": [{
            "id": "fixture-model", "name": "Fixture Model", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Main",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone();
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(Some(&config)).await;
        // CF-10: a declared window is used, and an undeclared one is the Runtime
        // default (128_000) -- an agent always has a window. The reply names a
        // usage, so the meter is the model's own and needs no context estimate:
        // nothing is left for the reader to add, and the commit carries the batch.
        // (The window is the same 128_000 on the estimate basis; that variant
        // is covered without a direct publish.)
        let closed = fixture
            .committed(&lease, version, &metered_close("fast", "the final answer", None))
            .await;
        let docs = assert_same_as_reader(&fixture, &closed).await;
        let usage = &docs["docs"]["agent"]["context_usage"];
        assert_eq!(usage["window"], 128_000, "an undeclared window is the Runtime default");
    })
    .await;
}

// @proves C-03 C-02
#[tokio::test]
async fn postgres_ordinary_step_projection_matches_the_reader_and_partial_closes_fall_back() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        // An ordinary step is committed the same way as before.
        let step = fixture
            .committed(&lease, version, &metered_step("first", "an interim reply"))
            .await;
        assert_same_as_reader(&fixture, &step).await;
        // The fallback shape of an ordinary close: the reply was recorded on its
        // own, the step is still open, and the close holds the step end and the
        // Run end with no model call of their own.
        let settled = fixture
            .committed(
                &lease,
                step.version,
                &[
                    row(RunRowKind::StepStarted, "second-started", json!({})),
                    batch::model_call("second", "the reply on its own", vec![]),
                ],
            )
            .await;
        assert!(settled.observation.is_none(), "the reply alone is not a final batch");
        let ordinary = fixture
            .committed(&lease, settled.version, &batch::ordinary_close("second"))
            .await;
        assert!(ordinary.observation.is_none(), "the ordinary close is not a final batch");
        let docs: Value = serde_json::from_slice(&fixture.read_back(&ordinary).await).unwrap();
        assert_eq!(docs["docs"]["agent"]["status"], "idle", "the reader still has the close");
    })
    .await;
}

// @proves C-03 C-05
#[tokio::test]
async fn postgres_a_tooled_close_leaves_the_reader_the_batch() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        // The model calls one tool, which leaves the step open on that call.
        let settled = fixture
            .committed(
                &lease,
                version,
                &[
                    row(RunRowKind::StepStarted, "started", json!({})),
                    batch::model_call(
                        "model",
                        "",
                        vec![json!({"id": "close-tool", "name": "fixture", "arguments": {}})],
                    ),
                ],
            )
            .await;
        assert!(settled.observation.is_none());
        // The tool result then rides with the step end and the Run end. Its card
        // is hydrated from the tool's journal fact, which is the reader's read.
        let tooled = fixture
            .committed(&lease, settled.version, &batch::tooled_close("close"))
            .await;
        assert!(
            tooled.observation.is_none(),
            "a close that carries a tool end is not the text-only final batch"
        );
        let docs: Value = serde_json::from_slice(&fixture.read_back(&tooled).await).unwrap();
        assert_eq!(docs["docs"]["agent"]["status"], "idle", "the reader still has the close");
        assert!(
            docs["docs"]["timeline"].as_array().unwrap().iter().any(|entry| entry["kind"] == "tool.ended"),
            "{docs}"
        );
    })
    .await;
}

// @proves SV-03 SV-12 R-06
#[tokio::test]
async fn postgres_mailbox_wait_publishes_an_empty_pending_document_from_the_authorized_head() {
    use anywhere_engine_store::store::{BlockStart, BlockingStore, WaitStart};
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let mut model = model_call("mail", "", vec![json!({
            "id":"mail", "name":"WaitMailbox", "arguments":{},
        })]);
        model.content.insert("usage".into(), json!({"prompt_tokens":42,"completion_tokens":7}));
        let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
        let committed = fixture.committed(&lease, version, &[
            row(RunRowKind::StepStarted, "start", json!({})), model,
            row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":"mail","arguments":{},"allow_basis":{}})),
            BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap(),
        ]).await;
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let before = pg_statement_counts::monotonic_total(&mut meter, "mailbox", "calls", "true").await;
        let docs: Value = serde_json::from_slice(&fixture.read_back(&committed).await).unwrap();
        let after = pg_statement_counts::monotonic_total(&mut meter, "mailbox", "calls", "true").await;
        assert_eq!(docs["docs"]["external_waits"], json!({"rev": committed.version.revision, "items": []}));
        assert_eq!(docs["docs"]["agent"]["suspended"], true);
        assert_eq!(after - before, 1, "an inbox wait needs no second snapshot or wait reads");
    }).await;
}

// @proves SV-03 SV-12
#[tokio::test]
async fn postgres_mixed_waits_reuse_the_authorized_blocks_but_keep_the_external_answer() {
    use anywhere_engine_store::store::{BlockStart, BlockingStore, ExternalWaitBlock, WaitStart};
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let mut model = model_call("mixed", "", vec![
            json!({"id":"mail", "name":"WaitMailbox", "arguments":{}}),
            json!({"id":"ask", "name":"Ask", "arguments":{}}),
        ]);
        model.content.insert("usage".into(), json!({"prompt_tokens":42,"completion_tokens":7}));
        let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
        let ask = BlockStart::Wait(WaitStart::External {
            block: ExternalWaitBlock { kind: "question".into(), payload: Map::new(), timeout_result: None }, deadline: None,
        });
        let committed = fixture.committed(&lease, version, &[
            row(RunRowKind::StepStarted, "start", json!({})), model,
            row(RunRowKind::ToolDispatched, "send-mail", json!({"call_id":"mail","arguments":{},"allow_basis":{}})),
            BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap(),
            row(RunRowKind::ToolDispatched, "send-ask", json!({"call_id":"ask","arguments":{},"allow_basis":{}})),
            ask.row("b-ask", "ask").unwrap(),
        ]).await;
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let before = pg_statement_counts::monotonic_total(&mut meter, "mixed_waits", "calls", "true").await;
        let docs: Value = serde_json::from_slice(&fixture.read_back(&committed).await).unwrap();
        let after = pg_statement_counts::monotonic_total(&mut meter, "mixed_waits", "calls", "true").await;
        let items = docs["docs"]["external_waits"]["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["block_id"], "b-ask");
        assert_eq!(items[0]["agent_id"], MAIN);
        assert!(after - before <= 6, "mixed waits used {} statements", after - before);
    }).await;
}

// @proves SV-03 SV-12
#[tokio::test]
async fn postgres_unrelated_publication_does_not_depend_on_pending_block_decoding() {
    use anywhere_engine_store::store::observe::ObserveError;
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let committed = fixture.committed(&lease, version, &metered_step("text", "answer")).await;
        let mut conn = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        for invalid in ["[".to_owned(), "[".repeat(9000)] {
            query("UPDATE view_agent SET blocks=$1 WHERE product_id=$2 AND session_id=$3 AND agent_id=$4")
                .bind(invalid).bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN)
                .execute(&mut conn).await.unwrap();
            let docs: Value = serde_json::from_slice(&fixture.read_back(&committed).await).unwrap();
            assert!(docs["docs"].get("external_waits").is_none());
            assert_eq!(docs["docs"]["timeline"].as_array().unwrap().len(), 1);
            // A read that actually requests the pending list must still reject it.
            use anywhere_engine_store::store::observe::{ObserveAuthorization, ObserveStore};
            let all = fixture.store.timeline_changes(ObserveAuthorization::Request(PRODUCT), fixture.target(), None).await;
            assert!(matches!(all, Err(ObserveError::Store(StoreError::InconsistentState))));
        }
    }).await;
}

// @proves SV-01 SV-03 V-20 R-06
#[tokio::test]
async fn postgres_multi_card_publications_use_one_authorized_read_for_distinct_floors() {
    use anywhere_engine_store::store::observe::{ObserveError, ObserveAuthorization, ObserveStore, RevisionFloor};
    isolated(|fixture| async move {
        let (lease, start) = fixture.start(None).await;
        let step = fixture.committed(&lease, start, &metered_step("first", "first reply")).await;
        let end = fixture.committed(&lease, step.version,
            &metered_close("second", "final \\ \0 雪", Some("why\n\""))).await;
        let from = start.revision as i64;
        let recent = step.version.revision as i64;
        let to = end.version.revision as i64;
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let read = |product: &'static str, floor| fixture.store.committed_docs(product, fixture.target(), floor, to);
        let before = pg_statement_counts::monotonic_total(&mut meter, "multi_card", "calls", "true").await;
        let (narrow, denied, wide) = tokio::join!(biased;
            read(PRODUCT.product_id, recent), read("other-product", from), read(PRODUCT.product_id, from),
        );
        let after = pg_statement_counts::monotonic_total(&mut meter, "multi_card", "calls", "true").await;
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        let narrow = narrow.unwrap();
        assert_eq!(narrow.encode().unwrap(), end.observation.as_ref().unwrap().encode().unwrap());
        let wide = wide.unwrap();
        assert_eq!(wide.coverage(), DocsCoverage { from_rev: from, to_rev: to });
        let snapshot = fixture.store.timeline_changes(ObserveAuthorization::Request(PRODUCT), fixture.target(),
            Some(RevisionFloor::After(from))).await.unwrap();
        let complete = anywhere_engine_store::store::observe::docs::DocsBatch::from_snapshot(
            DocsScope::new(fixture.target(), PRODUCT.product_id), from, snapshot,
        ).unwrap();
        let docs: Value = serde_json::from_slice(&wide.encode().unwrap()).unwrap();
        let expected: Value = serde_json::from_slice(&complete.encode().unwrap()).unwrap();
        assert_eq!(docs["docs"]["timeline"].as_array().unwrap().len(), 4);
        for key in ["agent", "timeline"] {
            assert_eq!(docs["docs"][key], expected["docs"][key]);
        }
        assert_eq!(after - before, 1, "the two intervals and denied slot must share one query");

        // A corrupt work card in the wider interval must not be skipped,
        // and must not invalidate a sibling whose floor excludes that card.
        let changed = query("UPDATE view_timeline SET payload=jsonb_set(payload::jsonb,
                    '{result_digest}', to_jsonb('tampered'::text))::text
             WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND rev=$4")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN).bind(recent)
            .execute(&mut meter).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        let (invalid, valid) = tokio::join!(biased;
            read(PRODUCT.product_id, from), read(PRODUCT.product_id, recent),
        );
        assert!(matches!(invalid, Err(ObserveError::Store(StoreError::InconsistentState))));
        assert_eq!(valid.unwrap().encode().unwrap(), narrow.encode().unwrap());
    }).await;
}

// @proves SV-01 SV-03 V-20
#[tokio::test]
async fn postgres_multi_card_budget_never_publishes_a_truncated_interval() {
    use anywhere_engine_store::store::observe::{MAX_TIMELINE_CHANGES, ObserveError, docs::MAX_DOCS_BATCH_BYTES};
    isolated(|fixture| async move {
        let (lease, start) = fixture.start(None).await;
        let step = fixture.committed(&lease, start, &metered_step("first", "start")).await;
        let end = fixture.committed(&lease, step.version, &metered_step("second", "finish")).await;
        let from = start.revision as i64;
        let recent = step.version.revision as i64;
        let to = end.version.revision as i64;
        let read = |floor| fixture.store.committed_docs(PRODUCT.product_id, fixture.target(), floor, to);
        let expected = read(from).await.unwrap().encode().unwrap();
        let last = read(recent).await.unwrap().encode().unwrap();
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        // Whitespace grows the stored representation without changing the
        // document. One slot no longer fits its share of the grouped reply.
        let pad = "UPDATE view_timeline SET payload = payload || repeat(' ', $1)
                   WHERE product_id=$2 AND session_id=$3 AND agent_id=$4 AND rev=$5";
        let before = (MAX_DOCS_BATCH_BYTES / 2) as i32;
        let changed = query(pad).bind(before).bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN)
            .bind(recent).execute(&mut meter).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let start_calls = pg_statement_counts::monotonic_total(&mut meter, "wide_calls", "calls", "true").await;
        let start_rows = pg_statement_counts::monotonic_total(&mut meter, "wide_rows", "rows", "true").await;
        let (wide, narrow) = tokio::join!(biased; read(from), read(recent));
        let calls = pg_statement_counts::monotonic_total(&mut meter, "wide_calls", "calls", "true").await - start_calls;
        let returned = pg_statement_counts::monotonic_total(&mut meter, "wide_rows", "rows", "true").await - start_rows;
        assert_eq!(calls, 4, "one probe and one fresh snapshot with BEGIN and COMMIT");
        assert_eq!(returned, 3, "two probe rows, only the wide request is re-read");
        assert_eq!(wide.unwrap().encode().unwrap(), expected);
        assert_eq!(narrow.unwrap().encode().unwrap(), last);
        query(pad).bind(before).bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN)
            .bind(recent).execute(&mut meter).await.unwrap();
        let (wide, narrow) = tokio::join!(biased; read(from), read(recent));
        assert!(matches!(wide, Err(ObserveError::FrameTooLarge)));
        assert_eq!(narrow.unwrap().encode().unwrap(), last);

        // At the count ceiling every coordinate must survive. The sentinel
        // beyond it is an error, not permission to return the first page.
        // Give the extra coordinates their own payloads; the originating
        // content card's integrity proof is bound to its original key.
        let add = "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key,
                       last_seq, rev, run_id, step, kind, payload)
                   SELECT product_id, session_id, agent_id, seq+n, idx, 'card:'||(seq+n)||':reasoning',
                       last_seq+n, rev, run_id, step, 'model.call.reasoning', json_build_object('reasoning', n::text)::text
                   FROM view_timeline CROSS JOIN generate_series($1::bigint,$2::bigint) n
                   WHERE product_id=$3 AND session_id=$4 AND agent_id=$5 AND rev=$6 AND seq=$7";
        let max = MAX_TIMELINE_CHANGES as i64;
        for (lo, hi) in [(1, max-1), (max, max)] {
            let added = query(add).bind(lo).bind(hi).bind(PRODUCT.product_id).bind(&fixture.session)
                .bind(MAIN).bind(to).bind(end.version.journal_seq as i64 - 1).execute(&mut meter).await.unwrap();
            assert_eq!(added.rows_affected(), (hi - lo + 1) as u64);
            let result = read(recent).await;
            if hi < max {
                let all: Value = serde_json::from_slice(&result.unwrap().encode().unwrap()).unwrap();
                assert_eq!(all["docs"]["timeline"].as_array().unwrap().len(), MAX_TIMELINE_CHANGES);
            } else {
                assert!(matches!(result, Err(ObserveError::ChangeLimitExceeded)));
            }
        }
    }).await;
}

// @proves SV-03 V-20 R-06
#[tokio::test]
async fn postgres_metered_single_card_publication_needs_no_explicit_snapshot() {
    use anywhere_engine_store::store::observe::{ObserveAuthorization, ObserveStore, RevisionFloor};
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let mut model = batch::model_call("proposal", "", vec![json!({
            "id":"call", "name":"Read", "arguments":{},
        })]);
        model.content.insert("usage".into(), json!({"prompt_tokens":42,"completion_tokens":7}));
        let committed = fixture.committed(&lease, version, &[
            row(RunRowKind::StepStarted, "started", json!({})), model,
            row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":"call","arguments":{},"allow_basis":{}})),
        ]).await;
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let before = pg_statement_counts::monotonic_total(&mut meter, "single_card", "calls", "true").await;
        let docs: Value = serde_json::from_slice(&fixture.read_back(&committed).await).unwrap();
        let after = pg_statement_counts::monotonic_total(&mut meter, "single_card", "calls", "true").await;
        assert_eq!(after - before, 1, "one committed statement already provides the entire interval");
        let complete = fixture.store.timeline_changes(ObserveAuthorization::Request(PRODUCT), fixture.target(),
            Some(RevisionFloor::After(committed.previous.revision as i64))).await.unwrap();
        let complete = anywhere_engine_store::store::observe::docs::DocsBatch::from_snapshot(
            DocsScope::new(fixture.target(), PRODUCT.product_id), committed.previous.revision as i64, complete,
        ).unwrap();
        let complete: Value = serde_json::from_slice(&complete.encode().unwrap()).unwrap();
        for key in ["agent", "timeline"] {
            assert_eq!(docs["docs"][key], complete["docs"][key], "single statement and full snapshot agree");
        }
    }).await;
}

// @proves SV-03 R-06
#[tokio::test]
async fn postgres_optional_estimate_failure_uses_the_complete_publication() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let committed = fixture.committed(&lease, version, &[
            row(RunRowKind::StepStarted, "started", json!({})),
            batch::model_call("proposal", "", vec![json!({"id":"call","name":"Read","arguments":{}})]),
            row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":"call","arguments":{},"allow_basis":{}})),
        ]).await;
        let mut control = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        for broken in ["{broken", r#"{"role":"unknown"}"#] {
            query("UPDATE view_context SET message=$1 WHERE product_id=$2 AND session_id=$3 AND seq=$4")
                .bind(broken).bind(PRODUCT.product_id).bind(&fixture.session).bind(version.journal_seq as i64)
                .execute(&mut control).await.unwrap();
            let read = fixture.store.committed_docs(PRODUCT.product_id, fixture.target(),
                committed.previous.revision as i64, committed.version.revision as i64).await.unwrap();
            let docs: Value = serde_json::from_slice(&read.encode().unwrap()).unwrap();
            assert!(docs["docs"]["agent"]["context_usage"]["used"].is_null());
            assert_eq!(docs["docs"]["timeline"].as_array().unwrap().len(), 1);
        }
    }).await;
}

// @proves SV-03 R-06
#[tokio::test]
async fn postgres_inline_context_budget_reopens_the_complete_snapshot_at_exact_limits() {
    for (rows, bytes, inline) in [(32, 8192, true), (33, 8192, false), (32, 8193, false)] {
        isolated(move |fixture| async move {
            // Real accepted inputs provide all prior message coordinates.
            for i in 0..rows - 2 {
                fixture.store.submit_pending_message(PreparedUserMessage {
                    agent_id: "", ..fixture.input(&format!("input-{i}"), None)
                }).await.unwrap();
            }
            let (lease, version) = fixture.start(None).await;
            let committed = fixture.committed(&lease, version, &[
                row(RunRowKind::StepStarted, "started", json!({})),
                batch::model_call("proposal", "", vec![json!({"id":"call","name":"Read","arguments":{}})]),
                row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":"call","arguments":{},"allow_basis":{}})),
            ]).await;
            let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
            query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
            let overhead = json!({"role":"user","content":""}).to_string().len();
            let message = json!({"role":"user","content":"x".repeat(bytes - overhead)}).to_string();
            assert_eq!(message.len(), bytes);
            query("UPDATE view_context SET message=$1 WHERE product_id=$2 AND session_id=$3 AND seq=$4")
                .bind(&message).bind(PRODUCT.product_id).bind(&fixture.session).bind(version.journal_seq as i64)
                .execute(&mut meter).await.unwrap();
            let count: i64 = sqlx_core::query_scalar::query_scalar("SELECT count(*) FROM view_context")
                .fetch_one(&mut meter).await.unwrap();
            assert_eq!(count, rows);
            let before = pg_statement_counts::monotonic_total(&mut meter, "context_limit", "calls", "true").await;
            let docs: Value = serde_json::from_slice(&fixture.read_back(&committed).await).unwrap();
            let after = pg_statement_counts::monotonic_total(&mut meter, "context_limit", "calls", "true").await;
            assert_eq!(docs["docs"]["timeline"].as_array().unwrap().len(), 1);
            if inline { assert_eq!(after - before, 1, "exactly within both limits"); }
            else { assert!(after - before >= 4, "over-budget context requires a fresh complete read"); }
        }).await;
    }
}

// @proves C-02 C-03 C-05 CF-30 R-06
#[tokio::test]
async fn postgres_large_config_inline_dispatch_matches_the_reader_and_replays() {
    use anywhere_engine_store::store::{OutputMaskFactory, observe::OutputMask};

    for (wired, metered) in [(false, true), (true, true), (true, false)] {
        isolated(move |mut fixture| async move {
            if wired {
                fixture.store = fixture.store.with_output_mask_factory(OutputMaskFactory::new(|config| {
                    let term = config.get("model_output_redaction")?.as_array()?.first()?.as_str()?.to_owned();
                    Some(OutputMask::new(move |text| text.replace(&term, "[redacted]")))
                }));
            }
            let mut config = config();
            config.insert("system_prompt".into(), json!("fixture-prompt ".repeat(4_400)));
            config.insert("model_output_redaction".into(), json!(["fixture-hidden"]));
            config.insert("devices".into(), json!({"list":[{"id":"fixture-device", "type":"local", "root":"/fixture"}]}));
            config.insert("workspaces".into(), json!({"active":"root", "list":[
                {"id":"root", "path":"/fixture", "device":"fixture-device"},
            ]}));
            let (lease, version) = fixture.start(Some(&config)).await;
            let mut control = PgConnection::connect_with(&fixture.scoped).await.unwrap();
            let config_size: i32 = sqlx_core::query_scalar::query_scalar(
                "SELECT octet_length(config) FROM view_agent WHERE product_id=$1 AND session_id=$2 AND agent_id=$3",
            )
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN)
            .fetch_one(&mut control).await.unwrap();
            assert!(config_size >= 65_000, "{config_size} config bytes");
            let mut model = batch::model_call("large", "a fixture-hidden answer", vec![
                json!({"id":"tool-card", "name":"fixture", "arguments":{"path":"fixture-hidden"}}),
            ]);
            if metered {
                model.content.insert("usage".into(), json!({"prompt_tokens":100, "completion_tokens":10}));
            }
            let rows = [
                row(RunRowKind::StepStarted, "large-started", json!({})),
                model,
                row(RunRowKind::ToolDispatched, "large-dispatch", json!({
                    "call_id":"tool-card", "arguments":{"path":"fixture-hidden"}, "allow_basis":{},
                })),
            ];
            let dispatched = fixture.committed(&lease, version, &rows).await;
            let docs: Value = if metered {
                assert_same_as_reader(&fixture, &dispatched).await
            } else {
                assert!(dispatched.observation.is_none(), "the reader still owns the context estimate");
                serde_json::from_slice(&fixture.read_back(&dispatched).await).unwrap()
            };
            let agent = &docs["docs"]["agent"];
            assert_eq!(agent["model"]["id"], "fixture-model");
            assert_eq!(agent["permission"]["preset"], "workspace");
            assert_eq!(agent["workspace"]["cwd"], "/fixture");
            assert_eq!(agent["context_usage"]["window"], 200_000);
            let timeline = docs["docs"]["timeline"].as_array().unwrap();
            let tool = timeline.iter().find(|entry| entry["entry_key"] == "tool:tool-card").unwrap();
            assert_eq!(tool["kind"], "tool.dispatched");
            let text = serde_json::to_string(&docs).unwrap();
            assert!(!text.contains("fixture-prompt "));
            assert_eq!(text.contains("fixture-hidden"), !wired);
            assert_eq!(text.contains("[redacted]"), wired);
            assert!(matches!(
                fixture.commit(&lease, version, &rows).await.unwrap(),
                RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == dispatched.version
            ));
            let denied = fixture.store.committed_docs(
                "foreign-product", fixture.target(), version.revision as i64, dispatched.version.revision as i64,
            ).await;
            assert!(matches!(denied, Err(anywhere_engine_store::store::observe::ObserveError::Store(StoreError::AgentNotFound))));
        }).await;
    }
}

// @proves C-03 C-05 R-06
#[tokio::test]
async fn postgres_nonterminal_tool_result_updates_its_card_in_the_batch() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let dispatched = fixture
            .committed(
                &lease,
                version,
                &[
                    row(RunRowKind::StepStarted, "tool-started", json!({})),
                    batch::model_call(
                        "tool-model",
                        "",
                        vec![json!({"id": "tool-card", "name": "fixture", "arguments": {}})],
                    ),
                    row(
                        RunRowKind::ToolDispatched,
                        "tool-dispatch",
                        json!({"call_id": "tool-card", "arguments": {}, "allow_basis": {}}),
                    ),
                ],
            )
            .await;
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        // A fresh deployment can accumulate thousands of cards for the same
        // product before its first auto-analyze. Updating one session must
        // not visit the entire product while statistics are still cold.
        query("ALTER TABLE view_timeline SET (autovacuum_enabled = false)").execute(&mut meter).await.unwrap();
        query("INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx,
                    entry_key, last_seq, rev, kind, payload)
               SELECT $1, 'unrelated-' || n, 'main', 1, 0, 'tool:tool-card', 1, 1,
                    'tool.dispatched', repeat(' ', 1024) || '{}' FROM generate_series(1, 4096) AS n")
            .bind(PRODUCT.product_id).execute(&mut meter).await.unwrap();
        let pages = "shared_blks_hit + shared_blks_read";
        let initial = pg_statement_counts::monotonic_total(&mut meter, "tool_update", pages, "true").await;
        let closed = fixture
            .committed(
                &lease,
                dispatched.version,
                &[
                    row(
                        RunRowKind::ToolEnded,
                        "tool-result",
                        json!({
                            "call_id": "tool-card", "outcome": "completed",
                            "message": {"role": "tool", "tool_call_id": "tool-card", "content": "done"},
                        }),
                    ),
                    row(RunRowKind::StepEnded, "tool-step-end", json!({"outcome": "completed"})),
                ],
            )
            .await;
        let updated = pg_statement_counts::monotonic_total(&mut meter, "tool_update", pages, "true").await;
        assert!(updated - initial < 384, "one tool-result commit accessed {} pages", updated - initial);
        let before = pg_statement_counts::monotonic_total(&mut meter, "publication", "calls", "true").await;
        let docs: Value = serde_json::from_slice(&fixture.read_back(&closed).await).unwrap();
        let after = pg_statement_counts::monotonic_total(&mut meter, "publication", "calls", "true").await;
        let timeline = docs["docs"]["timeline"].as_array().unwrap();
        assert!(timeline.iter().any(|entry| entry["entry_key"] == "tool:tool-card" && entry["kind"] == "tool.ended"));
        assert!(after - before <= 4, "tool publication issued {} statements", after - before);

        // Same target, two different windows, plus a denied owner between them.
        // Every answer must agree with its own single-reader snapshot. A missing
        // slot cannot shift the remaining replies or authorize another product.
        let from = dispatched.previous.revision as i64;
        let to = closed.version.revision as i64;
        let read = |product: &'static str, floor, minimum| {
            fixture.store.committed_docs(product, fixture.target(), floor, minimum)
        };
        let whole = read(PRODUCT.product_id, from, to).await.unwrap().encode().unwrap();
        let before = pg_statement_counts::monotonic_total(&mut meter, "publication", "calls", "true").await;
        let (first, denied, second, future) = tokio::join!(biased;
            fixture.read_back(&closed),
            read("foreign-product", from, to),
            read(PRODUCT.product_id, from, to),
            read(PRODUCT.product_id, from, to + 1),
        );
        let after = pg_statement_counts::monotonic_total(&mut meter, "publication", "calls", "true").await;
        assert_eq!(serde_json::from_slice::<Value>(&first).unwrap(), docs);
        assert_eq!(second.unwrap().encode().unwrap(), whole);
        use anywhere_engine_store::store::observe::ObserveError;
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(matches!(future, Err(ObserveError::Store(StoreError::InconsistentState))));
        assert!(after - before <= 5, "four publication requests took {} statements", after - before);
    })
    .await;
}

// @proves C-03
#[tokio::test]
async fn postgres_exact_replays_carry_no_observation() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        // The original commit announced its interval.
        let closed = fixture
            .committed(&lease, version, &metered_close("fast", "the final answer", None))
            .await;
        assert!(closed.observation.is_some());
        // Its exact replay confirms and publishes nothing new.
        let RunCommitOutcome::AlreadyCommitted {
            receipt: ReplayReceipt { version, .. },
        } = fixture
            .commit(&lease, version, &metered_close("fast", "the final answer", None))
            .await
            .unwrap()
        else {
            panic!("the same batch replays exactly")
        };
        assert_eq!(version, closed.version);
    })
    .await;
}

// @proves C-03 SV-10
#[tokio::test]
async fn postgres_subagent_text_close_leaves_the_reader_the_batch() {
    isolated(|fixture| async move {
        let (lease, version) = fixture.start(None).await;
        let version = fixture.dispatch_child(&lease, version).await;
        // The main agent ends its Run right after the dispatching step.
        fixture
            .committed(
                &lease,
                version,
                &[batch::run_ended("run-end")],
            )
            .await;

        // The delivery creates the child, whose Run then ends with a text-only
        // final batch of its own.
        let due = fixture
            .store
            .due_deliveries(fixture.store.delivery_scan_boundary().await.unwrap(), None, 2)
            .await
            .unwrap();
        let [pending] = due.as_slice() else { panic!("one real child delivery") };
        let claim = fixture.store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
        let DeliveryEffect::Applied { agent_id: child, inbox: Some(_), .. } = fixture
            .store
            .apply_delivery(&claim, "delivery-node")
            .await
            .unwrap()
        else {
            panic!("the delivery creates the child and its initial input");
        };
        let child_lease = fixture
            .store
            .acquire_lease(&fixture.session, &child, "child-node")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = fixture
            .store
            .open_run(&fixture.session, &child, "child-run", &child_lease)
            .await
            .unwrap()
            .unwrap();
        let outcome = fixture
            .store
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &fixture.session,
                agent_id: &child,
                run_id: "child-run",
                lease: &child_lease,
                expected: opened.snapshot.version,
                rows: &metered_close("child", "the child's answer", None),
            })
            .await
            .unwrap();
        let RunCommitOutcome::Committed { delta, parent_revision: Some(parent), .. } = outcome else {
            panic!("the child's final batch commits");
        };
        assert!(
            delta.observation.is_none(),
            "a subagent's documents reach its watcher through the reader"
        );

        // SV-10: only the child changed. Both intervals are served by one
        // authorized statement, including the completed child's public preview.
        let rev = parent.revision;
        let parent_read = |product: &'static str, from, min| {
            fixture.store.committed_parent_docs(product, fixture.target(), from, min)
        };
        let full = |from| fixture.store.committed_docs(PRODUCT.product_id, fixture.target(), from, rev);
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut meter).await.unwrap();
        let start = pg_statement_counts::monotonic_total(&mut meter, "parent_full", "calls", "true").await;
        let expected = full(rev - 1).await.unwrap().encode().unwrap();
        let end = pg_statement_counts::monotonic_total(&mut meter, "parent_full", "calls", "true").await;
        let docs: Value = serde_json::from_slice(&expected).unwrap();
        assert_eq!(docs["docs"]["external_waits"], json!({"rev": rev, "items": []}));
        assert!(end - start <= 5, "full parent read used {} statements including the first probe", end - start);
        let before = pg_statement_counts::monotonic_total(&mut meter, "parent_docs", "calls", "true").await;
        let (one, two) = tokio::join!(biased;
            parent_read(PRODUCT.product_id, rev - 1, rev),
            parent_read(PRODUCT.product_id, rev - 2, rev - 1),
        );
        let after = pg_statement_counts::monotonic_total(&mut meter, "parent_docs", "calls", "true").await;
        assert_eq!(one.unwrap().encode().unwrap(), expected);
        assert_eq!(two.unwrap().encode().unwrap(), full(rev - 2).await.unwrap().encode().unwrap());
        assert_eq!(after - before, 1, "one parent-directory statement for both child changes");

        // A wider interval includes the parent's own close and cannot be
        // represented by a directory update. A denied slot must stay denied.
        use anywhere_engine_store::store::observe::ObserveError;
        let from = version.revision as i64;
        let (wide, denied, valid, future) = tokio::join!(biased;
            parent_read(PRODUCT.product_id, from, rev),
            parent_read("another-product", rev - 1, rev),
            parent_read(PRODUCT.product_id, rev - 1, rev),
            parent_read(PRODUCT.product_id, rev - 1, rev + 1),
        );
        assert_eq!(wide.unwrap().encode().unwrap(), full(from).await.unwrap().encode().unwrap());
        assert_eq!(valid.unwrap().encode().unwrap(), expected);
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(matches!(future, Err(ObserveError::Store(StoreError::InconsistentState))));
    })
    .await;
}

// @proves L-04 R-06
#[tokio::test]
async fn postgres_dispatch_checks_only_the_requested_session() {
    use anywhere_engine_store::store::{ConfigProvenanceScope, ConfigProvenanceStore};
    isolated(|fixture| async move {
        let (lease, _) = fixture.start(None).await;
        let mut meter = PgConnection::connect_with(&fixture.scoped).await.unwrap();
        query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public")
            .execute(&mut meter).await.unwrap();
        let seq: i64 = sqlx_core::query_scalar::query_scalar(
            "SELECT config_seq FROM view_agent WHERE product_id=$1 AND session_id=$2 AND agent_id=$3",
        ).bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN).fetch_one(&mut meter).await.unwrap();
        query("INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                   metadata, folded_through, rev, agent_rev, inbox_rev, config_seq, source_principal)
               SELECT product_id, 'unrelated-' || n, agent_id, 'created', 'idle',
                   repeat(' ', 1024) || '{}', folded_through, rev, agent_rev, inbox_rev, config_seq, source_principal
               FROM view_agent CROSS JOIN generate_series(1, 2048) AS n
               WHERE product_id=$1 AND session_id=$2 AND agent_id=$3")
            .bind(PRODUCT.product_id).bind(&fixture.session).bind(MAIN).execute(&mut meter).await.unwrap();
        query("ANALYZE view_agent").execute(&mut meter).await.unwrap();
        let scope = ConfigProvenanceScope {
            product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: MAIN,
            config_seq: std::num::NonZeroU64::new(seq.try_into().unwrap()).unwrap(),
        };
        let pages = "shared_blks_hit + shared_blks_read";
        let before = pg_statement_counts::monotonic_total(&mut meter, "credentials", pages, "true").await;
        for _ in 0..8 {
            let source = fixture.store.dispatch_config_provenance(scope, &lease).await.unwrap().unwrap();
            assert_eq!(source.product_id, PRODUCT.product_id);
        }
        let after = pg_statement_counts::monotonic_total(&mut meter, "credentials", pages, "true").await;
        assert!(after - before <= 8 * 48, "eight dispatch checks accessed {} pages", after - before);
    }).await;
}
