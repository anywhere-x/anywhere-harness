#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @proves A-05 W-04 W-06 W-07 D-05 D-06

use std::{
    env,
    num::NonZeroU32,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ApprovalAnswer, ApprovalReviewer, ApprovedAction, BlockEnd,
        BlockInvalidArgument, BlockPatrolKind, BlockResolution, BlockRun, BlockStart, BlockTarget,
        BlockingStore, CommittedToolState, ContextCoordinate, CreateSessionWithBackground,
        CreationBackground, ExternalWaitBlock, LeaseStatus,
        LeaseStore, LeaseToken, MessageAdmission, NewSession, OpenedRun, OpenedRunKind,
        PendingCompactionConfig, PreparedUserMessage,
        ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission,
        StopAgent, StopOutcome, StopStore,
        StoreError, SuspendOutcome, WaitAnswer, WaitEnd, WaitResult, WaitStart, WakeLookup, WakeStore,
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const AGENT: &str = "m";
const RUN: &str = "pg-block-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "pg-block-owner",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: &str = "pg-block-other";

type BlockColumns = (Option<String>, Option<f64>, Option<bool>);

struct Fixture {
    first: PostgresProvider,
    second: PostgresProvider,
    inspect: PgConnection,
    session: String,
    first_name: String,
    options: PgConnectOptions,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|c| c.is_ascii_hexdigit()));
    let schema = format!("blocking_contract_{suffix}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let first_name = format!("{schema}-worker");
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let first = PostgresProvider::connect(scoped.clone().application_name(&first_name), NonZeroU32::MIN, budget).await.unwrap();
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget).await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        for id in [PRODUCT.product_id, OTHER] {
            query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', 'fixture')")
                .bind(id).execute(&mut inspect).await.unwrap();
        }
        let SessionAdmission::Created(session) = first.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None, },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fixture must create a new session") };
        test(Fixture { first, second, inspect, session, first_name, options: scoped }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry; the system prompt (NUL included) is the main agent's own field. A
/// session's first product input is the one that declares its configuration.
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "system_prompt": "before\u{0}after",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

impl Fixture {
    /// Queue one input through the current entry. The public entry addresses
    /// the session: the main agent is located inside the write transaction.
    async fn send(&self, id: &str, body: &str) {
        let config = declaration();
        let (located, scheduled) = self
            .second
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: id,
                body,
                title: None,
                config: &config,
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(located, AGENT, "the main agent is located inside the write");
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the input {id:?} is a new delivery, got {:?}",
            scheduled.admission
        );
    }

    async fn lease(&self, store: &PostgresProvider) -> LeaseToken {
        store
            .acquire_lease(&self.session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    async fn open(&self, store: &PostgresProvider, token: &LeaseToken) -> OpenedRun {
        store
            .open_run(&self.session, AGENT, RUN, token)
            .await
            .unwrap()
            .unwrap()
    }

    async fn begin(&self, calls: &[&str]) -> (LeaseToken, RunVersion) {
        self.send("initial", "Start run").await;
        self.begin_after_input(calls).await
    }

    async fn begin_after_input(&self, calls: &[&str]) -> (LeaseToken, RunVersion) {
        let lease = self.lease(&self.first).await;
        let opened = self.open(&self.first, &lease).await;
        assert_eq!(opened.kind, OpenedRunKind::Started);
        assert_eq!(
            opened.snapshot.context_coordinates,
            [ContextCoordinate {
                seq: opened.snapshot.version.journal_seq,
                idx: 0
            }]
        );
        let rows = [
            draft(RunRowKind::StepStarted, "step-1", json!({})),
            draft(
                RunRowKind::ModelCall,
                "model-1",
                json!({
                    "outcome":"completed", "attempts":1, "retries":[],
                    "usage":{"prompt_tokens":80, "completion_tokens":20},
                    "message":{"role":"assistant", "content":"tool\u{0}call", "tool_calls": calls.iter().map(|id|
                        json!({"id":id, "name":"Read", "arguments":{"path":"fixture"}})).collect::<Vec<_>>()}
                }),
            ),
        ];
        let RunCommitOutcome::Committed { version, delta, .. } = self
            .first
            .commit_run(self.batch(&lease, opened.snapshot.version, &rows))
            .await
            .unwrap()
        else {
            panic!("fresh model commit");
        };
        assert_eq!(delta.context_used, Some(100));
        assert_eq!(
            delta.message_coordinates,
            [ContextCoordinate {
                seq: version.journal_seq,
                idx: 0
            }]
        );
        (lease, version)
    }

    fn batch<'a>(
        &'a self,
        lease: &'a LeaseToken,
        expected: RunVersion,
        rows: &'a [RunCommitRow],
    ) -> RunCommit<'a> {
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

    async fn commit(
        &self,
        token: &LeaseToken,
        version: RunVersion,
        rows: &[RunCommitRow],
    ) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self
            .first
            .commit_run(self.batch(token, version, rows))
            .await
            .unwrap()
        else {
            panic!("fresh commit");
        };
        version
    }

    fn target<'a>(&'a self, block_id: &'a str) -> BlockTarget<'a> {
        BlockTarget {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: AGENT,
            block_id,
        }
    }

    fn run<'a>(&'a self, lease: &'a LeaseToken) -> BlockRun<'a> {
        BlockRun {
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease,
        }
    }

    async fn columns(&mut self) -> BlockColumns {
        query_as("SELECT blocks, block_deadline, block_inbox_wait FROM view_agent WHERE session_id = $1 AND agent_id = $2")
            .bind(&self.session).bind(AGENT).fetch_one(&mut self.inspect).await.unwrap()
    }

    async fn facts_after(&mut self, seq: u64) -> Vec<(String, Value)> {
        query_as::<_, (String, String)>("SELECT type, content FROM journal WHERE session_id = $1 AND agent_id = $2 AND seq > $3 ORDER BY seq")
            .bind(&self.session).bind(AGENT).bind(i64::try_from(seq).unwrap()).fetch_all(&mut self.inspect).await.unwrap()
            .into_iter().map(|(kind, raw)| (kind, serde_json::from_str(&raw).unwrap())).collect()
    }
}

fn draft(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn dispatch(id: &str) -> RunCommitRow {
    draft(
        RunRowKind::ToolDispatched,
        &format!("dispatch-{id}"),
        json!({"call_id":id, "arguments":{}, "allow_basis":{"basis":"fixture"}}),
    )
}

fn approval(name: &str, reviewer: ApprovalReviewer, deadline: f64) -> BlockStart {
    BlockStart::Approval {
        action: ApprovedAction {
            name: name.into(),
            title: "Read fixture".into(),
            arguments: Map::from_iter([("path".into(), json!("approved\u{0}path"))]),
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

fn external(deadline: Option<f64>) -> BlockStart {
    BlockStart::Wait(WaitStart::External {
        block: ExternalWaitBlock {
            kind: "question".into(),
            payload: Map::new(),
        timeout_result: None,
        },
        deadline,
    })
}

#[tokio::test]
async fn only_the_exact_current_product_answers_and_a_parked_run_resumes_once() {
    isolated(|mut f| async move {
        let (lease, base) = f.begin(&["ask", "wait"]).await;
        let deadline = f.first.block_clock().await.unwrap() + 120.0;
        assert!(deadline.is_finite() && deadline > 1.0);
        let wrong_name = approval("Other", ApprovalReviewer::User, deadline)
            .row("b-ask", "ask")
            .unwrap();
        assert!(matches!(
            f.first
                .commit_run(f.batch(&lease, base, &[wrong_name]))
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(f.columns().await, (None, None, None));
        assert!(f.facts_after(base.journal_seq).await.is_empty());

        let request = approval("Read", ApprovalReviewer::User, deadline);
        let started = f
            .commit(
                &lease,
                base,
                &[
                    request.row("b-ask", "ask").unwrap(),
                    dispatch("wait"),
                    external(None).row("b-wait", "wait").unwrap(),
                ],
            )
            .await;
        let (blocks, next, inbox) = f.columns().await;
        assert!(blocks.is_some());
        assert_eq!((next, inbox), (Some(deadline), None));
        assert!(matches!(
            f.first
                .suspend_run_guarded(
                    f.run(&lease),
                    RunWriteGuard::new(|| Err(StoreError::LeaseDenied))
                )
                .await,
            Err(StoreError::LeaseDenied)
        ));
        assert_eq!(
            f.first.suspend_run(f.run(&lease)).await.unwrap(),
            SuspendOutcome::Parked
        );
        assert_eq!(
            f.first
                .lease_status(&f.session, AGENT, &lease)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );
        assert!(
            f.second
                .wake_targets(&[WakeLookup { product_id: PRODUCT.product_id, session_id: &f.session, agent_id: AGENT }])
                .await
                .unwrap()
                .is_empty()
        );
        assert!(f.second.runnable_agents(4).await.unwrap().is_empty());
        assert!(
            f.second
                .runnable_page(4, None)
                .await
                .unwrap()
                .targets
                .is_empty()
        );
        let stale_claim = f.lease(&f.second).await;
        assert!(
            f.second
                .open_run(&f.session, AGENT, "stale-claim", &stale_claim)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            f.second
                .lease_status(&f.session, AGENT, &stale_claim)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );

        let other = BlockTarget {
            product: ProductSource {
                product_id: OTHER,
                ..PRODUCT
            },
            ..f.target("b-ask")
        };
        assert!(matches!(
            f.second.approve(other, ApprovalAnswer::Approved).await,
            Err(StoreError::Forbidden)
        ));
        for product in [
            ProductSource {
                product_auth_version: 2,
                ..PRODUCT
            },
            ProductSource {
                product_key_version: 2,
                ..PRODUCT
            },
            ProductSource {
                expires_at: 1.0,
                ..PRODUCT
            },
        ] {
            assert!(matches!(
                f.second
                    .approve(
                        BlockTarget {
                            product,
                            ..f.target("b-ask")
                        },
                        ApprovalAnswer::Approved
                    )
                    .await,
                Err(StoreError::UnverifiedProduct)
            ));
        }
        assert_eq!(
            f.second
                .approve(f.target("missing"), ApprovalAnswer::Approved)
                .await
                .unwrap(),
            BlockResolution::NotFound
        );
        assert_eq!(
            f.second
                .resolve(f.target("b-ask"), WaitAnswer::Cancelled)
                .await
                .unwrap(),
            BlockResolution::InvalidArgument(BlockInvalidArgument::NotToolWait)
        );
        assert!(f.facts_after(started.journal_seq).await.is_empty());

        let answer = f
            .second
            .approve(f.target("b-ask"), ApprovalAnswer::Approved)
            .await
            .unwrap();
        assert!(matches!(
            answer,
            BlockResolution::Resolved { wake: false, .. }
        ));
        let (blocks, next, inbox) = f.columns().await;
        assert!(blocks.is_some());
        assert_eq!((next, inbox), (None, None));
        let answer = f
            .second
            .resolve(
                f.target("b-wait"),
                WaitAnswer::Resolved {
                    content: "answer\u{0}tail".into(),
                },
            )
            .await
            .unwrap();
        let BlockResolution::Resolved {
            version,
            wake: true,
        } = answer
        else {
            panic!("last answer must wake");
        };
        f.inspect.execute("ALTER TABLE journal RENAME TO unavailable_journal").await.unwrap();
        let repeated_wait = f.first.resolve(f.target("b-wait"), WaitAnswer::Cancelled).await;
        let repeated_approval = f.first.approve(f.target("b-ask"), ApprovalAnswer::Approved).await;
        f.inspect.execute("ALTER TABLE unavailable_journal RENAME TO journal").await.unwrap();
        assert_eq!(
            repeated_wait.unwrap(),
            BlockResolution::AlreadyResolved
        );
        assert_eq!(
            repeated_approval.unwrap(),
            BlockResolution::AlreadyResolved
        );
        assert_eq!(f.columns().await, (None, None, None));
        let new = f.lease(&f.second).await;
        let reopened = f.open(&f.second, &new).await;
        assert_eq!(reopened.kind, OpenedRunKind::Resumed);
        assert_eq!(reopened.snapshot.version, version);
        assert_eq!(reopened.snapshot.compaction.context_used, Some(100));
        let open = reopened.snapshot.open_step.unwrap();
        let CommittedToolState::Blocked { block } = &open.tools[0].state else {
            panic!("approval checkpoint");
        };
        assert_eq!(block.start, request);
        assert_eq!(block.started_seq, base.journal_seq + 1);
        let CommittedToolState::Blocked { block } = &open.tools[1].state else {
            panic!("wait checkpoint");
        };
        assert_eq!(
            block.end,
            Some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::External {
                content: "answer\u{0}tail".into()
            })))
        );
    })
    .await;
}

#[tokio::test]
async fn comparison_clock_expires_a_block_and_keeps_the_end_fact_on_the_database_clock() {
    isolated(|mut fixture| async move {
        let (lease, version) = fixture.begin(&["clock-approval"]).await;
        let deadline = fixture.first.block_clock().await.unwrap() + 120.0;
        let start = approval("Read", ApprovalReviewer::User, deadline)
            .row("clock-block", "clock-approval").unwrap();
        fixture.commit(&lease, version, &[start]).await;
        assert!(fixture.second.patrol_blocks(BlockPatrolKind::Deadline, 1, None)
            .await.unwrap().changes.is_empty());

        let shifted = PostgresProvider::connect_with_test_clock_offset(
            fixture.options, NonZeroU32::MIN, Duration::from_secs(10), 180.0,
        ).await.unwrap();
        let page = shifted.patrol_blocks(BlockPatrolKind::Deadline, 1, None).await.unwrap();
        assert_eq!(page.changes.len(), 1);
        let ended: f64 = query_scalar(
            "SELECT occurred_at FROM journal WHERE session_id = $1 AND type = 'approval.ended'",
        ).bind(&fixture.session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert!(ended < deadline);
    }).await;
}

// @proves P-02 W-06 D-05
#[tokio::test]
async fn first_patrol_pages_share_discovery_only_when_no_deadline_is_due() {
    use pg_statement_counts::monotonic_total;
    isolated(|mut f| async move {
        f.inspect.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
        let before = monotonic_total(&mut f.inspect, "block_round", "calls", "true").await;
        let (kind, page) = f.second.patrol_block_head(0).await.unwrap();
        assert_eq!(page, Default::default());
        if kind == BlockPatrolKind::Deadline {
            assert_eq!(f.second.patrol_blocks(BlockPatrolKind::Inbox, 0, None).await.unwrap(), Default::default());
        }
        let zero = monotonic_total(&mut f.inspect, "block_round", "calls", "true").await;
        assert_eq!(zero, before);
        let (kind, page) = f.second.patrol_block_head(64).await.unwrap();
        assert_eq!(page, Default::default());
        if kind == BlockPatrolKind::Deadline {
            assert_eq!(f.second.patrol_blocks(BlockPatrolKind::Inbox, 64, None).await.unwrap(), Default::default());
        }
        let after = monotonic_total(&mut f.inspect, "block_round", "calls", "true").await;
        assert_eq!(after - zero, 1, "one empty deadline + inbox round");

        let (lease, base) = f.begin(&["due", "mail"]).await;
        let future = f.first.block_clock().await.unwrap() + 120.0;
        f.commit(&lease, base, &[
            approval("Read", ApprovalReviewer::Ai, 1.0).row("b-due", "due").unwrap(),
            dispatch("mail"),
            BlockStart::Wait(WaitStart::Inbox { deadline: future }).row("b-mail", "mail").unwrap(),
        ]).await;
        assert_eq!(f.first.suspend_run(f.run(&lease)).await.unwrap(), SuspendOutcome::Parked);
        let (kind, due) = f.second.patrol_block_head(1).await.unwrap();
        assert_eq!(kind, BlockPatrolKind::Deadline);
        assert_eq!(due.next.unwrap().deadline, Some(1.0));
        assert_eq!(due.changes.len(), 1);
        assert!(!due.changes[0].wake);
        let (kind, waiting) = f.second.patrol_block_head(1).await.unwrap();
        assert_eq!(kind, BlockPatrolKind::Inbox);
        assert!(waiting.changes.is_empty());
        let cursor = waiting.next.unwrap();
        assert_eq!(cursor.session_id, f.session);
        assert_eq!(cursor.deadline, None);
        assert_eq!(f.second.patrol_blocks(kind, 1, Some(&cursor)).await.unwrap(), Default::default());
        f.send("queued", "wake on this input").await;
        let (kind, ready) = f.second.patrol_block_head(32).await.unwrap();
        assert_eq!(kind, BlockPatrolKind::Inbox);
        assert_eq!(ready.changes.len(), 1);
        assert!(ready.changes[0].wake);
        assert!(ready.next.is_none());
        assert_eq!(f.first.patrol_block_head(32).await.unwrap(), (BlockPatrolKind::Inbox, Default::default()));
    }).await;
}

#[tokio::test]
async fn indexed_patrol_resolves_only_due_or_ready_blocks_and_stop_closes_the_rest() {
    isolated(|mut f| async move {
        let (lease, base) = f.begin(&["due", "open-approval", "mail", "later"]).await;
        let future = f.first.block_clock().await.unwrap() + 120.0;
        let started = f
            .commit(
                &lease,
                base,
                &[
                    approval("Read", ApprovalReviewer::Ai, 1.0)
                        .row("b-due", "due")
                        .unwrap(),
                    approval("Read", ApprovalReviewer::User, future)
                        .row("b-approval", "open-approval")
                        .unwrap(),
                    dispatch("mail"),
                    BlockStart::Wait(WaitStart::Inbox { deadline: future })
                        .row("b-mail", "mail")
                        .unwrap(),
                    dispatch("later"),
                    external(None).row("b-later", "later").unwrap(),
                ],
            )
            .await;
        assert_eq!(f.columns().await.1, Some(1.0));
        assert_eq!(f.columns().await.2, Some(true));
        assert_eq!(
            f.second
                .approve(f.target("b-due"), ApprovalAnswer::Approved)
                .await
                .unwrap(),
            BlockResolution::InvalidArgument(BlockInvalidArgument::AiApproval)
        );
        assert_eq!(
            f.first.suspend_run(f.run(&lease)).await.unwrap(),
            SuspendOutcome::Parked
        );
        let empty = f
            .second
            .patrol_blocks(BlockPatrolKind::Inbox, 1, None)
            .await
            .unwrap();
        assert!(empty.changes.is_empty());
        assert!(empty.next.is_some());
        assert!(
            f.second
                .patrol_blocks(BlockPatrolKind::Inbox, 1, empty.next.as_ref())
                .await
                .unwrap()
                .next
                .is_none()
        );
        let due = f
            .second
            .patrol_blocks(BlockPatrolKind::Deadline, 1, None)
            .await
            .unwrap();
        assert_eq!(due.next.unwrap().deadline, Some(1.0));
        assert_eq!(due.changes.len(), 1);
        assert!(!due.changes[0].wake);
        assert_eq!(f.columns().await.1, Some(future));
        assert!(
            f.first
                .patrol_blocks(BlockPatrolKind::Deadline, 1, None)
                .await
                .unwrap()
                .changes
                .is_empty()
        );
        f.send("queued", "keep my message").await;
        let mail = f
            .second
            .patrol_blocks(BlockPatrolKind::Inbox, 4, None)
            .await
            .unwrap();
        assert_eq!(mail.changes.len(), 1);
        assert!(!mail.changes[0].wake);
        assert_eq!(f.columns().await.2, None);
        let stop = f
            .first
            .stop_agent(StopAgent {
                product: PRODUCT,
                session_id: &f.session,
                agent_id: AGENT,
                holder: "stopper",
            })
            .await
            .unwrap();
        let StopOutcome::Accepted {
            version: terminal,
            wake: true,
            ..
        } = stop
        else {
            panic!("stop leaves the mailbox ready");
        };
        let ends = f.facts_after(started.journal_seq).await;
        assert_eq!(
            ends.iter()
                .map(|(kind, _)| kind.as_str())
                .collect::<Vec<_>>(),
            [
                "approval.ended",
                "wait.ended",
                "approval.ended",
                "wait.ended",
                "tool.ended",
                "tool.ended",
                "tool.ended",
                "tool.ended",
                "step.ended",
                "run.ended",
            ]
        );
        assert_eq!(ends[0].1["outcome"], "timed_out");
        assert_eq!(ends[1].1["result"], json!({"awaiting":"inbox"}));
        assert_eq!(ends[2].1["outcome"], "cancelled");
        assert_eq!(ends[3].1["outcome"], "cancelled");
        assert_eq!(ends[5].1["outcome"], "denied");
        assert_eq!(ends[6].1["interruption"], "unknown");
        assert_eq!(
            terminal.journal_seq,
            started.journal_seq + ends.len() as u64
        );
        assert_eq!(f.columns().await, (None, None, None));
        assert_eq!(
            f.second
                .resolve(f.target("b-later"), WaitAnswer::Cancelled)
                .await
                .unwrap(),
            BlockResolution::AlreadyResolved
        );
        let inbox_count: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = $1")
            .bind(&f.session)
            .fetch_one(&mut f.inspect)
            .await
            .unwrap();
        assert_eq!(inbox_count, 1);
    })
    .await;
}

// @proves A-03 A-06 D-05 W-04 W-06
#[tokio::test]
async fn point_observers_resolve_one_current_wait_and_leave_due_wait_for_expiry() {
    isolated(|mut f| async move {
        let (lease, model) = f.begin(&["due", "ready"]).await;
        let deadline = f.first.block_clock().await.unwrap() + 600.0;
        let started = f.commit(&lease, model, &[
            dispatch("due"), BlockStart::Wait(WaitStart::Inbox { deadline: 1.0 }).row("b-due", "due").unwrap(),
            dispatch("ready"), BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-ready", "ready").unwrap(),
        ]).await;
        assert_eq!(f.first.suspend_run(f.run(&lease)).await.unwrap(), SuspendOutcome::Parked);
        let session = f.session.clone();
        assert!(f.second.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT).await.unwrap().is_none());
        f.send("ready-while-parked", "keep my message").await;
        let (left, right) = tokio::join!(
            f.first.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT),
            f.second.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT),
        );
        let change = match (left.unwrap(), right.unwrap()) {
            (Some(change), None) | (None, Some(change)) => change,
            other => panic!("one observer must resolve the original wait: {other:?}"),
        };
        assert!(!change.wake);
        assert_eq!(change.version.journal_seq, started.journal_seq + 1);
        let timed = f.second.patrol_blocks(BlockPatrolKind::Deadline, 32, None).await.unwrap();
        assert!(timed.changes[0].wake);
        let ends = f.facts_after(started.journal_seq).await;
        assert_eq!(ends.len(), 2);
        assert_eq!(ends[0].1["result"], json!({"awaiting":"inbox"}));
        assert_eq!(ends[1].1["outcome"], "timed_out");
        let pending: i64 = query_scalar("SELECT COUNT(*) FROM inbox WHERE session_id = $1")
            .bind(&session).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(pending, 1);
    }).await;
}

// @proves P-02 P-04 W-06 D-05
#[tokio::test]
async fn inbox_patrol_keeps_committed_changes_and_advances_past_a_failed_candidate() {
    isolated(|mut f| async move {
        let deadline = f.first.block_clock().await.unwrap() + 600.0;
        let wait = BlockStart::Wait(WaitStart::Inbox { deadline });
        let mut runs = Vec::new();
        for index in 0..4 {
            if index != 0 {
                let request_id = format!("page-failure-{index}");
                let SessionAdmission::Created(session) = f.first.create_session_current(
                    NewSession { product: PRODUCT, request_id: &request_id, main_agent_id: AGENT, metadata: None, },
                    CreationBackground::default(),
                ).await.unwrap() else { panic!("expected a new session") };
                f.session = session;
            }
            let (lease, model) = f.begin(&["mail"]).await;
            let started = f.commit(&lease, model, &[
                dispatch("mail"), wait.row("b-page", "mail").unwrap(),
            ]).await;
            assert_eq!(f.first.suspend_run(f.run(&lease)).await.unwrap(), SuspendOutcome::Parked);
            f.send("ready", "unread body").await;
            runs.push((f.session.clone(), started.journal_seq));
        }
        runs.sort_unstable();
        f.inspect.execute(
            "CREATE TABLE fixture_failed_candidate (session_id text PRIMARY KEY);
             CREATE FUNCTION fixture_failed_resolution() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF NEW.type = 'wait.ended' AND EXISTS (
                     SELECT 1 FROM fixture_failed_candidate WHERE session_id = NEW.session_id
                 ) THEN RAISE EXCEPTION 'fixture resolution rejected'; END IF;
                 RETURN NEW;
             END; $$;
             CREATE TRIGGER fixture_failed_resolution BEFORE INSERT ON journal
                 FOR EACH ROW EXECUTE FUNCTION fixture_failed_resolution()",
        ).await.unwrap();
        query("INSERT INTO fixture_failed_candidate (session_id) VALUES ($1)")
            .bind(&runs[1].0).execute(&mut f.inspect).await.unwrap();

        let page = f.second.patrol_blocks(BlockPatrolKind::Inbox, 3, None).await;
        f.session = runs[0].0.clone();
        let ends = f.facts_after(runs[0].1).await;
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].0, "wait.ended");
        let page = page.expect("a later candidate failure must preserve earlier receipts");
        assert_eq!(page.changes.iter().map(|change| change.session_id.as_str()).collect::<Vec<_>>(),
            [runs[0].0.as_str(), runs[2].0.as_str()]);
        assert!(page.changes.iter().all(|change| change.wake));
        let cursor = page.next.unwrap();
        assert_eq!(cursor.session_id, runs[2].0);
        f.session = runs[1].0.clone();
        assert!(f.facts_after(runs[1].1).await.is_empty());
        let tail = f.second.patrol_blocks(BlockPatrolKind::Inbox, 3, Some(&cursor)).await.unwrap();
        assert!(tail.next.is_none());
        assert_eq!(tail.changes.len(), 1);
        assert_eq!(tail.changes[0].session_id, runs[3].0);
        f.inspect.execute("DELETE FROM fixture_failed_candidate").await.unwrap();
        let wrapped = f.second.patrol_blocks(BlockPatrolKind::Inbox, 3, tail.next.as_ref()).await.unwrap();
        assert_eq!(wrapped.changes.len(), 1);
        assert_eq!(wrapped.changes[0].session_id, runs[1].0);
        assert!(wrapped.changes[0].wake);
    }).await;
}

// @proves A-03 A-06 D-05 W-06
#[tokio::test]
async fn inbox_point_probe_rechecks_the_same_run_when_the_first_wait_expires_under_lock() {
    isolated(|mut f| async move {
        const CLOCK: &str = "SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision";
        let (lease, model) = f.begin(&["short", "long"]).await;
        let short = f.first.block_clock().await.unwrap() + 3.0;
        let open = f.commit(&lease, model, &[
            dispatch("short"), BlockStart::Wait(WaitStart::Inbox { deadline: short }).row("b-short", "short").unwrap(),
            dispatch("long"), BlockStart::Wait(WaitStart::Inbox { deadline: short + 600.0 }).row("b-long", "long").unwrap(),
        ]).await;
        assert_eq!(f.first.suspend_run(f.run(&lease)).await.unwrap(), SuspendOutcome::Parked);
        f.send("before-lock", "body stays pending").await;

        let writer = f.first.clone();
        let session = f.session.clone();
        let mut lock = f.inspect.begin().await.unwrap();
        query("SELECT 1 FROM view_agent WHERE session_id = $1 AND agent_id = $2 FOR NO KEY UPDATE")
            .bind(&f.session).bind(AGENT).fetch_one(&mut *lock).await.unwrap();
        let observation = tokio::spawn(async move { writer.resolve_inbox_wait(PRODUCT.product_id, &session, AGENT).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                query("SELECT pg_catalog.pg_stat_clear_snapshot()").execute(&mut *lock).await.unwrap();
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                     WHERE application_name = $1 AND wait_event_type = 'Lock'
                       AND query LIKE '%FOR NO KEY UPDATE%')",
                ).bind(&f.first_name).fetch_one(&mut *lock).await.unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("the active wait was probed before trying the row lock");
        let before: f64 = query_scalar(CLOCK).fetch_one(&mut *lock).await.unwrap();
        assert!(before < short, "the test must enter the lock before the short deadline");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let now: f64 = query_scalar(CLOCK).fetch_one(&mut *lock).await.unwrap();
                if now >= short {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("Store clock crossed the short deadline while locked");
        lock.commit().await.unwrap();

        let change = observation.await.unwrap().unwrap().expect("an independent probe found the long wait");
        assert!(!change.wake);
        assert_eq!(change.version.journal_seq, open.journal_seq + 1);
        let ends = f.facts_after(open.journal_seq).await;
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].1["block_id"], "b-long");
        assert_eq!(ends[0].1["result"], json!({"awaiting":"inbox"}));
        let deadline = f.second.patrol_blocks(BlockPatrolKind::Deadline, 1, None).await.unwrap();
        assert_eq!(deadline.changes.len(), 1);
        assert!(deadline.changes[0].wake);
        let ends = f.facts_after(open.journal_seq).await;
        assert_eq!(ends.len(), 2);
        assert_eq!(ends[1].1["block_id"], "b-short");
        assert_eq!(ends[1].1["outcome"], "timed_out");
        let remaining: Vec<u8> = query_scalar("SELECT body FROM inbox WHERE session_id = $1 AND agent_id = $2")
            .bind(&f.session).bind(AGENT).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(remaining.as_slice(), b"body stays pending");
    }).await;
}

#[tokio::test]
async fn manual_intake_rechecks_the_original_write_deadline_after_the_inbox_lock() {
    use anywhere_engine_store::store::{
        CompactionScope, CompactionStore,
    };

    isolated(|mut f| async move {
        let (lease, base) = f.begin(&[]).await;
        f.send("ordinary-after-model", "keep for next step").await;
// A compaction request is an instruction that never enters the model
        // input (CP-11), so it has a single shape.
        let declaration = declaration();
        let (located, scheduled) = f
            .second
            .submit_pending_compaction(
                PreparedUserMessage {
                    product: PRODUCT,
                    session_id: &f.session,
                    agent_id: "",
                    request_id: "manual-after-model",
                    body: "compress context",
                    title: None,
                    config: &declaration,
                    metadata: None,
                },
                PendingCompactionConfig::Config,
                None,
            )
            .await
            .unwrap();
        assert_eq!(located, AGENT, "the main agent is located inside the write");
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));

        let deadline = Arc::new(Mutex::new(Instant::now() + Duration::from_secs(60)));
        let checks = Arc::new(AtomicUsize::new(0));
        let guard = RunWriteGuard::new({
            let deadline = deadline.clone();
            let checks = checks.clone();
            move || {
                checks.fetch_add(1, Ordering::SeqCst);
                if Instant::now() >= *deadline.lock().unwrap() {
                    Err(StoreError::WriteCancelled)
                } else {
                    Ok(())
                }
            }
        });
        let writer = f.first.clone();
        let session = f.session.clone();
        let credential = lease.clone();
        let mut lock = f.inspect.begin().await.unwrap();
        query("SELECT 1 FROM inbox WHERE session_id = $1 AND compaction_intent FOR UPDATE")
            .bind(&f.session)
            .fetch_one(&mut *lock)
            .await
            .unwrap();
        let waiting = tokio::spawn(async move {
            writer
                .intake_compaction(
                    CompactionScope {
                        product_id: PRODUCT.product_id,
                        session_id: &session,
                        agent_id: AGENT,
                        run_id: RUN,
                        lease: &credential,
                        expected: base,
                        step: 1,
                    },
                    guard,
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                query("SELECT pg_catalog.pg_stat_clear_snapshot()")
                    .execute(&mut *lock)
                    .await
                    .unwrap();
                let blocked: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                     WHERE application_name = $1 AND wait_event_type = 'Lock'
                       AND query LIKE '%FOR UPDATE OF i%')",
                )
                .bind(&f.first_name)
                .fetch_one(&mut *lock)
                .await
                .unwrap();
                if blocked {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the writer must wait for the manual inbox row lock");
        assert_eq!(checks.load(Ordering::SeqCst), 0);
        *deadline.lock().unwrap() = Instant::now();
        lock.commit().await.unwrap();
        assert!(matches!(
            waiting.await.unwrap(),
            Err(StoreError::WriteCancelled)
        ));
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        assert!(f.facts_after(base.journal_seq).await.is_empty());

        let receipt = f
            .first
            .intake_compaction(
                CompactionScope {
                    product_id: PRODUCT.product_id,
                    session_id: &f.session,
                    agent_id: AGENT,
                    run_id: RUN,
                    lease: &lease,
                    expected: base,
                    step: 1,
                },
                RunWriteGuard::unrestricted(),
            )
            .await
            .unwrap();
        assert_eq!(receipt.intent_through, Some(base.journal_seq + 1));
        assert!(receipt.message_coordinates.is_empty());
        let left: Vec<String> =
            query_scalar("SELECT request_id FROM inbox WHERE session_id = $1 ORDER BY arrival")
                .bind(&f.session)
                .fetch_all(&mut f.inspect)
                .await
                .unwrap();
        assert_eq!(left, ["ordinary-after-model"]);
    })
    .await;
}

#[tokio::test]
async fn mailbox_precheck_uses_the_current_claim_and_prefers_admitted_input() {
    use anywhere_engine_store::store::InboxWaitStatus;

    isolated(|mut f| async move {
        let (lease, base) = f.begin(&["mail"]).await;
        assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource);
        assert!(matches!(
            f.second.inbox_wait_status(BlockRun { run_id: "stale-run", ..f.run(&lease) }).await,
            Err(StoreError::RequestConflict)
        ));

        // The delivery producer is separate. Seed the durable registrations
        // that the current PG provider can already observe.
        query(
            "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id,
                                    creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ($1, 'child', $2, $3, 'created', 'idle', 1, 1, 1, 0),
                    ($1, 'not-created', $2, $3, 'dispatched', 'running', 1, 1, 1, 0),
                    ($1, 'different-parent', 'someone-else', $3, 'created', 'running', 1, 1, 1, 0)",
        )
        .bind(&f.session)
        .bind(AGENT)
        .bind(PRODUCT.product_id)
        .execute(&mut f.inspect)
        .await
        .unwrap();
        query(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, product_id)
             VALUES ($1, 'child', 'child-message', 'user_message', '', 'fixture', FALSE,
                     '{}', 'child-message', '{}', $2)",
        )
        .bind(&f.session)
        .bind(PRODUCT.product_id)
        .execute(&mut f.inspect)
        .await
        .unwrap();
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource);

        query("UPDATE inbox SET wake = TRUE WHERE session_id = $1 AND agent_id = 'child'")
            .bind(&f.session).execute(&mut f.inspect).await.unwrap();
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable);
        query("UPDATE view_agent SET status = 'running' WHERE session_id = $1 AND agent_id = 'child'")
            .bind(&f.session).execute(&mut f.inspect).await.unwrap();
        query("DELETE FROM inbox WHERE session_id = $1 AND agent_id = 'child'")
            .bind(&f.session).execute(&mut f.inspect).await.unwrap();
        assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable);

        f.send("mail-ready", "ready despite a child").await;
        assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Ready);
        assert!(f.facts_after(base.journal_seq).await.is_empty());
        let pending: Vec<String> = query_scalar("SELECT request_id FROM inbox WHERE session_id = $1 AND agent_id = $2")
            .bind(&f.session).bind(AGENT).fetch_all(&mut f.inspect).await.unwrap();
        assert_eq!(pending, ["mail-ready"]);
        assert!(f.first.release_lease(&f.session, AGENT, &lease).await.unwrap());
        assert!(matches!(f.second.inbox_wait_status(f.run(&lease)).await, Err(StoreError::LeaseDenied)));
    }).await;
}

// A-07③ + D-07, the PostgreSQL twin of `idle_child_with_a_waking_machine_delivery_is_a_waitable_source`
// in `tests/blocking.rs` and `tests/mysql_blocking.rs`: an idle child counts as
// a waitable source exactly when its inbox holds a wakeable task, and
// "wakeable" is the same `idle_wake_input` predicate the idle wake uses — the
// wake flag, and a machine delivery only when the child's last run completed.
// @proves A-07 D-07
#[tokio::test]
async fn idle_child_with_a_waking_machine_delivery_is_a_waitable_source() {
    use anywhere_engine_store::store::InboxWaitStatus;

    isolated(|mut f| async move {
        let (lease, _) = f.begin(&["wait-call"]).await;
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource);

        query(
            "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id,
                                    creation_state, status, folded_through, rev, agent_rev, inbox_rev, last_outcome)
             VALUES ($1, 'child', $2, $3, 'created', 'idle', 1, 1, 1, 0, 'completed')",
        )
        .bind(&f.session).bind(AGENT).bind(PRODUCT.product_id)
        .execute(&mut f.inspect).await.unwrap();
        for (key, kind) in [("child-result", "subagent_result"), ("child-message", "subagent_message")] {
            query(
                "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                    config, request_id, source_principal, origin, product_id)
                 VALUES ($1, 'child', $2, $3, 'fixture', 'fixture', FALSE, '{}', $2, '{}', $4, $5)",
            )
            .bind(&f.session).bind(key).bind(kind)
            .bind(r#"{"agent_id":"m"}"#)
            .bind(PRODUCT.product_id)
            .execute(&mut f.inspect).await.unwrap();
            assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource, "{key} without the wake flag");
            query("UPDATE inbox SET wake = TRUE WHERE session_id = $1 AND agent_id = 'child' AND source_key = $2")
                .bind(&f.session).bind(key).execute(&mut f.inspect).await.unwrap();
            assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable, "{key} with the wake flag");
            query("DELETE FROM inbox WHERE session_id = $1 AND agent_id = 'child' AND source_key = $2")
                .bind(&f.session).bind(key).execute(&mut f.inspect).await.unwrap();
            assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource, "{key} removed");
        }
        // D-07: after an abnormal end only a user message wakes.
        query("UPDATE view_agent SET last_outcome = 'failed' WHERE session_id = $1 AND agent_id = 'child'")
            .bind(&f.session).execute(&mut f.inspect).await.unwrap();
        query(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, origin, product_id)
             VALUES ($1, 'child', 'child-result', 'subagent_result', 'fixture', 'fixture', TRUE, '{}', 'child-result', '{}', $2, $3)",
        )
        .bind(&f.session)
        .bind(r#"{"agent_id":"m"}"#)
        .bind(PRODUCT.product_id)
        .execute(&mut f.inspect).await.unwrap();
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource,
            "a machine delivery does not wake a child whose last run failed");
        query(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, product_id)
             VALUES ($1, 'child', 'child-user', 'user_message', 'fixture', 'fixture', TRUE, '{}', 'child-user', '{}', $2)",
        )
        .bind(&f.session).bind(PRODUCT.product_id)
        .execute(&mut f.inspect).await.unwrap();
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable,
            "a user message wakes whatever the last outcome");
    }).await;
}

// DV-18. A long-running Bash probes the inbox through `inbox_wait_status` and
// yields the foreground only on `Ready`. The probe runs while a tool is
// dispatched, so that exact step state must be readable, and `Ready` must
// depend on received input alone, never on live producers.
// @proves DV-18
#[tokio::test]
async fn inbox_wait_status_is_ready_exactly_for_yieldable_input_while_a_tool_runs() {
    use anywhere_engine_store::store::InboxWaitStatus;

    isolated(|mut f| async move {
        let (lease, model) = f.begin(&["bash"]).await;
        let RunCommitOutcome::Committed { version, .. } = f.first
            .commit_run(f.batch(&lease, model, &[dispatch("bash")]))
            .await.unwrap()
        else { panic!("dispatch commit") };
        let open: Option<i64> = query_scalar(
            "SELECT open_model_seq FROM view_agent WHERE session_id = $1 AND agent_id = $2")
            .bind(&f.session).bind(AGENT).fetch_one(&mut f.inspect).await.unwrap();
        assert!(open.is_some(), "a dispatched tool must not close the open model pointer");
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource);

        // A live producer without a message must not make the foreground yield.
        query("INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
                stable_device_id, runtime_instance_id, workspace_id, note, registered_at, product_id)
             VALUES ($1, $2, 'p-live', 'bash-call', 'resolved', 'stable', 'runtime', 'current', $3, 1.0, $4)")
            .bind(&f.session).bind(AGENT).bind(b"still running".as_slice()).bind(PRODUCT.product_id)
            .execute(&mut f.inspect).await.unwrap();
        assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable);

        let session = f.session.as_str();
        let insert_input = async |inspect: &mut PgConnection, key: &str, kind: &str,
                                  wake: bool, origin: Option<&str>| {
            query("INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                    config, request_id, source_principal, origin, product_id)
                 VALUES ($1, $2, $3, $4, $7, $7, $5, '{}', $3, '{}', $6, $8)")
                .bind(session).bind(AGENT).bind(key).bind(kind).bind(wake).bind(origin)
                .bind(b"fixture".as_slice())
                .bind(PRODUCT.product_id)
                .execute(inspect).await.unwrap();
        };
        let remove_input = async |inspect: &mut PgConnection, key: &str| {
            query("DELETE FROM inbox WHERE session_id = $1 AND agent_id = $2 AND source_key = $3")
                .bind(session).bind(AGENT).bind(key).execute(inspect).await.unwrap();
        };

        // runtime_ended is a wake=false row like any other: it releases nothing.
        let quiet = r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"lost","reason":"runtime_ended","stable_device_id":"stable","runtime_instance_id":"runtime"}"#;
        insert_input(&mut f.inspect, "quiet", "background_process", false, Some(quiet)).await;
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable);
        assert!(!f.first.has_inbox_yield_input(f.run(&lease)).await.unwrap(), "runtime_ended must not yield");

        assert!(!f.first.has_inbox_yield_input(f.run(&lease)).await.unwrap());
        insert_input(&mut f.inspect, "hook-notice", "system_notice", false, None).await;
        for (owner, eligible) in [("other-run", false), (RUN, true)] {
            query("UPDATE inbox SET hook_run_id = $3 WHERE session_id = $1 AND agent_id = $2 AND source_key = 'hook-notice'")
                .bind(session).bind(AGENT).bind(owner).execute(&mut f.inspect).await.unwrap();
            assert_eq!(f.first.has_inbox_yield_input(f.run(&lease)).await.unwrap(), eligible);
            assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable);
        }
        remove_input(&mut f.inspect, "hook-notice").await;

        // A-06 / DV-18: only a row carrying the wake flag releases the wait and
        // yields. A row without it does neither, whatever its kind, and stays for
        // intake at a normal step boundary. runtime_ended is one such row, not a
        // special case.
        for (key, kind, wake, origin, releases) in [
            ("plain-notice", "background_process", true,
                Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"completed"}"#), true),
            ("child-result", "subagent_result", true, Some(r#"{"agent_id":"child"}"#), true),
            ("child-message", "subagent_message", true, Some(r#"{"agent_id":"child"}"#), true),
            ("quiet-notice", "background_process", false,
                Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"failed"}"#), false),
            ("quiet-message", "subagent_message", false, Some(r#"{"agent_id":"child"}"#), false),
            ("quiet-result", "subagent_result", false, Some(r#"{"agent_id":"child"}"#), false),
            ("runtime-ended", "background_process", false,
                Some(r#"{"process_id":"p-live","device_id":"resolved","call_id":"bash-call","outcome":"lost","reason":"runtime_ended","stable_device_id":"stable","runtime_instance_id":"runtime"}"#), false),
        ] {
            insert_input(&mut f.inspect, key, kind, wake, origin).await;
            let expected = if releases { InboxWaitStatus::Ready } else { InboxWaitStatus::Waitable };
            assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), expected, "{key}");
            assert_eq!(f.first.has_inbox_yield_input(f.run(&lease)).await.unwrap(), releases, "{key}");
            // The row is left in place for the step boundary either way.
            let left: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = $1 AND agent_id = $2 AND source_key = $3")
                .bind(session).bind(AGENT).bind(key).fetch_one(&mut f.inspect).await.unwrap();
            assert_eq!(left, 1, "{key}");
            remove_input(&mut f.inspect, key).await;
            assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Waitable, "{key} removed");
            assert!(!f.first.has_inbox_yield_input(f.run(&lease)).await.unwrap(), "{key} removed");
        }

        // A message is enough on its own once no producer is left.
        query("DELETE FROM background_process WHERE session_id = $1").bind(&f.session)
            .execute(&mut f.inspect).await.unwrap();
        assert_eq!(f.second.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::NoSource);
        f.send("user-arrives", "a new user message").await;
        assert_eq!(f.first.inbox_wait_status(f.run(&lease)).await.unwrap(), InboxWaitStatus::Ready);
        let pending: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = $1 AND agent_id = $2")
            .bind(&f.session).bind(AGENT).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(pending, 2, "the probe must leave every message in the inbox");
        assert!(f.facts_after(version.journal_seq).await.iter().all(|(kind, _)| kind != "input.received"));

        // Identity: another Run is refused, and a released lease is denied.
        assert!(matches!(f.first.inbox_wait_status(BlockRun { run_id: "other-run", ..f.run(&lease) }).await,
            Err(StoreError::RequestConflict)));
        assert!(f.first.release_lease(&f.session, AGENT, &lease).await.unwrap());
        assert!(matches!(f.second.inbox_wait_status(f.run(&lease)).await, Err(StoreError::LeaseDenied)));
    }).await;
}

// @proves C-02 R-01 S-02
// @scenario takeover-resume@3ac75c8e808a12c5
#[tokio::test]
async fn subject_span_matches_the_snapshot_position_and_never_skips_the_subjects_own_rows() {
    isolated(|f| async move {
        // A step with one wait block open while the claim keeps its lease.
        let (lease, base) = f.begin(&["wait"]).await;
        f.commit(&lease, base, &[dispatch("wait"), external(None).row("b-span", "wait").unwrap()]).await;
        let second_open = f.first.read_run_snapshot(&f.session, AGENT, RUN, &lease).await.unwrap().version;

        // The answer lands while the claim holds the lease. The span read from
        // the position the claim last knew is exactly that answer, and ends on
        // the same position a snapshot read reports.
        assert!(matches!(f.second.resolve(f.target("b-span"), WaitAnswer::Resolved { content: "done".into() }).await.unwrap(),
            BlockResolution::Resolved { wake: false, .. }));
        let span = f.first.read_subject_span(PRODUCT.product_id, &f.session, AGENT, RUN, &lease, second_open.journal_seq).await.unwrap();
        assert_eq!(span.version, f.first.read_run_snapshot(&f.session, AGENT, RUN, &lease).await.unwrap().version);
        let answers = span.answers.as_ref().expect("the answer is the subject's only new row");
        assert_eq!(answers.last().map(|row| row.seq), Some(span.version.journal_seq));
        assert_eq!(answers.iter().map(|row| row.block_id.as_str()).collect::<Vec<_>>(), ["b-span"]);

        // The claim applies the answer: a span from the answer's own row holds
        // nothing more, and the position has not moved.
        let applied = span.version.journal_seq;
        let after_apply = f.first.read_subject_span(PRODUCT.product_id, &f.session, AGENT, RUN, &lease, applied).await.unwrap();
        assert!(after_apply.answers.unwrap().is_empty());
        assert_eq!(after_apply.version, span.version);

        // The claim closes the step and opens the next one: its own non-answer
        // facts. From a stale position that never took them in, the version
        // still matches, but the span is not extendable.
        assert_eq!(f.first.suspend_run(f.run(&lease)).await.unwrap(), SuspendOutcome::WakeInline(span.version));
        let closed = f.commit(&lease, span.version, &[
            draft(RunRowKind::ToolEnded, "tool-end", json!({"call_id":"wait", "outcome":"completed", "message":{"role":"tool", "tool_call_id":"wait", "content":"fine"}})),
            draft(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        ]).await;
        let next = f.commit(&lease, closed, &[
            draft(RunRowKind::StepStarted, "step-2", json!({})),
            draft(RunRowKind::ModelCall, "model-2", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":"", "tool_calls":[]},
            })),
        ]).await;
        let stale = f.first.read_subject_span(PRODUCT.product_id, &f.session, AGENT, RUN, &lease, applied).await.unwrap();
        assert_eq!(stale.version, f.first.read_run_snapshot(&f.session, AGENT, RUN, &lease).await.unwrap().version);
        assert_eq!(stale.version, next);
        assert!(stale.answers.is_none());

        // A claim whose lease was released reads nothing.
        assert!(f.first.release_lease(&f.session, AGENT, &lease).await.unwrap());
        assert!(matches!(f.first.read_subject_span(PRODUCT.product_id, &f.session, AGENT, RUN, &lease, applied).await, Err(StoreError::LeaseDenied)));
    }).await;
}

// @proves C-02 R-01 S-02
// Positions the session's numbering gives to other subjects are a gap before
// this subject's answer, not a fact of this subject: the span reads the
// subject's own rows in (known, version] and stays exact across the gap.
#[tokio::test]
async fn subject_span_stays_exact_across_a_gap_another_subject_occupies() {
    isolated(|mut f| async move {
        let (lease, base) = f.begin(&["wait"]).await;
        f.commit(&lease, base, &[dispatch("wait"), external(None).row("b-gap", "wait").unwrap()]).await;
        let known = f.first.read_run_snapshot(&f.session, AGENT, RUN, &lease).await.unwrap().version.journal_seq;
        assert!(matches!(f.second.resolve(f.target("b-gap"), WaitAnswer::Resolved { content: "done".into() }).await.unwrap(),
            BlockResolution::Resolved { wake: false, .. }));
        let answered = f.first.read_run_snapshot(&f.session, AGENT, RUN, &lease).await.unwrap().version.journal_seq;
        assert_eq!(answered, known + 1);

        // Session-level numbering: move the answer one position up and let
        // another subject's row take the position it left, as the Store does
        // when the allocation head has advanced past other subjects' rows.
        let moved = answered + 1;
        let m = i64::try_from(moved).unwrap();
        let a = i64::try_from(answered).unwrap();
        let mut write = f.inspect.begin().await.unwrap();
        assert_eq!(query("UPDATE journal SET seq = $1, commit_first_seq = CASE WHEN commit_first_seq = $2 THEN $1 ELSE commit_first_seq END
                           WHERE session_id = $3 AND agent_id = $4 AND seq = $2")
            .bind(m).bind(a).bind(&f.session).bind(AGENT)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        assert_eq!(query("UPDATE view_run_step SET seq = $1
                           WHERE product_id = $2 AND session_id = $3 AND agent_id = $4 AND seq = $5")
            .bind(m).bind(PRODUCT.product_id).bind(&f.session).bind(AGENT).bind(a)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        assert_eq!(query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
                           SELECT session_id, 'other-agent', $1, type, occurred_at, format_version, content, content_digest, product_id
                           FROM journal WHERE session_id = $2 AND agent_id = $3 AND seq = 1")
            .bind(a).bind(&f.session).bind(AGENT)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        // The open-step projection names the answer row too; the Store writes
        // both in one transaction, so the shift must move both.
        assert_eq!(query("UPDATE view_agent
                           SET folded_through = $1, journal_head = $1,
                               open_tools = (
                                   SELECT jsonb_agg(
                                       CASE WHEN tool -> 'block' -> 'ended' ->> 'seq' = $2::text
                                            THEN jsonb_set(tool, '{block,ended,seq}', to_jsonb($1::bigint))
                                            ELSE tool END
                                       ORDER BY ordinality)
                                   FROM jsonb_array_elements(open_tools::jsonb) WITH ORDINALITY AS t(tool, ordinality)
                               )::text
                           WHERE session_id = $3 AND agent_id = $4 AND journal_head = $2::bigint")
            .bind(m).bind(a).bind(&f.session).bind(AGENT)
            .execute(&mut *write).await.unwrap().rows_affected(), 1);
        write.commit().await.unwrap();

        // The subject's position moved by two while it recorded one row: the
        // other position belongs to another subject and is not in the span.
        let span = f.first.read_subject_span(PRODUCT.product_id, &f.session, AGENT, RUN, &lease, known).await.unwrap();
        assert_eq!(span.version.journal_seq, moved);
        assert_eq!(span.version, f.first.read_run_snapshot(&f.session, AGENT, RUN, &lease).await.unwrap().version);
        let answers = span.answers.unwrap();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].seq, moved);
        assert_eq!(answers[0].kind, RunRowKind::WaitEnded);
        assert_eq!(answers[0].block_id, "b-gap");
        // The gap is real: the subject's own rows are not contiguous.
        let gap: i64 = query_scalar("SELECT count(*) FROM journal WHERE session_id = $1 AND agent_id = $2 AND seq > $3 AND seq < $4")
            .bind(&f.session).bind(AGENT).bind(i64::try_from(known).unwrap()).bind(m)
            .fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(gap, 0, "no row of this subject lies in the gap");
        let other: i64 = query_scalar("SELECT count(*) FROM journal WHERE session_id = $1 AND agent_id = 'other-agent' AND seq = $2")
            .bind(&f.session).bind(a)
            .fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(other, 1, "the gap position is held by the other subject");
    }).await;
}
