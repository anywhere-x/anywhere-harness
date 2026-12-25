#![cfg(feature = "database-contract-tests")]

use std::{env, future::Future, num::NonZeroU32, num::NonZeroU64, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, ConfigProvenanceScope,
        ConfigProvenanceStore, CreateSessionWithBackground, CreationBackground, ForkOutcome,
        LeaseStore, LeaseToken, MessageAdmission, NewSession,
        PreparedUserMessage, ProductSource, ReplayReceipt, RewindCommit,
        RewindForkError, RewindForkStore, RewindReceipt, RewindRejection, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        ScheduledAdmissionStore, SessionAdmission, SessionFork, SessionRewind, StoreError,
        WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore, observe::ObserveStore,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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
    product_id: "history-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const FOREIGN: ProductSource<'static> = ProductSource {
    product_id: "foreign-fixture",
    ..PRODUCT
};
const MAIN: &str = "source-main";
const SOURCE_REQUEST: &str = "create-source";
const CHILD_DEFINITION: &str = "approved-worker";
const CHILD_TASK: &str = "Fixture task";
const BUDGET: Duration = Duration::from_secs(10);

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration, so every input the fixture sends carries it.
fn declaration(model_id: &str) -> Value {
    json!({
        "models": [{
            "id": model_id, "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": model_id}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
}

/// One product input through the current entry (`POST /sessions/inputs/submit`).
/// The public entry addresses the session: the main agent is located inside the
/// write transaction.
async fn submit(provider: &MysqlProvider, session: &str, request: &str, body: &str, config: &serde_json::Map<String, Value>) -> MessageAdmission {
    let (_, scheduled) = provider
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: session,
            agent_id: "",
            request_id: request,
            body,
            title: None,
            config,
            metadata: None,
        })
        .await
        .unwrap();
    scheduled.admission
}

struct Fixture {
    source: String,
    first: MysqlProvider,
    second: MysqlProvider,
    inspect: MySqlConnection,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let first = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        for product in [PRODUCT, FOREIGN] {
            query(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?, 'fixture', 'fixture', 'fixture')",
            )
            .bind(product.product_id)
            .execute(&mut inspect)
            .await
            .unwrap();
        }
        let source = create(&first, SOURCE_REQUEST).await;
        Self {
            source,
            first,
            second,
            inspect,
        }
    }

    fn rewind<'a>(&'a self, request_id: &'a str, checkpoint_id: &'a str) -> SessionRewind<'a> {
        SessionRewind {
            product: PRODUCT,
            session_id: &self.source,
            request_id,
            checkpoint_id,
        }
    }

    fn fork<'a>(&'a self, request_id: &'a str, checkpoint_id: &'a str) -> SessionFork<'a> {
        fork_request(&self.source, request_id, checkpoint_id)
    }

    /// Queue one input for the session's main agent through the current entry,
    /// which locates the main agent itself. Each call uses a request number of
    /// its own, so every one is a new delivery.
    async fn send(&self, session: &str, request: &str) {
        let admitted = submit(&self.first, session, request, request, declaration(request).as_object().unwrap()).await;
        assert!(
            matches!(admitted, MessageAdmission::Delivered(_)),
            "the input {request:?} is a new delivery, got {admitted:?}"
        );
    }

    async fn lease(&self, session: &str, agent: &str) -> LeaseToken {
        self.first
            .acquire_lease(session, agent, "fixture-node")
            .await
            .unwrap()
            .unwrap()
            .token
    }

    async fn child(&mut self, agent: &str, dispatch_run: &str) -> LeaseToken {
        let parent_call_id = format!("call-{dispatch_run}");
        let content = json!({
            "parent_agent_id": MAIN,
            "parent_call_id": parent_call_id,
            "name": CHILD_DEFINITION,
            "task_title": CHILD_TASK,
            "product_id": PRODUCT.product_id,
        }).to_string();
        let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
        let mut tx = self.inspect.begin().await.unwrap();
        query("UPDATE view_agent SET journal_head = journal_head + 1
               WHERE session_id = ? AND agent_id = ?")
            .bind(&self.source).bind(MAIN).execute(&mut *tx).await.unwrap();
        let seq: i64 = query_scalar("SELECT journal_head FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&self.source).bind(MAIN).fetch_one(&mut *tx).await.unwrap();
        query(
            "INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
             SELECT session_id, ?, ?, type, occurred_at, format_version, ?, ?, product_id FROM journal
             WHERE session_id = ? AND agent_id = ? AND seq = 1",
        )
        .bind(agent)
        .bind(seq)
        .bind(content)
        .bind(&digest[..16])
        .bind(&self.source)
        .bind(MAIN)
        .execute(&mut *tx)
        .await
        .unwrap();
        query(
            "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id,
                 parent_call_id, definition_name, task_title,
                 creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             VALUES (?, ?, ?, ?, ?, ?, ?, 'created', 'idle', ?, 1, 1, 0)",
        )
        .bind(&self.source)
        .bind(agent)
        .bind(MAIN)
        .bind(PRODUCT.product_id)
        .bind(parent_call_id)
        .bind(CHILD_DEFINITION)
        .bind(CHILD_TASK)
        .bind(seq)
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        self.lease(&self.source, agent).await
    }

    async fn finish(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        dispatch_child: Option<&str>,
    ) -> u64 {
        // The current entry addresses the session's main agent. This fixture
        // only ever finishes the main agent's Run.
        assert_eq!(agent, MAIN, "a product input is admitted for the main agent");
        self.send(session, run).await;
        let lease = self.lease(session, agent).await;
        let opened = self
            .first
            .open_run(session, agent, run, &lease)
            .await
            .unwrap()
            .unwrap();
        let row = |kind, key, content: Value| RunCommitRow {
            kind,
            source_key: format!("{run}-{key}"),
            content: content.as_object().unwrap().clone(),
        };
        let call = format!("call-{run}");
        let proposals = dispatch_child.map_or_else(|| json!([]), |_| json!([
            {"id": call, "name": "DispatchSubagent", "arguments": {"name": "worker", "task": CHILD_TASK}}
        ]));
        let mut rows = vec![
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "answer",
                json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": format!("answer-{run}"), "tool_calls": proposals},
                }),
            ),
        ];
        if let Some(child) = dispatch_child {
            rows.push(row(RunRowKind::ToolDispatched, "dispatch", json!({
                "call_id": call, "name": "DispatchSubagent",
                "arguments": {"name": CHILD_DEFINITION, "task": CHILD_TASK}, "allow_basis": {},
            })));
            rows.push(row(RunRowKind::ToolEnded, "result", json!({
                "call_id": call, "outcome": "completed", "message": {
                    "role": "tool", "tool_call_id": call, "content": json!({"agent_id": child}).to_string(),
                },
            })));
        }
        rows.extend([
            row(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ]);
        let RunCommitOutcome::Committed { version, .. } = self
            .first
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: session,
                agent_id: agent,
                run_id: run,
                lease: &lease,
                expected: opened.snapshot.version,
                rows: &rows,
            })
            .await
            .unwrap()
        else {
            panic!("expected a fresh run commit")
        };
        version.journal_seq
    }

    async fn source_run(&self, run: &str) -> u64 {
        self.finish(&self.source, MAIN, run, None).await
    }

    async fn execute(&mut self, sql: &str) {
        self.inspect.execute(raw_sql(sql)).await.unwrap();
    }

    async fn count(&mut self, sql: &str, session: &str) -> i64 {
        query_scalar(sql)
            .bind(session)
            .fetch_one(&mut self.inspect)
            .await
            .unwrap()
    }

    async fn card(&mut self, session: &str, entry_key: &str) -> Value {
        let raw: String = query_scalar(
            "SELECT payload FROM view_timeline WHERE session_id = ? AND entry_key = ?",
        )
        .bind(session)
        .bind(entry_key)
        .fetch_one(&mut self.inspect)
        .await
        .unwrap();
        serde_json::from_str(&raw).unwrap()
    }

    async fn origin(&mut self, session: &str) -> Value {
        let raw: String = query_scalar(
            "SELECT content FROM journal WHERE session_id = ? AND source_key = ? AND type = 'session.forked'",
        )
        .bind(session)
        .bind(format!("session-fork:{session}"))
        .fetch_one(&mut self.inspect)
        .await
        .unwrap();
        serde_json::from_str(&raw).unwrap()
    }
}

async fn create(provider: &MysqlProvider, request_id: &str) -> String {
    let metadata = json!({"tags": ["fixture"]});
    // The session is created the way `POST /sessions/create` does: through the
    // current entry, with a fresh ID the store allocates.
    let SessionAdmission::Created(session) = provider
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id,
                main_agent_id: MAIN,
                metadata: metadata.as_object(),
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session")
    };
    session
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
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_history_{}", suffix.to_ascii_lowercase());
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

fn fork_request<'a>(source: &'a str, request_id: &'a str, checkpoint_id: &'a str) -> SessionFork<'a> {
    SessionFork {
        product: PRODUCT,
        source_session_id: source,
        request_id,
        checkpoint_id,
    }
}

fn destination(outcome: ForkOutcome, end: u64) -> String {
    let ForkOutcome::Forked {
        session_id,
        copied_rows,
        up_to_seq,
        ..
    } = outcome
    else {
        panic!("expected a fresh fork: {outcome:?}")
    };
    assert_eq!((copied_rows, up_to_seq), (end, end));
    session_id
}

fn duplicate(outcome: Result<RewindCommit, RewindForkError>) -> Option<RewindReceipt> {
    let Err(RewindForkError::RewindRejected {
        reason: RewindRejection::Duplicate,
        receipt,
    }) = outcome
    else {
        panic!("expected a duplicate rewind: {outcome:?}");
    };
    receipt
}

// @scenario session-fork-full-prefix@dfd1d7a1c261aaa8
#[tokio::test]
async fn mysql_session_fork_keeps_interleaved_history_and_archived_receipt() {
    with_mysql(async |mut fixture| {
        let child = "historical-child";
        fixture.finish(&fixture.source, MAIN, "initial", Some(child)).await;
        let _child_lease = fixture.child(child, "initial").await;
        let end = fixture.source_run("selected").await;
        let page = fixture.first.session_timeline(PRODUCT, &fixture.source, 100, None).await.unwrap();
        let children = &page.opening.as_ref().unwrap().subagents.items;
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].agent_id, child);
        assert_eq!(children[0].definition_name.as_deref(), Some(CHILD_DEFINITION));
        let items = page.items.into_iter().flat_map(|entry| entry.into_session_items()).collect::<Vec<_>>();
        let checkpoint = items.iter().find(|item| item["kind"] == "checkpoint" && item["rev"] == end)
            .and_then(|item| item["checkpoint_id"].as_str()).unwrap();
        let fork = SessionFork {
            product: PRODUCT,
            source_session_id: &fixture.source,
            request_id: "fork-request",
            checkpoint_id: checkpoint,
        };
        assert!(matches!(fixture.second.fork_session(SessionFork { product: FOREIGN, ..fork }).await,
            Err(RewindForkError::SessionNotFound)));
        let session = destination(fixture.first.fork_session(fork).await.unwrap(), end);
        let opening = fixture.second.session_timeline(PRODUCT, &session, 100, None)
            .await.unwrap().opening.unwrap();
        assert!(opening.subagents.items.is_empty());
        let exists = ForkOutcome::AlreadyExists { session_id: session.clone(), agent_id: MAIN.into() };
        assert_eq!(fixture.second.fork_session(fork).await.unwrap(), exists);
        // The fork carries the source's history up to the checkpoint, where the
        // request number "selected" was already read. A read request number is
        // free again: on the fork it is a new input with the fork's own configuration.
        assert!(matches!(
            submit(&fixture.second, &session, "selected", "a different message",
                declaration("selected").as_object().unwrap()).await,
            MessageAdmission::Delivered(_)
        ));
        let target = ArchiveTarget { product: PRODUCT, session_id: &session };
        // The new input is still queued, so archiving requires explicit closure.
        fixture.first.archive_current(ArchiveSession {
            target, retention_seconds: 3600.0, close_active: true, holder: "fixture-node",
        }, "archive-fork-target").await.unwrap();
        assert_eq!(fixture.second.fork_session(fork).await.unwrap(), exists);
        assert_eq!(fixture.first.restore_current(target, "restore-fork-target").await.unwrap(), [MAIN]);
        let matches: i64 = query_scalar(
            "SELECT count(*) FROM journal j JOIN journal c USING (product_id, seq)
             WHERE j.session_id = ? AND c.session_id = ? AND j.seq <= ?
               AND BINARY j.agent_id = BINARY c.agent_id AND BINARY j.type = BINARY c.type
               AND BINARY j.run_id <=> BINARY c.run_id AND j.step <=> c.step
               AND BINARY j.source_key <=> BINARY c.source_key AND j.occurred_at = c.occurred_at
               AND j.format_version = c.format_version AND BINARY j.content = BINARY c.content
               AND BINARY j.content_digest = BINARY c.content_digest AND BINARY j.call_id <=> BINARY c.call_id
               AND j.commit_first_seq <=> c.commit_first_seq AND j.commit_revision <=> c.commit_revision
               AND BINARY j.delivery_digest <=> BINARY c.delivery_digest",
        ).bind(&fixture.source).bind(&session).bind(i64::try_from(end).unwrap())
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(matches, i64::try_from(end).unwrap());
    }).await;
}

#[tokio::test]
async fn mysql_session_rewind_replays_the_exact_checkpoint_receipt() {
    with_mysql(async |mut fixture| {
        let session = fixture.source.clone();
        let retained_end = fixture.source_run("retained").await;
        let removed_end = fixture.source_run("removed").await;
        let opening = fixture.first.session_timeline(PRODUCT, &session, 100, None).await.unwrap();
        let items = opening.items.into_iter().flat_map(|entry| entry.into_session_items()).collect::<Vec<_>>();
        let checkpoint = |seq| {
            let item = items.iter().find(|item| item["kind"] == "checkpoint" && item["rev"] == seq).unwrap();
            assert!(item["checkpoint_actions"].as_array().unwrap().contains(&json!("rewind")));
            item["checkpoint_id"].as_str().unwrap()
        };
        let requested = SessionRewind {
            product: PRODUCT,
            session_id: &session,
            request_id: "rewind-by-checkpoint",
            checkpoint_id: checkpoint(retained_end),
        };
        let (first, second) = tokio::join!(
            fixture.first.rewind_session(requested),
            fixture.second.rewind_session(requested),
        );
        let (commit, retry) = match (first, second) {
            (Ok(commit), retry) | (retry, Ok(commit)) => (commit, retry),
            outcomes => panic!("expected one rewind commit: {outcomes:?}"),
        };
        assert!(matches!(retry, Err(RewindForkError::RewindRejected {
            reason: RewindRejection::Duplicate, receipt: Some(receipt),
        }) if receipt == commit.receipt));
        assert_eq!(commit.receipt.to_seq, retained_end);
        assert_eq!(commit.receipt.seq, removed_end + 1);

        let conflict = fixture.second.rewind_session(SessionRewind {
            checkpoint_id: checkpoint(removed_end),
            ..requested
        }).await;
        assert!(matches!(conflict, Err(RewindForkError::RewindRejected {
            reason: RewindRejection::Duplicate, receipt: None,
        })));

        let rewound = fixture.second.session_timeline(PRODUCT, &session, 100, None).await.unwrap();
        let watermark = rewound.opening.unwrap().watermark;
        assert_eq!(watermark.revision, commit.timeline_reset.revision);
        assert_eq!(watermark.timeline_reset_rev, commit.timeline_reset.revision);
        let visible_runs = rewound.items.iter()
            .filter_map(|entry| entry.run_id.as_deref())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(visible_runs, std::collections::BTreeSet::from(["retained"]));

        let markers: Vec<String> = query_scalar(
            "SELECT content FROM journal
             WHERE session_id = ? AND product_id = ? AND type = 'session.rewound'",
        ).bind(&session).bind(PRODUCT.product_id).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(markers.len(), 1);
        assert_eq!(serde_json::from_str::<Value>(&markers[0]).unwrap(), json!({
            "checkpoint_id": requested.checkpoint_id,
            "to_seq": retained_end,
            "request_id": requested.request_id,
        }));
    }).await;
}

// @scenario rewind-run@c7146713fa2982a7
// @scenario rewind-admission-race@075c452eed3d5dee
// @proves RW-01 RW-02 RW-03 RW-04 RW-05 RW-06 RW-09 RW-12 V-03 V-20 IB-09
#[tokio::test]
async fn rewind_rebuilds_live_history_fences_leases_and_preserves_receipts() {
    with_mysql(async |mut f| {
        let first = f.source_run("first").await;
        let second = f.source_run("second").await;
        let source = f.source.clone();
        f.send(&source, "waiting").await;
        let lease = f.lease(&source, MAIN).await;
        assert!(matches!(f.first.rewind_session(f.rewind("rewind-fixture", &format!("cp-{first}"))).await,
            Err(RewindForkError::AgentBusy)));
        assert!(f.second.release_lease(&source, MAIN, &lease).await.unwrap());
        let checkpoint = format!("cp-{first}");
        assert!(matches!(f.first.rewind_session(f.rewind("rewind-fixture", &checkpoint)).await,
            Err(RewindForkError::AgentBusy)));
        assert!(matches!(f.first.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT, session_id: &source, input_request_id: "waiting",
            expected_arrival: None,
        }).await.unwrap(), WithdrawPendingOutcome::Withdrawn { .. }));
        assert!(matches!(f.first.rewind_session(f.rewind("not-terminal", "cp-1")).await,
            Err(RewindForkError::RewindRejected { reason: RewindRejection::NotABoundary, receipt: None })));
        assert!(matches!(f.first.rewind_session(f.rewind("too-large", "cp-18446744073709551615")).await,
            Err(RewindForkError::NotABoundary)));
        let before: (i64, i64) = query_as("SELECT rev, inbox_rev FROM view_agent WHERE session_id = ?")
            .bind(&source).fetch_one(&mut f.inspect).await.unwrap();
        let request = f.rewind("rewind-fixture", &checkpoint);
        let (a, b) = tokio::join!(f.first.rewind_session(request), f.second.rewind_session(request));
        let (commit, retry) = match (a, b) {
            (Ok(commit), retry) | (retry, Ok(commit)) => (commit, retry),
            outcomes => panic!("expected one rewind commit: {outcomes:?}"),
        };
        let receipt = commit.receipt;
        assert_eq!(duplicate(retry), Some(receipt.clone()));
        assert_eq!(commit.timeline_reset.revision, before.0 + 1);
        assert_eq!(serde_json::to_value(&receipt).unwrap(), json!({
            "kind": "rewind", "outcome": "completed", "request_id": "rewind-fixture",
            "session_id": source, "agent_id": MAIN, "to_seq": first, "seq": second + 1,
        }));
        let key: String = query_scalar(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci FROM journal
             WHERE session_id = ? AND agent_id = ? AND seq = ?",
        ).bind(&source).bind(MAIN).bind(receipt.seq as i64).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(key, "rewind-971d7673d1082b67457e38f9a8b127a88146a31deed38ff68d7c59da76c30c9c");
        // The persisted configuration is the declaration of the input that was
        // in force at the checkpoint; its model is the one the policy names.
        let after: (i64, i64, i64, String) = query_as(
            "SELECT rev, agent_rev, inbox_rev,
                    JSON_UNQUOTE(JSON_EXTRACT(config, '$.agent.model_policy.model_id')) COLLATE utf8mb4_0900_ai_ci
             FROM view_agent WHERE session_id = ?",
        ).bind(&source).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(after, (before.0 + 1, before.0 + 1, before.1, "first".into()));
        assert_eq!(f.count("SELECT COUNT(*) FROM inbox WHERE session_id = ?", &source).await, 0);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_timeline WHERE session_id = ? AND kind = 'run'", &source).await, 1);
        let card = f.card(&source, "first").await;
        assert_eq!(card["fork_to_seq"], first);
        assert_eq!(card["rewind_to_seq"], 0);
        assert!(matches!(f.first.rewind_session(f.rewind("dead-target", &format!("cp-{second}"))).await,
            Err(RewindForkError::RewindRejected { reason: RewindRejection::DeadZone, receipt: None })));
        let zero = f.first.rewind_session(f.rewind("rewind-zero", "cp-0")).await.unwrap();
        assert_eq!(zero.receipt.seq, receipt.seq + 1);
        assert_eq!(zero.timeline_reset.revision, commit.timeline_reset.revision + 1);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_timeline WHERE session_id = ?", &source).await, 0);
        f.send(&source, "waiting").await;
        let lease = f.lease(&source, MAIN).await;
        let request = f.rewind("rewind-fixture", &checkpoint);
        assert_eq!(duplicate(f.second.rewind_session(request).await), Some(receipt));
        assert_eq!(duplicate(f.second.rewind_session(SessionRewind { checkpoint_id: "cp-0", ..request }).await), None);
        assert!(matches!(f.second.rewind_session(SessionRewind { product: FOREIGN, ..request }).await,
            Err(RewindForkError::SessionNotFound)));
        let opened = f.first.open_run(&source, MAIN, "after-zero", &lease).await.unwrap().unwrap();
        assert_eq!(opened.snapshot.context.len(), 1);
        assert_eq!(opened.snapshot.context[0]["content"], "waiting");
        assert_eq!(opened.snapshot.config["model"]["id"], "waiting");
        assert_eq!(f.count("SELECT COUNT(*) FROM view_agent WHERE session_id = ? AND JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.tags[0]')) = 'fixture'", &source).await, 1);
        assert_eq!(f.count("SELECT COUNT(*) FROM journal WHERE session_id = ? AND type = 'session.rewound'", &source).await, 2);
    }).await;
}

// @proves RW-06 V-03 J-02
#[tokio::test]
async fn history_mutations_roll_back_journal_and_views_on_publication_or_verification_failure() {
    with_mysql(async |mut f| {
        let first = f.source_run("first").await;
        let second = f.source_run("second").await;
        let source = f.source.clone();
        let card = f.card(&source, "second").await;
        f.execute("CREATE TRIGGER fail_rebuild BEFORE INSERT ON view_timeline
            FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture publication failure'").await;
        assert!(matches!(f.first.rewind_session(f.rewind("rewind-failure", &format!("cp-{first}"))).await,
            Err(RewindForkError::Store(StoreError::Backend(_)))));
        assert!(matches!(f.second.fork_session(f.fork("fork-failure", &format!("cp-{first}"))).await,
            Err(RewindForkError::Store(StoreError::Backend(_)))));
        for sql in [
            "SELECT COUNT(*) FROM journal WHERE session_id <> ?",
            "SELECT COUNT(*) FROM view_agent WHERE session_id <> ?",
            "SELECT COUNT(*) FROM view_context WHERE session_id <> ?",
            "SELECT COUNT(*) FROM view_timeline WHERE session_id <> ?",
        ] {
            assert_eq!(f.count(sql, &source).await, 0);
        }
        assert_eq!(f.count("SELECT MAX(seq) FROM journal WHERE session_id = ?", &source).await, second as i64);
        assert_eq!(f.card(&source, "second").await, card);
        f.execute("DROP TRIGGER fail_rebuild").await;
        query("UPDATE journal SET content = '{}' WHERE session_id = ? AND seq = ?")
            .bind(&source).bind((second - 2) as i64).execute(&mut f.inspect).await.unwrap();
        assert!(matches!(f.first.rewind_session(f.rewind("rewind-failure", &format!("cp-{first}"))).await,
            Err(RewindForkError::Store(StoreError::InconsistentState))));
        assert_eq!(f.count("SELECT MAX(seq) FROM journal WHERE session_id = ?", &source).await, second as i64);
        assert_eq!(f.card(&source, "second").await, card);
        destination(f.second.fork_session(f.fork("fork-failure", &format!("cp-{first}"))).await.unwrap(), first);
    }).await;
}

// @proves RW-06 RW-09 V-03 V-20
#[tokio::test]
async fn rewind_persists_a_reset_revision_across_an_adjacent_send_and_retry() {
    async fn revisions(conn: &mut MySqlConnection, session: &str) -> (i64, i64, i64) {
        query_as("SELECT rev, timeline_reset_rev, inbox_rev FROM view_agent WHERE session_id = ?")
            .bind(session)
            .fetch_one(conn)
            .await
            .unwrap()
    }

    with_mysql(async |mut fixture| {
        let first_end = fixture.source_run("first").await;
        fixture.source_run("second").await;
        let source = fixture.source.clone();
        let before = revisions(&mut fixture.inspect, &source).await;
        assert_eq!(before.1, 0);
        let checkpoint = format!("cp-{first_end}");
        let rewind = SessionRewind {
            product: PRODUCT,
            session_id: &source,
            request_id: "reset-once",
            checkpoint_id: &checkpoint,
        };
        let commit = fixture.first.rewind_session(rewind).await.unwrap();
        let reset = commit.timeline_reset.revision;
        assert_eq!(reset, before.0 + 1);
        assert_eq!(
            revisions(&mut fixture.inspect, &source).await,
            (reset, reset, before.2)
        );

        fixture.send(&source, "after-reset").await;
        let after_send = revisions(&mut fixture.inspect, &source).await;
        assert_eq!(after_send, (reset + 1, reset, reset + 1));
        assert_eq!(duplicate(fixture.second.rewind_session(rewind).await), Some(commit.receipt));
        assert_eq!(revisions(&mut fixture.inspect, &source).await, after_send);

        assert!(matches!(fixture.second.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT, session_id: &source, input_request_id: "after-reset",
            expected_arrival: None,
        }).await.unwrap(), WithdrawPendingOutcome::Withdrawn { .. }));
        let after_withdraw = revisions(&mut fixture.inspect, &source).await;
        fixture
            .execute(
                "CREATE TRIGGER fail_reset BEFORE INSERT ON view_context
                 FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture reset failure'",
            )
            .await;
        assert!(matches!(
            fixture.second.rewind_session(SessionRewind { request_id: "rollback-reset", ..rewind }).await,
            Err(RewindForkError::Store(StoreError::Backend(_)))
        ));
        assert_eq!(revisions(&mut fixture.inspect, &source).await, after_withdraw);
        assert_eq!(
            fixture.count("SELECT COUNT(*) FROM journal WHERE session_id = ? AND type = 'session.rewound'", &source).await,
            1
        );
        fixture.execute("DROP TRIGGER fail_reset").await;

        let next_end = fixture.source_run("after-reset").await;
        assert_eq!(revisions(&mut fixture.inspect, &source).await.1, reset);
        let outcome = fixture
            .second
            .fork_session(fork_request(&source, "fresh-reset", &format!("cp-{next_end}")))
            .await
            .unwrap();
        let fork = destination(outcome, next_end);
        assert_eq!(
            fixture.count(
                "SELECT COUNT(*) FROM journal WHERE session_id = ? AND type = 'session.rewound'",
                &fork,
            ).await,
            1
        );
        assert_eq!(revisions(&mut fixture.inspect, &fork).await, (1, 0, 0));
    }).await;
}

// @proves F-01 F-02 F-07 F-08 RQ-02 IB-09 V-03 J-02
#[tokio::test]
async fn fork_copies_the_verified_prefix_and_reuses_the_destinations_own_marker() {
    with_mysql(async |mut f| {
        let first = f.source_run("first").await;
        let second = f.source_run("second").await;
        f.first.rewind_session(f.rewind("hide-second", &format!("cp-{first}"))).await.unwrap();
        let third = f.source_run("third").await;
        let suffix = f.source_run("suffix").await;
        let source = f.source.clone();
        f.send(&source, "source-active").await;
        let lease = f.lease(&source, MAIN).await;
        f.first.open_run(&source, MAIN, "source-active", &lease).await.unwrap().unwrap();
        f.send(&source, "source-mail").await;
        query("UPDATE journal SET content = '{}' WHERE session_id = ? AND seq = ?")
            .bind(&source).bind(suffix as i64).execute(&mut f.inspect).await.unwrap();
        for to_seq in [0, 1, u64::MAX] {
            assert!(matches!(f.first.fork_session(f.fork("invalid", &format!("cp-{to_seq}"))).await, Err(RewindForkError::NotABoundary)));
        }
        assert!(matches!(f.first.fork_session(f.fork("damaged", &format!("cp-{suffix}"))).await,
            Err(RewindForkError::Store(StoreError::InconsistentState))));
        assert!(matches!(f.first.fork_session(f.fork("hidden", &format!("cp-{second}"))).await,
            Err(RewindForkError::NotABoundary)));
        let checkpoint = format!("cp-{third}");
        let request = fork_request(&source, "recent", &checkpoint);
        let latest = destination(f.first.fork_session(request).await.unwrap(), third);
        assert_eq!(f.second.fork_session(request).await.unwrap(), ForkOutcome::AlreadyExists {
            session_id: latest.clone(), agent_id: MAIN.into(),
        });
        assert!(matches!(f.second.fork_session(SessionFork { checkpoint_id: &format!("cp-{first}"), ..request }).await,
            Err(RewindForkError::Store(StoreError::RequestConflict))));
        assert!(matches!(f.second.fork_session(SessionFork { product: FOREIGN, ..request }).await,
            Err(RewindForkError::SessionNotFound)));
        let preserved: i64 = query_scalar(
            "SELECT COUNT(*) FROM journal a JOIN journal b USING (seq)
             WHERE a.session_id = ? AND a.agent_id = ? AND b.session_id = ? AND b.agent_id = ?
               AND a.type = b.type AND a.run_id <=> b.run_id AND a.step <=> b.step
               AND CAST(a.content AS BINARY) = CAST(b.content AS BINARY)
               AND CAST(a.content_digest AS BINARY) = CAST(b.content_digest AS BINARY)
               AND a.format_version = b.format_version AND a.occurred_at = b.occurred_at
               AND a.call_id <=> b.call_id AND BINARY a.source_key <=> BINARY b.source_key
               AND a.commit_first_seq <=> b.commit_first_seq AND a.commit_revision <=> b.commit_revision
               AND a.delivery_digest <=> b.delivery_digest AND b.imported",
        ).bind(&source).bind(MAIN).bind(&latest).bind(MAIN)
            .fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!(preserved, third as i64);
        assert_eq!(f.card(&latest, "third").await["rewind_to_seq"], first);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_timeline WHERE session_id = ? AND kind = 'run'", &latest).await, 2);
        assert_eq!(f.count("SELECT COUNT(*) FROM inbox WHERE session_id = ?", &latest).await, 0);
        assert_eq!(f.count("SELECT COUNT(*) FROM lease WHERE session_id = ?", &latest).await, 0);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_agent WHERE session_id = ? AND status = 'idle'", &latest).await, 1);
        let marker = f.origin(&latest).await;
        assert_eq!(marker["copied_through_seq"], third);
        assert_eq!(marker["message"]["kind"], "agent_fork");
        assert_eq!(marker["message"]["payload"]["session_id"], latest);
        assert_eq!(f.card(&latest, &format!("card:{}", third + 1)).await,
            json!({"source_session_id": source, "checkpoint_id": checkpoint, "copied_through_seq": third}));
        assert_eq!(f.count("SELECT COUNT(*) FROM view_context WHERE session_id = ? AND JSON_UNQUOTE(JSON_EXTRACT(message, '$.kind')) = 'agent_fork'", &latest).await, 1);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_agent WHERE session_id = ? AND run_id = 'source-active' AND status = 'running'", &source).await, 1);
        assert!(f.second.release_lease(&source, MAIN, &lease).await.unwrap());
    }).await;
}

// @scenario rewind-run@c7146713fa2982a7
// @scenario rewind-boundary@295c4bca8a2e83ce
// @proves F-07 F-08 RW-10 RW-11
#[tokio::test]
async fn chained_fork_keeps_static_subagent_identity_after_the_origin_enters_a_dead_zone() {
    with_mysql(async |mut f| {
        let source = f.source.clone();
        let a = f.finish(&source, MAIN, "a", Some("child-a")).await;
        let child_lease = f.child("child-a", "a").await;
        let first_checkpoint = format!("cp-{a}");
        let request = fork_request(&source, "middle", &first_checkpoint);
        let agent_id = MAIN;
        let middle = destination(f.first.fork_session(request).await.unwrap(), a);
        f.first.rewind_session(f.rewind("rewind-parent", &format!("cp-{a}"))).await.unwrap();
        assert!(f.second.release_lease(&source, "child-a", &child_lease).await.unwrap());
        assert_eq!(f.count("SELECT COUNT(*) FROM journal WHERE session_id = ? AND agent_id = 'child-a'", &source).await, 1);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_agent WHERE session_id = ?", &middle).await, 1);
        let b = f.finish(&middle, agent_id, "b", Some("child-b")).await;
        let second_checkpoint = format!("cp-{b}");
        let fork_from_middle = SessionFork {
            product: PRODUCT, source_session_id: &middle, request_id: "leaf", checkpoint_id: &second_checkpoint,
        };
        let leaf = destination(f.first.fork_session(fork_from_middle).await.unwrap(), b);
        let child_a = json!({"source_session_id": source, "agent_id": "child-a", "name": "approved-worker", "task_title": "Fixture task"});
        let child_b = json!({"source_session_id": middle, "agent_id": "child-b", "name": "approved-worker", "task_title": "Fixture task"});
        assert_eq!(f.origin(&leaf).await["inherited_subagents"], json!([child_a, child_b]));
        assert_eq!(f.count("SELECT COUNT(*) FROM journal WHERE session_id = ? AND type = 'tool.ended' AND call_id IS NOT NULL", &leaf).await, 2);
        f.first.rewind_session(SessionRewind {
            session_id: &middle, ..f.rewind("hide-middle-origin", &first_checkpoint)
        }).await.unwrap();
        assert_eq!(f.second.fork_session(f.fork("middle", &format!("cp-{a}"))).await.unwrap(), ForkOutcome::AlreadyExists {
            session_id: middle.clone(), agent_id: agent_id.to_owned(),
        });
        let early_request = SessionFork { request_id: "early", checkpoint_id: &first_checkpoint, ..fork_from_middle };
        let early = destination(f.first.fork_session(early_request).await.unwrap(), a);
        assert_eq!(f.origin(&early).await["inherited_subagents"], json!([child_a]));
        let mut old = f.origin(&middle).await;
        old.as_object_mut().unwrap().remove("inherited_subagents");
        let raw = old.to_string();
        let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
        query("UPDATE journal SET content = ?, content_digest = ? WHERE session_id = ? AND source_key = ?")
            .bind(raw).bind(&digest[..16]).bind(&middle).bind(format!("session-fork:{middle}"))
            .execute(&mut f.inspect).await.unwrap();
        assert!(matches!(f.second.fork_session(SessionFork { request_id: "unresolved", ..early_request }).await,
            Err(RewindForkError::IncompleteForkOrigin)));
        assert_eq!(f.count("SELECT COUNT(*) FROM view_agent WHERE session_id <> ?", &source).await, 3);
    }).await;
}

// @proves F-01 RQ-02 J-02
#[tokio::test]
async fn long_source_keys_replay_exactly_and_survive_chained_forks() {
    with_mysql(async |mut fixture| {
        let original_session = fixture.source.clone();
        let run_id = "wide-source-key";
        fixture.send(&original_session, run_id).await;
        let lease = fixture.lease(&original_session, MAIN).await;
        let opened = fixture.first.open_run(&original_session, MAIN, run_id, &lease)
            .await.unwrap().unwrap();
        let old_maximum = "𨋢".repeat(190);
        let wider_than_inline_index = "𨋢".repeat(400);
        let row = |kind, source_key, content: Value| RunCommitRow {
            kind,
            source_key,
            content: content.as_object().unwrap().clone(),
        };
        let rows = [
            row(RunRowKind::StepStarted, old_maximum, json!({})),
            row(RunRowKind::ModelCall, wider_than_inline_index.clone(), json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "answer", "tool_calls": []},
            })),
            row(RunRowKind::StepEnded, format!("{wider_than_inline_index} "), json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, format!("{wider_than_inline_index}  "), json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ];
        let request = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &original_session, agent_id: MAIN, run_id, lease: &lease,
            expected: opened.snapshot.version, rows: &rows,
        };
        let RunCommitOutcome::Committed { version, .. } = fixture.first.commit_run(request).await.unwrap()
        else { panic!("the long source keys should commit") };
        assert_eq!(
            fixture
                .second
                .confirm_run_commit(request)
                .await
                .unwrap()
                .map(|receipt| receipt.version),
            Some(version)
        );
        assert!(matches!(fixture.second.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt: ReplayReceipt { version: saved, .. } } if saved == version));

        let mut source_session = original_session;
        let checkpoint = format!("cp-{}", version.journal_seq);
        for request_id in ["long-fork-one", "long-fork-two", "long-fork-three"] {
            let request = fork_request(&source_session, request_id, &checkpoint);
            let fork = destination(fixture.first.fork_session(request).await.unwrap(), version.journal_seq);
            let stored: Vec<String> = query_scalar(
                "SELECT source_key COLLATE utf8mb4_0900_ai_ci FROM journal
                 WHERE session_id = ? AND seq > ? AND seq <= ? ORDER BY seq",
            )
            .bind(&fork)
            .bind(opened.snapshot.version.journal_seq as i64)
            .bind(version.journal_seq as i64)
            .fetch_all(&mut fixture.inspect)
            .await
            .unwrap();
            let expected: Vec<_> = rows.iter().map(|row| row.source_key.as_str()).collect();
            assert_eq!(stored, expected);
            assert_eq!(fixture.second.fork_session(request).await.unwrap(), ForkOutcome::AlreadyExists {
                session_id: fork.clone(), agent_id: MAIN.into(),
            });
            source_session = fork;
        }
    }).await;
}

// @proves RQ-02 J-02
#[tokio::test]
async fn digest_collision_is_neither_a_replay_nor_a_successful_insert() {
    with_mysql(async |mut fixture| {
        // Inject a matching digest for a different key in this test's private schema.
        fixture
            .execute(
                "ALTER TABLE journal DROP INDEX journal_source_key, DROP COLUMN source_key_digest;
                 ALTER TABLE journal ADD COLUMN source_key_digest BINARY(32) GENERATED ALWAYS AS (
                     UNHEX(SHA2(CASE WHEN CAST(source_key AS BINARY) = _binary'collision-stored'
                         THEN _binary'collision-request' ELSE CAST(source_key AS BINARY) END, 256))
                 ) VIRTUAL, ADD UNIQUE KEY journal_source_key (session_id, agent_id, source_key_digest)",
            )
            .await;
        let session = fixture.source.clone();
        let run_id = "collision-run";
        fixture.send(&session, run_id).await;
        let lease = fixture.lease(&session, MAIN).await;
        let opened = fixture.first.open_run(&session, MAIN, run_id, &lease)
            .await.unwrap().unwrap();
        let first = [
            RunCommitRow {
                kind: RunRowKind::StepStarted,
                source_key: "collision-step".into(),
                content: Default::default(),
            },
            RunCommitRow {
                kind: RunRowKind::ModelCall,
                source_key: "collision-stored".into(),
                content: json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "candidate", "tool_calls": []},
                }).as_object().unwrap().clone(),
            },
        ];
        let request = RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: MAIN, run_id, lease: &lease,
            expected: opened.snapshot.version, rows: &first,
        };
        let RunCommitOutcome::Committed { version, .. } = fixture.first.commit_run(request).await.unwrap()
        else { panic!("expected the stored candidate") };
        let second = [RunCommitRow {
            kind: RunRowKind::StepEnded,
            source_key: "collision-request".into(),
            content: json!({"outcome": "completed"}).as_object().unwrap().clone(),
        }];
        let request = RunCommit { expected: version, rows: &second, ..request };
        assert_eq!(fixture.second.confirm_run_commit(request).await.unwrap(), None);
        let Err(StoreError::Backend(error)) = fixture.second.commit_run(request).await
        else { panic!("the generated digest constraint should reject the conflicting insert") };
        assert!(error.to_string().contains("1062"), "{error}");
        assert_eq!(fixture.count("SELECT MAX(seq) FROM journal WHERE session_id = ?", &session).await,
            version.journal_seq as i64);
    }).await;
}

// @proves SK-09 F-01
#[tokio::test]
async fn durable_product_admission_does_not_reauthorize_the_copied_config_writer() {
    with_mysql(async |mut f| {
        let end = f.source_run("old-config").await;
        let source = f.source.clone();
        let fresh = ProductSource { product_key_version: 2, ..PRODUCT };
        query("UPDATE products SET product_key_version = 2 WHERE id = ?")
            .bind(PRODUCT.product_id).execute(&mut f.inspect).await.unwrap();
        for product in [PRODUCT, ProductSource { expires_at: 0.0, ..fresh }, ProductSource { product_auth_version: 2, ..fresh }] {
            assert!(matches!(f.first.rewind_session(SessionRewind { product, ..f.rewind("stale", &format!("cp-{end}")) }).await,
                Err(RewindForkError::Store(StoreError::UnverifiedProduct))));
            assert!(matches!(f.first.fork_session(SessionFork { product, ..f.fork("new-creator", &format!("cp-{end}")) }).await,
                Err(RewindForkError::Store(StoreError::UnverifiedProduct))));
        }
        let checkpoint = format!("cp-{end}");
        let request = SessionFork { product: fresh, ..fork_request(&source, "new-creator", &checkpoint) };
        let agent_id = MAIN;
        let target = destination(f.first.fork_session(request).await.unwrap(), end);
        assert_eq!(f.origin(&target).await["source_principal"]["product_key_version"], "2");
        // The copied configuration is the source's declaration at the
        // checkpoint; its model is the one the policy names.
        let (seq, key, name): (i64, String, String) = query_as(
            "SELECT config_seq,
                    JSON_UNQUOTE(JSON_EXTRACT(source_principal, '$.product_key_version')) COLLATE utf8mb4_0900_ai_ci,
                    JSON_UNQUOTE(JSON_EXTRACT(config, '$.agent.model_policy.model_id')) COLLATE utf8mb4_0900_ai_ci
             FROM view_agent WHERE session_id = ?",
        ).bind(&target).fetch_one(&mut f.inspect).await.unwrap();
        assert_eq!((key.as_str(), name.as_str()), ("1", "old-config"));
        assert!(f.first.config_provenance(ConfigProvenanceScope {
            session_id: &target, agent_id, product_id: PRODUCT.product_id,
            config_seq: NonZeroU64::new(u64::try_from(seq).unwrap()).unwrap(),
        }).await.unwrap().is_none());
        query("UPDATE products SET status = 'disabled' WHERE id = ?")
            .bind(PRODUCT.product_id).execute(&mut f.inspect).await.unwrap();
        assert!(matches!(f.second.fork_session(SessionFork { product: fresh, source_session_id: &source, ..f.fork("new-creator", &format!("cp-{end}")) }).await,
            Err(RewindForkError::Store(StoreError::UnverifiedProduct))));
    }).await;
}

// @proves AR-03 AR-05 SK-09 RQ-02
#[tokio::test]
async fn purged_sessions_block_history_writes_and_hot_forks_own_their_retry() {
    with_mysql(async |mut f| {
        let end = f.source_run("source-finished").await;
        let source = f.source.clone();
        let checkpoint = format!("cp-{end}");
        let request = f.fork("archived-fork", &checkpoint);
        let target = destination(f.first.fork_session(request).await.unwrap(), end);
        for session_id in [&source, &target] {
            let scope = ArchiveTarget { product: PRODUCT, session_id };
            f.first.archive_current(ArchiveSession {
                target: scope, retention_seconds: 60.0, close_active: false, holder: "fixture-node",
            }, "archive-before-delete").await.unwrap();
            f.first.delete_current(scope, true).await.unwrap();
            if session_id == &source {
                assert_eq!(f.second.fork_session(request).await.unwrap(), ForkOutcome::AlreadyExists {
                    session_id: target.clone(), agent_id: MAIN.into(),
                });
                assert!(matches!(f.second.fork_session(SessionFork { request_id: "no-archive-copy", ..request }).await,
                    Err(RewindForkError::SessionNotFound)));
            }
        }
        assert!(matches!(f.second.rewind_session(f.rewind("archived", &format!("cp-{end}"))).await,
            Err(RewindForkError::Store(StoreError::SessionArchived))));
        assert!(matches!(f.second.rewind_session(SessionRewind { product: FOREIGN, ..f.rewind("archived", &format!("cp-{end}")) }).await,
            Err(RewindForkError::SessionNotFound)));
        assert!(matches!(f.second.fork_session(request).await, Err(RewindForkError::SessionNotFound)));
        assert_eq!(f.count("SELECT COUNT(*) FROM journal WHERE session_id = ?", &target).await, 0);
        assert_eq!(f.count("SELECT COUNT(*) FROM view_agent WHERE session_id = ?", &target).await, 0);
    }).await;
}

fn session_lock(database: &str, session: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"anywhere-engine.mysql\0");
    for part in ["session", database, session] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

// @proves F-11 F-13
#[tokio::test]
async fn concurrent_forks_lock_the_source_and_request_in_one_order() {
    with_mysql(async |mut fixture| {
        let end = fixture.source_run("source-finished").await;
        let source = fixture.source.clone();
        let request_id = "concurrent-fork";
        let identity = serde_json::to_vec(&[PRODUCT.product_id, request_id]).unwrap();
        let fence = format!("session-fork-request:{:x}", Sha256::digest(identity));
        let database: String = query_scalar("SELECT DATABASE()")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        let (low_scope, high_scope) = if source < fence { (&source, &fence) } else { (&fence, &source) };
        let low_lock = session_lock(&database, low_scope);
        let high_lock = session_lock(&database, high_scope);
        let held: i64 = query_scalar("SELECT CAST(GET_LOCK(?, 0) AS SIGNED)")
            .bind(&high_lock).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(held, 1);

        let first = {
            let store = fixture.first.clone();
            let source = source.clone();
            tokio::spawn(async move {
                store.fork_session(fork_request(&source, request_id, &format!("cp-{end}"))).await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let owner: Option<i64> = query_scalar("SELECT CAST(IS_USED_LOCK(?) AS SIGNED)")
                    .bind(&low_lock).fetch_one(&mut fixture.inspect).await.unwrap();
                if owner.is_some() { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("the fork should acquire the lower lock before waiting on the higher one");
        let checkpoint = format!("cp-{end}");
        let second = fixture.second.fork_session(fork_request(&source, request_id, &checkpoint));
        let release = async {
            let released: i64 = query_scalar("SELECT CAST(RELEASE_LOCK(?) AS SIGNED)")
                .bind(&high_lock).fetch_one(&mut fixture.inspect).await.unwrap();
            assert_eq!(released, 1);
        };
        let (second, ()) = tokio::join!(second, release);
        let (fresh, retry) = match (first.await.unwrap().unwrap(), second.unwrap()) {
            (fresh @ ForkOutcome::Forked { .. }, retry) | (retry, fresh @ ForkOutcome::Forked { .. }) => (fresh, retry),
            outcomes => panic!("expected one newly created target: {outcomes:?}"),
        };
        let target = destination(fresh, end);
        assert_eq!(retry, ForkOutcome::AlreadyExists { session_id: target, agent_id: MAIN.into() });
        let markers: i64 = query_scalar("SELECT COUNT(*) FROM journal WHERE type = 'session.forked' AND NOT imported")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(markers, 1);
    }).await;
}
