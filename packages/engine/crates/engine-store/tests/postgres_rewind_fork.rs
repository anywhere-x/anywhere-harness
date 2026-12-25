#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground,
        ForkOutcome,
        LeaseStore, NewSession, PreparedUserMessage, ProductSource, RewindForkError,
        RewindForkStore, RewindRejection, RunCommit, RunCommitOutcome, RunCommitRow,
        MessageAdmission, RunCommitStore, RunIntakeStore, RunRowKind, ScheduledAdmissionStore,
        SessionAdmission, SessionFork, SessionRewind,
        StoreError, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore, observe::ObserveStore,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::{sleep, timeout};

const MAIN: &str = "fixture-main";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "postgres-history-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct Fixture {
    first: PostgresProvider,
    second: PostgresProvider,
    inspect: PgConnection,
    schema: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("history_contract_{random}");
    let options = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let owned_schema = schema.clone();
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let first = PostgresProvider::connect(
            options.clone().application_name(&format!("{owned_schema}-first")), NonZeroU32::MIN, budget,
        ).await.unwrap();
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(
            options.clone().application_name(&format!("{owned_schema}-second")), NonZeroU32::MIN, budget,
        ).await.unwrap();
        let mut inspect = PgConnection::connect_with(&options).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', 'fixture')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        test(Fixture { first, second, inspect, schema: owned_schema }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration, so every input the fixture queues carries it.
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
async fn submit(store: &PostgresProvider, session_id: &str, request_id: &str, body: &str, config: &serde_json::Map<String, Value>) -> MessageAdmission {
    let (_, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id,
            agent_id: "",
            request_id,
            body,
            title: None,
            config,
            metadata: None,
        })
        .await
        .unwrap();
    scheduled.admission
}

async fn create(store: &PostgresProvider, request_id: &str) -> String {
    let SessionAdmission::Created(session_id) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id,
                main_agent_id: MAIN,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new fixture session")
    };
    session_id
}

/// Queue one input for the session's main agent through the current entry.
/// Each call uses a request number of its own, so every one is a new delivery.
async fn queue(store: &PostgresProvider, session_id: &str, request_id: &str) {
    let admitted = submit(store, session_id, request_id, request_id, declaration(request_id).as_object().unwrap()).await;
    assert!(
        matches!(admitted, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {admitted:?}"
    );
}

async fn finish(store: &PostgresProvider, session_id: &str, run_id: &str) -> u64 {
    queue(store, session_id, run_id).await;
    let lease = store
        .acquire_lease(session_id, MAIN, "worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = store
        .open_run(session_id, MAIN, run_id, &lease)
        .await
        .unwrap()
        .unwrap();
    let row = |kind, key, content: Value| RunCommitRow {
        kind,
        source_key: format!("{run_id}-{key}"),
        content: content.as_object().unwrap().clone(),
    };
    let rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "call",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": run_id, "tool_calls": []},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            "step-end",
            json!({"outcome": "completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "end",
            json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            }),
        ),
    ];
    let RunCommitOutcome::Committed { version, .. } = store
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id,
            agent_id: MAIN,
            run_id,
            lease: &lease,
            expected: opened.snapshot.version,
            rows: &rows,
        })
        .await
        .unwrap()
    else {
        panic!("expected a new fixture run commit")
    };
    version.journal_seq
}

// @scenario session-fork-full-prefix@dfd1d7a1c261aaa8
#[tokio::test]
async fn postgres_session_fork_keeps_interleaved_history_and_archived_receipt() {
    isolated(|mut fixture| async move {
        let source = create(&fixture.first, "source").await;
        let first = finish(&fixture.first, &source, "initial").await;
        let content = json!({"parent_agent_id": MAIN, "product_id": PRODUCT.product_id}).to_string();
        let digest = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(content.as_bytes()));
        query("WITH scope AS (
                 UPDATE view_agent SET journal_head = journal_head + 1
                 WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 RETURNING journal_head
               )
               INSERT INTO journal (product_id, session_id, agent_id, seq, type, occurred_at,
                                    format_version, content, content_digest)
               SELECT $1, $2, 'historical-child', journal_head, 'session.created', 1, 3, $4, $5 FROM scope")
            .bind(PRODUCT.product_id).bind(&source).bind(MAIN).bind(&content).bind(&digest[..16])
            .execute(&mut fixture.inspect).await.unwrap();
        let end = finish(&fixture.first, &source, "selected").await;
        let page = fixture.first.session_timeline(PRODUCT, &source, 100, None).await.unwrap();
        let items = page.items.into_iter().flat_map(|entry| entry.into_session_items()).collect::<Vec<_>>();
        let checkpoint = items.iter().find(|item| item["kind"] == "checkpoint" && item["rev"] == end)
            .and_then(|item| item["checkpoint_id"].as_str()).unwrap();
        let fork = SessionFork {
            product: PRODUCT,
            source_session_id: &source,
            request_id: "fork-request",
            checkpoint_id: checkpoint,
        };
        let (a, b) = tokio::join!(fixture.first.fork_session(fork), fixture.second.fork_session(fork));
        let (created, replayed) = match (a.unwrap(), b.unwrap()) {
            (created @ ForkOutcome::Forked { .. }, replayed) |
            (replayed, created @ ForkOutcome::Forked { .. }) => (created, replayed),
            _ => panic!("one retry must create the session"),
        };
        let ForkOutcome::Forked { session_id, agent_id, copied_rows, .. } = created else { unreachable!() };
        let exists = ForkOutcome::AlreadyExists { session_id: session_id.clone(), agent_id: MAIN.into() };
        assert_eq!(replayed, exists);
        assert_eq!(agent_id, MAIN);
        assert_eq!(copied_rows, end);
        assert!(matches!(
            fixture.second.fork_session(SessionFork { checkpoint_id: &format!("cp-{first}"), ..fork }).await,
            Err(RewindForkError::Store(StoreError::RequestConflict))
        ));
        // The fork carries the source's history up to the checkpoint, where the
        // request number "selected" was already read. A read request number is
        // free again: on the fork it is a new input with the fork's own configuration.
        assert!(matches!(
            submit(&fixture.second, &session_id, "selected", "a different message",
                declaration("selected").as_object().unwrap()).await,
            MessageAdmission::Delivered(_)
        ));
        let target = ArchiveTarget { product: PRODUCT, session_id: &session_id };
        // The new input is still queued, so archiving requires explicit closure.
        fixture.first.archive_current(ArchiveSession {
            target, retention_seconds: 3600.0, close_active: true, holder: "worker",
        }, "archive-fork-target").await.unwrap();
        assert_eq!(fixture.second.fork_session(fork).await.unwrap(), exists);
        assert_eq!(fixture.first.restore_current(target, "restore-fork-target").await.unwrap(), [MAIN]);
        let matching: i64 = query_scalar(
            "SELECT count(*) FROM journal j JOIN journal copy USING (product_id, seq)
             WHERE j.product_id = $1 AND j.session_id = $2 AND copy.session_id = $3 AND j.seq <= $4
               AND (to_jsonb(j) - 'session_id' - 'imported') = (to_jsonb(copy) - 'session_id' - 'imported')",
        ).bind(PRODUCT.product_id).bind(&source).bind(&session_id).bind(i64::try_from(end).unwrap())
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(matching, i64::try_from(end).unwrap());
    }).await;
}

#[tokio::test]
async fn postgres_session_rewind_replays_the_exact_checkpoint_receipt() {
    isolated(|mut fixture| async move {
        let session = create(&fixture.first, "checkpoint-rewind").await;
        let retained_end = finish(&fixture.first, &session, "retained").await;
        let removed_end = finish(&fixture.first, &session, "removed").await;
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
             WHERE session_id = $1 AND product_id = $2 AND type = 'session.rewound'",
        ).bind(&session).bind(PRODUCT.product_id).fetch_all(&mut fixture.inspect).await.unwrap();
        assert_eq!(markers.len(), 1);
        assert_eq!(serde_json::from_str::<Value>(&markers[0]).unwrap(), json!({
            "checkpoint_id": requested.checkpoint_id,
            "to_seq": retained_end,
            "request_id": requested.request_id,
        }));
    }).await;
}

// @scenario rewind-admission-race@075c452eed3d5dee
// @proves RW-02 RW-03 RW-05 RW-06 RW-09 F-01 F-02 F-08 RQ-02 V-03 V-20 IB-09 AR-03 AR-05
#[tokio::test]
async fn postgres_rewind_and_fork_preserve_the_committed_prefix_receipts_and_archive_gates() {
    isolated(|mut fixture| async move {
        let owner = fixture.first;
        let peer = fixture.second;
        let session = create(&owner, "source").await;
        let first_end = finish(&owner, &session, "first").await;
        let second_end = finish(&owner, &session, "second").await;
        queue(&owner, &session, "pending").await;
        let lease = owner.acquire_lease(&session, MAIN, "before-run-start").await.unwrap().unwrap();
        let first_checkpoint = format!("cp-{first_end}");
        let second_checkpoint = format!("cp-{second_end}");
        let request = SessionRewind {
            product: PRODUCT, session_id: &session, request_id: "rewind", checkpoint_id: &first_checkpoint,
        };
        assert!(matches!(peer.rewind_session(request).await, Err(RewindForkError::AgentBusy)));
        assert!(owner.release_lease(&session, MAIN, &lease.token).await.unwrap());
        assert!(matches!(peer.rewind_session(request).await, Err(RewindForkError::AgentBusy)));
        assert!(matches!(owner.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT, session_id: &session, input_request_id: "pending",
            expected_arrival: None,
        }).await.unwrap(), WithdrawPendingOutcome::Withdrawn { .. }));

        let before: (i64, i64, i64) = query_as("SELECT rev, inbox_rev, timeline_reset_rev FROM view_agent WHERE session_id = $1")
            .bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(before.2, 0);
        fixture.inspect.execute(
            "ALTER TABLE view_context ADD CONSTRAINT fail_replay CHECK (seq < 0) NOT VALID",
        ).await.unwrap();
        assert!(matches!(owner.rewind_session(request).await, Err(RewindForkError::Store(StoreError::Backend(_)))));
        let fork_request = SessionFork {
            product: PRODUCT, source_session_id: &session, request_id: "fork", checkpoint_id: &first_checkpoint,
        };
        assert!(matches!(owner.fork_session(fork_request).await, Err(RewindForkError::Store(StoreError::Backend(_)))));
        let preserved: (i64, i64, i64, i64, i64) = query_as(
            "SELECT (SELECT max(seq) FROM journal WHERE session_id = $1),
                    (SELECT count(*) FROM journal WHERE session_id <> $1),
                    (SELECT count(*) FROM view_timeline WHERE session_id = $1 AND kind = 'run'),
                    rev, timeline_reset_rev FROM view_agent WHERE session_id = $1",
        ).bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(preserved, (i64::try_from(second_end).unwrap(), 0, 2, before.0, before.2));
        fixture.inspect.execute("ALTER TABLE view_context DROP CONSTRAINT fail_replay").await.unwrap();
        let commit = owner.rewind_session(request).await.unwrap();
        assert_eq!(commit.receipt.seq, second_end + 1);
        let reset = commit.timeline_reset.revision;
        assert_eq!(reset, before.0 + 1);
        let after: (i64, i64, i64, String) = query_as(
            "SELECT rev, inbox_rev, timeline_reset_rev, config_request_id FROM view_agent WHERE session_id = $1",
        ).bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(after, (reset, before.1, reset, "first".into()));
        let pending: i64 = query_scalar("SELECT count(*) FROM inbox WHERE session_id = $1")
            .bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(pending, 0);
        assert!(matches!(peer.rewind_session(SessionRewind { request_id: "dead", checkpoint_id: &second_checkpoint, ..request }).await,
            Err(RewindForkError::RewindRejected { reason: RewindRejection::DeadZone, receipt: None })));
        queue(&peer, &session, "adjacent-send").await;
        assert!(matches!(peer.rewind_session(request).await,
            Err(RewindForkError::RewindRejected { reason: RewindRejection::Duplicate, receipt: Some(receipt) })
                if receipt == commit.receipt));
        let after_send: (i64, i64, i64) = query_as("SELECT rev, inbox_rev, timeline_reset_rev FROM view_agent WHERE session_id = $1")
            .bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(after_send, (reset + 1, reset + 1, reset));

        assert!(matches!(owner.fork_session(SessionFork {
            request_id: "dead-fork", checkpoint_id: &second_checkpoint, ..fork_request
        }).await, Err(RewindForkError::NotABoundary)));
        // The two providers converge on one copy of the retained checkpoint.
        let (left, right) = tokio::join!(owner.fork_session(fork_request), peer.fork_session(fork_request));
        let (target, duplicate) = match (left.unwrap(), right.unwrap()) {
            (ForkOutcome::Forked { session_id, copied_rows, up_to_seq, .. }, duplicate)
            | (duplicate, ForkOutcome::Forked { session_id, copied_rows, up_to_seq, .. }) => {
                assert_eq!((copied_rows, up_to_seq), (first_end, first_end));
                (session_id, duplicate)
            }
            _ => panic!("expected one durable fork"),
        };
        assert_eq!(duplicate, ForkOutcome::AlreadyExists { session_id: target.clone(), agent_id: MAIN.into() });
        let state: (i64, i64, i64, i64, i64) = query_as(
            "SELECT (SELECT count(*) FROM view_timeline WHERE session_id = $1 AND kind = 'run'),
                    (SELECT count(*) FROM view_context WHERE session_id = $1 AND message::json->>'kind' = 'agent_fork'),
                    (SELECT count(*) FROM inbox WHERE session_id = $1),
                    (SELECT count(*) FROM lease WHERE session_id = $1),
                    timeline_reset_rev FROM view_agent WHERE session_id = $1",
        ).bind(&target).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(state, (1, 1, 0, 0, 0));

        assert!(matches!(peer.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT, session_id: &session, input_request_id: "adjacent-send",
            expected_arrival: None,
        }).await.unwrap(), WithdrawPendingOutcome::Withdrawn { .. }));
        let zero = peer.rewind_session(SessionRewind { request_id: "zero", checkpoint_id: "cp-0", ..request }).await.unwrap();
        assert_eq!(zero.timeline_reset.revision, reset + 3);
        assert!(matches!(owner.rewind_session(request).await,
            Err(RewindForkError::RewindRejected { reason: RewindRejection::Duplicate, receipt: Some(receipt) })
                if receipt == commit.receipt));
        let newest_reset: i64 = query_scalar("SELECT timeline_reset_rev FROM view_agent WHERE session_id = $1")
            .bind(&session).fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(newest_reset, zero.timeline_reset.revision);
        let archive = ArchiveTarget { product: PRODUCT, session_id: &target };
        peer.archive_current(ArchiveSession {
            target: archive, retention_seconds: 60.0, close_active: false, holder: "fixture-node",
        }, "archive-before-delete").await.unwrap();
        assert!(matches!(owner.fork_session(SessionFork { source_session_id: &target, request_id: "from-archive", ..fork_request }).await,
            Err(RewindForkError::SessionNotFound)));
        assert_eq!(owner.fork_session(fork_request).await.unwrap(),
            ForkOutcome::AlreadyExists { session_id: target.clone(), agent_id: MAIN.into() });
        peer.delete_current(archive, true).await.unwrap();
        assert!(matches!(owner.rewind_session(SessionRewind { session_id: &target, request_id: "purged-rewind", checkpoint_id: "cp-0", ..request }).await,
            Err(RewindForkError::Store(StoreError::SessionArchived))));
        let fresh_end = finish(&owner, &session, "fresh").await;
        let fresh_checkpoint = format!("cp-{fresh_end}");
        let ForkOutcome::Forked { session_id: replacement, .. } = owner.fork_session(SessionFork {
            checkpoint_id: &fresh_checkpoint, ..fork_request
        }).await.unwrap()
        else { panic!("purging the target releases its request ID") };
        assert_ne!(replacement, target);
    }).await;
}

// @proves F-11 F-13
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_concurrent_forks_lock_the_source_and_request_in_one_order() {
    isolated(|mut fixture| async move {
        let source = create(&fixture.first, "source").await;
        let end = finish(&fixture.first, &source, "selected").await;
        let request_id = "same-fork-request";
        let identity = serde_json::to_vec(&[PRODUCT.product_id, request_id]).unwrap();
        let fence = format!("session-fork-request:{:x}", Sha256::digest(identity));
        let (source_key, request_key): (i32, i32) = query_as(
            "SELECT pg_catalog.hashtext($1 || ':' || $2), pg_catalog.hashtext($1 || ':' || $3)",
        )
        .bind(&fixture.schema)
        .bind(&source)
        .bind(&fence)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_ne!(source_key, request_key);
        let low_key = source_key.min(request_key);
        let high_key = source_key.max(request_key);
        let mut held = fixture.inspect.begin().await.unwrap();
        query("SELECT pg_catalog.pg_advisory_xact_lock(7712002, $1)")
            .bind(high_key)
            .execute(&mut *held)
            .await
            .unwrap();

        let spawn_fork = |store: PostgresProvider| {
            let source = source.clone();
            tokio::spawn(async move {
                store.fork_session(SessionFork {
                    product: PRODUCT,
                    source_session_id: &source,
                    request_id,
                    checkpoint_id: &format!("cp-{end}"),
                }).await
            })
        };
        let first = spawn_fork(fixture.first);
        let first_app = format!("{}-first", fixture.schema);
        wait_on_key(&mut held, &first_app, high_key, false).await;
        assert!(has_key(&mut held, &first_app, low_key, true).await);

        let second = spawn_fork(fixture.second);
        let second_app = format!("{}-second", fixture.schema);
        wait_on_key(&mut held, &second_app, low_key, false).await;
        held.commit().await.unwrap();
        let (target, replay) = match (first.await.unwrap().unwrap(), second.await.unwrap().unwrap()) {
            (ForkOutcome::Forked { session_id, .. }, replay)
            | (replay, ForkOutcome::Forked { session_id, .. }) => (session_id, replay),
            outcomes => panic!("expected one committed fork: {outcomes:?}"),
        };
        assert_eq!(replay, ForkOutcome::AlreadyExists { session_id: target, agent_id: MAIN.into() });
        let rows: i64 = query_scalar("SELECT count(*) FROM journal WHERE type = 'session.forked' AND NOT imported")
            .fetch_one(&mut fixture.inspect).await.unwrap();
        assert_eq!(rows, 1);
    }).await;
}

async fn wait_on_key(connection: &mut PgConnection, app: &str, key: i32, granted: bool) {
    timeout(Duration::from_secs(5), async {
        while !has_key(connection, app, key, granted).await {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected PostgreSQL advisory lock state");
}

async fn has_key(connection: &mut PgConnection, app: &str, key: i32, granted: bool) -> bool {
    // pg_stat_activity in this transaction must see the current workers.
    query("SELECT pg_catalog.pg_stat_clear_snapshot()")
        .execute(&mut *connection)
        .await
        .unwrap();
    query_scalar(
        "SELECT EXISTS (
           SELECT 1 FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a USING(pid)
           WHERE a.application_name = $1 AND l.locktype = 'advisory'
             AND l.classid = 7712002::oid AND l.objsubid = 2
             AND l.objid::bigint = $2 AND l.granted = $3)",
    )
    .bind(app)
    .bind(i64::from(key as u32))
    .bind(granted)
    .fetch_one(connection)
    .await
    .unwrap()
}
